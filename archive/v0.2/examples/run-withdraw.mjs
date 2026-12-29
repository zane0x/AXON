import assert from "node:assert/strict";
import { fork } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdirSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";

const dir = mkdtempSync(join(tmpdir(), "axon-withdraw-"));
const AXON_TOKEN = randomUUID(), signal = AbortSignal.timeout(15000);
const replies = [], receipts = [], events = [];
let router, worker, url, results = 0;

async function until(check) {
  while (!(await check())) await delay(10, undefined, { signal });
}
async function boot(TITLE_CHECKS = "no") {
  router = fork(new URL("../dist/cli/index.js", import.meta.url), [
    "router", "start", "--db", "library.db", "--port", "0", "--allow-worker", "reports",
    "--super-agent", fileURLToPath(new URL("./withdraw-host.mjs", import.meta.url)),
  ], { cwd: dir, execArgv: [], stdio: ["ignore", "pipe", "inherit", "ipc"], env: { AXON_TOKEN, TITLE_CHECKS, TITLE_READER: "reader" } });
  router.on("message", message => {
    if (message.stage) return events.push(message);
    if (!message.reply) return receipts.push(message);
    if (message.reply.kind === "result_ready") results++;
    replies.push(message.reply);
    console.log("desk > " + message.reply.text);
  });
  const [line] = await once(createInterface({ input: router.stdout }), "line", { signal });
  const start = JSON.parse(line);
  assert.equal(start.event, "router_started");
  url = start.url;
}
async function connect(TITLE_CHECKS = "no") {
  worker = fork(new URL("./withdraw-worker.mjs", import.meta.url), [url], {
    cwd: join(dir, "worker"), env: { AXON_TOKEN, TITLE_CHECKS, TITLE_WORKER: "yes" }, execArgv: [], stdio: ["ignore", "ignore", "inherit", "ipc"],
  });
  let connected = false;
  worker.on("message", event => {
    if (event.stage === "connected") connected = true;
    else events.push(event);
  });
  await until(() => connected);
}
async function shutdown() {
  for (const child of [worker, router]) {
    if (!child || child.exitCode !== null || child.signalCode) continue;
    const closed = once(child, "exit");
    child.kill(child === worker ? "SIGKILL" : "SIGTERM");
    await closed;
  }
}

const event = (kind, id, fields) => ({ kind, id, conversationRef: "desk", occurredAt: new Date().toISOString(), ...fields });
const request = (id, text, inReplyTo) => event("request", id, { text, inReplyTo });
async function send(message, expected, lookup = false) {
  router.send({ message, lookup });
  await until(() => receipts.length);
  const receipt = receipts.shift();
  assert.equal(receipt.id, message.id);
  assert.equal(receipt.disposition, expected);
  return receipt;
}
async function reply(kind) {
  await until(() => replies.length);
  const next = replies.shift();
  assert.equal(next.conversationRef, "desk");
  assert.equal(next.kind, kind);
  return next;
}
async function withdraw(action) {
  const first = await send(action, "accepted");
  console.log("Withdrawal accepted. Report status is " + first.withdrawal + ".");
  // Only an authenticated lookup showing 'stopped' proves completion.
  await until(async () => (await send(action, "duplicate", true)).withdrawal === "stopped");
}
async function ask(shelf) {
  await send(request(shelf, "Shelf " + shelf), "accepted");
  const question = await reply("needs_input");
  assert.equal(question.text, "What title for Shelf " + shelf + "?");
  return question;
}
async function quote(id, question, text) {
  console.log("desk < [" + question.text + "] " + text);
  const held = await send(request(id, text, question.deliveryId), "observed");
  const confirm = await reply("confirm");
  assert.equal(confirm.questionDeliveryId, question.deliveryId);
  assert.equal(confirm.deliveryId, held.deliveryId);
  assert.equal(events.length, 4);
  return confirm.deliveryId;
}
async function waiting(message, question) {
  await send(message, "observed");
  const status = await reply("progress");
  assert.ok(status.text.includes("waiting for input") && status.text.includes(question.text));
}

try {
  mkdirSync(join(dir, "worker"));
  await boot();
  await send(request("C", "Shelf C"), "accepted");
  const queued = event("withdraw", "stop-C", { replyTo: "C" });
  await withdraw(queued);
  console.log("Queued report stopped before dispatch.");

  await connect();
  const a = await ask("A"), b = await ask("B");
  assert.notEqual(a.deliveryId, b.deliveryId);
  await shutdown();
  await boot();
  await connect();
  assert.equal((await send(queued, "duplicate")).withdrawal, "stopped");
  await send(request("both", "Progress?"), "ambiguous");
  const choices = await reply("choose");
  assert.match(choices.text, /2\. Shelf B/);
  await waiting(request("second", "2", choices.deliveryId), b);

  const stop = await quote("maybe", b, "please stop this one");
  // Text quoting the buttons cannot substitute for an authenticated click.
  await send(request("guess", "Withdraw", stop), "withheld");
  const cancel = event("withdraw", "stop-B", { inReplyTo: stop });
  await withdraw(cancel);
  await waiting(request("remaining", "Progress?"), a);
  console.log("Shelf B stopped. Shelf A still needs a title.");

  const title = "Please Stop This One";
  const keep = await quote("title", a, title);
  await shutdown();
  await boot();
  await connect();
  assert.equal((await send(cancel, "duplicate")).withdrawal, "stopped");
  await waiting(request("restored", "Progress?"), a);
  await send(event("answer", "stale-button", { inReplyTo: stop }), "withheld");
  const late = request("late", "Another title", b.deliveryId);
  await send(late, "unavailable");
  await send(late, "unavailable");

  const answer = event("answer", "use-title", { inReplyTo: keep });
  await send(answer, "accepted_follow_up");
  assert.equal((await reply("result_ready")).text, title + " — 2 books");
  await send(answer, "duplicate");
  await send(request("after", "Progress?"), "observed");
  assert.match((await reply("progress")).text, /No active tasks/);
  await shutdown();
  assert.equal(replies.length, 0);
  assert.deepEqual(events, [
    { stage: "plan", shelf: "Shelf A" }, { stage: "start", shelf: "Shelf A" },
    { stage: "plan", shelf: "Shelf B" }, { stage: "start", shelf: "Shelf B" },
    { stage: "resume", shelf: "Shelf A" }, { stage: "title", shelf: "Shelf A", title },
  ]);
  assert.equal(results, 1);
  const count = stage => events.filter(e => e.stage === stage).length;
  console.log(count("plan") + " plans, " + count("start") + " starts, " + count("resume") + " resume, " +
    count("title") + " title, " + results + " verified delivery.");

  // Use the same installed entry points with the extra lifecycle fixtures.
  events.length = 0;
  await boot("yes");
  await connect("yes");
  const seen = stage => events.some(e => e.stage === stage);
  await send(request("p", "Planning"), "accepted");
  await until(() => seen("plan"));
  await withdraw(event("withdraw", "stop-p", { replyTo: "p" }));
  await until(() => seen("plan aborted"));
  assert.equal(count("start"), 0);
  console.log("Planner stopped before execution.");

  await send(request("r", "Running"), "accepted");
  await until(() => seen("start"));
  const running = event("withdraw", "stop-r", { replyTo: "r" });
  assert.equal((await send(running, "accepted")).withdrawal, "pending");
  await until(() => seen("execution signalled"));
  assert.equal((await send(running, "duplicate", true)).withdrawal, "pending");
  console.log("Execution ignored abort. Stop still pending.");
  worker.send("release");
  await until(() => seen("late return"));

  await send(request("h", "Held"), "accepted");
  await until(() => seen("held"));
  await withdraw(event("withdraw", "stop-h", { replyTo: "h" }));
  await send(request("final", "Progress?"), "observed");
  assert.match((await reply("progress")).text, /No active tasks/);
  await shutdown();
  assert.equal(count("plan"), 3);
  assert.equal(count("start"), 2);
  assert.equal(count("title"), 0);
  assert.deepEqual(events.filter(e => e.stage === "verify"), [{ stage: "verify", shelf: "Held" }]);
  assert.equal(count("unexpected digest"), 0);
  assert.equal(replies.length, 0);
  assert.equal(results, 1);
  console.log("No late result. Held report withdrawn before digest delivery.");
} finally {
  await shutdown();
  rmSync(dir, { recursive: true, force: true });
}
