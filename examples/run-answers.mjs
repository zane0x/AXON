// The parent is the synthetic private transport. It never reads the Router database.
import assert from "node:assert/strict";
import { fork } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";

const cwd = mkdtempSync(join(tmpdir(), "axon-answers-"));
const AXON_TOKEN = randomUUID(), signal = AbortSignal.timeout(30_000);
/** @typedef {{event:string, room?:string, id?:string, text?:string, attemptId?:string,
 * receipt?:import("axon/sdk").AgentReceipt, detail?:import("axon/sdk").AgentWorkDetail}} Event */
/** @type {Event[]} */
const log = [];
/** @type {import("node:child_process").ChildProcess | undefined} */
let router;
/** @type {import("node:child_process").ChildProcess | undefined} */
let worker;
/** @param {Event} entry */
const record = entry => log.push(entry);
/** @param {string} event @param {string} [room] */
const seen = (event, room) => log.filter(e => e.event === event && (!room || e.room === room));
/** @param {string} event @param {number} count */
async function wait(event, count) {
  while (seen(event).length < count) await delay(10, undefined, { signal });
  return seen(event)[count - 1];
}
async function stop() {
  for (const child of [worker, router]) {
    if (!child || child.signalCode || child.exitCode !== null) continue;
    const exited = once(child, "exit");
    child.kill("SIGKILL");
    await exited;
  }
}
async function boot(restricted = false) {
  await stop();
  router = fork(new URL("../dist/cli/index.js", import.meta.url), [
    "router", "start", "--db", "hours.db", "--port", "0", "--allow-worker", "hours",
    "--super-agent", fileURLToPath(new URL("./answers-host.mjs", import.meta.url)),
  ], { cwd, execArgv: [], stdio: ["ignore", "pipe", "inherit", "ipc"],
    env: { AXON_TOKEN, HOURS_READER: "pat", HOURS_RESTRICT: restricted ? "yes" : "no" } });
  router.on("message", record);
  assert.ok(router.stdout);
  const [line] = await once(createInterface({ input: router.stdout }), "line", { signal });
  const { event, url } = JSON.parse(line);
  assert.equal(event, "router_started");
  return String(url);
}
/** @param {string} url */
async function connect(url) {
  const count = seen("connected").length;
  worker = fork(new URL("./answers-worker.mjs", import.meta.url), [url], {
    cwd, execArgv: [], stdio: ["ignore", "ignore", "inherit", "ipc"], env: { AXON_TOKEN },
  });
  worker.on("message", record);
  await wait("connected", count + 1);
}
/** @param {object} command */
async function send(command) {
  assert.ok(router?.connected);
  const next = seen("response").length + 1;
  router.send(command);
  return wait("response", next);
}
/** @param {object} command */
async function receipt(command) {
  const { receipt } = await send(command);
  assert.ok(receipt);
  return receipt;
}
/** @param {string} room @param {string} reason */
async function detail(room, reason) {
  for (;;) {
    const { detail } = await send({ room });
    if (detail?.reason === reason && (reason !== "verified" || detail.delivery === "sent")) return detail;
    await delay(15, undefined, { signal });
  }
}
/** @param {string} text @param {string} [inReplyTo] @param {number} [age] */
function request(text, inReplyTo, age = 0) {
  return { kind: "request", id: randomUUID(), occurredAt: new Date(Date.now() - age).toISOString(), text, inReplyTo };
}
/** @param {string} room */
async function ask(room) {
  const root = request("Opening hours for " + room, undefined, room === "expired" ? 1_800_000 : 0);
  const { taskId } = await receipt({ room, message: root });
  assert.ok(taskId);
  const confirmed = await detail(room, "answer");
  assert.equal(confirmed.question, "Saturday or Sunday?");
  const [question] = seen("needs_input", room);
  assert.ok(question.id);
  return { room, taskId, root, confirmed, reply: { room, message: request("Sunday", question.id) } };
}
const pending = { disposition: "unavailable", reason: "answer_received", stage: "received" };

try {
  await connect(await boot());
  const main = await ask("central");
  const expired = await ask("expired"), revoked = await ask("revoked"), stopped = await ask("stopped");
  await boot();
  const queued = await receipt(main.reply);
  assert.deepEqual(queued, pending);
  console.log("Sunday →", queued.reason, "·", queued.stage, "· still awaiting the Worker");
  const rival = await receipt({ room: main.room, message: request("Saturday", main.reply.message.inReplyTo) });
  assert.equal(rival.disposition, "withheld");
  for (const job of [expired, revoked, stopped]) assert.deepEqual(await receipt(job.reply), pending);
  const withdrawal = await receipt({ room: stopped.room, withdraw: stopped.root.id });
  assert.equal(withdrawal.withdrawal, "pending");
  assert.equal((await receipt({ room: "other", message: request("Hello") })).stage, "replied");
  assert.equal(seen("reply", "other")[0].text, "Hello from the library!");
  console.log("Competing reply:", rival.disposition, "· other room:", seen("reply", "other")[0].text);

  // Kill the Router again before any Worker can return. The new host revokes
  // one membership and shortens the TTL below the age of the oldest request.
  const url = await boot(true);
  assert.deepEqual(await receipt({ ...main.reply, lookup: true }), pending);
  assert.equal(seen("resume").length, 0);
  const proposals = seen("proposal").length;
  await connect(url);
  const report = await detail(main.room, "verified");
  assert.equal(report.conclusion, "Open 10–4");
  const counts = {
    questionDeliveries: seen("needs_input", main.room).length,
    questionsConfirmed: main.confirmed.timeline.filter(t => t.kind === "question").length,
    inputUpdates: report.timeline.filter(t => t.kind === "input" && t.version === 2).length,
    workerConfirmations: report.timeline.filter(t => t.kind === "accepted" && t.version === 2).length,
    continuations: seen("resume").length, verifications: seen("verify").length,
    verifiedReports: report.timeline.filter(t => t.kind === "verified").length,
    reportDeliveries: seen("digest", main.room).length,
    deliveriesConfirmed: report.timeline.filter(t => t.kind === "delivered").length,
    proposalsOnRecovery: seen("proposal").length - proposals,
  };
  assert.equal(counts.proposalsOnRecovery, 0);
  for (const [key, value] of Object.entries(counts)) {
    if (key !== "proposalsOnRecovery") assert.equal(value, 1, key);
  }
  assert.equal(seen("resume")[0].attemptId, seen("execute")[0].attemptId);
  assert.equal(seen("resume")[0].text, "Sunday");
  console.log(report.conclusion, JSON.stringify(counts));

  const adopted = await receipt({ ...main.reply, lookup: true });
  assert.equal(adopted.taskId, main.taskId);
  assert.equal(adopted.stage, "routed");
  assert.equal(adopted.disposition, "duplicate");
  assert.deepEqual(await receipt(main.reply), adopted); // Replay only after verified delivery.
  assert.equal((await receipt({ room: main.room, message: request("Sunday", main.reply.message.inReplyTo) })).disposition, "withheld");
  for (const job of [expired, revoked, stopped]) {
    assert.equal((await receipt({ ...job.reply, lookup: true })).taskId, undefined);
    assert.equal(seen("digest", job.room).length, 0);
  }
  const fresh = await ask("branch");
  const answer = { room: fresh.room, message: request("Saturday", fresh.reply.message.inReplyTo) };
  assert.equal((await receipt(answer)).disposition, "accepted_follow_up");
  assert.equal((await detail(fresh.room, "verified")).conclusion, "Open 9–5");
  assert.equal((await receipt({ ...answer, lookup: true })).taskId, fresh.taskId);
  assert.deepEqual(seen("resume").map(r => r.text), ["Sunday", "Saturday"]);
  assert.equal(seen("execute").length, 5);
  assert.equal(seen("verify").length, 2);
  assert.equal(seen("needs_input").length, 5);
  assert.equal(seen("digest").length, 2);
  assert.equal(seen("proposal").length, 6);
  console.log("Replay:", adopted.disposition, "· expired, withdrawn and revoked: no continuations · fresh Saturday: Open 9–5");
} finally {
  await stop();
  rmSync(cwd, { recursive: true, force: true });
}
