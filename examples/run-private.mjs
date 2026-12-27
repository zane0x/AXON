import assert from "node:assert/strict";
import { fork, spawnSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";

const dir = mkdtempSync(join(tmpdir(), "axon-private-"));
const hostFile = fileURLToPath(new URL("./private-host.mjs", import.meta.url));
const workerFile = fileURLToPath(new URL("./private-worker.mjs", import.meta.url));
const AXON_TOKEN = randomUUID(), signal = AbortSignal.timeout(15000);
const hostEnv = { AXON_TOKEN, CATALOG_READER: "reader" };
const workerEnv = scope => ({ AXON_TOKEN, CATALOG_SCOPE: scope });
const workers = [], events = [], replies = [], receipts = [];
let router, url;

async function until(check) {
  while (!check()) await delay(10, undefined, { signal });
}
async function boot(revoked = false) {
  router = fork(new URL("../dist/cli/index.js", import.meta.url), [
    "router", "start", "--db", "library.db", "--port", "0", "--super-agent", hostFile,
    "--allow-worker", "reader-east", "--allow-worker", "reader-west",
  ], { cwd: join(dir, "host"), execArgv: [], stdio: ["ignore", "pipe", "inherit", "ipc"],
    env: { ...hostEnv, REVOKE_WEST: revoked ? "yes" : "no" } });
  router.on("message", message => {
    if (message.reply) {
      replies.push(message.reply);
      console.log(message.reply.conversationRef + " > " + message.reply.text);
    } else receipts.push(message);
  });
  const [line] = await once(createInterface({ input: router.stdout }), "line", { signal });
  const start = JSON.parse(line);
  assert.equal(start.event, "router_started");
  url = start.url;
}
async function startWorker(scope, revision = "v1") {
  const worker = fork(workerFile, ["reader-" + scope, url, revision], {
    cwd: join(dir, scope), env: workerEnv(scope), execArgv: [], stdio: ["ignore", "ignore", "inherit", "ipc"],
  });
  workers.push(worker);
  let connected = false;
  worker.on("message", m => {
    if (m.stage === "connected") connected = true;
    else events.push({ scope, revision, ...m });
  });
  await until(() => connected);
  return worker;
}
async function stop(child, how) {
  if (!child || child.exitCode !== null || child.signalCode) return;
  const closed = once(child, "exit");
  child.kill(how);
  await closed;
}
async function shutdown() {
  await Promise.all(workers.map(worker => stop(worker, "SIGKILL")));
  await stop(router, "SIGTERM");
}

const request = (id, conversationRef, text, inReplyTo) =>
  ({ id, conversationRef, text, inReplyTo, kind: "request", occurredAt: new Date().toISOString() });
async function submit(message, expected) {
  router.send(message);
  await until(() => receipts.length);
  const { id, disposition } = receipts.shift();
  assert.equal(id, message.id);
  assert.equal(disposition, expected);
}
async function reply(conversationRef, kind) {
  await until(() => replies.length);
  const response = replies.shift();
  assert.equal(response.conversationRef, conversationRef);
  assert.equal(response.kind, kind);
  return response;
}
async function progress(id, question) {
  await submit(request(id, question.conversationRef, "Progress?"), "observed");
  const status = await reply(question.conversationRef, "progress");
  assert.ok(status.text.includes("waiting for input") && status.text.includes(question.text));
}

try {
  for (const name of ["host", "east", "west"]) mkdirSync(join(dir, name));
  writeFileSync(join(dir, "east", "catalog.txt"), "Rivers\nSky\n");
  writeFileSync(join(dir, "west", "catalog.txt"), "Clay\nStone\nPearl\n");
  for (const [file, env, error] of [[hostFile, workerEnv("east"), "Router-only"], [workerFile, hostEnv, "Worker-only"]]) {
    const wrongRole = spawnSync(process.execPath, [file], { env, cwd: dir, encoding: "utf8", timeout: 3000 });
    assert.equal(wrongRole.status, 1);
    assert.ok(wrongRole.stderr.includes(error + " catalog module"));
  }

  await boot();
  const obsolete = await startWorker("east", "v0");
  await startWorker("west");
  const find = request("find-east", "desk", "Find a book");
  await submit(find, "accepted");
  await submit(request("find-west", "shelf", find.text), "accepted");
  const shelf = await reply("shelf", "needs_input");
  assert.equal(shelf.text, "Which book number (1–3)?");
  await progress("check-west", shelf);
  await stop(obsolete, "SIGKILL");
  assert.ok(events.every(e => e.scope === "west"));
  console.log("Obsolete v0 Worker stayed idle.");

  await startWorker("east");
  const desk = await reply("desk", "needs_input");
  assert.equal(desk.text, "Which book number (1–2)?");
  await progress("check-east", desk);
  await submit(request("wrong-room", "desk", "1", shelf.deliveryId), "unavailable");
  assert.equal(replies.length, 0);
  await shutdown();

  // Replace both processes. The answer must use the saved catalog, even if the file changes.
  writeFileSync(join(dir, "east", "catalog.txt"), "Changed\nReplaced\n");
  await boot(true);
  await Promise.all([startWorker("east"), startWorker("west")]);
  await submit(find, "duplicate");
  await progress("check-restored", desk);
  await submit(request("blocked", "shelf", "Progress?"), "denied");
  await submit(request("blocked-answer", "shelf", "2", shelf.deliveryId), "withheld");
  assert.equal(replies.length, 0);
  console.log("Revoked room withheld progress and the quoted answer.");

  const answer = request("answer", "desk", "2", desk.deliveryId);
  await submit(answer, "accepted_follow_up");
  assert.equal((await reply("desk", "result_ready")).text, "Sky");
  await submit(answer, "unavailable");
  await submit(request("after", "desk", "Progress?"), "observed");
  assert.match((await reply("desk", "progress")).text, /No active tasks/);
  await shutdown();
  assert.equal(replies.length, 0);
  assert.deepEqual(events, [
    { scope: "west", revision: "v1", stage: "plan" },
    { scope: "west", revision: "v1", stage: "read", count: 3 },
    { scope: "east", revision: "v1", stage: "plan" },
    { scope: "east", revision: "v1", stage: "read", count: 2 },
    { scope: "east", revision: "v1", stage: "resume" },
  ]);
  console.log("Two plans, two file reads, one resume and one verified result.");
} finally {
  await shutdown();
  rmSync(dir, { recursive: true, force: true });
}
