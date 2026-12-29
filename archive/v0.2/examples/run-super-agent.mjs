import assert from "node:assert/strict";
import { fork } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { setTimeout as delay } from "node:timers/promises";

// Local transport harness. Router and Worker run in different processes.
const dir = mkdtempSync(join(tmpdir(), "axon-catalog-"));
const token = randomUUID();
const cli = new URL("../dist/cli/index.js", import.meta.url);
const host = fileURLToPath(new URL("./super-agent.mjs", import.meta.url));
const workerId = "catalog-worker";
const messages = [], stages = [];
let child, worker, seq = 0;
const wait = async check => {
  const signal = AbortSignal.timeout(12000);
  while (!messages.some(check)) await once(child, "message", { signal });
  return messages.find(check);
};

async function boot() {
  child = fork(cli, ["router", "start", "--db", join(dir, "catalog.db"), "--port", "0",
    "--allow-worker", workerId, "--super-agent", host], {
    env: { ...process.env, AXON_TOKEN: token }, stdio: ["ignore", "pipe", "inherit", "ipc"],
  });
  child.on("message", message => messages.push(message));
  const lines = createInterface({ input: child.stdout });
  const [line] = await once(lines, "line", { signal: AbortSignal.timeout(12000) });
  const { event, url } = JSON.parse(line);
  assert.equal(event, "router_started");
  worker = fork(new URL("./catalog-worker.mjs", import.meta.url), [workerId, url], {
    env: { ...process.env, AXON_TOKEN: token },
  });
  worker.on("message", message => stages.push(message));
  const [ready] = await once(worker, "message", { signal: AbortSignal.timeout(12000) });
  assert.equal(ready.stage, "connected");
  return url;
}
async function stopWorker() {
  if (worker?.exitCode !== null || worker.signalCode) return;
  const closed = once(worker, "exit");
  worker.kill("SIGKILL");
  await closed;
}
async function detailFor(url, id) {
  return fetch(url + "/api/v1/tasks/" + id, {
    headers: { authorization: "Bearer " + token },
  }).then(r => r.json());
}
async function stopRouter() {
  if (child?.exitCode !== null) return;
  const closed = once(child, "exit");
  child.kill("SIGTERM");
  const [code] = await closed;
  assert.equal(code, 0);
}
async function send(message) {
  const id = ++seq;
  child.send({ seq: id, message: { occurredAt: "2026-01-01T00:00:00Z", kind: "request", ...message } });
  return (await wait(m => m.seq === id)).result;
}
async function replyFor(taskId, kind, ref) {
  const { reply } = await wait(m => m.reply?.taskId === taskId && m.reply.kind === kind);
  assert.equal(reply.conversationRef, ref);
  console.log(ref + " > " + (reply.prompt ?? reply.conclusion));
  return reply;
}

try {
  await boot();
  const request = { conversationRef: "desk", id: "one", text: "list" };
  assert.equal((await send({ ...request, id: "note", kind: "observation" })).disposition, "observed");
  console.log("desk < list");
  const first = await send(request);
  assert.equal(first.disposition, "accepted");
  const question = await replyFor(first.taskId, "needs_input", "desk");
  console.log("shelf < red");
  const other = await send({ conversationRef: "shelf", id: "two", text: "red" });
  const red = await replyFor(other.taskId, "result_ready", "shelf");
  assert.equal(red.conclusion, "Clay");

  const old = [child.pid, worker.pid];
  await stopWorker();
  await stopRouter();
  const url = await boot();
  assert.notEqual(child.pid, old[0]);
  assert.notEqual(worker.pid, old[1]);
  // A prompt answer can hide a second dispatch. Let reconnect settle first.
  await delay(1600);
  const waiting = await detailFor(url, first.taskId);
  assert.equal(waiting.attempts.length, 1);
  assert.equal(waiting.attempts[0].attemptId, question.attemptId);
  assert.equal(waiting.attempts[0].status, "WAITING_INPUT");
  assert.equal(waiting.task.inputVersion, 1);
  assert.equal(messages.filter(m => m.reply?.kind === "needs_input").length, 1);
  assert.equal((await send(request)).disposition, "duplicate");
  console.log("Fresh Router and Worker. One question still waiting after 1600 ms.");
  const correction = { conversationRef: "desk", id: "three", kind: "correction", replyTo: "one", text: "blue" };
  console.log("desk < blue");
  const updated = await send(correction);
  assert.equal(updated.disposition, "accepted_follow_up");
  assert.equal(updated.taskId, first.taskId);
  const blue = await replyFor(first.taskId, "result_ready", "desk");
  assert.equal(blue.attemptId, question.attemptId);
  assert.equal(blue.inputVersion, 2);
  assert.equal(blue.conclusion, process.env.EXTRA_BOOK === "yes" ? "Lakes, Rivers, Sky" : "Rivers, Sky");
  assert.equal((await send(request)).disposition, "duplicate");
  const detail = await detailFor(url, first.taskId);
  assert.deepEqual(stages.filter(m => m.taskId === first.taskId).map(m => m.stage), ["read", "resume"]);
  console.log("One catalog read, one resume.");
  assert.equal(detail.task.status, "COMPLETED");
  assert.equal(detail.attempts.length, 1);
  assert.equal(detail.artifacts.length, 1);
  assert.equal(decodeURIComponent(detail.artifacts[0].uri.split(",")[1]), blue.conclusion);
  assert.equal(detail.attempts[0].acceptedInputVersion, 2);
  assert.ok(detail.messages.some(m => m.msgType === "message.ack" &&
    JSON.parse(m.payloadJson).stage === "processed" && JSON.parse(m.payloadJson).inputVersion === 2));
  assert.equal(messages.filter(m => m.reply).length, 3);
  console.log("Verified v2 on the original attempt. Replay produced no extra reply.");
} finally {
  await stopWorker();
  await stopRouter();
  rmSync(dir, { recursive: true, force: true });
}
