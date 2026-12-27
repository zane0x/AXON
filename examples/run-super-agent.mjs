import assert from "node:assert/strict";
import { fork } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import agent from "./super-agent.mjs";

// Local transport harness. Router and Worker run in different processes.
const dir = mkdtempSync(join(tmpdir(), "axon-catalog-"));
const token = randomUUID();
const cli = new URL("../dist/cli/index.js", import.meta.url);
const host = fileURLToPath(new URL("./super-agent.mjs", import.meta.url));
const workerId = "catalog-worker";
const messages = [];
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
  if (!worker) worker = agent.worker({ workerId, routerUrl: url, authToken: token, autoReconnect: false });
  else worker.setRouterUrl(url);
  await worker.connect();
  return url;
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

  await worker.disconnect();
  await stopRouter();
  const url = await boot();
  console.log("Router restarted. Same Worker, same request.");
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
  const detail = await fetch(url + "/api/v1/tasks/" + first.taskId, {
    headers: { authorization: "Bearer " + token },
  }).then(r => r.json());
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
  await worker?.stop();
  await stopRouter();
  rmSync(dir, { recursive: true, force: true });
}
