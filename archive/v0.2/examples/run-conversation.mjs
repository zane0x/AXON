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
import agent, { demo } from "./conversation.mjs";

const dir = mkdtempSync(join(tmpdir(), "axon-conversation-"));
const authToken = randomUUID(), workerId = "library-worker";
const signal = AbortSignal.timeout(15000);
const messages = [], replies = [], views = [], jobs = [];
demo.on("start", job => jobs.push(job));
let router, worker, seq = 0;

async function boot(deliveryId = "") {
  router = fork(new URL("../dist/cli/index.js", import.meta.url), [
    "router", "start", "--db", join(dir, "library.db"), "--port", "0", "--allow-worker", workerId,
    "--super-agent", fileURLToPath(new URL("./conversation.mjs", import.meta.url)),
  ], { stdio: ["ignore", "pipe", "inherit", "ipc"],
    env: { ...process.env, AXON_TOKEN: authToken, CATALOG_RECEIPT: deliveryId } });
  router.on("message", m => {
    messages.push(m);
    if (m.reply) replies.push(m.reply);
    if (m.view) views.push(m.view);
  });
  const [line] = await once(createInterface({ input: router.stdout }), "line", { signal });
  const { event, url: routerUrl } = JSON.parse(line);
  assert.equal(event, "router_started");
  worker = agent.worker({ workerId, routerUrl, authToken, autoReconnect: false });
  await worker.connect();
}
async function stop() {
  await worker?.stop();
  if (!router || router.exitCode !== null || router.signalCode) return;
  const closed = once(router, "exit");
  router.kill("SIGTERM");
  await closed;
}
async function until(check) {
  let value;
  while (!(value = await check())) await delay(10, undefined, { signal });
  return value;
}
async function call(op, fields = {}) {
  const id = ++seq;
  router.send({ seq: id, op, ...fields });
  return (await until(() => messages.find(m => m.seq === id))).result;
}
const request = (id, text, inReplyTo) => ({ id, text, kind: "request", conversationRef: "A",
  occurredAt: new Date().toISOString(), ...(inReplyTo && { inReplyTo }) });
const submit = message => call("submit", { message });
async function turn(message, kind) {
  console.log("A < " + message.text);
  const next = replies.length;
  const result = await submit(message);
  if (kind === "needs_input" || kind === "result_ready") assert.ok(result.taskId, result.reason);
  else assert.equal(result.stage, kind === "clarify" ? "uncertain" : "replied", result.reason);
  const reply = await until(() => replies[next]);
  assert.equal(reply.kind, kind);
  assert.equal(reply.conversationRef, "A");
  if (reply.taskId) assert.equal(result.taskId, reply.taskId);
  else {
    assert.equal(result.taskId, undefined);
    if (kind !== "clarify") assert.equal(result.deliveryId, reply.deliveryId);
  }
  console.log("A > " + (reply.text ?? reply.prompt ?? reply.conclusion));
  return reply;
}

try {
  await boot();
  await turn(request("hello", "Hello"), "reply");
  const find = request("find", "Find books");
  const topic = await turn(find, "clarify");
  assert.equal((await submit(request("premature", "Nature", topic.deliveryId))).taskId, undefined);
  assert.equal(jobs.length, 0);
  await stop();
  const before = messages.length;
  await boot(topic.deliveryId);
  await until(() => messages.slice(before).some(m => m.probe === topic.deliveryId));
  const confirmed = await call("lookup", { message: find });
  assert.equal(confirmed.stage, "replied");
  assert.equal(confirmed.deliveryId, topic.deliveryId);
  assert.equal((await submit(find)).taskId, undefined);
  assert.equal(replies.length, 2);
  console.log("Restart confirmed the lost receipt. No repeat question or job.");

  const nature = request("nature", "Nature", topic.deliveryId);
  assert.equal((await submit({ ...nature, id: "other", conversationRef: "B" })).taskId, undefined);
  const shelf = await turn(nature, "needs_input");
  assert.deepEqual(views.at(-1).clarification, { request: find.text, question: topic.text });
  const progress = "What is blocked?";
  const waiting = await turn(request("status", progress), "progress");
  assert.equal(views.at(-1).openCandidateCount, 1);
  assert.ok(waiting.text.includes("execute") && waiting.text.includes(shelf.prompt));

  const count = await turn(request("count", "Count books"), "needs_input");
  const choice = await turn(request("both", progress), "choose");
  assert.equal(views.at(-1).openCandidateCount, 2);
  assert.ok(choice.text.includes("1. Nature books") && choice.text.includes("2. Count books"));
  const number = "1";
  const chosen = await turn(request("pick", number, choice.deliveryId), "progress");
  assert.equal(views.at(-1).selectionCount, 2);
  assert.equal(chosen.text, waiting.text);

  // Quote each original Worker notification, even after several intervening turns.
  assert.deepEqual(views.map(view => view.text), ["Hello", find.text, nature.text, progress, "Count books", progress, number]);
  const proposals = views.length;
  for (const [question, input, expected] of [[shelf, "East", "Rivers, Sky"], [count, "West", "1"]]) {
    const result = await turn(request(input, input, question.deliveryId), "result_ready");
    assert.equal(result.taskId, question.taskId);
    assert.equal(result.attemptId, question.attemptId);
    assert.equal(result.inputVersion, 2);
    assert.equal(result.conclusion, expected);
    const report = await call("report", { taskId: result.taskId });
    assert.equal(report.conclusion, expected);
    assert.equal(report.deliveryId, result.deliveryId);
  }
  assert.deepEqual(jobs.map(job => job.request), ["Find books\nNature", "Count books"]);
  assert.deepEqual(jobs[0].clarification, { request: find.text, answer: nature.text });
  assert.equal(views.length, proposals);
  console.log("Both answers reached the original attempts without another proposal.");

  assert.equal((await submit(request("late", "West", shelf.deliveryId))).taskId, undefined);
  await call("revoke");
  assert.equal((await submit(request("after", progress))).deliveryId, undefined);
  assert.equal(await call("report", { taskId: shelf.taskId }), undefined);
  assert.equal(views.length, proposals);
  assert.equal(replies.length, 9);
  console.log("Stale answer ignored. Revoked membership blocked progress and reports.");
} finally {
  await stop();
  rmSync(dir, { recursive: true, force: true });
}
