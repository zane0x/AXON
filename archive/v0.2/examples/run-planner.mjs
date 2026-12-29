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
import agent, { demo } from "./planner.mjs";

const dir = mkdtempSync(join(tmpdir(), "axon-planner-"));
const authToken = randomUUID(), workerId = "books-worker";
const router = fork(new URL("../dist/cli/index.js", import.meta.url), [
  "router", "start", "--db", join(dir, "catalog.db"), "--port", "0", "--allow-worker", workerId,
  "--super-agent", fileURLToPath(new URL("./planner.mjs", import.meta.url)),
  "--super-agent-verifier", "operator-verifier", "--super-agent-verifier-revision", "v1",
], { env: { ...process.env, AXON_TOKEN: authToken }, stdio: ["ignore", "pipe", "inherit", "ipc"] });

const messages = [], plans = [], runs = [], late = [];
router.on("message", m => messages.push(m));
demo.on("plan", job => plans.push(job));
demo.on("execute", run => runs.push(run));
demo.on("late", titles => late.push(titles));
const signal = AbortSignal.timeout(12000);
async function until(check) {
  let match;
  while (!(match = await check())) await delay(10, undefined, { signal });
  return match;
}
async function send(id, conversationRef, text, replyTo) {
  console.log(conversationRef + " < " + text);
  router.send({ id, conversationRef, text, replyTo, kind: replyTo ? "correction" : "request",
    occurredAt: "2026-01-01T00:00:00Z" });
  const result = await until(() => messages.find(m => m.id === id)?.result);
  assert.equal(result.disposition, replyTo ? "accepted_follow_up" : "accepted");
  return result.taskId;
}
const reply = taskId => until(() => messages.find(m => m.reply?.taskId === taskId)?.reply);

let worker;
try {
  const [line] = await once(createInterface({ input: router.stdout }), "line", { signal });
  const { event, url: routerUrl } = JSON.parse(line);
  assert.equal(event, "router_started");
  worker = agent.worker({ workerId, routerUrl, authToken, autoReconnect: false });
  await worker.connect();

  const words = ["list the books", "exclude shelf B in every later format", "give me only the count"];
  const taskId = await send("one", "desk", words[0]);
  const detail = () => fetch(routerUrl + "/api/v1/tasks/" + taskId, {
    headers: { authorization: "Bearer " + authToken }, signal,
  }).then(r => r.json());
  const execution = version => until(() => runs.find(r => r.job.taskId === taskId && r.job.inputVersion === version));
  const first = await execution(1);
  assert.equal(first.job.goal, "List books");
  assert.deepEqual(first.job.steps, ["list titles"]);
  console.log("v1 held: " + first.job.goal + " / " + first.job.steps.join(", "));

  const other = await reply(await send("two", "shelf", "list shelf A"));
  assert.equal(first.signal.aborted, false);
  assert.equal(other.conversationRef, "shelf");
  assert.equal(other.conclusion, "Rivers");
  console.log("shelf > " + other.conclusion);

  assert.equal(await send("three", "desk", words[1], "one"), taskId);
  const second = await execution(2);
  await until(async () => (await detail()).attempts[0].acceptedInputVersion === 2);
  await worker.disconnect();
  await worker.connect();
  await until(async () => (await detail()).task.status === "RUNNING");
  console.log("Worker reconnected on v2.");
  assert.equal(await send("four", "desk", words[2], "one"), taskId);
  const third = await execution(3);
  assert.equal(first.attemptId, second.attemptId);
  assert.equal(second.attemptId, third.attemptId);
  assert.ok(first.signal.aborted && second.signal.aborted && !third.signal.aborted);
  demo.emit("release");

  const answer = await reply(taskId);
  const { task, attempts, artifacts, reworkBudget } = await detail();
  assert.deepEqual(late, ["Rivers, Clay, Sky", "Rivers, Sky"]);
  assert.equal(task.status, "COMPLETED");
  assert.deepEqual(JSON.parse(task.authScopeJson), {
    mode: "read_only", allowedResources: ["books"], allowedActions: [], forbiddenActions: [],
  });
  const history = words.map((input, i) => ({ input, inputVersion: i + 1 }));
  const mandate = { taskId, request: words[0], input: words[2], inputVersion: 3, scope: "books", history };
  assert.deepEqual(plans.filter(p => p.taskId === taskId), history.map(({ input, inputVersion }) =>
    ({ ...mandate, input, inputVersion, history: history.slice(0, inputVersion) })));
  const latest = { ...mandate, goal: "Count books", steps: ["exclude shelf B", "count"] };
  const repair = { ...latest, reworkInstructions: "Apply the shelf filter before counting." };
  const jobs = runs.filter(r => r.job.taskId === taskId).map(r => r.job);
  assert.deepEqual(jobs.slice(2), [latest, repair]);
  const checks = messages.filter(m => m.job?.taskId === taskId);
  assert.deepEqual(checks.map(m => m.job), [latest, latest, repair, repair]);
  assert.deepEqual(checks.map(m => [m.stage, m.text]), [
    ["preflight", "3"], ["verify", "3"], ["preflight", "2"], ["verify", "2"],
  ]);
  console.log("v3 executed and checked: " + third.job.goal + " / " + third.job.steps.join(", "));
  assert.equal(reworkBudget.used, 1);
  assert.equal(artifacts.length, 2);
  const reports = attempts.map(a => {
    const artifact = artifacts.find(row => row.attemptId === a.attemptId);
    const result = JSON.parse(a.resultJson);
    assert.equal(result.artifacts[0].uri, artifact.uri);
    assert.equal(result.conclusion, decodeURIComponent(artifact.uri.split(",")[1]));
    return [a.acceptedInputVersion, result.conclusion, JSON.parse(a.verificationJson).status];
  });
  assert.deepEqual(reports, [[3, "3", "rejected"], [3, "2", "verified"]]);
  console.log("Late titles ignored. Count " + reports[0][1] + " rejected. One repair verified count " + reports[1][1] + ".");
  assert.equal(answer.attemptId, attempts[1].attemptId);
  assert.equal(answer.inputVersion, 3);
  assert.equal(answer.kind, "result_ready");
  assert.equal(answer.conversationRef, "desk");
  assert.equal(answer.conclusion, "2");
  assert.deepEqual(messages.filter(m => m.reply).map(m => m.reply), [other, answer]);
  console.log("desk > " + answer.conclusion);
} finally {
  await worker?.stop();
  if (router.exitCode === null && !router.signalCode) {
    const closed = once(router, "exit");
    router.kill("SIGTERM");
    await closed;
  }
  rmSync(dir, { recursive: true, force: true });
}
