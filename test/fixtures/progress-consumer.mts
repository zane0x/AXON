import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { once } from "node:events";
import fs from "node:fs";
import { setTimeout as sleep } from "node:timers/promises";
import { promisify } from "node:util";
import type { ProgressCheckpoint, ProgressDetail, ProgressObservation } from "axon/sdk";
import { WorkerClient, type WorkerExecutionCallbacks } from "axon/worker-sdk";

const token = "fixture-secret";
const scope = "catalog-reader-r1";
const example = "node_modules/axon/examples/observe-progress.mjs";
async function until(test: () => boolean | Promise<boolean>) {
  for (let i = 0; i < 800; i++) {
    if (await test()) return;
    await sleep(10);
  }
  throw new Error("Expected Worker or Router state was not observed");
}

const cli = spawn("./node_modules/.bin/axon", ["router", "start", "--db", "catalog-progress.db",
  "--port", "0", "--token", token, "--plugin", "./compiled/progress-catalog.mjs"],
  { stdio: ["ignore", "pipe", "inherit"] });
const closed = once(cli, "close");
let output = "";
cli.stdout.on("data", chunk => { output += chunk; });
const started = () => output.split("\n").find(line => line.includes("router_started"));

try {
  await until(() => !!started() || cli.exitCode !== null);
  assert.ok(started(), output);
  const { url } = JSON.parse(started()!) as { url: string };
  const { serverInstanceId } = await (await fetch(url + "/health")).json() as { serverInstanceId: string };
  async function api(path: string, body?: object) {
    const res = await fetch(url + "/api/v1/" + path, {
      headers: { authorization: "Bearer " + token, "content-type": "application/json" },
      ...(body && { method: "POST", body: JSON.stringify(body) }),
    });
    assert.ok(res.ok);
    return res.json();
  }

  const jobs = new Map<string, { attemptId: string; callbacks: WorkerExecutionCallbacks }>();
  const heartbeats = new Set<string>();
  const worker = new WorkerClient({
    workerId: "sim-worker-1", routerUrl: url, authToken: token, autoReconnect: false,
    hooks: {
      onBeforeSend(message) {
        if (message.type === "attempt.status" && message.kind === "heartbeat") heartbeats.add(message.taskId);
      },
    },
    adapter: {
      capabilities: { runtime: "catalog", resources: [], maxConcurrency: 4, supportsQuery: false,
        supportsResume: false, supportsCancel: false, supportsAppendInput: true, inputAckGranularity: "processed" },
      listActiveExecutions: () => [],
      async startAttempt(packet, callbacks) {
        jobs.set(packet.taskId, { attemptId: packet.attemptId, callbacks });
        return { accepted: true, executionHandle: "opaque-" + packet.attemptId };
      },
      async appendInput() { return { stage: "processed" }; },
    },
  });
  async function task() {
    const { taskId } = await api("events", { source: "catalog", kind: "catalog.check", payload: {} }) as { taskId: string };
    const detail = async () => await api("tasks/" + taskId) as {
      task: ProgressDetail["task"]; attempts: NonNullable<ProgressDetail["attempt"]>[]; messages: unknown[];
    };
    await until(async () => (await detail()).task.status === "RUNNING");
    const { attemptId, callbacks } = jobs.get(taskId)!;
    return { taskId, attemptId, callbacks, detail };
  }
  // Every observation starts a completely new process with only caller-held JSON.
  async function observe(job: Awaited<ReturnType<typeof task>>, ids: string[] | null,
    previous?: ProgressCheckpoint | null, auth = token): Promise<ProgressObservation> {
    const { taskId, attemptId } = job;
    const catalog = ids && { scope, taskId, attemptId, inputVersion: 1, serverInstanceId,
      checkedIds: ids, observedAtMs: Date.now() };
    fs.writeFileSync("observation.json", JSON.stringify({
      scope, taskId, intervalMs: 1, heartbeatMaxAgeMs: 30000, catalog, previous,
    }));
    const { stdout, stderr } = await promisify(execFile)(process.execPath, [example, "observation.json"], {
      env: { ...process.env, AXON_ROUTER_URL: url, AXON_TOKEN: auth }, timeout: 6000,
    });
    assert.equal(stderr, "");
    assert.doesNotMatch(stdout, /fixture-secret|opaque-|untrusted|private-|tsk_|att_|catalog-reader|https?:/);
    assert.ok(stdout.length < 1024);
    return JSON.parse(stdout) as ProgressObservation;
  }

  let active: Awaited<ReturnType<typeof task>>;
  try {
    await worker.connect();
    const repeat = await task();
    active = await task();
    const waiting = await task();
    const idle = await task();
    const report = (checkpointId: string) => ({ checkpointId, summary: "untrusted status" });
    await repeat.callbacks.reportProgress(report("private-repeat"));
    await active.callbacks.reportProgress(report("private-one"));
    await waiting.callbacks.requestInput({ requestId: "ask", kind: "clarification", prompt: "private-question" });
    await until(async () => (await waiting.detail()).task.status === "WAITING_INPUT" &&
      (await repeat.detail()).attempts[0].lastCheckpointId === "private-repeat" &&
      (await active.detail()).attempts[0].lastCheckpointId === "private-one");
    const a = await observe(repeat, ["one"]);
    const b = await observe(active, ["one"]);
    const c = await observe(idle, []);
    assert.equal(a.progress, "first");
    const { task: { taskId, activeAttemptId, inputVersion, phase, status }, attempts: [attempt] } = await active.detail();
    const observedAtMs = Date.now();
    const detail: ProgressDetail = { authorized: true, scope, serverInstanceId, observedAtMs,
      task: { taskId, activeAttemptId, inputVersion, phase, status }, pendingInput: false, units: 2,
      attempt: { taskId: attempt.taskId, attemptId: attempt.attemptId, phase: attempt.phase, status: attempt.status,
        acceptedInputVersion: attempt.acceptedInputVersion, lastHeartbeatAt: attempt.lastHeartbeatAt,
        lastProgressAt: attempt.lastProgressAt, lastCheckpointId: attempt.lastCheckpointId } };
    fs.writeFileSync("snapshot.json", JSON.stringify({
      scope, taskId: active.taskId, intervalMs: 1, heartbeatMaxAgeMs: 30000, previous: b.state,
      snapshots: { health: { ok: true, observedAtMs, serverInstanceId }, detail },
    }));
    const snapshot = await promisify(execFile)(process.execPath, [example, "snapshot.json"], { env: {}, timeout: 6000 });
    assert.equal((JSON.parse(snapshot.stdout) as ProgressObservation).transition, "advanced");
    assert.doesNotMatch(snapshot.stdout, /opaque-|private-|catalog-reader|tsk_|att_/);
    const pause = await observe(waiting, []);
    assert.equal(pause.nextStep, "wait");
    const old = (await repeat.detail()).attempts[0].lastProgressAt;
    const oldHeartbeat = (await idle.detail()).attempts[0].lastHeartbeatAt;
    await until(async () => heartbeats.size === 4 && (await idle.detail()).attempts[0].lastHeartbeatAt !== oldHeartbeat);
    await repeat.callbacks.reportProgress(report("private-repeat"));
    await active.callbacks.reportProgress(report("private-two"));
    await until(async () => (await repeat.detail()).attempts[0].lastProgressAt !== old &&
      (await active.detail()).attempts[0].lastCheckpointId === "private-two");
    const review = await observe(repeat, ["one", "one"], a.state);
    assert.deepEqual([review.heartbeat, review.checkpoint, review.reportAdvanced, review.transition, review.nextStep],
      ["recent", "same", true, "review", "inspect_work"]);
    const unchanged = await observe(repeat, ["one"], review.state);
    assert.equal(unchanged.transition, "unchanged");
    const advanced = await observe(active, ["one", "two"], b.state);
    assert.deepEqual([advanced.progress, advanced.checkpoint, advanced.nextStep], ["advanced", "changed", "observe"]);
    assert.equal((await observe(idle, [], c.state)).transition, "review");
    assert.equal((await observe(repeat, ["one", "two"], unchanged.state)).transition, "recovered");
    assert.equal((await observe(repeat, null, a.state)).progress, "unknown");
    assert.equal((await observe(repeat, [], a.state, "denied")).state, null);
    assert.equal((await observe(waiting, [])).nextStep, "wait");
    assert.equal(output.split('"notification":"needs_input"').length - 1, 1);
    assert.equal(output.split('"notification":').length - 1, 1);
    await api("tasks/" + waiting.taskId + "/input", {
      content: "Available titles", substantive: false, replyToRequestId: "ask",
    });
    const resumed = await observe(waiting, [], pause.state);
    assert.deepEqual([resumed.transition, resumed.nextStep], ["first", "observe"]);
    assert.equal((await waiting.detail()).attempts.length, 1);
    assert.equal((await repeat.detail()).task.status, "RUNNING");
    assert.equal((await repeat.detail()).attempts.length, 1);
    assert.equal(jobs.size, 4);
    await api("tasks/" + repeat.taskId + "/input", { content: "Check a revised list", substantive: true });
    assert.equal((await observe(repeat, ["one"], a.state)).state, null);
    await api("tasks/" + idle.taskId + "/cancel", { reason: "stop" });
    assert.equal((await observe(idle, [], c.state)).state, null);
  } finally { await worker.stop(); }

  cli.kill("SIGTERM");
  assert.deepEqual(await closed, [0, null]);
  const offline = await observe(active, []);
  assert.deepEqual([offline.router, offline.progress, offline.nextStep], ["unavailable", "unknown", "check_router"]);
  console.log("external observation ok");
} finally {
  if (cli.exitCode === null && !cli.signalCode) cli.kill("SIGTERM");
  await closed;
}
