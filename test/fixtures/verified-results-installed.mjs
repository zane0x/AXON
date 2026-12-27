import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { setTimeout as sleep } from "node:timers/promises";
import { WorkerClient } from "axon/worker-sdk";

async function until(check) {
  for (let i = 0; i < 500; i++) {
    if (await check()) return;
    await sleep(10);
  }
  throw new Error("Timed out waiting for " + check);
}

const expected = [];
async function exercise(url) {
  const api = async (route, body) => {
    const response = await fetch(url + "/api/v1/" + route, {
      headers: { authorization: "Bearer fixture", "content-type": "application/json" },
      ...(body && { method: "POST", body: JSON.stringify(body) }),
    });
    assert.ok(response.ok, route);
    return response.json();
  };
  const jobs = new Map(), results = new Map(), processed = new Set();
  const client = new WorkerClient({
    workerId: "sim-worker-1", routerUrl: url, authToken: "fixture", autoReconnect: false,
    adapter: {
      capabilities: { runtime: "catalog", resources: [], maxConcurrency: 3, supportsQuery: false,
        supportsResume: false, supportsCancel: false, supportsAppendInput: false, inputAckGranularity: "processed" },
      listActiveExecutions: () => [],
      async startAttempt(packet, callbacks) {
        jobs.set(packet.taskId, { packet, callbacks });
        return { accepted: true, executionHandle: packet.attemptId };
      },
    },
    hooks: {
      onBeforeSend(m) { if (m.type === "attempt.result") results.set(m.attemptId, m.messageId); },
      onBeforeReceive(m) { if (m.type === "message.ack" && m.stage === "processed") processed.add(m.targetMessageId); },
    },
  });
  async function finish({ packet: p, callbacks }) {
    expected.push({ received: `result:${p.attemptId}:verified:v1`, item: p.goal });
    await callbacks.deliverResult({ inputVersion: 1, conclusion: p.goal, artifacts: [], unresolved: [],
      evidence: [{ id: p.goal, kind: "entry", source: "catalog", excerpt: "record" }] });
    // Enqueueing a result can finish before the Router finishes its flush.
    await until(() => processed.has(results.get(p.attemptId)));
  }
  try {
    await client.connect();
    for (const mode of ["serial", "immediate", "delayed"]) {
      const batch = [];
      for (const item of ["a", "b", "c"]) {
        const { taskId } = await api("events", { source: "catalog", kind: "catalog.lookup",
          payload: { item: mode + "-" + item } });
        await until(async () => (await api("tasks/" + taskId)).task.status === "RUNNING");
        batch.push(jobs.get(taskId));
      }
      if (mode === "serial") {
        for (const job of batch) await finish(job);
      } else await Promise.all(batch.map(finish));
      for (const { packet } of batch) {
        const { task, notifications } = await api("tasks/" + packet.taskId);
        assert.equal(task.status, "COMPLETED");
        assert.deepEqual(notifications.map(n => [n.kind, n.status, n.idempotencyKey]),
          [["result_ready", "sent", `result:${packet.attemptId}:verified:v1`]]);
      }
    }
  } finally { await client.stop(); }
}

async function boot(restart) {
  const child = spawn("./node_modules/.bin/axon", ["router", "start", "--db", "verified.db", "--port", "0",
    "--token", "fixture", "--plugin", "./verified-catalog.mjs"], { stdio: ["ignore", "pipe", "inherit"] });
  const closed = once(child, "close");
  let output = "";
  child.stdout.on("data", chunk => { output += chunk; });
  const started = () => output.split("\n").find(line => line.includes("router_started"));
  try {
    await until(() => started() || child.exitCode !== null);
    assert.ok(started(), output);
    const { url } = JSON.parse(started());
    if (restart) {
      const response = await fetch(url + "/api/v1/tasks", { headers: { authorization: "Bearer fixture" } });
      assert.ok(response.ok);
      const { tasks } = await response.json();
      assert.equal(tasks.filter(task => task.status === "COMPLETED").length, 9);
    } else await exercise(url);
  } finally {
    if (child.exitCode === null) child.kill("SIGTERM");
    await closed;
  }
  assert.equal(child.exitCode, 0);
  return output.trim().split("\n").map(line => JSON.parse(line));
}

const lines = await boot(false);
const replay = await boot(true);
const received = lines.filter(line => line.received);
const byItem = (a, b) => a.item.localeCompare(b.item);
assert.equal(new Set(expected.map(e => e.received)).size, 9);
assert.deepEqual(received.sort(byItem), expected.sort(byItem));
assert.deepEqual(lines.filter(line => line.notification).map(n => n.summary).sort(), expected.map(e => e.item));
assert.deepEqual(replay.filter(line => line.notification || line.received), []);
console.log("verified results ok");
