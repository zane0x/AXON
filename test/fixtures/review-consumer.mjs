import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import fs from "node:fs";
import { setTimeout as sleep } from "node:timers/promises";
import { WorkerClient } from "axon/worker-sdk";
import { exerciseUpdates, recoveredUpdates } from "./updated-consumer.mjs";

fs.writeFileSync("review.log", "");
const log = () => fs.readFileSync("review.log", "utf8").split("\n").filter(Boolean).map(line => JSON.parse(line));
const delivered = id => log().filter(entry => entry.sink && entry.body.taskId === id);
async function until(check) {
  for (let i = 0; i < 400; i++) {
    if (await check()) return;
    await sleep(10);
  }
  throw new Error("Timed out waiting for " + check);
}

const ids = {};
async function exercise(url, api, updates) {
  const jobs = new Map(), results = new Map(), processed = new Set();
  const changes = [], missing = new Set();
  const client = new WorkerClient({
    workerId: "sim-worker-1", routerUrl: url, authToken: "fixture", autoReconnect: false,
    adapter: {
      capabilities: { runtime: "catalog", resources: [], maxConcurrency: 3, supportsQuery: false,
        supportsResume: false, supportsCancel: false, supportsAppendInput: updates, inputAckGranularity: "processed" },
      listActiveExecutions: () => [],
      async appendInput(change) {
        changes.push(change);
        return { stage: jobs.get(change.attemptId).stages?.[change.inputVersion] ?? "processed" };
      },
      async startAttempt(packet, callbacks) {
        jobs.set(packet.attemptId, { packet, callbacks });
        return { accepted: true, executionHandle: packet.attemptId };
      },
    },
    hooks: {
      onBeforeSend(m) {
        if (m.type === "attempt.result") results.set(m.attemptId, m.messageId);
        if (m.type === "message.ack" && missing.has(m.attemptId) && m.inputVersion === 2) return false;
      },
      onBeforeReceive(m) { if (m.type === "message.ack" && m.stage === "processed") processed.add(m.targetMessageId); },
    },
  });
  try {
    await client.connect();
    if (updates) return await exerciseUpdates({ api, until, delivered, log, jobs, results, processed, changes, missing });
    for (const t of (await api("tasks")).tasks) ids[t.goal] = t.taskId;
    assert.equal(Object.keys(ids).length, 3);
    for (const list of [...Object.keys(ids), "first", "fixed", "wrong", "cancel", "replace", "legacy"]) {
      const bound = list.startsWith("private-");
      const id = ids[list] ??= (await api("events", { source: "catalog", kind: "catalog.count", payload: { list } })).taskId;
      const detail = () => api("tasks/" + id);
      const correct = list.endsWith("first"), fixed = list.endsWith("fixed"), legacy = list === "legacy";
      const runs = correct || legacy ? 1 : 2;
      for (let i = 0; i < runs; i++) {
        await until(async () => (await detail()).task.status === "RUNNING");
        const { activeAttemptId } = (await detail()).task;
        const { packet, callbacks } = jobs.get(activeAttemptId);
        assert.equal(packet.goal, list);
        assert.equal(packet.inputVersion, 1);
        assert.equal(packet.context.reworkInstructions, i ? "Count only entries marked available." : undefined);
        assert.doesNotMatch(JSON.stringify(packet), /opaque-/);
        await callbacks.deliverResult({ inputVersion: 1, conclusion: correct || (i && fixed) ? "2" : "3",
          metadata: { verified: true }, artifacts: [], unresolved: [],
          evidence: [{ id: "list", kind: "entry", source: "catalog", excerpt: "available titles" }] });
        await until(() => processed.has(results.get(activeAttemptId)));
        if (i + 1 < runs) assert.deepEqual(delivered(id), []);
      }
      const { task, attempts, reworkBudget } = await detail();
      const ok = correct || fixed;
      assert.equal(task.status, ok ? "COMPLETED" : "VERIFYING");
      assert.equal(task.activeAttemptId, null);
      assert.equal(task.pendingInputRequestJson, null);
      assert.equal(attempts.length, runs);
      assert.deepEqual(reworkBudget, { used: runs - 1, remaining: 2 - runs, blockers: runs === 2 ? ["rework_budget_exhausted"] : [] });
      if (legacy) { assert.deepEqual(delivered(id), []); continue; }
      assert.deepEqual(delivered(id).map(m => m.sink).sort(), bound ? ["exclusive"] : ok ? ["backup", "primary"] : ["primary"]);
      for (const { body } of delivered(id)) {
        assert.equal(body.kind, ok ? "result_ready" : "review_required");
        assert.equal(body.attemptId, attempts.at(-1).attemptId);
        if (bound) assert.equal(body.conversationRef, "opaque-" + list);
        if (ok) assert.equal(body.summary, list + " has 2 available titles.");
        else {
          assert.equal(body.summary, "The count for " + list + " still disagrees after one correction.");
          assert.deepEqual(body.review, { reason: "rework_budget_exhausted", inputVersion: 1, used: 1, remaining: 0,
            prompt: "Please check the list and decide whether to revise the selection or stop." });
          assert.ok(!("requestId" in body) && !("conclusion" in body));
        }
      }
      if (!bound && !ok) assert.ok(log().some(m => m.unavailable === id));
    }
    await api("tasks/" + ids.cancel + "/cancel", { reason: "Stop" });
    await api("tasks/" + ids.replace + "/input", { content: "Use a different list", substantive: true });
    assert.equal((await api("tasks/" + ids.cancel)).task.status, "CANCELLED");
    assert.equal((await api("tasks/" + ids.replace)).task.inputVersion, 2);
    assert.equal(jobs.size, 15);
  } finally { await client.stop(); }
}

async function boot(mode, updates = false) {
  const name = updates ? "updated" : "review";
  const plugin = "./" + name + "-catalog.mjs";
  fs.writeFileSync("review-channels.mjs", 'export { channels as default } from "' + plugin + '";');
  fs.writeFileSync("principals.json", JSON.stringify([[plugin, "catalog-checker", "r1"]]));
  const child = spawn(process.argv[2], ["router", "start", "--db", name + ".db", "--port", "0",
    "--token", "fixture", "--plugin", plugin, "--plugin-principals", "./principals.json",
    "--return-channels", "./review-channels.mjs"],
    { env: { ...process.env, REVIEW_MODE: mode }, stdio: ["ignore", "pipe", "pipe"] });
  const closed = once(child, "close");
  let output = "";
  for (const stream of [child.stdout, child.stderr]) stream.on("data", chunk => { output += chunk; });
  const started = () => output.split("\n").find(line => line.includes("router_started"));
  try {
    await until(() => started() || child.exitCode !== null);
    assert.ok(started(), output);
    const { url } = JSON.parse(started());
    const api = async (route, body) => {
      const response = await fetch(url + "/api/v1/" + route, {
        headers: { authorization: "Bearer fixture", "content-type": "application/json" },
        ...(body && { method: "POST", body: JSON.stringify(body) }),
      });
      assert.ok(response.ok, route + " " + response.status);
      return response.json();
    };
    if (mode === "first") await exercise(url, api, updates);
    else if (updates) await recoveredUpdates({ api, until, delivered, log });
    else {
      await until(() => delivered(ids.wrong).length >= 2);
      for (const list of ["wrong", "cancel", "replace", "private-wrong"]) {
        const { notifications, attempts } = await api("tasks/" + ids[list]);
        assert.equal(attempts.length, 2);
        assert.deepEqual(notifications.filter(n => n.kind === "review_required").map(n => n.status),
          [list.endsWith("wrong") ? "sent" : "suppressed"]);
      }
    }
  } finally {
    if (child.exitCode === null) child.kill("SIGTERM");
    await closed;
  }
  assert.equal(child.exitCode, 0);
  assert.doesNotMatch(output, /private-|opaque-|Count mismatch/);
  return output.trim().split("\n").map(line => JSON.parse(line)).filter(line => line.notification);
}

const stdout = await boot("first");
assert.equal(stdout.length, 5);
assert.equal(stdout.filter(m => m.notification === "review_required" && m.review.prompt).length, 3);
for (const mode of ["restart", "again"]) assert.deepEqual(await boot(mode), []);
assert.deepEqual(delivered(ids.wrong).map(m => m.sink), ["primary", "backup"]);
assert.deepEqual(delivered(ids.wrong)[0].body, delivered(ids.wrong)[1].body);
for (const list of ["cancel", "replace"]) assert.deepEqual(delivered(ids[list]).map(m => m.sink), ["primary"]);
const exclusive = delivered(ids["private-wrong"]);
assert.equal(exclusive.length, 1);
assert.deepEqual(log().filter(m => m.lookup && !m.first).map(m => m.lookup), [exclusive[0].body.deliveryId]);
assert.equal(log().filter(m => m.sink).length, 11);
for (const mode of ["first", "restart", "again"]) await boot(mode, true);
console.log("catalog reviews ok");
