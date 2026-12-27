import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import fs from "node:fs";
import { setTimeout as sleep } from "node:timers/promises";
import { WorkerClient } from "axon/worker-sdk";
import { confirmsTask, request } from "./return-commands.mjs";
import { commands } from "./command-host.mjs";

fs.writeFileSync("command-channels.mjs", 'export { channels as default } from "./command-host.mjs";');
fs.writeFileSync("commands.log", "");
const log = () => fs.readFileSync("commands.log", "utf8").split("\n").filter(Boolean).map(s => JSON.parse(s));
const unknown = { routingStatus: "UNKNOWN" };
const routed = (taskId, duplicate = true) => ({ routingStatus: "ROUTED", taskId, duplicate });
const ignored = duplicate => ({ routingStatus: "IGNORED", duplicate });
const ids = [];
let other;

async function until(check) {
  for (let i = 0; i < 400; i++) {
    if (await check()) return;
    await sleep(10);
  }
  throw new Error("Timed out waiting for " + check);
}

async function verifyPackets(url, api) {
  const jobs = new Map();
  const worker = new WorkerClient({
    workerId: "sim-worker-1", routerUrl: url, authToken: "fixture", autoReconnect: false,
    adapter: {
      capabilities: { runtime: "catalog", resources: [], maxConcurrency: 5, supportsQuery: false,
        supportsResume: false, supportsCancel: false, supportsAppendInput: false, inputAckGranularity: "processed" },
      listActiveExecutions: () => [],
      async startAttempt(packet, callbacks) {
        jobs.set(packet.taskId, { packet, callbacks });
        return { accepted: true, executionHandle: packet.attemptId };
      },
    },
  });
  try {
    await worker.connect();
    for (const [i, id] of ids.entries()) {
      await until(async () => (await api("tasks/" + id)).task.status === "RUNNING");
      const { packet, callbacks } = jobs.get(id);
      assert.deepEqual(packet.context, { command: commands[i].event });
      assert.doesNotMatch(JSON.stringify(packet), /opaque-|catalog-host|axon\.return/);
      await callbacks.deliverResult({ inputVersion: 1, conclusion: i ? "1" : "2",
        evidence: [{ id: "entry", kind: "count", source: "catalog", excerpt: "color" }], artifacts: [], unresolved: [] });
      await until(async () => (await api("tasks/" + id)).task.status === "COMPLETED");
    }
    await until(() => log().some(r => r.delivered === ids[0]));
  } finally { await worker.stop(); }
}

async function boot(mode) {
  const child = spawn(process.argv[2], ["router", "start", "--db", "commands.db", "--port", "0",
    "--token", "fixture", "--plugin", "./command-host.mjs", "--return-channels", "./command-channels.mjs"],
    { env: { ...process.env, COMMAND_MODE: mode }, stdio: ["ignore", "pipe", "pipe"] });
  let output = "";
  for (const stream of [child.stdout, child.stderr]) stream.on("data", chunk => { output += chunk; });
  const closed = once(child, "close");
  const started = () => output.split("\n").find(line => line.includes("router_started"));
  try {
    await until(() => started() || child.exitCode !== null);
    assert.ok(started(), output);
    const { url } = JSON.parse(started());
    const api = async (path, body) => {
      const response = await fetch(url + "/api/v1/" + path, {
        headers: { authorization: "Bearer fixture", "content-type": "application/json" },
        ...(body && { method: "POST", body: JSON.stringify(body) }),
      });
      assert.ok(response.ok, path + " " + response.status);
      return response.json();
    };
    const entries = log().filter(r => r.mode === mode);
    const first = mode === "first";
    const { results, conflicts, legacyVoid } = entries.find(r => r.results);
    other ??= results[0].taskId;
    assert.ok(other);
    assert.deepEqual(results, [routed(other, !first), routed(other), ignored(!first), ignored(true)]);
    assert.ok(legacyVoid);
    assert.deepEqual(conflicts, Array(4).fill(unknown));
    const { batch, before, after, conflict } = entries.find(r => r.batch);
    assert.deepEqual(conflict, unknown);
    if (first) {
      ids.push(batch[0].taskId, batch[3].taskId);
      assert.equal(new Set([...ids, other]).size, 3);
      assert.ok(ids.every(Boolean));
    }
    if (mode === "occupied" || mode === "revoked") {
      assert.deepEqual([before, ...batch, after], Array(9).fill(unknown));
    } else {
      assert.deepEqual(before, first ? unknown : routed(ids[0]));
      assert.deepEqual(batch, [routed(ids[0], !first), routed(ids[0]), unknown,
        routed(ids[1], !first), unknown, unknown, unknown]);
      assert.deepEqual(after, routed(ids[0]));
      for (const [i, receipt] of [batch[0], batch[3]].entries()) {
        const { task } = await api("tasks/" + receipt.taskId);
        assert.equal(confirmsTask(commands[i], receipt, task), true);
        assert.equal(confirmsTask(commands[1 - i], receipt, task), false);
        assert.doesNotMatch(JSON.stringify(task), /opaque-|catalog-host/);
      }
    }
    const { pending } = entries.find(r => r.pending);
    if (mode === "replay") {
      assert.ok(pending.taskId && ![...ids, other].includes(pending.taskId));
      assert.deepEqual(pending, routed(pending.taskId));
      const { task } = await api("tasks/" + pending.taskId);
      assert.deepEqual(JSON.parse(task.contextJson).command, { ...request, source: "pending" });
    } else assert.deepEqual(pending, unknown);
    if (first) {
      const spoof = await api("events", request);
      assert.equal(spoof.routingStatus, "IGNORED");
      assert.equal(spoof.taskId, null);
      const unbound = { ...request, kind: "inventory", eventId: "ordinary", dedupKey: "ordinary-key" };
      const ordinary = await api("events", unbound);
      assert.equal(ordinary.routingStatus, "ROUTED");
      assert.ok(ordinary.taskId && ![...ids, other].includes(ordinary.taskId));
      const duplicate = await api("events", unbound);
      assert.ok(duplicate.duplicate && duplicate.taskId === ordinary.taskId);
      await verifyPackets(url, api);
    }
  } finally {
    if (child.exitCode === null) child.kill("SIGTERM");
    await closed;
  }
  assert.equal(child.exitCode, 0);
  assert.doesNotMatch(output, /opaque-|catalog-host|catalog offline|axon\.return/);
}

for (const mode of ["first", "revoked", "occupied", "read-failed", "recovery", "replay"]) await boot(mode);
assert.deepEqual(log().filter(r => r.planned).map(r => [r.mode, r.planned]),
  [["first", "local-7"], ["recovery", "local-7"]]);
assert.deepEqual(log().filter(r => r.delivered).map(r => [r.mode, r.delivered, r.kind]),
  [["first", ids[0], "result_ready"]]);
assert.ok(!log().some(r => ids.includes(r.shared)));
console.log("private commands ok");
