import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import fs from "node:fs";
import { setTimeout as sleep } from "node:timers/promises";
import { WorkerClient } from "axon/worker-sdk";

fs.writeFileSync("channels.mjs", 'export { channels as default } from "./return-catalog.mjs";');
fs.writeFileSync("catalog.log", "");
const log = () => fs.readFileSync("catalog.log", "utf8").split("\n").filter(Boolean).map(line => JSON.parse(line));
const deliveries = () => log().filter(item => item.receiver);
async function waitFor(check, label) {
  for (let i = 0; i < 300; i++) {
    if (await check()) return;
    await sleep(15);
  }
  throw new Error(label);
}

async function exercise(url, api) {
  const starts = [], updates = [];
  const client = new WorkerClient({
    workerId: "sim-worker-1", routerUrl: url, authToken: "fixture", autoReconnect: false,
    adapter: {
      capabilities: { runtime: "catalog", resources: [], maxConcurrency: 3, supportsQuery: false,
        supportsResume: false, supportsCancel: false, supportsAppendInput: true, inputAckGranularity: "processed" },
      listActiveExecutions: () => [],
      async startAttempt(packet, callbacks) {
        starts.push({ packet, callbacks });
        return { accepted: true, executionHandle: packet.attemptId };
      },
      async appendInput(update) { updates.push(update); return { stage: "processed" }; },
    },
  });
  const finish = ({ packet, callbacks }, inputVersion) => callbacks.deliverResult({
    inputVersion, conclusion: "Found " + packet.goal, metadata: { redirect: "ignore" },
    evidence: [{ id: "item", kind: "entry", source: "index", excerpt: "record" }], artifacts: [], unresolved: [],
  });
  try {
    await client.connect();
    await waitFor(async () => (await api("tasks")).tasks.filter(t => t.status === "RUNNING").length === 2, "assignments");
    const books = starts.find(s => s.packet.goal === "books"), films = starts.find(s => s.packet.goal === "films");
    assert.ok(books && films);
    await books.callbacks.requestInput({ requestId: "columns", kind: "clarification", prompt: "Which columns?", options: ["year"] });
    await waitFor(() => deliveries().length === 1, "question");
    assert.equal(deliveries()[0].body.prompt, "Which columns?");
    const spoof = await api("events", { eventId: "2", source: "films", kind: "correction",
      subscriptionKey: books.packet.taskId, payload: { text: "Wrong catalog" } });
    assert.equal(spoof.routingStatus, "IGNORED");
    await finish(films, 1);
    await waitFor(() => deliveries().length === 2, "films");
    fs.writeFileSync("amend-books", "");
    await waitFor(() => updates.length > 0, "amendment");
    assert.deepEqual(updates.map(m => [m.attemptId, m.content, m.inputVersion]), [[books.packet.attemptId, "Include years", 2]]);
    await finish(books, 2);
    await waitFor(async () => (await api("tasks")).tasks.every(t => t.status === "COMPLETED"), "books");
    assert.equal(starts.length, 2);
    assert.equal(deliveries().length, 2);
    assert.equal(log().length, 2);
    const shared = await api("events", { eventId: "7", source: "books", kind: "catalog.public",
      subscriptionKey: "thread-7", payload: { text: "public", conversationRef: "untrusted" } });
    await waitFor(async () => (await api("tasks/" + shared.taskId)).task.status === "RUNNING", "legacy task");
    await finish(starts[2], 1);
    await waitFor(() => log().length === 4, "shared sinks");
    assert.deepEqual(log().filter(m => m.sink).map(m => [m.sink, m.body.taskId]).sort(),
      [["one", shared.taskId], ["two", shared.taskId]]);
    assert.doesNotMatch(JSON.stringify([starts.map(s => s.packet), updates]), /opaque-|operator-|rev-1/);
    for (const { packet } of starts) {
      const detail = await api("tasks/" + packet.taskId);
      assert.doesNotMatch(JSON.stringify(detail), /opaque-|operator-|rev-1/);
      assert.equal(detail.messages.filter(m => m.msgType === "attempt.assign").length, 1);
    }
  } finally { await client.stop(); }
}

async function boot(mode) {
  const ignored = mode === "wrong-approval" || mode === "retry-ignored";
  const db = ignored ? "ignored.db" : "catalog.db";
  const child = spawn(process.argv[2], ["router", "start", "--db", db, "--port", "0",
    "--token", "fixture", "--plugin", "./return-catalog.mjs", "--record-machine-results",
    ...(mode === "missing" ? [] : ["--return-channels", "./channels.mjs"])],
    { env: { ...process.env, CATALOG_MODE: mode }, stdio: ["ignore", "pipe", "pipe"] });
  let output = "";
  for (const stream of [child.stdout, child.stderr]) stream.on("data", chunk => { output += chunk; });
  const closed = once(child, "close");
  const line = () => output.split("\n").find(s => s.includes("router_started"));
  try {
    await waitFor(() => line() || child.exitCode !== null || child.signalCode, "startup " + mode);
    if (mode === "interrupt") {
      assert.deepEqual(await closed, [null, "SIGKILL"]);
      assert.equal(line(), undefined);
    } else {
      assert.ok(line(), output);
      const { url } = JSON.parse(line());
      const api = async (route, body) => {
        const response = await fetch(url + "/api/v1/" + route, {
          headers: { authorization: "Bearer fixture", "content-type": "application/json" },
          ...(body && { method: "POST", body: JSON.stringify(body) }),
        });
        assert.ok(response.ok, route);
        return response.json();
      };
      if (mode === "first") await exercise(url, api);
      assert.equal((await api("tasks")).tasks.length, ignored ? 0 : 3);
      child.kill("SIGTERM");
      assert.deepEqual(await closed, [0, null]);
    }
    assert.doesNotMatch(output, /opaque-|Which columns|Found books|Found films|closed database/i);
    assert.equal(output.split('"notification":').length - 1, mode === "first" ? 1 : 0);
  } finally {
    if (child.exitCode === null && !child.signalCode) child.kill("SIGKILL");
    await closed;
  }
}

// A resolved emit can mean IGNORED. Check durable work and actual deliveries.
await boot("wrong-approval");
await boot("retry-ignored");
assert.deepEqual(log(), []);
for (const mode of ["first", "missing", "replaced", "revised"]) {
  await boot(mode);
  assert.equal(log().length, 4);
}
await boot("interrupt");
assert.equal(log().length, 5);
for (const mode of ["unknown", "resolve", "replay"]) await boot(mode);
assert.deepEqual(deliveries().map(({ receiver, body: b }) =>
  [receiver, b.conversationRef, b.kind, b.inputVersion, b.conclusion]), [
  ["books", "opaque-books", "needs_input", 1, undefined],
  ["films", "opaque-films", "result_ready", 1, "Found films"],
  ["books", "opaque-books", "result_ready", 2, "Found books"],
]);
const [q, , r] = deliveries().map(m => m.body);
assert.equal(q.attemptId, r.attemptId);
assert.deepEqual(log().slice(5), [{ lookup: r.deliveryId }, { lookup: r.deliveryId }]);
console.log("catalog returns ok");
