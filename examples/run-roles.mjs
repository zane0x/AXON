// Run from an installed consumer. Only the AXON loopback transport uses a socket.
import assert from "node:assert/strict";
import { fork, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";

const cli = resolve(process.argv[2] ?? "node_modules/.bin/axon");
/** @typedef {{event:string, operationId?:string, meteredAt?:string, work?:import("axon/sdk").AgentWorkDetail,
 * receipt?:import("axon/sdk").AgentReceipt, budget:import("axon/sdk").MonetaryBudgetSummary,
 * rows:import("axon/sdk").MonetaryReservationReceipt[]}} Event */
/** @param {string} mode @param {number} cap */
async function run(mode, cap) {
  const cwd = mkdtempSync(join(tmpdir(), "axon-roles-")), signal = AbortSignal.timeout(20_000);
  const env = { MODE: mode, CAP: String(cap), EXPIRY: new Date(Date.now() + 600_000).toISOString() };
  /** @type {Event[]} */
  const events = [];
  /** @param {Event} e */
  const record = e => events.push(e);
  /** @param {string} name */
  const seen = name => events.filter(e => e.event === name);
  /** @param {string} name @param {number} [index] */
  async function wait(name, index = 0) {
    while (!seen(name)[index]) await delay(5, undefined, { signal });
    return seen(name)[index];
  }
  /** @type {import("node:child_process").ChildProcess[]} */
  const children = [];
  async function stop() {
    for (const child of children.splice(0).reverse()) {
      if (child.exitCode !== null || child.signalCode) continue;
      const closed = once(child, "exit");
      child.kill("SIGKILL");
      await closed;
    }
  }
  /** @param {Event} [proof] */
  async function boot(proof) {
    const AXON_TOKEN = randomUUID(), ready = seen("connected").length;
    const host = spawn(cli, ["router", "start", "--db", "work.db", "--port", "0", "--allow-worker", "hours",
      "--super-agent", fileURLToPath(new URL("./roles-host.mjs", import.meta.url))], {
      cwd, stdio: ["ignore", "pipe", "inherit", "ipc"], env: { ...env, AXON_TOKEN, PATH: process.env.PATH,
        HOURS_READER: "private-reader", RECEIPT: proof?.operationId, WHEN: proof?.meteredAt },
    });
    children.push(host);
    host.on("message", record);
    assert.ok(host.stdout);
    const [line] = await once(createInterface({ input: host.stdout }), "line", { signal });
    const worker = fork(new URL("./roles-worker.mjs", import.meta.url), [JSON.parse(line).url], {
      cwd, execArgv: [], env: { ...env, AXON_TOKEN }, stdio: ["ignore", "ignore", "inherit", "ipc"],
    });
    children.push(worker);
    worker.on("message", record);
    await wait("connected", ready);
  }
  /** @param {object} [command] */
  async function send(command = {}) {
    const index = seen("status").length;
    children[0].send(command);
    return wait("status", index);
  }
  try {
    await boot();
    const slow = mode === "slow", lost = mode === "lost", missing = mode === "missing";
    const text = "Saturday closing time?";
    const message = { id: "first", occurredAt: new Date().toISOString(), kind: "request", text: slow ? "Sunday?" : text };
    let result = await send({ message });
    if (mode === "revoked") {
      assert.equal(result.budget.authorizationStatus, "revoked");
      assert.equal(result.rows.length + seen("assessment").length, 0);
      return console.log(mode, "No invocation");
    }
    assert.equal(result.receipt?.disposition, "accepted");
    if (slow) {
      await wait("planner");
      const correction = { id: "edit", kind: "correction", replyTo: message.id, text, occurredAt: new Date().toISOString() };
      assert.equal((await send({ message: correction })).receipt?.disposition, "accepted_follow_up");
      await wait("ignored");
      await delay(100); // Past the quiet window. A second room cannot afford its upper bound of 3.
      const other = await send({ message: { ...message, id: "other" } });
      assert.equal(seen("quoted").length, 2);
      assert.equal(other.receipt?.taskId, undefined);
      assert.deepEqual([other.budget.actualAmount, other.budget.outstandingAmount, other.budget.availableAmount], [1, 2, 2]);
      assert.equal(other.rows.filter(r => r.status !== "settled").length, 1);
      assert.equal(seen("planner").length, 1);
      console.log(mode, "After abort, 2 still held. Overlapping assessment blocked.");
      children[1].send("release");
    }
    const delivered = slow || mode === "exact", failed = lost || missing;
    const expected = delivered ? "verified" : failed ? "execution_failed" : "verification_failed";
    do { result = await send(); }
    while (result.work?.reason !== expected || (delivered && result.work.delivery !== "sent"));
    assert.equal(result.work.conclusion, delivered ? "Library closes at 17:00" : undefined);
    if (slow) assert.equal(result.work.timeline.find(e => e.kind === "verified")?.version, 2);
    if (mode === "exact" || lost) {
      const proof = lost ? await wait("delayed") : undefined;
      await stop();
      await boot(proof);
      assert.deepEqual((await send()).rows, result.rows);
      if (lost) {
        assert.deepEqual([result.budget.actualAmount, result.budget.outstandingAmount], [1, 2]);
        result = await send({ reconcile: true });
        assert.equal(result.work?.reason, "execution_failed");
        console.log(mode, "Restart reconciled 2 held units by operation ID. Work remains failed.");
      }
    }
    for (const lookup of [true, false]) {
      const replay = await send({ message, lookup });
      assert.equal(replay.receipt?.disposition, "duplicate");
      assert.deepEqual(replay.rows, result.rows);
      assert.equal(replay.work?.conclusion, result.work?.conclusion);
    }
    const counts = ["assessment", "planner", "reader", "verifier", "read", "digest"].map(e => seen(e).length);
    assert.deepEqual(counts, [1, missing ? 0 : slow ? 2 : 1, failed ? 0 : 3, Number(delivered || mode === "wrong"),
      failed ? 0 : 2, Number(delivered)]);
    const calls = events.flatMap(e => e.operationId && e.event !== "delayed" ? [e.operationId] : []);
    assert.deepEqual(calls.sort(), result.rows.map(r => r.operationId).sort());
    const { actualAmount, outstandingAmount, availableAmount } = result.budget;
    const used = missing ? 1 : mode === "tight" ? 12 : cap;
    assert.deepEqual([actualAmount, outstandingAmount, availableAmount], [used, 0, cap - used]);
    const [assessment, planner, reader, verifier, reads, deliveries] = counts;
    console.log(mode, JSON.stringify({ assessment, planner, reader, verifier, reads, metered: calls.length,
      cap, actualAmount, outstandingAmount, availableAmount, result: result.work?.reason, deliveries,
      verifiedVersion: result.work?.timeline.find(e => e.kind === "verified")?.version }));
  } finally { await stop(); rmSync(cwd, { recursive: true, force: true }); }
}
for (const [mode, cap] of Object.entries({ tight: 15, exact: 16, wrong: 16, lost: 3, slow: 5, missing: 16, revoked: 16 })) {
  await run(mode, cap);
}
