import test from "node:test";
import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, rmSync } from "node:fs";
import { resolve } from "node:path";
import { setImmediate as tick } from "node:timers/promises";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { Store, Harness, EventHub, reportWorkerProgress } from "axon";
import { noteTool } from "./mcp-client.mjs";
import { withMcp } from "../dist/mcp-server.js";

const owner = { threadId: "t", userId: "u" };
const capabilities = { mcp: true, resume: true, sandboxReadOnly: true };
const done = reply => ({ reply, status: "completed", sessionId: "session" });
const read = { name: "fact", description: "read", access: "read", parameters: { type: "object" },
  async execute() { return "ok"; } };

async function connect(url, run) {
  const client = new Client({ name: "test", version: "1" });
  await client.connect(new StreamableHTTPClientTransport(new URL(url)));
  try {
    return await run((name, args = {}) => client.callTool({ name, arguments: args }), (await client.listTools()).tools);
  } finally { await client.close(); }
}

function fixture(t, options = {}, tools = [], worker = {}) {
  mkdirSync(".axon", { recursive: true });
  const dir = mkdtempSync(resolve(".axon", "progress-"));
  const store = new Store(dir);
  const { db } = store;
  const turns = [], prompts = [], notices = [], proposals = [];
  const manager = { id: "suite", capabilities, async runTurn(input) { prompts.push(input.prompt); return done("ok"); } };
  const adapter = { id: "worker", capabilities, runTurn(input) {
    const { promise, resolve } = Promise.withResolvers();
    turns.push({ ...input, resolve });
    return promise;
  }, ...worker };
  const harness = new Harness(store, manager, tools, gate => proposals.push(gate), adapter, manager, options);
  const { dispatcher, gates } = harness;
  let seq = 0;
  function row(text) {
    const dedupKey = String(++seq);
    store.enqueue("user", { ...owner, text, dedupKey }, "L2_INTERRUPT");
    return db.prepare("SELECT * FROM events_dedup WHERE source='user' AND dedupKey=?").get(dedupKey);
  }
  async function dispatch(task, jobId, interrupt) {
    const event = row("original " + task);
    const receipt = await dispatcher.dispatch(event, { runtimeId: "worker", task, jobId, interrupt }, "", AbortSignal.timeout(30000));
    store.finish([event]);
    await tick();
    return receipt.jobId;
  }
  const job = id => db.prepare("SELECT * FROM worker_jobs WHERE id=?").get(id);
  const slot = id => db.prepare("SELECT * FROM worker_progress WHERE job_id=?").get(id);
  const status = id => dispatcher.status(owner, id);
  const channel = { id: "cli", async start() {}, async stop() {}, async send(...args) { notices.push(args); return {}; } };
  const hub = new EventHub(store, channel, manager.id, harness.handle, assert.fail);
  t.after(async () => {
    if (db.open) { await hub.stop(); store.close(); }
    rmSync(dir, { recursive: true, force: true });
  });
  return { turns, harness, adapter, manager, gates, dispatcher, store, dir, db, job, slot, status, dispatch, row,
    hub, prompts, notices, proposals };
}

test("role allowlists enforce both discovery and direct calls without granting verifier writes", async t => {
  const rig = fixture(t, {}, [read, { ...read, name: "internal", roles: ["worker"] },
    { ...read, name: "hidden", roles: [] }, { ...read, name: "change", roles: ["verifier"], access: "write" }]);
  for (const role of ["manager", "worker", "verifier"]) {
    const scope = { role, ctx: owner, signal: AbortSignal.timeout(5000), evidence: [], delegate: assert.fail };
    await withMcp(rig.gates, scope, url => connect(url, async (call, tools) => {
      const names = tools.map(t => t.name);
      assert.equal(names.includes("internal"), role === "worker");
      assert.equal(!!(await call("internal")).isError, role !== "worker");
      for (const name of ["hidden", "change"]) {
        assert.ok(!names.includes(name));
        assert.ok((await call(name)).isError);
      }
      assert.equal((await call("fact")).content[0].text, "ok");
      if (role === "manager") assert.match(tools.find(t => t.name === "delegate").description,
        /Omit jobId.*parallel.*explicitly.*immediately interrupts.*cancel_worker/);
      assert.equal((await call("report_progress", { phase: "fake" })).isError, true);
    }));
  }
});

test("MCP updates preserve the assignment and constraints, independent jobs and late reports stay isolated", async t => {
  const r = fixture(t, { constraints: "no writes" });
  const a = await r.dispatch("investigate"), b = await r.dispatch("separate");
  assert.notEqual(a, b);
  const [original, other] = r.turns;
  assert.equal(original.signal.aborted, false);
  assert.equal(await r.dispatch("add checks", a, true), a);
  const revised = r.turns[2];
  assert.ok(original.signal.aborted && !other.signal.aborted);
  assert.equal(revised.sessionId, original.sessionId);
  assert.equal(r.job(a).task, "investigate\nAssignment update\nadd checks");
  assert.ok(revised.prompt.includes("no writes\nAssignment\n" + r.job(a).task));
  assert.ok(revised.prompt.endsWith("original investigate\nVerbatim correction\noriginal add checks"));
  reportWorkerProgress(original.signal, { phase: "obsolete" });
  original.resolve(done("obsolete"));
  await connect(revised.mcpEndpoint, async (call, tools) => {
    assert.ok(tools.some(t => t.name === "report_progress"));
    await call("report_progress", { phase: "indexing", milestone: "found files" });
  });
  assert.equal((await r.status(a)).summary, "indexing · found files");
  await withMcp(r.gates, { role: "manager", ctx: owner, signal: AbortSignal.timeout(5000), evidence: [],
    cancelRevision: () => 0 }, endpoint => connect(endpoint, async call => {
    const response = await call("worker_status", { jobId: a });
    assert.equal(JSON.parse(response.content[0].text).summary, "indexing · found files");
  }));
  assert.equal((await r.status(b)).phase, "running");
  await assert.rejects(r.dispatcher.status({ ...owner, userId: "other" }, a), /Unknown/);
  revised.resolve(done("no evidence"));
  await tick();
  assert.equal(r.job(a).state, "unverified");
});

test("L0 keeps five bounded milestones in one slot, flushes at ten seconds or phase change and omits manager history", async t => {
  t.mock.timers.enable({ apis: ["Date", "setTimeout"], now: 1000 });
  const r = fixture(t);
  const id = await r.dispatch("inspect");
  const update = data => reportWorkerProgress(r.turns[0].signal, data);
  update({ phase: "internal phase", milestone: "zero" });
  const snapshot = r.slot(id);
  for (let i = 1; i <= 7; i++) update({ milestone: "milestone\n" + i });
  assert.equal((await r.status(id)).summary, "internal phase · milestone 7");
  t.mock.timers.tick(9999);
  assert.deepEqual(r.slot(id), snapshot);
  t.mock.timers.tick(1);
  assert.deepEqual(JSON.parse(r.slot(id).milestones), [3,4,5,6,7].map(i => "milestone " + i));
  update({ phase: "internal phase 2", milestone: "token=secret http://private/ " + "x ".repeat(120) });
  assert.doesNotMatch(r.slot(id).milestones, /secret|private/);
  assert.ok(JSON.parse(r.slot(id).milestones).at(-1).length <= 100);
  assert.equal(r.db.prepare("SELECT count(*) FROM worker_progress").pluck().get(), 1);
  assert.equal(r.db.prepare("SELECT count(*) FROM events_dedup").pluck().get(), 1);
  await r.harness.handle([r.row("independent question")], AbortSignal.timeout(5000));
  assert.doesNotMatch(r.prompts[0], /internal phase|milestone/);
  assert.deepEqual(r.notices, []);
});

test("watchdogs distinguish idle stalls, absolute deadlines and consecutive errors, ignoring late completion", async t => {
  t.mock.timers.enable({ apis: ["Date", "setTimeout"], now: 1000 });
  const r = fixture(t, { watchdog: { idleMs: 500, totalMs: 1200, maxConsecutiveFailures: 2 } });
  const a = await r.dispatch("a"), b = await r.dispatch("b"), c = await r.dispatch("c");
  const [idle, active, errors] = r.turns;
  for (const failure of ["read", "write", null, "write"]) reportWorkerProgress(errors.signal, { failure });
  assert.equal(r.job(c).state, "running");
  reportWorkerProgress(errors.signal, { failure: "write" });
  for (let i = 0; i < 3; i++) {
    t.mock.timers.tick(400);
    reportWorkerProgress(active.signal);
  }
  assert.ok(idle.signal.aborted && active.signal.aborted && errors.signal.aborted);
  for (const turn of r.turns) turn.resolve(done("too late"));
  await tick();
  assert.equal(r.dispatcher.busy, false);
  assert.deepEqual([a, b, c].map(id => JSON.parse(r.job(id).outcome).reason),
    ["idle_timeout", "total_timeout", "repeated_failure"]);
  assert.equal(r.db.prepare("SELECT count(*) FROM events_dedup WHERE source='worker'").pluck().get(), 3);
});

test("an actual failed MCP call counts once and a successful read resets the streak", async t => {
  const fail = { ...read, name: "broken", async execute() { throw Error("sensitive error"); } };
  const r = fixture(t, { watchdog: { maxConsecutiveFailures: 2 } }, [read, fail]);
  const id = await r.dispatch("inspect");
  await connect(r.turns[0].mcpEndpoint, async call => {
    assert.ok((await call("broken")).isError);
    await call("fact");
    assert.ok((await call("broken")).isError);
    assert.equal(r.job(id).state, "running");
    await call("broken").catch(() => {}); // The watchdog may already have closed this endpoint.
  });
  assert.equal(JSON.parse(r.job(id).outcome).reason, "repeated_failure");
  assert.doesNotMatch(r.slot(id).milestones, /sensitive/);
});

test("optional notices coalesce per thread and never send stale or worker-controlled text", async t => {
  t.mock.timers.enable({ apis: ["Date", "setTimeout"], now: 1000 });
  const r = fixture(t, { announceProgress: true });
  await r.hub.start();
  const id = await r.dispatch("old");
  t.mock.timers.tick(1000);
  await r.dispatch("replacement", id, true);
  reportWorkerProgress(r.turns[1].signal, { phase: "private task detail" });
  await r.dispatch("parallel");
  t.mock.timers.tick(1000);
  assert.equal(r.notices.length, 0);
  t.mock.timers.tick(1000);
  assert.equal(r.notices.length, 1);
  assert.match(r.notices[0][1], /^Worker [a-f0-9]{8} · running$/);
  assert.equal(r.notices[0][2], "L1_DIGEST");
  t.mock.timers.tick(30000);
  reportWorkerProgress(r.turns[1].signal, { phase: "more detail" });
  await r.hub.stop();
  t.mock.timers.tick(3000);
  assert.equal(r.notices.length, 1);
  assert.equal(r.prompts.length, 0);
});

test("a prior boot's orphaned running job is interrupted exactly once without replay", async t => {
  const r = fixture(t);
  const id = await r.dispatch("inspect");
  const boot = r.slot(id).boot_id;
  assert.ok(boot);
  await r.dispatcher.stop();
  r.db.prepare("UPDATE worker_progress SET boot_id=? WHERE job_id=?").run(boot, id);
  const next = new Harness(r.store, r.manager, [], assert.fail, r.adapter);
  next.dispatcher.start(() => {}, assert.fail);
  next.dispatcher.start(() => {}, assert.fail);
  await tick();
  assert.equal(r.job(id).state, "interrupted");
  assert.equal(JSON.parse(r.job(id).outcome).reason, "previous_boot");
  assert.equal(r.slot(id).boot_id, null);
  assert.equal(r.turns.length, 1);
  assert.equal(r.db.prepare("SELECT count(*) FROM events_dedup WHERE source='worker'").pluck().get(), 1);
  await next.dispatcher.stop();
});

test("remote refreshes use a live one-line summary, identical replies cannot defeat the watchdog", async t => {
  t.mock.timers.enable({ apis: ["Date", "setTimeout"], now: 1000 });
  const calls = [];
  let summary = "first";
  const r = fixture(t, { requireApproval: false, watchdog: { idleMs: 1000 } }, [], {
    capabilities: { ...capabilities, mcp: false }, async runTurn() { return done("accepted"); },
    async status() { return { state: "running", summary }; },
    async cancel(session) { calls.push(session); },
  });
  const id = await r.dispatch("queued");
  t.mock.timers.tick(500);
  summary = "step\ntwo token=private";
  assert.equal((await r.status(id)).summary, "step two [redacted]");
  t.mock.timers.tick(700);
  assert.equal((await r.status(id)).state, "remote");
  t.mock.timers.tick(300);
  assert.equal(r.job(id).state, "interrupted");
  assert.match((await r.status(id)).summary, /check remote/);
  assert.deepEqual(calls, []);
  await r.dispatcher.cancel(owner, id, r.dispatcher.revision(owner, id));
  assert.deepEqual(calls, ["session"]);
});

test("human approval time does not consume the worker watchdog budget", async t => {
  const r = fixture(t, { watchdog: { idleMs: 10000, totalMs: 30000 } }, [noteTool()]);
  const id = await r.dispatch("remember");
  await connect(r.turns[0].mcpEndpoint, async call => {
    const result = await call("save_note", { markdown: "English" });
    assert.equal(result.structuredContent.status, "pending_gate");
  });
  r.turns[0].resolve(done("waiting"));
  await tick();
  assert.equal(r.job(id).state, "waiting_gate");
  assert.equal(r.slot(id).boot_id, null);
  const gate = r.job(id).gateId;
  assert.deepEqual(r.proposals.map(p => p.id), [gate]);
  t.mock.timers.enable({ apis: ["Date", "setTimeout"], now: Date.now() });
  t.mock.timers.tick(60000);
  await r.gates.decide(owner.threadId, gate, true, owner.userId);
  r.dispatcher.receipt(r.store.next(owner.threadId));
  await tick();
  t.mock.timers.tick(500);
  assert.equal(r.job(id).state, "running");
  assert.equal(r.turns.length, 2);
  assert.ok(!r.turns[1].signal.aborted);
});
