import test from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setImmediate as tick } from "node:timers/promises";
import { Dispatcher, EventHub, Harness, Store, parseGateDecision } from "axon";
import { Gates } from "../dist/gates.js";
import { caps, done, mcp, noteTool } from "./mcp-client.mjs";

const owner = { threadId: "thread", userId: "owner" };
const signal = () => AbortSignal.timeout(10000);

function fixture(t, options = {}, adapter = {}, tools = []) {
  const dir = mkdtempSync(join(tmpdir(), "axon-session-"));
  const turns = [], errors = [], prompts = [], sent = [];
  const manager = { id: "router", capabilities: caps, async runTurn(turn) {
    assert.equal(turn.role, "manager");
    prompts.push(turn.prompt);
    return done("ok");
  } };
  const worker = { id: "builder", capabilities: caps, runTurn(turn) {
    const { promise, resolve } = Promise.withResolvers();
    turns.push({ ...turn, resolve });
    return promise;
  }, ...adapter };
  let n = 0;
  const f = { turns, errors, prompts, sent, dir, worker,
    open() {
      const store = f.store = new Store(dir);
      const harness = f.harness = new Harness(store, manager, tools, () => {}, worker, undefined,
        { workspaceRoot: join(dir, "jobs"), verify: "none", ...options });
      f.dispatcher = harness.dispatcher;
      f.hub = new EventHub(store, { id: "test", async start() {}, async stop() {},
        async send(...args) { sent.push(args); return {}; } }, manager.id, harness.handle, e => errors.push(e));
    },
    async close() { await f.hub.stop(); f.store.close(); },
    row(text, ctx = owner) {
      const dedupKey = String(++n);
      f.store.enqueue("user", { ...ctx, text, dedupKey }, "L2_INTERRUPT");
      return f.store.db.prepare("SELECT * FROM events_dedup WHERE source='user' AND dedupKey=?").get(dedupKey);
    },
    async send(task, jobId, interrupt) {
      const row = f.row("  original " + task + "\n");
      const result = await f.dispatcher.dispatch(row, { runtimeId: worker.id, task, jobId, interrupt }, "", signal());
      f.store.finish([row]);
      await tick();
      return result;
    },
    job() { return f.store.db.prepare("SELECT * FROM worker_jobs").get(); },
    events(source) { return f.store.db.prepare("SELECT * FROM events_dedup WHERE source=? ORDER BY seq").all(source); },
  };
  f.open();
  t.after(async () => {
    if (f.store.db.open) await f.close();
    rmSync(dir, { recursive: true, force: true });
    assert.deepEqual(errors, []);
  });
  return f;
}

test("migration, failure, timeout, restart and completed follow-ups retain the same session and workspace", async t => {
  t.mock.timers.enable({ apis: ["Date", "setTimeout"], now: 1000 });
  const f = fixture(t, { watchdog: { idleMs: 500 } });
  f.store.db.exec("ALTER TABLE worker_jobs DROP COLUMN workspace; ALTER TABLE worker_jobs DROP COLUMN mailbox;" +
    "ALTER TABLE worker_jobs DROP COLUMN effort");
  await f.close();
  f.open();
  f.dispatcher.start(() => {}, e => f.errors.push(e));
  const { jobId } = await f.send("start");
  const cwd = join(f.dir, "jobs", jobId);
  assert.equal(f.turns[0].cwd, cwd);
  assert.equal(statSync(cwd).mode & 0o777, 0o700);
  writeFileSync(join(cwd, "work"), "preserved");
  f.turns[0].resolve({ status: "failed", sessionId: "native", reply: "failed turn" });
  await tick();
  assert.equal(f.errors.shift().message, "failed turn");
  assert.equal(f.job().state, "failed");
  await f.send("retry", jobId);
  t.mock.timers.tick(501);
  await tick();
  assert.equal(JSON.parse(f.job().outcome).reason, "idle_timeout");
  await f.close();
  f.open();
  await f.send("resume", jobId);
  f.turns[2].resolve(done("delivered", "native"));
  await tick();
  assert.equal(f.job().state, "completed");
  await f.send("more", jobId);
  assert.equal(f.job().delivery, null);
  assert.equal(f.job().outcome, null);
  assert.equal(f.job().workspace, cwd);
  for (const turn of f.turns.slice(1)) {
    assert.equal(turn.sessionId, "native");
    assert.equal(readFileSync(join(turn.cwd, "work"), "utf8"), "preserved");
  }
  for (const task of ["start", "retry", "resume", "more"]) assert.ok(f.turns[3].prompt.includes("  original " + task + "\n"));
});

test("queued edits survive restart and drain together after a failed turn without a stale delivery", async t => {
  const f = fixture(t);
  const { jobId } = await f.send("build");
  for (const task of ["extra", "last"]) {
    assert.deepEqual(await f.send(task, jobId), { jobId, runtimeId: "builder", status: "running", queued: true });
  }
  assert.equal(f.turns[0].signal.aborted, false);
  assert.equal(f.turns.length, 1);
  const pending = JSON.parse(f.job().mailbox);
  assert.equal(f.dispatcher.dispatched(pending[0].seq), true);
  assert.deepEqual(pending.map(item => item.task), ["extra", "last"]);
  await f.close();
  f.open();
  f.dispatcher.start(() => {}, e => f.errors.push(e));
  await tick();
  f.turns[1].resolve({ ...done("obsolete", "native"), status: "failed" });
  await tick();
  assert.equal(f.events("worker").length, 0);
  assert.equal(f.job().mailbox, null);
  assert.equal(f.job().seq, pending[1].seq);
  assert.equal(f.turns[2].sessionId, "native");
  assert.equal(f.turns[2].cwd, f.turns[0].cwd);
  assert.match(f.turns[2].prompt, /original build[\s\S]*original extra[\s\S]*original last/);
  await f.send("finally", jobId);
  f.turns[2].resolve(done("superseded", "native"));
  await tick();
  assert.equal(f.events("worker").length, 0);
  assert.match(f.turns[3].prompt, /original finally/);
  f.turns[3].resolve(done("all done", "native"));
  await tick();
  assert.equal(f.events("worker").length, 1);
  assert.equal(JSON.parse(f.events("worker")[0].text).worker, "all done");
});

test("manager MCP defaults to queuing, exposes explicit interruption and never offers worker notices", async t => {
  const f = fixture(t);
  const { jobId } = await f.send("build");
  f.harness.runtime.runTurn = turn => mcp(turn, async (call, tools) => {
    assert.ok(!tools.includes("notify_user"));
    await call("notify_user", { text: "manager" }, true);
    const interrupt = turn.prompt.endsWith("redirect");
    const receipt = JSON.parse(await call("delegate", { task: "update", jobId, ...(interrupt && { interrupt }) }));
    assert.equal(receipt.jobId, jobId);
    assert.equal(!!receipt.queued, !interrupt);
    return done("sent");
  });
  await f.harness.handle([f.row("add checks")], signal());
  assert.equal(f.turns[0].signal.aborted, false);
  await f.harness.handle([f.row("redirect")], signal());
  await tick();
  assert.equal(f.turns[0].signal.aborted, true);
  assert.match(f.turns[1].prompt, /add checks[\s\S]*redirect/);
});

test("delegate changes effort on the same job without steering a different profile into a live turn", async t => {
  const steers = [];
  const f = fixture(t, {}, { capabilities: { ...caps, steer: true }, async steer(...args) { steers.push(args); } });
  let jobId;
  async function delegate(task, effort) {
    const row = f.row(task);
    let receipt;
    f.harness.runtime.runTurn = turn => mcp(turn, async call => {
      if (!jobId) await call("delegate", { task, effort: "unknown" }, true);
      receipt = JSON.parse(await call("delegate", { task, runtimeId: "builder", jobId, effort }));
      jobId ??= receipt.jobId;
      assert.equal(receipt.jobId, jobId);
      return done("sent");
    });
    await f.harness.handle([row], signal());
    f.store.finish([row]);
    await tick();
    return receipt;
  }
  async function finish() {
    f.turns.at(-1).resolve(done("done", "native"));
    await tick();
  }
  await delegate("start");
  assert.equal(f.turns[0].effort, undefined);
  await finish();
  await delegate("draft", "low");
  assert.equal((await delegate("audit", "high")).queued, true);
  assert.equal((await delegate("include examples")).queued, true);
  assert.equal(f.turns.length, 2);
  assert.equal(f.turns[1].signal.aborted, false);
  assert.deepEqual(steers, []);
  await finish();
  assert.match(f.turns[2].prompt, /audit[\s\S]*include examples/);
  await finish();
  await f.close();
  f.open();
  await delegate("continue");
  await finish();
  await delegate("polish", "low");
  assert.equal((await delegate("small edit", "low")).queued, false);
  assert.equal(steers.length, 1);
  await finish();
  assert.deepEqual(f.turns.map(turn => turn.effort), [undefined, "low", "high", "high", "low"]);
  for (const turn of f.turns.slice(1)) {
    assert.equal(turn.sessionId, "native");
    assert.equal(turn.cwd, f.turns[0].cwd);
  }
  assert.equal(f.job().id, jobId);
});

test("native steer consumes follow-ups once and an explicit interruption preserves queued edits", async t => {
  const steers = [];
  const f = fixture(t, {}, { capabilities: { ...caps, steer: true }, async steer(...args) {
    if (steers.length) throw Error("busy");
    steers.push(args);
  } });
  const { jobId } = await f.send("start");
  assert.equal((await f.send("keep building", jobId)).queued, false);
  const [first] = f.turns;
  assert.equal(steers[0][0], first.sessionId);
  assert.ok(steers[0][1].includes("  original keep building\n"));
  first.resolve(done("steered", first.sessionId));
  await tick();
  assert.equal(f.job().state, "completed");
  assert.equal(f.turns.length, 1);
  await f.send("more", jobId);
  assert.equal((await f.send("queued", jobId)).queued, true);
  await f.send("now", jobId, true);
  assert.equal(f.turns[1].signal.aborted, true);
  assert.equal(f.turns[2].cwd, first.cwd);
  assert.equal(f.turns[2].sessionId, first.sessionId);
  assert.match(f.turns[2].prompt, /original keep building[\s\S]*original queued[\s\S]*original now/);
});

test("editing an unclaimed local gate withdraws it atomically and resumes in place", async t => {
  const notes = [];
  const f = fixture(t, {}, {}, [noteTool(notes)]);
  const { jobId } = await f.send("save");
  await mcp(f.turns[0], call => call("save_note", { markdown: "old" }));
  f.turns[0].resolve(done("", "native"));
  await tick();
  const [gate] = f.store.pending(owner.threadId);
  await f.harness.handle([f.row("pending?")], signal());
  const view = f.prompts[0].split("Pending confirmations\n")[1].split("\n")[0];
  assert.deepEqual(JSON.parse(view), [{ index: 1, summary: gate.summary }]);
  await assert.rejects(f.dispatcher.dispatch(f.row("wrong", { ...owner, userId: "other" }), { task: "edit", jobId }, "", signal()));
  assert.equal(f.store.pending(owner.threadId).length, 1);
  await f.send("edit", jobId);
  assert.equal(f.store.db.prepare("SELECT state FROM pending_gates WHERE id=?").pluck().get(gate.id), "rejected");
  assert.equal(f.job().gateId, null);
  assert.equal(f.events("gate").length, 0);
  await assert.rejects(f.harness.gates.decide(owner.threadId, gate.id, true, owner.userId), /already/);
  assert.equal(f.turns[1].cwd, f.turns[0].cwd);
  assert.equal(f.turns[1].sessionId, "native");
  assert.match(f.turns[1].prompt, /original edit/);
  await mcp(f.turns[1], call => call("save_note", { markdown: "new" }));
  f.turns[1].resolve(done("", "native"));
  await tick();
  await f.harness.gates.decide(owner.threadId, f.job().gateId, true, owner.userId);
  f.dispatcher.receipt(f.events("gate")[0]);
  await tick();
  assert.equal(f.turns[2].cwd, f.turns[0].cwd);
  assert.deepEqual(notes, ["new"]);
});

test("preflight checks without MCP evidence, none skips checks and both deliver the actual reply", async t => {
  for (const verify of ["none", "preflight"]) {
    const f = fixture(t, { verify, check: { command: process.execPath, args: ["-e",
      "process.exit(require('fs').readFileSync(0,'utf8').includes('success') ? 0 : 5)"] } });
    await f.hub.start();
    const { jobId } = await f.send("run");
    const reply = "success " + "x".repeat(1000) + " conclusion";
    f.turns[0].resolve(done(reply));
    await f.hub.drain();
    assert.equal(f.job().state, "completed");
    assert.ok(f.prompts[0].includes(reply));
    await f.send("check", jobId);
    f.turns[1].resolve(done("failure"));
    await f.hub.drain();
    assert.equal(f.job().state, verify === "none" ? "completed" : "unverified");
    await f.send("artifact", jobId);
    const artifacts = [{ label: "file", uri: "file:///missing" }];
    f.turns[2].resolve({ ...done("submission"), artifacts });
    await f.hub.drain();
    if (verify === "none") assert.deepEqual(JSON.parse(f.events("worker")[2].text).artifacts, artifacts);
    else assert.equal(f.job().state, "unverified");
  }
});

test("only strict registration requires a verifier", t => {
  const f = fixture(t);
  const gates = new Gates(f.store, [], () => {});
  const dispatcher = new Dispatcher(f.store, gates);
  assert.throws(() => dispatcher.register(f.worker), /Verifier/);
  dispatcher.register(f.worker, { verify: "preflight" });
});

test("notify_user reaches the channel immediately, filters credentials and scopes history to its owner", async t => {
  const f = fixture(t);
  await f.hub.start();
  const { jobId } = await f.send("inspect");
  await mcp(f.turns[0], async (call, names) => {
    assert.ok(names.includes("notify_user"));
    await call("notify_user", { text: "go https://example.org/login\nAuthorization: Bearer hidden\ncookie=bad" });
    assert.deepEqual(f.sent, [[owner.threadId, "go https://example.org/login", "L2_INTERRUPT"]]);
    await call("notify_user", { text: "see https://example.org/?%74oken=private" }, true);
    await call("notify_user", { text: "https://alice:pass@example.org/" }, true);
    await call("notify_user", { text: "second" });
    await call("notify_user", { text: "third" });
    await call("notify_user", { text: "too many" }, true);
  });
  assert.equal(f.sent.length, 3);
  assert.equal(f.events("notice").length, 3);
  assert.ok(f.events("notice").every(r => r.state === "done" && r.dedupKey.startsWith("notice/" + jobId + "/")));
  assert.equal(f.prompts.length, 0);
  await f.harness.handle([f.row("clicked")], signal());
  assert.ok(f.prompts[0].includes("Recent worker notices sent to user"));
  assert.match(f.prompts[0], /example.org\/login.*second.*third/);
  assert.doesNotMatch(f.prompts[0], /hidden|private"|alice:pass|too many/);
  await f.harness.handle([f.row("other", { ...owner, userId: "other" })], signal());
  assert.ok(!f.prompts[1].includes("Recent worker notices"));
});

test("a host-defined notify_user keeps its own permissions and behavior", async t => {
  const f = fixture(t, {}, {}, [{ name: "notify_user", roles: ["worker"], description: "host", access: "read",
    parameters: { type: "object" }, async execute() { return "host result"; } }]);
  await f.hub.start();
  await f.send("inspect");
  await mcp(f.turns[0], async call => assert.equal(await call("notify_user"), "host result"));
  assert.deepEqual(f.sent, []);
});

test("gate decisions require a complete short answer and an unambiguous 1-based choice", () => {
  for (const text of [" 好的？ ", "Y!", "确认 1。", "ok", "批准"]) {
    assert.deepEqual(parseGateDecision(text, 1), { approve: true, index: 0 });
  }
  assert.deepEqual(parseGateDecision("不同意", 1), { approve: false, index: 0 });
  assert.deepEqual(parseGateDecision("reject 2", 3), { approve: false, index: 1 });
  assert.deepEqual(parseGateDecision("允许 1", 2), { approve: true, index: 0 });
  for (const text of ["确认", "好，先改完再发", "确认 2 但别提交", "yes 0", "reject 3", "ok 1\nwait"]) {
    assert.equal(parseGateDecision(text, 2), undefined);
  }
  assert.equal(parseGateDecision("yes", 0), undefined);
  assert.equal(parseGateDecision("yes 2", 1), undefined);
});
