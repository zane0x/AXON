import test from "node:test";
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { randomBytes } from "node:crypto";
import { existsSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { EventHub, Harness, Store, WsNodeRuntime, connectWsNode } from "axon";

const ctx = { threadId: "team", userId: "alice", prompt: "  Inspect #68.\nNever publish.  ", runId: "test-run" };
const answer = reply => ({ status: "completed", sessionId: "stage", reply });
const agent = { id: "report", kind: "agent", promptTemplate: "Review. Feedback {{failure}}" };
const check = { id: "check", kind: "script", command: "verify", onFail: "rework_prev" };
const approval = { id: "accept", kind: "human_gate", gateSummary: "Accept?" };
const plan = (...steps) => ({ id: "review", description: "A review", steps });
const command = code => ({ command: process.execPath, args: ["-e", code] });
const runtime = (runTurn, mcp = false) => ({
  id: "native", capabilities: { mcp, sandboxReadOnly: true, resume: false }, runTurn,
});

function fixture(t, runTurn = async () => answer("report"), mcp = false) {
  const dir = mkdtempSync(join(tmpdir(), "axon-loop-"));
  const gates = [], errors = [];
  const adapter = runtime(runTurn, mcp);
  const f = {
    gates, dir,
    open(template, options = {}) {
      const store = f.store = new Store(dir);
      const host = f.host = new Harness(store, adapter, [], gate => { gates.push(gate); return new Promise(() => {}); });
      f.runner = host.loops.register(template, { runtimes: [adapter], ...options });
      host.gates.recover();
      f.hub = new EventHub(store, { async start() {}, async stop() {} }, "native", host.handle, e => errors.push(e));
    },
    decide(id, vote) { return f.host.gates.decide(ctx.threadId, id, vote, ctx.userId); },
    async close() {
      await f.hub?.stop();
      if (f.store?.db.open) f.store.close();
    },
  };
  t.after(async () => {
    await f.close();
    rmSync(dir, { force: true, recursive: true });
    assert.deepEqual(errors, []);
  });
  return f;
}

test("loop saves evidence, gates without blocking and resumes once after a lost wake and process restart", async t => {
  const calls = [];
  const f = fixture(t, async turn => {
    assert.equal(turn.role, "worker");
    assert.equal(turn.readOnly, true);
    assert.ok(turn.prompt.endsWith(ctx.prompt));
    assert.equal(turn.mcpEndpoint, undefined);
    calls.push(turn.prompt);
    return { ...answer("report"), artifacts: [{ label: "source", uri: "task://68" }] };
  });
  const template = plan(agent, check, approval, { ...agent, id: "wrap" });
  const options = { commands: { verify: command(`
    const { prompt, previous } = JSON.parse(require("fs").readFileSync(0,"utf8"))
    if (previous.artifacts[0].uri !== "task://68" || !prompt.endsWith("  ")) process.exit(2)
    console.log("checked")
  `) } };
  f.open(template, options);
  const [a, b] = await Promise.all([f.runner.start("review", ctx), f.runner.start("review", ctx)]);
  assert.equal(a.state, "waiting_gate");
  assert.deepEqual(a.pending, { status: "pending_gate", gateId: a.gateId, summary: approval.gateSummary });
  assert.equal(a.gateId, b.gateId);
  assert.equal(a.gateId, f.gates[0].id);
  assert.equal(f.gates.length, 1);
  assert.deepEqual(a.attempts.map(x => x.state), ["completed", "completed"]);
  assert.equal(JSON.parse(f.gates[0].args).attempts[1].reply, "checked\n");
  assert.equal(calls.length, 1);
  await assert.rejects(f.runner.start("review", { ...ctx, userId: "bob" }), /identity/);
  await assert.rejects(f.host.gates.decide(ctx.threadId, a.gateId, true, "bob"), /Unknown/);
  await f.close();
  f.open(template, options);
  await f.hub.start();
  assert.equal(f.runner.get(a.runId).gateId, a.gateId);
  await f.decide(a.gateId, true);
  await f.close();
  f.open(template, options);
  await f.hub.start();
  await f.hub.drain();
  const final = await f.runner.resume(a.runId);
  assert.equal(final.state, "completed");
  assert.deepEqual(final.attempts.map(a => a.stepId), ["report", "check", "accept", "wrap"]);
  assert.equal(calls.length, 2);
  assert.equal(f.gates.length, 1);
  await assert.rejects(f.decide(a.gateId, true), /already/);
});

test("a decision through the active hub resumes the next step and rejection never authorizes it", async t => {
  let calls = 0;
  const f = fixture(t, async () => { calls++; return answer("ok"); });
  f.open(plan(approval, agent));
  await f.hub.start();
  for (const vote of [false, true]) {
    const run = await f.runner.start("review", { ...ctx, runId: String(vote) });
    await f.decide(run.gateId, vote);
    f.hub.wake(ctx.threadId);
    await f.hub.drain();
    assert.equal(f.runner.get(run.runId).state, vote ? "completed" : "rejected");
    assert.equal(calls, Number(vote));
  }
});

test("script aliases are fixed by the host, input only goes to stdin, MCP stays read-only", async t => {
  const f = fixture(t, async turn => {
    const client = new Client({ name: "loop", version: "1" });
    await client.connect(new StreamableHTTPClientTransport(new URL(turn.mcpEndpoint)));
    try {
      const names = (await client.listTools()).tools.map(item => item.name);
      assert.ok(names.includes("verbatim"));
      for (const tool of ["loop_checkpoint", "delegate", "dispatch_worker", "remember"]) {
        assert.ok(!names.includes(tool));
        assert.ok((await client.callTool({ name: tool, arguments: {} })).isError);
      }
      return answer("ok");
    } finally { await client.close(); }
  }, true);
  f.open(plan(agent, check), { commands: { verify: command("process.stdin.pipe(process.stdout)") } });
  const marker = join(f.dir, "unwanted");
  const prompt = "$(touch " + marker + ")";
  const run = await f.runner.start("review", { ...ctx, prompt });
  assert.equal(run.state, "completed");
  assert.equal(JSON.parse(run.attempts[1].reply).prompt, prompt);
  assert.equal(existsSync(marker), false);
  for (const name of ["toString", "__proto__", "node -e 'process.exit()'"]) {
    assert.throws(() => f.runner.register({ ...plan({ ...check, command: name }), id: name }), /registered/);
  }
  const unsafe = { ...runtime(() => {}), capabilities: { mcp: false, sandboxReadOnly: false, resume: false } };
  assert.throws(() => f.runner.register({ ...plan(agent), id: "unsafe" }, { runtimes: [unsafe] }), /read-only/);
});

test("a failed check repeats only its preceding agent, carrying feedback and original text", async t => {
  const calls = [];
  const f = fixture(t, async turn => { calls.push(turn.prompt); return answer(calls.length === 1 ? "draft" : "fixed"); });
  f.open(plan({ id: "init", kind: "script", command: "init" }, agent, check), { commands: {
    init: command("console.log('init')"),
    verify: command(`if (JSON.parse(require("fs").readFileSync(0,"utf8")).previous.reply !== "fixed") {
      console.error("missing citation"); process.exit(9)
    }`),
  } });
  const run = await f.runner.start("review", ctx);
  assert.equal(run.state, "completed");
  assert.deepEqual(run.attempts.map(a => a.stepId), ["init", "report", "check", "report", "check"]);
  assert.equal(run.attempts[2].exitCode, 9);
  assert.ok(calls[1].includes("missing citation") && calls[1].endsWith(ctx.prompt));
});

test("two reworks exhaust the budget. Acknowledging an escalation cannot turn it into success", async t => {
  const f = fixture(t);
  const config = { commands: { verify: command("process.exit(3)") } };
  f.open(plan(agent, check, approval), config);
  const stopped = await f.runner.start("review", ctx);
  assert.equal(stopped.state, "escalated");
  assert.equal(stopped.attempts.length, 6);
  assert.equal(f.gates.length, 1);
  await f.close();
  f.open(plan(agent, check, approval), config);
  await f.decide(stopped.gateId, true);
  const result = await f.runner.resume(stopped.runId);
  assert.equal(result.state, "failed");
  assert.equal(result.attempts.length, 6);
  assert.equal(f.gates.length, 1);
});

test("explicit escalation, missing evidence of execution and a changed command fail closed", async t => {
  const f = fixture(t);
  const template = plan(agent, { ...check, onFail: "escalate" });
  f.open(template, { commands: { verify: command("process.exit(1)") } });
  const run = await f.runner.start("review", ctx);
  assert.equal(run.state, "escalated");
  assert.equal(run.attempts.length, 2);
  await f.close();
  f.open(template, { commands: { verify: command("process.exit(0)") } });
  await assert.rejects(f.runner.resume(run.runId), /policy/);
});

test("a hard exit mid-script cannot replay the side effect or rerun a completed step", async t => {
  const f = fixture(t);
  const marker = join(f.dir, "executed");
  const template = plan(agent, check);
  const options = { commands: { verify: command(`
    require("fs").appendFileSync(${JSON.stringify(marker)}, "1")
    process.kill(process.ppid, "SIGKILL")
  `) } };
  const child = spawnSync(process.execPath, ["--input-type=module", "-e", `
    import {Store,Harness} from "axon"
    const pi = {id:"native", capabilities:{mcp:false,sandboxReadOnly:true,resume:false},
      async runTurn(){return {status:"completed",reply:"ready",sessionId:"s"}}}
    const host = new Harness(new Store(${JSON.stringify(f.dir)}),pi,[],()=>{})
    host.loops.register(${JSON.stringify(template)}, {runtimes:[pi], ...${JSON.stringify(options)}})
    await host.loops.start("review",${JSON.stringify(ctx)})
  `], { timeout: 10000 });
  assert.equal(child.signal, "SIGKILL");
  f.open(template, options);
  await f.runner.recover();
  const run = f.runner.get(ctx.runId);
  assert.equal(run.state, "escalated");
  assert.deepEqual(run.attempts.map(a => a.state), ["completed", "uncertain"]);
  assert.equal(readFileSync(marker, "utf8"), "1");
});

const im = { id: "1", channelId: "trusted", threadId: ctx.threadId, userId: ctx.userId, text: ctx.prompt, timestamp: 10 };
const authorize = { ...approval, id: "authorize", gateSummary: "Send this request to the isolated workspace?" };
const update = { id: "update", kind: "agent", runtimeId: "queue", readOnly: false, promptTemplate: "Task {{previous}}" };

function queued() {
  const turns = [], cancelled = [], reads = [];
  const worker = {
    id: "queue", capabilities: { mcp: false, sandboxReadOnly: false, resume: true },
    async runTurn(turn) { turns.push(turn); return { ...answer("accepted"), sessionId: "job-" + turns.length }; },
    async status(id) { reads.push(id); return { state: "completed" }; },
    async cancel(id) { cancelled.push(id); },
  };
  const remote = {
    async collect(sessionId) {
      return { ...answer("see report"), sessionId, artifacts: [{ label: "report", uri: "task://" + sessionId }] };
    },
    async readArtifact(artifact, owner) {
      assert.equal(artifact.uri, "task://" + owner.sessionId);
      assert.equal(owner.userId, ctx.userId);
      return "isolated workspace evidence";
    },
  };
  return { turns, cancelled, reads, worker, remote };
}

test("IM delivery, approval preview, async receipt, script and read-only evidence review survive restart", async t => {
  const { worker, turns, reads, remote } = queued();
  const audit = [];
  const reader = runtime(async turn => { audit.push(turn); return answer("analysis"); });
  const token = randomBytes(32).toString("hex");
  const desk = await WsNodeRuntime.listen({ id: "desk", token });
  const node = connectWsNode({ url: desk.url, token, runtime: reader, cwd: tmpdir() });
  t.after(async () => { node.close(); await desk.close(); });
  await desk.waitForNode();
  const f = fixture(t);
  const config = {
    runtimes: [reader, worker, desk], remote: { queue: remote },
    commands: { verify: command(`
      const {previous}=JSON.parse(require("fs").readFileSync(0,"utf8"))
      if(previous.evidence[0].result !== "isolated workspace evidence") process.exit(1)
      console.log("checked")
    `) },
  };
  const template = plan(agent, authorize, update, check,
    { ...agent, id: "audit", runtimeId: desk.id, promptTemplate: "Verify {{evidence}} and {{previous}}" }, approval);
  f.open(template, config);
  const request = await f.runner.fromMessage(template.id, im);
  const preview = JSON.parse(f.gates[0].args).next;
  assert.equal(preview.readOnly, false);
  assert.equal(preview.prompt, "Task analysis\n" + ctx.prompt);
  assert.equal((await f.runner.fromMessage(template.id, im)).gateId, request.gateId);
  assert.equal(turns.length, 0);
  await f.decide(request.gateId, true);
  const submitted = await f.runner.resume(request.runId);
  assert.equal(submitted.state, "remote");
  assert.equal(turns[0].prompt, preview.prompt);
  assert.equal(turns[0].readOnly, false);
  assert.equal(turns[0].cwd, undefined);
  assert.equal(turns[0].mcpEndpoint, undefined);
  assert.deepEqual(reads, []);
  await f.close();
  f.open(template, config);
  await f.runner.recover();
  const final = f.runner.get(submitted.runId);
  assert.equal(final.state, "waiting_gate");
  assert.deepEqual(reads, ["job-1"]);
  assert.equal(turns.length, 1);
  assert.equal(audit.length, 2);
  assert.equal(audit[1].readOnly, true);
  assert.equal(audit[1].cwd, tmpdir());
  assert.ok(!audit[1].prompt.includes("task://") && !audit[1].prompt.includes("job-1"));
  assert.ok(audit[1].prompt.includes("isolated workspace evidence") && audit[1].prompt.includes("checked"));
  assert.ok(audit[1].prompt.endsWith(ctx.prompt));
  await f.decide(final.gateId, true);
  assert.equal((await f.runner.resume(final.runId)).state, "completed");
});

test("a queued worker cannot bypass its write gate on initial submission, rejection or rework", async t => {
  const q = queued();
  const f = fixture(t);
  const config = { runtimes: [q.worker], remote: { queue: q.remote },
    commands: { verify: command("process.exit(7)") } };
  f.open(plan(authorize, update, check), config);
  assert.throws(() => f.runner.register({ ...plan(update), id: "ungated" }, config), /preceding/);
  const run = await f.runner.start("review", ctx);
  await f.decide(run.gateId, true);
  await f.runner.resume(run.runId);
  const rework = await f.runner.resume(run.runId);
  assert.equal(rework.state, "waiting_gate");
  assert.notEqual(rework.gateId, run.gateId);
  assert.equal(q.turns.length, 1);
  await f.decide(rework.gateId, false);
  assert.equal((await f.runner.resume(run.runId)).state, "rejected");
  assert.equal(q.turns.length, 1);
});

test("cancelling a remote task requires owner confirmation for the actual task ID", async t => {
  const q = queued();
  const f = fixture(t);
  f.open(plan(authorize, update), { runtimes: [q.worker], remote: { queue: q.remote } });
  const run = await f.runner.start("review", ctx);
  await f.decide(run.gateId, true);
  await f.runner.resume(run.runId);
  await assert.rejects(f.runner.cancel(run.runId, { ...ctx, userId: "wrong" }), /Unknown/);
  const denied = await f.runner.cancel(run.runId, ctx);
  await f.decide(denied.gateId, false);
  assert.equal((await f.runner.resume(run.runId)).state, "remote");
  const pending = await f.runner.cancel(run.runId, ctx);
  assert.deepEqual(q.cancelled, []);
  await f.decide(pending.gateId, true);
  assert.equal((await f.runner.resume(run.runId)).state, "cancelled");
  await f.runner.resume(run.runId);
  assert.deepEqual(q.cancelled, ["job-1"]);
});

test("an unrelated remote delivery never reaches the script", async t => {
  const q = queued();
  q.remote.collect = async () => answer("unrelated session");
  const f = fixture(t);
  f.open(plan(authorize, update, check), {
    runtimes: [q.worker], remote: { queue: q.remote }, commands: { verify: command("process.exit(0)") },
  });
  const run = await f.runner.start("review", ctx);
  await f.decide(run.gateId, true);
  await f.runner.resume(run.runId);
  const result = await f.runner.resume(run.runId);
  assert.equal(result.state, "escalated");
  assert.equal(result.attempts.length, 2);
});

test("a trusted owner can stop an in-flight read-only turn and late replies stay fenced", async t => {
  const started = Promise.withResolvers();
  const f = fixture(t, async turn => {
    started.resolve();
    await new Promise(resolve => turn.signal.addEventListener("abort", resolve, { once: true }));
    return answer("late");
  });
  f.open(plan(agent, approval));
  const task = f.runner.start("review", ctx);
  await started.promise;
  await assert.rejects(f.runner.cancel(ctx.runId, { ...ctx, threadId: "someone else" }), /Unknown/);
  const cancelled = await f.runner.cancel(ctx.runId, ctx);
  await task;
  assert.equal(cancelled.state, "cancelled");
  assert.equal((await f.runner.resume(ctx.runId)).state, "cancelled");
  assert.equal(f.gates.length, 0);
});

test("restart resumes the interrupted native read-only session without re-running a prior script", async t => {
  const started = Promise.withResolvers();
  const sessions = [];
  const f = fixture(t);
  const marker = join(f.dir, "counter");
  const template = plan({ id: "prepare", kind: "script", command: "prepare" }, agent);
  const local = runtime(async turn => {
    sessions.push(turn.sessionId);
    if (sessions.length === 1) {
      started.resolve();
      await new Promise(resolve => turn.signal.addEventListener("abort", resolve, { once: true }));
    }
    return { ...answer("resumed"), sessionId: turn.sessionId };
  });
  local.capabilities.resume = true;
  const options = { runtimes: [local], commands: {
    prepare: command(`require("fs").appendFileSync(${JSON.stringify(marker)}, "1")`),
  } };
  f.open(template, options);
  const task = f.runner.start("review", ctx);
  await started.promise;
  await f.close();
  await task;
  f.open(template, options);
  await f.runner.recover();
  assert.ok(sessions[0]);
  assert.deepEqual(sessions, [sessions[0], sessions[0]]);
  const run = f.runner.get(ctx.runId);
  assert.equal(run.state, "completed");
  assert.equal(run.attempts.length, 2);
  assert.equal(readFileSync(marker, "utf8"), "1");
});
