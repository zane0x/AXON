import test from "node:test";
import assert from "node:assert/strict";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { join, resolve } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { AgyRuntime, Harness, Store } from "axon";
import { caps, noteTool } from "./mcp-client.mjs";

const sessionId = "agy-session";
const mcpEndpoint = "http://127.0.0.1:1/mcp/private-endpoint";
const completed = { status: "completed", sessionId, reply: "自然语言回复" };

function fixture(t) {
  mkdirSync(".axon", { recursive: true });
  const cwd = mkdtempSync(resolve(".axon", "agy-"));
  t.after(() => rmSync(cwd, { recursive: true, force: true }));
  const file = join(cwd, "calls");
  const runtime = (mode = "normal", overrides = {}) => new AgyRuntime({
    binary: process.execPath, args: [resolve("test/fixtures/agy.mjs")], timeoutMs: 4000,
    env: { AGY_CALLS: file, AGY_FIXTURE: mode, MARKER: "ok", GITHUB_TOKEN: "hidden", GEMINI_API_KEY: "fake-key" },
    ...overrides,
  });
  const calls = () => existsSync(file) ? readFileSync(file, "utf8").split("\n").filter(Boolean).map(line => JSON.parse(line)) : [];
  const input = { role: "worker", readOnly: false, cwd, prompt: " --flag\n你好 $HOME " };
  return { runtime, input, calls };
}

test("Agy requires a writable worker and explicit cwd before spawning", async t => {
  const { runtime, input, calls } = fixture(t);
  const agy = runtime();
  assert.equal(agy.id, "agy");
  assert.equal(runtime("normal", { id: "custom" }).id, "custom");
  assert.deepEqual(agy.capabilities, { mcp: true, resume: true, sandboxReadOnly: false });
  for (const override of [{ role: "manager" }, { role: "verifier" }, { readOnly: true }, { readOnly: undefined },
    { cwd: undefined }, { cwd: " " }]) {
    await assert.rejects(agy.runTurn({ ...input, ...override }));
  }
  assert.deepEqual(calls(), []);
  await assert.rejects(runtime("normal", { sandbox: "danger-full-access" }).runTurn({ ...input, readOnly: true }));
  assert.throws(() => runtime("normal", { sandbox: "always" }), /sandbox/);
  for (const flag of ["--dangerously-skip-permissions", "--dangerously-skip-permissions=true",
    "--sandbox", "--sandbox=false", "--add-dir"]) {
    await assert.rejects(runtime("normal", { args: [flag] }).runTurn(input), /reserved/);
  }
});

test("Agy sends ACP v1 prompts verbatim and uses only the current HTTP MCP endpoint", async t => {
  const { runtime, input, calls } = fixture(t);
  const systemPrompt = "Check the workspace.";
  assert.deepEqual(await runtime().runTurn({ ...input, systemPrompt, mcpEndpoint }), completed);
  const next = mcpEndpoint + "-new";
  assert.deepEqual(await runtime().runTurn({ ...input, sessionId, mcpEndpoint: next }), completed);
  assert.deepEqual(await runtime("load").runTurn({ ...input, sessionId }), completed);
  const launches = calls().filter(c => c.args);
  assert.equal(launches.length, 3);
  for (const launch of launches) {
    assert.deepEqual(launch, { args: ["acp", "--stdio"], cwd: input.cwd, marker: "ok", github: false });
  }
  const requests = calls().filter(c => c.method);
  const methods = ["session/new", "session/resume", "session/load"];
  assert.deepEqual(requests.map(r => r.method), methods.flatMap(m => ["initialize", m, "session/prompt"]));
  for (const [i, url] of [mcpEndpoint, next, undefined].entries()) {
    const [init, session, turn] = requests.slice(i * 3);
    assert.equal(init.params.protocolVersion, 1);
    assert.equal(session.params.cwd, input.cwd);
    assert.equal(session.params.sessionId, i ? sessionId : undefined);
    assert.deepEqual(session.params.mcpServers, url ? [{ type: "http", name: "axon", url, headers: [] }] : []);
    assert.equal(turn.params.sessionId, sessionId);
    assert.deepEqual(turn.params.prompt.at(-1), { type: "text", text: input.prompt });
  }
  assert.equal(requests[2].params.prompt[0].text, systemPrompt);
});

test("Agy selects a model before resolving effort against its updated choices on new and resumed sessions", async t => {
  const { runtime, input, calls } = fixture(t);
  const byName = { model: "gEMINI pRO", effort: "high" };
  const byProfile = { model: "flash", effort: "low", profiles: { high: { model: "pro", effort: "xhigh" } } };
  for (const [options, extra, method, level] of [
    [byName, {}, "session/new", "deep"],
    [byProfile, { sessionId, effort: "high" }, "session/resume", "xhigh"],
    [{ ...byProfile, effort: "high" }, { sessionId }, "session/load", "xhigh"],
  ]) {
    const start = calls().length;
    const agy = runtime(method === "session/load" ? "load" : "normal", options);
    assert.deepEqual(await agy.runTurn({ ...input, ...extra }), completed);
    const [launch, ...requests] = calls().slice(start);
    assert.deepEqual(launch.args, ["acp", "--stdio"]);
    assert.deepEqual(requests.map(r => r.method),
      ["initialize", method, "session/set_config_option", "session/set_config_option", "session/prompt"]);
    assert.deepEqual(requests.slice(2, 4).map(r => r.params), [
      { sessionId, configId: "model", value: "pro" },
      { sessionId, configId: "thought_level", value: level },
    ]);
  }
});

test("Agy reports unsupported model, effort or auto mode before sending the prompt", async t => {
  const { runtime, input, calls } = fixture(t);
  for (const [options, error] of [
    [{ model: "unavailable" }, /model/i],
    [{ model: "pro", effort: "medium" }, /effort|thought_level/i],
    [{ sandbox: "workspace-write" }, /auto/i],
  ]) {
    const result = await runtime("no-auto", options).runTurn(input);
    assert.equal(result.status, "failed");
    assert.match(result.reply, error);
  }
  const ignored = await runtime("unchanged", { model: "pro" }).runTurn(input);
  assert.equal(ignored.status, "failed");
  assert.match(ignored.reply, /model/);
  assert.ok(!calls().some(c => c.method === "session/prompt"));
  assert.deepEqual(await runtime("grouped", { effort: "xhigh" }).runTurn(input), completed);
  assert.equal(calls().at(-2).params.value, "extended");
});

test("Agy isolates sandbox flags and never grants a permission request based on sandbox selection", async t => {
  const { runtime, input, calls } = fixture(t);
  for (const [sandbox, flags] of [
    ["ask", []], ["workspace-write", ["--sandbox"]], ["danger-full-access", ["--dangerously-skip-permissions"]],
  ]) {
    assert.deepEqual(await runtime("normal", { sandbox }).runTurn(input), completed);
    const start = calls().length;
    const result = await runtime("permission", { sandbox }).runTurn(input);
    assert.equal(result.status, "failed", sandbox);
    const [launch, ...requests] = calls().slice(start);
    assert.deepEqual(launch.args.filter(arg => !["acp", "--stdio"].includes(arg)), flags);
    const auto = sandbox === "workspace-write";
    assert.deepEqual(requests.filter(r => r.method).map(r => r.method),
      ["initialize", "session/new", ...(auto ? ["session/set_mode"] : []), "session/prompt"]);
    if (auto) assert.deepEqual(requests[2].params, { sessionId, modeId: "auto" });
    assert.deepEqual(requests.find(r => r.id === "ask")?.result.outcome, { outcome: "cancelled" });
  }
});

test("Agy fails closed on incompatible capabilities or an unknown session without starting over", async t => {
  const { runtime, input, calls } = fixture(t);
  for (const [mode, extra, method] of [
    ["bad-version", {}], ["no-http", { mcpEndpoint }], ["no-resume", { sessionId }],
    ["normal", { sessionId: "missing" }, "session/resume"], ["broken-resume", { sessionId }, "session/resume"],
    ["load", { sessionId: "missing" }, "session/load"],
  ]) {
    const start = calls().length;
    const result = await runtime(mode).runTurn({ ...input, ...extra });
    assert.equal(result.status, "failed", mode);
    assert.deepEqual(calls().slice(start + 1).map(c => c.method), method ? ["initialize", method] : ["initialize"], mode);
  }
  assert.deepEqual(await runtime("no-http").runTurn(input), completed);
});

test("Agy requires explicit one-time permission even if the agent reports success after denial", async t => {
  const { runtime, input, calls } = fixture(t);
  for (const onPermission of [undefined, async () => "forever", async () => "unknown"]) {
    const result = await runtime("permission", { onPermission }).runTurn(input);
    assert.equal(result.status, "failed");
    assert.notEqual(result.reply, completed.reply);
  }
  const onPermission = async ({ options }) => options.find(o => o.kind === "allow_once").optionId;
  assert.deepEqual(await runtime("permission", { onPermission }).runTurn(input), completed);
  const cancelled = { outcome: "cancelled" };
  assert.deepEqual(calls().filter(c => c.id === "ask").map(c => c.result.outcome),
    [cancelled, cancelled, cancelled, { outcome: "selected", optionId: "once" }]);
});

test("Agy keeps completed new and resumed turns when AXON must reap the ACP process", { timeout: 8000 }, async t => {
  const { runtime, input, calls } = fixture(t);
  const agy = runtime("linger", { sandbox: "workspace-write" });
  const first = await agy.runTurn(input);
  assert.deepEqual(first, { ...completed, reply: "first" });
  const second = await agy.runTurn({ ...input, sessionId: first.sessionId });
  assert.deepEqual(second, { ...completed, reply: "first+second" });
  const peers = calls().filter(c => c.lingering);
  assert.equal(peers.length, 2);
  for (const peer of peers) assert.throws(() => process.kill(peer.lingering, 0), { code: "ESRCH" });
});

test("Agy honors cancellation while waiting for the ACP process to close", { timeout: 6000 }, async t => {
  const { runtime, input, calls } = fixture(t);
  const agy = runtime("linger");
  const turn = agy.runTurn(input);
  while (!calls().some(c => c.lingering)) await delay(10, null, { signal: t.signal });
  await agy.cancel(sessionId);
  assert.deepEqual(await turn, { sessionId, status: "aborted", reply: "" });
});

test("Agy rejects incomplete turns, malformed streams and provider errors without leaking secrets", async t => {
  const { runtime, input } = fixture(t);
  for (const mode of ["empty", "bad-stop", "broken", "error", "exit", "late-error", "truncated", "self-kill"]) {
    const result = await runtime(mode).runTurn({ ...input, mcpEndpoint });
    assert.equal(result.status, "failed", mode);
    if (mode === "late-error" || mode === "self-kill") assert.match(result.reply, /abnormally/);
    if (mode === "truncated") assert.match(result.reply, /before returning a result/);
    assert.doesNotMatch(result.reply, /private-endpoint|fake-key|private reasoning|unrelated/);
  }
  const timed = await runtime("hold", { timeoutMs: 300 }).runTurn(input);
  assert.equal(timed.status, "failed");
  assert.match(timed.reply, /timed out|timeout/i);
});

test("Agy sends session/cancel to interrupt a running prompt", { timeout: 6000 }, async t => {
  const { runtime, input, calls } = fixture(t);
  const control = new AbortController();
  const running = runtime("hold").runTurn({ ...input, signal: control.signal });
  while (!calls().some(c => c.method === "session/prompt")) await delay(10, null, { signal: t.signal });
  control.abort();
  const result = await running;
  assert.equal(result.status, "aborted");
  assert.equal(result.reply, "");
  const cancel = calls().find(c => c.method === "session/cancel");
  assert.deepEqual(cancel?.params, { sessionId });
  assert.equal(cancel.id, undefined);
});

test("Agy withdraws live permissions on disconnect and explicit cancellation", { timeout: 8000 }, async t => {
  const { runtime, input } = fixture(t);
  for (const mode of ["permission", "disconnect"]) {
    const ready = Promise.withResolvers();
    const agy = runtime(mode, { onPermission: ({ signal }) => {
      ready.resolve(signal);
      return new Promise(() => {});
    } });
    const turn = agy.runTurn(input);
    const signal = await ready.promise;
    if (mode === "permission") await agy.cancel(sessionId);
    const result = await turn;
    assert.equal(result.status, mode === "permission" ? "aborted" : "failed");
    assert.doesNotMatch(result.reply, /timed out/);
    assert.ok(signal.aborted);
  }
});

test("Agy stores its native session before a live MCP gate and resumes it only after approval", { timeout: 12000 }, async t => {
  const { runtime, input, calls } = fixture(t);
  const state = join(input.cwd, "state"), workspaceRoot = join(input.cwd, "work");
  const notes = [], errors = [];
  const manager = { id: "manager", capabilities: caps, runTurn: assert.fail };
  let store = new Store(state);
  t.after(() => { if (store.db.open) store.close(); });
  const host = options => new Harness(store, manager, [noteTool(notes)], () => {},
    runtime("gate"), undefined, options);
  assert.throws(() => host({}), /workspaceRoot/);
  const options = { workspaceRoot, verify: "preflight" };
  const harness = host(options);
  store.enqueue("user", { threadId: "t", dedupKey: "u", text: "Save" }, "L2_INTERRUPT");
  const row = store.next("t");
  const pending = await harness.dispatcher.dispatch(row, { task: "save" }, "", AbortSignal.timeout(6000));
  store.finish([row]);
  assert.equal(pending.status, "pending_gate");
  const job = () => store.db.prepare("SELECT * FROM worker_jobs").get();
  assert.equal(job().sessionId, sessionId);
  assert.equal(job().state, "waiting_gate");
  assert.deepEqual(notes, []);
  assert.ok(calls().some(c => c.method === "session/cancel"));
  await harness.dispatcher.stop();
  store.close();
  store = new Store(state);
  const restarted = host(options);
  const wake = Promise.withResolvers();
  restarted.dispatcher.start(wake.resolve, error => errors.push(error));
  await restarted.gates.decide("t", pending.gateId, true);
  restarted.dispatcher.receipt(store.next("t"));
  await wake.promise;
  await restarted.dispatcher.stop();
  assert.deepEqual(notes, ["English"]);
  assert.equal(job().state, "completed");
  assert.equal(calls().filter(c => c.method === "session/new").length, 1);
  assert.equal(calls().find(c => c.method === "session/resume").params.sessionId, sessionId);
  assert.deepEqual(errors, []);
});
