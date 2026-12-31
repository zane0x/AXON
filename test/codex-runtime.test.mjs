import test from "node:test";
import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import { randomUUID } from "node:crypto";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { CodexRuntime, Harness, Store } from "axon";

const base = { role: "worker", readOnly: false, prompt: " --flag\n你好 $HOME " };
const thread = "01941331-0123-789a-abcd-0123456789ab";

function fixture(t) {
  mkdirSync(".axon", { recursive: true });
  const cwd = mkdtempSync(resolve(".axon", "codex-"));
  t.after(() => rmSync(cwd, { recursive: true, force: true }));
  const home = join(cwd, "home");
  mkdirSync(home);
  writeFileSync(join(home, "config.toml"), "# unchanged");
  const binary = join(cwd, "cli.mjs");
  writeFileSync(binary, `
import { readFileSync, appendFileSync } from "node:fs";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
const args = process.argv.slice(2);
const prompt = readFileSync(0, "utf8");
const id = args.includes("resume") ? args[args.indexOf("resume")+1] : undefined;
const env = process.env;
appendFileSync("calls", JSON.stringify({args, prompt, flag: env.FLAG, token: !!env.GITHUB_TOKEN})+"\\n");
const emit = event => console.log(JSON.stringify(event));
if (id && id !== "${thread}") {
  if (prompt === "already running") emit({type:"turn.started"});
  console.error("no rollout found for thread id " + id);
  process.exit(1);
}
if (prompt === "check flush" && readFileSync("signals", "utf8") !== "TERM:flushed") process.exit(7);
if (prompt === "exit") { console.error("provider unreachable"); process.exit(7); }
if (prompt === "bad") { console.log("{"); process.exit(0); }
emit({type:"thread.started", thread_id:id ?? "${thread}"});
emit({type:"turn.started"});
emit({type:"item.completed",item:{type:"agent_message", text:"progress"}});
if (prompt === "partial") process.exit(0);
if (prompt === "flush" || prompt === "stuck") {
  process.on("SIGTERM", () => {
    appendFileSync("signals", "TERM");
    if (prompt === "flush") setTimeout(() => {
      appendFileSync("signals", ":flushed");
      process.exit(0);
    }, 450);
  });
  appendFileSync("ready", "1");
  await new Promise(resolve => setTimeout(resolve, 30000));
}
if (prompt === "long") await new Promise(resolve => setTimeout(resolve, 30000));
const url = args.find(v => v.startsWith("mcp_servers.axon.url="));
if (prompt === "error") {
  emit({type:"turn.failed",error:{message:"model unavailable " + url + " " + env.CODEX_API_KEY}});
  process.exit(1);
}
if (url) {
  const client = new Client({name:"test",version:"1"});
  await client.connect(new StreamableHTTPClientTransport(new URL(JSON.parse(url.slice(url.indexOf("=")+1)))));
  await client.listTools();
  const result = await client.callTool({name:"remember",arguments:{markdown:"English"}});
  emit({type:"item.completed",item:{type:"mcp_tool_call",server:"axon",result:{structured_content:result.structuredContent}}});
  await new Promise(resolve => setTimeout(resolve, 30000));
}
emit({type:"item.completed",item:{type:"agent_message",text:"最后一条自然语言回复"}});
emit({type:"item.completed",item:{type:"reasoning",text:"ignore"}});
emit({type:"turn.completed"});
`);
  const options = { binary: process.execPath, args: [binary, "--wrapper"], model: "local",
    env: { FLAG: "ok", GITHUB_TOKEN: "hidden", CODEX_HOME: home, CODEX_API_KEY: "test-key" } };
  const calls = () => readFileSync(join(cwd, "calls"), "utf8").trim().split("\n").map(line => JSON.parse(line));
  return { cwd, options, calls, home };
}

test("Codex restricts native tools by effective sandbox on fresh and resumed turns", async t => {
  const { cwd, options, calls } = fixture(t);
  const router = new CodexRuntime(options);
  assert.equal(router.id, "codex");
  assert.deepEqual(router.capabilities, { mcp: true, resume: true, sandboxReadOnly: true });
  const writer = new CodexRuntime({ ...options, id: "coder", sandbox: "workspace-write" });
  assert.equal(writer.id, "coder");
  const reader = new CodexRuntime({ ...options, sandbox: "read-only" });
  const full = new CodexRuntime({ ...options, sandbox: "danger-full-access" });
  for (const [runtime, input, sandbox] of [
    [router, {}, "read-only"], [reader, {}, "read-only"],
    [writer, { role: "manager" }, "read-only"], [writer, { role: "verifier" }, "read-only"],
    [writer, { readOnly: true }, "read-only"], [full, { readOnly: true }, "read-only"],
    [writer, {}, "workspace-write"], [full, {}, "danger-full-access"],
  ]) {
    const locked = sandbox === "read-only";
    for (const sessionId of [undefined, thread]) {
      const result = await runtime.runTurn({ ...base, cwd, ...input, sessionId });
      assert.deepEqual(result, { status: "completed", sessionId: thread, reply: "最后一条自然语言回复" });
      const { args } = calls().at(-1);
      const values = flag => args.filter((_, i) => args[i-1] === flag);
      assert.deepEqual(values("--sandbox"), [sandbox]);
      if (sessionId) assert.deepEqual(args.slice(-3), ["resume", thread, "-"]);
      else assert.ok(!args.includes("resume"));
      assert.deepEqual(values("--disable"), locked ?
        ["shell_tool", "sleep_tool", "defer_async_user_messaging", "multi_agent_v2"] : []);
      assert.deepEqual(values("--web-search"), locked ? ["disabled"] : []);
      assert.equal(args.includes("--no-subagents"), locked && !sessionId);
      assert.ok(!args.some(arg => arg.includes("code_mode_host") || arg.startsWith("web_search=")));
    }
  }
  for (const { args, prompt, flag, token } of calls()) {
    assert.equal(prompt, base.prompt);
    assert.equal(token, false);
    assert.equal(flag, "ok");
    assert.equal(args[args.indexOf("--model")+1], "local");
    assert.ok(["--wrapper", "exec", "--json", "--ignore-user-config", "--ignore-rules"].every(v => args.includes(v)));
    assert.ok(!args.includes(prompt));
  }
  await assert.rejects(writer.runTurn(base), /explicit cwd/);
});

test("Codex mounts one live AXON endpoint, stops at a pending write and resumes without stale MCP", { timeout: 6000 }, async t => {
  const { cwd, options, calls, home } = fixture(t);
  const store = new Store(cwd);
  t.after(() => store.close());
  const harness = new Harness(store, new CodexRuntime(options), [], () => {});
  store.enqueue("user", { threadId: "A", userId: "alice", text: "remember", dedupKey: "1" }, "L2_INTERRUPT");
  const first = await harness.handle([store.next("A")], AbortSignal.timeout(4500));
  assert.deepEqual(first, { status: "waiting_gate", sessionId: thread, reply: "" });
  assert.equal(store.pending("A")[0].userId, "alice");
  assert.equal(harness.memory.read("A", "MEMORY.md"), "");
  const result = await new CodexRuntime(options).runTurn({ ...base, role: "manager", cwd, readOnly: true, sessionId: first.sessionId });
  assert.equal(result.sessionId, first.sessionId);
  assert.equal(result.status, "completed");
  const [{ args }, { args: resumed }] = calls();
  assert.ok(args.includes("mcp_servers.axon.required=true"));
  assert.ok(args.includes('mcp_servers.axon.default_tools_approval_mode="approve"'));
  assert.ok(!resumed.some(v => v.includes("mcp_servers.axon")));
  assert.ok(resumed.includes("--sandbox") && resumed.indexOf("--sandbox") < resumed.indexOf("resume"));
  assert.ok(resumed.indexOf("shell_tool") > resumed.indexOf("exec") && resumed.indexOf("shell_tool") < resumed.indexOf("resume"));
  assert.equal(resumed[resumed.indexOf("--sandbox")+1], "read-only");
  assert.ok(!resumed.includes("--no-subagents")); // Fresh local prompts only in 0.180.
  assert.ok(resumed.includes("multi_agent_v2") && resumed.includes("sleep_tool") && resumed.includes("defer_async_user_messaging"));
  assert.deepEqual(resumed.slice(-3), ["resume", thread, "-"]);
  assert.equal(readFileSync(join(home, "config.toml"), "utf8"), "# unchanged");
});

test("preassigned worker ID binds once and recovers across instances, missing native threads fail closed", async t => {
  const { cwd, options, calls } = fixture(t);
  const input = { ...base, cwd, sessionId: randomUUID() };
  for (let i = 0; i < 2; i++) assert.equal((await new CodexRuntime(options).runTurn(input)).sessionId, thread);
  assert.deepEqual(calls().map(({args}) => args.includes("resume") && args.at(-2)), [input.sessionId, false, thread]);
  const missing = await new CodexRuntime(options).runTurn({ ...input, sessionId: thread.slice(0, -1) + "c" });
  assert.equal(missing.status, "failed");
  assert.match(missing.reply, /no rollout/);
  const active = await new CodexRuntime(options).runTurn({ ...input, sessionId: randomUUID(), prompt: "already running" });
  assert.equal(active.status, "failed");
  assert.equal(calls().length, 5);
});

test("Codex reports provider, process and stream failures without exposing credentials or progress", async t => {
  const { cwd, options } = fixture(t);
  const adapter = new CodexRuntime(options);
  for (const [prompt, expected] of [["error", /model unavailable/], ["exit", /provider unreachable/],
    ["bad", /Invalid Codex JSONL/], ["partial", /without a complete response/]]) {
    const result = await adapter.runTurn({ ...base, cwd, prompt, mcpEndpoint: "http://127.0.0.1/mcp/private" });
    assert.equal(result.status, "failed");
    assert.match(result.reply, expected);
    assert.doesNotMatch(result.reply, /private|test-key|progress/);
  }
  const missing = await new CodexRuntime({ binary: join(cwd, "missing") }).runTurn({ ...base, cwd });
  assert.equal(missing.status, "failed");
  assert.match(missing.reply, /ENOENT/);
  assert.equal((await adapter.runTurn({ ...base, cwd, signal: AbortSignal.abort() })).status, "aborted");
});

test("aborting a running Codex process discards progress", { timeout: 5000 }, async t => {
  const { cwd, options } = fixture(t);
  const signal = AbortSignal.timeout(750);
  const result = await new CodexRuntime(options).runTurn({ ...base, cwd, prompt: "long", signal });
  assert.equal(result.status, "aborted");
  assert.equal(result.reply, "");
});

test("manager timeout is independent of worker timeout", { timeout: 6000 }, async t => {
  const { cwd, options } = fixture(t);
  const adapter = new CodexRuntime({ ...options, managerTimeoutMs: 80, timeoutMs: 5000 });
  const manager = await adapter.runTurn({ ...base, role: "manager", cwd, prompt: "long" });
  assert.equal(manager.status, "failed");
  assert.match(manager.reply, /timed out/);
  assert.equal((await adapter.runTurn({ ...base, cwd })).status, "completed");
  const shortWorker = new CodexRuntime({ ...options, timeoutMs: 1 });
  assert.equal((await shortWorker.runTurn({ ...base, cwd, role: "manager" })).status, "completed");
});

test("reserved options and session IDs cannot loosen Codex isolation", async () => {
  for (const arg of ["--dangerously-bypass-approvals-and-sandbox", "-sdanger-full-access", "--full-auto",
    "--yolo", "-c", "--config=x", "--sandbox=workspace-write", "--profile", "--add-dir", "-C", "--remote",
    "--output-last-message", "-o", "--effort", "--service-tier=fast", "--enable=shell_tool"]) {
    await assert.rejects(new CodexRuntime({ args: [arg] }).runTurn(base), /reserved/);
  }
  await assert.rejects(new CodexRuntime().runTurn({ ...base, sessionId: "--last" }), /Invalid Codex session/);
});

test("Codex resolves each worker turn's requested profile before forming fresh or resume arguments", async t => {
  const { cwd, options, calls } = fixture(t);
  const profiles = { low: { model: "lite" }, medium: { effort: "low" }, high: { model: "pro", effort: "xhigh" } };
  const runtime = new CodexRuntime({ ...options, effort: "medium", profiles });
  for (const [sessionId, requested, model, effort] of [
    [undefined, undefined, "local", "low"],
    [thread, "high", "pro", "xhigh"],
    [thread, "low", "lite", "low"],
    [thread, "xhigh", "local", "xhigh"],
    [thread, undefined, "local", "low"],
  ]) {
    const result = await runtime.runTurn({ ...base, cwd, sessionId, effort: requested });
    assert.equal(result.status, "completed");
    const { args } = calls().at(-1);
    for (const [flag, value] of [["--model", model], ["--effort", effort]]) {
      assert.deepEqual(args.filter((_, i) => args[i - 1] === flag), [value]);
      if (sessionId) assert.ok(args.indexOf(flag) < args.indexOf("resume"));
    }
    if (sessionId) assert.deepEqual(args.slice(-3), ["resume", thread, "-"]);
  }
  const unset = new CodexRuntime({ ...options, profiles });
  assert.equal((await unset.runTurn({ ...base, cwd })).status, "completed");
  assert.ok(!calls().at(-1).args.includes("--effort"));
});

test("Codex scopes extra roots and networking to workspace writes, and tier to new prompts", async t => {
  const { cwd, options, calls, home } = fixture(t);
  const config = { ...options, sandbox: "workspace-write", writableRoots: [cwd, home], networkAccess: true,
    effort: "xhigh", serviceTier: "fast" };
  const writer = new CodexRuntime(config);
  const first = await writer.runTurn({ ...base, cwd });
  await writer.runTurn({ ...base, cwd, sessionId: first.sessionId });
  const full = new CodexRuntime({ ...config, sandbox: "danger-full-access" });
  await assert.rejects(full.runTurn(base), /explicit cwd/);
  await full.runTurn({ ...base, cwd });
  for (const role of ["manager", "verifier", "worker"]) {
    await full.runTurn({ ...base, role, cwd, readOnly: role === "worker" });
  }
  const log = calls().map(c => c.args);
  assert.deepEqual(log.map(args => args[args.indexOf("--sandbox") + 1]),
    ["workspace-write", "workspace-write", "danger-full-access", "read-only", "read-only", "read-only"]);
  for (const [i, args] of log.entries()) {
    assert.equal(args[args.indexOf("--effort") + 1], "xhigh");
    assert.ok(!args.some(a => a.includes("model_reasoning_effort")));
    if (i === 1) assert.ok(!args.includes("--service-tier") && args.includes("resume"));
    else assert.equal(args[args.indexOf("--service-tier") + 1], "fast");
    assert.equal(args.includes("shell_tool"), i >= 3);
    assert.deepEqual(args.filter((v, k) => args[k-1] === "--add-dir"), i < 2 ? [cwd, home] : []);
    assert.equal(args.includes("sandbox_workspace_write.network_access=true"), i < 2);
  }
  await assert.rejects(new CodexRuntime({ serviceTier: "--config" }).runTurn(base), /tier/);
});

test("Codex gives the rollout time to flush and kills an unresponsive process group", {
  skip: process.platform === "win32", timeout: 8000,
}, async t => {
  for (const prompt of ["flush", "stuck"]) {
    const { cwd, options } = fixture(t);
    const control = new AbortController();
    const adapter = new CodexRuntime(options);
    const input = { ...base, cwd, sessionId: thread };
    const running = adapter.runTurn({ ...input, prompt, signal: control.signal });
    while (!existsSync(join(cwd, "ready"))) await delay(10, null, { signal: t.signal });
    control.abort();
    if (prompt === "flush") {
      const resumed = await adapter.runTurn({ ...input, prompt: "check flush" });
      assert.equal(resumed.status, "completed");
    }
    assert.equal((await running).status, "aborted");
    assert.equal(readFileSync(join(cwd, "signals"), "utf8"), prompt === "flush" ? "TERM:flushed" : "TERM");
  }
  const { cwd, options } = fixture(t);
  const timed = await new CodexRuntime({ ...options, timeoutMs: 100 }).runTurn({ ...base, cwd, prompt: "long" });
  assert.equal(timed.status, "failed");
  assert.match(timed.reply, /timed out/);
});
