import test from "node:test";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { ClaudeRuntime, Harness, Store } from "axon";
import { pendingGateSignal, withMcp } from "../dist/mcp-server.js";

const base = { role: "worker", readOnly: false, prompt: " --flag\n用户原话 $HOME " };
const mcpEndpoint = "http://127.0.0.1:1/mcp/" + "abcdef01".repeat(8);
const value = (args, name) => args.includes(name) ? args[args.indexOf(name) + 1] : undefined;
function setup(t) {
  mkdirSync(".axon", { recursive: true });
  const cwd = mkdtempSync(resolve(".axon", "claude-"));
  t.after(() => rmSync(cwd, { recursive: true, force: true }));
  const options = { cwd, binary: process.execPath, args: [resolve("test/fixtures/claude.mjs"), "--wrapper"],
    model: "local", env: { MARKER: "ok", GITHUB_TOKEN: "hidden", ANTHROPIC_API_KEY: "test-key" } };
  const calls = () => readFileSync(join(cwd, "calls"), "utf8").trim().split("\n").map(line => JSON.parse(line));
  return { cwd, options, calls };
}

test("Claude restricts built-ins by role and requires an explicit sandboxed workspace for edits", async t => {
  const { cwd, options, calls } = setup(t);
  const adapter = new ClaudeRuntime(options);
  assert.equal(adapter.id, "claude");
  assert.deepEqual(adapter.capabilities, { mcp: true, resume: true, sandboxReadOnly: true });
  const writer = new ClaudeRuntime({ ...options, id: "coder", mode: "workspace-write" });
  assert.equal(writer.id, "coder");
  const first = await adapter.runTurn({ ...base, cwd: dirname(cwd) });
  assert.deepEqual(first, { status: "completed", reply: "自然语言回复", sessionId: "first-session" });
  for (const role of ["manager", "verifier", "worker"]) {
    await writer.runTurn({ ...base, role, readOnly: role === "worker" });
  }
  const next = await writer.runTurn({ ...base, sessionId: first.sessionId, systemPrompt: "instructions" });
  assert.equal(next.sessionId, first.sessionId);
  const log = calls();
  assert.equal(log.length, 5);
  assert.ok(!log[0].args.includes("--resume"));
  for (const [i, { args, prompt, marker, github }] of log.entries()) {
    assert.equal(prompt, base.prompt);
    assert.equal(marker, "ok");
    assert.equal(github, false);
    assert.ok(!args.includes(prompt) && !args.includes("--mcp-config"));
    assert.equal(value(args, "--model"), "local");
    assert.equal(value(args, "--output-format"), "stream-json");
    assert.equal(value(args, "--permission-mode"), "dontAsk");
    assert.equal(value(args, "--setting-sources"), "");
    for (const arg of ["--wrapper", "--print", "--verbose", "--restricted", "--strict-mcp-config",
      "--disable-slash-commands"]) assert.ok(args.includes(arg));
    const settings = JSON.parse(value(args, "--settings"));
    assert.ok(settings.disableAllHooks && !settings.enableArtifact);
    if (i < 4) {
      assert.equal(value(args, "--tools"), "Read,Glob,Grep");
      assert.equal(value(args, "--allowedTools"), "Read,Glob,Grep");
      assert.equal(settings.sandbox, undefined);
    } else {
      assert.equal(value(args, "--resume"), first.sessionId);
      assert.equal(value(args, "--append-system-prompt"), "instructions");
      assert.equal(value(args, "--tools"), "Read,Glob,Grep,Edit,Write,Bash");
      assert.equal(value(args, "--allowedTools"), "Read,Glob,Grep,Edit(./**),Write(./**)");
      assert.deepEqual(settings.sandbox, { enabled: true, failIfUnavailable: true,
        allowUnsandboxedCommands: false, autoAllowBashIfSandboxed: true });
    }
  }
  await assert.rejects(new ClaudeRuntime({ mode: "workspace-write" }).runTurn(base), /explicit cwd/);
});

test("a real HTTP proposal interrupts a silent CLI and releases the gate, config and port", { timeout: 7000 }, async t => {
  const { cwd, options, calls } = setup(t);
  const runtime = new ClaudeRuntime(options);
  const store = new Store(cwd);
  t.after(() => store.close());
  const { gates } = new Harness(store, runtime, [], () => {});
  const scope = { role: "manager", ctx: { threadId: "t", userId: "alice" }, signal: AbortSignal.timeout(5000), evidence: [] };
  let endpoint;
  const result = await withMcp(gates, scope, url => {
    endpoint = url;
    return runtime.runTurn({ role: "manager", readOnly: true, prompt: "make proposal", signal: scope.signal, mcpEndpoint: url });
  });
  assert.deepEqual(result, { status: "waiting_gate", reply: "", sessionId: "first-session" });
  assert.equal(store.pending("t")[0].userId, "alice");
  assert.equal(pendingGateSignal(endpoint), undefined);
  await assert.rejects(fetch(endpoint, { method: "POST" }));
  const [call] = calls();
  assert.deepEqual(call.names, ["axon"]);
  assert.equal(call.transport, "http");
  assert.equal(call.mode, 0o600);
  assert.equal(call.leaked, false);
  assert.equal(value(call.args, "--allowedTools"), "Read,Glob,Grep,mcp__axon__*");
  assert.ok(!existsSync(dirname(value(call.args, "--mcp-config"))));
  const resumed = await new ClaudeRuntime(options).runTurn({ ...base, sessionId: result.sessionId });
  assert.equal(resumed.status, "completed");
  assert.ok(!calls()[1].args.includes("--mcp-config"));
});

test("streamed AXON tool results stop the CLI even for an external endpoint", { timeout: 5000 }, async t => {
  const { options } = setup(t);
  const result = await new ClaudeRuntime(options).runTurn({
    ...base, mcpEndpoint, prompt: "external", signal: AbortSignal.timeout(3500),
  });
  assert.deepEqual(result, { status: "waiting_gate", sessionId: "first-session", reply: "" });
});

test("Claude scrubs the whole endpoint, its isolated key and credentials on all exit paths", async t => {
  const { calls, options } = setup(t);
  const adapter = new ClaudeRuntime(options);
  for (const [prompt, message] of [["success", /reply/], ["failed", /turn failed/], ["exit", /provider error/],
    ["broken", /Invalid Claude JSONL/], ["disconnected", /did not connect/]]) {
    const result = await adapter.runTurn({ ...base, mcpEndpoint, prompt });
    assert.equal(result.status, prompt === "success" ? "completed" : "failed");
    assert.match(result.reply, message);
    assert.doesNotMatch(JSON.stringify(result), /127\.0\.0\.1|abcdef01|test-key/);
  }
  const abort = await adapter.runTurn({ ...base, mcpEndpoint, prompt: "sleep", signal: AbortSignal.timeout(650) });
  assert.equal(abort.status, "aborted");
  const dirs = calls().map(call => dirname(value(call.args, "--mcp-config")));
  assert.equal(new Set(dirs).size, dirs.length);
  assert.ok(dirs.every(dir => !existsSync(dir)));
  const missing = new ClaudeRuntime({ ...options, binary: join(options.cwd, "never-installed") });
  assert.match((await missing.runTurn({ ...base, mcpEndpoint })).reply, /ENOENT/);
});

test("only preassigned workers can start a missing UUID session", async t => {
  const { options, calls } = setup(t);
  const input = { ...base, prompt: "missing", sessionId: randomUUID() };
  const runtime = new ClaudeRuntime(options);
  const manager = await runtime.runTurn({ ...input, role: "manager" });
  assert.equal(manager.status, "failed");
  const fresh = await runtime.runTurn(input);
  assert.equal(fresh.status, "completed");
  assert.equal(fresh.sessionId, input.sessionId);
  const log = calls();
  assert.equal(log.length, 3);
  assert.equal(value(log[2].args, "--session-id"), input.sessionId);
  assert.ok(!log[2].args.includes("--resume"));
});

test("overrides cannot replace Claude isolation, load unrelated MCP servers or redirect sessions", async () => {
  for (const arg of ["--tools=Bash", "--allowedTools", "--allowed-tools", "--dangerously-skip-permissions",
    "--permission-mode=bypassPermissions", "--settings", "--add-dir", "--mcp-config=x", "--plugin-dir",
    "--debug-file", "--output-format", "--resume", "-r", "--session-id", "--"]) {
    await assert.rejects(new ClaudeRuntime({ args: [arg] }).runTurn(base), /reserved/);
  }
  await assert.rejects(new ClaudeRuntime().runTurn({ ...base, sessionId: "--continue" }), /Invalid Claude session/);
  await assert.rejects(new ClaudeRuntime().runTurn({ ...base, mcpEndpoint: "file:///not-http" }), /Invalid HTTP/);
});
