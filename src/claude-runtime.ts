import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { pendingGateSignal, type Reply, type Turn } from "./mcp-server.js";
import type { RuntimeAdapter } from "./types.js";
import { reportWorkerProgress } from "./worker-progress.js";

export interface ClaudeOptions {
  binary?: string;
  model?: string;
  args?: string[];
  env?: Record<string, string>;
  cwd?: string;
  mode?: "read-only" | "workspace-write";
  id?: string;
}

function command(options: ClaudeOptions, input: Turn, config?: string) {
  const args = [...options.args ?? []];
  const reserved = new Set([
    "--", "--setting-sources", "--settings", "--add-dir", "--agent", "--agents", "--resume", "--continue",
    "--worktree", "--output-format", "--input-format", "--json-schema", "--sdk-url", "--restricted", "--bare",
    "--model", "--file", "--from-pr", "--cloud", "--chrome", "--ide", "--teleport", "--bg", "--background",
  ]);
  if (args.some(arg => reserved.has(arg.split("=")[0]) ||
      /^(?:-[crpswd]|--[^=]*(?:permission|tools?|mcp|plugin|session|debug|remote))/i.test(arg))) {
    throw new Error("Claude permissions, tools and session flags are reserved for AXON");
  }
  const write = input.role === "worker" && input.readOnly === false && options.mode === "workspace-write";
  if (write && !(options.cwd ?? input.cwd)) throw new Error("Claude workspace-write requires an explicit cwd");
  const sandbox = write ? {
    enabled: true, failIfUnavailable: true, allowUnsandboxedCommands: false, autoAllowBashIfSandboxed: true,
  } : undefined;
  // --tools removes built-ins. --allowedTools alone would only suppress prompts.
  const reads = "Read,Glob,Grep";
  args.push("--print", "--verbose", "--output-format", "stream-json", "--restricted", "--setting-sources", "",
    "--disable-slash-commands", "--permission-mode", "dontAsk", "--strict-mcp-config",
    "--settings", JSON.stringify({ disableAllHooks: true, enableArtifact: false, sandbox }),
    "--tools", reads + (write ? ",Edit,Write,Bash" : ""),
    "--allowedTools", reads + (write ? ",Edit(./**),Write(./**)" : "") + (config ? ",mcp__axon__*" : ""));
  if (config) args.push("--mcp-config", config);
  if (options.model) args.push("--model", options.model);
  if (input.systemPrompt) args.push("--append-system-prompt", input.systemPrompt);
  return args;
}

export class ClaudeRuntime implements RuntimeAdapter {
  readonly id: string;
  readonly capabilities = { mcp: true, resume: true, sandboxReadOnly: true };

  constructor(private options: ClaudeOptions = {}) {
    this.id = options.id ?? "claude";
  }

  async runTurn(input: Turn): Promise<Reply> {
    const { sessionId, mcpEndpoint } = input;
    if (sessionId !== undefined && !/^[\w][\w.-]*$/.test(sessionId)) throw new Error("Invalid Claude session ID");
    const cwd = resolve(this.options.cwd ?? input.cwd ?? process.cwd());
    const env: NodeJS.ProcessEnv = {
      ...process.env, ...this.options.env, ENABLE_TOOL_SEARCH: "false", CLAUDE_CODE_RESUME_INTERRUPTED_TURN: "0",
    };
    for (const key of ["GH_TOKEN", "GITHUB_TOKEN", "GH_ENTERPRISE_TOKEN", "GITHUB_ENTERPRISE_TOKEN", "AXON_PI_ENV"]) {
      delete env[key];
    }
    const secrets = [env.ANTHROPIC_API_KEY, env.ANTHROPIC_AUTH_TOKEN, env.CLAUDE_CODE_OAUTH_TOKEN, env.LLM_API_KEY];
    if (mcpEndpoint) {
      if (!URL.canParse(mcpEndpoint) || !/^https?:\/\//.test(mcpEndpoint)) throw new Error("Invalid HTTP MCP endpoint");
      const url = new URL(mcpEndpoint);
      secrets.unshift(mcpEndpoint, url.pathname.split("/").filter(Boolean).at(-1), ...url.searchParams.values());
    }
    const redact = (text: string) => {
      for (const value of secrets) if (value) text = text.replaceAll(value, "[redacted]");
      return text;
    };
    const dir = mcpEndpoint ? mkdtempSync(join(tmpdir(), "axon-mcp-")) : undefined;
    try {
      const config = dir && join(dir, "mcp.json");
      if (config) {
        const axon = { type: "http", url: mcpEndpoint };
        writeFileSync(config, JSON.stringify({ mcpServers: { axon } }), { mode: 0o600 });
      }
      const args = command(this.options, input, config);
      const gate = mcpEndpoint ? pendingGateSignal(mcpEndpoint) : undefined;
      const binary = this.options.binary ?? "claude";
      const launch = { binary, cwd, env, input, gate };
      let result = await invoke(launch, sessionId ? [...args, "--resume", sessionId] : args);
      // Dispatcher and LoopRunner preassign worker UUIDs. Never repeat a turn that began.
      if (result.missing && input.role === "worker" && sessionId &&
          /^[\da-f]{8}-[\da-f]{4}-4[\da-f]{3}-[\da-f]{4}-[\da-f]{12}$/i.test(sessionId)) {
        result = await invoke(launch, [...args, "--session-id", sessionId]);
      }
      return { status: result.status, reply: redact(result.reply), sessionId: redact(result.sessionId) };
    } finally {
      if (dir) rmSync(dir, { recursive: true, force: true });
    }
  }
}

type Launch = { binary: string; cwd: string; env: NodeJS.ProcessEnv; input: Turn; gate?: AbortSignal };

async function invoke({ binary, cwd, env, input, gate }: Launch, args: string[]): Promise<Reply & { missing?: boolean }> {
  const result: Reply = { sessionId: input.sessionId ?? "", status: "failed", reply: "" };
  if (input.signal?.aborted) return { ...result, status: "aborted" };
  if (gate?.aborted) return { ...result, status: "waiting_gate" };
  const detached = process.platform !== "win32";
  const child = spawn(binary, args, { cwd, env, detached, stdio: "pipe" });
  let force: NodeJS.Timeout | undefined;
  const terminate = (signal: NodeJS.Signals) => {
    if (!child.pid) return;
    try { if (detached) process.kill(-child.pid, signal); else child.kill(signal); }
    catch { /* Already exited. */ }
  };
  // SIGTERM stops inference and lets Claude flush the transcript for --resume.
  const stop = () => {
    if (force) return;
    terminate("SIGTERM");
    force = setTimeout(() => terminate("SIGKILL"), 1000).unref();
  };
  const timeout = AbortSignal.timeout(600_000);
  const signal = AbortSignal.any([timeout, input.signal, gate].filter(s => s !== undefined));
  signal.addEventListener("abort", stop, { once: true });
  let started = false, missing = false, waiting = false;
  let error = "", stderr = "";
  const calls = new Map<string, string>();
  child.stderr.setEncoding("utf8").on("data", chunk => { stderr = (stderr + chunk).slice(-4096); });
  const lines = createInterface({ input: child.stdout, crlfDelay: Infinity });
  lines.on("line", line => {
    if (waiting || error || !line.trim()) return;
    try {
      const event = JSON.parse(line);
      reportWorkerProgress(input.signal);
      if (typeof event.session_id === "string" && event.session_id.trim()) result.sessionId = event.session_id;
      if (event.type === "system" && event.subtype === "init" && input.mcpEndpoint) {
        const servers: { name: string; status: string }[] | undefined = event.mcp_servers;
        if (servers && !servers.some(s => s.name === "axon" && s.status === "connected")) {
          error = "Claude did not connect to AXON MCP";
          stop();
        }
      }
      if (event.type === "result") {
        if (event.is_error || (event.subtype && event.subtype !== "success")) {
          missing = !started && event.num_turns === 0 && event.startup_failure_reason === "resume_target_not_found";
          error = String(event.errors?.[0] || event.result || event.subtype || "Claude turn failed");
        } else if (typeof event.result === "string") result.reply = event.result;
        return;
      }
      started = true;
      for (const block of event.message?.content ?? []) {
        if (block.type === "tool_use") calls.set(block.id, block.name);
        if (block.type !== "tool_result") continue;
        const tool = calls.get(block.tool_use_id);
        if (!tool || !calls.delete(block.tool_use_id)) continue;
        if (!tool.startsWith("mcp__axon__")) {
          reportWorkerProgress(input.signal, block.is_error ? { failure: tool, milestone: "Tool failed" }
            : { failure: null, milestone: "Tool completed" });
          continue;
        }
        // In-process gates already notify us at commit.
        if (gate || block.is_error || !input.mcpEndpoint) continue;
        const text = Array.isArray(block.content) ? block.content[0]?.text : block.content;
        let value = event.tool_use_result?.structuredContent;
        if (!value) {
          try { value = JSON.parse(text); } catch { continue; }
        }
        if (value?.status === "pending_gate" && value.gateId) {
          waiting = true;
          stop();
        }
      }
    } catch {
      error = "Invalid Claude JSONL event";
      stop();
    }
  });
  child.stdin.on("error", () => {}); // A startup failure can close stdin early.
  child.stdin.end(input.prompt);
  try {
    const [code] = await once(child, "close");
    if (input.signal?.aborted) return { ...result, status: "aborted", reply: "" };
    if (gate?.aborted || waiting) return { ...result, status: "waiting_gate", reply: "" };
    if (timeout.aborted) error = "Claude timed out";
    if (!error && code === 0 && result.sessionId && result.reply.trim()) return { ...result, status: "completed" };
    error ||= stderr.trim() || "Claude exited " + code + " without a complete response";
  } catch (err) {
    error = String(err);
  } finally {
    clearTimeout(force);
    signal.removeEventListener("abort", stop);
  }
  return { ...result, reply: error, missing };
}
