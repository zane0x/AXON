import { spawn } from "node:child_process";
import { once } from "node:events";
import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { homedir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { createInterface } from "node:readline";
import type { Reply, Turn } from "./mcp-server.js";
import type { RuntimeAdapter } from "./types.js";
import { reportWorkerProgress } from "./worker-progress.js";

export interface CodexOptions {
  id?: string;
  binary?: string;
  model?: string;
  effort?: "low" | "medium" | "high" | "xhigh";
  serviceTier?: string;
  args?: string[];
  env?: Record<string, string>;
  sandbox?: "read-only" | "workspace-write" | "danger-full-access";
  writableRoots?: string[];
  networkAccess?: boolean;
  timeoutMs?: number;
  managerTimeoutMs?: number;
}

function command(input: Turn, options: CodexOptions) {
  const args = [...options.args ?? []];
  const reserved = /^(?:exec|resume|--|-[acosCp].*|--(?:sandbox|full-auto|yolo|dangerously-[\w-]+|approve-for-me|ask-for-approval|config|profile|enable|disable|remote|cloud|env|subagents|no-subagents|web-search|effort|service-tier|add-dir|cd|worktree|trust|output-schema|output-last-message|ephemeral)(?:=.*)?)$/;
  if (args.some(arg => reserved.test(arg))) throw new Error("Codex sandbox and configuration flags are reserved for AXON");
  // A writable turn still needs an explicit write-enabled runtime.
  const mode = options.sandbox;
  const sandbox = input.role === "worker" && input.readOnly === false &&
    (mode === "workspace-write" || mode === "danger-full-access") ? mode : "read-only";
  const locked = sandbox === "read-only";
  if (!locked && !input.cwd?.trim()) throw new Error("Codex " + sandbox + " requires an explicit cwd");
  // Sandbox belongs to exec, even when the subcommand is resume.
  args.push("exec", "--json", "--skip-git-repo-check", "--ignore-user-config", "--ignore-rules",
    "--sandbox", sandbox, "-c", 'approval_policy="never"',
    "-c", "features.multi_agent=false", "-c", "mcp_servers={}");
  if (locked) args.push("--disable", "shell_tool", "--web-search", "disabled",
    "--disable", "sleep_tool", "--disable", "defer_async_user_messaging", "--disable", "multi_agent_v2",
    "-c", "features.view_image=false", "-c", "features.goals=false", "-c", "features.image_generation=false",
    "-c", "features.browser_use=false", "-c", "features.apps=false");
  if (sandbox === "workspace-write") {
    for (const dir of options.writableRoots ?? []) {
      if (!dir.trim() || dir.startsWith("-")) throw new Error("Invalid Codex writable root");
      args.push("--add-dir", dir);
    }
    if (options.networkAccess === true) args.push("-c", "sandbox_workspace_write.network_access=true");
  }
  if (options.effort !== undefined) {
    if (!["low", "medium", "high", "xhigh"].includes(options.effort)) throw new Error("Invalid Codex effort");
    args.push("--effort", options.effort);
  }
  if (options.serviceTier !== undefined && !/^[a-z0-9_][a-z0-9_.-]*$/i.test(options.serviceTier)) {
    throw new Error("Invalid Codex service tier");
  }
  if (options.model) args.push("--model", options.model);
  if (input.systemPrompt) args.push("-c", "developer_instructions=" + JSON.stringify(input.systemPrompt));
  if (input.mcpEndpoint) {
    if (!/^https?:$/.test(new URL(input.mcpEndpoint).protocol)) throw new Error("Expected an HTTP MCP endpoint");
    // Only the turn-scoped server can accept proposals. AXON keeps the human decision.
    args.push("-c", "mcp_servers.axon.url=" + JSON.stringify(input.mcpEndpoint),
      "-c", "mcp_servers.axon.required=true", "-c", 'mcp_servers.axon.default_tools_approval_mode="approve"');
  }
  return { args, locked };
}

export class CodexRuntime implements RuntimeAdapter {
  readonly id: string;
  readonly capabilities = { mcp: true, resume: true, sandboxReadOnly: true };

  private flushing = new Map<string, Promise<void>>();

  constructor(private options: CodexOptions = {}) {
    this.id = options.id ?? "codex";
  }

  async runTurn(input: Turn): Promise<Reply> {
    const flags = command(input, this.options);
    const cwd = resolve(input.cwd ?? process.cwd());
    const env: NodeJS.ProcessEnv = { ...process.env, ...this.options.env };
    for (const key of ["GH_TOKEN", "GITHUB_TOKEN", "GH_ENTERPRISE_TOKEN", "GITHUB_ENTERPRISE_TOKEN", "AXON_PI_ENV"]) {
      delete env[key];
    }
    const timeout = AbortSignal.timeout(input.role === "manager"
      ? this.options.managerTimeoutMs ?? 120_000 : this.options.timeoutMs ?? 600_000);
    const signal = input.signal ? AbortSignal.any([input.signal, timeout]) : timeout;
    const launch = { ...flags, cwd, env, signal, binary: this.options.binary ?? "codex",
      tier: this.options.serviceTier, flushing: this.flushing };
    // Dispatcher and LoopRunner preassign UUIDv4 worker IDs. Codex assigns its own thread IDs.
    const id = input.sessionId;
    // The dispatcher can observe abort before the CLI has actually exited.
    if (id && this.flushing.has(id)) await this.flushing.get(id);
    const home = env.CODEX_HOME ?? join(env.HOME ?? homedir(), ".codex");
    const alias = input.role === "worker" && id && /^[\da-f]{8}-[\da-f]{4}-4[\da-f]{3}-[\da-f]{4}-[\da-f]{12}$/i.test(id)
      ? resolve(cwd, home, "axon-sessions", id) : undefined;
    const mapped = alias && existsSync(alias) ? readFileSync(alias, "utf8") : undefined;
    const { missing, ...result } = await invoke(launch, input, mapped ?? id);
    // Only a missing, preallocated ID with no CLI events can start a fresh worker.
    if (alias && mapped === undefined && missing) {
      return invoke(launch, input, undefined, alias);
    }
    return result;
  }
}

type Launch = {
  binary: string; tier?: string; args: string[]; locked: boolean; cwd: string; env: NodeJS.ProcessEnv;
  signal: AbortSignal; flushing: Map<string, Promise<void>>;
};

async function invoke(
  { binary, args, locked, cwd, env, signal, tier, flushing }: Launch, input: Turn, session?: string, bind?: string,
): Promise<Reply & { missing?: boolean }> {
  const result: Reply = { sessionId: "", status: "failed", reply: "" };
  if (signal.aborted) return { ...result, status: "aborted", sessionId: session ?? "" };
  if (session !== undefined && (!session.trim() || session.startsWith("-"))) throw new Error("Invalid Codex session ID");
  // Codex 0.180 accepts --service-tier and --no-subagents only for fresh prompts.
  const argv = [...args];
  if (session) argv.push("resume", session);
  else {
    if (locked) argv.push("--no-subagents");
    if (tier) argv.push("--service-tier", tier);
  }
  argv.push("-");
  const detached = process.platform !== "win32";
  const child = spawn(binary, argv, { cwd, env, detached, stdio: "pipe" });
  let force: NodeJS.Timeout | undefined;
  const terminate = (sig: NodeJS.Signals) => {
    if (!child.pid) return;
    try { if (detached) process.kill(-child.pid, sig); else child.kill(sig); }
    catch { /* Already exited. */ }
  };
  const stop = () => {
    if (force) return;
    // Let Codex flush the rollout before a subsequent resume.
    const id = input.sessionId;
    if (id) flushing.set(id, new Promise(resolve => child.once("close", () => {
      flushing.delete(id);
      resolve();
    })));
    terminate("SIGTERM");
    force = setTimeout(() => terminate("SIGKILL"), 1000).unref();
  };
  signal.addEventListener("abort", stop, { once: true });
  let received = false, completed = false, failed = false, missing = false;
  let error = "", stderr = "";
  child.stderr.setEncoding("utf8").on("data", chunk => { stderr = (stderr + chunk).slice(-4096); });
  const lines = createInterface({ input: child.stdout, crlfDelay: Infinity });
  lines.on("line", line => {
    if (!line.trim() || failed || result.status === "waiting_gate") return;
    try {
      received = true;
      const event = JSON.parse(line);
      reportWorkerProgress(input.signal);
      if (event.type === "thread.started" && typeof event.thread_id === "string" && event.thread_id.trim()) {
        result.sessionId = event.thread_id;
        if (bind) {
          mkdirSync(dirname(bind), { recursive: true, mode: 0o700 });
          writeFileSync(bind, result.sessionId, { flag: "wx", mode: 0o600 });
        }
      }
      if (event.type === "error") error = String(event.message || "");
      if (event.type === "turn.failed") {
        failed = true;
        error = String(event.error?.message || error);
      }
      if (event.type === "turn.completed") completed = true;
      if (event.type !== "item.completed") return;
      const item = event.item;
      if (item.type === "command_execution") {
        const failed = item.status === "failed" || item.exit_code !== 0;
        reportWorkerProgress(input.signal, failed ? { failure: "command", milestone: "Command failed" }
          : { failure: null, milestone: "Command completed" });
      }
      if (item.type === "agent_message" && typeof item.text === "string") result.reply = item.text;
      const gate = item.result?.structured_content ?? item.result?.structuredContent;
      if (item.type === "mcp_tool_call" && item.server === "axon" && gate?.status === "pending_gate" && gate.gateId) {
        result.status = "waiting_gate";
        result.reply = "";
        stop();
      }
    } catch (err) {
      failed = true;
      error = err instanceof SyntaxError ? "Invalid Codex JSONL event" : String(err);
      stop();
    }
  });
  child.stdin.on("error", () => {}); // The CLI can exit before reading stdin.
  child.stdin.end(input.prompt);
  try {
    const [code] = await once(child, "close");
    if (input.signal?.aborted) return { ...result, status: "aborted", reply: "" };
    if (result.sessionId && result.status === "waiting_gate") return result;
    if (signal.aborted) error = "Codex timed out";
    else if (code === 0 && result.sessionId && completed && !failed && result.reply.trim()) {
      return { ...result, status: "completed" };
    }
    missing = !received && code === 1 && !!session && stderr.includes("no rollout found for thread id " + session);
    error ||= stderr.trim() || "Codex exited " + code + " without a complete response";
  } catch (err) {
    error = String(err);
  } finally {
    clearTimeout(force);
    signal.removeEventListener("abort", stop);
  }
  for (const secret of [input.mcpEndpoint, env.CODEX_API_KEY, env.OPENAI_API_KEY, env.LLM_API_KEY]) {
    if (secret) error = error.replaceAll(secret, "[redacted]");
  }
  return { sessionId: result.sessionId || session || "", status: "failed", reply: error, ...(missing && { missing }) };
}
