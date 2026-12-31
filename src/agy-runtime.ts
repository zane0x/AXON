import { spawn } from "node:child_process";
import { resolve } from "node:path";
import { createInterface } from "node:readline";
import { z } from "zod";
import { resolveProfile } from "./effort.js";
import { bindSession, interruptible, pendingGateSignal, workerRequirements, type Reply, type Turn } from "./mcp-server.js";
import type { Effort, EffortProfiles, RuntimeAdapter } from "./types.js";
import { reportWorkerProgress } from "./worker-progress.js";

const permission = z.object({
  sessionId: z.string(),
  toolCall: z.looseObject({ toolCallId: z.string().min(1) }),
  options: z.array(z.object({ optionId: z.string().min(1), kind: z.string(), name: z.string() })),
});
export type AgyPermission = z.infer<typeof permission> & { cwd: string; signal: AbortSignal };
export interface AgyOptions {
  id?: string;
  binary?: string;
  model?: string;
  effort?: Effort;
  profiles?: EffortProfiles;
  sandbox?: "ask" | "workspace-write" | "danger-full-access";
  args?: string[];
  env?: Record<string, string>;
  timeoutMs?: number;
  /** Return the selected allow_once optionId after human review. Anything else denies. */
  onPermission?: (request: AgyPermission) => Promise<string | undefined>;
}

const init = z.object({
  protocolVersion: z.literal(1),
  agentCapabilities: z.object({
    mcpCapabilities: z.object({ http: z.boolean().optional() }).optional(),
    loadSession: z.boolean().optional(),
    sessionCapabilities: z.object({ resume: z.object({}).nullish() }).optional(),
  }),
});
const update = z.object({
  sessionUpdate: z.string(), status: z.string().optional(),
  content: z.unknown().optional(),
});
const chunk = z.object({ type: z.literal("text"), text: z.string() });

function progress(input: Turn, data: unknown) {
  const parsed = update.safeParse(data);
  if (!parsed.success) return "";
  const { sessionUpdate, status, content } = parsed.data;
  if (sessionUpdate === "tool_call" || sessionUpdate === "tool_call_update") {
    const done = status === "completed" || status === "failed";
    reportWorkerProgress(input.signal, { phase: done ? "working" : "tool",
      ...(done && { milestone: "Tool " + status, failure: status === "failed" ? "tool" : null }) });
  } else reportWorkerProgress(input.signal);
  return sessionUpdate === "agent_message_chunk" ? chunk.safeParse(content).data?.text ?? "" : "";
}

type Active = { abort: AbortController; signal: AbortSignal; closed: Promise<void> };

type Choice = { value: string; name?: string };
type Selector = { id: string; currentValue?: string; options?: Array<Choice | { options: Choice[] }> };
type Settings = {
  configOptions?: Selector[];
  modes?: { availableModes?: { id: string }[]; currentModeId?: string };
  currentModeId?: string;
};

function selectValue(id: string, target: string, selector?: Selector) {
  // A server that omits the catalog still has to accept the explicit ACP value.
  if (!selector?.options) return target;
  const choices = selector.options.flatMap(o => "options" in o ? o.options : [o]);
  const exact = choices.find(o => o.value === target);
  if (exact) return exact.value;
  const normalize = (text = "") => {
    const value = text.trim().toLowerCase();
    return id === "thought_level" && /^(extra|extra[ _-]?high|x[ _-]high)$/.test(value) ? "xhigh" : value;
  };
  for (const field of ["value", "name"] as const) {
    const matches = choices.filter(o => normalize(o[field]) === normalize(target));
    if (matches.length === 1) return matches[0].value;
    if (matches.length > 1) throw new Error("Ambiguous AGY " + id + ": " + target);
  }
  throw new Error("Unsupported AGY " + id + ": " + target);
}

export class AgyRuntime implements RuntimeAdapter {
  readonly id: string;
  readonly capabilities = { mcp: true, resume: true, sandboxReadOnly: false };
  private active = new Map<string, Active>();
  private readonly sandbox: NonNullable<AgyOptions["sandbox"]>;

  constructor(private options: AgyOptions = {}) {
    this.id = options.id ?? "agy";
    this.sandbox = options.sandbox ?? "ask";
    if (!["ask", "workspace-write", "danger-full-access"].includes(this.sandbox)) throw new Error("Invalid AGY sandbox");
    // Omit the original ask policy from the hash so existing sessions remain usable.
    workerRequirements.set(this, { assignsSessionId: true, workspace: true,
      configuration: this.sandbox === "ask" ? undefined : { sandbox: this.sandbox } });
  }

  async cancel(sessionId: string) {
    const turn = this.active.get(sessionId);
    turn?.abort.abort();
    await turn?.closed;
  }

  async runTurn(input: Turn): Promise<Reply> {
    if (input.role !== "worker" || input.readOnly !== false || !input.cwd?.trim()) {
      throw new Error("AGY requires a writable worker with a dedicated cwd");
    }
    const { args = [], binary = "agy", timeoutMs = 600_000, onPermission } = this.options;
    const reserved = /^(?:acp|--|-{1,2}(?:sandbox|dangerously-skip-permissions|yolo|add-dir|worker|stdio|login|include-default-customizations))(?:=|$)/i;
    if (args.some(a => reserved.test(a.replaceAll("_", "-")))) {
      throw new Error("AGY transport and permission flags are reserved");
    }
    const { model, effort } = resolveProfile(input, this.options);
    const argv = [...args, "acp", "--stdio"];
    if (this.sandbox === "workspace-write") argv.push("--sandbox");
    if (this.sandbox === "danger-full-access") argv.push("--dangerously-skip-permissions");
    const cwd = resolve(input.cwd);
    const env: NodeJS.ProcessEnv = { ...process.env, ...this.options.env };
    for (const key of ["GH_TOKEN", "GITHUB_TOKEN", "GH_ENTERPRISE_TOKEN", "GITHUB_ENTERPRISE_TOKEN", "AXON_PI_ENV"]) {
      delete env[key];
    }
    const url = input.mcpEndpoint;
    if (url !== undefined && (!URL.canParse(url) || !/^https?:\/\//.test(url))) throw new Error("Expected an HTTP MCP endpoint");
    const endpoint = url ? new URL(url) : undefined;
    const secrets = [url, endpoint?.pathname.split("/").filter(Boolean).at(-1), ...(endpoint?.searchParams.values() ?? []),
      env.GEMINI_API_KEY, env.GOOGLE_API_KEY, env.LLM_API_KEY, env.GOOGLE_OAUTH_ACCESS_TOKEN];
    function redact(text: string) {
      for (const value of secrets) if (value) text = text.replaceAll(value, "[redacted]");
      return text;
    }

    let sessionId = input.sessionId ?? "";
    if (input.sessionId !== undefined && !sessionId.trim()) throw new Error("Invalid AGY session ID");
    const previous = this.active.get(sessionId);
    if (previous?.signal.aborted) await previous.closed;
    if (this.active.has(sessionId)) throw new Error("AGY session already active");
    const abort = new AbortController();
    const timeout = AbortSignal.timeout(timeoutMs);
    const gate = url ? pendingGateSignal(url) : undefined;
    const signal = AbortSignal.any([abort.signal, timeout, input.signal, gate].filter(s => s !== undefined));
    if (signal.aborted) return { sessionId, status: gate?.aborted ? "waiting_gate" : "aborted", reply: "" };

    const child = spawn(binary, argv, {
      cwd, env, detached: process.platform !== "win32", stdio: ["pipe", "pipe", "ignore"],
    });
    let exit = "AGY exited before returning a result";
    child.once("error", err => { exit = err.message; });
    child.stdin.on("error", () => {}); // The process may exit while cancellation is in flight.
    const disconnected = new AbortController();
    const closed = new Promise<void>(done => child.once("close", () => {
      disconnected.abort(new Error(exit));
      done();
    }));
    const active = { abort, signal, closed };
    if (sessionId) this.active.set(sessionId, active);
    const lines = createInterface({ input: child.stdout, crlfDelay: Infinity })[Symbol.asyncIterator]();
    let sequence = 0, reply = "", prompting = false;
    let selectors: Selector[] = [], modes: Settings["modes"], modeUpdate: string | undefined;
    function observe(settings: Settings) {
      if (settings.configOptions) selectors = settings.configOptions;
      if (settings.modes) modes = settings.modes;
      modeUpdate = settings.currentModeId ?? settings.modes?.currentModeId ?? modeUpdate;
    }
    function send(packet: object) {
      if (child.stdin.writable) child.stdin.write(JSON.stringify({ jsonrpc: "2.0", ...packet }) + "\n");
    }
    function cancel() {
      if (prompting) send({ method: "session/cancel", params: { sessionId } });
    }
    signal.addEventListener("abort", cancel, { once: true });

    async function authorize(id: unknown, params: unknown) {
      const request = permission.safeParse(params).data;
      let choice: string | undefined;
      try {
        if (prompting && onPermission && request?.sessionId === sessionId && request.options.some(o => o.kind === "allow_once")) {
          const safe = JSON.parse(redact(JSON.stringify(request)));
          const live = AbortSignal.any([signal, disconnected.signal]);
          const selected = await interruptible(onPermission({ ...safe, cwd, signal: live }), live);
          live.throwIfAborted();
          const matches = request.options.filter(o => o.optionId === selected);
          if (matches.length === 1 && matches[0].kind === "allow_once") choice = selected;
        }
      } finally {
        const outcome = choice ? { outcome: "selected", optionId: choice } : { outcome: "cancelled" };
        send({ id, result: { outcome } });
      }
      if (!choice) throw new Error("AGY tool permission denied");
    }

    // ACP v1 has one outstanding client request here. Handle server requests on the same stream.
    async function call(method: string, params: object) {
      signal.throwIfAborted();
      const id = ++sequence;
      send({ id, method, params });
      for (;;) {
        const line = await interruptible(lines.next(), signal);
        if (line.done) throw new Error(exit);
        if (!line.value.trim()) continue;
        const msg = JSON.parse(line.value);
        if (msg?.jsonrpc !== "2.0") throw new Error("Invalid ACP message");
        if (msg.method) {
          if (msg.id !== undefined) {
            if (msg.method === "session/request_permission") await authorize(msg.id, msg.params);
            else send({ id: msg.id, error: { code: -32601, message: "Method not supported" } });
          } else if (msg.method === "session/update" && msg.params?.sessionId === sessionId) {
            if (prompting) reply += progress(input, msg.params.update);
            else if (msg.params.update) observe(msg.params.update);
          }
          continue;
        }
        if (msg.id !== id) throw new Error("Unexpected ACP response ID");
        if (msg.error) {
          const target = "configId" in params ? " " + params.configId : "modeId" in params ? " " + params.modeId : "";
          throw new Error(method + target + ": " + (msg.error.message ?? "AGY request failed"));
        }
        if (!msg.result || typeof msg.result !== "object") throw new Error("Missing ACP response");
        if (!prompting) observe(msg.result);
        return msg.result;
      }
    }

    let forced = false, failure: string | undefined;
    try {
      const hello = init.safeParse(await call("initialize", {
        protocolVersion: 1, clientCapabilities: {}, clientInfo: { name: "axon", version: "0.3" },
      }));
      if (!hello.success) throw new Error("AGY requires ACP v1");
      const caps = hello.data.agentCapabilities;
      if (url && !caps.mcpCapabilities?.http) throw new Error("AGY does not support HTTP MCP");
      const params = { cwd, mcpServers: url ? [{ type: "http", name: "axon", url, headers: [] }] : [] };
      if (sessionId) {
        const method = caps.sessionCapabilities?.resume ? "session/resume" : caps.loadSession ? "session/load" : null;
        if (!method) throw new Error("AGY cannot resume this session");
        const resumed = await call(method, { ...params, sessionId });
        if (resumed.sessionId !== undefined && resumed.sessionId !== sessionId) throw new Error("AGY session mismatch");
      } else {
        const created = await call("session/new", params);
        const id = created.sessionId;
        if (typeof id !== "string" || !id.trim() || redact(id) !== id || this.active.has(id)) {
          throw new Error("Invalid or duplicate AGY session ID");
        }
        sessionId = id;
        this.active.set(id, active);
        signal.throwIfAborted();
        if (url) bindSession(url, id);
      }
      // Select the model first. Each ACP response can replace the available thinking levels.
      const selected = new Map<string, { value: string; before?: Selector }>();
      const selector = (id: string) => selectors.find(o => o.id.toLowerCase() === id);
      for (const [id, target] of [["model", model], ["thought_level", effort]] as const) {
        if (!target) continue;
        const option = selector(id);
        const value = selectValue(id, target, option);
        selected.set(id, { value, before: option });
        await call("session/set_config_option", { sessionId, configId: option?.id ?? id, value });
      }
      if (this.sandbox === "workspace-write") {
        if (modes?.availableModes && !modes.availableModes.some(m => m.id === "auto")) {
          throw new Error("AGY auto mode unavailable for this session");
        }
        modeUpdate = undefined;
        await call("session/set_mode", { sessionId, modeId: "auto" });
        if (modeUpdate !== undefined && modeUpdate !== "auto") throw new Error("AGY did not select auto mode");
      }
      for (const [id, { value, before }] of selected) {
        const current = selector(id);
        // Only a fresh catalog can contradict a successful acknowledgement.
        if (current !== before && (!current || (current.currentValue !== undefined && current.currentValue !== value))) {
          throw new Error("AGY did not select " + id + ": " + value);
        }
      }
      prompting = true;
      const prompt = (input.systemPrompt ? [input.systemPrompt, input.prompt] : [input.prompt]).map(text => ({ type: "text", text }));
      const { stopReason } = await call("session/prompt", { sessionId, prompt });
      prompting = false;
      signal.throwIfAborted();
      if (stopReason === "cancelled") return { sessionId, status: "aborted", reply: "" };
      if (stopReason !== "end_turn" || !reply.trim()) throw new Error("Incomplete AGY turn: " + stopReason);
    } catch (error) {
      const message = error instanceof SyntaxError ? "Malformed ACP message" : error instanceof Error ? error.message : "AGY failed";
      failure = timeout.aborted ? "AGY timed out" : redact(message);
    } finally {
      signal.removeEventListener("abort", cancel);
      child.stdin.end();
      const force = setTimeout(() => {
        if (!child.pid) return;
        try {
          // Descendants may hold the pipes open after the ACP process has already exited.
          const running = child.exitCode === null && child.signalCode === null;
          const sent = process.platform === "win32" ? child.kill("SIGKILL") : process.kill(-child.pid, "SIGKILL");
          forced = running && sent;
        } catch { /* Already exited. */ }
      }, 800).unref();
      await closed;
      clearTimeout(force);
      if (this.active.get(sessionId) === active) this.active.delete(sessionId);
    }
    if (gate?.aborted) return { sessionId, status: "waiting_gate", reply: "" };
    if (abort.signal.aborted || input.signal?.aborted) return { sessionId, status: "aborted", reply: "" };
    if (failure !== undefined) return { sessionId, status: "failed", reply: failure };
    const reaped = forced && child.exitCode === null && child.signalCode === "SIGKILL";
    if (child.exitCode !== 0 && !reaped) return { sessionId, status: "failed", reply: "AGY exited abnormally" };
    return { sessionId, status: "completed", reply: redact(reply) };
  }
}
