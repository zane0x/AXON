import { randomBytes } from "node:crypto";
import { once } from "node:events";
import { createServer } from "node:http";
import { Server } from "@modelcontextprotocol/sdk/server/index.js";
import { StreamableHTTPServerTransport } from "@modelcontextprotocol/sdk/server/streamableHttp.js";
import { CallToolRequestSchema, ListToolsRequestSchema } from "@modelcontextprotocol/sdk/types.js";
import { z } from "zod";
import { effortSchema } from "./effort.js";
import type { Gates, Proposal, Context } from "./gates.js";
import type { RuntimeAdapter } from "./types.js";
import type { PersonalTurn } from "./personal.js";
import { observingWorker, reportWorkerProgress } from "./worker-progress.js";

export type Turn = Parameters<RuntimeAdapter["runTurn"]>[0];
export type Reply = Awaited<ReturnType<RuntimeAdapter["runTurn"]>>;
export type Scope = {
  ctx: Context;
  role: Turn["role"];
  effort?: Turn["effort"];
  signal: AbortSignal;
  delegate?: (input: Assignment) => Promise<unknown>;
  asyncJobs?: Set<string>;
  statusCalls?: Map<string, number>;
  snapshot?: (id: string) => Promise<unknown>;
  runtimes?: string[];
  onGate?: (gate: Proposal) => void;
  onSession?: (sessionId: string) => void;
  workspace?: boolean;
  notify?: (text: string) => Promise<void>;
  digest?: boolean;
  readsOnly?: boolean;
  readOnly?: boolean;
  cancelRevision?: (id: string) => number;
  directCancel?: (id: string) => boolean;
  personal?: PersonalTurn;
  investigation?: boolean;
  artifactsOnly?: boolean;
  evidence: { name: string; args: unknown; result: unknown }[];
  pending?: Proposal;
  discoveries?: number;
};

function content(value: unknown) {
  const text = typeof value === "string" ? value : JSON.stringify(value ?? null);
  return { content: [{ type: "text" as const, text }] };
}

const assignment = z.strictObject({
  task: z.string().min(1).refine(task => !!task.trim()),
  runtimeId: z.string().min(1).optional(),
  jobId: z.string().min(1).optional(),
  effort: effortSchema.optional(),
  interrupt: z.boolean().optional(),
});
export type Assignment = z.infer<typeof assignment>;
const notice = z.strictObject({ text: z.string().min(1).max(450) });
const progress = z.strictObject({ phase: z.string().trim().min(1).max(48), milestone: z.string().max(100).optional() });

const advice = "End this turn now and reply briefly. AXON will automatically wake you with the result. Do not sleep or poll.";

function serverFor(gates: Gates, scope: Scope, pending: AbortController) {
  const server = new Server({ name: "axon", version: "0.3.0-rc.1" }, { capabilities: { tools: {} } });
  const { ctx, signal, role, delegate } = scope;
  const notify = role === "worker" && !gates.hasNoticeTool ? scope.notify : undefined;
  const canReport = role === "worker" && observingWorker(signal) && !gates.tools.has("report_progress");
  const allowed = [...gates.tools.values()].filter(t => {
    if (t.roles !== undefined && !t.roles.includes(role)) return false;
    if (t.name === "dispatch_worker" || t.name === "loop_checkpoint") return false;
    if (t.name === "worker_status" || t.name === "cancel_worker") return role === "manager" && !!scope.cancelRevision;
    return t.access === "read" || (role !== "verifier" && !scope.readsOnly && t.access === "write");
  });
  server.setRequestHandler(ListToolsRequestSchema, async () => {
    scope.discoveries = (scope.discoveries ?? 0) + 1;
    const tools = allowed.map(tool => ({
      name: tool.name,
      description: tool.access === "write" ? "Subject to host authorization. " + tool.description : tool.description,
      inputSchema: tool.parameters,
      annotations: { readOnlyHint: tool.access === "read" },
    }));
    if (role === "manager" && delegate) tools.push({
      name: "delegate", description: "Omit jobId for independent work in parallel. Reuse it for same-task " +
        "follow-ups, revisions or retries. Resumable MCP workers take updates without stopping by default. " +
        "Only if the user explicitly redirects now, set interrupt=true (immediately interrupts the worker). " +
        "Use cancel_worker to stop. Available runtimeId: " +
        scope.runtimes?.join(", "),
      inputSchema: z.toJSONSchema(assignment), annotations: { readOnlyHint: false },
    });
    if (role === "manager" && scope.digest !== undefined) tools.push({
      name: "request_attention", description: "Deliver this digest's final reply only if the user needs to act.",
      inputSchema: { type: "object", properties: {}, additionalProperties: false },
      annotations: { readOnlyHint: true },
    });
    if (notify) tools.push({
      name: "notify_user", description: "Send a brief question or blocker directly to the user. " +
        "No secrets or credential links. Maximum three per turn.",
      inputSchema: z.toJSONSchema(notice), annotations: { readOnlyHint: false },
    });
    if (canReport) tools.push({
      name: "report_progress", description: "Record a short phase and optional milestone for this job only. " +
        "Omit raw inputs, output, names, paths and credentials. Progress cannot serve as evidence.",
      inputSchema: z.toJSONSchema(progress), annotations: { readOnlyHint: true },
    });
    return { tools };
  });

  server.setRequestHandler(CallToolRequestSchema, async ({ params }) => {
    try {
      signal.throwIfAborted();
      if (scope.pending) throw new Error("Turn has ended for human confirmation");
      const args = params.arguments ?? {};
      if (notify && params.name === "notify_user") {
        const parsed = notice.safeParse(args);
        if (!parsed.success) throw new Error("Expected 1–450 characters of notice text");
        await notify(parsed.data.text);
        reportWorkerProgress(signal, { failure: null });
        return content("Sent");
      }
      if (canReport && params.name === "report_progress") {
        reportWorkerProgress(signal, progress.parse(args));
        return content("Recorded");
      }
      if (params.name === "delegate" && role === "manager" && delegate) {
        const result = await delegate(assignment.parse(args));
        if (result && typeof result === "object" && "status" in result && result.status === "running" &&
            "jobId" in result && typeof result.jobId === "string") {
          (scope.asyncJobs ??= new Set()).add(result.jobId);
        }
        return scope.pending ? { ...content(scope.pending), structuredContent: scope.pending } : content(result);
      }
      if (params.name === "request_attention" && role === "manager" && scope.digest !== undefined) {
        scope.digest = true;
        return content("The final reply will be delivered as a digest.");
      }
      const tool = allowed.find(t => t.name === params.name);
      if (!tool) throw new Error("Access denied");
      if (tool.access === "write" && role !== "verifier") {
        if (tool.name === "cancel_worker") args.revision = scope.cancelRevision!(String(args.jobId));
        gates.validate(tool, args);
        if (role === "manager" && scope.personal && (tool.name === "cancel_worker"
          ? scope.directCancel?.(String(args.jobId)) : scope.personal.tool(tool, args))) {
          return content(await gates.authorized(scope.personal.seq, ctx, tool, args));
        }
        scope.pending = gates.propose(ctx, tool, args, scope.onGate);
        return { ...content(scope.pending), structuredContent: scope.pending };
      }
      if (tool.access !== "read") throw new Error("Access denied");
      gates.validate(tool, args);
      reportWorkerProgress(signal);
      if (tool.name === "worker_status") {
        // Scope spans every HTTP request on this turn. Count before awaiting concurrent calls.
        const id = String(args.jobId);
        const calls = scope.statusCalls ??= new Map();
        const count = (calls.get(id) ?? 0) + 1;
        calls.set(id, count);
        if (count > 2) throw new Error("Per-turn worker_status limit reached. Do not poll. End this turn now.");
        if (scope.asyncJobs?.has(id)) {
          const status = await (scope.snapshot?.(id) ?? tool.execute(args, ctx));
          signal.throwIfAborted();
          return content({ ...status as object, async: true, advice });
        }
      }
      const result = await tool.execute(args, ctx);
      signal.throwIfAborted();
      reportWorkerProgress(signal, { milestone: tool.name + " completed", failure: null });
      if (tool.name !== "verbatim" && result != null && result !== "") scope.evidence.push({ name: tool.name, args, result });
      return content(result);
    } catch (error) {
      if (!scope.pending) reportWorkerProgress(signal, {
        milestone: "Tool failed", failure: params.name + ":" + (error instanceof Error ? error.name : "error"),
      });
      return { ...content(String(error)), isError: true };
    } finally {
      if (scope.pending) pending.abort();
    }
  });
  return server;
}

// A CLI may buffer tool results until the next inference. Notify it when the proposal is durable.
const turns = new Map<string, { gate: AbortSignal; onSession?: Scope["onSession"] }>();
export function pendingGateSignal(endpoint: string) { return turns.get(endpoint)?.gate; }

// Private launch constraints for built-ins. Third-party adapters keep the existing contract.
export const workerRequirements = new WeakMap<RuntimeAdapter, {
  workspace?: boolean; assignsSessionId?: boolean; configuration?: object;
}>();
// Server-assigned IDs must be durable before the first tool call can suspend the turn.
export function bindSession(endpoint: string, id: string) { turns.get(endpoint)?.onSession?.(id); }

// The opaque endpoint is scoped to one role, thread and turn. Never log it.
export async function withMcp<T>(gates: Gates, scope: Scope, run: (endpoint: string) => Promise<T>) {
  const path = "/mcp/" + randomBytes(32).toString("hex");
  const pending = new AbortController();
  const http = createServer(async (req, res) => {
    if (req.url !== path || req.headers.origin) {
      res.writeHead(403).end();
      return;
    }
    if (req.method !== "POST") {
      res.writeHead(405).end();
      return;
    }
    try {
      const server = serverFor(gates, scope, pending);
      const transport = new StreamableHTTPServerTransport({
        sessionIdGenerator: undefined, enableJsonResponse: true,
      });
      res.on("close", () => { void server.close(); });
      await server.connect(transport);
      await transport.handleRequest(req, res);
    } catch {
      if (!res.headersSent) res.writeHead(500);
      res.end();
    }
  });
  http.listen(0, "127.0.0.1");
  await once(http, "listening");
  let endpoint = "";
  try {
    const addr = http.address();
    if (!addr || typeof addr === "string") throw new Error("MCP port unavailable");
    endpoint = `http://127.0.0.1:${addr.port}${path}`;
    turns.set(endpoint, { gate: pending.signal, onSession: scope.onSession });
    return await run(endpoint);
  } finally {
    turns.delete(endpoint);
    http.close();
    http.closeAllConnections();
  }
}

// Adapter status and cancel calls have no signal parameter. Ignore a disconnected peer's late result.
export function interruptible<T>(work: Promise<T>, signal: AbortSignal) {
  return new Promise<T>((resolve, reject) => {
    const abort = () => reject(signal.reason);
    if (signal.aborted) abort();
    else signal.addEventListener("abort", abort, { once: true });
    Promise.resolve(work).then(resolve, reject).finally(() => signal.removeEventListener("abort", abort));
  });
}

export async function runTurn(
  gates: Gates, cwd: string, adapter: RuntimeAdapter, scope: Scope, prompt: string, sessionId?: string,
) {
  const { role, signal } = scope;
  const readOnly = role !== "worker" || scope.readOnly === true;
  if (readOnly && !adapter.capabilities.sandboxReadOnly) throw new Error("Native read-only support required");
  if (workerRequirements.get(adapter)?.workspace && !scope.workspace) throw new Error("Missing worker workspace");
  const invoke = async (mcpEndpoint?: string): Promise<Reply> => {
    signal.throwIfAborted();
    const turn = adapter.runTurn({
      signal, role, readOnly: readOnly || !!scope.investigation, prompt,
      ...(scope.effort && { effort: scope.effort }),
      ...(role === "worker" && !adapter.capabilities.mcp && !scope.workspace ? {} : { cwd }),
      ...(mcpEndpoint ? { mcpEndpoint } : {}),
      ...(sessionId && (adapter.capabilities.resume || (role === "worker" && adapter.cancel)) ? { sessionId } : {}),
    });
    const result = await interruptible(turn, signal);
    signal.throwIfAborted();
    if (adapter.capabilities.mcp && adapter.capabilities.resume) scope.onSession?.(result.sessionId);
    if (scope.pending) return { ...result, reply: "", status: "waiting_gate" };
    if (result.status === "failed" || result.status === "aborted") throw new Error(result.reply || result.status);
    if (mcpEndpoint && adapter.id === "pi" && (scope.discoveries ?? 0) < 2) {
      throw new Error("Pi did not discover AXON tools");
    }
    return result;
  };
  return adapter.capabilities.mcp && !scope.artifactsOnly ? withMcp(gates, scope, invoke) : invoke();
}
