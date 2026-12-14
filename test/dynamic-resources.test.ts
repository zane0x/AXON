import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { WebSocket } from "ws";
import { expect, it, vi } from "vitest";
import { HttpWsServer, PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import type { RouterToWorkerMessage, TaskPacket, WorkerCapabilities, WorkerToRouterMessage } from "../src/protocol/index.js";
import { definePlugin } from "../src/sdk/index.js";
import { WorkerClient, type WorkerAdapter } from "../src/worker-sdk/index.js";
import { createTempDbPath, waitUntil } from "./helpers.js";

const token = "fixture-token";
const model = "model:m";
const scope = { mode: "read_only", allowedResources: ["text"], allowedActions: ["read"], forbiddenActions: ["write"] };
const capabilities: WorkerCapabilities = {
  runtime: "fixture", resources: ["text", model], supportsQuery: false, supportsAppendInput: false,
  supportsCancel: false, supportsResume: false, inputAckGranularity: "received", maxConcurrency: 4,
};
const envelope = () => ({ messageId: randomUUID(), timestamp: new Date().toISOString() });

async function start(db: string, now?: () => Date) {
  const store = new SqliteStore(db);
  const plugins = new PluginRegistry();
  await plugins.use(definePlugin({
    name: "dynamic-fixture",
    register(ctx) {
      ctx.registerWorkPlugin({
        name: "dynamic-work", matches: () => true, deriveGroupKey: () => undefined,
        createInitialPlan: event => ({ title: event.kind, goal: event.kind, phase: "delivery",
          authScope: scope, context: {}, deliverableSpec: {}, requiredResources: ["text"],
          ...(event.kind !== "static" ? { requiredCapabilities: { dynamicResources: [model] } } : {}),
          ...(event.kind === "planned" ? { childPlanLimits: { maxStarts: 1, maxConcurrent: 1 } } : {}),
        }),
        async verifyResult() { return { status: "verified", summary: "Fixture verified", reasons: [] }; },
      });
      ctx.registerDecisionPolicy?.({ name: "fixture-plan", decide(context) {
        const base = { expectedInputVersion: context.task.inputVersion, reason: "fixture" };
        if (context.task.title === "planned" && context.allowedActions.includes("dispatch_children")) return {
          ...base, action: "dispatch_children", idempotencyKey: "one", children: [{
            key: "render", title: "child", goal: "render", phase: "delivery", authScope: scope,
            deliverableSpec: {}, approvalPrompt: "Approve render",
          }],
        };
        return { ...base, action: "noop" };
      } });
    },
  }));
  const router = new RouterService({ store, plugins, allowedWorkers: ["a", "b"], now });
  const server = new HttpWsServer({ router, host: "127.0.0.1", port: 0, authToken: token });
  const addr = await server.start();
  const api = async (path: string, payload?: object) => {
    const res = await fetch(addr.url + "/api/v1/" + path, {
      headers: { authorization: "Bearer " + token, "content-type": "application/json" },
      ...(payload ? { method: "POST", body: JSON.stringify(payload) } : {}),
    });
    expect(res.ok).toBe(true);
    return res.json();
  };
  return { ...addr, store, router, server, api,
    admit: async (kind = "dynamic") => (await api("events", { source: "fixture", kind })).taskId as string,
    inspect: (id: string) => api("tasks/" + id),
    close: async () => { await server.stop(); store.close(); },
  };
}
type Env = Awaited<ReturnType<typeof start>>;

async function raw(env: Env, workerId: string) {
  const ws = new WebSocket(env.wsUrl + "/ws/workers/" + workerId, { headers: { authorization: "Bearer " + token } });
  const packets: RouterToWorkerMessage[] = [];
  ws.on("message", data => packets.push(JSON.parse(data.toString())));
  await once(ws, "open");
  const send = (msg: WorkerToRouterMessage) => ws.send(JSON.stringify(msg));
  send({ ...envelope(), type: "worker.register", workerId, activeExecutions: [], capabilities });
  await waitUntil(() => packets.some(p => p.type === "worker.registered"));
  const refresh = async (version: number, resources: string[], ttlMs = 1000, meta = envelope()) => {
    send({ ...meta, type: "worker.dynamic_resources", version, resources, ttlMs });
    const acks = () => packets.filter(p => p.type === "message.ack" && p.targetMessageId === meta.messageId);
    await waitUntil(() => acks().length > 0);
    return acks()[0];
  };
  return { ws, packets, send, refresh,
    assignments: () => packets.flatMap(p => p.type === "attempt.assign" ? [p] : []),
    close: async () => { if (ws.readyState !== WebSocket.CLOSED) { const closing = once(ws, "close"); ws.close(); await closing; } },
  };
}
type Raw = Awaited<ReturnType<typeof raw>>;

it("routes only to workers with a fresh dynamic label, while static jobs and in-flight work stay compatible", async () => {
  const tmp = createTempDbPath("axon-dynamic-select-");
  const env = await start(tmp.dbPath);
  let a: Raw | undefined, b: Raw | undefined;
  try {
    a = await raw(env, "a"); b = await raw(env, "b");
    const staticId = await env.admit("static");
    await waitUntil(() => a!.assignments().length + b!.assignments().length === 1);
    const holder = a.assignments().length ? a : b;
    const stat = holder.assignments()[0];
    expect(stat.packet.requiredDynamicResources).toBeUndefined();
    holder.send({ ...envelope(), type: "attempt.accept", taskId: staticId, attemptId: stat.packet.attemptId,
      inReplyTo: stat.messageId, accepted: true, executionHandle: "static-original" });
    await waitUntil(() => env.store.getTask(staticId)?.status === "RUNNING");

    await a.refresh(1, [model], 10_000);
    await b.refresh(1, ["model:n"], 10_000);
    await a.refresh(2, [], 10_000); // adapter could not confirm the provider catalogue
    await b.refresh(2, [model], 10_000);
    const id = await env.admit();
    await waitUntil(() => b!.assignments().some(p => p.packet.taskId === id));
    const dispatch = b.assignments().find(p => p.packet.taskId === id)!;
    expect(dispatch.packet).toMatchObject({ requiredDynamicResources: [model], authScope: scope });
    expect(a.assignments().filter(p => p.packet.taskId === id)).toHaveLength(0);
    expect((await env.inspect(id)).attempts).toHaveLength(1);
    expect(env.store.getTask(staticId)?.status).toBe("RUNNING");
    expect(env.store.getAttempt(stat.packet.attemptId)?.executionHandle).toBe("static-original");
  } finally { await a?.close(); await b?.close(); await env.close(); tmp.cleanup(); }
});

it("never revives withdrawn, expired or previous-connection data; resumes one queued job after Router restart", async () => {
  const tmp = createTempDbPath("axon-dynamic-restart-");
  let clock = new Date("2026-10-01T00:00:00Z");
  let env = await start(tmp.dbPath, () => clock);
  let a: Raw | undefined, replacement: Raw | undefined;
  try {
    a = await raw(env, "a");
    await a.refresh(1, [model]);
    await a.refresh(3, []);
    expect(await a.refresh(2, [model])).toMatchObject({ stage: "duplicate" });
    const id = await env.admit();
    expect(await env.inspect(id)).toMatchObject({
      dispatchWait: { reason: "dynamic_resources_unavailable", required: [model] }, attempts: [],
    });
    replacement = await raw(env, "a");
    expect(await a.refresh(4, [model])).toMatchObject({ stage: "rejected" });
    expect(await replacement.refresh(1, ["model:n"], 100)).toMatchObject({ stage: "processed" });
    clock = new Date(+clock + 100);
    // Same version at the exact cutoff cannot extend a snapshot or replace its labels.
    expect(await replacement.refresh(1, [model], 10_000)).toMatchObject({ stage: "duplicate" });
    expect((await env.inspect(id)).attempts).toHaveLength(0);
    expect((await env.api("workers/a/messages", { ...envelope(), type: "worker.dynamic_resources",
      version: 2, resources: [model], ttlMs: 1000 })).stage).toBe("rejected");
    await a.close(); await replacement.close(); await env.close();
    env = await start(tmp.dbPath, () => clock);
    replacement = await raw(env, "a");
    expect((await env.inspect(id)).attempts).toHaveLength(0);
    await replacement.refresh(1, [model], 1000);
    await replacement.refresh(1, [model], 1000);
    await replacement.refresh(2, [model], 1000);
    expect(replacement.assignments().map(p => p.packet.taskId)).toEqual([id]);
    expect(await env.inspect(id)).toMatchObject({ attempts: [{ workerId: "a" }] });
  } finally { await a?.close(); await replacement?.close(); await env.close(); tmp.cleanup(); }
});

it("does not expose an expired child reservation or charge its start budget; refresh cannot bypass approval", async () => {
  const tmp = createTempDbPath("axon-dynamic-budget-");
  let clock = new Date("2026-10-01T00:00:00Z");
  const env = await start(tmp.dbPath, () => clock);
  let a: Raw | undefined, b: Raw | undefined;
  try {
    a = await raw(env, "a"); b = await raw(env, "b");
    const id = await env.admit("planned");
    const parent = () => env.inspect(id);
    const [child] = (await parent()).childPlans[0].children;
    await a.refresh(1, [model], 100);
    expect((await parent()).childPlans[0].startsUsed).toBe(0);
    expect((await env.inspect(child.taskId)).attempts).toHaveLength(0);
    const send = env.server.sendToWorker.bind(env.server);
    vi.spyOn(env.server, "sendToWorker").mockImplementation((id, msg) =>
      id === "a" && msg.type === "attempt.assign" ? false : send(id, msg));
    await env.api("tasks/" + child.taskId + "/approve", { approvalKey: child.approvalKey });
    const [unexposed] = (await env.inspect(child.taskId)).attempts;
    expect(unexposed).toMatchObject({ workerId: "a", status: "DISPATCHING" });
    expect(env.store.getChildDispatchExposure(unexposed.attemptId)).toBe(false);
    clock = new Date(+clock + 100);
    const sync = await env.api("workers/a/sync", { capabilities });
    expect(sync.pendingMessages).toEqual([]);
    await env.router.tickSupervisor();
    expect((await parent()).childPlans[0].startsUsed).toBe(0);
    expect(await env.inspect(child.taskId)).toMatchObject({
      dispatchWait: { reason: "dynamic_resources_unavailable" },
      attempts: [{ status: "CANCELLED", error: "dynamic_resources_unavailable_before_dispatch" }],
    });
    await a.refresh(1, [model]);
    expect((await env.inspect(child.taskId)).attempts).toHaveLength(1);
    await b.refresh(1, [model]);
    expect(a.assignments()).toHaveLength(0);
    expect(b.assignments().map(p => p.packet.taskId)).toEqual([child.taskId]);
    expect((await parent()).childPlans[0].startsUsed).toBe(1);
  } finally { await a?.close(); await b?.close(); await env.close(); tmp.cleanup(); }
});

it("SDK refuses a stale handoff before an external start, then reconciles the original execution without a fresh snapshot", async () => {
  const tmp = createTempDbPath("axon-dynamic-sdk-");
  const env = await start(tmp.dbPath);
  let a: WorkerClient | undefined;
  const starts = vi.fn(async (_packet: TaskPacket) => ({ accepted: true, executionHandle: "original-job" }));
  let firstHandoff = true;
  let externalJob: { attemptId: string; handle: string } | undefined;
  const adapter: WorkerAdapter = {
    capabilities: { ...capabilities, supportsQuery: true },
    async startAttempt(packet) {
      const outcome = await starts(packet);
      externalJob = { attemptId: packet.attemptId, handle: outcome.executionHandle };
      return outcome;
    },
    async queryAttempt(attemptId) {
      return externalJob?.attemptId === attemptId
        ? { found: true, querySupported: true, state: "running", executionHandle: externalJob.handle, inputVersion: 1 }
        : { found: false, querySupported: true };
    },
  };
  try {
    a = new WorkerClient({ routerUrl: env.url, workerId: "a", authToken: token, autoReconnect: false, adapter,
      hooks: { onBeforeReceive(msg) {
        if (msg.type === "attempt.assign" && firstHandoff) {
          firstHandoff = false;
          // Provider availability disappeared after Router's handoff but before the SDK starts.
          expect(a!.updateDynamicResources([], 10_000)).toBe(true);
        }
      } },
    });
    expect(a.updateDynamicResources([model], 10_000)).toBe(false);
    await a.connect();
    const id = await env.admit();
    expect(a.updateDynamicResources([model], 10_000)).toBe(true);
    await waitUntil(() => env.store.listAttemptsByTask(id).some(attempt => attempt.error === "dynamic_resources_unavailable"));
    expect(starts).not.toHaveBeenCalled();
    expect(await env.inspect(id)).toMatchObject({ dispatchWait: { reason: "dynamic_resources_unavailable" } });
    expect(a.updateDynamicResources([model], 10_000)).toBe(true);
    await waitUntil(() => env.store.getTask(id)?.status === "RUNNING");
    expect(starts).toHaveBeenCalledTimes(1);
    const activeId = env.store.getTask(id)?.activeAttemptId;
    await a.stop();
    await waitUntil(() => env.store.getTask(id)?.status === "NEEDS_RECONCILE");
    a = new WorkerClient({ routerUrl: env.url, workerId: "a", authToken: token, autoReconnect: false, adapter });
    await a.connect();
    await waitUntil(() => env.store.getTask(id)?.status === "RUNNING");
    expect(env.store.getTask(id)?.activeAttemptId).toBe(activeId);
    expect(env.store.getAttempt(activeId!)?.executionHandle).toBe("original-job");
    expect(starts).toHaveBeenCalledTimes(1);
    const waiting = await env.admit();
    expect(await env.inspect(waiting)).toMatchObject({ attempts: [], dispatchWait: { reason: "dynamic_resources_unavailable" } });
  } finally { await a?.stop(); await env.close(); tmp.cleanup(); }
});

it("keeps an execution handle if the adapter can no longer guarantee a pre-start refusal", async () => {
  const tmp = createTempDbPath("axon-dynamic-possibly-started-");
  const env = await start(tmp.dbPath);
  const starts = vi.fn(async () => ({ accepted: false, rejectionCode: "dynamic_resources_unavailable" as const,
    executionHandle: "submission-may-exist" }));
  const worker = new WorkerClient({ routerUrl: env.url, workerId: "a", authToken: token,
    autoReconnect: false, adapter: { capabilities, startAttempt: starts } });
  let b: Raw | undefined;
  try {
    await worker.connect();
    const id = await env.admit();
    worker.updateDynamicResources([model], 10_000);
    await waitUntil(() => env.store.getTask(id)?.status === "RUNNING");
    b = await raw(env, "b");
    await b.refresh(1, [model]);
    expect(b.assignments()).toHaveLength(0);
    expect(starts).toHaveBeenCalledTimes(1);
    expect(await env.inspect(id)).toMatchObject({
      attempts: [{ workerId: "a", status: "RUNNING", executionHandle: "submission-may-exist" }],
    });
  } finally { await worker.stop(); await b?.close(); await env.close(); tmp.cleanup(); }
});
