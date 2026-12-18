import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { WebSocket } from "ws";
import { describe, expect, it } from "vitest";
import { HttpWsServer, PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import type {
  AttemptResultPayload,
  RouterToWorkerMessage,
  TaskPacket,
  WorkerCapabilities,
  WorkerToRouterMessage,
} from "../src/protocol/index.js";
import {
  definePlugin,
  type ChildTaskSpec,
  type DecisionPolicyContext,
  type DecisionProposal,
  type TaskReworkPolicy,
} from "../src/sdk/index.js";
import { WorkerClient, type WorkerAdapter } from "../src/worker-sdk/index.js";
import { createTempDbPath, waitUntil } from "./helpers.js";

const token = "fixture-rework-token";
const baseScope = {
  mode: "read_only",
  allowedResources: ["repo"],
  allowedActions: ["read"],
  forbiddenActions: ["write"],
};
const baseCapabilities: WorkerCapabilities = {
  runtime: "fixture",
  resources: ["repo"],
  supportsAppendInput: false,
  supportsQuery: true,
  supportsCancel: true,
  supportsResume: true,
  inputAckGranularity: "received",
  maxConcurrency: 1,
};

const envMsg = () => ({ messageId: randomUUID(), timestamp: new Date().toISOString() });

interface HarnessOptions {
  allowedWorkers?: string[];
  now?: () => Date;
  defaultReworkPolicy?: TaskReworkPolicy;
  verifyMap?: Record<string, "verified" | "needs_review" | "rejected">;
  childPlan?: ChildTaskSpec[];
  childPlanLimits?: { maxConcurrent?: number; maxStarts?: number; startBefore?: string };
  onDecide?: (ctx: DecisionPolicyContext) => DecisionProposal | undefined;
}

async function startHarness(dbPath: string, opts: HarnessOptions = {}) {
  const store = new SqliteStore(dbPath);
  const plugins = new PluginRegistry();
  const verifyMap = opts.verifyMap ?? {};

  await plugins.use(
    definePlugin({
      name: "stateful-rework-fixture",
      register(ctx) {
        ctx.registerWorkPlugin({
          name: "stateful-work",
          childReviewSources: ["reviewer"],
          matches: () => true,
          deriveGroupKey: () => undefined,
          createInitialPlan(event) {
            const payload = event.payload as {
              reworkPolicy?: TaskReworkPolicy;
              requiredResources?: string[];
              dynamicResources?: string[];
              context?: Record<string, unknown>;
              childPlanLimits?: { maxConcurrent?: number; maxStarts?: number; startBefore?: string };
            };
            const policy = payload.reworkPolicy ?? opts.defaultReworkPolicy;
            return {
              title: event.kind,
              goal: `Execute ${event.kind}`,
              phase: "implement",
              authScope: baseScope,
              requiredResources: payload.requiredResources ?? ["repo"],
              ...(payload.dynamicResources ? { requiredCapabilities: { dynamicResources: payload.dynamicResources } } : {}),
              deliverableSpec: {},
              context: payload.context ?? {},
              ...(policy ? { reworkPolicy: policy } : {}),
              ...(payload.childPlanLimits ?? opts.childPlanLimits
                ? { childPlanLimits: payload.childPlanLimits ?? opts.childPlanLimits }
                : {}),
            };
          },
          onEvent(_pluginCtx, event) {
            if (event.kind === "axon.child_review") {
              return { action: "attach_evidence", summary: event.rawText ?? "Review feedback" };
            }
            if (event.kind === "trigger_rework") {
              return {
                action: "attach_evidence",
                summary: String((event.payload as { instructions?: string }).instructions ?? "Review requested rework"),
              };
            }
            return { action: "ignore" };
          },
          verifyResult(_vCtx, result) {
            const status = verifyMap[result.conclusion] ?? (result.conclusion.startsWith("pass") ? "verified" : "needs_review");
            return { status, summary: `verified:${status}`, reasons: [] };
          },
        });

        ctx.registerDecisionPolicy?.({
          name: "stateful-rework-policy",
          decide(dCtx) {
            const custom = opts.onDecide?.(dCtx);
            if (custom) return custom;

            if (dCtx.task.title === "planned" && dCtx.allowedActions.includes("dispatch_children") && opts.childPlan) {
              return {
                action: "dispatch_children",
                expectedInputVersion: dCtx.task.inputVersion,
                reason: "Dispatch child plan",
                idempotencyKey: `plan:${dCtx.task.taskId}:v${dCtx.task.inputVersion}`,
                children: opts.childPlan,
              };
            }

            if (
              dCtx.trigger.kind === "external_event" &&
              dCtx.trigger.payload.kind === "axon.child_review"
            ) {
              return {
                action: "rework",
                expectedInputVersion: dCtx.task.inputVersion,
                reason: "Authorized child review rework",
                idempotencyKey: `child-rework:${String(dCtx.trigger.payload.eventId)}`,
                reworkInstructions: "Revise child implementation using prior session",
              };
            }

            if (
              dCtx.trigger.kind === "external_event" &&
              dCtx.trigger.payload.kind === "trigger_rework"
            ) {
              const p = (dCtx.trigger.payload.payload ?? {}) as { idempotencyKey?: string; instructions?: string };
              return {
                action: "rework",
                expectedInputVersion: dCtx.task.inputVersion,
                reason: "Authorized review rework",
                idempotencyKey: p.idempotencyKey ?? `rework:${String(dCtx.trigger.payload.eventId)}`,
                reworkInstructions: p.instructions ?? "Address review feedback",
              };
            }

            return {
              action: "noop",
              expectedInputVersion: dCtx.task.inputVersion,
              reason: "Idle",
            };
          },
        });
      },
    }),
  );

  const router = new RouterService({
    store,
    plugins,
    allowedWorkers: opts.allowedWorkers ?? ["worker-a", "worker-b"],
    now: opts.now,
  });
  const server = new HttpWsServer({ router, host: "127.0.0.1", port: 0, authToken: token });
  const addr = await server.start();

  const rawApi = async (pathname: string, payload?: object) => {
    const res = await fetch(`${addr.url}/api/v1/${pathname}`, {
      headers: {
        authorization: `Bearer ${token}`,
        "content-type": "application/json",
      },
      ...(payload ? { method: "POST", body: JSON.stringify(payload) } : {}),
    });
    const text = await res.text();
    return { status: res.status, ok: res.ok, body: text ? JSON.parse(text) : null };
  };

  const api = async (pathname: string, payload?: object) => {
    const out = await rawApi(pathname, payload);
    expect(out.ok).toBe(true);
    return out.body;
  };

  return {
    ...addr,
    store,
    router,
    server,
    rawApi,
    api,
    admit: async (kind = "job", payload: Record<string, unknown> = {}, extra: Record<string, unknown> = {}) => {
      const res = await api("events", {
        eventId: extra.eventId ?? `evt-${randomUUID()}`,
        source: "fixture",
        kind,
        subscriptionKey: extra.subscriptionKey,
        payload,
      });
      return res.taskId as string;
    },
    inspect: (taskId: string) => api(`tasks/${taskId}`),
    close: async () => {
      await server.stop();
      store.close();
    },
  };
}

type Harness = Awaited<ReturnType<typeof startHarness>>;

async function connectRawWorker(
  env: Harness,
  workerId: string,
  capOverrides: Partial<WorkerCapabilities> = {},
) {
  const ws = new WebSocket(`${env.wsUrl}/ws/workers/${workerId}`, {
    headers: { authorization: `Bearer ${token}` },
  });
  const packets: RouterToWorkerMessage[] = [];
  ws.on("message", (data) => packets.push(JSON.parse(data.toString())));
  await once(ws, "open");

  const capabilities: WorkerCapabilities = { ...baseCapabilities, ...capOverrides };
  const send = (msg: WorkerToRouterMessage) => ws.send(JSON.stringify(msg));
  send({
    ...envMsg(),
    type: "worker.register",
    workerId,
    activeExecutions: [],
    capabilities,
  });
  await waitUntil(() => packets.some((p) => p.type === "worker.registered"));

  const assignments = () =>
    packets.flatMap((p) => (p.type === "attempt.assign" ? [p] : []));

  const accept = async (assign: Extract<RouterToWorkerMessage, { type: "attempt.assign" }>, handle = `exec-${assign.packet.attemptId}`) => {
    send({
      ...envMsg(),
      type: "attempt.accept",
      taskId: assign.packet.taskId,
      attemptId: assign.packet.attemptId,
      inReplyTo: assign.messageId,
      accepted: true,
      executionHandle: handle,
    });
    await waitUntil(() => env.store.getAttempt(assign.packet.attemptId)?.status === "RUNNING");
  };

  const reject = async (assign: Extract<RouterToWorkerMessage, { type: "attempt.assign" }>, reason = "local_session_missing") => {
    send({
      ...envMsg(),
      type: "attempt.accept",
      taskId: assign.packet.taskId,
      attemptId: assign.packet.attemptId,
      inReplyTo: assign.messageId,
      accepted: false,
      reason,
    });
    await waitUntil(() => env.store.getAttempt(assign.packet.attemptId)?.status === "FAILED");
  };

  const complete = async (
    assign: Extract<RouterToWorkerMessage, { type: "attempt.assign" }>,
    conclusion: string,
    metadata?: Record<string, unknown>,
  ) => {
    const resultMsgId = randomUUID();
    send({
      messageId: resultMsgId,
      timestamp: new Date().toISOString(),
      type: "attempt.result",
      taskId: assign.packet.taskId,
      attemptId: assign.packet.attemptId,
      inputVersion: assign.packet.inputVersion,
      conclusion,
      evidence: [],
      artifacts: [],
      unresolved: [],
      ...(metadata ? { metadata } : {}),
    });
    await waitUntil(() =>
      packets.some((p) => p.type === "message.ack" && p.targetMessageId === resultMsgId && p.stage === "processed"),
    );
  };

  const refreshDynamic = async (version: number, resources: string[], ttlMs = 10_000) => {
    const meta = envMsg();
    send({
      ...meta,
      type: "worker.dynamic_resources",
      version,
      resources,
      ttlMs,
    });
    await waitUntil(() =>
      packets.some((p) => p.type === "message.ack" && p.targetMessageId === meta.messageId),
    );
  };

  return {
    ws,
    packets,
    send,
    assignments,
    accept,
    reject,
    complete,
    refreshDynamic,
    close: async () => {
      if (ws.readyState !== WebSocket.CLOSED) {
        const closing = once(ws, "close");
        ws.close();
        await closing;
      }
    },
  };
}

type RawWorker = Awaited<ReturnType<typeof connectRawWorker>>;

describe("stateful rework affinity & prior attempt binding (#75)", () => {
  it("1. preserves default stateless scheduling when reworkPolicy is omitted or affinity=none", async () => {
    const tmp = createTempDbPath("axon-rework-stateless-");
    const env = await startHarness(tmp.dbPath);
    let a: RawWorker | undefined;
    let b: RawWorker | undefined;
    try {
      a = await connectRawWorker(env, "worker-a");
      const taskId = await env.admit("stateless-job", { reworkPolicy: { affinity: "none" } });
      await waitUntil(() => a!.assignments().length === 1);
      const first = a.assignments()[0];
      expect(first.packet.priorAttempt).toBeUndefined();
      await a.accept(first);
      await a.complete(first, "draft-v1");
      expect((await env.inspect(taskId)).task.status).toBe("VERIFYING");

      // Occupy A with unrelated work and register idle B
      const blockerId = await env.admit("blocker");
      await waitUntil(() => a!.assignments().some((m) => m.packet.taskId === blockerId));
      const blockerAssign = a.assignments().find((m) => m.packet.taskId === blockerId)!;
      await a.accept(blockerAssign);

      b = await connectRawWorker(env, "worker-b");
      await env.api("events", {
        eventId: "stateless-rework-1",
        source: "fixture",
        kind: "trigger_rework",
        subscriptionKey: taskId,
        payload: { idempotencyKey: "rw-1", instructions: "Polish it" },
      });

      await waitUntil(() => b!.assignments().some((m) => m.packet.taskId === taskId));
      const second = b.assignments().find((m) => m.packet.taskId === taskId)!;
      expect(second.packet.priorAttempt).toBeUndefined();
      expect((await env.inspect(taskId)).reworkBinding).toBeUndefined();
    } finally {
      await a?.close();
      await b?.close();
      await env.close();
      tmp.cleanup();
    }
  });

  it("2. minimal repro: pins rework to Worker A while busy without spilling to B, then dispatches once with priorAttempt", async () => {
    const tmp = createTempDbPath("axon-rework-pin-busy-");
    const env = await startHarness(tmp.dbPath);
    let a: RawWorker | undefined;
    let b: RawWorker | undefined;
    try {
      a = await connectRawWorker(env, "worker-a");
      const taskId = await env.admit("stateful-job", { reworkPolicy: { affinity: "same_worker" } });
      await waitUntil(() => a!.assignments().length === 1);
      const att1Assign = a.assignments()[0];
      expect(att1Assign.packet.priorAttempt).toBeUndefined();
      await a.accept(att1Assign);
      await a.complete(att1Assign, "draft-round-1");

      // Occupy Worker A (maxConcurrency=1) with an unrelated task
      const unrelatedA = await env.admit("unrelated-a");
      await waitUntil(() => a!.assignments().some((m) => m.packet.taskId === unrelatedA));
      const unrelatedAssign = a.assignments().find((m) => m.packet.taskId === unrelatedA)!;
      await a.accept(unrelatedAssign);

      // Register identical idle Worker B
      b = await connectRawWorker(env, "worker-b");

      // Trigger authorized rework on T
      await env.api("events", {
        eventId: "rework-busy-1",
        source: "fixture",
        kind: "trigger_rework",
        subscriptionKey: taskId,
        payload: { idempotencyKey: "rw-busy-1", instructions: "Fix edge case" },
      });

      const waitingView = await env.inspect(taskId);
      expect(waitingView.task.status).toBe("OPEN");
      expect(waitingView.attempts).toHaveLength(1);
      expect(waitingView.reworkPolicy).toEqual({ affinity: "same_worker" });
      expect(waitingView.reworkBinding).toMatchObject({
        mode: "pinned",
        targetWorkerId: "worker-a",
        priorAttemptId: att1Assign.packet.attemptId,
        priorInputVersion: 1,
        inputVersion: 1,
      });
      expect(waitingView.dispatchWait).toMatchObject({
        reason: "pinned_worker_busy",
        workerId: "worker-a",
        priorAttemptId: att1Assign.packet.attemptId,
        priorInputVersion: 1,
        bindingInputVersion: 1,
        currentInputVersion: 1,
        rebindAllowed: true,
      });

      // Idle Worker B must NOT receive T, while B can still take another stateless task
      expect(b.assignments()).toHaveLength(0);
      const sideTaskId = await env.admit("side-job");
      await waitUntil(() => b!.assignments().some((m) => m.packet.taskId === sideTaskId));
      expect(b.assignments().every((m) => m.packet.taskId !== taskId)).toBe(true);

      // Free Worker A -> T dispatches ONCE to Worker A with Router-confirmed priorAttempt
      await a.complete(unrelatedAssign, "pass-unrelated");
      await waitUntil(() => a!.assignments().filter((m) => m.packet.taskId === taskId).length === 2);

      const reworkAssign = a.assignments().filter((m) => m.packet.taskId === taskId)[1];
      expect(reworkAssign.packet.priorAttempt).toEqual({
        attemptId: att1Assign.packet.attemptId,
        workerId: "worker-a",
        inputVersion: 1,
      });
      expect(reworkAssign.packet.context.reworkInstructions).toBe("Fix edge case");
      expect(b.assignments().filter((m) => m.packet.taskId === taskId)).toHaveLength(0);

      await a.accept(reworkAssign);
      await a.complete(reworkAssign, "pass-round-2");

      const done = await env.inspect(taskId);
      expect(done.task.status).toBe("COMPLETED");
      expect(done.attempts).toHaveLength(2);
      expect(done.reworkBinding).toBeUndefined();
    } finally {
      await a?.close();
      await b?.close();
      await env.close();
      tmp.cleanup();
    }
  });

  it("3. survives Router restart and duplicate rework events without double dispatch", async () => {
    const tmp = createTempDbPath("axon-rework-restart-");
    let env = await startHarness(tmp.dbPath);
    let a: RawWorker | undefined;
    let b: RawWorker | undefined;
    try {
      a = await connectRawWorker(env, "worker-a");
      const taskId = await env.admit("restart-job", { reworkPolicy: { affinity: "same_worker" } });
      await waitUntil(() => a!.assignments().length === 1);
      const first = a.assignments()[0];
      await a.accept(first);
      await a.complete(first, "needs-work");

      // Busy A, trigger rework, then crash/restart Router while pinned rework is waiting
      const blocker = await env.admit("blocker");
      await waitUntil(() => a!.assignments().some((m) => m.packet.taskId === blocker));
      await a.accept(a.assignments().find((m) => m.packet.taskId === blocker)!);

      const reviewEvent = {
        eventId: "rework-restart-evt",
        source: "fixture",
        kind: "trigger_rework",
        subscriptionKey: taskId,
        payload: { idempotencyKey: "rw-restart", instructions: "Finish cleanup" },
      };
      await env.api("events", reviewEvent);
      expect((await env.inspect(taskId)).dispatchWait.reason).toBe("pinned_worker_busy");

      await a.close();
      await env.close();

      // Boot fresh Router from same SQLite DB
      env = await startHarness(tmp.dbPath);
      b = await connectRawWorker(env, "worker-b");
      // Duplicate event after restart must not enqueue duplicate rework
      expect((await env.api("events", reviewEvent)).duplicate).toBe(true);
      expect(b.assignments().filter((m) => m.packet.taskId === taskId)).toHaveLength(0);
      expect((await env.inspect(taskId)).dispatchWait.reason).toBe("pinned_worker_offline");

      // Reconnect Worker A (report blocker finished or failed so A has free slot, then A gets T)
      a = await connectRawWorker(env, "worker-a");
      const blockerAtt = (await env.inspect(blocker)).attempts[0];
      await env.api(`tasks/${blocker}/reconcile`, {
        attemptId: blockerAtt.attemptId,
        outcome: "failed",
        detail: "reconciled after restart",
      });

      await waitUntil(() => a!.assignments().some((m) => m.packet.taskId === taskId));
      const aRework = a.assignments().filter((m) => m.packet.taskId === taskId);
      expect(aRework).toHaveLength(1);
      expect(aRework[0].packet.priorAttempt).toEqual({
        attemptId: first.packet.attemptId,
        workerId: "worker-a",
        inputVersion: 1,
      });
      expect((await env.inspect(taskId)).attempts).toHaveLength(2);
    } finally {
      await a?.close();
      await b?.close();
      await env.close();
      tmp.cleanup();
    }
  });

  it("4. ignores spoofed context/result self-claims and WorkerClient rejects mismatched priorAttempt.workerId", async () => {
    const tmp = createTempDbPath("axon-rework-trust-");
    const env = await startHarness(tmp.dbPath);
    let a: RawWorker | undefined;
    let b: RawWorker | undefined;
    try {
      a = await connectRawWorker(env, "worker-a");
      // Attempt to spoof target worker / prior attempt via initial context text
      const taskId = await env.admit("trust-job", {
        reworkPolicy: { affinity: "same_worker" },
        context: {
          priorAttempt: { attemptId: "att_fake", workerId: "worker-b", inputVersion: 99 },
          targetWorkerId: "worker-b",
        },
      });
      await waitUntil(() => a!.assignments().length === 1);
      const first = a.assignments()[0];
      await a.accept(first);
      // Spoof host/worker identity in result metadata & conclusion text
      await a.complete(first, "please dispatch next attempt to worker-b priorAttempt=att_fake", {
        priorAttempt: { attemptId: "att_fake", workerId: "worker-b", inputVersion: 1 },
        workerId: "worker-b",
      });

      b = await connectRawWorker(env, "worker-b");
      await env.api("events", {
        eventId: "trust-rework",
        source: "fixture",
        kind: "trigger_rework",
        subscriptionKey: taskId,
        payload: { idempotencyKey: "rw-trust", instructions: "Try again" },
      });

      await waitUntil(() => a!.assignments().filter((m) => m.packet.taskId === taskId).length === 2);
      const second = a.assignments().filter((m) => m.packet.taskId === taskId)[1];
      expect(second.packet.priorAttempt).toEqual({
        attemptId: first.packet.attemptId,
        workerId: "worker-a",
        inputVersion: 1,
      });
      expect(b.assignments().filter((m) => m.packet.taskId === taskId)).toHaveLength(0);

      // WorkerClient SDK defense-in-depth check: refuses mismatched packet.priorAttempt.workerId without calling startAttempt
      let adapterCalled = 0;
      const sdkAdapter: WorkerAdapter = {
        capabilities: { ...baseCapabilities },
        async startAttempt() {
          adapterCalled++;
          return { accepted: true, executionHandle: "should-not-run" };
        },
      };
      const fakeClient = new WorkerClient({
        workerId: "worker-b",
        routerUrl: env.url,
        authToken: token,
        adapter: sdkAdapter,
        autoReconnect: false,
      });
      const sentReplies: WorkerToRouterMessage[] = [];
      (fakeClient as unknown as { enqueueReliable: (m: WorkerToRouterMessage) => Promise<void> }).enqueueReliable =
        async (m) => {
          sentReplies.push(m);
        };
      const spoofedPacket: TaskPacket = {
        ...second.packet,
        attemptId: "att_spoof_sdk",
      };
      await (fakeClient as unknown as { processRouterCommand: (m: RouterToWorkerMessage) => Promise<void> }).processRouterCommand({
        ...envMsg(),
        type: "attempt.assign",
        packet: spoofedPacket,
      });
      expect(adapterCalled).toBe(0);
      expect(sentReplies).toHaveLength(1);
      expect(sentReplies[0]).toMatchObject({
        type: "attempt.accept",
        attemptId: "att_spoof_sdk",
        accepted: false,
        reason: "priorAttempt workerId does not match this worker",
      });
    } finally {
      await a?.close();
      await b?.close();
      await env.close();
      tmp.cleanup();
    }
  });

  it("5. exposes offline/incompatible wait reasons and supports CAS-guarded idempotent rebind to Worker B", async () => {
    const tmp = createTempDbPath("axon-rework-rebind-");
    const env = await startHarness(tmp.dbPath);
    let a: RawWorker | undefined;
    let b: RawWorker | undefined;
    try {
      a = await connectRawWorker(env, "worker-a", { resources: ["repo", "gpu"] });
      const taskId = await env.admit("rebind-job", {
        reworkPolicy: { affinity: "same_worker" },
        requiredResources: ["repo", "gpu"],
      });
      await waitUntil(() => a!.assignments().length === 1);
      const first = a.assignments()[0];
      await a.accept(first);
      await a.complete(first, "round-1");

      // Take Worker A offline before rework
      await a.close();
      a = undefined;

      await env.api("events", {
        eventId: "rework-offline-1",
        source: "fixture",
        kind: "trigger_rework",
        subscriptionKey: taskId,
        payload: { idempotencyKey: "rw-offline", instructions: "Need second pass" },
      });

      expect((await env.inspect(taskId)).dispatchWait).toMatchObject({
        reason: "pinned_worker_offline",
        workerId: "worker-a",
        rebindAllowed: true,
      });

      // Reconnect Worker A WITHOUT "gpu" -> incompatible wait reason
      a = await connectRawWorker(env, "worker-a", { resources: ["repo"] });
      expect((await env.inspect(taskId)).dispatchWait).toMatchObject({
        reason: "pinned_worker_incompatible",
        workerId: "worker-a",
        details: ["missing_resource:gpu"],
        rebindAllowed: true,
      });

      // Reconnect Worker A WITH "gpu", let A reject (simulating lost local persistent directory)
      await a.close();
      a = await connectRawWorker(env, "worker-a", { resources: ["repo", "gpu"] });
      await waitUntil(() => a!.assignments().filter((m) => m.packet.taskId === taskId).length === 1);
      const rejectedAssign = a.assignments()[0];
      await a.reject(rejectedAssign, "local_session_dir_missing");

      const blockedView = await env.inspect(taskId);
      expect(blockedView.task.status).toBe("WAITING_INPUT");
      expect(blockedView.dispatchWait).toMatchObject({
        reason: "pinned_worker_incompatible",
        workerId: "worker-a",
        details: ["worker_rejected_attempt"],
        rebindAllowed: true,
      });

      // Connecting capable Worker B must NOT auto-reopen or steal the pinned task
      b = await connectRawWorker(env, "worker-b", { resources: ["repo", "gpu"] });
      expect((await env.inspect(taskId)).task.status).toBe("WAITING_INPUT");
      expect(b.assignments()).toHaveLength(0);

      // CAS mismatches fail with 409 without mutating
      expect(
        (await env.rawApi(`tasks/${taskId}/rebind`, {
          idempotencyKey: "rebind-bad-ver",
          expectedInputVersion: 99,
          expectedPriorAttemptId: first.packet.attemptId,
          mode: "release_worker_pin",
          reason: "wrong version",
        })).status,
      ).toBe(409);
      expect(
        (await env.rawApi(`tasks/${taskId}/rebind`, {
          idempotencyKey: "rebind-bad-att",
          expectedInputVersion: 1,
          expectedPriorAttemptId: "att_wrong",
          mode: "release_worker_pin",
          reason: "wrong prior attempt",
        })).status,
      ).toBe(409);

      // Explicit operator rebind (release_worker_pin) -> fresh dispatch to Worker B without priorAttempt
      const rebindRes = await env.rawApi(`tasks/${taskId}/rebind`, {
        idempotencyKey: "rebind-to-b",
        expectedInputVersion: 1,
        expectedPriorAttemptId: first.packet.attemptId,
        mode: "release_worker_pin",
        reason: "Worker A disk lost",
      });
      expect(rebindRes.status).toBe(201);
      expect(rebindRes.body.idempotent).toBe(false);
      expect(rebindRes.body.binding.mode).toBe("rebound");
      expect(rebindRes.body.dispatchedAttemptId).toBeTruthy();

      // Idempotent replay returns 200 without creating another attempt; conflicting key returns 409
      const replayRes = await env.rawApi(`tasks/${taskId}/rebind`, {
        idempotencyKey: "rebind-to-b",
        expectedInputVersion: 1,
        expectedPriorAttemptId: first.packet.attemptId,
        mode: "release_worker_pin",
        reason: "Worker A disk lost",
      });
      expect(replayRes.status).toBe(200);
      expect(replayRes.body.idempotent).toBe(true);
      expect(
        (await env.rawApi(`tasks/${taskId}/rebind`, {
          idempotencyKey: "rebind-to-b",
          expectedInputVersion: 1,
          expectedPriorAttemptId: first.packet.attemptId,
          mode: "release_worker_pin",
          reason: "Changed reason",
        })).status,
      ).toBe(409);

      await waitUntil(() => b!.assignments().some((m) => m.packet.taskId === taskId));
      const bAssign = b.assignments().find((m) => m.packet.taskId === taskId)!;
      expect(bAssign.packet.priorAttempt).toBeUndefined();
      await b.accept(bAssign);
      await b.complete(bAssign, "pass-on-b");

      const final = await env.inspect(taskId);
      expect(final.task.status).toBe("COMPLETED");
      expect(final.reworkRebinds).toHaveLength(1);
      expect(final.reworkRebinds[0]).toMatchObject({
        idempotencyKey: "rebind-to-b",
        binding: { mode: "rebound", priorAttemptId: first.packet.attemptId, targetWorkerId: "worker-a" },
      });
    } finally {
      await a?.close();
      await b?.close();
      await env.close();
      tmp.cleanup();
    }
  });

  it("6. halts automatic dispatch when inputVersion or rework authorization changes while waiting", async () => {
    const tmp = createTempDbPath("axon-rework-constraints-");
    const env = await startHarness(tmp.dbPath);
    let a: RawWorker | undefined;
    try {
      a = await connectRawWorker(env, "worker-a");
      const taskId = await env.admit("constraint-job", { reworkPolicy: { affinity: "same_worker" } });
      await waitUntil(() => a!.assignments().length === 1);
      const first = a.assignments()[0];
      await a.accept(first);
      await a.complete(first, "round-1");

      // Occupy Worker A
      const blocker = await env.admit("blocker");
      await waitUntil(() => a!.assignments().some((m) => m.packet.taskId === blocker));
      const blockerAssign = a.assignments().find((m) => m.packet.taskId === blocker)!;
      await a.accept(blockerAssign);

      await env.api("events", {
        eventId: "rework-const-1",
        source: "fixture",
        kind: "trigger_rework",
        subscriptionKey: taskId,
        payload: { idempotencyKey: "rw-const", instructions: "Refine output" },
      });

      // Substantive user input bumps inputVersion while Worker A is busy
      await env.api(`tasks/${taskId}/input`, { content: "Additional scope requirement", substantive: true });
      const afterInput = await env.inspect(taskId);
      expect(afterInput.task.inputVersion).toBe(2);
      expect(afterInput.dispatchWait).toMatchObject({
        reason: "pinned_rework_input_changed",
        bindingInputVersion: 1,
        currentInputVersion: 2,
        rebindAllowed: true,
      });

      // Free Worker A -> must NOT auto-dispatch stale pinned binding with inputVersion change
      await a.complete(blockerAssign, "pass-blocker");
      expect((await env.inspect(taskId)).attempts).toHaveLength(1);
      expect(a.assignments().filter((m) => m.packet.taskId === taskId)).toHaveLength(1);

      // Revoke rework permission while waiting -> authorization_changed blocks both auto-dispatch and rebind
      await env.api(`tasks/${taskId}/revoke`, { actions: ["rework"], reason: "Hold rework" });
      expect((await env.inspect(taskId)).dispatchWait).toMatchObject({
        reason: "pinned_rework_authorization_changed",
        details: expect.arrayContaining(["rework_revoked"]),
        rebindAllowed: false,
      });
      expect(
        (await env.rawApi(`tasks/${taskId}/rebind`, {
          idempotencyKey: "reconfirm-revoked",
          expectedInputVersion: 2,
          expectedPriorAttemptId: first.packet.attemptId,
          mode: "reconfirm_same_worker",
          reason: "Should fail while revoked",
        })).status,
      ).toBe(409);

      // Un-revoke? Router revokePermission only adds revocations; test reconfirm_same_worker on a second task
      const task2 = await env.admit("constraint-job-2", { reworkPolicy: { affinity: "same_worker" } });
      await waitUntil(() => a!.assignments().some((m) => m.packet.taskId === task2));
      const t2First = a.assignments().find((m) => m.packet.taskId === task2)!;
      await a.accept(t2First);
      await a.complete(t2First, "round-1");

      const blocker2 = await env.admit("blocker-2");
      await waitUntil(() => a!.assignments().some((m) => m.packet.taskId === blocker2));
      const b2Assign = a.assignments().find((m) => m.packet.taskId === blocker2)!;
      await a.accept(b2Assign);

      await env.api("events", {
        eventId: "rework-const-2",
        source: "fixture",
        kind: "trigger_rework",
        subscriptionKey: task2,
        payload: { idempotencyKey: "rw-const-2", instructions: "Refine output" },
      });
      await env.api(`tasks/${task2}/input`, { content: "Clarified requirement", substantive: true });
      await a.complete(b2Assign, "pass-blocker-2");
      expect((await env.inspect(task2)).attempts).toHaveLength(1);

      const reconfirm = await env.rawApi(`tasks/${task2}/rebind`, {
        idempotencyKey: "reconfirm-a",
        expectedInputVersion: 2,
        expectedPriorAttemptId: t2First.packet.attemptId,
        mode: "reconfirm_same_worker",
        reason: "Confirm Worker A may resume with v2 input",
      });
      expect(reconfirm.status).toBe(201);
      await waitUntil(() => a!.assignments().filter((m) => m.packet.taskId === task2).length === 2);
      const t2Second = a.assignments().filter((m) => m.packet.taskId === task2)[1];
      expect(t2Second.packet.inputVersion).toBe(2);
      expect(t2Second.packet.priorAttempt).toEqual({
        attemptId: t2First.packet.attemptId,
        workerId: "worker-a",
        inputVersion: 1,
      });
      await a.accept(t2Second);
      await a.complete(t2Second, "pass-t2");
      expect((await env.inspect(task2)).task.status).toBe("COMPLETED");
    } finally {
      await a?.close();
      await env.close();
      tmp.cleanup();
    }
  });

  it("7. enforces childPlanLimits (maxConcurrent, maxStarts, startBefore, revocations) and child rebind", async () => {
    const tmp = createTempDbPath("axon-rework-child-");
    let clock = new Date("2026-10-01T00:00:00Z");
    const env = await startHarness(tmp.dbPath, {
      now: () => clock,
      childPlanLimits: {
        maxConcurrent: 1,
        maxStarts: 2,
        startBefore: "2026-10-01T01:00:00Z",
      },
      childPlan: [
        {
          key: "a",
          title: "Child A",
          goal: "Stateful child A",
          phase: "implement",
          authScope: baseScope,
          deliverableSpec: {},
          reworkPolicy: { affinity: "same_worker" },
        },
        {
          key: "b",
          title: "Child B",
          goal: "Independent child B",
          phase: "implement",
          authScope: baseScope,
          deliverableSpec: {},
          approvalPrompt: "Approve B",
        },
      ],
    });
    let a: RawWorker | undefined;
    let b: RawWorker | undefined;
    try {
      a = await connectRawWorker(env, "worker-a");
      const parentId = await env.admit("planned");
      const [childA, childB] = (await env.inspect(parentId)).childPlans[0].children;
      expect(childA.reworkPolicy).toEqual({ affinity: "same_worker" });

      // Child A runs round 1 on Worker A (startsUsed = 1); Child B waits on approval
      await waitUntil(() => a!.assignments().some((m) => m.packet.taskId === childA.taskId));
      const a1 = a.assignments().find((m) => m.packet.taskId === childA.taskId)!;
      await a.accept(a1);
      await a.complete(a1, "child-a-v1");
      expect((await env.inspect(parentId)).childPlans[0].startsUsed).toBe(1);

      // Occupy Worker A with an unrelated ordinary task
      const blocker = await env.admit("blocker");
      await waitUntil(() => a!.assignments().some((m) => m.packet.taskId === blocker));
      const blockerAssign = a.assignments().find((m) => m.packet.taskId === blocker)!;
      await a.accept(blockerAssign);

      // Connect idle Worker B
      b = await connectRawWorker(env, "worker-b");

      // Send child review on Child A -> Child A is pinned to busy Worker A, consumes 0 starts and 0 concurrency slots
      const childView = await env.inspect(childA.taskId);
      const reviewRes = await env.api("events", {
        eventId: "child-rev-1",
        source: "reviewer",
        kind: "axon.child_review",
        subscriptionKey: childA.taskId,
        payload: childView.parent.reviewSnapshot,
      });
      expect(reviewRes.routingStatus).toBe("ROUTED");

      const parentDuringWait = await env.inspect(parentId);
      expect(parentDuringWait.childPlans[0].startsUsed).toBe(1);
      expect(parentDuringWait.childPlans[0].concurrencyUsed).toBe(0);
      expect(parentDuringWait.childPlans[0].children[0].dispatchWait).toMatchObject({
        reason: "pinned_worker_busy",
        workerId: "worker-a",
        priorAttemptId: a1.packet.attemptId,
      });
      expect(b.assignments().filter((m) => m.packet.taskId === childA.taskId)).toHaveLength(0);

      // Approve Child B -> Child B runs on idle Worker B (using the 1 available concurrency slot, startsUsed = 2)
      await env.api(`tasks/${childB.taskId}/approve`, { approvalKey: childB.approvalKey });
      await waitUntil(() => b!.assignments().some((m) => m.packet.taskId === childB.taskId));
      const b1 = b.assignments().find((m) => m.packet.taskId === childB.taskId)!;
      await b.accept(b1);

      // Free Worker A while Child B is still RUNNING -> Child A stays blocked on maxConcurrent: 1 & maxStarts: 2!
      await a.complete(blockerAssign, "pass-blocker");
      expect((await env.inspect(childA.taskId)).attempts).toHaveLength(1);

      // Complete Child B -> Child A still needs a start grant (startsUsed = 2 === maxStarts)
      await b.complete(b1, "pass-child-b");
      expect((await env.inspect(childA.taskId)).attempts).toHaveLength(1);
      const planInfo = (await env.inspect(parentId)).childPlans[0];
      expect(planInfo.startsUsed).toBe(2);
      expect(planInfo.startsRemaining).toBe(0);

      // Grant 1 more start (maxStarts = 3) -> Child A immediately dispatches to Worker A with priorAttempt and inputVersion=2
      await env.api(`tasks/${parentId}/child-plan/start-grants`, {
        idempotencyKey: "grant-for-child-a-rework",
        expectedInputVersion: 1,
        childPlanVersion: 1,
        expectedPlanSha256: planInfo.planSha256,
        expectedStartsUsed: 2,
        maxStarts: 3,
        reason: "Allow rework on A",
      });

      await waitUntil(() => a!.assignments().filter((m) => m.packet.taskId === childA.taskId).length === 2);
      const a2 = a.assignments().filter((m) => m.packet.taskId === childA.taskId)[1];
      expect(a2.packet.inputVersion).toBe(2);
      expect(a2.packet.priorAttempt).toEqual({
        attemptId: a1.packet.attemptId,
        workerId: "worker-a",
        inputVersion: 1,
      });

      // Child A completes round 2 needing another review; Worker A goes offline; test child rebind + startBefore cutoff
      await a.accept(a2);
      await a.complete(a2, "child-a-still-needs-review");
      await env.api(`tasks/${parentId}/child-plan/start-grants`, {
        idempotencyKey: "grant-4",
        expectedInputVersion: 1,
        childPlanVersion: 1,
        expectedPlanSha256: planInfo.planSha256,
        expectedStartsUsed: 3,
        maxStarts: 5,
        reason: "Allow second rework + rebind test",
      });

      const aAfter2 = await env.inspect(childA.taskId);
      await a.close();
      a = undefined;
      await env.api("events", {
        eventId: "child-rev-2",
        source: "reviewer",
        kind: "axon.child_review",
        subscriptionKey: childA.taskId,
        payload: aAfter2.parent.reviewSnapshot,
      });
      expect((await env.inspect(childA.taskId)).dispatchWait.reason).toBe("pinned_worker_offline");

      // Advance clock past startBefore cutoff -> rebind is blocked with 409 and dispatchWait reports rebindAllowed=false
      clock = new Date("2026-10-01T01:00:00Z");
      expect((await env.inspect(childA.taskId)).dispatchWait).toMatchObject({
        reason: "pinned_worker_offline",
        rebindAllowed: false,
      });
      expect(
        (await env.rawApi(`tasks/${childA.taskId}/rebind`, {
          idempotencyKey: "rebind-after-cutoff",
          expectedInputVersion: 3,
          expectedPriorAttemptId: a2.packet.attemptId,
          mode: "release_worker_pin",
          reason: "Too late",
        })).status,
      ).toBe(409);

      // Rewind clock before cutoff -> rebind child to Worker B and complete parent plan!
      clock = new Date("2026-10-01T00:30:00Z");
      const rebindChild = await env.rawApi(`tasks/${childA.taskId}/rebind`, {
        idempotencyKey: "rebind-child-a-to-b",
        expectedInputVersion: 3,
        expectedPriorAttemptId: a2.packet.attemptId,
        mode: "release_worker_pin",
        reason: "Worker A offline permanently",
      });
      expect(rebindChild.status).toBe(201);
      await waitUntil(() => b!.assignments().some((m) => m.packet.taskId === childA.taskId));
      const bChildA = b.assignments().find((m) => m.packet.taskId === childA.taskId)!;
      expect(bChildA.packet.priorAttempt).toBeUndefined();
      expect(bChildA.packet.inputVersion).toBe(3);
      await b.accept(bChildA);
      await b.complete(bChildA, "pass-child-a-on-b");

      expect((await env.inspect(parentId)).task.status).toBe("COMPLETED");
    } finally {
      await a?.close();
      await b?.close();
      await env.close();
      tmp.cleanup();
    }
  });

  it("8. rejects planning nodes that declare reworkPolicy during child plan admission", async () => {
    const tmp = createTempDbPath("axon-rework-planning-reject-");
    const env = await startHarness(tmp.dbPath, {
      childPlan: [
        {
          key: "plan-node",
          title: "Planning node",
          goal: "Sub-plan",
          phase: "plan",
          kind: "planning",
          authScope: baseScope,
          deliverableSpec: {},
          reworkPolicy: { affinity: "same_worker" },
          children: [
            {
              key: "leaf",
              title: "Leaf",
              goal: "Do leaf",
              phase: "implement",
              authScope: baseScope,
              deliverableSpec: {},
            },
          ],
        },
      ],
    });
    try {
      const parentId = await env.admit("planned");
      const out = await env.inspect(parentId);
      expect(out.decisions).toContainEqual(
        expect.objectContaining({
          proposedAction: "dispatch_children",
          status: "rejected",
          reason: "invalid_child_plan",
        }),
      );
    } finally {
      await env.close();
      tmp.cleanup();
    }
  });
});
