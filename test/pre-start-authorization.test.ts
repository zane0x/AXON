import crypto from "node:crypto";
import http from "node:http";
import { describe, expect, it, vi } from "vitest";
import { WebSocketServer } from "ws";
import { HttpWsServer, PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import {
  authScopeSha256,
  type AttemptAssignMessage,
  type WorkerAttemptAuthorizationResponse,
  type WorkerSyncResponse,
} from "../src/protocol/index.js";
import {
  definePlugin,
  type ChildTaskSpec,
  type DecisionPolicyContext,
  type DecisionProposal,
  type TaskApprovalGate,
  type WorkPluginAttemptAuthorizationContext,
  type WorkPluginAttemptAuthorizationResult,
} from "../src/sdk/index.js";
import { WorkerClient, type WorkerAttemptAuthorizationCheckResult } from "../src/worker-sdk/index.js";
import { createTempDbPath, waitUntil } from "./helpers.js";

const BASE_SCOPE = {
  mode: "read_only",
  allowedResources: ["repo:synthetic"],
  allowedActions: ["read"],
  forbiddenActions: ["write"],
};

const BASE_CAPS = {
  runtime: "test",
  resources: ["repo:synthetic"],
  supportsAppendInput: true,
  supportsQuery: true,
  supportsCancel: true,
  supportsResume: false,
  inputAckGranularity: "received" as const,
  maxConcurrency: 3,
};

const envMsg = () => ({ messageId: crypto.randomUUID(), timestamp: new Date().toISOString() });

interface HarnessOpts {
  recheck?: (
    ctx: WorkPluginAttemptAuthorizationContext,
    signal: AbortSignal,
  ) => unknown | Promise<unknown>;
  advice?: () => readonly string[] | Promise<readonly string[]>;
  approvalGate?: TaskApprovalGate;
  verifyOrdinary?: boolean;
  review?: (ctx: DecisionPolicyContext) => DecisionProposal | Promise<DecisionProposal>;
  childPlan?: ChildTaskSpec[];
  allowedWorkers?: string[];
  now?: () => Date;
}

async function startHarness(dbPath: string, opts: HarnessOpts = {}) {
  const store = new SqliteStore(dbPath);
  const plugins = new PluginRegistry();
  await plugins.use(
    definePlugin({
      name: "pre-start-auth-test",
      register(ctx) {
        ctx.registerWorkPlugin({
          name: "test-work",
          matches: (event) => event.kind === "ordinary" || event.kind === "parent",
          deriveGroupKey: () => undefined,
          ...(opts.advice ? { getAttemptAdvice: opts.advice } : {}),
          ...(opts.recheck ? { recheckAttemptAuthorization: opts.recheck } : {}),
          createInitialPlan: (event) => ({
            title: event.kind === "parent" ? "Parent" : "Ordinary",
            goal: "Run synthetic operation",
            phase: "execute",
            authScope: BASE_SCOPE,
            requiredResources: ["repo:synthetic"],
            deliverableSpec: { outputFormat: "json" },
            approvalGate: event.kind === "ordinary" ? opts.approvalGate : undefined,
            context: { decisionRef: "dec-001", revision: "rev-1" },
          }),
          ...(opts.review
            ? {
                childReviewSources: ["reviewer"],
                onEvent: () => ({ action: "attach_evidence" as const }),
              }
            : {}),
          verifyResult: () => ({
            status: opts.verifyOrdinary === false ? "needs_review" : "verified",
            summary: "ok",
            reasons: [],
          }),
        });
        if (opts.childPlan || opts.review) {
          ctx.registerDecisionPolicy?.({
            name: "test-policy",
            decide(pCtx) {
              const base = { expectedInputVersion: pCtx.task.inputVersion, reason: "test" };
              if (pCtx.task.title === "Parent" && opts.childPlan && pCtx.allowedActions.includes("dispatch_children")) {
                return {
                  ...base,
                  action: "dispatch_children",
                  children: opts.childPlan,
                  childPlanLimits: { maxStarts: 2, maxConcurrent: 1 },
                  idempotencyKey: "plan-key",
                };
              }
              if (opts.review && pCtx.trigger.kind === "worker_result" && pCtx.task.title === "Ordinary") {
                return opts.review(pCtx);
              }
              if (opts.review && pCtx.trigger.kind === "external_event" && pCtx.task.parent) {
                return opts.review(pCtx);
              }
              return { ...base, action: "noop" };
            },
          });
        }
      },
    }),
  );
  const router = new RouterService({
    store,
    plugins,
    allowedWorkers: opts.allowedWorkers ?? ["w", "w2"],
    now: opts.now,
  });
  const server = new HttpWsServer({
    router,
    host: "127.0.0.1",
    port: 0,
    authToken: "test-token",
  });
  const addr = await server.start();
  const api = async (path: string, data?: object, token = "test-token") => {
    const r = await fetch(addr.url + "/api/v1/" + path, {
      headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
      ...(data === undefined ? {} : { method: "POST", body: JSON.stringify(data) }),
    });
    const text = await r.text();
    return {
      status: r.status,
      headers: r.headers,
      body: text ? JSON.parse(text) : undefined,
    };
  };
  const authPath = (
    workerId: string,
    taskId: string,
    attemptId: string,
    inputVersion: number | string,
    requestId = `req_${crypto.randomUUID().replace(/-/g, "").slice(0, 16)}`,
  ) =>
    `workers/${encodeURIComponent(workerId)}/tasks/${encodeURIComponent(taskId)}/attempts/${encodeURIComponent(attemptId)}/authorization?inputVersion=${inputVersion}&requestId=${encodeURIComponent(requestId)}`;
  return {
    router,
    store,
    url: addr.url,
    wsUrl: addr.wsUrl,
    api,
    authPath,
    admit: async (eventId: string, kind: "ordinary" | "parent" = "ordinary") =>
      (await api("events", { eventId, source: "test", kind })).body.taskId as string,
    inspect: async (id: string) => (await api("tasks/" + id)).body,
    sync: async (worker = "w") =>
      ((await api(`workers/${worker}/sync`, { capabilities: BASE_CAPS })).body as WorkerSyncResponse)
        .pendingMessages.filter((m): m is AttemptAssignMessage => m.type === "attempt.assign"),
    close: async () => {
      await server.stop();
      store.close();
    },
  };
}

describe("pre-start host authorization recheck (#152)", () => {
  it("allows an unchanged assignment, never caches allow, and blocks all deny reasons before startAttempt", async () => {
    const tmp = createTempDbPath("axon-preauth-allow-deny-");
    let currentDecision: WorkPluginAttemptAuthorizationResult = { decision: "allow" };
    let recheckCalls = 0;
    const seenContexts: WorkPluginAttemptAuthorizationContext[] = [];
    const env = await startHarness(tmp.dbPath, {
      advice: () => ["advisory-note-not-auth"],
      recheck: (ctx) => {
        recheckCalls++;
        seenContexts.push(ctx);
        // Attempt in-place mutation to verify isolation from persisted task context
        (ctx.context as Record<string, unknown>).tampered = true;
        return currentDecision;
      },
    });
    const callbackResults: Array<WorkerAttemptAuthorizationCheckResult | undefined> = [];
    let externalStarts = 0;
    const worker = new WorkerClient({
      routerUrl: env.url,
      authToken: "test-token",
      workerId: "w",
      autoReconnect: false,
      requirePreStartAuthorization: true,
      adapter: {
        capabilities: BASE_CAPS,
        async startAttempt(_packet, callbacks) {
          externalStarts++;
          callbackResults.push(await callbacks.recheckAttemptAuthorization?.());
          return { accepted: true, executionHandle: "ext-job-1" };
        },
      },
    });

    try {
      const taskId = await env.admit("preauth-1");
      await worker.connect();
      await waitUntil(() => externalStarts === 1 && callbackResults.length === 1);
      expect(callbackResults[0]).toMatchObject({ allowed: true, status: "allowed" });
      expect(recheckCalls).toBe(2); // 1 from requirePreStartAuthorization + 1 from adapter callback (no cache)
      const attempt = (await env.inspect(taskId)).attempts[0];
      expect(seenContexts[0]).toMatchObject({
        workerId: "w",
        taskId,
        attemptId: attempt.attemptId,
        inputVersion: 1,
        dispatchedInputVersion: 1,
        phase: "execute",
        authScope: BASE_SCOPE,
        deliverableSpec: { outputFormat: "json" },
        context: { decisionRef: "dec-001", revision: "rev-1" },
      });
      expect(JSON.parse((await env.inspect(taskId)).task.contextJson)).not.toHaveProperty("tampered");
      expect((await env.inspect(taskId)).attempts).toHaveLength(1);

      // Once RUNNING / handle bound, pre-start check returns 409
      await waitUntil(async () => (await env.inspect(taskId)).attempts[0]?.status === "RUNNING");
      const afterStart = await env.api(env.authPath("w", taskId, attempt.attemptId, 1));
      expect(afterStart.status).toBe(409);
      expect(afterStart.headers.get("cache-control")).toBe("no-store");
    } finally {
      await worker.stop();
      await env.close();
      tmp.cleanup();
    }

    // Separate runs verifying repeated allow -> withdraw -> deny (no caching) and all deny reasons
    const denyReasons = ["withdrawn", "expired", "revision_drift", "scope_mismatch", "unauthorized"] as const;
    for (const reason of denyReasons) {
      const dTmp = createTempDbPath(`axon-preauth-deny-${reason}-`);
      let mode: "allow" | "deny" = "allow";
      let calls = 0;
      const dEnv = await startHarness(dTmp.dbPath, {
        advice: () => ["advice-still-available"],
        recheck: () => {
          calls++;
          return mode === "allow" ? { decision: "allow" } : { decision: "deny", reason };
        },
      });
      let adapterStarts = 0;
      const dWorker = new WorkerClient({
        routerUrl: dEnv.url,
        authToken: "test-token",
        workerId: "w",
        autoReconnect: false,
        requirePreStartAuthorization: true,
        adapter: {
          capabilities: BASE_CAPS,
          async startAttempt() {
            adapterStarts++;
            return { accepted: true, executionHandle: "should-never-start" };
          },
        },
      });
      try {
        const taskId = await dEnv.admit(`deny-${reason}`);
        await dEnv.sync("w");
        const [assign] = await dEnv.sync("w");
        // First check allowed, then host withdraws decision -> second check denied (no cache)
        const first = await dEnv.api(dEnv.authPath("w", taskId, assign.packet.attemptId, 1));
        expect(first.status).toBe(200);
        expect(first.headers.get("cache-control")).toBe("no-store");
        expect(first.body).toMatchObject({
          workerId: "w",
          taskId,
          attemptId: assign.packet.attemptId,
          inputVersion: 1,
          dispatchedInputVersion: 1,
          phase: "execute",
          authScopeSha256: authScopeSha256(BASE_SCOPE),
          status: "allowed",
        });
        expect(first.body.reason).toBeUndefined();

        mode = "deny";
        const second = await dEnv.api(dEnv.authPath("w", taskId, assign.packet.attemptId, 1));
        expect(second.status).toBe(200);
        expect(second.body).toMatchObject({ status: "denied", reason });
        expect(calls).toBe(2);

        // Fresh task delivered directly to WorkerClient with requirePreStartAuthorization must reject before startAttempt (no advice fallback)
        const taskId2 = await dEnv.admit(`deny-worker-${reason}`);
        await dWorker.connect();
        await waitUntil(async () => calls >= 3 && (await dEnv.inspect(taskId2)).attempts[0]?.status !== "DISPATCHING");
        expect(adapterStarts).toBe(0);
        const taskState = await dEnv.inspect(taskId2);
        expect(taskState.attempts).toHaveLength(1);
        expect(taskState.attempts[0].executionHandle).toBeNull();
      } finally {
        await dWorker.stop();
        await dEnv.close();
        dTmp.cleanup();
      }
    }
  });

  it("enforces Router auth, binding, query validation, exposure, revocation, gate, cancellation, and supersession", async () => {
    const tmp = createTempDbPath("axon-preauth-invariants-");
    let hookCalls = 0;
    const env = await startHarness(tmp.dbPath, {
      allowedWorkers: ["w"],
      recheck: () => {
        hookCalls++;
        return { decision: "allow" };
      },
    });
    try {
      const taskId = await env.admit("inv-1");
      // Unexposed (never sent to worker yet) -> 409
      await env.sync("w");
      const queued = (await env.inspect(taskId)).attempts[0];
      expect((await env.api(env.authPath("w", taskId, queued.attemptId, 1))).status).toBe(409);
      expect(hookCalls).toBe(0);

      // Expose assignment to worker
      const [assign] = await env.sync("w");
      const path = env.authPath("w", taskId, assign.packet.attemptId, 1);

      // Missing/bad bearer -> 401
      expect((await fetch(env.url + "/api/v1/" + path)).status).toBe(401);
      // Disallowed worker -> 403
      expect((await env.api(env.authPath("w2", taskId, assign.packet.attemptId, 1))).status).toBe(403);
      // Wrong taskId -> 404
      expect((await env.api(env.authPath("w", "other-task", assign.packet.attemptId, 1))).status).toBe(404);
      // Bad query params -> 400
      expect((await env.api(path + "&extra=1")).status).toBe(400);
      expect((await env.api(env.authPath("w", taskId, assign.packet.attemptId, 0))).status).toBe(400);
      expect((await env.api(env.authPath("w", taskId, assign.packet.attemptId, 1) + "&inputVersion=1")).status).toBe(400);
      expect((await env.api(`workers/w/tasks/${taskId}/attempts/${assign.packet.attemptId}/authorization?inputVersion=1`)).status).toBe(400);
      expect((await env.api(env.authPath("w", taskId, assign.packet.attemptId, 1, "bad!"))).status).toBe(400);
      expect((await env.api(env.authPath("w", taskId, assign.packet.attemptId, 1, "req_12345678") + "&requestId=req_87654321")).status).toBe(400);
      // Wrong inputVersion -> 409
      expect((await env.api(env.authPath("w", taskId, assign.packet.attemptId, 2))).status).toBe(409);
      // Valid check succeeds
      expect((await env.api(path)).status).toBe(200);
      expect(hookCalls).toBe(1);

      // Revoke dispatch_phase -> 409
      expect((await env.api(`tasks/${taskId}/revoke`, { actions: ["dispatch_phase"], reason: "stop" })).status).toBe(200);
      expect((await env.api(path)).status).toBe(409);
      expect(hookCalls).toBe(1);

      // Separate task: unapproved dispatch_phase gate -> 409
      const gTmp = createTempDbPath("axon-preauth-gate-");
      const gEnv = await startHarness(gTmp.dbPath, {
        approvalGate: { key: "go", prompt: "Approve dispatch", requiredForActions: ["dispatch_phase"] },
        recheck: () => ({ decision: "allow" }),
      });
      try {
        const gTaskId = await gEnv.admit("gate-1");
        expect((await gEnv.api(`tasks/${gTaskId}/approve`, { approvalKey: "go" })).status).toBe(200);
        await gEnv.sync("w");
        const [gAssign] = await gEnv.sync("w");
        const gPath = gEnv.authPath("w", gTaskId, gAssign.packet.attemptId, 1);
        expect((await gEnv.api(gPath)).status).toBe(200);
        // Revoke dispatch_phase after approval -> 409
        expect((await gEnv.api(`tasks/${gTaskId}/revoke`, { actions: ["dispatch_phase"], reason: "withdrawn gate" })).status).toBe(200);
        expect((await gEnv.api(gPath)).status).toBe(409);
        // Verify an unapproved dispatch_phase gate also blocks (409) even if a DISPATCHING attempt exists
        const gTaskId2 = await gEnv.admit("gate-2");
        await gEnv.sync("w");
        const g2Assign = (await gEnv.sync("w")).find((m) => m.packet.taskId === gTaskId2);
        const g2AttId = g2Assign?.packet.attemptId ?? (await gEnv.inspect(gTaskId2)).attempts[0].attemptId;
        expect((await gEnv.api(gEnv.authPath("w", gTaskId2, g2AttId, 1))).status).toBe(409);
      } finally {
        await gEnv.close();
        gTmp.cleanup();
      }

      // Cancel task -> 409
      const cancelTaskId = await env.admit("cancel-1");
      const cAssign = (await env.sync("w")).find((m) => m.packet.taskId === cancelTaskId)
        ?? (await env.sync("w")).find((m) => m.packet.taskId === cancelTaskId)!;
      expect(cAssign).toBeDefined();
      const cPath = env.authPath("w", cancelTaskId, cAssign.packet.attemptId, 1);
      expect((await env.api(cPath)).status).toBe(200);
      expect((await env.api(`tasks/${cancelTaskId}/cancel`, { reason: "cancelled" })).status).toBe(200);
      expect((await env.api(cPath)).status).toBe(409);

      // Superseded inputVersion -> 409
      const supTaskId = await env.admit("sup-1");
      const sAssign = (await env.sync("w")).find((m) => m.packet.taskId === supTaskId)
        ?? (await env.sync("w")).find((m) => m.packet.taskId === supTaskId)!;
      expect(sAssign).toBeDefined();
      const sPath = env.authPath("w", supTaskId, sAssign.packet.attemptId, 1);
      expect((await env.api(sPath)).status).toBe(200);
      expect((await env.api(`tasks/${supTaskId}/input`, { content: "new requirements", substantive: true })).status).toBe(200);
      expect((await env.api(sPath)).status).toBe(409);
    } finally {
      await env.close();
      tmp.cleanup();
    }
  });

  it("fails closed on unavailable, error, malformed output, timeout, and in-flight state drift without advice fallback", async () => {
    const tmp = createTempDbPath("axon-preauth-failclosed-");
    let mode: "unavailable" | "throw" | "bool" | "string" | "extra" | "freetext" | "null" | "timeout" | "cancel" | "revoke" = "unavailable";
    let aborted = false;
    let release: (() => void) | undefined;
    const env = await startHarness(tmp.dbPath, {
      advice: () => ["advice-must-not-be-used"],
      async recheck(_ctx, signal) {
        if (mode === "unavailable") return { decision: "unavailable" };
        if (mode === "throw") throw new Error("secret-host-policy-error");
        if (mode === "bool") return true;
        if (mode === "string") return "allow";
        if (mode === "extra") return { decision: "allow", extra: 1 };
        if (mode === "freetext") return { decision: "deny", reason: "free-text-reason" };
        if (mode === "null") return null;
        if (mode === "timeout") {
          await new Promise<void>((resolve) => {
            signal.addEventListener("abort", () => {
              aborted = true;
              resolve();
            }, { once: true });
          });
          return { decision: "allow" };
        }
        await new Promise<void>((resolve) => {
          release = resolve;
        });
        return { decision: "allow" };
      },
    });
    try {
      const taskId = await env.admit("fc-1");
      await env.sync("w");
      const [assign] = await env.sync("w");
      const path = env.authPath("w", taskId, assign.packet.attemptId, 1);

      for (const m of ["unavailable", "throw", "bool", "string", "extra", "freetext", "null"] as const) {
        mode = m;
        const r = await env.api(path);
        expect(r.status).toBe(200);
        expect(r.body.status).toBe("unavailable");
        expect(r.body.reason).toBeUndefined();
        expect(JSON.stringify(r.body)).not.toContain("secret-host-policy-error");
      }

      mode = "timeout";
      const timed = await env.api(path);
      expect(timed.status).toBe(200);
      expect(timed.body.status).toBe("unavailable");
      expect(aborted).toBe(true);

      // In-flight revocation -> 409
      mode = "revoke";
      const revPending = env.api(path);
      await waitUntil(() => !!release);
      expect((await env.api(`tasks/${taskId}/revoke`, { actions: ["dispatch_phase"], reason: "midflight" })).status).toBe(200);
      release!();
      release = undefined;
      expect((await revPending).status).toBe(409);

      // In-flight cancellation on a second task -> 409
      const taskId2 = await env.admit("fc-2");
      const assign2 = (await env.sync("w")).find((m) => m.packet.taskId === taskId2)
        ?? (await env.sync("w")).find((m) => m.packet.taskId === taskId2)!;
      expect(assign2).toBeDefined();
      mode = "cancel";
      const canPending = env.api(env.authPath("w", taskId2, assign2.packet.attemptId, 1));
      await waitUntil(() => !!release);
      expect((await env.api(`tasks/${taskId2}/cancel`, { reason: "midflight cancel" })).status).toBe(200);
      release!();
      release = undefined;
      expect((await canPending).status).toBe(409);

      // Worker with requirePreStartAuthorization stops before startAttempt when plugin throws/unavailable
      const taskId3 = await env.admit("fc-3");
      mode = "throw";
      let started = 0;
      const worker = new WorkerClient({
        routerUrl: env.url,
        authToken: "test-token",
        workerId: "w",
        autoReconnect: false,
        requirePreStartAuthorization: true,
        adapter: {
          capabilities: BASE_CAPS,
          async startAttempt() {
            started++;
            return { accepted: true, executionHandle: "bad" };
          },
        },
      });
      try {
        await worker.connect();
        await waitUntil(async () => (await env.inspect(taskId3)).attempts.length === 1);
        await new Promise((r) => setTimeout(r, 150));
        expect(started).toBe(0);
      } finally {
        await worker.stop();
      }
    } finally {
      release?.();
      await env.close();
      tmp.cleanup();
    }
  });

  it("supports rework attempts (ordinary and child), blocks revoked rework, and is read-only", async () => {
    const tmp = createTempDbPath("axon-preauth-rework-");
    let allow = true;
    const seen: WorkPluginAttemptAuthorizationContext[] = [];
    const env = await startHarness(tmp.dbPath, {
      verifyOrdinary: false,
      review: (ctx) => {
        if (ctx.task.inputVersion === 1) {
          return { action: "rework", expectedInputVersion: 1, reason: "revise", reworkInstructions: "Fix issue" };
        }
        return { action: "noop", expectedInputVersion: 2, reason: "done" };
      },
      childPlan: [
        {
          key: "a",
          title: "Child A",
          goal: "Do child work",
          phase: "delivery",
          authScope: BASE_SCOPE,
          deliverableSpec: {},
        },
      ],
      recheck: (ctx) => {
        seen.push(ctx);
        return allow ? { decision: "allow" } : { decision: "deny", reason: "withdrawn" };
      },
    });
    try {
      // Ordinary rework
      const ordId = await env.admit("rew-ord");
      await env.sync("w");
      const [att1] = await env.sync("w");
      expect((await env.api(env.authPath("w", ordId, att1.packet.attemptId, 1))).body.status).toBe("allowed");
      await env.api("workers/w/messages", { ...envMsg(), type: "attempt.accept", taskId: ordId, attemptId: att1.packet.attemptId, inReplyTo: att1.messageId, accepted: true });
      await env.api("workers/w/messages", { ...envMsg(), type: "attempt.result", taskId: ordId, attemptId: att1.packet.attemptId, inputVersion: 1, conclusion: "v1", evidence: [], artifacts: [], unresolved: [] });
      // Old v1 cannot pass
      expect((await env.api(env.authPath("w", ordId, att1.packet.attemptId, 1))).status).toBe(409);
      // Ordinary rework keeps inputVersion === 1 with a new attemptId (child rework advances inputVersion to 2)
      const isOrdRework = (m: AttemptAssignMessage) =>
        m.packet.taskId === ordId && m.packet.attemptId !== att1.packet.attemptId;
      const att2 = (await env.sync("w")).find(isOrdRework) ?? (await env.sync("w")).find(isOrdRework)!;
      expect(att2).toBeDefined();
      expect(att2.packet.inputVersion).toBe(1);
      const r2 = await env.api(env.authPath("w", ordId, att2.packet.attemptId, 1));
      expect(r2.status).toBe(200);
      expect(r2.body).toMatchObject({ status: "allowed", inputVersion: 1, dispatchedInputVersion: 1 });
      // Revoking rework blocks pre-start check on ordinary rework attempt
      expect((await env.api(`tasks/${ordId}/revoke`, { actions: ["rework"], reason: "stop rework" })).status).toBe(200);
      expect((await env.api(env.authPath("w", ordId, att2.packet.attemptId, 1))).status).toBe(409);

      // Child rework + startsUsed unchanged
      const parentId = await env.admit("rew-parent", "parent");
      const [childA] = (await env.inspect(parentId)).childPlans[0].children;
      const c1 = (await env.sync("w")).find((m) => m.packet.taskId === childA.taskId)
        ?? (await env.sync("w")).find((m) => m.packet.taskId === childA.taskId)!;
      expect(c1).toBeDefined();
      const c1Path = env.authPath("w", childA.taskId, c1.packet.attemptId, 1);
      expect((await env.api(c1Path)).body.status).toBe("allowed");
      expect((await env.api(c1Path)).body.status).toBe("allowed");
      expect((await env.inspect(parentId)).childPlans[0].startsUsed).toBe(1);
      expect((await env.inspect(childA.taskId)).attempts).toHaveLength(1);
      expect(seen.find((c) => c.taskId === childA.taskId)?.parent).toMatchObject({
        taskId: parentId,
        inputVersion: 1,
        childKey: "a",
      });
      await env.api("workers/w/messages", { ...envMsg(), type: "attempt.accept", taskId: childA.taskId, attemptId: c1.packet.attemptId, inReplyTo: c1.messageId, accepted: true });
      await env.api("workers/w/messages", { ...envMsg(), type: "attempt.result", taskId: childA.taskId, attemptId: c1.packet.attemptId, inputVersion: 1, conclusion: "c1", evidence: [], artifacts: [], unresolved: [] });
      const reviewEvent = {
        eventId: "child-rew-ev",
        source: "reviewer",
        kind: "axon.child_review",
        subscriptionKey: childA.taskId,
        payload: (await env.inspect(childA.taskId)).parent.reviewSnapshot,
      };
      expect((await env.api("events", reviewEvent)).body.routingStatus).toBe("ROUTED");
      const c2 = (await env.sync("w")).find((m) => m.packet.taskId === childA.taskId && m.packet.inputVersion === 2)
        ?? (await env.sync("w")).find((m) => m.packet.taskId === childA.taskId && m.packet.inputVersion === 2)!;
      expect(c2).toBeDefined();
      allow = false;
      const c2Deny = await env.api(env.authPath("w", childA.taskId, c2.packet.attemptId, 2));
      expect(c2Deny.status).toBe(200);
      expect(c2Deny.body).toMatchObject({ status: "denied", reason: "withdrawn", inputVersion: 2 });
      expect((await env.inspect(parentId)).childPlans[0].startsUsed).toBe(2);
    } finally {
      await env.close();
      tmp.cleanup();
    }
  });

  it("rejects exposed DISPATCHING attempts after Router restart (NEEDS_RECONCILE) and keeps unconfigured integrations compatible", async () => {
    const tmp = createTempDbPath("axon-preauth-restart-");
    let env = await startHarness(tmp.dbPath, {
      recheck: () => ({ decision: "allow" }),
    });
    try {
      const taskId = await env.admit("rst-1");
      await env.sync("w");
      const [assign] = await env.sync("w");
      const path = env.authPath("w", taskId, assign.packet.attemptId, 1);
      expect((await env.api(path)).body.status).toBe("allowed");

      await env.close();
      env = await startHarness(tmp.dbPath, { recheck: () => ({ decision: "allow" }) });
      // After restart, attempt moved to NEEDS_RECONCILE -> 409
      expect((await env.inspect(taskId)).attempts[0].status).toBe("NEEDS_RECONCILE");
      expect((await env.api(path)).status).toBe(409);
    } finally {
      await env.close();
      tmp.cleanup();
    }

    // Unconfigured plugin + default WorkerClient stays compatible (no /authorization needed, direct GET returns not_configured)
    const uTmp = createTempDbPath("axon-preauth-unconfigured-");
    const uEnv = await startHarness(uTmp.dbPath, {});
    let started = 0;
    const worker = new WorkerClient({
      routerUrl: uEnv.url,
      authToken: "test-token",
      workerId: "w",
      autoReconnect: false,
      adapter: {
        capabilities: BASE_CAPS,
        async startAttempt(_p, callbacks) {
          started++;
          const check = await callbacks.recheckAttemptAuthorization?.();
          expect(check).toMatchObject({ allowed: false, status: "not_configured" });
          return { accepted: true, executionHandle: "unconf-job-1" };
        },
      },
    });
    try {
      const taskId = await uEnv.admit("unconf-1");
      await worker.connect();
      await waitUntil(() => started === 1);
      await waitUntil(async () => (await uEnv.inspect(taskId)).attempts[0]?.status === "RUNNING");
    } finally {
      await worker.stop();
      await uEnv.close();
      uTmp.cleanup();
    }
  });

  it("binds original exposed assignment context (not mutable live task.contextJson) and rejects mid-flight context drift", async () => {
    const tmp = createTempDbPath("axon-preauth-orig-ctx-");
    const decisions = new Map<string, boolean>([
      ["dec-001", true],
      ["dec-002", true],
    ]);
    const seenDecisionRefs: unknown[] = [];
    let release: (() => void) | undefined;
    let hold = false;
    const env = await startHarness(tmp.dbPath, {
      async recheck(ctx) {
        const ref = ctx.context.decisionRef;
        seenDecisionRefs.push(ref);
        if (hold) {
          await new Promise<void>((resolve) => {
            release = resolve;
          });
        }
        return typeof ref === "string" && decisions.get(ref) === true
          ? { decision: "allow" }
          : { decision: "deny", reason: "withdrawn" };
      },
    });
    try {
      const taskId = await env.admit("orig-ctx-1");
      const assign = (await env.sync("w")).find((m) => m.packet.taskId === taskId)
        ?? (await env.sync("w")).find((m) => m.packet.taskId === taskId)!;
      expect(assign).toBeDefined();
      const path = env.authPath("w", taskId, assign.packet.attemptId, 1);

      // Initially dec-001 allowed
      const r1 = await env.api(path);
      expect(r1.status).toBe(200);
      expect(r1.body.status).toBe("allowed");
      expect(seenDecisionRefs[0]).toBe("dec-001");

      // Withdraw dec-001 and mutate live task.contextJson (non-substantive, same inputVersion=1) to point to valid dec-002
      decisions.set("dec-001", false);
      const taskRow = env.store.getTask(taskId)!;
      env.store.updateTask(taskId, {
        contextJson: JSON.stringify({ decisionRef: "dec-002", revision: "rev-2" }),
        updatedAt: new Date().toISOString(),
      });
      const r2 = await env.api(env.authPath("w", taskId, assign.packet.attemptId, 1));
      expect(r2.status).toBe(200);
      expect(r2.body).toMatchObject({ status: "denied", reason: "withdrawn" });
      expect(seenDecisionRefs[1]).toBe("dec-001");

      // Restore dec-001 and verify mid-flight non-substantive task.contextJson drift returns 409
      decisions.set("dec-001", true);
      env.store.updateTask(taskId, {
        contextJson: taskRow.contextJson,
        updatedAt: new Date().toISOString(),
      });
      hold = true;
      const pending = env.api(env.authPath("w", taskId, assign.packet.attemptId, 1));
      await waitUntil(() => !!release);
      env.store.updateTask(taskId, {
        contextJson: JSON.stringify({ decisionRef: "dec-001", revision: "rev-1", extraEvidence: "note" }),
        updatedAt: new Date().toISOString(),
      });
      release!();
      release = undefined;
      expect((await pending).status).toBe(409);
    } finally {
      release?.();
      await env.close();
      tmp.cleanup();
    }
  });

  it("enforces monotonic 1.5s deadline even if callback completes right after timer stall", async () => {
    const tmp = createTempDbPath("axon-preauth-monotonic-");
    const env = await startHarness(tmp.dbPath, {
      recheck: () => {
        const end = performance.now() + 1_550;
        while (performance.now() < end) {
          // Simulate event-loop stall so setTimeout cannot fire before synchronous completion
        }
        return { decision: "allow" };
      },
    });
    try {
      const taskId = await env.admit("mono-1");
      const assign = (await env.sync("w")).find((m) => m.packet.taskId === taskId)
        ?? (await env.sync("w")).find((m) => m.packet.taskId === taskId)!;
      expect(assign).toBeDefined();
      const res = await env.api(env.authPath("w", taskId, assign.packet.attemptId, 1));
      expect(res.status).toBe(200);
      expect(res.body.status).toBe("unavailable");
      expect(res.body.reason).toBeUndefined();
    } finally {
      await env.close();
      tmp.cleanup();
    }
  });

  it("rejects mismatched/stale requestId, extra fields, aborted signal, retained callback after exit, and concurrent cancel on WorkerClient", async () => {
    let mode: "wrong_attempt" | "wrong_version" | "wrong_phase" | "wrong_scope" | "stale_request_id" | "extra_field" | "cancel_race" = "wrong_attempt";
    let sendCancel: (() => void) | undefined;
    let resolveAuth: (() => void) | undefined;
    let retainedRecheck: (() => Promise<WorkerAttemptAuthorizationCheckResult>) | undefined;
    let startReturned = false;
    const server = http.createServer((req, res) => {
      if (req.method === "GET" && req.url?.includes("/authorization")) {
        const reqUrl = new URL(req.url, "http://127.0.0.1");
        const echoedRequestId = mode === "stale_request_id"
          ? "preauth_stale00000000000000000000"
          : (reqUrl.searchParams.get("requestId") ?? "missing");
        const makeBody = (): Record<string, unknown> => ({
          workerId: "w",
          taskId: "t1",
          attemptId: mode === "wrong_attempt" ? "a-other" : "a1",
          inputVersion: mode === "wrong_version" ? 2 : 1,
          dispatchedInputVersion: 1,
          phase: mode === "wrong_phase" ? "other" : "execute",
          authScopeSha256: mode === "wrong_scope" ? "0".repeat(64) : authScopeSha256(BASE_SCOPE),
          requestId: echoedRequestId,
          status: "allowed",
          checkedAt: new Date().toISOString(),
          ...(mode === "extra_field" ? { unexpected: true } : {}),
        });
        if (mode === "cancel_race") {
          sendCancel?.();
          setTimeout(() => {
            res.writeHead(200, { "content-type": "application/json", "cache-control": "no-store" });
            res.end(JSON.stringify(makeBody()));
            resolveAuth?.();
          }, 50);
          return;
        }
        res.writeHead(200, { "content-type": "application/json", "cache-control": "no-store" });
        res.end(JSON.stringify(makeBody()));
        return;
      }
      res.writeHead(404).end();
    });
    const wss = new WebSocketServer({ server });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const port = (server.address() as { port: number }).port;
    const results: Array<{ mode: string; check: WorkerAttemptAuthorizationCheckResult | undefined }> = [];
    const client = new WorkerClient({
      routerUrl: `http://127.0.0.1:${port}`,
      authToken: "mock-token",
      workerId: "w",
      autoReconnect: false,
      adapter: {
        capabilities: BASE_CAPS,
        async startAttempt(_packet, callbacks) {
          retainedRecheck = () => callbacks.recheckAttemptAuthorization!();
          for (const m of ["wrong_attempt", "wrong_version", "wrong_phase", "wrong_scope", "stale_request_id", "extra_field"] as const) {
            mode = m;
            results.push({ mode: m, check: await callbacks.recheckAttemptAuthorization?.() });
          }
          const abortedCtrl = new AbortController();
          abortedCtrl.abort();
          results.push({ mode: "aborted_signal", check: await callbacks.recheckAttemptAuthorization?.({ signal: abortedCtrl.signal }) });
          mode = "cancel_race";
          const done = new Promise<void>((r) => {
            resolveAuth = r;
          });
          results.push({ mode: "cancel_race", check: await callbacks.recheckAttemptAuthorization?.() });
          await done;
          startReturned = true;
          return { accepted: false, preExecutionRejected: true, reason: "mock done" };
        },
        async cancelAttempt() {
          return { status: "cancel_confirmed" };
        },
      },
    });
    wss.on("connection", (ws) => {
      ws.on("message", (raw) => {
        const msg = JSON.parse(raw.toString()) as { type: string; messageId?: string };
        if (msg.type === "worker.register") {
          ws.send(JSON.stringify({
            messageId: "reg-ack-1",
            timestamp: new Date().toISOString(),
            type: "worker.registered",
            workerId: "w",
            serverInstanceId: "srv-1",
            heartbeatIntervalMs: 30_000,
            reconcileAttemptIds: [],
          }));
          sendCancel = () => {
            ws.send(JSON.stringify({
              messageId: "can-1",
              timestamp: new Date().toISOString(),
              type: "attempt.cancel",
              taskId: "t1",
              attemptId: "a1",
              reason: "cancelled mid-check",
            }));
          };
          ws.send(JSON.stringify({
            messageId: "asg-1",
            timestamp: new Date().toISOString(),
            type: "attempt.assign",
            packet: {
              taskId: "t1",
              attemptId: "a1",
              inputVersion: 1,
              phase: "execute",
              goal: "synthetic",
              context: {},
              authScope: BASE_SCOPE,
              deliverableSpec: {},
            },
          }));
        }
      });
    });

    try {
      await client.connect();
      await waitUntil(() => startReturned && results.length === 8);
      for (const m of ["wrong_attempt", "wrong_version", "wrong_phase", "wrong_scope", "stale_request_id", "extra_field"]) {
        expect(results.find((r) => r.mode === m)?.check).toMatchObject({
          allowed: false,
          status: "rejected_response",
        });
      }
      expect(results.find((r) => r.mode === "aborted_signal")?.check).toMatchObject({
        allowed: false,
        status: "unavailable",
      });
      expect(results.find((r) => r.mode === "cancel_race")?.check).toMatchObject({
        allowed: false,
        status: "conflict",
      });
      // Retained callback invoked after startAttempt returned/rejected fails closed as conflict
      expect(await retainedRecheck!()).toMatchObject({
        allowed: false,
        status: "conflict",
      });
    } finally {
      await client.stop();
      wss.close();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  it("rejects a pending recheck whose 200 allowed reply arrives after startAttempt returned/rejected", async () => {
    let releaseLate: (() => void) | undefined;
    let requestSeen = false;
    let startExited = false;
    let pendingCheck: Promise<WorkerAttemptAuthorizationCheckResult> | undefined;
    const server = http.createServer((req, res) => {
      if (req.method === "GET" && req.url?.includes("/authorization")) {
        const reqUrl = new URL(req.url, "http://127.0.0.1");
        const requestId = reqUrl.searchParams.get("requestId") ?? "missing";
        const body = JSON.stringify({
          workerId: "w",
          taskId: "t2",
          attemptId: "a2",
          inputVersion: 1,
          dispatchedInputVersion: 1,
          phase: "execute",
          authScopeSha256: authScopeSha256(BASE_SCOPE),
          requestId,
          status: "allowed",
          checkedAt: new Date().toISOString(),
        });
        releaseLate = () => {
          if (res.headersSent || res.writableEnded) return;
          res.writeHead(200, { "content-type": "application/json", "cache-control": "no-store" });
          res.end(body);
        };
        requestSeen = true;
        return;
      }
      res.writeHead(404).end();
    });
    const wss = new WebSocketServer({ server });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const port = (server.address() as { port: number }).port;
    const client = new WorkerClient({
      routerUrl: `http://127.0.0.1:${port}`,
      authToken: "mock-token",
      workerId: "w",
      autoReconnect: false,
      adapter: {
        capabilities: BASE_CAPS,
        async startAttempt(_packet, callbacks) {
          pendingCheck = callbacks.recheckAttemptAuthorization!();
          await waitUntil(() => requestSeen);
          startExited = true;
          return { accepted: false, preExecutionRejected: true, reason: "aborted before reply" };
        },
      },
    });
    wss.on("connection", (ws) => {
      ws.on("message", (raw) => {
        const msg = JSON.parse(raw.toString()) as { type: string };
        if (msg.type === "worker.register") {
          ws.send(JSON.stringify({
            messageId: "reg-ack-2",
            timestamp: new Date().toISOString(),
            type: "worker.registered",
            workerId: "w",
            serverInstanceId: "srv-2",
            heartbeatIntervalMs: 30_000,
            reconcileAttemptIds: [],
          }));
          ws.send(JSON.stringify({
            messageId: "asg-2",
            timestamp: new Date().toISOString(),
            type: "attempt.assign",
            packet: {
              taskId: "t2",
              attemptId: "a2",
              inputVersion: 1,
              phase: "execute",
              goal: "synthetic",
              context: {},
              authScope: BASE_SCOPE,
              deliverableSpec: {},
            },
          }));
        }
      });
    });

    try {
      await client.connect();
      await waitUntil(() => startExited && requestSeen);
      // Let startAttempt's finally block deactivate invocation and remove active entry
      await new Promise((r) => setTimeout(r, 20));
      releaseLate?.();
      expect(await pendingCheck!).toMatchObject({
        allowed: false,
        status: "conflict",
      });
    } finally {
      releaseLate?.();
      await client.stop();
      wss.close();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  it.each(["started", "progress"] as const)(
    "invalidates local pre-start lifetime synchronously on %s signal without handle and fences pending allowed reply",
    async (signalKind) => {
      let releasePending: (() => void) | undefined;
      let requestSeen = false;
      let pendingResult: WorkerAttemptAuthorizationCheckResult | undefined;
      let subsequentResult: WorkerAttemptAuthorizationCheckResult | undefined;
      let done = false;
      const server = http.createServer((req, res) => {
        if (req.method === "GET" && req.url?.includes("/authorization")) {
          const reqUrl = new URL(req.url, "http://127.0.0.1");
          const requestId = reqUrl.searchParams.get("requestId") ?? "missing";
          const body = JSON.stringify({
            workerId: "w",
            taskId: `t-${signalKind}`,
            attemptId: `a-${signalKind}`,
            inputVersion: 1,
            dispatchedInputVersion: 1,
            phase: "execute",
            authScopeSha256: authScopeSha256(BASE_SCOPE),
            requestId,
            status: "allowed",
            checkedAt: new Date().toISOString(),
          });
          releasePending = () => {
            if (res.headersSent || res.writableEnded) return;
            res.writeHead(200, { "content-type": "application/json", "cache-control": "no-store" });
            res.end(body);
          };
          requestSeen = true;
          return;
        }
        res.writeHead(404).end();
      });
      const wss = new WebSocketServer({ server });
      await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
      const port = (server.address() as { port: number }).port;
      const client = new WorkerClient({
        routerUrl: `http://127.0.0.1:${port}`,
        authToken: "mock-token",
        workerId: "w",
        autoReconnect: false,
        adapter: {
          capabilities: BASE_CAPS,
          async startAttempt(_packet, callbacks) {
            const pending = callbacks.recheckAttemptAuthorization!();
            await waitUntil(() => requestSeen);
            // Signal start/progress WITHOUT an execution handle while HTTP 200 "allowed" is still in flight
            if (signalKind === "started") {
              await callbacks.reportStarted();
            } else {
              await callbacks.reportProgress({ summary: "fake progress without handle" });
            }
            subsequentResult = await callbacks.recheckAttemptAuthorization!();
            releasePending?.();
            pendingResult = await pending;
            done = true;
            return { accepted: false, preExecutionRejected: true, reason: "synthetic" };
          },
        },
      });
      wss.on("connection", (ws) => {
        ws.on("message", (raw) => {
          const msg = JSON.parse(raw.toString()) as { type: string };
          if (msg.type === "worker.register") {
            ws.send(JSON.stringify({
              messageId: `reg-${signalKind}`,
              timestamp: new Date().toISOString(),
              type: "worker.registered",
              workerId: "w",
              serverInstanceId: `srv-${signalKind}`,
              heartbeatIntervalMs: 30_000,
              reconcileAttemptIds: [],
            }));
            ws.send(JSON.stringify({
              messageId: `asg-${signalKind}`,
              timestamp: new Date().toISOString(),
              type: "attempt.assign",
              packet: {
                taskId: `t-${signalKind}`,
                attemptId: `a-${signalKind}`,
                inputVersion: 1,
                phase: "execute",
                goal: "synthetic",
                context: {},
                authScope: BASE_SCOPE,
                deliverableSpec: {},
              },
            }));
          }
        });
      });

      try {
        await client.connect();
        await waitUntil(() => done);
        expect(subsequentResult).toMatchObject({ allowed: false, status: "conflict" });
        expect(pendingResult).toMatchObject({ allowed: false, status: "conflict" });
      } finally {
        releasePending?.();
        await client.stop();
        wss.close();
        await new Promise<void>((resolve) => server.close(() => resolve()));
      }
    },
  );

  it("fails closed as unavailable on WorkerClient when monotonic elapsed time exceeds 2.5s after response parsing", async () => {
    const server = http.createServer((req, res) => {
      if (req.method === "GET" && req.url?.includes("/authorization")) {
        const reqUrl = new URL(req.url, "http://127.0.0.1");
        const requestId = reqUrl.searchParams.get("requestId") ?? "missing";
        res.writeHead(200, { "content-type": "application/json", "cache-control": "no-store" });
        res.end(JSON.stringify({
          workerId: "w",
          taskId: "t-mono-w",
          attemptId: "a-mono-w",
          inputVersion: 1,
          dispatchedInputVersion: 1,
          phase: "execute",
          authScopeSha256: authScopeSha256(BASE_SCOPE),
          requestId,
          status: "allowed",
          checkedAt: new Date().toISOString(),
        }));
        return;
      }
      res.writeHead(404).end();
    });
    const wss = new WebSocketServer({ server });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const port = (server.address() as { port: number }).port;
    const origNow = performance.now.bind(performance);
    let clockCalls = 0;
    const spy = vi.spyOn(performance, "now").mockImplementation(() => {
      clockCalls++;
      return clockCalls === 1 ? origNow() : origNow() + 2_600;
    });
    let outcome: WorkerAttemptAuthorizationCheckResult | undefined;
    const client = new WorkerClient({
      routerUrl: `http://127.0.0.1:${port}`,
      authToken: "mock-token",
      workerId: "w",
      autoReconnect: false,
      adapter: {
        capabilities: BASE_CAPS,
        async startAttempt(_packet, callbacks) {
          clockCalls = 0;
          outcome = await callbacks.recheckAttemptAuthorization!();
          return { accepted: false, preExecutionRejected: true, reason: "synthetic" };
        },
      },
    });
    wss.on("connection", (ws) => {
      ws.on("message", (raw) => {
        const msg = JSON.parse(raw.toString()) as { type: string };
        if (msg.type === "worker.register") {
          ws.send(JSON.stringify({
            messageId: "reg-mono-w",
            timestamp: new Date().toISOString(),
            type: "worker.registered",
            workerId: "w",
            serverInstanceId: "srv-mono-w",
            heartbeatIntervalMs: 30_000,
            reconcileAttemptIds: [],
          }));
          ws.send(JSON.stringify({
            messageId: "asg-mono-w",
            timestamp: new Date().toISOString(),
            type: "attempt.assign",
            packet: {
              taskId: "t-mono-w",
              attemptId: "a-mono-w",
              inputVersion: 1,
              phase: "execute",
              goal: "synthetic",
              context: {},
              authScope: BASE_SCOPE,
              deliverableSpec: {},
            },
          }));
        }
      });
    });

    try {
      await client.connect();
      await waitUntil(() => outcome !== undefined);
      expect(outcome).toMatchObject({ allowed: false, status: "unavailable" });
    } finally {
      spy.mockRestore();
      await client.stop();
      wss.close();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  it("fences pending allowed reply and subsequent checks after callbacks.resultSubmitter.submit() records a local result", async () => {
    let releasePending: (() => void) | undefined;
    let requestSeen = false;
    let submitOutcomeStatus: string | undefined;
    let subsequentResult: WorkerAttemptAuthorizationCheckResult | undefined;
    let pendingResult: WorkerAttemptAuthorizationCheckResult | undefined;
    let done = false;
    const server = http.createServer((req, res) => {
      if (req.method === "GET" && req.url?.includes("/authorization")) {
        const reqUrl = new URL(req.url, "http://127.0.0.1");
        const requestId = reqUrl.searchParams.get("requestId") ?? "missing";
        const body = JSON.stringify({
          workerId: "w",
          taskId: "t-submitter",
          attemptId: "a-submitter",
          inputVersion: 1,
          dispatchedInputVersion: 1,
          phase: "execute",
          authScopeSha256: authScopeSha256(BASE_SCOPE),
          requestId,
          status: "allowed",
          checkedAt: new Date().toISOString(),
        });
        releasePending = () => {
          if (res.headersSent || res.writableEnded) return;
          res.writeHead(200, { "content-type": "application/json", "cache-control": "no-store" });
          res.end(body);
        };
        requestSeen = true;
        return;
      }
      res.writeHead(404).end();
    });
    const wss = new WebSocketServer({ server });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const port = (server.address() as { port: number }).port;
    const client = new WorkerClient({
      routerUrl: `http://127.0.0.1:${port}`,
      authToken: "mock-token",
      workerId: "w",
      autoReconnect: false,
      adapter: {
        capabilities: BASE_CAPS,
        async startAttempt(_packet, callbacks) {
          const pending = callbacks.recheckAttemptAuthorization!();
          await waitUntil(() => requestSeen);
          const sub = await callbacks.resultSubmitter.submit({
            conclusion: "synthetic submitted result",
            evidence: [],
            artifacts: [],
            unresolved: [],
          });
          submitOutcomeStatus = sub.status;
          subsequentResult = await callbacks.recheckAttemptAuthorization!();
          releasePending?.();
          pendingResult = await pending;
          done = true;
          return { accepted: false, preExecutionRejected: true, reason: "synthetic" };
        },
      },
    });
    wss.on("connection", (ws) => {
      ws.on("message", (raw) => {
        const msg = JSON.parse(raw.toString()) as { type: string };
        if (msg.type === "worker.register") {
          ws.send(JSON.stringify({
            messageId: "reg-submitter",
            timestamp: new Date().toISOString(),
            type: "worker.registered",
            workerId: "w",
            serverInstanceId: "srv-submitter",
            heartbeatIntervalMs: 30_000,
            reconcileAttemptIds: [],
          }));
          ws.send(JSON.stringify({
            messageId: "asg-submitter",
            timestamp: new Date().toISOString(),
            type: "attempt.assign",
            packet: {
              taskId: "t-submitter",
              attemptId: "a-submitter",
              inputVersion: 1,
              phase: "execute",
              goal: "synthetic",
              context: {},
              authScope: BASE_SCOPE,
              deliverableSpec: {},
            },
          }));
        }
      });
    });

    try {
      await client.connect();
      await waitUntil(() => done);
      expect(submitOutcomeStatus).toBe("accepted");
      expect(subsequentResult).toMatchObject({ allowed: false, status: "conflict" });
      expect(pendingResult).toMatchObject({ allowed: false, status: "conflict" });
    } finally {
      releasePending?.();
      await client.stop();
      wss.close();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });
});
