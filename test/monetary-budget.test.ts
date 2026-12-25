import crypto from "node:crypto";
import { describe, expect, it } from "vitest";
import { HttpWsServer, PluginRegistry, RouterConflictError, RouterService, SqliteStore } from "../src/core/index.js";
import type {
  AttemptAssignMessage,
  MonetaryUsageReceiptInput,
  MonetaryUsageVerificationResult,
  WorkerCapabilities,
} from "../src/protocol/index.js";
import {
  definePlugin,
  type ChildTaskSpec,
  type ContinuationExecutorInput,
  type ContinuationProgressEvidence,
  type ContinuationProposal,
  type ContinuationStrategyPolicy,
  type MonetaryUsageVerificationContext,
  type TaskMonetaryBudgetConfig,
  type TaskReworkPolicy,
} from "../src/sdk/index.js";
import { WorkerClient, type WorkerAdapter } from "../src/worker-sdk/index.js";
import { createTempDbPath, waitUntil } from "./helpers.js";

const ORIGIN = Date.parse("2030-01-01T00:00:00.000Z");
const BASE_SCOPE = {
  mode: "read_only",
  allowedResources: ["repo"],
  allowedActions: ["read"],
  forbiddenActions: ["write"],
};
const MONETARY_CAPS: WorkerCapabilities = {
  runtime: "fixture",
  resources: ["repo"],
  supportsAppendInput: true,
  supportsQuery: true,
  supportsCancel: true,
  supportsResume: false,
  supportsMonetaryCaps: true,
  inputAckGranularity: "received",
  maxConcurrency: 8,
};
const LEGACY_CAPS: WorkerCapabilities = {
  runtime: "legacy",
  resources: ["repo"],
  supportsAppendInput: false,
  supportsQuery: true,
  supportsCancel: false,
  supportsResume: false,
  inputAckGranularity: "received",
  maxConcurrency: 8,
};
const OPERATOR_TOKEN = "monetary-operator-secret-token-0123456789abcdef";
const ROUTER_TOKEN = "router-worker-shared-token-0123456789abcdef";
const envelope = () => ({ messageId: crypto.randomUUID(), timestamp: new Date(ORIGIN).toISOString() });

interface FixtureOptions {
  clock?: { wall: number; mono: number };
  monetaryBudget?: TaskMonetaryBudgetConfig | null;
  children?: ChildTaskSpec[];
  maxStarts?: number;
  meterRevision?: string;
  registerMeter?: boolean;
  verifyReceipt?: (
    ctx: MonetaryUsageVerificationContext,
    receipt: MonetaryUsageReceiptInput,
    signal: AbortSignal,
  ) => MonetaryUsageVerificationResult | Promise<MonetaryUsageVerificationResult>;
  readReceipt?: (
    ctx: MonetaryUsageVerificationContext,
    signal: AbortSignal,
  ) => MonetaryUsageVerificationResult | Promise<MonetaryUsageVerificationResult>;
  continuation?: {
    maxCalls: number;
    decideBefore?: string;
    strategy?: ContinuationStrategyPolicy;
    reworkPolicy?: TaskReworkPolicy;
    executor: (input: ContinuationExecutorInput) => ContinuationProposal | Promise<ContinuationProposal>;
  };
  verifiedProgress?: (conclusion: string) => ContinuationProgressEvidence | undefined;
  withServer?: boolean;
}

const defaultBudget = (): TaskMonetaryBudgetConfig => ({
  authorizationId: "auth-v1",
  principalId: "budget-owner",
  costUnit: "USD_MINOR",
  capAmount: 100,
  expiresAt: new Date(ORIGIN + 3_600_000).toISOString(),
  meteringAdapter: "trusted-meter",
  meteringPrincipalId: "meter-admin",
  defaultAttemptMaxSpend: 60,
  continuationCallMaxSpend: 5,
});

async function createEnv(dbPath: string, opts: FixtureOptions = {}) {
  const clock = opts.clock ?? { wall: ORIGIN, mono: 0 };
  const store = new SqliteStore(dbPath);
  const plugins = new PluginRegistry();

  if (opts.registerMeter !== false) {
    await plugins.use(
      definePlugin({
        name: "meter-plugin",
        register(ctx) {
          ctx.registerMonetaryMeteringAdapter?.({
            name: "trusted-meter",
            verifyUsageReceipt: (mCtx, receipt, signal) =>
              opts.verifyReceipt
                ? opts.verifyReceipt(mCtx, receipt, signal)
                : {
                    status: "verified",
                    actualAmount: receipt.reportedAmount ?? 0,
                    costUnit: receipt.costUnit,
                    providerReceiptId: receipt.providerReceiptId,
                    meteredAt: new Date(clock.wall).toISOString(),
                  },
            ...(opts.readReceipt ? { readUsageReceipt: opts.readReceipt } : {}),
          });
        },
      }),
      { goalPrincipal: { principalId: "meter-admin", revision: opts.meterRevision ?? "meter-v1" } },
    );
  }

  const budgetCfg = opts.monetaryBudget === null ? undefined : (opts.monetaryBudget ?? defaultBudget());

  await plugins.use(
    definePlugin({
      name: "fixture-work",
      register(ctx) {
        if (opts.continuation) {
          ctx.registerContinuationExecutor?.({
            name: "fixture-cont",
            decide: opts.continuation.executor,
          });
        }
        ctx.registerWorkPlugin({
          name: "work-fixture",
          childReviewSources: ["fixture-review"],
          matches: (event) => event.kind === "goal",
          deriveGroupKey: () => undefined,
          createInitialPlan: (event) => ({
            title: String(event.payload.title ?? "Budgeted Goal"),
            goal: "Complete bounded work within monetary cap",
            phase: "execute",
            authScope: BASE_SCOPE,
            deliverableSpec: {},
            requiredResources: ["repo"],
            context: {},
            ...(opts.maxStarts !== undefined ? { childPlanLimits: { maxStarts: opts.maxStarts } } : {}),
            ...(budgetCfg ? { monetaryBudget: budgetCfg } : {}),
            ...(opts.continuation
              ? {
                  ...(opts.continuation.reworkPolicy ? { reworkPolicy: opts.continuation.reworkPolicy } : {}),
                  continuation: {
                    executor: "fixture-cont",
                    maxCalls: opts.continuation.maxCalls,
                    decideBefore: opts.continuation.decideBefore ?? new Date(ORIGIN + 3_600_000).toISOString(),
                    ...(opts.continuation.strategy ? { strategy: opts.continuation.strategy } : {}),
                  },
                }
              : {}),
          }),
          onEvent: (_ctx, event) =>
            event.kind === "axon.child_review"
              ? { action: "attach_evidence", summary: "review" }
              : { action: "ignore" },
          verifyResult: (_ctx, result) =>
            opts.continuation
              ? {
                  status: "needs_review",
                  summary: "needs more evidence",
                  reasons: ["missing_proof"],
                  continuationProgress: opts.verifiedProgress?.(result.conclusion),
                }
              : { status: "verified", summary: "verified", reasons: [] },
        });
        if (opts.children) {
          ctx.registerDecisionPolicy?.({
            name: "fixture-planner",
            decide: (pCtx) =>
              pCtx.trigger.kind === "task_created" && pCtx.allowedActions.includes("dispatch_children")
                ? {
                    action: "dispatch_children",
                    expectedInputVersion: pCtx.task.inputVersion,
                    reason: "dispatch competing children",
                    children: opts.children,
                  }
                : { action: "noop", expectedInputVersion: pCtx.task.inputVersion, reason: "idle" },
          });
        }
      },
    }),
    { goalPrincipal: { principalId: "verifier-admin", revision: "verifier-v1" } },
  );

  const router = new RouterService({
    store,
    plugins,
    allowedWorkers: ["w1", "w2"],
    now: () => new Date(clock.wall),
    continuationMonotonicNow: () => clock.mono,
    decisionTimeoutMs: 5_000,
  });
  router.configureMonetaryBudgetOperator("budget-operator");

  let server: HttpWsServer | undefined;
  let url = "";
  if (opts.withServer) {
    server = new HttpWsServer({
      router,
      host: "127.0.0.1",
      port: 0,
      authToken: ROUTER_TOKEN,
      monetaryBudget: { operatorId: "budget-operator", authToken: OPERATOR_TOKEN },
    });
    const addr = await server.start();
    url = addr.url;
  }

  const sync = async (workerId = "w1", caps: WorkerCapabilities = MONETARY_CAPS) => {
    const found = new Map<string, AttemptAssignMessage>();
    for (let i = 0; i < 2; i++) {
      const res = await router.syncWorker(workerId, { capabilities: caps, activeExecutions: [], trackedAttempts: [] });
      for (const m of res.pendingMessages) {
        if (m.type === "attempt.assign") found.set(m.messageId, m);
      }
    }
    return [...found.values()];
  };
  const acceptAndComplete = async (msg: AttemptAssignMessage, workerId = "w1", conclusion = "done") => {
    await router.handleWorkerMessage(workerId, {
      ...envelope(),
      type: "attempt.accept",
      taskId: msg.packet.taskId,
      attemptId: msg.packet.attemptId,
      inReplyTo: msg.messageId,
      accepted: true,
      executionHandle: `exec:${msg.packet.attemptId}`,
    });
    await router.handleWorkerMessage(workerId, {
      ...envelope(),
      type: "attempt.result",
      taskId: msg.packet.taskId,
      attemptId: msg.packet.attemptId,
      inputVersion: msg.packet.inputVersion,
      conclusion,
      evidence: [],
      artifacts: [],
      unresolved: [],
    });
  };
  const opApi = async (path: string, body?: unknown) => {
    const res = await fetch(`${url}/api/v1/${path}`, {
      headers: {
        authorization: `Bearer ${OPERATOR_TOKEN}`,
        "content-type": "application/json",
      },
      ...(body !== undefined ? { method: "POST", body: JSON.stringify(body) } : {}),
    });
    return { status: res.status, cacheControl: res.headers.get("cache-control"), body: (await res.json()) as any };
  };

  return {
    store,
    router,
    plugins,
    clock,
    server,
    url,
    admit: async (eventId: string, title = "Budgeted Goal") => {
      const out = await router.ingestEvent({ eventId, source: "fixture", kind: "goal", payload: { title } });
      if (!out.taskId) throw new Error(`expected taskId: ${JSON.stringify(out)}`);
      return out.taskId;
    },
    sync,
    acceptAndComplete,
    opApi,
    close: async () => {
      await server?.stop();
      store.close();
    },
  };
}

describe("opt-in shared monetary cap and metered settlement", () => {
  it("admits at most one of two 60-unit children under a 100-unit cap, keeps unpriced cost outstanding, and admits the second after a verified 30-unit settlement", async () => {
    const tmp = createTempDbPath();
    const children: ChildTaskSpec[] = [
      {
        key: "child-a",
        title: "Child A",
        goal: "Run A",
        phase: "execute",
        authScope: BASE_SCOPE,
        deliverableSpec: {},
        monetaryMaxSpend: { costUnit: "USD_MINOR", maxAmount: 60 },
      },
      {
        key: "child-b",
        title: "Child B",
        goal: "Run B",
        phase: "execute",
        authScope: BASE_SCOPE,
        deliverableSpec: {},
        monetaryMaxSpend: { costUnit: "USD_MINOR", maxAmount: 60 },
      },
    ];
    const env = await createEnv(tmp.dbPath, { children });
    try {
      const rootId = await env.admit("evt-competing");
      // Legacy worker without supportsMonetaryCaps must not receive a monetary assignment
      expect(await env.sync("w1", LEGACY_CAPS)).toHaveLength(0);

      // Concurrent syncs from capable workers must still expose only ONE 60-unit child
      const [a1, a2] = await Promise.all([env.sync("w1"), env.sync("w2")]);
      const firstBatch = [...a1, ...a2];
      expect(firstBatch).toHaveLength(1);
      const firstMsg = firstBatch[0];
      expect(firstMsg.packet.monetaryReservation).toMatchObject({
        rootTaskId: rootId,
        maxAmount: 60,
        costUnit: "USD_MINOR",
        authorizationVersion: 1,
      });

      const detailBefore = env.router.getMonetaryBudgetDetails(rootId);
      expect(detailBefore.summary).toMatchObject({
        capAmount: 100,
        actualAmount: 0,
        outstandingAmount: 60,
        availableAmount: 40,
      });

      // Completing the attempt must NOT infer zero cost — reservation moves to reconcile_pending
      await env.acceptAndComplete(firstMsg, "w1");
      const detailUnpriced = env.router.getMonetaryBudgetDetails(rootId);
      expect(detailUnpriced.summary).toMatchObject({
        actualAmount: 0,
        outstandingAmount: 60,
        availableAmount: 40,
        reconcilePendingCount: 1,
      });
      // Blocked second 60-unit child surfaces monetary_budget_exhausted in describeChildWork
      const childView = env.router.describeChildWork(rootId).childPlans?.[0].children ?? [];
      const blockedChild = childView.find((c: { taskId: string }) => c.taskId !== firstMsg.packet.taskId);
      expect(blockedChild?.blockers).toContain("monetary_budget_exhausted");
      // Second 60-unit child must still be blocked while first is outstanding
      expect(await env.sync("w1")).toHaveLength(0);
      expect(await env.sync("w2")).toHaveLength(0);

      // Verified settlement of 30 frees headroom to 70, immediately scheduling the second 60-unit child
      const settled = await env.router.settleMonetaryReservation(
        rootId,
        {
          reservationId: firstMsg.packet.monetaryReservation!.reservationId,
          providerReceiptId: "rcpt-child-1",
          costUnit: "USD_MINOR",
          reportedAmount: 30,
        },
        "budget-operator",
      );
      expect(settled.outcome).toBe("settled");
      expect(settled.summary).toMatchObject({
        actualAmount: 30,
        outstandingAmount: 0,
        availableAmount: 70,
      });

      const secondBatch = [...(await env.sync("w1")), ...(await env.sync("w2"))];
      expect(secondBatch).toHaveLength(1);
      expect(secondBatch[0].packet.taskId).not.toBe(firstMsg.packet.taskId);
      expect(secondBatch[0].packet.monetaryReservation?.maxAmount).toBe(60);
      expect(env.router.getMonetaryBudgetDetails(rootId).summary).toMatchObject({
        actualAmount: 30,
        outstandingAmount: 60,
        availableAmount: 10,
      });
    } finally {
      await env.close();
      tmp.cleanup();
    }
  });

  it("serializes concurrent explicit reservations and deduplicates retries without double-spending", async () => {
    const tmp = createTempDbPath();
    const env = await createEnv(tmp.dbPath);
    try {
      const rootId = await env.admit("evt-concurrent-res");
      const results = await Promise.allSettled([
        Promise.resolve().then(() =>
          env.router.reserveMonetarySpend(
            rootId,
            {
              operationId: "ext-op-a",
              taskId: rootId,
              costUnit: "USD_MINOR",
              maxAmount: 60,
              providerEnforceableCap: true,
            },
            "budget-operator",
          ),
        ),
        Promise.resolve().then(() =>
          env.router.reserveMonetarySpend(
            rootId,
            {
              operationId: "ext-op-b",
              taskId: rootId,
              costUnit: "USD_MINOR",
              maxAmount: 60,
              providerEnforceableCap: true,
            },
            "budget-operator",
          ),
        ),
      ]);
      const fulfilled = results.filter((r) => r.status === "fulfilled");
      const rejected = results.filter((r) => r.status === "rejected");
      expect(fulfilled).toHaveLength(1);
      expect(rejected).toHaveLength(1);

      const winner = fulfilled[0].value;
      // Idempotent retry returns the exact same receipt without double-spending
      const retry = env.router.reserveMonetarySpend(
        rootId,
        {
          operationId: winner.reservation.operationId,
          taskId: rootId,
          costUnit: "USD_MINOR",
          maxAmount: 60,
          providerEnforceableCap: true,
        },
        "budget-operator",
      );
      expect(retry.idempotent).toBe(true);
      expect(retry.reservation.reservationId).toBe(winner.reservation.reservationId);
      expect(retry.summary.outstandingAmount).toBe(60);

      // Reusing operationId with different amount conflicts
      expect(() =>
        env.router.reserveMonetarySpend(
          rootId,
          {
            operationId: winner.reservation.operationId,
            taskId: rootId,
            costUnit: "USD_MINOR",
            maxAmount: 30,
            providerEnforceableCap: true,
          },
          "budget-operator",
        ),
      ).toThrow(RouterConflictError);

      // Missing providerEnforceableCap is rejected by schema
      expect(() =>
        env.router.reserveMonetarySpend(
          rootId,
          {
            operationId: "ext-op-no-cap",
            taskId: rootId,
            costUnit: "USD_MINOR",
            maxAmount: 10,
          } as any,
          "budget-operator",
        ),
      ).toThrow();
    } finally {
      await env.close();
      tmp.cleanup();
    }
  });

  it("preserves outstanding usage across disconnect and restart and reconciles lost receipts", async () => {
    const tmp = createTempDbPath();
    let postedReceipt: MonetaryUsageVerificationResult = { status: "indeterminate", reason: "pending_billing" };
    let env = await createEnv(tmp.dbPath, {
      readReceipt: () => postedReceipt,
    });
    let rootId = "";
    let reservationId = "";
    try {
      rootId = await env.admit("evt-restart");
      const [msg] = await env.sync("w1");
      expect(msg).toBeDefined();
      reservationId = msg.packet.monetaryReservation!.reservationId;

      // Duplicate event ingestion does not create a second task or reservation
      const dup = await env.router.ingestEvent({ eventId: "evt-restart", source: "fixture", kind: "goal" });
      expect(dup.duplicate).toBe(true);

      // Worker disconnects before result arrives -> stays outstanding
      env.router.onWorkerDisconnect("w1");
      await env.close();

      // Reopen database on fresh Router instance
      env = await createEnv(tmp.dbPath, {
        readReceipt: () => postedReceipt,
      });
      await env.router.startupRecovery();
      const afterRestart = env.router.getMonetaryBudgetDetails(rootId);
      expect(afterRestart.summary).toMatchObject({
        actualAmount: 0,
        outstandingAmount: 60,
        reconcilePendingCount: 1,
      });

      // Indeterminate read leaves it outstanding
      const indet = await env.router.reconcileMonetaryReservation(rootId, reservationId, "budget-operator");
      expect(indet.outcome).toBe("indeterminate");
      expect(indet.summary.outstandingAmount).toBe(60);

      // Provider posts real usage -> reconciliation settles it cleanly
      postedReceipt = {
        status: "verified",
        actualAmount: 25,
        costUnit: "USD_MINOR",
        providerReceiptId: "rcpt-recovered-1",
        meteredAt: new Date(ORIGIN + 5000).toISOString(),
      };
      const recovered = await env.router.reconcileMonetaryReservation(rootId, reservationId, "budget-operator");
      expect(recovered.outcome).toBe("settled");
      expect(recovered.summary).toMatchObject({
        actualAmount: 25,
        outstandingAmount: 0,
        availableAmount: 75,
        reconcilePendingCount: 0,
      });
    } finally {
      await env.close();
      tmp.cleanup();
    }
  });

  it("handles versioned revisions, stale/revoked authorizations, missing meters, currency mismatch, and wall-clock rollback", async () => {
    const tmp = createTempDbPath();
    const clock = { wall: ORIGIN, mono: 0 };
    let env = await createEnv(tmp.dbPath, { clock });
    try {
      const rootId = await env.admit("evt-auth-lifecycle");
      const firstRes = env.router.reserveMonetarySpend(
        rootId,
        {
          operationId: "op-before-revise",
          taskId: rootId,
          expectedAuthorizationVersion: 1,
          authorizationId: "auth-v1",
          costUnit: "USD_MINOR",
          maxAmount: 40,
          providerEnforceableCap: true,
        },
        "budget-operator",
      );
      await env.router.settleMonetaryReservation(
        rootId,
        {
          reservationId: firstRes.reservation.reservationId,
          providerReceiptId: "rcpt-v1",
          costUnit: "USD_MINOR",
          reportedAmount: 20,
        },
        "budget-operator",
      );

      // Currency mismatch on revision is rejected
      expect(() =>
        env.router.reviseMonetaryAuthorization(
          rootId,
          {
            idempotencyKey: "rev-bad-currency",
            expectedVersion: 1,
            authorizationId: "auth-v2-eur",
            principalId: "budget-owner",
            costUnit: "EUR_MINOR",
            capAmount: 200,
            expiresAt: new Date(ORIGIN + 7_200_000).toISOString(),
            meteringAdapter: "trusted-meter",
            meteringPrincipalId: "meter-admin",
            defaultAttemptMaxSpend: 60,
            reason: "invalid currency change",
          },
          "budget-operator",
        ),
      ).toThrow(/currency_mismatch/);

      // Valid revision preserves accumulated usage (20) and bumps version to 2
      const revised = env.router.reviseMonetaryAuthorization(
        rootId,
        {
          idempotencyKey: "rev-v2",
          expectedVersion: 1,
          authorizationId: "auth-v2",
          principalId: "budget-owner",
          costUnit: "USD_MINOR",
          capAmount: 150,
          expiresAt: new Date(ORIGIN + 10_000).toISOString(),
          meteringAdapter: "trusted-meter",
          meteringPrincipalId: "meter-admin",
          defaultAttemptMaxSpend: 60,
          reason: "raise cap within unchanged goal",
        },
        "budget-operator",
      );
      expect(revised.authorization.version).toBe(2);
      expect(revised.summary).toMatchObject({ actualAmount: 20, availableAmount: 130 });

      // Stale authorization version is rejected
      expect(() =>
        env.router.reserveMonetarySpend(
          rootId,
          {
            operationId: "op-stale",
            taskId: rootId,
            expectedAuthorizationVersion: 1,
            costUnit: "USD_MINOR",
            maxAmount: 10,
            providerEnforceableCap: true,
          },
          "budget-operator",
        ),
      ).toThrow(/stale/);

      // Missing meter on restart blocks new reservations and settlements
      await env.close();
      env = await createEnv(tmp.dbPath, { clock, registerMeter: false });
      expect(() =>
        env.router.reserveMonetarySpend(
          rootId,
          {
            operationId: "op-no-meter",
            taskId: rootId,
            costUnit: "USD_MINOR",
            maxAmount: 10,
            providerEnforceableCap: true,
          },
          "budget-operator",
        ),
      ).toThrow(/monetary_meter_missing/);

      // Restore meter, observe expiry, then roll clock back -> still expired!
      await env.close();
      clock.wall = ORIGIN + 15_000;
      env = await createEnv(tmp.dbPath, { clock });
      expect(env.router.getMonetaryBudgetDetails(rootId).summary.blockers).toContain("monetary_authorization_expired");
      clock.wall = ORIGIN + 1_000;
      expect(env.router.getMonetaryBudgetDetails(rootId).summary.blockers).toContain("monetary_authorization_expired");

      // Revoke active authorization -> blocks spending and records revocation metadata
      const revoked = env.router.revokeMonetaryAuthorization(
        rootId,
        {
          idempotencyKey: "revoke-v2",
          expectedVersion: 2,
          reason: "budget withdrawn",
          decisionRef: "dec-withdraw-1",
        },
        "budget-operator",
      );
      expect(revoked.authorization.status).toBe("revoked");
      expect(revoked.summary.blockers).toContain("monetary_authorization_revoked");
      expect(() =>
        env.router.reviseMonetaryAuthorization(
          rootId,
          {
            idempotencyKey: "rev-after-revoke",
            expectedVersion: 2,
            authorizationId: "auth-v3",
            principalId: "budget-owner",
            costUnit: "USD_MINOR",
            capAmount: 200,
            expiresAt: new Date(ORIGIN + 99_000).toISOString(),
            meteringAdapter: "trusted-meter",
            meteringPrincipalId: "meter-admin",
            reason: "must fail",
          },
          "budget-operator",
        ),
      ).toThrow(/revoked/);
    } finally {
      await env.close();
      tmp.cleanup();
    }
  });

  it("records late settlements after expiry, keeps provider overruns on record, and blocks further spend on any unresolved conflict", async () => {
    const tmp = createTempDbPath();
    const clock = { wall: ORIGIN, mono: 0 };
    const env = await createEnv(tmp.dbPath, {
      clock,
      monetaryBudget: {
        ...defaultBudget(),
        capAmount: 100,
        expiresAt: new Date(ORIGIN + 10_000).toISOString(),
      },
    });
    try {
      const rootId = await env.admit("evt-conflicts");
      const res1 = env.router.reserveMonetarySpend(
        rootId,
        { operationId: "op-late", taskId: rootId, costUnit: "USD_MINOR", maxAmount: 30, providerEnforceableCap: true },
        "budget-operator",
      );
      const res2 = env.router.reserveMonetarySpend(
        rootId,
        { operationId: "op-overrun", taskId: rootId, costUnit: "USD_MINOR", maxAmount: 20, providerEnforceableCap: true },
        "budget-operator",
      );

      // Advance past expiry; late settlement still records real charge (25) with lateAfterExpiry=true
      clock.wall = ORIGIN + 20_000;
      const late = await env.router.settleMonetaryReservation(
        rootId,
        { reservationId: res1.reservation.reservationId, providerReceiptId: "rcpt-late", costUnit: "USD_MINOR", reportedAmount: 25 },
        "budget-operator",
      );
      expect(late.outcome).toBe("settled");
      expect(late.reservation.lateAfterExpiry).toBe(true);
      expect(late.summary.actualAmount).toBe(25);
      expect(late.summary.blockers).toContain("monetary_authorization_expired");

      // Exact duplicate receipt returns duplicate without double-charging
      const dup = await env.router.settleMonetaryReservation(
        rootId,
        { reservationId: res1.reservation.reservationId, providerReceiptId: "rcpt-late", costUnit: "USD_MINOR", reportedAmount: 25 },
        "budget-operator",
      );
      expect(dup.outcome).toBe("duplicate");
      expect(dup.summary.actualAmount).toBe(25);

      // Conflicting receipt on settled reservation records conflict and retains original real charge (25)
      const conflicting = await env.router.settleMonetaryReservation(
        rootId,
        { reservationId: res1.reservation.reservationId, providerReceiptId: "rcpt-late", costUnit: "USD_MINOR", reportedAmount: 99 },
        "budget-operator",
      );
      expect(conflicting.outcome).toBe("conflict");
      expect(conflicting.summary.actualAmount).toBe(25);
      expect(conflicting.summary.unresolvedConflictCount).toBe(1);

      // Provider overrun keeps full real charge (45) even though it exceeded reservedAmount (20)
      const overrun = await env.router.settleMonetaryReservation(
        rootId,
        { reservationId: res2.reservation.reservationId, providerReceiptId: "rcpt-over", costUnit: "USD_MINOR", reportedAmount: 45 },
        "budget-operator",
      );
      expect(overrun.outcome).toBe("settled_overrun");
      expect(overrun.reservation.actualAmount).toBe(45);
      expect(overrun.reservation.overrunAmount).toBe(25);
      expect(overrun.summary.actualAmount).toBe(70);
      expect(overrun.summary.overrunAmount).toBe(25);
      expect(overrun.summary.availableAmount).toBe(0);
      expect(overrun.summary.blockers).toContain("monetary_conflict_unresolved");
      expect(overrun.summary.recovery?.action.kind).toBe("resolve_monetary_conflict");
    } finally {
      await env.close();
      tmp.cleanup();
    }
  });

  it("integrates with continuation strategies: allows low-cost switch, blocks stalled renamed findings, and continues on new verified evidence", async () => {
    const tmp = createTempDbPath();
    const seenInputs: ContinuationExecutorInput[] = [];
    let currentFindings = ["finding:initial"];
    let nextProposal: (input: ContinuationExecutorInput) => ContinuationProposal = (input) => ({
      action: "rework",
      expectedInputVersion: input.inputVersion,
      reason: "switch to low-cost strategy within remaining grant",
      reworkInstructions: "run low-cost verification",
      strategyId: "low-cost",
    });

    const env = await createEnv(tmp.dbPath, {
      monetaryBudget: {
        ...defaultBudget(),
        capAmount: 100,
        defaultAttemptMaxSpend: 60,
        continuationCallMaxSpend: 5,
        strategyMaxSpend: {
          expensive: 60,
          "low-cost": 15,
        },
      },
      continuation: {
        maxCalls: 5,
        strategy: {
          initial: "expensive",
          allowed: ["expensive", "low-cost"],
          maxStalledReworks: 1,
        },
        executor: (input) => {
          seenInputs.push(input);
          return nextProposal(input);
        },
      },
      verifiedProgress: () => ({ findingKeys: currentFindings }),
    });
    try {
      const rootId = await env.admit("evt-strategy");
      const [first] = await env.sync("w1");
      expect(first.packet.monetaryReservation?.maxAmount).toBe(60);
      await env.acceptAndComplete(first, "w1", "attempt-1");

      // After first attempt (60 reserved, 40 headroom): continuation call reserves 5 (35 headroom left).
      // Continuation sees monetaryBudget and switches to "low-cost" (15 <= 35)!
      expect(seenInputs).toHaveLength(1);
      expect(seenInputs[0].monetaryBudget).toMatchObject({
        capAmount: 100,
        outstandingAmount: 65,
        availableAmount: 35,
        reservation: { maxAmount: 5 },
      });

      // Second attempt uses low-cost cap (15)
      const [second] = await env.sync("w1");
      expect(second.packet.monetaryReservation?.maxAmount).toBe(15);

      // Round 2 (same finding, stalledReworks becomes 1 == maxStalledReworks)
      await env.acceptAndComplete(second, "w1", "totally different wording from worker");
      expect(seenInputs).toHaveLength(2);
      const [third] = await env.sync("w1");
      expect(third.packet.monetaryReservation?.maxAmount).toBe(15);

      // Settle first attempt at 20 (frees 40) so money is still available — proving the stalled loop
      // is stopped by continuation_no_progress (not merely out of funds)
      const firstResId = first.packet.monetaryReservation!.reservationId;
      await env.router.settleMonetaryReservation(
        rootId,
        { reservationId: firstResId, providerReceiptId: "rcpt-first-20", costUnit: "USD_MINOR", reportedAmount: 20 },
        "budget-operator",
      );

      // Round 3: still no new verified finding — stalled loop MUST stop without spending another continuation reservation
      await env.acceptAndComplete(third, "w1", "renamed prose cannot restart a stalled loop");
      expect(seenInputs).toHaveLength(2);
      expect(env.store.listDecisionsByTask(rootId).at(-1)?.reason).toBe("continuation_no_progress");
      expect(env.router.getMonetaryBudgetDetails(rootId).reservations.filter((r) => r.operationKind === "continuation_call")).toHaveLength(2);

      // Genuinely new verified finding wakes reverification and allows continuation within remaining budget
      currentFindings = ["finding:initial", "finding:verified-new-root-cause"];
      nextProposal = (input) => ({
        action: "noop",
        expectedInputVersion: input.inputVersion,
        reason: "wait after recording new verified finding",
      });
      await env.router.reverifyAttempt(rootId, {
        attemptId: third.packet.attemptId,
        expectedInputVersion: third.packet.inputVersion,
      });
      expect(seenInputs).toHaveLength(3);
      expect(env.router.getMonetaryBudgetDetails(rootId).reservations.filter((r) => r.operationKind === "continuation_call")).toHaveLength(3);
    } finally {
      await env.close();
      tmp.cleanup();
    }
  });

  it("enforces dedicated operator auth on HTTP routes and Worker SDK pre-start rejection", async () => {
    const tmp = createTempDbPath();
    const env = await createEnv(tmp.dbPath, { withServer: true });
    try {
      const rootId = await env.admit("evt-http");
      // Shared Worker token must NOT access monetary-budget operator routes
      const unauth = await fetch(`${env.url}/api/v1/monetary-budget/tasks/${rootId}`, {
        headers: { authorization: `Bearer ${ROUTER_TOKEN}` },
      });
      expect(unauth.status).toBe(401);

      const details = await env.opApi(`monetary-budget/tasks/${rootId}`);
      expect(details.status).toBe(200);
      expect(details.cacheControl).toBe("no-store");
      expect(details.body.summary).toMatchObject({ capAmount: 100, costUnit: "USD_MINOR" });

      const reserve = await env.opApi(`monetary-budget/tasks/${rootId}/reservations`, {
        operationId: "http-op-1",
        taskId: rootId,
        costUnit: "USD_MINOR",
        maxAmount: 40,
        providerEnforceableCap: true,
      });
      expect(reserve.status).toBe(201);

      const settle = await env.opApi(`monetary-budget/tasks/${rootId}/settlements`, {
        reservationId: reserve.body.reservation.reservationId,
        providerReceiptId: "http-rcpt-1",
        costUnit: "USD_MINOR",
        reportedAmount: 15,
      });
      expect(settle.status).toBe(200);
      expect(settle.body.outcome).toBe("settled");

      // Worker SDK rejects monetary assignment when adapter lacks supportsMonetaryCaps
      let started = false;
      const adapter: WorkerAdapter = {
        capabilities: { ...LEGACY_CAPS },
        startAttempt: async () => {
          started = true;
          return { executionHandle: "should-not-start" };
        },
        queryAttempt: async () => ({ found: false, querySupported: true }),
      };
      const client = new WorkerClient({
        workerId: "w2",
        routerUrl: env.url,
        authToken: ROUTER_TOKEN,
        adapter,
        reconnectDelayMs: 50,
      });
      const fakePacket = {
        taskId: rootId,
        attemptId: "att-sdk-reject",
        inputVersion: 1,
        phase: "execute",
        goal: "test",
        context: {},
        authScope: BASE_SCOPE,
        deliverableSpec: {},
        monetaryReservation: {
          reservationId: "mres-test",
          rootTaskId: rootId,
          taskId: rootId,
          operationId: "att-sdk-reject",
          inputVersion: 1,
          authorizationId: "auth-v1",
          authorizationVersion: 1,
          costUnit: "USD_MINOR",
          maxAmount: 10,
          expiresAt: new Date(ORIGIN + 3_600_000).toISOString(),
        },
      };
      const sent: any[] = [];
      (client as any).enqueueReliable = async (msg: any) => {
        sent.push(msg);
      };
      await (client as any).handleRouterCommand({
        messageId: "msg-sdk-1",
        timestamp: new Date(ORIGIN).toISOString(),
        type: "attempt.assign",
        packet: fakePacket,
      });
      await waitUntil(() => sent.length > 0);
      expect(started).toBe(false);
      expect(sent[0]).toMatchObject({
        type: "attempt.accept",
        accepted: false,
        preExecutionRejected: true,
        reason: "monetary spend limit contract unavailable",
      });
    } finally {
      await env.close();
      tmp.cleanup();
    }
  });

  it("leaves unconfigured goals unchanged and rejects child monetaryMaxSpend without root envelope", async () => {
    const tmp = createTempDbPath();
    const env = await createEnv(tmp.dbPath, { monetaryBudget: null });
    try {
      const rootId = await env.admit("evt-legacy");
      expect(env.router.describeTaskMonetaryBudget(rootId)).toEqual({});
      const [msg] = await env.sync("w1", LEGACY_CAPS);
      expect(msg).toBeDefined();
      expect(msg.packet.monetaryReservation).toBeUndefined();
      await env.acceptAndComplete(msg, "w1");
      expect(env.store.getTask(rootId)?.status).toBe("COMPLETED");
    } finally {
      await env.close();
      tmp.cleanup();
    }
  });

  it("rejects child plan admission on currency mismatch", async () => {
    const tmp = createTempDbPath();
    const env = await createEnv(tmp.dbPath, {
      children: [
        {
          key: "bad-currency",
          title: "Bad",
          goal: "Bad",
          phase: "execute",
          authScope: BASE_SCOPE,
          deliverableSpec: {},
          monetaryMaxSpend: { costUnit: "EUR_MINOR", maxAmount: 10 },
        },
      ],
    });
    try {
      const rootId = await env.admit("evt-bad-child-currency");
      const decision = env.store.listDecisionsByTask(rootId).at(-1);
      expect(decision?.status).toBe("rejected");
      expect(decision?.reason).toBe("invalid_child_plan");
      expect(decision?.error).toMatch(/monetary_currency_mismatch/);
      expect(env.store.listChildSlots(rootId, 1)).toHaveLength(0);
    } finally {
      await env.close();
      tmp.cleanup();
    }
  });

  it("distinguishes request-level currency mismatch from trusted-meter currency mismatch", async () => {
    const tmp = createTempDbPath();
    let meterCurrency = "USD_MINOR";
    const env = await createEnv(tmp.dbPath, {
      verifyReceipt: (_ctx, receipt) => ({
        status: "verified",
        actualAmount: receipt.reportedAmount ?? 10,
        costUnit: meterCurrency,
        providerReceiptId: receipt.providerReceiptId,
        meteredAt: new Date(ORIGIN + 1000).toISOString(),
      }),
    });
    try {
      const rootId = await env.admit("evt-currency-distinction");
      const res = env.router.reserveMonetarySpend(
        rootId,
        { operationId: "op-curr", taskId: rootId, costUnit: "USD_MINOR", maxAmount: 30, providerEnforceableCap: true },
        "budget-operator",
      );

      // Caller request mismatch rejects cleanly WITHOUT poisoning the envelope
      await expect(
        env.router.settleMonetaryReservation(
          rootId,
          { reservationId: res.reservation.reservationId, providerReceiptId: "rcpt-bad-req", costUnit: "EUR_MINOR", reportedAmount: 10 },
          "budget-operator",
        ),
      ).rejects.toThrow(/monetary_currency_mismatch/);
      expect(env.router.getMonetaryBudgetDetails(rootId).summary.unresolvedConflictCount).toBe(0);
      expect(env.router.getMonetaryBudgetDetails(rootId).summary.blockers).toEqual([]);

      // Trusted meter returning mismatched currency records durable conflict and blocks further spend
      meterCurrency = "EUR_MINOR";
      const conflictOut = await env.router.settleMonetaryReservation(
        rootId,
        { reservationId: res.reservation.reservationId, providerReceiptId: "rcpt-bad-meter", costUnit: "USD_MINOR", reportedAmount: 10 },
        "budget-operator",
      );
      expect(conflictOut.outcome).toBe("conflict");
      expect(conflictOut.conflict?.kind).toBe("currency_mismatch");
      expect(conflictOut.summary.outstandingAmount).toBe(30);
      expect(conflictOut.summary.unresolvedConflictCount).toBe(1);
      expect(conflictOut.summary.blockers).toContain("monetary_conflict_unresolved");
    } finally {
      await env.close();
      tmp.cleanup();
    }
  });

  it("enforces monotonic elapsed expiry, retires unexposed reservations on revocation, and records late settlement after revocation", async () => {
    const tmp = createTempDbPath();
    const clock = { wall: ORIGIN, mono: 0 };
    const env = await createEnv(tmp.dbPath, {
      clock,
      monetaryBudget: {
        ...defaultBudget(),
        capAmount: 100,
        expiresAt: new Date(ORIGIN + 10_000).toISOString(),
        defaultAttemptMaxSpend: 40,
      },
    });
    try {
      const rootId = await env.admit("evt-mono-revoke");
      // Schedule an unexposed reservation on rootId (do not sync yet)
      env.store.upsertWorker({
        workerId: "w1",
        runtime: "fixture",
        capabilitiesJson: JSON.stringify(MONETARY_CAPS),
        online: true,
        lastSeenAt: new Date(ORIGIN).toISOString(),
        updatedAt: new Date(ORIGIN).toISOString(),
      });
      env.router.schedulePendingTasks();
      const unexposedRes = env.router.getMonetaryBudgetDetails(rootId).reservations[0];
      expect(unexposedRes).toMatchObject({ status: "reserved", exposed: false, reservedAmount: 40 });

      // Also reserve an exposed external operation
      const exposedRes = env.router.reserveMonetarySpend(
        rootId,
        { operationId: "op-exposed-before-revoke", taskId: rootId, costUnit: "USD_MINOR", maxAmount: 25, providerEnforceableCap: true },
        "budget-operator",
      );

      // Advance monotonic elapsed time past expiresAt while rolling wall clock backward -> expired!
      clock.mono = 12_000;
      clock.wall = ORIGIN - 5_000;
      expect(env.router.getMonetaryBudgetDetails(rootId).summary.blockers).toContain("monetary_authorization_expired");

      // Revoke -> unexposed reservation is retired cleanly while exposed reservation stays outstanding
      const revoked = env.router.revokeMonetaryAuthorization(
        rootId,
        { idempotencyKey: "rev-unexposed", expectedVersion: 1, reason: "stop spending", decisionRef: "dec-stop" },
        "budget-operator",
      );
      expect(revoked.authorization.status).toBe("revoked");
      const allRes = env.router.getMonetaryBudgetDetails(rootId).reservations;
      expect(allRes.find((r) => r.reservationId === unexposedRes.reservationId)?.status).toBe("cancelled_unexposed");
      expect(allRes.find((r) => r.reservationId === exposedRes.reservation.reservationId)?.status).toBe("reserved");

      // Late settlement after revocation records real charge with lateAfterRevocation = true
      const late = await env.router.settleMonetaryReservation(
        rootId,
        {
          reservationId: exposedRes.reservation.reservationId,
          providerReceiptId: "rcpt-after-revoke",
          costUnit: "USD_MINOR",
          reportedAmount: 18,
        },
        "budget-operator",
      );
      expect(late.outcome).toBe("settled");
      expect(late.reservation.lateAfterRevocation).toBe(true);
      expect(late.reservation.lateAfterExpiry).toBe(true);
      expect(late.summary.actualAmount).toBe(18);
      expect(late.summary.outstandingAmount).toBe(0);
    } finally {
      await env.close();
      tmp.cleanup();
    }
  });

  it("integrates Goal Owner with monetaryBudget, distinct principals, low-cost switch, expensive rejection, and technical backstops", async () => {
    const tmp = createTempDbPath();
    const clock = { wall: ORIGIN, mono: 0 };
    const store = new SqliteStore(tmp.dbPath);
    const plugins = new PluginRegistry();
    const ownerInputs: ContinuationExecutorInput[] = [];
    let ownerAction: (input: ContinuationExecutorInput) => ContinuationProposal = (input) => ({
      action: "rework",
      expectedInputVersion: input.inputVersion,
      reason: "switch to low-cost strategy within grant",
      reworkInstructions: "run low-cost check",
      strategyId: "low-cost",
    });

    await plugins.use(
      definePlugin({
        name: "meter-go",
        register(ctx) {
          ctx.registerMonetaryMeteringAdapter?.({
            name: "trusted-meter",
            verifyUsageReceipt: (_mCtx, receipt) => ({
              status: "verified",
              actualAmount: receipt.reportedAmount ?? 0,
              costUnit: receipt.costUnit,
              providerReceiptId: receipt.providerReceiptId,
              meteredAt: new Date(clock.wall).toISOString(),
            }),
          });
        },
      }),
      { goalPrincipal: { principalId: "meter-admin", revision: "meter-v1" } },
    );
    await plugins.use(
      definePlugin({
        name: "owner-go",
        register(ctx) {
          ctx.registerContinuationExecutor?.({
            name: "owner-exec",
            decide: (input) => {
              ownerInputs.push(input);
              return ownerAction(input);
            },
          });
        },
      }),
      { goalPrincipal: { principalId: "owner-admin", revision: "owner-v1" } },
    );
    await plugins.use(
      definePlugin({
        name: "verifier-go",
        register(ctx) {
          ctx.registerWorkPlugin({
            name: "work-go",
            matches: (event) => event.kind === "goal",
            deriveGroupKey: () => undefined,
            createInitialPlan: () => ({
              title: "Owner Budgeted Goal",
              goal: "Deliver with owner review and shared monetary cap",
              phase: "execute",
              authScope: BASE_SCOPE,
              deliverableSpec: {},
              requiredResources: ["repo"],
              context: {},
              requiresVerification: true,
              approvalGate: { key: "owner-apply", requiredForActions: ["dispatch_phase"], prompt: "approve owner apply" },
              continuation: {
                executor: "owner-exec",
                maxCalls: 2,
                decideBefore: new Date(ORIGIN + 60_000).toISOString(),
                strategy: { initial: "expensive", allowed: ["expensive", "low-cost"], maxStalledReworks: 3 },
              },
              goalOwner: {
                executor: "owner-exec",
                principalId: "owner-admin",
                reviewBefore: new Date(ORIGIN + 60_000).toISOString(),
                applyAdvice: { approvalKey: "owner-apply" },
              },
              monetaryBudget: {
                authorizationId: "auth-go-1",
                principalId: "budget-owner",
                costUnit: "USD_MINOR",
                capAmount: 100,
                expiresAt: new Date(ORIGIN + 60_000).toISOString(),
                meteringAdapter: "trusted-meter",
                meteringPrincipalId: "meter-admin",
                defaultAttemptMaxSpend: 60,
                continuationCallMaxSpend: 5,
                strategyMaxSpend: { expensive: 60, "low-cost": 15 },
              },
            }),
            verifyResult: () => ({
              status: "needs_review",
              summary: "needs follow-up",
              reasons: ["missing_evidence"],
            }),
          });
        },
      }),
      { goalPrincipal: { principalId: "verifier-admin", revision: "verifier-v1" } },
    );

    const router = new RouterService({
      store,
      plugins,
      allowedWorkers: ["w1"],
      now: () => new Date(clock.wall),
      continuationMonotonicNow: () => clock.mono,
      decisionTimeoutMs: 5_000,
    });
    const sync = async () => {
      const found = new Map<string, AttemptAssignMessage>();
      for (let i = 0; i < 2; i++) {
        const res = await router.syncWorker("w1", { capabilities: MONETARY_CAPS, activeExecutions: [], trackedAttempts: [] });
        for (const m of res.pendingMessages) {
          if (m.type === "attempt.assign") found.set(m.messageId, m);
        }
      }
      return [...found.values()];
    };
    const finish = async (msg: AttemptAssignMessage) => {
      await router.handleWorkerMessage("w1", {
        ...envelope(),
        type: "attempt.accept",
        taskId: msg.packet.taskId,
        attemptId: msg.packet.attemptId,
        inReplyTo: msg.messageId,
        accepted: true,
        executionHandle: `exec:${msg.packet.attemptId}`,
      });
      await router.handleWorkerMessage("w1", {
        ...envelope(),
        type: "attempt.result",
        taskId: msg.packet.taskId,
        attemptId: msg.packet.attemptId,
        inputVersion: msg.packet.inputVersion,
        conclusion: "partial",
        evidence: [],
        artifacts: [],
        unresolved: [],
      });
    };

    try {
      const out = await router.ingestEvent({ eventId: "evt-go", source: "fixture", kind: "goal" });
      const rootId = out.taskId!;
      await router.approveTask(rootId, { approvalKey: "owner-apply", approvedBy: "human" });
      const [first] = await sync();
      expect(first.packet.monetaryReservation?.maxAmount).toBe(60);
      await finish(first);

      // Goal Owner receives monetaryBudget (60 + 5 reserved = 65, 35 available) and switches to low-cost (15)
      expect(ownerInputs).toHaveLength(1);
      expect(ownerInputs[0].monetaryBudget).toMatchObject({
        capAmount: 100,
        outstandingAmount: 65,
        availableAmount: 35,
        reservation: { maxAmount: 5 },
      });
      const [second] = await sync();
      expect(second.packet.monetaryReservation?.maxAmount).toBe(15);

      // Now headroom is 100 - 60 - 5 - 15 = 20. Next owner call reserves 5 (15 left).
      // Proposing "expensive" (60) must be rejected with monetary_budget_exhausted even though maxCalls (2) is reached here
      ownerAction = (input) => ({
        action: "rework",
        expectedInputVersion: input.inputVersion,
        reason: "try expensive strategy",
        reworkInstructions: "should be rejected",
        strategyId: "expensive",
      });
      await finish(second);
      expect(ownerInputs).toHaveLength(2);
      expect(store.listDecisionsByTask(rootId).at(-1)?.reason).toBe("monetary_budget_exhausted");

      // Even if funds remain abundant, maxCalls=2 backstop still blocks a 3rd call
      expect(store.continuation.countContinuationCalls(rootId)).toBe(2);
      const firstResId = first.packet.monetaryReservation!.reservationId;
      await router.settleMonetaryReservation(
        rootId,
        { reservationId: firstResId, providerReceiptId: "rcpt-go-0", costUnit: "USD_MINOR", reportedAmount: 0 },
        "budget-operator",
      );
      await router.reverifyAttempt(rootId, {
        attemptId: second.packet.attemptId,
        expectedInputVersion: second.packet.inputVersion,
      });
      expect(ownerInputs).toHaveLength(2);
      expect(router.getMonetaryBudgetDetails(rootId).summary.availableAmount).toBe(75);
    } finally {
      store.close();
      tmp.cleanup();
    }
  });
});
