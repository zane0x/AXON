import crypto from "node:crypto";
import { describe, expect, it } from "vitest";
import {
  HttpWsServer,
  PluginRegistry,
  RouterAuthError,
  RouterConflictError,
  RouterService,
  SqliteStore,
} from "../src/core/index.js";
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
      expect(await env.sync("w1", LEGACY_CAPS)).toHaveLength(0);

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

      // Re-syncing directly (no transport) while DISPATCHING must NOT redispatch/re-expose an already exposed monetary assignment
      const replay = await env.router.syncWorker("w1", { capabilities: MONETARY_CAPS, activeExecutions: [], trackedAttempts: [] });
      expect(replay.pendingMessages.filter((m) => m.type === "attempt.assign")).toHaveLength(0);
      expect(
        env.router.getMonetaryReservationOutcome(rootId, firstMsg.packet.monetaryReservation!.reservationId).reservation,
      ).toMatchObject({ status: "reserved", exposed: true, reservedAmount: 60 });

      await env.acceptAndComplete(firstMsg, "w1");
      expect(env.router.getMonetaryBudgetDetails(rootId).summary).toMatchObject({
        actualAmount: 0,
        outstandingAmount: 60,
        availableAmount: 40,
        reconcilePendingCount: 1,
      });
      const childView = env.router.describeChildWork(rootId).childPlans?.[0].children ?? [];
      const blockedChild = childView.find((c: { taskId: string }) => c.taskId !== firstMsg.packet.taskId);
      expect(blockedChild?.blockers).toContain("monetary_budget_exhausted");
      expect(await env.sync("w1")).toHaveLength(0);
      expect(await env.sync("w2")).toHaveLength(0);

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

  it("enforces internal protected operator identity across all accounting mutations", async () => {
    const tmp = createTempDbPath();
    const env = await createEnv(tmp.dbPath);
    try {
      const rootId = await env.admit("evt-op-auth");
      const [msg] = await env.sync("w1");
      const resId = msg.packet.monetaryReservation!.reservationId;

      expect(() => env.router.configureMonetaryBudgetOperator("w1")).toThrow();
      expect(() =>
        env.router.reviseMonetaryAuthorization(
          rootId,
          {
            idempotencyKey: "rev-unauth",
            expectedVersion: 1,
            authorizationId: "auth-v2",
            principalId: "budget-owner",
            costUnit: "USD_MINOR",
            capAmount: 200,
            expiresAt: new Date(ORIGIN + 7_200_000).toISOString(),
            meteringAdapter: "trusted-meter",
            meteringPrincipalId: "meter-admin",
            defaultAttemptMaxSpend: 60,
            reason: "unauthorized attempt",
          },
          "wrong-actor",
        ),
      ).toThrow(RouterAuthError);
      expect(() =>
        env.router.revokeMonetaryAuthorization(
          rootId,
          { idempotencyKey: "revk-unauth", expectedVersion: 1, reason: "no", decisionRef: "dec-no" },
          "w1",
        ),
      ).toThrow(RouterAuthError);
      await expect(
        env.router.settleMonetaryReservation(
          rootId,
          { reservationId: resId, providerReceiptId: "rcpt-unauth", costUnit: "USD_MINOR", reportedAmount: 10 },
          "meter-admin",
        ),
      ).rejects.toThrow(RouterAuthError);
      await expect(env.router.reconcileMonetaryReservation(rootId, resId, "")).rejects.toThrow(RouterAuthError);
    } finally {
      await env.close();
      tmp.cleanup();
    }
  });

  it("preserves outstanding usage across disconnect and restart, commits reconcile_pending when meter is missing, and reconciles lost receipts", async () => {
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

      const dup = await env.router.ingestEvent({ eventId: "evt-restart", source: "fixture", kind: "goal" });
      expect(dup.duplicate).toBe(true);

      // Reopen without meter: settleMonetaryReservation MUST durably commit reconcile_pending before throwing!
      await env.close();
      env = await createEnv(tmp.dbPath, { registerMeter: false });
      await expect(
        env.router.settleMonetaryReservation(
          rootId,
          { reservationId, providerReceiptId: "rcpt-no-meter", costUnit: "USD_MINOR", reportedAmount: 10 },
          "budget-operator",
        ),
      ).rejects.toThrow(/monetary_meter_missing/);
      expect(env.router.getMonetaryReservationOutcome(rootId, reservationId).reservation.status).toBe("reconcile_pending");

      // Reopen with meter and reconcile indeterminate -> settled
      await env.close();
      env = await createEnv(tmp.dbPath, { readReceipt: () => postedReceipt });
      await env.router.startupRecovery();
      expect(env.router.getMonetaryBudgetDetails(rootId).summary).toMatchObject({
        actualAmount: 0,
        outstandingAmount: 60,
        reconcilePendingCount: 1,
      });

      const indet = await env.router.reconcileMonetaryReservation(rootId, reservationId, "budget-operator");
      expect(indet.outcome).toBe("indeterminate");
      expect(indet.summary.outstandingAmount).toBe(60);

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

  it("handles versioned revisions, rejects terminal revisions, currency mismatch, missing meters, and wall-clock rollback", async () => {
    const tmp = createTempDbPath();
    const clock = { wall: ORIGIN, mono: 0 };
    let env = await createEnv(tmp.dbPath, { clock });
    try {
      const rootId = await env.admit("evt-auth-lifecycle");
      const [msg] = await env.sync("w1");
      await env.acceptAndComplete(msg, "w1");
      await env.router.settleMonetaryReservation(
        rootId,
        {
          reservationId: msg.packet.monetaryReservation!.reservationId,
          providerReceiptId: "rcpt-v1",
          costUnit: "USD_MINOR",
          reportedAmount: 20,
        },
        "budget-operator",
      );

      // Task is now COMPLETED -> revision must be rejected
      expect(() =>
        env.router.reviseMonetaryAuthorization(
          rootId,
          {
            idempotencyKey: "rev-terminal",
            expectedVersion: 1,
            authorizationId: "auth-v2",
            principalId: "budget-owner",
            costUnit: "USD_MINOR",
            capAmount: 200,
            expiresAt: new Date(ORIGIN + 7_200_000).toISOString(),
            meteringAdapter: "trusted-meter",
            meteringPrincipalId: "meter-admin",
            defaultAttemptMaxSpend: 60,
            reason: "should fail on terminal task",
          },
          "budget-operator",
        ),
      ).toThrow(/terminal task/);

      // Fresh open task for revision + currency + clock rollback + revoke checks
      const openId = await env.admit("evt-open-revise");
      expect(() =>
        env.router.reviseMonetaryAuthorization(
          openId,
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

      const revised = env.router.reviseMonetaryAuthorization(
        openId,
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
      // w1 was already online, so openId's initial 60-unit reservation is preserved across revision (150 - 60 = 90)
      expect(revised.summary).toMatchObject({ actualAmount: 0, outstandingAmount: 60, availableAmount: 90 });

      // Observe expiry, roll wall clock back -> still expired
      clock.wall = ORIGIN + 15_000;
      expect(env.router.getMonetaryBudgetDetails(openId).summary.blockers).toContain("monetary_authorization_expired");
      clock.wall = ORIGIN + 1_000;
      expect(env.router.getMonetaryBudgetDetails(openId).summary.blockers).toContain("monetary_authorization_expired");

      // Revoke blocks spending permanently
      const revoked = env.router.revokeMonetaryAuthorization(
        openId,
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
          openId,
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

  it("retains structured incoming evidence on conflicts, deduplicates replays, records late settlements and overruns, and preserves same-unit totals", async () => {
    const tmp = createTempDbPath();
    const clock = { wall: ORIGIN, mono: 0 };
    let meterCurrency = "USD_MINOR";
    const children: ChildTaskSpec[] = [
      {
        key: "c1",
        title: "C1",
        goal: "C1",
        phase: "execute",
        authScope: BASE_SCOPE,
        deliverableSpec: {},
        monetaryMaxSpend: { costUnit: "USD_MINOR", maxAmount: 30 },
      },
      {
        key: "c2",
        title: "C2",
        goal: "C2",
        phase: "execute",
        authScope: BASE_SCOPE,
        deliverableSpec: {},
        monetaryMaxSpend: { costUnit: "USD_MINOR", maxAmount: 20 },
      },
    ];
    const env = await createEnv(tmp.dbPath, {
      clock,
      children,
      monetaryBudget: {
        ...defaultBudget(),
        capAmount: 100,
        expiresAt: new Date(ORIGIN + 10_000).toISOString(),
      },
      verifyReceipt: (_ctx, receipt) => ({
        status: "verified",
        actualAmount: receipt.reportedAmount ?? 0,
        costUnit: meterCurrency,
        providerReceiptId: receipt.providerReceiptId,
        meteredAt: new Date(clock.wall).toISOString(),
      }),
    });
    try {
      const rootId = await env.admit("evt-conflicts");
      const batch = await env.sync("w1");
      expect(batch).toHaveLength(2);
      const r1 = batch.find((m) => m.packet.monetaryReservation?.maxAmount === 30)!.packet.monetaryReservation!.reservationId;
      const r2 = batch.find((m) => m.packet.monetaryReservation?.maxAmount === 20)!.packet.monetaryReservation!.reservationId;

      // Request-level currency mismatch rejects cleanly without poisoning envelope
      await expect(
        env.router.settleMonetaryReservation(
          rootId,
          { reservationId: r1, providerReceiptId: "rcpt-bad-req", costUnit: "EUR_MINOR", reportedAmount: 10 },
          "budget-operator",
        ),
      ).rejects.toThrow(/monetary_currency_mismatch/);
      expect(env.router.getMonetaryBudgetDetails(rootId).conflicts).toHaveLength(0);

      // Advance past expiry; late settlement on r1 records real charge (25) with lateAfterExpiry=true
      clock.wall = ORIGIN + 20_000;
      const late = await env.router.settleMonetaryReservation(
        rootId,
        { reservationId: r1, providerReceiptId: "rcpt-late", costUnit: "USD_MINOR", reportedAmount: 25 },
        "budget-operator",
      );
      expect(late.outcome).toBe("settled");
      expect(late.reservation.lateAfterExpiry).toBe(true);
      expect(late.summary.actualAmount).toBe(25);

      // Exact duplicate receipt returns duplicate without double-charging
      const dup = await env.router.settleMonetaryReservation(
        rootId,
        { reservationId: r1, providerReceiptId: "rcpt-late", costUnit: "USD_MINOR", reportedAmount: 25 },
        "budget-operator",
      );
      expect(dup.outcome).toBe("duplicate");
      expect(dup.summary.actualAmount).toBe(25);

      // Conflicting receipt stores structured incomingAmount/incomingCostUnit/incomingMeteredAt and deduplicates replay
      const conf1 = await env.router.settleMonetaryReservation(
        rootId,
        { reservationId: r1, providerReceiptId: "rcpt-late", costUnit: "USD_MINOR", reportedAmount: 99 },
        "budget-operator",
      );
      const conf2 = await env.router.settleMonetaryReservation(
        rootId,
        { reservationId: r1, providerReceiptId: "rcpt-late", costUnit: "USD_MINOR", reportedAmount: 99 },
        "budget-operator",
      );
      expect(conf1.outcome).toBe("conflict");
      expect(conf1.conflict).toMatchObject({
        kind: "conflicting_receipt",
        incomingAmount: 99,
        incomingCostUnit: "USD_MINOR",
      });
      expect(conf2.conflict?.conflictId).toBe(conf1.conflict?.conflictId);
      expect(env.router.getMonetaryBudgetDetails(rootId).conflicts).toHaveLength(1);
      expect(conf1.summary.actualAmount).toBe(25);

      // Trusted-meter currency mismatch on r2 records structured EUR evidence WITHOUT polluting USD actualAmount
      meterCurrency = "EUR_MINOR";
      const currMismatch = await env.router.settleMonetaryReservation(
        rootId,
        { reservationId: r2, providerReceiptId: "rcpt-eur", costUnit: "USD_MINOR", reportedAmount: 17 },
        "budget-operator",
      );
      expect(currMismatch.outcome).toBe("conflict");
      expect(currMismatch.conflict).toMatchObject({
        kind: "currency_mismatch",
        incomingAmount: 17,
        incomingCostUnit: "EUR_MINOR",
      });
      expect(currMismatch.summary.actualAmount).toBe(25);

      // Provider overrun on r2 retains full real charge (45) and blocks further spending
      meterCurrency = "USD_MINOR";
      const overrun = await env.router.settleMonetaryReservation(
        rootId,
        { reservationId: r2, providerReceiptId: "rcpt-over", costUnit: "USD_MINOR", reportedAmount: 45 },
        "budget-operator",
      );
      expect(overrun.outcome).toBe("settled_overrun");
      expect(overrun.reservation.actualAmount).toBe(45);
      expect(overrun.reservation.overrunAmount).toBe(25);
      expect(overrun.summary.actualAmount).toBe(70);
      expect(overrun.summary.availableAmount).toBe(0);
      expect(overrun.summary.blockers).toContain("monetary_conflict_unresolved");
      expect(overrun.summary.recovery?.action.kind).toBe("resolve_monetary_conflict");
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

      clock.mono = 12_000;
      clock.wall = ORIGIN - 5_000;
      expect(env.router.getMonetaryBudgetDetails(rootId).summary.blockers).toContain("monetary_authorization_expired");

      const revoked = env.router.revokeMonetaryAuthorization(
        rootId,
        { idempotencyKey: "rev-unexposed", expectedVersion: 1, reason: "stop spending", decisionRef: "dec-stop" },
        "budget-operator",
      );
      expect(revoked.authorization.status).toBe("revoked");
      expect(env.router.getMonetaryReservationOutcome(rootId, unexposedRes.reservationId).reservation.status).toBe(
        "cancelled_unexposed",
      );

      // Verified receipt reported for a cancelled_unexposed reservation preserves structured conflict evidence
      const ghost = await env.router.settleMonetaryReservation(
        rootId,
        {
          reservationId: unexposedRes.reservationId,
          providerReceiptId: "rcpt-ghost",
          costUnit: "USD_MINOR",
          reportedAmount: 12,
        },
        "budget-operator",
      );
      expect(ghost.outcome).toBe("conflict");
      expect(ghost.conflict).toMatchObject({
        kind: "conflicting_receipt",
        incomingAmount: 12,
        incomingCostUnit: "USD_MINOR",
      });
      expect(ghost.summary.actualAmount).toBe(0);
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

      expect(seenInputs).toHaveLength(1);
      expect(seenInputs[0].monetaryBudget).toMatchObject({
        capAmount: 100,
        outstandingAmount: 65,
        availableAmount: 35,
        reservation: { maxAmount: 5 },
      });

      const [second] = await env.sync("w1");
      expect(second.packet.monetaryReservation?.maxAmount).toBe(15);

      await env.acceptAndComplete(second, "w1", "totally different wording from worker");
      expect(seenInputs).toHaveLength(2);
      const [third] = await env.sync("w1");
      expect(third.packet.monetaryReservation?.maxAmount).toBe(15);

      const firstResId = first.packet.monetaryReservation!.reservationId;
      await env.router.settleMonetaryReservation(
        rootId,
        { reservationId: firstResId, providerReceiptId: "rcpt-first-20", costUnit: "USD_MINOR", reportedAmount: 20 },
        "budget-operator",
      );

      await env.acceptAndComplete(third, "w1", "renamed prose cannot restart a stalled loop");
      expect(seenInputs).toHaveLength(2);
      expect(env.store.listDecisionsByTask(rootId).at(-1)?.reason).toBe("continuation_no_progress");
      expect(
        env.router.getMonetaryBudgetDetails(rootId).reservations.filter((r) => r.operationKind === "continuation_call"),
      ).toHaveLength(2);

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
      expect(
        env.router.getMonetaryBudgetDetails(rootId).reservations.filter((r) => r.operationKind === "continuation_call"),
      ).toHaveLength(3);
    } finally {
      await env.close();
      tmp.cleanup();
    }
  });

  it("enforces dedicated operator auth on HTTP routes, removes broad external reservation endpoint, and rejects unsupported Worker SDK contracts", async () => {
    const tmp = createTempDbPath();
    const env = await createEnv(tmp.dbPath, { withServer: true });
    try {
      const rootId = await env.admit("evt-http");
      const [msg] = await env.sync("w1");
      const resId = msg.packet.monetaryReservation!.reservationId;

      const unauth = await fetch(`${env.url}/api/v1/monetary-budget/tasks/${rootId}`, {
        headers: { authorization: `Bearer ${ROUTER_TOKEN}` },
      });
      expect(unauth.status).toBe(401);

      const details = await env.opApi(`monetary-budget/tasks/${rootId}`);
      expect(details.status).toBe(200);
      expect(details.cacheControl).toBe("no-store");
      expect(details.body.summary).toMatchObject({ capAmount: 100, costUnit: "USD_MINOR" });

      // Caller-minted external_operation reservation endpoint is intentionally omitted in this slice
      const removedRoute = await env.opApi(`monetary-budget/tasks/${rootId}/reservations`, {
        operationId: "http-op-1",
        taskId: rootId,
        costUnit: "USD_MINOR",
        maxAmount: 40,
        providerEnforceableCap: true,
      });
      expect(removedRoute.status).toBe(404);

      const settle = await env.opApi(`monetary-budget/tasks/${rootId}/settlements`, {
        reservationId: resId,
        providerReceiptId: "http-rcpt-1",
        costUnit: "USD_MINOR",
        reportedAmount: 15,
      });
      expect(settle.status).toBe(200);
      expect(settle.body.outcome).toBe("settled");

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
      (client as any).enqueueReliable = async (m: any) => {
        sent.push(m);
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

  it("leaves unconfigured goals unchanged and rejects child plan currency mismatch", async () => {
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

    const tmp2 = createTempDbPath();
    const env2 = await createEnv(tmp2.dbPath, {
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
      const rootId = await env2.admit("evt-bad-child-currency");
      const decision = env2.store.listDecisionsByTask(rootId).at(-1);
      expect(decision?.status).toBe("rejected");
      expect(decision?.reason).toBe("invalid_child_plan");
      expect(decision?.error).toMatch(/monetary_currency_mismatch/);
      expect(env2.store.listChildSlots(rootId, 1)).toHaveLength(0);
    } finally {
      await env2.close();
      tmp2.cleanup();
    }
  });

  it("integrates Goal Owner with monetaryBudget, fails closed on unsupported arbitration callback, and honors technical backstops", async () => {
    const tmp = createTempDbPath();
    const clock = { wall: ORIGIN, mono: 0 };
    const store = new SqliteStore(tmp.dbPath);
    const plugins = new PluginRegistry();
    const ownerInputs: ContinuationExecutorInput[] = [];
    let arbiterCalled = 0;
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
        name: "arbiter-go",
        register(ctx) {
          ctx.registerGoalArbiter?.({
            name: "arb-go",
            decide: () => {
              arbiterCalled++;
              return { disposition: "unresolved", reason: "must not be called" };
            },
          });
        },
      }),
      { goalPrincipal: { principalId: "arbiter-admin", revision: "arb-v1" } },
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
                maxCalls: 3,
                decideBefore: new Date(ORIGIN + 60_000).toISOString(),
                strategy: { initial: "expensive", allowed: ["expensive", "low-cost"], maxStalledReworks: 3 },
              },
              goalOwner: {
                executor: "owner-exec",
                principalId: "owner-admin",
                reviewBefore: new Date(ORIGIN + 60_000).toISOString(),
                applyAdvice: { approvalKey: "owner-apply" },
                arbitration: { arbiter: "arb-go", principalId: "arbiter-admin" },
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
    router.configureMonetaryBudgetOperator("budget-operator");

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
    const finish = async (msg: AttemptAssignMessage, evidence: any[] = []) => {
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
        evidence,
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

      // Submitting counterevidence triggers goal_arbitration, which MUST fail closed without invoking arbiter
      ownerAction = (input) => ({
        action: "rework",
        expectedInputVersion: input.inputVersion,
        reason: "dispute with counterevidence",
        reworkInstructions: "should trigger arbitration fail-closed",
        strategyId: "low-cost",
        counterevidence: { statement: "evidence disputes finding", evidenceIds: ["ev-1"] },
      });
      await finish(second, [{ id: "ev-1", kind: "log", source: "fixture", excerpt: "detail" }]);
      expect(arbiterCalled).toBe(0);
      expect(store.listDecisionsByTask(rootId).at(-1)?.reason).toBe("monetary_callback_not_supported");

      // Settle first attempt at 0; funds are abundant (75 available), verify operator settlement works with exact actorId
      await router.settleMonetaryReservation(
        rootId,
        { reservationId: first.packet.monetaryReservation!.reservationId, providerReceiptId: "rcpt-go-0", costUnit: "USD_MINOR", reportedAmount: 0 },
        "budget-operator",
      );
      expect(router.getMonetaryBudgetDetails(rootId).summary.availableAmount).toBe(75);
    } finally {
      store.close();
      tmp.cleanup();
    }
  });
});
