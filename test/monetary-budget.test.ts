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
import {
  MONETARY_MAX_RECEIPTS_PER_RESERVATION,
  monetarySha256,
  type AttemptAssignMessage,
  type MonetaryUsageReceiptInput,
  type MonetaryUsageVerificationResult,
  type WorkerCapabilities,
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
  allowedWorkers?: string[];
  verifierPrincipal?: { principalId: string; revision: string } | null;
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
                    final: true,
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
    opts.verifierPrincipal === null
      ? undefined
      : { goalPrincipal: opts.verifierPrincipal ?? { principalId: "verifier-admin", revision: "verifier-v1" } },
  );

  const router = new RouterService({
    store,
    plugins,
    allowedWorkers: opts.allowedWorkers ?? ["w1", "w2"],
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
    const payload = { capabilities: caps, activeExecutions: [], trackedAttempts: [] };
    for (let i = 0; i < 2; i++) {
      let pendingMessages: AttemptAssignMessage[];
      if (url) {
        const httpRes = await fetch(`${url}/api/v1/workers/${encodeURIComponent(workerId)}/sync`, {
          method: "POST",
          headers: {
            authorization: `Bearer ${ROUTER_TOKEN}`,
            "content-type": "application/json",
          },
          body: JSON.stringify(payload),
        });
        expect(httpRes.status).toBe(200);
        const body = (await httpRes.json()) as { pendingMessages: Array<{ type: string; messageId: string }> };
        pendingMessages = body.pendingMessages.filter((m): m is AttemptAssignMessage => m.type === "attempt.assign");
      } else {
        const res = await router.syncWorker(workerId, payload);
        pendingMessages = res.pendingMessages.filter((m): m is AttemptAssignMessage => m.type === "attempt.assign");
      }
      for (const m of pendingMessages) {
        found.set(m.messageId, m);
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
      await env.acceptAndComplete(msg, "w1");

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
        final: true,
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
        final: true,
      }),
    });
    try {
      const rootId = await env.admit("evt-conflicts");
      const batch = await env.sync("w1");
      expect(batch).toHaveLength(2);
      // Mark both attempts terminally completed before settling final receipts
      for (const m of batch) {
        await env.acceptAndComplete(m, "w1");
      }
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
      await env.acceptAndComplete(msg, "w1");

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
              final: true,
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

  it("enforces settlement finality: keeps partial/live receipts outstanding, rejects unexposed receipts, and settles only with final evidence after closure", async () => {
    const tmp = createTempDbPath();
    let isFinal = false;
    const children: ChildTaskSpec[] = [
      {
        key: "child-1",
        title: "C1",
        goal: "C1",
        phase: "execute",
        authScope: BASE_SCOPE,
        deliverableSpec: {},
        monetaryMaxSpend: { costUnit: "USD_MINOR", maxAmount: 60 },
      },
      {
        key: "child-2",
        title: "C2",
        goal: "C2",
        phase: "execute",
        authScope: BASE_SCOPE,
        deliverableSpec: {},
        monetaryMaxSpend: { costUnit: "USD_MINOR", maxAmount: 60 },
      },
    ];
    const env = await createEnv(tmp.dbPath, {
      children,
      verifyReceipt: (_ctx, receipt) => ({
        status: "verified",
        actualAmount: receipt.reportedAmount ?? 0,
        costUnit: receipt.costUnit,
        providerReceiptId: receipt.providerReceiptId,
        meteredAt: new Date(ORIGIN + 1000).toISOString(),
        final: isFinal,
      }),
    });
    try {
      const rootId = await env.admit("evt-finality");
      const [first] = await env.sync("w1");
      const r1 = first.packet.monetaryReservation!.reservationId;
      // Accept so attempt is RUNNING (live)
      await env.router.handleWorkerMessage("w1", {
        ...envelope(),
        type: "attempt.accept",
        taskId: first.packet.taskId,
        attemptId: first.packet.attemptId,
        inReplyTo: first.messageId,
        accepted: true,
        executionHandle: `exec:${first.packet.attemptId}`,
      });

      // Provisional (final: false) receipt of 30 while live keeps full 60 outstanding; second 60-unit child stays blocked
      const prov = await env.router.settleMonetaryReservation(
        rootId,
        { reservationId: r1, providerReceiptId: "rcpt-partial-30", costUnit: "USD_MINOR", reportedAmount: 30 },
        "budget-operator",
      );
      expect(prov.outcome).toBe("provisional");
      expect(prov.reservation).toMatchObject({ status: "reserved", provisionalAmount: 30, provisionalReceiptId: "rcpt-partial-30" });
      expect(prov.summary).toMatchObject({ actualAmount: 0, outstandingAmount: 60, availableAmount: 40 });
      expect(await env.sync("w2")).toHaveLength(0);

      // After child-1 reaches terminal COMPLETED, child-2 stays blocked until final: true settlement arrives
      await env.router.handleWorkerMessage("w1", {
        ...envelope(),
        type: "attempt.result",
        taskId: first.packet.taskId,
        attemptId: first.packet.attemptId,
        inputVersion: first.packet.inputVersion,
        conclusion: "done",
        evidence: [],
        artifacts: [],
        unresolved: [],
      });
      expect(env.store.getAttempt(first.packet.attemptId)?.status).toBe("COMPLETED");
      expect([...(await env.sync("w1")), ...(await env.sync("w2"))]).toHaveLength(0);
      expect(env.router.getMonetaryBudgetDetails(rootId).summary).toMatchObject({ actualAmount: 0, outstandingAmount: 60 });

      isFinal = true;
      const settledFinal = await env.router.settleMonetaryReservation(
        rootId,
        { reservationId: r1, providerReceiptId: "rcpt-final-30", costUnit: "USD_MINOR", reportedAmount: 30 },
        "budget-operator",
      );
      expect(settledFinal.outcome).toBe("settled");
      expect(settledFinal.summary).toMatchObject({ actualAmount: 30, outstandingAmount: 0, availableAmount: 70 });

      const secondEntries = [
        ...(await env.sync("w1")).map((msg) => ({ workerId: "w1", msg })),
        ...(await env.sync("w2")).map((msg) => ({ workerId: "w2", msg })),
      ];
      expect(secondEntries).toHaveLength(1);
      const { workerId: secondWorker, msg: second } = secondEntries[0];
      expect(second.packet.monetaryReservation?.maxAmount).toBe(60);

      // Even a final: true receipt while child-2 attempt is RUNNING fails closed as non-releasing conflict
      const r2 = second.packet.monetaryReservation!.reservationId;
      await env.router.handleWorkerMessage(secondWorker, {
        ...envelope(),
        type: "attempt.accept",
        taskId: second.packet.taskId,
        attemptId: second.packet.attemptId,
        inReplyTo: second.messageId,
        accepted: true,
        executionHandle: `exec:${second.packet.attemptId}`,
      });
      const liveFinal = await env.router.settleMonetaryReservation(
        rootId,
        { reservationId: r2, providerReceiptId: "rcpt-live-final", costUnit: "USD_MINOR", reportedAmount: 30 },
        "budget-operator",
      );
      expect(liveFinal.outcome).toBe("conflict");
      expect(liveFinal.conflict?.detail).toMatch(/RUNNING/);
      expect(liveFinal.summary).toMatchObject({ actualAmount: 30, outstandingAmount: 60 });

      // UNKNOWN outcome without final settlement evidence preserves full 60 outstanding (even with provisional receipt)
      const tmpUnknown = createTempDbPath();
      const clockUnknown = { wall: ORIGIN, mono: 0 };
      let unknownFinal = false;
      const envUnknown = await createEnv(tmpUnknown.dbPath, {
        clock: clockUnknown,
        children,
        verifyReceipt: (_ctx, receipt) => ({
          status: "verified",
          actualAmount: receipt.reportedAmount ?? 0,
          costUnit: receipt.costUnit,
          providerReceiptId: receipt.providerReceiptId,
          meteredAt: new Date(clockUnknown.wall).toISOString(),
          final: unknownFinal,
        }),
      });
      try {
        const unkRoot = await envUnknown.admit("evt-unknown-finality");
        const [unkFirst] = await envUnknown.sync("w1");
        const unkResId = unkFirst.packet.monetaryReservation!.reservationId;
        await envUnknown.router.handleWorkerMessage("w1", {
          ...envelope(),
          type: "attempt.accept",
          taskId: unkFirst.packet.taskId,
          attemptId: unkFirst.packet.attemptId,
          inReplyTo: unkFirst.messageId,
          accepted: true,
          executionHandle: `exec:${unkFirst.packet.attemptId}`,
        });
        // Heartbeat timeout -> NEEDS_RECONCILE, then reconcile timeout -> UNKNOWN
        clockUnknown.wall += envUnknown.router.heartbeatTimeoutMs + 1_000;
        await envUnknown.router.tickSupervisor();
        expect(envUnknown.store.getAttempt(unkFirst.packet.attemptId)?.status).toBe("NEEDS_RECONCILE");
        clockUnknown.wall += envUnknown.router.reconcileTimeoutMs + 1_000;
        await envUnknown.router.tickSupervisor();
        expect(envUnknown.store.getAttempt(unkFirst.packet.attemptId)?.status).toBe("UNKNOWN");
        expect(envUnknown.router.getMonetaryReservationOutcome(unkRoot, unkResId).reservation.status).toBe("reconcile_pending");
        expect(envUnknown.router.getMonetaryBudgetDetails(unkRoot).summary).toMatchObject({ actualAmount: 0, outstandingAmount: 60, availableAmount: 40 });
        expect([...(await envUnknown.sync("w1")), ...(await envUnknown.sync("w2"))]).toHaveLength(0);

        const unkProv = await envUnknown.router.settleMonetaryReservation(
          unkRoot,
          { reservationId: unkResId, providerReceiptId: "rcpt-unk-prov-30", costUnit: "USD_MINOR", reportedAmount: 30 },
          "budget-operator",
        );
        expect(unkProv.outcome).toBe("provisional");
        expect(unkProv.summary).toMatchObject({ actualAmount: 0, outstandingAmount: 60, availableAmount: 40 });
        expect([...(await envUnknown.sync("w1")), ...(await envUnknown.sync("w2"))]).toHaveLength(0);

        unknownFinal = true;
        const unkSettled = await envUnknown.router.settleMonetaryReservation(
          unkRoot,
          { reservationId: unkResId, providerReceiptId: "rcpt-unk-final-30", costUnit: "USD_MINOR", reportedAmount: 30 },
          "budget-operator",
        );
        expect(unkSettled.outcome).toBe("settled");
        expect(unkSettled.summary).toMatchObject({ actualAmount: 30, outstandingAmount: 0, availableAmount: 70 });
        const unkSecond = [...(await envUnknown.sync("w1")), ...(await envUnknown.sync("w2"))];
        expect(unkSecond).toHaveLength(1);
        expect(unkSecond[0].packet.monetaryReservation?.maxAmount).toBe(60);
      } finally {
        await envUnknown.close();
        tmpUnknown.cleanup();
      }

      // Receipt for a still-reserved, provably unexposed worker attempt is contradiction evidence (not ordinary settlement)
      const tmp2 = createTempDbPath();
      const env2 = await createEnv(tmp2.dbPath);
      try {
        const unexpRoot = await env2.admit("evt-unexposed-contradiction");
        env2.store.upsertWorker({
          workerId: "w1",
          runtime: "fixture",
          capabilitiesJson: JSON.stringify(MONETARY_CAPS),
          online: true,
          lastSeenAt: new Date(ORIGIN).toISOString(),
          updatedAt: new Date(ORIGIN).toISOString(),
        });
        env2.router.schedulePendingTasks();
        const unexpRes = env2.router.getMonetaryBudgetDetails(unexpRoot).reservations[0];
        expect(unexpRes).toMatchObject({ status: "reserved", exposed: false });
        const contradiction = await env2.router.settleMonetaryReservation(
          unexpRoot,
          { reservationId: unexpRes.reservationId, providerReceiptId: "rcpt-unexp", costUnit: "USD_MINOR", reportedAmount: 10 },
          "budget-operator",
        );
        expect(contradiction.outcome).toBe("conflict");
        expect(contradiction.conflict?.detail).toMatch(/unexposed/);
        expect(contradiction.summary.actualAmount).toBe(0);
      } finally {
        await env2.close();
        tmp2.cleanup();
      }
    } finally {
      await env.close();
      tmp.cleanup();
    }
  });

  it("enforces historical pinned operator/meter separation and fails closed when historical authorization is missing", async () => {
    const tmp = createTempDbPath();
    const clock = { wall: ORIGIN, mono: 0 };
    let store = new SqliteStore(tmp.dbPath);
    let plugins = new PluginRegistry();

    const registerMeter = async (name: string, principalId: string, revision: string) => {
      await plugins.use(
        definePlugin({
          name: `meter-${name}`,
          register(ctx) {
            ctx.registerMonetaryMeteringAdapter?.({
              name,
              verifyUsageReceipt: (_mCtx, receipt) => ({
                status: "verified",
                actualAmount: receipt.reportedAmount ?? 10,
                costUnit: receipt.costUnit,
                providerReceiptId: receipt.providerReceiptId,
                meteredAt: new Date(clock.wall).toISOString(),
                final: true,
              }),
            });
          },
        }),
        { goalPrincipal: { principalId, revision } },
      );
    };
    const registerWork = async () => {
      await plugins.use(
        definePlugin({
          name: "work-hist",
          register(ctx) {
            ctx.registerWorkPlugin({
              name: "work-hist",
              matches: () => true,
              deriveGroupKey: () => undefined,
              createInitialPlan: () => ({
                title: "Historical Auth Goal",
                goal: "Test historical operator separation",
                phase: "execute",
                authScope: BASE_SCOPE,
                deliverableSpec: {},
                requiredResources: ["repo"],
                context: {},
                monetaryBudget: {
                  authorizationId: "auth-hist-v1",
                  principalId: "budget-owner",
                  costUnit: "USD_MINOR",
                  capAmount: 100,
                  expiresAt: new Date(ORIGIN + 60_000).toISOString(),
                  meteringAdapter: "meter-a",
                  meteringPrincipalId: "meter-a-admin",
                  defaultAttemptMaxSpend: 40,
                },
              }),
              verifyResult: () => ({ status: "verified", summary: "ok", reasons: [] }),
            });
          },
        }),
        { goalPrincipal: { principalId: "verifier-admin", revision: "v1" } },
      );
    };

    try {
      await registerMeter("meter-a", "meter-a-admin", "rev-a1");
      await registerMeter("meter-b", "meter-b-admin", "rev-b1");
      await registerWork();
      let router = new RouterService({ store, plugins, allowedWorkers: ["w1"], now: () => new Date(clock.wall) });
      router.configureMonetaryBudgetOperator("budget-operator");

      const rootId = (await router.ingestEvent({ eventId: "evt-hist", source: "fixture", kind: "goal" })).taskId!;
      const syncOnce = async () => {
        const found = new Map<string, AttemptAssignMessage>();
        for (let i = 0; i < 2; i++) {
          const res = await router.syncWorker("w1", { capabilities: MONETARY_CAPS, activeExecutions: [], trackedAttempts: [] });
          for (const m of res.pendingMessages) {
            if (m.type === "attempt.assign") found.set(m.messageId, m);
          }
        }
        return [...found.values()];
      };
      const [msg] = await syncOnce();
      const v1ResId = msg.packet.monetaryReservation!.reservationId;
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
        conclusion: "done",
        evidence: [],
        artifacts: [],
        unresolved: [],
      });

      // Revise to v2 using meter-b while v1 reservation remains pinned to meter-a
      // (Re-open a fresh open goal? Actually task is COMPLETED, so test directly on an open task's reservation before completion!)
      const openRoot = (await router.ingestEvent({ eventId: "evt-hist-open", source: "fixture", kind: "goal" })).taskId!;
      const [openMsg] = await syncOnce();
      const openResId = openMsg.packet.monetaryReservation!.reservationId;
      router.reviseMonetaryAuthorization(
        openRoot,
        {
          idempotencyKey: "rev-to-meter-b",
          expectedVersion: 1,
          authorizationId: "auth-hist-v2",
          principalId: "budget-owner",
          costUnit: "USD_MINOR",
          capAmount: 120,
          expiresAt: new Date(ORIGIN + 120_000).toISOString(),
          meteringAdapter: "meter-b",
          meteringPrincipalId: "meter-b-admin",
          defaultAttemptMaxSpend: 40,
          reason: "rotate metering adapter",
        },
        "budget-operator",
      );

      // Restart Router with operator misconfigured to equal historical meter-a-admin
      store.close();
      store = new SqliteStore(tmp.dbPath);
      plugins = new PluginRegistry();
      await registerMeter("meter-a", "meter-a-admin", "rev-a1");
      await registerMeter("meter-b", "meter-b-admin", "rev-b1");
      await registerWork();
      router = new RouterService({ store, plugins, allowedWorkers: ["w1"], now: () => new Date(clock.wall) });
      router.configureMonetaryBudgetOperator("meter-a-admin");

      await expect(
        router.settleMonetaryReservation(
          openRoot,
          { reservationId: openResId, providerReceiptId: "rcpt-hist-bad-op", costUnit: "USD_MINOR", reportedAmount: 10 },
          "meter-a-admin",
        ),
      ).rejects.toThrow(RouterAuthError);

      // Delete pinned historical v1 row -> MUST fail closed (NO fallback to v2) and commit reconcile_pending
      store.close();
      store = new SqliteStore(tmp.dbPath);
      const rawDb = (store as any).db;
      rawDb.prepare("DELETE FROM monetary_authorizations WHERE root_task_id = ? AND version = 1").run(openRoot);
      plugins = new PluginRegistry();
      await registerMeter("meter-a", "meter-a-admin", "rev-a1");
      await registerMeter("meter-b", "meter-b-admin", "rev-b1");
      await registerWork();
      router = new RouterService({ store, plugins, allowedWorkers: ["w1"], now: () => new Date(clock.wall) });
      router.configureMonetaryBudgetOperator("budget-operator");

      await expect(
        router.settleMonetaryReservation(
          openRoot,
          { reservationId: openResId, providerReceiptId: "rcpt-hist-missing", costUnit: "USD_MINOR", reportedAmount: 10 },
          "budget-operator",
        ),
      ).rejects.toThrow(/monetary_authorization_missing/);
      expect(router.getMonetaryReservationOutcome(openRoot, openResId).reservation.status).toBe("reconcile_pending");
      // Keep rootId/v1ResId used to satisfy unused check
      expect(v1ResId).toBeTruthy();
      expect(rootId).toBeTruthy();
    } finally {
      store.close();
      tmp.cleanup();
    }
  });

  it("clamps continuation deadline to monetary authorization expiry and revalidates before invoking continuation callback", async () => {
    const tmp = createTempDbPath();
    const clock = { wall: ORIGIN, mono: 0 };
    let invoked = 0;
    const env = await createEnv(tmp.dbPath, {
      clock,
      monetaryBudget: {
        ...defaultBudget(),
        capAmount: 100,
        expiresAt: new Date(ORIGIN + 5_000).toISOString(),
        defaultAttemptMaxSpend: 40,
        continuationCallMaxSpend: 5,
      },
      continuation: {
        maxCalls: 3,
        decideBefore: new Date(ORIGIN + 60_000).toISOString(),
        executor: (input) => {
          invoked++;
          return { action: "noop", expectedInputVersion: input.inputVersion, reason: "done" };
        },
      },
    });
    try {
      const rootId = await env.admit("evt-cont-expiry");
      const [first] = await env.sync("w1");
      // Advance past monetary expiresAt (5_000) while continuation decideBefore (60_000) is still far ahead
      clock.wall = ORIGIN + 6_000;
      await env.acceptAndComplete(first, "w1");
      expect(invoked).toBe(0);
      expect(env.store.listDecisionsByTask(rootId).at(-1)?.reason).toBe("monetary_authorization_expired");

      // Also verify callback-entry revalidation blocks invocation when revoked right after reservation
      const tmp2 = createTempDbPath();
      const clock2 = { wall: ORIGIN, mono: 0 };
      let invoked2 = 0;
      const env2 = await createEnv(tmp2.dbPath, {
        clock: clock2,
        monetaryBudget: {
          ...defaultBudget(),
          capAmount: 100,
          expiresAt: new Date(ORIGIN + 60_000).toISOString(),
          defaultAttemptMaxSpend: 40,
          continuationCallMaxSpend: 5,
        },
        continuation: {
          maxCalls: 3,
          decideBefore: new Date(ORIGIN + 60_000).toISOString(),
          executor: (input) => {
            invoked2++;
            return { action: "noop", expectedInputVersion: input.inputVersion, reason: "must not run" };
          },
        },
      });
      try {
        const root2 = await env2.admit("evt-cont-entry-revoke");
        const [msg2] = await env2.sync("w1");
        const origInsert = env2.store.monetaryBudget.insertReservation.bind(env2.store.monetaryBudget);
        // Simulate revocation racing right between prepare commit and callback-entry check
        let raced = false;
        env2.store.monetaryBudget.insertReservation = (rec) => {
          origInsert(rec);
          if (rec.operationKind === "continuation_call" && !raced) {
            raced = true;
            env2.store.monetaryBudget.revokeAuthorization(root2, 1, {
              revokedAt: new Date(ORIGIN + 100).toISOString(),
              revokedBy: "budget-operator",
              revokeReason: "raced revoke",
              revokeDecisionRef: "dec-race",
              revokeIdempotencyKey: "revk-race",
              revokeRequestSha256: "0".repeat(64),
            });
          }
        };
        await env2.acceptAndComplete(msg2, "w1");
        expect(invoked2).toBe(0);
        expect(env2.store.listDecisionsByTask(root2).at(-1)?.reason).toBe("monetary_authorization_revoked");
        const contRes = env2.router
          .getMonetaryBudgetDetails(root2)
          .reservations.find((r) => r.operationKind === "continuation_call");
        expect(contRes?.status).toBe("reconcile_pending");
      } finally {
        await env2.close();
        tmp2.cleanup();
      }
    } finally {
      await env.close();
      tmp.cleanup();
    }
  });

  it("enforces cumulative nondecreasing verified usage across restart and binds finality in receiptSha256", async () => {
    const children: ChildTaskSpec[] = [
      {
        key: "child-1",
        title: "C1",
        goal: "C1",
        phase: "execute",
        authScope: BASE_SCOPE,
        deliverableSpec: {},
        monetaryMaxSpend: { costUnit: "USD_MINOR", maxAmount: 60 },
      },
      {
        key: "child-2",
        title: "C2",
        goal: "C2",
        phase: "execute",
        authScope: BASE_SCOPE,
        deliverableSpec: {},
        monetaryMaxSpend: { costUnit: "USD_MINOR", maxAmount: 60 },
      },
    ];
    const makeVerifier = (state: { final: boolean; meteredAt: string }) => (_ctx: MonetaryUsageVerificationContext, receipt: MonetaryUsageReceiptInput) => ({
      status: "verified" as const,
      actualAmount: receipt.reportedAmount ?? 0,
      costUnit: receipt.costUnit,
      providerReceiptId: receipt.providerReceiptId,
      meteredAt: state.meteredAt,
      final: state.final,
    });

    // Sub-case A: provisional 50 -> exact replay 50 -> regressive provisional 5 -> restart retains 50
    const tmpA = createTempDbPath();
    const stateA = { final: false, meteredAt: new Date(ORIGIN + 1_000).toISOString() };
    let envA = await createEnv(tmpA.dbPath, { children, verifyReceipt: makeVerifier(stateA) });
    try {
      const rootA = await envA.admit("evt-mono-a");
      const [firstA] = await envA.sync("w1");
      const resA = firstA.packet.monetaryReservation!.reservationId;
      await envA.router.handleWorkerMessage("w1", {
        ...envelope(),
        type: "attempt.accept",
        taskId: firstA.packet.taskId,
        attemptId: firstA.packet.attemptId,
        inReplyTo: firstA.messageId,
        accepted: true,
        executionHandle: `exec:${firstA.packet.attemptId}`,
      });

      const p50 = await envA.router.settleMonetaryReservation(
        rootA,
        { reservationId: resA, providerReceiptId: "rcpt-p50", costUnit: "USD_MINOR", reportedAmount: 50 },
        "budget-operator",
      );
      expect(p50.outcome).toBe("provisional");
      expect(p50.reservation).toMatchObject({ provisionalAmount: 50, provisionalReceiptId: "rcpt-p50" });
      expect(p50.summary).toMatchObject({ actualAmount: 0, outstandingAmount: 60, availableAmount: 40 });
      expect([...(await envA.sync("w1")), ...(await envA.sync("w2"))]).toHaveLength(0);

      // Exact replay is idempotent (no conflict added)
      const p50Replay = await envA.router.settleMonetaryReservation(
        rootA,
        { reservationId: resA, providerReceiptId: "rcpt-p50", costUnit: "USD_MINOR", reportedAmount: 50 },
        "budget-operator",
      );
      expect(p50Replay.outcome).toBe("provisional");
      expect(p50Replay.conflict).toBeUndefined();
      expect(envA.router.getMonetaryBudgetDetails(rootA).conflicts).toHaveLength(0);

      // Same providerReceiptId with different amount fails closed as conflict
      const p50Mismatch = await envA.router.settleMonetaryReservation(
        rootA,
        { reservationId: resA, providerReceiptId: "rcpt-p50", costUnit: "USD_MINOR", reportedAmount: 55 },
        "budget-operator",
      );
      expect(p50Mismatch.outcome).toBe("conflict");
      expect(p50Mismatch.reservation.provisionalAmount).toBe(50);

      // Lower provisional 5 does NOT overwrite 50 and does NOT release headroom
      stateA.meteredAt = new Date(ORIGIN + 2_000).toISOString();
      const p5 = await envA.router.settleMonetaryReservation(
        rootA,
        { reservationId: resA, providerReceiptId: "rcpt-p5", costUnit: "USD_MINOR", reportedAmount: 5 },
        "budget-operator",
      );
      expect(p5.outcome).toBe("conflict");
      expect(p5.conflict?.detail).toMatch(/regression/);
      expect(p5.reservation).toMatchObject({ provisionalAmount: 50, provisionalReceiptId: "rcpt-p50" });
      expect(p5.summary).toMatchObject({ actualAmount: 0, outstandingAmount: 60 });
      expect([...(await envA.sync("w1")), ...(await envA.sync("w2"))]).toHaveLength(0);

      // Restart preserves high-water provisional 50
      await envA.close();
      envA = await createEnv(tmpA.dbPath, { children, verifyReceipt: makeVerifier(stateA) });
      expect(envA.router.getMonetaryReservationOutcome(rootA, resA).reservation).toMatchObject({
        status: "reconcile_pending",
        provisionalAmount: 50,
        provisionalReceiptId: "rcpt-p50",
      });
    } finally {
      await envA.close();
      tmpA.cleanup();
    }

    // Sub-case B: provisional 20 -> restart -> provisional 45 -> terminal -> final 5 rejected without releasing headroom
    const tmpB = createTempDbPath();
    const stateB = { final: false, meteredAt: new Date(ORIGIN + 1_000).toISOString() };
    let envB = await createEnv(tmpB.dbPath, { children, verifyReceipt: makeVerifier(stateB) });
    try {
      const rootB = await envB.admit("evt-mono-b");
      const [firstB] = await envB.sync("w1");
      const resB = firstB.packet.monetaryReservation!.reservationId;
      await envB.router.handleWorkerMessage("w1", {
        ...envelope(),
        type: "attempt.accept",
        taskId: firstB.packet.taskId,
        attemptId: firstB.packet.attemptId,
        inReplyTo: firstB.messageId,
        accepted: true,
        executionHandle: `exec:${firstB.packet.attemptId}`,
      });

      const p20 = await envB.router.settleMonetaryReservation(
        rootB,
        { reservationId: resB, providerReceiptId: "rcpt-b-20", costUnit: "USD_MINOR", reportedAmount: 20 },
        "budget-operator",
      );
      expect(p20.outcome).toBe("provisional");
      expect(p20.reservation.provisionalAmount).toBe(20);

      await envB.close();
      envB = await createEnv(tmpB.dbPath, { children, verifyReceipt: makeVerifier(stateB) });
      stateB.meteredAt = new Date(ORIGIN + 2_000).toISOString();
      const p45 = await envB.router.settleMonetaryReservation(
        rootB,
        { reservationId: resB, providerReceiptId: "rcpt-b-45", costUnit: "USD_MINOR", reportedAmount: 45 },
        "budget-operator",
      );
      expect(p45.outcome).toBe("provisional");
      expect(p45.reservation.provisionalAmount).toBe(45);

      await envB.router.handleWorkerMessage("w1", {
        ...envelope(),
        type: "attempt.result",
        taskId: firstB.packet.taskId,
        attemptId: firstB.packet.attemptId,
        inputVersion: firstB.packet.inputVersion,
        conclusion: "done",
        evidence: [],
        artifacts: [],
        unresolved: [],
      });

      stateB.final = true;
      stateB.meteredAt = new Date(ORIGIN + 3_000).toISOString();
      const f5 = await envB.router.settleMonetaryReservation(
        rootB,
        { reservationId: resB, providerReceiptId: "rcpt-b-f5", costUnit: "USD_MINOR", reportedAmount: 5 },
        "budget-operator",
      );
      expect(f5.outcome).toBe("conflict");
      expect(f5.conflict?.detail).toMatch(/final usage regression/);
      expect(f5.reservation).toMatchObject({ status: "reconcile_pending", provisionalAmount: 45 });
      expect(f5.summary).toMatchObject({ actualAmount: 0, outstandingAmount: 60 });
      expect([...(await envB.sync("w1")), ...(await envB.sync("w2"))]).toHaveLength(0);
    } finally {
      await envB.close();
      tmpB.cleanup();
    }

    // Sub-case C: provisional 20 -> provisional 30 -> terminal -> final 30 (same receiptId promoted) settles and binds finality in digest
    const tmpC = createTempDbPath();
    const stateC = { final: false, meteredAt: new Date(ORIGIN + 1_000).toISOString() };
    const envC = await createEnv(tmpC.dbPath, { children, verifyReceipt: makeVerifier(stateC) });
    try {
      const rootC = await envC.admit("evt-mono-c");
      const [firstC] = await envC.sync("w1");
      const resC = firstC.packet.monetaryReservation!.reservationId;
      await envC.acceptAndComplete(firstC, "w1");

      await envC.router.settleMonetaryReservation(
        rootC,
        { reservationId: resC, providerReceiptId: "rcpt-c-20", costUnit: "USD_MINOR", reportedAmount: 20 },
        "budget-operator",
      );
      stateC.meteredAt = new Date(ORIGIN + 2_000).toISOString();
      await envC.router.settleMonetaryReservation(
        rootC,
        { reservationId: resC, providerReceiptId: "rcpt-c-30", costUnit: "USD_MINOR", reportedAmount: 30 },
        "budget-operator",
      );

      stateC.final = true;
      const f30 = await envC.router.settleMonetaryReservation(
        rootC,
        { reservationId: resC, providerReceiptId: "rcpt-c-30", costUnit: "USD_MINOR", reportedAmount: 30 },
        "budget-operator",
      );
      expect(f30.outcome).toBe("settled");
      expect(f30.summary).toMatchObject({ actualAmount: 30, outstandingAmount: 0, availableAmount: 70 });

      const provisionalDigest = monetarySha256({
        providerReceiptId: "rcpt-c-30",
        costUnit: "USD_MINOR",
        actualAmount: 30,
        meteredAt: stateC.meteredAt,
        final: false,
      });
      const finalDigest = monetarySha256({
        providerReceiptId: "rcpt-c-30",
        costUnit: "USD_MINOR",
        actualAmount: 30,
        meteredAt: stateC.meteredAt,
        final: true,
      });
      const storedC = envC.store.monetaryBudget!.getReservation(resC)!;
      expect(storedC.receiptSha256).toBe(finalDigest);
      expect(storedC.receiptSha256).not.toBe(provisionalDigest);

      const secondC = [...(await envC.sync("w1")), ...(await envC.sync("w2"))];
      expect(secondC).toHaveLength(1);
      expect(secondC[0].packet.monetaryReservation?.maxAmount).toBe(60);
    } finally {
      await envC.close();
      tmpC.cleanup();
    }
  });

  it("rechecks monetary role separation on restart/configuration drift at admission and settlement/reconcile boundaries", async () => {
    const tmp = createTempDbPath();
    const children: ChildTaskSpec[] = [
      {
        key: "child-1",
        title: "C1",
        goal: "C1",
        phase: "execute",
        authScope: BASE_SCOPE,
        deliverableSpec: {},
        monetaryMaxSpend: { costUnit: "USD_MINOR", maxAmount: 60 },
      },
      {
        key: "child-2",
        title: "C2",
        goal: "C2",
        phase: "execute",
        authScope: BASE_SCOPE,
        deliverableSpec: {},
        monetaryMaxSpend: { costUnit: "USD_MINOR", maxAmount: 60 },
      },
    ];
    let meterCalls = 0;
    const verifyReceipt = (_ctx: MonetaryUsageVerificationContext, receipt: MonetaryUsageReceiptInput) => {
      meterCalls++;
      return {
        status: "verified" as const,
        actualAmount: receipt.reportedAmount ?? 0,
        costUnit: receipt.costUnit,
        providerReceiptId: receipt.providerReceiptId,
        meteredAt: new Date(ORIGIN + 1_000).toISOString(),
        final: true,
      };
    };
    const readReceipt = () => {
      meterCalls++;
      return {
        status: "verified" as const,
        actualAmount: 30,
        costUnit: "USD_MINOR",
        providerReceiptId: "rcpt-drift-read",
        meteredAt: new Date(ORIGIN + 1_000).toISOString(),
        final: true,
      };
    };

    let env = await createEnv(tmp.dbPath, { children, verifyReceipt, readReceipt });
    try {
      const rootId = await env.admit("evt-role-drift");
      const [first] = await env.sync("w1");
      const r1 = first.packet.monetaryReservation!.reservationId;
      await env.acceptAndComplete(first, "w1");
      await env.close();

      // Drift Case A: meter-admin becomes an allowed Worker after host restart
      env = await createEnv(tmp.dbPath, {
        children,
        verifyReceipt,
        readReceipt,
        allowedWorkers: ["w1", "w2", "meter-admin"],
      });
      expect(env.router.getMonetaryBudgetDetails(rootId).summary.blockers).toContain("monetary_role_separation_violated");
      expect(env.router.getMonetaryBudgetDetails(rootId).summary).toMatchObject({ outstandingAmount: 60, availableAmount: 0 });
      expect([...(await env.sync("w1")), ...(await env.sync("w2"))]).toHaveLength(0);

      await expect(
        env.router.settleMonetaryReservation(
          rootId,
          { reservationId: r1, providerReceiptId: "rcpt-drift-a", costUnit: "USD_MINOR", reportedAmount: 30 },
          "budget-operator",
        ),
      ).rejects.toThrow(/monetary_role_separation_violated/);
      await expect(env.router.reconcileMonetaryReservation(rootId, r1, "budget-operator")).rejects.toThrow(
        /monetary_role_separation_violated/,
      );
      expect(meterCalls).toBe(0);
      expect(env.router.getMonetaryReservationOutcome(rootId, r1).reservation.status).toBe("reconcile_pending");
      await env.close();

      // Drift Case B: work plugin verifier shares principal with meter-admin (single plugin loaded with meter-admin principal)
      const driftStoreB = new SqliteStore(tmp.dbPath);
      const driftPluginsB = new PluginRegistry();
      await driftPluginsB.use(
        definePlugin({
          name: "combined-meter-and-verifier",
          register(ctx) {
            ctx.registerMonetaryMeteringAdapter?.({
              name: "trusted-meter",
              verifyUsageReceipt: verifyReceipt,
              readUsageReceipt: readReceipt,
            });
            ctx.registerWorkPlugin({
              name: "work-fixture",
              childReviewSources: ["fixture-review"],
              matches: (event) => event.kind === "goal",
              deriveGroupKey: () => undefined,
              createInitialPlan: () => ({
                title: "Budgeted Goal",
                goal: "Complete bounded work within monetary cap",
                phase: "execute",
                authScope: BASE_SCOPE,
                deliverableSpec: {},
                requiredResources: ["repo"],
                context: {},
                monetaryBudget: defaultBudget(),
              }),
              verifyResult: () => ({ status: "verified", summary: "verified", reasons: [] }),
            });
          },
        }),
        { goalPrincipal: { principalId: "meter-admin", revision: "meter-v1" } },
      );
      const driftRouterB = new RouterService({
        store: driftStoreB,
        plugins: driftPluginsB,
        allowedWorkers: ["w1", "w2"],
        now: () => new Date(ORIGIN),
      });
      driftRouterB.configureMonetaryBudgetOperator("budget-operator");
      try {
        expect(driftRouterB.getMonetaryBudgetDetails(rootId).summary.blockers).toContain("monetary_role_separation_violated");
        await expect(
          driftRouterB.settleMonetaryReservation(
            rootId,
            { reservationId: r1, providerReceiptId: "rcpt-drift-b", costUnit: "USD_MINOR", reportedAmount: 30 },
            "budget-operator",
          ),
        ).rejects.toThrow(/monetary_role_separation_violated/);
        await expect(driftRouterB.reconcileMonetaryReservation(rootId, r1, "budget-operator")).rejects.toThrow(
          /monetary_role_separation_violated/,
        );
        expect(meterCalls).toBe(0);
        expect(driftRouterB.getMonetaryBudgetDetails(rootId).summary.outstandingAmount).toBe(60);
      } finally {
        driftStoreB.close();
      }

      // Drift Case C: work plugin loaded without trusted verifier goalPrincipal
      env = await createEnv(tmp.dbPath, {
        children,
        verifyReceipt,
        readReceipt,
        verifierPrincipal: null,
      });
      expect(env.router.getMonetaryBudgetDetails(rootId).summary.blockers).toContain("monetary_role_separation_violated");
      await expect(
        env.router.settleMonetaryReservation(
          rootId,
          { reservationId: r1, providerReceiptId: "rcpt-drift-c", costUnit: "USD_MINOR", reportedAmount: 30 },
          "budget-operator",
        ),
      ).rejects.toThrow(/monetary_role_separation_violated/);
      expect(meterCalls).toBe(0);
      expect(env.router.getMonetaryBudgetDetails(rootId).summary.outstandingAmount).toBe(60);
      await env.close();

      // Recovery: restore clean host separation -> settle succeeds and admits child-2
      env = await createEnv(tmp.dbPath, { children, verifyReceipt, readReceipt });
      expect(env.router.getMonetaryBudgetDetails(rootId).summary.blockers).not.toContain("monetary_role_separation_violated");
      const settled = await env.router.settleMonetaryReservation(
        rootId,
        { reservationId: r1, providerReceiptId: "rcpt-drift-ok", costUnit: "USD_MINOR", reportedAmount: 30 },
        "budget-operator",
      );
      expect(settled.outcome).toBe("settled");
      expect(settled.summary).toMatchObject({ actualAmount: 30, outstandingAmount: 0, availableAmount: 70 });
      expect(meterCalls).toBe(1);
      const second = [...(await env.sync("w1")), ...(await env.sync("w2"))];
      expect(second).toHaveLength(1);
      expect(second[0].packet.monetaryReservation?.maxAmount).toBe(60);
    } finally {
      await env.close();
      tmp.cleanup();
    }
  });

  it("preserves bounded durable accepted-receipt evidence for delayed A->B->A and A->B->final->A replays and detects old-ID conflicting reuse", async () => {
    const children: ChildTaskSpec[] = [
      {
        key: "child-1",
        title: "C1",
        goal: "C1",
        phase: "execute",
        authScope: BASE_SCOPE,
        deliverableSpec: {},
        monetaryMaxSpend: { costUnit: "USD_MINOR", maxAmount: 60 },
      },
      {
        key: "child-2",
        title: "C2",
        goal: "C2",
        phase: "execute",
        authScope: BASE_SCOPE,
        deliverableSpec: {},
        monetaryMaxSpend: { costUnit: "USD_MINOR", maxAmount: 60 },
      },
    ];
    const makeVerifier = (state: { final: boolean; meteredAt: string }) => (_ctx: MonetaryUsageVerificationContext, receipt: MonetaryUsageReceiptInput) => ({
      status: "verified" as const,
      actualAmount: receipt.reportedAmount ?? 0,
      costUnit: receipt.costUnit,
      providerReceiptId: receipt.providerReceiptId,
      meteredAt: state.meteredAt,
      final: state.final,
    });

    // Sub-case 1: A=20 -> B=30 -> restart -> delayed A=20 (provisional) -> final 30 -> restart -> delayed A=20 (duplicate)
    const tmp1 = createTempDbPath();
    const state1 = { final: false, meteredAt: new Date(ORIGIN + 1_000).toISOString() };
    let env1 = await createEnv(tmp1.dbPath, { children, verifyReceipt: makeVerifier(state1) });
    try {
      const root1 = await env1.admit("evt-ledger-replay");
      const [first1] = await env1.sync("w1");
      const res1 = first1.packet.monetaryReservation!.reservationId;
      await env1.router.handleWorkerMessage("w1", {
        ...envelope(),
        type: "attempt.accept",
        taskId: first1.packet.taskId,
        attemptId: first1.packet.attemptId,
        inReplyTo: first1.messageId,
        accepted: true,
        executionHandle: `exec:${first1.packet.attemptId}`,
      });

      const aTime = new Date(ORIGIN + 1_000).toISOString();
      state1.meteredAt = aTime;
      const rA = await env1.router.settleMonetaryReservation(
        root1,
        { reservationId: res1, providerReceiptId: "rcpt-A", costUnit: "USD_MINOR", reportedAmount: 20 },
        "budget-operator",
      );
      expect(rA.outcome).toBe("provisional");

      state1.meteredAt = new Date(ORIGIN + 2_000).toISOString();
      const rB = await env1.router.settleMonetaryReservation(
        root1,
        { reservationId: res1, providerReceiptId: "rcpt-B", costUnit: "USD_MINOR", reportedAmount: 30 },
        "budget-operator",
      );
      expect(rB.outcome).toBe("provisional");
      expect(rB.reservation.provisionalAmount).toBe(30);

      // Restart and replay exact delayed A=20 -> MUST be idempotent provisional with ZERO conflicts
      await env1.close();
      env1 = await createEnv(tmp1.dbPath, { children, verifyReceipt: makeVerifier(state1) });
      state1.meteredAt = aTime;
      const replayA = await env1.router.settleMonetaryReservation(
        root1,
        { reservationId: res1, providerReceiptId: "rcpt-A", costUnit: "USD_MINOR", reportedAmount: 20 },
        "budget-operator",
      );
      expect(replayA.outcome).toBe("provisional");
      expect(replayA.conflict).toBeUndefined();
      expect(replayA.reservation.provisionalAmount).toBe(30);
      expect(env1.router.getMonetaryBudgetDetails(root1).conflicts).toHaveLength(0);

      // Complete child-1 and settle final 30 -> admits child-2
      await env1.router.handleWorkerMessage("w1", {
        ...envelope(),
        type: "attempt.result",
        taskId: first1.packet.taskId,
        attemptId: first1.packet.attemptId,
        inputVersion: first1.packet.inputVersion,
        conclusion: "done",
        evidence: [],
        artifacts: [],
        unresolved: [],
      });
      state1.final = true;
      state1.meteredAt = new Date(ORIGIN + 3_000).toISOString();
      const final30 = await env1.router.settleMonetaryReservation(
        root1,
        { reservationId: res1, providerReceiptId: "rcpt-final-30", costUnit: "USD_MINOR", reportedAmount: 30 },
        "budget-operator",
      );
      expect(final30.outcome).toBe("settled");
      expect(final30.summary).toMatchObject({ actualAmount: 30, outstandingAmount: 0, availableAmount: 70 });

      // Restart and replay exact delayed provisional A=20 AFTER final settlement -> MUST be idempotent duplicate, ZERO conflicts, envelope stays unblocked!
      await env1.close();
      env1 = await createEnv(tmp1.dbPath, { children, verifyReceipt: makeVerifier(state1) });
      state1.final = false;
      state1.meteredAt = aTime;
      const lateReplayA = await env1.router.settleMonetaryReservation(
        root1,
        { reservationId: res1, providerReceiptId: "rcpt-A", costUnit: "USD_MINOR", reportedAmount: 20 },
        "budget-operator",
      );
      expect(lateReplayA.outcome).toBe("duplicate");
      expect(lateReplayA.conflict).toBeUndefined();
      expect(env1.router.getMonetaryBudgetDetails(root1).conflicts).toHaveLength(0);
      const second1 = [...(await env1.sync("w1")), ...(await env1.sync("w2"))];
      expect(second1).toHaveLength(1);
    } finally {
      await env1.close();
      tmp1.cleanup();
    }

    // Sub-case 2: A=20 -> B=30 -> conflicting reuse of old receipt ID A with amount 25 MUST conflict without overwriting 30
    const tmp2 = createTempDbPath();
    const state2 = { final: false, meteredAt: new Date(ORIGIN + 1_000).toISOString() };
    const env2 = await createEnv(tmp2.dbPath, { children, verifyReceipt: makeVerifier(state2) });
    try {
      const root2 = await env2.admit("evt-ledger-reuse");
      const [first2] = await env2.sync("w1");
      const res2 = first2.packet.monetaryReservation!.reservationId;
      await env2.acceptAndComplete(first2, "w1");
      await env2.router.settleMonetaryReservation(
        root2,
        { reservationId: res2, providerReceiptId: "rcpt-old-A", costUnit: "USD_MINOR", reportedAmount: 20 },
        "budget-operator",
      );
      state2.meteredAt = new Date(ORIGIN + 2_000).toISOString();
      await env2.router.settleMonetaryReservation(
        root2,
        { reservationId: res2, providerReceiptId: "rcpt-new-B", costUnit: "USD_MINOR", reportedAmount: 30 },
        "budget-operator",
      );
      state2.meteredAt = new Date(ORIGIN + 3_000).toISOString();
      const reuseConflict = await env2.router.settleMonetaryReservation(
        root2,
        { reservationId: res2, providerReceiptId: "rcpt-old-A", costUnit: "USD_MINOR", reportedAmount: 25 },
        "budget-operator",
      );
      expect(reuseConflict.outcome).toBe("conflict");
      expect(reuseConflict.conflict?.kind).toBe("conflicting_receipt");
      expect(reuseConflict.conflict?.detail).toMatch(/rcpt-old-A/);
      expect(reuseConflict.reservation.provisionalAmount).toBe(30);
      expect(reuseConflict.summary.outstandingAmount).toBe(60);
    } finally {
      await env2.close();
      tmp2.cleanup();
    }

    // Sub-case 3: Capacity bound fails closed on NEW distinct receipt while still accepting exact known duplicate replays
    const tmp3 = createTempDbPath();
    const state3 = { final: false, meteredAt: new Date(ORIGIN + 1_000).toISOString() };
    const env3 = await createEnv(tmp3.dbPath, {
      children,
      monetaryBudget: { ...defaultBudget(), capAmount: 1000, defaultAttemptMaxSpend: 500 },
      verifyReceipt: makeVerifier(state3),
    });
    try {
      const root3 = await env3.admit("evt-ledger-cap");
      const [first3] = await env3.sync("w1");
      const res3 = first3.packet.monetaryReservation!.reservationId;
      await env3.acceptAndComplete(first3, "w1");
      const firstMeteredAt = new Date(ORIGIN + 1_000).toISOString();
      for (let i = 1; i <= MONETARY_MAX_RECEIPTS_PER_RESERVATION; i++) {
        state3.meteredAt = new Date(ORIGIN + i * 1_000).toISOString();
        const out = await env3.router.settleMonetaryReservation(
          root3,
          { reservationId: res3, providerReceiptId: `rcpt-seq-${i}`, costUnit: "USD_MINOR", reportedAmount: i },
          "budget-operator",
        );
        expect(out.outcome).toBe("provisional");
      }
      // Replaying #1 at capacity still succeeds idempotently
      state3.meteredAt = firstMeteredAt;
      const knownReplay = await env3.router.settleMonetaryReservation(
        root3,
        { reservationId: res3, providerReceiptId: "rcpt-seq-1", costUnit: "USD_MINOR", reportedAmount: 1 },
        "budget-operator",
      );
      expect(knownReplay.outcome).toBe("provisional");
      expect(knownReplay.conflict).toBeUndefined();
      // 65th NEW distinct receipt fails closed without releasing headroom
      state3.meteredAt = new Date(ORIGIN + 99_000).toISOString();
      const overflow = await env3.router.settleMonetaryReservation(
        root3,
        { reservationId: res3, providerReceiptId: "rcpt-seq-overflow", costUnit: "USD_MINOR", reportedAmount: MONETARY_MAX_RECEIPTS_PER_RESERVATION + 1 },
        "budget-operator",
      );
      expect(overflow.outcome).toBe("conflict");
      expect(overflow.conflict?.detail).toMatch(/capacity exceeded/);
      expect(overflow.summary.actualAmount).toBe(0);
      expect(overflow.summary.outstandingAmount).toBe(120);
    } finally {
      await env3.close();
      tmp3.cleanup();
    }
  });

  it("enforces distinct trusted principal for ordinary continuation_call executors on monetary goals without changing non-opt-in goals", async () => {
    const buildContEnv = async (opts: {
      dbPath: string;
      execPrincipal: { principalId: string; revision: string } | null;
      samePluginAsMeter?: boolean;
      withBudget?: boolean;
    }) => {
      const store = new SqliteStore(opts.dbPath);
      const plugins = new PluginRegistry();
      let execCalls = 0;
      let meterCalls = 0;
      const meterAdapter = {
        name: "trusted-meter",
        verifyUsageReceipt: (_mCtx: MonetaryUsageVerificationContext, receipt: MonetaryUsageReceiptInput) => {
          meterCalls++;
          return {
            status: "verified" as const,
            actualAmount: receipt.reportedAmount ?? 0,
            costUnit: receipt.costUnit,
            providerReceiptId: receipt.providerReceiptId,
            meteredAt: new Date(ORIGIN + 1_000).toISOString(),
            final: true,
          };
        },
      };
      const contExec = {
        name: "ordinary-cont",
        decide: (input: ContinuationExecutorInput) => {
          execCalls++;
          return { action: "noop" as const, expectedInputVersion: input.inputVersion, reason: "ok" };
        },
      };

      if (opts.samePluginAsMeter) {
        await plugins.use(
          definePlugin({
            name: "meter-and-cont",
            register(ctx) {
              ctx.registerMonetaryMeteringAdapter?.(meterAdapter);
              ctx.registerContinuationExecutor?.(contExec);
            },
          }),
          { goalPrincipal: { principalId: "meter-admin", revision: "meter-v1" } },
        );
      } else {
        await plugins.use(
          definePlugin({
            name: "meter-only",
            register(ctx) {
              ctx.registerMonetaryMeteringAdapter?.(meterAdapter);
            },
          }),
          { goalPrincipal: { principalId: "meter-admin", revision: "meter-v1" } },
        );
        await plugins.use(
          definePlugin({
            name: "cont-only",
            register(ctx) {
              ctx.registerContinuationExecutor?.(contExec);
            },
          }),
          opts.execPrincipal === null ? undefined : { goalPrincipal: opts.execPrincipal },
        );
      }

      await plugins.use(
        definePlugin({
          name: "work-cont-sep",
          register(ctx) {
            ctx.registerWorkPlugin({
              name: "work-cont-sep",
              matches: () => true,
              deriveGroupKey: () => undefined,
              createInitialPlan: () => ({
                title: "Cont Sep Goal",
                goal: "Test ordinary continuation executor separation",
                phase: "execute",
                authScope: BASE_SCOPE,
                deliverableSpec: {},
                requiredResources: ["repo"],
                context: {},
                requiresVerification: true,
                continuation: {
                  executor: "ordinary-cont",
                  maxCalls: 2,
                  decideBefore: new Date(ORIGIN + 60_000).toISOString(),
                },
                ...(opts.withBudget !== false
                  ? {
                      monetaryBudget: {
                        ...defaultBudget(),
                        capAmount: 100,
                        defaultAttemptMaxSpend: 40,
                        continuationCallMaxSpend: 5,
                      },
                    }
                  : {}),
              }),
              verifyResult: () => ({ status: "needs_review", summary: "review", reasons: ["more_info"] }),
            });
          },
        }),
        { goalPrincipal: { principalId: "verifier-admin", revision: "verifier-v1" } },
      );

      const router = new RouterService({ store, plugins, allowedWorkers: ["w1"], now: () => new Date(ORIGIN) });
      router.configureMonetaryBudgetOperator("budget-operator");
      return {
        store,
        router,
        getExecCalls: () => execCalls,
        getMeterCalls: () => meterCalls,
        close: () => store.close(),
      };
    };

    // 1. Overlapping with meter principal rejected at admission
    const tmpOverlap = createTempDbPath();
    const envOverlap = await buildContEnv({ dbPath: tmpOverlap.dbPath, execPrincipal: null, samePluginAsMeter: true });
    try {
      await expect(envOverlap.router.ingestEvent({ eventId: "evt-ov-m", source: "fixture", kind: "goal" })).rejects.toThrow(
        /continuation executor principal/,
      );
    } finally {
      envOverlap.close();
      tmpOverlap.cleanup();
    }

    // 2. Overlapping with budget-operator rejected at admission
    const tmpOp = createTempDbPath();
    const envOp = await buildContEnv({ dbPath: tmpOp.dbPath, execPrincipal: { principalId: "budget-operator", revision: "op-v1" } });
    try {
      await expect(envOp.router.ingestEvent({ eventId: "evt-ov-op", source: "fixture", kind: "goal" })).rejects.toThrow(
        /continuation executor principal/,
      );
    } finally {
      envOp.close();
      tmpOp.cleanup();
    }

    // 3. Missing goalPrincipal rejected on opt-in monetary goal
    const tmpMissing = createTempDbPath();
    const envMissing = await buildContEnv({ dbPath: tmpMissing.dbPath, execPrincipal: null });
    try {
      await expect(envMissing.router.ingestEvent({ eventId: "evt-miss-p", source: "fixture", kind: "goal" })).rejects.toThrow(
        /trusted continuation executor principal/,
      );
    } finally {
      envMissing.close();
      tmpMissing.cleanup();
    }

    // 4. Non-opt-in goal (no monetaryBudget) still accepts legacy continuation executor without goalPrincipal
    const tmpLegacy = createTempDbPath();
    const envLegacy = await buildContEnv({ dbPath: tmpLegacy.dbPath, execPrincipal: null, withBudget: false });
    try {
      const syncAssign = async (r: RouterService, caps: WorkerCapabilities) => {
        for (let i = 0; i < 2; i++) {
          const res = await r.syncWorker("w1", { capabilities: caps, activeExecutions: [], trackedAttempts: [] });
          const found = res.pendingMessages.find((m): m is AttemptAssignMessage => m.type === "attempt.assign");
          if (found) return found;
        }
        throw new Error("expected attempt.assign");
      };
      const out = await envLegacy.router.ingestEvent({ eventId: "evt-legacy-cont", source: "fixture", kind: "goal" });
      expect(out.taskId).toBeTruthy();
      const msg = await syncAssign(envLegacy.router, LEGACY_CAPS);
      await envLegacy.router.handleWorkerMessage("w1", {
        ...envelope(),
        type: "attempt.accept",
        taskId: msg.packet.taskId,
        attemptId: msg.packet.attemptId,
        inReplyTo: msg.messageId,
        accepted: true,
        executionHandle: `exec:${msg.packet.attemptId}`,
      });
      await envLegacy.router.handleWorkerMessage("w1", {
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
      expect(envLegacy.getExecCalls()).toBe(1);
    } finally {
      envLegacy.close();
      tmpLegacy.cleanup();
    }

    // 5. Distinct trusted principal works, and host restart drift blocks callback + historical settlement
    const tmpValid = createTempDbPath();
    let envValid = await buildContEnv({
      dbPath: tmpValid.dbPath,
      execPrincipal: { principalId: "cont-exec-admin", revision: "cont-v1" },
    });
    try {
      const rootId = (await envValid.router.ingestEvent({ eventId: "evt-valid-cont", source: "fixture", kind: "goal" })).taskId!;
      let msg: AttemptAssignMessage | undefined;
      for (let i = 0; i < 2; i++) {
        const res = await envValid.router.syncWorker("w1", { capabilities: MONETARY_CAPS, activeExecutions: [], trackedAttempts: [] });
        msg = res.pendingMessages.find((m): m is AttemptAssignMessage => m.type === "attempt.assign");
        if (msg) break;
      }
      expect(msg).toBeDefined();
      const attemptResId = msg!.packet.monetaryReservation!.reservationId;
      await envValid.router.handleWorkerMessage("w1", {
        ...envelope(),
        type: "attempt.accept",
        taskId: msg!.packet.taskId,
        attemptId: msg!.packet.attemptId,
        inReplyTo: msg!.messageId,
        accepted: true,
        executionHandle: `exec:${msg!.packet.attemptId}`,
      });
      await envValid.router.handleWorkerMessage("w1", {
        ...envelope(),
        type: "attempt.result",
        taskId: msg!.packet.taskId,
        attemptId: msg!.packet.attemptId,
        inputVersion: msg!.packet.inputVersion,
        conclusion: "partial",
        evidence: [],
        artifacts: [],
        unresolved: [],
      });
      expect(envValid.getExecCalls()).toBe(1);

      // Restart with continuation executor overlapping meter-admin -> historical settlement fails closed
      envValid.close();
      envValid = await buildContEnv({ dbPath: tmpValid.dbPath, execPrincipal: null, samePluginAsMeter: true });
      await expect(
        envValid.router.settleMonetaryReservation(
          rootId,
          { reservationId: attemptResId, providerReceiptId: "rcpt-cont-drift", costUnit: "USD_MINOR", reportedAmount: 10 },
          "budget-operator",
        ),
      ).rejects.toThrow(/monetary_role_separation_violated/);
      expect(envValid.getMeterCalls()).toBe(0);

      // Restore distinct executor principal -> historical settlement succeeds
      envValid.close();
      envValid = await buildContEnv({
        dbPath: tmpValid.dbPath,
        execPrincipal: { principalId: "cont-exec-admin", revision: "cont-v1" },
      });
      const settled = await envValid.router.settleMonetaryReservation(
        rootId,
        { reservationId: attemptResId, providerReceiptId: "rcpt-cont-ok", costUnit: "USD_MINOR", reportedAmount: 10 },
        "budget-operator",
      );
      expect(settled.outcome).toBe("settled");
      expect(envValid.getMeterCalls()).toBe(1);
    } finally {
      envValid.close();
      tmpValid.cleanup();
    }
  });
});
