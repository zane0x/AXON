import crypto from "node:crypto";
import { describe, expect, it } from "vitest";
import { PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import type { AttemptAssignMessage, WorkerCapabilities } from "../src/protocol/index.js";
import {
  definePlugin, type ContinuationExecutor, type ContinuationExecutorInput, type ContinuationProposal,
  type DecisionPolicy, type DecisionPolicyContext, type NotificationDecisionContext, type NotificationPolicy,
  type PluginContext, type VerificationDecision, type WorkPlugin,
} from "../src/sdk/index.js";
import { createTempDbPath, waitUntil } from "./helpers.js";

const startTime = Date.parse("2026-03-01T00:00:00.000Z");
const scope = { mode: "read_only", allowedResources: ["repo"], allowedActions: ["read"], forbiddenActions: ["write"] };
const verifierPrincipal = { principalId: "verification-admin", revision: "v1" };
const ownerPrincipal = { principalId: "owner-admin", revision: "v1" };
const caps: WorkerCapabilities = {
  runtime: "synthetic", resources: ["repo"], supportsAppendInput: true, supportsQuery: true,
  supportsCancel: false, supportsResume: false, inputAckGranularity: "received", maxConcurrency: 10,
};
const envelope = () => ({ messageId: crypto.randomUUID(), timestamp: new Date(startTime).toISOString() });
const finding: VerificationDecision = { status: "needs_review", summary: "Verifier requests more evidence", reasons: ["insufficient-evidence"] };
const advise: ContinuationExecutor["decide"] = (input) => ({
  action: "rework", expectedInputVersion: input.inputVersion,
  reason: "Suggest an independent check", reworkInstructions: "Inspect another public sample without writing.",
});

async function start(
  dbPath: string,
  opts: {
    clock?: { wall: number; mono: number };
    executor?: ContinuationExecutor["decide"];
    verify?: WorkPlugin["verifyResult"];
    combinedPrincipal?: boolean;
    noVerification?: boolean;
    maxCalls?: number;
    childDeadlineMs?: number;
    childApproval?: boolean;
    ownerRevision?: string;
    applyApprovalKey?: string;
    dispatchIntent?: () => string | undefined;
  } = {},
) {
  const clock = opts.clock ?? { wall: startTime, mono: 0 };
  const calls: ContinuationExecutorInput[] = [];
  const store = new SqliteStore(dbPath);
  const plugins = new PluginRegistry();
  const executor: ContinuationExecutor = {
    name: "owner-label",
    decide(input) {
      calls.push(input);
      return (opts.executor ?? advise)(input);
    },
  };
  const verifier: WorkPlugin = {
    name: "verifier-label",
    childReviewSources: ["permitted-legacy-source"],
    matches: (event) => event.kind === "fixture.goal",
    deriveGroupKey: () => undefined,
    createInitialPlan: (event) => ({
      title: String(event.payload.title), goal: String(event.payload.title), phase: "inspect",
      authScope: scope, requiredResources: ["repo"],
      ...(opts.noVerification ? { requiresVerification: false } : {}),
      context: { unrelatedOwnerInput: "should not be exposed" }, deliverableSpec: {},
      continuation: { executor: "owner-label", maxCalls: opts.maxCalls ?? 4, decideBefore: new Date(startTime + 60_000).toISOString() },
      ...(opts.applyApprovalKey !== undefined ? { reworkPolicy: { affinity: "none" as const, maxReworks: 1 } } : {}),
      goalOwner: {
        executor: "owner-label",
        principalId: opts.combinedPrincipal ? verifierPrincipal.principalId : ownerPrincipal.principalId,
        reviewBefore: new Date(startTime + 40_000).toISOString(),
        ...(opts.applyApprovalKey !== undefined ? { applyAdvice: { approvalKey: opts.applyApprovalKey, useChildApprovalGate: opts.childApproval } } : {}),
      },
    }),
    verifyResult: opts.verify ?? (() => finding),
    onEvent: () => ({ action: "attach_evidence", summary: "Untrusted legacy label" }),
  };
  await plugins.use(definePlugin({
    name: "verification-module",
    register(ctx) {
      ctx.registerWorkPlugin(verifier);
      if (opts.combinedPrincipal) ctx.registerContinuationExecutor?.(executor);
    },
  }), { goalPrincipal: verifierPrincipal });
  if (!opts.combinedPrincipal) {
    await plugins.use(definePlugin({
      name: "owner-module",
      register: (ctx) => ctx.registerContinuationExecutor?.(executor),
    }), { goalPrincipal: { ...ownerPrincipal, revision: opts.ownerRevision ?? ownerPrincipal.revision } });
  }
  await plugins.use(definePlugin({
    name: "planning-module",
    register(ctx) {
      ctx.registerDecisionPolicy?.({
        name: "legacy-planner",
        decide(context) {
          const common = { expectedInputVersion: context.task.inputVersion, reason: "fixture" };
          const intent = context.trigger.kind === "user_directive" && opts.dispatchIntent?.();
          if (intent) return { ...common, action: "dispatch_phase", nextPhase: { phase: "inspect", goal: intent, deliverableSpec: { desired: intent } } };
          if (context.trigger.kind !== "task_created" || context.task.title !== "children") {
            return { ...common, action: "noop" };
          }
          return { ...common, action: "dispatch_children", children: ["child-a", "child-b"].map((key) => ({
            key, title: key, goal: key, phase: "inspect", authScope: scope, deliverableSpec: {},
            ownerReviewBefore: new Date(startTime + (opts.childDeadlineMs ?? 20_000)).toISOString(),
            ...(opts.childApproval ? { approvalPrompt: "Approve this child’s bounded work and rework" } : {}),
          })) };
        },
      });
    },
  }));
  const router = new RouterService({
    store, plugins, allowedWorkers: ["w"], now: () => new Date(clock.wall),
    continuationMonotonicNow: () => clock.mono, decisionTimeoutMs: 30_000,
  });

  const assignments = async () => {
    const messages = new Map<string, AttemptAssignMessage>();
    for (let i = 0; i < 2; i++) {
      const batch = await router.syncWorker("w", { capabilities: caps, activeExecutions: [], trackedAttempts: [] });
      for (const msg of batch.pendingMessages) if (msg.type === "attempt.assign") messages.set(msg.messageId, msg);
    }
    return [...messages.values()];
  };
  const prepareResult = async (assign: AttemptAssignMessage) => {
    const { taskId, attemptId, inputVersion } = assign.packet;
    await router.handleWorkerMessage("w", {
      ...envelope(), type: "attempt.accept", taskId, attemptId, inReplyTo: assign.messageId, accepted: true,
    });
    return {
      ...envelope(), type: "attempt.result" as const, taskId, attemptId, inputVersion,
      conclusion: `Evidence: ${assign.packet.goal}`,
      evidence: [{ id: "evidence-1", kind: "sample", source: "test", excerpt: "Independent check input" }],
      artifacts: [], unresolved: [],
      // Worker-provided values cannot create independent verifier identity.
      metadata: { verifierPrincipalId: "spoofed-worker-claim", goalOwner: "some-label" },
    };
  };
  return {
    router, store, calls, verifier, executor, plugins, assignments, prepareResult,
    admit: async (title: string) => (await router.ingestEvent({
      source: "fixture", kind: "fixture.goal", payload: { title, goalOwner: "payload-spoof" },
    })).taskId!,
    close: () => store.close(),
  };
}

describe("host-trusted goal review cases (#83 foundation)", () => {
  it("rejects display-name replacement, shared callback aliases, and duplicate administrative registration", async () => {
    const tmp = createTempDbPath();
    const env = await start(tmp.dbPath);
    try {
      await expect(env.plugins.use(definePlugin({
        name: "legacy name collision",
        register: (ctx) => ctx.registerWorkPlugin({ ...env.verifier }),
      }))).rejects.toThrow("trusted verifier cannot be replaced");
      await expect(env.plugins.use(definePlugin({
        name: "different label",
        register: (ctx) => ctx.registerWorkPlugin({ ...env.verifier, name: "different-verifier-label" }),
      }), { goalPrincipal: { principalId: "different-claimed-id", revision: "v2" } }))
        .rejects.toThrow("cannot be aliased");
      await expect(env.plugins.use(definePlugin({ name: "duplicate administrative identity", register() {} }),
        { goalPrincipal: verifierPrincipal })).rejects.toThrow("duplicate trusted goal principal");
      expect(env.plugins.getWorkPlugin(env.verifier.name)).toBe(env.verifier);
      expect(env.plugins.getTrustedVerifierPrincipal(env.verifier)).toEqual(verifierPrincipal);
    } finally { env.close(); tmp.cleanup(); }
  });

  it("does not mutate any live registry when a host registration is rejected or throws", async () => {
    const tmp = createTempDbPath();
    const env = await start(tmp.dbPath);
    try {
      const source = { name: "atomic-source" };
      const notifier = { name: "atomic-notifier", async notify() {} };
      const policy: DecisionPolicy = { name: "legacy-planner", decide: () => ({ action: "noop", expectedInputVersion: 1, reason: "existing" }) };
      const notificationPolicy: NotificationPolicy = { name: "atomic-attention", decide: () => ({ action: "silent" }) };
      await env.plugins.use(definePlugin({
        name: "legacy baseline",
        register(ctx) {
          ctx.registerSource(source);
          ctx.registerNotifier(notifier);
          ctx.registerDecisionPolicy?.(policy);
          ctx.registerNotificationPolicy?.(notificationPolicy);
        },
      }));

      const original = () => {
        expect(env.plugins.getSource(source.name)).toBe(source);
        expect(env.plugins.listNotifiers()).toContain(notifier);
        expect(env.plugins.matchDecisionPolicy({} as DecisionPolicyContext)).toBe(policy);
        expect(env.plugins.matchNotificationPolicy({} as NotificationDecisionContext)).toBe(notificationPolicy);
      };
      const stageOverwrites = (ctx: PluginContext) => {
        ctx.registerSource({ ...source });
        ctx.registerNotifier({ ...notifier });
        ctx.registerDecisionPolicy?.({ ...policy });
        ctx.registerNotificationPolicy?.({ ...notificationPolicy });
      };
      let retained!: PluginContext;
      await expect(env.plugins.use(definePlugin({
        name: "wants other registrations before alias is rejected",
        register(ctx) {
          retained = ctx;
          stageOverwrites(ctx);
          ctx.registerWorkPlugin({ ...env.verifier, name: "new-label-same-callback" });
        },
      }), { goalPrincipal: { principalId: "attempted-alias", revision: "v1" } })).rejects.toThrow("cannot be aliased");
      original();
      expect(() => retained.registerSource({ name: "late-trusted-registration" })).toThrow("registration context is closed");
      await expect(env.plugins.use(definePlugin({
        name: "throws before commit",
        register(ctx) {
          stageOverwrites(ctx);
          throw new Error("synthetic-registration-failure");
        },
      }), { goalPrincipal: { principalId: "throwing-role", revision: "v1" } })).rejects.toThrow("synthetic-registration-failure");
      original();
      let called = false;
      await expect(env.plugins.use(definePlugin({
        name: "duplicate principal",
        register(ctx) { called = true; stageOverwrites(ctx); },
      }), { goalPrincipal: verifierPrincipal })).rejects.toThrow("duplicate trusted goal principal");
      expect(called).toBe(false);
      let finishLegacy!: () => void;
      let legacyRegistrations = 0;
      const sameInstance = definePlugin({
        name: "legacy load still in progress",
        register: () => {
          if (++legacyRegistrations === 1) return new Promise<void>((resolve) => { finishLegacy = resolve; });
          // If the guard ever regresses, the erroneous second registration
          // must resolve promptly so the rejection assertion fails directly.
        },
      });
      const legacyInFlight = env.plugins.use(sameInstance);
      try {
        await expect(env.plugins.use(sameInstance,
          { goalPrincipal: { principalId: "overlapping-promotion", revision: "v1" } }))
          .rejects.toThrow("duplicate trusted goal principal or plugin");
      } finally { finishLegacy(); await legacyInFlight; }
      original();
    } finally { env.close(); tmp.cleanup(); }
  });

  it("rejects same-principal owner and verifier even when registration names are different", async () => {
    const tmp = createTempDbPath();
    const env = await start(tmp.dbPath, { combinedPrincipal: true });
    try {
      await expect(env.admit("same-principal")).rejects.toThrow("distinct host-registered verifier");
      expect(env.calls).toHaveLength(0);
    } finally { env.close(); tmp.cleanup(); }
  });

  it("does not admit an owner binding that opts out of independent verification", async () => {
    const tmp = createTempDbPath();
    const env = await start(tmp.dbPath, { noVerification: true });
    try {
      await expect(env.admit("no-verifier")).rejects.toThrow("independent verification");
      expect(env.calls).toHaveLength(0);
    } finally { env.close(); tmp.cleanup(); }
  });

  it("admits one bound child case, ignores raw review claims and worker replay, and never applies advice", async () => {
    const tmp = createTempDbPath();
    const env = await start(tmp.dbPath);
    try {
      const parent = await env.admit("children");
      const [a, b] = env.store.listChildSlots(parent, 1);
      const assignments = await env.assignments();
      const msg = await env.prepareResult(assignments.find((x) => x.packet.taskId === a.taskId)!);
      await Promise.all([env.router.handleWorkerMessage("w", msg), env.router.handleWorkerMessage("w", msg)]);
      const review = env.store.goalOwners.getLatestCase(a.taskId)!;
      const legacy = env.router["childReviewSnapshot"](env.store.getTask(a.taskId)!)!;
      const raw = await env.router.ingestEvent({
        source: "permitted-legacy-source", kind: "axon.child_review", subscriptionKey: a.taskId,
        payload: { ...legacy },
      });
      expect(raw.routingStatus).toBe("IGNORED");
      expect(raw.reviewReason).toBe("owner_review_requires_trusted_case");
      expect(env.calls.map((x) => x.taskId)).toEqual([a.taskId]);
      expect(env.calls[0].goal).toBe("child-a");
      expect(env.calls[0]).not.toHaveProperty("context");
      expect(env.calls[0].goalReview).toMatchObject({
        caseId: review.triggerId, verifierPrincipalId: verifierPrincipal.principalId,
        reviewBefore: new Date(startTime + 20_000).toISOString(),
      });
      expect(env.store.goalOwners.getLatestCase(b.taskId)).toBeUndefined();
      expect(JSON.parse(review.opinionJson)).toEqual(finding);
      expect(env.router.describeGoalOwner(a.taskId).goalOwner?.latestCase).toMatchObject({
        current: true, advisory: { action: "rework" },
      });
      expect(env.store.listAttemptsByTask(a.taskId)).toHaveLength(1);
      expect(env.store.getTask(a.taskId)?.status).toBe("VERIFYING");
      expect(env.store.getTask(parent)?.status).toBe("VERIFYING");
      expect(env.store.continuation.countContinuationCalls(parent)).toBe(1);
      expect(env.store.listDecisionsByTask(a.taskId).filter((d) => d.proposedAction === "goal_owner_advice")).toHaveLength(1);
    } finally { env.close(); tmp.cleanup(); }
  });

  it("records a trusted case without invoking the owner when the root call budget is exhausted", async () => {
    const tmp = createTempDbPath();
    const env = await start(tmp.dbPath, { maxCalls: 0 });
    try {
      const task = await env.admit("no-call-budget");
      await env.router.handleWorkerMessage("w", await env.prepareResult((await env.assignments())[0]));
      const review = env.store.goalOwners.getLatestCase(task)!;
      expect(review.verifier).toEqual(verifierPrincipal);
      expect(env.calls).toHaveLength(0);
      expect(env.store.continuation.countContinuationCalls(task)).toBe(0);
      expect(env.store.listDecisionsByTask(task).find((d) => d.triggerId === review.triggerId)?.reason)
        .toBe("continuation_budget_exhausted");
    } finally { env.close(); tmp.cleanup(); }
  });

  it("rejects widening an inherited lease without admitting any child", async () => {
    const tmp = createTempDbPath();
    const env = await start(tmp.dbPath, { childDeadlineMs: 45_000 });
    try {
      const task = await env.admit("children");
      expect(env.store.listChildSlots(task, 1)).toHaveLength(0);
      expect(env.store.listDecisionsByTask(task).some((x) => x.status === "rejected")).toBe(true);
    } finally { env.close(); tmp.cleanup(); }
  });

  it.each(["evidence", "review_expiry", "new_grant", "restored_grant"] as const)(
    "rejects an in-flight owner's proposal when %s changes", async (change) => {
      const tmp = createTempDbPath();
      const clock = { wall: startTime, mono: 0 };
      let resume!: (value: ContinuationProposal) => void;
      const env = await start(tmp.dbPath, {
        clock, applyApprovalKey: "owner-rework", executor: () => new Promise((done) => { resume = done; }),
      });
      let pending: ReturnType<typeof env.router.handleWorkerMessage> | undefined;
      try {
        const task = await env.admit("root-lease");
        await env.router.approveTask(task, { approvalKey: "owner-rework" });
        const msg = await env.prepareResult((await env.assignments())[0]);
        pending = env.router.handleWorkerMessage("w", msg);
        await waitUntil(() => !!resume);
        if (change === "evidence") {
          env.store.updateAttempt(msg.attemptId, { evidenceJson: '[{"id":"new-authoritative-evidence"}]' });
        } else if (change === "review_expiry") {
          clock.wall += 40_001;
          clock.mono += 40_001;
        } else if (change === "restored_grant") {
          env.router.revokePermission(task, { approvalKeys: ["owner-rework"] });
          await env.router.approveTask(task, { approvalKey: "owner-rework" });
        } else {
          env.store.updateTask(task, { approvedKeysJson: '["new-operator-grant"]' });
        }
        resume({ action: "noop", reason: "late", expectedInputVersion: 1 });
        await pending;
        expect(env.store.listDecisionsByTask(task).some((d) => d.proposedAction === "goal_owner_advice")).toBe(false);
        expect(env.router.describeGoalOwner(task).goalOwner?.latestCase?.current).toBe(false);
        expect(env.store.continuation.countContinuationCalls(task)).toBe(1);
        expect(env.store.listAttemptsByTask(task)).toHaveLength(1);
        expect(env.store.countAppliedReworks(task)).toBe(0);
      } finally {
        resume?.({ action: "noop", reason: "done", expectedInputVersion: 1 });
        await pending;
        env.close();
        tmp.cleanup();
      }
    },
  );

  it("does not mint a case from a verdict in flight across new authority", async () => {
    const tmp = createTempDbPath();
    let resolve!: (value: VerificationDecision) => void;
    const env = await start(tmp.dbPath, { verify: () => new Promise((done) => { resolve = done; }) });
    let work: ReturnType<typeof env.router.handleWorkerMessage> | undefined;
    try {
      const task = await env.admit("before-case-grant");
      const msg = await env.prepareResult((await env.assignments())[0]);
      work = env.router.handleWorkerMessage("w", msg);
      await waitUntil(() => !!resolve);
      env.store.updateTask(task, { approvedKeysJson: '["new-operator-grant"]' });
      resolve(finding);
      await work;
      expect(env.store.goalOwners.getLatestCase(task)).toBeUndefined();
      expect(env.store.continuation.countContinuationCalls(task)).toBe(0);
      expect(env.calls).toHaveLength(0);
    } finally { resolve?.(finding); await work; env.close(); tmp.cleanup(); }
  });

  it.each(["same", "new-revision"] as const)("resumes cached advice only with the %s registration", async (registration) => {
    const tmp = createTempDbPath();
    let resume!: (value: ContinuationProposal) => void;
    const env = await start(tmp.dbPath, { executor: () => new Promise((done) => { resume = done; }) });
    let work: ReturnType<typeof env.router.handleWorkerMessage> | undefined;
    let restarted: Awaited<ReturnType<typeof start>> | undefined;
    try {
      const task = await env.admit("cached-owner");
      const msg = await env.prepareResult((await env.assignments())[0]);
      work = env.router.handleWorkerMessage("w", msg);
      await waitUntil(() => !!resume);
      const review = env.store.goalOwners.getLatestCase(task)!;
      env.store.continuation.markContinuationReturned(review.triggerId,
        JSON.stringify({ action: "noop", reason: "already saved", expectedInputVersion: 1 }));
      restarted = await start(tmp.dbPath, { ownerRevision: registration === "same" ? "v1" : "v2" });
      await restarted.router.startupRecovery();
      resume({ action: "noop", reason: "old", expectedInputVersion: 1 });
      await work;
      expect(restarted.calls).toHaveLength(0);
      expect(restarted.store.continuation.countContinuationCalls(task)).toBe(1);
      expect(restarted.router.describeGoalOwner(task).goalOwner?.latestCase?.advisory?.reason)
        .toBe(registration === "same" ? "already saved" : undefined);
      expect(restarted.store.listAttemptsByTask(task)).toHaveLength(1);
    } finally {
      resume?.({ action: "noop", reason: "done", expectedInputVersion: 1 });
      await work;
      restarted?.close();
      env.close();
      tmp.cleanup();
    }
  });
});

describe("trusted owner advice application", () => {
  const approvalKey = "owner-rework";
  it.each([undefined, "other"] as const)("fails closed without the exact per-target grant (%s)", async (grant) => {
    const tmp = createTempDbPath();
    const env = await start(tmp.dbPath, { applyApprovalKey: approvalKey });
    try {
      const task = await env.admit("guarded-approval");
      if (grant) await env.router.approveTask(task, { approvalKey: grant });
      const result = await env.prepareResult((await env.assignments())[0]);
      await env.router.handleWorkerMessage("w", result);
      expect(env.calls).toHaveLength(0);
      expect(env.store.countAppliedReworks(task)).toBe(0);
      expect(env.store.getTask(task)).toMatchObject({ status: "VERIFYING", inputVersion: 1 });
      expect(env.store.continuation.getContinuationRecovery(task)?.action.kind).toBe("review_existing_permissions");
    } finally { env.close(); tmp.cleanup(); }
  });

  it("does not admit a blank application key", async () => {
    const tmp = createTempDbPath();
    const env = await start(tmp.dbPath, { applyApprovalKey: " " });
    try {
      await expect(env.admit("bad-key")).rejects.toThrow("approval key must be nonblank");
      expect(env.store.listTasks()).toHaveLength(0);
    } finally { env.close(); tmp.cleanup(); }
  });

  it("debits one same-goal rework without changing scope or the independent finding", async () => {
    const tmp = createTempDbPath();
    const env = await start(tmp.dbPath, { applyApprovalKey: approvalKey });
    try {
      const task = await env.admit("rework-once");
      await env.router.approveTask(task, { approvalKey });
      const original = (await env.assignments())[0];
      const result = await env.prepareResult(original);
      await env.router.handleWorkerMessage("w", result);
      await env.router.handleWorkerMessage("w", result);
      const next = (await env.assignments()).find((assignment) => assignment.packet.attemptId !== original.packet.attemptId)!;
      expect(next.packet).toMatchObject({ taskId: task, inputVersion: 2, authScope: original.packet.authScope, phase: original.packet.phase });
      expect(next.packet.context).not.toHaveProperty("childReviewRework");
      expect(next.packet.context).not.toHaveProperty("evidence");
      expect(JSON.parse(env.store.getAttempt(result.attemptId)!.verificationJson!)).toMatchObject(finding);
      expect(env.router.describeGoalOwner(task).goalOwner?.latestCase?.status).toBe("advice_applied");
      await env.router.handleWorkerMessage("w", await env.prepareResult(next));
      expect(env.store.countAppliedReworks(task)).toBe(1);
      expect(env.store.listAttemptsByTask(task)).toHaveLength(2);
      expect(env.calls).toHaveLength(1);
    } finally { env.close(); tmp.cleanup(); }
  });

  it.each(["revoke", "expire"] as const)("does not expose a persisted reservation after %s", async (change) => {
    const tmp = createTempDbPath();
    const clock = { wall: startTime, mono: 0 };
    const opts = { applyApprovalKey: approvalKey, clock };
    const env = await start(tmp.dbPath, opts);
    let restarted: Awaited<ReturnType<typeof start>> | undefined;
    try {
      const task = await env.admit("restart-handoff");
      await env.router.approveTask(task, { approvalKey });
      const original = (await env.assignments())[0];
      await env.router.handleWorkerMessage("w", await env.prepareResult(original));
      const queued = env.store.listAttemptsByTask(task).find((attempt) => attempt.attemptId !== original.packet.attemptId)!;
      expect(env.store.getChildDispatchExposure(queued.attemptId)).toBe(false);
      if (change === "revoke") {
        env.router.revokePermission(task, { approvalKeys: [approvalKey] });
        await env.router.approveTask(task, { approvalKey }); // Revocation cannot renew a captured application.
      } else { clock.wall += 40_000; clock.mono += 40_000; }
      restarted = await start(tmp.dbPath, opts);
      await restarted.router.startupRecovery();
      expect(await restarted.assignments()).toHaveLength(0);
      expect(restarted.store.getAttempt(queued.attemptId)?.status).toBe("CANCELLED");
      expect(restarted.store.countAppliedReworks(task)).toBe(1);
      expect(restarted.store.continuation.countContinuationCalls(task)).toBe(1);
      expect(restarted.calls).toHaveLength(0);
    } finally { restarted?.close(); env.close(); tmp.cleanup(); }
  });

  it("will not hand off stale original instructions on a newer goal input", async () => {
    const tmp = createTempDbPath();
    const env = await start(tmp.dbPath, { applyApprovalKey: approvalKey });
    try {
      const task = await env.admit("superseded-queue");
      await env.router.approveTask(task, { approvalKey });
      const original = (await env.assignments())[0];
      await env.router.handleWorkerMessage("w", await env.prepareResult(original));
      const queued = env.store.listAttemptsByTask(task).find((attempt) => attempt.attemptId !== original.packet.attemptId)!;
      expect(env.store.getChildDispatchExposure(queued.attemptId)).toBe(false);
      env.store.updateTask(task, { inputVersion: 3 });
      const sent = await env.assignments();
      expect(sent).toHaveLength(1);
      expect(sent[0].packet.inputVersion).toBe(3);
      expect(sent[0].packet.context).not.toHaveProperty("reworkInstructions");
      expect(sent[0].packet.context.reworkHistory).toEqual([]);
      expect(env.store.getTask(task)?.contextJson).toContain("Inspect another public sample");
      expect(env.store.getAttempt(queued.attemptId)?.status).toBe("CANCELLED");
      expect(env.store.countAppliedReworks(task)).toBe(1);
    } finally { env.close(); tmp.cleanup(); }
  });

  it("only applies to the exact approved child and leaves a sibling untouched", async () => {
    const tmp = createTempDbPath();
    const env = await start(tmp.dbPath, { applyApprovalKey: approvalKey, childApproval: true });
    try {
      const parent = await env.admit("children");
      await env.router.approveTask(parent, { approvalKey });
      const [a, b] = env.store.listChildSlots(parent, 1);
      await env.router.approveTask(a.taskId, { approvalKey: a.approvalKey! });
      const first = await env.assignments();
      expect(first.map((item) => item.packet.taskId)).toEqual([a.taskId]);
      await env.router.handleWorkerMessage("w", await env.prepareResult(first[0]));
      const second = (await env.assignments()).find((item) => item.packet.attemptId !== first[0].packet.attemptId);
      expect(second?.packet).toMatchObject({ taskId: a.taskId, inputVersion: 2, authScope: first[0].packet.authScope });
      expect(env.store.countAppliedReworks(parent)).toBe(0);
      expect(env.store.countAppliedReworks(a.taskId)).toBe(1);
      expect(env.store.listAttemptsByTask(b.taskId)).toHaveLength(0);
    } finally { env.close(); tmp.cleanup(); }
  });

  it("never revives queued advice after authorized same-phase intent changes and restoration", async () => {
    const tmp = createTempDbPath();
    let intent: string | undefined;
    const env = await start(tmp.dbPath, { applyApprovalKey: approvalKey, dispatchIntent: () => intent });
    try {
      const task = await env.admit("original-intent");
      await env.router.approveTask(task, { approvalKey });
      const result = await env.prepareResult((await env.assignments())[0]);
      env.store.upsertWorker({ ...env.store.getWorker("w")!, online: false });
      await env.router.handleWorkerMessage("w", result);
      const queued = env.store.getTask(task)!;
      expect(queued).toMatchObject({ inputVersion: 2, status: "OPEN", phase: "inspect" });
      intent = "changed-intent";
      await env.router.approveTask(task, { approvalKey });
      expect(env.store.getTask(task)?.goal).toBe("changed-intent");
      intent = "original-intent";
      await env.router.approveTask(task, { approvalKey });
      // Restore the exact original deliverable too so only the durable monotonic revision differs.
      env.store.updateTask(task, { deliverableSpecJson: queued.deliverableSpecJson });
      expect(env.store.getTask(task)).toMatchObject({ inputVersion: 2, phase: "inspect", goal: queued.goal,
        deliverableSpecJson: queued.deliverableSpecJson, authScopeJson: queued.authScopeJson });
      expect(await env.assignments()).toHaveLength(0);
      expect(env.store.countAppliedReworks(task)).toBe(1);
      expect(env.store.continuation.getContinuationRecovery(task)?.action.kind).toBe("review_existing_permissions");
    } finally { env.close(); tmp.cleanup(); }
  });

  it("does not advance a reserved owner attempt before durable handoff", async () => {
    const tmp = createTempDbPath();
    const env = await start(tmp.dbPath, { applyApprovalKey: approvalKey });
    try {
      const taskId = await env.admit("worker-message-order");
      await env.router.approveTask(taskId, { approvalKey });
      const first = (await env.assignments())[0];
      const result = await env.prepareResult(first);
      await env.router.handleWorkerMessage("w", result);
      const reserved = env.store.listAttemptsByTask(taskId).find((attempt) => attempt.attemptId !== first.packet.attemptId)!;
      const { attemptId, dispatchedInputVersion: inputVersion } = reserved;
      const assign = env.store.listMessagesByTask(taskId).find((row) => row.attemptId === attemptId && row.msgType === "attempt.assign")!;
      expect(env.store.getChildDispatchExposure(attemptId)).toBe(false);
      const early = [
        { ...envelope(), type: "attempt.accept" as const, taskId, attemptId, accepted: true, inReplyTo: assign.messageId },
        { ...envelope(), type: "attempt.status" as const, taskId, attemptId, kind: "progress" as const, summary: "Early" },
        { ...result, ...envelope(), attemptId, inputVersion },
      ];
      for (const message of early) {
        expect(await env.router.handleWorkerMessage("w", message)).toMatchObject({ stage: "rejected" });
      }
      expect(env.store.getAttempt(attemptId)).toMatchObject({ status: "DISPATCHING", acceptedInputVersion: 0, resultJson: null, verificationJson: null });
      expect(env.store.getMessage(assign.messageId)?.deliveryState).toBe("pending");
      expect(await env.assignments()).toEqual([expect.objectContaining({ packet: expect.objectContaining({ attemptId }) })]);
      expect(env.store.getChildDispatchExposure(attemptId)).toBe(true);
      for (const message of early) {
        expect(await env.router.handleWorkerMessage("w", message)).toMatchObject({ stage: "processed" });
      }
      expect(env.store.getAttempt(attemptId)?.status).toBe("COMPLETED");
    } finally { env.close(); tmp.cleanup(); }
  });

  it("applies a recovered proposal without calling the owner again", async () => {
    const tmp = createTempDbPath();
    let release!: (value: ContinuationProposal) => void;
    const opts = { applyApprovalKey: approvalKey };
    const env = await start(tmp.dbPath, { ...opts, executor: () => new Promise((done) => { release = done; }) });
    let restarted: Awaited<ReturnType<typeof start>> | undefined;
    let work: ReturnType<typeof env.router.handleWorkerMessage> | undefined;
    try {
      const task = await env.admit("cached-apply");
      await env.router.approveTask(task, { approvalKey });
      work = env.router.handleWorkerMessage("w", await env.prepareResult((await env.assignments())[0]));
      await waitUntil(() => !!release);
      const proposal: ContinuationProposal = { action: "rework", expectedInputVersion: 1, reason: "saved", reworkInstructions: "Inspect a synthetic sample" };
      expect(env.store.continuation.markContinuationReturned(env.store.goalOwners.getLatestCase(task)!.triggerId, JSON.stringify(proposal))).toBe(true);
      restarted = await start(tmp.dbPath, opts);
      await restarted.router.startupRecovery();
      release(proposal);
      await work;
      expect(restarted.calls).toHaveLength(0);
      expect(restarted.store.countAppliedReworks(task)).toBe(1);
      expect(restarted.store.getTask(task)?.inputVersion).toBe(2);
    } finally { release?.({ action: "noop", reason: "cleanup", expectedInputVersion: 1 }); await work; restarted?.close(); env.close(); tmp.cleanup(); }
  });

  it("records an applied no-op as wait without self-renewal", async () => {
    const tmp = createTempDbPath();
    const env = await start(tmp.dbPath, { applyApprovalKey: approvalKey,
      executor: (input) => ({ action: "noop", reason: "Wait", expectedInputVersion: input.inputVersion }) });
    try {
      const task = await env.admit("stop");
      await env.router.approveTask(task, { approvalKey });
      const result = await env.prepareResult((await env.assignments())[0]);
      await env.router.handleWorkerMessage("w", result);
      await env.router.tickSupervisor();
      expect(env.store.continuation.getContinuationRecovery(task)?.action).toMatchObject({ kind: "await_verified_progress", reason: "explicit_wait" });
      expect(env.store.getTask(task)).toMatchObject({ status: "VERIFYING", inputVersion: 1 });
      expect(env.store.countAppliedReworks(task)).toBe(0);
      expect(env.calls).toHaveLength(1);
    } finally { env.close(); tmp.cleanup(); }
  });
});
