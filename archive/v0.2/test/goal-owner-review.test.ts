import crypto from "node:crypto";
import { describe, expect, it } from "vitest";
import { HttpWsServer, PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import type { AttemptAssignMessage, WorkerCapabilities } from "../src/protocol/index.js";
import {
  definePlugin, type ContinuationExecutor, type ContinuationExecutorInput, type ContinuationProposal,
  type GoalRootNativeDecisionInput, type GoalParentNativeReviewInput, type GoalParentNativeVerifier, type GoalParentNativeReviewVerdict,
  type NotificationPayload, type Notifier, type GoalParentDecisionHandler, type GoalParentDecisionInput, type GoalParentLocalDecision, type GoalArbiter, type GoalArbitrationInput, type GoalArbitrationVerdict, type DecisionPolicy, type DecisionPolicyContext, type NotificationDecisionContext, type NotificationPolicy,
  type PluginContext, type VerificationDecision, type WorkPlugin,
} from "../src/sdk/index.js";
import { WorkerClient, type WorkerExecutionCallbacks, submitNativeOutput } from "../src/worker-sdk/index.js";
import { createTempDbPath, waitUntil } from "./helpers.js";

const startTime = Date.parse("2026-03-01T00:00:00.000Z");
const scope = { mode: "read_only", allowedResources: ["repo"], allowedActions: ["read"], forbiddenActions: ["write"] };
const verifierPrincipal = { principalId: "verification-admin", revision: "v1" };
const ownerPrincipal = { principalId: "owner-admin", revision: "v1" };
const arbiterPrincipal = { principalId: "arbiter-admin", revision: "v1" };
const parentPrincipal = { principalId: "parent-local-admin", revision: "v1" };
const rootNoticePrincipal = { principalId: "root-notice-admin", revision: "v1" };
const nativePrincipal = { principalId: "parent-native-admin", revision: "v1" };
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
    recordMachineResults?: boolean;
    executor?: ContinuationExecutor["decide"];
    verify?: WorkPlugin["verifyResult"];
    combinedPrincipal?: boolean;
    noVerification?: boolean;
    maxCalls?: number;
    childDeadlineMs?: number;
    childApproval?: boolean;
    ownerRevision?: string;
    verifierRevision?: string;
    deferredVerification?: boolean;
    nativeRecovery?: boolean;
    nativeAffinity?: boolean;
    nativeMaxReworks?: number;
    nativeStartBefore?: string;
    nativeRequiredEvidence?: string[];
    nativeOrdinaryContinuation?: boolean;
    nativePureBudget?: boolean;
    nativeCompletePolicy?: boolean;
    nativeRead?: WorkPlugin["readNativeResult"];
    applyApprovalKey?: string;
    dispatchIntent?: () => string | undefined;
    handoffUnresolved?: boolean;
    handoffEdge?: boolean;
    parentLocal?: { decide?: GoalParentDecisionHandler["decide"]; useChildApprovalGate?: boolean; ownerAlias?: boolean };
    parentGate?: boolean;
    rootNotice?: { send?: Notifier["notify"]; revision?: string; genericSpy?: boolean };
    decisionTimeoutMs?: number;
    parentNative?: { verify?: GoalParentNativeVerifier["verify"]; edge?: boolean; cap?: number; ownerAlias?: boolean; omitOwnCap?: boolean };
    rootNative?: { enabled?: boolean; directRoot?: boolean; decide?: GoalParentDecisionHandler["decideNativeRoot"] };
    arbitration?: { decide?: GoalArbiter["decide"]; bindTo?: "owner" | "verifier"; requireWorkerPrincipal?: boolean; revision?: string };
  } = {},
) {
  const clock = opts.clock ?? { wall: startTime, mono: 0 };
  const calls: ContinuationExecutorInput[] = [];
  const arbitrations: GoalArbitrationInput[] = [];
  const parentLocals: GoalParentDecisionInput[] = [];
  const rootNativeLocals: GoalRootNativeDecisionInput[] = [];
  const protectedNotices: NotificationPayload[] = [];
  const genericNotices: NotificationPayload[] = [];
  const nativeReviews: GoalParentNativeReviewInput[] = [];
  const nativeVerifier: GoalParentNativeVerifier = { name: "native-parent-verifier", verify(input) {
    nativeReviews.push(input);
    return opts.parentNative?.verify?.(input) ?? { outcome: "confirmed" };
  } };
  const rootNotifier: Notifier = { name: "root-decision-route", async notify(payload) {
    protectedNotices.push(payload);
    await opts.rootNotice?.send?.(payload);
  } };
  const localHandler: GoalParentDecisionHandler = { name: "parent-local-label", decide(input) {
    parentLocals.push(input);
    return opts.parentLocal?.decide?.(input) ?? { outcome: "acknowledge" };
  }, ...(opts.rootNative ? { decideNativeRoot(input: GoalRootNativeDecisionInput) {
    rootNativeLocals.push(input);
    return opts.rootNative?.decide?.(input) ?? { outcome: "unresolved" };
  } } : {}) };
  const store = new SqliteStore(dbPath);
  const plugins = new PluginRegistry();
  const executor: ContinuationExecutor = {
    name: "owner-label",
    decide(input) {
      calls.push(input);
      return (opts.executor ?? advise)(input);
    },
  };
  const arbiter: GoalArbiter = { name: "arbiter-label", decide(input) {
    arbitrations.push(input);
    return opts.arbitration?.decide?.(input) ?? { disposition: "suggest_local_follow_up", reason: "Independent suggestion" };
  } };
  const verifier: WorkPlugin = {
    name: "verifier-label",
    childReviewSources: ["permitted-legacy-source"],
    matches: (event) => event.kind === "fixture.goal",
    deriveGroupKey: () => undefined,
    createInitialPlan: (event) => ({
      title: String(event.payload.title), goal: String(event.payload.title), phase: "inspect",
      authScope: scope, requiredResources: ["repo"],
      ...(opts.noVerification ? { requiresVerification: false } : {}),
      ...(opts.nativeStartBefore ? {childPlanLimits:{maxStarts:1,startBefore:opts.nativeStartBefore}} : opts.parentNative?.omitOwnCap ? { childPlanLimits: { maxStarts: 2 } } : {}),
      context: { unrelatedOwnerInput: "should not be exposed" }, deliverableSpec: opts.nativeRequiredEvidence ? {requiredEvidenceKinds:opts.nativeRequiredEvidence} : {},
      ...(!opts.nativePureBudget ? {continuation: { executor: "owner-label", maxCalls: opts.maxCalls ?? 4, decideBefore: new Date(startTime + 60_000).toISOString() }} : {}),
      ...(opts.nativeAffinity ? {reworkPolicy:{affinity:"same_worker" as const,maxReworks:opts.nativeMaxReworks??0}} : opts.applyApprovalKey !== undefined ? { reworkPolicy: { affinity: "none" as const, maxReworks: 1 } } : {}),
      ...(!opts.nativeOrdinaryContinuation && !opts.nativePureBudget ? {goalOwner: {
        executor: "owner-label",
        principalId: opts.combinedPrincipal ? verifierPrincipal.principalId : ownerPrincipal.principalId,
        reviewBefore: new Date(startTime + 40_000).toISOString(),
        ...(opts.deferredVerification ? { deferredVerification: true } : {}),
        ...(opts.handoffUnresolved ? { handoffUnresolved: true } : {}),
        ...(opts.parentNative ? { parentNativeReview: { verifier: nativeVerifier.name,
          principalId: opts.parentNative.ownerAlias ? ownerPrincipal.principalId : nativePrincipal.principalId } } : {}),
        ...(opts.rootNotice ? { rootDecisionNotice: { notifier: rootNotifier.name, principalId: rootNoticePrincipal.principalId,
          approvalKey: "root-notice-approved" } } : {}),
        ...(opts.parentLocal ? { parentDecision: {
          handler: localHandler.name, principalId: opts.parentLocal.ownerAlias ? ownerPrincipal.principalId : parentPrincipal.principalId,
          approvalKey: "parent-local-approved", useChildApprovalGate: opts.parentLocal.useChildApprovalGate,
          acceptNativeAtRoot: opts.rootNative?.enabled,
        } } : {}),
        ...(opts.arbitration ? { arbitration: {
          arbiter: "arbiter-label",
          principalId: opts.arbitration.bindTo === "owner" ? ownerPrincipal.principalId :
            opts.arbitration.bindTo === "verifier" ? verifierPrincipal.principalId : arbiterPrincipal.principalId,
          requireWorkerPrincipal: opts.arbitration.requireWorkerPrincipal,
        } } : {}),
        ...(opts.applyApprovalKey !== undefined ? { applyAdvice: { approvalKey: opts.applyApprovalKey, useChildApprovalGate: opts.childApproval } } : {}),
      }} : {}),
    }),
    ...(opts.nativeRecovery ? {readNativeResult:opts.nativeRead ?? (binding=>({outcome:"native_unresolved",binding,originalBytes:Buffer.from("fixture native bytes"),result:{conclusion:"Normalized fixture", evidence:[{id:"native-proof",kind:"sample",source:"fixture",excerpt:"independent fixture"}]}}))} : {}),
    verifyResult: opts.verify ?? (() => finding),
    onEvent: () => ({ action: "attach_evidence", summary: "Untrusted legacy label" }),
  };
  await plugins.use(definePlugin({
    name: "verification-module",
    register(ctx) {
      ctx.registerWorkPlugin(verifier);
      if (opts.combinedPrincipal) ctx.registerContinuationExecutor?.(executor);
      if (opts.arbitration?.bindTo === "verifier") ctx.registerGoalArbiter?.(arbiter);
    },
  }), { goalPrincipal: { ...verifierPrincipal, revision: opts.verifierRevision ?? verifierPrincipal.revision } });
  if (!opts.combinedPrincipal) {
    await plugins.use(definePlugin({
      name: "owner-module",
      register(ctx) {
        ctx.registerContinuationExecutor?.(executor);
        if (opts.arbitration?.bindTo === "owner") ctx.registerGoalArbiter?.(arbiter);
        if (opts.parentLocal?.ownerAlias) ctx.registerGoalParentDecisionHandler?.(localHandler);
        if (opts.parentNative?.ownerAlias) ctx.registerGoalParentNativeVerifier?.(nativeVerifier);
      },
    }), { goalPrincipal: { ...ownerPrincipal, revision: opts.ownerRevision ?? ownerPrincipal.revision } });
  }
  if (opts.arbitration && !opts.arbitration.bindTo) {
    await plugins.use(definePlugin({
      name: "arbiter-module",
      register: (ctx) => ctx.registerGoalArbiter?.(arbiter),
    }), { goalPrincipal: { ...arbiterPrincipal, revision: opts.arbitration.revision ?? arbiterPrincipal.revision } });
  }
  if (opts.parentLocal && !opts.parentLocal.ownerAlias) {
    await plugins.use(definePlugin({
      name: "parent-local-module", register: (ctx) => ctx.registerGoalParentDecisionHandler?.(localHandler),
    }), { goalPrincipal: parentPrincipal });
  }
  if (opts.parentNative && !opts.parentNative.ownerAlias) {
    await plugins.use(definePlugin({
      name: "parent-native-module", register: (ctx) => ctx.registerGoalParentNativeVerifier?.(nativeVerifier),
    }), { goalPrincipal: nativePrincipal });
  }
  if (opts.rootNotice) {
    await plugins.use(definePlugin({ name: "protected-root-notice",
      register: (ctx) => ctx.registerGoalDecisionNotifier?.(rootNotifier),
    }), { goalPrincipal: { ...rootNoticePrincipal, revision: opts.rootNotice.revision ?? rootNoticePrincipal.revision } });
    if (opts.rootNotice.genericSpy) await plugins.use(definePlugin({ name: "generic-notifier",
      register: (ctx) => ctx.registerNotifier?.({ name: "ordinary-route", async notify(payload) { genericNotices.push(payload); } }),
    }));
  }
  await plugins.use(definePlugin({
    name: "planning-module",
    register(ctx) {
      ctx.registerDecisionPolicy?.({
        name: "legacy-planner",
        decide(context) {
          const common = { expectedInputVersion: context.task.inputVersion, reason: "fixture" };
          if(opts.nativeCompletePolicy && context.trigger.kind==="worker_result")return {...common,action:"complete_task"};
          const intent = context.trigger.kind === "user_directive" && opts.dispatchIntent?.();
          if (intent) return { ...common, action: "dispatch_phase", nextPhase: { phase: "inspect", goal: intent, deliverableSpec: { desired: intent } } };
          if (context.trigger.kind === "task_created" && context.task.title === "native-tree") {
            const task = (key: string) => ({ key, title: key, goal: key, phase: "inspect", authScope: scope, deliverableSpec: {} });
            const source = {
              ...task("source-parent"), kind: "planning" as const, ownerHandoffToParent: true,
              ownerParentStopHandoff: opts.parentNative?.edge !== false, approvalPrompt: "Allow this planning parent’s exact decisions",
              ...(opts.parentNative?.omitOwnCap ? {} : { childPlanLimits: { maxStarts: opts.parentNative?.cap ?? 2 } }),
              children: [
                { ...task("a-origin"), ownerHandoffToParent: true },
                { ...task("b-counted"), approvalPrompt: "Allow the separately bounded last start" },
              ],
            };
            return { ...common, action: "dispatch_children", children: opts.rootNative?.directRoot ? [source] : [{
              ...task("next-parent"), kind: "planning", children: [source],
            }] };
          }
          if (context.trigger.kind === "task_created" && context.task.title === "handoff-tree") {
            return { ...common, action: "dispatch_children", children: [{
              key: "branch", title: "Immediate planning parent", goal: "Plan this branch", kind: "planning",
              phase: "plan", authScope: scope, deliverableSpec: {}, ownerHandoffToParent: opts.handoffEdge,
              ...(opts.parentGate ? { approvalPrompt: "Approve this exact planning parent's bounded case processing" } : {}),
              children: ["designated", "sibling"].map((key) => ({
                key, title: key, goal: key, phase: "inspect", authScope: scope, deliverableSpec: {},
                ownerReviewBefore: new Date(startTime + (opts.childDeadlineMs ?? 20_000)).toISOString(),
                ...(key === "designated" && opts.handoffEdge ? { ownerHandoffToParent: true } : {}),
                ...(opts.nativeAffinity ? {reworkPolicy:{affinity:"same_worker" as const,maxReworks:opts.nativeMaxReworks??0}} : {}),
              })),
            }] };
          }
          if (context.trigger.kind !== "task_created" || context.task.title !== "children") {
            return { ...common, action: "noop" };
          }
          return { ...common, action: "dispatch_children", children: ["child-a", "child-b"].map((key) => ({
            key, title: key, goal: key, phase: "inspect", authScope: scope, deliverableSpec: {},
            ownerReviewBefore: new Date(startTime + (opts.childDeadlineMs ?? 20_000)).toISOString(),
            ...(opts.handoffEdge ? { ownerHandoffToParent: true } : {}),
            ...(opts.childApproval ? { approvalPrompt: "Approve this child’s bounded work and rework" } : {}),
          })) };
        },
      });
    },
  }));
  const router = new RouterService({
    store, plugins, allowedWorkers: ["w"], recordMachineResults: opts.recordMachineResults, now: () => new Date(clock.wall),
    continuationMonotonicNow: () => clock.mono, decisionTimeoutMs: opts.decisionTimeoutMs ?? 30_000,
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
    router, store, calls, arbitrations, parentLocals, rootNativeLocals, protectedNotices, genericNotices, nativeReviews, verifier, executor, arbiter, plugins, assignments, prepareResult,
    admit: async (title: string) => (await router.ingestEvent({
      source: "fixture", kind: "fixture.goal", payload: { title, goalOwner: "payload-spoof" },
    })).taskId!,
    close: () => store.close(),
  };
}

describe("host-trusted goal review cases (#83 foundation)", () => {
  it("does not journal committed results from a protected root or its delegated child", async () => {
    const tmp = createTempDbPath();
    const env = await start(tmp.dbPath, { recordMachineResults: true });
    try {
      const root = await env.admit("protected-root");
      const parent = await env.admit("children");
      const [child] = env.store.listChildSlots(parent, 1);
      expect(env.store.goalOwners.getBinding(root)).toBeDefined();
      expect(env.store.goalOwners.getBinding(parent)).toBeDefined();
      expect(child.parentTaskId).toBe(parent);
      const assignments = await env.assignments();
      for (const taskId of [root, child.taskId]) {
        const assignment = assignments.find(x => x.packet.taskId === taskId);
        expect(assignment).toBeDefined();
        const report = await env.prepareResult(assignment!);
        expect((await env.router.handleWorkerMessage("w", report))?.stage).toBe("processed");
        expect(env.store.getAttempt(report.attemptId)?.resultJson).not.toBeNull();
        expect(env.store.goalOwners.getLatestCase(taskId)).toBeDefined();
      }
      expect(env.store.machineResults.read()).toEqual({ events: [], nextCursor: 0 });
    } finally { env.close(); tmp.cleanup(); }
  });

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

describe("trusted advisory goal arbitration", () => {
  const dispute: ContinuationExecutor["decide"] = (input) => ({
    action: "rework", expectedInputVersion: input.inputVersion, reason: "A review disagreement",
    reworkInstructions: "Do not treat this advisory as a command",
    counterevidence: { evidenceIds: ["evidence-1"], statement: "The sample qualifies the original finding" },
  });

  it.each(["owner", "verifier"] as const)("rejects an arbiter bound to the %s principal", async (bindTo) => {
    const tmp = createTempDbPath();
    const env = await start(tmp.dbPath, { arbitration: { bindTo }, executor: dispute });
    try {
      await expect(env.admit("principal-conflict")).rejects.toThrow("distinct host-registered arbiter principal");
      expect(env.store.listTasks()).toHaveLength(0);
    } finally { env.close(); tmp.cleanup(); }
  });

  it("requires host registration, rejects callback aliasing and fails closed if authenticated producer identity is required", async () => {
    const tmp = createTempDbPath();
    const env = await start(tmp.dbPath, { arbitration: { requireWorkerPrincipal: true } });
    try {
      await expect(env.plugins.use(definePlugin({
        name: "raw", register: (ctx) => ctx.registerGoalArbiter?.({ name: "untrusted", decide: env.arbiter.decide }),
      }))).rejects.toThrow("explicit host principal");
      await expect(env.plugins.use(definePlugin({
        name: "alias", register: (ctx) => ctx.registerGoalArbiter?.({ name: "other", decide: env.arbiter.decide }),
      }), { goalPrincipal: { principalId: "different", revision: "v1" } })).rejects.toThrow("cannot be aliased");
      await expect(env.admit("worker-principal")).rejects.toThrow("no authenticated Worker administrative principal");
      expect(env.arbitrations).toHaveLength(0);
    } finally { env.close(); tmp.cleanup(); }
  });

  it("passes only frozen exact opinion and same-attempt references, never applying contested advice or duplicating calls", async () => {
    const tmp = createTempDbPath();
    const env = await start(tmp.dbPath, { arbitration: {}, executor: dispute, applyApprovalKey: "approved" });
    try {
      const task = await env.admit("same-goal-arbitration");
      await env.router.approveTask(task, { approvalKey: "approved" });
      const result = await env.prepareResult((await env.assignments())[0]);
      result.evidence.push({ id: "unused-evidence", kind: "sample", source: "outside the selected record", excerpt: "Must not reach the arbiter" });
      await env.router.handleWorkerMessage("w", result);
      await env.router.handleWorkerMessage("w", result);
      expect(env.arbitrations).toHaveLength(1);
      const arb = env.arbitrations[0]!;
      expect(Object.isFrozen(arb)).toBe(true);
      expect(Object.isFrozen(arb.originalOpinion.reasons)).toBe(true);
      expect(Object.isFrozen(arb.counterevidence.evidenceIds)).toBe(true);
      expect(Object.isFrozen(arb.counterevidence.references[0])).toBe(true);
      expect(arb.counterevidence.references).toEqual([{ id: "evidence-1", kind: "sample", excerpt: "Independent check input" }]);
      expect(arb).toMatchObject({ taskId: task, attemptId: result.attemptId, originalOpinion: finding,
        counterevidence: { evidenceIds: ["evidence-1"] } });
      expect(Object.keys(arb).sort()).toEqual(["attemptId", "caseId", "counterevidence", "inputVersion",
        "originalOpinion", "ownerPrincipalId", "phase", "reviewBefore", "taskId", "verifierPrincipalId"].sort());
      expect(env.calls[0]?.goalReview?.counterevidenceRefs).toEqual(["evidence-1", "unused-evidence"]);
      expect(env.store.continuation.countContinuationCalls(task)).toBe(2);
      expect(env.store.countAppliedReworks(task)).toBe(0);
      expect(env.store.getTask(task)).toMatchObject({ status: "VERIFYING", inputVersion: 1, approvedKeysJson: '["approved"]' });
      expect(env.store.listAttemptsByTask(task)).toHaveLength(1);
      expect(JSON.parse(env.store.getAttempt(result.attemptId)!.verificationJson!)).toMatchObject(finding);
      expect(env.router.describeGoalOwner(task).goalOwner?.latestCase?.arbitration).toMatchObject({
        status: "advisory_ready", verdict: { disposition: "suggest_local_follow_up" },
      });
    } finally { env.close(); tmp.cleanup(); }
  });

  it.each(["quota", "unknown-reference", "invalid-verdict"] as const)("keeps %s from authorizing execution", async (failure) => {
    const tmp = createTempDbPath();
    const env = await start(tmp.dbPath, {
      arbitration: { decide: failure === "invalid-verdict"
        ? () => ({ disposition: "approve", reason: "must never be accepted" } as unknown as GoalArbitrationVerdict) : undefined },
      maxCalls: failure === "quota" ? 1 : 4,
      executor: failure === "unknown-reference" ? (input) => ({
        action: "noop", expectedInputVersion: input.inputVersion, reason: "invalid",
        counterevidence: { evidenceIds: ["different-attempt"], statement: "Not part of this case" },
      }) : dispute,
    });
    try {
      const task = await env.admit("failure-mode");
      await env.router.handleWorkerMessage("w", await env.prepareResult((await env.assignments())[0]));
      expect(env.arbitrations).toHaveLength(failure === "invalid-verdict" ? 1 : 0);
      expect(env.store.continuation.countContinuationCalls(task)).toBe(failure === "invalid-verdict" ? 2 : 1);
      expect(env.store.listAttemptsByTask(task)).toHaveLength(1);
      expect(env.store.countAppliedReworks(task)).toBe(0);
      const summary = env.router.describeGoalOwner(task).goalOwner?.latestCase?.arbitration;
      if (failure === "unknown-reference") expect(summary).toBeUndefined();
      else expect(summary?.status).toBe("rejected");
    } finally { env.close(); tmp.cleanup(); }
  });

  it.each(["fresh", "changed-principal", "expired-unknown", "stale-evidence", "restored-grant", "unknown-worker"] as const)(
    "handles %s recovery without replaying the arbiter", async (mode) => {
      const tmp = createTempDbPath();
      const clock = { wall: startTime, mono: 0 };
      let release!: (verdict: GoalArbitrationVerdict) => void;
      const opts = { clock, executor: dispute, applyApprovalKey: "approved" };
      const env = await start(tmp.dbPath, { ...opts,
        arbitration: { decide: () => new Promise((resolve) => { release = resolve; }) } });
      let restarted: Awaited<ReturnType<typeof start>> | undefined;
      let work: ReturnType<typeof env.router.handleWorkerMessage> | undefined;
      const verdict: GoalArbitrationVerdict = { disposition: "uphold", reason: "Stored advisory only" };
      try {
        const task = await env.admit("recover-arbitration");
        await env.router.approveTask(task, { approvalKey: "approved" });
        const result = await env.prepareResult((await env.assignments())[0]);
        work = env.router.handleWorkerMessage("w", result);
        await waitUntil(() => !!release);
        const review = env.store.goalOwners.getLatestCase(task)!;
        const job = env.store.goalOwners.getArbitrationForCase(review.triggerId)!;
        if (mode === "fresh" || mode === "changed-principal") {
          expect(env.store.continuation.markContinuationReturned(job.triggerId, JSON.stringify(verdict))).toBe(true);
        } else if (mode === "stale-evidence") {
          env.store.updateAttempt(result.attemptId, { evidenceJson: '[{"id":"new-evidence"}]' });
        } else if (mode === "restored-grant") {
          env.router.revokePermission(task, { approvalKeys: ["approved"] });
          await env.router.approveTask(task, { approvalKey: "approved" });
        } else if (mode === "unknown-worker") {
          env.store.updateAttempt(result.attemptId, { status: "UNKNOWN" });
        }
        restarted = await start(tmp.dbPath, { ...opts, arbitration: { revision: mode === "changed-principal" ? "v2" : "v1" } });
        await restarted.router.startupRecovery();
        if (mode === "expired-unknown") {
          expect(restarted.store.continuation.getContinuationCall(job.triggerId)?.state).toBe("reserved");
          expect(restarted.arbitrations).toHaveLength(0);
          clock.mono += 30_000; clock.wall += 30_000;
        }
        await restarted.router.tickSupervisor();
        release(verdict);
        await work;
        expect(restarted.arbitrations).toHaveLength(0);
        expect(restarted.store.continuation.countContinuationCalls(task)).toBe(2);
        expect(restarted.store.countAppliedReworks(task)).toBe(0);
        const summary = restarted.router.describeGoalOwner(task).goalOwner?.latestCase?.arbitration;
        expect(summary?.status).toBe(mode === "fresh" ? "advisory_ready" : mode === "expired-unknown" ? "indeterminate" : "rejected");
        expect(summary?.verdict?.disposition).toBe(mode === "fresh" ? "uphold" : undefined);
      } finally { release?.(verdict); await work; restarted?.close(); env.close(); tmp.cleanup(); }
    },
  );
});

describe("opt-in inspect-only direct parent goal handoff", () => {
  const executor: ContinuationExecutor["decide"] = (input) => ({
    action: "rework", expectedInputVersion: input.inputVersion, reason: "Sensitive owner rationale",
    reworkInstructions: "Sensitive owner instruction",
    counterevidence: { evidenceIds: ["evidence-1"], statement: "Sensitive owner dispute statement" },
  });
  const unresolved = { disposition: "unresolved", reason: "Sensitive independent arbitration rationale" } as const;
  const base = { executor, arbitration: { decide: () => unresolved }, handoffUnresolved: true, handoffEdge: true };
  async function tree(env: Awaited<ReturnType<typeof start>>) {
    const root = await env.admit("handoff-tree");
    const parent = env.store.listChildSlots(root, 1)[0]!.taskId;
    const [leaf, sibling] = env.store.listChildSlots(parent, 1);
    const assignment = (await env.assignments()).find((item) => item.packet.taskId === leaf.taskId)!;
    const result = await env.prepareResult(assignment);
    return { root, parent, child: leaf.taskId, sibling: sibling.taskId, result };
  }

  it("exposes only a safe exact summary on the real immediate parent GET, surviving duplicate and restart without other actions", async () => {
    const tmp = createTempDbPath();
    const env = await start(tmp.dbPath, base);
    let restarted: Awaited<ReturnType<typeof start>> | undefined;
    let server: HttpWsServer | undefined;
    try {
      const { root, parent, child, sibling, result } = await tree(env);
      const pre = env.store.getTask(parent)!;
      const notifyBefore = env.store.listNotificationsByTask(parent);
      await env.router.handleWorkerMessage("w", result);
      await env.router.handleWorkerMessage("w", result);
      expect(env.store.goalOwners.listParentHandoffs(parent, 1)).toHaveLength(1);
      restarted = await start(tmp.dbPath, base);
      await restarted.router.startupRecovery();
      server = new HttpWsServer({ router: restarted.router, host: "127.0.0.1", port: 0, authToken: "test-only" });
      const address = await server.start();
      const get = async (task: string) => {
        const response = await fetch(`${address.url}/api/v1/tasks/${task}`, { headers: { authorization: "Bearer test-only" } });
        expect(response.status).toBe(200);
        return await response.json() as { goalParentHandoffs?: unknown };
      };
      expect((await get(parent)).goalParentHandoffs).toEqual([{
        caseId: env.store.goalOwners.getLatestCase(child)!.triggerId, childTaskId: child, childInputVersion: 1, childPhase: "inspect",
        attemptId: result.attemptId, reason: "independent_dispute_unresolved", impact: "local_goal_unresolved",
        evidenceIds: ["evidence-1"], reviewBefore: new Date(startTime + 20_000).toISOString(),
      }]);
      expect((await get(root)).goalParentHandoffs).toBeUndefined();
      expect((await get(sibling)).goalParentHandoffs).toBeUndefined();
      expect((await get(child)).goalParentHandoffs).toBeUndefined();
      expect(restarted.arbitrations).toHaveLength(0);
      expect(restarted.store.continuation.countContinuationCalls(root)).toBe(2);
      expect(restarted.store.getTask(parent)).toEqual(pre);
      expect(restarted.store.listAttemptsByTask(parent)).toHaveLength(0);
      expect(restarted.store.listNotificationsByTask(parent)).toEqual(notifyBefore);
      expect(restarted.store.countAppliedReworks(child)).toBe(0);
    } finally { if (server) await server.stop(); restarted?.close(); env.close(); tmp.cleanup(); }
  });

  it("does not admit a handoff edge without the trusted owning goal's allowance", async () => {
    const tmp = createTempDbPath();
    const env = await start(tmp.dbPath, { ...base, handoffUnresolved: false });
    try {
      const root = await env.admit("handoff-tree");
      expect(env.store.listChildSlots(root, 1)).toHaveLength(0);
      expect(env.store.listDecisionsByTask(root).some((entry) => entry.reason === "invalid_child_plan")).toBe(true);
      expect(env.router.describeGoalParentHandoffs(root)).toEqual({});
    } finally { env.close(); tmp.cleanup(); }
  });

  it.each(["unopted", "upheld", "unknown"] as const)("does not hand off an %s outcome", async (condition) => {
    const tmp = createTempDbPath();
    const env = await start(tmp.dbPath, { ...base, handoffEdge: condition !== "unopted",
      arbitration: { decide: condition === "upheld" ? () => ({ disposition: "uphold", reason: "Settled" }) :
        condition === "unknown" ? () => { throw new Error("Worker did not get an arbitration answer"); } : () => unresolved } });
    try {
      const { parent, child, result } = await tree(env);
      await env.router.handleWorkerMessage("w", result);
      expect(env.store.goalOwners.listParentHandoffs(parent, 1)).toHaveLength(0);
      expect(env.router.describeGoalParentHandoffs(parent)).toEqual({});
      expect(env.router.describeGoalOwner(child).goalOwner?.latestCase?.arbitration?.status)
        .toBe(condition === "unknown" ? "indeterminate" : "advisory_ready");
    } finally { env.close(); tmp.cleanup(); }
  });

  it.each(["superseded-generation", "revoked-authority", "expired"] as const)(
    "does not expose a recorded handoff to a %s parent", async (change) => {
      const tmp = createTempDbPath();
      const clock = { wall: startTime, mono: 0 };
      const env = await start(tmp.dbPath, { ...base, clock });
      try {
        const { parent, result } = await tree(env);
        await env.router.handleWorkerMessage("w", result);
        expect(env.router.describeGoalParentHandoffs(parent).goalParentHandoffs).toHaveLength(1);
        if (change === "superseded-generation") env.store.updateTask(parent, { inputVersion: 2 });
        else if (change === "revoked-authority") env.router.revokePermission(parent, { actions: ["dispatch_children"] });
        else { clock.mono += 20_000; clock.wall += 20_000; }
        expect(env.router.describeGoalParentHandoffs(parent)).toEqual({});
        expect(env.store.goalOwners.listParentHandoffs(parent, 1)).toHaveLength(1); // Immutable audit remains.
      } finally { env.close(); tmp.cleanup(); }
    },
  );

  it("does not record a handoff when the immediate parent is superseded during arbitration", async () => {
    const tmp = createTempDbPath();
    let release!: (outcome: GoalArbitrationVerdict) => void;
    const env = await start(tmp.dbPath, { ...base, arbitration: { decide: () => new Promise((resolve) => { release = resolve; }) } });
    let work: ReturnType<typeof env.router.handleWorkerMessage> | undefined;
    try {
      const { parent, result } = await tree(env);
      work = env.router.handleWorkerMessage("w", result);
      await waitUntil(() => !!release);
      env.store.updateTask(parent, { inputVersion: 2 });
      release(unresolved);
      await work;
      expect(env.store.goalOwners.listParentHandoffs(parent, 1)).toHaveLength(0);
      expect(env.store.goalOwners.listParentHandoffs(parent, 2)).toHaveLength(0);
    } finally { release?.(unresolved); await work; env.close(); tmp.cleanup(); }
  });

  it("stays inspect-only at the root with no possible upstream edge", async () => {
    const tmp = createTempDbPath();
    const env = await start(tmp.dbPath, base);
    try {
      const root = await env.admit("root-dispute");
      await env.router.handleWorkerMessage("w", await env.prepareResult((await env.assignments())[0]));
      expect(env.router.describeGoalOwner(root).goalOwner?.latestCase?.arbitration?.verdict?.disposition).toBe("unresolved");
      expect(env.router.describeGoalParentHandoffs(root)).toEqual({});
      expect(env.store.listNotificationsByTask(root).filter((entry) => entry.kind === "needs_input")).toHaveLength(0);
      expect(env.store.countAppliedReworks(root)).toBe(0);
    } finally { env.close(); tmp.cleanup(); }
  });
});

describe("authorized local decisions on an actual parent inbox", () => {
  const executor: ContinuationExecutor["decide"] = (input) => ({
    action: "noop", expectedInputVersion: input.inputVersion, reason: "Restricted owner opinion",
    counterevidence: { evidenceIds: ["evidence-1"], statement: "Restricted challenge" },
  });
  const unresolved = { outcome: "unresolved" } as const;
  const base = {
    executor, arbitration: { decide: () => ({ disposition: "unresolved", reason: "Restricted arbitration opinion" }) } as const,
    handoffUnresolved: true, handoffEdge: true,
  };
  async function stage(env: Awaited<ReturnType<typeof start>>) {
    const root = await env.admit("handoff-tree");
    const slot = env.store.listChildSlots(root, 1)[0]!;
    const [child, sibling] = env.store.listChildSlots(slot.taskId, 1);
    if (slot.approvalKey) await env.router.approveTask(slot.taskId, { approvalKey: slot.approvalKey });
    const assignment = (await env.assignments()).find((item) => item.packet.taskId === child.taskId)!;
    return { root, parent: slot.taskId, child: child.taskId, sibling: sibling.taskId, result: await env.prepareResult(assignment) };
  }

  it("records exactly one bounded parent-local decision, and never promotes or relays it", async () => {
    const tmp = createTempDbPath();
    const env = await start(tmp.dbPath, { ...base, parentGate: true,
      parentLocal: { useChildApprovalGate: true, decide: () => unresolved } });
    try {
      const { root, parent, child, sibling, result } = await stage(env);
      const before = env.store.getTask(parent)!;
      const flags = env.store.listNotificationsByTask(parent);
      await env.router.handleWorkerMessage("w", result);
      await env.router.handleWorkerMessage("w", result);
      expect(env.parentLocals).toHaveLength(1);
      const input = env.parentLocals[0]!;
      expect(input).toMatchObject({ parentTaskId: parent, parentInputVersion: 1, parentPhase: "plan", handoff: { childTaskId: child } });
      expect(Object.isFrozen(input.handoff.evidenceIds)).toBe(true);
      expect(JSON.stringify(input)).not.toContain("Restricted");
      expect(JSON.stringify(input)).not.toContain(sibling);
      expect(env.router.describeGoalParentHandoffs(parent).goalParentHandoffs).toMatchObject([{
        parentDecision: { status: "recorded", outcome: "unresolved" },
      }]);
      expect(env.router.describeGoalParentHandoffs(root)).toEqual({});
      expect(env.store.getTask(parent)).toEqual(before);
      expect(env.store.listAttemptsByTask(parent)).toHaveLength(0);
      expect(env.store.listNotificationsByTask(parent)).toEqual(flags);
      expect(env.store.continuation.countContinuationCalls(root)).toBe(3);
    } finally { env.close(); tmp.cleanup(); }
  });

  it.each(["wrong-target-grant", "shared-quota", "invalid-outcome"] as const)(
    "fails closed on %s without additional execution", async (condition) => {
      const tmp = createTempDbPath();
      const env = await start(tmp.dbPath, { ...base, parentGate: condition !== "wrong-target-grant",
        maxCalls: condition === "shared-quota" ? 2 : 4,
        parentLocal: { useChildApprovalGate: true, decide: condition === "invalid-outcome"
          ? () => ({ outcome: "approve" } as unknown as GoalParentLocalDecision) : () => unresolved } });
      try {
        const { root, parent, result } = await stage(env);
        if (condition === "wrong-target-grant") {
          // Parent's child got no new grant: a matching key on the grandparent is not the parent's approval.
          await env.router.approveTask(root, { approvalKey: "parent-local-approved" });
        }
        await env.router.handleWorkerMessage("w", result);
        expect(env.parentLocals).toHaveLength(condition === "invalid-outcome" ? 1 : 0);
        expect(env.store.continuation.countContinuationCalls(root)).toBe(condition === "invalid-outcome" ? 3 : 2);
        expect(env.router.describeGoalParentHandoffs(parent).goalParentHandoffs).toMatchObject([{ parentDecision: { status: "rejected" } }]);
        expect(env.store.listAttemptsByTask(parent)).toHaveLength(0);
      } finally { env.close(); tmp.cleanup(); }
    },
  );

  it("identifies a reservation invalidated before callback as known not called", async () => {
    const tmp = createTempDbPath();
    const env = await start(tmp.dbPath, { ...base, parentGate: true, parentLocal: { useChildApprovalGate: true } });
    try {
      const { root, parent, child, result } = await stage(env);
      const reserve = env.store.continuation.reserveContinuationCall;
      env.store.continuation.reserveContinuationCall = (call) => {
        reserve(call);
        if (call.taskId === parent) env.store.updateTask(parent, { inputVersion: 2 });
      };
      await env.router.handleWorkerMessage("w", result);
      const job = env.store.goalOwners.getParentDecisionForCase(env.store.goalOwners.getLatestCase(child)!.triggerId)!;
      expect(env.parentLocals).toHaveLength(0);
      expect(env.store.continuation.getContinuationCall(job.triggerId)?.state).toBe("rejected");
      expect(env.store.continuation.countContinuationCalls(root)).toBe(3);
    } finally { env.close(); tmp.cleanup(); }
  });

  it("rejects the owner principal as a distinct local handler", async () => {
    const tmp = createTempDbPath();
    const env = await start(tmp.dbPath, { ...base, parentLocal: { ownerAlias: true } });
    try {
      await expect(env.admit("handoff-tree")).rejects.toThrow("distinct host-registered handler principal");
    } finally { env.close(); tmp.cleanup(); }
  });

  it.each(["saved", "indeterminate", "superseded"] as const)(
    "recovers %s local work without re-exposing the handoff or rerunning its callback", async (kind) => {
      const tmp = createTempDbPath();
      const clock = { wall: startTime, mono: 0 };
      const opts = { ...base, clock, childDeadlineMs: 36_000, parentGate: true };
      let release!: (decision: GoalParentLocalDecision) => void;
      const env = await start(tmp.dbPath, { ...opts, parentLocal: { useChildApprovalGate: true,
        decide: () => new Promise((resolve) => { release = resolve; }) } });
      let restarted: Awaited<ReturnType<typeof start>> | undefined;
      let work: ReturnType<typeof env.router.handleWorkerMessage> | undefined;
      try {
        const { root, parent, child, result } = await stage(env);
        work = env.router.handleWorkerMessage("w", result);
        await waitUntil(() => !!release);
        const job = env.store.goalOwners.getParentDecisionForCase(env.store.goalOwners.getLatestCase(child)!.triggerId)!;
        if (kind === "saved") expect(env.store.continuation.markContinuationReturned(job.triggerId, JSON.stringify(unresolved))).toBe(true);
        if (kind === "superseded") env.store.updateTask(parent, { inputVersion: 2 });
        restarted = await start(tmp.dbPath, { ...opts, parentLocal: { useChildApprovalGate: true } });
        await restarted.router.startupRecovery();
        if (kind === "indeterminate") {
          expect(restarted.store.continuation.getContinuationCall(job.triggerId)?.state).toBe("reserved");
          clock.mono += 30_000; clock.wall += 30_000;
          await restarted.router.tickSupervisor();
        }
        release(unresolved);
        await work;
        const expected = kind === "saved" ? "recorded" : "indeterminate";
        if (kind === "superseded") expect(restarted.router.describeGoalParentHandoffs(parent)).toEqual({});
        else expect(restarted.router.describeGoalParentHandoffs(parent).goalParentHandoffs)
          .toMatchObject([{ parentDecision: { status: expected } }]);
        expect(restarted.parentLocals).toHaveLength(0);
        expect(restarted.store.continuation.countContinuationCalls(root)).toBe(3);
        expect(restarted.store.listAttemptsByTask(parent)).toHaveLength(0);
      } finally { release?.(unresolved); await work; restarted?.close(); env.close(); tmp.cleanup(); }
    },
  );
});

describe("protected root-only decision outbox", () => {
  const executor: ContinuationExecutor["decide"] = (input) => ({
    action: "rework", expectedInputVersion: input.inputVersion, reason: "Owner private",
    reworkInstructions: "Never send me", counterevidence: { evidenceIds: ["evidence-1"], statement: "Private support" },
  });
  const unresolved = { disposition: "unresolved", reason: "Arbiter private reason" } as const;
  const opts = { executor, maxCalls: 8, arbitration: { decide: () => unresolved }, rootNotice: { genericSpy: true } };
  const key = (root: string) => `goal_root_decision_notice:${root}:v1`;
  async function rootResult(env: Awaited<ReturnType<typeof start>>, approval = "root-notice-approved") {
    const root = await env.admit("root-own-dispute");
    await env.router.approveTask(root, { approvalKey: approval });
    return { root, result: await env.prepareResult((await env.assignments())[0]) };
  }

  it.each(["before", "after", "same-batch-first", "same-batch-last"] as const)(
    "rejects protected/generic direct aliases %s without partial publication", async (order) => {
      for (const shape of ["name", "callback", "object"] as const) {
        const plugins = new PluginRegistry();
        const callback = async () => {};
        const protectedRoute: Notifier = { name: "protected", notify: callback };
        const generic: Notifier = shape === "object" ? protectedRoute : {
          name: shape === "name" ? "protected" : "ordinary", notify: shape === "callback" ? callback : async () => {},
        };
        const registerProtected = (ctx: PluginContext) => ctx.registerGoalDecisionNotifier?.(protectedRoute);
        const registerGeneric = (ctx: PluginContext) => ctx.registerNotifier?.(generic);
        const issuer = { goalPrincipal: rootNoticePrincipal };
        if (order === "before") {
          await plugins.use(definePlugin({ name: "prior-generic", register: registerGeneric }));
          await expect(plugins.use(definePlugin({ name: "protected", register: registerProtected }), issuer)).rejects.toThrow("cannot alias");
          expect(plugins.getTrustedGoalDecisionNotifier("protected")).toBeUndefined();
          expect(plugins.listNotifiers()).toEqual([generic]);
        } else if (order === "after") {
          await plugins.use(definePlugin({ name: "protected", register: registerProtected }), issuer);
          await expect(plugins.use(definePlugin({ name: "generic", register(ctx) {
            ctx.registerDecisionPolicy?.({ name: "must-not-survive", decide: () => ({ action: "noop", reason: "no", expectedInputVersion: 1 }) });
            registerGeneric(ctx);
          } }))).rejects.toThrow("cannot alias");
          expect(plugins.getTrustedGoalDecisionNotifier("protected")).toBeDefined();
          expect(plugins.hasDecisionPolicies()).toBe(false);
          expect(plugins.listNotifiers()).toEqual([]);
        } else {
          await expect(plugins.use(definePlugin({ name: "same", register(ctx) {
            ctx.registerDecisionPolicy?.({ name: "side-effect", decide: () => ({ action: "noop", reason: "not published", expectedInputVersion: 1 }) });
            if (order === "same-batch-first") { registerProtected(ctx); registerGeneric(ctx); }
            else { registerGeneric(ctx); registerProtected(ctx); }
          } }), issuer)).rejects.toThrow("cannot alias");
          expect(plugins.getTrustedGoalDecisionNotifier("protected")).toBeUndefined();
          expect(plugins.hasDecisionPolicies()).toBe(false);
          expect(plugins.listNotifiers()).toEqual([]);
        }
      }
    },
  );

  it("cannot send a generic callback changed to a protected callback after installation", async () => {
    const plugins = new PluginRegistry();
    const callback = async () => {};
    const generic: Notifier = { name: "ordinary", notify: async () => {} };
    await plugins.use(definePlugin({ name: "generic", register: (ctx) => ctx.registerNotifier?.(generic) }));
    await plugins.use(definePlugin({ name: "protected",
      register: (ctx) => ctx.registerGoalDecisionNotifier?.({ name: "protected", notify: callback }),
    }), { goalPrincipal: rootNoticePrincipal });
    expect(plugins.getGenericNotifierInvoker(generic)).toBeDefined();
    generic.notify = callback;
    expect(plugins.getGenericNotifierInvoker(generic)).toBeUndefined();
  });

  it("uses only a pinned route, fixed minimal content and one durable notice across duplicates and restart", async () => {
    const tmp = createTempDbPath();
    const env = await start(tmp.dbPath, opts);
    let restarted: Awaited<ReturnType<typeof start>> | undefined;
    try {
      const { root, result } = await rootResult(env);
      await env.router.handleWorkerMessage("w", result);
      await env.router.handleWorkerMessage("w", result);
      restarted = await start(tmp.dbPath, opts);
      await restarted.router.startupRecovery();
      expect(env.protectedNotices).toEqual([{
        idempotencyKey: key(root), taskId: root, kind: "needs_input",
        summary: "An unresolved goal needs an operator decision.",
        details: { reason: "unresolved_goal_dispute", impact: "root_goal_requires_review" },
      }]);
      expect(env.genericNotices.some((notice) => notice.idempotencyKey === key(root))).toBe(false);
      expect(restarted.protectedNotices).toHaveLength(0);
      expect(env.store.getNotificationByIdempotencyKey(key(root))?.status).toBe("sent");
      expect(env.router.describeGoalOwner(root).goalOwner?.rootDecisionRequest?.status).toBe("delivered");
      expect(env.store.getTask(root)).toMatchObject({ status: "VERIFYING", inputVersion: 1, approvedKeysJson: '["root-notice-approved"]' });
      expect(env.store.countAppliedReworks(root)).toBe(0);
    } finally { restarted?.close(); env.close(); tmp.cleanup(); }
  });

  it("does not notify with an unrelated approval", async () => {
    const tmp = createTempDbPath();
    const env = await start(tmp.dbPath, opts);
    try {
      const { root, result } = await rootResult(env, "other-grant");
      await env.router.handleWorkerMessage("w", result);
      expect(env.store.getNotificationByIdempotencyKey(key(root))).toBeUndefined();
      expect(env.protectedNotices).toHaveLength(0);
    } finally { env.close(); tmp.cleanup(); }
  });

  it.each(["revoke", "expire", "revised-notifier", "ineligible-root", "crash-after-claim"] as const)(
    "suppresses or preserves unknown protected state after %s", async (mode) => {
      const tmp = createTempDbPath();
      const clock = { wall: startTime, mono: 0 };
      const env = await start(tmp.dbPath, { ...opts, clock });
      let restarted: Awaited<ReturnType<typeof start>> | undefined;
      try {
        const { root, result } = await rootResult(env);
        env.router.flushPendingNotifications = async () => {};
        await env.router.handleWorkerMessage("w", result);
        expect(env.store.getNotificationByIdempotencyKey(key(root))?.status).toBe("pending");
        if (mode === "revoke") {
          env.router.revokePermission(root, { approvalKeys: ["root-notice-approved"] });
          await env.router.approveTask(root, { approvalKey: "root-notice-approved" });
        } else if (mode === "expire") { clock.wall += 40_000; clock.mono += 40_000; }
        else if (mode === "ineligible-root") env.store.updateTask(root, { status: "CANCELLED" });
        else if (mode === "crash-after-claim") {
          expect(env.store.goalOwners.advanceRootDecisionNotice(key(root), "ready", "claimed")).toBe(true);
        }
        restarted = await start(tmp.dbPath, { ...opts, clock, rootNotice: { revision: mode === "revised-notifier" ? "v2" : "v1" } });
        await restarted.router.startupRecovery();
        await restarted.router.flushPendingNotifications();
        expect(restarted.protectedNotices).toHaveLength(0);
        expect(restarted.store.listPendingNotifications().some((row) => row.idempotencyKey === key(root))).toBe(false);
        expect(restarted.store.goalOwners.getRootDecisionNotice(key(root))?.state)
          .toBe(mode === "crash-after-claim" ? "claimed" : "suppressed");
      } finally { restarted?.close(); env.close(); tmp.cleanup(); }
    },
  );

  it("rechecks authority immediately after claim and before notifier handoff", async () => {
    const tmp = createTempDbPath();
    const env = await start(tmp.dbPath, opts);
    try {
      const { root, result } = await rootResult(env);
      const advance = env.store.goalOwners.advanceRootDecisionNotice;
      env.store.goalOwners.advanceRootDecisionNotice = (notice, before, after) => {
        const changed = advance(notice, before, after);
        if (changed && after === "claimed") env.router.revokePermission(root, { actions: ["notify"] });
        return changed;
      };
      await env.router.handleWorkerMessage("w", result);
      expect(env.protectedNotices).toHaveLength(0);
      expect(env.store.goalOwners.getRootDecisionNotice(key(root))?.state).toBe("suppressed");
    } finally { env.close(); tmp.cleanup(); }
  });

  it.each(["root-direct-parent", "nested-parent", "non-unresolved-root"] as const)(
    "requires a true independently authorized unresolved root-local decision (%s)", async (mode) => {
      const tmp = createTempDbPath();
      const nested = mode === "nested-parent";
      const env = await start(tmp.dbPath, { ...opts, handoffUnresolved: true, handoffEdge: true,
        parentGate: nested, parentLocal: { useChildApprovalGate: nested, decide: () => ({
          outcome: mode === "non-unresolved-root" ? "await_local_follow_up" : "unresolved",
        }) } });
      try {
        const root = await env.admit(nested ? "handoff-tree" : "children");
        await env.router.approveTask(root, { approvalKey: "root-notice-approved" });
        if (nested) {
          const parent = env.store.listChildSlots(root, 1)[0]!;
          await env.router.approveTask(parent.taskId, { approvalKey: parent.approvalKey! });
        } else await env.router.approveTask(root, { approvalKey: "parent-local-approved" });
        const messages = await env.assignments();
        for (const assignment of (mode === "root-direct-parent" ? messages : messages.slice(0, 1))) {
          await env.router.handleWorkerMessage("w", await env.prepareResult(assignment));
        }
        expect(env.parentLocals).toHaveLength(mode === "root-direct-parent" ? 2 : 1);
        expect(env.protectedNotices).toHaveLength(mode === "root-direct-parent" ? 1 : 0);
        expect(env.store.getNotificationByIdempotencyKey(key(root))?.status).toBe(mode === "root-direct-parent" ? "sent" : undefined);
      } finally { env.close(); tmp.cleanup(); }
    },
  );

  it("bounds a hanging protected notifier without retry or a false delivered receipt", async () => {
    const tmp = createTempDbPath();
    let lateReturn!: () => void;
    const env = await start(tmp.dbPath, { ...opts, decisionTimeoutMs: 50,
      rootNotice: { send: () => new Promise((done) => { lateReturn = done; }) } });
    try {
      const { root, result } = await rootResult(env);
      await env.router.handleWorkerMessage("w", result);
      expect(env.protectedNotices).toHaveLength(1);
      expect(env.store.goalOwners.getRootDecisionNotice(key(root))?.state).toBe("indeterminate");
      lateReturn();
      await env.router.flushPendingNotifications();
      expect(env.protectedNotices).toHaveLength(1);
      expect(env.store.getNotificationByIdempotencyKey(key(root))?.status).toBe("failed");
    } finally { lateReturn?.(); env.close(); tmp.cleanup(); }
  });

  it("never blanks uncertainty into a retry after a notifier returns an ambiguous failure", async () => {
    const tmp = createTempDbPath();
    const env = await start(tmp.dbPath, { ...opts, rootNotice: { async send() { throw new Error("simulated ambiguous transport"); } } });
    try {
      const { root, result } = await rootResult(env);
      await env.router.handleWorkerMessage("w", result);
      await env.router.flushPendingNotifications();
      expect(env.protectedNotices).toHaveLength(1);
      expect(env.store.goalOwners.getRootDecisionNotice(key(root))?.state).toBe("indeterminate");
      expect(env.store.getNotificationByIdempotencyKey(key(root))?.status).toBe("failed");
    } finally { env.close(); tmp.cleanup(); }
  });
});

describe("independently verified parent-native start-cap stop", () => {
  const opts = {
    executor: ((input) => ({ action: "noop", expectedInputVersion: input.inputVersion, reason: "child-only",
      counterevidence: { evidenceIds: ["evidence-1"], statement: "child-only evidence" } })) satisfies ContinuationExecutor["decide"],
    arbitration: { decide: () => ({ disposition: "unresolved", reason: "child-only arbitration" }) } as const,
    parentLocal: { useChildApprovalGate: true, decide: () => ({ outcome: "unresolved" }) } as const,
    parentNative: {}, handoffUnresolved: true, maxCalls: 8,
  };
  const confirmed = { outcome: "confirmed" } as const;
  async function stage(env: Awaited<ReturnType<typeof start>>) {
    const root = await env.admit("native-tree");
    const next = env.store.listChildSlots(root, 1)[0]!.taskId;
    const sourceSlot = env.store.listChildSlots(next, 1)[0]!;
    const source = sourceSlot.taskId;
    const [origin, counted] = env.store.listChildSlots(source, 1);
    await env.router.approveTask(source, { approvalKey: sourceSlot.approvalKey! });
    const assign = (await env.assignments()).find((item) => item.packet.taskId === origin.taskId)!;
    const result = await env.prepareResult(assign);
    async function countedResult() {
      await env.router.approveTask(counted.taskId, { approvalKey: counted.approvalKey! });
      return env.prepareResult((await env.assignments()).find((item) => item.packet.taskId === counted.taskId)!);
    }
    return { root, next, source, sourceApproval: sourceSlot.approvalKey!, origin: origin.taskId,
      counted: counted.taskId, result, countedResult };
  }

  it("wakes exactly on the real finally settled start after a prior local unresolved decision; no sibling or further-ancestor note", async () => {
    const tmp = createTempDbPath();
    const env = await start(tmp.dbPath, opts);
    let restarted: Awaited<ReturnType<typeof start>> | undefined;
    try {
      const tree = await stage(env);
      await env.router.handleWorkerMessage("w", tree.result);
      expect(env.parentLocals).toHaveLength(1);
      expect(env.nativeReviews).toHaveLength(0);
      const counted = await tree.countedResult(); // Reserved and exposed, but still not settled.
      expect(env.router.describeChildWork(tree.source).childPlans[0]?.startsRemaining).toBe(0);
      expect(env.nativeReviews).toHaveLength(0);
      await env.router.handleWorkerMessage("w", counted);
      await env.router.handleWorkerMessage("w", counted);
      expect(env.nativeReviews).toHaveLength(1);
      const input = env.nativeReviews[0]!;
      expect(input).toEqual({ assessmentId: expect.any(String), parentTaskId: tree.source, parentInputVersion: 1, parentPhase: "inspect",
        stop: { kind: "own_child_plan_start_budget_exhausted", maxStarts: 2, settledExposedStarts: 2 } });
      expect(Object.isFrozen(input.stop)).toBe(true);
      const audit = env.store.continuation.getContinuationCall(input.assessmentId)!;
      expect(audit.attemptId).toBe(`parent-native-assessment:${input.assessmentId}`);
      expect(env.store.getAttempt(audit.attemptId)).toBeUndefined();
      expect(env.router.describeGoalParentNativeHandoffs(tree.next).goalParentNativeHandoffs).toEqual([{
        assessmentId: input.assessmentId, sourceParentTaskId: tree.source, sourceParentInputVersion: 1, sourceParentPhase: "inspect",
        reason: "own_child_plan_start_budget_exhausted", impact: "planning_parent_requires_review",
        reviewBefore: new Date(startTime + 40_000).toISOString(),
      }]);
      for (const other of [tree.root, tree.origin, tree.counted, tree.source]) {
        expect(env.router.describeGoalParentNativeHandoffs(other)).toEqual({});
      }
      expect(env.router.describeGoalParentHandoffs(tree.next)).toEqual({});
      expect(env.store.listAttemptsByTask(tree.next)).toHaveLength(0);
      expect(env.store.listNotificationsByTask(tree.root).filter((row) => row.kind === "needs_input")).toHaveLength(0);
      expect(env.store.continuation.countContinuationCalls(tree.root)).toBe(4);
      restarted = await start(tmp.dbPath, opts);
      await restarted.router.startupRecovery();
      expect(restarted.nativeReviews).toHaveLength(0);
      expect(restarted.router.describeGoalParentNativeHandoffs(tree.next).goalParentNativeHandoffs).toHaveLength(1);
    } finally { restarted?.close(); env.close(); tmp.cleanup(); }
  });

  it("excludes a provisional sibling from the parent stop proof and recovers the atomic final wake after restart", async () => {
    const tmp = createTempDbPath();
    let final = false;
    const settings = { ...opts, deferredVerification: true, verify: (_ctx: PluginContext, result: { conclusion: string }) =>
      result.conclusion.includes("b-counted") && !final ? finding :
        result.conclusion.includes("b-counted") ? { ...finding, status: "verified" as const } :
          { ...finding, status: "rejected" as const } };
    let env = await start(tmp.dbPath, settings);
    try {
      const tree = await stage(env);
      await env.router.handleWorkerMessage("w", tree.result);
      expect(env.parentLocals).toHaveLength(1);
      const counted = await tree.countedResult();
      // The second start uses the last slot and settles its transport but not verification.
      await env.router.handleWorkerMessage("w", counted);
      expect(env.router.describeChildWork(tree.source).childPlans[0]?.startsRemaining).toBe(0);
      const probe = env.router as unknown as {
        enqueueParentNativeAfterTerminalTx(taskId: string, attemptId: string): unknown;
      };
      // Another terminal notification for the already settled sibling cannot count
      // the pending result, even when the ordinary cap counter is already full.
      expect(env.store.transaction(() =>
        probe.enqueueParentNativeAfterTerminalTx(tree.origin, tree.result.attemptId))).toBeNull();
      expect(env.nativeReviews).toHaveLength(0);
      expect(env.calls).toHaveLength(1);
      final = true;
      // Simulate process loss after committing the case and before starting its callback.
      const evaluator = env.router as unknown as { evaluateGoalParentNativeReview(trigger: unknown): Promise<void> };
      evaluator.evaluateGoalParentNativeReview = async () => {};
      const req = { attemptId: counted.attemptId, expectedInputVersion: counted.inputVersion };
      expect((await env.router.reverifyAttempt(tree.counted, req)).task.status).toBe("COMPLETED");
      expect(env.store.listPendingTriggers().filter(t => t.kind === "goal_parent_native_review")).toHaveLength(1);
      expect(env.store.goalOwners.getLatestCase(tree.counted)).toBeUndefined();
      expect(env.nativeReviews).toHaveLength(0);
      env.close();
      env = await start(tmp.dbPath, settings);
      await env.router.startupRecovery();
      expect(env.nativeReviews).toHaveLength(1);
      expect(env.nativeReviews[0]?.stop).toEqual({ kind: "own_child_plan_start_budget_exhausted",
        maxStarts: 2, settledExposedStarts: 2 });
      expect(env.router.describeGoalParentNativeHandoffs(tree.next).goalParentNativeHandoffs).toHaveLength(1);
      expect(env.router.describeGoalParentNativeHandoffs(tree.root)).toEqual({});
      expect(env.calls).toHaveLength(0);
      expect((await env.router.reverifyAttempt(tree.counted, req)).idempotent).toBe(true);
      expect(env.nativeReviews).toHaveLength(1);
    } finally { env.close(); tmp.cleanup(); }
  });

  it("also wakes when the last terminal start happens while the local decision is still awaiting", async () => {
    const tmp = createTempDbPath();
    let resume!: (local: GoalParentLocalDecision) => void;
    const env = await start(tmp.dbPath, { ...opts, parentLocal: { useChildApprovalGate: true,
      decide: () => new Promise((done) => { resume = done; }) } });
    let work: ReturnType<typeof env.router.handleWorkerMessage> | undefined;
    try {
      const tree = await stage(env);
      work = env.router.handleWorkerMessage("w", tree.result);
      await waitUntil(() => !!resume);
      await env.router.handleWorkerMessage("w", await tree.countedResult());
      expect(env.nativeReviews).toHaveLength(0);
      resume({ outcome: "unresolved" });
      await work;
      expect(env.nativeReviews).toHaveLength(1);
      expect(env.router.describeGoalParentNativeHandoffs(tree.next).goalParentNativeHandoffs).toHaveLength(1);
    } finally { resume?.({ outcome: "unresolved" }); await work; env.close(); tmp.cleanup(); }
  });

  it.each(["no-budget", "unapproved-edge", "not-exhausted"] as const)("keeps %s local with no verifier call", async (mode) => {
    const tmp = createTempDbPath();
    const env = await start(tmp.dbPath, { ...opts, maxCalls: mode === "no-budget" ? 3 : 8,
      parentNative: { edge: mode !== "unapproved-edge", cap: mode === "not-exhausted" ? 3 : 2 } });
    try {
      const tree = await stage(env);
      await env.router.handleWorkerMessage("w", tree.result);
      await env.router.handleWorkerMessage("w", await tree.countedResult());
      // With extra capacity a second child can have its own local decision; neither is a cap stop.
      expect(env.nativeReviews).toHaveLength(0);
      expect(env.router.describeGoalParentNativeHandoffs(tree.next)).toEqual({});
      if (mode === "no-budget") {
        expect(env.store.continuation.countContinuationCalls(tree.root)).toBe(3);
        expect(env.store.listDecisionsByTask(tree.source).some((entry) => entry.reason === "parent_native_budget_exhausted")).toBe(true);
      }
    } finally { env.close(); tmp.cleanup(); }
  });

  it("does not wake from a terminal result of a superseded child-plan edge", async () => {
    const tmp = createTempDbPath();
    const env = await start(tmp.dbPath, opts);
    try {
      const tree = await stage(env);
      await env.router.handleWorkerMessage("w", tree.result);
      const counted = await tree.countedResult();
      env.store.updateTask(tree.source, { inputVersion: 2 });
      await env.router.handleWorkerMessage("w", counted);
      expect(env.nativeReviews).toHaveLength(0);
      expect(env.router.describeGoalParentNativeHandoffs(tree.next)).toEqual({});
    } finally { env.close(); tmp.cleanup(); }
  });

  it("does not treat a finite inherited start budget as an approved own cap", async () => {
    const tmp = createTempDbPath();
    const env = await start(tmp.dbPath, { ...opts, parentNative: { omitOwnCap: true } });
    try {
      const root = await env.admit("native-tree");
      expect(env.store.listChildSlots(root, 1)).toHaveLength(0);
      expect(env.store.listDecisionsByTask(root).some((decision) => decision.error?.includes("explicit own start cap"))).toBe(true);
      expect(env.nativeReviews).toHaveLength(0);
    } finally { env.close(); tmp.cleanup(); }
  });

  it("rejects a native verifier sharing the owner's administrative principal", async () => {
    const tmp = createTempDbPath();
    const env = await start(tmp.dbPath, { ...opts, parentNative: { ownerAlias: true } });
    try { await expect(env.admit("native-tree")).rejects.toThrow("separate host verifier principal"); }
    finally { env.close(); tmp.cleanup(); }
  });

  it.each(["stale-target", "grant-aba", "new-plan-cap", "unknown", "cached"] as const)(
    "fences %s with no blind native verifier replay", async (change) => {
      const tmp = createTempDbPath();
      const clock = { wall: startTime, mono: 0 };
      let release!: (value: GoalParentNativeReviewVerdict) => void;
      const env = await start(tmp.dbPath, { ...opts, clock,
        parentNative: { verify: () => new Promise((done) => { release = done; }) } });
      let restarted: Awaited<ReturnType<typeof start>> | undefined;
      let work: ReturnType<typeof env.router.handleWorkerMessage> | undefined;
      try {
        const tree = await stage(env);
        await env.router.handleWorkerMessage("w", tree.result);
        work = env.router.handleWorkerMessage("w", await tree.countedResult());
        await waitUntil(() => !!release);
        const assessment = env.nativeReviews[0]!;
        if (change === "stale-target") env.store.updateTask(tree.next, { inputVersion: 2 });
        if (change === "grant-aba") {
          env.router.revokePermission(tree.source, { approvalKeys: [tree.sourceApproval] });
          await env.router.approveTask(tree.source, { approvalKey: tree.sourceApproval });
        }
        if (change === "new-plan-cap") {
          const plan = env.router.describeChildWork(tree.source).childPlans[0]!;
          env.router.grantChildPlanStarts(tree.source, { expectedInputVersion: 1, childPlanVersion: 1,
            idempotencyKey: "authorized-native-test-grant", expectedPlanSha256: plan.planSha256, expectedStartsUsed: 2, maxStarts: 3 });
        }
        if (change === "cached") {
          expect(env.store.continuation.markContinuationReturned(assessment.assessmentId, JSON.stringify(confirmed))).toBe(true);
        }
        restarted = await start(tmp.dbPath, { ...opts, clock });
        await restarted.router.startupRecovery();
        if (change === "unknown") {
          expect(restarted.store.continuation.getContinuationCall(assessment.assessmentId)?.state).toBe("reserved");
          clock.wall += 30_000; clock.mono += 30_000;
          await restarted.router.tickSupervisor();
          expect(restarted.store.continuation.getContinuationCall(assessment.assessmentId)?.state).toBe("reconcile_pending");
        }
        release(confirmed);
        await work;
        expect(restarted.nativeReviews).toHaveLength(0);
        expect(restarted.store.continuation.countContinuationCalls(tree.root)).toBe(4);
        expect(restarted.store.goalOwners.listParentNativeHandoffs(tree.next, 1)).toHaveLength(change === "cached" ? 1 : 0);
      } finally { release?.(confirmed); await work; restarted?.close(); env.close(); tmp.cleanup(); }
    },
  );
});

describe("a directly addressed confirmed native note can request a root decision", () => {
  const opts = {
    executor: ((input) => ({ action: "noop", expectedInputVersion: input.inputVersion, reason: "child opinion must not reach root",
      counterevidence: { evidenceIds: ["evidence-1"], statement: "private originating child evidence" } })) satisfies ContinuationExecutor["decide"],
    arbitration: { decide: () => ({ disposition: "unresolved", reason: "private arbitration" }) } as const,
    parentLocal: { useChildApprovalGate: true, decide: () => ({ outcome: "unresolved" }) } as const,
    parentNative: {}, handoffUnresolved: true, maxCalls: 8, rootNotice: {},
    rootNative: { enabled: true, directRoot: true },
  };
  const unresolved = { outcome: "unresolved" } as const;
  const noticeKey = (root: string) => `goal_root_decision_notice:${root}:v1`;
  async function stage(env: Awaited<ReturnType<typeof start>>, direct = true, localGrant = true, sendGrant = true) {
    const root = await env.admit("native-tree");
    if (localGrant) await env.router.approveTask(root, { approvalKey: "parent-local-approved" });
    if (sendGrant) await env.router.approveTask(root, { approvalKey: "root-notice-approved" });
    const next = direct ? root : env.store.listChildSlots(root, 1)[0]!.taskId;
    const sourceSlot = env.store.listChildSlots(next, 1)[0]!;
    const source = sourceSlot.taskId;
    const [first, cap] = env.store.listChildSlots(source, 1);
    await env.router.approveTask(source, { approvalKey: sourceSlot.approvalKey! });
    await env.router.handleWorkerMessage("w", await env.prepareResult(
      (await env.assignments()).find((item) => item.packet.taskId === first.taskId)!));
    await env.router.approveTask(cap.taskId, { approvalKey: cap.approvalKey! });
    const terminal = await env.prepareResult((await env.assignments()).find((item) => item.packet.taskId === cap.taskId)!);
    return { root, next, source, first: first.taskId, cap: cap.taskId, terminal };
  }

  it("requires the exact typed host callback instead of falling back to ordinary parent-local input", async () => {
    const tmp = createTempDbPath();
    const env = await start(tmp.dbPath, opts);
    try {
      const registration = env.plugins.getTrustedParentDecisionHandler.bind(env.plugins);
      env.plugins.getTrustedParentDecisionHandler = (name) => {
        const existing = registration(name);
        return existing && { principal: existing.principal, invoke: existing.invoke };
      };
      await expect(env.admit("native-tree")).rejects.toThrow("explicit typed root callback");
      expect(env.store.listTasks()).toHaveLength(0);
    } finally { env.close(); tmp.cleanup(); }
  });

  it("uses the root's own exact decision once: minimal callback and notice, no workflow effects or duplicate across restart", async () => {
    const tmp = createTempDbPath();
    const env = await start(tmp.dbPath, opts);
    let restarted: Awaited<ReturnType<typeof start>> | undefined;
    try {
      const tree = await stage(env);
      const before = env.store.getTask(tree.root)!;
      expect(env.protectedNotices).toHaveLength(0);
      await env.router.handleWorkerMessage("w", tree.terminal);
      await env.router.handleWorkerMessage("w", tree.terminal);
      expect(env.rootNativeLocals).toHaveLength(1);
      const input = env.rootNativeLocals[0]!;
      expect(input).toEqual({
        rootTaskId: tree.root, rootInputVersion: 1, rootPhase: before.phase, nativeHandoff: {
          assessmentId: expect.any(String), sourceParentTaskId: tree.source, sourceParentInputVersion: 1,
          sourceParentPhase: "inspect", reason: "own_child_plan_start_budget_exhausted",
          impact: "planning_parent_requires_review", reviewBefore: new Date(startTime + 40_000).toISOString(),
        },
      });
      expect(Object.isFrozen(input.nativeHandoff)).toBe(true);
      expect(JSON.stringify(input)).not.toContain(tree.first);
      expect(JSON.stringify(input)).not.toContain("evidence");
      expect(env.protectedNotices).toEqual([{
        idempotencyKey: noticeKey(tree.root), taskId: tree.root, kind: "needs_input",
        summary: "An unresolved goal needs an operator decision.",
        details: { reason: "unresolved_goal_dispute", impact: "root_goal_requires_review" },
      }]);
      expect(env.router.describeGoalParentNativeHandoffs(tree.root).goalParentNativeHandoffs)
        .toMatchObject([{ rootLocalDecision: { status: "recorded", outcome: "unresolved" } }]);
      expect(env.store.getTask(tree.root)).toEqual(before);
      expect(env.store.listAttemptsByTask(tree.root)).toHaveLength(0);
      expect(env.store.continuation.countContinuationCalls(tree.root)).toBe(5);
      restarted = await start(tmp.dbPath, opts);
      await restarted.router.startupRecovery();
      expect(restarted.rootNativeLocals).toHaveLength(0);
      expect(restarted.protectedNotices).toHaveLength(0);
      expect(restarted.store.getNotificationByIdempotencyKey(noticeKey(tree.root))?.status).toBe("sent");
    } finally { restarted?.close(); env.close(); tmp.cleanup(); }
  });

  it.each(["nested", "no-opt-in", "no-local-grant", "no-notifier-grant", "no-budget", "wait"] as const)(
    "keeps %s from sending any root request", async (mode) => {
      const tmp = createTempDbPath();
      const direct = mode !== "nested";
      const env = await start(tmp.dbPath, { ...opts, maxCalls: mode === "no-budget" ? 4 : 8,
        rootNative: { enabled: mode !== "no-opt-in", directRoot: direct, decide: mode === "wait"
          ? () => ({ outcome: "await_local_follow_up" }) : () => unresolved } });
      try {
        const tree = await stage(env, direct, mode !== "no-local-grant", mode !== "no-notifier-grant");
        await env.router.handleWorkerMessage("w", tree.terminal);
        expect(env.router.describeGoalParentNativeHandoffs(tree.next).goalParentNativeHandoffs).toHaveLength(1);
        expect(env.rootNativeLocals).toHaveLength(mode === "wait" || mode === "no-notifier-grant" ? 1 : 0);
        expect(env.protectedNotices).toHaveLength(0);
        expect(env.store.getNotificationByIdempotencyKey(noticeKey(tree.root))).toBeUndefined();
        if (!direct) expect(env.router.describeGoalParentNativeHandoffs(tree.root)).toEqual({});
        if (mode === "no-local-grant") {
          const note = env.store.goalOwners.listParentNativeHandoffs(tree.root, 1)[0]!;
          expect(env.store.goalOwners.getRootNativeDecisionForAssessment(note.assessmentId)).toBeUndefined();
          await env.router.approveTask(tree.root, { approvalKey: "parent-local-approved" });
          await env.router.startupRecovery();
          expect(env.store.goalOwners.getRootNativeDecisionForAssessment(note.assessmentId)).toBeUndefined();
          expect(env.rootNativeLocals).toHaveLength(0);
          expect(env.protectedNotices).toHaveLength(0);
        }
      } finally { env.close(); tmp.cleanup(); }
    },
  );

  it("rechecks the originating native fact after the durable notice claim", async () => {
    const tmp = createTempDbPath();
    const env = await start(tmp.dbPath, opts);
    try {
      const tree = await stage(env);
      const advance = env.store.goalOwners.advanceRootDecisionNotice;
      env.store.goalOwners.advanceRootDecisionNotice = (key, before, after) => {
        const claimed = advance(key, before, after);
        if (claimed && after === "claimed") {
          const plan = env.router.describeChildWork(tree.source).childPlans[0]!;
          env.router.grantChildPlanStarts(tree.source, { expectedInputVersion: 1, childPlanVersion: 1,
            idempotencyKey: "bounded-source-change", expectedPlanSha256: plan.planSha256, expectedStartsUsed: 2, maxStarts: 3 });
        }
        return claimed;
      };
      await env.router.handleWorkerMessage("w", tree.terminal);
      expect(env.rootNativeLocals).toHaveLength(1);
      expect(env.protectedNotices).toHaveLength(0);
      expect(env.store.goalOwners.getRootDecisionNotice(noticeKey(tree.root))?.state).toBe("suppressed");
      expect(env.router.describeGoalParentNativeHandoffs(tree.root)).toEqual({});
    } finally { env.close(); tmp.cleanup(); }
  });

  it.each(["cached", "unknown", "revoked"] as const)("recovers a %s root-native call without blind replay", async (mode) => {
    const tmp = createTempDbPath();
    const clock = { wall: startTime, mono: 0 };
    let release!: (decision: GoalParentLocalDecision) => void;
    const env = await start(tmp.dbPath, { ...opts, clock,
      rootNative: { ...opts.rootNative, decide: () => new Promise((done) => { release = done; }) } });
    let restarted: Awaited<ReturnType<typeof start>> | undefined;
    let work: ReturnType<typeof env.router.handleWorkerMessage> | undefined;
    try {
      const tree = await stage(env);
      work = env.router.handleWorkerMessage("w", tree.terminal);
      await waitUntil(() => !!release);
      const job = env.store.goalOwners.getRootNativeDecisionForAssessment(env.rootNativeLocals[0].nativeHandoff.assessmentId)!;
      if (mode === "cached") expect(env.store.continuation.markContinuationReturned(job.triggerId, JSON.stringify(unresolved))).toBe(true);
      if (mode === "revoked") {
        env.router.revokePermission(tree.root, { approvalKeys: ["parent-local-approved"] });
        await env.router.approveTask(tree.root, { approvalKey: "parent-local-approved" });
      }
      restarted = await start(tmp.dbPath, { ...opts, clock });
      await restarted.router.startupRecovery();
      if (mode === "unknown") {
        expect(restarted.store.continuation.getContinuationCall(job.triggerId)?.state).toBe("reserved");
        clock.wall += 30_000; clock.mono += 30_000;
        await restarted.router.tickSupervisor();
        expect(restarted.store.continuation.getContinuationCall(job.triggerId)?.state).toBe("reconcile_pending");
      }
      release(unresolved);
      await work;
      expect(restarted.rootNativeLocals).toHaveLength(0);
      expect(restarted.protectedNotices).toHaveLength(mode === "cached" ? 1 : 0);
      expect(env.protectedNotices).toHaveLength(0);
      expect(restarted.store.continuation.countContinuationCalls(tree.root)).toBe(5);
    } finally { release?.(unresolved); await work; restarted?.close(); env.close(); tmp.cleanup(); }
  });
});

describe("protected deferred verifier pulls", () => {
  const privateOpinion = { ...finding, summary: "PRIVATE provisional", reasons: ["PRIVATE verifier evidence"] };
  const rejected = { ...privateOpinion, status: "rejected" as const };
  const verified = { ...privateOpinion, status: "verified" as const };
  it("isolates concurrent goals; only final rejection opens one case, survives restart and never exports evidence", async () => {
    const tmp = createTempDbPath();
    let env = await start(tmp.dbPath, { deferredVerification: true, verify: () => privateOpinion, recordMachineResults: true });
    try {
      const rejectId = await env.admit("to reject");
      const acceptId = await env.admit("to verify");
      const reports = new Map<string, { attemptId: string; expectedInputVersion: number }>();
      for (const assignment of await env.assignments()) {
        const report = await env.prepareResult(assignment);
        expect((await env.router.handleWorkerMessage("w", { ...report, unresolved: ["PRIVATE worker content"] }))?.stage).toBe("processed");
        reports.set(report.taskId, { attemptId: report.attemptId, expectedInputVersion: report.inputVersion });
      }
      for (const id of [rejectId, acceptId]) {
        expect(env.store.getTask(id)?.status).toBe("VERIFYING");
        expect(env.store.goalOwners.getLatestCase(id)).toBeUndefined();
        expect(env.store.continuation.countContinuationCalls(id)).toBe(0);
        expect(JSON.stringify(env.store.listNotificationsByTask(id))).not.toContain("PRIVATE");
      }
      expect(env.calls).toHaveLength(0);
      expect(await env.router.reverifyAttempt(rejectId, reports.get(rejectId)!)).toMatchObject({ decision: { status: "needs_review" }, idempotent: true });
      env.close();
      env = await start(tmp.dbPath, { deferredVerification: true, recordMachineResults: true, verify: (_ctx, result) =>
        result.conclusion.includes("to reject") ? rejected : verified });
      await env.router.startupRecovery();
      // Bypass only the post-commit evaluator to model process loss before owner invocation.
      const evaluator = env.router as unknown as { evaluateAndApplyTrigger(trigger: unknown): Promise<void> };
      evaluator.evaluateAndApplyTrigger = async () => {};
      const [a,b] = await Promise.all([
        env.router.reverifyAttempt(rejectId, reports.get(rejectId)!),
        env.router.reverifyAttempt(acceptId, reports.get(acceptId)!),
      ]);
      expect(a.decision.status).toBe("rejected");
      expect(b.task.status).toBe("COMPLETED");
      expect(env.calls).toHaveLength(0);
      expect(env.store.listPendingTriggers().filter(t => t.kind === "goal_owner_review")).toHaveLength(1);
      expect(env.store.goalOwners.getLatestCase(rejectId)?.attemptId).toBe(reports.get(rejectId)?.attemptId);
      expect(env.store.goalOwners.getLatestCase(acceptId)).toBeUndefined();
      await expect(env.router.reverifyAttempt(acceptId, reports.get(rejectId)!)).rejects.toThrow("attempt not found");
      expect(env.store.machineResults.read()).toEqual({ events: [], nextCursor: 0 });
      for (const id of [rejectId, acceptId]) expect(JSON.stringify(env.store.listNotificationsByTask(id))).not.toContain("PRIVATE");
      env.close();
      env = await start(tmp.dbPath, { deferredVerification: true, verify: () => { throw Error("replay invoked verifier"); } });
      await env.router.startupRecovery();
      expect(env.calls).toHaveLength(1);
      expect(env.calls[0]?.taskId).toBe(rejectId);
      expect(await env.router.reverifyAttempt(rejectId, reports.get(rejectId)!)).toMatchObject({ decision: { status: "rejected" }, idempotent: true });
      expect(await env.router.reverifyAttempt(acceptId, reports.get(acceptId)!)).toMatchObject({ decision: { status: "verified" }, idempotent: true });
      expect(env.calls).toHaveLength(1);
    } finally { env.close(); tmp.cleanup(); }
  });

  it("rejects wrong-version callers and late verdicts after authority changes without mutating pending evidence", async () => {
    const tmp = createTempDbPath();
    let release!: () => void, seen!: () => void;
    const waiting = new Promise<void>(resolve => { release = resolve; });
    const entered = new Promise<void>(resolve => { seen = resolve; });
    let count = 0;
    const env = await start(tmp.dbPath, { deferredVerification: true, async verify() {
      if (++count === 1) return privateOpinion;
      seen(); await waiting; return rejected;
    } });
    let server: HttpWsServer | undefined;
    try {
      const task = await env.admit("late");
      const report = await env.prepareResult((await env.assignments())[0]);
      await env.router.handleWorkerMessage("w", report);
      const before = env.store.getAttempt(report.attemptId)!;
      const req = { attemptId: report.attemptId, expectedInputVersion: report.inputVersion };
      server = new HttpWsServer({ router: env.router, host: "127.0.0.1", port: 0, authToken: "test-only" });
      const address = await server.start();
      const url = `${address.url}/api/v1/tasks/${task}/reverify`;
      const headers = { "content-type": "application/json" };
      expect((await fetch(url, { method: "POST", headers, body: JSON.stringify(req) })).status).toBe(401);
      const spoof = await fetch(url, { method: "POST", headers: { ...headers, authorization: "Bearer test-only" },
        body: JSON.stringify({ ...req, verdict: rejected }) });
      expect(spoof.status).toBe(409);
      expect(await spoof.text()).toContain("accepts only an attempt");
      expect(count).toBe(1);
      const pending = env.router.reverifyAttempt(task, req);
      const refused = expect(pending).rejects.toThrow("no longer current");
      await entered;
      await expect(env.router.reverifyAttempt(task, { ...req, expectedInputVersion: report.inputVersion + 1 }))
        .rejects.toThrow("no exact pending");
      env.store.goalOwners.advanceAuthorityRevision(task);
      release();
      await refused;
      expect(env.store.getAttempt(report.attemptId)).toEqual(before);
      expect(env.calls).toHaveLength(0);
    } finally { release(); if (server) await server.stop(); env.close(); tmp.cleanup(); }
  });

  it("refuses a replacement verifier revision after restart", async () => {
    const tmp = createTempDbPath();
    let env = await start(tmp.dbPath, { deferredVerification: true });
    try {
      const task = await env.admit("rotated");
      const report = await env.prepareResult((await env.assignments())[0]);
      await env.router.handleWorkerMessage("w", report);
      env.close();
      env = await start(tmp.dbPath, { deferredVerification: true, verifierRevision: "v2",
        verify: () => { throw Error("rotated verifier invoked"); } });
      await expect(env.router.reverifyAttempt(task, { attemptId: report.attemptId, expectedInputVersion: report.inputVersion }))
        .rejects.toThrow("no longer current");
      expect(env.calls).toHaveLength(0);
    } finally { env.close(); tmp.cleanup(); }
  });
});


describe("protected native-result recovery (#122)",()=>{
  const operator={operatorId:"fixture-recovery",authToken:"fixture-recovery-token-separate-2026"};
  const bytes=Buffer.from("fixture native bytes");
  const sha=crypto.createHash("sha256").update(bytes).digest("hex");
  const verified:VerificationDecision={status:"verified",summary:"Independent review accepted",reasons:[]};
  async function serve(env:Awaited<ReturnType<typeof start>>,configured=operator) {
    const server=new HttpWsServer({router:env.router,host:"127.0.0.1",port:0,authToken:"test-token",resultRecovery:configured});
    const {url}=await server.start();
    const api=async(path:string,body?:object,token=operator.authToken)=>{
      const response=await fetch(url+"/api/v1/"+path,{headers:{authorization:"Bearer "+token,"content-type":"application/json"},
        ...(body ? {method:"POST",body:JSON.stringify(body)} : {})});
      return {status:response.status,body:await response.json()};
    };
    return {server,url,api};
  }
  async function workerAt(env:Awaited<ReturnType<typeof start>>,url:string,target:string) {
    let packet:AttemptAssignMessage["packet"]|undefined,callbacks:WorkerExecutionCallbacks|undefined,starts=0;
    const worker=new WorkerClient({routerUrl:url,workerId:"w",authToken:"test-token",autoReconnect:false,
      adapter:{capabilities:{...caps,maxConcurrency:1,supportsProtectedNativeResultRecovery:true},async startAttempt(p,c){
        starts++;
        packet=p;callbacks=c;return {accepted:true,executionHandle:"fixture-handle:"+p.attemptId};
      }}});
    await worker.connect();
    await waitUntil(()=>!!packet && env.store.getTask(packet.taskId)?.status==="RUNNING");
    expect(packet!.taskId).toBe(target);
    expect(packet!.nativeResultProtectionSha256).toMatch(/^[a-f0-9]{64}$/);
    return {worker,packet:packet!,callbacks:callbacks!,starts:()=>starts};
  }
  async function unresolved(env:Awaited<ReturnType<typeof start>>,session:Awaited<ReturnType<typeof workerAt>>){
    const {taskId,attemptId,inputVersion}=session.packet;
    const result=await submitNativeOutput(session.callbacks,{extractCandidates:()=>[{conclusion:"one"},{conclusion:"two"}],
      retainOriginal:()=> "fixture-opaque-receipt"}, {outcome:"completed",externalJobId:"fixture-handle:"+attemptId,operation:"fixture"},bytes);
    expect(result.kind).toBe("unresolved");
    await waitUntil(()=>session.worker.getNativeResultDelivery(attemptId)==="recorded");
    expect(env.store.getTask(taskId)?.status).toBe("VERIFYING");
    expect(env.store.getAttempt(attemptId)).toMatchObject({status:"COMPLETED",resultJson:null,verificationJson:null});
    return {taskId,attemptId,inputVersion,path:"recovery/tasks/"+taskId+"/attempts/"+attemptId,
      request:{requestId:"fixture-verify",expectedInputVersion:inputVersion,reason:"Inspect original"}};
  }
  it.each([false,true])("adopts protected reviewed root through normal lifecycle and restart (affinity=%s)",async affinity=>{
    const tmp=createTempDbPath("axon-protected-native-root");
    const opts={nativeRecovery:true,nativeAffinity:affinity,verify:()=>verified,maxCalls:0};
    let env=await start(tmp.dbPath,opts),http=await serve(env),session:Awaited<ReturnType<typeof workerAt>>|undefined;
    try{
      const task=await env.admit("protected-native");
      session=await workerAt(env,http.url,task);
      const r=await unresolved(env,session);
      expect((await http.api(r.path+"/verify",r.request,"test-token")).status).toBe(401);
      expect((await http.api("tasks/"+task+"/retry",{reason:"No rerun"},"test-token")).status).toBe(409);
      const [a,b]=await Promise.all([http.api(r.path+"/verify",r.request),http.api(r.path+"/verify",r.request)]);
      expect(a.body.status).toBe("verified");expect(b.body.status).toBe("verified");
      const adopt={...r.request,verifiedSha256:sha,verifiedResultSha256:a.body.verifiedResultSha256,reason:"Accept review"};
      await session.worker.stop();await http.server.stop();env.close();
      env=await start(tmp.dbPath,opts);http=await serve(env);
      expect((await http.api(r.path)).body).toMatchObject({status:"verified",binding:{attemptId:r.attemptId}});
      expect((await http.api(r.path+"/adopt",{...adopt,verifiedResultSha256:"0".repeat(64)})).status).toBe(409);
      expect((await http.api(r.path+"/adopt",adopt)).body.status).toBe("adopted");
      expect((await http.api(r.path+"/adopt",adopt)).body.status).toBe("adopted");
      expect(env.store.getTask(task)?.status).toBe("COMPLETED");
      const attempt=env.store.getAttempt(r.attemptId)!;
      expect(JSON.parse(attempt.resultJson!).conclusion).toBe("Normalized fixture");
      expect(JSON.parse(attempt.verificationJson!).status).toBe("verified");
      expect(JSON.parse(attempt.evidenceJson)).toContainEqual(expect.objectContaining({id:"native-proof"}));
      expect(env.store.listAttemptsByTask(task)).toHaveLength(1);
      expect(env.store.continuation.countContinuationCalls(task)).toBe(0);
      expect(env.store.countAppliedReworks(task)).toBe(0);
      if(affinity)expect(env.store.getTaskReworkPolicy(task)).toMatchObject({affinity:"same_worker",maxReworks:0});
    }finally{await session?.worker.stop();await http.server.stop();env.close();tmp.cleanup();}
  });
  it("normalizes a nested protected leaf, preserves deferred review, and resumes its exact independent verifier",async()=>{
    const tmp=createTempDbPath("axon-protected-native-deferred");
    let accept=false;
    const opts={nativeRecovery:true,nativeAffinity:true,deferredVerification:true,verify:()=>accept?verified:finding};
    let env=await start(tmp.dbPath,opts),http=await serve(env),session:Awaited<ReturnType<typeof workerAt>>|undefined;
    try{
      const root=await env.admit("handoff-tree");
      const branch=env.store.listChildSlots(root,1)[0].taskId;
      const leaf=env.store.listChildSlots(branch,1)[0].taskId;
      session=await workerAt(env,http.url,leaf);
      const r=await unresolved(env,session);
      const review=await http.api(r.path+"/verify",r.request);
      expect(review.body.status).toBe("reviewed");
      expect(review.body.nativeNextAction).toBe("adopt_reviewed");
      expect(review.body.verification.status).toBe("needs_review");
      const adopt={...r.request,verifiedSha256:sha,verifiedResultSha256:review.body.verifiedResultSha256,reason:"Apply review, not approval"};
      expect((await http.api(r.path+"/adopt",adopt)).body.status).toBe("adopted");
      expect(env.store.getTask(leaf)?.status).toBe("VERIFYING");
      expect(env.store.goalOwners.getDeferredVerification(r.attemptId)?.final).toBe(null);
      expect(env.store.goalOwners.getLatestCase(leaf)).toBeUndefined();
      expect(env.store.continuation.countContinuationCalls(root)).toBe(0);
      expect(env.store.countAppliedReworks(leaf)).toBe(0);
      await session.worker.stop();await http.server.stop();env.close();
      env=await start(tmp.dbPath,opts);http=await serve(env);
      accept=true;
      const result=await env.router.reverifyAttempt(leaf,{attemptId:r.attemptId,expectedInputVersion:r.inputVersion});
      expect(result.task.status).toBe("COMPLETED");
      expect(env.store.goalOwners.getDeferredVerification(r.attemptId)?.final).toBe("verified");
      expect(env.store.listAttemptsByTask(leaf)).toHaveLength(1);
      expect(env.store.continuation.countContinuationCalls(root)).toBe(0);
    }finally{await session?.worker.stop();await http.server.stop();env.close();tmp.cleanup();}
  });
  it.each(["owner-registration","deadline","ancestor-authority"])("fences protected receipt when %s changes",async change=>{
    const tmp=createTempDbPath("axon-protected-native-stale");
    const clock={wall:startTime,mono:0};
    let reviewCalls=0;
    const opts={clock,nativeRecovery:true,verify:()=>{reviewCalls++;return verified;}};
    let env=await start(tmp.dbPath,opts),http=await serve(env),session:Awaited<ReturnType<typeof workerAt>>|undefined;
    try{
      const root=await env.admit("handoff-tree");
      const branch=env.store.listChildSlots(root,1)[0].taskId;
      const leaf=env.store.listChildSlots(branch,1)[0].taskId;
      session=await workerAt(env,http.url,leaf);
      const r=await unresolved(env,session);
      if(change==="owner-registration"){
        await session.worker.stop();await http.server.stop();env.close();
        env=await start(tmp.dbPath,{...opts,ownerRevision:"v2"});http=await serve(env);
      }else if(change==="deadline")clock.wall+=30_000;
      else env.store.updateTask(root,{revokedActionsJson:'["complete_task"]'});
      expect((await http.api(r.path+"/verify",r.request)).status).toBe(409);
      expect((await http.api(r.path)).body.binding.attemptId).toBe(r.attemptId);
      expect(reviewCalls).toBe(0);
      expect(env.store.getTask(leaf)?.status).toBe("VERIFYING");
      expect(env.store.listAttemptsByTask(leaf)).toHaveLength(1);
    }finally{await session?.worker.stop();await http.server.stop();env.close();tmp.cleanup();}
  });
  it("recovers the actual pinned same-worker rework at its original exhausted rework budget",async()=>{
    const tmp=createTempDbPath("axon-protected-native-pin");
    let accept=false,starts=0;
    const opts={nativeRecovery:true,nativeAffinity:true,nativeMaxReworks:1,applyApprovalKey:"owner-rework",verify:()=>accept?verified:finding};
    const env=await start(tmp.dbPath,opts),http=await serve(env);
    let worker:WorkerClient|undefined;
    try{
      const task=await env.admit("protected-pinned");
      await env.router.approveTask(task,{approvalKey:"owner-rework"});
      const packets:AttemptAssignMessage["packet"][]=[];
      const callbacks:WorkerExecutionCallbacks[]=[];
      worker=new WorkerClient({routerUrl:http.url,workerId:"w",authToken:"test-token",autoReconnect:false,
        adapter:{capabilities:{...caps,maxConcurrency:1,supportsProtectedNativeResultRecovery:true},async startAttempt(packet,callback){
          starts++;packets.push(packet);callbacks.push(callback);return {accepted:true,executionHandle:"fixture-handle:"+packet.attemptId};
        }}});
      await worker.connect();
      await waitUntil(()=>packets.length===1 && env.store.getTask(task)?.status==="RUNNING");
      await callbacks[0].deliverResult({inputVersion:packets[0].inputVersion,conclusion:"First independent finding",evidence:[],artifacts:[],unresolved:[]});
      await waitUntil(()=>packets.length===2 && env.store.getTask(task)?.status==="RUNNING");
      expect(packets[1]).toMatchObject({inputVersion:2,priorAttempt:{attemptId:packets[0].attemptId,workerId:"w",inputVersion:1}});
      expect(packets[1].nativeResultProtectionSha256).toMatch(/^[a-f0-9]{64}$/);
      expect(env.store.getTaskReworkBinding(task)).toMatchObject({mode:"pinned",targetWorkerId:"w",priorAttemptId:packets[0].attemptId});
      expect(env.store.countAppliedReworks(task)).toBe(1);
      const r=await unresolved(env,{worker,packet:packets[1],callbacks:callbacks[1],starts:()=>starts});
      expect(env.store.getTaskReworkBinding(task)).toBeDefined();
      accept=true;
      const review=await http.api(r.path+"/verify",r.request);
      expect(review.body.status).toBe("verified");
      expect((await http.api(r.path+"/adopt",{...r.request,verifiedSha256:sha,verifiedResultSha256:review.body.verifiedResultSha256,reason:"Apply"})).body.status).toBe("adopted");
      expect(env.store.getTaskReworkBinding(task)).toBeUndefined();
      expect(env.store.getTask(task)?.status).toBe("COMPLETED");
      expect(env.store.countAppliedReworks(task)).toBe(1);
      expect(env.store.listAttemptsByTask(task)).toHaveLength(2);
      expect(starts).toBe(2);
    }finally{await worker?.stop();await http.server.stop();env.close();tmp.cleanup();}
  });
  it("normalizes continuation-only root into the ordinary bounded policy path, without fake completion",async()=>{
    const tmp=createTempDbPath("axon-protected-native-continuation");
    const opts={nativeRecovery:true,nativeOrdinaryContinuation:true,maxCalls:0,verify:()=>finding};
    const env=await start(tmp.dbPath,opts),http=await serve(env);
    let session:Awaited<ReturnType<typeof workerAt>>|undefined;
    try{
      const task=await env.admit("protected-continuation");
      session=await workerAt(env,http.url,task);
      const r=await unresolved(env,session);
      const review=await http.api(r.path+"/verify",r.request);
      expect(review.body.status).toBe("reviewed");
      expect((await http.api(r.path+"/adopt",{...r.request,verifiedSha256:sha,verifiedResultSha256:review.body.verifiedResultSha256,reason:"Apply"})).body.status).toBe("adopted");
      expect(env.store.getTask(task)?.status).toBe("VERIFYING");
      expect(env.store.listAttemptsByTask(task)).toHaveLength(1);
      expect(env.store.continuation.countContinuationCalls(task)).toBe(0);
      expect(JSON.parse(env.store.getAttempt(r.attemptId)!.verificationJson!).status).toBe("needs_review");
      expect(env.store.getTriggerByDedupKey(`result_trig:${r.attemptId}:v1`)).toBeDefined();
    }finally{await session?.worker.stop();await http.server.stop();env.close();tmp.cleanup();}
  });
  it("fences a late verifier if visible evidence changes after review starts",async()=>{
    const tmp=createTempDbPath("axon-protected-native-async");
    let entered=false,release!:()=>void;
    const gate=new Promise<void>(resolve=>release=resolve);
    const opts={nativeRecovery:true,verify:async()=>{entered=true;await gate;return verified;}};
    const env=await start(tmp.dbPath,opts),http=await serve(env);
    let session:Awaited<ReturnType<typeof workerAt>>|undefined;
    try{
      const root=await env.admit("protected-async");
      session=await workerAt(env,http.url,root);
      const r=await unresolved(env,session);
      const review=http.api(r.path+"/verify",r.request);
      await waitUntil(()=>entered);
      // Embedding-store evidence mutation simulates an administrative change
      // independent of the provider; the stale callback must not publish.
      env.store.updateAttempt(r.attemptId,{evidenceJson:JSON.stringify([{id:"changed",kind:"sample",source:"fixture",excerpt:"changed"}])});
      release();
      expect((await review).body.status).toBe("stale");
      expect(env.store.getTask(root)?.status).toBe("VERIFYING");
      expect(env.store.getAttempt(r.attemptId)?.resultJson).toBe(null);
      expect(env.store.listAttemptsByTask(root)).toHaveLength(1);
    }finally{release();await session?.worker.stop();await http.server.stop();env.close();tmp.cleanup();}
  });

  it("recovers a protected result after query/reconnect without another start",async()=>{
    const tmp=createTempDbPath("axon-protected-native-query");
    const env=await start(tmp.dbPath,{nativeRecovery:true,verify:()=>verified}),http=await serve(env);
    let first:Awaited<ReturnType<typeof workerAt>>|undefined,second:WorkerClient|undefined,duplicateStarts=0;
    try{
      const id=await env.admit("native-query-protected");
      first=await workerAt(env,http.url,id);
      const {taskId,attemptId,inputVersion}=first.packet;
      await first.worker.stop();
      const marker={receiptId:"original-query-receipt",externalJobId:"fixture-handle:"+attemptId,inputVersion,sha256:sha,nativeReason:"ambiguous" as const,nativeOperation:"fixture"};
      second=new WorkerClient({routerUrl:http.url,workerId:"w",authToken:"test-token",autoReconnect:false,
        adapter:{capabilities:{...caps,supportsProtectedNativeResultRecovery:true},async startAttempt(){duplicateStarts++;return {accepted:false};},
          async queryAttempt(){return {found:true,querySupported:true,state:"completed",executionHandle:marker.externalJobId,inputVersion,decodeFailureReceipt:marker};}}});
      await second.connect();
      await waitUntil(()=>env.store.getTask(id)?.status==="VERIFYING");
      await waitUntil(()=>second?.getNativeResultDelivery(attemptId)==="recorded");
      const path="recovery/tasks/"+taskId+"/attempts/"+attemptId;
      expect((await http.api(path)).body.binding).toMatchObject(marker);
      expect(duplicateStarts).toBe(0);
      const request={requestId:"query-review",expectedInputVersion:inputVersion,reason:"Review original"};
      const review=await http.api(path+"/verify",request);
      expect(review.body.status).toBe("verified");
      expect((await http.api(path+"/adopt",{...request,verifiedSha256:sha,verifiedResultSha256:review.body.verifiedResultSha256,reason:"Apply"})).body.status).toBe("adopted");
      expect(env.store.getTask(id)?.status).toBe("COMPLETED");
      expect(env.store.listAttemptsByTask(id)).toHaveLength(1);
    }finally{await first?.worker.stop();await second?.stop();await http.server.stop();env.close();tmp.cleanup();}
  });
  it("retains a fenced original receipt even when an ancestor permission was revoked after exposure",async()=>{
    const tmp=createTempDbPath("axon-protected-native-revocation");
    const env=await start(tmp.dbPath,{nativeRecovery:true,verify:()=>verified}),http=await serve(env);
    let session:Awaited<ReturnType<typeof workerAt>>|undefined;
    try{
      const root=await env.admit("handoff-tree"),branch=env.store.listChildSlots(root,1)[0].taskId;
      const leaf=env.store.listChildSlots(branch,1)[0].taskId;
      session=await workerAt(env,http.url,leaf);
      env.router.revokePermission(root,{actions:["complete_task"],reason:"Revoke while running"});
      const r=await unresolved(env,session);
      const saved=(await http.api(r.path)).body;
      expect(saved.status).toBe("stale");
      expect(saved.nativeNextAction).toBe("cancel_or_supersede");
      expect((await http.api(r.path+"/verify",r.request)).body.status).toBe("stale");
      expect((await http.api(r.path+"/adopt",{...r.request,verifiedSha256:sha,verifiedResultSha256:"0".repeat(64)})).status).toBe(409);
      expect(env.store.listAttemptsByTask(leaf)).toHaveLength(1);
    }finally{await session?.worker.stop();await http.server.stop();env.close();tmp.cleanup();}
  });
  it("independently adopts a leaf executed before the exhausted start window",async()=>{
    const tmp=createTempDbPath("axon-protected-native-start-cutoff"),clock={wall:startTime,mono:0};
    const env=await start(tmp.dbPath,{clock,nativeRecovery:true,nativeStartBefore:new Date(startTime+1000).toISOString(),verify:()=>verified});
    const http=await serve(env);
    let session:Awaited<ReturnType<typeof workerAt>>|undefined;
    try{
      const root=await env.admit("children"),leaf=env.store.listChildSlots(root,1)[0].taskId;
      session=await workerAt(env,http.url,leaf);
      clock.wall+=2000;
      const r=await unresolved(env,session);
      const review=await http.api(r.path+"/verify",r.request);
      expect(review.body.status).toBe("verified");
      expect((await http.api(r.path+"/adopt",{...r.request,verifiedSha256:sha,verifiedResultSha256:review.body.verifiedResultSha256,reason:"Apply"})).body.status).toBe("adopted");
      expect(env.store.getTask(leaf)?.status).toBe("COMPLETED");
      expect(env.store.listAttemptsByTask(leaf)).toHaveLength(1);
      expect(env.store.listChildSlots(root,1).map(s=>env.store.listAttemptsByTask(s.taskId).length)).toEqual([1,0]);
      expect(env.store.continuation.countContinuationCalls(root)).toBe(0);
    }finally{await session?.worker.stop();await http.server.stop();env.close();tmp.cleanup();}
  });

  it("keeps missing required evidence out of deferred reverify and retries only original normalization",async()=>{
    const tmp=createTempDbPath("axon-protected-native-required");
    let withProof=false,verifyCalls=0;
    const env=await start(tmp.dbPath,{nativeRecovery:true,deferredVerification:true,nativeRequiredEvidence:["proof"],
      nativeRead:binding=>({outcome:"native_unresolved",binding,originalBytes:bytes,result:{conclusion:"Fixture",
        evidence:withProof?[{id:"p",kind:"proof",source:"immutable",excerpt:"proof"}]:[]}}),
      verify:()=>{verifyCalls++;return verified;}});
    const http=await serve(env);
    let session:Awaited<ReturnType<typeof workerAt>>|undefined;
    try{
      const id=await env.admit("protected-required");
      session=await workerAt(env,http.url,id);
      const r=await unresolved(env,session);
      const first=await http.api(r.path+"/verify",r.request);
      expect(first.status).toBe(202);expect(first.body.status).toBe("pending");
      expect(first.body.outcomeReason).toBe("required_evidence_missing");
      expect(verifyCalls).toBe(0);
      expect((await http.api(r.path+"/adopt",{...r.request,verifiedSha256:sha,verifiedResultSha256:"0".repeat(64),reason:"Apply"})).status).toBe(409);
      await expect(env.router.reverifyAttempt(id,{attemptId:r.attemptId,expectedInputVersion:r.inputVersion})).rejects.toThrow();
      expect(env.store.goalOwners.getDeferredVerification(r.attemptId)).toBeUndefined();
      expect(env.store.getTask(id)?.status).toBe("VERIFYING");
      withProof=true;
      const review=await http.api(r.path+"/verify",r.request);
      expect(review.body.status).toBe("verified");expect(verifyCalls).toBe(1);
      expect((await http.api(r.path+"/adopt",{...r.request,verifiedSha256:sha,verifiedResultSha256:review.body.verifiedResultSha256,reason:"Apply"})).body.status).toBe("adopted");
      expect(env.store.getTask(id)?.status).toBe("COMPLETED");
      expect(env.store.listAttemptsByTask(id)).toHaveLength(1);
    }finally{await session?.worker.stop();await http.server.stop();env.close();tmp.cleanup();}
  });

  it.each(["revoke","replace-verifier","lease","deferred-revoke","no-change"] as const)("fences adopted native pending lineage on reverify (%s)",async scenario=>{
    const tmp=createTempDbPath("axon-protected-adopted-lineage"),clock={wall:startTime,mono:0};
    let accept=false;
    const opts={clock,nativeRecovery:true,nativeOrdinaryContinuation:scenario!=="deferred-revoke",deferredVerification:scenario==="deferred-revoke",
      maxCalls:0,verify:()=>accept?verified:finding};
    let env=await start(tmp.dbPath,opts),http=await serve(env),session:Awaited<ReturnType<typeof workerAt>>|undefined;
    try{
      const task=await env.admit("protected-adopted-lineage");
      session=await workerAt(env,http.url,task);
      const r=await unresolved(env,session);
      const review=await http.api(r.path+"/verify",r.request);
      expect(review.body.status).toBe("reviewed");
      expect((await http.api(r.path+"/adopt",{...r.request,verifiedSha256:sha,verifiedResultSha256:review.body.verifiedResultSha256,reason:"Apply"})).body.status).toBe("adopted");
      expect(env.store.getTask(task)?.status).toBe("VERIFYING");
      if(scenario==="revoke" || scenario==="deferred-revoke")
        env.router.revokePermission(task,{actions:["complete_task","reverify_result"],reason:"Revoke after independent review"});
      if(scenario==="lease")clock.wall+=61_000;
      if(scenario==="replace-verifier"){
        await session.worker.stop();await http.server.stop();env.close();
        env=await start(tmp.dbPath,{...opts,verifierRevision:"v2"});http=await serve(env);
      }
      accept=true;
      if(scenario==="no-change"){
        expect((await env.router.reverifyAttempt(task,{attemptId:r.attemptId,expectedInputVersion:r.inputVersion})).task.status).toBe("COMPLETED");
      }else{
        await expect(env.router.reverifyAttempt(task,{attemptId:r.attemptId,expectedInputVersion:r.inputVersion})).rejects.toThrow();
        expect(env.store.getTask(task)?.status).toBe("VERIFYING");
      }
      expect(env.store.listAttemptsByTask(task)).toHaveLength(1);
    }finally{await session?.worker.stop();await http.server.stop();env.close();tmp.cleanup();}
  });
  it("does not let a verification-opt-out policy complete an adopted unverified protected native result",async()=>{
    const tmp=createTempDbPath("axon-protected-native-optout");
    const env=await start(tmp.dbPath,{nativeRecovery:true,nativePureBudget:true,nativeAffinity:true,noVerification:true,nativeCompletePolicy:true,verify:()=>finding});
    const http=await serve(env);let session:Awaited<ReturnType<typeof workerAt>>|undefined;
    try{
      const id=await env.admit("protected-review-optout");
      session=await workerAt(env,http.url,id);
      const r=await unresolved(env,session);
      const review=await http.api(r.path+"/verify",r.request);
      expect(review.body.status).toBe("reviewed");
      expect((await http.api(r.path+"/adopt",{...r.request,verifiedSha256:sha,verifiedResultSha256:review.body.verifiedResultSha256,reason:"Apply"})).body.status).toBe("adopted");
      await waitUntil(()=>env.store.getTriggerByDedupKey(`result_trig:${r.attemptId}:v1`)?.status==="PROCESSED");
      expect(env.store.getTask(id)?.status).toBe("VERIFYING");
      expect(env.store.listDecisionsByTask(id)).toContainEqual(expect.objectContaining({proposedAction:"complete_task",status:"rejected"}));
      expect(env.store.listAttemptsByTask(id)).toHaveLength(1);
    }finally{await session?.worker.stop();await http.server.stop();env.close();tmp.cleanup();}
  });

  it("preserves the strict semantic path on a legacy Worker without protected-native opt-in",async()=>{
    const tmp=createTempDbPath("axon-native-legacy-worker");
    const env=await start(tmp.dbPath,{nativeRecovery:true,verify:()=>verified}),http=await serve(env);
    let worker:WorkerClient|undefined;
    try{
      const id=await env.admit("protected-legacy");
      let packet:AttemptAssignMessage["packet"]|undefined,callbacks:WorkerExecutionCallbacks|undefined;
      worker=new WorkerClient({routerUrl:http.url,workerId:"w",authToken:"test-token",autoReconnect:false,
        adapter:{capabilities:caps,async startAttempt(p,c){packet=p;callbacks=c;return {accepted:true};}}});
      await worker.connect();
      await waitUntil(()=>!!packet && env.store.getTask(id)?.status==="RUNNING");
      expect(packet!.nativeResultRecovery).toBeUndefined();
      // A legacy executor can acquire a handle after accept, then report its strict semantic result.
      await callbacks!.reportStarted("late-legacy-handle");
      await callbacks!.deliverResult({inputVersion:1,conclusion:"Strict result",evidence:[],artifacts:[],unresolved:[]});
      await waitUntil(()=>env.store.getTask(id)?.status==="COMPLETED");
      expect(env.store.listAttemptsByTask(id)).toHaveLength(1);
    }finally{await worker?.stop();await http.server.stop();env.close();tmp.cleanup();}
  });

});
