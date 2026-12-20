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
    ownerRevision?: string;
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
      goalOwner: {
        executor: "owner-label",
        principalId: opts.combinedPrincipal ? verifierPrincipal.principalId : ownerPrincipal.principalId,
        reviewBefore: new Date(startTime + 40_000).toISOString(),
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
          if (context.trigger.kind !== "task_created" || context.task.title !== "children") {
            return { ...common, action: "noop" };
          }
          return { ...common, action: "dispatch_children", children: ["child-a", "child-b"].map((key) => ({
            key, title: key, goal: key, phase: "inspect", authScope: scope, deliverableSpec: {},
            ownerReviewBefore: new Date(startTime + (opts.childDeadlineMs ?? 20_000)).toISOString(),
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

  it.each(["evidence", "review_expiry", "new_grant"] as const)(
    "rejects an in-flight owner's proposal when %s changes", async (change) => {
      const tmp = createTempDbPath();
      const clock = { wall: startTime, mono: 0 };
      let resume!: (value: ContinuationProposal) => void;
      const env = await start(tmp.dbPath, {
        clock, executor: () => new Promise((done) => { resume = done; }),
      });
      let pending: ReturnType<typeof env.router.handleWorkerMessage> | undefined;
      try {
        const task = await env.admit("root-lease");
        const msg = await env.prepareResult((await env.assignments())[0]);
        pending = env.router.handleWorkerMessage("w", msg);
        await waitUntil(() => !!resume);
        if (change === "evidence") {
          env.store.updateAttempt(msg.attemptId, { evidenceJson: '[{"id":"new-authoritative-evidence"}]' });
        } else if (change === "review_expiry") {
          clock.wall += 40_001;
          clock.mono += 40_001;
        } else {
          env.store.updateTask(task, { approvedKeysJson: '["new-operator-grant"]' });
        }
        resume({ action: "noop", reason: "late", expectedInputVersion: 1 });
        await pending;
        expect(env.store.listDecisionsByTask(task).some((d) => d.proposedAction === "goal_owner_advice")).toBe(false);
        expect(env.router.describeGoalOwner(task).goalOwner?.latestCase?.current).toBe(false);
        expect(env.store.continuation.countContinuationCalls(task)).toBe(1);
        expect(env.store.listAttemptsByTask(task)).toHaveLength(1);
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
