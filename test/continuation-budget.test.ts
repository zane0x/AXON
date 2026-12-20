import crypto from "node:crypto";
import { describe, expect, it } from "vitest";
import { PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import type { AttemptAssignMessage, WorkerCapabilities } from "../src/protocol/index.js";
import {
  definePlugin, type ContinuationExecutor, type ContinuationExecutorInput, type ContinuationProgressEvidence,
  type ContinuationProposal, type ContinuationStrategyPolicy, type TaskReworkPolicy,
} from "../src/sdk/index.js";
import { createTempDbPath, waitUntil } from "./helpers.js";

const origin = Date.parse("2026-03-03T00:00:00Z");
const scope = { mode: "read_only", allowedResources: ["repo"], allowedActions: ["read"], forbiddenActions: ["write"] };
const capabilities: WorkerCapabilities = {
  runtime: "fixture", resources: ["repo"], supportsAppendInput: true, supportsQuery: true,
  supportsCancel: false, supportsResume: false, inputAckGranularity: "received", maxConcurrency: 10,
};
const envelope = () => ({ messageId: crypto.randomUUID(), timestamp: new Date(origin).toISOString() });

async function start(
  dbPath: string, executor: ContinuationExecutor["decide"],
  opts: {
    clock?: { wall: number; mono: number }; deadline?: number; maxCalls?: number;
    strategy?: ContinuationStrategyPolicy;
    reworkPolicy?: TaskReworkPolicy;
    verifiedProgress?: (conclusion: string) => ContinuationProgressEvidence | undefined;
  } = {},
) {
  const clock = opts.clock ?? { wall: origin, mono: 0 };
  const store = new SqliteStore(dbPath);
  const plugins = new PluginRegistry();
  await plugins.use(definePlugin({
    name: "continuation-fixture",
    register(ctx) {
      ctx.registerContinuationExecutor?.({ name: "fixture", decide: executor });
      ctx.registerWorkPlugin({
        name: "work-fixture",
        childReviewSources: ["fixture-review"],
        matches: (event) => event.kind === "open",
        deriveGroupKey: () => undefined,
        createInitialPlan: (event) => ({
          title: String(event.payload.title), goal: "Read and collect evidence", phase: "analysis",
          authScope: scope, context: { privateExample: "not passed to continuation executor" }, deliverableSpec: {},
          requiredResources: ["repo"],
          ...(opts.reworkPolicy ? { reworkPolicy: opts.reworkPolicy } : {}),
          continuation: {
            executor: "fixture", maxCalls: opts.maxCalls ?? 1,
            decideBefore: new Date(opts.deadline ?? origin + 60_000).toISOString(),
            ...(opts.strategy ? { strategy: opts.strategy } : {}),
          },
        }),
        onEvent: (_ctx, event) => event.kind === "axon.child_review"
          ? { action: "attach_evidence", summary: "Independent reviewer requests more evidence" }
          : { action: "ignore" },
        verifyResult: (_ctx, result) => ({
          status: "needs_review", summary: "Missing evidence", reasons: ["missing"],
          continuationProgress: opts.verifiedProgress?.(result.conclusion),
        }),
      });
      ctx.registerDecisionPolicy?.({
        name: "legacy-planner",
        decide(ctx) {
          const base = { expectedInputVersion: ctx.task.inputVersion, reason: "test setup" };
          if (ctx.trigger.kind === "task_created" && ctx.task.title === "tree") {
            return {
              ...base, action: "dispatch_children" as const,
              children: ["a", "b"].map((key) => ({
                key, title: key, goal: key, phase: "analysis", authScope: scope, deliverableSpec: {},
              })),
            };
          }
          return { ...base, action: "noop" as const };
        },
      });
    },
  }));
  const router = new RouterService({
    store, plugins, allowedWorkers: ["w"], now: () => new Date(clock.wall),
    continuationMonotonicNow: () => clock.mono, decisionTimeoutMs: 20_000,
  });
  const assignments = async () => {
    const found = new Map<string, AttemptAssignMessage>();
    for (let i = 0; i < 2; i++) {
      const response = await router.syncWorker("w", { capabilities, activeExecutions: [], trackedAttempts: [] });
      for (const message of response.pendingMessages) {
        if (message.type === "attempt.assign") found.set(message.messageId, message);
      }
    }
    return [...found.values()];
  };
  const finish = async (assignment: AttemptAssignMessage, conclusion = "Observation") => {
    const { taskId, attemptId, inputVersion } = assignment.packet;
    await router.handleWorkerMessage("w", {
      ...envelope(), type: "attempt.accept", taskId, attemptId,
      inReplyTo: assignment.messageId, accepted: true,
    });
    return router.handleWorkerMessage("w", {
      ...envelope(), type: "attempt.result", taskId, attemptId, inputVersion,
      conclusion, evidence: [], artifacts: [], unresolved: [],
    });
  };
  return {
    store, router, clock, assignments, finish,
    admit: async (title: string) => (await router.ingestEvent({ source: "fixture", kind: "open", payload: { title } })).taskId!,
    close: () => store.close(),
  };
}

const noop = (inputVersion: number): ContinuationProposal =>
  ({ action: "noop", reason: "Stop until new evidence", expectedInputVersion: inputVersion });

describe("durable continuation call budget", () => {
  it("claims before call, passes an immutable restricted snapshot, and deduplicates concurrent evaluation", async () => {
    const tmp = createTempDbPath();
    let resolve!: (value: ContinuationProposal) => void;
    let count = 0;
    const env = await start(tmp.dbPath, (input) => {
      count++;
      expect(env.store.continuation.getContinuationCall(input.requestId)?.state).toBe("reserved");
      expect(Object.isFrozen(input) && Object.isFrozen(input.result) && Object.isFrozen(input.result.reasons)).toBe(true);
      expect(input).not.toHaveProperty("context");
      expect(input.allowedActions).toEqual(["noop", "rework"]);
      return new Promise((done) => { resolve = done; });
    });
    try {
      const taskId = await env.admit("single");
      const assignment = (await env.assignments()).find((x) => x.packet.taskId === taskId)!;
      const action = env.finish(assignment);
      await waitUntil(() => count === 1);
      const trigger = env.store.listPendingTriggers().find((x) => x.taskId === taskId)!;
      await env.router["evaluateAndApplyTrigger"](trigger);
      expect(count).toBe(1);
      resolve({ action: "rework", reason: "Get another sample", expectedInputVersion: 1, reworkInstructions: "read only" });
      await action;
      expect(env.store.listDecisionsByTask(taskId).filter((x) => x.triggerId === trigger.triggerId)).toMatchObject([
        { status: "applied", proposedAction: "rework" },
      ]);
      expect(env.store.continuation.countContinuationCalls(taskId)).toBe(1);
    } finally {
      resolve?.(noop(1));
      env.close();
      tmp.cleanup();
    }
  });

  it("isolates standalone goals and shares one allowance across separately reviewed children", async () => {
    const tmp = createTempDbPath();
    const invoked: string[] = [];
    const env = await start(tmp.dbPath, (input) => {
      invoked.push(input.taskId);
      return noop(input.inputVersion);
    });
    try {
      const root = await env.admit("tree");
      const independent = await env.admit("independent");
      const children = env.store.listChildSlots(root, 1);
      const assignments = await env.assignments();
      for (const assignment of assignments) await env.finish(assignment);
      expect(invoked).toEqual([independent]);
      for (const child of children) {
        const review = env.router["childReviewSnapshot"](env.store.getTask(child.taskId)!)!;
        expect(review).toBeTruthy();
        await env.router.ingestEvent({
          source: "fixture-review", kind: "axon.child_review", subscriptionKey: child.taskId, payload: { ...review },
        });
      }
      expect(invoked).toEqual([independent, children[0].taskId]);
      expect(env.store.continuation.countContinuationCalls(root)).toBe(1);
      expect(env.store.continuation.countContinuationCalls(independent)).toBe(1);
      expect(env.store.listDecisionsByTask(children[1].taskId).at(-1)?.reason).toBe("continuation_budget_exhausted");
    } finally {
      env.close();
      tmp.cleanup();
    }
  });

  it("blocks distinct review events while the same snapshot's older call is unresolved", async () => {
    const tmp = createTempDbPath();
    const clock = { wall: origin, mono: 0 };
    let resolve!: (proposal: ContinuationProposal) => void;
    const env = await start(tmp.dbPath, () => new Promise((done) => { resolve = done; }), { clock, maxCalls: 3 });
    let prior: ReturnType<typeof env.router.ingestEvent> | undefined;
    try {
      const root = await env.admit("tree");
      const child = env.store.listChildSlots(root, 1)[0];
      const assignment = (await env.assignments()).find((x) => x.packet.taskId === child.taskId)!;
      await env.finish(assignment);
      const review = env.router["childReviewSnapshot"](env.store.getTask(child.taskId)!)!;
      const send = (eventId: string) => env.router.ingestEvent({
        eventId, source: "fixture-review", kind: "axon.child_review", subscriptionKey: child.taskId, payload: { ...review },
      });
      prior = send("review-a");
      await waitUntil(() => !!resolve);
      await send("review-b");
      expect(env.store.listDecisionsByTask(child.taskId).at(-1)?.reason).toBe("continuation_result_unknown");
      expect(env.store.continuation.countContinuationCalls(root)).toBe(1);
      const active = env.store.listPendingTriggers().find((t) => t.taskId === child.taskId)!;
      // Simulate invalidation using an already-processed trigger; expiry must
      // still move the exposed reservation out of "reserved".
      env.store.updateTriggerStatus(active.triggerId, "PROCESSED", "source_invalidated", new Date(origin).toISOString());
      clock.wall += 20_001;
      clock.mono += 20_001;
      await env.router.tickSupervisor();
      expect(env.store.continuation.getContinuationCall(active.triggerId)?.state).toBe("reconcile_pending");
      expect(env.router.describeTaskContinuation(child.taskId).continuationBudget).toMatchObject({ used: 1, reconcilePending: 1 });
      await send("review-c");
      expect(env.store.continuation.countContinuationCalls(root)).toBe(1);
    } finally {
      resolve?.(noop(1));
      await prior;
      env.close();
      tmp.cleanup();
    }
  });

  it("will not evaluate a pending worker-result trigger against replaced verification of the same attempt", async () => {
    const tmp = createTempDbPath();
    let called = 0;
    const env = await start(tmp.dbPath, () => { called++; return noop(1); }, { maxCalls: 2 });
    try {
      const task = await env.admit("stale");
      const assignment = (await env.assignments())[0];
      await env.finish(assignment);
      const prior = env.store.listDecisionsByTask(task).find((d) => d.triggerKind === "worker_result")!;
      const old = env.store.getTriggerById(prior.triggerId)!;
      env.store.updateAttempt(assignment.packet.attemptId, {
        verificationJson: JSON.stringify({ status: "needs_review", summary: "Replaced review", reasons: ["different"] }),
      });
      const stale = { ...old, triggerId: "old-snapshot-replay", dedupKey: null, status: "PENDING" as const };
      env.store.insertTrigger(stale);
      await env.router["evaluateAndApplyTrigger"](stale);
      expect(called).toBe(1);
      expect(env.store.listDecisionsByTask(task).find((d) => d.triggerId === stale.triggerId)?.reason)
        .toBe("stale_continuation_source");
    } finally {
      env.close();
      tmp.cleanup();
    }
  });

  it.each(["reserved", "returned"] as const)("recovers %s durable crash boundary without calling the executor again", async (state) => {
    const tmp = createTempDbPath();
    const clock = { wall: origin, mono: 0 };
    let resolve!: (proposal: ContinuationProposal) => void;
    let restarted: Awaited<ReturnType<typeof start>> | undefined;
    const initial = await start(tmp.dbPath, () => new Promise((done) => { resolve = done; }), { clock });
    let original: ReturnType<typeof initial.finish> | undefined;
    try {
      const task = await initial.admit("restart");
      original = initial.finish((await initial.assignments())[0]);
      await waitUntil(() => !!resolve);
      const trigger = initial.store.listPendingTriggers().find((x) => x.taskId === task)!;
      if (state === "returned") {
        initial.store.continuation.markContinuationReturned(trigger.triggerId, JSON.stringify(noop(1)));
      } else {
        // The prior process may have exposed a call. Its deadline is known,
        // not its outcome. Resume from the shared database after expiry.
        clock.mono = 20_001;
        clock.wall = origin + 20_001;
      }
      let called = 0;
      restarted = await start(tmp.dbPath, () => { called++; return noop(1); }, { clock });
      await restarted.router.startupRecovery();
      if (state === "reserved") await restarted.router.tickSupervisor();
      expect(called).toBe(0);
      expect(restarted.store.continuation.countContinuationCalls(task)).toBe(1);
      expect(restarted.store.getTriggerById(trigger.triggerId)?.status).toBe("PROCESSED");
      expect(restarted.store.listDecisionsByTask(task).at(-1)).toMatchObject(state === "returned"
        ? { status: "applied", proposedAction: "noop" } : { reason: "continuation_result_unknown" });
      if (state === "reserved") {
        expect(restarted.router.describeTaskContinuation(task).continuationBudget?.recovery?.action).toEqual({
          kind: "inspect_indeterminate_call", reason: "executor_outcome_unknown", triggerId: trigger.triggerId,
        });
      }
    } finally {
      resolve?.(noop(1));
      await original;
      restarted?.close();
      initial.close();
      tmp.cleanup();
    }
  });

  it("rejects forbidden executor actions and honors revoked dispatch before applying rework", async () => {
    const tmp = createTempDbPath();
    let resolve!: (value: ContinuationProposal) => void;
    const env = await start(tmp.dbPath, (input) => {
      if (input.title === "invalid") {
        return { action: "complete_task", reason: "self-verify", expectedInputVersion: 1 } as unknown as ContinuationProposal;
      }
      return new Promise((done) => { resolve = done; });
    });
    let pending: ReturnType<typeof env.finish> | undefined;
    try {
      const invalid = await env.admit("invalid");
      const revoked = await env.admit("revoked");
      const assignments = await env.assignments();
      await env.finish(assignments.find((x) => x.packet.taskId === invalid)!);
      expect(env.store.listDecisionsByTask(invalid).at(-1)?.reason).toBe("invalid_continuation_proposal");
      expect(env.store.getTask(invalid)?.status).toBe("VERIFYING");
      pending = env.finish(assignments.find((x) => x.packet.taskId === revoked)!);
      await waitUntil(() => !!resolve);
      env.router.revokePermission(revoked, { actions: ["dispatch_phase"], reason: "operator stopped execution" });
      resolve({ action: "rework", reason: "retry", expectedInputVersion: 1, reworkInstructions: "do not apply" });
      await pending;
      expect(env.store.listDecisionsByTask(revoked).at(-1)?.reason).toBe("continuation_not_authorized");
      expect(env.router.describeTaskContinuation(revoked).continuationBudget?.recovery?.action).toEqual({
        kind: "review_existing_permissions", reason: "permission",
      });
      expect(env.store.listAttemptsByTask(revoked)).toHaveLength(1);
      expect(env.store.getTask(revoked)?.status).toBe("VERIFYING");
    } finally {
      resolve?.(noop(1));
      await pending;
      env.close();
      tmp.cleanup();
    }
  });

  it.each(["new_input", "deadline"] as const)("discards a late proposal after %s", async (block) => {
    const tmp = createTempDbPath();
    const clock = { wall: origin, mono: 0 };
    let resolve!: (proposal: ContinuationProposal) => void;
    const env = await start(tmp.dbPath, () => new Promise((done) => { resolve = done; }),
      { clock, deadline: origin + 30_000 });
    try {
      const task = await env.admit("late");
      const pending = env.finish((await env.assignments())[0]);
      await waitUntil(() => !!resolve);
      if (block === "deadline") {
        // A wall-clock rollback must not defeat process elapsed time.
        clock.wall = origin - 1000;
        clock.mono = 30_001;
      } else {
        await env.router.appendUserInput(task, { content: "Replace source", substantive: true });
      }
      resolve({ action: "rework", reason: "old proposal", expectedInputVersion: 1, reworkInstructions: "not applied" });
      await pending;
      expect(env.store.listDecisionsByTask(task).find((x) => x.triggerKind === "worker_result")).toMatchObject({
        reason: block === "deadline" ? "continuation_deadline" : "stale_continuation_proposal",
      });
      expect(env.store.continuation.countContinuationCalls(task)).toBe(1);
      expect(JSON.parse(env.store.getTask(task)!.contextJson).reworkHistory).toBeUndefined();
      if (block === "deadline") {
        // Persisted observed expiry must survive a fresh process whose wall
        // and monotonic clocks both start below the earlier high-water mark.
        expect(env.router.describeTaskContinuation(task).continuationBudget?.recovery?.action).toEqual({
          kind: "review_goal", reason: "deadline",
        });
        const decision = env.store.listDecisionsByTask(task).find((x) => x.triggerKind === "worker_result")!;
        const prior = env.store.getTriggerById(decision.triggerId)!;
        let invoked = 0;
        const restarted = await start(tmp.dbPath, () => { invoked++; return noop(1); }, {
          clock: { wall: origin - 1000, mono: 0 }, deadline: origin + 30_000,
        });
        try {
          const newTrigger = { ...prior, triggerId: "resume-observation", dedupKey: null, status: "PENDING" as const };
          restarted.store.insertTrigger(newTrigger);
          await restarted.router.startupRecovery();
          expect(invoked).toBe(0);
          expect(restarted.store.listDecisionsByTask(task).find((x) => x.triggerId === newTrigger.triggerId)?.reason)
            .toBe("continuation_deadline");
        } finally { restarted.close(); }
      }
    } finally {
      resolve?.(noop(1));
      env.close();
      tmp.cleanup();
    }
  });
});

const twoStrategies = { initial: "collect", allowed: ["collect", "cross-check"], maxStalledReworks: 3 };
const rework = (v: number, strategyId?: string): ContinuationProposal => ({
  action: "rework", reason: "Independently confirmed gap", expectedInputVersion: v,
  reworkInstructions: "Read only. Supply evidence.",
  ...(strategyId ? { strategyId } : {}),
});

describe("opt-in continuation strategy and progress", () => {
  it("switches only to a configured, untried strategy and records the choice with actual rework", async () => {
    const tmp = createTempDbPath();
    const views: ContinuationExecutorInput["strategy"][] = [];
    const env = await start(tmp.dbPath, (request) => {
      views.push(request.strategy);
      return rework(request.inputVersion, [undefined, "cross-check", "collect"][views.length - 1]);
    }, {
      maxCalls: 4, strategy: twoStrategies,
      verifiedProgress: () => ({ evidenceKeys: ["proof:1"], findingKeys: ["finding:missing"] }),
    });
    try {
      const task = await env.admit("rotate");
      const seen = new Set<string>();
      for (let i = 0; i < 3; i++) {
        const message = (await env.assignments()).find((x) => x.packet.taskId === task && !seen.has(x.packet.attemptId))!;
        seen.add(message.packet.attemptId);
        env.clock.wall += 10;
        env.clock.mono += 10;
        await env.finish(message, `Different worker wording ${i}`);
      }
      expect(views.map((view) => view?.selected)).toEqual(["collect", "collect", "cross-check"]);
      expect(views[2]?.available).toEqual(["cross-check"]);
      expect(views.map((view) => view?.novelEvidenceCount)).toEqual([1, 0, 0]);
      expect(Object.isFrozen(views[2]) && Object.isFrozen(views[2]!.available)).toBe(true);
      expect(env.store.listDecisionsByTask(task).at(-1)?.reason).toBe("continuation_strategy_not_allowed");
      const kept = env.store.getTask(task)!;
      expect(JSON.parse(kept.authScopeJson)).toEqual(scope);
      expect(JSON.parse(kept.contextJson).reworkHistory.map((round: { strategyId: string }) => round.strategyId))
        .toEqual(["collect", "cross-check"]);
      expect(env.store.continuation.getContinuationProgress(task)).toMatchObject({
        selected: "cross-check", tried: ["collect", "cross-check"], stalledReworks: 1,
      });
    } finally {
      env.close();
      tmp.cleanup();
    }
  });

  it("does not call again after a stalled round just because prose, attempt ID or time differs", async () => {
    const tmp = createTempDbPath();
    let calls = 0;
    const env = await start(tmp.dbPath, (request) => {
      calls++;
      return rework(request.inputVersion, "cross-check");
    }, { maxCalls: 4, strategy: { ...twoStrategies, maxStalledReworks: 1 } });
    try {
      const task = await env.admit("stalled");
      const first = (await env.assignments())[0];
      env.clock.wall += 10;
      env.clock.mono += 10;
      await env.finish(first, "An original worker message");
      const second = (await env.assignments()).find((x) => x.packet.attemptId !== first.packet.attemptId)!;
      env.clock.wall += 50;
      env.clock.mono += 50;
      await env.finish(second, "An unrelated new phrasing, but no independent proof");
      expect(calls).toBe(1);
      expect(env.store.listDecisionsByTask(task).at(-1)?.reason).toBe("continuation_no_progress");
      expect(env.router.describeTaskContinuation(task).continuationBudget?.recovery?.action).toEqual({
        kind: "await_verified_progress", reason: "stalled",
      });
      expect(env.store.continuation.countContinuationCalls(task)).toBe(1);
      expect(env.store.listPendingTriggers()).toHaveLength(0);
      expect((await env.assignments()).filter((m) => ![first.packet.attemptId, second.packet.attemptId].includes(m.packet.attemptId)))
        .toHaveLength(0);
    } finally { env.close(); tmp.cleanup(); }
  });

  it("persists a no-op wait across restart and resumes only for a new independent key", async () => {
    const tmp = createTempDbPath();
    let findings = ["finding:first"];
    const seen: string[] = [];
    const executor: ContinuationExecutor["decide"] = (request) => {
      seen.push(request.strategy?.progressFingerprint ?? "");
      return noop(request.inputVersion);
    };
    const opts = {
      maxCalls: 5, strategy: twoStrategies, verifiedProgress: () => ({ findingKeys: findings }),
    };
    let env = await start(tmp.dbPath, executor, opts);
    try {
      const root = await env.admit("tree");
      const child = env.store.listChildSlots(root, 1)[0];
      const assignment = (await env.assignments()).find((x) => x.packet.taskId === child.taskId)!;
      await env.finish(assignment);
      const review = async (eventId: string) => {
        const snapshot = env.router["childReviewSnapshot"](env.store.getTask(child.taskId)!)!;
        await env.router.ingestEvent({
          eventId, source: "fixture-review", kind: "axon.child_review", subscriptionKey: child.taskId, payload: { ...snapshot },
        });
      };
      await review("first");
      expect(env.store.continuation.getContinuationProgress(child.taskId)?.waiting).toBe(true);
      expect(env.router.describeTaskContinuation(child.taskId).continuationBudget?.recovery?.action).toEqual({
        kind: "await_verified_progress", reason: "explicit_wait",
      });
      env.close();
      env = await start(tmp.dbPath, executor, opts);
      await env.router.startupRecovery();
      await review("same-result-different-event");
      expect(seen).toHaveLength(1);
      expect(env.store.listDecisionsByTask(child.taskId).at(-1)?.reason).toBe("continuation_waiting_for_progress");

      const reverify = () => env.router.reverifyAttempt(child.taskId, {
        attemptId: assignment.packet.attemptId, expectedInputVersion: 1,
      });
      findings = ["finding:second"];
      await reverify();
      await review("new-independent-finding");
      findings = ["finding:first"];
      await reverify();
      await review("old-evidence-returned");
      expect(seen).toHaveLength(2);
      expect(seen[1]).not.toBe(seen[0]);
      expect(env.store.listDecisionsByTask(child.taskId).at(-1)?.reason).toBe("continuation_waiting_for_progress");
      expect(env.store.continuation.countContinuationCalls(root)).toBe(2);
    } finally { env.close(); tmp.cleanup(); }
  });

  it("wakes a waiting root only once when reverification discovers truly new evidence", async () => {
    const tmp = createTempDbPath();
    const calls: ContinuationExecutorInput[] = [];
    let keys = ["finding:first"];
    const env = await start(tmp.dbPath, (request) => {
      calls.push(request);
      return noop(request.inputVersion);
    }, { maxCalls: 5, strategy: twoStrategies, verifiedProgress: () => ({ findingKeys: keys }) });
    try {
      const task = await env.admit("waiting-root");
      const assignment = (await env.assignments())[0];
      await env.finish(assignment);
      const reverify = () => env.router.reverifyAttempt(task, {
        attemptId: assignment.packet.attemptId, expectedInputVersion: 1,
      });
      await reverify();
      expect(calls).toHaveLength(1);
      keys = ["finding:second", "finding:first"];
      await Promise.all([reverify(), reverify()]);
      await reverify();
      keys = ["finding:first", "finding:second"];
      await reverify();
      expect(calls).toHaveLength(2);
      expect(calls[0].requestId).not.toBe(calls[1].requestId);
      expect(calls[1].strategy?.novelFindingCount).toBe(1);
      expect(env.store.continuation.countContinuationCalls(task)).toBe(2);
      expect(env.store.listPendingTriggers()).toHaveLength(0);
    } finally { env.close(); tmp.cleanup(); }
  });

  it("cannot wake another call while the current verifier only reorders the same evidence", async () => {
    const tmp = createTempDbPath();
    let calls = 0;
    let resolve!: (proposal: ContinuationProposal) => void;
    let keys = ["finding:first", "finding:second"];
    const env = await start(tmp.dbPath, (request) => {
      if (++calls > 1) return noop(request.inputVersion);
      return new Promise((done) => { resolve = done; });
    }, { maxCalls: 4, strategy: twoStrategies, verifiedProgress: () => ({ findingKeys: keys }) });
    let pending: ReturnType<typeof env.finish> | undefined;
    try {
      const task = await env.admit("reordered-source");
      const assignment = (await env.assignments())[0];
      pending = env.finish(assignment);
      await waitUntil(() => !!resolve);
      keys = [...keys].reverse();
      await env.router.reverifyAttempt(task, { attemptId: assignment.packet.attemptId, expectedInputVersion: 1 });
      expect(calls).toBe(1);
      expect(env.store.continuation.countContinuationCalls(task)).toBe(1);
    } finally {
      resolve?.(noop(1));
      await pending;
      env.close();
      tmp.cleanup();
    }
  });

  it("applies a cached strategy once on restart and ignores the old invocation's later proposal", async () => {
    const tmp = createTempDbPath();
    const opts = { maxCalls: 2, strategy: twoStrategies, verifiedProgress: () => ({ evidenceKeys: ["proof-1"] }) };
    let resolve!: (proposal: ContinuationProposal) => void;
    let restarted: Awaited<ReturnType<typeof start>> | undefined;
    const initial = await start(tmp.dbPath, () => new Promise((done) => { resolve = done; }), opts);
    let original: ReturnType<typeof initial.finish> | undefined;
    try {
      const task = await initial.admit("restart-strategy");
      original = initial.finish((await initial.assignments())[0]);
      await waitUntil(() => !!resolve);
      const trigger = initial.store.listPendingTriggers().find((x) => x.taskId === task)!;
      initial.store.continuation.markContinuationReturned(trigger.triggerId, JSON.stringify(rework(1, "cross-check")));
      let called = 0;
      restarted = await start(tmp.dbPath, () => { called++; return noop(1); }, opts);
      await restarted.router.startupRecovery();
      resolve(rework(1, "collect"));
      await original;
      const row = restarted.store.getTask(task)!;
      expect(called).toBe(0);
      expect(restarted.store.continuation.countContinuationCalls(task)).toBe(1);
      expect(restarted.store.continuation.getContinuationProgress(task)?.selected).toBe("cross-check");
      expect(JSON.parse(row.contextJson).reworkHistory).toMatchObject([{ strategyId: "cross-check" }]);
      expect(restarted.store.listDecisionsByTask(task).filter((d) => d.triggerId === trigger.triggerId)).toHaveLength(1);
    } finally {
      resolve?.(noop(1));
      await original;
      restarted?.close();
      initial.close();
      tmp.cleanup();
    }
  });

  it("rejects an otherwise valid strategy ID when no strategy policy is configured", async () => {
    const tmp = createTempDbPath();
    const env = await start(tmp.dbPath, (request) => rework(request.inputVersion, "unconfigured"));
    try {
      const task = await env.admit("legacy");
      await env.finish((await env.assignments())[0]);
      expect(env.store.listDecisionsByTask(task).at(-1)?.reason).toBe("continuation_strategy_not_enabled");
      expect(env.store.continuation.getContinuationProgress(task)).toBeUndefined();
      expect(env.store.getTask(task)?.status).toBe("VERIFYING");
    } finally { env.close(); tmp.cleanup(); }
  });
});

describe("separate local strategy rounds and durable recovery", () => {
  const bounded = { ...twoStrategies, maxLocalReworks: 1 };
  async function nextRound(env: Awaited<ReturnType<typeof start>>, taskId: string, used: Set<string>) {
    const msg = (await env.assignments()).find((x) => x.packet.taskId === taskId && !used.has(x.packet.attemptId))!;
    used.add(msg.packet.attemptId);
    env.clock.wall += 10;
    env.clock.mono += 10;
    await env.finish(msg);
  }

  it("switches after the local ceiling, leaves totals intact and records no-alternative advice across restart", async () => {
    const tmp = createTempDbPath();
    const inputs: ContinuationExecutorInput[] = [];
    const executor: ContinuationExecutor["decide"] = (input) => {
      inputs.push(input);
      const nextStrategy = input.strategy!.available[0];
      return rework(input.inputVersion, nextStrategy);
    };
    const opts = {
      strategy: bounded, maxCalls: 5, reworkPolicy: { affinity: "none", maxReworks: 3 } as const,
      verifiedProgress: () => ({ evidenceKeys: ["stable:proof"] }),
    };
    let env = await start(tmp.dbPath, executor, opts);
    try {
      const task = await env.admit("local-ceiling");
      const used = new Set<string>();
      for (let i = 0; i < 3; i++) await nextRound(env, task, used);

      expect(inputs.map((input) => input.strategy?.available)).toEqual([["collect", "cross-check"], ["cross-check"]]);
      expect(inputs[1].strategy?.localReworks).toEqual({ collect: 1, "cross-check": 0 });
      expect(env.store.continuation.getContinuationProgress(task)).toMatchObject({
        selected: "cross-check", localReworks: { collect: 1, "cross-check": 1 },
      });
      expect(env.router.describeTaskRework(task).reworkBudget).toMatchObject({ used: 2, remaining: 1 });
      expect(env.router.describeTaskContinuation(task).continuationBudget).toMatchObject({ used: 2, remaining: 3 });
      expect(env.store.listDecisionsByTask(task).at(-1)?.reason).toBe("continuation_no_alternative");
      expect(env.store.listNotificationsByTask(task).some((notice) => notice.kind === "needs_input")).toBe(false);
      expect(env.store.listPendingTriggers()).toHaveLength(0);

      env.close();
      env = await start(tmp.dbPath, executor, opts);
      await env.router.startupRecovery();
      expect(inputs).toHaveLength(2);
      expect(env.router.describeTaskContinuation(task).continuationBudget?.recovery?.action).toEqual({
        kind: "await_verified_progress", reason: "no_alternative",
      });
    } finally { env.close(); tmp.cleanup(); }
  });

  it("never switches to an available strategy after the total cap", async () => {
    const tmp = createTempDbPath();
    let calls = 0;
    const env = await start(tmp.dbPath, (input) => {
      calls++;
      return rework(input.inputVersion, input.strategy?.available[0]);
    }, {
      strategy: bounded, maxCalls: 5, reworkPolicy: { affinity: "none", maxReworks: 1 },
      verifiedProgress: () => ({ evidenceKeys: ["proof:still-one"] }),
    });
    try {
      const task = await env.admit("global-ceiling");
      const used = new Set<string>();
      for (let i = 0; i < 2; i++) await nextRound(env, task, used);
      expect(calls).toBe(1);
      expect(env.router.describeTaskRework(task).reworkBudget).toMatchObject({ used: 1, remaining: 0 });
      expect(env.store.continuation.getContinuationProgress(task)?.localReworks).toEqual({ collect: 1, "cross-check": 0 });
      expect(env.router.describeTaskContinuation(task).continuationBudget?.recovery?.action).toEqual({
        kind: "review_goal", reason: "global_budget",
      });
    } finally { env.close(); tmp.cleanup(); }
  });

  it("opens a new local window only on verified progress, without refunding total rounds or calls", async () => {
    const tmp = createTempDbPath();
    const inputs: ContinuationExecutorInput[] = [];
    let evidence = ["proof:first"];
    const env = await start(tmp.dbPath, (input) => {
      inputs.push(input);
      return rework(input.inputVersion, "collect");
    }, {
      strategy: bounded, maxCalls: 4, reworkPolicy: { affinity: "none", maxReworks: 3 },
      verifiedProgress: () => ({ evidenceKeys: evidence }),
    });
    try {
      const task = await env.admit("new-window");
      const used = new Set<string>();
      await nextRound(env, task, used);
      evidence = ["proof:first", "proof:independently-new"];
      await nextRound(env, task, used);
      expect(inputs.map((input) => input.strategy?.localReworks)).toEqual([
        { collect: 0, "cross-check": 0 }, { collect: 0, "cross-check": 0 },
      ]);
      expect(env.store.continuation.getContinuationProgress(task)?.localReworks).toEqual({ collect: 1, "cross-check": 0 });
      expect(env.router.describeTaskRework(task).reworkBudget).toMatchObject({ used: 2, remaining: 1 });
      expect(env.store.continuation.countContinuationCalls(task)).toBe(2);
    } finally { env.close(); tmp.cleanup(); }
  });

  it("does not apply a cached exhausted strategy implicitly or debit local/global rework twice", async () => {
    const tmp = createTempDbPath();
    const opts = { strategy: bounded, maxCalls: 4, reworkPolicy: { affinity: "none", maxReworks: 3 } as const };
    let calls = 0;
    let resolve!: (proposal: ContinuationProposal) => void;
    const env = await start(tmp.dbPath, (input) => ++calls === 1 ?
      rework(input.inputVersion, "collect") : new Promise((done) => { resolve = done; }), opts);
    let restarted: Awaited<ReturnType<typeof start>> | undefined;
    let pending: ReturnType<typeof nextRound> | undefined;
    try {
      const task = await env.admit("stale-cached-switch");
      const used = new Set<string>();
      await nextRound(env, task, used);
      pending = nextRound(env, task, used);
      await waitUntil(() => !!resolve);
      const active = env.store.listPendingTriggers().find((trigger) => trigger.taskId === task)!;
      env.store.continuation.markContinuationReturned(active.triggerId, JSON.stringify(rework(1)));
      let repeat = 0;
      restarted = await start(tmp.dbPath, () => { repeat++; return noop(1); }, opts);
      await restarted.router.startupRecovery();
      expect(restarted.store.listDecisionsByTask(task).find((d) => d.triggerId === active.triggerId)?.reason)
        .toBe("continuation_strategy_not_allowed");
      expect(restarted.store.continuation.countContinuationCalls(task)).toBe(2);
      expect(restarted.router.describeTaskRework(task).reworkBudget).toMatchObject({ used: 1 });
      expect(restarted.store.continuation.getContinuationProgress(task)?.localReworks).toEqual({ collect: 1, "cross-check": 0 });
      expect(repeat).toBe(0);
    } finally {
      resolve?.(noop(1));
      await pending;
      restarted?.close();
      env.close();
      tmp.cleanup();
    }
  });

  it("records worker reconciliation advice across restarts without issuing a new attempt", async () => {
    const tmp = createTempDbPath();
    let calls = 0;
    const executor: ContinuationExecutor["decide"] = () => { calls++; return noop(1); };
    let env = await start(tmp.dbPath, executor, { strategy: bounded });
    try {
      const task = await env.admit("worker-unknown");
      const assignment = (await env.assignments())[0];
      env.router.onWorkerDisconnect("w");
      const action = { kind: "reconcile_worker_execution", reason: "worker_outcome_unknown", attemptId: assignment.packet.attemptId };
      expect(env.router.describeTaskContinuation(task).continuationBudget?.recovery?.action).toEqual(action);
      env.close();
      env = await start(tmp.dbPath, executor, { strategy: bounded });
      await env.router.startupRecovery();
      expect(env.router.describeTaskContinuation(task).continuationBudget?.recovery?.action).toEqual(action);
      await env.router.reconcileAttemptWithEvidence(task, {
        attemptId: assignment.packet.attemptId, outcome: "running",
        executionHandle: "fixture-confirmed-existing-execution",
      });
      expect(env.router.describeTaskContinuation(task).continuationBudget?.recovery).toBeUndefined();
      expect(calls).toBe(0);
      expect(env.store.listAttemptsByTask(task)).toHaveLength(1);
    } finally { env.close(); tmp.cleanup(); }
  });
});
