import crypto from "node:crypto";
import { join } from "node:path";
import Database from "better-sqlite3";
import { describe, expect, it, vi } from "vitest";
import { HttpWsServer, PluginRegistry, RouterService, SqliteStore, type ScopedGoalInputPolicy } from "../src/core/index.js";
import type { AttemptAssignMessage, WorkerAttemptAdviceResponse, WorkerSyncResponse } from "../src/protocol/index.js";
import { definePlugin, type ChildTaskSpec, type DeliveredResultBinding, type DeliveredResultProof, type NativeResultProof, type WorkPluginAttemptAdviceContext, type ChildDispatchOrderContext, type ChildDispatchPreference, type ChildPlanLimits, type DecisionPolicyContext, type DecisionProposal, type NotificationPayload } from "../src/sdk/index.js";
import { FileWorkerStateStore, WorkerClient, submitNativeOutput, type QueryAttemptResult, type WorkerAdapter, type WorkerExecutionCallbacks } from "../src/worker-sdk/index.js";
import { createTempDbPath, waitUntil } from "./helpers.js";

const scope = { mode: "read_only", allowedResources: ["repo:axon"], allowedActions: ["read"], forbiddenActions: ["write"] };
const makePlan = (): ChildTaskSpec[] => [
  { key: "a", title: "A", goal: "A", phase: "delivery", authScope: scope, deliverableSpec: {}, approvalPrompt: "Approve A" },
  { key: "b", title: "B", goal: "B", phase: "delivery", authScope: scope, deliverableSpec: {} },
  { key: "c", title: "C", goal: "C", phase: "delivery", authScope: scope, deliverableSpec: {}, dependsOn: ["a"] },
];
const capabilities = { runtime: "test", resources: ["repo:axon"], supportsAppendInput: true,
  supportsQuery: false, supportsCancel: false, supportsResume: false, inputAckGranularity: "received", maxConcurrency: 3 };
const envelope = () => ({ messageId: crypto.randomUUID(), timestamp: new Date().toISOString() });

async function start(db: string, choices: { scopedGoalInput?: ScopedGoalInputPolicy; plan: ChildTaskSpec[]; verifyA: boolean; verifyOrdinary?: boolean; recovery?: { operatorId: string; authToken: string }; readDelivery?: (binding: DeliveredResultBinding, signal: AbortSignal) => DeliveredResultProof | null | Promise<DeliveredResultProof | null>; readNative?: (binding: DeliveredResultBinding, signal: AbortSignal) => NativeResultProof | null | Promise<NativeResultProof | null>; reviewerRevision?: string; advice?: (ctx: WorkPluginAttemptAdviceContext, signal: AbortSignal) => readonly string[] | Promise<readonly string[]>; rank?: (ctx: ChildDispatchOrderContext) => ChildDispatchPreference; notify?: (payload: NotificationPayload) => Promise<void>; verifyHook?: () => Promise<void>; review?: (ctx: DecisionPolicyContext) => DecisionProposal | Promise<DecisionProposal>; deferPlan?: boolean; noPlan?: boolean; now?: () => Date; limits?: ChildPlanLimits; requested?: ChildPlanLimits; planChoice?: (ctx: DecisionPolicyContext) => void | Promise<void>; observe?: (ctx: DecisionPolicyContext) => DecisionProposal | Promise<DecisionProposal> }) {
  const store = new SqliteStore(db);
  const plugins = new PluginRegistry();
  await plugins.use(definePlugin({
    name: "child-test",
    register(ctx) {
      if (choices.notify) ctx.registerNotifier({ name: "test-inbox", notify: choices.notify });
      ctx.registerWorkPlugin({
        name: "test-work",
        matches: (event) => event.kind === "goal" || event.kind === "ordinary",
        deriveGroupKey: () => undefined,
        ...(choices.rank && { rankReadyChildren: choices.rank }),
        ...(choices.advice && { getAttemptAdvice: choices.advice }),
        ...(choices.readDelivery && { readDeliveredResult: choices.readDelivery }),
        ...(choices.readNative && { readNativeResult: choices.readNative }),
        createInitialPlan: (event) => ({ childPlanLimits: choices.limits,
          title: event.kind === "ordinary" ? "Ordinary" : "Parent", goal: "Parent", phase: "plan", authScope: scope,
          requiredResources: ["repo:axon"], deliverableSpec: {}, context: { privateParentContext: true } }),
        ...(choices.review && { childReviewSources: ["reviewer"], onEvent: () => ({ action: "attach_evidence" as const }) }),
        async verifyResult(ctx) {
          if (ctx.parent?.childKey === "a") await choices.verifyHook?.();
          const verified = ctx.parent ? ctx.parent.childKey !== "a" || choices.verifyA : choices.verifyOrdinary === true;
          return { status: verified ? "verified" : "needs_review", summary: "Independent review", reasons: [] };
        },
      });
      ctx.registerDecisionPolicy?.({
        name: "test-plan",
        async decide(ctx) {
          const base = { expectedInputVersion: ctx.task.inputVersion, reason: "test" };
          if (ctx.trigger.kind === "child_state_changed" || ctx.trigger.kind === "timer_expired") {
            return choices.observe?.(ctx) ?? { ...base, action: "noop" };
          }
          if (ctx.task.parent && ctx.trigger.kind === "external_event") return choices.review?.(ctx) ?? { ...base, action: "noop" };
          if (ctx.task.title !== "Ordinary" && !choices.noPlan && (!choices.deferPlan || ctx.trigger.kind === "worker_result") && ctx.allowedActions.includes("dispatch_children")) {
            await choices.planChoice?.(ctx);
            return { ...base, action: "dispatch_children", children: choices.plan, childPlanLimits: choices.requested, idempotencyKey: "same-policy-key" };
          }
          return { ...base, action: "noop" };
        },
      });
    },
  }), choices.readNative ? {goalPrincipal:{principalId:"native-review-verifier",revision:choices.reviewerRevision??"v1"}} : undefined);
  const router = new RouterService({ store, plugins, allowedWorkers: ["w", "w2"], now: choices.now, scopedGoalInput:choices.scopedGoalInput });
  const server = new HttpWsServer({ router, host: "127.0.0.1", port: 0, authToken: "test-token", resultRecovery: choices.recovery });
  const addr = await server.start();
  const api = async (path: string, data?: object) => {
    const r = await fetch(addr.url + "/api/v1/" + path, {
      headers: { authorization: "Bearer test-token", "content-type": "application/json" },
      ...(data === undefined ? {} : { method: "POST", body: JSON.stringify(data) }),
    });
    return { status: r.status, body: await r.json() };
  };
  return {
    router, store, api, url: addr.url,
    inspect: async (id: string) => (await api("tasks/" + id)).body,
    admit: async (eventId: string) => api("events", { eventId, source: "test", kind: "goal" }),
    sync: async (worker = "w") => ((await api(`workers/${worker}/sync`, { capabilities })).body as WorkerSyncResponse)
      .pendingMessages.filter((msg): msg is AttemptAssignMessage => msg.type === "attempt.assign"),
    complete: async (assignment: AttemptAssignMessage, inputVersion = assignment.packet.inputVersion, worker = "w") => {
      const { taskId, attemptId } = assignment.packet;
      await api(`workers/${worker}/messages`, { ...envelope(), type: "attempt.accept", taskId, attemptId,
        inReplyTo: assignment.messageId, accepted: true });
      return api(`workers/${worker}/messages`, { ...envelope(), type: "attempt.result", taskId, attemptId,
        inputVersion, conclusion: "Done", evidence: [], artifacts: [], unresolved: [] });
    },
    close: async () => { await server.stop(); store.close(); },
  };
}

async function nativeWorker(env:Awaited<ReturnType<typeof start>>, handle:string) {
  let packet:AttemptAssignMessage["packet"]|undefined, callbacks:WorkerExecutionCallbacks|undefined;
  const worker=new WorkerClient({routerUrl:env.url,workerId:"w",authToken:"test-token",autoReconnect:false,
    adapter:{capabilities:{...capabilities,maxConcurrency:1},async startAttempt(p,c){packet=p;callbacks=c;return {accepted:true,executionHandle:handle};}}});
  await worker.connect();
  await waitUntil(()=>!!packet && env.store.getTask(packet.taskId)?.status==="RUNNING");
  return {worker,packet:packet!,callbacks:callbacks!};
}

const receiptOperator = { operatorId: "fixture-operator", authToken: "synthetic-recovery-operator-token-0001" };
const originalBytes = Buffer.from("immutable synthetic receipt body");
const receiptSha = crypto.createHash("sha256").update(originalBytes).digest("hex");
const recoveryRequest = { requestId: "recover-one", expectedInputVersion: 1, reason: "Decoder repaired" };
const adoptRequest = { ...recoveryRequest, verifiedSha256: receiptSha, reason: "Adopt verified original delivery" };
const deliveredProof = (binding: DeliveredResultBinding): DeliveredResultProof => ({
  outcome: "delivered_decode_failure", binding, originalBytes,
  result: { inputVersion: binding.inputVersion, conclusion: "Decoded immutable original", evidence: [], artifacts: [], unresolved: [] },
});
const recoveryApi = async (env: Awaited<ReturnType<typeof start>>, taskId: string, attemptId: string,
  action?: "verify" | "adopt", data?: object, token = receiptOperator.authToken) => {
  const r = await fetch(env.url + "/api/v1/recovery/tasks/" + taskId + "/attempts/" + attemptId + (action ? "/" + action : ""), {
    headers: { authorization: "Bearer " + token, "content-type": "application/json" },
    ...(data ? { method: "POST", body: JSON.stringify(data) } : {}),
  });
  return { status: r.status, body: await r.json() };
};
async function markDecodeFailure(env: Awaited<ReturnType<typeof start>>, assignment: AttemptAssignMessage, structured = true) {
  const { taskId, attemptId, inputVersion } = assignment.packet;
  const externalJobId = "external-job:" + attemptId;
  await env.api("workers/w/messages", { ...envelope(), type: "attempt.accept", taskId, attemptId,
    inReplyTo: assignment.messageId, accepted: true, executionHandle: externalJobId });
  await env.api("workers/w/messages", { ...envelope(), type: "attempt.status", taskId, attemptId, kind: "failed",
    error: "Original decode error", ...(structured ? { decodeFailureReceipt: {
      externalJobId, receiptId: "immutable-receipt:" + attemptId, inputVersion, sha256: receiptSha,
    } } : {}) });
}

describe("one-level child plans through the Router HTTP API", () => {
  it("keeps approval local, releases dependencies only on verification, and reuses the plan across replay and boot", async () => {
    const tmp = createTempDbPath("axon-child-plan-");
    const choices = { plan: makePlan(), verifyA: false, deferPlan: true };
    let env = await start(tmp.dbPath, choices);
    try {
      const [{ body: first }, { body: duplicate }] = await Promise.all([env.admit("goal"), env.admit("goal")]);
      expect(first.taskId).toBeTruthy();
      expect(duplicate.taskId).toBe(first.taskId);
      const parent = first.taskId;
      await env.sync();
      const [planning] = await env.sync();
      expect(planning.packet.taskId).toBe(parent);
      await env.complete(planning);
      expect((await env.inspect(parent)).task.status).toBe("VERIFYING");
      const [{ taskId: a, approvalKey }, { taskId: b }, { taskId: c }] = (await env.inspect(parent)).childPlans[0].children;
      expect((await env.inspect(c)).parent.blockers).toContain("dependency:a");
      expect((await env.inspect(a)).parent.blockers).toContain("approval_required");
      const [independent] = await env.sync();
      expect(independent.packet.taskId).toBe(b);
      expect(independent.packet.context).not.toHaveProperty("privateParentContext");
      await env.complete(independent);
      await env.close();
      env = await start(tmp.dbPath, choices);
      expect((await env.admit("goal")).body.duplicate).toBe(true);
      const states = (await env.inspect(parent)).childPlans[0].children;
      expect(states.map((x: { taskId: string }) => x.taskId)).toEqual([a, b, c]);
      expect((await env.sync()).map((x) => x.packet.taskId)).toEqual([]);
      expect((await env.api("tasks/" + parent + "/approve", { approvalKey })).status).toBe(200);
      expect(await env.sync()).toEqual([]);
      expect((await env.api("tasks/" + a + "/approve", { approvalKey: "wrong" })).status).toBe(409);
      expect((await env.api("tasks/" + a + "/approve", { approvalKey })).status).toBe(200);
      const [approved] = await env.sync();
      expect(approved.packet.taskId).toBe(a);
      await env.complete(approved, 2); // a future child version is not accepted
      expect(await env.sync()).toEqual([]);
      expect((await env.inspect(a)).task.status).not.toBe("COMPLETED");
      await env.complete(approved);
      expect((await env.inspect(a)).task.status).toBe("VERIFYING");
      expect(await env.sync()).toEqual([]);
      choices.verifyA = true;
      expect((await env.api("tasks/" + a + "/reverify", {
        attemptId: approved.packet.attemptId, expectedInputVersion: approved.packet.inputVersion,
      })).status).toBe(200);
      const [dependent] = await env.sync();
      expect(dependent.packet.taskId).toBe(c);
      expect((await env.inspect(parent)).task.status).toBe("VERIFYING");
      await env.complete(dependent);
      await env.complete(dependent); // new message ID, same already-verified attempt
      const out = await env.inspect(parent);
      expect(out.task.status).toBe("COMPLETED");
      expect(out.childPlans[0].children.map((x: { verifiedAttemptId: string }) => x.verifiedAttemptId))
        .toEqual([approved.packet.attemptId, independent.packet.attemptId, dependent.packet.attemptId]);
      expect(out.notifications).toEqual(expect.arrayContaining([expect.objectContaining({ idempotencyKey: `child_plan_verified:${parent}:v1` })]));
      for (const id of [a, b, c]) expect((await env.inspect(id)).attempts).toHaveLength(1);
    } finally { await env.close(); tmp.cleanup(); }
  });

  it("routes scoped review on A, reworks once, and keeps C behind independent verification", async () => {
    const tmp = createTempDbPath("axon-child-review-");
    let releaseVerify: (() => void) | undefined;
    const choices = { plan: makePlan(), verifyA: false, limits: { maxStarts: 4 },
      verifyHook: undefined as (() => Promise<void>) | undefined,
      review: (ctx: DecisionPolicyContext): DecisionProposal => {
        const base = { expectedInputVersion: ctx.task.inputVersion, reason: "Address review" };
        if (ctx.trigger.payload.eventId === "try-phase-escalation") {
          ctx.allowedActions.push("dispatch_phase"); // The callback cannot expand the Router's commit-time allow-list.
          return { ...base, action: "dispatch_phase", nextPhase: { phase: "other", goal: "Unrelated work" } };
        }
        return { ...base, action: "rework", reworkInstructions: "Clarify the result" };
      } };
    let env = await start(tmp.dbPath, choices);
    try {
      const parent = (await env.admit("review-goal")).body.taskId;
      const [a, b, c] = (await env.inspect(parent)).childPlans[0].children;
      await env.sync();
      const [independent] = await env.sync();
      expect(independent.packet.taskId).toBe(b.taskId);
      await env.complete(independent);
      await env.api("tasks/" + a.taskId + "/approve", { approvalKey: a.approvalKey });
      const [first] = await env.sync();
      expect(first.packet.taskId).toBe(a.taskId);
      await env.complete(first);
      const [attempt] = (await env.inspect(a.taskId)).attempts;
      const feedback = { source: "reviewer", kind: "axon.child_review", subscriptionKey: a.taskId,
        payload: { attemptId: first.packet.attemptId, inputVersion: 1,
          snapshotSha256: crypto.createHash("sha256").update(JSON.stringify([attempt.resultJson, attempt.verificationJson])).digest("hex") } };
      const submit = (eventId: string) => env.api("events", { ...feedback, eventId });
      expect((await env.api("events", { ...feedback, eventId: "wrong-source", source: "other" })).body.routingStatus).toBe("IGNORED");
      expect((await submit("try-phase-escalation")).body.routingStatus).toBe("ROUTED");
      expect((await env.inspect(a.taskId)).decisions).toContainEqual(expect.objectContaining({
        status: "rejected", reason: "action_not_allowed:dispatch_phase",
      }));
      // Hold an independent re-verification while the review queues a fresh revision with no online Worker.
      choices.verifyA = true;
      choices.verifyHook = () => new Promise<void>((done) => { releaseVerify = done; });
      const reverify = env.api("tasks/" + a.taskId + "/reverify", {
        attemptId: first.packet.attemptId, expectedInputVersion: 1,
      });
      await waitUntil(() => !!releaseVerify);
      env.router.onWorkerDisconnect("w");
      expect((await submit("review-a")).body).toMatchObject({ routingStatus: "ROUTED", routedBySubscription: true, taskId: a.taskId });
      expect((await env.inspect(a.taskId)).task).toMatchObject({ status: "OPEN", inputVersion: 2 });
      releaseVerify!();
      expect((await reverify).body.decision.status).toBe("stale");
      choices.verifyHook = undefined;
      expect((await env.inspect(a.taskId)).task.status).toBe("OPEN");
      await env.sync();
      const [second] = await env.sync();
      expect(second.packet.taskId).toBe(a.taskId);
      expect(second.packet.attemptId).not.toBe(first.packet.attemptId);
      expect(second.packet.context.reworkInstructions).toBe("Clarify the result");
      expect((await submit("review-a")).body.duplicate).toBe(true);
      expect((await submit("review-a-new-id")).body.routingStatus).toBe("IGNORED");
      expect((await env.inspect(c.taskId)).parent.blockers).toContain("dependency:a");
      expect((await env.inspect(parent)).task.status).toBe("VERIFYING");
      choices.verifyA = true;
      await env.complete(second);
      const [dependent] = await env.sync();
      expect(dependent.packet.taskId).toBe(c.taskId);
      await env.complete(dependent);
      await env.close();
      env = await start(tmp.dbPath, choices);
      expect((await submit("review-a-after-boot")).body.routingStatus).toBe("IGNORED");
      expect((await env.inspect(a.taskId)).attempts).toHaveLength(2);
      expect((await env.inspect(c.taskId)).attempts).toHaveLength(1);
      const final = await env.inspect(parent);
      expect(final.task.status).toBe("COMPLETED");
      expect(final.childPlans[0].startsUsed).toBe(4);
    } finally { releaseVerify?.(); await env.close(); tmp.cleanup(); }
  });

  it("recovers pending child feedback but rechecks revocation before applying the original decision", async () => {
    const tmp = createTempDbPath("axon-review-recover-source-");
    const recovery = createTempDbPath("axon-review-recover-copy-");
    let release: (() => void) | undefined;
    let restored: Awaited<ReturnType<typeof start>> | undefined;
    const proposal = (ctx: DecisionPolicyContext): DecisionProposal => ({
      action: "rework", expectedInputVersion: ctx.task.inputVersion, reason: "Review", reworkInstructions: "Revise",
    });
    const choices = { plan: makePlan(), verifyA: false, async review(ctx: DecisionPolicyContext) {
      expect(ctx.allowedActions).toContain("rework");
      await new Promise<void>((done) => { release = done; });
      return proposal(ctx);
    } };
    const env = await start(tmp.dbPath, choices);
    try {
      const parent = (await env.admit("review-recovery-goal")).body.taskId;
      const [a] = (await env.inspect(parent)).childPlans[0].children;
      await env.api("tasks/" + a.taskId + "/approve", { approvalKey: a.approvalKey });
      await env.sync();
      const work = (await env.sync()).find((msg) => msg.packet.taskId === a.taskId)!;
      await env.complete(work);
      const request = { eventId: "review-recover", source: "reviewer", kind: "axon.child_review",
        subscriptionKey: a.taskId, payload: (await env.inspect(a.taskId)).parent.reviewSnapshot };
      const pending = env.api("events", request);
      await waitUntil(() => !!release);
      expect(env.store.listPendingTriggers().some((trigger) => trigger.kind === "external_event")).toBe(true);
      const snapshot = new Database(tmp.dbPath, { readonly: true });
      try { await snapshot.backup(recovery.dbPath); } finally { snapshot.close(); }
      expect((await env.api("tasks/" + parent + "/revoke", { actions: ["rework"], reason: "Review authority withdrawn" })).status).toBe(200);
      release!();
      expect((await pending).body.routingStatus).toBe("ROUTED");
      const original = await env.inspect(a.taskId);
      expect(original.decisions).toContainEqual(expect.objectContaining({ status: "rejected", reason: "rework_revoked" }));
      expect(original.attempts).toHaveLength(1);
      restored = await start(recovery.dbPath, { ...choices, review: proposal });
      expect((await restored.api("events", request)).body.duplicate).toBe(true);
      expect((await restored.api("events", { ...request, eventId: "redelivered-review" })).body.reviewReason).toBe("stale_child_review");
      const recovered = await restored.inspect(a.taskId);
      expect(recovered.decisions).toContainEqual(expect.objectContaining({ status: "applied", proposedAction: "rework" }));
      expect(recovered.task.inputVersion).toBe(2);
      await restored.sync();
      const queued = (await restored.sync()).filter((msg) => msg.packet.taskId === a.taskId);
      expect(queued).toHaveLength(1);
      expect((await restored.inspect(a.taskId)).attempts).toHaveLength(2);
    } finally { release?.(); await restored?.close(); await env.close(); recovery.cleanup(); tmp.cleanup(); }
  });

  it("records budget rejection and leaves the original result awaiting verification", async () => {
    const tmp = createTempDbPath("axon-review-budget-");
    const env = await start(tmp.dbPath, { plan: [makePlan()[0]], verifyA: false, limits: { maxStarts: 1 },
      review(ctx) {
        expect(ctx.allowedActions).not.toContain("rework");
        return { action: "rework", expectedInputVersion: ctx.task.inputVersion, reason: "Over budget", reworkInstructions: "Revise" };
      } });
    try {
      const parent = (await env.admit("review-budget-goal")).body.taskId;
      const [a] = (await env.inspect(parent)).childPlans[0].children;
      await env.api("tasks/" + a.taskId + "/approve", { approvalKey: a.approvalKey });
      await env.sync();
      const [work] = await env.sync();
      await env.complete(work);
      const feedback = await env.api("events", { eventId: "review-budget", source: "reviewer", kind: "axon.child_review",
        subscriptionKey: a.taskId, payload: (await env.inspect(a.taskId)).parent.reviewSnapshot });
      expect(feedback.body.routingStatus).toBe("ROUTED");
      const result = await env.inspect(a.taskId);
      expect(result.decisions).toContainEqual(expect.objectContaining({ status: "rejected", reason: "start_budget_exhausted" }));
      expect(result.task).toMatchObject({ status: "VERIFYING", inputVersion: 1 });
      expect(result.attempts).toHaveLength(1);
      expect(await env.sync()).toHaveLength(0);
    } finally { await env.close(); tmp.cleanup(); }
  });

  it("queues one human decision notice for a child review even without a remaining start", async () => {
    const tmp = createTempDbPath("axon-child-review-notice-");
    const revoked = createTempDbPath("axon-child-review-revoked-notice-");
    const verified = createTempDbPath("axon-child-review-verified-notice-");
    const plan = [makePlan()[0], makePlan()[2]];
    const choices = { plan, verifyA: false, limits: { maxStarts: 1 }, review(ctx: DecisionPolicyContext): DecisionProposal {
      expect(ctx.allowedActions).not.toContain("rework");
      return ctx.allowedActions.includes("notify")
        ? { action: "notify", expectedInputVersion: ctx.task.inputVersion, reason: "Two paths", notification: {
            kind: "needs_input", summary: "Choose between A1 and A2",
          } }
        : { action: "noop", expectedInputVersion: ctx.task.inputVersion, reason: "Cannot notify" };
    } };
    let env = await start(tmp.dbPath, choices);
    let other: Awaited<ReturnType<typeof start>> | undefined;
    const notices = async (instance: typeof env, id: string) => ((await instance.inspect(id)).notifications as {
      idempotencyKey: string; status: string; kind: string; attemptId: string;
    }[]).filter((r) => r.idempotencyKey.startsWith("child_review_notice:"));
    const received: NotificationPayload[] = [];
    const notify = async (p: NotificationPayload) => {
      if (p.idempotencyKey.startsWith("child_review_notice:")) received.push(p);
    };
    try {
      const parent = (await env.admit("review-notice-goal")).body.taskId;
      const [a, c] = (await env.inspect(parent)).childPlans[0].children;
      await env.api("tasks/" + a.taskId + "/approve", { approvalKey: a.approvalKey });
      await env.sync();
      const [work] = await env.sync();
      await env.complete(work);
      const snapshot = (await env.inspect(a.taskId)).parent.reviewSnapshot;
      const input = { eventId: "needs-human-review", source: "reviewer", kind: "axon.child_review",
        subscriptionKey: a.taskId, payload: snapshot };
      expect((await env.api("events", { ...input, eventId: "wrong-source", source: "untrusted" })).body.routingStatus).toBe("IGNORED");
      expect((await env.api("events", { ...input, eventId: "stale-snapshot",
        payload: { ...snapshot, snapshotSha256: "0".repeat(64) } })).body.routingStatus).toBe("IGNORED");
      expect(await notices(env, a.taskId)).toHaveLength(0);
      expect((await env.api("events", input)).body.routingStatus).toBe("ROUTED");
      expect((await env.api("events", input)).body.duplicate).toBe(true);
      expect((await env.api("events", { ...input, eventId: "replay-with-new-id" })).body.routingStatus).toBe("ROUTED");
      expect(await notices(env, a.taskId)).toEqual([expect.objectContaining({
        status: "pending", kind: "needs_input", attemptId: work.packet.attemptId,
      })]);
      const db = new Database(tmp.dbPath, { readonly: true });
      try { await db.backup(revoked.dbPath); await db.backup(verified.dbPath); } finally { db.close(); }
      await env.close();
      env = await start(tmp.dbPath, { ...choices, notify });
      expect(await notices(env, a.taskId)).toEqual([expect.objectContaining({ status: "sent" })]);
      expect(received).toHaveLength(1);
      expect(received[0].taskId).toBe(a.taskId);
      expect((await env.inspect(parent)).childPlans[0].startsUsed).toBe(1);
      expect((await env.inspect(a.taskId)).task).toMatchObject({ inputVersion: 1, status: "VERIFYING", approvedKeysJson: JSON.stringify([a.approvalKey]) });
      expect((await env.inspect(a.taskId)).attempts).toHaveLength(1);
      expect((await env.inspect(c.taskId)).parent.blockers).toContain("dependency:a");

      other = await start(revoked.dbPath, choices);
      expect((await other.api("tasks/" + parent + "/revoke", { actions: ["notify"], reason: "Withdraw permission" })).status).toBe(200);
      expect((await other.api("events", { ...input, eventId: "notice-revoked" })).body.routingStatus).toBe("ROUTED");
      await other.close();
      other = await start(revoked.dbPath, { ...choices, notify });
      expect(await notices(other, a.taskId)).toEqual([expect.objectContaining({ status: "failed" })]);
      expect(received).toHaveLength(1);
      await other.close();
      other = await start(verified.dbPath, { ...choices, verifyA: true });
      await other.api("tasks/" + a.taskId + "/reverify", { attemptId: work.packet.attemptId, expectedInputVersion: 1 });
      await other.close();
      other = await start(verified.dbPath, { ...choices, notify });
      expect(await notices(other, a.taskId)).toEqual([expect.objectContaining({ status: "failed" })]);
      expect(received).toHaveLength(1);
    } finally { await other?.close(); await env.close(); verified.cleanup(); revoked.cleanup(); tmp.cleanup(); }
  });

  it("keeps a child stop across waiting reports and still rejects an inactive child (#181)", async () => {
    const tmp = createTempDbPath();
    const env = await start(tmp.dbPath, { plan: makePlan(), verifyA: true });
    try {
      const parent = (await env.admit("stop-child")).body.taskId;
      await env.sync();
      const [work] = await env.sync();
      const { taskId, attemptId } = work.packet;
      const send = (body: object) => env.api("workers/w/messages", { ...envelope(), taskId, attemptId, ...body });
      await send({ type: "attempt.accept", inReplyTo: work.messageId, accepted: true });
      env.router.requestCancel(taskId, "stop");
      const question = { type: "attempt.request_input", kind: "clarification", requestId: "q", prompt: "Continue?" };
      expect((await send({ type: "attempt.status", kind: "waiting" })).body.stage).toBe("processed");
      expect((await send(question)).body.stage).toBe("processed");
      expect(env.store.getAttempt(attemptId)?.status).toBe("CANCEL_REQUESTED");
      expect(env.store.getTask(taskId)).toMatchObject({ status: "RUNNING", pendingInputRequestJson: null });
      expect(env.store.listNotificationsByTask(taskId).some(n => n.idempotencyKey.startsWith("child_input:"))).toBe(false);
      env.router.requestCancel(parent, "stop parent");
      expect((await send(question)).body).toMatchObject({ stage: "rejected", detail: "inactive child attempt" });
    } finally { await env.close(); tmp.cleanup(); }
  });

  it("does not release an old graph after parent revision or cancellation, and retains late evidence", async () => {
    const tmp = createTempDbPath("axon-child-revision-");
    const env = await start(tmp.dbPath, { plan: makePlan(), verifyA: true });
    try {
      const { body: { taskId: parent } } = await env.admit("goal");
      const [oldA, oldB, oldC] = (await env.inspect(parent)).childPlans[0].children;
      await env.sync();
      const [inFlight] = await env.sync();
      expect(inFlight.packet.taskId).toBe(oldB.taskId);
      expect((await env.api("tasks/" + parent + "/input", { content: "Revised requirements", substantive: true })).status).toBe(200);
      const revised = await env.inspect(parent);
      expect(revised.childPlans.map((p: { inputVersion: number }) => p.inputVersion)).toEqual([1, 2]);
      const [newA, , newC] = revised.childPlans[1].children;
      expect(newA.taskId).not.toBe(oldA.taskId);
      expect((await env.api("tasks/" + oldA.taskId + "/approve", { approvalKey: oldA.approvalKey })).status).toBe(409);
      expect((await env.api("tasks/" + newA.taskId + "/approve", { approvalKey: oldA.approvalKey })).status).toBe(409);
      await env.complete(inFlight);
      const oldProof = await env.inspect(oldB.taskId);
      expect(JSON.parse(oldProof.attempts[0].verificationJson).status).toBe("stale");
      expect(oldProof.attempts[0].resultJson).not.toBeNull();
      expect((await env.api("tasks/" + parent + "/cancel", { reason: "Stop" })).status).toBe(200);
      expect((await env.api("tasks/" + newA.taskId + "/approve", { approvalKey: newA.approvalKey })).status).toBe(409);
      expect(await env.sync()).toEqual([]);
      for (const id of [oldC.taskId, newC.taskId]) expect((await env.inspect(id)).attempts).toHaveLength(0);
      expect((await env.inspect(parent)).task.status).toBe("CANCELLED");
    } finally { await env.close(); tmp.cleanup(); }
  });

  it("rejects cycles, missing dependencies, and scope expansion atomically; repeated plans cannot rewrite slots", async () => {
    const tmp = createTempDbPath("axon-child-invalid-");
    const choices = { plan: makePlan(), verifyA: true };
    const env = await start(tmp.dbPath, choices);
    try {
      for (const [key, plan] of [
        ["cycle", makePlan().map((c) => c.key === "a" ? { ...c, dependsOn: ["c"] } : c)],
        ["unknown", makePlan().map((c) => c.key === "c" ? { ...c, dependsOn: ["missing"] } : c)],
        ["scope", makePlan().map((c) => c.key === "b" ? { ...c, authScope: { ...scope, allowedActions: ["write"] } } : c)],
      ] as const) {
        choices.plan = plan;
        const { body: { taskId } } = await env.admit(key);
        const result = await env.inspect(taskId);
        expect(result.childPlans).toEqual([]);
        expect(result.decisions[0]).toMatchObject({ status: "rejected", reason: "invalid_child_plan" });
      }
      choices.plan = makePlan();
      const { body: { taskId: parent } } = await env.admit("valid");
      const initial = (await env.inspect(parent)).childPlans;
      await Promise.all(["note-one", "note-two"].map((content) =>
        env.api("tasks/" + parent + "/input", { content, substantive: false })));
      expect((await env.inspect(parent)).childPlans).toEqual(initial);
      choices.plan = makePlan().map((c) => c.key === "b" ? { ...c, goal: "Changed" } : c);
      await env.api("tasks/" + parent + "/input", { content: "conflict", substantive: false });
      const conflict = await env.inspect(parent);
      expect(conflict.childPlans).toEqual(initial);
      expect(conflict.decisions).toEqual(expect.arrayContaining([expect.objectContaining({ reason: "invalid_child_plan",
        error: "child plan already fixed for this input version" })]));
      expect(env.store.listTasks()).toHaveLength(7);
    } finally { await env.close(); tmp.cleanup(); }
  });
  it.each(["reply", "progress", "revise", "cancel", "current"])(
    "checks the child clarification and ancestor generation on retry after %s (#177)", async change => {
      const tmp = createTempDbPath();
      let available = false;
      const received: NotificationPayload[] = [];
      const env = await start(tmp.dbPath, { plan: makePlan(), verifyA: false, async notify(payload) {
        if (!available) throw new Error("offline");
        received.push(payload);
      } });
      try {
        const parent = (await env.admit("retry-child")).body.taskId;
        const [a] = (await env.inspect(parent)).childPlans[0].children;
        await env.sync();
        const [work] = await env.sync();
        const { taskId, attemptId } = work.packet;
        const requestId = "child:question";
        const key = `child_input:${attemptId}:${requestId}`;
        await env.api("workers/w/messages", {
          ...envelope(), type: "attempt.request_input", taskId, attemptId, requestId, kind: "clarification", prompt: "Which fixture?",
        });
        expect(env.store.getNotificationByIdempotencyKey(key)?.status).toBe("pending");
        if (change === "reply") await env.router.appendUserInput(taskId, { content: "first", substantive: false, replyToRequestId: requestId });
        if (change === "progress") await env.api("workers/w/messages", { ...envelope(), type: "attempt.status", taskId, attemptId, kind: "progress" });
        if (change === "revise") await env.router.appendUserInput(parent, { content: "revision", substantive: true });
        if (change === "cancel") env.router.requestCancel(parent, "stop");
        available = true;
        await env.router.flushPendingNotifications();
        await env.router.flushPendingNotifications();
        expect(received.filter(p => p.idempotencyKey === key)).toHaveLength(change === "current" ? 1 : 0);
        expect(env.store.getNotificationByIdempotencyKey(key)?.status).toBe(change === "current" ? "sent" : "suppressed");
        expect(received.filter(p => p.idempotencyKey === `child_approval:${a.taskId}`)).toHaveLength(1);
      } finally { await env.close(); tmp.cleanup(); }
    });

  it("offers durable parent observations for waits, approvals and re-verification without duplicating notices", async () => {
    const tmp = createTempDbPath("axon-child-observer-");
    const observations: DecisionPolicyContext[] = [];
    const choices = { plan: makePlan(), verifyA: false, observe(ctx: DecisionPolicyContext): DecisionProposal {
      observations.push(ctx);
      return { action: "notify", expectedInputVersion: ctx.task.inputVersion,
        reason: "combine progress", notification: { summary: "Child state changed" } };
    } };
    let env = await start(tmp.dbPath, choices);
    try {
      const parent = (await env.admit("observer-goal")).body.taskId;
      const [a, b] = (await env.inspect(parent)).childPlans[0].children;
      await env.sync();
      const [assignB] = await env.sync();
      const request = (id: string) => env.api("workers/w/messages", {
        ...envelope(), type: "attempt.request_input", taskId: b.taskId, attemptId: assignB.packet.attemptId,
        requestId: id, kind: "clarification", prompt: "Which fixture?",
      });
      await request("ask-b");
      const originalRequest = env.store.getTask(b.taskId)?.pendingInputRequestJson;
      await request("ask-b"); // distinct messageId, same logical request
      const conflict = await env.api("workers/w/messages", {
        ...envelope(), type: "attempt.request_input", taskId: b.taskId, attemptId: assignB.packet.attemptId,
        requestId: "ask-b", kind: "clarification", prompt: "A conflicting fixture?",
      });
      expect(conflict.body).toMatchObject({ stage: "rejected", detail: "conflicting request ID reuse within task attempt" });
      expect(env.store.getTask(b.taskId)?.pendingInputRequestJson).toBe(originalRequest);
      expect(env.store.listNotificationsByTask(b.taskId).filter(row => row.kind === "needs_input"))
        .toEqual([expect.objectContaining({ idempotencyKey: `child_input:${assignB.packet.attemptId}:ask-b` })]);
      for (let n = 0; n < 3; n++) await env.api("workers/w/messages", {
        ...envelope(), type: "attempt.status", taskId: b.taskId, attemptId: assignB.packet.attemptId, kind: "heartbeat",
      });
      expect(observations).toHaveLength(1);
      expect(observations[0].childPlan?.children.find((child) => child.key === "b")?.inputRequestId).toBe("ask-b");
      expect(observations[0].allowedActions).not.toContain("dispatch_children");
      expect((await env.api("tasks/" + b.taskId + "/input", {
        content: "foo", substantive: true, replyToRequestId: "ask-b",
      })).status).toBe(409);
      expect((await env.api("tasks/" + b.taskId + "/input", {
        content: "foo", substantive: false, replyToRequestId: "wrong",
      })).status).toBe(409);
      expect((await env.api("tasks/" + b.taskId + "/input", {
        content: "Use fixture foo", substantive: false, replyToRequestId: "ask-b",
      })).status).toBe(200);
      await request("ask-b");
      expect(observations).toHaveLength(2);
      expect(observations[1].childPlan?.children.find((child) => child.key === "b")?.inputRequestId).toBeNull();
      await env.api("tasks/" + a.taskId + "/approve", { approvalKey: a.approvalKey });
      const assignA = (await env.sync()).find((msg) => msg.packet.taskId === a.taskId)!;
      expect(observations).toHaveLength(3);
      await env.complete(assignA);
      expect(observations).toHaveLength(4);
      choices.verifyA = true;
      await env.complete(assignA);
      expect(observations).toHaveLength(4); // exact result replay is not a new verification
      await env.api("tasks/" + a.taskId + "/reverify", { attemptId: assignA.packet.attemptId, expectedInputVersion: 1 });
      await env.api("tasks/" + a.taskId + "/reverify", { attemptId: assignA.packet.attemptId, expectedInputVersion: 1 });
      expect(observations).toHaveLength(5);
      expect(observations[4].childPlan?.children.find((child) => child.key === "a")?.verification?.status).toBe("verified");
      await env.close();
      env = await start(tmp.dbPath, choices);
      expect(observations).toHaveLength(5);
      const out = await env.inspect(parent);
      expect(out.notifications.filter((n: { summary: string }) => n.summary === "Child state changed")).toHaveLength(5);
    } finally { await env.close(); tmp.cleanup(); }
  });

  it("audits an observer made stale by a reply and cancels an expired follow-up whose snapshot changed", async () => {
    const tmp = createTempDbPath("axon-child-observer-stale-");
    let now = new Date("2026-03-01T00:00:00Z");
    let release: (() => void) | undefined;
    let timerFired = false;
    const options = { plan: makePlan(), verifyA: false, now: () => now,
      async observe(ctx: DecisionPolicyContext): Promise<DecisionProposal> {
        const base = { expectedInputVersion: ctx.task.inputVersion, reason: "observe" };
        if (ctx.trigger.kind === "timer_expired") { timerFired = true; return { ...base, action: "noop" }; }
        const b = ctx.childPlan?.children.find((c) => c.key === "b");
        if (b?.inputRequestId === "slow") {
          await new Promise<void>((done) => { release = done; });
          return { ...base, action: "notify", notification: { summary: "Stale suggestion" } };
        }
        if (b?.inputRequestId === "timer") return { ...base, action: "schedule_timer",
          timer: { timerKey: "follow-up", delayMs: 100, reason: "waiting" } };
        return { ...base, action: "dispatch_children", children: makePlan() }; // not authorized from observer
      },
    };
    const env = await start(tmp.dbPath, options);
    try {
      const parent = (await env.admit("stale-observer-goal")).body.taskId;
      const [, b] = (await env.inspect(parent)).childPlans[0].children;
      await env.sync();
      const [assignB] = await env.sync();
      const request = (requestId: string) => env.api("workers/w/messages", {
        ...envelope(), type: "attempt.request_input", taskId: b.taskId, attemptId: assignB.packet.attemptId,
        requestId, kind: "clarification", prompt: "Which fixture?",
      });
      const slow = request("slow");
      await waitUntil(() => !!release);
      const reply = (id: string) => env.api("tasks/" + b.taskId + "/input", {
        content: "foo", substantive: false, replyToRequestId: id,
      });
      expect((await reply("slow")).status).toBe(200);
      release!();
      await slow;
      const out = await env.inspect(parent);
      expect(out.decisions).toEqual(expect.arrayContaining([
        expect.objectContaining({ status: "stale", reason: "stale_child_observation" }),
        expect.objectContaining({ status: "rejected", reason: "action_not_allowed:dispatch_children" }),
      ]));
      expect(out.notifications.some((n: { summary: string }) => n.summary === "Stale suggestion")).toBe(false);
      await request("timer");
      const t = env.store.getTimerByKey(`child_observer:${parent}:1:follow-up`);
      expect(t?.status).toBe("SCHEDULED");
      expect((await reply("timer")).status).toBe(200);
      now = new Date(now.getTime() + 200);
      await env.router.tickSupervisor();
      expect(env.store.getTimerByKey(t!.timerKey)?.status).toBe("CANCELLED");
      expect(timerFired).toBe(false);
    } finally { release?.(); await env.close(); tmp.cleanup(); }
  });
  it("recovers a committed pending observation from the same on-disk snapshot after restart", async () => {
    const tmp = createTempDbPath("axon-child-observer-recovery-");
    const recovery = createTempDbPath("axon-child-restart-");
    let release: (() => void) | undefined;
    let recovered: Awaited<ReturnType<typeof start>> | undefined;
    const env = await start(tmp.dbPath, { plan: makePlan(), verifyA: false, async observe(ctx) {
      await new Promise<void>((done) => { release = done; });
      return { action: "noop", expectedInputVersion: ctx.task.inputVersion, reason: "snapshot fixture" };
    } });
    try {
      const parent = (await env.admit("recover-event")).body.taskId;
      await env.sync();
      const [assignment] = await env.sync();
      const pending = env.api("workers/w/messages", {
        ...envelope(), type: "attempt.request_input", taskId: assignment.packet.taskId,
        attemptId: assignment.packet.attemptId, requestId: "pending-on-disk", kind: "clarification", prompt: "Which fixture?",
      });
      await waitUntil(() => !!release);
      expect(env.store.listPendingTriggers().some((t) => t.kind === "child_state_changed")).toBe(true);
      // Snapshot from another connection while the observer is still in flight.
      const snapshot = new Database(tmp.dbPath, { readonly: true });
      try { await snapshot.backup(recovery.dbPath); } finally { snapshot.close(); }
      release!();
      await pending;
      recovered = await start(recovery.dbPath, { plan: makePlan(), verifyA: false, observe(ctx) {
        expect(ctx.childPlan?.children.find((c) => c.key === "b")?.inputRequestId).toBe("pending-on-disk");
        return { action: "notify", expectedInputVersion: ctx.task.inputVersion, reason: "recovered",
          notification: { summary: "Recovered pending observation" } };
      } });
      const read = await recovered.inspect(parent);
      expect(read.notifications.filter((n: { summary: string }) => n.summary === "Recovered pending observation")).toHaveLength(1);
      expect(recovered.store.listPendingTriggers()).toHaveLength(0);
    } finally { release?.(); await recovered?.close(); await env.close(); recovery.cleanup(); tmp.cleanup(); }
  });
  it("holds one cross-Worker reservation per plan and counts explicit rework separately", async () => {
    const tmp = createTempDbPath("axon-child-budget-");
    const fixtures = { plan: makePlan().map(c => ({ ...c, approvalPrompt: undefined, dependsOn: [] })),
      verifyA: false, limits: { maxConcurrent: 1, maxStarts: 3 } };
    const env = await start(tmp.dbPath, fixtures);
    try {
      await env.sync("w");
      await env.sync("w2");
      const p = (await env.admit("limited")).body.taskId;
      const q = (await env.admit("independent")).body.taskId;
      const readPlan = async (id: string) => (await env.inspect(id)).childPlans[0];
      const p0 = await readPlan(p), q0 = await readPlan(q);
      expect(p0).toMatchObject({ startsUsed: 1, startsRemaining: 2, concurrencyUsed: 1 });
      expect(q0).toMatchObject({ startsUsed: 1, concurrencyUsed: 1 });
      expect(p0.children[1].blockers).toContain("plan_concurrency_limit");
      const take = async (parent: string) => {
        const first = await env.sync("w");
        const second = await env.sync("w2");
        const dispatched = [...first.map(msg => ({ msg, worker: "w" })), ...second.map(msg => ({ msg, worker: "w2" }))];
        return dispatched.find(x => x.msg.packet.context.parentTaskId === parent);
      };
      const a = (await take(p))!;
      expect(a.msg.packet.taskId).toBe(p0.children[0].taskId);
      await env.complete(a.msg, undefined, a.worker);
      const b = (await take(p))!;
      expect(b.msg.packet.taskId).toBe(p0.children[1].taskId);
      await env.api("tasks/" + a.msg.packet.taskId + "/retry", { reason: "Rework after review" });
      await env.complete(b.msg, undefined, b.worker);
      const again = (await take(p))!;
      expect(again.msg.packet.taskId).toBe(a.msg.packet.taskId);
      expect(again.msg.packet.attemptId).not.toBe(a.msg.packet.attemptId);
      fixtures.verifyA = true;
      await env.complete(again.msg, undefined, again.worker);
      const done = await readPlan(p);
      expect(done).toMatchObject({ startsUsed: 3, startsRemaining: 0, concurrencyUsed: 0 });
      expect(done.children[2].blockers).toContain("start_budget_exhausted");
      expect((await env.inspect(p)).task.status).not.toBe("COMPLETED");
      expect((await env.inspect(done.children[2].taskId)).attempts).toHaveLength(0);
    } finally { await env.close(); tmp.cleanup(); }
  });

  it("recovers a reserved-unsent assignment, then reconciles the same exposed attempt after a lost acknowledgement", async () => {
    const tmp = createTempDbPath("axon-child-recover-budget-");
    const fixtures = { plan: makePlan().filter(c => c.key !== "c").map(c => ({ ...c, approvalPrompt: undefined })),
      verifyA: true, limits: { maxConcurrent: 1, maxStarts: 2 } };
    let env = await start(tmp.dbPath, fixtures);
    try {
      const parent = (await env.admit("recovery-budget")).body.taskId;
      expect(await env.sync()).toHaveLength(0); // queued after first poll, never handed off
      const [reserved] = (await env.inspect(parent)).childPlans[0].reservations;
      expect(reserved.exposed).toBe(false);
      await env.close();
      env = await start(tmp.dbPath, fixtures);
      const [seen] = await env.sync();
      expect(seen.packet.attemptId).toBe(reserved.attemptId);
      expect((await env.inspect(parent)).childPlans[0].startsUsed).toBe(1);
      await env.close(); // sent, but no accept/ack
      env = await start(tmp.dbPath, fixtures);
      const sync = (await env.api("workers/w/sync", {
        capabilities: { ...capabilities, supportsQuery: true },
      })).body as WorkerSyncResponse;
      expect(sync.pendingMessages.filter(m => m.type === "attempt.assign")).toHaveLength(0);
      const query = sync.pendingMessages.find(m => m.type === "attempt.query")!;
      expect(query.attemptId).toBe(reserved.attemptId);
      const recovered = (await env.inspect(parent)).childPlans[0];
      expect(recovered).toMatchObject({ startsUsed: 1, concurrencyUsed: 1 });
      expect(recovered.reservations[0]).toMatchObject({ attemptId: reserved.attemptId, exposed: true, status: "NEEDS_RECONCILE" });
      await env.api("workers/w/messages", {
        ...envelope(), type: "attempt.query_response", queryId: "not-issued", inReplyTo: "not-issued",
        attemptId: query.attemptId, found: false, querySupported: true,
      });
      expect((await env.inspect(parent)).childPlans[0]).toMatchObject({ startsUsed: 1, concurrencyUsed: 1 });
      await env.api("workers/w/messages", {
        ...envelope(), type: "attempt.query_response", queryId: query.queryId, inReplyTo: query.messageId,
        attemptId: query.attemptId, found: true, querySupported: true, executionHandle: "same-job", state: "running", inputVersion: 1,
      });
      expect((await env.inspect(parent)).childPlans[0].reservations[0]).toMatchObject({ attemptId: reserved.attemptId, status: "RUNNING" });
      await env.complete(seen);
      const [b] = await env.sync();
      expect(b.packet.attemptId).not.toBe(reserved.attemptId);
      expect((await env.inspect(parent)).childPlans[0].startsUsed).toBe(2);
    } finally { await env.close(); tmp.cleanup(); }
  });

  it("uses the exclusive start cutoff after first dispatch and during restart reconciliation", async () => {
    const tmp = createTempDbPath("axon-child-cutoff-exposed-");
    let now = new Date("2026-03-01T00:00:00.000Z");
    const startBefore = "2026-03-01T00:01:00.000Z";
    const choices = { plan: makePlan().slice(0, 2).map(c => ({ ...c, approvalPrompt: undefined })),
      verifyA: true, now: () => now, limits: { maxConcurrent: 1, maxStarts: 3, startBefore } };
    let env = await start(tmp.dbPath, choices);
    try {
      const parent = (await env.admit("cutoff-goal")).body.taskId;
      const plan = (await env.inspect(parent)).childPlans[0];
      expect(plan.limits.startBefore).toBe(startBefore);
      const [a, b] = plan.children;
      await env.sync();
      const [sent] = await env.sync();
      expect(sent.packet.taskId).toBe(a.taskId);
      await env.close(); // exposed before cutoff, but no accept acknowledgement reached Router
      now = new Date(startBefore);
      env = await start(tmp.dbPath, choices);
      const recovered = (await env.api("workers/w/sync", { capabilities: { ...capabilities, supportsQuery: true } })).body as WorkerSyncResponse;
      expect(recovered.pendingMessages.filter(m => m.type === "attempt.assign")).toHaveLength(0);
      const query = recovered.pendingMessages.find(m => m.type === "attempt.query")!;
      expect(query.attemptId).toBe(sent.packet.attemptId);
      const before = (await env.inspect(parent)).childPlans[0];
      expect(before).toMatchObject({ startWindowClosed: true, startsUsed: 1, concurrencyUsed: 1 });
      expect(before.children.find((c: { key: string }) => c.key === "b").blockers).toContain("start_window_closed");
      await env.api("workers/w/messages", {
        ...envelope(), type: "attempt.query_response", queryId: query.queryId, inReplyTo: query.messageId,
        attemptId: query.attemptId, found: true, querySupported: true, executionHandle: "same-job", state: "running", inputVersion: 1,
      });
      await env.complete(sent);
      expect((await env.admit("cutoff-goal")).body.duplicate).toBe(true);
      expect(await env.sync()).toHaveLength(0);
      expect((await env.inspect(b.taskId)).attempts).toHaveLength(0);
      const finished = await env.inspect(parent);
      expect(finished.task.status).toBe("VERIFYING");
      expect(finished.childPlans[0]).toMatchObject({ startsUsed: 1, concurrencyUsed: 0 });
    } finally { await env.close(); tmp.cleanup(); }
  });

  it("retires a proven unexposed reservation without spending a start when boot passes the cutoff", async () => {
    const tmp = createTempDbPath("axon-child-cutoff-unsent-");
    let now = new Date("2026-03-01T00:00:00.000Z");
    const startBefore = "2026-03-01T00:01:00.000Z";
    const choices = { plan: [makePlan()[1]], verifyA: true, now: () => now, limits: { startBefore } };
    let env = await start(tmp.dbPath, choices);
    try {
      const parent = (await env.admit("cutoff-unsent")).body.taskId;
      expect(await env.sync()).toHaveLength(0); // reserve after the first poll, before any handoff
      const p = (await env.inspect(parent)).childPlans[0];
      const [reserved] = p.reservations;
      expect(reserved.exposed).toBe(false); // deadline-only plans must track first exposure
      await env.close();
      now = new Date(startBefore);
      env = await start(tmp.dbPath, choices);
      const sync = (await env.api("workers/w/sync", { capabilities: { ...capabilities, supportsQuery: true } })).body as WorkerSyncResponse;
      expect(sync.pendingMessages.filter(m => m.type === "attempt.assign" || m.type === "attempt.query")).toHaveLength(0);
      const result = await env.inspect(p.children[0].taskId);
      expect(result.attempts).toEqual([expect.objectContaining({
        attemptId: reserved.attemptId, status: "CANCELLED", error: "start_window_closed_before_dispatch",
      })]);
      expect(result.parent.blockers).toContain("start_window_closed");
      expect((await env.inspect(parent)).childPlans[0]).toMatchObject({ startWindowClosed: true, startsUsed: 0, concurrencyUsed: 0 });
    } finally { await env.close(); tmp.cleanup(); }
  });

  it("rechecks a deadline if HTTP catch-up spans the cutoff before the first handoff", async () => {
    const tmp = createTempDbPath("axon-child-cutoff-live-sync-");
    let now = new Date("2026-03-01T00:00:00.000Z");
    const startBefore = "2026-03-01T00:01:00.000Z";
    const env = await start(tmp.dbPath, { plan: [makePlan()[1]], verifyA: true, now: () => now, limits: { startBefore } });
    try {
      const parent = (await env.admit("cutoff-live-sync")).body.taskId;
      expect(await env.sync()).toHaveLength(0);
      const plan = (await env.inspect(parent)).childPlans[0];
      expect(plan.reservations[0].exposed).toBe(false);
      const flush = env.router.flushPendingNotifications.bind(env.router);
      vi.spyOn(env.router, "flushPendingNotifications").mockImplementationOnce(async () => {
        await flush();
        now = new Date(startBefore);
      });
      expect(await env.sync()).toHaveLength(0);
      const child = await env.inspect(plan.children[0].taskId);
      expect(child.attempts[0]).toMatchObject({ status: "CANCELLED", error: "start_window_closed_before_dispatch" });
      expect((await env.inspect(parent)).childPlans[0]).toMatchObject({ startsUsed: 0, concurrencyUsed: 0 });
    } finally { await env.close(); tmp.cleanup(); }
  });

  it("does not start reviewed rework queued before a tightened cutoff", async () => {
    const tmp = createTempDbPath("axon-child-cutoff-rework-");
    let now = new Date("2026-03-01T00:00:00.000Z");
    const cutoff = "2026-03-01T00:01:00.000Z";
    const choices = { plan: makePlan().slice(0, 2).map(c => ({ ...c, approvalPrompt: undefined })),
      verifyA: false, limits: { maxConcurrent: 1, maxStarts: 3, startBefore: "2026-03-01T00:02:00Z" },
      requested: { startBefore: "2026-03-01T08:01:00+08:00" }, now: () => now,
      review(ctx: DecisionPolicyContext): DecisionProposal {
        return { action: "rework", expectedInputVersion: ctx.task.inputVersion, reason: "Re-review", reworkInstructions: "Fix result" };
      } };
    const env = await start(tmp.dbPath, choices);
    try {
      const parent = (await env.admit("cutoff-rework")).body.taskId;
      const plan = (await env.inspect(parent)).childPlans[0];
      expect(plan.limits.startBefore).toBe(cutoff);
      const [a, b] = plan.children;
      await env.sync();
      const [initial] = await env.sync();
      await env.complete(initial);
      const [busy] = await env.sync();
      expect(busy.packet.taskId).toBe(b.taskId);
      const feedback = { eventId: "cutoff-review", subscriptionKey: a.taskId, source: "reviewer", kind: "axon.child_review",
        payload: (await env.inspect(a.taskId)).parent.reviewSnapshot };
      expect((await env.api("events", feedback)).body.routingStatus).toBe("ROUTED");
      expect((await env.inspect(a.taskId)).parent.blockers).toContain("plan_concurrency_limit");
      now = new Date(cutoff);
      await env.complete(busy);
      expect((await env.api("events", feedback)).body.duplicate).toBe(true);
      expect(await env.sync()).toHaveLength(0);
      const review = await env.inspect(a.taskId);
      expect(review.parent.blockers).toContain("start_window_closed");
      expect(review.task).toMatchObject({ inputVersion: 2, status: "OPEN" });
      expect(review.attempts).toHaveLength(1);
      expect((await env.inspect(parent)).childPlans[0]).toMatchObject({ startsUsed: 2, concurrencyUsed: 0, startWindowClosed: true });
    } finally { await env.close(); tmp.cleanup(); }
  });

  it("rejects a later policy start cutoff and does not create its proposed plan", async () => {
    const tmp = createTempDbPath("axon-child-cutoff-extension-");
    const env = await start(tmp.dbPath, { plan: makePlan(), verifyA: false,
      limits: { startBefore: "2026-03-01T00:01:00Z" }, requested: { startBefore: "2026-03-01T00:02:00Z" } });
    try {
      const parent = (await env.admit("cutoff-extension")).body.taskId;
      const out = await env.inspect(parent);
      expect(out.childPlans).toHaveLength(0);
      expect(out.decisions).toContainEqual(expect.objectContaining({ status: "rejected", error: expect.stringContaining("startBefore") }));
    } finally { await env.close(); tmp.cleanup(); }
  });

  it("prefers newly unblocked critical-path children after reconnect and restart, without starving unlisted work", async () => {
    const tmp = createTempDbPath("axon-child-priority-restart-");
    const plan: ChildTaskSpec[] = [...makePlan().map(c => ({ ...c, approvalPrompt: undefined })),
      { ...makePlan()[1], key: "d", title: "D", dependsOn: ["c"] }];
    const choices = { plan, verifyA: true, limits: { maxConcurrent: 1, maxStarts: 4 },
      rank(ctx: ChildDispatchOrderContext): ChildDispatchPreference {
        const ready = new Set(ctx.readyKeys);
        const critical = ["c", "d"].find(k => ready.has(k));
        return { order: critical ? [critical] : [], reason: critical ? "Unblock the next dependent" : "Default" };
      } };
    let env = await start(tmp.dbPath, choices);
    try {
      const parent = (await env.admit("ranked-goal")).body.taskId;
      const [a, b, c, d] = (await env.inspect(parent)).childPlans[0].children;
      await env.sync();
      const [first] = await env.sync();
      expect(first.packet.taskId).toBe(a.taskId);
      env.store.setWorkerOnline("w", false, new Date().toISOString());
      await env.complete(first);
      expect((await env.inspect(b.taskId)).attempts).toHaveLength(0);
      expect((await env.inspect(c.taskId)).attempts).toHaveLength(0);
      await env.close();
      env = await start(tmp.dbPath, choices);
      await env.sync();
      const [critical] = await env.sync();
      expect(critical.packet.taskId).toBe(c.taskId);
      expect((await env.inspect(c.taskId)).parent.lastDispatchChoice).toMatchObject({
        attemptId: critical.packet.attemptId, selectedKey: "c", mode: "plugin",
        readyKeys: ["b", "c"], preferredKeys: ["c"], reason: "Unblock the next dependent",
      });
      await env.complete(critical);
      const [dependent] = await env.sync();
      expect(dependent.packet.taskId).toBe(d.taskId);
      await env.complete(dependent);
      const [remaining] = await env.sync();
      expect(remaining.packet.taskId).toBe(b.taskId);
      await env.complete(remaining);
      expect((await env.admit("ranked-goal")).body.duplicate).toBe(true);
      for (const child of [a, b, c, d]) expect((await env.inspect(child.taskId)).attempts).toHaveLength(1);
    } finally { await env.close(); tmp.cleanup(); }
  });

  it.each(["unknown", "duplicate", "throws"])("falls back to the original ready order if the hook %s", async (failure) => {
    const tmp = createTempDbPath("axon-child-rank-invalid-");
    const plan = makePlan().slice(0, 2).map(c => ({ ...c, approvalPrompt: undefined }));
    const env = await start(tmp.dbPath, { plan, verifyA: true, limits: { maxConcurrent: 1 }, rank() {
      if (failure === "throws") throw new Error("Fixture failure");
      return { order: failure === "duplicate" ? ["b", "b"] : ["b", "foreign-plan-child"], reason: "Ignored" };
    } });
    try {
      const parent = (await env.admit("bad-order")).body.taskId;
      const [a, b] = (await env.inspect(parent)).childPlans[0].children;
      await env.sync();
      const [first] = await env.sync();
      expect(first.packet.taskId).toBe(a.taskId);
      expect((await env.inspect(a.taskId)).parent.lastDispatchChoice).toMatchObject({
        selectedKey: "a", mode: "fallback", preferredKeys: [],
      });
      expect((await env.inspect(b.taskId)).attempts).toHaveLength(0);
    } finally { await env.close(); tmp.cleanup(); }
  });

  it("keeps a blocked child out of the preference and fills slots when the preferred child cannot match", async () => {
    const tmp = createTempDbPath("axon-child-rank-compatible-");
    const plan = [...makePlan(), { ...makePlan()[1], key: "d" }];
    const snapshots: string[][] = [];
    const env = await start(tmp.dbPath, { plan, verifyA: true, limits: { maxConcurrent: 2 }, rank(ctx) {
      snapshots.push([...ctx.readyKeys]);
      return { order: ctx.readyKeys.includes("b") ? ["b"] : [], reason: "Prefer B when a Worker can take it" };
    } });
    try {
      const parent = (await env.admit("rank-with-unmatched")).body.taskId;
      const [a, b, c, d] = (await env.inspect(parent)).childPlans[0].children;
      // Give this single candidate fixture requirements not offered by any Worker.
      env.store.updateTask(b.taskId, { requiredResourcesJson: JSON.stringify(["repo:unavailable"]) });
      await env.sync();
      const [eligible] = await env.sync();
      expect(eligible.packet.taskId).toBe(d.taskId);
      expect(snapshots.slice(0, 2)).toEqual([["b", "d"], ["d"]]);
      expect(snapshots.flat()).not.toContain("a");
      expect(snapshots.flat()).not.toContain("c");
      for (const child of [a, b, c]) expect((await env.inspect(child.taskId)).attempts).toHaveLength(0);
      expect((await env.inspect(parent)).childPlans[0].concurrencyUsed).toBe(1);
    } finally { await env.close(); tmp.cleanup(); }
  });

  it("does not move a newer ranked plan ahead of an older plan or an intervening ordinary task", async () => {
    const tmp = createTempDbPath("axon-child-rank-queue-");
    let now = new Date("2026-03-01T00:00:00.000Z");
    const env = await start(tmp.dbPath, {
      plan: makePlan().slice(0, 2).map(c => ({ ...c, approvalPrompt: undefined })), verifyA: true,
      limits: { maxConcurrent: 1 }, now: () => now, rank(ctx) {
        return { order: ctx.readyKeys.includes("b") ? ["b"] : [], reason: "B is preferred" };
      },
    });
    try {
      const older = (await env.admit("older")).body.taskId;
      now = new Date(now.getTime() + 1);
      const ordinary = (await env.api("events", { eventId: "ordinary", kind: "ordinary", source: "test" })).body.taskId;
      now = new Date(now.getTime() + 1);
      const newer = (await env.admit("newer")).body.taskId;
      const sync = async () => ((await env.api("workers/w/sync", { capabilities: { ...capabilities, maxConcurrency: 2 } }))
        .body as WorkerSyncResponse).pendingMessages.filter((m): m is AttemptAssignMessage => m.type === "attempt.assign");
      await sync();
      const assignments = await sync();
      const [, olderPreferred] = (await env.inspect(older)).childPlans[0].children;
      expect(new Set(assignments.map(m => m.packet.taskId))).toEqual(new Set([olderPreferred.taskId, ordinary]));
      expect((await env.inspect(newer)).childPlans[0].startsUsed).toBe(0);
    } finally { await env.close(); tmp.cleanup(); }
  });

  it("does not let repeatedly preferred rework starve an unlisted sibling across restart", async () => {
    const tmp = createTempDbPath("axon-child-rank-fairness-");
    const plan = makePlan().slice(0, 2).map(c => ({ ...c, approvalPrompt: undefined }));
    const choices = { plan, verifyA: false, limits: { maxConcurrent: 1, maxStarts: 5 },
      rank(ctx: ChildDispatchOrderContext): ChildDispatchPreference {
        return { order: ctx.readyKeys.includes("a") ? ["a"] : [], reason: "Keep iterating on A" };
      },
      review(ctx: DecisionPolicyContext): DecisionProposal {
        return { action: "rework", expectedInputVersion: ctx.task.inputVersion, reason: "Review A", reworkInstructions: "Revise" };
      } };
    let env = await start(tmp.dbPath, choices);
    try {
      const parent = (await env.admit("fairness-goal")).body.taskId;
      const [a, b] = (await env.inspect(parent)).childPlans[0].children;
      for (let pass = 0; pass < 2; pass++) {
        await env.sync();
        const [work] = await env.sync();
        expect(work.packet.taskId).toBe(a.taskId);
        env.store.setWorkerOnline("w", false, new Date().toISOString());
        await env.complete(work);
        expect((await env.api("events", { eventId: "rank-review-" + pass, kind: "axon.child_review", source: "reviewer",
          subscriptionKey: a.taskId, payload: (await env.inspect(a.taskId)).parent.reviewSnapshot })).body.routingStatus).toBe("ROUTED");
      }
      await env.close();
      env = await start(tmp.dbPath, choices);
      await env.sync();
      const [fair] = await env.sync();
      expect(fair.packet.taskId).toBe(b.taskId);
      expect((await env.inspect(b.taskId)).parent.lastDispatchChoice).toMatchObject({
        selectedKey: "b", preferredKeys: ["a"], mode: "fairness",
      });
      expect((await env.inspect(a.taskId)).attempts).toHaveLength(2);
    } finally { await env.close(); tmp.cleanup(); }
  });

  it("binds fresh advice to the live ordinary or child assignment, including child rework", async () => {
    const tmp = createTempDbPath("axon-attempt-advice-");
    let tip = "First tip";
    const seen: WorkPluginAttemptAdviceContext[] = [];
    const choices = { verifyA: false, plan: [makePlan()[0]], limits: { maxStarts: 2 },
      advice(ctx: WorkPluginAttemptAdviceContext) { seen.push(ctx); return [tip]; },
      review(ctx: DecisionPolicyContext): DecisionProposal {
        return { action: "rework", expectedInputVersion: ctx.task.inputVersion, reason: "Re-review", reworkInstructions: "Revise" };
      } };
    let env = await start(tmp.dbPath, choices);
    const advicePath = (worker: string, task: string, attempt: string, version: number) =>
      "workers/" + worker + "/tasks/" + task + "/attempts/" + attempt + "/advice?inputVersion=" + version;
    try {
      const ordinary = (await env.api("events", { eventId: "advice-ordinary", kind: "ordinary", source: "test" })).body.taskId;
      const parent = (await env.admit("advice-child")).body.taskId;
      const [a] = (await env.inspect(parent)).childPlans[0].children;
      await env.api("tasks/" + a.taskId + "/approve", { approvalKey: a.approvalKey });
      await env.sync();
      const queued = (await env.inspect(ordinary)).attempts[0];
      expect((await env.api(advicePath("w", ordinary, queued.attemptId, 1))).status).not.toBe(200);
      expect(seen).toHaveLength(0);
      const assigned = await env.sync();
      const regular = assigned.find(m => m.packet.taskId === ordinary)!;
      const child = assigned.find(m => m.packet.taskId === a.taskId)!;
      tip = "Updated after dispatch";
      expect((await env.api(advicePath("w", ordinary, regular.packet.attemptId, 1))).body).toMatchObject({
        status: "available", workerId: "w", taskId: ordinary, attemptId: regular.packet.attemptId,
        inputVersion: 1, dispatchedInputVersion: 1, notes: [tip],
      });
      expect((await env.api(advicePath("w2", ordinary, regular.packet.attemptId, 1))).status).toBe(404);
      expect((await env.api(advicePath("w", a.taskId, regular.packet.attemptId, 1))).status).toBe(404);
      expect((await env.api(advicePath("w", ordinary, regular.packet.attemptId, 2))).status).toBe(409);
      expect((await env.api(advicePath("w", a.taskId, child.packet.attemptId, 1) + "&project=other")).status).toBe(400);
      tip = "Child-only hint";
      expect((await env.api(advicePath("w", a.taskId, child.packet.attemptId, 1))).body.notes).toEqual([tip]);
      expect(seen[0].parent).toBeUndefined();
      expect(seen[1]).toMatchObject({ parent: { taskId: parent, inputVersion: 1, childKey: "a" }, attemptId: child.packet.attemptId });
      expect(seen[1].context).not.toHaveProperty("privateParentContext");
      expect((await env.inspect(a.taskId)).attempts).toHaveLength(1);
      await env.complete(child);
      expect((await env.api(advicePath("w", a.taskId, child.packet.attemptId, 1))).status).toBe(409);
      const review = { eventId: "advice-rework", source: "reviewer", kind: "axon.child_review",
        subscriptionKey: a.taskId, payload: (await env.inspect(a.taskId)).parent.reviewSnapshot };
      expect((await env.api("events", review)).body.routingStatus).toBe("ROUTED");
      const revised = (await env.sync()).find(m => m.packet.taskId === a.taskId)!;
      tip = "Latest for rework";
      const newer = advicePath("w", a.taskId, revised.packet.attemptId, 2);
      expect((await env.api(newer)).body.notes).toEqual([tip]);
      expect((await env.api(newer)).body.notes).toEqual([tip]);
      expect((await env.api(advicePath("w", a.taskId, child.packet.attemptId, 1))).status).toBe(409);
      expect((await env.inspect(parent)).childPlans[0].startsUsed).toBe(2);
      await env.close();
      env = await start(tmp.dbPath, choices);
      expect((await env.api(newer)).status).toBe(409);
      const recovery = (await env.api("workers/w/sync", {
        capabilities: { ...capabilities, supportsQuery: true },
      })).body as WorkerSyncResponse;
      const q = recovery.pendingMessages.find(m => m.type === "attempt.query" && m.attemptId === revised.packet.attemptId);
      if (!q || q.type !== "attempt.query") throw new Error("Missing recovery query for the revised Attempt");
      await env.api("workers/w/messages", {
        ...envelope(), type: "attempt.query_response", queryId: q.queryId, inReplyTo: q.messageId,
        attemptId: q.attemptId, found: true, querySupported: true, executionHandle: "recovered-job", state: "running", inputVersion: 2,
      });
      tip = "Latest after restart";
      expect((await env.api(newer)).body.notes).toEqual([tip]);
      expect((await env.inspect(a.taskId)).attempts).toHaveLength(2);
      expect((await env.inspect(parent)).childPlans[0].startsUsed).toBe(2);
    } finally { await env.close(); tmp.cleanup(); }
  });

  it("suppresses plugin failures, oversized advice and a late reply after cancellation", async () => {
    const tmp = createTempDbPath("axon-advice-errors-");
    let mode = "failure";
    let release: (() => void) | undefined;
    let aborted = false;
    const env = await start(tmp.dbPath, { plan: [], verifyA: false, noPlan: true, async advice(ctx, signal) {
      // Context is an isolated data snapshot, not a writable Router command.
      const scratch = ctx.context as Record<string, unknown>;
      scratch.testMutation = "not persisted";
      if (mode === "failure") throw new Error("private-plugin-implementation");
      if (mode === "size") return Array.from({ length: 10 }, () => "中".repeat(2_048));
      if (mode === "timeout") {
        await new Promise<void>((done) => { signal.addEventListener("abort", () => { aborted = true; done(); }, { once: true }); });
        return ["late-timeout"];
      }
      await new Promise<void>((done) => { release = done; });
      return ["late-private-advice"];
    } });
    try {
      const id = (await env.admit("advice-errors")).body.taskId;
      await env.sync();
      const [assign] = await env.sync();
      const path = "workers/w/tasks/" + id + "/attempts/" + assign.packet.attemptId + "/advice?inputVersion=1";
      expect((await fetch(env.url + "/api/v1/" + path)).status).toBe(401);
      const error = await env.api(path);
      expect(error.body).toMatchObject({ status: "unavailable", notes: [] });
      expect(JSON.stringify(error.body)).not.toContain("private-plugin-implementation");
      mode = "size";
      expect((await env.api(path)).body).toMatchObject({ status: "unavailable", notes: [] });
      mode = "timeout";
      expect((await env.api(path)).body.status).toBe("unavailable");
      expect(aborted).toBe(true);
      expect(JSON.parse((await env.inspect(id)).task.contextJson)).not.toHaveProperty("testMutation");
      mode = "cancel";
      const pending = env.api(path);
      await waitUntil(() => !!release);
      expect((await env.api("tasks/" + id + "/cancel", { reason: "Stop" })).status).toBe(200);
      release!();
      const stale = await pending;
      expect(stale.status).toBe(409);
      expect(JSON.stringify(stale.body)).not.toContain("late-private-advice");
      expect((await env.api(path)).status).toBe(409);
      expect((await env.inspect(id)).attempts).toHaveLength(1);
    } finally { release?.(); await env.close(); tmp.cleanup(); }
  });

  it("lets an SDK adapter read bound advice on demand before starting, and keeps missing hooks compatible", async () => {
    const tmp = createTempDbPath("axon-advice-sdk-");
    const env = await start(tmp.dbPath, { plan: [], verifyA: false, noPlan: true });
    const received: (WorkerAttemptAdviceResponse | null | undefined)[] = [];
    const worker = new WorkerClient({ routerUrl: env.url, authToken: "test-token", workerId: "w",
      autoReconnect: false, adapter: { capabilities: { ...capabilities, runtime: "test", inputAckGranularity: "received" },
        async startAttempt(_packet, callbacks) {
          received.push(await callbacks.readAttemptAdvice?.());
          return { accepted: true, executionHandle: "adapter-started-after-read" };
        } } });
    try {
      const id = (await env.admit("advice-sdk")).body.taskId;
      await worker.connect();
      await waitUntil(() => received.length === 1);
      const attempt = (await env.inspect(id)).attempts[0];
      expect(received).toEqual([expect.objectContaining({
        status: "not_configured", notes: [], workerId: "w", taskId: id, attemptId: attempt.attemptId,
      })]);
      expect((await env.inspect(id)).attempts).toHaveLength(1);
    } finally { await worker.stop(); await env.close(); tmp.cleanup(); }
  });

  it.each([false, true])("preserves confirmed child failure with no stored result and never releases the dependent (verifier in flight=%s)", async (racing) => {
    const db = createTempDbPath("axon-child-failed-result-");
    const plan = [makePlan()[0], makePlan()[2]].map(c => ({ ...c, approvalPrompt: undefined }));
    let release: (() => void) | undefined;
    let calls = 0;
    const choices = { plan, verifyA: true, limits: { maxConcurrent: 1, maxStarts: 2 },
      async verifyHook() {
        calls++;
        if (racing) await new Promise<void>((done) => { release = done; });
      } };
    let env = await start(db.dbPath, choices);
    try {
      const parent = (await env.admit("failed-result-child")).body.taskId;
      const [a, c] = (await env.inspect(parent)).childPlans[0].children;
      await env.sync();
      const [first] = await env.sync();
      const { taskId, attemptId, inputVersion } = first.packet;
      await env.api("workers/w/messages", { ...envelope(), type: "attempt.accept", taskId, attemptId,
        inReplyTo: first.messageId, accepted: true });
      const result = { ...envelope(), type: "attempt.result", taskId, attemptId, inputVersion,
        conclusion: "Callback after failure", evidence: [], artifacts: [], unresolved: [] };
      const send = (m: object) => env.api("workers/w/messages", m);
      const pending = racing ? send(result) : undefined;
      if (racing) await waitUntil(() => !!release);
      await send({ ...envelope(), type: "attempt.status", taskId, attemptId, kind: "failed", error: "Original Worker failure" });
      const failed = await env.inspect(a.taskId);
      expect(failed.task).toMatchObject({ status: "FAILED", activeAttemptId: null });
      expect(failed.attempts[0]).toMatchObject({ status: "FAILED", error: "Original Worker failure", resultJson: null });
      expect((await env.api("tasks/" + a.taskId + "/reverify", { attemptId, expectedInputVersion: inputVersion })).status).toBe(409);
      if (racing) release!();
      const response = await (pending ?? send(result));
      expect(response.body).toMatchObject({ stage: "rejected", detail: "attempt already confirmed failed" });
      expect(calls).toBe(racing ? 1 : 0);
      expect((await send(result)).body.stage).toBe("rejected");
      expect(await env.sync()).toHaveLength(0);
      expect((await env.inspect(a.taskId)).attempts[0]).toEqual(failed.attempts[0]);
      expect((await env.inspect(a.taskId)).messages).toContainEqual(expect.objectContaining({
        deliveryState: "rejected", payloadJson: expect.stringContaining("Callback after failure"),
      }));
      expect((await env.inspect(c.taskId)).attempts).toHaveLength(0);
      await env.close();
      env = await start(db.dbPath, choices);
      expect((await send({ ...result, ...envelope() })).body.stage).toBe("rejected");
      expect((await env.inspect(c.taskId)).parent.blockers).toContain("dependency:a");
      expect((await env.inspect(parent)).task.status).toBe("VERIFYING");
      expect((await env.inspect(parent)).childPlans[0].startsUsed).toBe(1);
      expect(calls).toBe(racing ? 1 : 0);
    } finally { release?.(); await env.close(); db.cleanup(); }
  });

  it("does not let delayed evidence or lifecycle messages replace an ordinary failed Attempt or its retry", async () => {
    const db = createTempDbPath("axon-ordinary-failed-result-");
    const env = await start(db.dbPath, { plan: [], verifyA: true, noPlan: true });
    try {
      const taskId = (await env.admit("failed-result-ordinary")).body.taskId;
      await env.sync();
      const [first] = await env.sync();
      const { attemptId, inputVersion } = first.packet;
      const send = (m: object) => env.api("workers/w/messages", m);
      await send({ ...envelope(), type: "attempt.accept", taskId, attemptId, inReplyTo: first.messageId, accepted: true });
      env.router.onWorkerDisconnect("w");
      const sync = (await env.api("workers/w/sync", { capabilities: { ...capabilities, supportsQuery: true } })).body as WorkerSyncResponse;
      const query = sync.pendingMessages.find(m => m.type === "attempt.query");
      if (!query || query.type !== "attempt.query") throw new Error("Missing reconciliation query");
      await send({ ...envelope(), type: "attempt.status", taskId, attemptId, kind: "failed", error: "Original ordinary failure" });
      const result = { inputVersion, conclusion: "Late ordinary result", evidence: [], artifacts: [], unresolved: [] };
      const reply = { type: "attempt.query_response", attemptId, queryId: query.queryId, inReplyTo: query.messageId,
        found: true, querySupported: true, state: "completed", result };
      expect((await send({ ...envelope(), ...reply })).body.stage).toBe("rejected");
      expect(env.store.getMessage(query.messageId)?.deliveryState).toBe("rejected");
      expect((await send({ ...envelope(), type: "attempt.status", taskId, attemptId, kind: "started" })).body.stage).toBe("rejected");
      expect((await env.api("tasks/" + taskId + "/reconcile", { attemptId, outcome: "completed", result })).status).toBe(409);
      expect((await env.api("tasks/" + taskId + "/retry", { reason: "Operator starts replacement" })).status).toBe(200);
      const [replacement] = await env.sync();
      expect(replacement.packet.attemptId).not.toBe(attemptId);
      expect(replacement.packet.inputVersion).toBe(inputVersion);
      expect((await send({ ...envelope(), type: "attempt.result", taskId, attemptId, ...result })).body.stage).toBe("rejected");
      const after = await env.inspect(taskId);
      expect(after.task.activeAttemptId).toBe(replacement.packet.attemptId);
      expect(after.attempts.find((row: { attemptId: string }) => row.attemptId === attemptId))
        .toMatchObject({ status: "FAILED", error: "Original ordinary failure", resultJson: null });
      expect(after.attempts).toHaveLength(2);
    } finally { await env.close(); db.cleanup(); }
  });

  it.each([
    ["structured",[{conclusion:"Done"}], "completed","COMPLETED",undefined],
    ["duplicate",[{conclusion:"Done"},{conclusion:"Done",evidence:[]}], "completed","COMPLETED",undefined],
    ["text",[], "completed","VERIFYING","invalid_format"],
    ["file+exit",[{file:"report.txt",exitCode:0}], "completed","VERIFYING","invalid_format"],
    ["ambiguous",[{conclusion:"one"},{conclusion:"two"}], "completed","VERIFYING","ambiguous"],
    ["conflict",[{conclusion:"Done",attemptId:"forged"}], "completed","VERIFYING","identity_conflict"],
    ["failed",[], "failed","FAILED",undefined],
  ] as const)("normalizes native %s through actual WorkerClient", async (name,candidates,execution,status,reason)=>{
    const tmp=createTempDbPath("axon-native-worker-");
    const env=await start(tmp.dbPath,{plan:[],noPlan:true,verifyA:true,verifyOrdinary:true,recovery:receiptOperator,
      readNative(binding){return {binding,originalBytes,outcome:"native_unresolved",result:{conclusion:"Reviewed"}};}});
    let callbacks:WorkerExecutionCallbacks|undefined;
    let assignment:AttemptAssignMessage|undefined;
    const starts=vi.fn(async(_packet,cb:WorkerExecutionCallbacks)=>{callbacks=cb;return {accepted:true,executionHandle:"native-job"};});
    const state=new FileWorkerStateStore(join(tmp.dir,"worker.json"));
    const mk=(drop:boolean)=>new WorkerClient({routerUrl:env.url,workerId:"w",authToken:"test-token",autoReconnect:false,stateStore:state,
      adapter:{capabilities:{...capabilities,supportsQuery:true},startAttempt:starts,
        queryAttempt:async()=>({found:false,querySupported:true})},
      hooks:{onBeforeReceive(msg){if(msg.type==="attempt.assign") assignment??=msg;},
        onBeforeSend(msg){return !(drop && msg.type==="attempt.status" && msg.kind==="unresolved_result");}}});
    const first=mk(!!reason);let resumed:WorkerClient|undefined;
    try{
      const taskId=(await env.admit("native-"+name)).body.taskId;
      await first.connect();
      await waitUntil(()=>env.store.getTask(taskId)?.status==="RUNNING");
      if(!callbacks||!assignment)throw new Error("not assigned");
      expect(assignment.packet.nativeResultRecovery).toBe(true);
      let retained=0;
      const adapter={extractCandidates:()=>candidates,
        retainOriginal:async(binding:any,bytes:Uint8Array)=>{
          retained++; expect(binding.taskId).toBe(taskId);expect(binding.sha256).toBe(receiptSha);
          expect(Buffer.from(bytes)).toEqual(originalBytes); return "native-evidence";
        }};
      const outcome=await submitNativeOutput(callbacks,adapter,{outcome:execution,externalJobId:"native-job",operation:"summary"},originalBytes);
      if(reason) {
        expect(outcome).toMatchObject({kind:"unresolved",receipt:{nativeReason:reason},delivery:"queued"});
        expect(retained).toBe(1);
        expect(env.store.getTask(taskId)?.status).toBe("RUNNING");
        await first.stop();
        resumed=mk(false);await resumed.connect();
      }else {expect(retained).toBe(0);expect(outcome.kind).toBe(execution==="failed"?"execution_failed":"semantic");}
      await waitUntil(()=>env.store.getTask(taskId)?.status===status);
      expect(starts).toHaveBeenCalledTimes(1);
      if(reason){
        const {attemptId}=assignment.packet;
        const saved=await recoveryApi(env,taskId,attemptId);
        expect(saved.body.binding.nativeReason).toBe(reason);
        await waitUntil(()=>resumed?.getNativeResultDelivery(attemptId)==="recorded");
        expect(JSON.stringify(await env.inspect(taskId))).not.toContain("native-evidence");
        expect((await recoveryApi(env,taskId,attemptId,"verify",recoveryRequest)).body.status).toBe("verified");
      }
    }finally{await resumed?.stop();await first.stop();await env.close();tmp.cleanup();}
  });

  it("recovers native completed evidence from adapter query when original status was never sent",async()=>{
    const tmp=createTempDbPath("axon-native-query-");
    const env=await start(tmp.dbPath,{plan:[],noPlan:true,verifyA:true,verifyOrdinary:true,recovery:receiptOperator,
      readNative(binding){return {binding,originalBytes,outcome:"native_unresolved",result:{conclusion:"Reviewed"}};}});
    let assignment:AttemptAssignMessage|undefined;
    const caps={...capabilities,supportsQuery:true};
    const state=new FileWorkerStateStore(join(tmp.dir,"worker.json"));
    const starts=vi.fn(async()=>({accepted:true,executionHandle:"native-query-job"}));
    const first=new WorkerClient({routerUrl:env.url,workerId:"w",authToken:"test-token",autoReconnect:false,stateStore:state,
      adapter:{capabilities:caps,startAttempt:starts,queryAttempt:async()=>({found:false,querySupported:true})},
      hooks:{onBeforeReceive(msg){if(msg.type==="attempt.assign")assignment??=msg;}}});
    let second:WorkerClient|undefined;
    try{
      const taskId=(await env.admit("native-query")).body.taskId;await first.connect();
      await waitUntil(()=>env.store.getTask(taskId)?.status==="RUNNING");
      if(!assignment)throw Error("assignment missing");
      const {attemptId,inputVersion}=assignment.packet;
      const marker={receiptId:"query-receipt",externalJobId:"native-query-job",inputVersion,sha256:receiptSha,nativeReason:"ambiguous" as const,nativeOperation:"summary"};
      await first.stop();
      second=new WorkerClient({routerUrl:env.url,workerId:"w",authToken:"test-token",autoReconnect:false,stateStore:state,
        adapter:{capabilities:caps,startAttempt:starts,queryAttempt:async()=>({found:true,querySupported:true,state:"completed",executionHandle:marker.externalJobId,inputVersion,decodeFailureReceipt:marker})}});
      await second.connect();
      await waitUntil(()=>env.store.getTask(taskId)?.status==="VERIFYING");
      await waitUntil(()=>second?.getNativeResultDelivery(attemptId)==="recorded");
      expect((await recoveryApi(env,taskId,attemptId)).body.binding).toMatchObject(marker);
      expect(starts).toHaveBeenCalledTimes(1);
    }finally{await second?.stop();await first.stop();await env.close();tmp.cleanup();}
  });

  it.each(["digest","identity","version","revision","unsupported","missing"])("fails closed native recovery %s",async scenario=>{
    const tmp=createTempDbPath("axon-native-denials-");
    let reads=0;
    const choices={plan:[],noPlan:true,verifyA:true,verifyOrdinary:true,recovery:scenario==="unsupported"?undefined:receiptOperator,
      readNative(binding:DeliveredResultBinding):NativeResultProof {
        reads++;
        return {binding,outcome:"native_unresolved",
          originalBytes:scenario==="digest"?Buffer.from("changed original"):scenario==="missing"?Buffer.alloc(0):originalBytes,
          result:scenario==="identity"?{conclusion:"Forged",inputVersion:1}:{conclusion:"Reviewed"}};
      }};
    let env=await start(tmp.dbPath,choices);let worker:WorkerClient|undefined;
    try{
      await env.admit("native-denial-"+scenario);
      const externalJobId="native-exact";
      const session=await nativeWorker(env,externalJobId);worker=session.worker;
      const {taskId,attemptId,inputVersion}=session.packet;
      const send=(m:object)=>env.api("workers/w/messages",m);
      const marker={receiptId:"opaque",externalJobId,inputVersion,sha256:scenario==="missing"?crypto.createHash("sha256").update(Buffer.alloc(0)).digest("hex"):receiptSha,
        nativeReason:scenario==="missing"?"missing_evidence" as const:"ambiguous" as const,nativeOperation:"summary"};
      const msg={...envelope(),type:"attempt.status",taskId,attemptId,kind:"unresolved_result",executionHandle:externalJobId,decodeFailureReceipt:marker};
      if(scenario==="unsupported"){
        expect(session.packet.nativeResultRecovery).toBeUndefined();
        expect((await send(msg)).body.stage).toBe("rejected");
        expect((await send(msg)).body.stage).toBe("rejected");
        expect(env.store.getTask(taskId)?.status).toBe("RUNNING");return;
      }
      expect((await send(msg)).body.stage).toBe("rejected");
      expect(env.store.getTask(taskId)?.status).toBe("RUNNING");
      await session.callbacks.reportUnresolvedResult!(marker);
      await waitUntil(()=>worker?.getNativeResultDelivery(attemptId)==="recorded");
      if(scenario==="version"){
        expect((await env.api("tasks/"+taskId+"/input",{content:"new version",substantive:true})).status).toBe(200);
        expect((await recoveryApi(env,taskId,attemptId,"verify",recoveryRequest)).status).toBe(409);expect(reads).toBe(0);
      }else if(scenario==="revision"){
        await worker.stop();await env.close();env=await start(tmp.dbPath,{...choices,reviewerRevision:"v2"});
        expect((await recoveryApi(env,taskId,attemptId,"verify",recoveryRequest)).status).toBe(409);expect(reads).toBe(0);
      }else{
        const verify=await recoveryApi(env,taskId,attemptId,"verify",recoveryRequest);
        expect(verify.body.status).toBe("rejected");
        expect(verify.body.outcomeReason).toBe(scenario==="digest"?"delivery_proof_mismatch":scenario==="missing"?"original_evidence_missing":"decoded_result_invalid");
        expect((await recoveryApi(env,taskId,attemptId,"adopt",adoptRequest)).status).toBe(409);
      }
      expect((await env.inspect(taskId)).task.status).toBe("VERIFYING");
      expect((await env.inspect(taskId)).attempts).toHaveLength(1);
    }finally{await worker?.stop();await env.close();tmp.cleanup();}
  });

  it("claims native review once across two live Routers and fences a late policy change",async()=>{
    const tmp=createTempDbPath("axon-native-shared-claim-");
    let reads=0, release!:()=>void;
    const wait=new Promise<void>(resolve=>release=resolve);
    const choices={plan:[],noPlan:true,verifyA:true,verifyOrdinary:true,recovery:receiptOperator,
      async readNative(binding:DeliveredResultBinding):Promise<NativeResultProof>{reads++;await wait;
        return {binding,originalBytes,outcome:"native_unresolved",result:{conclusion:"reviewed"}};}};
    const first=await start(tmp.dbPath,choices);let second:Awaited<ReturnType<typeof start>>|undefined,worker:WorkerClient|undefined;
    let pending:Promise<any>|undefined;
    try{
      await first.admit("shared-native");
      const session=await nativeWorker(first,"shared-job");worker=session.worker;
      const {taskId,attemptId,inputVersion}=session.packet;
      await session.callbacks.reportUnresolvedResult!({receiptId:"shared-one",externalJobId:"shared-job",inputVersion,
        sha256:receiptSha,nativeReason:"ambiguous",nativeOperation:"summary"});
      await waitUntil(()=>worker?.getNativeResultDelivery(attemptId)==="recorded");
      second=await start(tmp.dbPath,choices);
      pending=recoveryApi(first,taskId,attemptId,"verify",recoveryRequest);
      await waitUntil(()=>reads===1);
      const simultaneous=await recoveryApi(second,taskId,attemptId,"verify",recoveryRequest);
      expect(simultaneous.status).toBe(202);expect(reads).toBe(1);
      // Installing a new rework policy while the independent callback is in flight
      // must prevent committing a verdict or bypassing its normal review path.
      second.store.setTaskReworkPolicy(taskId,{affinity:"same_worker"});
      release();const final=await pending;pending=undefined;
      expect(final.body.status).toBe("stale");expect(reads).toBe(1);
      expect((await first.inspect(taskId)).task.status).toBe("VERIFYING");
      expect((await first.inspect(taskId)).attempts).toHaveLength(1);
    }finally{release();await pending?.catch(()=>undefined);await worker?.stop();await second?.close();await first.close();tmp.cleanup();}
  });

  it.each([false,true])("holds native output for protected review with no rerun (child=%s)", async child => {
    const tmp=createTempDbPath("axon-native-review-");
    const plan=[makePlan()[0],makePlan()[2]].map(c=>({...c,approvalPrompt:undefined}));
    let reads=0;
    const choices={plan,noPlan:!child,verifyA:true,verifyOrdinary:true,recovery:receiptOperator,
      readNative(binding:DeliveredResultBinding): NativeResultProof {
        reads++; expect(binding.nativeReason).toBe("ambiguous");
        return {binding,originalBytes,outcome:"native_unresolved",result:{conclusion:"Independent decode"}};
      }};
    let env=await start(tmp.dbPath,choices);let worker:WorkerClient|undefined;
    try {
      await env.admit("native-review");
      const externalJobId="external-native";
      const session=await nativeWorker(env,externalJobId);worker=session.worker;
      const {taskId,attemptId,inputVersion}=session.packet;
      const send=(m:object)=>env.api("workers/w/messages",m);
      const marker={receiptId:"native-one",externalJobId,inputVersion,sha256:receiptSha,nativeReason:"ambiguous" as const,nativeOperation:"generate"};
      const native={...envelope(),type:"attempt.status",taskId,attemptId,kind:"unresolved_result",executionHandle:externalJobId,decodeFailureReceipt:marker};
      expect((await send(native)).body.stage).toBe("rejected");
      expect((await send({...native,summary:"PRIVATE_NATIVE_RAW_TEXT",error:"PRIVATE_NATIVE_RAW_ERROR"})).status).toBe(400);
      const badQuery={...envelope(),type:"attempt.query_response",attemptId,queryId:"query",inReplyTo:"old",found:true,querySupported:true,state:"completed",
        executionHandle:externalJobId,inputVersion,decodeFailureReceipt:marker,
        result:{inputVersion,conclusion:"PRIVATE_NATIVE_COMPETING_RESULT",evidence:[],artifacts:[],unresolved:[]}};
      expect((await send(badQuery)).status).toBe(400);
      expect((await send({...native,decodeFailureReceipt:undefined,summary:"PRIVATE_NATIVE_NO_MARKER"})).status).toBe(400);
      await session.callbacks.reportUnresolvedResult!(marker);
      await waitUntil(()=>worker?.getNativeResultDelivery(attemptId)==="recorded");
      expect(JSON.stringify(await env.inspect(taskId))).not.toContain("PRIVATE_NATIVE");
      expect((await send(native)).body.stage).toBe("duplicate");
      expect((await env.inspect(taskId)).task).toMatchObject({status:"VERIFYING",activeAttemptId:null});
      expect((await env.inspect(taskId)).attempts[0]).toMatchObject({status:"COMPLETED",resultJson:null});
      expect((await env.api("tasks/"+taskId+"/retry",{reason:"must not rerun"})).status).toBe(409);
      expect((await send({...envelope(),type:"attempt.result",taskId,attemptId,inputVersion,conclusion:"unreviewed",evidence:[],artifacts:[],unresolved:[]})).body.stage).toBe("rejected");
      expect((await recoveryApi(env,taskId,attemptId,"verify",recoveryRequest,"test-token")).status).toBe(401);
      expect((await recoveryApi(env,taskId,attemptId,"adopt",adoptRequest)).status).toBe(409);
      const [a,b]=await Promise.all([recoveryApi(env,taskId,attemptId,"verify",recoveryRequest),recoveryApi(env,taskId,attemptId,"verify",recoveryRequest)]);
      expect(a.body.status).toBe("verified");expect(b.body.status).toBe("verified");expect(reads).toBe(1);
      expect((await env.inspect(taskId)).task.status).toBe("VERIFYING");
      await worker.stop();await env.close(); env=await start(tmp.dbPath,choices);
      const nativeAdopt={...adoptRequest,verifiedResultSha256:a.body.verifiedResultSha256};
      expect(nativeAdopt.verifiedResultSha256).toMatch(/^[a-f0-9]{64}$/);
      expect((await recoveryApi(env,taskId,attemptId,"adopt",{...nativeAdopt,verifiedSha256:"f".repeat(64)})).status).toBe(409);
      expect((await recoveryApi(env,taskId,attemptId,"adopt",{...nativeAdopt,verifiedResultSha256:"f".repeat(64)})).status).toBe(409);
      expect((await recoveryApi(env,taskId,attemptId,"adopt",nativeAdopt)).body.status).toBe("adopted");
      expect((await env.inspect(taskId)).task.status).toBe("COMPLETED");
      expect((await env.inspect(taskId)).attempts).toHaveLength(1);
    } finally {await worker?.stop();await env.close();tmp.cleanup();}
  });

  it.each([false, true])("verifies and explicitly adopts immutable delivery without rerunning or mutating the failed Attempt (child=%s)", async (child) => {
    const tmp = createTempDbPath("axon-adopt-delivered-");
    const plan = [makePlan()[0], makePlan()[2]].map(c => ({ ...c, approvalPrompt: undefined }));
    let reads = 0;
    const choices = { plan, noPlan: !child, verifyA: true, verifyOrdinary: true, limits: { maxConcurrent: 1, maxStarts: 2 },
      recovery: receiptOperator, readDelivery(binding: DeliveredResultBinding) {
        reads++;
        expect(!!binding.parent).toBe(child);
        return deliveredProof(binding);
      } };
    let env = await start(tmp.dbPath, choices);
    try {
      const parent = (await env.admit("recovery-goal")).body.taskId;
      await env.sync();
      const [job] = await env.sync();
      const { taskId, attemptId } = job.packet;
      await markDecodeFailure(env, job);
      const failed = (await env.inspect(taskId)).attempts[0];
      expect(failed).toMatchObject({ status: "FAILED", error: "Original decode error", resultJson: null });
      expect((await recoveryApi(env, taskId, attemptId, "verify", recoveryRequest, "test-token")).status).toBe(401);
      expect((await fetch(env.url + "/api/v1/tasks/" + taskId, {
        headers: { authorization: "Bearer " + receiptOperator.authToken },
      })).status).toBe(401);
      expect((await recoveryApi(env, taskId, attemptId, "adopt", adoptRequest)).status).toBe(409);
      expect((await recoveryApi(env, taskId, attemptId, "verify", { ...recoveryRequest, result: {} })).status).toBe(400);
      expect(reads).toBe(0);
      expect((await recoveryApi(env, taskId, attemptId, "verify", recoveryRequest)).body).toMatchObject({
        status: "verified", originalFailure: { error: "Original decode error" },
        request: { by: "fixture-operator", reason: "Decoder repaired" },
      });
      expect((await env.inspect(taskId)).task.status).toBe("FAILED");
      expect((await env.api("workers/w/messages", { ...envelope(), type: "attempt.result", taskId, attemptId,
        inputVersion: 1, conclusion: "Cannot bypass adoption", evidence: [], artifacts: [], unresolved: [] })).body.stage).toBe("rejected");
      expect((await env.inspect(taskId)).attempts).toEqual([failed]);
      expect(await env.sync()).toHaveLength(0);
      expect((await recoveryApi(env, taskId, attemptId, "verify", recoveryRequest)).body.status).toBe("verified");
      expect(reads).toBe(1);
      await env.close();
      env = await start(tmp.dbPath, choices);
      expect((await recoveryApi(env, taskId, attemptId, "adopt", { ...adoptRequest, verifiedSha256: "f".repeat(64) })).status).toBe(409);
      expect((await recoveryApi(env, taskId, attemptId, "adopt", adoptRequest)).body).toMatchObject({
        status: "adopted", adoption: { by: "fixture-operator", reason: "Adopt verified original delivery" },
      });
      expect((await recoveryApi(env, taskId, attemptId, "adopt", adoptRequest)).body.status).toBe("adopted");
      expect(reads).toBe(1);
      expect((await env.inspect(taskId)).task.status).toBe("COMPLETED");
      expect((await env.inspect(taskId)).attempts).toEqual([failed]);
      if (child) {
        const p = await env.inspect(parent);
        const [, c] = p.childPlans[0].children;
        expect(p.childPlans[0].startsUsed).toBe(1);
        expect((await env.inspect(c.taskId)).attempts).toHaveLength(0);
        expect((await env.inspect(taskId)).parent.verifiedVia).toBe("delivered_result_recovery");
        await env.sync();
        const [dependent] = await env.sync();
        expect(dependent.packet.taskId).toBe(c.taskId);
        await env.complete(dependent);
        expect((await env.inspect(parent)).task.status).toBe("COMPLETED");
        expect((await env.inspect(parent)).childPlans[0].startsUsed).toBe(2);
        expect((await env.inspect(c.taskId)).attempts).toHaveLength(1);
      }
    } finally { await env.close(); tmp.cleanup(); }
  });

  it.each(["online", "reconnected query", "replayed assignment"])(
    "binds the original delivery once through %s and never restarts it", async (route) => {
      const tmp = createTempDbPath("axon-reconcile-delivered-");
      const plan = [makePlan()[0], makePlan()[2]].map(c => ({ ...c, approvalPrompt: undefined }));
      let reads = 0;
      const env = await start(tmp.dbPath, { plan, verifyA: true, limits: { maxConcurrent: 1, maxStarts: 2 },
        recovery: receiptOperator, readDelivery(binding) { reads++; return deliveredProof(binding); } });
      const state = new FileWorkerStateStore(join(tmp.dir, "worker.json"));
      const launched = vi.fn(async () => ({ accepted: true, executionHandle: "one-external-job" }));
      const ordinaryQuery = vi.fn(async (): Promise<QueryAttemptResult> => ({ found: false, querySupported: true }));
      const makeWorker = (adapter: WorkerAdapter, onAssignment?: (msg: AttemptAssignMessage) => void) =>
        new WorkerClient({ routerUrl: env.url, workerId: "w", authToken: "test-token", autoReconnect: false,
          stateStore: state, adapter, hooks: { onBeforeReceive(msg) { if (msg.type === "attempt.assign") onAssignment?.(msg); } } });
      const caps = { ...capabilities, supportsQuery: true, inputAckGranularity: "received" as const };
      let assignment: AttemptAssignMessage | undefined;
      let reportFailed: Parameters<WorkerAdapter["startAttempt"]>[1]["reportFailed"] | undefined;
      const first = makeWorker({ capabilities: caps, queryAttempt: ordinaryQuery,
        async startAttempt(_packet, callbacks) {
          reportFailed = callbacks.reportFailed;
          return launched();
        } }, msg => { assignment ??= msg; });
      let restarted: WorkerClient | undefined;
      try {
        const parent = (await env.admit("same-delivery-" + route)).body.taskId;
        const [a, c] = (await env.inspect(parent)).childPlans[0].children;
        await first.connect();
        await waitUntil(() => env.store.getTask(a.taskId)?.status === "RUNNING");
        if (!assignment || !reportFailed) throw new Error("original attempt not accepted");
        const { taskId, attemptId, inputVersion } = assignment.packet;
        const marker = { receiptId: "original-delivery", externalJobId: "one-external-job", inputVersion, sha256: receiptSha };
        expect(env.store.getAttempt(attemptId)?.executionHandle).toBe(marker.externalJobId);
        const recoverQuery = vi.fn(async (): Promise<QueryAttemptResult> => ({ found: true, querySupported: true,
          state: "failed", executionHandle: marker.externalJobId, inputVersion, decodeFailureReceipt: marker }));
        const reconnect = () => makeWorker({ capabilities: caps, startAttempt: launched, queryAttempt: recoverQuery });
        if (route === "online") {
          await reportFailed("Original decode error", marker);
        } else {
          // The provider-side fact is durable; this Worker never enqueued reportFailed.
          await first.stop();
          if (route === "replayed assignment") {
            const replay = { ...assignment, ...envelope() };
            const register = env.router.registerWorker.bind(env.router);
            vi.spyOn(env.router, "registerWorker").mockImplementationOnce(async msg => {
              const outcome = await register(msg);
              return { ...outcome, outboundToPush: [replay, ...outcome.outboundToPush] };
            });
          }
          restarted = reconnect();
          await restarted.connect();
        }
        await waitUntil(() => env.store.getTask(taskId)?.status === "FAILED");
        const original = await recoveryApi(env, taskId, attemptId);
        expect(original).toMatchObject({ status: 200, body: { status: "eligible", binding: marker } });
        const recorded = env.store.getMessage(original.body.originalFailure.messageId);
        expect(recorded?.msgType).toBe(route === "reconnected query" ? "attempt.query_response" : "attempt.status");
        if (route !== "online") expect(recoverQuery).toHaveBeenCalledWith(attemptId, marker.externalJobId);
        if (route === "replayed assignment") expect(original.body.originalFailure.error).toBe("assignment replay found failed execution");
        const failed = (await env.inspect(taskId)).attempts[0];
        expect(failed).toMatchObject({ status: "FAILED", error: original.body.originalFailure.error, resultJson: null });
        expect((await env.api("workers/w/messages", { ...envelope(), type: "attempt.status", taskId, attemptId,
          kind: "failed", decodeFailureReceipt: { ...marker, receiptId: "late-replacement" } })).body.stage).toBe("rejected");
        await first.stop();
        await restarted?.stop();
        restarted = reconnect();
        await restarted.connect();
        expect((await recoveryApi(env, taskId, attemptId)).body).toEqual(original.body);
        expect(launched).toHaveBeenCalledTimes(1);
        expect((await recoveryApi(env, taskId, attemptId, "verify", recoveryRequest)).body.status).toBe("verified");
        expect(reads).toBe(1);
        expect((await env.inspect(taskId)).task.status).toBe("FAILED");
        expect((await env.inspect(c.taskId)).attempts).toHaveLength(0);
        expect((await env.inspect(parent)).childPlans[0].startsUsed).toBe(1);
        await restarted.stop(); // Keep the follow-up unstarted so we can inspect the scheduler's assignment.
        expect((await recoveryApi(env, taskId, attemptId, "adopt", adoptRequest)).body.status).toBe("adopted");
        expect((await env.inspect(taskId)).attempts).toEqual([failed]);
        await env.sync();
        expect((await env.sync()).map(msg => msg.packet.taskId)).toEqual([c.taskId]);
      } finally { await restarted?.stop(); await first.stop(); await env.close(); tmp.cleanup(); }
    });

  it.each(["legacy", "wrong-handle", "wrong-marker-version", "wrong-query-version", "wrong-owner", "wrong-correlation", "expired", "late-marker"])(
    "does not register a recovery marker from a %s query", async (scenario) => {
      const tmp = createTempDbPath("axon-reconcile-invalid-delivered-");
      let clock = new Date("2026-03-02T12:00:00Z");
      const plan = [makePlan()[0], makePlan()[2]].map(c => ({ ...c, approvalPrompt: undefined }));
      const env = await start(tmp.dbPath, { plan, verifyA: true, now: () => clock,
        limits: { startBefore: "2026-03-02T12:01:00Z", maxStarts: 2 }, recovery: receiptOperator, readDelivery: deliveredProof });
      try {
        const parent = (await env.admit("invalid-delivery-" + scenario)).body.taskId;
        await env.sync();
        const [original] = await env.sync();
        const { taskId, attemptId, inputVersion } = original.packet;
        const externalJobId = "original-job";
        await env.api("workers/w/messages", { ...envelope(), type: "attempt.accept", taskId, attemptId,
          inReplyTo: original.messageId, accepted: true, executionHandle: externalJobId });
        const pending = (await env.api("workers/w/sync", { capabilities: { ...capabilities, supportsQuery: true } })).body as WorkerSyncResponse;
        const q = pending.pendingMessages.find(msg => msg.type === "attempt.query");
        if (!q || q.type !== "attempt.query") throw new Error("missing query");
        if (scenario === "expired") clock = new Date("2026-03-02T12:01:00Z");
        if (scenario === "late-marker") await env.api("workers/w/messages", { ...envelope(), type: "attempt.status", taskId, attemptId, kind: "failed" });
        const response = await env.api("workers/" + (scenario === "wrong-owner" ? "w2" : "w") + "/messages", {
          ...envelope(), type: "attempt.query_response", attemptId, inReplyTo: q.messageId,
          queryId: scenario === "wrong-correlation" ? "other-query" : q.queryId,
          found: true, querySupported: true, state: "failed",
          executionHandle: scenario === "wrong-handle" ? "other-job" : externalJobId,
          inputVersion: inputVersion + Number(scenario === "wrong-query-version"),
          ...(scenario === "legacy" ? {} : { decodeFailureReceipt: {
            receiptId: "receipt", externalJobId, inputVersion: inputVersion + Number(scenario === "wrong-marker-version"), sha256: receiptSha,
          } }),
        });
        expect(response.body.stage).toBe(["wrong-owner", "wrong-correlation", "late-marker"].includes(scenario) ? "rejected" : "processed");
        expect((await recoveryApi(env, taskId, attemptId)).status).toBe(404);
        expect((await env.inspect(taskId)).attempts).toHaveLength(1);
        expect((await env.inspect(parent)).childPlans[0].startsUsed).toBe(1);
      } finally { await env.close(); tmp.cleanup(); }
    });

  it.each(["missing-marker", "wrong-digest", "wrong-binding", "cancel-race", "new-input-race", "disabled", "unapproved", "expired", "provider-refuses", "verifier-rejects", "superseded"])(
    "does not adopt a delivered result after %s", async (scenario) => {
      const tmp = createTempDbPath("axon-recovery-denials-");
      let clock = new Date("2026-03-02T12:00:00.000Z");
      let release: (() => void) | undefined;
      const env = await start(tmp.dbPath, { plan: [makePlan()[0], makePlan()[2]], verifyA: scenario !== "verifier-rejects",
        now: () => clock, limits: { maxConcurrent: 1, maxStarts: 2, startBefore: "2026-03-02T12:01:00Z" },
        recovery: scenario === "disabled" ? undefined : receiptOperator,
        async readDelivery(binding) {
          if (scenario === "cancel-race" || scenario === "new-input-race") await new Promise<void>((done) => { release = done; });
          if (scenario === "provider-refuses") return null;
          return { ...deliveredProof(binding),
            ...(scenario === "wrong-digest" ? { originalBytes: Buffer.from("different bytes") } : {}),
            ...(scenario === "wrong-binding" ? { binding: { ...binding, externalJobId: "different job" } } : {}) };
        } });
      try {
        const parent = (await env.admit("recovery-denial")).body.taskId;
        const [a, c] = (await env.inspect(parent)).childPlans[0].children;
        await env.api("tasks/" + a.taskId + "/approve", { approvalKey: a.approvalKey });
        await env.sync();
        const [first] = await env.sync();
        const { taskId, attemptId } = first.packet;
        await markDecodeFailure(env, first, scenario !== "missing-marker");
        const pending = recoveryApi(env, taskId, attemptId, "verify", recoveryRequest);
        if (scenario === "cancel-race" || scenario === "new-input-race") {
          await waitUntil(() => !!release);
          if (scenario === "cancel-race") {
            expect((await env.api("tasks/" + taskId + "/cancel", { reason: "Stop" })).status).toBe(200);
          } else {
            expect((await env.api("tasks/" + parent + "/input", { content: "Revise the parent goal", substantive: true })).status).toBe(200);
          }
          release!();
        }
        const outcome = await pending;
        if (["wrong-digest", "wrong-binding", "provider-refuses", "verifier-rejects"].includes(scenario)) expect(outcome.body.status).toBe("rejected");
        else if (scenario === "cancel-race" || scenario === "new-input-race") expect(outcome.body.status).toBe("stale");
        else if (scenario === "missing-marker" || scenario === "disabled") expect(outcome.status).toBe(404);
        else expect(outcome.body.status).toBe("verified");
        if (scenario === "unapproved") {
          await env.api("tasks/" + a.taskId + "/revoke", { approvalKeys: [a.approvalKey], reason: "Approval no longer applies" });
        }
        if (scenario === "expired") clock = new Date("2026-03-02T12:01:00Z");
        if (scenario === "superseded") {
          expect((await env.api("tasks/" + taskId + "/retry", { reason: "Explicit replacement" })).status).toBe(200);
        }
        expect((await recoveryApi(env, taskId, attemptId, "adopt", adoptRequest)).status).not.toBe(200);
        expect((await env.inspect(taskId)).task.status).not.toBe("COMPLETED");
        expect((await env.inspect(c.taskId)).attempts).toHaveLength(0);
        expect((await env.inspect(parent)).childPlans[0].startsUsed).toBe(scenario === "superseded" ? 2 : 1);
      } finally { release?.(); await env.close(); tmp.cleanup(); }
    },
  );

  it("resumes only the same pending verification after interruption, without adopting it", async () => {
    const tmp = createTempDbPath("axon-recovery-resume-");
    let reads = 0;
    const choices = { plan: [], noPlan: true, verifyA: true, verifyOrdinary: true, recovery: receiptOperator,
      readDelivery(binding: DeliveredResultBinding) {
        reads++;
        if (reads === 1) throw new Error("provider credentials or another private failure");
        return deliveredProof(binding);
      } };
    let env = await start(tmp.dbPath, choices);
    try {
      const taskId = (await env.admit("recovery-resume")).body.taskId;
      await env.sync();
      const [assignment] = await env.sync();
      const { attemptId } = assignment.packet;
      await markDecodeFailure(env, assignment);
      const first = await recoveryApi(env, taskId, attemptId, "verify", recoveryRequest);
      expect(first.status).toBe(202);
      expect(first.body).toMatchObject({ status: "pending", outcomeReason: "receipt_provider_unavailable" });
      expect(JSON.stringify(first.body)).not.toContain("provider credentials");
      await env.close();
      env = await start(tmp.dbPath, choices);
      expect((await recoveryApi(env, taskId, attemptId)).body.request).toEqual(first.body.request);
      expect(reads).toBe(1);
      expect((await recoveryApi(env, taskId, attemptId, "verify", { ...recoveryRequest, requestId: "different" })).status).toBe(409);
      const verified = await recoveryApi(env, taskId, attemptId, "verify", recoveryRequest);
      expect(verified.body).toMatchObject({ status: "verified", request: first.body.request });
      expect(reads).toBe(2);
      expect((await env.inspect(taskId)).task.status).toBe("FAILED");
      expect((await env.inspect(taskId)).attempts).toHaveLength(1);
    } finally { await env.close(); tmp.cleanup(); }
  });

  it("rejects policy attempts to raise a ceiling, and rejects replaced same-version source results", async () => {
    const tmp = createTempDbPath("axon-child-budget-source-");
    let sourceA: string | undefined;
    let release: (() => void) | undefined;
    const fixtures = { plan: makePlan(), verifyA: false, limits: { maxConcurrent: 1, maxStarts: 3 },
      requested: { maxConcurrent: 2 } as ChildPlanLimits, deferPlan: true,
      async planChoice(ctx: DecisionPolicyContext) {
        if (ctx.latestResult?.attemptId === sourceA) await new Promise<void>(r => { release = r; });
      },
    };
    const env = await start(tmp.dbPath, fixtures);
    try {
      const invalid = (await env.admit("exceeds")).body.taskId;
      await env.sync();
      const first = (await env.sync())[0];
      await env.complete(first);
      expect((await env.inspect(invalid)).decisions).toEqual(expect.arrayContaining([
        expect.objectContaining({ reason: "invalid_child_plan", error: "child plan exceeds configured maxConcurrent" }),
      ]));
      expect((await env.inspect(invalid)).childPlans).toEqual([]);
      fixtures.requested = { maxStarts: 2 };
      const parent = (await env.admit("replace-source")).body.taskId;
      const [r1] = await env.sync();
      sourceA = r1.packet.attemptId;
      const slow = env.complete(r1);
      await waitUntil(() => !!release);
      expect((await env.api("tasks/" + parent + "/retry", { reason: "New planning attempt at same version" })).status).toBe(200);
      const [r2] = await env.sync();
      expect(r2.packet.inputVersion).toBe(r1.packet.inputVersion);
      await env.complete(r2);
      release!();
      await slow;
      const out = await env.inspect(parent);
      expect(out.childPlans).toHaveLength(1);
      expect(out.childPlans[0]).toMatchObject({ limits: { maxConcurrent: 1, maxStarts: 2 },
        source: { attemptId: r2.packet.attemptId, inputVersion: 1, snapshotSha256: expect.stringMatching(/^[0-9a-f]{64}$/) } });
      expect(out.decisions).toEqual(expect.arrayContaining([
        expect.objectContaining({ reason: "stale_child_plan_source", status: "rejected" }),
      ]));
    } finally { release?.(); await env.close(); tmp.cleanup(); }
  });
  it("grants starts to an existing zero-budget plan idempotently across restart", async () => {
    const tmp = createTempDbPath("axon-child-start-grant-");
    const now = new Date("2026-03-01T00:00:00.000Z");
    const startBefore = "2026-03-01T01:00:00.000Z";
    const plan = [
      { ...makePlan()[0], approvalPrompt: undefined },
      { ...makePlan()[1], key: "b", dependsOn: ["a"] },
    ];
    const choices = { plan, verifyA: true, now: () => now,
      limits: { maxConcurrent: 1, maxStarts: 0, startBefore } };
    let env = await start(tmp.dbPath, choices);
    try {
      await env.sync();
      const parent = (await env.admit("grant-goal")).body.taskId;
      const before = (await env.inspect(parent)).childPlans[0];
      const [a, b] = before.children;
      expect(before).toMatchObject({ startsUsed: 0, startsRemaining: 0, concurrencyUsed: 0,
        limits: { maxConcurrent: 1, maxStarts: 0, startBefore }, startGrants: [] });
      expect(before.planSha256).toMatch(/^[0-9a-f]{64}$/);
      expect(a.blockers).toContain("start_budget_exhausted");
      expect(b.blockers).toContain("dependency:a");
      expect(await env.sync()).toEqual([]);
      const grant = {
        idempotencyKey: "grant-two-starts", expectedInputVersion: 1, childPlanVersion: 1,
        expectedPlanSha256: before.planSha256, expectedStartsUsed: 0,
        maxStarts: 2, maxConcurrent: 1, startBefore, reason: "Operator authorized execution",
      };
      const grantPath = "tasks/" + parent + "/child-plan/start-grants";
      const unauthenticated = await fetch(env.url + "/api/v1/" + grantPath, {
        method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(grant),
      });
      expect(unauthenticated.status).toBe(401);
      for (const conflict of [
        { ...grant, expectedPlanSha256: "0".repeat(64) },
        { ...grant, expectedInputVersion: 2, childPlanVersion: 2 },
        { ...grant, expectedStartsUsed: 1 },
        { ...grant, maxConcurrent: 2 },
        { ...grant, startBefore: "2026-03-01T02:00:00.000Z" },
      ]) {
        expect((await env.api(grantPath, conflict)).status).toBe(409);
      }
      const unchanged = (await env.inspect(parent)).childPlans[0];
      expect(unchanged.limits).toEqual(before.limits);
      expect(unchanged.startGrants).toEqual([]);
      expect(unchanged.children.map((c: { taskId: string }) => c.taskId)).toEqual([a.taskId, b.taskId]);

      const granted = await env.api(grantPath, grant);
      expect(granted.status).toBe(201);
      expect(granted.body).toMatchObject({ idempotent: false,
        grant: { idempotencyKey: grant.idempotencyKey, planSha256: before.planSha256,
          limits: { maxConcurrent: 1, maxStarts: 2, startBefore }, startsUsed: 0 },
        childPlan: { startsUsed: 1, startsRemaining: 1, concurrencyUsed: 1 } });
      const reserved = (await env.inspect(parent)).childPlans[0];
      expect(reserved.children.map((c: { taskId: string }) => c.taskId)).toEqual([a.taskId, b.taskId]);
      expect(reserved.children[1].blockers).toContain("dependency:a");
      expect(reserved.reservations).toHaveLength(1);
      expect(reserved.reservations[0].taskId).toBe(a.taskId);
      const replay = await env.api(grantPath, grant);
      expect(replay.status).toBe(200);
      expect(replay.body.idempotent).toBe(true);
      expect(replay.body.grant).toEqual(granted.body.grant);
      expect((await env.api(grantPath, { ...grant, maxStarts: 3 })).status).toBe(409);

      await env.close();
      env = await start(tmp.dbPath, choices);
      const recoveredReplay = await env.api(grantPath, grant);
      expect(recoveredReplay.status).toBe(200);
      expect(recoveredReplay.body.grant).toEqual(granted.body.grant);
      const [assignmentA] = await env.sync();
      expect(assignmentA.packet.taskId).toBe(a.taskId);
      expect(assignmentA.packet.attemptId).toBe(reserved.reservations[0].attemptId);
      expect(await env.sync()).toEqual([]);
      await env.complete(assignmentA);
      const [assignmentB] = await env.sync();
      expect(assignmentB.packet.taskId).toBe(b.taskId);
      expect((await env.inspect(parent)).childPlans[0])
        .toMatchObject({ startsUsed: 2, startsRemaining: 0, concurrencyUsed: 1 });
      await env.complete(assignmentB);
      const done = await env.inspect(parent);
      expect(done.task.status).toBe("COMPLETED");
      expect(done.childPlans[0]).toMatchObject({ startsUsed: 2, concurrencyUsed: 0 });
      expect(done.childPlans[0].startGrants).toHaveLength(1);
      for (const id of [a.taskId, b.taskId]) expect((await env.inspect(id)).attempts).toHaveLength(1);
    } finally { await env.close(); tmp.cleanup(); }
  });

  it("grants additional starts after partial execution without lowering the budget", async () => {
    const tmp = createTempDbPath("axon-child-start-grant-partial-");
    const plan = [
      { ...makePlan()[0], approvalPrompt: undefined },
      { ...makePlan()[1], key: "b", dependsOn: ["a"] },
    ];
    const env = await start(tmp.dbPath, { plan, verifyA: true,
      limits: { maxConcurrent: 1, maxStarts: 1 } });
    try {
      await env.sync();
      const parent = (await env.admit("partial-grant-goal")).body.taskId;
      const [assignmentA] = await env.sync();
      await env.complete(assignmentA);
      const before = (await env.inspect(parent)).childPlans[0];
      expect(before).toMatchObject({ startsUsed: 1, startsRemaining: 0 });
      expect(before.children[1].blockers).toContain("start_budget_exhausted");
      const grantPath = "tasks/" + parent + "/child-plan/start-grants";
      const grant = {
        idempotencyKey: "grant-second-start", expectedInputVersion: 1, childPlanVersion: 1,
        expectedPlanSha256: before.planSha256, expectedStartsUsed: 1, maxStarts: 2, maxConcurrent: 1,
      };
      expect((await env.api(grantPath, { ...grant, maxStarts: 0 })).status).toBe(409);
      expect((await env.api(grantPath, grant)).status).toBe(201);
      const [assignmentB] = await env.sync();
      expect(assignmentB.packet.taskId).toBe(before.children[1].taskId);
      await env.complete(assignmentB);
      expect((await env.inspect(parent)).task.status).toBe("COMPLETED");
      expect((await env.inspect(parent)).childPlans[0].startsUsed).toBe(2);
    } finally { await env.close(); tmp.cleanup(); }
  });

  it("does not revive an expired child plan start window with a grant", async () => {
    const tmp = createTempDbPath("axon-child-start-grant-expired-");
    let now = new Date("2026-03-01T00:00:00.000Z");
    const startBefore = "2026-03-01T00:01:00.000Z";
    const plan = [{ ...makePlan()[0], approvalPrompt: undefined }];
    const env = await start(tmp.dbPath, { plan, verifyA: true, now: () => now,
      limits: { maxConcurrent: 1, maxStarts: 0, startBefore } });
    try {
      await env.sync();
      const parent = (await env.admit("expired-grant-goal")).body.taskId;
      const before = (await env.inspect(parent)).childPlans[0];
      now = new Date(startBefore);
      const grant = {
        idempotencyKey: "too-late", expectedInputVersion: 1, childPlanVersion: 1,
        expectedPlanSha256: before.planSha256, expectedStartsUsed: 0,
        maxStarts: 1, maxConcurrent: 1, startBefore,
      };
      const grantPath = "tasks/" + parent + "/child-plan/start-grants";
      expect((await env.api(grantPath, grant)).status).toBe(409);
      expect((await env.api(grantPath,
        { ...grant, startBefore: "2026-03-01T01:00:00.000Z" })).status).toBe(409);
      const after = (await env.inspect(parent)).childPlans[0];
      expect(after.limits).toEqual(before.limits);
      expect(after.startGrants).toEqual([]);
      expect(after.children[0].blockers).toContain("start_window_closed");
      expect((await env.inspect(after.children[0].taskId)).attempts).toHaveLength(0);
      expect(await env.sync()).toEqual([]);
    } finally { await env.close(); tmp.cleanup(); }
  });

});

it("permits only an exact current leaf clarification under the existing ancestor permission and attempt fences", async () => {
  const tmp=createTempDbPath();
  const env=await start(tmp.dbPath,{plan:makePlan(),verifyA:false,scopedGoalInput:{authorize:()=>true}});
  try {
    const {taskId:parent}= (await env.admit("scoped-leaf")).body;
    await env.sync();
    const [assignment]=await env.sync();
    const {taskId,attemptId}=assignment.packet;
    const slot=env.store.getChildSlot(taskId)!;
    expect(slot.childKey).toBe("b");
    await env.api("workers/w/messages",{...envelope(),type:"attempt.accept",taskId,attemptId,inReplyTo:assignment.messageId,
      accepted:true,executionHandle:"leaf-worker"});
    await env.api("workers/w/messages",{...envelope(),type:"attempt.request_input",taskId,attemptId,
      requestId:"leaf-question",kind:"clarification",prompt:"Which timezone?"});
    const ask=JSON.parse(env.store.getTask(taskId)!.pendingInputRequestJson!);
    const cmd={actorId:"host-fixture",conversationId:"leaf",messageId:"child-input",
      expiresAt:new Date(Date.now()+100_000).toISOString(),taskId,attemptId,expectedVersion:1,workerId:"w",
      executionHandle:"leaf-worker",content:"UTC",
      child:{parentTaskId:parent,parentInputVersion:1,childKey:slot.childKey},
      action:{kind:"clarification" as const,requestId:ask.requestId,requestedAt:ask.requestedAt,requestMessageId:ask.requestMessageId}};
    expect(env.router.appendScopedGoalInput({...cmd,child:undefined})).toEqual({status:"stale"});
    expect(env.router.appendScopedGoalInput({...cmd,action:{kind:"revision"}})).toEqual({status:"stale"});
    const before=env.store.getChildPlanControl(parent,1);
    env.router.setTransport(null); // test strictly never-marked HTTP before exposure
    const first=env.router.appendScopedGoalInput(cmd);
    if(first.status!=="recorded")throw Error("missing authorized leaf receipt: "+first.status);
    env.store.updateTask(parent,{revokedActionsJson:'["dispatch_children"]'});
    let synced=await env.api("workers/w/sync",{capabilities});
    expect(synced.body.pendingMessages.some((m:{type:string})=>m.type==="attempt.append_input")).toBe(false);
    expect(env.router.readScopedGoalInputReceipt(cmd.actorId,cmd.conversationId,first.receiptId)).toMatchObject({stage:"retired"});
    expect(env.store.getTask(taskId)?.pendingInputRequestJson).not.toBeNull();
    env.store.updateTask(parent,{revokedActionsJson:"[]"});
    const second=env.router.appendScopedGoalInput({...cmd,messageId:"child-input-fresh"});
    if(second.status!=="recorded")throw Error("missing second receipt: "+second.status);
    synced=await env.api("workers/w/sync",{capabilities});
    const append=synced.body.pendingMessages.find((m:{type:string})=>m.type==="attempt.append_input");
    expect(append).toMatchObject({attemptId,inputVersion:1,content:"UTC",inReplyToRequestId:"leaf-question"});
    await env.api("workers/w/messages",{...envelope(),type:"message.ack",targetMessageId:append.messageId,attemptId,inputVersion:1,stage:"processed"});
    expect(env.router.readScopedGoalInputReceipt(cmd.actorId,cmd.conversationId,second.receiptId)).toMatchObject({stage:"processed"});
    expect(env.store.getChildPlanControl(parent,1)).toEqual(before);
    expect(env.store.getTask(taskId)?.pendingInputRequestJson).toBeNull();
    expect(env.store.getTask(taskId)?.inputVersion).toBe(1);
    expect(env.store.listAttemptsByTask(taskId)).toHaveLength(1);

    await env.api("workers/w/messages",{...envelope(),type:"attempt.request_input",taskId,attemptId,
      requestId:"another-question",kind:"clarification",prompt:"Which month?"});
    const later=JSON.parse(env.store.getTask(taskId)!.pendingInputRequestJson!);
    const third=env.router.appendScopedGoalInput({...cmd,messageId:"after-ack",action:{kind:"clarification",
      requestId:later.requestId,requestedAt:later.requestedAt,requestMessageId:later.requestMessageId}});
    if(third.status!=="recorded")throw Error("missing third receipt: "+third.status);
    const sent=(await env.api("workers/w/sync",{capabilities})).body.pendingMessages
      .find((m:{type:string})=>m.type==="attempt.append_input");
    expect(sent).toBeDefined();
    env.store.updateTask(parent,{revokedActionsJson:'["dispatch_children"]'});
    await env.api("workers/w/messages",{...envelope(),type:"message.ack",targetMessageId:sent.messageId,attemptId,inputVersion:1,stage:"processed"});
    env.store.updateTask(parent,{revokedActionsJson:"[]"});
    expect(env.router.readScopedGoalInputReceipt(cmd.actorId,cmd.conversationId,third.receiptId)).toMatchObject({stage:"retired"});
    expect(env.store.scopedInputs?.quarantined(attemptId)).toBe(true);
    expect(JSON.parse(env.store.getTask(taskId)!.pendingInputRequestJson!).requestId).toBe("another-question");
    expect(env.store.getChildPlanControl(parent,1)).toEqual(before);
  } finally {await env.close();tmp.cleanup();}
});
