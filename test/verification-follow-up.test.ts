import { randomUUID } from "node:crypto";
import { describe, expect, it } from "vitest";
import { PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import type { WorkerMessageAck } from "../src/protocol/index.js";
import { createActionableNotificationPolicy } from "../src/sdk/index.js";
import type { NotificationPayload, ReturnChannel, ReturnEmit, ReturnReply, TaskPlan, WorkPlugin } from "../src/sdk/index.js";
import { createTempDbPath } from "./helpers.js";

const envelope = () => ({ messageId: randomUUID(), timestamp: new Date().toISOString() });
const principal = { principalId: "catalog", revision: "v1" };
const event = { eventId: "one", source: "shelf", kind: "count", occurredAt: new Date().toISOString(), payload: {} };
const normal: NonNullable<WorkPlugin["followUpRejected"]> = ({ remaining }) => remaining
  ? { action: "rework", instructions: "Check the available entries." }
  : { action: "review", summary: "The count differs.", prompt: "Please check the list and confirm the selection." };

async function setup(opts: {
  plan?: Partial<TaskPlan>; untrusted?: boolean; path?: string; revision?: string;
  channel?: Partial<ReturnChannel>; unfiltered?: boolean; decide?: typeof normal;
  verify?: WorkPlugin["verifyResult"]; first?: (body: NotificationPayload) => Promise<void>;
} = {}) {
  const store = new SqliteStore(opts.path ?? ":memory:");
  const plugins = new PluginRegistry();
  const seen: string[] = [], replies: ReturnReply[] = [];
  const plugin: WorkPlugin = {
    name: "count", matches: e => e.kind === "count", deriveGroupKey: () => undefined,
    createInitialPlan: () => ({
      title: "Count", goal: "Count available items", phase: "count",
      authScope: { mode: "read_only", allowedResources: [], allowedActions: [], forbiddenActions: [] },
      context: {}, deliverableSpec: { outputFormat: "text" },
      reworkPolicy: { affinity: "none", maxReworks: 1 }, verificationFollowUp: true, ...opts.plan,
    }),
    verifyResult: opts.verify ?? ((_ctx, result) => ({
      status: result.conclusion === String([true, false, true].filter(Boolean).length) ? "verified" : "rejected",
      summary: "Compared to list", reasons: [],
    })),
    followUpRejected: opts.decide ?? normal,
  };
  await plugins.use({ name: "inventory", register(ctx) {
    ctx.registerWorkPlugin(plugin);
    if (!opts.unfiltered) ctx.registerNotificationPolicy?.(createActionableNotificationPolicy());
    for (const name of ["a", "b"]) ctx.registerNotifier({ name, async notify(body) {
      seen.push(name + ":" + body.kind);
      if (name === "a" && body.kind === "review_required") await opts.first?.(body);
    } });
  } }, opts.untrusted ? undefined : { goalPrincipal: { ...principal, revision: opts.revision ?? principal.revision } });
  let emit!: ReturnEmit;
  const router = new RouterService({ store, plugins, allowedWorkers: ["worker", "catalog"],
    returnChannels: opts.channel && [{
      ...principal, source: "shelf", start(send) { emit = send; }, authorize: () => true,
      deliver(reply) { replies.push(reply); return "sent"; }, ...opts.channel,
    }] });
  await router.startupRecovery();
  await router.startReturnChannels();
  const task = () => store.listTasks()[0];
  const reviews = () => store.listNotificationsByTask(task().taskId).filter(n => n.kind === "review_required");
  async function register(workerId = "worker", inputAckGranularity: "processed" | "submitted" = "processed") {
    await router.registerWorker({ ...envelope(), type: "worker.register", workerId,
      activeExecutions: [], trackedAttempts: [], capabilities: { runtime: "fixture", resources: [],
        supportsQuery: true, supportsCancel: true, supportsResume: false, supportsAppendInput: true,
        inputAckGranularity, maxConcurrency: 2 } });
  }
  async function start(workerId = "worker", granularity: "processed" | "submitted" = "processed") {
    await register(workerId, granularity);
    if (opts.channel) await emit(event, "private");
    else await router.ingestEvent(event);
  }
  async function amend(content = "Count blue items") {
    const { taskId, activeAttemptId } = task();
    const input = await router.appendUserInput(taskId, { content, substantive: true });
    return (overrides: Partial<WorkerMessageAck> = {}) => router.handleWorkerMessage("worker", {
      ...envelope(), type: "message.ack", targetMessageId: input.messageId!,
      attemptId: activeAttemptId!, inputVersion: input.inputVersion, stage: "processed", ...overrides,
    });
  }
  async function reject(beforeResult?: () => Promise<void>, inputVersion = 1) {
    const { taskId, activeAttemptId } = task();
    const attemptId = activeAttemptId!;
    const assignment = store.listMessagesByTask(taskId).find(m => m.msgType === "attempt.assign" && m.attemptId === attemptId)!;
    await router.handleWorkerMessage("worker", { ...envelope(), taskId, attemptId, type: "attempt.accept",
      accepted: true, inReplyTo: assignment.messageId, executionHandle: "job" });
    await beforeResult?.();
    await router.handleWorkerMessage("worker", { ...envelope(), taskId, attemptId, type: "attempt.result",
      inputVersion, conclusion: "3", evidence: [], unresolved: [], artifacts: [] });
    return attemptId;
  }
  return { store, router, plugin, task, seen, reviews, replies, start, register, reject, amend,
    flush: () => router.flushPendingNotifications(),
    async close() { await router.stopReturnChannels(); store.close(); } };
}

const exhausted = { reworkPolicy: { affinity: "none", maxReworks: 0 } } as const;

describe("bounded verification follow-up", () => {
  it.each([
    { untrusted: true }, { plan: { reworkPolicy: { affinity: "none" as const } } },
    { plan: { requiresVerification: false } }, { plan: { childPlanLimits: { maxStarts: 2 } } },
    { plan: { approvalGate: { key: "approval", prompt: "Allow?", requiredForActions: [] } } },
    { plan: { authScope: { mode: "write", allowedResources: [], allowedActions: [], forbiddenActions: [] } } },
  ])("refuses unsupported admission %j", async opts => {
    const env = await setup(opts);
    try {
      await expect(env.start()).rejects.toThrow();
      expect(env.store.listTasks()).toEqual([]);
    } finally { await env.close(); }
  });

  it("does not dispatch to the verifier's own principal", async () => {
    const env = await setup();
    try {
      await env.start("catalog");
      expect(env.task().activeAttemptId).toBeNull();
    } finally { await env.close(); }
  });

  it.each(["withhold", "early", "expired", "revoked", "stale", "cancelled", "unknown", "unresolved"])(
    "does not spend a correction or ask for a decision when %s", async mode => {
      const env = await setup({
        unfiltered: true,
        plan: mode === "expired" ? { reworkPolicy: { affinity: "none", maxReworks: 1, reworkBefore: "2001-01-01T00:00:00Z" } } : {},
        decide: r => mode === "withhold" ? null : normal({ ...r, remaining: mode === "early" ? 0 : r.remaining }),
        async verify({ taskId }) {
          await Promise.resolve();
          if (mode === "revoked") env.router.revokePermission(taskId, { actions: ["rework"], reason: "withdrawn" });
          if (mode === "stale") await env.router.appendUserInput(taskId, { content: "Revised list", substantive: true });
          if (mode === "cancelled") env.router.requestCancel(taskId, "stop");
          if (mode === "unknown") env.store.updateTask(taskId, { status: "UNKNOWN" });
          return { status: mode === "unresolved" ? "needs_review" : "rejected", summary: "Unchecked", reasons: [] };
        },
      });
      try {
        await env.start();
        await env.reject();
        const { taskId } = env.task();
        expect(env.store.listAttemptsByTask(taskId)).toHaveLength(1);
        expect(env.router.describeTaskRework(taskId).reworkBudget?.used).toBe(0);
        expect(env.reviews()).toEqual([]);
        expect(env.seen.filter(s => s.endsWith("result_ready"))).toEqual([]);
        if (mode === "withhold") expect(env.seen).toEqual([]);
      } finally { await env.close(); }
    });

  it("retains an already obsolete result without requiring a new verifier call", async () => {
    let calls = 0;
    const env = await setup({ verify: () => { calls++; throw new Error("stale input"); } });
    try {
      await env.start();
      const { taskId } = env.task();
      const id = await env.reject(async () => {
        await env.router.appendUserInput(taskId, { content: "Replacement list", substantive: true });
      });
      expect(calls).toBe(0);
      expect(JSON.parse(env.store.getAttempt(id)!.verificationJson!).status).toBe("stale");
      expect(env.store.listAttemptsByTask(taskId)).toHaveLength(1);
      expect(env.reviews()).toEqual([]);
    } finally { await env.close(); }
  });

  it.each(["submitted", "wrong-version", "no-version", "no-attempt", "late", "reversed", "contradicted",
    "changed", "revoked", "cancelled", "unknown"])("withholds revised work for %s evidence", async mode => {
    let late: Awaited<ReturnType<typeof env.amend>> | undefined;
    const env = await setup({
      async verify({ taskId }) {
        if (mode === "late") await late!();
        if (mode === "changed") await env.router.appendUserInput(taskId, { content: "Replace", substantive: true });
        if (mode === "revoked") env.router.revokePermission(taskId, { actions: ["rework"], reason: "withdrawn" });
        if (mode === "cancelled") env.router.requestCancel(taskId, "stop");
        if (mode === "unknown") env.store.updateTask(taskId, { status: "UNKNOWN" });
        return { status: "rejected", summary: "Recount", reasons: [] };
      },
    });
    try {
      await env.start("worker", mode === "submitted" ? "submitted" : "processed");
      const multiple = mode === "reversed" || mode === "wrong-version";
      await env.reject(async () => {
        const ack = await env.amend();
        if (mode === "late") late = ack;
        else if (mode === "no-attempt") await ack({ attemptId: undefined });
        else if (mode === "no-version") await ack({ inputVersion: undefined });
        else if (mode === "submitted") await ack({ stage: "submitted" });
        else if (multiple) {
          const second = await env.amend("Count red items");
          if (mode === "wrong-version") await ack({ inputVersion: 3 });
          await second();
          if (mode === "reversed") await ack();
        } else {
          if (mode === "contradicted") await ack({ stage: "rejected" });
          await ack();
        }
      }, multiple ? 3 : 2);
      const { taskId } = env.task();
      expect(env.store.listAttemptsByTask(taskId)).toHaveLength(1);
      expect(env.router.describeTaskRework(taskId).reworkBudget?.used).toBe(0);
      expect(env.reviews()).toEqual([]);
    } finally { await env.close(); }
  });

  it.each(["intact", "context", "receipt", "policy"])("recovers a queued v2 correction with %s evidence", async mode => {
    const tmp = createTempDbPath();
    let env = await setup({ path: tmp.dbPath, plan: { context: { shelf: "west" } } });
    try {
      await env.start();
      await env.reject(async () => {
        const ack = await env.amend();
        await ack();
        env.store.setWorkerOnline("worker", false, new Date().toISOString());
      }, 2);
      const { taskId, contextJson } = env.task();
      expect(env.task().status).toBe("OPEN");
      expect(env.router.describeTaskRework(taskId).reworkBudget).toMatchObject({ used: 1, remaining: 0 });
      if (mode === "context") env.store.updateTask(taskId, { contextJson: JSON.stringify({
        ...JSON.parse(contextJson), reworkInputs: [{ inputVersion: 2, substantive: true, content: "Count red items" }],
      }) });
      if (mode === "receipt") {
        const ack = env.store.listMessagesByTask(taskId).find(m => m.msgType === "message.ack")!;
        env.store.updateMessageDelivery(ack.messageId, "rejected", "uncertain", new Date().toISOString());
      }
      await env.close();
      env = await setup({ path: tmp.dbPath, decide: mode === "policy" ? () => null : normal });
      await env.register();
      env.router.schedulePendingTasks(); // The WS server schedules after sending worker.registered.
      const attempts = env.store.listAttemptsByTask(taskId);
      expect(attempts).toHaveLength(mode === "intact" ? 2 : 1);
      if (mode === "intact") {
        expect(JSON.parse(attempts[1].packetJson)).toMatchObject({ inputVersion: 2, context: { shelf: "west",
          reworkInputs: [{ inputVersion: 2, content: "Count blue items", substantive: true }] } });
        await env.reject(undefined, 2);
        expect(env.seen).toEqual(["a:review_required", "b:review_required"]);
      } else expect(env.seen).toEqual([]);
      expect(env.router.describeTaskRework(taskId).reworkBudget).toMatchObject({ used: 1, remaining: 0 });
    } finally { await env.close(); tmp.cleanup(); }
  });

  it("withholds the next review delivery if a prior assignment's input evidence changes", async () => {
    const env = await setup({
      async first({ taskId }) {
        const receipt = env.store.listMessagesByTask(taskId).find(m => m.msgType === "message.ack")!;
        env.store.updateMessageDelivery(receipt.messageId, "rejected", "uncertain", new Date().toISOString());
      },
    });
    try {
      await env.start();
      await env.reject(async () => {
        const ack = await env.amend();
        await ack();
      }, 2);
      await env.reject(undefined, 2);
      await env.flush();
      expect(env.seen).toEqual(["a:review_required"]);
      expect(env.reviews().map(r => r.status)).toEqual(["suppressed"]);
    } finally { await env.close(); }
  });

  it("rechecks a debited repair before exposing it", async () => {
    let allowed = true;
    const env = await setup({ decide: r => allowed ? normal(r) : null });
    try {
      await env.start();
      await env.reject();
      const { taskId, activeAttemptId } = env.task();
      expect(env.router.describeTaskRework(taskId).reworkBudget).toMatchObject({ used: 1, remaining: 0 });
      expect(activeAttemptId).toBeTruthy();
      allowed = false;
      const sync = async () => (await env.router.syncWorker("worker", { activeExecutions: [], trackedAttempts: [] }))
        .pendingMessages.filter(m => m.type === "attempt.assign");
      expect(await sync()).toEqual([]);
      allowed = true;
      expect(await sync()).toMatchObject([{ packet: { attemptId: activeAttemptId } }]);
    } finally { await env.close(); }
  });

  it.each(["version", "revocation", "resolved", "scope", "proof", "registration", "policy", "unchanged"])(
    "coalesces reentrant flushes and checks %s before the next receiver", async mode => {
      let allowed = true;
      const env = await setup({ plan: exhausted, decide: r => allowed ? normal(r) : null,
        async first(body) {
          await env.flush();
          const { taskId, attemptId } = body;
          if (mode === "version") await env.router.appendUserInput(taskId, { content: "Other list", substantive: true });
          if (mode === "revocation") env.router.revokePermission(taskId, { actions: ["notify"], reason: "stop" });
          if (mode === "resolved") env.store.updateAttempt(attemptId!, { verificationJson: JSON.stringify({ status: "verified" }) });
          if (mode === "scope") env.store.updateTask(taskId, { authScopeJson: JSON.stringify({ mode: "write" }) });
          if (mode === "proof") env.store.updateAttempt(attemptId!, {
            verificationJson: JSON.stringify({ status: "rejected", summary: "Different rejection", reasons: [] }),
          });
          if (mode === "registration") env.plugin.verifyResult = () => ({ status: "rejected", summary: "New", reasons: [] });
          if (mode === "policy") allowed = false;
        } });
      try {
        await env.start();
        await env.reject();
        allowed = true;
        await Promise.all([env.flush(), env.flush()]);
        const current = mode === "unchanged";
        expect(env.reviews().map(r => r.status)).toEqual([current ? "sent" : "suppressed"]);
        expect(env.seen).toEqual(current ? ["a:review_required", "b:review_required"] : ["a:review_required"]);
      } finally { await env.close(); }
    });

  it.each(["permission", "version", "verification", "cancel"])("expires a private review during authorization on %s change", async mode => {
    let called = 0;
    const env = await setup({ channel: {
      async authorize({ taskId, attemptId }) {
        called++;
        await Promise.resolve();
        if (mode === "version") await env.router.appendUserInput(taskId, { content: "New list", substantive: true });
        if (mode === "verification") env.store.updateAttempt(attemptId, { verificationJson: null });
        if (mode === "cancel") env.router.requestCancel(taskId, "stop");
        return mode !== "permission" || called > 1;
      },
    } });
    try {
      await env.start();
      await env.reject();
      await env.reject();
      await env.flush();
      expect(called).toBe(1);
      expect(env.reviews().map(n => n.status)).toEqual(["suppressed"]);
      expect([...env.seen, ...env.replies]).toEqual([]);
    } finally { await env.close(); }
  });

  it("expires a pending review when a fresh independent check resolves the discrepancy", async () => {
    const entries = ["a", "b"];
    const env = await setup({
      verify: (_ctx, result) => ({ status: String(entries.length) === result.conclusion ? "verified" : "rejected",
        summary: "Checked list", reasons: [] }),
      first: async () => { throw new Error("offline"); },
    });
    try {
      await env.start();
      await env.reject();
      const attemptId = await env.reject();
      expect(env.reviews().map(r => r.status)).toEqual(["pending"]);
      entries.push("c");
      await env.router.reverifyAttempt(env.task().taskId, { attemptId, expectedInputVersion: 1 });
      await env.flush();
      expect(env.task().status).toBe("COMPLETED");
      expect(env.reviews().map(r => r.status)).toEqual(["suppressed"]);
      expect(env.seen).toEqual(["a:review_required", "b:review_required", "a:result_ready", "b:result_ready"]);
    } finally { await env.close(); }
  });

  it("rechecks the private rejection after an uncertain delivery is proven absent", async () => {
    const deliveries: string[] = [];
    const env = await setup({ channel: {
      deliver(body) { deliveries.push(body.deliveryId); return "unknown"; },
      async receipt({ taskId }) {
        await env.router.appendUserInput(taskId, { content: "Replace list", substantive: true });
        return "not_sent" as const;
      },
    } });
    try {
      await env.start();
      await env.reject();
      await env.reject();
      await env.flush();
      await env.flush();
      expect(deliveries).toEqual([env.reviews()[0].notificationId]);
      expect(env.reviews()[0].status).toBe("suppressed");
      expect(env.seen).toEqual([]);
    } finally { await env.close(); }
  });

  it("does not hand a pending review to a different verifier revision on restart", async () => {
    const tmp = createTempDbPath();
    let env = await setup({ path: tmp.dbPath, first: async () => { throw new Error("offline"); } });
    try {
      await env.start();
      await env.reject();
      await env.reject();
      expect(env.reviews().map(n => n.status)).toEqual(["pending"]);
      await env.close();
      env = await setup({ path: tmp.dbPath, revision: "v2" });
      await env.flush();
      expect(env.seen).toEqual([]);
      expect(env.reviews().map(n => n.status)).toEqual(["suppressed"]);
    } finally { await env.close(); tmp.cleanup(); }
  });
});
