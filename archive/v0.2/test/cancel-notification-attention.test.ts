import { describe, expect, it } from "vitest";
import { PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import { panicPlugin } from "../src/plugins/panic/index.js";
import type { ActiveExecutionSummary } from "../src/protocol/index.js";
import { createActionableNotificationPolicy, definePlugin, type NotificationPayload } from "../src/sdk/index.js";
import { createTempDbPath } from "./helpers.js";

type Target = { taskId: string; attemptId: string };
type DeliveryHook = (name: string, payload: NotificationPayload) => Promise<void>;

async function scenario(options: { policy?: boolean; sinks?: string[]; hook?: DeliveryHook } = {}) {
  const tmp = createTempDbPath();
  const deliveries: { sink: string; payload: NotificationPayload }[] = [];
  let time = 100_000;
  let seq = 0;
  const now = () => new Date(time);
  const envelope = () => ({ messageId: `test-${++seq}`, timestamp: now().toISOString() });
  const open = async () => {
    const store = new SqliteStore(tmp.dbPath);
    const plugins = new PluginRegistry();
    await plugins.use(panicPlugin);
    await plugins.use(definePlugin({
      name: "cancel-notifications",
      register(ctx) {
        if (options.policy !== false) {
          ctx.registerNotificationPolicy?.(createActionableNotificationPolicy({ graceMs: 1000 }));
        }
        for (const name of options.sinks ?? ["one"]) {
          ctx.registerNotifier({
            name,
            async notify(payload) {
              await options.hook?.(name, payload);
              deliveries.push({ sink: name, payload });
            },
          });
        }
      },
    }));
    const router = new RouterService({
      store, plugins, now, allowedWorkers: ["w-1"],
      heartbeatTimeoutMs: 1_000_000, progressStallTimeoutMs: 1_000_000,
    });
    return { store, router };
  };
  let env = await open();
  const register = (activeExecutions: ActiveExecutionSummary[] = []) => env.router.registerWorker({
    ...envelope(), type: "worker.register", workerId: "w-1",
    capabilities: { runtime: "custom", resources: [], supportsAppendInput: false, supportsQuery: false,
      supportsCancel: true, supportsResume: false, inputAckGranularity: "received", maxConcurrency: 5 },
    activeExecutions, trackedAttempts: [],
  });
  await register();

  const admit = async (label = "cancel") => {
    const { taskId } = await env.router.ingestEvent({
      source: "alertmanager", kind: "panic_alert",
      payload: { service: label, panicType: "panic", topFrame: `${label}.go:1` },
    });
    const attemptId = env.store.getTask(taskId!)!.activeAttemptId!;
    const assign = env.store.listMessagesByTask(taskId!).find(m => m.msgType === "attempt.assign")!;
    const target = { taskId: taskId!, attemptId };
    const ack = await env.router.handleWorkerMessage("w-1", {
      ...envelope(), ...target, type: "attempt.accept", inReplyTo: assign.messageId,
      accepted: true, executionHandle: label,
    });
    expect(ack).toMatchObject({ stage: "processed" });
    return target;
  };
  const cancelAck = async (target: Target, inReplyTo: string, status: "unsupported" | "cancel_confirmed") => {
    const ack = await env.router.handleWorkerMessage("w-1", {
      ...envelope(), ...target, type: "attempt.cancel_ack", inReplyTo, status,
    });
    expect(ack).toMatchObject({ stage: "processed" });
  };
  const cancel = async (target: Target) => {
    const request = env.router.requestCancel(target.taskId, "stop");
    expect(request.status).toBe("cancel_requested");
    await cancelAck(target, request.messageId!, "unsupported");
    return {
      messageId: request.messageId!,
      key: `cancel_unsupported:${target.attemptId}:${request.messageId}`,
    };
  };
  return {
    get store() { return env.store; },
    get router() { return env.router; },
    deliveries, admit, cancel, cancelAck, register, envelope,
    advance(ms: number) { time += ms; },
    async status(target: Target, kind: "progress" | "heartbeat" | "failed") {
      const ack = await env.router.handleWorkerMessage("w-1", {
        ...envelope(), ...target, type: "attempt.status", kind,
        ...(kind === "failed" ? { error: "fixture worker failed" } : {}),
      });
      expect(ack).toMatchObject({ stage: "processed" });
    },
    async restart() {
      env.store.close();
      env = await open();
      await env.router.startupRecovery();
    },
    close() { env.store.close(); tmp.cleanup(); },
  };
}

describe("pending stop across Worker reports (#181)", () => {
  it.each(["cancel_confirmed", "failed"] as const)(
    "preserves cancellation through waiting, restart and retry until %s", async outcome => {
      let online = false;
      const s = await scenario({ hook: async () => { if (!online) throw new Error("offline"); } });
      try {
        const target = await s.admit();
        const stop = s.router.requestCancel(target.taskId, "stop");
        s.advance(100);
        const waiting = { ...s.envelope(), ...target, type: "attempt.status", kind: "waiting" } as const;
        const receive = (msg: typeof waiting) => s.router.handleWorkerMessage("w-1", msg);
        expect(await receive(waiting)).toMatchObject({ stage: "processed" });
        expect(s.store.getMessage(waiting.messageId)?.deliveryState).toBe("processed");
        expect(s.store.getAttempt(target.attemptId)?.lastHeartbeatAt).toBe(waiting.timestamp);
        expect.soft(s.store.getAttempt(target.attemptId)?.status).toBe("CANCEL_REQUESTED");
        expect.soft(s.store.getTask(target.taskId)?.status).toBe("RUNNING");
        await s.cancelAck(target, stop.messageId!, "unsupported");
        s.advance(1150);
        await s.router.tickSupervisor();
        const pending = s.store.listPendingNotifications();
        expect(pending).toMatchObject([{ idempotencyKey: expect.stringMatching(/^attention:.*:escalated$/) }]);
        const [queued] = pending;
        await s.restart();
        expect(await receive(waiting)).toMatchObject({ stage: "duplicate" });
        expect(await receive({ ...waiting, ...s.envelope() })).toMatchObject({ stage: "processed" });
        const late = { ...s.envelope(), ...target, type: "attempt.request_input",
          kind: "clarification", requestId: "q", prompt: "Which column?" } as const;
        expect(await s.router.handleWorkerMessage("w-1", late)).toMatchObject({ stage: "processed" });
        await s.restart();
        expect(await s.router.handleWorkerMessage("w-1", late)).toMatchObject({ stage: "duplicate" });
        online = true;
        await s.router.flushPendingNotifications();
        await s.router.flushPendingNotifications();
        expect(await receive({ ...waiting, ...s.envelope() })).toMatchObject({ stage: "processed" });
        expect(s.deliveries.map(d => d.payload.idempotencyKey)).toEqual([queued.idempotencyKey]);
        expect(s.store.getAttempt(target.attemptId)?.status).toBe("CANCEL_REQUESTED");
        expect(s.store.getTask(target.taskId)).toMatchObject({
          status: "RUNNING", activeAttemptId: target.attemptId, pendingInputRequestJson: null,
        });
        if (outcome === "failed") await s.status(target, "failed");
        else await s.cancelAck(target, stop.messageId!, outcome);
        s.advance(1150);
        await s.router.tickSupervisor();
        const terminal = outcome === "failed" ? "FAILED" : "CANCELLED";
        expect(s.store.getAttempt(target.attemptId)?.status).toBe(terminal);
        expect(s.store.getTask(target.taskId)).toMatchObject({ status: terminal, activeAttemptId: null });
        expect(s.deliveries.map(d => d.payload.attention?.stage))
          .toEqual(outcome === "failed" ? ["escalated", "updated"] : ["escalated"]);
      } finally { s.close(); }
    });

  it.each(["waiting", "running"] as const)("keeps a stop on reconnect without query support (%s)", async state => {
    const s = await scenario();
    try {
      const target = await s.admit(), other = await s.admit("other");
      await s.cancel(target);
      await s.restart();
      await s.register([target, other].map(({ attemptId }) => ({ attemptId, state })));
      expect(s.store.getAttempt(other.attemptId)?.status).toBe(state === "waiting" ? "WAITING_INPUT" : "RUNNING");
      expect(s.store.getAttempt(target.attemptId)?.status).toBe("CANCEL_REQUESTED");
      expect(s.store.getTask(target.taskId)?.status).toBe("RUNNING");
      s.advance(1150);
      await s.router.tickSupervisor();
      expect(s.deliveries.map(d => d.payload.attention?.stage)).toEqual(["escalated"]);
    } finally { s.close(); }
  });

  it("retains an earlier question and its replay checks without blocking another live attempt", async () => {
    const s = await scenario();
    try {
      const target = await s.admit(), live = await s.admit("live");
      const ask = (owner: Target, requestId: string, prompt: string) => s.router.handleWorkerMessage("w-1", {
        ...s.envelope(), ...owner, type: "attempt.request_input", kind: "clarification", requestId, prompt,
      });
      await ask(target, "original", "First?");
      const before = s.store.getTask(target.taskId)!.pendingInputRequestJson;
      expect(before).toBeTruthy();
      await s.cancel(target);
      expect(await ask(target, "original", "Changed")).toMatchObject({ stage: "rejected" });
      expect(await ask(target, "late", "Continue?")).toMatchObject({ stage: "processed" });
      await s.router.handleWorkerMessage("w-1", { ...s.envelope(), ...live, type: "attempt.status", kind: "waiting" });
      expect(s.store.getAttempt(live.attemptId)?.status).toBe("WAITING_INPUT");
      expect(await ask(live, "late", "Continue?")).toMatchObject({ stage: "processed" });
      expect(s.store.getTask(target.taskId)?.pendingInputRequestJson).toBe(before);
      expect(s.store.getAttempt(target.attemptId)?.status).toBe("CANCEL_REQUESTED");
      expect(s.store.getAttempt(live.attemptId)?.status).toBe("WAITING_INPUT");
      expect(s.deliveries.map(d => [d.payload.taskId, d.payload.details?.requestId]))
        .toEqual([[target.taskId, "original"], [live.taskId, "late"]]);
    } finally { s.close(); }
  });
});

describe("unsupported cancellation attention (#178)", () => {
  it.each(["before", "after", "heartbeat"] as const)(
    "keeps the current cancellation actionable across %s grace-period evidence and restart", async (when) => {
      const s = await scenario();
      try {
        const target = await s.admit();
        const original = await s.cancel(target);
        const raw = s.store.getNotificationByIdempotencyKey(original.key)!;
        expect(raw.status).toBe("suppressed");
        expect(s.store.getMessage(original.messageId)?.deliveryState).toBe("unsupported");
        expect(s.deliveries).toEqual([]);
        if (when === "before") {
          s.advance(160);
          await s.status(target, "progress");
          expect(s.deliveries).toEqual([]);
          await s.restart();
          s.advance(991);
        } else {
          s.advance(1151);
          await s.router.tickSupervisor();
          expect(s.deliveries).toHaveLength(1);
          s.advance(160);
          await s.status(target, when === "heartbeat" ? "heartbeat" : "progress");
          await s.restart();
        }
        await s.router.tickSupervisor();
        await s.router.flushPendingNotifications();
        s.advance(60_000);
        await s.router.tickSupervisor();
        await s.router.flushPendingNotifications();

        expect(s.store.getTask(target.taskId)?.activeAttemptId).toBe(target.attemptId);
        expect(s.store.getAttempt(target.attemptId)?.status).toBe("CANCEL_REQUESTED");
        expect(s.deliveries.map(d => d.payload)).toEqual([expect.objectContaining({
          attention: { incidentId: raw.notificationId, stage: "escalated" },
          details: expect.objectContaining({
            diagnosticKeys: [original.key], currentSignalIds: [original.key],
            reason: expect.stringContaining("cancel unsupported"),
            actions: ["inspect_execution", "reconcile_attempt"],
          }),
        })]);
        const escalation = s.store.getNotificationByIdempotencyKey(`attention:${raw.notificationId}:escalated`)!;
        expect(escalation.status).toBe("sent");
        expect(s.store.notificationIncidents.deliveredTo(escalation.notificationId)).toEqual(["one"]);
        expect(s.store.notificationIncidents.getActive(target.taskId)?.incidentId).toBe(raw.notificationId);
        expect(s.store.getNotificationByIdempotencyKey(original.key)).toEqual(raw);
      } finally { s.close(); }
    },
  );

  it("retries a failed escalation after progress and restart without fabricating a receipt", async () => {
    let online = false;
    const s = await scenario({ hook: async () => { if (!online) throw new Error("offline"); } });
    try {
      const target = await s.admit();
      const { key } = await s.cancel(target);
      const raw = s.store.getNotificationByIdempotencyKey(key)!;
      const outboxKey = `attention:${raw.notificationId}:escalated`;
      s.advance(1151);
      await s.router.tickSupervisor();
      const escalation = s.store.getNotificationByIdempotencyKey(outboxKey)!;
      expect(escalation.status).toBe("pending");
      expect(s.store.notificationIncidents.deliveredTo(escalation.notificationId)).toEqual([]);
      s.advance(30);
      await s.status(target, "progress");
      await s.restart();
      expect(s.deliveries).toEqual([]);
      expect(s.store.getNotificationByIdempotencyKey(outboxKey)?.status).toBe("pending");
      online = true;
      await s.router.flushPendingNotifications();
      await s.router.flushPendingNotifications();
      expect(s.deliveries.map(d => d.payload.idempotencyKey)).toEqual([outboxKey]);
      expect(s.store.notificationIncidents.deliveredTo(escalation.notificationId)).toEqual(["one"]);
    } finally { s.close(); }
  });

  it.each(["progress", "confirmed"] as const)("rechecks cancellation between awaited notifiers: %s", async (event) => {
    let entered!: () => void;
    let release!: () => void;
    const started = new Promise<void>(resolve => { entered = resolve; });
    const paused = new Promise<void>(resolve => { release = resolve; });
    const s = await scenario({ sinks: ["one", "two"], hook: async (sink, payload) => {
      if (sink === "one" && payload.attention?.stage === "escalated") { entered(); await paused; }
    } });
    let flushing: Promise<void> | undefined;
    try {
      const target = await s.admit();
      const { key, messageId } = await s.cancel(target);
      const raw = s.store.getNotificationByIdempotencyKey(key)!;
      s.advance(1151);
      flushing = s.router.tickSupervisor();
      await started;
      s.advance(30);
      if (event === "progress") await s.status(target, "progress");
      else await s.cancelAck(target, messageId, "cancel_confirmed");
      release();
      await flushing;
      await s.router.flushPendingNotifications();
      const escalation = s.store.getNotificationByIdempotencyKey(`attention:${raw.notificationId}:escalated`)!;
      const sinks = event === "progress" ? ["one", "two"] : ["one"];
      expect(s.deliveries.map(d => [d.sink, d.payload.attention?.stage])).toEqual(sinks.map(name => [name, "escalated"]));
      expect(s.store.notificationIncidents.deliveredTo(escalation.notificationId)).toEqual(sinks);
      expect(escalation.status).toBe(event === "progress" ? "sent" : "suppressed");
    } finally { release(); await flushing; s.close(); }
  });

  it.each(["version", "phase", "superseded", "completed", "confirmed"] as const)(
    "does not deliver a pending cancellation alert after %s", async (change) => {
      let online = false;
      const s = await scenario({ hook: async () => { if (!online) throw new Error("offline"); } });
      try {
        const target = await s.admit();
        const { key, messageId } = await s.cancel(target);
        const raw = s.store.getNotificationByIdempotencyKey(key)!;
        s.advance(1151);
        await s.router.tickSupervisor();
        const outboxKey = `attention:${raw.notificationId}:escalated`;
        expect(s.store.getNotificationByIdempotencyKey(outboxKey)?.status).toBe("pending");
        // Model persisted task binding/attempt changes; use the real Worker receipt for confirmed cancellation.
        if (change === "version") s.store.updateTask(target.taskId, { inputVersion: 2 });
        else if (change === "phase") s.store.updateTask(target.taskId, { phase: "next" });
        else if (change === "superseded") s.store.updateTask(target.taskId, { activeAttemptId: null });
        else if (change === "completed") s.store.updateTask(target.taskId, { status: "COMPLETED", activeAttemptId: null });
        else await s.cancelAck(target, messageId, "cancel_confirmed");
        online = true;
        await s.restart();
        await s.router.flushPendingNotifications();
        expect(s.deliveries).toEqual([]);
        expect(s.store.getNotificationByIdempotencyKey(outboxKey)?.status).toBe("suppressed");
        expect(s.store.getNotificationByIdempotencyKey(key)).toEqual(raw);
        expect(s.store.notificationIncidents.getActive(target.taskId)).toBeFalsy();
      } finally { s.close(); }
    },
  );

  it("coalesces a later failure into the escalated cancellation case and keeps policy-off behavior", async () => {
    const s = await scenario();
    try {
      const target = await s.admit();
      const { key } = await s.cancel(target);
      const raw = s.store.getNotificationByIdempotencyKey(key)!;
      s.advance(1151);
      await s.router.tickSupervisor();
      s.advance(50);
      await s.status(target, "progress");
      await s.status(target, "failed");
      s.advance(1001);
      await s.router.tickSupervisor();
      await s.router.flushPendingNotifications();
      expect(s.deliveries.map(d => d.payload.attention)).toEqual([
        { incidentId: raw.notificationId, stage: "escalated" },
        { incidentId: raw.notificationId, stage: "updated" },
      ]);
      expect(s.deliveries[1].payload.details?.reason).toContain("fixture worker failed");
      expect(s.store.getNotificationByIdempotencyKey(key)).toEqual(raw);
    } finally { s.close(); }

    const off = await scenario({ policy: false });
    try {
      const target = await off.admit();
      const { key } = await off.cancel(target);
      off.advance(1151);
      await off.status(target, "progress");
      await off.restart();
      await off.router.flushPendingNotifications();
      expect(off.deliveries.map(d => d.payload.idempotencyKey)).toEqual([key]);
      expect(off.deliveries[0].payload.attention).toBeUndefined();
      expect(off.store.getNotificationByIdempotencyKey(key)?.status).toBe("sent");
    } finally { off.close(); }
  });
});
