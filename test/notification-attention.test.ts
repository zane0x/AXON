import { describe, expect, it } from "vitest";
import { createActionableNotificationPolicy, definePlugin, type NotificationPayload } from "../src/sdk/index.js";
import { PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import { panicPlugin } from "../src/plugins/panic/index.js";
import { createTempDbPath, startTestRouter } from "./helpers.js";

const opts = { heartbeatTimeoutMs: 1_000_000, progressStallTimeoutMs: 100 };

describe("actionable notification policy", () => {
  it("aggregates diagnostics per task, survives restart and updates a recovered case only once", async () => {
    const tmp = createTempDbPath();
    let time = 100_000;
    const now = () => new Date(time);
    let env = await startTestRouter({ ...opts, dbPath: tmp.dbPath, now });
    const install = () => env.plugins.use(definePlugin({
      name: "actionable",
      register(ctx) {
        ctx.registerNotificationPolicy?.(createActionableNotificationPolicy({ graceMs: 200, stallGraceMs: 200 }));
      },
    }));
    const register = () => env.router.registerWorker({
      messageId: `worker-${time}`, timestamp: now().toISOString(), type: "worker.register", workerId: "w-1",
      capabilities: { runtime: "custom", resources: [], supportsAppendInput: false, supportsQuery: false,
        supportsCancel: true, supportsResume: false, inputAckGranularity: "received", maxConcurrency: 5 },
      activeExecutions: [],
    });
    const admit = async (service: string) => {
      const { taskId } = await env.router.ingestEvent({
        source: "alertmanager", kind: "panic_alert",
        payload: { service, panicType: "panic", topFrame: `${service}.go:1` },
      });
      const attemptId = env.store.getTask(taskId!)!.activeAttemptId!;
      const assign = env.store.listMessagesByTask(taskId!).find((msg) => msg.msgType === "attempt.assign")!;
      await env.router.handleWorkerMessage("w-1", {
        messageId: `accept-${service}`, timestamp: now().toISOString(), type: "attempt.accept", taskId: taskId!,
        attemptId, inReplyTo: assign.messageId, accepted: true, executionHandle: service,
      });
      return { taskId: taskId!, attemptId };
    };

    try {
      await install();
      await register();
      const first = await admit("first");
      const second = await admit("second");
      const third = await admit("third");
      const status = (task: typeof first, kind: "heartbeat" | "progress" | "failed") =>
        env.router.handleWorkerMessage("w-1", {
          messageId: `${task.taskId}-${kind}-${time}`, timestamp: now().toISOString(), type: "attempt.status",
          ...task, kind, ...(kind === "failed" ? { error: "worker failed after reporting no progress" } : {}),
        });

      time += 110;
      await status(second, "heartbeat");
      await env.router.tickSupervisor();
      expect(env.notifications).toEqual([]);
      expect(env.store.listNotificationsByTask(first.taskId)).toMatchObject([{ status: "suppressed", kind: "anomaly" }]);
      await status(first, "failed");
      expect(env.notifications).toEqual([]);

      time += 211;
      await Promise.all([env.router.tickSupervisor(), env.router.flushPendingNotifications()]);
      const notices = env.notifications.filter((payload) => payload.attention?.stage === "escalated");
      expect(notices).toHaveLength(3);
      expect(notices.find((payload) => payload.taskId === first.taskId)?.details).toMatchObject({
        diagnosticKeys: [expect.stringMatching(/^progress_stall:/), expect.stringMatching(/^anomaly:/)],
        reason: expect.stringContaining("worker failed"),
        attemptedActions: [expect.objectContaining({ action: "attempt.assign" })],
        recommendation: expect.any(String),
        actions: ["inspect_attempt", "retry_task"],
      });

      time++;
      await status(second, "progress");
      await env.router.tickSupervisor();
      const updates = env.notifications.filter((payload) => payload.attention?.stage === "recovered");
      expect(updates).toHaveLength(1);
      expect(updates[0]).toMatchObject({
        taskId: second.taskId,
        attention: {
          incidentId: notices.find((payload) => payload.taskId === second.taskId)?.attention?.incidentId,
          stage: "recovered",
        },
      });

      time++;
      await status(third, "failed");
      expect(env.notifications.filter((payload) => payload.attention?.stage === "updated")).toEqual([]);
      time += 201;
      await env.router.tickSupervisor();
      await env.router.flushPendingNotifications();
      const materialUpdates = env.notifications.filter((payload) => payload.attention?.stage === "updated");
      expect(materialUpdates).toHaveLength(1);
      expect(materialUpdates[0]).toMatchObject({
        taskId: third.taskId,
        attention: {
          incidentId: notices.find((payload) => payload.taskId === third.taskId)?.attention?.incidentId,
          stage: "updated",
        },
        details: { reason: expect.stringContaining("worker failed") },
      });

      await env.close();
      env = await startTestRouter({ ...opts, dbPath: tmp.dbPath, now });
      await install();
      await env.router.startupRecovery();
      await env.router.flushPendingNotifications();
      expect(env.notifications).toEqual([]);
      expect(env.store.listNotificationsByTask(first.taskId).map((n) => n.status)).toEqual(["suppressed", "suppressed", "sent"]);
    } finally {
      await env.close();
      tmp.cleanup();
    }
  });

  it("suppresses a queued escalation when a new input version replaces it, preserving approval and delivery", async () => {
    const tmp = createTempDbPath();
    const notifications: NotificationPayload[] = [];
    const env = await startTestRouter({ ...opts, dbPath: tmp.dbPath });
    const now = new Date().toISOString();
    let allow = true;
    try {
      await env.plugins.use(definePlugin({
        name: "actionable",
        register(ctx) {
          ctx.registerNotificationPolicy?.({
            name: "always",
            decide() { return { action: allow ? "escalate" : "silent" }; },
          });
          ctx.registerNotifier({ name: "memory", async notify() { throw new Error("offline"); } });
        },
      }));
      const { taskId } = await env.router.ingestEvent({
        source: "alertmanager", kind: "panic_alert",
        payload: { service: "blocked", panicType: "panic", topFrame: "blocked.go:1" },
      });
      const insert = (key: string, kind: NotificationPayload["kind"], binding = false) => {
        const task = env.store.getTask(taskId!)!;
        env.store.insertNotification({
          notificationId: key, idempotencyKey: key, taskId: task.taskId, attemptId: null,
          kind, summary: key, payloadJson: JSON.stringify({ idempotencyKey: key, taskId: task.taskId, kind, summary: key }),
          status: "pending", createdAt: now, updatedAt: now,
          ...(binding ? { binding: { inputVersion: task.inputVersion, phase: task.phase } } : {}),
        });
      };
      insert("diagnostic:test", "anomaly", true);
      insert("approval", "needs_input");
      insert("delivery", "result_ready");
      await env.router.flushPendingNotifications();
      expect(env.store.getNotificationByIdempotencyKey("attention:diagnostic:test:escalated")?.status).toBe("pending");

      allow = false;
      await env.plugins.use(definePlugin({
        name: "online",
        register(ctx) {
          ctx.registerNotifier({ name: "memory", async notify(payload) { notifications.push(payload); } });
        },
      }));
      await env.router.flushPendingNotifications();
      expect(notifications.map((payload) => payload.idempotencyKey)).toEqual(["approval", "delivery"]);
      expect(env.store.getNotificationByIdempotencyKey("attention:diagnostic:test:escalated")?.status).toBe("pending");
      env.store.updateTask(taskId!, { inputVersion: 2 });
      allow = true;
      await env.router.flushPendingNotifications();
      expect(notifications.map((payload) => payload.idempotencyKey)).toEqual(["approval", "delivery"]);
      expect(env.store.getNotificationByIdempotencyKey("attention:diagnostic:test:escalated")?.status).toBe("suppressed");
      expect(env.store.getNotificationByIdempotencyKey("diagnostic:test")?.summary).toBe("diagnostic:test");
    } finally {
      await env.close();
      tmp.cleanup();
    }
  });

  it("does not retry a successful sink after another fails and only updates the notified sink after restart", async () => {
    const tmp = createTempDbPath();
    const deliveries: Array<{ sink: string; payload: NotificationPayload }> = [];
    let failedSinkAttempts = 0;
    const open = async (includeHealthy = true) => {
      const store = new SqliteStore(tmp.dbPath);
      const plugins = new PluginRegistry();
      await plugins.use(panicPlugin);
      await plugins.use(definePlugin({
        name: "two-sinks",
        register(ctx) {
          ctx.registerNotificationPolicy?.({ name: "always", decide: () => ({ action: "escalate" }) });
          if (includeHealthy) ctx.registerNotifier({
            name: "healthy",
            async notify(payload) { deliveries.push({ sink: "healthy", payload }); },
          });
          ctx.registerNotifier({
            name: "unavailable",
            async notify(payload) {
              failedSinkAttempts++;
              if (payload.attention?.stage === "escalated") throw new Error("sink unavailable");
              deliveries.push({ sink: "unavailable", payload });
            },
          });
        },
      }));
      return { store, router: new RouterService({ store, plugins, allowedWorkers: [] }) };
    };
    let env = await open();
    try {
      const { taskId } = await env.router.ingestEvent({
        source: "alertmanager", kind: "panic_alert",
        payload: { service: "notifications", panicType: "panic", topFrame: "notifications.go:1" },
      });
      const task = env.store.getTask(taskId!)!;
      const now = new Date().toISOString();
      const diagnostic: NotificationPayload = {
        idempotencyKey: "diagnostic:multi-sink",
        taskId: task.taskId, kind: "anomaly", summary: "multiple sinks",
      };
      env.store.insertNotification({
        notificationId: "case", idempotencyKey: diagnostic.idempotencyKey, taskId: task.taskId,
        attemptId: null, kind: diagnostic.kind, summary: diagnostic.summary, payloadJson: JSON.stringify(diagnostic),
        status: "pending", createdAt: now, updatedAt: now,
        binding: { inputVersion: task.inputVersion, phase: task.phase },
      });
      await env.router.flushPendingNotifications();
      expect(env.store.getNotificationByIdempotencyKey("attention:case:escalated")?.status).toBe("pending");
      expect(failedSinkAttempts).toBe(1);
      expect(deliveries.map(({ sink, payload }) => [sink, payload.attention?.stage])).toEqual([["healthy", "escalated"]]);

      env.store.close();
      env = await open(false);
      await env.router.startupRecovery();
      expect(failedSinkAttempts).toBe(2);
      expect(deliveries).toHaveLength(1);
      env.store.updateTask(task.taskId, { status: "COMPLETED" });
      await env.router.flushPendingNotifications();
      expect(env.store.getNotificationByIdempotencyKey("attention:case:recovered")?.status).toBe("pending");
      expect(deliveries).toHaveLength(1);
      env.store.close();
      env = await open();
      await env.router.startupRecovery();
      await env.router.flushPendingNotifications();
      expect(deliveries.map(({ sink, payload }) => [sink, payload.attention?.stage])).toEqual([
        ["healthy", "escalated"], ["healthy", "recovered"],
      ]);
      expect(failedSinkAttempts).toBe(2);
    } finally {
      env.store.close();
      tmp.cleanup();
    }
  });
});
