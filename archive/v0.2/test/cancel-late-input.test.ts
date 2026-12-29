import { describe, expect, it } from "vitest";
import { SimulatedWorkerAdapter } from "../examples/sim-worker/simulated-worker.js";
import type { AttemptRequestInputMessage, RouterMessageAck } from "../src/protocol/index.js";
import { createActionableNotificationPolicy, definePlugin } from "../src/sdk/index.js";
import { WorkerClient } from "../src/worker-sdk/index.js";
import { createTempDbPath, startTestRouter, waitUntil } from "./helpers.js";

const kinds = ["clarification", "permission", "decision"] as const;
const timings = ["outstanding", "before grace", "after grace", "outage"] as const;

describe("late Worker questions during cancellation (#181)", () => {
  it.each(kinds.flatMap(kind => [false, true].flatMap(policy => timings.map(timing => ({ kind, policy, timing })))))(
    "preserves the stop for $kind, policy=$policy, $timing", async ({ kind, policy, timing }) => {
      const tmp = createTempDbPath();
      let time = 100_000;
      const env = await startTestRouter({
        dbPath: tmp.dbPath, now: () => new Date(time),
        heartbeatTimeoutMs: 1_000_000, progressStallTimeoutMs: 1_000_000,
      });
      let online = timing !== "outage";
      await env.plugins.use(definePlugin({
        name: "stop-test",
        register(ctx) {
          if (policy) ctx.registerNotificationPolicy?.(createActionableNotificationPolicy({ graceMs: 1000 }));
          ctx.registerNotifier({ name: "memory", async notify(payload) {
            if (!online) throw new Error("offline");
            env.notifications.push(payload);
          } });
        },
      }));
      const adapter = new SimulatedWorkerAdapter({ mode: "controlled" });
      let release!: () => void;
      const response = new Promise<void>(resolve => { release = resolve; });
      let requested = false;
      adapter.cancelAttempt = async () => {
        requested = true;
        if (timing === "outstanding") await response;
        return { status: "unsupported" };
      };
      let questionId: string | undefined, ack: RouterMessageAck | undefined;
      const client = new WorkerClient({
        workerId: "w-1", routerUrl: env.addr.url, authToken: "test-secret-token", adapter, autoReconnect: false,
        hooks: {
          onBeforeSend(msg) { if (msg.type === "attempt.request_input") questionId = msg.messageId; },
          onBeforeReceive(msg) { if (msg.type === "message.ack" && msg.targetMessageId === questionId) ack = msg; },
        },
      });
      try {
        await client.connect();
        const { taskId } = await env.router.ingestEvent({
          source: "alertmanager", kind: "panic_alert",
          payload: { service: "late-question", panicType: "fixture", topFrame: "test.go:1" },
        });
        const task = () => env.store.getTask(taskId!)!;
        await waitUntil(() => task().status === "RUNNING");
        const attemptId = task().activeAttemptId!;
        const cancel = env.router.requestCancel(taskId!, "stop");
        const unsupported = () => env.store.getMessage(cancel.messageId!)?.deliveryState === "unsupported";
        await waitUntil(() => requested && (timing === "outstanding" || unsupported()));
        expect(env.store.getAttempt(attemptId)?.status).toBe("CANCEL_REQUESTED");
        const key = `cancel_unsupported:${attemptId}:${cancel.messageId}`;
        if (timing === "after grace" || timing === "outage") {
          time += 1150;
          await env.router.tickSupervisor();
          expect(env.notifications).toHaveLength(online ? 1 : 0);
          if (!online) expect(env.store.listPendingNotifications()).toHaveLength(1);
        }
        time += 160;
        await adapter.executions.get(attemptId)!.callbacks.requestInput({ requestId: "q", kind, prompt: "Which column?" });
        await waitUntil(() => !!ack);
        release();
        await waitUntil(unsupported);
        expect(ack?.stage).toBe("processed");
        const row = env.store.getMessage(questionId!)!;
        expect(row.deliveryState).toBe("processed");
        const wire: AttemptRequestInputMessage = JSON.parse(row.payloadJson);
        expect(await env.router.handleWorkerMessage("w-1", wire)).toMatchObject({ stage: "duplicate" });
        expect(await env.router.handleWorkerMessage("w-1", { ...wire, prompt: "Changed" })).toMatchObject({ stage: "rejected" });
        expect(await env.router.handleWorkerMessage("w-1", { ...wire, messageId: "logical-retry" }))
          .toMatchObject({ stage: "processed" });
        online = true;
        time += 1150;
        await env.router.tickSupervisor();
        await env.router.flushPendingNotifications();
        await env.router.flushPendingNotifications();
        expect.soft(env.store.getAttempt(attemptId)?.status).toBe("CANCEL_REQUESTED");
        expect.soft(task()).toMatchObject({ status: "RUNNING", activeAttemptId: attemptId, pendingInputRequestJson: null });
        expect.soft(env.store.listNotificationsByTask(taskId!).filter(n => n.kind === "needs_input")).toEqual([]);
        const raw = env.store.getNotificationByIdempotencyKey(key)!;
        expect(env.notifications.map(p => p.idempotencyKey))
          .toEqual([policy ? `attention:${raw.notificationId}:escalated` : key]);
      } finally {
        release();
        await client.stop();
        await env.close();
        tmp.cleanup();
      }
    });
});
