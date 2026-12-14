import { describe, expect, it } from "vitest";
import {
  HttpWsServer,
  PluginRegistry,
  RouterService,
  SqliteStore,
} from "../src/core/index.js";
import { PanicWorkPlugin } from "../src/plugins/panic/index.js";
import { type NotificationPayload, definePlugin } from "../src/sdk/index.js";
import { SimulatedWorkerAdapter } from "../examples/sim-worker/simulated-worker.js";
import { WorkerClient } from "../src/worker-sdk/index.js";
import { createTempDbPath, startTestRouter, waitUntil } from "./helpers.js";

describe("P0 result commit race regressions (TOCTOU guards)", () => {
  it("does not mark task COMPLETED when substantive input bumps v1 -> v2 while verifyResult is awaiting", async () => {
    const tmp = createTempDbPath();
    const notifications: NotificationPayload[] = [];
    const store = new SqliteStore(tmp.dbPath);
    const plugins = new PluginRegistry();

    let verifyEntered!: () => void;
    const verifyEnteredPromise = new Promise<void>((r) => {
      verifyEntered = r;
    });
    let releaseVerify!: () => void;
    const releaseVerifyPromise = new Promise<void>((r) => {
      releaseVerify = r;
    });

    const basePanic = new PanicWorkPlugin();
    await plugins.use(
      definePlugin({
        name: "async-verify-panic",
        register(ctx) {
          ctx.registerWorkPlugin({
            name: "panic",
            matches: (e) => basePanic.matches(e),
            deriveGroupKey: (e) => basePanic.deriveGroupKey(e),
            createInitialPlan: (e) => basePanic.createInitialPlan(e),
            async verifyResult(vCtx, result, taskInputVersion) {
              verifyEntered();
              await releaseVerifyPromise;
              // Deliberately returns verified based on pre-await snapshot!
              return basePanic.verifyResult(vCtx, result, taskInputVersion);
            },
          });
          ctx.registerNotifier({
            name: "mem",
            async notify(n) {
              notifications.push(n);
            },
          });
        },
      }),
    );

    const router = new RouterService({
      store,
      plugins,
      allowedWorkers: ["w-1"],
    });
    const server = new HttpWsServer({
      router,
      host: "127.0.0.1",
      port: 0,
      authToken: "race-token",
    });
    const addr = await server.start();

    const adapter = new SimulatedWorkerAdapter({ mode: "controlled" });
    const client = new WorkerClient({
      workerId: "w-1",
      routerUrl: addr.url,
      authToken: "race-token",
      adapter,
      autoReconnect: false,
    });

    try {
      await client.connect();
      const { taskId } = await router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "race", panicType: "panic", topFrame: "race.go:1" },
      });

      await waitUntil(() => store.getTask(taskId!)?.status === "RUNNING", 5000);
      const attemptId = store.getTask(taskId!)!.activeAttemptId!;

      // Worker delivers v1 result; async verifyResult pauses midway
      await adapter.finishAttempt(attemptId, {
        inputVersion: 1,
        conclusion: "Diagnosis based on v1",
      });
      await verifyEnteredPromise;

      // User appends substantive input while verifyResult is still awaiting -> v2!
      const appendRes = await router.appendUserInput(taskId!, {
        content: "Also check shard-3 timeout logs",
        substantive: true,
      });
      expect(appendRes.inputVersion).toBe(2);

      // Now verifyResult resolves with "verified" from stale snapshot
      releaseVerify();

      await waitUntil(
        () => store.getAttempt(attemptId)!.verificationJson !== null,
        3000,
      );

      // Task MUST stay VERIFYING (NOT COMPLETED), evidence retained, verification marked stale
      const task = store.getTask(taskId!)!;
      const att = store.getAttempt(attemptId)!;
      expect(task.inputVersion).toBe(2);
      expect(task.status).toBe("VERIFYING");
      expect(JSON.parse(att.resultJson!).conclusion).toBe("Diagnosis based on v1");
      expect(JSON.parse(att.evidenceJson).length).toBeGreaterThanOrEqual(2);
      expect(JSON.parse(att.verificationJson!).status).toBe("stale");
      expect(
        notifications.some((n) => n.taskId === taskId && n.kind === "stale_result"),
      ).toBe(true);
    } finally {
      releaseVerify();
      await client.stop();
      await server.stop();
      store.close();
      tmp.cleanup();
    }
  });

  it("retains evidence as stale and does not complete task when late result arrives after cancel request or cancellation", async () => {
    const tmp = createTempDbPath();
    const env = await startTestRouter({ dbPath: tmp.dbPath });
    const adapter = new SimulatedWorkerAdapter({
      mode: "controlled",
      cancelConfirmMode: "delayed",
    });
    const client = new WorkerClient({
      workerId: "w-1",
      routerUrl: env.addr.url,
      authToken: "test-secret-token",
      adapter,
      autoReconnect: false,
    });

    try {
      await client.connect();

      // Case A: Late result while attempt is CANCEL_REQUESTED
      const t1 = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "c1", panicType: "panic", topFrame: "c1.go:1" },
      });
      await waitUntil(() => env.store.getTask(t1.taskId!)?.status === "RUNNING", 5000);
      const a1 = env.store.getTask(t1.taskId!)!.activeAttemptId!;

      env.router.requestCancel(t1.taskId!, "stop t1");
      await waitUntil(() => env.store.getAttempt(a1)!.status === "CANCEL_REQUESTED", 3000);

      await adapter.finishAttempt(a1, { conclusion: "Late result during cancel_requested" });
      await waitUntil(() => env.store.getAttempt(a1)!.resultJson !== null, 3000);

      expect(env.store.getTask(t1.taskId!)!.status).not.toBe("COMPLETED");
      expect(env.store.getAttempt(a1)!.status).toBe("CANCEL_REQUESTED");
      expect(JSON.parse(env.store.getAttempt(a1)!.verificationJson!).reasons).toContain(
        "late_result_after_cancel",
      );

      // Case B: Late result after task & attempt are fully CANCELLED
      const t2 = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "c2", panicType: "panic", topFrame: "c2.go:2" },
      });
      await waitUntil(() => env.store.getTask(t2.taskId!)?.status === "RUNNING", 5000);
      const a2 = env.store.getTask(t2.taskId!)!.activeAttemptId!;

      adapter.setCancelConfirmMode("immediate");
      env.router.requestCancel(t2.taskId!, "stop t2");
      await waitUntil(() => env.store.getTask(t2.taskId!)!.status === "CANCELLED", 3000);

      // Late attempt.result sent over HTTP /messages
      const lateRes = await fetch(`${env.addr.url}/api/v1/workers/w-1/messages`, {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          Authorization: "Bearer test-secret-token",
        },
        body: JSON.stringify({
          messageId: "late_after_cancel_1",
          timestamp: new Date().toISOString(),
          type: "attempt.result",
          taskId: t2.taskId!,
          attemptId: a2,
          inputVersion: 1,
          conclusion: "Very late result after CANCELLED",
          evidence: [
            { id: "ev1", kind: "stack_frame", source: "x:1", excerpt: "panic" },
            { id: "ev2", kind: "code_location", source: "x.go:1", excerpt: "bug" },
          ],
          artifacts: [],
          unresolved: [],
        }),
      });
      expect(lateRes.status).toBe(200);
      expect(env.store.getTask(t2.taskId!)!.status).toBe("CANCELLED");
      expect(env.store.getAttempt(a2)!.status).toBe("CANCELLED");
      expect(JSON.parse(env.store.getAttempt(a2)!.resultJson!).conclusion).toBe(
        "Very late result after CANCELLED",
      );
      expect(JSON.parse(env.store.getAttempt(a2)!.verificationJson!).status).toBe("stale");
    } finally {
      await client.stop();
      await env.close();
      tmp.cleanup();
    }
  });

  it("audits a failed superseded attempt's late result without overwriting the newer attempt or task", async () => {
    const tmp = createTempDbPath();
    const env = await startTestRouter({
      dbPath: tmp.dbPath,
      allowedWorkers: ["w-1", "w-2"],
    });

    const adapter1 = new SimulatedWorkerAdapter({
      mode: "controlled",
      capabilities: { supportsQuery: false },
    });
    const client1 = new WorkerClient({
      workerId: "w-1",
      routerUrl: env.addr.url,
      authToken: "test-secret-token",
      adapter: adapter1,
      autoReconnect: false,
    });

    const adapter2 = new SimulatedWorkerAdapter({ mode: "controlled" });
    const client2 = new WorkerClient({
      workerId: "w-2",
      routerUrl: env.addr.url,
      authToken: "test-secret-token",
      adapter: adapter2,
      autoReconnect: false,
    });

    try {
      await client1.connect();
      const { taskId } = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "sup-race", panicType: "panic", topFrame: "sr.go:9" },
      });
      await waitUntil(() => env.store.getTask(taskId!)?.status === "RUNNING", 5000);
      const att1 = env.store.getTask(taskId!)!.activeAttemptId!;

      // Disconnect w-1 so att1 enters NEEDS_RECONCILE, then reconcile att1 as failed -> task OPEN
      await client1.disconnect({ disableAutoReconnect: true });
      await waitUntil(() => env.store.getAttempt(att1)!.status === "NEEDS_RECONCILE", 3000);
      await env.router.reconcileAttemptWithEvidence(taskId!, {
        attemptId: att1,
        outcome: "failed",
        detail: "operator switched worker",
      });

      // Connect w-2 -> picks up new Attempt #2
      await client2.connect();
      await waitUntil(
        () => {
          const t = env.store.getTask(taskId!)!;
          return t.status === "RUNNING" && t.activeAttemptId !== att1;
        },
        5000,
      );
      const att2 = env.store.getTask(taskId!)!.activeAttemptId!;
      expect(att2).not.toBe(att1);

      // Now w-1 reconnects and delivers a late result for superseded att1!
      await client1.connect();
      await adapter1.finishAttempt(att1, {
        inputVersion: 1,
        conclusion: "Superseded att1 late result",
      });

      await waitUntil(() => env.store.listMessagesByTask(taskId!).some(m =>
        m.attemptId === att1 && m.msgType === "attempt.result" && m.deliveryState === "rejected" &&
        m.payloadJson.includes("Superseded att1 late result")), 3000);

      // Task MUST stay RUNNING with activeAttemptId === att2!
      const taskAfterLate = env.store.getTask(taskId!)!;
      expect(taskAfterLate.activeAttemptId).toBe(att2);
      expect(taskAfterLate.status).toBe("RUNNING");
      expect(env.store.getAttempt(att1)).toMatchObject({
        status: "FAILED", error: "operator switched worker", resultJson: null, verificationJson: null,
      });

      // Now att2 finishes and completes the Task cleanly
      await adapter2.finishAttempt(att2, { inputVersion: 1 });
      await waitUntil(() => env.store.getTask(taskId!)!.status === "COMPLETED", 3000);
    } finally {
      await client1.stop();
      await client2.stop();
      await env.close();
      tmp.cleanup();
    }
  });
});
