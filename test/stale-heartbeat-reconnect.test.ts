import path from "node:path";
import { describe, expect, it } from "vitest";
import type { WorkerToRouterMessage } from "../src/protocol/index.js";
import {
  FileWorkerStateStore,
  type WorkerAdapter,
  WorkerClient,
  type WorkerExecutionCallbacks,
} from "../src/worker-sdk/index.js";
import { createTempDbPath, startTestRouter, waitUntil } from "./helpers.js";

function validResult(inputVersion = 1, conclusion = "Completed diagnosis") {
  return {
    inputVersion,
    conclusion,
    evidence: [
      {
        id: "ev-stack",
        kind: "stack_frame",
        source: "panic.log:10",
        excerpt: "panic: runtime error",
      },
      {
        id: "ev-code",
        kind: "code_location",
        source: "handler.go:42",
        excerpt: "missing nil guard",
      },
    ],
    artifacts: [],
    unresolved: [],
  };
}

describe("Issue #78: stale Worker SDK heartbeats after Router cancellation & reconnect", () => {
  it("1. stops heartbeats on reconnect for Router-cancelled attempt when cancel is unsupported and adapter no longer lists it", async () => {
    const tmp = createTempDbPath("axon-stale-hb-");
    const stateFile = path.join(tmp.dir, "worker-state.json");
    let currentTime = new Date("2026-12-19T05:00:00.000Z");
    const advanceClock = (ms: number) => {
      currentTime = new Date(currentTime.getTime() + ms);
    };

    const env = await startTestRouter({
      dbPath: tmp.dbPath,
      heartbeatIntervalMs: 40,
      heartbeatTimeoutMs: 5_000,
      now: () => currentTime,
    });

    const adapter1: WorkerAdapter = {
      capabilities: {
        runtime: "custom",
        resources: [],
        supportsAppendInput: false,
        supportsQuery: true,
        supportsCancel: false,
        supportsResume: false,
        inputAckGranularity: "received",
        maxConcurrency: 2,
      },
      listActiveExecutions: async () => [],
      async startAttempt(packet, callbacks) {
        const executionHandle = `ext-${packet.attemptId}`;
        await callbacks.reportStarted(executionHandle);
        return { accepted: true, executionHandle };
      },
      async queryAttempt() {
        return { found: false, querySupported: true };
      },
    };

    const client1 = new WorkerClient({
      workerId: "w-1",
      routerUrl: env.addr.url,
      authToken: "test-secret-token",
      adapter: adapter1,
      stateStore: new FileWorkerStateStore(stateFile),
      autoReconnect: false,
    });

    let client2: WorkerClient | null = null;
    const postRestartHeartbeats: Array<{ taskId: string; attemptId: string }> = [];

    try {
      await client1.connect();
      const { taskId } = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "checkout", panicType: "panic", topFrame: "pay.go:9" },
      });
      await waitUntil(() => env.store.getTask(taskId!)?.status === "RUNNING");
      const attemptId = env.store.getTask(taskId!)!.activeAttemptId!;
      expect(env.store.getAttempt(attemptId)!.executionHandle).toBe(`ext-${attemptId}`);

      // Cancel on Router while cancel is unsupported; execution later finishes without submitting a result
      advanceClock(1_000);
      const cancelRes = env.router.requestCancel(taskId!, "operator stop");
      expect(cancelRes.status).toBe("cancel_requested");
      await waitUntil(() => env.store.getAttempt(attemptId)!.status === "CANCEL_REQUESTED");
      await waitUntil(
        () => env.store.getMessage(cancelRes.messageId!)?.deliveryState === "unsupported",
      );

      // Disconnect client1 and settle Router cancellation (simulating query/evidence confirming CANCELLED
      // while persisted Worker state still recorded terminal: false on disk)
      await client1.stop();
      advanceClock(1_000);
      await env.router.reconcileAttemptWithEvidence(taskId!, {
        attemptId,
        outcome: "cancelled",
        detail: "external execution stopped without result",
      });
      expect(env.store.getTask(taskId!)!.status).toBe("CANCELLED");
      expect(env.store.getAttempt(attemptId)!.status).toBe("CANCELLED");

      // Snapshot persisted worker store to confirm it had terminal: false before reconnect
      const storeBeforeRestart = new FileWorkerStateStore(stateFile).load()!;
      expect(storeBeforeRestart.activeAttempts[attemptId]).toMatchObject({
        taskId,
        executionHandle: `ext-${attemptId}`,
        terminal: false,
      });

      const cancelledAttemptBeforeRestart = env.store.getAttempt(attemptId)!;

      // Restart WorkerClient with the original state store; adapter confirms no active execution
      const adapter2Starts: string[] = [];
      const adapter2: WorkerAdapter = {
        capabilities: adapter1.capabilities,
        listActiveExecutions: async () => [],
        async startAttempt(packet) {
          adapter2Starts.push(packet.attemptId);
          return { accepted: true, executionHandle: `ext-${packet.attemptId}` };
        },
        async queryAttempt() {
          return { found: false, querySupported: true };
        },
      };

      client2 = new WorkerClient({
        workerId: "w-1",
        routerUrl: env.addr.url,
        authToken: "test-secret-token",
        adapter: adapter2,
        stateStore: new FileWorkerStateStore(stateFile),
        autoReconnect: false,
        hooks: {
          onBeforeSend(msg: WorkerToRouterMessage) {
            if (msg.type === "attempt.status" && msg.kind === "heartbeat") {
              postRestartHeartbeats.push({ taskId: msg.taskId, attemptId: msg.attemptId });
            }
          },
        },
      });

      advanceClock(5_000);
      await client2.connect();
      // Wait across multiple 40ms heartbeat intervals
      await new Promise((r) => setTimeout(r, 260));

      expect(postRestartHeartbeats.filter((h) => h.attemptId === attemptId)).toHaveLength(0);
      expect(adapter2Starts).toHaveLength(0);
      expect(env.store.listAttemptsByTask(taskId!)).toHaveLength(1);

      const cancelledAttemptAfterRestart = env.store.getAttempt(attemptId)!;
      expect(cancelledAttemptAfterRestart.status).toBe("CANCELLED");
      expect(cancelledAttemptAfterRestart.lastHeartbeatAt).toBe(
        cancelledAttemptBeforeRestart.lastHeartbeatAt,
      );
      expect(cancelledAttemptAfterRestart.updatedAt).toBe(
        cancelledAttemptBeforeRestart.updatedAt,
      );

      // Persisted store was updated authoritatively to terminal + cancelRequested
      const storeAfterRestart = new FileWorkerStateStore(stateFile).load()!;
      expect(storeAfterRestart.activeAttempts[attemptId]).toMatchObject({
        taskId,
        terminal: true,
        cancelRequested: true,
      });

      // Late SDK semantic result submission is rejected locally without touching Router
      const lateSubmitter = client2.getAttemptResultSubmitter(attemptId);
      expect(lateSubmitter).toBeDefined();
      const lateSubmitOutcome = await lateSubmitter!.submit({
        conclusion: "Late conclusion after cancel",
        evidence: validResult(1).evidence,
        artifacts: [],
        unresolved: [],
      });
      expect(lateSubmitOutcome).toMatchObject({
        ok: false,
        status: "stale",
        reason: "attempt_cancelled",
      });

      // Late raw attempt.result sent directly cannot complete the cancelled task
      const lateRawRes = await fetch(`${env.addr.url}/api/v1/workers/w-1/messages`, {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          Authorization: "Bearer test-secret-token",
        },
        body: JSON.stringify({
          messageId: "late_raw_after_cancel_1",
          timestamp: new Date().toISOString(),
          type: "attempt.result",
          taskId,
          attemptId,
          ...validResult(1, "Late raw result after cancel"),
        }),
      });
      expect(lateRawRes.status).toBe(200);
      expect(env.store.getTask(taskId!)!.status).toBe("CANCELLED");
      expect(env.store.getAttempt(attemptId)!.status).toBe("CANCELLED");
    } finally {
      if (client2) await client2.stop();
      await client1.stop();
      await env.close();
      tmp.cleanup();
    }
  });

  it("2. Router ignores late heartbeats on CANCELLED/COMPLETED/FAILED attempts and enforces exact binding", async () => {
    const tmp = createTempDbPath("axon-router-term-hb-");
    let currentTime = new Date("2026-12-19T06:00:00.000Z");
    const advanceClock = (ms: number) => {
      currentTime = new Date(currentTime.getTime() + ms);
    };

    const env = await startTestRouter({
      dbPath: tmp.dbPath,
      now: () => currentTime,
    });

    const sendWorkerMsg = async (workerId: string, body: Record<string, unknown>) => {
      const res = await fetch(
        `${env.addr.url}/api/v1/workers/${encodeURIComponent(workerId)}/messages`,
        {
          method: "POST",
          headers: {
            "Content-Type": "application/json",
            Authorization: "Bearer test-secret-token",
          },
          body: JSON.stringify(body),
        },
      );
      return res.json() as Promise<{
        stage: string;
        detail?: string;
        terminalAttempt?: { taskId: string; attemptId: string; workerId: string; status: string };
      }>;
    };

    try {
      await env.router.registerWorker({
        messageId: "reg-w1",
        timestamp: currentTime.toISOString(),
        type: "worker.register",
        workerId: "w-1",
        capabilities: {
          runtime: "custom",
          resources: [],
          supportsAppendInput: false,
          supportsQuery: true,
          supportsCancel: true,
          supportsResume: false,
          inputAckGranularity: "received",
          maxConcurrency: 5,
        },
        activeExecutions: [],
        trackedAttempts: [],
      });

      // Create 3 running attempts -> CANCELLED, COMPLETED, FAILED
      const admitRunning = async (service: string) => {
        const { taskId } = await env.router.ingestEvent({
          source: "alertmanager",
          kind: "panic_alert",
          payload: { service, panicType: "panic", topFrame: `${service}.go:1` },
        });
        const attemptId = env.store.getTask(taskId!)!.activeAttemptId!;
        await env.router.handleWorkerMessage("w-1", {
          messageId: `acc-${attemptId}`,
          timestamp: currentTime.toISOString(),
          type: "attempt.accept",
          taskId: taskId!,
          attemptId,
          inReplyTo: env.store
            .listMessagesByTask(taskId!)
            .find((m) => m.msgType === "attempt.assign" && m.attemptId === attemptId)!.messageId,
          accepted: true,
          executionHandle: `h-${attemptId}`,
        });
        return { taskId: taskId!, attemptId };
      };

      const tCancel = await admitRunning("svc-cancel");
      const tDone = await admitRunning("svc-done");
      const tFail = await admitRunning("svc-fail");

      // 1) Cancelled attempt via cancel_ack cancel_confirmed
      const cancelOut = env.router.requestCancel(tCancel.taskId, "stop");
      await env.router.handleWorkerMessage("w-1", {
        messageId: "cack-1",
        timestamp: currentTime.toISOString(),
        type: "attempt.cancel_ack",
        taskId: tCancel.taskId,
        attemptId: tCancel.attemptId,
        inReplyTo: cancelOut.messageId!,
        status: "cancel_confirmed",
      });

      // 2) Completed attempt
      await env.router.handleWorkerMessage("w-1", {
        messageId: "res-done",
        timestamp: currentTime.toISOString(),
        type: "attempt.result",
        taskId: tDone.taskId,
        attemptId: tDone.attemptId,
        ...validResult(1, "done"),
      });

      // 3) Failed attempt
      await env.router.handleWorkerMessage("w-1", {
        messageId: "st-fail",
        timestamp: currentTime.toISOString(),
        type: "attempt.status",
        taskId: tFail.taskId,
        attemptId: tFail.attemptId,
        kind: "failed",
        error: "boom",
      });

      const snapCancel = env.store.getAttempt(tCancel.attemptId)!;
      const snapDone = env.store.getAttempt(tDone.attemptId)!;
      const snapFail = env.store.getAttempt(tFail.attemptId)!;
      expect(snapCancel.status).toBe("CANCELLED");
      expect(snapDone.status).toBe("COMPLETED");
      expect(snapFail.status).toBe("FAILED");

      // Advance clock and send late heartbeats for each terminal attempt
      advanceClock(15_000);
      for (const [label, row] of [
        ["CANCELLED", snapCancel],
        ["COMPLETED", snapDone],
        ["FAILED", snapFail],
      ] as const) {
        const msgCountBefore = env.store.listMessagesByTask(row.taskId).length;
        const ack = await sendWorkerMsg("w-1", {
          messageId: `late-hb-${label}`,
          timestamp: currentTime.toISOString(),
          type: "attempt.status",
          taskId: row.taskId,
          attemptId: row.attemptId,
          kind: "heartbeat",
          executionHandle: "spoofed-new-handle",
        });
        expect(ack.stage).toBe("rejected");
        expect(ack.terminalAttempt).toEqual({
          taskId: row.taskId,
          attemptId: row.attemptId,
          workerId: "w-1",
          status: label,
        });
        const after = env.store.getAttempt(row.attemptId)!;
        expect(after.lastHeartbeatAt).toBe(row.lastHeartbeatAt);
        expect(after.updatedAt).toBe(row.updatedAt);
        expect(after.executionHandle).toBe(row.executionHandle);
        expect(env.store.listMessagesByTask(row.taskId)).toHaveLength(msgCountBefore);
      }

      // Sync with mixed valid + mismatched taskId/workerId trackedAttempts
      const syncOut = await env.router.syncWorker("w-1", {
        activeExecutions: [],
        trackedAttempts: [
          { taskId: tCancel.taskId, attemptId: tCancel.attemptId },
          { taskId: tDone.taskId, attemptId: tDone.attemptId },
          { taskId: "tsk_wrong", attemptId: tFail.attemptId },
        ],
      });
      expect(syncOut.terminalAttempts).toEqual([
        { taskId: tCancel.taskId, attemptId: tCancel.attemptId, workerId: "w-1", status: "CANCELLED" },
        { taskId: tDone.taskId, attemptId: tDone.attemptId, workerId: "w-1", status: "COMPLETED" },
      ]);

      // Wrong worker syncing about tCancel gets nothing
      const otherSync = await env.router.syncWorker("w-2", {
        activeExecutions: [],
        trackedAttempts: [{ taskId: tCancel.taskId, attemptId: tCancel.attemptId }],
      });
      expect(otherSync.terminalAttempts).toEqual([]);
    } finally {
      await env.close();
      tmp.cleanup();
    }
  });

  it("3. absence from adapter alone does not cancel running or UNKNOWN attempts, keeping both recoverable", async () => {
    const tmp = createTempDbPath("axon-keep-recov-");
    const stateFile = path.join(tmp.dir, "worker-state.json");
    const env = await startTestRouter({
      dbPath: tmp.dbPath,
      heartbeatIntervalMs: 40,
      heartbeatTimeoutMs: 5_000,
    });

    let attachedCallbacks: WorkerExecutionCallbacks | null = null;
    let queryMode: "running" | "unknown" = "running";
    const startHistory: string[] = [];
    const postRestartHeartbeats: string[] = [];

    const adapter1: WorkerAdapter = {
      capabilities: {
        runtime: "custom",
        resources: [],
        supportsAppendInput: false,
        supportsQuery: true,
        supportsCancel: false,
        supportsResume: false,
        inputAckGranularity: "received",
        maxConcurrency: 2,
      },
      listActiveExecutions: async () => [],
      async startAttempt(packet) {
        startHistory.push(packet.attemptId);
        return { accepted: true, executionHandle: `h-${packet.attemptId}` };
      },
    };

    const client1 = new WorkerClient({
      workerId: "w-1",
      routerUrl: env.addr.url,
      authToken: "test-secret-token",
      adapter: adapter1,
      stateStore: new FileWorkerStateStore(stateFile),
      autoReconnect: false,
    });
    let client2: WorkerClient | null = null;
    let client3: WorkerClient | null = null;

    try {
      await client1.connect();
      const tRun = (
        await env.router.ingestEvent({
          source: "alertmanager",
          kind: "panic_alert",
          payload: { service: "still-running", panicType: "panic", topFrame: "run.go:1" },
        })
      ).taskId!;
      const tUnk = (
        await env.router.ingestEvent({
          source: "alertmanager",
          kind: "panic_alert",
          payload: { service: "unknown-state", panicType: "panic", topFrame: "unk.go:1" },
        })
      ).taskId!;

      await waitUntil(
        () =>
          env.store.getTask(tRun)?.status === "RUNNING" &&
          env.store.getTask(tUnk)?.status === "RUNNING",
      );
      const aRun = env.store.getTask(tRun)!.activeAttemptId!;
      const aUnk = env.store.getTask(tUnk)!.activeAttemptId!;

      // Abrupt disconnect moves both to NEEDS_RECONCILE
      await client1.disconnect({ disableAutoReconnect: true });
      await client1.stop();
      await waitUntil(
        () =>
          env.store.getAttempt(aRun)!.status === "NEEDS_RECONCILE" &&
          env.store.getAttempt(aUnk)!.status === "NEEDS_RECONCILE",
      );

      // Restart client2 where listActiveExecutions returns [] (adapter omits both),
      // query reports running for aRun and unknown for aUnk.
      const adapter2: WorkerAdapter = {
        capabilities: adapter1.capabilities,
        listActiveExecutions: async () => [],
        async startAttempt(packet) {
          startHistory.push(packet.attemptId);
          return { accepted: true, executionHandle: `h-${packet.attemptId}` };
        },
        async queryAttempt(attemptId) {
          if (attemptId === aRun && queryMode === "running") {
            return {
              found: true,
              querySupported: true,
              executionHandle: `h-${aRun}`,
              state: "running",
              inputVersion: 1,
            };
          }
          return {
            found: true,
            querySupported: true,
            executionHandle: `h-${aUnk}`,
            state: "unknown",
            inputVersion: 1,
          };
        },
        attachAttempt(ref, callbacks) {
          if (ref.attemptId === aRun) attachedCallbacks = callbacks;
        },
      };

      client2 = new WorkerClient({
        workerId: "w-1",
        routerUrl: env.addr.url,
        authToken: "test-secret-token",
        adapter: adapter2,
        stateStore: new FileWorkerStateStore(stateFile),
        autoReconnect: false,
        hooks: {
          onBeforeSend(msg) {
            if (msg.type === "attempt.status" && msg.kind === "heartbeat") {
              postRestartHeartbeats.push(msg.attemptId);
            }
          },
        },
      });
      await client2.connect();

      await waitUntil(() => env.store.getAttempt(aRun)!.status === "RUNNING");
      await waitUntil(() => env.store.getAttempt(aUnk)!.status === "UNKNOWN");
      await waitUntil(() => attachedCallbacks !== null);
      // Still-running execution continues sending heartbeats (neither cancelled)
      await waitUntil(() => postRestartHeartbeats.includes(aRun));

      // Complete running execution via attached callbacks -> no re-dispatch
      await attachedCallbacks!.deliverResult(validResult(1, "Recovered running job"));
      await waitUntil(() => env.store.getTask(tRun)!.status === "COMPLETED");
      expect(startHistory).toEqual([aRun, aUnk]);

      // UNKNOWN attempt stays UNKNOWN and recoverable via external evidence
      expect(env.store.getAttempt(aUnk)!.status).toBe("UNKNOWN");
      await env.router.reconcileAttemptWithEvidence(tUnk, {
        attemptId: aUnk,
        outcome: "completed",
        result: validResult(1, "Recovered unknown job"),
      });
      expect(env.store.getTask(tUnk)!.status).toBe("COMPLETED");

      // Reconnecting again now receives COMPLETED terminalAttempts for both
      const finalHeartbeats: string[] = [];
      await client2.stop();
      client2 = null;
      client3 = new WorkerClient({
        workerId: "w-1",
        routerUrl: env.addr.url,
        authToken: "test-secret-token",
        adapter: adapter2,
        stateStore: new FileWorkerStateStore(stateFile),
        autoReconnect: false,
        hooks: {
          onBeforeSend(msg) {
            if (msg.type === "attempt.status" && msg.kind === "heartbeat") {
              finalHeartbeats.push(msg.attemptId);
            }
          },
        },
      });
      await client3.connect();
      await new Promise((r) => setTimeout(r, 150));
      expect(finalHeartbeats).toHaveLength(0);
    } finally {
      if (client3) await client3.stop();
      if (client2) await client2.stop();
      await client1.stop();
      await env.close();
      tmp.cleanup();
    }
  });

  it("4. preserves outbox flushing and deduplication when cancelled and offline-completed attempts coexist across restart", async () => {
    const tmp = createTempDbPath("axon-outbox-coexist-");
    const stateFile = path.join(tmp.dir, "worker-state.json");
    const env = await startTestRouter({
      dbPath: tmp.dbPath,
      heartbeatIntervalMs: 40,
      heartbeatTimeoutMs: 5_000,
    });

    const adapter1Callbacks = new Map<string, WorkerExecutionCallbacks>();
    const adapter1: WorkerAdapter = {
      capabilities: {
        runtime: "custom",
        resources: [],
        supportsAppendInput: false,
        supportsQuery: true,
        supportsCancel: false,
        supportsResume: false,
        inputAckGranularity: "received",
        maxConcurrency: 2,
      },
      listActiveExecutions: async () => [],
      async startAttempt(packet, callbacks) {
        adapter1Callbacks.set(packet.attemptId, callbacks);
        await callbacks.reportStarted(`h-${packet.attemptId}`);
        return { accepted: true, executionHandle: `h-${packet.attemptId}` };
      },
      async queryAttempt() {
        return { found: false, querySupported: true };
      },
    };

    const client1 = new WorkerClient({
      workerId: "w-1",
      routerUrl: env.addr.url,
      authToken: "test-secret-token",
      adapter: adapter1,
      stateStore: new FileWorkerStateStore(stateFile),
      autoReconnect: false,
    });
    let client2: WorkerClient | null = null;
    const heartbeatsAfterRestart: string[] = [];

    try {
      await client1.connect();
      const tCancelled = (
        await env.router.ingestEvent({
          source: "alertmanager",
          kind: "panic_alert",
          payload: { service: "co-cancel", panicType: "panic", topFrame: "cc.go:1" },
        })
      ).taskId!;
      const tCompleted = (
        await env.router.ingestEvent({
          source: "alertmanager",
          kind: "panic_alert",
          payload: { service: "co-complete", panicType: "panic", topFrame: "cd.go:1" },
        })
      ).taskId!;

      await waitUntil(
        () =>
          env.store.getTask(tCancelled)?.status === "RUNNING" &&
          env.store.getTask(tCompleted)?.status === "RUNNING",
      );
      const aCancelled = env.store.getTask(tCancelled)!.activeAttemptId!;
      const aCompleted = env.store.getTask(tCompleted)!.activeAttemptId!;

      // Disconnect client1; deliver result offline for aCompleted; cancel tCancelled on Router
      await client1.disconnect({ disableAutoReconnect: true });
      await adapter1Callbacks.get(aCompleted)!.deliverResult(
        validResult(1, "Finished offline before restart"),
      );
      await client1.stop();

      env.router.requestCancel(tCancelled, "operator stop");
      await env.router.reconcileAttemptWithEvidence(tCancelled, {
        attemptId: aCancelled,
        outcome: "cancelled",
        detail: "stopped without result",
      });
      expect(env.store.getAttempt(aCancelled)!.status).toBe("CANCELLED");

      // Restart client2 -> outbox flushes tCompleted while aCancelled emits 0 heartbeats
      const adapter2Starts: string[] = [];
      const adapter2: WorkerAdapter = {
        capabilities: adapter1.capabilities,
        listActiveExecutions: async () => [],
        async startAttempt(packet) {
          adapter2Starts.push(packet.attemptId);
          return { accepted: true };
        },
        async queryAttempt() {
          return { found: false, querySupported: true };
        },
      };

      client2 = new WorkerClient({
        workerId: "w-1",
        routerUrl: env.addr.url,
        authToken: "test-secret-token",
        adapter: adapter2,
        stateStore: new FileWorkerStateStore(stateFile),
        autoReconnect: false,
        hooks: {
          onBeforeSend(msg) {
            if (msg.type === "attempt.status" && msg.kind === "heartbeat") {
              heartbeatsAfterRestart.push(msg.attemptId);
            }
          },
        },
      });
      await client2.connect();

      await waitUntil(() => env.store.getTask(tCompleted)!.status === "COMPLETED");
      await new Promise((r) => setTimeout(r, 200));

      expect(adapter2Starts).toHaveLength(0);
      expect(heartbeatsAfterRestart.filter((id) => id === aCancelled)).toHaveLength(0);
      expect(
        env.store.listMessagesByTask(tCompleted).filter((m) => m.msgType === "attempt.result"),
      ).toHaveLength(1);
    } finally {
      if (client2) await client2.stop();
      await client1.stop();
      await env.close();
      tmp.cleanup();
    }
  });

  it("5. settles CANCEL_REQUESTED to CANCELLED on reconnect query not_found without reopening task and halts further heartbeats", async () => {
    const tmp = createTempDbPath("axon-cancel-query-nf-");
    const stateFile = path.join(tmp.dir, "worker-state.json");
    const env = await startTestRouter({
      dbPath: tmp.dbPath,
      heartbeatIntervalMs: 40,
      heartbeatTimeoutMs: 5_000,
    });

    const adapter1: WorkerAdapter = {
      capabilities: {
        runtime: "custom",
        resources: [],
        supportsAppendInput: false,
        supportsQuery: true,
        supportsCancel: false,
        supportsResume: false,
        inputAckGranularity: "received",
        maxConcurrency: 2,
      },
      listActiveExecutions: async () => [],
      async startAttempt(packet, callbacks) {
        await callbacks.reportStarted(`ext-${packet.attemptId}`);
        return { accepted: true, executionHandle: `ext-${packet.attemptId}` };
      },
      async queryAttempt() {
        return { found: false, querySupported: true };
      },
    };

    const client1 = new WorkerClient({
      workerId: "w-1",
      routerUrl: env.addr.url,
      authToken: "test-secret-token",
      adapter: adapter1,
      stateStore: new FileWorkerStateStore(stateFile),
      autoReconnect: false,
    });
    let client2: WorkerClient | null = null;
    const heartbeatsPostQuery: string[] = [];
    let querySettledAt = 0;

    try {
      await client1.connect();
      const { taskId } = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "q-nf", panicType: "panic", topFrame: "qnf.go:3" },
      });
      await waitUntil(() => env.store.getTask(taskId!)?.status === "RUNNING");
      const attemptId = env.store.getTask(taskId!)!.activeAttemptId!;

      env.router.requestCancel(taskId!, "operator stop");
      await waitUntil(() => env.store.getAttempt(attemptId)!.status === "CANCEL_REQUESTED");
      await client1.stop();

      // Reconnect while still CANCEL_REQUESTED; Router queries attempt and receives found: false
      client2 = new WorkerClient({
        workerId: "w-1",
        routerUrl: env.addr.url,
        authToken: "test-secret-token",
        adapter: adapter1,
        stateStore: new FileWorkerStateStore(stateFile),
        autoReconnect: false,
        hooks: {
          onBeforeSend(msg) {
            if (querySettledAt > 0 && msg.type === "attempt.status" && msg.kind === "heartbeat") {
              heartbeatsPostQuery.push(msg.attemptId);
            }
          },
        },
      });
      await client2.connect();
      await waitUntil(() => env.store.getTask(taskId!)!.status === "CANCELLED");
      expect(env.store.getAttempt(attemptId)!.status).toBe("CANCELLED");

      querySettledAt = Date.now();
      const cancelledSnap = env.store.getAttempt(attemptId)!;
      await new Promise((r) => setTimeout(r, 200));

      expect(heartbeatsPostQuery).toHaveLength(0);
      expect(env.store.getAttempt(attemptId)!.lastHeartbeatAt).toBe(cancelledSnap.lastHeartbeatAt);
      expect(env.store.getAttempt(attemptId)!.updatedAt).toBe(cancelledSnap.updatedAt);
      expect(env.store.listAttemptsByTask(taskId!)).toHaveLength(1);
    } finally {
      if (client2) await client2.stop();
      await client1.stop();
      await env.close();
      tmp.cleanup();
    }
  });
});
