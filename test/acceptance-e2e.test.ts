import crypto from "node:crypto";
import { describe, expect, it } from "vitest";
import { WebSocket } from "ws";
import { SimulatedWorkerAdapter } from "../examples/sim-worker/simulated-worker.js";
import { WorkerClient } from "../src/worker-sdk/index.js";
import { createTempDbPath, startTestRouter, waitUntil } from "./helpers.js";

describe("AXON SPA cross-device E2E acceptance suite", () => {
  it("1. enforces auth & allowlist, registers worker, declares capabilities, and accepts task", async () => {
    const tmp = createTempDbPath();
    const env = await startTestRouter({
      dbPath: tmp.dbPath,
      authToken: "secret-123",
      allowedWorkers: ["w-1"],
    });

    try {
      // Unauthorized HTTP
      const unauthRes = await fetch(`${env.addr.url}/api/v1/tasks`);
      expect(unauthRes.status).toBe(401);

      // Unauthorized WS
      await expect(
        new Promise<void>((resolve, reject) => {
          const ws = new WebSocket(`${env.addr.wsUrl}/ws/workers/w-1`, {
            headers: { Authorization: "Bearer wrong" },
          });
          ws.once("open", () => resolve());
          ws.once("error", (e) => reject(e));
        }),
      ).rejects.toThrow();

      // Non-allowlisted worker WS
      await expect(
        new Promise<void>((resolve, reject) => {
          const ws = new WebSocket(`${env.addr.wsUrl}/ws/workers/intruder`, {
            headers: { Authorization: "Bearer secret-123" },
          });
          ws.once("open", () => resolve());
          ws.once("error", (e) => reject(e));
        }),
      ).rejects.toThrow();

      // Valid worker connects & accepts panic task
      const adapter = new SimulatedWorkerAdapter({
        mode: "controlled",
        capabilities: {
          runtime: "sim-codex",
          resources: ["repo:orders"],
        },
      });
      const client = new WorkerClient({
        workerId: "w-1",
        routerUrl: env.addr.url,
        authToken: "secret-123",
        adapter,
        autoReconnect: false,
      });
      await client.connect();

      const workerRow = env.store.getWorker("w-1");
      expect(workerRow?.online).toBe(true);
      expect(workerRow?.runtime).toBe("sim-codex");

      const ingested = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: {
          service: "orders",
          panicType: "nil_deref",
          topFrame: "orders.go:12",
        },
      });
      expect(ingested.taskId).toBeTruthy();

      await waitUntil(
        () => env.store.getTask(ingested.taskId!)?.status === "RUNNING",
        5000,
        20,
        "task RUNNING",
      );

      const task = env.store.getTask(ingested.taskId!)!;
      expect(task.activeAttemptId).toBeTruthy();
      const att = env.store.getAttempt(task.activeAttemptId!)!;
      expect(att.status).toBe("RUNNING");
      expect(att.executionHandle).toMatch(/^sim_/);
      expect(adapter.startCounts.get(att.attemptId)).toBe(1);

      await client.stop();
    } finally {
      await env.close();
      tmp.cleanup();
    }
  });

  it("2. separates heartbeat vs progress, bumps inputVersion only on substantive input, and deduplicates", async () => {
    const tmp = createTempDbPath();
    const env = await startTestRouter({
      dbPath: tmp.dbPath,
      heartbeatIntervalMs: 60,
    });

    const adapter = new SimulatedWorkerAdapter({
      mode: "controlled",
      capabilities: {
        supportsAppendInput: true,
        inputAckGranularity: "processed",
      },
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
      const { taskId } = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "pay", panicType: "oom", topFrame: "pay.go:5" },
      });

      await waitUntil(
        () => env.store.getTask(taskId!)?.status === "RUNNING",
        5000,
      );
      const attemptId = env.store.getTask(taskId!)!.activeAttemptId!;

      // Wait for at least one heartbeat to land
      await waitUntil(
        () => env.store.getAttempt(attemptId)!.lastHeartbeatAt !== null,
        3000,
        20,
        "heartbeat recorded",
      );
      // Heartbeat MUST NOT count as progress
      expect(env.store.getAttempt(attemptId)!.lastProgressAt).toBeNull();

      // Emit meaningful progress checkpoint
      await adapter.emitProgress(attemptId, "cp_stack", "Located stack frame", [
        {
          id: "ev_1",
          kind: "stack_frame",
          source: "pay.log:5",
          excerpt: "panic: oom",
        },
      ]);
      await waitUntil(
        () => env.store.getAttempt(attemptId)!.lastCheckpointId === "cp_stack",
        3000,
      );
      expect(env.store.getAttempt(attemptId)!.lastProgressAt).not.toBeNull();

      // Non-substantive input does NOT bump inputVersion
      const nonSub = await env.router.appendUserInput(taskId!, {
        content: "thanks, keep going",
        substantive: false,
      });
      expect(nonSub.inputVersion).toBe(1);
      expect(nonSub.delivered).toBe(true);

      // Substantive input bumps inputVersion 1 -> 2 and worker acks honestly
      const sub = await env.router.appendUserInput(taskId!, {
        content: "Focus on commit abc123 in pay-worker",
        substantive: true,
      });
      expect(sub.inputVersion).toBe(2);
      expect(sub.delivered).toBe(true);

      await waitUntil(
        () => env.store.getAttempt(attemptId)!.acceptedInputVersion === 2,
        3000,
        20,
        "acceptedInputVersion=2",
      );
      const outboundMsg = env.store.getMessage(sub.messageId!)!;
      expect(outboundMsg.deliveryState).toBe("processed");

      // Duplicate inbound message via HTTP /messages is deduplicated
      const dupPayload = {
        messageId: "dup_msg_fixed_1",
        timestamp: new Date().toISOString(),
        type: "attempt.status",
        taskId,
        attemptId,
        kind: "progress",
        checkpointId: "cp_dup",
        summary: "dup check",
      };
      const r1 = await fetch(
        `${env.addr.url}/api/v1/workers/w-1/messages`,
        {
          method: "POST",
          headers: {
            "Content-Type": "application/json",
            Authorization: "Bearer test-secret-token",
          },
          body: JSON.stringify(dupPayload),
        },
      );
      expect((await r1.json()).stage).toBe("processed");

      const r2 = await fetch(
        `${env.addr.url}/api/v1/workers/w-1/messages`,
        {
          method: "POST",
          headers: {
            "Content-Type": "application/json",
            Authorization: "Bearer test-secret-token",
          },
          body: JSON.stringify(dupPayload),
        },
      );
      expect((await r2.json()).stage).toBe("duplicate");
    } finally {
      await client.stop();
      await env.close();
      tmp.cleanup();
    }
  });

  it("3. handles worker clarification request -> user reply -> completion", async () => {
    const tmp = createTempDbPath();
    const env = await startTestRouter({ dbPath: tmp.dbPath });
    const adapter = new SimulatedWorkerAdapter({ mode: "controlled" });
    const client = new WorkerClient({
      workerId: "w-1",
      routerUrl: env.addr.url,
      authToken: "test-secret-token",
      adapter,
      autoReconnect: false,
    });

    try {
      await client.connect();
      const { taskId } = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "auth", panicType: "panic", topFrame: "jwt.go:99" },
      });
      await waitUntil(
        () => env.store.getTask(taskId!)?.status === "RUNNING",
        5000,
      );
      const attemptId = env.store.getTask(taskId!)!.activeAttemptId!;

      await adapter.requestClarification(
        attemptId,
        "req_env_1",
        "Which cluster emitted this panic: prod-east or prod-west?",
        ["prod-east", "prod-west"],
      );

      await waitUntil(
        () => env.store.getTask(taskId!)?.status === "WAITING_INPUT",
        3000,
      );
      expect(
        env.notifications.some((n) => n.kind === "needs_input"),
      ).toBe(true);

      // Operator replies via Router
      const replyRes = await env.router.appendUserInput(taskId!, {
        content: "prod-east",
        substantive: true,
        replyToRequestId: "req_env_1",
      });
      expect(replyRes.delivered).toBe(true);

      await waitUntil(
        () =>
          adapter.executions.get(attemptId)!.appendedInputs.some(
            (i) => i.content === "prod-east" && i.inReplyToRequestId === "req_env_1",
          ),
        3000,
      );

      await adapter.finishAttempt(attemptId, { inputVersion: 2 });
      await waitUntil(
        () => env.store.getTask(taskId!)?.status === "COMPLETED",
        3000,
      );
    } finally {
      await client.stop();
      await env.close();
      tmp.cleanup();
    }
  });

  it("4. recovers after worker sleep + Router restart on same SQLite DB and ignores stale socket close", async () => {
    const tmp = createTempDbPath();
    let env = await startTestRouter({ dbPath: tmp.dbPath });
    const adapter = new SimulatedWorkerAdapter({ mode: "controlled" });
    const client = new WorkerClient({
      workerId: "w-1",
      routerUrl: env.addr.url,
      authToken: "test-secret-token",
      adapter,
      autoReconnect: false,
    });

    try {
      await client.connect();
      const { taskId } = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "gateway", panicType: "panic", topFrame: "gw.go:7" },
      });
      await waitUntil(
        () => env.store.getTask(taskId!)?.status === "RUNNING",
        5000,
      );
      const origAttemptId = env.store.getTask(taskId!)!.activeAttemptId!;
      const origHandle = env.store.getAttempt(origAttemptId)!.executionHandle!;

      // Abruptly disconnect worker (simulate laptop sleep) AND stop Router
      await client.disconnect({ disableAutoReconnect: true });
      await env.close();

      // Restart Router on the SAME disk SQLite database
      env = await startTestRouter({ dbPath: tmp.dbPath });
      expect(env.store.getAttempt(origAttemptId)!.status).toBe("NEEDS_RECONCILE");
      expect(env.store.getTask(taskId!)!.status).toBe("NEEDS_RECONCILE");

      // Worker wakes up & reconnects to restarted Router
      client.setRouterUrl(env.addr.url);
      await client.connect();

      // Router reconciles original Attempt via attempt.query WITHOUT launching a duplicate!
      await waitUntil(
        () => env.store.getAttempt(origAttemptId)!.status === "RUNNING",
        5000,
        20,
        "attempt reconciled back to RUNNING",
      );
      expect(env.store.listAttemptsByTask(taskId!)).toHaveLength(1);
      expect(env.store.getAttempt(origAttemptId)!.executionHandle).toBe(origHandle);
      expect(adapter.totalStarts).toBe(1);

      // Stale socket residue check: open an extra socket for w-1 to take over,
      // wait until w-1 active, actually simulate old socket closing AFTER new socket took over:
      const oldWs = new WebSocket(`${env.addr.wsUrl}/ws/workers/w-1`, {
        headers: { Authorization: "Bearer test-secret-token" },
      });
      await new Promise<void>((r) => oldWs.once("open", () => r()));

      const newClient = new WorkerClient({
        workerId: "w-1",
        routerUrl: env.addr.url,
        authToken: "test-secret-token",
        adapter,
        autoReconnect: false,
      });
      await newClient.connect();

      // Now close the stale socket — Router MUST NOT mark w-1 offline or touch active attempt!
      await new Promise<void>((r) => {
        oldWs.once("close", () => r());
        oldWs.close();
      });
      await new Promise((r) => setTimeout(r, 50));

      expect(env.store.getWorker("w-1")!.online).toBe(true);
      expect(env.store.getAttempt(origAttemptId)!.status).toBe("RUNNING");

      await adapter.finishAttempt(origAttemptId);
      await waitUntil(
        () => env.store.getTask(taskId!)?.status === "COMPLETED",
        3000,
      );
      await newClient.stop();
    } finally {
      await client.stop();
      await env.close();
      tmp.cleanup();
    }
  });

  it("5a. reconciles lost accept-ack across Router restart via attempt.query with zero duplicate launch", async () => {
    const tmp = createTempDbPath();
    let env = await startTestRouter({ dbPath: tmp.dbPath });
    const adapter = new SimulatedWorkerAdapter({
      mode: "controlled",
      capabilities: { supportsQuery: true },
    });

    // Drop EVERY attempt.accept on the wire so Router never receives it!
    const client = new WorkerClient({
      workerId: "w-1",
      routerUrl: env.addr.url,
      authToken: "test-secret-token",
      adapter,
      autoReconnect: false,
      hooks: {
        onBeforeSend(msg) {
          if (msg.type === "attempt.accept") return false;
          return true;
        },
      },
    });

    try {
      await client.connect();
      const { taskId } = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "search", panicType: "panic", topFrame: "q.go:3" },
      });

      // Wait until worker actually started execution locally, while Router still sees DISPATCHING
      await waitUntil(() => adapter.totalStarts === 1, 5000);
      const attemptId = env.store.getTask(taskId!)!.activeAttemptId!;
      expect(env.store.getAttempt(attemptId)!.status).toBe("DISPATCHING");

      // Disconnect worker and restart Router on same SQLite DB
      await client.disconnect({ disableAutoReconnect: true });
      await env.close();

      env = await startTestRouter({ dbPath: tmp.dbPath });
      expect(env.store.getAttempt(attemptId)!.status).toBe("NEEDS_RECONCILE");

      // Reconnect (attempt.accept still dropped, so reconciliation MUST succeed via attempt.query!)
      client.setRouterUrl(env.addr.url);
      await client.connect();

      await waitUntil(
        () => env.store.getAttempt(attemptId)!.status === "RUNNING",
        5000,
        20,
        "reconciled via attempt.query",
      );
      expect(env.store.listAttemptsByTask(taskId!)).toHaveLength(1);
      expect(adapter.totalStarts).toBe(1);

      await adapter.finishAttempt(attemptId);
      await waitUntil(
        () => env.store.getTask(taskId!)?.status === "COMPLETED",
        3000,
      );
    } finally {
      await client.stop();
      await env.close();
      tmp.cleanup();
    }
  });

  it("5b. enters UNKNOWN when query is unsupported and recovers later with credible evidence", async () => {
    const tmp = createTempDbPath();
    let env = await startTestRouter({ dbPath: tmp.dbPath });

    const adapter1 = new SimulatedWorkerAdapter({
      mode: "controlled",
      capabilities: { supportsQuery: false, supportsResume: false },
    });
    const client1 = new WorkerClient({
      workerId: "w-1",
      routerUrl: env.addr.url,
      authToken: "test-secret-token",
      adapter: adapter1,
      autoReconnect: false,
      hooks: {
        onBeforeSend(msg) {
          if (msg.type === "attempt.accept") return false;
          return true;
        },
      },
    });

    let client2: WorkerClient | null = null;
    try {
      await client1.connect();
      const { taskId } = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "ledger", panicType: "panic", topFrame: "l.go:9" },
      });
      await waitUntil(() => adapter1.totalStarts === 1, 5000);
      const attemptId = env.store.getTask(taskId!)!.activeAttemptId!;

      // Restart both Router and a fresh stateless Worker (no activeExecutions reported, no query support)
      await client1.stop();
      await env.close();

      env = await startTestRouter({ dbPath: tmp.dbPath });
      const adapter2 = new SimulatedWorkerAdapter({
        mode: "controlled",
        capabilities: { supportsQuery: false, supportsResume: false },
      });
      client2 = new WorkerClient({
        workerId: "w-1",
        routerUrl: env.addr.url,
        authToken: "test-secret-token",
        adapter: adapter2,
        autoReconnect: false,
      });
      await client2.connect();

      // Router MUST mark attempt UNKNOWN and MUST NOT relaunch automatically!
      await waitUntil(
        () => env.store.getAttempt(attemptId)!.status === "UNKNOWN",
        5000,
      );
      expect(env.store.getTask(taskId!)!.status).toBe("UNKNOWN");
      expect(env.store.listAttemptsByTask(taskId!)).toHaveLength(1);
      expect(adapter2.totalStarts).toBe(0);
      expect(
        env.notifications.some((n) => n.kind === "unknown_state"),
      ).toBe(true);

      // Recover from UNKNOWN using credible external evidence (completed result)
      const res = await fetch(
        `${env.addr.url}/api/v1/tasks/${encodeURIComponent(taskId!)}/reconcile`,
        {
          method: "POST",
          headers: {
            "Content-Type": "application/json",
            Authorization: "Bearer test-secret-token",
          },
          body: JSON.stringify({
            attemptId,
            outcome: "completed",
            result: {
              inputVersion: 1,
              conclusion: "Recovered external execution result",
              evidence: [
                {
                  id: "ev_r1",
                  kind: "stack_frame",
                  source: "l.log:9",
                  excerpt: "panic",
                },
                {
                  id: "ev_r2",
                  kind: "code_location",
                  source: "l.go:9",
                  excerpt: "nil deref",
                },
              ],
              artifacts: [],
              unresolved: [],
            },
          }),
        },
      );
      expect(res.status).toBe(200);
      expect(env.store.getAttempt(attemptId)!.status).toBe("COMPLETED");
      expect(env.store.getTask(taskId!)!.status).toBe("COMPLETED");
    } finally {
      if (client2) await client2.stop();
      await client1.stop();
      await env.close();
      tmp.cleanup();
    }
  });

  it("6. persists artifact refs, handles unresolved review, and rejects auto-acceptance of stale inputVersion results", async () => {
    const tmp = createTempDbPath();
    const env = await startTestRouter({ dbPath: tmp.dbPath });
    const adapter = new SimulatedWorkerAdapter({
      mode: "controlled",
      capabilities: { supportsAppendInput: true },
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

      // Case A: Result with artifact ref + unresolved item -> VERIFYING (needs_review)
      const t1 = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "svc-a", panicType: "panic", topFrame: "a.go:1" },
      });
      await waitUntil(
        () => env.store.getTask(t1.taskId!)?.status === "RUNNING",
        5000,
      );
      const a1 = env.store.getTask(t1.taskId!)!.activeAttemptId!;
      const sha = crypto.createHash("sha256").update("report-a").digest("hex");

      await adapter.finishAttempt(a1, {
        inputVersion: 1,
        conclusion: "Suspected race condition in cache",
        artifacts: [
          {
            id: "art_a1",
            kind: "trace_log",
            uri: "file:///tmp/trace-a.log",
            summary: "Goroutine dump",
            sha256: sha,
          },
        ],
        unresolved: ["Verify whether mutex lock is held on fast path"],
      });

      await waitUntil(
        () => env.store.getTask(t1.taskId!)?.status === "VERIFYING",
        3000,
      );
      const arts = env.store.listArtifactsByTask(t1.taskId!);
      expect(arts).toHaveLength(1);
      expect(arts[0].sha256).toBe(sha);
      expect(
        JSON.parse(env.store.getAttempt(a1)!.verificationJson!).status,
      ).toBe("needs_review");

      // Case B: Substantive input bumps version 1 -> 2, but worker delivers stale v1 result
      const t2 = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "svc-b", panicType: "panic", topFrame: "b.go:2" },
      });
      await waitUntil(
        () => env.store.getTask(t2.taskId!)?.status === "RUNNING",
        5000,
      );
      const a2 = env.store.getTask(t2.taskId!)!.activeAttemptId!;

      await env.router.appendUserInput(t2.taskId!, {
        content: "Reproduced with empty tenant header",
        substantive: true,
      });
      // Worker delivers stale inputVersion=1 result
      await adapter.finishAttempt(a2, { inputVersion: 1 });

      await waitUntil(
        () => env.store.getAttempt(a2)?.status === "COMPLETED",
        3000,
      );
      // Stale result MUST NOT auto-complete task!
      expect(env.store.getTask(t2.taskId!)!.status).toBe("VERIFYING");
      expect(
        JSON.parse(env.store.getAttempt(a2)!.verificationJson!).status,
      ).toBe("stale");
      expect(
        env.notifications.some(
          (n) => n.taskId === t2.taskId && n.kind === "stale_result",
        ),
      ).toBe(true);
    } finally {
      await client.stop();
      await env.close();
      tmp.cleanup();
    }
  });

  it("7. reports unsupported capabilities honestly, waits for offline capable worker, and requires cancel confirmation", async () => {
    const tmp = createTempDbPath();
    const env = await startTestRouter({
      dbPath: tmp.dbPath,
      allowedWorkers: ["w-limited", "w-gpu"],
    });

    // Limited worker: no appendInput, no resume, delayed cancel confirm
    const limitedAdapter = new SimulatedWorkerAdapter({
      mode: "controlled",
      cancelConfirmMode: "delayed",
      capabilities: {
        resources: ["general"],
        supportsAppendInput: false,
        supportsResume: false,
        supportsQuery: true,
        supportsCancel: true,
      },
    });
    const limitedClient = new WorkerClient({
      workerId: "w-limited",
      routerUrl: env.addr.url,
      authToken: "test-secret-token",
      adapter: limitedAdapter,
      autoReconnect: false,
    });

    let gpuClient: WorkerClient | null = null;
    try {
      await limitedClient.connect();

      // Task requiring 'gpu-cluster' waits while only 'general' worker is online
      const gpuTask = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: {
          service: "infer",
          panicType: "cuda_oom",
          topFrame: "infer.cu:8",
          requiredResources: ["gpu-cluster"],
        },
      });
      expect(env.store.getTask(gpuTask.taskId!)!.status).toBe("OPEN");
      expect(env.store.listAttemptsByTask(gpuTask.taskId!)).toHaveLength(0);

      // General task runs on w-limited
      const genTask = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "web", panicType: "panic", topFrame: "web.go:4" },
      });
      await waitUntil(
        () => env.store.getTask(genTask.taskId!)?.status === "RUNNING",
        5000,
      );
      const genAttemptId = env.store.getTask(genTask.taskId!)!.activeAttemptId!;

      // Append input on worker that does NOT support appendInput -> MUST report unsupported, never delivered
      const appendRes = await env.router.appendUserInput(genTask.taskId!, {
        content: "Check header X-Trace",
        substantive: true,
      });
      expect(appendRes.delivered).toBe(false);
      expect(appendRes.stage).toBe("unsupported");
      expect(env.store.getTask(genTask.taskId!)!.inputVersion).toBe(2);

      // Cancel distinguishes CANCEL_REQUESTED from CANCELLED
      const cancelRes = env.router.requestCancel(genTask.taskId!, "stop now");
      expect(cancelRes.status).toBe("cancel_requested");
      await waitUntil(
        () =>
          env.store.getAttempt(genAttemptId)!.status === "CANCEL_REQUESTED" &&
          env.store.getMessage(cancelRes.messageId!)!.deliveryState === "processed",
        3000,
      );
      // Task is NOT yet CANCELLED until worker confirms stop!
      expect(env.store.getTask(genTask.taskId!)!.status).not.toBe("CANCELLED");

      // Once worker confirms cancel (via attempt.cancel_ack cancel_confirmed), Task becomes CANCELLED
      await fetch(`${env.addr.url}/api/v1/workers/w-limited/messages`, {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          Authorization: "Bearer test-secret-token",
        },
        body: JSON.stringify({
          messageId: "cack_confirm_1",
          timestamp: new Date().toISOString(),
          type: "attempt.cancel_ack",
          taskId: genTask.taskId!,
          attemptId: genAttemptId,
          inReplyTo: cancelRes.messageId!,
          status: "cancel_confirmed",
          detail: "graceful shutdown complete",
        }),
      });
      expect(env.store.getAttempt(genAttemptId)!.status).toBe("CANCELLED");
      expect(env.store.getTask(genTask.taskId!)!.status).toBe("CANCELLED");

      // Now capable GPU worker comes online -> waiting GPU task is dispatched to it
      const gpuAdapter = new SimulatedWorkerAdapter({
        mode: "controlled",
        capabilities: { resources: ["gpu-cluster"] },
      });
      gpuClient = new WorkerClient({
        workerId: "w-gpu",
        routerUrl: env.addr.url,
        authToken: "test-secret-token",
        adapter: gpuAdapter,
        autoReconnect: false,
      });
      await gpuClient.connect();

      await waitUntil(
        () => env.store.getTask(gpuTask.taskId!)?.status === "RUNNING",
        5000,
      );
      const gpuAttId = env.store.getTask(gpuTask.taskId!)!.activeAttemptId!;
      expect(env.store.getAttempt(gpuAttId)!.workerId).toBe("w-gpu");
    } finally {
      if (gpuClient) await gpuClient.stop();
      await limitedClient.stop();
      await env.close();
      tmp.cleanup();
    }
  });

  it("8. supervisor triggers progress_stall anomaly while heartbeat is alive, and NEEDS_RECONCILE on heartbeat timeout", async () => {
    const tmp = createTempDbPath();
    let currentTime = new Date("2026-12-10T10:00:00.000Z");
    const env = await startTestRouter({
      dbPath: tmp.dbPath,
      heartbeatIntervalMs: 60000,
      heartbeatTimeoutMs: 5000,
      progressStallTimeoutMs: 2000,
      now: () => currentTime,
    });
    const adapter = new SimulatedWorkerAdapter({ mode: "controlled" });
    const client = new WorkerClient({
      workerId: "w-1",
      routerUrl: env.addr.url,
      authToken: "test-secret-token",
      adapter,
      autoReconnect: false,
    });

    try {
      await client.connect();
      const { taskId } = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "sup", panicType: "panic", topFrame: "sup.go:1" },
      });
      await waitUntil(
        () => env.store.getTask(taskId!)?.status === "RUNNING",
        5000,
      );
      const attemptId = env.store.getTask(taskId!)!.activeAttemptId!;

      // Advance 3s and send a heartbeat (keeps liveness fresh, no progress!)
      currentTime = new Date("2026-12-10T10:00:03.000Z");
      await fetch(`${env.addr.url}/api/v1/workers/w-1/messages`, {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          Authorization: "Bearer test-secret-token",
        },
        body: JSON.stringify({
          messageId: "hb_sup_1",
          timestamp: currentTime.toISOString(),
          type: "attempt.status",
          taskId,
          attemptId,
          kind: "heartbeat",
        }),
      });
      await env.router.tickSupervisor();
      expect(env.store.getAttempt(attemptId)!.status).toBe("RUNNING");
      expect(
        env.notifications.some(
          (n) => n.taskId === taskId && n.kind === "anomaly",
        ),
      ).toBe(true);

      // Advance 10s without heartbeat -> NEEDS_RECONCILE + attempt.query (NOT FAILED!)
      currentTime = new Date("2026-12-10T10:00:13.000Z");
      await env.router.tickSupervisor();
      await waitUntil(
        () => env.store.getAttempt(attemptId)!.status === "RUNNING",
        3000,
      );
      // Confirm query message was emitted and processed during reconciliation
      const msgs = env.store.listMessagesByTask(taskId!);
      expect(msgs.some((m) => m.msgType === "attempt.query")).toBe(true);
    } finally {
      await client.stop();
      await env.close();
      tmp.cleanup();
    }
  });
});
