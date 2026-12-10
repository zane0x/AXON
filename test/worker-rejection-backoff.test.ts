import { describe, expect, it } from "vitest";
import type { TaskPacket, WorkerCapabilities } from "../src/protocol/index.js";
import {
  type WorkerAdapter,
  WorkerClient,
} from "../src/worker-sdk/index.js";
import { createTempDbPath, startTestRouter, waitUntil } from "./helpers.js";

function makePrecheckWorkerAdapter(opts: {
  resources?: string[];
  shouldReject: () => boolean;
  rejectReason?: string;
}) {
  const receivedPackets: TaskPacket[] = [];
  const startedAttempts: string[] = [];

  const adapter: WorkerAdapter = {
    capabilities: {
      runtime: "precheck-worker",
      resources: opts.resources ?? ["repo:axon"],
      supportsAppendInput: false,
      supportsQuery: true,
      supportsCancel: false,
      supportsResume: false,
      inputAckGranularity: "received",
      maxConcurrency: 1,
    } satisfies WorkerCapabilities,

    async startAttempt(packet, callbacks) {
      receivedPackets.push(packet);
      if (opts.shouldReject()) {
        return {
          accepted: false,
          reason: opts.rejectReason ?? "执行前检查未通过",
        };
      }
      startedAttempts.push(packet.attemptId);
      const handle = `exec_${packet.attemptId}`;
      setTimeout(() => {
        void callbacks.deliverResult({
          inputVersion: packet.inputVersion,
          conclusion: `Completed attempt ${packet.attemptId}`,
          evidence: [
            {
              id: `ev_sf_${packet.attemptId}`,
              kind: "stack_frame",
              source: `mem://stack/${packet.attemptId}`,
              excerpt: "Top panic stack frame captured",
            },
            {
              id: `ev_cl_${packet.attemptId}`,
              kind: "code_location",
              source: `mem://code/${packet.attemptId}#L42`,
              excerpt: "Located root cause line",
            },
          ],
          artifacts: [],
          unresolved: [],
        });
      }, 20);
      return { accepted: true, executionHandle: handle };
    },
  };

  return { adapter, receivedPackets, startedAttempts };
}

describe("Issue #7: bounded explicit worker rejection and controlled recovery", () => {
  it("7A. single worker explicit rejection stops unbounded redispatch across scheduling, heartbeats, and Router restart", async () => {
    const tmp = createTempDbPath("axon-reject-7a-");
    let rejectFlag = true;
    const workerObj = makePrecheckWorkerAdapter({
      resources: ["svc:checkout"],
      shouldReject: () => rejectFlag,
      rejectReason: "执行前检查未通过",
    });

    let env = await startTestRouter({
      dbPath: tmp.dbPath,
      authToken: "rej-tok",
      allowedWorkers: ["w-1"],
    });

    let client = new WorkerClient({
      workerId: "w-1",
      routerUrl: env.addr.url,
      authToken: "rej-tok",
      adapter: workerObj.adapter,
      autoReconnect: false,
    });

    try {
      await client.connect();

      const { taskId } = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: {
          service: "checkout",
          panicType: "nil pointer",
          topFrame: "checkout.go:42",
        },
      });
      expect(taskId).toBeTruthy();

      await waitUntil(
        () =>
          workerObj.receivedPackets.length === 1 &&
          env.store.getTask(taskId!)?.status === "WAITING_INPUT",
        4000,
      );

      // Verify exactly 1 attempt created & queryable rejection reason preserved
      const attempts = env.store.listAttemptsByTask(taskId!);
      expect(attempts.length).toBe(1);
      expect(attempts[0].status).toBe("FAILED");
      expect(attempts[0].error).toBe("执行前检查未通过");
      expect(workerObj.startedAttempts.length).toBe(0);

      // Observable blocked state & anomaly notification
      const taskBeforeRestart = env.store.getTask(taskId!)!;
      expect(taskBeforeRestart.status).toBe("WAITING_INPUT");
      expect(taskBeforeRestart.activeAttemptId).toBeNull();
      expect(taskBeforeRestart.pendingInputRequestJson).toBeTruthy();
      expect(JSON.parse(taskBeforeRestart.contextJson).dispatchBlocked).toBe(
        true,
      );
      expect(
        env.notifications.some(
          (n) =>
            n.taskId === taskId &&
            n.kind === "anomaly" &&
            n.summary.includes("执行前检查未通过"),
        ),
      ).toBe(true);

      // Repeated scheduler ticks and supervisor heartbeats must NOT create new attempts
      env.router.schedulePendingTasks();
      await env.router.tickSupervisor();
      await new Promise((r) => setTimeout(r, 80));
      expect(workerObj.receivedPackets.length).toBe(1);
      expect(env.store.listAttemptsByTask(taskId!).length).toBe(1);

      // Full Router restart + worker re-registration on the same SQLite DB must still enforce limit
      await client.stop();
      await env.close();

      env = await startTestRouter({
        dbPath: tmp.dbPath,
        authToken: "rej-tok",
        allowedWorkers: ["w-1"],
      });
      await env.router.startupRecovery();
      client = new WorkerClient({
        workerId: "w-1",
        routerUrl: env.addr.url,
        authToken: "rej-tok",
        adapter: workerObj.adapter,
        autoReconnect: false,
      });
      await client.connect();

      env.router.schedulePendingTasks();
      await env.router.tickSupervisor();
      await new Promise((r) => setTimeout(r, 120));

      expect(workerObj.receivedPackets.length).toBe(1);
      expect(env.store.listAttemptsByTask(taskId!).length).toBe(1);
      expect(env.store.getTask(taskId!)?.status).toBe("WAITING_INPUT");
    } finally {
      await client.stop();
      await env.close();
      tmp.cleanup();
    }
  });

  it("7B. worker A rejects and alternate matching worker B takes over with single active execution and traceability", async () => {
    const tmp = createTempDbPath("axon-reject-7b-");
    const workerA = makePrecheckWorkerAdapter({
      resources: ["svc:billing"],
      shouldReject: () => true,
      rejectReason: "执行前检查未通过",
    });
    const workerB = makePrecheckWorkerAdapter({
      resources: ["svc:billing"],
      shouldReject: () => false,
    });

    const env = await startTestRouter({
      dbPath: tmp.dbPath,
      authToken: "rej-tok-2",
      allowedWorkers: ["w-1", "w-2"],
    });

    const clientA = new WorkerClient({
      workerId: "w-1",
      routerUrl: env.addr.url,
      authToken: "rej-tok-2",
      adapter: workerA.adapter,
      autoReconnect: false,
    });
    const clientB = new WorkerClient({
      workerId: "w-2",
      routerUrl: env.addr.url,
      authToken: "rej-tok-2",
      adapter: workerB.adapter,
      autoReconnect: false,
    });

    try {
      await clientA.connect();
      await clientB.connect();

      const { taskId } = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: {
          service: "billing",
          panicType: "panic",
          topFrame: "billing.go:10",
        },
      });

      await waitUntil(() => env.store.getTask(taskId!)?.status === "COMPLETED", 5000);

      const attempts = env.store.listAttemptsByTask(taskId!);
      expect(attempts.length).toBe(2);

      const rejectedAtt = attempts.find((a) => a.workerId === "w-1")!;
      const acceptedAtt = attempts.find((a) => a.workerId === "w-2")!;
      expect(rejectedAtt.status).toBe("FAILED");
      expect(rejectedAtt.error).toBe("执行前检查未通过");
      expect(acceptedAtt.status).toBe("COMPLETED");
      expect(workerA.receivedPackets.length).toBe(1);
      expect(workerB.startedAttempts.length).toBe(1);

      const acceptedPacket = JSON.parse(acceptedAtt.packetJson) as TaskPacket;
      expect(acceptedPacket.context.lastRejectedAttemptId).toBe(
        rejectedAtt.attemptId,
      );
      expect(
        (acceptedPacket.context.previousRejection as { attemptId: string })
          .attemptId,
      ).toBe(rejectedAtt.attemptId);
    } finally {
      await clientA.stop();
      await clientB.stop();
      await env.close();
      tmp.cleanup();
    }
  });

  it("7C. operator retries after fixing config with attempt traceability, while UNKNOWN tasks remain protected from blind retry", async () => {
    const tmp = createTempDbPath("axon-reject-7c-");
    let rejectFlag = true;
    const workerObj = makePrecheckWorkerAdapter({
      resources: ["svc:auth"],
      shouldReject: () => rejectFlag,
      rejectReason: "执行前检查未通过",
    });

    const env = await startTestRouter({
      dbPath: tmp.dbPath,
      authToken: "rej-tok-3",
      allowedWorkers: ["w-1"],
    });
    const client = new WorkerClient({
      workerId: "w-1",
      routerUrl: env.addr.url,
      authToken: "rej-tok-3",
      adapter: workerObj.adapter,
      autoReconnect: false,
    });

    try {
      await client.connect();

      const { taskId } = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: {
          service: "auth",
          panicType: "panic",
          topFrame: "auth.go:99",
        },
      });

      await waitUntil(
        () => env.store.getTask(taskId!)?.status === "WAITING_INPUT",
        4000,
      );
      const firstAttempt = env.store.listAttemptsByTask(taskId!)[0];

      // Operator fixes environment/precheck condition and resumes dispatch via HTTP /retry
      rejectFlag = false;
      const retryResp = await fetch(
        `${env.addr.url}/api/v1/tasks/${encodeURIComponent(taskId!)}/retry`,
        {
          method: "POST",
          headers: {
            "Content-Type": "application/json",
            Authorization: "Bearer rej-tok-3",
          },
          body: JSON.stringify({ reason: "Precheck dependencies restored" }),
        },
      );
      expect(retryResp.status).toBe(200);
      const retryBody = (await retryResp.json()) as {
        dispatchGeneration: number;
        dispatchedAttemptId: string | null;
        resumedFromAttemptId: string | null;
      };
      expect(retryBody.dispatchGeneration).toBe(1);
      expect(retryBody.resumedFromAttemptId).toBe(firstAttempt.attemptId);
      expect(retryBody.dispatchedAttemptId).toBeTruthy();

      await waitUntil(() => env.store.getTask(taskId!)?.status === "COMPLETED", 4000);
      const allAttempts = env.store.listAttemptsByTask(taskId!);
      expect(allAttempts.length).toBe(2);
      const secondPacket = JSON.parse(allAttempts[1].packetJson) as TaskPacket;
      expect(secondPacket.context.resumedFromAttemptId).toBe(
        firstAttempt.attemptId,
      );

      // UNKNOWN tasks must NOT be bypass-retried (conflict 409)
      const { taskId: unknownTaskId } = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: {
          service: "auth",
          panicType: "unknown-state",
          topFrame: "auth.go:101",
        },
      });
      await waitUntil(() => env.store.getTask(unknownTaskId!) !== undefined, 2000);
      env.store.updateTask(unknownTaskId!, {
        status: "UNKNOWN",
        updatedAt: new Date().toISOString(),
      });
      const unknownRetryResp = await fetch(
        `${env.addr.url}/api/v1/tasks/${encodeURIComponent(unknownTaskId!)}/retry`,
        {
          method: "POST",
          headers: {
            "Content-Type": "application/json",
            Authorization: "Bearer rej-tok-3",
          },
          body: JSON.stringify({ reason: "Should be blocked for UNKNOWN" }),
        },
      );
      expect(unknownRetryResp.status).toBe(409);
    } finally {
      await client.stop();
      await env.close();
      tmp.cleanup();
    }
  });
});
