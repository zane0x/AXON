import { describe, expect, it } from "vitest";
import type {
  QueryAttemptResult,
  WorkerAdapter,
  WorkerExecutionCallbacks,
} from "../src/worker-sdk/index.js";
import { WorkerClient } from "../src/worker-sdk/index.js";
import type { TaskPacket, WorkerCapabilities } from "../src/protocol/index.js";
import { createTempDbPath, startTestRouter, waitUntil } from "./helpers.js";

function makeQueryableRaceAdapter(opts: {
  precheckDelayMs?: number;
  resources?: string[];
  manualFinish?: boolean;
}) {
  const startedAttemptIds: string[] = [];
  const executions = new Map<
    string,
    {
      handle: string;
      state: "running" | "completed";
      packet: TaskPacket;
      callbacks: WorkerExecutionCallbacks;
      result?: {
        inputVersion: number;
        conclusion: string;
        evidence: Array<{
          id: string;
          kind: string;
          source: string;
          excerpt: string;
        }>;
        artifacts: [];
        unresolved: [];
      };
    }
  >();

  const adapter: WorkerAdapter = {
    capabilities: {
      runtime: "queryable-precheck-runtime",
      resources: opts.resources ?? [],
      supportsAppendInput: true,
      supportsQuery: true,
      supportsCancel: true,
      supportsResume: true,
      inputAckGranularity: "processed",
      maxConcurrency: 2,
    } satisfies WorkerCapabilities,

    async startAttempt(packet, callbacks) {
      if (opts.precheckDelayMs && opts.precheckDelayMs > 0) {
        await new Promise((r) => setTimeout(r, opts.precheckDelayMs));
      }
      startedAttemptIds.push(packet.attemptId);
      const handle = `h_${packet.attemptId}`;
      executions.set(packet.attemptId, {
        handle,
        state: "running",
        packet,
        callbacks,
      });

      if (!opts.manualFinish) {
        setTimeout(() => {
          const ex = executions.get(packet.attemptId);
          if (!ex) return;
          const res = {
            inputVersion: packet.inputVersion,
            conclusion: `Root cause diagnosed for ${packet.attemptId}`,
            evidence: [
              {
                id: `ev_sf_${packet.attemptId}`,
                kind: "stack_frame",
                source: `mem://stack/${packet.attemptId}`,
                excerpt: "panic stack captured",
              },
              {
                id: `ev_cl_${packet.attemptId}`,
                kind: "code_location",
                source: `mem://code/${packet.attemptId}#L12`,
                excerpt: "nil dereference fixed",
              },
            ],
            artifacts: [] as [],
            unresolved: [] as [],
          };
          ex.state = "completed";
          ex.result = res;
          void ex.callbacks.deliverResult(res);
        }, 25);
      }

      return { accepted: true, executionHandle: handle };
    },

    async attachAttempt(ref, callbacks) {
      const ex = executions.get(ref.attemptId);
      if (ex) {
        ex.callbacks = callbacks;
      }
    },

    async queryAttempt(attemptId): Promise<QueryAttemptResult> {
      const ex = executions.get(attemptId);
      if (!ex) {
        return { found: false, querySupported: true };
      }
      return {
        found: true,
        querySupported: true,
        executionHandle: ex.handle,
        state: ex.state,
        inputVersion: ex.packet.inputVersion,
        result: ex.result,
      };
    },
  };

  return {
    adapter,
    startedAttemptIds,
    executions,
    async finish(attemptId: string) {
      const ex = executions.get(attemptId);
      if (!ex) throw new Error(`Missing execution ${attemptId}`);
      const res = {
        inputVersion: ex.packet.inputVersion,
        conclusion: `Completed ${attemptId}`,
        evidence: [
          {
            id: `ev_sf_${attemptId}`,
            kind: "stack_frame",
            source: `mem://stack/${attemptId}`,
            excerpt: "panic stack captured",
          },
          {
            id: `ev_cl_${attemptId}`,
            kind: "code_location",
            source: `mem://code/${attemptId}#L12`,
            excerpt: "root cause located",
          },
        ],
        artifacts: [] as [],
        unresolved: [] as [],
      };
      ex.state = "completed";
      ex.result = res;
      await ex.callbacks.deliverResult(res);
    },
  };
}

describe("Issue #10: queued task + first-time worker online reconcile/assign overlap", () => {
  it("10A. queued task before first worker connect executes once under delayed assign, delayed precheck, and delayed accept", async () => {
    const scenarios = [
      { name: "delayed-assign", assignDelayMs: 60, precheckDelayMs: 0, acceptDelayMs: 0 },
      { name: "delayed-precheck", assignDelayMs: 0, precheckDelayMs: 80, acceptDelayMs: 0 },
      { name: "delayed-accept-ack", assignDelayMs: 0, precheckDelayMs: 0, acceptDelayMs: 70 },
    ];

    for (const sc of scenarios) {
      const tmp = createTempDbPath(`axon-race10a-${sc.name}-`);
      const worker = makeQueryableRaceAdapter({
        precheckDelayMs: sc.precheckDelayMs,
      });
      const env = await startTestRouter({
        dbPath: tmp.dbPath,
        authToken: "race10-tok",
        allowedWorkers: ["w-1"],
      });

      const client = new WorkerClient({
        workerId: "w-1",
        routerUrl: env.addr.url,
        authToken: "race10-tok",
        adapter: worker.adapter,
        autoReconnect: false,
        hooks: {
          async onBeforeReceive(msg) {
            if (msg.type === "attempt.assign" && sc.assignDelayMs > 0) {
              await new Promise((r) => setTimeout(r, sc.assignDelayMs));
            }
            return true;
          },
          async onBeforeSend(msg) {
            if (msg.type === "attempt.accept" && sc.acceptDelayMs > 0) {
              await new Promise((r) => setTimeout(r, sc.acceptDelayMs));
            }
            return true;
          },
        },
      });

      try {
        // Queue task BEFORE any worker connects
        const { taskId } = await env.router.ingestEvent({
          source: "alertmanager",
          kind: "panic_alert",
          payload: {
            service: `svc-${sc.name}`,
            panicType: "panic",
            topFrame: "main.go:1",
          },
        });
        expect(env.store.getTask(taskId!)?.status).toBe("OPEN");

        // Worker connects for the very first time (empty activeExecutions)
        await client.connect();
        await waitUntil(
          () => env.store.getTask(taskId!)?.status === "COMPLETED",
          5000,
        );

        const attempts = env.store.listAttemptsByTask(taskId!);
        expect(attempts.length).toBe(1);
        expect(attempts[0].status).toBe("COMPLETED");
        expect(worker.startedAttemptIds.length).toBe(1);
        expect(worker.startedAttemptIds[0]).toBe(attempts[0].attemptId);
      } finally {
        await client.stop();
        await env.close();
        tmp.cleanup();
      }
    }
  });

  it("10B. when query returns not_found before delayed old assign arrives, worker refuses superseded assign and starts only replacement attempt", async () => {
    const tmp = createTempDbPath("axon-race10b-");
    const worker = makeQueryableRaceAdapter({});
    const env = await startTestRouter({
      dbPath: tmp.dbPath,
      authToken: "race10b-tok",
      allowedWorkers: ["w-1"],
    });

    let firstAttemptId = "";
    let releaseFirstAssign: (() => void) | null = null;
    let heldFirstAssign = false;

    const client = new WorkerClient({
      workerId: "w-1",
      routerUrl: env.addr.url,
      authToken: "race10b-tok",
      adapter: worker.adapter,
      autoReconnect: false,
      hooks: {
        async onBeforeReceive(msg) {
          if (msg.type === "attempt.assign" && !heldFirstAssign) {
            heldFirstAssign = true;
            firstAttemptId = msg.packet.attemptId;
            // Hold the first assign delivery on wire until query(found=false) resolves!
            await new Promise<void>((resolve) => {
              releaseFirstAssign = resolve;
            });
          }
          return true;
        },
      },
    });

    try {
      await client.connect();

      const { taskId } = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: {
          service: "overlap-svc",
          panicType: "panic",
          topFrame: "o.go:5",
        },
      });

      await waitUntil(() => releaseFirstAssign !== null, 3000);

      // Simulate reconcile attempt.query arriving BEFORE delayed attempt.assign(att_1) arrives
      await client.handleRouterCommand({
        messageId: "qry_msg_1",
        timestamp: new Date().toISOString(),
        type: "attempt.query",
        queryId: "qry_1",
        taskId: taskId!,
        attemptId: firstAttemptId,
      } as never);

      // Router handles query_response(found=false): fails att_1 and schedules replacement att_2
      await waitUntil(
        () => env.store.getTask(taskId!)?.status === "COMPLETED",
        5000,
      );

      // Release delayed assign(att_1) -> Worker tombstone MUST refuse to start att_1!
      releaseFirstAssign!();
      await new Promise((r) => setTimeout(r, 80));

      const attempts = env.store.listAttemptsByTask(taskId!);
      expect(attempts.length).toBe(2);
      expect(attempts[0].attemptId).toBe(firstAttemptId);
      expect(attempts[0].status).toBe("FAILED");
      expect(attempts[1].status).toBe("COMPLETED");
      expect(worker.startedAttemptIds.length).toBe(1);
      expect(worker.startedAttemptIds[0]).toBe(attempts[1].attemptId);
    } finally {
      await client.stop();
      await env.close();
      tmp.cleanup();
    }
  });

  it("10C. survives disconnect/reconnect and Router restart recovery with queued task and single execution", async () => {
    const tmp = createTempDbPath("axon-race10c-");
    const worker = makeQueryableRaceAdapter({ manualFinish: true });
    let env = await startTestRouter({
      dbPath: tmp.dbPath,
      authToken: "race10c-tok",
      allowedWorkers: ["w-1"],
    });

    let client = new WorkerClient({
      workerId: "w-1",
      routerUrl: env.addr.url,
      authToken: "race10c-tok",
      adapter: worker.adapter,
      autoReconnect: false,
    });

    try {
      const { taskId } = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: {
          service: "rec-svc",
          panicType: "panic",
          topFrame: "r.go:8",
        },
      });

      await client.connect();
      await waitUntil(() => env.store.getTask(taskId!)?.status === "RUNNING", 4000);
      const attemptId = env.store.getTask(taskId!)!.activeAttemptId!;
      expect(worker.startedAttemptIds).toEqual([attemptId]);

      // Disconnect worker AND restart Router on same SQLite WAL
      await client.disconnect({ disableAutoReconnect: true });
      await env.close();

      env = await startTestRouter({
        dbPath: tmp.dbPath,
        authToken: "race10c-tok",
        allowedWorkers: ["w-1"],
      });
      await env.router.startupRecovery();
      expect(env.store.getAttempt(attemptId)?.status).toBe("NEEDS_RECONCILE");

      client = new WorkerClient({
        workerId: "w-1",
        routerUrl: env.addr.url,
        authToken: "race10c-tok",
        adapter: worker.adapter,
        autoReconnect: false,
      });
      await client.connect();

      await waitUntil(
        () => env.store.getAttempt(attemptId)?.status === "RUNNING",
        4000,
      );
      expect(worker.startedAttemptIds).toEqual([attemptId]);
      expect(env.store.listAttemptsByTask(taskId!).length).toBe(1);

      await worker.finish(attemptId);
      await waitUntil(() => env.store.getTask(taskId!)?.status === "COMPLETED", 4000);
      expect(worker.startedAttemptIds).toEqual([attemptId]);
      expect(env.store.getAttempt(attemptId)?.status).toBe("COMPLETED");
    } finally {
      await client.stop();
      await env.close();
      tmp.cleanup();
    }
  });
});
