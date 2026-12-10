import { describe, expect, it } from "vitest";
import {
  RouterService,
  PluginRegistry,
  SqliteStore,
} from "../src/core/index.js";
import { panicPlugin } from "../src/plugins/panic/index.js";
import {
  RouterToWorkerMessageSchema,
  TaskPacketSchema,
  WorkerToRouterMessageSchema,
} from "../src/protocol/index.js";
import { createTempDbPath } from "./helpers.js";

describe("axon/protocol schemas & SQLite store invariants", () => {
  it("validates wire messages with Zod and rejects malformed payloads", () => {
    const validPacket = TaskPacketSchema.safeParse({
      taskId: "tsk_1",
      attemptId: "att_1",
      inputVersion: 1,
      phase: "investigate",
      goal: "Investigate panic",
      context: { service: "orders" },
      authScope: {
        mode: "read_only",
        allowedResources: ["repo:orders"],
        allowedActions: ["read_code"],
        forbiddenActions: ["write_code"],
      },
      deliverableSpec: {
        requiredEvidenceKinds: ["stack_frame"],
      },
    });
    expect(validPacket.success).toBe(true);

    const badWorkerMsg = WorkerToRouterMessageSchema.safeParse({
      messageId: "m1",
      timestamp: new Date().toISOString(),
      type: "attempt.result",
      taskId: "tsk_1",
      attemptId: "att_1",
      inputVersion: 0, // must be positive int
      conclusion: "",
    });
    expect(badWorkerMsg.success).toBe(false);

    const validAssign = RouterToWorkerMessageSchema.safeParse({
      messageId: "m2",
      timestamp: new Date().toISOString(),
      type: "attempt.assign",
      packet: validPacket.data,
    });
    expect(validAssign.success).toBe(true);
  });

  it("commits and rolls back state + outbound messages atomically in SQLite WAL", () => {
    const tmp = createTempDbPath();
    try {
      const store = new SqliteStore(tmp.dbPath);
      const now = new Date().toISOString();

      expect(() =>
        store.transaction(() => {
          store.insertTask({
            taskId: "tsk_rollback",
            pluginName: "panic",
            title: "Rollback test",
            goal: "Test atomicity",
            phase: "investigate",
            status: "OPEN",
            inputVersion: 1,
            groupKey: "g1",
            requiredResourcesJson: "[]",
            requiredCapabilitiesJson: "{}",
            authScopeJson: "{}",
            contextJson: "{}",
            deliverableSpecJson: "{}",
            activeAttemptId: null,
            pendingInputRequestJson: null,
            createdAt: now,
            updatedAt: now,
          });
          store.insertMessage({
            messageId: "msg_rollback",
            direction: "outbound",
            workerId: "w-1",
            taskId: "tsk_rollback",
            attemptId: null,
            msgType: "attempt.assign",
            payloadJson: "{}",
            deliveryState: "pending",
            detail: null,
            createdAt: now,
            updatedAt: now,
          });
          throw new Error("simulated crash mid-tx");
        }),
      ).toThrow("simulated crash mid-tx");

      expect(store.getTask("tsk_rollback")).toBeUndefined();
      expect(store.getMessage("msg_rollback")).toBeUndefined();
      store.close();
    } finally {
      tmp.cleanup();
    }
  });

  it("separates event deduplication, grouping, and subscription routing", async () => {
    const tmp = createTempDbPath();
    try {
      const store = new SqliteStore(tmp.dbPath);
      const plugins = new PluginRegistry();
      await plugins.use(panicPlugin);
      const router = new RouterService({
        store,
        plugins,
        allowedWorkers: ["w-1"],
      });

      // 1. First panic alert creates task + subscription
      const first = await router.ingestEvent({
        eventId: "evt_1",
        source: "alertmanager",
        kind: "panic_alert",
        dedupKey: "dedup-1",
        subscriptionKey: "inc:100",
        payload: {
          service: "billing",
          panicType: "nil_deref",
          topFrame: "bill.go:10",
        },
      });
      expect(first.duplicate).toBe(false);
      expect(first.taskId).toBeTruthy();

      // 2. Duplicate dedupKey does NOT create or coalesce a new event
      const dup = await router.ingestEvent({
        eventId: "evt_1_retry",
        source: "alertmanager",
        kind: "panic_alert",
        dedupKey: "dedup-1",
        payload: {
          service: "billing",
          panicType: "nil_deref",
          topFrame: "bill.go:10",
        },
      });
      expect(dup.duplicate).toBe(true);
      expect(dup.taskId).toBe(first.taskId);

      // 3. New alert with same groupKey coalesces into existing open Task
      const grouped = await router.ingestEvent({
        eventId: "evt_2",
        source: "alertmanager",
        kind: "panic_alert",
        dedupKey: "dedup-2",
        payload: {
          service: "billing",
          panicType: "nil_deref",
          topFrame: "bill.go:10",
          message: "second occurrence",
        },
      });
      expect(grouped.duplicate).toBe(false);
      expect(grouped.coalesced).toBe(true);
      expect(grouped.taskId).toBe(first.taskId);

      // 4. Follow-up supplement routed by subscriptionKey (different kind/no group match)
      const subRouted = await router.ingestEvent({
        eventId: "evt_3",
        source: "icafe",
        kind: "panic_supplement",
        subscriptionKey: "inc:100",
        payload: {
          message: "Customer confirmed regression started after release v2.4.1",
          substantive: true,
        },
      });
      expect(subRouted.routedBySubscription).toBe(true);
      expect(subRouted.taskId).toBe(first.taskId);

      const task = store.getTask(first.taskId!)!;
      expect(task.inputVersion).toBe(2);
      expect(store.listTasks()).toHaveLength(1);
      store.close();
    } finally {
      tmp.cleanup();
    }
  });
});
