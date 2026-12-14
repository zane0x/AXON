import crypto from "node:crypto";
import { describe, expect, it } from "vitest";
import type { AttemptAssignMessage, AttemptQueryMessage, AttemptResultPayload, WorkerSyncResponse } from "../src/protocol/index.js";
import { startTestRouter } from "./helpers.js";

const capabilities = {
  runtime: "regression-fixture", resources: [], supportsAppendInput: false,
  supportsQuery: true, supportsCancel: false, supportsResume: false,
  inputAckGranularity: "received", maxConcurrency: 1,
};
const envelope = () => ({ messageId: crypto.randomUUID(), timestamp: new Date().toISOString() });

describe("result processing wakes ordinary queued tasks", () => {
  it.each([
    ["direct", "COMPLETED"],
    ["direct", "VERIFYING"],
    ["reconcile", "COMPLETED"],
    ["reconcile", "VERIFYING"],
  ] as const)("%s result releases a Worker slot even when the task is %s", async (path, state) => {
    const env = await startTestRouter({ dbPath: ":memory:", allowedWorkers: ["w-1"], heartbeatIntervalMs: 60_000 });
    try {
      const post = async (path: string, body: object) => {
        const response = await fetch(env.addr.url + "/api/v1/" + path, {
          method: "POST", headers: { authorization: "Bearer test-secret-token", "content-type": "application/json" },
          body: JSON.stringify(body),
        });
        expect(response.ok, path).toBe(true);
        return response.json();
      };
      const sync = async () => await post("workers/w-1/sync", { capabilities }) as WorkerSyncResponse;
      const send = (msg: object) => post("workers/w-1/messages", msg);
      const tasks: string[] = [];
      await sync();
      for (const service of ["orders-fixture", "search-fixture", "catalog-fixture"]) {
        const { taskId } = await post("events", {
          source: "alertmanager", kind: "panic_alert",
          payload: { service, panicType: "fixture", topFrame: "worker.go:10", requiredResources: [] },
        });
        expect(taskId).toBeTruthy();
        tasks.push(taskId);
      }
      const [a, b, c] = tasks;
      const status = (taskId: string) => env.store.getTask(taskId)?.status;
      const attempts = (taskId: string) => env.store.listAttemptsByTask(taskId);
      const pickAssignment = async (taskId: string) => (await sync()).pendingMessages.find(
        (m): m is AttemptAssignMessage => m.type === "attempt.assign" && m.packet.taskId === taskId,
      )!;
      const accept = async (assignment: AttemptAssignMessage) => {
        await send({ ...envelope(), type: "attempt.accept", taskId: assignment.packet.taskId, attemptId: assignment.packet.attemptId,
          accepted: true, inReplyTo: assignment.messageId });
      };
      const proof = (suffix: string, unresolved: string[] = []): AttemptResultPayload => ({
        inputVersion: 1, conclusion: "Fixture diagnosis delivered", unresolved, artifacts: [],
        evidence: ["stack_frame", "code_location"].map(kind => ({ id: `${suffix}-${kind}`, kind, source: "fixture", excerpt: "worker.go:10" })),
      });
      const result = (assignment: AttemptAssignMessage, suffix: string, unresolved: string[] = []) => ({
        ...envelope(), type: "attempt.result", taskId: assignment.packet.taskId, attemptId: assignment.packet.attemptId,
        ...proof(suffix, unresolved),
      });

      const aa = await pickAssignment(a);
      expect(aa.packet.taskId).toBe(a);
      await accept(aa);
      expect(status(a)).toBe("RUNNING");
      expect(status(b)).toBe("OPEN");
      expect(attempts(b)).toHaveLength(0);
      expect(attempts(c)).toHaveLength(0);

      const unresolved = state === "VERIFYING" ? ["Await human verification"] : [];
      let returned: object;
      if (path === "direct") {
        returned = result(aa, "a", unresolved);
      } else {
        env.router.onWorkerDisconnect("w-1");
        const recovery = await sync();
        const q = recovery.pendingMessages.find((m): m is AttemptQueryMessage => m.type === "attempt.query" && m.attemptId === aa.packet.attemptId);
        expect(q).toBeDefined();
        expect(status(a)).toBe("NEEDS_RECONCILE");
        expect(attempts(b)).toHaveLength(0);
        returned = { ...envelope(), type: "attempt.query_response", querySupported: true, found: true,
          state: "completed", inReplyTo: q!.messageId, queryId: q!.queryId, attemptId: aa.packet.attemptId,
          result: proof("a", unresolved) };
      }
      await Promise.all([send(returned), send(returned)]);
      // Assertions run before any new sync, Worker traffic or explicit scheduler call.
      expect(status(a)).toBe(state);
      expect(status(b)).toBe("DISPATCHING");
      expect(attempts(b)).toHaveLength(1);
      expect(status(c)).toBe("OPEN");
      expect(attempts(c)).toHaveLength(0);
      expect(env.store.listActiveAttemptsForWorker("w-1")).toHaveLength(1);

      const bb = await pickAssignment(b);
      expect(bb.packet.attemptId).toBe(attempts(b)[0].attemptId);
      await accept(bb);
      const delivered = result(bb, "b");
      await Promise.all([send(delivered), send(delivered), env.router.tickSupervisor()]);
      expect(status(b)).toBe("COMPLETED");
      expect(status(c)).toBe("DISPATCHING");
      const cc = await pickAssignment(c);
      expect(cc.packet.attemptId).toBe(attempts(c)[0].attemptId);
      await accept(cc);
      await send(result(cc, "c"));
      expect(status(c)).toBe("COMPLETED");
      expect(tasks.map(t => attempts(t).length)).toEqual([1, 1, 1]);
      expect(env.store.listActiveAttemptsForWorker("w-1")).toHaveLength(0);
    } finally { await env.close(); }
  });
});
