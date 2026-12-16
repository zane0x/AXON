import crypto from "node:crypto";
import { describe, expect, it } from "vitest";
import type { AttemptAssignMessage, AttemptQueryMessage, WorkerSyncResponse } from "../src/protocol/index.js";
import { SimulatedWorkerAdapter } from "../examples/sim-worker/simulated-worker.js";
import type { WorkerPersistedState, WorkerToRouterMessage } from "../src/worker-sdk/index.js";
import { WorkerClient } from "../src/worker-sdk/index.js";
import { createTempDbPath, startTestRouter, waitUntil } from "./helpers.js";

// Regression for #65: a terminal result still sitting unacked in the Worker
// outbox must keep one persistent identity when query recovery delivers it.
// The query response references the original attempt.result message ID, its
// ACK also confirms (clears) the original outbox entry, and replaying either
// channel afterwards is a duplicate that is not verified/triggered again.
describe("query recovery result identity (#65)", () => {
  it.each([false, true])(
    "query-confirmed result clears the original outbox entry (adapterForgotExecution=%s)",
    async (adapterForgotExecution) => {
      const tmp = createTempDbPath("axon-qres-identity-");
      const env = await startTestRouter({ dbPath: tmp.dbPath });
      const adapter = new SimulatedWorkerAdapter({ mode: "controlled" });
      let saved: WorkerPersistedState | null = null;
      const sent: WorkerToRouterMessage[] = [];
      const client = new WorkerClient({
        workerId: "w-1",
        routerUrl: env.addr.url,
        authToken: "test-secret-token",
        adapter,
        autoReconnect: false,
        stateStore: {
          load: () => saved,
          save: (state) => {
            saved = JSON.parse(JSON.stringify(state)) as WorkerPersistedState;
          },
        },
        hooks: {
          onBeforeSend: (msg) => {
            sent.push(JSON.parse(JSON.stringify(msg)) as WorkerToRouterMessage);
            // The original attempt.result never reaches the Router and is
            // never ACKed, so it stays in the durable outbox.
            if (msg.type === "attempt.result") return false;
            return true;
          },
        },
      });
      try {
        await client.connect();
        const { taskId } = await env.router.ingestEvent({
          source: "alertmanager",
          kind: "panic_alert",
          payload: { service: "identity", panicType: "panic", topFrame: "i.go:9" },
        });
        await waitUntil(() => env.store.getTask(taskId!)?.status === "RUNNING", 5000);
        const attemptId = env.store.getTask(taskId!)!.activeAttemptId!;

        await adapter.finishAttempt(attemptId, {
          conclusion: "Root cause confirmed for identity",
        });
        const original = saved!.outbox.find((m) => m.type === "attempt.result")!;
        expect(original).toBeDefined();
        expect(env.store.getAttempt(attemptId)!.resultJson).toBeNull();

        if (adapterForgotExecution) adapter.executions.delete(attemptId);

        // Reconnect: Router reconciles via attempt.query while the original
        // result is still unacked in the outbox (its resend is dropped too).
        await client.disconnect({ disableAutoReconnect: true });
        await client.connect();

        await waitUntil(() => env.store.getTask(taskId!)?.status === "COMPLETED", 5000);
        const queryResponse = sent.find(
          (m) => m.type === "attempt.query_response" && m.result,
        ) as Extract<WorkerToRouterMessage, { type: "attempt.query_response" }>;
        expect(queryResponse).toBeDefined();
        // Same persistent result identity, not a newly minted processable copy.
        expect(queryResponse.resultMessageId).toBe(original.messageId);

        // The query ACK confirms the original result too: neither channel
        // remains in the durable outbox to be replayed later.
        await waitUntil(
          () =>
            !saved!.outbox.some(
              (m) => m.type === "attempt.result" || m.type === "attempt.query_response",
            ),
          5000,
        );

        const notificationsBefore = env.notifications.length;
        const decisionsBefore = env.store.listDecisionsByTask(taskId!).length;
        const post = async (body: object) => {
          const r = await fetch(`${env.addr.url}/api/v1/workers/w-1/messages`, {
            method: "POST",
            headers: {
              authorization: "Bearer test-secret-token",
              "content-type": "application/json",
            },
            body: JSON.stringify(body),
          });
          expect(r.ok).toBe(true);
          return r.json();
        };
        // Replay of the original result and of the old query message: both
        // duplicates, neither re-verified nor re-triggered.
        expect((await post(original)).stage).toBe("duplicate");
        expect((await post(queryResponse)).stage).toBe("duplicate");
        expect(env.notifications.length).toBe(notificationsBefore);
        expect(env.store.listDecisionsByTask(taskId!)).toHaveLength(decisionsBefore);
        expect(env.store.getTask(taskId!)?.status).toBe("COMPLETED");
      } finally {
        await client.stop();
        await env.close();
        tmp.cleanup();
      }
    },
  );
});

describe("router result identity across channels (#65)", () => {
  it("a later query referencing the confirmed original result is a duplicate", async () => {
    const tmp = createTempDbPath("axon-qres-router-");
    const env = await startTestRouter({ dbPath: tmp.dbPath, allowedWorkers: ["w"] });
    const envelope = () => ({ messageId: crypto.randomUUID(), timestamp: new Date().toISOString() });
    const post = async (path: string, body: object) => {
      const r = await fetch(`${env.addr.url}/api/v1/${path}`, {
        method: "POST",
        headers: { authorization: "Bearer test-secret-token", "content-type": "application/json" },
        body: JSON.stringify(body),
      });
      expect(r.ok, path).toBe(true);
      return r.json();
    };
    const capabilities = {
      runtime: "identity-fixture", resources: [], supportsAppendInput: false, supportsQuery: true,
      supportsCancel: false, supportsResume: false, inputAckGranularity: "received", maxConcurrency: 1,
    };
    const sync = async () => (await post("workers/w/sync", { capabilities })) as WorkerSyncResponse;
    try {
      await sync();
      const { taskId } = await post("events", {
        source: "alertmanager", kind: "panic_alert",
        payload: { service: "router-identity", panicType: "panic", topFrame: "r.go:3", requiredResources: [] },
      });
      const assign = (await sync()).pendingMessages.find(
        (m): m is AttemptAssignMessage => m.type === "attempt.assign" && m.packet.taskId === taskId,
      )!;
      await post("workers/w/messages", {
        ...envelope(), type: "attempt.accept", taskId, attemptId: assign.packet.attemptId,
        inReplyTo: assign.messageId, accepted: true,
      });
      env.router.onWorkerDisconnect("w");
      const query = (await sync()).pendingMessages.find(
        (m): m is AttemptQueryMessage => m.type === "attempt.query" && m.attemptId === assign.packet.attemptId,
      )!;
      const payload = {
        inputVersion: 1, conclusion: "Diagnosis for router-identity", unresolved: [], artifacts: [],
        evidence: ["stack_frame", "code_location"].map((kind) => ({
          id: `ri-${kind}`, kind, source: "fixture", excerpt: "r.go:3",
        })),
      };
      const original = await post("workers/w/messages", {
        messageId: "res-original-identity", timestamp: new Date().toISOString(),
        type: "attempt.result", taskId, attemptId: assign.packet.attemptId, ...payload,
      });
      expect(original.stage).toBe("processed");
      const notificationsBefore = env.notifications.length;
      const decisionsBefore = env.store.listDecisionsByTask(taskId).length;

      // A fresh query response (new message ID) carrying the same result
      // under its persistent identity must not be processed a second time.
      const recovered = await post("workers/w/messages", {
        ...envelope(), type: "attempt.query_response", queryId: query.queryId,
        inReplyTo: query.messageId, attemptId: assign.packet.attemptId,
        querySupported: true, found: true, state: "completed",
        result: payload, resultMessageId: "res-original-identity",
      });
      expect(recovered.stage).toBe("duplicate");

      // An identity pointing at a non-result message is rejected outright.
      const forged = await post("workers/w/messages", {
        ...envelope(), type: "attempt.query_response", queryId: query.queryId,
        inReplyTo: query.messageId, attemptId: assign.packet.attemptId,
        querySupported: true, found: true, state: "completed",
        result: payload, resultMessageId: assign.messageId,
      });
      expect(forged.stage).toBe("rejected");

      expect(env.notifications.length).toBe(notificationsBefore);
      expect(env.store.listDecisionsByTask(taskId)).toHaveLength(decisionsBefore);
    } finally {
      await env.close();
      tmp.cleanup();
    }
  });
});
