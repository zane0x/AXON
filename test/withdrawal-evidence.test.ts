import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { withdrawalEvidence } from "../src/core/router/withdrawal-evidence.js";
import { SqliteStore } from "../src/core/store/sqlite-store.js";
import type { MessageRecord } from "../src/core/store/types.js";
import { textArtifact } from "../src/sdk/super-agent-worker.js";

const taskId = "tsk_ret_demo", workerId = "worker", attemptId = "attempt", cancelId = "cancel";
const timestamp = "2026-01-01T00:00:00Z";
const queued = { taskId, inputVersion: 1 };
const active = { ...queued, workerId, attemptId, cancelId };

describe("private withdrawal evidence", () => {
  let store: SqliteStore;
  beforeEach(() => {
    store = new SqliteStore(":memory:");
    store.insertTask({ ...queued, pluginName: "books", title: "Find books", goal: "Books", phase: "execute",
      status: "CANCELLED", groupKey: null, requiredResourcesJson: "[]", requiredCapabilitiesJson: "{}",
      authScopeJson: "{}", contextJson: "{}", deliverableSpecJson: "{}", activeAttemptId: null,
      pendingInputRequestJson: null, createdAt: timestamp, updatedAt: timestamp });
  });
  afterEach(() => store.close());

  function start() {
    store.insertAttempt({ taskId, attemptId, workerId, phase: "execute", status: "CANCEL_REQUESTED",
      executionHandle: attemptId, dispatchedInputVersion: 1, acceptedInputVersion: 1, packetJson: "{}",
      lastHeartbeatAt: null, lastProgressAt: null, lastCheckpointId: null, evidenceJson: "[]", error: null,
      resultJson: null, verificationJson: null, createdAt: timestamp, updatedAt: timestamp });
    store.updateTask(taskId, { status: "WAITING_INPUT", activeAttemptId: attemptId });
  }
  function cancelled() {
    store.updateTask(taskId, { status: "CANCELLED", activeAttemptId: null });
    store.updateAttempt(attemptId, { status: "CANCELLED" });
  }
  // A fixed clock exercises persisted ordering without relying on Worker clocks.
  function record(type: string, messageId: string, fields: object, patch: Partial<MessageRecord> = {}) {
    store.insertMessage({ taskId, workerId, attemptId, messageId, msgType: type,
      direction: ["attempt.cancel", "attempt.query"].includes(type) ? "outbound" : "inbound",
      deliveryState: "processed", detail: null, createdAt: timestamp, updatedAt: timestamp,
      payloadJson: JSON.stringify({ type, messageId, timestamp, attemptId, ...fields }), ...patch });
  }
  const cancel = (patch?: Partial<MessageRecord>) =>
    record("attempt.cancel", cancelId, { taskId, reason: "private withdrawal" }, patch);
  const ack = (status: string, patch?: Partial<MessageRecord>) =>
    record("attempt.cancel_ack", status, { taskId, status, inReplyTo: cancelId }, patch);
  const query = (id = "query") =>
    record("attempt.query", id, { taskId, queryId: id, executionHandle: attemptId });
  const response = (patch: object = {}) => record("attempt.query_response", "reply", {
    inReplyTo: "query", queryId: "query", found: true, querySupported: true,
    executionHandle: attemptId, inputVersion: 1, state: "cancelled", ...patch });
  const evidence = () => withdrawalEvidence(store, active);

  it("proves a queued cancellation only while no assignment exists", () => {
    expect(withdrawalEvidence(store, queued)).toBe("stopped");
    store.updateTask(taskId, { status: "OPEN" });
    expect(withdrawalEvidence(store, queued)).toBe("unknown");
    start();
    cancelled();
    expect(withdrawalEvidence(store, queued)).toBe("unknown");
    expect(evidence()).toBe("unknown");
  });

  it("requires a confirmed acknowledgement as well as both cancelled rows", () => {
    start();
    cancel({ deliveryState: "sent" });
    expect(evidence()).toBe("pending");
    store.updateMessageDelivery(cancelId, "processed", null, timestamp);
    ack("cancel_requested");
    expect(evidence()).toBe("pending");
    ack("cancel_confirmed");
    expect(evidence()).toBe("unknown");
    cancelled();
    expect(evidence()).toBe("stopped");
    for (const patch of [{ workerId: "other" }, { cancelId: "other" }, { attemptId: "other" }, { inputVersion: 2 }]) {
      expect(withdrawalEvidence(store, { ...active, ...patch })).toBe("unknown");
    }
  });

  it.each(["not_found", "unsupported"])("keeps %s uncertain even after a local terminal update", status => {
    start();
    cancel();
    ack(status);
    expect(evidence()).toBe("unknown");
    cancelled();
    record("attempt.result", "late", { taskId, inputVersion: 1, conclusion: "late" });
    expect(evidence()).toBe("unknown");
  });

  it.each([{ workerId: "other" }, { deliveryState: "rejected" as const }, { payloadJson: "{}" },
    { direction: "outbound" as const }])("rejects a mismatched ACK record %j", patch => {
    start();
    cancel();
    ack("cancel_confirmed", patch);
    cancelled();
    expect(evidence()).toBe("unknown");
  });

  it("rejects a confirmed ACK referencing a different outbound operation", () => {
    start();
    record("attempt.cancel", cancelId, { taskId, reason: "other action" });
    ack("cancel_confirmed");
    cancelled();
    expect(evidence()).toBe("unknown");
  });

  it("keeps a running callback pending after an acknowledged cancellation request", () => {
    start();
    cancel();
    ack("cancel_requested");
    query();
    response({ state: "running" });
    expect(evidence()).toBe("pending");
    cancelled();
    expect(evidence()).toBe("unknown");
  });

  it("accepts a current query after the cancellation, never a superseded one", () => {
    start();
    cancel();
    ack("cancel_requested");
    query();
    response();
    cancelled();
    expect(evidence()).toBe("stopped");
    query("newer");
    expect(evidence()).toBe("unknown");
  });

  it("rejects a delayed response to a query issued before withdrawal", () => {
    start();
    query();
    cancel();
    response();
    cancelled();
    expect(evidence()).toBe("unknown");
  });

  it.each([{ found: false }, { querySupported: false }, { inputVersion: 2 }, { executionHandle: "other" },
    { queryId: "other" }, { inReplyTo: "other" }, { state: "completed" }, { resultMessageId: "late" }])(
    "rejects contradictory cancellation responses %j", patch => {
      start();
      cancel();
      query();
      response(patch);
      cancelled();
      expect(evidence()).toBe("unknown");
    });

  it("recognizes a verified held report without a fabricated cancellation", () => {
    const held = { ...queued, workerId, attemptId, held: true };
    start();
    const report = textArtifact(taskId, 1, "Three books");
    store.updateTask(taskId, { status: "COMPLETED", activeAttemptId: null });
    store.updateAttempt(attemptId, { status: "COMPLETED", verificationJson: '{"status":"verified"}',
      resultJson: JSON.stringify({ inputVersion: 1, conclusion: "Three books", artifacts: [report] }) });
    expect(withdrawalEvidence(store, held)).toBe("unknown");
    store.insertArtifact({ artifactId: report.id, taskId, attemptId, kind: report.kind, uri: report.uri,
      sha256: report.sha256, summary: null, createdAt: timestamp });
    expect(withdrawalEvidence(store, held)).toBe("stopped");
    expect(withdrawalEvidence(store, { ...held, cancelId })).toBe("unknown");
    expect(evidence()).toBe("unknown");
    store.updateAttempt(attemptId, { verificationJson: '{"status":"rejected"}' });
    expect(withdrawalEvidence(store, held)).toBe("unknown");
  });
});
