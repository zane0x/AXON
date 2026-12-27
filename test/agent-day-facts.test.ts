import { expect, it } from "vitest";
import { dayFacts } from "../src/core/router/agent-day-facts.js";
import { queuedAnswer } from "../src/core/router/agent-wait.js";
import type { AttemptRecord, MessageRecord, Store, TaskRecord } from "../src/core/store/types.js";

function active() {
  const createdAt = "2026-01-01T00:00:00.000Z";
  const taskId = "tsk_ret_private", attemptId = "private-attempt";
  const packet = { taskId, attemptId, phase: "execute", inputVersion: 1 };
  const task = { taskId, createdAt, inputVersion: 2, activeAttemptId: attemptId, phase: "execute",
    status: "RUNNING", pendingInputRequestJson: null } as TaskRecord;
  const attempt: AttemptRecord = { taskId, attemptId, phase: "execute", createdAt, updatedAt: createdAt,
    packetJson: JSON.stringify(packet), status: "RUNNING", error: null, evidenceJson: "[]", resultJson: null,
    verificationJson: null, lastHeartbeatAt: null, lastProgressAt: null, lastCheckpointId: null,
    workerId: "private-worker", executionHandle: attemptId, acceptedInputVersion: 1,
    dispatchedInputVersion: 2 };
  const rows: MessageRecord[] = [];
  function add(direction: MessageRecord["direction"], type: string, messageId: string, values: object) {
    const payload = { taskId, attemptId, type, messageId, timestamp: "worker-clock", ...values };
    const row: MessageRecord = { taskId, attemptId, direction, messageId, msgType: type, detail: null,
      workerId: attempt.workerId, createdAt, updatedAt: createdAt, deliveryState: "processed",
      payloadJson: JSON.stringify(payload) };
    rows.push(row);
    return row;
  }
  add("outbound", "attempt.assign", "assign", { packet });
  const input = add("outbound", "attempt.append_input", "append", { inputVersion: 2, substantive: true,
    inReplyToRequestId: "agent-wait:suspended:one", content: "private answer" });
  add("inbound", "attempt.accept", "accept", { inReplyTo: "assign", accepted: true, executionHandle: attemptId });
  const store = { listAttemptsByTask: () => [attempt], listMessagesByTask: () => rows,
    listPendingOutboundMessages: () => [input] } as unknown as Store;
  return { store, task, attempt, input, add };
}

it("distinguishes queued answers and submitted appends from a processed receipt on the router clock", () => {
  const { store, task, attempt, input, add } = active();
  const accepted = () => dayFacts(store, task, {})!.timeline.filter(e => e.kind === "accepted").map(e => e.version);
  input.deliveryState = "pending";
  input.detail = queuedAnswer;
  expect(dayFacts(store, task, { progress: "advancing" })?.reason).toBe("input_queued");
  expect(accepted()).toEqual([1]);
  attempt.acceptedInputVersion = 2;
  input.deliveryState = "processed";
  add("inbound", "message.ack", "submitted", { targetMessageId: "append", stage: "submitted", inputVersion: 2 });
  add("inbound", "message.ack", "other", { targetMessageId: "different", stage: "processed", inputVersion: 2 });
  expect(accepted()).toEqual([1]);
  add("inbound", "message.ack", "processed", { targetMessageId: "append", stage: "processed", inputVersion: 2 });
  expect(accepted()).toEqual([1, 2]);
  expect(JSON.stringify(dayFacts(store, task, {}))).not.toMatch(/private|worker-clock/);
});

it("requires a processed failure after acceptance of this exact version and keeps conflicting evidence unresolved", () => {
  const { store, task, attempt, add } = active();
  task.activeAttemptId = null;
  task.status = attempt.status = "FAILED";
  attempt.acceptedInputVersion = task.inputVersion;
  attempt.error = "private limit";
  const outcome = () => dayFacts(store, task, {});
  const status = { kind: "failed", error: "private failure", summary: "private details" };
  add("inbound", "attempt.status", "before", status);
  add("inbound", "message.ack", "ack", { targetMessageId: "append", stage: "processed", inputVersion: 2 });
  add("inbound", "attempt.status", "foreign", { ...status, executionHandle: "another" });
  add("inbound", "attempt.status", "wrong-worker", status).workerId = "another";
  const last = add("inbound", "attempt.status", "after", status);
  last.deliveryState = "rejected";
  expect(outcome()?.reason).toBe("unknown");
  last.deliveryState = "processed";
  expect(outcome()?.reason).toBe("execution_failed");
  expect(outcome()?.timeline.at(-1)).toEqual({ kind: "failed", version: 2, at: last.createdAt });
  expect(JSON.stringify(outcome())).not.toMatch(/private|worker-clock/);
  attempt.resultJson = "{}";
  expect(outcome()?.reason).toBe("unknown");
  attempt.resultJson = null;
  attempt.acceptedInputVersion = 1;
  expect(outcome()?.reason).toBe("unknown");
});

it("follows the current active attempt even with an earlier failure and a retry marker", () => {
  const { store, task, attempt, add } = active();
  const previous = { ...attempt, attemptId: "first", status: "FAILED" as const };
  store.listAttemptsByTask = () => [previous, attempt];
  task.contextJson = JSON.stringify({ dispatchGeneration: 1, retriedAt: task.createdAt, dispatchBlocked: false });
  add("inbound", "attempt.status", "old", { kind: "failed", attemptId: previous.attemptId }).attemptId = previous.attemptId;
  const current = dayFacts(store, task, { progress: "advancing", units: 1 });
  expect(current?.reason).toBe("advancing");
  expect(current?.timeline.some(e => e.kind === "failed")).toBe(false);
  task.activeAttemptId = previous.attemptId;
  expect(dayFacts(store, task, {})).toBeUndefined();
});

it("gives stopping and recovery precedence over an earlier question or progress sample", () => {
  const { store, task, attempt } = active();
  task.status = "WAITING_INPUT";
  task.pendingInputRequestJson = "{}";
  attempt.status = "CANCEL_REQUESTED";
  const evidence = { question: { prompt: "private question" }, progress: "advancing" as const };
  expect(dayFacts(store, task, evidence)?.reason).toBe("stop_pending");
  attempt.status = task.status = "UNKNOWN";
  expect(dayFacts(store, task, evidence)?.reason).toBe("reconciling");
  expect(dayFacts(store, task, evidence)?.question).toBeUndefined();
  attempt.status = task.status = "CANCELLED";
  task.activeAttemptId = null;
  expect(dayFacts(store, task, evidence)).toBeUndefined();
});

it("keeps a heartbeat inconclusive and recognizes a current input failure without copying its text", () => {
  const { store, task, attempt, add } = active();
  attempt.lastHeartbeatAt = task.createdAt;
  attempt.acceptedInputVersion = task.inputVersion;
  expect(dayFacts(store, task, {})?.reason).toBe("unknown");
  expect(dayFacts(store, task, { progress: "advancing", units: 2 })).toMatchObject({ group: "work", units: 2 });
  attempt.lastCheckpointId = "agent:input-unavailable:v2";
  add("inbound", "attempt.status", "progress", { kind: "progress", checkpointId: attempt.lastCheckpointId,
    summary: "private diagnostic" });
  const detail = dayFacts(store, task, { progress: "unchanged" });
  expect(detail).toMatchObject({ reason: "waiting", group: "blocked" });
  expect(JSON.stringify(detail)).not.toContain("private");
});
