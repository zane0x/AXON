import { createHash } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import type { AgentOriginal } from "../../sdk/agent-memory.js";
import type { TaskPacket } from "../../protocol/index.js";
import type { EventRecord, Store, TaskRecord } from "../store/types.js";
import { privateTask, sameOrigin } from "./return-intake.js";

function fingerprint(row: EventRecord, version: number, kind: AgentOriginal["kind"]) {
  return createHash("sha256").update(JSON.stringify([row.taskId, version, kind, row.eventId, row.source,
    row.kind, row.occurredAt, row.dedupKey, row.subscriptionKey, row.payloadJson, row.rawText])).digest("hex");
}

// Called inside the same transaction as routing and the input version change.
// Only an index and a fingerprint are new. Text never comes from a summary.
export function indexOriginal(store: Store, eventId: string, taskId: string, version: number, kind: AgentOriginal["kind"]) {
  const row = store.getEventById(eventId);
  if (!row || row.routingStatus !== "ROUTED" || row.taskId !== taskId || !row.rawText || !store.returns?.indexInput) {
    throw new Error("Missing admitted input");
  }
  store.returns.indexInput(taskId, version, eventId, kind, fingerprint(row, version, kind));
}

export function original(store: Store, task: TaskRecord, revision: number): AgentOriginal {
  const { taskId, inputVersion } = task;
  const returns = store.returns;
  const pointer = returns?.inputAt?.(taskId, revision);
  const row = pointer && store.getEventById(pointer.eventId);
  const owner = returns?.destination(taskId);
  const source = row && returns?.origin(row.eventId);
  if (!pointer || !row || row.eventId !== pointer.eventId || !owner?.agentPlugin || !source ||
      source.agentPlugin !== owner.agentPlugin || !sameOrigin(source, owner) || !privateTask(taskId) ||
      !Number.isSafeInteger(revision) || revision < 1 || revision > inputVersion ||
      row.taskId !== taskId || row.source !== owner.source || row.routingStatus !== "ROUTED" || !row.rawText ||
      (revision === 1 ? pointer.kind !== "request" || row.kind !== "super_agent.request" || source.rootTaskId !== taskId :
        !["answer", "correction"].includes(pointer.kind) || row.kind !== "super_agent.correction" || source.rootTaskId) ||
      pointer.fingerprint !== fingerprint(row, revision, pointer.kind)) throw new Error("Original input unavailable");
  return { inputVersion: revision, input: row.rawText, kind: pointer.kind };
}

// A held reader is scoped to the same live attempt, even if an independent
// verification callback outlives an amendment or a replacement.
export function runningAssignment(store: Store, task: TaskRecord, attemptId: string, version: number) {
  const attempt = store.getAttempt(attemptId);
  if (!attempt || task.activeAttemptId !== attemptId || task.inputVersion !== version ||
      attempt.taskId !== task.taskId || task.status !== "RUNNING" || attempt.status !== "RUNNING" ||
      attempt.executionHandle !== attemptId || attempt.dispatchedInputVersion !== version ||
      attempt.acceptedInputVersion !== version || attempt.phase !== task.phase ||
      attempt.resultJson || attempt.verificationJson || task.approvalGateJson || task.pendingInputRequestJson ||
      !isDeepStrictEqual(JSON.parse(task.revokedActionsJson ?? "[]"), [])) return false;
  const packet: TaskPacket = JSON.parse(attempt.packetJson);
  return packet.taskId === task.taskId && packet.attemptId === attemptId && packet.phase === task.phase &&
    packet.inputVersion <= version && packet.goal === task.goal && packet.authScope.mode === "read_only" &&
    isDeepStrictEqual(packet.authScope, JSON.parse(task.authScopeJson)) &&
    isDeepStrictEqual((packet.context.agent as { route: unknown }).route, JSON.parse(task.contextJson).agent.route);
}

export function completeOriginals(store: Store, task: TaskRecord) {
  const { agent, subscriptionEvents = [] } = JSON.parse(task.contextJson);
  if (!Array.isArray(subscriptionEvents) || subscriptionEvents.length >= task.inputVersion ||
      (task.inputVersion > 1 && !subscriptionEvents.length)) return false;
  for (let version = 1; version <= task.inputVersion; version++) {
    const input = original(store, task, version);
    if (version === 1 && input.input !== agent.request ||
        version === task.inputVersion && input.input !== agent.input) return false;
    const offset = version - task.inputVersion + subscriptionEvents.length - 1;
    if (offset >= 0 && !isDeepStrictEqual(input, subscriptionEvents[offset])) return false;
  }
  return true;
}
