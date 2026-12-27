import { createHash } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import { AttemptAssignMessageSchema, AttemptQueryMessageSchema, TaskPacketSchema,
  WorkerToRouterMessageSchema, type AttemptQueryMessage, type AttemptQueryResponseMessage,
  type AttemptStatusMessage, type AgentProgressMarker } from "../../protocol/index.js";
import { canRestore, validateMarker } from "../../sdk/agent-scan.js";
import { follows, readerProgress } from "../../sdk/agent-reader-progress.js";
import type { ScanHead } from "../store/agent-scans.js";
import type { AttemptRecord, Store, TaskRecord } from "../store/types.js";
import type { ReturnHost } from "./return-channels.js";
import { ownsHistory } from "./agent-ownership.js";
import { privateTask } from "./return-intake.js";

// Use the Router's pointers into the journal, never a supplied cursor.
function journal(store: Store, att: AttemptRecord, id: string, type: string, outbound = false) {
  const row = store.getMessage(id);
  if (row?.direction !== (outbound ? "outbound" : "inbound") || row.deliveryState !== "processed" ||
      row.taskId !== att.taskId || row.attemptId !== att.attemptId || row.workerId !== att.workerId ||
      row.msgType !== type) throw Error("Missing scan evidence");
  const data = JSON.parse(row.payloadJson);
  if (data.messageId !== id || data.type !== type) throw Error("Invalid scan evidence");
  return data;
}

export const awaitingFence = "Awaiting supervisor evidence for a private scan";

// Keep the reason for *this* not-found response on its existing journal row.
// A bare UNKNOWN, even with a perfectly valid marker, is never sufficient.
export function missingProof(head: ScanHead, checkpoint: string | null, query: AttemptQueryMessage,
    response: AttemptQueryResponseMessage) {
  return createHash("sha256").update(JSON.stringify([head.acceptId, head.markerId, head.takeoverId,
    head.ownerId, checkpoint, AttemptQueryMessageSchema.strict().parse(query),
    WorkerToRouterMessageSchema.parse(response)])).digest("hex");
}

function absent(store: Store, att: AttemptRecord, head: ScanHead) {
  const row = store.listMessagesByTask(att.taskId).findLast(m =>
    m.attemptId === att.attemptId && m.msgType === "attempt.query_response" && m.deliveryState === "processed");
  if (!row?.detail || att.error !== awaitingFence || att.resultJson || att.verificationJson) return false;
  const msg = WorkerToRouterMessageSchema.parse(journal(store, att, row.messageId, "attempt.query_response"));
  if (msg.type !== "attempt.query_response" || msg.attemptId !== att.attemptId || msg.found || !msg.querySupported ||
      msg.state || msg.executionHandle || msg.result || msg.resultMessageId || msg.decodeFailureReceipt ||
      msg.inputVersion || msg.lastCheckpointId) return false;
  const query = AttemptQueryMessageSchema.strict().parse(journal(store, att, msg.inReplyTo, "attempt.query", true));
  return query.taskId === att.taskId && query.attemptId === att.attemptId && query.queryId === msg.queryId &&
    query.executionHandle === att.attemptId && !query.agentWait && !query.agentProgress &&
    store.getMessage(query.messageId)?.detail === "not_found" &&
    row.detail === missingProof(head, att.lastCheckpointId, query, msg);
}

function assignment(store: Store, host: ReturnHost | undefined, task: TaskRecord, att: AttemptRecord,
    deferred = false) {
  const { taskId } = task;
  const { attemptId, workerId } = att;
  const head = store.returns?.inbox?.scans?.get(attemptId);
  const origin = store.returns?.destination(taskId);
  const agent = origin && host?.agent(origin);
  const domain = agent?.progress;
  if (!domain || !head || !privateTask(taskId) || att.taskId !== taskId || task.activeAttemptId !== attemptId ||
      att.executionHandle !== attemptId || task.status !== att.status || task.pendingInputRequestJson ||
      att.acceptedInputVersion !== task.inputVersion || !host?.permitsAgent(taskId)) return;
  const authorized = () => deferred ? !!origin && domain.recheck && task.status === "UNKNOWN" &&
    ownsHistory(store, taskId, { ...origin, agentPlugin: agent.work.name }) &&
    agent.canRead(JSON.parse(task.contextJson), taskId) :
    ["RUNNING", "NEEDS_RECONCILE"].includes(task.status) && agent.current(JSON.parse(task.contextJson), taskId, true);
  if (!authorized() || (deferred && !absent(store, att, head))) return;
  const packet = TaskPacketSchema.strict().parse(JSON.parse(att.packetJson));
  const accepted = journal(store, att, head.acceptId, "attempt.accept");
  const assign = AttemptAssignMessageSchema.parse(journal(store, att, accepted.inReplyTo, "attempt.assign", true));
  if (accepted.accepted !== true || accepted.attemptId !== attemptId || accepted.executionHandle !== attemptId ||
      accepted.taskId !== taskId || !isDeepStrictEqual(assign.packet, packet) || packet.inputVersion !== task.inputVersion ||
      !isDeepStrictEqual(packet.context, JSON.parse(task.contextJson))) return;
  let marker: AgentProgressMarker | undefined;
  if (head.markerId) {
    const msg = WorkerToRouterMessageSchema.parse(journal(store, att, head.markerId, "attempt.status"));
    if (msg.type !== "attempt.status" || !msg.agentProgress || msg.checkpointId !== att.lastCheckpointId ||
        msg.attemptId !== attemptId || msg.taskId !== taskId) return;
    marker = msg.agentProgress;
    validateMarker(domain, workerId, packet, marker);
    if (head.takeoverId) {
      const claim = WorkerToRouterMessageSchema.parse(journal(store, att, head.takeoverId, "attempt.query_response"));
      if (claim.type !== "attempt.query_response" || claim.agentResume?.instanceId !== head.ownerId ||
          claim.attemptId !== attemptId || claim.inputVersion !== task.inputVersion ||
          claim.lastCheckpointId !== att.lastCheckpointId) return;
      const query = AttemptQueryMessageSchema.parse(journal(store, att, claim.inReplyTo, "attempt.query", true));
      if (query.queryId !== claim.queryId || query.taskId !== taskId || query.attemptId !== attemptId ||
          query.executionHandle !== attemptId || query.agentProgress || query.agentWait) return;
    } else if (head.ownerId !== marker.instanceId) return;
  } else if (att.lastCheckpointId || head.takeoverId) return;
  return { head, marker, domain, packet, authorized };
}

export function scanEvidence(store: Store, host: ReturnHost | undefined, task: TaskRecord, att: AttemptRecord,
    deferred = false) {
  try { return assignment(store, host, task, att, deferred); } catch { return; }
}

// A new marker replaces the takeover pointer. Earlier owners still cannot
// claim the assignment again, including a holder that never advanced a unit.
function previousOwner(store: Store, att: AttemptRecord, instance: string) {
  return store.listMessagesByTask(att.taskId).some(row => {
    if (row.attemptId !== att.attemptId || row.direction !== "inbound" || row.deliveryState !== "processed" ||
        (row.msgType !== "attempt.status" && row.msgType !== "attempt.query_response")) return false;
    const msg = JSON.parse(row.payloadJson);
    return msg.agentProgress?.instanceId === instance || msg.agentResume?.instanceId === instance ||
      msg.agentResume?.ownerId === instance;
  });
}

// Project only onto an exact query, after independent fencing. The response
// repeats this entire read under the transaction that advances the owner.
export function offerScan(store: Store, host: ReturnHost | undefined, task: TaskRecord, att: AttemptRecord,
    instance: string, options?: { ownerId?: string; missing?(head: ScanHead): void }): AttemptQueryMessage["agentProgress"] {
  try {
    const live = assignment(store, host, task, att, options?.ownerId !== undefined);
    if (!live?.marker || !canRestore(live.domain, live.marker) ||
        live.head.ownerId === instance || live.marker.instanceId === instance ||
        (options?.ownerId !== undefined && live.head.ownerId !== options.ownerId) ||
        (live.domain.recheck && previousOwner(store, att, instance))) return;
    let fenced = false;
    try { fenced = live.domain.isFenced(live.head.ownerId) === true; } catch { /* proof unavailable */ }
    if (fenced && live.domain.recheck && live.domain.isFenced(instance) !== false) return;
    if (!host?.permitsAgent(task.taskId) || !live.authorized()) return;
    if (!fenced) {
      if (live.domain.recheck && task.status === "NEEDS_RECONCILE") options?.missing?.(live.head);
      return;
    }
    return { packet: live.packet, marker: live.marker, ownerId: live.head.ownerId };
  } catch { return; }
}

// The checked acknowledgement is the only permission to run the prepared
// replacement. Replaying a response cannot obtain another grant.
export function advanceScan(store: Store, host: ReturnHost | undefined, task: TaskRecord, att: AttemptRecord,
    instance: string, msg: AttemptStatusMessage | AttemptQueryResponseMessage,
    ownerId?: string): "processed" | "duplicate" | "rejected" {
  const scans = store.returns?.inbox?.scans;
  if (!scans || !WorkerToRouterMessageSchema.safeParse(msg).success) return "rejected";
  const prior = store.getMessage(msg.messageId);
  if (msg.type === "attempt.query_response") {
    const claim = msg.agentResume;
    if (prior || claim?.instanceId !== instance || msg.inputVersion !== task.inputVersion ||
        msg.lastCheckpointId !== att.lastCheckpointId) return "rejected";
    const row = store.getMessage(msg.inReplyTo);
    if (row?.workerId !== att.workerId || row.direction !== "outbound" || row.taskId !== task.taskId ||
        row.attemptId !== att.attemptId || row.msgType !== "attempt.query" ||
        !["pending", "sent"].includes(row.deliveryState)) return "rejected";
    const query = AttemptQueryMessageSchema.strict().parse(JSON.parse(row.payloadJson));
    if (query.queryId !== msg.queryId || query.messageId !== msg.inReplyTo || query.taskId !== task.taskId ||
        query.attemptId !== att.attemptId || query.executionHandle !== att.attemptId || query.agentWait ||
        query.agentProgress) return "rejected";
    const head = scans.get(att.attemptId);
    if (!head || head.ownerId !== claim.ownerId || !offerScan(store, host, task, att, instance, { ownerId })) return "rejected";
    return scans.advance(att.attemptId, head, msg.messageId, instance) ? "processed" : "rejected";
  }
  const point = msg.agentProgress;
  if (!point || point.instanceId !== instance || msg.taskId !== task.taskId || att.status !== "RUNNING") return "rejected";
  const live = assignment(store, host, task, att);
  if (!live || live.head.ownerId !== instance) return "rejected";
  if (prior) {
    return live.head.markerId === msg.messageId && isDeepStrictEqual(JSON.parse(prior.payloadJson), msg)
      ? "duplicate" : "rejected";
  }
  const previous = live.marker;
  if (previous && (previous.units > point.units || (previous.units === point.units && previous.json !== point.json) ||
      previous.dataVersion !== point.dataVersion || !isDeepStrictEqual(previous.plan, point.plan))) return "rejected";
  validateMarker(live.domain, att.workerId, live.packet, point);
  if (live.domain[readerProgress] && !follows(previous, point, instance)) return "rejected";
  if (!host?.permitsAgent(task.taskId) || !live.authorized()) return "rejected";
  return scans.advance(att.attemptId, live.head, msg.messageId) ? "processed" : "rejected";
}
