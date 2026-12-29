import { observationReceipt, parked } from "./agent-observation-wait.js";
import { appendRecent } from "../../sdk/agent-history.js";
import type { AgentOriginal } from "../../sdk/agent-memory.js";
import { completeOriginals } from "./agent-originals.js";
import { createHash } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import { AttemptRequestInputMessageSchema, TaskPacketSchema,
  type AttemptAppendInputMessage, type AttemptQueryMessage } from "../../protocol/index.js";
import { waitId } from "../../sdk/super-agent-worker.js";
import type { QuestionReservation } from "../store/return-channels.js";
import type { AttemptRecord, PendingInputRequest, Store, TaskRecord } from "../store/types.js";
import type { ReturnHost } from "./return-channels.js";
import { privateTask, scopedKey, storedReturnEvent } from "./return-intake.js";

export function durableAgent(store: Store, task: TaskRecord, attempt: AttemptRecord): boolean {
  if (!privateTask(task.taskId)) return false;
  const origin = store.returns?.destination(task.taskId);
  if (origin && !origin.agentPlugin) return false;
  try {
    const agent = JSON.parse(task.contextJson).agent;
    const original = JSON.parse(attempt.packetJson).context.agent;
    return !!(agent?.continuationRevision || original?.continuationRevision ||
      // A replacement cannot attest to the previous planner's settlement.
      // Ordinary live questions still use their original answer path.
      ((agent?.progressRevision || original?.progressRevision || agent?.route?.scheduledPlanner ||
        original?.route?.scheduledPlanner) && !task.pendingInputRequestJson) ||
      store.returns?.inbox?.scans?.get(attempt.attemptId)?.markerId ||
      JSON.parse(task.pendingInputRequestJson ?? "null")?.requestId?.startsWith("agent-wait:"));
  } catch { return true; }
}

// Reconstruct only the original suspended assignment. Neither a worker inventory
// nor an old query envelope is proof of a current, confirmed waiting point.
export function confirmedWait(store: Store, host: ReturnHost | undefined, task: TaskRecord, att: AttemptRecord,
    answer?: AttemptAppendInputMessage): AttemptQueryMessage["agentWait"] {
  return readWait(store, host, task, att, answer, false);
}

// Only the answer inbox may validate a question before its send completes.
// Return no checkpoint, Worker packet, capacity credit or execution authority.
export function reservedPrompt(store: Store, host: ReturnHost, task: TaskRecord, att: AttemptRecord,
    reservation: QuestionReservation) {
  if (reservation.state !== "unknown" || reservation.taskId !== task.taskId ||
      reservation.attemptId !== att.attemptId || reservation.inputVersion !== task.inputVersion ||
      reservation.phase !== task.phase) return;
  const wait = readWait(store, host, task, att, undefined, false, reservation);
  if (wait?.checkpoint.suspended) return { requestId: wait.requestId, prompt: wait.prompt };
}

function readWait(store: Store, host: ReturnHost | undefined, task: TaskRecord, att: AttemptRecord,
    answer: AttemptAppendInputMessage | undefined, capacityOnly: boolean,
    reservation?: QuestionReservation): AttemptQueryMessage["agentWait"] {
  try {
    const { taskId } = task;
    const { attemptId, workerId } = att;
    const packet = TaskPacketSchema.strict().parse(JSON.parse(att.packetJson));
    const version = packet.inputVersion;
    if (!privateTask(taskId) || task.activeAttemptId !== attemptId || att.taskId !== taskId ||
        packet.taskId !== taskId || packet.attemptId !== attemptId || att.executionHandle !== attemptId ||
        task.phase !== "execute" || att.phase !== task.phase || packet.phase !== task.phase || task.goal !== packet.goal ||
        packet.childWriteLease || packet.capabilityGrants || packet.monetaryReservation || packet.priorAttempt ||
        packet.nativeResultRecovery || packet.requiredDynamicResources || store.getChildSlot(taskId) ||
        store.goalOwners?.getBinding(taskId) || !isDeepStrictEqual(JSON.parse(task.authScopeJson), packet.authScope) ||
        att.acceptedInputVersion !== version || att.dispatchedInputVersion !== task.inputVersion ||
        task.status !== att.status || att.resultJson || att.verificationJson) return;
    const sent = reservation ?? store.returns?.sentQuestion?.(taskId, attemptId, version, task.phase);
    if (!sent) return;
    const pending: PendingInputRequest = JSON.parse(sent.question);
    const { requestId, requestMessageId, prompt } = pending;
    const key = createHash("sha256").update(JSON.stringify([taskId, attemptId, requestId])).digest("hex");
    if (pending.attemptId !== attemptId || pending.kind !== "clarification" || !requestMessageId ||
        sent.key !== "needs_input_v2:" + key) return;
    const row = store.getMessage(requestMessageId);
    if (row?.msgType !== "attempt.request_input" || row.direction !== "inbound" || row.deliveryState !== "processed" ||
        row.workerId !== workerId || row.attemptId !== attemptId || row.taskId !== taskId) return;
    const msg = AttemptRequestInputMessageSchema.parse(JSON.parse(row.payloadJson));
    const checkpoint = msg.agentCheckpoint;
    if (!checkpoint || msg.kind !== pending.kind || msg.prompt !== prompt || msg.messageId !== requestMessageId ||
        msg.taskId !== taskId || msg.attemptId !== attemptId || msg.requestId !== requestId ||
        waitId(workerId, packet, prompt, checkpoint) !== requestId) return;

    const original = packet.context.agent as Record<string, unknown>;
    const { agent: live, subscriptionEvents = [] } = JSON.parse(task.contextJson);
    const route = original.route as { ownership?: string; execution?: string };
    if (checkpoint.suspended && (route.ownership !== "router" || !route.execution || !suspendedId(requestId) ||
        store.returns?.inbox?.scans?.get(attemptId)?.markerId)) return;
    if (original.memory) {
      const history = (packet.context.subscriptionEvents ?? []) as AgentOriginal[];
      const expected = answer ? appendRecent(history, { kind: answer.agentQuestionCorrection ? "correction" : "answer", inputVersion: version + 1,
        input: answer.content }, live.memory.maxBytes) : history;
      if (!isDeepStrictEqual(expected, subscriptionEvents) || !completeOriginals(store, task) ||
          ((original.planVersion || original.repair) && checkpoint.plan?.inputVersion !== (original.planVersion ?? 1))) return;
    } else if (original.planVersion || original.repair) {
      // A restored plan and its earlier amendments must still describe this
      // exact assignment. Only the correlated answer may extend its history.
      if (checkpoint.plan?.inputVersion !== (original.planVersion ?? 1) ||
          !Array.isArray(subscriptionEvents) || subscriptionEvents.length !== task.inputVersion - 1 ||
          !isDeepStrictEqual(subscriptionEvents.slice(0, version - 1), packet.context.subscriptionEvents ?? []) ||
          (answer && subscriptionEvents.at(-1)?.summary !== answer.content)) return;
    }
    if (answer) {
      if ((task.status !== "RUNNING" && !(checkpoint.suspended && task.status === "NEEDS_RECONCILE")) ||
          task.pendingInputRequestJson || task.inputVersion !== version + 1 ||
          !answer.substantive || answer.inReplyToRequestId !== requestId || answer.inputVersion !== task.inputVersion ||
          !isDeepStrictEqual(live, { ...original, version: version + 1, input: answer.content,
            ...(answer.agentQuestionCorrection && original.planVersion !== undefined && { planVersion: version + 1 }) })) return;
    } else if (!["NEEDS_RECONCILE", "WAITING_INPUT"].includes(task.status) || task.inputVersion !== version ||
        task.pendingInputRequestJson !== sent.question || !isDeepStrictEqual(live, original)) return;

    const origin = store.returns?.origin(sent.eventId);
    const event = store.getEventById(sent.eventId);
    if (!origin?.agentPlugin || origin.rootTaskId !== taskId || origin.agentPlugin !== task.pluginName ||
        !event || event.taskId !== taskId || event.routingStatus !== "ROUTED" || event.kind !== "super_agent.request") return;
    // Revocation does not bring a settled callback back to life. This
    // historical fact can only free capacity, never release an answer.
    if (capacityOnly) return { packet, requestId, prompt, checkpoint };
    const agent = host?.agent(origin);
    const root = storedReturnEvent(event);
    if (!agent || !host?.permitsAgent(taskId) || root.source !== origin.source || root.rawText !== original.request ||
        !isDeepStrictEqual(root.payload.route, original.route) || root.subscriptionKey !== scopedKey(origin, agent.relation(root)) ||
        store.findActiveTaskIdBySubscription("event_key", root.subscriptionKey) !== taskId ||
        !agent.permitsResume(packet, checkpoint.revision, origin.conversationRef)) return;
    return { packet, requestId, prompt, checkpoint };
  } catch { return; }
}

// An answer to a voluntarily quiescent job is already admitted and versioned.
// Keep the exact append in the outbox until a slot is durably reserved. An
// exposed (possibly executed) append is never eligible for this path.
export const suspendedId = (id?: string) => id?.startsWith("agent-wait:suspended:") === true;
export const queuedAnswer = "waiting_for_agent_capacity";
export const reservedAnswer = "reserved_agent_capacity";

export function pendingAnswer(store: Store, att: AttemptRecord) {
  if (!privateTask(att.taskId) || att.dispatchedInputVersion !== att.acceptedInputVersion + 1) return;
  const rows = store.listPendingOutboundMessages(att.workerId).filter(m => m.attemptId === att.attemptId &&
    m.taskId === att.taskId && m.msgType === "attempt.append_input");
  const [row] = rows;
  if (rows.length !== 1 || row.deliveryState !== "pending" || row.detail !== queuedAnswer) return;
  try {
    const msg: AttemptAppendInputMessage = JSON.parse(row.payloadJson);
    if (msg.messageId === row.messageId && msg.type === row.msgType && msg.taskId === att.taskId &&
        msg.attemptId === att.attemptId && msg.inputVersion === att.dispatchedInputVersion &&
        suspendedId(msg.inReplyToRequestId)) return msg;
  } catch { return; }
}

// Capacity is separate from the full reconciliation inventory. In particular,
// a live ask(), a bare WAITING_INPUT or an unconfirmed question consumes a slot.
export function occupiesSlot(store: Store, att: AttemptRecord) {
  if (!privateTask(att.taskId)) return true;
  const task = store.getTask(att.taskId);
  if (!task) return true;
  const wait = parked(store, att);
  if (wait && ((att.lastCheckpointId === wait.checkpointId && att.acceptedInputVersion === wait.version) ||
      (att.status === "DISPATCHING" && observationReceipt(store, task, att, wait)?.transfer))) {
    // Only a live preparation holds capacity. A rejected offer stays fenced
    // until the input changes or a replacement reconnects.
    return !!wait.offer && store.getMessage(wait.offer)?.deliveryState !== "rejected";
  }
  const answer = pendingAnswer(store, att);
  if (!answer && !task.pendingInputRequestJson?.includes("agent-wait:suspended:")) return true;
  return !readWait(store, undefined, task, att, answer, true)?.checkpoint.suspended;
}
