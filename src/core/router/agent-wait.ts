import { appendRecent } from "../../sdk/agent-history.js";
import type { AgentOriginal } from "../../sdk/agent-memory.js";
import { completeOriginals } from "./agent-originals.js";
import { createHash } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import { AttemptRequestInputMessageSchema, TaskPacketSchema,
  type AttemptAppendInputMessage, type AttemptQueryMessage } from "../../protocol/index.js";
import { waitId } from "../../sdk/super-agent-worker.js";
import type { AttemptRecord, PendingInputRequest, Store, TaskRecord } from "../store/types.js";
import type { ReturnHost } from "./return-channels.js";
import { privateTask, scopedKey, storedReturnEvent } from "./return-intake.js";

export function durableAgent(store: Store, task: TaskRecord, attempt: AttemptRecord): boolean {
  if (!privateTask(task.taskId)) return false;
  const origin = store.returns?.destination(task.taskId);
  if (origin && !origin.agentPlugin) return false;
  try {
    return !!(JSON.parse(task.contextJson).agent?.continuationRevision ||
      JSON.parse(attempt.packetJson).context.agent?.continuationRevision ||
      JSON.parse(task.pendingInputRequestJson ?? "null")?.requestId?.startsWith("agent-wait:"));
  } catch { return true; }
}

// Reconstruct only the original suspended assignment. Neither a worker inventory
// nor an old query envelope is proof of a current, confirmed waiting point.
export function confirmedWait(store: Store, host: ReturnHost | undefined, task: TaskRecord, att: AttemptRecord,
    answer?: AttemptAppendInputMessage): AttemptQueryMessage["agentWait"] {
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
    const sent = store.returns?.sentQuestion?.(taskId, attemptId, version, task.phase);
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
    if (original.memory) {
      const history = (packet.context.subscriptionEvents ?? []) as AgentOriginal[];
      const expected = answer ? appendRecent(history, { kind: "answer", inputVersion: version + 1,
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
      if (task.status !== "RUNNING" || task.pendingInputRequestJson || task.inputVersion !== version + 1 ||
          !answer.substantive || answer.inReplyToRequestId !== requestId || answer.inputVersion !== task.inputVersion ||
          !isDeepStrictEqual(live, { ...original, version: version + 1, input: answer.content })) return;
    } else if (!["NEEDS_RECONCILE", "WAITING_INPUT"].includes(task.status) || task.inputVersion !== version ||
        task.pendingInputRequestJson !== sent.question || !isDeepStrictEqual(live, original)) return;

    const origin = store.returns?.origin(sent.eventId);
    const event = store.getEventById(sent.eventId);
    if (!origin?.agentPlugin || origin.rootTaskId !== taskId || origin.agentPlugin !== task.pluginName ||
        !event || event.taskId !== taskId || event.routingStatus !== "ROUTED" || event.kind !== "super_agent.request") return;
    const agent = host?.agent(origin);
    const root = storedReturnEvent(event);
    if (!agent || !host?.permitsAgent(taskId) || root.source !== origin.source || root.rawText !== original.request ||
        !isDeepStrictEqual(root.payload.route, original.route) || root.subscriptionKey !== scopedKey(origin, agent.relation(root)) ||
        store.findActiveTaskIdBySubscription("event_key", root.subscriptionKey) !== taskId ||
        !agent.permitsResume(packet, checkpoint.revision, origin.conversationRef)) return;
    return { packet, requestId, prompt, checkpoint };
  } catch { return; }
}
