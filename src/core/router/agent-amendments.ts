import { isDeepStrictEqual } from "node:util";
import { z } from "zod";
import { AttemptAcceptMessageSchema, AttemptAppendInputMessageSchema, AttemptAssignMessageSchema,
  WorkerMessageAckSchema } from "../../protocol/index.js";
import { PrincipalSchema } from "../../sdk/super-agent-intake.js";
import { token } from "../../sdk/return-keys.js";
import type { InboundEvent } from "../../sdk/types.js";
import type { Store, TaskRecord } from "../store/types.js";
import { completeOriginals, original } from "./agent-originals.js";

export const correctionRequest = z.object({
  id: token, kind: z.literal("correction"), replyTo: token, principal: PrincipalSchema,
  conversationRef: token, occurredAt: z.string().datetime({ offset: true }),
  text: z.string().min(1).max(4000).refine(s => !!s.trim() && !s.includes("\0")),
}).strict();

// The event ID locates the revision. Equal text on another input proves nothing.
// An explicit correction answering a pending question is indexed as an answer.
export function correctionVersion(store: Store, task: TaskRecord, event: InboundEvent, memory: boolean) {
  const context = JSON.parse(task.contextJson);
  const rows = context.subscriptionEvents;
  if (memory ? !completeOriginals(store, task) :
      !Array.isArray(rows) || rows.length !== task.inputVersion - 1) return;
  let found: number | undefined;
  for (let v = 2; v <= task.inputVersion; v++) {
    const item = memory ? store.returns?.inputAt?.(task.taskId, v) : rows[v - 2];
    if (item?.eventId !== event.eventId) continue;
    if (found || (memory ? !["answer", "correction"].includes(item.kind) ||
        original(store, task, v).input !== event.rawText :
        !isDeepStrictEqual(item, { eventId: event.eventId, kind: event.kind, source: event.source,
          occurredAt: event.occurredAt, summary: event.rawText }))) return;
    if (v === task.inputVersion && context.agent.input !== event.rawText) return;
    found = v;
  }
  return found;
}

// A counter can skip an append. Require the processed exchange for exactly
// this version on the same assignment, including its original acceptance.
export function correctionAccepted(store: Store, task: TaskRecord, version: number, text: string) {
  const { taskId } = task;
  const att = store.listAttemptsByTask(taskId).at(-1);
  if (!att || att.taskId !== taskId || att.executionHandle !== att.attemptId ||
      (task.activeAttemptId && task.activeAttemptId !== att.attemptId) ||
      att.acceptedInputVersion < version || att.dispatchedInputVersion < version) return false;
  const { attemptId, workerId } = att;
  const packet = JSON.parse(att.packetJson);
  if (packet.inputVersion > version || packet.attemptId !== attemptId || packet.taskId !== taskId) return false;
  let assign: string | undefined, append: string | undefined, accepted = false;
  for (const row of store.listMessagesByTask(taskId)) {
    if (row.workerId !== workerId || row.attemptId !== attemptId || row.taskId !== taskId ||
        row.deliveryState !== "processed" || !["attempt.assign", "attempt.accept",
          "attempt.append_input", "message.ack"].includes(row.msgType)) continue;
    const body = JSON.parse(row.payloadJson);
    if (body.type !== row.msgType || body.messageId !== row.messageId) continue;
    if (row.direction === "outbound") {
      if (row.msgType === "attempt.assign" &&
          isDeepStrictEqual(AttemptAssignMessageSchema.strict().parse(body).packet, packet)) assign = row.messageId;
      if (assign && row.msgType === "attempt.append_input" && version > packet.inputVersion) {
        const m = AttemptAppendInputMessageSchema.strict().parse(body);
        if (m.taskId === taskId && m.attemptId === attemptId && m.inputVersion === version &&
            m.substantive && m.content === text && m.observationRevision === undefined) append = row.messageId;
      }
    } else if (row.direction === "inbound" && assign) {
      if (row.msgType === "attempt.accept") {
        const m = AttemptAcceptMessageSchema.strict().parse(body);
        if (m.taskId !== taskId || m.attemptId !== attemptId || m.inReplyTo !== assign ||
            !m.accepted || m.executionHandle !== attemptId || m.preExecutionRejected || m.rejectionCode) continue;
        if (packet.inputVersion === version) return packet.context.agent.input === text;
        accepted = true;
      }
      if (accepted && append && row.msgType === "message.ack") {
        const m = WorkerMessageAckSchema.strict().parse(body);
        if (m.targetMessageId === append && m.attemptId === attemptId &&
            m.stage === "processed" && m.inputVersion === version) return true;
      }
    }
  }
  return false;
}
