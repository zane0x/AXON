import { createHash } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import { AttemptRequestInputMessageSchema, AttemptResultPayloadSchema } from "../../protocol/index.js";
import type { NotificationPayload, ReturnReply, ReturnTarget } from "../../sdk/index.js";
import type { PendingReturn } from "../store/return-channels.js";
import type { NotificationStatus, PendingInputRequest, Store } from "../store/types.js";
import { suspendedId } from "./agent-wait.js";
import { sameOrigin } from "./return-intake.js";
import type { VerificationFollowUps } from "./verification-follow-up.js";

// Only ordinary root questions, verified outcomes and explicit reviews are eligible.
// No routing metadata, raw work context or arbitrary notification details are
// copied into the delivery body. Recompute after any asynchronous policy call.
export function currentReply(store: Store, row: Omit<PendingReturn, "state" | "generation">, target: ReturnTarget,
    followUps: VerificationFollowUps | undefined, status: NotificationStatus = "pending",
    allowSuspendedReceipt = false): ReturnReply | "expired" | "hold" {
  const { taskId, attemptId, inputVersion, kind } = target;
  const expected = kind === "result_ready" || (kind === "needs_input" && status === "sent") ? status : "pending";
  const notice = store.getNotificationByIdempotencyKey(row.key);
  const task = store.getTask(taskId);
  const attempt = store.getAttempt(attemptId);
  if (!task || !attempt || attempt.taskId !== taskId || task.inputVersion !== inputVersion ||
      task.phase !== row.phase || attempt.phase !== row.phase || store.getChildSlot(taskId) ||
      store.goalOwners?.getBinding(taskId) || !sameOrigin(row, store.returns!.destination(taskId)) ||
      !notice || notice.notificationId !== row.deliveryId || notice.status !== expected ||
      notice.taskId !== taskId || notice.attemptId !== attemptId || notice.kind !== kind) return "expired";

  const payload: NotificationPayload = JSON.parse(notice.payloadJson);
  const { summary } = notice;
  if (payload.taskId !== taskId || payload.attemptId !== attemptId || payload.kind !== kind ||
      payload.idempotencyKey !== row.key || payload.summary !== summary || payload.attention) return "expired";
  if (kind === "review_required") {
    const review = followUps?.current(notice)?.payload.review;
    return review && review.inputVersion === inputVersion ? { ...target, kind, summary, review } : "expired";
  }
  if (kind === "result_ready") {
    if (task.status !== "COMPLETED" || task.activeAttemptId || attempt.status !== "COMPLETED" ||
        store.listAttemptsByTask(taskId).at(-1)?.attemptId !== attemptId ||
        row.key !== `result:${attemptId}:verified:v${inputVersion}` ||
        payload.details?.verificationStatus !== "verified" || payload.details.inputVersion !== inputVersion ||
        !attempt.resultJson || !attempt.verificationJson) return "expired";
    const result = AttemptResultPayloadSchema.parse(JSON.parse(attempt.resultJson));
    const decision = JSON.parse(attempt.verificationJson);
    if (result.inputVersion !== inputVersion || decision.status !== "verified" ||
        decision.summary !== summary) return "expired";
    return { ...target, kind, summary, conclusion: result.conclusion };
  }

  if (kind !== "needs_input" || task.activeAttemptId !== attemptId ||
      ["COMPLETED", "FAILED", "CANCELLED"].includes(task.status) ||
      ["COMPLETED", "FAILED", "CANCELLED"].includes(attempt.status) ||
      !row.question || task.pendingInputRequestJson !== row.question) return "expired";
  const pending: PendingInputRequest = JSON.parse(row.question);
  const { requestId, requestMessageId, prompt, options, kind: questionKind } = pending;
  const key = createHash("sha256").update(JSON.stringify([taskId, attemptId, requestId])).digest("hex");
  const message = requestMessageId && store.getMessage(requestMessageId);
  if (!message || message.direction !== "inbound" || message.deliveryState !== "processed" ||
      message.workerId !== attempt.workerId || message.attemptId !== attemptId ||
      pending.attemptId !== attemptId || row.key !== "needs_input_v2:" + key ||
      payload.details?.requestId !== requestId || !isDeepStrictEqual(payload.details?.options, options) ||
      summary !== `Worker requested ${questionKind}: ${prompt}`) return "expired";
  const original = AttemptRequestInputMessageSchema.parse(JSON.parse(message.payloadJson));
  if (original.taskId !== taskId || original.attemptId !== attemptId || original.messageId !== requestMessageId ||
      original.requestId !== requestId || original.kind !== questionKind ||
      original.prompt !== prompt || !isDeepStrictEqual(original.options, options)) return "expired";
  const recovering = allowSuspendedReceipt && (status === "sent" ||
    (status === "pending" && "state" in row && (row.state === "unknown" ||
      (row.state === "ready" && suspendedId(requestId) && original.agentCheckpoint?.suspended === true)))) &&
    task.status === "NEEDS_RECONCILE" && attempt.status === "NEEDS_RECONCILE";
  if ((!recovering && (!["RUNNING", "WAITING_INPUT"].includes(task.status) || !["RUNNING", "WAITING_INPUT"].includes(attempt.status))) ||
      attempt.acceptedInputVersion !== inputVersion || store.listMessagesByTask(taskId).some(m =>
        m.attemptId === attemptId && m.direction === "outbound" && m.msgType === "attempt.cancel")) return "hold";
  return { ...target, kind, summary, requestId, prompt, questionKind, ...(options && { options }) };
}
