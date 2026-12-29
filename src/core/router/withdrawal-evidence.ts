import { observationReceipt, parked, recordedWait, transferAck } from "./agent-observation-wait.js";
import { isDeepStrictEqual } from "node:util";
import { AttemptCancelAckMessageSchema, AttemptCancelMessageSchema, AttemptQueryMessageSchema,
  AttemptQueryResponseMessageSchema, AttemptResultPayloadSchema } from "../../protocol/index.js";
import { textArtifact } from "../../sdk/super-agent-worker.js";
import { probeDue } from "../store/agent-digests.js";
import type { WithdrawalProof } from "../store/agent-controls.js";
import type { AttemptRecord, MessageRecord, Store } from "../store/types.js";

type Evidence = "pending" | "stopped" | "unknown";

// Withdrawing an undelivered report does not cancel its already finished
// execution. Keep the proof independent of the mutable delivery disposition.
function finished(store: Store, attempt: AttemptRecord, version: number): boolean {
  if (attempt.status !== "COMPLETED" || attempt.acceptedInputVersion !== version ||
      attempt.executionHandle !== attempt.attemptId || !attempt.resultJson || !attempt.verificationJson ||
      JSON.parse(attempt.verificationJson).status !== "verified") return false;
  const result = AttemptResultPayloadSchema.parse(JSON.parse(attempt.resultJson));
  const expected = textArtifact(attempt.taskId, version, result.conclusion);
  const artifact = store.listArtifactsByTask(attempt.taskId).find(a => a.artifactId === expected.id);
  return result.inputVersion === version && !result.evidence.length && !result.unresolved.length &&
    !result.capabilityGrantUses && isDeepStrictEqual(result.artifacts, [expected]) &&
    artifact?.taskId === attempt.taskId && artifact.attemptId === attempt.attemptId &&
    artifact.kind === expected.kind && artifact.uri === expected.uri && artifact.sha256 === expected.sha256;
}

// Router timestamps and insertion order establish causality. Worker-supplied
// timestamps and arbitrary delivery details are never proof of cancellation.
function cancellation(rows: MessageRecord[], attempt: AttemptRecord, cancelId: string): Evidence {
  const { taskId, attemptId, workerId, dispatchedInputVersion } = attempt;
  const matches = (row: MessageRecord) => row.taskId === taskId && row.attemptId === attemptId && row.workerId === workerId;
  const index = rows.findIndex(row => row.messageId === cancelId);
  const row = rows[index];
  if (!row || !matches(row) || row.direction !== "outbound" || row.msgType !== "attempt.cancel") return "unknown";
  const cancel = AttemptCancelMessageSchema.strict().parse(JSON.parse(row.payloadJson));
  if (cancel.messageId !== cancelId || cancel.taskId !== taskId || cancel.attemptId !== attemptId ||
      cancel.reason !== "private withdrawal" || cancel.timestamp !== row.createdAt) return "unknown";

  let pending = row.deliveryState === "pending" || row.deliveryState === "sent";
  let confirmed = false;
  const queryIndex = rows.findLastIndex(m => m.direction === "outbound" && m.msgType === "attempt.query" && matches(m));
  for (let i = index + 1; i < rows.length; i++) {
    const inbound = rows[i];
    if (inbound.direction !== "inbound" || inbound.deliveryState !== "processed" || !matches(inbound)) continue;
    if (inbound.msgType === "attempt.cancel_ack") {
      const ack = AttemptCancelAckMessageSchema.strict().parse(JSON.parse(inbound.payloadJson));
      if (ack.inReplyTo !== cancelId || ack.taskId !== taskId || ack.attemptId !== attemptId ||
          ack.messageId !== inbound.messageId || row.deliveryState !== "processed") return "unknown";
      pending = ack.status === "cancel_requested";
      confirmed = ack.status === "cancel_confirmed";
    }
    if (inbound.msgType !== "attempt.query_response" || queryIndex <= index || queryIndex >= i) continue;
    const outbound = rows[queryIndex];
    const response = AttemptQueryResponseMessageSchema.strict().parse(JSON.parse(inbound.payloadJson));
    if (response.inReplyTo !== outbound.messageId) continue;
    const query = AttemptQueryMessageSchema.strict().parse(JSON.parse(outbound.payloadJson));
    if (outbound.deliveryState !== "processed" || query.messageId !== outbound.messageId || query.timestamp !== outbound.createdAt ||
        query.taskId !== taskId || query.attemptId !== attemptId || query.agentWait || query.agentProgress ||
        query.executionHandle !== attemptId || attempt.executionHandle !== attemptId ||
        response.messageId !== inbound.messageId || response.queryId !== query.queryId ||
        response.attemptId !== attemptId || !response.querySupported || !response.found ||
        response.executionHandle !== attemptId || response.inputVersion !== dispatchedInputVersion ||
        response.result || response.resultMessageId || response.decodeFailureReceipt) return "unknown";
    if (response.state === "cancelled") confirmed = true;
    else if (confirmed || (response.state !== "running" && response.state !== "waiting")) return "unknown";
  }
  return confirmed ? "stopped" : pending ? "pending" : "unknown";
}

export function withdrawalEvidence(store: Store, proof: WithdrawalProof): Evidence {
  try {
    return store.transaction((): Evidence => {
      const { taskId, inputVersion, attemptId, cancelId, workerId, held } = proof;
      const task = store.getTask(taskId);
      if (!task || task.taskId !== taskId || task.inputVersion !== inputVersion ||
          !Number.isSafeInteger(inputVersion) || inputVersion < 1) return "unknown";
      const attempts = store.listAttemptsByTask(taskId);
      const cancelled = task.status === "CANCELLED" && task.activeAttemptId === null;
      if (attemptId === undefined) return cancelled && !attempts.length && !held &&
        workerId === undefined && cancelId === undefined ? "stopped" : "unknown";
      if (attempts.length === 2) {
        const [old, next] = attempts;
        const wait = store.returns?.links?.transfers.wait(next.attemptId);
        if (!wait || next.attemptId !== attemptId || next.workerId !== workerId) return "unknown";
        const receipt = recordedWait(store, task, next, wait);
        if (receipt?.transfer?.anchor.attemptId !== old.attemptId) return "unknown";
        const rows = store.listMessagesByTask(taskId);
        if (!wait.released) {
          return cancelled && !cancelId && !held && wait.offer === null && next.status === "CANCELLED" &&
            next.executionHandle === null && next.acceptedInputVersion === 0 && !next.error &&
            !next.verificationJson && !next.resultJson && !rows.some(m => m.attemptId === attemptId) ? "stopped" : "unknown";
        }
        if (!transferAck(rows, taskId, wait, receipt.transfer.choice, inputVersion,
            receipt.current.observations ?? [])) return "unknown";
        attempts.shift();
      }
      const [attempt] = attempts;
      if (!attemptId || !workerId || attempts.length !== 1 || attempt.taskId !== taskId ||
          attempt.attemptId !== attemptId || attempt.workerId !== workerId || attempt.phase !== task.phase ||
          attempt.dispatchedInputVersion !== inputVersion || attempt.error) return "unknown";
      if (held) return cancelId === undefined && task.status === "COMPLETED" && task.activeAttemptId === null &&
        finished(store, attempt, inputVersion) ? "stopped" : "unknown";
      const wait = parked(store, attempt);
      if (!cancelId && wait && !wait.offer && cancelled && attempt.status === "CANCELLED" &&
          observationReceipt(store, task, attempt, wait)) return "stopped";
      if (!cancelId || attempt.resultJson || attempt.verificationJson) return "unknown";
      const evidence = cancellation(store.listMessagesByTask(taskId), attempt, cancelId);
      if (cancelled && attempt.status === "CANCELLED" && evidence === "stopped") return "stopped";
      if (task.activeAttemptId === attemptId && attempt.status === "CANCEL_REQUESTED" &&
          ["DISPATCHING", "RUNNING", "WAITING_INPUT", "NEEDS_RECONCILE"].includes(task.status) &&
          evidence === "pending") return "pending";
      return "unknown";
    });
  } catch { return "unknown"; }
}

// Only a checked, still pending ACK warrants a follow-up query. Never
// poll indefinitely or count a probe issued before the cancellation.
export function withdrawalProbeDue(store: Store, proof: WithdrawalProof, now: string) {
  const cancel = proof.cancelId && store.getMessage(proof.cancelId);
  if (!cancel || cancel.deliveryState !== "processed") return false;
  const rows = store.listMessagesByTask(proof.taskId);
  const offset = rows.findIndex(row => row.messageId === proof.cancelId);
  if (offset < 0) return false;
  const queries = rows.slice(offset + 1).filter(row => row.msgType === "attempt.query" && row.direction === "outbound");
  const last = queries.at(-1) ?? cancel;
  return last.deliveryState === "processed" && probeDue(queries.length, last.updatedAt, now) &&
    withdrawalEvidence(store, proof) === "pending";
}
