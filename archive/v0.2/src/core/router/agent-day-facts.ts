import { isDeepStrictEqual } from "node:util";
import { AttemptResultPayloadSchema } from "../../protocol/index.js";
import type { AgentOverviewItem, AgentWorkDetail, AgentWorkEvent } from "../../sdk/agent-day.js";
import type { AttemptRecord, Store, TaskRecord } from "../store/types.js";
import { parked, waitingFor } from "./agent-observation-wait.js";
import { pendingAnswer } from "./agent-wait.js";
import { withdrawalEvidence } from "./withdrawal-evidence.js";

interface Evidence {
  question?: { prompt: string; sentAt?: string };
  report?: { delivery: NonNullable<AgentOverviewItem["delivery"]>; conclusion: string; updatedAt: string };
  link?: "active" | "inactive";
  noWorker?: boolean;
  progress?: "unchanged" | "stalled" | "advancing" | "disconnected";
  units?: number;
}

// A failed assignment is evidence about one attempt. Only the task can
// establish whether that attempt is still the terminal outcome.
function failedAttempt(task: TaskRecord, attempt: AttemptRecord) {
  return attempt.status === "FAILED" && attempt.taskId === task.taskId && attempt.phase === task.phase &&
    attempt.executionHandle === attempt.attemptId && attempt.dispatchedInputVersion === task.inputVersion &&
    attempt.acceptedInputVersion === task.inputVersion && attempt.resultJson === null && attempt.verificationJson === null;
}

export function failed(task: TaskRecord, attempt: AttemptRecord) {
  return task.status === "FAILED" && task.activeAttemptId === null && task.pendingInputRequestJson === null &&
    failedAttempt(task, attempt);
}

// A rejected result leaves the task in VERIFYING with no active execution.
// Its report and the verifier's reasons are never reader-facing evidence.
export function rejectedAttempt(task: TaskRecord, attempt: AttemptRecord): boolean {
  try {
    return attempt.taskId === task.taskId && attempt.phase === task.phase && attempt.status === "COMPLETED" &&
      attempt.executionHandle === attempt.attemptId && attempt.dispatchedInputVersion === task.inputVersion &&
      attempt.acceptedInputVersion === task.inputVersion && !!attempt.resultJson && !!attempt.verificationJson &&
      JSON.parse(attempt.verificationJson).status === "rejected" &&
      AttemptResultPayloadSchema.parse(JSON.parse(attempt.resultJson)).inputVersion === task.inputVersion;
  } catch { return false; }
}

export function rejected(task: TaskRecord, attempt: AttemptRecord) {
  return task.status === "VERIFYING" && task.activeAttemptId === null && !task.pendingInputRequestJson &&
    rejectedAttempt(task, attempt);
}

// retryTask records this generation before scheduling. It proves only a
// request for another execution, even when a compatible Worker is online.
export function retryPending(task: TaskRecord, attempt: AttemptRecord) {
  if (task.status !== "OPEN" || task.activeAttemptId !== null || task.pendingInputRequestJson !== null ||
      !(failedAttempt(task, attempt) || rejectedAttempt(task, attempt))) return false;
  const { dispatchGeneration, retriedAt, dispatchBlocked } = JSON.parse(task.contextJson);
  return Number.isSafeInteger(dispatchGeneration) && dispatchGeneration > 0 && dispatchBlocked === false &&
    typeof retriedAt === "string" && Date.parse(retriedAt) >= Date.parse(attempt.updatedAt);
}

type Add = (kind: AgentWorkEvent["kind"], at?: string, version?: number) => void;

// The accepted version counter can jump over an in-flight append, including
// during assignment. Only count the corresponding processed wire exchange.
function receipts(store: Store, task: TaskRecord, attempt: AttemptRecord, add: Add) {
  const { taskId, inputVersion } = task;
  const { workerId, attemptId } = attempt;
  const packet = JSON.parse(attempt.packetJson);
  if (packet.taskId !== taskId || packet.attemptId !== attemptId || packet.phase !== task.phase ||
      !Number.isSafeInteger(packet.inputVersion) || packet.inputVersion < 1 || packet.inputVersion > inputVersion) return;
  add("attempt", attempt.createdAt, packet.inputVersion);
  if (attempt.executionHandle !== attemptId) return;
  let assignment, append, accepted = false, processed = false, waiting = false;
  let failedAt: string | undefined;
  let plannerUnconfirmed = false;
  for (const row of store.listMessagesByTask(taskId)) {
    if (row.taskId !== taskId || row.attemptId !== attemptId || row.workerId !== workerId ||
        row.deliveryState !== "processed" || !["attempt.assign", "attempt.accept", "attempt.append_input",
          "message.ack", "attempt.status"].includes(row.msgType)) continue;
    const m = JSON.parse(row.payloadJson);
    if (m.type !== row.msgType || m.messageId !== row.messageId) continue;
    if (row.direction === "outbound" && m.type === "attempt.assign" && isDeepStrictEqual(m.packet, packet)) {
      assignment = row.messageId;
    }
    if (!assignment || m.attemptId !== attemptId || (m.type !== "message.ack" && m.taskId !== taskId)) continue;
    if (row.direction === "outbound") {
      if (m.type === "attempt.append_input" && m.substantive === true &&
          m.inputVersion === inputVersion && inputVersion > packet.inputVersion) append = row.messageId;
      continue;
    }
    if (!accepted && m.type === "attempt.accept" && m.accepted === true && m.inReplyTo === assignment &&
        m.executionHandle === attemptId && attempt.acceptedInputVersion >= packet.inputVersion) {
      add("accepted", row.createdAt, packet.inputVersion);
      accepted = true;
    }
    if (accepted && append && !processed && m.type === "message.ack" && m.targetMessageId === append &&
        m.stage === "processed" && m.inputVersion === inputVersion && attempt.acceptedInputVersion === inputVersion) {
      add("accepted", row.createdAt, inputVersion);
      processed = true;
    }
    if (m.type === "attempt.status" && m.kind === "progress") {
      waiting = m.checkpointId === attempt.lastCheckpointId && m.checkpointId === "agent:input-unavailable:v" + inputVersion;
      plannerUnconfirmed = accepted && (packet.inputVersion === inputVersion || processed) &&
        m.checkpointId === attempt.lastCheckpointId && m.checkpointId === "agent:planner-unconfirmed:v" + inputVersion;
    }
    // Never parse a reason from error, summary or notification text. An
    // earlier version's failure cannot establish the fate of a later input.
    if (accepted && (packet.inputVersion === inputVersion || processed) && row.direction === "inbound" &&
        m.type === "attempt.status" && (m.kind === "failed" || m.kind === "aborted") &&
        (m.inputVersion === undefined || m.inputVersion === inputVersion) &&
        (m.executionHandle === undefined || m.executionHandle === attemptId) && !m.decodeFailureReceipt) {
      failedAt ??= row.createdAt;
    }
  }
  return { waiting, failedAt, plannerUnconfirmed };
}

/** Only for a freshly authorized owner. Question and report require their own live proofs. */
export function dayFacts(store: Store, task: TaskRecord, evidence: Evidence,
    check?: Parameters<typeof waitingFor>[3]): Omit<AgentWorkDetail, "ref" | "title"> | undefined {
  const { taskId, inputVersion, status, activeAttemptId } = task;
  const { question, report, link, progress, units } = evidence;
  const attempt = store.listAttemptsByTask(taskId).at(-1);
  if ((attempt && (attempt.taskId !== taskId || attempt.phase !== task.phase)) ||
      (activeAttemptId && activeAttemptId !== attempt?.attemptId)) return;
  const stop = store.returns?.inbox?.controls?.withdrawn(taskId);
  if (stop ? withdrawalEvidence(store, stop) === "stopped" : status === "CANCELLED") return;

  const timeline: AgentWorkEvent[] = [];
  const add: Add = (kind, at, version = inputVersion) => {
    const dated = at && Number.isFinite(Date.parse(at)) && new Date(at).toISOString() === at;
    timeline.push({ kind, version, ...(dated && { at }) });
  };
  const eventTime = (id?: string) => {
    const row = id && store.getEventById(id);
    if (row && row.taskId === taskId && row.routingStatus === "ROUTED") return row.createdAt;
  };
  add("requested", eventTime(store.returns?.rootEventId(taskId)), 1);
  add("admitted", task.createdAt, 1);
  if (inputVersion > 1) add("input", eventTime(store.returns?.inputAt?.(taskId, inputVersion)?.eventId));
  const history = attempt && receipts(store, task, attempt, add);
  const facts = (reason: AgentOverviewItem["reason"], group: AgentOverviewItem["group"] = "blocked") => {
    if (timeline.every(event => event.at)) timeline.sort((a, b) => a.at!.localeCompare(b.at!));
    return { group, reason, timeline };
  };

  if (stop || attempt?.status === "CANCEL_REQUESTED") return facts("stop_pending");
  if (attempt && retryPending(task, attempt)) return facts("retry_pending");
  if (status === "FAILED") {
    if (!attempt || !failed(task, attempt) || !history?.failedAt || report) return facts("unknown");
    add("failed", history.failedAt);
    return facts("execution_failed");
  }
  if (attempt && (rejected(task, attempt) || (status === "COMPLETED" && report))) {
    const kind = status === "COMPLETED" ? "verified" : "rejected";
    const notice = store.getNotificationByIdempotencyKey(`result:${attempt.attemptId}:${kind}:v${inputVersion}`);
    add(kind, notice?.taskId === taskId && notice.attemptId === attempt.attemptId ? notice.createdAt : undefined);
    if (kind === "rejected" || !report) return facts("verification_failed");
    if (report.delivery === "sent") add("delivered", report.updatedAt);
    return { ...facts("verified", "results"), delivery: report.delivery, conclusion: report.conclusion };
  }
  if (status === "COMPLETED") return;
  if (status === "UNKNOWN" || status === "NEEDS_RECONCILE" || attempt?.status === "UNKNOWN" ||
      attempt?.status === "NEEDS_RECONCILE") return facts("reconciling");
  if (!activeAttemptId && status === "OPEN") return facts(evidence.noWorker ? "no_worker" : "idle");
  if (!attempt || !activeAttemptId) return facts("unknown");
  if (status === "RUNNING" && parked(store, attempt)) {
    const dependency = waitingFor(store, task, attempt, check);
    if (!dependency || !link) return facts("unknown");
    if (link === "inactive") return facts("unlinked");
    return facts(dependency, dependency === "reconfirmation" ? "you" : "blocked");
  }
  if (attempt.status !== status) return facts("unknown");
  if (task.pendingInputRequestJson || status === "WAITING_INPUT") {
    if (store.returns?.inbox?.answer?.(activeAttemptId, inputVersion)?.state === "received") return facts("input_queued");
    if (!question) return facts("waiting");
    add("question", question.sentAt);
    return { ...facts("answer", "you"), question: question.prompt };
  }
  if (status !== "RUNNING") return facts("unknown");
  if (pendingAnswer(store, attempt)) return facts("input_queued");
  if (history?.plannerUnconfirmed) return facts("planner_unconfirmed");
  if (history?.waiting) return facts("waiting");
  const group = progress === "advancing" || progress === "unchanged" ? "work" : "blocked";
  return { ...facts(progress ?? "unknown", group), ...(units !== undefined && { units }) };
}
