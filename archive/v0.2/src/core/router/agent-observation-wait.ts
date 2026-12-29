import { isDeepStrictEqual } from "node:util";
import { AttemptStatusMessageSchema, TaskPacketSchema, type AttemptAppendInputMessage,
  type AttemptStatusMessage, type TaskPacket } from "../../protocol/index.js";
import { appendRecent } from "../../sdk/agent-history.js";
import type { AgentOriginal } from "../../sdk/agent-memory.js";
import { stateSchema, type AgentState } from "../../sdk/agent-planning.js";
import { plain } from "../../sdk/return-keys.js";
import { observationWaitId } from "../../sdk/super-agent-worker.js";
import { subsequentFacts, type AgentObservationWait } from "../../sdk/agent-observation-snapshot.js";
import { transferAnchor, transferHash, transferMaterial, type TransferAnchor, type TransferSelection } from "../store/agent-transfers.js";
import type { ObservationWait } from "../store/agent-observations.js";
import type { AttemptRecord, MessageRecord, Store, TaskRecord } from "../store/types.js";
import { completeOriginals, original, runningAssignment } from "./agent-originals.js";
import type { ReturnHost } from "./return-channels.js";
import { privateTask } from "./return-intake.js";

export const observationOffer = (id: string) => id.startsWith("observation_resume_");
const superseded = "Observation offer superseded";

export function parked(store: Store, att: AttemptRecord) {
  if (!privateTask(att.taskId)) return;
  const links = store.returns?.links;
  const wait = links?.wait(att.attemptId) ?? links?.transfers.wait(att.attemptId);
  if (wait?.released === 0) return wait;
}

// Rebuild the Worker view at the checkpoint and at release from the same
// immutable assignment and admitted originals. Only a subsequent correction
// invalidates a parked plan. Never restore an answer or infer a new mandate.
function packets(store: Store, task: TaskRecord, att: AttemptRecord, version: number,
    historyOfChoices: readonly TransferSelection[] = []) {
  const base = TaskPacketSchema.strict().parse(JSON.parse(att.packetJson));
  const context = JSON.parse(task.contextJson);
  const current = stateSchema.parse(context.agent);
  let agent = stateSchema.parse(base.context.agent);
  const memory = agent.memory;
  if (!agent.route.surface || !agent.continuationRevision || !memory || base.inputVersion > version ||
      base.inputVersion !== agent.version || version > task.inputVersion || task.inputVersion !== current.version ||
      base.taskId !== task.taskId || base.attemptId !== att.attemptId || base.authScope.mode !== "read_only" ||
      !isDeepStrictEqual(agent.route, current.route) || base.phase !== task.phase || base.goal !== task.goal ||
      (agent.planVersion && agent.planVersion !== base.inputVersion)) return;
  let history = (base.context.subscriptionEvents ?? []) as AgentOriginal[];
  const snapshot = (): TaskPacket => ({ ...base, inputVersion: agent.version, context: {
    ...base.context, agent, ...(history.length && { subscriptionEvents: history }),
  } });
  // Keep the initial assignment frozen. Capture only the explicitly selected
  // versions as we reconstruct the sequence of real inputs in admission order.
  const decisions: { choice: TransferSelection; packet: TaskPacket }[] = [];
  let lastCorrection = 0;
  const capture = () => {
    const choice = historyOfChoices[decisions.length];
    if (choice?.inputVersion !== agent.version) return;
    if (decisions.length && lastCorrection <= decisions[decisions.length - 1].choice.inputVersion) {
      throw Error("Confirmation without a human change");
    }
    const packet = snapshot();
    if (transferHash(JSON.stringify(packet)) !== choice.input) throw Error("Selected input changed");
    decisions.push({ choice, packet });
  };
  capture();
  let saved = version === base.inputVersion ? snapshot() : undefined;
  for (let i = base.inputVersion + 1; i <= task.inputVersion; i++) {
    const row = original(store, task, i);
    history = appendRecent(history, row, memory.maxBytes);
    const fact = current.observations?.find(f => f.inputVersion === i);
    if (fact ? row.kind !== "observation" : row.kind !== "correction") return;
    if (!fact) lastCorrection = i;
    agent = { ...agent, version: i,
      ...(fact ? { observations: [...(agent.observations ?? []), fact] } : { input: row.input }),
      ...(agent.planVersion && (!fact || i <= version) && { planVersion: i }) };
    if (i === version) saved = snapshot();
    capture();
  }
  if (saved && isDeepStrictEqual(current, agent) && isDeepStrictEqual(context.subscriptionEvents ?? [], history)) {
    if (decisions.length !== historyOfChoices.length) return;
    return { saved, packet: snapshot(), current, decisions, lastCorrection };
  }
}

function proof(store: Store, task: TaskRecord, att: AttemptRecord, msg: AttemptStatusMessage,
    history: readonly TransferSelection[] = []) {
  const point = msg.agentObservationWait;
  if (!point || msg.kind !== "progress" || !msg.checkpointId || msg.agentProgress || msg.evidence ||
      msg.error || msg.decodeFailureReceipt || msg.taskId !== task.taskId || msg.attemptId !== att.attemptId ||
      att.executionHandle !== att.attemptId || msg.executionHandle !== att.attemptId ||
      att.dispatchedInputVersion !== (history[0]?.inputVersion ?? task.inputVersion)) return;
  const pair = packets(store, task, att, point.inputVersion, history);
  if (!pair) return;
  const saved = pair.saved.context.agent as AgentState;
  const { checkpoint } = point;
  if (checkpoint.revision !== saved.continuationRevision || !checkpoint.suspended ||
      ((saved.planVersion || saved.repair) ? checkpoint.plan?.inputVersion !== (saved.planVersion ?? 1) : !!checkpoint.plan) ||
      Buffer.byteLength(checkpoint.json) > 8192 ||
      msg.checkpointId !== observationWaitId(att.workerId, pair.saved, checkpoint)) return;
  const raw = JSON.parse(checkpoint.json);
  plain(raw);
  if (JSON.stringify(raw) !== checkpoint.json) return;
  return { ...pair, checkpoint, checkpointId: msg.checkpointId };
}

function live(store: Store, host: ReturnHost, task: TaskRecord, att: AttemptRecord, packet: TaskPacket) {
  const state = packet.context.agent as AgentState;
  const { taskId } = task;
  const origin = store.returns?.destination(taskId);
  const link = store.returns?.links?.byTask(taskId);
  const dormant = att.status === "DISPATCHING" && att.acceptedInputVersion === 0 && !att.executionHandle &&
    !!store.returns?.links?.transfers.wait(att.attemptId);
  if (task.status !== "RUNNING" || (att.status !== "RUNNING" && !dormant) || task.pendingInputRequestJson ||
      task.activeAttemptId !== att.attemptId || !origin?.agentPlugin || !link || !host.permitsAgent(taskId) ||
      !state.continuationRevision || !host.agent(origin)?.permitsResume(packet, state.continuationRevision, origin.conversationRef) ||
      !host.observations.permits(origin, taskId, state, true)) return;
  return link.binding;
}

// Called on the registered socket, in the transaction recording the status.
export function parkObservation(store: Store, host: ReturnHost, task: TaskRecord, att: AttemptRecord,
    msg: AttemptStatusMessage) {
  const links = store.returns?.links;
  if (!links || links.wait(att.attemptId) || links.transfers.wait(att.attemptId) ||
      JSON.parse(task.contextJson).reworkPlan ||
      att.acceptedInputVersion !== msg.agentObservationWait?.inputVersion ||
      !runningAssignment(store, task, att.attemptId, task.inputVersion)) return false;
  const checked = proof(store, task, att, msg);
  const binding = checked && live(store, host, task, att, checked.packet);
  if (!checked || !binding) return false;
  const wait = { messageId: msg.messageId, binding, checkpointId: checked.checkpointId, version: task.inputVersion };
  links.park(att.attemptId, wait);
  const material = transferMaterial(store.getWorker(att.workerId)?.capabilitiesJson ?? "");
  const origin = store.returns?.destination(task.taskId);
  if (material && origin && host.agent(origin)?.transfers) links.transfers.stage(transferAnchor(att, wait, material));
  return true;
}

// A historical receipt can establish quiescence even after revocation.
// Continuing the work additionally requires the live checks below.
export function observationReceipt(store: Store, task: TaskRecord, att: AttemptRecord, wait: ObservationWait) {
  if (wait.released !== 0) return;
  const receipt = recordedWait(store, task, att, wait);
  if (!receipt) return;
  if (receipt.transfer) {
    if (task.status !== "RUNNING" || task.activeAttemptId !== att.attemptId || task.pendingInputRequestJson ||
        att.status !== "DISPATCHING" || att.executionHandle !== null || att.acceptedInputVersion !== 0 ||
        att.lastCheckpointId || att.lastHeartbeatAt || att.lastProgressAt || att.resultJson || att.verificationJson ||
        att.error) return;
  } else if (att.acceptedInputVersion !== wait.version || att.lastCheckpointId !== wait.checkpointId) return;
  return receipt;
}

// Only the processed offer can cover more than one version. Rebuild the
// original checkpoint, all admitted edits and the fact delivered with it.
// This is historical evidence only and cannot resume a second execution.
export function releasedObservation(store: Store, task: TaskRecord, att: AttemptRecord,
    update: AttemptAppendInputMessage, previous: number, retired: readonly MessageRecord[]) {
  const links = store.returns?.links, wait = links?.wait(att.attemptId);
  if (!links || wait?.released !== 1 || wait.offer !== update.messageId || wait.version !== previous ||
      update.inputVersion !== task.inputVersion || update.inputVersion !== att.acceptedInputVersion ||
      !update.substantive || update.inReplyToRequestId || update.agentObservationResume) return;
  const receipt = recordedWait(store, task, att, wait);
  const facts = receipt?.current.observations, fact = facts?.at(-1);
  if (!receipt?.current.repair || !facts || !fact || fact.inputVersion <= previous ||
      fact.revision !== update.observationRevision || fact.value !== update.content) return;
  // A superseded reservation conveyed no input. Only the final processed
  // release can cover it, on the same ordinary checkpoint and assignment.
  if (retired.length) {
    if (receipt.transfer || links.transfers.from(att.attemptId) || links.transfers.to(att.attemptId)) return;
    let version = previous;
    for (const row of retired) {
      const raw = JSON.parse(row.payloadJson);
      const { inputVersion } = raw;
      if (row.direction !== "outbound" || row.detail !== superseded ||
          !/^observation_resume_[0-9a-f]{16}$/.test(row.messageId) || row.messageId === wait.offer ||
          !Number.isSafeInteger(inputVersion) || inputVersion <= previous || inputVersion < version ||
          inputVersion >= update.inputVersion || store.scopedInputs?.byOutbound(row.messageId)) return;
      const prior = facts.findLast(item => item.inputVersion <= inputVersion);
      if (!prior || prior.inputVersion <= previous || !isDeepStrictEqual(raw, {
        type: "attempt.append_input", messageId: row.messageId, timestamp: row.createdAt,
        taskId: task.taskId, attemptId: att.attemptId, inputVersion, substantive: true,
        content: prior.value, observationRevision: prior.revision,
      })) return;
      version = inputVersion;
    }
  }
  return wait;
}

function sourceWait(store: Store, task: TaskRecord, att: AttemptRecord, wait: ObservationWait,
    history?: readonly TransferSelection[]) {
  try {
    const row = store.getMessage(wait.messageId);
    if (!row || row.direction !== "inbound" || row.workerId !== att.workerId || row.taskId !== task.taskId ||
        row.attemptId !== att.attemptId || row.msgType !== "attempt.status" || row.deliveryState !== "processed" ||
        store.returns?.links?.byTask(task.taskId)?.binding !== wait.binding) return;
    const msg = AttemptStatusMessageSchema.strict().parse(JSON.parse(row.payloadJson));
    if (msg.messageId !== wait.messageId || msg.checkpointId !== wait.checkpointId ||
        msg.agentObservationWait?.inputVersion !== wait.version) return;
    return proof(store, task, att, msg, history);
  } catch { return; }
}

// An originally selected packet remains bound to that input, including when
// a later correction is confirmed. There is no second assignment exchange.
export function observationSuccessor(packet: TaskPacket, choice: TransferSelection, now: string): AttemptRecord {
  return { taskId: packet.taskId, phase: packet.phase, attemptId: choice.successor, workerId: choice.target,
    status: "DISPATCHING", executionHandle: null, dispatchedInputVersion: packet.inputVersion, acceptedInputVersion: 0,
    packetJson: JSON.stringify({ ...packet, attemptId: choice.successor }), lastHeartbeatAt: null, lastProgressAt: null,
    lastCheckpointId: null, evidenceJson: "[]", resultJson: null, verificationJson: null, error: null,
    createdAt: now, updatedAt: now };
}

export interface RecordedTransfer {
  anchor: TransferAnchor;
  choice: TransferSelection;
  decisions: readonly { choice: TransferSelection; packet: TaskPacket }[];
  needsConfirmation: boolean;
}

interface RecordedObservation {
  saved: TaskPacket;
  packet: TaskPacket;
  current: AgentState;
  checkpoint: NonNullable<AttemptStatusMessage["agentObservationWait"]>["checkpoint"];
  checkpointId: string;
  transfer?: RecordedTransfer;
}

export function recordedWait(store: Store, task: TaskRecord, att: AttemptRecord,
    wait: ObservationWait): RecordedObservation | undefined {
  try {
    const links = store.returns?.links;
    const moved = links?.transfers.decisions(att.attemptId);
    if (!moved) return sourceWait(store, task, att, wait);
    const { original: anchor, initial, current: choice, history } = moved;
    const old = store.getAttempt(anchor.attemptId);
    const prior = links?.wait(anchor.attemptId);
    if (!old || !prior || prior.released !== 0 || prior.offer !== null ||
        !isDeepStrictEqual(wait, links?.transfers.wait(att.attemptId)) ||
        !isDeepStrictEqual(transferAnchor(old, prior, anchor.material), anchor) ||
        old.taskId !== task.taskId || old.status !== "CANCELLED" || old.phase !== task.phase ||
        old.acceptedInputVersion !== prior.version || old.lastCheckpointId !== prior.checkpointId ||
        old.resultJson || old.verificationJson || old.error || old.workerId === att.workerId ||
        choice.successor !== att.attemptId || choice.target !== att.workerId ||
        choice.source !== store.returns?.destination(task.taskId)?.source ||
        choice.material.snapshot !== anchor.material.snapshot || initial.inputVersion < prior.version ||
        choice.inputVersion > task.inputVersion || att.dispatchedInputVersion !== task.inputVersion ||
        att.taskId !== task.taskId || att.phase !== task.phase || !completeOriginals(store, task)) return;
    const receipt = sourceWait(store, task, old, prior, history);
    if (!receipt || observationSuccessor(receipt.decisions[0].packet, initial, att.createdAt).packetJson !== att.packetJson) return;
    const { packet, decisions, lastCorrection } = receipt;
    return { ...receipt, packet: { ...packet, attemptId: att.attemptId },
      transfer: { anchor, choice, decisions, needsConfirmation: lastCorrection > choice.inputVersion } };
  } catch { return; }
}

// Only a provably unsent, quiescent assignment can be selected. Negative
// evidence in one table cannot override an outbound message in the journal.
export function observationTransferBarrier(store: Store, host: ReturnHost, task: TaskRecord, att: AttemptRecord) {
  const wait = parked(store, att), origin = store.returns?.destination(task.taskId);
  if (!wait || !origin || wait.offer !== null || !host.agent(origin)?.satisfiesObservation ||
      task.activeAttemptId !== att.attemptId || att.resultJson || att.verificationJson || att.error) return;
  const receipt = observationReceipt(store, task, att, wait);
  if (!receipt || receipt.current.repair || receipt.current.progressRevision || receipt.current.route.scheduledPlanner ||
      !completeOriginals(store, task) || live(store, host, task, att, receipt.packet) !== wait.binding) return;
  if (receipt.transfer && (!receipt.transfer.needsConfirmation ||
      store.listMessagesByTask(task.taskId).some(row => row.attemptId === att.attemptId) ||
      !host.permitsTransfer(task, receipt.transfer, receipt.checkpoint.json, true))) return;
  return { origin, wait, receipt };
}

// Require one real outbound observation and the exact processed response.
// Old selections are audit history only, never receipts for the released input.
export function transferAck(rows: MessageRecord[], taskId: string, wait: ObservationWait, choice: TransferSelection,
    version: number, facts: readonly { inputVersion: number; revision: number; value: string }[]) {
  if (wait.released !== 1 || !wait.offer || !observationOffer(wait.offer) ||
      !subsequentFacts(choice.inputVersion, version, facts)) return false;
  const fact = facts.at(-1)!;
  const attemptId = choice.successor;
  let issued = false, accepted = false;
  for (const row of rows) {
    if (row.attemptId !== attemptId || !["attempt.append_input", "message.ack"].includes(row.msgType)) continue;
    if (row.workerId !== choice.target || row.taskId !== taskId || row.deliveryState !== "processed") return false;
    const raw = JSON.parse(row.payloadJson);
    if (row.msgType === "attempt.append_input") {
      if (issued || row.direction !== "outbound" || row.messageId !== wait.offer || !isDeepStrictEqual(raw, {
        type: "attempt.append_input", messageId: wait.offer, timestamp: row.createdAt, taskId, attemptId,
        inputVersion: version, substantive: true, content: fact.value, observationRevision: fact.revision,
      })) return false;
      issued = true;
    } else {
      if (accepted || row.direction !== "inbound" || raw.type !== "message.ack" || raw.messageId !== row.messageId ||
          raw.targetMessageId !== wait.offer || raw.stage !== "processed" || raw.attemptId !== attemptId ||
          raw.inputVersion !== version) return false;
      accepted = true;
    }
  }
  return issued && accepted;
}

// Only literal false proves that the evidence is stale. An unavailable
// source cannot authorize a resume or invalidate a previously verified result.
export function observationVerdict(taskId: string, state: AgentState,
    check?: AgentObservationWait["satisfies"]): boolean | undefined {
  if (!check) return true;
  const fact = state.observations?.at(-1);
  if (!fact) return false;
  const { request, input, version: inputVersion, route: { scope } } = state;
  try {
    const answer = check(Object.freeze({ taskId, scope, request, input, inputVersion }), Object.freeze({ ...fact }));
    return typeof answer === "boolean" ? answer : undefined;
  } catch { return undefined; }
}

export function satisfiesObservation(taskId: string, state: AgentState, check?: AgentObservationWait["satisfies"]) {
  return observationVerdict(taskId, state, check) === true;
}

export function waitingFor(store: Store, task: TaskRecord, att: AttemptRecord, check?: AgentObservationWait["satisfies"]) {
  const wait = parked(store, att);
  if (wait && task.status === "RUNNING" && !task.pendingInputRequestJson &&
      (att.status === "RUNNING" || att.status === "DISPATCHING")) {
    const receipt = observationReceipt(store, task, att, wait);
    if (!receipt) return;
    if (receipt.transfer) {
      if (wait.offer) return;
      if (receipt.transfer.needsConfirmation) return "reconfirmation" as const;
      if (!check || !subsequentFacts(receipt.transfer.choice.inputVersion,
          task.inputVersion, receipt.current.observations ?? [])) return "observation" as const;
    }
    return (receipt.current.observations?.at(-1)?.inputVersion ?? 0) > wait.version &&
      satisfiesObservation(task.taskId, receipt.current, check) ? "capacity" as const : "observation" as const;
  }
}

export function observationEnvelope(store: Store, host: ReturnHost, task: TaskRecord, att: AttemptRecord,
    wait: ObservationWait, messageId: string, timestamp: string): AttemptAppendInputMessage | undefined {
  try {
    const receipt = observationReceipt(store, task, att, wait);
    const fact = receipt?.current.observations?.at(-1);
    const origin = store.returns?.destination(task.taskId);
    if (!origin || !fact || fact.inputVersion <= wait.version || !receipt ||
        live(store, host, task, att, receipt.packet) !== wait.binding) return;
    const check = host.agent(origin)?.satisfiesObservation;
    const { saved, packet, checkpoint, checkpointId, transfer: moved } = receipt;
    if (moved && (!check || moved.needsConfirmation ||
        !subsequentFacts(moved.choice.inputVersion, task.inputVersion, receipt.current.observations ?? []) ||
        store.listMessagesByTask(task.taskId).some(row => row.attemptId === att.attemptId && row.messageId !== wait.offer) ||
        !host.permitsTransfer(task, moved, checkpoint.json, true))) return;
    if (check && (!satisfiesObservation(task.taskId, receipt.current, check) ||
        live(store, host, task, att, packet) !== wait.binding ||
        !isDeepStrictEqual(store.getTask(task.taskId), task) || !isDeepStrictEqual(store.getAttempt(att.attemptId), att) ||
        !isDeepStrictEqual(parked(store, att), wait))) return;
    return { type: "attempt.append_input", taskId: task.taskId, attemptId: att.attemptId, timestamp, messageId,
      inputVersion: task.inputVersion, substantive: true, content: fact.value, observationRevision: fact.revision,
      agentObservationResume: { packet, saved, checkpoint, checkpointId, ...(moved && { transfer: {
        fromWorkerId: moved.anchor.workerId, toWorkerId: moved.choice.target,
        selectedVersion: moved.choice.inputVersion, snapshot: moved.choice.material.snapshot,
      } }) } };
  } catch { return; }
}

// An unacknowledged offer grants no right to execute. Invalidate the old
// message before another version or connection can take its place.
export function retireOffer(store: Store, att: AttemptRecord, wait: ObservationWait, now: string) {
  // A transferred offer is single-use. Missing acknowledgement leaves it
  // fenced for inspection, including after disconnect or restart.
  if (!wait.offer || store.returns?.links?.transfers.wait(att.attemptId)) return;
  // A failed transport handoff never reached the Worker. Preserve any
  // other failure, especially an unconfirmed Worker acknowledgement.
  const row = store.getMessage(wait.offer);
  if (row && ((row.detail === null && (row.deliveryState === "pending" || row.deliveryState === "sent")) ||
      (row.deliveryState === "rejected" && row.detail === "Observation handoff unavailable"))) {
    store.updateMessageDelivery(wait.offer, "rejected", superseded, now);
  }
  store.returns!.links!.advance(att.attemptId, wait, null);
}
