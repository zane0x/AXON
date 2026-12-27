import { isDeepStrictEqual } from "node:util";
import { AttemptStatusMessageSchema, TaskPacketSchema, type AttemptAppendInputMessage,
  type AttemptStatusMessage, type TaskPacket } from "../../protocol/index.js";
import { appendRecent } from "../../sdk/agent-history.js";
import type { AgentOriginal } from "../../sdk/agent-memory.js";
import { stateSchema, type AgentState } from "../../sdk/agent-planning.js";
import { plain } from "../../sdk/return-keys.js";
import { observationWaitId } from "../../sdk/super-agent-worker.js";
import type { ObservationWait } from "../store/agent-observations.js";
import type { AttemptRecord, Store, TaskRecord } from "../store/types.js";
import { original, runningAssignment } from "./agent-originals.js";
import type { ReturnHost } from "./return-channels.js";
import { privateTask } from "./return-intake.js";

export const observationOffer = (id: string) => id.startsWith("observation_resume_");

export function parked(store: Store, att: AttemptRecord) {
  if (!privateTask(att.taskId)) return;
  const wait = store.returns?.links?.wait(att.attemptId);
  if (wait?.released === 0) return wait;
}

// Rebuild the Worker view at the checkpoint and at release from the same
// immutable assignment and admitted originals. Only a subsequent correction
// invalidates a parked plan. Never restore an answer or infer a new mandate.
function packets(store: Store, task: TaskRecord, att: AttemptRecord, version: number) {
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
  let saved = version === base.inputVersion ? snapshot() : undefined;
  for (let i = base.inputVersion + 1; i <= task.inputVersion; i++) {
    const row = original(store, task, i);
    history = appendRecent(history, row, memory.maxBytes);
    const fact = current.observations?.find(f => f.inputVersion === i);
    if (fact ? row.kind !== "observation" : row.kind !== "correction") return;
    agent = { ...agent, version: i,
      ...(fact ? { observations: [...(agent.observations ?? []), fact] } : { input: row.input }),
      ...(agent.planVersion && (!fact || i <= version) && { planVersion: i }) };
    if (i === version) saved = snapshot();
  }
  if (saved && isDeepStrictEqual(current, agent) && isDeepStrictEqual(context.subscriptionEvents ?? [], history)) {
    return { saved, packet: snapshot(), current };
  }
}

function proof(store: Store, task: TaskRecord, att: AttemptRecord, msg: AttemptStatusMessage) {
  const point = msg.agentObservationWait;
  if (!point || msg.kind !== "progress" || !msg.checkpointId || msg.agentProgress || msg.evidence ||
      msg.error || msg.decodeFailureReceipt || msg.taskId !== task.taskId || msg.attemptId !== att.attemptId ||
      att.executionHandle !== att.attemptId || msg.executionHandle !== att.attemptId ||
      att.dispatchedInputVersion !== task.inputVersion) return;
  const pair = packets(store, task, att, point.inputVersion);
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
  if (task.status !== "RUNNING" || att.status !== "RUNNING" || task.pendingInputRequestJson ||
      task.activeAttemptId !== att.attemptId || !origin?.agentPlugin || !link || !host.permitsAgent(taskId) ||
      !state.continuationRevision || !host.agent(origin)?.permitsResume(packet, state.continuationRevision, origin.conversationRef) ||
      !host.observations.permits(origin, taskId, state, true)) return;
  return link.binding;
}

// Called on the registered socket, in the transaction recording the status.
export function parkObservation(store: Store, host: ReturnHost, task: TaskRecord, att: AttemptRecord,
    msg: AttemptStatusMessage) {
  const links = store.returns?.links;
  if (!links || links.wait(att.attemptId) || JSON.parse(task.contextJson).reworkPlan ||
      att.acceptedInputVersion !== msg.agentObservationWait?.inputVersion ||
      !runningAssignment(store, task, att.attemptId, task.inputVersion)) return false;
  const checked = proof(store, task, att, msg);
  const binding = checked && live(store, host, task, att, checked.packet);
  if (!checked || !binding) return false;
  links.park(att.attemptId, { messageId: msg.messageId, binding, checkpointId: checked.checkpointId,
    version: task.inputVersion });
  return true;
}

// A historical receipt can establish quiescence even after revocation.
// Continuing the work additionally requires the live checks below.
export function observationReceipt(store: Store, task: TaskRecord, att: AttemptRecord, wait: ObservationWait) {
  if (wait.released || att.acceptedInputVersion !== wait.version || att.lastCheckpointId !== wait.checkpointId) return;
  return recordedWait(store, task, att, wait);
}

// Only the processed offer can cover more than one version. Rebuild the
// original checkpoint, all admitted edits and the fact delivered with it.
// This is historical evidence only and cannot resume a second execution.
export function releasedObservation(store: Store, task: TaskRecord, att: AttemptRecord,
    update: AttemptAppendInputMessage, previous: number) {
  const wait = store.returns?.links?.wait(att.attemptId);
  if (wait?.released !== 1 || wait.offer !== update.messageId || wait.version !== previous ||
      update.inputVersion !== task.inputVersion || update.inputVersion !== att.acceptedInputVersion ||
      !update.substantive || update.inReplyToRequestId || update.agentObservationResume) return;
  const receipt = recordedWait(store, task, att, wait);
  const fact = receipt?.current.observations?.at(-1);
  if (receipt?.current.repair && fact && fact.inputVersion > previous &&
      fact.revision === update.observationRevision && fact.value === update.content) return wait;
}

function recordedWait(store: Store, task: TaskRecord, att: AttemptRecord, wait: ObservationWait) {
  try {
    const row = store.getMessage(wait.messageId);
    if (!row || row.direction !== "inbound" || row.workerId !== att.workerId || row.taskId !== task.taskId ||
        row.attemptId !== att.attemptId || row.msgType !== "attempt.status" || row.deliveryState !== "processed" ||
        store.returns?.links?.byTask(task.taskId)?.binding !== wait.binding) return;
    const msg = AttemptStatusMessageSchema.strict().parse(JSON.parse(row.payloadJson));
    if (msg.messageId !== wait.messageId || msg.checkpointId !== wait.checkpointId ||
        msg.agentObservationWait?.inputVersion !== wait.version) return;
    return proof(store, task, att, msg);
  } catch { return; }
}

export function waitingFor(store: Store, task: TaskRecord, att: AttemptRecord) {
  const wait = parked(store, att);
  if (wait && task.status === "RUNNING" && att.status === "RUNNING" && !task.pendingInputRequestJson) {
    const receipt = observationReceipt(store, task, att, wait);
    if (receipt) return (receipt.current.observations?.at(-1)?.inputVersion ?? 0) > wait.version
      ? "capacity" as const : "observation" as const;
  }
}

export function observationEnvelope(store: Store, host: ReturnHost, task: TaskRecord, att: AttemptRecord,
    wait: ObservationWait, messageId: string, timestamp: string): AttemptAppendInputMessage | undefined {
  try {
    const receipt = observationReceipt(store, task, att, wait);
    const fact = receipt?.current.observations?.at(-1);
    if (!fact || fact.inputVersion <= wait.version || !receipt ||
        live(store, host, task, att, receipt.packet) !== wait.binding) return;
    const { saved, packet, checkpoint, checkpointId } = receipt;
    return { type: "attempt.append_input", taskId: task.taskId, attemptId: att.attemptId, timestamp, messageId,
      inputVersion: task.inputVersion, substantive: true, content: fact.value, observationRevision: fact.revision,
      agentObservationResume: { packet, saved, checkpoint, checkpointId } };
  } catch { return; }
}

// An unacknowledged offer grants no right to execute. Invalidate the old
// message before another version or connection can take its place.
export function retireOffer(store: Store, att: AttemptRecord, wait: ObservationWait, now: string) {
  if (!wait.offer) return;
  store.updateMessageDelivery(wait.offer, "rejected", "Observation offer superseded", now);
  store.returns!.links!.advance(att.attemptId, wait, null);
}
