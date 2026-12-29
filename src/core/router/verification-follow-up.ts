import { createHash } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import { z } from "zod";
import {
  AttemptAcceptMessageSchema, AttemptAppendInputMessageSchema, AttemptAssignMessageSchema,
  AttemptResultPayloadSchema, AuthScopeSchema, WorkerMessageAckSchema,
  type AttemptAppendInputMessage, type TaskPacket,
} from "../../protocol/index.js";
import type { NotificationPayload, TaskReworkBudgetView, TaskReworkPolicy } from "../../sdk/index.js";
import { agentPlanSchema } from "../../sdk/agent-planning.js";
import type { PluginRegistry } from "../plugins/registry.js";
import type { ReturnOrigin } from "../store/return-channels.js";
import type { AttemptRecord, MessageRecord, NotificationRecord, Store, TaskRecord } from "../store/types.js";
import { observationOffer, releasedObservation } from "./agent-observation-wait.js";
import { privateTask } from "./return-intake.js";

const rejection = z.object({
  status: z.literal("rejected"), summary: z.string(), reasons: z.array(z.string()),
});
const text = z.string().trim().min(1).max(2000);
const response = z.discriminatedUnion("action", [
  z.object({ action: z.literal("rework"), instructions: text }).strict(),
  z.object({ action: z.literal("review"), summary: text, prompt: text }).strict(),
]);
const digest = (parts: unknown[]) => createHash("sha256").update(JSON.stringify(parts)).digest("hex");

export type ReworkInput = Pick<AttemptAppendInputMessage, "inputVersion" | "content" | "substantive" | "inReplyToRequestId">;

// acceptedInputVersion is a high-water mark. It can advance past a missing
// acknowledgement, or on "submitted". Replay the actual exchange instead.
function processedInputs(store: Store, task: TaskRecord, rows: MessageRecord[], attempt: AttemptRecord, packet: TaskPacket) {
  const { taskId, attemptId, workerId, dispatchedInputVersion } = attempt;
  if (packet.inputVersion >= dispatchedInputVersion || attempt.acceptedInputVersion !== dispatchedInputVersion) return;
  const inputs: AttemptAppendInputMessage[] = [];
  const receipts: string[] = [];
  const retired: MessageRecord[] = [];
  let assignment: string | undefined, accepted: string | undefined;
  let version = packet.inputVersion;
  let release: ReturnType<typeof releasedObservation>;
  for (const row of rows) {
    if (row.attemptId !== attemptId) continue;
    if (row.msgType === "attempt.cancel") return;
    if (!["attempt.assign", "attempt.accept", "attempt.append_input", "message.ack"].includes(row.msgType)) continue;
    if (row.taskId !== taskId || row.workerId !== workerId) return;
    if (row.deliveryState !== "processed") {
      // Defer only an earlier rejected reservation until the actual release
      // proves its history. Never count this row as input or as a receipt.
      if (!accepted || release || !privateTask(taskId) || row.msgType !== "attempt.append_input" ||
          row.deliveryState !== "rejected" || !observationOffer(row.messageId)) return;
      retired.push(row);
      continue;
    }
    const raw = JSON.parse(row.payloadJson);
    if (raw.messageId !== row.messageId || raw.type !== row.msgType) return;
    if (row.msgType === "attempt.assign") {
      const sent = AttemptAssignMessageSchema.parse(raw);
      if (assignment || row.direction !== "outbound" || !isDeepStrictEqual(sent.packet, packet)) return;
      assignment = sent.messageId;
    } else if (row.msgType === "attempt.accept") {
      const reply = AttemptAcceptMessageSchema.parse(raw);
      if (accepted || row.direction !== "inbound" || !reply.accepted || reply.inReplyTo !== assignment ||
          reply.taskId !== taskId || reply.attemptId !== attemptId) return;
      accepted = reply.messageId;
    } else if (row.msgType === "attempt.append_input") {
      const update = AttemptAppendInputMessageSchema.parse(raw);
      if (privateTask(task.taskId) && observationOffer(update.messageId)) {
        if (!accepted || release || (retired.length && (row.detail !== null ||
            raw.timestamp !== row.createdAt || raw.agentQuestionCorrection || !isDeepStrictEqual(raw, update)))) return;
        release = releasedObservation(store, task, attempt, update, version, retired);
        if (!release) return;
        version = update.inputVersion;
      } else version += Number(update.substantive);
      // The Router may queue an amendment while acceptance is still in
      // flight. The Worker must accept the assignment before confirming it.
      if (!assignment || row.direction !== "outbound" || update.taskId !== taskId ||
          update.attemptId !== attemptId || update.inputVersion !== version) return;
      inputs.push(update);
    } else {
      const ack = WorkerMessageAckSchema.parse(raw);
      const update = inputs[receipts.length];
      if (row.direction !== "inbound" || ack.attemptId !== attemptId ||
          ack.stage === "rejected" || ack.stage === "unsupported") return;
      if (ack.targetMessageId === assignment) continue;
      if (!accepted || !update || ack.targetMessageId !== update.messageId || ack.inputVersion !== update.inputVersion) return;
      if (ack.stage === "processed") receipts.push(ack.messageId);
    }
  }
  if (version !== dispatchedInputVersion || receipts.length !== inputs.length) return;
  if (retired.length) {
    const parked = rows.findIndex(row => row.messageId === release?.messageId);
    if (!release || parked < 0 || parked >= rows.indexOf(retired[0])) return;
    // Also reject receipts filed under another attempt or missing an attempt ID.
    const ids = new Set(retired.map(row => row.messageId));
    for (const row of rows) {
      if (row.msgType !== "message.ack") continue;
      const ack = JSON.parse(row.payloadJson);
      if (ids.has(ack.targetMessageId) || (ack.targetMessageId === release.offer &&
          (row.attemptId !== attemptId || ack.stage !== "processed"))) return;
    }
  }
  return { inputs, proof: digest([assignment, accepted, packet, inputs, receipts, ...(release ? [release] : []),
    ...(retired.length ? [retired] : [])]) };
}

// Stored with the existing rework policy. Neither task context nor a notification
// supplied by a DecisionPolicy can opt a task in or select its verifier.
export class VerificationFollowUps {
  constructor(private store: Store, private plugins: PluginRegistry,
      private budgetFor: (task: TaskRecord) => TaskReworkBudgetView | undefined,
      private now: () => string,
      private currentAgent: (task: TaskRecord, origin: ReturnOrigin, requireBinding: boolean) => boolean) {}

  private agentOrigin(task: TaskRecord) {
    const origin = privateTask(task.taskId) ? this.store.returns?.destination(task.taskId) : undefined;
    return origin?.agentPlugin ? origin : undefined;
  }

  binding(task: TaskRecord, policy: TaskReworkPolicy) {
    const plugin = this.plugins.getWorkPlugin(task.pluginName);
    const trusted = plugin && this.plugins.getTrustedFollowUp(plugin);
    if (!trusted || plugin?.requiresVerification === false || policy.affinity !== "none" ||
        policy.maxReworks === undefined || AuthScopeSchema.parse(JSON.parse(task.authScopeJson)).mode !== "read_only" ||
        JSON.parse(task.contextJson).__requiresVerification === false) return;
    return digest([task.taskId, task.pluginName, trusted.principal.principalId, trusted.principal.revision,
      task.phase, task.goal, task.authScopeJson, task.requiredResourcesJson, task.requiredCapabilitiesJson,
      task.deliverableSpecJson, policy.maxReworks, policy.reworkBefore]);
  }

  enabled(id: string) {
    return this.store.getTaskReworkPolicy(id)?.followUpBinding !== undefined;
  }

  bound(task: TaskRecord) {
    const policy = this.store.getTaskReworkPolicy(task.taskId);
    return !!policy?.followUpBinding && policy.followUpBinding === this.binding(task, policy);
  }

  private ordinary(task: TaskRecord) {
    const { taskId, inputVersion } = task;
    const store = this.store;
    return this.bound(task) && !task.approvalGateJson && !task.pendingInputRequestJson &&
      !store.getChildSlot(taskId) && !store.getChildPlan(taskId, inputVersion) &&
      !store.getTaskChildPlanLimits(taskId) && !store.goalOwners?.getBinding(taskId) &&
      !store.continuation?.getContinuationPolicy(taskId) && !store.eventTriage?.getCycleByTaskId(taskId) &&
      !store.monetaryBudget?.getLatestAuthorization(taskId) && !store.capabilityGrants?.list(taskId).length &&
      !store.getTaskReworkBinding(taskId) && isDeepStrictEqual(JSON.parse(task.revokedActionsJson ?? "[]"), []);
  }

  // Carry the worker-visible inputs forward across corrections, never taking
  // a context field as evidence. A subsequent rejection can be on a new
  // assignment whose original packet already includes the revised input.
  revisions(task: TaskRecord, attempts: AttemptRecord[]) {
    try {
      const agent = this.agentOrigin(task);
      // Memory-backed repairs use the version index. Pin all processed
      // exchanges in the audit proof without copying their text to a packet.
      const indexed = !!agent && !!JSON.parse(task.contextJson).agent?.memory;
      const inputs: ReworkInput[] = [], proofs: string[] = [];
      let rows: MessageRecord[] | undefined;
      let version: number | undefined;
      for (const attempt of attempts) {
        const packet: TaskPacket = JSON.parse(attempt.packetJson);
        if (version !== undefined && (packet.inputVersion !== version ||
            !isDeepStrictEqual(packet.context.reworkInputs, indexed ? undefined : inputs))) return;
        if (version !== undefined || packet.inputVersion !== attempt.dispatchedInputVersion) {
          if (packet.taskId !== task.taskId || packet.attemptId !== attempt.attemptId ||
              packet.phase !== task.phase || packet.goal !== task.goal || packet.nativeResultRecovery ||
              packet.priorAttempt || packet.capabilityGrants || packet.monetaryReservation || packet.childWriteLease ||
              attempt.taskId !== task.taskId || attempt.acceptedInputVersion !== attempt.dispatchedInputVersion ||
              this.store.getDeliveredResultRecovery?.(attempt.attemptId) ||
              !isDeepStrictEqual(packet.authScope, JSON.parse(task.authScopeJson)) ||
              !isDeepStrictEqual(packet.deliverableSpec, JSON.parse(task.deliverableSpecJson))) return;
        }
        if (packet.inputVersion !== attempt.dispatchedInputVersion) {
          const exchange = processedInputs(this.store, task, rows ??= this.store.listMessagesByTask(task.taskId), attempt, packet);
          if (!exchange) return;
          proofs.push(exchange.proof);
          for (const { messageId, inputVersion, content, substantive, inReplyToRequestId } of exchange.inputs) {
            if (this.store.scopedInputs?.byOutbound(messageId)) return;
            inputs.push({ inputVersion, content, substantive, ...(inReplyToRequestId && { inReplyToRequestId }) });
          }
        }
        if (inputs.length) version = attempt.dispatchedInputVersion;
      }
      if (!inputs.length && !agent) return { proof: null };
      if (inputs.length && version !== task.inputVersion) return;
      const { reworkInputs, reworkHistory, reworkInstructions, ...context } = JSON.parse(task.contextJson);
      // Pin the admitted mandate even on v1. The plan added on debit is
      // covered separately by the exact rejected result and checked below.
      if (agent) delete context.reworkPlan;
      return { inputs: inputs.length && !indexed ? inputs : undefined, proof: digest([proofs, context]) };
    } catch { return; }
  }

  // Reconstruct from the latest committed proof. A queued correction has
  // already debited exactly one unit in the same transaction as its audit.
  evaluate(task: TaskRecord, queued = false) {
    try {
      const { taskId, inputVersion } = task;
      if (!this.ordinary(task)) return;
      const attempts = this.store.listAttemptsByTask(taskId);
      if (queued && task.activeAttemptId) {
        const next = attempts.pop();
        if (next?.attemptId !== task.activeAttemptId || next.status !== "DISPATCHING" ||
            task.status !== "DISPATCHING" || next.dispatchedInputVersion !== inputVersion) return;
      } else if (task.activeAttemptId || task.status !== (queued ? "OPEN" : "VERIFYING")) return;
      const origin = this.agentOrigin(task);
      if (origin && !this.currentAgent(task, origin, true)) return;
      const decision = this.decide(task, attempts, queued);
      // A host decision may outlive a live grant. Recheck the exact task,
      // verifier, reader and any linked observer before debiting or dispatch.
      if (!decision || (origin && (!isDeepStrictEqual(task, this.store.getTask(taskId)) ||
          !isDeepStrictEqual(origin, this.agentOrigin(task)) || !this.ordinary(task) ||
          !this.currentAgent(task, origin, true)))) return;
      return decision;
    } catch { return; }
  }

  private decide(task: TaskRecord, attempts: AttemptRecord[], queued: boolean) {
    try {
      const { taskId, goal, phase, inputVersion } = task;
      const store = this.store;
      const last = attempts.at(-1);
      const plugin = this.plugins.getWorkPlugin(task.pluginName);
      const trusted = plugin && this.plugins.getTrustedFollowUp(plugin);
      if (!trusted || !last || last.workerId === trusted.principal.principalId ||
          last.status !== "COMPLETED" || last.phase !== phase || !last.resultJson || !last.verificationJson ||
          last.dispatchedInputVersion !== inputVersion || last.acceptedInputVersion !== inputVersion ||
          store.getDeliveredResultRecovery?.(last.attemptId)) return;
      const result = AttemptResultPayloadSchema.parse(JSON.parse(last.resultJson));
      if (result.inputVersion !== inputVersion) return;
      const reworkPlan = this.agentOrigin(task) && agentPlanSchema.parse(result.metadata?.agentPlan);
      if (reworkPlan && (reworkPlan.inputVersion > inputVersion ||
          !isDeepStrictEqual(reworkPlan, result.metadata?.agentPlan))) return;
      const packet: TaskPacket = JSON.parse(last.packetJson);
      if (packet.nativeResultRecovery || packet.taskId !== taskId || packet.attemptId !== last.attemptId ||
          packet.phase !== phase || packet.goal !== goal ||
          !isDeepStrictEqual(packet.authScope, JSON.parse(task.authScopeJson))) return;
      const revision = this.revisions(task, attempts);
      if (!revision) return;
      const verification = rejection.parse(JSON.parse(last.verificationJson));
      const budget = this.budgetFor(task);
      if (!budget || budget.remaining === null || (queued && !budget.used) ||
          budget.blockers.some(b => b !== "rework_budget_exhausted")) return;
      const used = budget.used - Number(queued), remaining = budget.remaining + Number(queued);
      const attemptId = last.attemptId;
      const answer = trusted.decide({ taskId, goal: reworkPlan?.goal ?? goal, phase, attemptId, inputVersion,
        verification, used, remaining });
      const choice = response.safeParse(answer);
      if (!choice.success || (choice.data.action === "rework") !== (remaining > 0)) return;
      const key = `verification_follow_up:${attemptId}:v${inputVersion}`;
      const proof = digest([store.getTaskReworkPolicy(taskId)?.followUpBinding, last.workerId, last.resultJson,
        last.verificationJson, used, remaining, choice.data, remaining ? null : task.contextJson,
        ...(revision.proof ? [revision.proof] : [])]);
      return { key, attemptId, used, proof, choice: choice.data, revision, reworkPlan };
    } catch { return; }
  }

  canDispatch(task: TaskRecord, packet?: TaskPacket): boolean {
    if (!this.enabled(task.taskId)) return true;
    if (packet && (task.status !== "DISPATCHING" || task.activeAttemptId !== packet.attemptId ||
        task.inputVersion !== packet.inputVersion || packet.phase !== task.phase || packet.goal !== task.goal ||
        !isDeepStrictEqual(packet.authScope, JSON.parse(task.authScopeJson)))) return false;
    const previous = this.store.listAttemptsByTask(task.taskId).filter(a => a.attemptId !== task.activeAttemptId);
    if (!previous.length) {
      if (!this.ordinary(task)) return false;
      const origin = this.agentOrigin(task);
      if (!origin) return true;
      try {
        const context = JSON.parse(task.contextJson);
        return context.reworkPlan === undefined && context.reworkInstructions === undefined &&
          (!packet || isDeepStrictEqual(packet.context, context)) && this.currentAgent(task, origin, false);
      } catch { return false; }
    }
    return this.matchesRepair(task, this.evaluate(task, true), packet);
  }

  private matchesRepair(task: TaskRecord, current: ReturnType<VerificationFollowUps["decide"]>, packet?: TaskPacket) {
    if (current?.choice.action !== "rework") return false;
    const context = JSON.parse(task.contextJson);
    if (current.reworkPlan && !isDeepStrictEqual(context.reworkPlan, current.reworkPlan)) return false;
    if (current.revision.inputs && !isDeepStrictEqual(context.reworkInputs, current.revision.inputs)) return false;
    if ((current.reworkPlan || current.revision.inputs) && packet && !isDeepStrictEqual(packet.context, context)) return false;
    const audit = this.store.getDecisionByActionKey(current.key);
    return audit?.status === "applied" && audit.proposedAction === "rework" &&
      audit.taskId === task.taskId && audit.inputVersion === task.inputVersion &&
      audit.payloadJson === JSON.stringify({ proof: current.proof }) &&
      context.reworkInstructions === current.choice.instructions &&
      (!packet || packet.context.reworkInstructions === current.choice.instructions);
  }

  // A repaired report must still be based on the exact rejection that
  // authorized its one corrective assignment, including across a restart.
  verificationBound(task: TaskRecord) {
    try {
      if (!this.bound(task)) return false;
      if (!this.agentOrigin(task)) return true;
      const attempts = this.store.listAttemptsByTask(task.taskId);
      const latest = attempts.pop();
      if (!attempts.length) return JSON.parse(task.contextJson).reworkPlan === undefined;
      return !!latest && attempts.length === 1 &&
        this.matchesRepair(task, this.decide(task, attempts, true), JSON.parse(latest.packetJson));
    } catch { return false; }
  }

  notice(task: TaskRecord, result: NonNullable<ReturnType<VerificationFollowUps["evaluate"]>>): NotificationPayload {
    const { key, choice, used, attemptId } = result;
    if (choice.action !== "review") throw new Error("Expected exhausted review");
    return { kind: "review_required", taskId: task.taskId, attemptId, idempotencyKey: key,
      summary: choice.summary, review: { reason: "rework_budget_exhausted", inputVersion: task.inputVersion,
        used, remaining: 0, prompt: choice.prompt } };
  }

  current(row: NotificationRecord) {
    const task = this.store.getTask(row.taskId);
    const audit = this.store.getDecisionByActionKey(row.idempotencyKey);
    if (!task || !audit || audit.status !== "applied" || audit.proposedAction !== "notify" ||
        audit.taskId !== task.taskId || audit.inputVersion !== task.inputVersion) return;
    if (this.agentOrigin(task) && !this.verificationBound(task)) return;
    const result = this.evaluate(task);
    if (result?.choice.action !== "review" || result.attemptId !== row.attemptId ||
        result.key !== row.idempotencyKey || row.kind !== "review_required") return;
    const { proof, receivers } = JSON.parse(audit.payloadJson);
    const payload = this.notice(task, result);
    if (result.proof !== proof || payload.summary !== row.summary ||
        !isDeepStrictEqual(payload, JSON.parse(row.payloadJson))) return;
    return { payload, receivers: receivers as string[] };
  }

  // Only ordinary review notices use these receipts. Never extend an older
  // audience to newly installed sinks or fall back from an exclusive route.
  async send(row: NotificationRecord) {
    const receipts = this.store.notificationIncidents;
    if (!receipts || privateTask(row.taskId)) return;
    const read = () => {
      const fresh = this.store.getNotificationByIdempotencyKey(row.idempotencyKey);
      if (fresh?.notificationId !== row.notificationId || fresh.status !== "pending") return;
      const current = this.current(fresh);
      if (!current) this.store.updateNotificationStatus(row.notificationId, "suppressed", this.now());
      return current;
    };
    const start = read();
    if (!start || !start.receivers.length) return;
    for (const name of start.receivers) {
      if (receipts.deliveredTo(row.notificationId).includes(name)) continue;
      const notifier = this.plugins.listNotifiers().find(n => n.name === name);
      const invoke = notifier && this.plugins.getGenericNotifierInvoker(notifier);
      if (!invoke) continue;
      const current = read();
      if (!current) return;
      try {
        await invoke(current.payload);
        receipts.markDelivered(row.notificationId, name);
      } catch { /* Keep only unconfirmed destinations pending. */ }
    }
    const sent = receipts.deliveredTo(row.notificationId);
    if (read() && start.receivers.every(name => sent.includes(name))) {
      this.store.updateNotificationStatus(row.notificationId, "sent", this.now());
    }
  }
}
