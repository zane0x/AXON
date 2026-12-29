import { isDeepStrictEqual } from "node:util";
import { TaskPacketSchema } from "../../protocol/index.js";
import { deriveReturnEventId } from "../../sdk/return-keys.js";
import { readerRevision } from "../../sdk/agent-reader-progress.js";
import { deriveSuperAgentScopedKeys, type SuperAgentExistingWorkRef } from "../../sdk/super-agent-intake.js";
import type { ReturnOrigin } from "../store/return-channels.js";
import type { PendingInputRequest, Store, TaskRecord } from "../store/types.js";
import { observationReceipt, recordedWait, transferAck } from "./agent-observation-wait.js";
import { completeOriginals, original } from "./agent-originals.js";
import { returnTarget } from "./agent-reports.js";
import { currentReply } from "./return-reply.js";
import { failed, rejected, rejectedAttempt, retryPending } from "./agent-day-facts.js";
import { privateTask, sameOrigin, scopedKey } from "./return-intake.js";

type Owner = Pick<ReturnOrigin, "source" | "principalId" | "revision"> & { agentPlugin: string };

// The only second attempts are an audited repair or a selected continuation.
// This only proves ownership. VerificationFollowUps still checks its full
// decision proof and the current principal before dispatch and delivery.
function consistentAttempt(store: Store, task: TaskRecord, route: unknown, previous: unknown, history: boolean): boolean {
  const { taskId, activeAttemptId, inputVersion, status, pendingInputRequestJson } = task;
  const attempts = store.listAttemptsByTask(taskId);
  if (status === "OPEN" && !attempts.length) return !activeAttemptId && !pendingInputRequestJson;
  const context = JSON.parse(task.contextJson);
  const repair = context.agent.repair && context.agent.route.surface;
  if (repair && context.reworkPlan) {
    const prior = attempts.shift();
    if (!prior || !rejectedAttempt(task, prior)) return false;
    const first = TaskPacketSchema.strict().parse(JSON.parse(prior.packetJson));
    if (first.taskId !== taskId || first.attemptId !== prior.attemptId || first.phase !== task.phase ||
        first.goal !== task.goal || first.inputVersion > inputVersion || first.context.reworkPlan ||
        !isDeepStrictEqual((first.context.agent as { route: unknown }).route, route) ||
        !isDeepStrictEqual(first.authScope, JSON.parse(task.authScopeJson)) ||
        !isDeepStrictEqual(first.deliverableSpec, JSON.parse(task.deliverableSpecJson))) return false;
    const decision = store.getDecisionByActionKey(`verification_follow_up:${prior.attemptId}:v${inputVersion}`);
    if (decision?.status !== "applied" || decision.proposedAction !== "rework" || decision.taskId !== taskId ||
        decision.inputVersion !== inputVersion || !context.reworkInstructions ||
        !isDeepStrictEqual(context.reworkPlan, JSON.parse(prior.resultJson!).metadata?.agentPlan)) return false;
    if (!attempts.length) return status === "OPEN" && !activeAttemptId && !pendingInputRequestJson;
  }
  if (attempts.length === 2 && !repair && context.agent.route.surface) {
    const [old, next] = attempts;
    const wait = store.returns?.links?.transfers.wait(next.attemptId);
    if (!wait) return false;
    const receipt = (wait.released ? recordedWait : observationReceipt)(store, task, next, wait);
    if (!receipt?.transfer || receipt.transfer.anchor.attemptId !== old.attemptId) return false;
    if (!wait.released) return true;
    if (next.executionHandle !== next.attemptId || next.acceptedInputVersion !== inputVersion ||
        !transferAck(store.listMessagesByTask(taskId), taskId, wait, receipt.transfer.choice, inputVersion,
          receipt.current.observations ?? [])) return false;
    attempts.shift();
  }
  const [attempt] = attempts;
  const reviewing = repair && attempt && rejected(task, attempt);
  if (attempts.length !== 1 || attempt.taskId !== taskId || attempt.phase !== task.phase ||
      (!history && ((!reviewing && attempt.status !== status) || attempt.error)) || attempt.dispatchedInputVersion !== inputVersion ||
      !Number.isSafeInteger(attempt.acceptedInputVersion) || attempt.acceptedInputVersion > inputVersion) return false;
  const packet = TaskPacketSchema.strict().parse(JSON.parse(attempt.packetJson));
  if (packet.taskId !== taskId || packet.attemptId !== attempt.attemptId || packet.phase !== task.phase ||
      packet.goal !== task.goal || packet.inputVersion > inputVersion ||
      !isDeepStrictEqual(packet.authScope, JSON.parse(task.authScopeJson)) ||
      !isDeepStrictEqual(packet.deliverableSpec, JSON.parse(task.deliverableSpecJson)) ||
      !isDeepStrictEqual((packet.context.agent as { route: unknown }).route, route) ||
      !isDeepStrictEqual((packet.context.agent as { previous?: unknown }).previous, previous) ||
      packet.priorAttempt || packet.childWriteLease || packet.capabilityGrants ||
      packet.monetaryReservation || packet.nativeResultRecovery || packet.requiredDynamicResources) return false;
  const facts = JSON.parse(task.contextJson).agent.observations?.filter(
    (item: { inputVersion: number }) => item.inputVersion <= packet.inputVersion);
  if (!isDeepStrictEqual((packet.context.agent as { observations?: unknown }).observations,
      facts?.length ? facts : undefined)) return false;
  if (repair && (context.reworkPlan ? !isDeepStrictEqual(packet.context, context) :
      packet.context.reworkPlan || !(packet.context.agent as { repair?: boolean }).repair)) return false;
  if (reviewing) return true;
  // Only the read-only projection can inspect a stopped or ambiguous execution.
  // Keep all the same assignment, original, owner and packet checks.
  if (history) {
    if (failed(task, attempt) || retryPending(task, attempt)) return !store.returns?.digests?.report(taskId) &&
      !store.listNotificationsByTask(taskId).some(n => n.kind === "result_ready");
    if (rejected(task, attempt)) return true;
    if (status === "OPEN" && !activeAttemptId && !pendingInputRequestJson && attempt.status === "FAILED") return true;
    if (activeAttemptId === attempt.attemptId && !attempt.resultJson && !attempt.verificationJson &&
        (attempt.status === "CANCEL_REQUESTED" || (status === "UNKNOWN" && attempt.status === "UNKNOWN") ||
        (status === "NEEDS_RECONCILE" && attempt.status === "NEEDS_RECONCILE"))) return true;
  }
  if (attempt.status !== status || attempt.error) return false;
  if (status === "COMPLETED") {
    const report = store.returns?.digests?.report(taskId);
    if (!report || activeAttemptId || pendingInputRequestJson || attempt.executionHandle !== attempt.attemptId ||
        attempt.acceptedInputVersion !== inputVersion || report.row.attemptId !== attempt.attemptId) return false;
    const state = report.state;
    const reply = currentReply(store, report.row, returnTarget(report.row), undefined,
      state === "sent" ? "sent" : state === "silent" || state === "available" ? "suppressed" : "pending");
    return typeof reply === "object" && reply.kind === "result_ready";
  }
  if (attempt.attemptId !== activeAttemptId || attempt.resultJson || attempt.verificationJson) return false;
  if (status === "DISPATCHING") return !pendingInputRequestJson && attempt.executionHandle === null &&
    attempt.acceptedInputVersion === 0 && packet.inputVersion === inputVersion;
  if (!["RUNNING", "WAITING_INPUT", "NEEDS_RECONCILE"].includes(status) ||
      attempt.executionHandle !== activeAttemptId || attempt.acceptedInputVersion < packet.inputVersion) return false;
  if (!pendingInputRequestJson) return status !== "WAITING_INPUT";
  const pending: PendingInputRequest = JSON.parse(pendingInputRequestJson);
  const row = pending.requestMessageId && store.getMessage(pending.requestMessageId);
  return status !== "RUNNING" && pending.kind === "clarification" && pending.attemptId === activeAttemptId &&
    attempt.acceptedInputVersion === inputVersion && !!row && row.msgType === "attempt.request_input" &&
    row.workerId === attempt.workerId && row.attemptId === activeAttemptId && row.taskId === taskId &&
    row.direction === "inbound" && row.deliveryState === "processed";
}

// ReturnHost separately verifies the live source, configured adapter, exact
// admission and membership. This local fact never overrides a host denial.
export function routerBinding(store: Store, taskId: string, expected: Owner,
    allowCompleted = false): SuperAgentExistingWorkRef | undefined {
  return binding(store, taskId, expected, allowCompleted, false);
}

/** Historical ownership is never an execution or delivery grant. */
export function ownsHistory(store: Store, taskId: string, expected: Owner): boolean {
  return !!binding(store, taskId, expected, true, true);
}

function binding(store: Store, taskId: string, expected: Owner, allowCompleted: boolean, history: boolean) {
  try {
    return store.transaction((): SuperAgentExistingWorkRef | undefined => {
      const returns = store.returns;
      const eventId = returns?.rootEventId(taskId);
      const stop = returns?.inbox?.controls?.withdrawn(taskId);
      if (!returns || !eventId || !privateTask(taskId) || (stop && (!history || !stop.cancelId))) return;
      const task = store.getTask(taskId), event = store.getEventById(eventId);
      const origin = returns.origin(eventId), owner = returns.destination(taskId);
      const { source, principalId, revision, agentPlugin } = expected;
      if (!task || task.taskId !== taskId || task.pluginName !== agentPlugin || task.phase !== "execute" ||
          !origin || origin.rootTaskId !== taskId || origin.commandPlugin !== undefined ||
          origin.source !== source || origin.principalId !== principalId || origin.revision !== revision ||
          origin.agentPlugin !== agentPlugin || owner?.agentPlugin !== agentPlugin || !sameOrigin(origin, owner) ||
          !event || event.source !== source || event.eventId !== eventId || event.taskId !== taskId ||
          event.kind !== "super_agent.request" || event.routingStatus !== "ROUTED" || event.groupKey || task.groupKey ||
          !event.subscriptionKey || !returns.uncontested?.(taskId, event.subscriptionKey, stop?.cancelId) ||
          store.listSubscriptionsByTask(taskId).length !== 2) return;

      const context = JSON.parse(task.contextJson);
      const { agent } = context;
      const route = JSON.parse(event.payloadJson).route;
      if (route.ownership !== "router" || route.durable !== true || route.isBot !== false ||
          route.taskId !== undefined || route.name !== agentPlugin || route.revision !== revision ||
          !isDeepStrictEqual(route, agent.route) || agent.version !== task.inputVersion ||
          agent.request !== event.rawText || !route.policyRevision || !route.scope ||
          !Number.isSafeInteger(task.inputVersion) || task.inputVersion < 1 ||
          (task.inputVersion === 1 && agent.input !== agent.request) ||
          !isDeepStrictEqual(JSON.parse(task.requiredResourcesJson), [route.execution ?? agentPlugin]) ||
          !isDeepStrictEqual(JSON.parse(task.authScopeJson), { mode: "read_only", allowedResources: [route.scope],
            allowedActions: [], forbiddenActions: [] })) return;
      const entry = returns.inbox?.read(source, route.localWorkKey);
      if (stop && (stop.taskId !== taskId || stop.root !== route.localWorkKey || stop.revision !== revision ||
          stop.policyRevision !== route.policyRevision ||
          (stop.input.kind !== "withdraw" && !(stop.input.kind === "correction" && stop.input.replyTo === stop.root &&
            readerRevision(agent.progressRevision))) ||
          stop.inputVersion !== task.inputVersion || stop.input.conversationRef !== origin.conversationRef ||
          stop.input.principal.actorId !== principalId || !stop.input.principal.verified || stop.input.principal.isBot)) return;
      if (!entry || entry.name !== agentPlugin || entry.revision !== revision || entry.policyRevision !== route.policyRevision ||
          (entry.state === "submitting" ? entry.taskId !== undefined : entry.state !== "routed" || entry.taskId !== taskId)) return;
      const { message, identity } = entry;
      if (message.kind !== "request" || message.id !== route.localWorkKey || message.conversationRef !== origin.conversationRef ||
          message.principal.verified !== true || message.principal.isBot || message.principal.actorId !== principalId ||
          message.occurredAt !== event.occurredAt || (entry.combined ?? message.text) !== event.rawText ||
          identity.selfActorId === principalId || identity.eventSource !== source) return;
      if (message.inReplyTo) {
        const first = entry.clarificationId && returns.inbox?.read(source, entry.clarificationId);
        if (!first || first.state !== "closed" || first.turn?.state !== "sent" ||
            first.turn.proposal.kind !== "clarify" || first.message.principal.isBot) return;
      }
      const keys = deriveSuperAgentScopedKeys({ source: identity, localThreadId: origin.conversationRef, localEventId: message.id });
      if (keys.threadKey !== route.threadKey || keys.relationKey !== route.relationKey ||
          scopedKey(origin, keys.relationKey) !== event.subscriptionKey || deriveReturnEventId(origin, keys.eventId) !== eventId ||
          deriveReturnEventId(origin, keys.dedupKey) !== event.dedupKey ||
          store.getEventByDedupKey(event.dedupKey)?.eventId !== eventId ||
          store.getEventByDedupKey(eventId) || store.getEventById(event.dedupKey)) return;

      const terminal = task.status === "COMPLETED";
      const policy = store.getTaskReworkPolicy(taskId);
      if (agent.repair ? !route.surface || !policy?.followUpBinding || policy.affinity !== "none" || policy.maxReworks !== 1
        : policy || context.reworkPlan) return;
      if ((terminal && !allowCompleted) || task.approvalGateJson || context.__requiresVerification === false ||
          !isDeepStrictEqual(JSON.parse(task.revokedActionsJson ?? "[]"), []) ||
          !isDeepStrictEqual(JSON.parse(task.approvedKeysJson ?? "[]"), []) ||
          store.goalOwners?.getBinding(taskId) || store.getChildSlot(taskId) || store.getTaskChildPlanLimits(taskId) ||
          store.continuation?.getContinuationPolicy(taskId) || store.eventTriage?.getCycleByTaskId(taskId) ||
          store.monetaryBudget?.getLatestAuthorization(taskId) || store.capabilityGrants?.list(taskId).length ||
          store.getTaskReworkBinding(taskId) ||
          !consistentAttempt(store, task, route, agent.previous, history)) return;
      if (agent.memory && (route.surface ? !completeOriginals(store, task) :
          original(store, task, 1).input !== agent.request || original(store, task, task.inputVersion).input !== agent.input)) return;
      return { taskId, localWorkKey: message.id, status: terminal ? "terminal" : "open", ownedByPrincipal: true,
        mandatePolicyRevision: entry.policyRevision, mandateScope: route.scope };
    });
  } catch { return; }
}
