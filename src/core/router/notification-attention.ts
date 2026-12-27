import { createActionableNotificationPolicy } from "../../sdk/index.js";
import type {
  NotificationDecision, NotificationDecisionContext, NotificationPayload, NotificationSignal, NotificationSignalKind,
} from "../../sdk/index.js";
import type { PluginRegistry } from "../plugins/registry.js";
import type { NotificationIncident, NotificationRecord, Store, TaskRecord } from "../store/types.js";

const defaultPolicy = createActionableNotificationPolicy();
const severity: Record<NotificationSignalKind, number> = {
  diagnostic: 0, progress_stall: 1, cancel_unsupported: 2, failed_execution: 3,
  unknown_execution: 4, dispatch_blocked: 5,
};
const highestSeverity = (signals: NotificationSignal[]) =>
  signals.reduce((current, signal) => Math.max(current, severity[signal.kind]), 0);
const noticeKey = (incidentId: string, stage: "escalated" | "updated" | "recovered") => `attention:${incidentId}:${stage}`;
type SignalState = "current" | "recovering" | "recovered" | "obsolete";

function matchesBinding(row: { inputVersion: number; phase: string }, task: TaskRecord) {
  return row.inputVersion === task.inputVersion && row.phase === task.phase;
}

function signalKind(row: NotificationRecord): NotificationSignalKind {
  const prefix = row.idempotencyKey.split(":", 1)[0];
  if (row.kind === "unknown_state") return "unknown_execution";
  if (prefix === "progress_stall") return "progress_stall";
  if (prefix === "dispatch_blocked") return "dispatch_blocked";
  if (prefix === "cancel_unsupported") return "cancel_unsupported";
  if (prefix === "anomaly") return "failed_execution";
  return "diagnostic";
}

function signalState(store: Store, row: NotificationRecord, task: TaskRecord): SignalState {
  if (row.kind === "stale_result" || !row.binding || !matchesBinding(row.binding, task) || task.status === "CANCELLED") return "obsolete";
  const signal = signalKind(row);
  const att = row.attemptId ? store.getAttempt(row.attemptId) : undefined;
  // Cancellation is not a progress stall: subsequent progress can confirm that
  // an execution is still running, not that the requested stop succeeded.
  // Resolve this signal by the exact current attempt before generic recovery.
  if (signal === "cancel_unsupported") {
    return task.status !== "COMPLETED" && task.status !== "FAILED" &&
      task.activeAttemptId === row.attemptId && att?.taskId === task.taskId &&
      att.status === "CANCEL_REQUESTED" ? "current" : "obsolete";
  }
  if (task.status === "COMPLETED") return "recovered";
  const active = task.activeAttemptId ? store.getAttempt(task.activeAttemptId) : undefined;
  if (signal === "progress_stall" && att?.lastProgressAt &&
      row.idempotencyKey !== `progress_stall:${att.attemptId}:${att.lastProgressAt}`) return "recovered";
  if (active?.lastProgressAt && active.lastProgressAt > row.createdAt) return "recovered";
  switch (signal) {
    case "progress_stall":
      if (task.status === "RUNNING" && active?.attemptId === row.attemptId) return "current";
      break;
    case "unknown_execution":
      if (task.status === "UNKNOWN" && active?.attemptId === row.attemptId) return "current";
      break;
    case "failed_execution":
      if (task.status === "FAILED" && att?.status === "FAILED") return "current";
      break;
    case "dispatch_blocked": {
      const req = task.pendingInputRequestJson ? JSON.parse(task.pendingInputRequestJson) as { attemptId?: string; kind?: string } : undefined;
      if (task.status === "WAITING_INPUT" && req?.kind === "decision" && req.attemptId === row.attemptId) return "current";
      break;
    }
    case "diagnostic":
      return "current";
  }
  if (["OPEN", "DISPATCHING", "RUNNING", "NEEDS_RECONCILE", "VERIFYING"].includes(task.status)) return "recovering";
  return "obsolete";
}

function signals(store: Store, incident: NotificationIncident, task: TaskRecord) {
  const current: NotificationSignal[] = [];
  let recovering = false;
  let recovered = false;
  for (const key of incident.diagnosticKeys) {
    const row = store.getNotificationByIdempotencyKey(key);
    if (!row) continue;
    const state = signalState(store, row, task);
    if (state === "recovering") recovering = true;
    if (state === "recovered") recovered = true;
    if (state === "current") current.push({
      id: row.idempotencyKey,
      kind: signalKind(row),
      summary: row.summary,
      observedAt: row.createdAt,
    });
  }
  return { current, recovering, recovered };
}

function suppressPending(store: Store, key: string, now: string) {
  const notice = store.getNotificationByIdempotencyKey(key);
  if (notice?.status === "pending") store.updateNotificationStatus(notice.notificationId, "suppressed", now);
}

function enqueue(store: Store, task: TaskRecord, payload: NotificationPayload, now: string) {
  store.insertNotification({
    notificationId: payload.idempotencyKey,
    idempotencyKey: payload.idempotencyKey,
    taskId: task.taskId,
    attemptId: null,
    kind: payload.kind,
    summary: payload.summary,
    payloadJson: JSON.stringify(payload),
    status: "pending",
    createdAt: now,
    updatedAt: now,
  });
}

/** Promotes raw diagnostics into a case-scoped outbox. No plugin is allowed to generate commands here. */
export function prepareNotificationAttention(
  store: Store, plugins: PluginRegistry, now: string, sending: ReadonlySet<string>,
): void {
  const incidents = store.notificationIncidents;
  if (!incidents) return;
  const policiesEnabled = plugins.hasNotificationPolicies();
  store.transaction(() => {
    const active = new Map(incidents.listActive().map((i) => [i.taskId, i]));
    for (const row of store.listPendingNotifications()) {
      // Existing, unbound outbox entries (including approval and delivery) are never coalesced.
      if (!row.binding) continue;
      const task = store.getTask(row.taskId);
      const state = task ? signalState(store, row, task) : "obsolete";
      store.updateNotificationStatus(row.notificationId, "suppressed", now);
      if (!policiesEnabled || !task || state === "obsolete" || state === "recovered") continue;
      let incident = active.get(task.taskId);
      if (incident && !matchesBinding(incident, task)) {
        suppressPending(store, noticeKey(incident.incidentId, "escalated"), now);
        suppressPending(store, noticeKey(incident.incidentId, "updated"), now);
        incidents.close(incident.incidentId);
        incident = undefined;
      }
      if (!incident) {
        incident = {
          incidentId: row.notificationId,
          taskId: task.taskId,
          phase: task.phase,
          inputVersion: task.inputVersion,
          firstObservedAt: row.createdAt,
          diagnosticKeys: [],
        };
        active.set(task.taskId, incident);
      }
      incident.diagnosticKeys.push(row.idempotencyKey);
      incidents.save(incident);
    }

    for (const incident of active.values()) {
      const task = store.getTask(incident.taskId);
      const escalationKey = noticeKey(incident.incidentId, "escalated");
      const escalation = store.getNotificationByIdempotencyKey(escalationKey);
      const updateKey = noticeKey(incident.incidentId, "updated");
      const update = store.getNotificationByIdempotencyKey(updateKey);
      if ((escalation && sending.has(escalation.notificationId)) || (update && sending.has(update.notificationId))) continue;
      if (!task || !matchesBinding(incident, task)) {
        suppressPending(store, escalationKey, now);
        suppressPending(store, updateKey, now);
        incidents.close(incident.incidentId);
        continue;
      }
      // Keep old case correlation stable even if a configuration temporarily has no policy.
      const state = signals(store, incident, task);
      if (!state.current.length && !state.recovering) {
        suppressPending(store, escalationKey, now);
        suppressPending(store, updateKey, now);
        const delivered = escalation ? incidents.deliveredTo(escalation.notificationId) : [];
        if (state.recovered && ["RUNNING", "COMPLETED"].includes(task.status) && delivered.length) {
          enqueue(store, task, {
            idempotencyKey: noticeKey(incident.incidentId, "recovered"),
            taskId: task.taskId,
            kind: "anomaly",
            summary: `${task.title}: progress or completion confirmed`,
            attention: { incidentId: incident.incidentId, stage: "recovered" },
            details: { inputVersion: task.inputVersion, phase: task.phase, status: task.status, deliveredTo: delivered },
          }, now);
        }
        incidents.close(incident.incidentId);
        continue;
      }
      if (!state.current.length || !policiesEnabled) continue;
      const existing = escalation ? JSON.parse(escalation.payloadJson) as NotificationPayload : undefined;
      const decision = decide(plugins, task, incident, state.current, now);
      if (decision?.action !== "escalate") continue;
      const rationale = rationaleFor(decision, state.current);
      const signalSeverity = highestSeverity(state.current);
      const notified = escalation ? incidents.deliveredTo(escalation.notificationId) : [];
      const sentSeverity = typeof existing?.details?.signalSeverity === "number" ? existing.details.signalSeverity : 0;
      const shouldUpdate = !update && notified.length > 0 && signalSeverity > sentSeverity;
      const currentUpdate = update ? JSON.parse(update.payloadJson) as NotificationPayload : undefined;
      const canRefreshEscalation = !escalation || (escalation.status === "pending" &&
        (!existing || !isCurrentSnapshot(existing, task, state.current, rationale)));
      const updateBaseline = typeof currentUpdate?.details?.worsenedFrom === "number" ? currentUpdate.details.worsenedFrom : sentSeverity;
      const canRefreshUpdate = !!update && update.status === "pending" && signalSeverity > updateBaseline &&
        !!currentUpdate && !isCurrentSnapshot(currentUpdate, task, state.current, rationale);
      if (!shouldUpdate && !canRefreshEscalation && !canRefreshUpdate) continue;
      const attempts = new Set(state.current.map((signal) => store.getNotificationByIdempotencyKey(signal.id)?.attemptId));
      const attemptedActions = store.listMessagesByTask(task.taskId)
        .filter((msg) => msg.direction === "outbound" && attempts.has(msg.attemptId) &&
          ["attempt.assign", "attempt.query", "attempt.cancel"].includes(msg.msgType))
        .slice(-8)
        .map(({ msgType, deliveryState, attemptId }) => ({ action: msgType, deliveryState, attemptId }));
      const payload: NotificationPayload = {
        idempotencyKey: escalationKey,
        taskId: task.taskId,
        kind: state.current.some((item) => item.kind === "unknown_execution") ? "unknown_state" : "anomaly",
        summary: `${task.title}: attention may be needed`,
        attention: { incidentId: incident.incidentId, stage: "escalated" },
        details: {
          inputVersion: task.inputVersion,
          phase: task.phase,
          status: task.status,
          ...rationale,
          diagnosticKeys: [...incident.diagnosticKeys],
          currentSignalIds: state.current.map((signal) => signal.id),
          signalSeverity,
          attemptedActions,
        },
      };
      if (canRefreshEscalation) {
        if (escalation) incidents.refreshPending(escalation.notificationId, payload.summary, JSON.stringify(payload), now);
        else enqueue(store, task, payload, now);
      }
      if (shouldUpdate || canRefreshUpdate) {
        const audience = currentUpdate?.details?.deliveredTo ?? notified;
        const updated: NotificationPayload = {
          ...payload,
          idempotencyKey: updateKey,
          summary: `${task.title}: the issue has worsened`,
          attention: { incidentId: incident.incidentId, stage: "updated" },
          details: { ...payload.details, deliveredTo: audience, worsenedFrom: updateBaseline },
        };
        if (update) incidents.refreshPending(update.notificationId, updated.summary, JSON.stringify(updated), now);
        else enqueue(store, task, updated, now);
      }
    }
  });
}

function decide(
  plugins: PluginRegistry, task: TaskRecord, incident: NotificationIncident, current: NotificationSignal[], now: string,
): NotificationDecision | undefined {
  if (!plugins.hasNotificationPolicies()) return undefined;
  const context: NotificationDecisionContext = {
    task: { taskId: task.taskId, inputVersion: task.inputVersion, phase: task.phase, status: task.status },
    now,
    firstObservedAt: incident.firstObservedAt,
    signals: current.map((signal) => ({ ...signal })),
  };
  try {
    return (plugins.matchNotificationPolicy(context) ?? defaultPolicy).decide(context);
  } catch {
    return defaultPolicy.decide(context);
  }
}

function rationaleFor(decision: NotificationDecision & { action: "escalate" }, current: NotificationSignal[]) {
  return {
    reason: decision.reason ?? current.at(-1)?.summary,
    recommendation: decision.recommendation ?? "Inspect the current task and its recorded diagnostics.",
    actions: decision.actions ?? ["inspect_task"],
  };
}

function isCurrentSnapshot(
  payload: NotificationPayload, task: TaskRecord, current: NotificationSignal[],
  rationale: ReturnType<typeof rationaleFor>,
): boolean {
  const ids = payload.details?.currentSignalIds;
  const actions = payload.details?.actions;
  return task.status === payload.details?.status && Array.isArray(ids) &&
    ids.length === current.length && current.every((signal, index) => ids[index] === signal.id) &&
    rationale.reason === payload.details?.reason && rationale.recommendation === payload.details?.recommendation &&
    Array.isArray(actions) && actions.length === rationale.actions.length &&
    rationale.actions.every((action, index) => action === actions[index]);
}

/** Recheck immediately before each external delivery, including restarted outbox delivery. */
export function attentionDeliverability(
  store: Store, plugins: PluginRegistry, payload: NotificationPayload, now: string,
): "send" | "hold" | "expired" {
  if (!payload.attention) return "send";
  const task = store.getTask(payload.taskId);
  if (!task || task.inputVersion !== payload.details?.inputVersion || task.phase !== payload.details?.phase || task.status === "CANCELLED") return "expired";
  const incident = store.notificationIncidents?.getActive(task.taskId);
  if (payload.attention.stage === "recovered") {
    return incident || !["RUNNING", "COMPLETED"].includes(task.status) ? "expired" : "send";
  }
  if (!incident || incident.incidentId !== payload.attention.incidentId) return "expired";
  const state = signals(store, incident, task);
  if (!state.current.length) return state.recovering ? "hold" : "expired";
  // A queued notice based on facts that cleared while delivery waited is not deliverable.
  // Keep it while the underlying case remains active so the next transaction can refresh it.
  const baseline = payload.details?.worsenedFrom;
  if (payload.attention.stage === "updated" && typeof baseline === "number" && highestSeverity(state.current) <= baseline) return "hold";
  const decision = decide(plugins, task, incident, state.current, now);
  return decision?.action === "escalate" &&
    isCurrentSnapshot(payload, task, state.current, rationaleFor(decision, state.current)) ? "send" : "hold";
}
