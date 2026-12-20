import type { NotificationDecisionContext, NotificationPolicy, NotificationSignalKind } from "./types.js";

const response: Partial<Record<NotificationSignalKind, { recommendation: string; actions: readonly string[] }>> = {
  dispatch_blocked: {
    recommendation: "Review the worker requirements or environment before retrying.",
    actions: ["inspect_dispatch", "adjust_worker_requirements", "retry_task"],
  },
  unknown_execution: {
    recommendation: "Confirm the execution outcome before considering another run.",
    actions: ["inspect_execution", "reconcile_attempt"],
  },
  failed_execution: {
    recommendation: "Inspect the attempt error and decide whether to retry or revise the goal.",
    actions: ["inspect_attempt", "retry_task"],
  },
  cancel_unsupported: {
    recommendation: "Confirm that the execution stopped before changing its assignment.",
    actions: ["inspect_execution", "reconcile_attempt"],
  },
  progress_stall: {
    recommendation: "Check whether the worker is blocked or needs more time.",
    actions: ["inspect_attempt", "wait_for_progress"],
  },
};

const priority: NotificationSignalKind[] = [
  "dispatch_blocked", "unknown_execution", "failed_execution", "cancel_unsupported", "progress_stall",
];

/** Optional SDK default. A grace period follows detection, not the last heartbeat. */
export function createActionableNotificationPolicy(options: { graceMs?: number; stallGraceMs?: number } = {}): NotificationPolicy {
  const graceMs = options.graceMs ?? 15_000;
  const stallGraceMs = options.stallGraceMs ?? 30_000;
  if (![graceMs, stallGraceMs].every((ms) => Number.isFinite(ms) && ms >= 0)) {
    throw new RangeError("notification grace periods must be finite and nonnegative");
  }
  return {
    name: "actionable-notifications",
    decide(context: NotificationDecisionContext) {
      const signal = priority.flatMap((kind) => context.signals.filter((entry) => entry.kind === kind))[0];
      if (!signal) return { action: "silent" };
      const grace = signal.kind === "progress_stall" ? stallGraceMs : signal.kind === "dispatch_blocked" ? 0 : graceMs;
      if (Date.parse(context.now) - Date.parse(signal.observedAt) < grace) return { action: "aggregate" };
      return { action: "escalate", reason: signal.summary, ...response[signal.kind] };
    },
  };
}
