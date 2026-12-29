import { createHash } from "node:crypto";
import { z } from "zod";

const id = z.string().min(1).max(256).refine(s => s.trim() === s);
const count = z.number().int().safe().nonnegative();
const positive = count.positive();
const time = z.string().max(32).datetime().nullable();
const health = z.object({ ok: z.literal(true), serverInstanceId: id, observedAtMs: count });
const detail = z.object({
  authorized: z.literal(true), scope: id, serverInstanceId: id, observedAtMs: count,
  task: z.object({
    taskId: id, activeAttemptId: id.nullable(), inputVersion: positive, phase: id, status: id,
  }),
  waitingFor: z.enum(["observation", "capacity", "reconfirmation"]).optional(),
  pendingTransfer: z.literal(true).optional(),
  pendingInput: z.boolean(), paused: z.boolean().optional(),
  attempt: z.object({
    taskId: id, attemptId: id, acceptedInputVersion: count, phase: id, status: id,
    lastHeartbeatAt: time, lastProgressAt: time, lastCheckpointId: id.nullable(),
  }).nullable(),
  units: count.nullable(),
});
const digest = z.string().length(64).regex(/^[a-f0-9]+$/);
const checkpoint = z.object({
  schema: z.literal(1), binding: digest, observedAtMs: count, sinceMs: count,
  heartbeatMs: count, reportMs: count.nullable(), checkpointHash: digest.nullable(), units: count,
}).readonly();

export type ProgressHealth = z.infer<typeof health>;
/** A fresh authorized projection. units is a host-confirmed cumulative measure for
 * this exact execution and input, or null when independent evidence is missing. */
export type ProgressDetail = z.infer<typeof detail>;
/** Caller-owned JSON. Persist the returned value, including null on loss of continuity. */
export type ProgressCheckpoint = z.infer<typeof checkpoint>;

export interface ProgressAssessmentView {
  readonly elapsedMs: number;
  readonly intervalMs: number;
  readonly checkpoint: "same" | "changed" | "absent";
  readonly reportAdvanced: boolean;
}
export type ProgressFocus = "reporting" | "evidence" | "unknown";

type Read<T> = (signal: AbortSignal) => T | null | Promise<T | null>;
export interface ProgressObserverOptions {
  readonly scope: string;
  readonly taskId: string;
  readonly intervalMs: number;
  readonly heartbeatMaxAgeMs: number;
  readonly maxReadAgeMs?: number;
  readonly timeoutMs?: number;
  readonly now?: () => number;
  readonly previous?: ProgressCheckpoint | null;
  readonly readHealth: Read<ProgressHealth>;
  readonly readDetail: Read<ProgressDetail>;
  /** One optional advisory classification on entry to review. Never receives identifiers or text. */
  readonly assess?: (view: ProgressAssessmentView, signal: AbortSignal) => ProgressFocus | Promise<ProgressFocus>;
}

export interface ProgressObservation {
  readonly router: "reachable" | "unavailable" | "unknown";
  readonly activity: "running" | "waiting_input" | "waiting_observation" | "waiting_reconfirmation" | "waiting_capacity" | "paused" | "cancelling" | "inactive" | "unknown";
  readonly heartbeat: "recent" | "overdue" | "unknown";
  readonly progress: "first" | "unchanged" | "advanced" | "unknown";
  readonly checkpoint: ProgressAssessmentView["checkpoint"] | "unknown";
  readonly reportAdvanced: boolean | null;
  readonly elapsedMs: number | null;
  readonly transition: "first" | "unchanged" | "advanced" | "review" | "recovered" | "unknown";
  readonly nextStep: "observe" | "wait" | "inspect_work" | "check_router" | "none";
  readonly focus: ProgressFocus;
  readonly state: ProgressCheckpoint | null;
}

const hash = (values: unknown[]) => createHash("sha256").update(JSON.stringify(values)).digest("hex");
const unknown = (router: ProgressObservation["router"]): ProgressObservation => ({
  router, activity: "unknown", heartbeat: "unknown", progress: "unknown", checkpoint: "unknown",
  reportAdvanced: null, elapsedMs: null, transition: "unknown",
  nextStep: router === "unavailable" ? "check_router" : "none", focus: "unknown", state: null,
});

// Limit every host await, including promises that ignore cancellation. Discard late
// synchronous answers too. An in-process host must still avoid blocking the event loop.
async function bounded<T>(read: Read<T>, ms: number): Promise<T | null> {
  const controller = new AbortController();
  const start = performance.now();
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    const limit = new Promise<null>(resolve => { timer = setTimeout(() => resolve(null), ms); });
    const result = await Promise.race([limit, read(controller.signal)]);
    return performance.now() - start < ms ? result : null;
  } catch {
    return null;
  } finally {
    clearTimeout(timer);
    controller.abort();
  }
}

type Limits = Pick<ProgressObserverOptions, "scope" | "taskId" | "intervalMs" | "heartbeatMaxAgeMs">;

export function compare(d: ProgressDetail, now: number, opts: Limits, previous?: ProgressCheckpoint): ProgressObservation {
  const { task, attempt, observedAtMs, units } = d;
  const base = unknown("reachable");
  if (["CANCELLED", "COMPLETED", "FAILED", "VERIFYING", "OPEN", "DISPATCHING"].includes(task.status)) {
    return { ...base, activity: "inactive" };
  }
  if (!attempt || task.activeAttemptId !== attempt.attemptId || task.taskId !== attempt.taskId ||
      task.phase !== attempt.phase) return base;
  if (d.pendingTransfer || d.waitingFor === "reconfirmation") {
    if (!d.pendingTransfer || !d.waitingFor || d.pendingInput || task.status !== "RUNNING" ||
        attempt.status !== "DISPATCHING" || attempt.acceptedInputVersion !== 0) return base;
    if (d.waitingFor === "reconfirmation") return { ...base, activity: "waiting_reconfirmation", nextStep: "inspect_work" };
    return { ...base, activity: d.waitingFor === "observation" ? "waiting_observation" : "waiting_capacity", nextStep: "wait" };
  }
  if (d.waitingFor && !d.pendingInput && task.status === "RUNNING" && attempt.status === "RUNNING" &&
      attempt.acceptedInputVersion > 0 && attempt.acceptedInputVersion <= task.inputVersion) {
    return { ...base, activity: d.waitingFor === "observation" ? "waiting_observation" : "waiting_capacity", nextStep: "wait" };
  }
  if (attempt.acceptedInputVersion !== task.inputVersion) return base;
  if (attempt.status === "CANCEL_REQUESTED") return { ...base, activity: "cancelling", nextStep: "wait" };
  if (![task.status, attempt.status].every(s => s === "RUNNING" || s === "WAITING_INPUT")) return base;

  const heartbeatMs = attempt.lastHeartbeatAt === null ? null : Date.parse(attempt.lastHeartbeatAt);
  const reportMs = attempt.lastProgressAt === null ? null : Date.parse(attempt.lastProgressAt);
  const heartbeat = heartbeatMs === null || heartbeatMs > now ? "unknown" :
    now - heartbeatMs > opts.heartbeatMaxAgeMs ? "overdue" : "recent";
  if (d.pendingInput || task.status === "WAITING_INPUT" || attempt.status === "WAITING_INPUT") {
    return { ...base, heartbeat, activity: "waiting_input", nextStep: "wait" };
  }
  if (d.paused) return { ...base, heartbeat, activity: "paused", nextStep: "wait" };
  const running: ProgressObservation = { ...base, activity: "running", heartbeat, nextStep: "observe" };
  if (units === null || heartbeat !== "recent" || heartbeatMs === null ||
      (reportMs !== null && reportMs > now)) return running;

  const binding = hash([d.scope, d.serverInstanceId, task.taskId, task.phase, attempt.attemptId,
    task.inputVersion, opts.intervalMs, opts.heartbeatMaxAgeMs]);
  const prior = previous?.binding === binding ? previous : undefined;
  const checkpointHash = attempt.lastCheckpointId === null ? null : hash([attempt.lastCheckpointId]);
  if (prior && (prior.sinceMs > prior.observedAtMs || observedAtMs < prior.observedAtMs ||
      units < prior.units || heartbeatMs < prior.heartbeatMs ||
      (prior.reportMs !== null && (reportMs === null || reportMs < prior.reportMs)))) return running;

  // Only independently confirmed work resets the observation window. Checkpoint
  // churn and the Router's lastProgressAt are separate, descriptive facts.
  const progress = !prior ? "first" : units > prior.units ? "advanced" : "unchanged";
  const sinceMs = prior && progress === "unchanged" ? prior.sinceMs : observedAtMs;
  const elapsedMs = observedAtMs - sinceMs;
  const review = elapsedMs >= opts.intervalMs;
  const wasReview = prior && prior.observedAtMs - prior.sinceMs >= opts.intervalMs;
  return {
    ...running, progress, elapsedMs,
    checkpoint: !prior ? "unknown" : !checkpointHash && !prior.checkpointHash ? "absent" :
      checkpointHash === prior.checkpointHash ? "same" : "changed",
    reportAdvanced: prior ? reportMs !== null && (prior.reportMs === null || reportMs > prior.reportMs) : null,
    transition: review && !wasReview ? "review" : wasReview && progress === "advanced" ? "recovered" : progress,
    nextStep: review ? "inspect_work" : "observe",
    state: { schema: 1, binding, observedAtMs, sinceMs, heartbeatMs, reportMs, checkpointHash, units },
  };
}

/** One external observation. No scheduling, delivery, persistence or work controls. */
export async function observeTaskProgress(options: ProgressObserverOptions): Promise<ProgressObservation> {
  const { scope, taskId, intervalMs, heartbeatMaxAgeMs, timeoutMs = 1000, maxReadAgeMs = 5000,
    now = Date.now, readHealth, readDetail, assess } = options;
  if (!id.safeParse(scope).success || !id.safeParse(taskId).success ||
      ![intervalMs, heartbeatMaxAgeMs, timeoutMs, maxReadAgeMs].every(n => positive.safeParse(n).success) ||
      timeoutMs > 5000) throw new RangeError("Invalid observer scope, task or limits");
  const parsed = checkpoint.safeParse(options.previous);
  const previous = parsed.success ? parsed.data : undefined;
  const limits = { scope, taskId, intervalMs, heartbeatMaxAgeMs };

  async function sample(after = 0): Promise<ProgressObservation> {
    const raw = await bounded(readHealth, timeoutMs);
    if (raw === null) return unknown("unavailable");
    const h = health.safeParse(raw);
    const fresh = (at: number, t: number) =>
      Number.isSafeInteger(t) && at >= after && at <= t && t - at <= maxReadAgeMs;
    if (!h.success || !fresh(h.data.observedAtMs, now())) return unknown("unknown");
    const result = detail.safeParse(await bounded(readDetail, timeoutMs));
    const t = now();
    if (!fresh(h.data.observedAtMs, t)) return unknown("unknown");
    if (!result.success || !fresh(result.data.observedAtMs, t) ||
        result.data.serverInstanceId !== h.data.serverInstanceId ||
        result.data.scope !== scope || result.data.task.taskId !== taskId) return unknown("reachable");
    return compare(result.data, t, limits, previous);
  }

  const first = await sample();
  if (!assess || first.transition !== "review" || !first.state || first.checkpoint === "unknown" ||
      first.reportAdvanced === null || first.elapsedMs === null) return first;
  const view = Object.freeze({ intervalMs, elapsedMs: first.elapsedMs,
    checkpoint: first.checkpoint, reportAdvanced: first.reportAdvanced });
  const focus = await bounded(signal => assess(view, signal), timeoutMs);
  // Always check permission and current evidence again, even on a failed assessment.
  const current = await sample(now());
  if (current.transition !== "review" || current.state?.binding !== first.state.binding ||
      current.state.checkpointHash !== first.state.checkpointHash || current.state.reportMs !== first.state.reportMs ||
      (focus !== "reporting" && focus !== "evidence")) return current;
  return { ...current, focus };
}
