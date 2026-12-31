import { randomUUID } from "node:crypto";
import type { Job } from "./dispatch-gate.js";
import type { Store } from "./store.js";

export type ProgressUpdate = {
  phase?: string;
  milestone?: string;
  /** A stable category on failure, null on success. Heartbeats leave the streak unchanged. */
  failure?: string | null;
};
export type WatchdogOptions = { idleMs?: number; totalMs?: number; maxConsecutiveFailures?: number };
const defaults = { idleMs: 600_000, totalMs: 3_600_000, maxConsecutiveFailures: 3 };
const observers = new WeakMap<AbortSignal, (update: ProgressUpdate) => void>();
export function observingWorker(signal: AbortSignal) { return observers.has(signal); }
export function detachWorker(signal: AbortSignal) { observers.delete(signal); }

// The original turn signal binds reports to one attempt, even across same-job revisions.
export function reportWorkerProgress(signal: AbortSignal | undefined, update: ProgressUpdate = {}) {
  if (signal && !signal.aborted) observers.get(signal)?.(update);
}

export function oneLine(value: string, limit = 100) {
  return [...value.replace(/[\s\p{Cc}\p{Cf}]+/gu, " ").trim()
    .replace(/(?:https?:\/\/|\/mcp\/)\S+|(?:bearer|token|password|secret|api[_-]?key)[ :=]+\S+|[\w-]{32,}/gi, "[redacted]")]
    .slice(0, limit).join("");
}

type Slot = {
  job: Pick<Job, "id" | "seq" | "threadId">;
  phase: string; milestones: string[]; started: number; activity: number; saved: number;
  failure?: string; count: number; limits: typeof defaults;
  remote?: { remoteState: string; summary: string };
  alarm?: NodeJS.Timeout; flush?: NodeJS.Timeout; notice?: NodeJS.Timeout;
  expire: (reason: string) => void; announce: boolean; announced?: string;
};

export class WorkerMonitor {
  private readonly boot = randomUUID();
  private live = new Map<string, Slot>();
  private quiet = new Map<string, number>();
  send?: (thread: string, text: string) => void;

  constructor(private store: Store) {
    store.db.exec("CREATE TABLE IF NOT EXISTS worker_progress(" +
      "job_id TEXT PRIMARY KEY, seq INTEGER NOT NULL, boot_id TEXT, phase TEXT NOT NULL, milestones TEXT NOT NULL," +
      "started_at INTEGER NOT NULL, last_activity INTEGER NOT NULL, remote TEXT)");
  }

  private saved(job: Job) {
    return this.store.db.prepare("SELECT * FROM worker_progress WHERE job_id=? AND seq=?").get(job.id, job.seq) as
      { boot_id: string | null; phase: string; started_at: number; last_activity: number; milestones: string; remote?: string } | undefined;
  }

  abandoned(job: Job) {
    const saved = this.saved(job);
    // A clean stop explicitly released ownership. An unclaimed legacy row has no such guarantee.
    return !saved || (saved.boot_id !== null && saved.boot_id !== this.boot);
  }

  watch(job: Job, options: { watchdog?: WatchdogOptions; announceProgress?: boolean }, signal: AbortSignal,
    expire: Slot["expire"]) {
    const { id, seq, threadId } = job;
    let slot = this.live.get(id);
    if (!slot || slot.job.seq !== seq) {
      if (slot) this.drop(slot);
      const saved = this.saved(job);
      const now = Date.now();
      const pause = saved && saved.boot_id === null && saved.phase !== "remote" ? now - saved.last_activity : 0;
      slot = { job: { id, seq, threadId }, phase: job.state, milestones: saved ? JSON.parse(saved.milestones) : [],
        started: (saved?.started_at ?? now) + pause, activity: (saved?.last_activity ?? now) + pause, saved: now,
        remote: saved?.remote ? JSON.parse(saved.remote) : undefined, count: 0,
        limits: { ...defaults, ...options.watchdog }, expire, announce: !!options.announceProgress };
      this.live.set(id, slot);
      this.save(slot);
      this.arm(slot);
      this.scheduleNotice(slot);
    }
    const current = slot;
    observers.set(signal, update => {
      if (this.live.get(id) === current) this.update(current, update);
    });
  }

  private save(slot: Slot, owner: string | null = this.boot) {
    clearTimeout(slot.flush);
    slot.flush = undefined;
    slot.saved = Date.now();
    this.store.db.prepare(`INSERT INTO worker_progress VALUES (?,?,?,?,?,?,?,?)
      ON CONFLICT(job_id) DO UPDATE SET seq=excluded.seq, boot_id=excluded.boot_id, phase=excluded.phase,
      milestones=excluded.milestones, started_at=excluded.started_at, last_activity=excluded.last_activity,
      remote=excluded.remote WHERE worker_progress.seq <= excluded.seq`)
      .run(slot.job.id, slot.job.seq, owner, slot.phase, JSON.stringify(slot.milestones),
        slot.started, slot.activity, slot.remote ? JSON.stringify(slot.remote) : null);
  }

  private arm(slot: Slot) {
    clearTimeout(slot.alarm);
    const { idleMs, totalMs } = slot.limits;
    const deadline = Math.min(slot.activity + idleMs, slot.started + totalMs);
    slot.alarm = setTimeout(() => {
      if (this.live.get(slot.job.id) !== slot) return;
      if (Date.now() >= slot.started + totalMs) slot.expire("total_timeout");
      else if (Date.now() >= slot.activity + idleMs) slot.expire("idle_timeout");
      else this.arm(slot);
    }, Math.max(0, deadline - Date.now())).unref();
  }

  private update(slot: Slot, { phase, milestone, failure }: ProgressUpdate) {
    const next = phase && oneLine(phase, 48);
    const changed = !!next && next !== slot.phase;
    if (changed) slot.phase = next;
    const note = milestone && oneLine(milestone);
    if (note) slot.milestones = [...slot.milestones, note].slice(-5);
    if (failure !== undefined) {
      slot.count = failure ? (failure === slot.failure ? slot.count + 1 : 1) : 0;
      slot.failure = failure ?? undefined;
      if (slot.count >= slot.limits.maxConsecutiveFailures) return slot.expire("repeated_failure");
    }
    // Heartbeats can arrive per token. The existing alarm rechecks the updated deadline.
    slot.activity = Date.now();
    const due = slot.saved + 10_000 - slot.activity;
    if (changed || due <= 0) this.save(slot);
    else slot.flush ??= setTimeout(() => this.save(slot), due).unref();
    if (changed) this.scheduleNotice(slot);
  }

  remote(job: Job, state: string, text?: string) {
    const slot = this.live.get(job.id);
    if (!slot || slot.job.seq !== job.seq) return;
    const summary = oneLine(text ?? "") || state;
    slot.count = 0;
    if (slot.remote?.remoteState === state && slot.remote.summary === summary) return;
    slot.remote = { remoteState: state, summary };
    this.update(slot, { phase: "remote", milestone: summary });
  }

  summary(job: Job) {
    const slot = this.live.get(job.id);
    if (!slot || slot.job.seq !== job.seq) return { phase: job.state, summary: job.state };
    const phase = slot.phase;
    if (job.state === "remote" && slot.remote) return { phase, ...slot.remote };
    return { phase, summary: [phase, slot.milestones.at(-1)].filter(Boolean).join(" · ") };
  }

  private scheduleNotice(slot: Slot) {
    if (!slot.announce || !this.send || slot.notice) return;
    slot.notice = setTimeout(() => {
      slot.notice = undefined;
      const { id, seq, threadId } = slot.job;
      if (this.live.get(id) !== slot || (this.quiet.get(threadId) ?? 0) > Date.now()) return;
      const state = this.store.db.prepare("SELECT state FROM worker_jobs WHERE id=? AND seq=?").pluck().get(id, seq);
      if (slot.announced === state || !["running", "remote", "collecting", "verifying"].includes(String(state))) return;
      slot.announced = String(state);
      this.quiet.set(threadId, Date.now() + 30_000);
      this.send?.(threadId, "Worker " + id.slice(0, 8) + " · " + state);
    }, 2000).unref();
  }

  private drop(slot: Slot) {
    this.live.delete(slot.job.id);
    clearTimeout(slot.flush);
    clearTimeout(slot.alarm);
    clearTimeout(slot.notice);
  }

  end(job: Job, phase: string) {
    const slot = this.live.get(job.id);
    if (!slot) {
      this.store.db.prepare("UPDATE worker_progress SET phase=?,boot_id=NULL WHERE job_id=? AND seq=?")
        .run(phase, job.id, job.seq);
      return;
    }
    if (slot.job.seq !== job.seq) return;
    this.drop(slot);
    slot.phase = phase;
    slot.activity = Date.now();
    this.save(slot, null);
  }

  stop() {
    this.send = undefined;
    this.quiet.clear();
    for (const slot of this.live.values()) {
      this.drop(slot);
      if (slot.phase !== "remote") slot.activity = Date.now();
      this.save(slot, null);
    }
  }
}
