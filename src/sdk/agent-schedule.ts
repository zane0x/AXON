import { z } from "zod";
import { plain } from "./return-keys.js";

/** Shared timing contract for corrections on one private assignment. */
export interface AgentPlannerSchedule {
  /** Wait for this many milliseconds without another correction. */
  readonly quietMs: number;
  /** Maximum grouping delay measured from the first queued correction. */
  readonly maxWaitMs: number;
}

const delay = z.number().int().min(1).max(30_000);
const schema = z.object({ quietMs: delay, maxWaitMs: delay }).strict()
  .refine(s => s.quietMs <= s.maxWaitMs);

export function pinSchedule(value: AgentPlannerSchedule) {
  plain(value);
  return Object.freeze(schema.parse(value));
}

// Shared only by consecutive versions of one live execution. One wake-up,
// one replaceable start, no input history or authorization cached here.
export class PlannerSlot {
  private timer?: ReturnType<typeof setTimeout>;
  private queued?: { limit: number; due: number; start(): void };
  private deadline?: number;

  constructor(private readonly schedule: AgentPlannerSchedule, private readonly timeoutMs: number) {}

  get busy() { return this.deadline !== undefined; }

  correct(start: () => void) {
    const now = performance.now();
    const limit = this.queued?.limit ?? now + this.schedule.maxWaitMs;
    this.queued = { limit, due: Math.min(limit, now + this.schedule.quietMs), start };
    // More input can only move the existing wake-up later. Recheck then.
    if (!this.timer) this.arm();
  }

  private arm() {
    if (!this.queued) return;
    const remaining = Math.max(this.queued.due, this.deadline ?? 0) - performance.now();
    if (remaining > 0) {
      this.timer = setTimeout(() => {
        this.timer = undefined;
        this.arm();
      }, Math.ceil(remaining));
      return;
    }
    const { start } = this.queued;
    this.queued = undefined;
    // At the deadline the caller records uncertainty if the slot is busy.
    start();
  }

  // Measure the actual provider promise, outside the race with cancellation
  // and timeout. Only its own settlement releases the slot.
  async invoke<T>(call: () => T | Promise<T>): Promise<T> {
    if (this.busy) throw Error("Planner still pending");
    this.deadline = performance.now() + this.timeoutMs;
    try { return await call(); }
    finally {
      this.deadline = undefined;
      if (this.timer) {
        clearTimeout(this.timer);
        this.timer = undefined;
        this.arm();
      }
    }
  }

  cancel() {
    clearTimeout(this.timer);
    this.timer = undefined;
    this.queued = undefined;
  }
}
