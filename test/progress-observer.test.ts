import { describe, expect, it, vi } from "vitest";
import {
  observeTaskProgress, type ProgressAssessmentView, type ProgressCheckpoint, type ProgressDetail, type ProgressHealth,
  type ProgressObserverOptions,
} from "../src/sdk/index.js";

const start = 1_800_000_000_000;
const iso = (ms: number) => new Date(ms).toISOString();
function sample(offset = 0): ProgressDetail {
  const observedAtMs = start + offset;
  const task = { taskId: "private-task", inputVersion: 1, phase: "check", activeAttemptId: "private-attempt", status: "RUNNING" };
  return {
    authorized: true, observedAtMs, serverInstanceId: "private-epoch", scope: "private-scope",
    task, pendingInput: false, units: 0,
    attempt: {
      attemptId: task.activeAttemptId, taskId: task.taskId, phase: task.phase, status: task.status,
      acceptedInputVersion: 1, lastHeartbeatAt: iso(observedAtMs), lastProgressAt: iso(observedAtMs),
      lastCheckpointId: "private-checkpoint",
    },
  };
}

function options(d: ProgressDetail, previous?: ProgressCheckpoint | null): ProgressObserverOptions {
  const { scope, task: { taskId } } = d;
  return {
    scope, taskId, previous, intervalMs: 60_000, heartbeatMaxAgeMs: 15_000, timeoutMs: 100,
    now: () => d.observedAtMs,
    readHealth: (): ProgressHealth => ({ ok: true, observedAtMs: d.observedAtMs, serverInstanceId: d.serverInstanceId }),
    readDetail: () => d,
  };
}

const first = async () => (await observeTaskProgress(options(sample()))).state!;
const check = async (extra: Partial<ProgressObserverOptions>) =>
  observeTaskProgress({ ...options(sample(60_000), await first()), ...extra });

describe("external progress observation", () => {
  it("separates reporting, verified work and liveness across seven fresh reads and a JSON restart", async () => {
    let repeated = await first(), advancing = await first(), idle = await first();
    for (let i = 1; i <= 7; i++) {
      const d = sample(i * 10_000);
      const repeat = await observeTaskProgress(options(d, JSON.parse(JSON.stringify(repeated))));
      expect(repeat).toMatchObject({ router: "reachable", heartbeat: "recent", progress: "unchanged",
        checkpoint: "same", reportAdvanced: true, elapsedMs: i * 10_000,
        transition: i === 6 ? "review" : "unchanged", nextStep: i < 6 ? "observe" : "inspect_work" });
      expect(JSON.stringify(repeat)).not.toContain("private");
      expect(JSON.stringify(repeat.state).length).toBeLessThan(512);
      repeated = repeat.state!;
      d.attempt!.lastProgressAt = iso(start);
      const quiet = await observeTaskProgress(options(d, idle));
      expect(quiet.reportAdvanced).toBe(false);
      expect(quiet.transition).toBe(i === 6 ? "review" : "unchanged");
      idle = quiet.state!;
      d.attempt!.lastCheckpointId = "entry-" + i;
      d.units = i;
      const active = await observeTaskProgress(options(d, advancing));
      expect(active).toMatchObject({ progress: "advanced", elapsedMs: 0, nextStep: "observe" });
      advancing = active.state!;
    }
    const resumed = await observeTaskProgress(options({ ...sample(80_000), units: 1 }, repeated));
    expect(resumed).toMatchObject({ transition: "recovered", progress: "advanced", checkpoint: "same", elapsedMs: 0 });
    expect(await observeTaskProgress(options({ ...sample(90_000), units: 1 }, resumed.state)))
      .toMatchObject({ transition: "unchanged", nextStep: "observe" });
  });

  it("never treats raw descriptions, timestamps or checkpoint IDs as independent evidence", async () => {
    const d = sample(70_000);
    Object.assign(d, { messages: ["private-output"], result: "completed", evidence: ["private-entry"] });
    Object.assign(d.attempt!, { summary: "completed", lastCheckpointId: "different" });
    d.units = null;
    expect(await observeTaskProgress(options(d, await first())))
      .toMatchObject({ progress: "unknown", heartbeat: "recent", nextStep: "observe", state: null });
    d.units = 0;
    expect(await observeTaskProgress(options(d, await first())))
      .toMatchObject({ progress: "unchanged", checkpoint: "changed", nextStep: "inspect_work" });
  });

  it.each(["scope", "epoch", "task", "attempt", "version", "phase", "interval"])(
    "starts a fresh window after a change of %s", async field => {
      const d = sample(90_000);
      if (field === "scope") d.scope = "new";
      if (field === "epoch") d.serverInstanceId = "new";
      if (field === "task") d.attempt!.taskId = d.task.taskId = "new";
      if (field === "attempt") d.attempt!.attemptId = d.task.activeAttemptId = "new";
      if (field === "version") d.attempt!.acceptedInputVersion = d.task.inputVersion = 2;
      if (field === "phase") d.attempt!.phase = d.task.phase = "new";
      const result = await observeTaskProgress({ ...options(d, await first()), intervalMs: field === "interval" ? 10 : 60_000 });
      expect(result).toMatchObject({ transition: "first", elapsedMs: 0, nextStep: "observe" });
    });

  it.each(["pending", "paused", "WAITING_INPUT", "CANCEL_REQUESTED", "CANCELLED", "UNKNOWN", "NEEDS_RECONCILE",
    "VERIFYING", "FAILED", "COMPLETED", "DISPATCHING", "OPEN"])("respects %s and breaks continuity", async status => {
    const d = sample(80_000);
    if (status === "pending") d.pendingInput = true;
    else if (status === "paused") d.paused = true;
    else if (status === "CANCEL_REQUESTED") { d.attempt!.status = status; d.pendingInput = true; }
    else d.task.status = status;
    const result = await observeTaskProgress(options(d, await first()));
    expect(result.state).toBeNull();
    expect(result.progress).toBe("unknown");
    expect(result.nextStep).not.toBe("inspect_work");
    if (status === "pending" || status === "WAITING_INPUT") {
      expect(result).toMatchObject({ activity: "waiting_input", nextStep: "wait" });
    }
    if (status === "CANCEL_REQUESTED") expect(result.activity).toBe("cancelling");
    if (status === "paused") expect(result.activity).toBe("paused");
    expect((await observeTaskProgress(options(sample(90_000), result.state))).transition).toBe("first");
  });

  it.each(["scope", "epoch", "task", "attempt", "owner", "phase", "input", "missing", "future", "old", "denied",
    "oversized", "counter", "invalid"])("rejects an inconsistent or unavailable observation (%s)", async field => {
    const d = sample(70_000);
    const opts = options(d, await first());
    if (field === "scope") d.scope = "other";
    if (field === "task") d.task.taskId = "other";
    if (field === "attempt") d.task.activeAttemptId = "other";
    if (field === "owner") d.attempt!.taskId = "other";
    if (field === "phase") d.attempt!.phase = "other";
    if (field === "input") d.attempt!.acceptedInputVersion = 2;
    if (field === "missing") d.attempt = null;
    if (field === "oversized") d.attempt!.lastCheckpointId = "x".repeat(257);
    if (field === "counter") d.units = 2 ** 53;
    if (field === "invalid") d.attempt!.lastProgressAt = "never";
    const result = await observeTaskProgress({ ...opts, readDetail: () => {
      if (field === "denied") throw new Error("private error");
      if (field === "epoch") return { ...d, serverInstanceId: "other" };
      if (field === "future") return { ...d, observedAtMs: d.observedAtMs + 1 };
      if (field === "old") return { ...d, observedAtMs: start };
      return d;
    } });
    expect(result).toMatchObject({ router: "reachable", state: null, progress: "unknown", nextStep: "none" });
    expect(JSON.stringify(result)).not.toContain("private");
  });

  it("separates old or missing worker heartbeats from a reachable Router", async () => {
    for (const at of [iso(start), null, iso(start + 90_000)]) {
      const d = sample(70_000);
      d.attempt!.lastHeartbeatAt = at;
      expect(await observeTaskProgress(options(d, await first()))).toMatchObject({
        heartbeat: at === iso(start) ? "overdue" : "unknown", activity: "running", progress: "unknown", state: null,
      });
    }
  });

  it("rejects backwards observations and counters and discards invalid previous JSON", async () => {
    const high = (await observeTaskProgress(options({ ...sample(30_000), units: 2 }))).state!;
    expect((await observeTaskProgress(options({ ...sample(), units: 2 }, high))).state).toBeNull();
    expect((await observeTaskProgress(options(sample(100_000), high))).state).toBeNull();
    expect((await check({ previous: { ...high, schema: 0 } as never })).transition).toBe("first");
    expect((await check({ previous: { ...high, sinceMs: start + 50_000 } })).state).toBeNull();
  });

  it("bounds host reads and never falls back to a previous result when disconnected", async () => {
    let aborted = 0;
    const stuck = (signal: AbortSignal) => new Promise<never>(() => {
      signal.addEventListener("abort", () => { aborted++; });
    });
    const detail = vi.fn(() => null);
    expect(await check({ timeoutMs: 10, readHealth: stuck, readDetail: detail }))
      .toMatchObject({ router: "unavailable", nextStep: "check_router", state: null });
    expect(await check({ readHealth: () => ({ ok: true, serverInstanceId: "old", observedAtMs: start }), readDetail: detail }))
      .toMatchObject({ router: "unknown", state: null });
    expect(detail).not.toHaveBeenCalled();
    expect(await check({ timeoutMs: 10, readDetail: stuck }))
      .toMatchObject({ router: "reachable", nextStep: "none", state: null });
    expect(aborted).toBe(2);
    await expect(check({ timeoutMs: 5001 })).rejects.toThrow(RangeError);
    await expect(check({ intervalMs: -1 })).rejects.toThrow(RangeError);
  });

  it("offers a frozen factual view once on review, without transferring controls or identifiers", async () => {
    const d = sample(60_000);
    const assess = vi.fn(async (_view: ProgressAssessmentView) => "evidence" as const);
    const detail = vi.fn(() => d);
    const result = await check({ readDetail: detail, assess });
    expect(detail).toHaveBeenCalledTimes(2);
    expect(result).toMatchObject({ transition: "review", nextStep: "inspect_work", focus: "evidence" });
    const [view] = assess.mock.calls[0];
    expect(view).toEqual({ elapsedMs: 60_000, intervalMs: 60_000, checkpoint: "same", reportAdvanced: true });
    expect(Object.isFrozen(view)).toBe(true);
    await check({ previous: result.state, assess });
    await check({ previous: null, assess });
    expect(assess).toHaveBeenCalledTimes(1);
  });

  it.each(["denial", "version", "attempt", "epoch", "units", "wait", "cancel", "stale", "disconnect"])(
    "re-reads after assessment and drops stale advice on %s", async change => {
      const d = sample(60_000);
      let evaluated = false;
      const result = await observeTaskProgress({
        ...options(d, await first()),
        readHealth: () => evaluated && change === "disconnect" ? null :
          { ok: true, observedAtMs: d.observedAtMs, serverInstanceId: d.serverInstanceId },
        readDetail: () => evaluated && change === "denial" ? null :
          evaluated && change === "stale" ? { ...d, observedAtMs: d.observedAtMs - 1 } : d,
        async assess() {
          await Promise.resolve();
          evaluated = true;
          if (change === "version") d.task.inputVersion = d.attempt!.acceptedInputVersion = 2;
          if (change === "epoch") d.serverInstanceId = "other";
          if (change === "attempt") d.task.activeAttemptId = d.attempt!.attemptId = "other";
          if (change === "units") d.units = 1;
          if (change === "wait") d.pendingInput = true;
          if (change === "cancel") d.task.status = "CANCELLED";
          return "reporting" as const;
        },
      });
      expect(evaluated).toBe(true);
      expect(result.focus).toBe("unknown");
      expect(result.nextStep).not.toBe("inspect_work");
      if (change === "units") expect(result.progress).toBe("advanced");
    });

  it("retains deterministic facts after a timeout, an invalid answer or an error", async () => {
    let signal: AbortSignal | undefined;
    const checkResult = { focus: "unknown", transition: "review", nextStep: "inspect_work" };
    expect(await check({ timeoutMs: 10, assess: (_view, s) => { signal = s; return new Promise<never>(() => {}); } }))
      .toMatchObject(checkResult);
    expect(signal?.aborted).toBe(true);
    expect(await check({ assess: () => "completed" as never })).toMatchObject(checkResult);
    expect(await check({ assess: () => { throw new Error("private"); } })).toMatchObject(checkResult);
  });
});
