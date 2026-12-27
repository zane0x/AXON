import { randomUUID } from "node:crypto";
import { describe, expect, it, vi } from "vitest";
import { PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import { panicPlugin } from "../src/plugins/panic/index.js";
import { deriveReturnEventId } from "../src/sdk/index.js";
import type { InboundEvent, NotificationPayload, ReturnChannel, ReturnEmit, ReturnReply, ReturnTarget } from "../src/sdk/index.js";
import { createTempDbPath } from "./helpers.js";

const envelope = () => ({ messageId: randomUUID(), timestamp: new Date().toISOString() });
const origin = { source: "books", principalId: "operator", revision: "rev-a" };
const ref = "opaque-thread";
const event = (eventId = "1"): InboundEvent => ({
  eventId, source: origin.source, kind: "panic_alert", occurredAt: new Date().toISOString(),
  groupKey: "thread", subscriptionKey: "thread", payload: { service: "index", redirect: "other" },
});

async function setup(overrides: Partial<ReturnChannel> = {}, path = ":memory:", enabled = true) {
  const store = new SqliteStore(path);
  const plugins = new PluginRegistry();
  const shared: NotificationPayload[] = [];
  await plugins.use(panicPlugin);
  await plugins.use({ name: "shared", register(ctx) {
    ctx.registerNotifier({ name: "shared", async notify(body) { shared.push(body); } });
  } });
  let emit!: ReturnEmit;
  const replies: ReturnReply[] = [];
  const channels: ReturnChannel[] = [{
    ...origin, start(callback) { emit = callback; }, authorize: () => true,
    deliver(body) { replies.push(body); return "sent"; }, ...overrides,
  }];
  const router = new RouterService({ store, plugins, allowedWorkers: ["worker"], recordMachineResults: true,
    returnChannels: enabled ? channels : undefined });
  await router.startupRecovery();
  await router.startReturnChannels();
  async function assign() {
    await router.registerWorker({ ...envelope(), type: "worker.register", workerId: "worker",
      activeExecutions: [], trackedAttempts: [], capabilities: { runtime: "fixture", resources: [],
        supportsQuery: true, supportsCancel: true, supportsResume: false, supportsAppendInput: true,
        inputAckGranularity: "processed", maxConcurrency: 4 } });
    await emit(event(), ref);
    const [{ taskId, activeAttemptId }] = store.listTasks();
    const attemptId = activeAttemptId!;
    const assignment = store.listMessagesByTask(taskId).find(m => m.msgType === "attempt.assign")!;
    const target = { taskId, attemptId };
    await router.handleWorkerMessage("worker", { ...envelope(), ...target, type: "attempt.accept",
      accepted: true, inReplyTo: assignment.messageId, executionHandle: "local-job" });
    const ask = (requestId = "columns") => router.handleWorkerMessage("worker", {
      ...envelope(), ...target, type: "attempt.request_input", requestId, kind: "clarification",
      prompt: "Which columns?", options: ["year"],
    });
    const finish = (unresolved: string[] = []) => router.handleWorkerMessage("worker", {
      ...envelope(), ...target, type: "attempt.result", inputVersion: 1, conclusion: "Index fixed",
      evidence: ["stack_frame", "code_location"].map(kind => ({ id: kind, kind, source: "index", excerpt: "entry" })),
      unresolved, artifacts: [],
    });
    return { ...target, ask, finish, rows: () => store.listNotificationsByTask(taskId) };
  }
  return { store, plugins, router, channels, shared, emit, assign, replies,
    flush: () => router.flushPendingNotifications(),
    async close() { await router.stopReturnChannels(); store.close(); } };
}

describe("exclusive root returns", () => {
  it("projects the original v1 IDs and preserves replay and conflict checks across restarts", async () => {
    const tmp = createTempDbPath();
    let env = await setup({}, tmp.dbPath);
    try {
      const input = { ...event("7"), dedupKey: "retry-7" };
      const eventId = deriveReturnEventId(origin, input.eventId);
      const dedupKey = deriveReturnEventId(origin, input.dedupKey);
      // Values recorded by the Router before the public helper existed.
      expect(eventId).toBe("axon.return.v1/e3e93d7ef04e3801be4d523f37dbcf696de726e0bcb06ab0c22e545362a25268");
      expect(dedupKey).toBe("axon.return.v1/c196e4768ce1d6d328965b52e5bfd2402adca7cd6f2e4bffef10fc495cbb7dae");
      await env.emit(input, ref);
      const [{ taskId }] = env.store.listTasks();
      expect(env.store.getEventById(eventId)).toMatchObject({ taskId, dedupKey });
      await env.close();
      env = await setup({}, tmp.dbPath);
      expect(env.store.getEventByDedupKey(dedupKey)).toMatchObject({ taskId, eventId });
      const retry = { ...input, eventId: "8" };
      await env.emit(input, ref);
      await env.emit(retry, ref);
      await expect(env.emit(retry, "other")).rejects.toThrow("intake failed");
      await expect(env.router.ingestEvent({ ...input, dedupKey })).rejects.toThrow("Reserved");
      expect(env.store.listEventsByTask(taskId)).toHaveLength(1);
      await env.close();
      env = await setup({ revision: "rev-b" }, tmp.dbPath);
      await expect(env.emit(input, ref)).rejects.toThrow("intake failed");
      expect(env.store.listTasks()).toMatchObject([{ taskId }]);
    } finally { await env.close(); tmp.cleanup(); }
  });

  it("scopes local IDs by source and principal and validates each token without coercion", async () => {
    const project = deriveReturnEventId;
    expect(new Set([
      project(origin, "7"), project(origin, "8"),
      project({ ...origin, source: "books:x" }, "7"),
      project({ ...origin, principalId: "x:operator" }, "7"),
    ]).size).toBe(4);
    const env = await setup();
    try {
      for (const bad of ["", " 7", "7 ", "a\u0000b", "\ud800", "a".repeat(1025), 7 as never]) {
        expect(() => project(origin, bad)).toThrow();
        expect(() => project({ ...origin, source: bad }, "7")).toThrow();
        expect(() => project({ ...origin, principalId: bad }, "7")).toThrow();
        await expect(env.emit(event(bad), ref)).rejects.toThrow("intake failed");
      }
      const local = "📚".repeat(512);
      await env.emit(event(local), ref);
      expect(env.store.getEventById(project(origin, local))).toBeDefined();
    } finally { await env.close(); }
  });

  it("pins the emitter, scopes coalescing and never accepts a new recipient for a replay", async () => {
    const env = await setup();
    try {
      const { emit, store, router, channels } = env;
      for (const invalid of [{ source: "films" }, { conversationRef: ref }, { kind: "axon.child_review" }]) {
        await expect(emit({ ...event(), ...invalid }, ref)).rejects.toThrow("intake failed");
      }
      await expect(emit(event(), " ")).rejects.toThrow();
      const input = event();
      const work = emit(input, ref);
      input.payload.service = "changed";
      await work;
      await expect(emit(event(), "redirected")).rejects.toThrow();
      await emit(event("2"), "separate");
      await emit(event("3"), ref);
      const tasks = store.listTasks();
      expect(tasks).toHaveLength(2);
      expect(JSON.stringify(tasks)).not.toMatch(/opaque-thread|changed|separate/);
      for (const task of tasks) {
        expect(store.returns.destination(task.taskId)).toMatchObject(origin);
        await expect(router.ingestEvent({ ...event("fake"), groupKey: task.groupKey! })).rejects.toThrow();
      }
      const [first] = store.listEventsByTask(tasks[0].taskId);
      await expect(router.ingestEvent({ ...event(), eventId: first.eventId })).rejects.toThrow();
      expect(() => new RouterService({ store, plugins: env.plugins, allowedWorkers: [],
        returnChannels: [channels[0], { ...channels[0] }] })).toThrow(/ambiguous/);
      channels[0] = { ...channels[0] };
      await expect(emit(event("4"), ref)).rejects.toThrow();
    } finally { await env.close(); }
  });

  it("recovers pending admission with the exact identity after the task transaction rolls back", async () => {
    const tmp = createTempDbPath();
    let env = await setup({}, tmp.dbPath);
    try {
      vi.spyOn(env.store.returns, "bind").mockImplementationOnce(() => { throw new Error("interrupted"); });
      await expect(env.emit(event(), ref)).rejects.toThrow();
      expect(env.store.listTasks()).toHaveLength(0);
      expect(env.store.listPendingEvents()).toHaveLength(1);
      await env.close();
      env = await setup({}, tmp.dbPath, false);
      expect(env.store.listTasks()).toHaveLength(0);
      await env.close();
      env = await setup({ revision: "rev-b" }, tmp.dbPath);
      expect(env.store.listTasks()).toHaveLength(0);
      await env.close();
      env = await setup({}, tmp.dbPath);
      await env.emit(event(), ref);
      expect(env.store.listTasks()).toHaveLength(1);
      expect(env.store.returns.destination(env.store.listTasks()[0].taskId)).toEqual({ ...origin, conversationRef: ref });
    } finally { await env.close(); tmp.cleanup(); }
  });

  it("rechecks authorization and the current question after awaits, including nested flushes", async () => {
    const seen: string[] = [];
    let answer = false;
    const env = await setup({
      async authorize(target) {
        seen.push(target.deliveryId);
        await env.flush();
        if (!answer) return false;
        await env.router.appendUserInput(target.taskId, { content: "year", replyToRequestId: "columns", substantive: false });
        return true;
      },
    });
    try {
      const { ask, rows } = await env.assign();
      await ask();
      expect(rows()[0].status).toBe("pending");
      answer = true;
      await Promise.all([env.flush(), env.flush()]);
      expect(seen).toHaveLength(2);
      expect(rows()[0].status).toBe("suppressed");
      expect([...env.shared, ...env.replies]).toHaveLength(0);
    } finally { await env.close(); }
  });

  it("holds an uncertain execution and suppresses a superseded question, even after policy resumes", async () => {
    let allowed = false;
    const env = await setup({ authorize: () => allowed });
    try {
      const { ask, rows, taskId, attemptId } = await env.assign();
      await ask();
      await ask("replacement");
      env.store.updateAttempt(attemptId, { status: "NEEDS_RECONCILE" });
      allowed = true;
      await env.flush();
      expect(rows().map(row => row.status)).toEqual(["suppressed", "pending"]);
      expect(env.replies).toHaveLength(0);
      env.store.updateAttempt(attemptId, { status: "RUNNING" });
      env.store.updateTask(taskId, { status: "RUNNING" });
      await env.flush();
      await env.flush();
      expect(env.replies).toMatchObject([{ requestId: "replacement", conversationRef: ref }]);
      expect(env.shared).toHaveLength(0);
    } finally { await env.close(); }
  });

  it("keeps one delivery ID across not_sent, policy withdrawal, a lost acknowledgement and receipt lookup", async () => {
    let allowed = true;
    const attempts: ReturnReply[] = [], lookups: ReturnTarget[] = [];
    const env = await setup({
      authorize: () => allowed,
      async deliver(body) {
        attempts.push(body);
        await env.flush();
        if (attempts.length === 1) return "not_sent";
        if (attempts.length === 2) throw new Error("lost acknowledgement");
        return "sent";
      },
      receipt(target) { lookups.push(target); return lookups.length === 1 ? "unknown" : "not_sent"; },
    });
    try {
      const { finish, rows } = await env.assign();
      await finish();
      expect(attempts).toHaveLength(1);
      allowed = false;
      await env.flush();
      expect(attempts).toHaveLength(1);
      allowed = true;
      await Promise.all([env.flush(), env.flush()]);
      expect(env.store.returns.pending()[0].state).toBe("unknown");
      await env.flush();
      await env.flush();
      expect(attempts).toHaveLength(2);
      expect(lookups).toHaveLength(2);
      await env.flush();
      await env.flush();
      expect(attempts).toHaveLength(3);
      expect(new Set([...attempts, ...lookups].map(t => t.deliveryId)).size).toBe(1);
      expect(rows()[0].status).toBe("sent");
      expect(env.store.machineResults.read().events).toHaveLength(0);
      expect(env.shared).toHaveLength(0);
    } finally { await env.close(); }
  });

  it("never blindly repeats an unknown call or exposes a needs-review result", async () => {
    let calls = 0;
    const env = await setup({ deliver() { calls++; return "unknown"; } });
    try {
      const { ask, finish, rows } = await env.assign();
      await ask();
      await env.flush();
      await env.flush();
      expect(calls).toBe(1);
      await finish(["check manually"]);
      await env.flush();
      expect(calls).toBe(1);
      expect(rows().every(row => row.status === "suppressed")).toBe(true);
      expect(env.shared).toHaveLength(0);
    } finally { await env.close(); }
  });

  it("closes the admission and delivery gates synchronously and drains started hooks", async () => {
    let release!: () => void, entered!: () => void;
    const gate = new Promise<void>(resolve => { release = resolve; });
    const checking = new Promise<void>(resolve => { entered = resolve; });
    const env = await setup({ async authorize() { entered(); await gate; return true; } });
    try {
      const { finish } = await env.assign();
      const active = finish();
      await checking;
      const stop = env.router.stopReturnChannels();
      await expect(env.emit(event("late"), ref)).rejects.toThrow();
      release();
      await Promise.all([active, stop]);
      await env.flush();
      expect(env.replies).toHaveLength(0);
      expect(env.shared).toHaveLength(0);
      expect(env.store.returns.pending()[0].state).toBe("ready");
    } finally { release(); await env.close(); }
  });

  it("does not honor a replacement during authorization or deliver an outdated verified result", async () => {
    const env = await setup({ authorize() {
      env.channels[0] = { ...env.channels[0], revision: "rev-b" };
      return true;
    } });
    try {
      const original = env.channels[0];
      const { finish, rows, taskId } = await env.assign();
      await finish();
      expect(rows()[0].status).toBe("pending");
      env.channels[0] = original;
      env.store.updateTask(taskId, { inputVersion: 2 });
      await env.flush();
      expect(rows()[0].status).toBe("suppressed");
      expect([...env.shared, ...env.replies]).toHaveLength(0);
    } finally { await env.close(); }
  });

  it("drains a started delivery, treating malformed acknowledgements and failed lookups as uncertain", async () => {
    const tmp = createTempDbPath();
    let release!: () => void, entered!: () => void;
    const gate = new Promise<void>(resolve => { release = resolve; });
    const sending = new Promise<void>(resolve => { entered = resolve; });
    let env = await setup({
      async deliver() { entered(); await gate; return "expired" as never; },
    }, tmp.dbPath);
    try {
      const { finish } = await env.assign();
      const active = finish();
      await sending;
      let drained = false;
      const stop = env.router.stopReturnChannels().then(() => { drained = true; });
      await env.flush();
      expect(drained).toBe(false);
      const [{ deliveryId, state }] = env.store.returns.pending();
      expect(state).toBe("unknown");
      release();
      await Promise.all([active, stop]);
      await env.close();
      const receipt = vi.fn(() => { throw new Error("offline"); });
      env = await setup({ receipt }, tmp.dbPath);
      expect(receipt).toHaveBeenCalledWith(expect.objectContaining({ deliveryId }));
      expect(env.store.returns.pending()).toMatchObject([{ deliveryId, state: "unknown" }]);
      expect([...env.shared, ...env.replies]).toHaveLength(0);
    } finally { release(); await env.close(); tmp.cleanup(); }
  });

  it("rejects an unsupported plan without creating a shared task or a partial binding", async () => {
    const env = await setup();
    try {
      const plugin = env.plugins.getWorkPlugin("panic")!;
      const plan = plugin.createInitialPlan(event());
      const spy = vi.spyOn(plugin, "createInitialPlan").mockReturnValueOnce({ ...plan, requiresVerification: false });
      try {
        await expect(env.emit(event(), ref)).rejects.toThrow("intake failed");
        expect(env.store.listTasks()).toHaveLength(0);
        expect(env.store.listPendingEvents()).toHaveLength(1);
        expect(env.shared).toHaveLength(0);
      } finally { spy.mockRestore(); }
    } finally { await env.close(); }
  });
});
