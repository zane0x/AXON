import crypto from "node:crypto";
import Database from "better-sqlite3";
import { describe, expect, it, onTestFinished } from "vitest";
import { SimulatedWorkerAdapter } from "../examples/sim-worker/simulated-worker.js";
import { PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import { panicPlugin } from "../src/plugins/panic/index.js";
import { type AttemptRequestInputMessage, type RouterMessageAck } from "../src/protocol/index.js";
import { definePlugin, createActionableNotificationPolicy, type NotificationPayload } from "../src/sdk/index.js";
import { WorkerClient } from "../src/worker-sdk/index.js";
import { createTempDbPath, startTestRouter, waitUntil } from "./helpers.js";

type Env = Awaited<ReturnType<typeof startTestRouter>>;
type Target = Pick<AttemptRequestInputMessage, "taskId" | "attemptId">;
const envelope = () => ({ messageId: crypto.randomUUID(), timestamp: new Date().toISOString() });
const question = (target: Target, prompt: string, requestId = "columns"): AttemptRequestInputMessage => ({
  ...envelope(), ...target, type: "attempt.request_input", kind: "clarification", requestId, prompt,
});
const inputRows = (env: Pick<Env, "store">, target: Target) => env.store.listNotificationsByTask(target.taskId)
  .filter(row => row.kind === "needs_input" && row.attemptId === target.attemptId);
const delivered = (env: Env) => env.notifications.filter(payload => payload.kind === "needs_input");
const send = async (env: Env, body: object, workerId = "w-1"): Promise<RouterMessageAck> => {
  const response = await fetch(env.addr.url + "/api/v1/workers/" + workerId + "/messages", {
    method: "POST", headers: { authorization: "Bearer test-secret-token", "content-type": "application/json" },
    body: JSON.stringify(body),
  });
  expect(response.ok).toBe(true);
  return response.json();
};
const worker = (env: Env, adapter: SimulatedWorkerAdapter, hooks?: ConstructorParameters<typeof WorkerClient>[0]["hooks"]) =>
  new WorkerClient({ workerId: "w-1", routerUrl: env.addr.url, authToken: "test-secret-token",
    adapter, autoReconnect: false, hooks });
const admit = async (env: Env, label: string): Promise<Target> => {
  const { taskId } = await env.router.ingestEvent({
    source: "alertmanager", kind: "panic_alert",
    payload: { service: label, panicType: "fixture", topFrame: "fixture.go:1", requiredResources: [] },
  });
  expect(taskId).toBeTruthy();
  await waitUntil(() => env.store.getTask(taskId!)?.status === "RUNNING");
  return { taskId: taskId!, attemptId: env.store.getTask(taskId!)!.activeAttemptId! };
};

describe("worker input notification delivery (#177)", () => {
  async function fixture(policy = false, first?: (payload: NotificationPayload) => Promise<void>) {
    const tmp = createTempDbPath();
    const received: NotificationPayload[] = [];
    const failedCalls: string[] = [];
    let available = false;
    const open = async () => {
      const store = new SqliteStore(tmp.dbPath);
      const plugins = new PluginRegistry();
      await plugins.use(panicPlugin);
      await plugins.use(definePlugin({
        name: "retry-fixture",
        register(ctx) {
          if (policy) ctx.registerNotificationPolicy?.(createActionableNotificationPolicy());
          if (first) ctx.registerNotifier({ name: "first", notify: first });
          ctx.registerNotifier({ name: "recorder", async notify(payload) {
            if (!available) {
              failedCalls.push(payload.idempotencyKey);
              throw new Error("offline");
            }
            received.push(payload);
          } });
        },
      }));
      return { store, router: new RouterService({ store, plugins, allowedWorkers: ["w"] }) };
    };
    let env = await open();
    onTestFinished(() => { env.store.close(); tmp.cleanup(); });
    const register = () => env.router.registerWorker({
      ...envelope(), type: "worker.register", workerId: "w", activeExecutions: [],
      capabilities: new SimulatedWorkerAdapter({ capabilities: { supportsQuery: false, maxConcurrency: 8 } }).capabilities,
    });
    await register();
    return {
      get store() { return env.store; },
      get router() { return env.router; },
      received, failedCalls, register,
      recover() { available = true; },
      async restart() {
        env.store.close();
        env = await open();
        await env.router.startupRecovery();
      },
      async admit(service: string) {
        const { taskId } = await env.router.ingestEvent({
          source: "alertmanager", kind: "panic_alert", payload: { service, panicType: "fixture", topFrame: "fixture.go:1" },
        });
        const target = { taskId: taskId!, attemptId: env.store.getTask(taskId!)!.activeAttemptId! };
        const assign = env.store.listMessagesByTask(taskId!).find(m => m.msgType === "attempt.assign")!;
        expect(await env.router.handleWorkerMessage("w", {
          ...envelope(), ...target, type: "attempt.accept", inReplyTo: assign.messageId, accepted: true,
        })).toMatchObject({ stage: "processed" });
        return target;
      },
      async ask(target: Target, id: string) {
        expect(await env.router.handleWorkerMessage("w", question(target, "Choose " + id, id)))
          .toMatchObject({ stage: "processed" });
      },
      answer: (target: Target, id: string) => env.router.appendUserInput(target.taskId, {
        content: "yes", substantive: false, replyToRequestId: id,
      }),
      status: (target: Target, kind: "waiting" | "progress" | "failed") =>
        env.router.handleWorkerMessage("w", { ...envelope(), ...target, type: "attempt.status", kind }),
      async flush() {
        await env.router.flushPendingNotifications();
        await env.router.flushPendingNotifications();
      },
    };
  }

  it.each([false, true].flatMap(policy => [false, true].map(restart => ({ policy, restart }))))(
    "retries only the current question (policy=$policy, restart=$restart)", async ({ policy, restart }) => {
      const env = await fixture(policy);
      const a = await env.admit("answered"), b = await env.admit("superseded"), c = await env.admit("current");
      for (const target of [a, b, c]) {
        await env.ask(target, "A");
        const row = inputRows(env, target)[0];
        expect(row.status).toBe("pending");
        expect(env.failedCalls).toContain(row.idempotencyKey);
      }
      await env.answer(a, "A");
      expect(env.store.getTask(a.taskId)?.pendingInputRequestJson).toBeNull();
      await env.ask(b, "B");
      const current = env.store.getTask(c.taskId)!.pendingInputRequestJson;
      expect(current).toBeTruthy();
      if (!restart) {
        // Root progress resumes execution without clearing the pending question.
        await env.status(c, "progress");
        expect(env.store.getTask(c.taskId)?.status).toBe("RUNNING");
      }
      env.recover();
      if (restart) {
        expect(env.store.getAttempt(c.attemptId)?.status).toBe("WAITING_INPUT");
        await env.restart();
        await env.flush();
        expect(env.store.getAttempt(c.attemptId)?.status).toBe("NEEDS_RECONCILE");
        expect(env.received).toEqual([]);
        expect(inputRows(env, c)[0].status).toBe("pending");
        for (const target of [a, b]) await env.status(target, "waiting");
        expect(env.received.map(p => p.details?.requestId)).toEqual(["B"]);
        await env.status(c, "waiting");
      }
      await env.flush();
      expect(env.received.map(p => [p.taskId, p.details?.requestId]).sort())
        .toEqual([[b.taskId, "B"], [c.taskId, "A"]].sort());
      expect(inputRows(env, a)[0].status).toBe("suppressed");
      expect(inputRows(env, b).map(r => r.status).sort()).toEqual(["sent", "suppressed"]);
      expect(inputRows(env, c)[0].status).toBe("sent");
      expect(env.store.getTask(c.taskId)?.pendingInputRequestJson).toBe(current);
    });

  it("drops questions answered or replaced during startup reconciliation", async () => {
    const env = await fixture();
    const a = await env.admit("answer"), b = await env.admit("replace");
    await env.ask(a, "A");
    await env.ask(b, "A");
    env.recover();
    await env.restart();
    expect(env.received).toEqual([]);
    await env.answer(a, "A");
    await env.ask(b, "B");
    for (const target of [a, b]) await env.status(target, "waiting");
    await env.flush();
    expect(env.received.map(p => [p.taskId, p.details?.requestId])).toEqual([[b.taskId, "B"]]);
  });

  it("holds a question through UNKNOWN until the Worker reports waiting", async () => {
    const env = await fixture();
    const target = await env.admit("reconcile");
    await env.ask(target, "A");
    env.router.onWorkerDisconnect("w");
    env.recover();
    await env.register();
    expect(env.store.getAttempt(target.attemptId)?.status).toBe("UNKNOWN");
    await env.flush();
    expect(inputRows(env, target)[0].status).toBe("pending");
    expect(env.received.some(p => p.kind === "needs_input")).toBe(false);
    await env.status(target, "waiting");
    await env.flush();
    expect(env.received.filter(p => p.kind === "needs_input")).toHaveLength(1);
  });

  it("discards terminal questions even with pending JSON and preserves retry and diagnostic notices", async () => {
    const env = await fixture();
    const failed = await env.admit("failed"), cancelled = await env.admit("cancelled");
    await env.ask(failed, "same");
    await env.ask(cancelled, "same");
    await env.status(failed, "failed");
    expect(env.store.getTask(failed.taskId)?.pendingInputRequestJson).toBeTruthy();
    const cancel = env.router.requestCancel(cancelled.taskId, "stop");
    env.recover();
    await env.flush();
    expect.soft(inputRows(env, cancelled)[0].status).toBe("pending");
    expect.soft(inputRows(env, failed)[0].status).toBe("suppressed");
    await env.router.handleWorkerMessage("w", {
      ...envelope(), ...cancelled, type: "attempt.cancel_ack", inReplyTo: cancel.messageId!, status: "cancel_confirmed",
    });
    expect(env.store.getTask(cancelled.taskId)?.status).toBe("CANCELLED");
    const retry = env.router.retryTask(failed.taskId, { reason: "retry" });
    const next = { taskId: failed.taskId, attemptId: retry.dispatchedAttemptId! };
    expect(next.attemptId).not.toBe(failed.attemptId);
    await env.ask(next, "same");
    await env.flush();
    expect(env.received.map(p => [p.kind, p.attemptId]))
      .toEqual([["anomaly", failed.attemptId], ["needs_input", next.attemptId]]);
    for (const old of [failed, cancelled]) expect(inputRows(env, old)[0].status).toBe("suppressed");
  });

  it.each(["answer", "replace", "disconnect", "cancel"])("rechecks after an awaited notifier during %s", async change => {
    const calls: unknown[] = [];
    const env = await fixture(false, async payload => {
      calls.push(payload.details?.requestId);
      if (calls.length !== 1) return;
      await env.router.flushPendingNotifications(); // reentrant flush while the original is in flight
      if (change === "disconnect") env.router.onWorkerDisconnect("w");
      if (change === "cancel") {
        const cancel = env.router.requestCancel(target.taskId, "stop");
        await env.router.handleWorkerMessage("w", {
          ...envelope(), ...target, type: "attempt.cancel_ack", inReplyTo: cancel.messageId!, status: "cancel_confirmed",
        });
      }
      if (change === "replace") await env.ask(target, "B");
      if (change === "answer") {
        await env.answer(target, "A");
        throw new Error("first notifier failed after the reply");
      }
    });
    const target = await env.admit("between-notifiers");
    env.recover();
    await env.ask(target, "A");
    await env.flush();
    const original = () => inputRows(env, target).find(r => JSON.parse(r.payloadJson).details.requestId === "A")!;
    expect(env.received.map(p => p.details?.requestId)).toEqual(change === "replace" ? ["B"] : []);
    expect(calls).toEqual(change === "replace" ? ["A", "B"] : ["A"]);
    if (change === "disconnect") {
      expect(original().status).toBe("pending");
      await env.status(target, "waiting");
      await env.flush();
      expect(env.received.map(p => p.details?.requestId)).toEqual(["A"]);
      expect(original().status).toBe("sent");
    } else {
      expect(original().status).toBe("suppressed");
    }
  });
});

describe("worker input notification identity (#166)", () => {
  it("delivers distinct same-ID root questions through WorkerClient, preserves correlation and rejects conflicts", async () => {
    const tmp = createTempDbPath();
    const env = await startTestRouter({ dbPath: tmp.dbPath, heartbeatTimeoutMs: 30_000 });
    const adapter = new SimulatedWorkerAdapter({ mode: "controlled", capabilities: { maxConcurrency: 8 } });
    const captured: AttemptRequestInputMessage[] = [];
    const client = worker(env, adapter, { onBeforeSend(msg) {
      if (msg.type === "attempt.request_input") captured.push(msg);
    } });
    try {
      await client.connect();
      const a = await admit(env, "columns-a"), b = await admit(env, "columns-b");
      await adapter.requestClarification(a.attemptId, "columns", "Which field in table A?", ["one", "two"]);
      await waitUntil(() => inputRows(env, a)[0]?.status === "sent");
      await adapter.requestClarification(b.attemptId, "columns", "Which field in table B?");
      await waitUntil(() => delivered(env).length === 2);
      expect(inputRows(env, a)).toHaveLength(1);
      expect(inputRows(env, b)).toHaveLength(1);
      expect(inputRows(env, a)[0].idempotencyKey).not.toBe(inputRows(env, b)[0].idempotencyKey);
      expect(delivered(env).map(p => [p.taskId, p.attemptId, p.details?.requestId])).toEqual([
        [a.taskId, a.attemptId, "columns"], [b.taskId, b.attemptId, "columns"],
      ]);
      const original = captured.find(message => message.attemptId === a.attemptId)!;
      const pending = env.store.getTask(a.taskId)!.pendingInputRequestJson;
      expect(JSON.parse(pending!)).toMatchObject({ requestId: "columns", requestMessageId: original.messageId });
      expect((await send(env, original)).stage).toBe("duplicate");
      for (let i = 0; i < 10; i++) {
        expect((await send(env, { ...original, ...envelope() })).stage).toBe("processed");
      }
      expect(env.store.getTask(a.taskId)!.pendingInputRequestJson).toBe(pending);
      const conflicts = [
        { ...original, ...envelope(), prompt: "Changed prompt" },
        { ...original, ...envelope(), options: ["two", "one"] },
        { ...original, ...envelope(), kind: "permission" },
      ];
      for (const conflict of conflicts) {
        const ack = await send(env, conflict);
        expect(ack).toMatchObject({ stage: "rejected", detail: "conflicting request ID reuse within task attempt" });
        expect(env.store.getMessage(conflict.messageId)?.deliveryState).toBe("rejected");
        expect((await send(env, conflict)).stage).toBe("rejected");
      }
      expect((await send(env, { ...original, prompt: "Reused wire ID" })).stage).toBe("rejected");
      expect((await send(env, { ...original, ...envelope(), taskId: b.taskId })).stage).toBe("rejected");
      expect(env.store.getTask(a.taskId)!.pendingInputRequestJson).toBe(pending);
      expect(delivered(env)).toHaveLength(2);

      const reply = await env.router.appendUserInput(a.taskId, { content: "one", substantive: false, replyToRequestId: "columns" });
      expect(reply.delivered).toBe(true);
      await waitUntil(() => adapter.executions.get(a.attemptId)?.appendedInputs.some(i => i.inReplyToRequestId === "columns") ?? false);
      expect(env.store.getTask(a.taskId)?.pendingInputRequestJson).toBeNull();
      expect((await send(env, { ...original, ...envelope() })).stage).toBe("processed");
      expect(env.store.getTask(a.taskId)?.pendingInputRequestJson).toBeNull();
      expect(delivered(env)).toHaveLength(2);

      // Reusing the request ID after an actual retry belongs to a new attempt.
      expect((await send(env, { ...envelope(), ...a, type: "attempt.status", kind: "failed", error: "fixture" })).stage).toBe("processed");
      const retried = env.router.retryTask(a.taskId, { reason: "fixture explicit retry" });
      expect(retried.dispatchedAttemptId).toBeTruthy();
      await waitUntil(() => env.store.getTask(a.taskId)?.status === "RUNNING");
      const retry = { taskId: a.taskId, attemptId: env.store.getTask(a.taskId)!.activeAttemptId! };
      expect(retry.attemptId).not.toBe(a.attemptId);
      expect((await send(env, question(retry, "Which field on retry?"))).stage).toBe("processed");
      expect(inputRows(env, retry)).toHaveLength(1);
      expect(inputRows(env, retry)[0].idempotencyKey).not.toBe(inputRows(env, a)[0].idempotencyKey);
      expect(delivered(env)).toHaveLength(3);
    } finally { await client.stop(); await env.close(); tmp.cleanup(); }
  });

  it("reconciles real persisted legacy rows by owner, preserves their keys/retry status, and does not resurrect an answered collision", async () => {
    const tmp = createTempDbPath();
    const adapter = new SimulatedWorkerAdapter({ mode: "controlled", capabilities: { maxConcurrency: 8 } });
    let env = await startTestRouter({ dbPath: tmp.dbPath, heartbeatTimeoutMs: 30_000 });
    let client = worker(env, adapter);
    let closed = false;
    try {
      await client.connect();
      const a = await admit(env, "legacy-owner"), b = await admit(env, "legacy-missed");
      const c = await admit(env, "legacy-answered"), retry = await admit(env, "legacy-pending");
      const stale = await admit(env, "legacy-stale");
      const first = question(a, "Question A");
      const missed = question(b, "Question B");
      const answered = question(c, "Question C");
      const pending = question(retry, "Question awaiting retry", "old-retry");
      for (const msg of [first, missed, answered, pending]) expect((await send(env, msg)).stage).toBe("processed");
      await send(env, question(stale, "Old answered question", "old:answered"));
      await env.router.appendUserInput(stale.taskId, { content: "done", substantive: false, replyToRequestId: "old:answered" });
      const staleRow = inputRows(env, stale)[0];
      await env.router.appendUserInput(c.taskId, { content: "Answered", substantive: false, replyToRequestId: "columns" });
      expect(env.store.getTask(c.taskId)!.pendingInputRequestJson).toBeNull();
      const originalPending = env.store.getTask(b.taskId)!.pendingInputRequestJson;
      const ownerRow = inputRows(env, a)[0], retryRow = inputRows(env, retry)[0];
      const missingRows = [inputRows(env, b)[0], inputRows(env, c)[0]];
      await client.stop(); await env.close(); closed = true;

      // Construct the precise alpha.53 persisted state using actual rows produced
      // by delivery, preserving message history and pending correlation. Old root
      // keys were globally unique; B and C would have silently lost their rows.
      const db = new Database(tmp.dbPath);
      try {
        const oldKey = (row: typeof ownerRow, id: string, status: "sent" | "pending") => {
          const key = "needs_input:" + id;
          db.prepare("UPDATE notifications SET idempotency_key=?, payload_json=?, status=? WHERE notification_id=?")
            .run(key, JSON.stringify({ ...JSON.parse(row.payloadJson), idempotencyKey: key }), status, row.notificationId);
        };
        oldKey(ownerRow, "columns", "sent");
        oldKey(retryRow, "old-retry", "pending");
        oldKey(staleRow, "old:answered", "pending");
        for (const row of missingRows) db.prepare("DELETE FROM notifications WHERE notification_id=?").run(row.notificationId);
      } finally { db.close(); }

      env = await startTestRouter({ dbPath: tmp.dbPath, heartbeatTimeoutMs: 30_000 }); closed = false;
      client = worker(env, adapter); await client.connect();
      await waitUntil(() => env.store.getAttempt(retry.attemptId)?.status !== "NEEDS_RECONCILE");
      await env.router.flushPendingNotifications();
      expect(delivered(env).map(p => p.idempotencyKey)).toEqual(["needs_input:old-retry"]);
      expect(inputRows(env, stale)[0]).toMatchObject({ idempotencyKey: "needs_input:old:answered", status: "suppressed" });
      expect((await send(env, { ...first, ...envelope() })).stage).toBe("processed");
      expect((await send(env, first)).stage).toBe("duplicate");
      expect((await send(env, { ...first, ...envelope(), prompt: "Changed legacy question" })).stage).toBe("rejected");
      expect((await send(env, { ...pending, ...envelope() })).stage).toBe("processed");
      expect(inputRows(env, a)[0].idempotencyKey).toBe("needs_input:columns");
      expect(inputRows(env, retry)[0].idempotencyKey).toBe("needs_input:old-retry");
      expect(inputRows(env, retry)[0].status).toBe("sent");

      expect((await send(env, { ...missed, ...envelope() })).stage).toBe("processed");
      expect(inputRows(env, b)).toHaveLength(1);
      expect(inputRows(env, b)[0].idempotencyKey).not.toBe("needs_input:columns");
      expect(env.store.getTask(b.taskId)?.pendingInputRequestJson).toBe(originalPending);
      expect((await send(env, { ...answered, ...envelope() })).stage).toBe("processed");
      expect(inputRows(env, c)).toHaveLength(0);
      expect(env.store.getTask(c.taskId)?.pendingInputRequestJson).toBeNull();

      // A genuinely new question with the same request ID is not masked by
      // either the old sent key or the other attempt's newer scoped key.
      const d = await admit(env, "legacy-unrelated-new");
      expect((await send(env, question(d, "New question D"))).stage).toBe("processed");
      expect(inputRows(env, d)).toHaveLength(1);
      expect(delivered(env).map(p => p.taskId)).toEqual([retry.taskId, b.taskId, d.taskId]);

      await client.stop(); await env.close(); closed = true;
      env = await startTestRouter({ dbPath: tmp.dbPath, heartbeatTimeoutMs: 30_000 }); closed = false;
      client = worker(env, adapter); await client.connect();
      expect((await send(env, { ...missed, ...envelope() })).stage).toBe("processed");
      expect((await send(env, { ...pending, ...envelope() })).stage).toBe("processed");
      await env.router.flushPendingNotifications();
      expect(delivered(env)).toHaveLength(0);
      expect(inputRows(env, b)).toHaveLength(1);
    } finally { if (!closed) { await client.stop(); await env.close(); } tmp.cleanup(); }
  });

  it("keeps request notifications independent of opt-in decision policy and prevents concurrent in-process duplicate sends", async () => {
    const tmp = createTempDbPath();
    const env = await startTestRouter({ dbPath: tmp.dbPath, heartbeatTimeoutMs: 30_000 });
    const adapter = new SimulatedWorkerAdapter({ mode: "controlled" });
    const client = worker(env, adapter);
    let unblock!: () => void, didEnter!: () => void;
    const blocked = new Promise<void>(resolve => { unblock = resolve; });
    const entered = new Promise<void>(resolve => { didEnter = resolve; });
    let firstCalls = 0, target: Target | undefined, otherCalls = 0;
    try {
      await env.plugins.use(definePlugin({
        name: "delayed-question-fixture",
        register(ctx) {
          ctx.registerNotificationPolicy?.(createActionableNotificationPolicy({ graceMs: 60_000 }));
          ctx.registerNotifier({ name: "slow", async notify(payload) {
            if (payload.kind !== "needs_input") return;
            if (payload.taskId !== target?.taskId) { otherCalls++; return; }
            firstCalls++; didEnter(); await blocked;
          } });
        },
      }));
      await client.connect();
      target = await admit(env, "concurrent-first");
      const other = await admit(env, "concurrent-second");
      const first = question(target, "First");
      const inFlight = send(env, first);
      await entered;
      const replay = await send(env, { ...first, ...envelope() });
      expect(replay.stage).toBe("processed");
      expect((await send(env, question(other, "Second"))).stage).toBe("processed");
      expect(firstCalls).toBe(1);
      expect(otherCalls).toBe(1);
      unblock();
      expect((await inFlight).stage).toBe("processed");
      expect(inputRows(env, target)[0].status).toBe("sent");
      expect(inputRows(env, other)[0].status).toBe("sent");
      expect(delivered(env)).toHaveLength(2);
    } finally { unblock(); await client.stop(); await env.close(); tmp.cleanup(); }
  });
});
