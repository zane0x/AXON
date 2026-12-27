import { describe, expect, it, onTestFinished } from "vitest";
import { SimulatedWorkerAdapter } from "../examples/sim-worker/simulated-worker.js";
import type { AttemptRecord, MessageRecord, NotificationRecord, TaskRecord } from "../src/core/index.js";
import { inspectTaskAttention } from "../src/sdk/index.js";
import { WorkerClient } from "../src/worker-sdk/index.js";
import { createTempDbPath, startTestRouter, waitUntil } from "./helpers.js";

type Detail = { task: TaskRecord; attempts: AttemptRecord[]; messages: MessageRecord[]; notifications: NotificationRecord[] };
type Kind = "clarification" | "permission" | "decision";
const unknown = { state: "unknown", question: "unknown" };
const clear = { state: "clear", question: "none" };
const inactive = { state: "inactive", question: "none" };
const stop = (question: string) => ({ state: "stop_pending", question });

async function fixture(inputAckGranularity: "processed" | "submitted" = "processed", supportsAppendInput = true) {
  const tmp = createTempDbPath();
  let time = 100_000;
  const env = await startTestRouter({ dbPath: tmp.dbPath, now: () => new Date(time), heartbeatTimeoutMs: 1_000_000 });
  const adapter = new SimulatedWorkerAdapter({ capabilities: { supportsCancel: false, supportsAppendInput, inputAckGranularity } });
  const client = new WorkerClient({
    workerId: "w-1", routerUrl: env.addr.url, adapter, authToken: "test-secret-token", autoReconnect: false,
  });
  onTestFinished(async () => { await client.stop(); await env.close(); tmp.cleanup(); });
  await client.connect();
  const admitted = await env.router.ingestEvent({
    source: "alertmanager", kind: "panic_alert",
    payload: { service: "attention", panicType: "fixture", topFrame: "test.go:1" },
  });
  const taskId = admitted.taskId!;
  const task = () => env.store.getTask(taskId)!;
  await waitUntil(() => task().status === "RUNNING");
  const attemptId = task().activeAttemptId!;
  const execution = adapter.executions.get(attemptId)!;
  const detail = async (): Promise<Detail> => {
    const response = await fetch(env.addr.url + "/api/v1/tasks/" + taskId, {
      headers: { authorization: "Bearer test-secret-token" },
    });
    expect(response.ok).toBe(true);
    return response.json();
  };
  return {
    detail,
    async ask(kind: Kind, requestId = "q", elapsed = 100) {
      time += elapsed;
      const count = () => env.store.listMessagesByTask(taskId).filter(m => m.attemptId === attemptId &&
        m.msgType === "attempt.request_input" && m.deliveryState === "processed" &&
        JSON.parse(m.payloadJson).requestId === requestId).length;
      const before = count();
      await execution.callbacks.requestInput({ requestId, kind, prompt: "Private fixture?", options: ["b", "a"] });
      await waitUntil(() => count() > before);
      return detail();
    },
    async progress() {
      const checkpoint = "p-" + (time += 100);
      await adapter.emitProgress(attemptId, checkpoint, "Working");
      await waitUntil(() => env.store.getAttempt(attemptId)?.lastCheckpointId === checkpoint);
      return detail();
    },
    async retry() {
      time += 100;
      await execution.callbacks.reportFailed("synthetic failure");
      await waitUntil(() => task().status === "FAILED");
      const failed = await detail();
      const next = env.router.retryTask(taskId, { reason: "synthetic retry" }).dispatchedAttemptId!;
      await waitUntil(() => task().status === "RUNNING" && task().activeAttemptId === next);
      time += 100;
      await adapter.executions.get(next)!.callbacks.requestInput({ requestId: "q", kind: "permission", prompt: "New?" });
      await waitUntil(() => task().status === "WAITING_INPUT");
      return { failed, fresh: await detail() };
    },
    async reply(replyToRequestId: string, substantive = false, elapsed = 100) {
      time += elapsed;
      const before = execution.appendedInputs.length;
      await env.router.appendUserInput(taskId, { content: "fixture", substantive, replyToRequestId });
      if (supportsAppendInput) await waitUntil(() => execution.appendedInputs.length > before &&
        env.store.getAttempt(attemptId)?.acceptedInputVersion === task().inputVersion);
      return detail();
    },
    async cancel() {
      time += 100;
      const cancel = env.router.requestCancel(taskId, "operator stop");
      await waitUntil(() => env.store.getMessage(cancel.messageId!)?.deliveryState === "unsupported");
      return async () => {
        await env.router.handleWorkerMessage("w-1", {
          type: "attempt.cancel_ack", taskId, attemptId, inReplyTo: cancel.messageId!,
          messageId: "confirmed", timestamp: new Date(time += 100).toISOString(), status: "cancel_confirmed",
        });
        return detail();
      };
    },
  };
}

describe("inspectTaskAttention (#182)", () => {
  it.each(["clarification", "permission", "decision"] as const)(
    "tracks a real %s despite progress, then distinguishes a reply from an unconfirmed stop", async kind => {
      const f = await fixture();
      expect(inspectTaskAttention(await f.detail())).toStrictEqual(clear);
      const asked = await f.ask(kind);
      expect(inspectTaskAttention(asked)).toStrictEqual({ state: "question", question: kind });
      const running = await f.progress();
      expect([running.task.status, running.attempts[0].status]).toEqual(["RUNNING", "RUNNING"]);
      expect(inspectTaskAttention(running)).toStrictEqual({ state: "question", question: kind });
      expect(inspectTaskAttention(await f.reply("q"))).toStrictEqual(clear);
      expect(inspectTaskAttention(await f.progress())).toStrictEqual(clear);
      await f.ask(kind, "next");
      await f.progress();
      const confirm = await f.cancel();
      const stopping = await f.progress();
      expect(stopping.task.status).toBe("RUNNING");
      expect(inspectTaskAttention(stopping)).toStrictEqual(stop(kind));
      const confirmed = await confirm();
      expect(confirmed.task.pendingInputRequestJson).toBeTruthy();
      expect(inspectTaskAttention(confirmed)).toStrictEqual(inactive);
    });

  it("keeps a stop without a question and refuses to invent a kind from broken evidence", async () => {
    const f = await fixture();
    await f.cancel();
    const d = await f.progress();
    expect(inspectTaskAttention(d)).toStrictEqual(stop("none"));
    for (const pendingInputRequestJson of [undefined, "{", "null", "{}", 42]) {
      expect(inspectTaskAttention({ ...d, task: { ...d.task, pendingInputRequestJson } })).toStrictEqual(stop("unknown"));
    }
    expect(inspectTaskAttention({ ...d, attempts: [...d.attempts, ...d.attempts] })).toStrictEqual(unknown);
    // An unresolved cancel in the history conflicts with an apparently live snapshot.
    expect(inspectTaskAttention({ ...d, attempts: [{ ...d.attempts[0], status: "RUNNING" }] })).toStrictEqual(unknown);
  });

  it("does not present a late question after the same Worker reported cancellation unsupported", async () => {
    const f = await fixture();
    const confirm = await f.cancel();
    const d = await f.ask("permission");
    const [attempt] = d.attempts;
    const cancel = d.messages.find(m => m.msgType === "attempt.cancel")!;
    const ack = d.messages.find(m => m.msgType === "attempt.cancel_ack")!;
    const owner = { taskId: d.task.taskId, attemptId: attempt.attemptId, workerId: attempt.workerId };
    expect(cancel).toMatchObject({ ...owner, direction: "outbound", deliveryState: "unsupported" });
    expect(ack).toMatchObject({ ...owner, direction: "inbound", deliveryState: "processed" });
    expect(JSON.parse(ack.payloadJson)).toMatchObject({ inReplyTo: cancel.messageId, status: "unsupported" });
    if (attempt.status === "CANCEL_REQUESTED") {
      // A Router that retained the stop may have recorded the late envelope without opening a question.
      expect(inspectTaskAttention(d)).toStrictEqual(stop("none"));
    } else {
      // alpha.59 can overwrite both statuses without settling the cancellation.
      expect([d.task.status, attempt.status]).toEqual(["WAITING_INPUT", "WAITING_INPUT"]);
      expect(inspectTaskAttention(d)).toStrictEqual(unknown);
      expect(inspectTaskAttention(await f.progress())).toStrictEqual(unknown);
      expect(inspectTaskAttention(await f.reply("q"))).toStrictEqual(unknown);
    }
    expect(inspectTaskAttention(await confirm())).toStrictEqual(inactive);
  });

  it("preserves the verified question if a later envelope was recorded without replacing it during a stop", async () => {
    const f = await fixture();
    await f.ask("decision");
    await f.cancel();
    const stopped = await f.detail();
    const late = await f.ask("clarification", "late");
    expect(inspectTaskAttention({ ...stopped, messages: late.messages })).toStrictEqual(stop("decision"));
    expect(inspectTaskAttention({ ...stopped, messages: [] })).toStrictEqual(stop("unknown"));
  });

  it("separates attempts reusing a request ID and ignores historical stops and notifications", async () => {
    const f = await fixture();
    const old = await f.ask("decision");
    await f.cancel();
    const { failed, fresh } = await f.retry();
    expect(inspectTaskAttention(failed)).toStrictEqual(inactive);
    expect(inspectTaskAttention({ ...fresh, messages: [...fresh.messages].reverse(), notifications: [] }))
      .toStrictEqual({ state: "question", question: "permission" });
    expect(inspectTaskAttention({ ...fresh, task: { ...fresh.task, pendingInputRequestJson: old.task.pendingInputRequestJson } }))
      .toStrictEqual(unknown);
  });

  it.each(["clarification", "permission", "decision"] as const)(
    "rejects ambiguous same-tick legacy %s retries even without an outbound answer", async kind => {
      for (const answered of [true, false]) {
        const f = await fixture("processed", false);
        const first = await f.ask(kind);
        const pending = JSON.parse(first.task.pendingInputRequestJson!);
        if (answered) expect((await f.reply("q", false, 0)).task.pendingInputRequestJson).toBeNull();
        const replay = await f.ask(kind, "q", 0);
        const wires = replay.messages.filter(m => m.msgType === "attempt.request_input" && m.deliveryState === "processed");
        expect(wires).toHaveLength(2);
        expect(wires[0].createdAt).toBe(wires[1].createdAt);
        expect(replay.messages.some(m => m.msgType === "attempt.append_input")).toBe(false);
        const retry = wires.find(m => m.messageId !== pending.requestMessageId)!;
        const notice = replay.notifications.find(n => n.kind === "needs_input")!;
        expect(notice.idempotencyKey).toMatch(/^needs_input_v2:/);
        expect(replay.task.pendingInputRequestJson).toBe(answered ? null : first.task.pendingInputRequestJson);

        // alpha.36 and .48 replace the pending wire ID even if an answer cleared it.
        const idempotencyKey = "needs_input:q";
        const legacy = { ...notice, idempotencyKey,
          payloadJson: JSON.stringify({ ...JSON.parse(notice.payloadJson), idempotencyKey }) };
        const pendingInputRequestJson = JSON.stringify({ ...pending, requestMessageId: retry.messageId });
        for (const d of [replay, await f.progress()]) {
          for (const messages of [d.messages, [...d.messages].reverse()]) {
            const current = { ...d, messages };
            expect(inspectTaskAttention(current)).toStrictEqual(answered
              ? (d.task.status === "RUNNING" ? clear : unknown) : { state: "question", question: kind });
            expect(inspectTaskAttention({ ...current, task: { ...d.task, pendingInputRequestJson },
              notifications: [legacy] })).toStrictEqual(unknown);
          }
        }
      }
    });

  it("requires the exact v2 retry identity in a tie and still gives a stop precedence", async () => {
    const f = await fixture();
    await f.ask("permission");
    const d = await f.ask("permission", "q", 0);
    const n = d.notifications.find(row => row.kind === "needs_input")!;
    const payload = JSON.parse(n.payloadJson);
    const idempotencyKey = "needs_input_v2:" + "0".repeat(64);
    for (const notifications of [undefined, [], [n, n], [{ ...n, attemptId: "old" }], [{ ...n, payloadJson: "{" }],
      [n, { ...n, idempotencyKey: "needs_input:q" }], [{ ...n, createdAt: new Date(0).toISOString() }],
      [{ ...n, payloadJson: JSON.stringify({ ...payload, details: { ...payload.details, requestId: "other" } }) }],
      [{ ...n, idempotencyKey, payloadJson: JSON.stringify({ ...payload, idempotencyKey }) }]]) {
      expect(inspectTaskAttention({ ...d, notifications })).toStrictEqual(unknown);
    }
    const pending = JSON.parse(d.task.pendingInputRequestJson!);
    const messages = d.messages.filter(m => m.messageId !== pending.requestMessageId);
    expect(inspectTaskAttention({ ...d, messages })).toStrictEqual(unknown);
    const confirm = await f.cancel();
    const stopped = await f.detail();
    expect(inspectTaskAttention(stopped)).toStrictEqual(stop("permission"));
    expect(inspectTaskAttention({ ...stopped, notifications: [] })).toStrictEqual(stop("unknown"));
    expect(inspectTaskAttention(await confirm())).toStrictEqual(inactive);
  });

  it("rejects a pointer moved to a later retry even with a v2 key", async () => {
    const f = await fixture();
    const first = await f.ask("decision");
    const d = await f.ask("decision", "q", 20);
    const pending = JSON.parse(first.task.pendingInputRequestJson!);
    const retry = d.messages.find(m => m.msgType === "attempt.request_input" && m.messageId !== pending.requestMessageId)!;
    expect(inspectTaskAttention({ ...d, notifications: [] })).toStrictEqual({ state: "question", question: "decision" });
    const pendingInputRequestJson = JSON.stringify({ ...pending, requestMessageId: retry.messageId, requestedAt: retry.createdAt });
    expect(inspectTaskAttention({ ...d, task: { ...d.task, pendingInputRequestJson } })).toStrictEqual(unknown);
  });

  it("accepts a distinct replacement request ID at the same time without a notice", async () => {
    const f = await fixture();
    await f.ask("permission");
    const d = await f.ask("decision", "other", 0);
    expect(inspectTaskAttention({ ...d, messages: [...d.messages].reverse(), notifications: [] }))
      .toStrictEqual({ state: "question", question: "decision" });
  });

  it("distinguishes an exact logical replay from a stale or answered binding", async () => {
    const f = await fixture();
    const a = await f.ask("permission");
    const b = await f.ask("decision", "next");
    const restore = (d: Detail) => ({ ...d, task: { ...d.task, pendingInputRequestJson: a.task.pendingInputRequestJson } });
    expect(inspectTaskAttention(restore(b))).toStrictEqual(unknown);
    const original = a.messages.find(m => m.msgType === "attempt.request_input")!;
    const replay = { ...original, messageId: "replay", createdAt: b.task.updatedAt,
      payloadJson: JSON.stringify({ ...JSON.parse(original.payloadJson), messageId: "replay" }) };
    expect(inspectTaskAttention({ ...b, messages: [...b.messages, replay] }))
      .toStrictEqual({ state: "question", question: "decision" });
    const answered = await f.reply("next");
    expect(inspectTaskAttention({ ...answered, task: { ...answered.task, pendingInputRequestJson: b.task.pendingInputRequestJson } }))
      .toStrictEqual(unknown);
  });

  it.each(["processed", "submitted"] as const)("binds a fresh question after a %s revision", async stage => {
    const f = await fixture(stage);
    await f.ask("decision");
    const stale = await f.reply("unrelated", true);
    expect(stale.task.pendingInputRequestJson).toBeTruthy();
    expect(stale.task.inputVersion).toBe(2);
    expect(inspectTaskAttention(stale)).toStrictEqual(unknown);
    const fresh = await f.ask("permission", "revision");
    expect(inspectTaskAttention(fresh)).toStrictEqual({ state: "question", question: "permission" });
    const append = fresh.messages.find(m => m.msgType === "attempt.append_input")!;
    expect(append.deliveryState).toBe(stage);
    const rest = fresh.messages.filter(m => m !== append);
    for (const changes of [[], [append, append], [{ ...append, payloadJson: "{" }],
      [{ ...append, deliveryState: "received" }], [{ ...append, workerId: "wrong" }],
      [{ ...append, updatedAt: JSON.parse(fresh.task.pendingInputRequestJson!).requestedAt }]]) {
      expect(inspectTaskAttention({ ...fresh, messages: [...rest, ...changes] })).toStrictEqual(unknown);
    }
    expect(inspectTaskAttention(await f.reply("revision", true))).toStrictEqual(clear);
    expect(inspectTaskAttention(await f.ask("clarification", "third")))
      .toStrictEqual({ state: "question", question: "clarification" });
  });

  it("checks the exact unique inbound binding, even when a notification exists", async () => {
    const f = await fixture();
    await f.ask("clarification");
    const d = await f.progress();
    const pending = JSON.parse(d.task.pendingInputRequestJson!);
    const row = d.messages.find(m => m.messageId === pending.requestMessageId)!;
    const wire = JSON.parse(row.payloadJson);
    const rest = d.messages.filter(m => m !== row);
    for (const bad of [{ direction: "outbound" }, { workerId: "other" }, { taskId: "other" }, { attemptId: "other" },
      { deliveryState: "rejected" }, { msgType: "attempt.status" }, { payloadJson: "{" }, { createdAt: "invalid" },
      ...[{ messageId: "other" }, { type: "attempt.status" }, { taskId: "other" }, { attemptId: "other" },
        { requestId: "other" }, { prompt: "Different" }, { kind: "permission" }, { options: ["a", "b"] },
        { options: undefined }].map(change => ({ payloadJson: JSON.stringify({ ...wire, ...change }) }))]) {
      expect(inspectTaskAttention({ ...d, messages: [...rest, { ...row, ...bad }] })).toStrictEqual(unknown);
    }
    for (const messages of [undefined, null, rest, [...d.messages, row], [...d.messages, { ...row, workerId: "other" }]]) {
      expect(inspectTaskAttention({ ...d, messages })).toStrictEqual(unknown);
    }
    await f.cancel();
    expect(inspectTaskAttention({ ...await f.detail(), messages: rest })).toStrictEqual(stop("unknown"));
  });

  it("rejects stale, ambiguous and malformed snapshots and never returns task data", async () => {
    const f = await fixture();
    const d = await f.ask("decision");
    const a = d.attempts[0];
    const pending = JSON.parse(d.task.pendingInputRequestJson!);
    const changeTask = (patch: object) => ({ ...d, task: { ...d.task, ...patch } });
    for (const patch of [{ activeAttemptId: null }, { activeAttemptId: "old" }, { phase: "new" }, { inputVersion: 2 },
      { pendingInputRequestJson: null }, { pendingInputRequestJson: "broken" }, { status: "UNKNOWN" },
      ...[{ requestMessageId: undefined }, { attemptId: "old" }, { requestedAt: "invalid" }, { kind: "other" }]
        .map(p => ({ pendingInputRequestJson: JSON.stringify({ ...pending, ...p }) }))]) {
      expect(inspectTaskAttention(changeTask(patch))).toStrictEqual(unknown);
    }
    for (const patch of [{ taskId: "wrong" }, { workerId: "wrong" }, { phase: "other" }, { status: "NEEDS_RECONCILE" },
      { dispatchedInputVersion: 2 }, { acceptedInputVersion: 0 }, { packetJson: "null" }]) {
      expect(inspectTaskAttention({ ...d, attempts: [{ ...a, ...patch }] })).toStrictEqual(unknown);
    }
    for (const attempts of [[], [null], [a, a], [a, { ...a, workerId: "other" }]]) {
      expect(inspectTaskAttention({ ...d, attempts })).toStrictEqual(unknown);
    }
    const replaced = { ...a, attemptId: "next", packetJson: JSON.stringify({ ...JSON.parse(a.packetJson), attemptId: "next" }) };
    expect(inspectTaskAttention({ ...changeTask({ activeAttemptId: "next" }), attempts: [{ ...a, status: "FAILED" }, replaced] }))
      .toStrictEqual(unknown);
    for (const status of ["COMPLETED", "FAILED", "CANCELLED"]) {
      expect(inspectTaskAttention(changeTask({ status, activeAttemptId: null }))).toStrictEqual(inactive);
    }
    const before = structuredClone(d);
    Object.freeze(d.task);
    Object.freeze(d.messages);
    const expected = { state: "question", question: "decision" };
    expect(inspectTaskAttention(d)).toStrictEqual(expected);
    expect(inspectTaskAttention(d)).toStrictEqual(expected);
    expect(d).toEqual(before);
  });

  it("does not throw or invoke accessors on invalid input", () => {
    let reads = 0;
    const getter = { get task() { reads++; throw new Error("private"); } };
    const cyclic: Record<string, unknown> = {};
    cyclic.task = cyclic;
    for (const value of [null, undefined, true, 1, [], "text", {}, Symbol(), cyclic, getter,
      Object.create({ task: { status: "COMPLETED" } }), Proxy.revocable({}, { getOwnPropertyDescriptor() { throw 1; } }).proxy]) {
      expect(inspectTaskAttention(value)).toStrictEqual(unknown);
    }
    expect(reads).toBe(0);
  });
});
