import { once } from "node:events";
import { setImmediate as turn } from "node:timers/promises";
import { describe, expect, it, vi } from "vitest";
import type { TaskPacket } from "../src/protocol/index.js";
import { defineSuperAgentWorker, executionResource, type SuperAgentWorkerOptions } from "../src/sdk/agent-execution.js";
import { waitId } from "../src/sdk/super-agent-worker.js";
import type { WorkerExecutionCallbacks } from "../src/worker-sdk/index.js";

const workerId = "worker", taskId = "tsk_ret_books", attemptId = "attempt";
const plan = { goal: "Find books", steps: ["List titles"] };
const memory = { maxBytes: 4096, softFraction: .6, hardFraction: .95 };
const prompt = "Shelf?", checkpoint = { revision: "v1", json: '"pending"' };
const update = { taskId, attemptId, inputVersion: 2, content: "blue", substantive: true };

function gate() {
  let release!: () => void;
  const promise = new Promise<void>(resolve => { release = resolve; });
  return { promise, release };
}

type Worker = SuperAgentWorkerOptions<string>;
function fixture(execute: Worker["execute"] = (_, { ask }) => ask(prompt, "pending"), options: {
    planner?: Worker["planner"]; resume?: NonNullable<Worker["continuation"]>["resume"];
    summarize?: NonNullable<Worker["memory"]>["summarize"]; withdrawal?: boolean;
  } = {}) {
  const { planner, withdrawal = true, summarize } = options;
  const resume = vi.fn<NonNullable<Worker["continuation"]>["resume"]>(options.resume ?? (() => "resumed"));
  const packet: TaskPacket = {
    taskId, attemptId, inputVersion: 1, phase: "execute", goal: plan.goal,
    authScope: { mode: "read_only", allowedResources: ["books"], allowedActions: [], forbiddenActions: [] },
    deliverableSpec: { outputFormat: "text" }, context: { agent: {
      route: { name: "catalog", scope: "books", revision: "source1", policyRevision: "p1", threadKey: "thread",
        relationKey: "relation", localWorkKey: "local", summary: "Books", isBot: false, ...(withdrawal && { withdrawal }),
        execution: executionResource("catalog", "books", "v1", !!planner, "v1", memory, false) },
      plan, request: plan.goal, input: plan.goal, version: 1, continuationRevision: "v1", memory,
      ...(planner && { planVersion: 1 }),
    } },
  };
  const callbacks = {
    resultSubmitter: { taskId, attemptId, inputVersion: 1, submit: vi.fn(), withProvenance: vi.fn() },
    reportStarted: vi.fn(), reportFailed: vi.fn(), reportProgress: vi.fn(),
    readAgentOriginal: vi.fn<NonNullable<WorkerExecutionCallbacks["readAgentOriginal"]>>(),
    requestInput: vi.fn<WorkerExecutionCallbacks["requestInput"]>(async () => {}),
    deliverResult: vi.fn<WorkerExecutionCallbacks["deliverResult"]>(async () => {}),
  } satisfies WorkerExecutionCallbacks;
  const run = vi.fn(execute);
  const client = defineSuperAgentWorker<string>({
    name: "catalog", scope: "books", revision: "v1", planner, execute: run, memory: { ...memory, summarize },
    continuation: { revision: "v1", parse: String, resume },
  })({ workerId, routerUrl: "http://127.0.0.1", authToken: "fixture" });
  const adapter = client["adapter"];
  const requestId = waitId(workerId, packet, prompt, checkpoint);
  const restore = () => adapter.restoreWaiting!({ packet, prompt, requestId, checkpoint }, callbacks);
  const start = () => adapter.startAttempt(packet, callbacks);
  const answer = () => adapter.appendInput!({ ...update, inReplyToRequestId: requestId });
  const cancel = () => adapter.cancelAttempt!(attemptId, "withdraw");
  const query = () => adapter.queryAttempt!(attemptId, attemptId);
  return { start, restore, answer, cancel, query, adapter, callbacks, run, resume };
}

const stopped = { found: true, querySupported: true, state: "cancelled", executionHandle: attemptId, inputVersion: 1 };

describe("private Worker withdrawal", () => {
  it.each(["live", "restored", "live answer queued", "restored answer queued"])("unparks a %s question without invoking stale work", async mode => {
    const h = fixture();
    expect(h.adapter.capabilities.supportsCancel).toBe(true);
    if (mode.startsWith("live")) {
      await h.start();
      await turn();
      expect(h.callbacks.requestInput).toHaveBeenCalledOnce();
    } else expect(h.restore()).toBe(true);
    expect(await h.query()).toMatchObject({ state: "waiting" });
    if (mode.endsWith("queued")) expect(await h.answer()).toEqual({ stage: "processed" });
    expect(await h.cancel()).toEqual({ status: "cancel_confirmed" });
    await turn();
    expect(await h.query()).toEqual({ ...stopped, inputVersion: mode.endsWith("queued") ? 2 : 1 });
    expect(await h.adapter.listActiveExecutions!()).toEqual([]);
    expect(await h.answer()).toEqual({ stage: "rejected" });
    expect(h.restore()).toBe(false);
    expect(await h.start()).toMatchObject({ accepted: false });
    expect(h.resume).not.toHaveBeenCalled();
    expect(h.callbacks.reportFailed).not.toHaveBeenCalled();
    expect(h.callbacks.deliverResult).not.toHaveBeenCalled();
  });

  it.each([true, false])("fences a late plan and tracks its underlying promise with withdrawal=%s", async enabled => {
    const held = gate();
    const planner = vi.fn<NonNullable<SuperAgentWorkerOptions["planner"]>>(async () => {
      await held.promise; return plan;
    });
    const first = fixture(undefined, { planner, withdrawal: enabled });
    await first.start();
    await turn();
    expect(await first.cancel()).toEqual({ status: enabled ? "cancel_requested" : "cancel_confirmed" });
    expect(planner.mock.calls[0][1].signal.aborted).toBe(true);
    held.release();
    await turn();
    expect(first.run).not.toHaveBeenCalled();
    expect(await first.query()).toEqual(stopped);
  });

  it("signals an executing cooperative callback", async () => {
    const second = fixture(async (_, { signal }) => { await once(signal, "abort"); return "discard"; });
    await second.start();
    await turn();
    expect(await second.cancel()).toEqual({ status: "cancel_confirmed" });
    expect(second.run.mock.calls[0][1].signal.aborted).toBe(true);
    expect(second.callbacks.deliverResult).not.toHaveBeenCalled();
  });

  it("waits for the underlying summary callback even after the working view is closed", async () => {
    const held = gate();
    const summarize = vi.fn<NonNullable<NonNullable<Worker["memory"]>["summarize"]>>(async () => {
      await held.promise; return "late";
    });
    const h = fixture(async (_, { signal }) => { await once(signal, "abort"); return "discard"; }, { summarize });
    await h.start();
    await turn();
    await h.adapter.appendInput!({ ...update, content: "a".repeat(1400) });
    await turn();
    await turn();
    expect(await h.cancel()).toEqual({ status: "cancel_requested" });
    expect(summarize.mock.calls[0][1].aborted).toBe(true);
    held.release();
    await turn();
    expect(await h.query()).toEqual({ ...stopped, inputVersion: 2 });
    expect(h.callbacks.deliverResult).not.toHaveBeenCalled();
  });

  it("suppresses progress on a failed recall after withdrawal", async () => {
    const lost = gate();
    const h = fixture(async job => (await job.memory!.recall(1)).input);
    h.callbacks.readAgentOriginal.mockImplementation(async () => { await lost.promise; throw Error("lost"); });
    await h.start();
    await turn();
    expect(await h.cancel()).toEqual({ status: "cancel_requested" });
    lost.release();
    await turn();
    expect(await h.query()).toEqual(stopped);
    expect(h.callbacks.reportProgress).not.toHaveBeenCalled();
    expect(h.callbacks.reportFailed).not.toHaveBeenCalled();
    expect(h.callbacks.deliverResult).not.toHaveBeenCalled();
  });

  it.each(["execute", "resume", "superseded", "abandoned wait"])("keeps a pending %s callback visible until it settles", async mode => {
    const held = gate();
    const finish = async () => { await held.promise; return "discard"; };
    const h = fixture(async (job, { ask, signal }) => {
      if (mode === "abandoned wait") void ask(prompt, "pending");
      if (job.inputVersion === 2) { await once(signal, "abort"); return "discard"; }
      return finish();
    }, { resume: finish });
    const inputVersion = mode === "superseded" || mode === "resume" ? 2 : 1;
    if (mode === "resume") {
      expect(h.restore()).toBe(true);
      await h.answer();
    } else await h.start();
    await turn();
    if (mode === "superseded") {
      expect(await h.adapter.appendInput!(update)).toEqual({ stage: "processed" });
      await turn();
    }
    expect(await h.cancel()).toEqual({ status: "cancel_requested" });
    expect(await h.query()).toEqual({ ...stopped, state: "running", inputVersion });
    expect(await h.adapter.listActiveExecutions!()).toEqual([{ attemptId, executionHandle: attemptId, state: "running", inputVersion }]);
    if (mode === "resume") expect(h.resume.mock.calls[0][2].signal.aborted).toBe(true);
    else {
      const { ask, signal } = h.run.mock.calls[0][1];
      expect(signal.aborted).toBe(true);
      expect(() => ask("Late?", "unsafe")).toThrow();
    }
    expect(await h.answer()).toEqual({ stage: "rejected" });
    held.release();
    await turn();
    expect(await h.query()).toEqual({ ...stopped, inputVersion });
    expect(await h.cancel()).toEqual({ status: "cancel_confirmed" });
    expect(h.callbacks.deliverResult).not.toHaveBeenCalled();
    expect(h.callbacks.reportFailed).not.toHaveBeenCalled();
    expect(h.callbacks.reportProgress).not.toHaveBeenCalled();
  });

  it("does not confirm a missing execution or allow a delayed assignment or checkpoint", async () => {
    const h = fixture();
    expect(await h.cancel()).toEqual({ status: "not_found" });
    expect(await h.query()).toEqual({ found: false, querySupported: true });
    expect(await h.start()).toMatchObject({ accepted: false });
    expect(h.restore()).toBe(false);
    expect(h.run).not.toHaveBeenCalled();
  });
});
