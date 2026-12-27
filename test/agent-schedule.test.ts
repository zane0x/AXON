import { setTimeout as delay } from "node:timers/promises";
import { describe, expect, it, onTestFinished, vi } from "vitest";
import { HttpWsServer, PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import { defineSuperAgentHost, defineSuperAgentWorker, type AgentConversationReply, type AgentInbox,
  type AgentJob, type AgentMessage, type AgentPlanner, type AgentReceive, type ReturnReply,
  type SuperAgentWorkerOptions } from "../src/sdk/index.js";
import { createTempDbPath, waitUntil } from "./helpers.js";
import { pinSchedule, PlannerSlot } from "../src/sdk/agent-schedule.js";

const desk = { conversationRef: "desk", principal: { actorId: "reader", verified: true } };
const at = (version: number) => `2026-01-01T08:00:00.00${version}+08:00`;
const message = (id: string, text = id, version = 1): AgentMessage => ({
  ...desk, id, text, kind: "request", occurredAt: at(version),
});
const update = (version: number, text = "New scope"): AgentMessage => ({
  ...message("edit-" + version, text, version), kind: "correction", replyTo: "inventory",
});
const quietMs = 200;

async function fixture(plannerTimeoutMs = 5000) {
  const tmp = createTempDbPath(), store = new SqliteStore(tmp.dbPath), plugins = new PluginRegistry();
  let receive!: AgentReceive, inbox!: AgentInbox;
  const grant = { member: true, scope: "public" };
  const turns: AgentConversationReply[] = [], replies: ReturnReply[] = [];
  const propose = vi.fn(() => ({ kind: "delegate" as const, scope: "public", summary: "List API" }));
  const verify = vi.fn((job: AgentJob, text: string) => text === job.input);
  const host = defineSuperAgentHost({
    plannerSchedule: { quietMs, maxWaitMs: 800 },
    name: "api", execution: { revision: "v1" }, ownership: "router", memory: {}, overview: true,
    source: { kind: "desk", instanceId: "test", revision: "one", selfActorId: "bot", principalId: "reader",
      start(fn, access) { receive = fn; inbox = access!; } },
    durableIntake: { ttlMs: 60_000, isMember: () => grant.member },
    readPolicy: () => ({ sourceEnabled: true, principalAuthorized: true, revision: "p1", allowedScopes: [grant.scope] }),
    conversation: { name: "desk", propose, replies: {}, questions: {}, authorize: () => true,
      deliver(reply) { turns.push(reply); return "sent"; } },
    withdrawal: { classifyReply: () => "confirm" },
    verify, authorize: () => true, deliver(reply) { replies.push(reply); return "sent"; },
  });
  await plugins.use(host.plugin);
  const workerId = "local", authToken = "test";
  let now = Date.parse("2026-01-01T00:00:01Z");
  const router = new RouterService({ store, plugins, allowedWorkers: [workerId], returnChannels: host.channels,
    now: () => new Date(now) });
  const server = new HttpWsServer({ router, host: "127.0.0.1", port: 0, authToken });
  const { url } = await server.start();
  const recalled: string[] = [];
  const planner = vi.fn<AgentPlanner>(async job => {
    if (job.inputVersion === 6) {
      for (let i = 1; i <= 6; i++) recalled.push((await job.memory!.recall(i)).input);
    }
    return { goal: job.input, steps: ["Read exports"] };
  });
  function holdNext() {
    const gate = Promise.withResolvers<void>();
    planner.mockImplementationOnce(async () => { await gate.promise; return { goal: "Old", steps: ["Stale"] }; });
    onTestFinished(() => gate.resolve());
    return gate.resolve;
  }
  const execute = vi.fn<SuperAgentWorkerOptions["execute"]>(async (job, { signal, ask }) => {
    if (job.request === "question") return ask("Which module?");
    if (job.request === "inventory" && job.inputVersion === 1)
      await new Promise(resolve => signal.addEventListener("abort", resolve, { once: true }));
    return job.goal;
  });
  const factory = defineSuperAgentWorker({ name: "api", revision: "v1", scope: "public", memory: {},
    planner, execute, plannerTimeoutMs, plannerSchedule: { quietMs, maxWaitMs: 800 },
  });
  const create = () => factory({ workerId, authToken, routerUrl: url, autoReconnect: false });
  const worker = create();
  onTestFinished(async () => { await worker.stop(); await server.stop(); store.close(); tmp.cleanup(); });
  await worker.connect();
  const start = async () => {
    const { taskId } = await receive(message("inventory"));
    await waitUntil(() => planner.mock.calls.length === 1 && store.getTask(taskId!)?.status === "RUNNING");
    return taskId!;
  };
  const attempt = (id: string) => store.listAttemptsByTask(id)[0];
  const correct = async (taskId: string, edit = update(2)) => {
    expect(await receive(edit)).toMatchObject({ taskId, disposition: "accepted_follow_up" });
    const version = store.getTask(taskId)!.inputVersion;
    await waitUntil(() => attempt(taskId).acceptedInputVersion === version);
  };
  return { worker, create, receive, inbox, grant, store, attempt, start, correct, holdNext,
    planner, execute, propose, verify, replies, turns, recalled,
    async checkStop() { now += 6000; await router.tickSupervisor(); } };
}

describe("scheduled private corrections", () => {
  it("pins bounded timings in the execution resource and rejects unsupported options", () => {
    const base = { name: "api", scope: "public", revision: "v1", memory: {},
      planner: () => ({ goal: "List", steps: ["Read"] }), execute: () => "Result" };
    const connection = { workerId: "local", authToken: "test", routerUrl: "http://127.0.0.1" };
    const opts = { quietMs: 5, maxWaitMs: 25 };
    const build = (plannerSchedule?: typeof opts) => defineSuperAgentWorker({ ...base, plannerSchedule });
    const resource = (factory: ReturnType<typeof build>) => factory(connection)["adapter"].capabilities.resources;
    const pinned = build(opts);
    opts.quietMs = 6;
    expect(resource(pinned)).toEqual(resource(build({ maxWaitMs: 25, quietMs: 5 })));
    expect(resource(pinned)).not.toEqual(resource(build(opts)));
    expect(resource(pinned)).not.toEqual(resource(build()));
    for (const change of [{ quietMs: 0 }, { quietMs: 2.5 }, { maxWaitMs: 5 }, { maxWaitMs: 30_001 },
      { maxWaitMs: Infinity }, { extra: 1 }]) expect(() => build({ ...opts, ...change })).toThrow();
    for (const change of [{ memory: undefined }, { planner: undefined }, { repair: true as const }]) {
      expect(() => defineSuperAgentWorker({ ...base, plannerSchedule: opts, ...change })).toThrow();
    }
  });

  it("uses one timer and bounds a continuous stream by the first correction in each window", () => {
    vi.useFakeTimers({ toFake: ["performance", "setTimeout", "clearTimeout"] });
    try {
      const slot = new PlannerSlot(pinSchedule({ quietMs: 40, maxWaitMs: 100 }), 1000);
      const starts: number[] = [];
      for (let version = 2; version <= 11; version++) {
        slot.correct(() => starts.push(version));
        expect(vi.getTimerCount()).toBe(1);
        vi.advanceTimersByTime(10);
      }
      expect(starts).toEqual([11]);
      slot.correct(() => starts.push(12));
      vi.advanceTimersByTime(39);
      expect(starts).toEqual([11]);
      vi.advanceTimersByTime(1);
      expect(starts).toEqual([11, 12]);
      slot.correct(() => starts.push(13));
      slot.cancel();
      expect(vi.getTimerCount()).toBe(0);
    } finally { vi.useRealTimers(); }
  });

  it("keeps six exact inputs and five individual processed acknowledgements for just two plans", async () => {
    const h = await fixture(), taskId = await h.start();
    await waitUntil(() => h.execute.mock.calls.length === 1);
    const inputs = [message("inventory"), update(2, "Exclude test.*"), update(3, "Include interfaces"),
      update(4, "Exclude 過去.*\nKeep docs."), update(5, "Sort exports"), update(6, "Use a table")];
    for (const edit of inputs.slice(1)) await h.correct(taskId, edit);
    expect(h.planner).toHaveBeenCalledOnce();
    expect(h.turns).toEqual([]);
    expect(h.replies).toEqual([]);
    const rows = h.store.listMessagesByTask(taskId);
    const appends = rows.filter(r => r.msgType === "attempt.append_input" && r.deliveryState === "processed");
    const acks = rows.filter(r => r.msgType === "message.ack" && r.direction === "inbound" &&
      r.deliveryState === "processed").map(r => JSON.parse(r.payloadJson));
    expect(appends).toHaveLength(5);
    inputs.forEach(({ occurredAt, text }, i) => {
      const version = i + 1;
      const index = h.store.returns!.inputAt!(taskId, version)!;
      expect(index.kind).toBe(i ? "correction" : "request");
      expect(h.store.getEventById(index.eventId)).toMatchObject({ taskId, occurredAt, rawText: text, routingStatus: "ROUTED" });
      if (!i) return;
      const append = appends[i - 1];
      expect(JSON.parse(append.payloadJson)).toMatchObject({ taskId, inputVersion: version, content: text });
      expect(acks.filter(a => a.targetMessageId === append.messageId)).toMatchObject([
        { stage: "processed", inputVersion: version, attemptId: append.attemptId },
      ]);
    });
    await waitUntil(() => h.replies.length > 0);
    expect(h.replies).toMatchObject([{ taskId, inputVersion: 6, kind: "result_ready", conclusion: inputs[5].text }]);
    expect(h.planner.mock.calls.map(([job]) => job.inputVersion)).toEqual([1, 6]);
    expect(h.execute.mock.calls.map(([job]) => job.inputVersion)).toEqual([1, 6]);
    expect(h.recalled).toEqual(inputs.map(m => m.text));
    expect(h.verify.mock.calls[0][0].history.map(e => e.input)).toEqual(h.recalled);
    expect(h.propose).toHaveBeenCalledOnce();
    expect(h.verify).toHaveBeenCalledOnce();
  });

  it("signals a stale planner immediately but waits for its settlement while another job finishes", async () => {
    const h = await fixture(), release = h.holdNext();
    const id = await h.start();
    await h.correct(id);
    const [original, control] = h.planner.mock.calls[0];
    expect(control.signal.aborted).toBe(true);
    await expect(original.memory!.recall(1)).rejects.toThrow();
    const other = (await h.receive(message("independent"))).taskId;
    await waitUntil(() => h.replies.some(reply => reply.taskId === other));
    await delay(quietMs + 25);
    expect(h.inbox.observe(message("inventory"))?.task).toMatchObject({ status: "RUNNING", inputVersion: 2 });
    expect(h.planner.mock.calls.map(([job]) => job.taskId)).toEqual([id, other]);
    expect(h.execute).toHaveBeenCalledOnce();
    await h.correct(id, update(3, "Final"));
    release();
    await waitUntil(() => h.replies.length === 2);
    expect(h.replies[1]).toMatchObject({ taskId: id, inputVersion: 3, conclusion: "Final" });
    expect(h.planner.mock.calls.map(([job]) => job.inputVersion)).toEqual([1, 1, 3]);
    expect(h.execute.mock.calls.map(([job]) => job.inputVersion)).toEqual([1, 3]);
  });

  it.each([1, 2])("holds v%i without claiming a stop or retrying an overdue provider", async version => {
    const h = await fixture(300), release = h.holdNext();
    const id = await h.start();
    if (version === 2) await h.correct(id);
    await waitUntil(() => h.attempt(id).lastCheckpointId === "agent:planner-unconfirmed:v" + version);
    expect(h.planner.mock.calls[0][1].signal.aborted).toBe(true);
    expect(await h.inbox.overview!(desk)).toMatchObject({
      items: [{ reason: "planner_unconfirmed", group: "blocked" }],
    });
    expect(h.attempt(id)).toMatchObject({ status: "RUNNING", acceptedInputVersion: version });
    expect(h.replies).toEqual([]);
    release();
    await delay(quietMs + 25);
    expect(h.planner).toHaveBeenCalledOnce();
    expect(h.execute).not.toHaveBeenCalled();
    await h.correct(id, update(version + 1, "Checked"));
    await waitUntil(() => h.replies.length === 1);
    expect(h.planner.mock.calls.map(([job]) => job.inputVersion)).toEqual([1, version + 1]);
    expect(h.replies[0]).toMatchObject({ inputVersion: version + 1, conclusion: "Checked" });
  });

  it("keeps the same pending version through a live reconnection without issuing another v1", async () => {
    const h = await fixture(), release = h.holdNext();
    const id = await h.start();
    await h.correct(id);
    await h.worker.disconnect();
    await h.worker.connect();
    await waitUntil(() => h.store.listMessagesByTask(id).some(row => row.msgType === "attempt.query_response" &&
      row.deliveryState === "processed" && JSON.parse(row.payloadJson).inputVersion === 2));
    release();
    await waitUntil(() => h.replies.length === 1);
    expect(h.planner.mock.calls.map(([job]) => job.inputVersion)).toEqual([1, 2]);
    expect(h.replies[0]).toMatchObject({ taskId: id, inputVersion: 2, conclusion: "New scope" });
  });

  it("keeps the effective version unresolved on a fresh Worker with no handoff evidence", async () => {
    const h = await fixture(), release = h.holdNext();
    const id = await h.start();
    await h.correct(id);
    await h.worker.stop();
    const replacement = h.create();
    try {
      await replacement.connect();
      await waitUntil(() => h.store.getTask(id)?.status === "UNKNOWN");
      expect(h.store.getTask(id)?.inputVersion).toBe(2);
      expect(h.attempt(id).acceptedInputVersion).toBe(2);
      expect(await h.inbox.overview!(desk)).toMatchObject({ items: [{ reason: "reconciling" }] });
      release();
      await delay(quietMs + 25);
      expect(h.store.listAttemptsByTask(id)).toHaveLength(1);
      expect(h.planner).toHaveBeenCalledOnce();
      expect(h.execute).not.toHaveBeenCalled();
      expect(h.replies).toEqual([]);
    } finally { await replacement.stop(); }
  });

  it("does not execute a proposal if access is lost while awaiting the provider", async () => {
    const h = await fixture(), release = h.holdNext();
    const id = await h.start();
    h.grant.member = false;
    release();
    await waitUntil(() => h.attempt(id).lastCheckpointId === "agent:input-unavailable:v1");
    expect(h.execute).not.toHaveBeenCalled();
    expect(h.verify).not.toHaveBeenCalled();
    expect(h.replies).toEqual([]);
  });

  it.each([{ member: false }, { scope: "other" }])("rechecks current authority before delayed planning %j", async change => {
    const h = await fixture(), id = await h.start();
    await waitUntil(() => h.execute.mock.calls.length === 1);
    await h.correct(id);
    Object.assign(h.grant, change);
    await waitUntil(() => h.attempt(id).lastCheckpointId === "agent:input-unavailable:v2");
    expect(h.planner).toHaveBeenCalledOnce();
    expect(h.execute).toHaveBeenCalledOnce();
    expect(h.verify).not.toHaveBeenCalled();
    expect(h.replies).toEqual([]);
  });

  it("answers a confirmed question using the original plan", async () => {
    const h = await fixture();
    const { taskId } = await h.receive(message("question"));
    await waitUntil(() => h.replies.length === 1 && !h.store.returns!.pending().length);
    const held = await h.receive({ ...message("quote", "parser", 2), inReplyTo: h.replies[0].deliveryId });
    expect(h.turns).toMatchObject([{ kind: "confirm", deliveryId: held.deliveryId }]);
    const confirm = { ...desk, kind: "answer" as const, id: "answer", occurredAt: at(3),
      inReplyTo: held.deliveryId! };
    expect((await h.receive(confirm)).disposition).toBe("accepted_follow_up");
    await waitUntil(() => h.replies.length === 2);
    expect(h.replies[1]).toMatchObject({ taskId, inputVersion: 2, conclusion: "parser" });
    expect(h.verify.mock.calls[0][0].history[1].kind).toBe("answer");
    expect(h.planner).toHaveBeenCalledOnce();
    expect(h.execute).toHaveBeenCalledOnce();
  });

  it("withdraws a queued revision without declaring an unsettled provider stopped", async () => {
    const h = await fixture(), release = h.holdNext();
    const id = await h.start();
    const stop = { ...desk, kind: "withdraw" as const, id: "stop", replyTo: "inventory", occurredAt: at(3) };
    await h.correct(id);
    expect((await h.receive(stop)).withdrawal).toBe("pending");
    await waitUntil(() => h.store.listMessagesByTask(id).some(r => r.msgType === "attempt.cancel_ack"));
    expect((await h.inbox.lookup(stop)).withdrawal).toBe("pending");
    release();
    await new Promise(resolve => setImmediate(resolve));
    await h.checkStop();
    await waitUntil(async () => (await h.inbox.lookup(stop)).withdrawal === "stopped");
    expect(h.planner).toHaveBeenCalledOnce();
    expect(h.execute).not.toHaveBeenCalled();
    expect(h.verify).not.toHaveBeenCalled();
    expect(h.replies).toEqual([]);
  });
});
