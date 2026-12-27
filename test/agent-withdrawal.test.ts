import { describe, expect, it, vi } from "vitest";
import { HttpWsServer, PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import { defineSuperAgent, type AgentAction, type AgentConversationReply, type AgentDigest,
  type AgentInbox, type AgentMessage, type AgentReceive, type ReturnReply, type SuperAgentOptions } from "../src/sdk/index.js";
import { waitUntil } from "./helpers.js";

const principal = { actorId: "reader", verified: true };
const origin = { principal, conversationRef: "desk", occurredAt: "2026-06-24T01:00:00.000Z" };
const request = (id: string, text = id): AgentMessage => ({ ...origin, id, kind: "request", text });
const withdraw = (replyTo: string): AgentAction => ({ ...origin, id: "stop-" + replyTo, kind: "withdraw", replyTo });
const button = (id: string, inReplyTo: string, kind: "withdraw" | "answer" = "withdraw"): AgentAction =>
  ({ ...origin, id, kind, inReplyTo });
const quote = (id: string, inReplyTo: string, text = "please stop this one"): AgentMessage =>
  ({ ...request(id, text), inReplyTo });

async function open(options: Partial<SuperAgentOptions> = {}) {
  let receive!: AgentReceive, inbox!: AgentInbox;
  const clock = { ms: Date.parse(origin.occurredAt) };
  const grant = { member: true, revision: "p1", denied: false, send: true };
  const replies: ReturnReply[] = [], turns: AgentConversationReply[] = [];
  const proposed = vi.fn(() => ({ kind: "delegate" as const, scope: "books", summary: "Inventory" }));
  const planner = vi.fn(() => ({ goal: "Inventory", steps: ["Read shelves"] }));
  const execute = vi.fn<SuperAgentOptions["execute"]>(async (_, { ask }) => (await ask("Title?")) + " — 2 books");
  const verify = vi.fn<SuperAgentOptions["verify"]>((job, text) => text === job.input + " — 2 books");
  const agent = defineSuperAgent({
    name: "reports", ownership: "router", overview: true, memory: { maxBytes: 4096 },
    source: { kind: "library", instanceId: "shop", principalId: "reader", selfActorId: "assistant", revision: "v1",
      start(fn, access) { receive = fn; inbox = access!; } },
    durableIntake: { ttlMs: 60_000, isMember: () => grant.member },
    readPolicy: q => ({ revision: grant.revision, sourceEnabled: true, principalAuthorized: q.conversationRef === "desk",
      allowedScopes: ["books"], ...(q.taskId && grant.denied && { workBinding: null }) }),
    conversation: { name: "library", replies: {}, questions: {}, propose: proposed, authorize: () => true,
      deliver(reply) { turns.push(reply); return grant.send ? "sent" : "unknown"; } },
    withdrawal: { classifyReply: () => "confirm" },
    authorize: () => true, deliver(reply) { replies.push(reply); return "sent"; },
    planner, execute, verify, ...options,
  });
  const plugins = new PluginRegistry(), store = new SqliteStore(":memory:");
  await plugins.use(agent.plugin);
  const workerId = "worker", authToken = "fixture";
  const router = new RouterService({ store, plugins, allowedWorkers: [workerId],
    returnChannels: agent.channels, now: () => new Date(clock.ms) });
  const server = new HttpWsServer({ router, host: "127.0.0.1", port: 0, authToken });
  const { url } = await server.start();
  const create = () => agent.worker({ workerId, routerUrl: url, authToken, autoReconnect: false });
  const worker = create();
  const messages = (taskId: string, type: string) => store.listMessagesByTask(taskId).filter(m => m.msgType === type);
  const ask = async (id: string) => {
    const { taskId } = await receive(request(id));
    await waitUntil(() => replies.some(r => r.taskId === taskId) && !store.returns!.pending().length);
    return replies.find(r => r.taskId === taskId)!;
  };
  return { router, store, clock, worker, create, receive, inbox, grant, replies, turns, proposed, planner, execute, verify,
    messages, ask, async close() { await worker.stop(); await server.stop(); store.close(); } };
}

describe("private withdrawal and observation through the same source", () => {
  it("binds one confirmation to the original sent question and leaves its sibling untouched", async () => {
    const h = await open();
    try {
      await h.worker.connect();
      const a = await h.ask("a"), b = await h.ask("b");
      const before = h.store.getTask(a.taskId)!;
      const held = quote("title", b.deliveryId);
      const choice = await h.receive(held);
      expect(choice).toMatchObject({ disposition: "observed", stage: "replied" });
      expect(h.turns).toMatchObject([{ kind: "confirm", deliveryId: choice.deliveryId, questionDeliveryId: b.deliveryId }]);
      expect((await h.receive(held)).disposition).toBe("duplicate");
      const stop = button("button", choice.deliveryId!);
      for (const bad of [{ ...stop, principal: { ...principal, isBot: true } },
        { ...stop, principal: { ...principal, verified: false } }, { ...stop, principal: { ...principal, actorId: "other" } },
        { ...stop, conversationRef: "other" }, { ...stop, occurredAt: "2025-01-01T00:00:00Z" },
        { ...stop, id: "title" }, { ...stop, id: "a" }, { ...stop, replyTo: "a" },
        { ...stop, inReplyTo: "missing" }, { ...stop, text: "yes" }]) {
        expect((await h.receive(bad as AgentAction)).withdrawal).toBeUndefined();
      }
      for (const change of [{ member: false }, { denied: true }, { revision: "p2" }]) {
        const prev = { ...h.grant };
        Object.assign(h.grant, change);
        expect((await h.receive(stop)).withdrawal).toBeUndefined();
        Object.assign(h.grant, prev);
      }
      expect(h.messages(b.taskId, "attempt.cancel")).toHaveLength(0);
      const receipts = await Promise.all([h.receive(stop), h.receive(stop)]);
      expect(receipts.map(r => r.disposition)).toEqual(["accepted", "duplicate"]);
      expect(receipts[0].withdrawal).toBe("pending");
      await waitUntil(async () => (await h.inbox.lookup(stop)).withdrawal === "stopped");
      expect(h.store.getTask(b.taskId)).toMatchObject({ status: "CANCELLED", inputVersion: 1 });
      expect(h.store.getTask(a.taskId)).toEqual(before);
      expect(h.store.listTasks()).toHaveLength(2);
      expect(h.messages(b.taskId, "attempt.cancel")).toHaveLength(1);
      expect(h.messages(b.taskId, "attempt.append_input")).toHaveLength(0);
      expect(h.messages(b.taskId, "attempt.result")).toHaveLength(0);
      expect(h.store.listArtifactsByTask(b.taskId)).toEqual([]);
      expect(h.store.returns!.sentQuestion!(b.taskId, b.attemptId!, 1, "execute")).toBeDefined();
      expect((await h.receive(button("stale", choice.deliveryId!, "answer"))).disposition).toBe("withheld");
      expect((await h.receive(quote("late", b.deliveryId))).taskId).toBeUndefined();
      expect((await h.receive({ ...request("correct"), kind: "correction", replyTo: "b" })).taskId).toBeUndefined();
      expect(h.turns).toHaveLength(1);
      expect(h.proposed).toHaveBeenCalledTimes(2);
      expect(h.execute).toHaveBeenCalledTimes(2);
      expect(h.verify).not.toHaveBeenCalled();
      h.grant.member = false;
      expect((await h.inbox.lookup(stop)).withdrawal).toBeUndefined();
    } finally { await h.close(); }
  });

  it("refuses uncertain, stale and text selections, then delivers the exact chosen title once", async () => {
    const h = await open();
    try {
      await h.worker.connect();
      const q = await h.ask("a");
      h.grant.send = false;
      expect((await h.receive(quote("unsure", q.deliveryId))).stage).toBe("uncertain");
      expect((await h.receive(button("reject", h.turns[0].deliveryId))).withdrawal).toBeUndefined();
      h.grant.send = true;
      const old = await h.receive(quote("first", q.deliveryId));
      const next = await h.receive(quote("next", q.deliveryId, "Please Stop This One"));
      expect((await h.receive(button("old", old.deliveryId!))).withdrawal).toBeUndefined();
      expect((await h.receive(quote("typed", next.deliveryId!, "Withdraw"))).disposition).toBe("withheld");
      expect(h.store.getTask(q.taskId)?.inputVersion).toBe(1);
      const use = button("use", next.deliveryId!, "answer");
      expect((await h.receive(use)).disposition).toBe("accepted_follow_up");
      await waitUntil(() => h.replies.length === 2);
      expect(h.replies[1]).toMatchObject({ inputVersion: 2, conclusion: "Please Stop This One — 2 books" });
      expect((await h.receive(use)).disposition).toBe("duplicate");
      expect((await h.receive(withdraw("a"))).withdrawal).toBeUndefined();
      expect(h.messages(q.taskId, "attempt.append_input")).toHaveLength(1);
      expect(h.messages(q.taskId, "attempt.cancel")).toHaveLength(0);
      expect(h.verify).toHaveBeenCalledOnce();
    } finally { await h.close(); }
  });

  it("can pass an unambiguous answer directly and withdraw another exact question", async () => {
    const h = await open({ withdrawal: { classifyReply: () => "answer" } });
    try {
      await h.worker.connect();
      const a = await h.ask("a"), b = await h.ask("b");
      const stop = button("stop", b.deliveryId);
      expect((await h.receive(stop)).withdrawal).toBe("pending");
      await waitUntil(async () => (await h.inbox.lookup(stop)).withdrawal === "stopped");
      expect((await h.receive(quote("title", a.deliveryId, "The Last Stop"))).disposition).toBe("accepted_follow_up");
      await waitUntil(() => h.replies.length === 3);
      expect(h.replies[2]).toMatchObject({ taskId: a.taskId, conclusion: "The Last Stop — 2 books" });
      expect(h.turns).toEqual([]);
    } finally { await h.close(); }
  });

  it("withdraws only an unexposed result from a held digest, retaining its verified artifact", async () => {
    const digests: AgentDigest[] = [];
    let hold = true;
    const h = await open({ execute: job => job.request + " — 2 books",
      attention: { windowMs: 0, maxChars: 200, decide: () => hold ? "hold" : "interrupt",
        deliver(digest) { digests.push(digest); return "sent"; } } });
    try {
      await h.worker.connect();
      const a = (await h.receive(request("a"))).taskId!, b = (await h.receive(request("b"))).taskId!;
      await waitUntil(() => [a, b].every(id => h.store.getTask(id)?.status === "COMPLETED"));
      const report = { taskId: b, conversationRef: "desk", principal };
      expect((await h.inbox.report(report))?.conclusion).toBe("b — 2 books");
      const before = h.store.listArtifactsByTask(b);
      expect(await h.receive(withdraw("b"))).toMatchObject({ reason: "report_withdrawn", withdrawal: "stopped" });
      expect(await h.inbox.report(report)).toBeUndefined();
      expect(h.store.getTask(b)?.status).toBe("COMPLETED");
      expect(h.store.listArtifactsByTask(b)).toEqual(before);
      expect(h.messages(b, "attempt.cancel")).toHaveLength(0);
      hold = false;
      await h.router.flushPendingNotifications();
      expect(digests).toMatchObject([{ items: [{ taskId: a }] }]);
      expect(digests[0].summary).not.toContain("b —");
      expect((await h.inbox.lookup(withdraw("b"))).withdrawal).toBe("stopped");
    } finally { await h.close(); }
  });

  it.each(["planner", "execute"] as const)("signals a delayed %s and requires a fresh observation of settlement", async mode => {
    const gate = Promise.withResolvers<void>();
    let signal: AbortSignal | undefined;
    const h = await open(mode === "planner" ?
      { async planner(_, control) { signal = control.signal; await gate.promise; return { goal: "Old", steps: ["Run"] }; } } :
      { async execute(_, control) { signal = control.signal; await gate.promise; return "late"; } });
    try {
      await h.worker.connect();
      const id = (await h.receive(request("a"))).taskId!;
      await waitUntil(() => !!signal && h.store.getTask(id)?.status === "RUNNING");
      const stop = withdraw("a");
      expect((await h.receive(stop)).withdrawal).toBe("pending");
      await waitUntil(() => h.messages(id, "attempt.cancel_ack").length === 1);
      expect(signal?.aborted).toBe(true);
      expect((await h.inbox.lookup(stop)).withdrawal).toBe("pending");
      const before = h.store.getTask(id)!;
      const attemptId = before.activeAttemptId!;
      const wrong = await h.router.handleWorkerMessage("worker", { messageId: "fake", timestamp: origin.occurredAt,
        type: "attempt.cancel_ack", taskId: id, attemptId, inReplyTo: "wrong", status: "cancel_confirmed" });
      expect(wrong).toMatchObject({ stage: "rejected" });
      expect((await h.inbox.lookup(stop)).withdrawal).toBe("pending");
      gate.resolve();
      await new Promise(resolve => setImmediate(resolve));
      h.clock.ms += 6000;
      await h.router.tickSupervisor();
      await waitUntil(async () => (await h.inbox.lookup(stop)).withdrawal === "stopped");
      expect(h.messages(id, "attempt.query_response").some(m => JSON.parse(m.payloadJson).state === "cancelled")).toBe(true);
      expect(h.messages(id, "attempt.cancel")).toHaveLength(1);
      expect(h.messages(id, "attempt.result")).toHaveLength(0);
      expect(h.execute).not.toHaveBeenCalled();
      expect(h.verify).not.toHaveBeenCalled();
      expect(h.replies).toEqual([]);
    } finally { gate.resolve(); await h.close(); }
  });

  it("never turns not_found on a replacement into an attested stop", async () => {
    const gate = Promise.withResolvers<void>();
    let entered = false;
    const h = await open({ execute: async () => { entered = true; await gate.promise; return "Late"; } });
    const replacement = h.create();
    try {
      await h.worker.connect();
      const id = (await h.receive(request("a"))).taskId!;
      await waitUntil(() => entered && h.store.getTask(id)?.status === "RUNNING");
      const stop = withdraw("a");
      expect((await h.receive(stop)).withdrawal).toBe("pending");
      await waitUntil(() => h.messages(id, "attempt.cancel_ack").length === 1);
      await h.worker.stop();
      await replacement.connect();
      await waitUntil(() => h.messages(id, "attempt.query_response").some(m => JSON.parse(m.payloadJson).found === false));
      expect((await h.inbox.lookup(stop)).withdrawal).toBe("unknown");
      expect(await h.inbox.overview!({ principal, conversationRef: "desk" })).toMatchObject({
        items: [{ reason: "stop_pending", group: "blocked" }],
      });
      expect(h.store.listAttemptsByTask(id)[0].status).toBe("CANCEL_REQUESTED");
      expect(h.messages(id, "attempt.assign")).toHaveLength(1);
      expect(h.messages(id, "attempt.cancel")).toHaveLength(1);
      expect(h.planner).toHaveBeenCalledOnce();
      expect(h.replies).toEqual([]);
    } finally { gate.resolve(); await replacement.stop(); await h.close(); }
  });

  it("rejects an expired choice without creating a new request", async () => {
    const h = await open();
    try {
      await h.worker.connect();
      const q = await h.ask("shelf");
      const held = await h.receive(quote("pending", q.deliveryId));
      const expired = button("old", held.deliveryId!);
      h.clock.ms += 60_000;
      expect((await h.receive(expired)).withdrawal).toBeUndefined();
      expect(h.messages(q.taskId, "attempt.cancel")).toHaveLength(0);
      expect(h.messages(q.taskId, "attempt.append_input")).toHaveLength(0);
      expect(h.store.listTasks()).toHaveLength(1);
    } finally { await h.close(); }
  });

  it("rejects an actual result message racing the cancellation, even after a confirmed stop", async () => {
    const h = await open();
    try {
      await h.worker.connect();
      const q = await h.ask("shelf");
      const stop = withdraw("shelf");
      await h.receive(stop);
      const late = { type: "attempt.result" as const, messageId: "late", timestamp: origin.occurredAt,
        taskId: q.taskId, attemptId: q.attemptId!, inputVersion: 1, conclusion: "stale", unresolved: [],
        artifacts: [], evidence: [] };
      expect(await h.router.handleWorkerMessage("worker", late)).toMatchObject({ stage: "rejected" });
      await waitUntil(async () => (await h.inbox.lookup(stop)).withdrawal === "stopped");
      expect(await h.router.handleWorkerMessage("worker", { ...late, messageId: "later" }))
        .toMatchObject({ stage: "rejected" });
      expect(h.verify).not.toHaveBeenCalled();
      expect(h.store.listArtifactsByTask(q.taskId)).toHaveLength(0);
      expect(h.replies).toHaveLength(1);
    } finally { await h.close(); }
  });
});
