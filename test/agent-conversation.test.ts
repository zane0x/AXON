import { describe, expect, it, vi } from "vitest";
import { HttpWsServer, PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import { defineSuperAgent, privateAgentDelivery, type AgentPrivateDelivery, type AgentConversation, type AgentConversationReply, type AgentInbox, type AgentMessage,
  type AgentReceive, type ReturnReply, type SuperAgentOptions } from "../src/sdk/index.js";
import { createTempDbPath, waitUntil } from "./helpers.js";

const start = "2026-01-01T00:00:00.000Z";
const request = (id: string, text: string, inReplyTo?: string): AgentMessage => ({
  id, kind: "request", text, conversationRef: "one", occurredAt: start,
  principal: { actorId: "reader", verified: true }, ...(inReplyTo && { inReplyTo }),
});
const delegate = { kind: "delegate", scope: "catalog", summary: "Books" } as const;
const clarify = { kind: "clarify", key: "topic" } as const;
const greet = { kind: "reply", key: "hello" } as const;
const find = request("find", "Find\nbooks");
const progress = { kind: "progress" } as const;

async function host(overrides: Partial<AgentConversation> = {}, path = ":memory:",
    options: Partial<SuperAgentOptions> = {}) {
  let receive!: AgentReceive, inbox!: AgentInbox;
  const time = { ms: Date.parse(start) };
  const access = { member: true, revoked: false, revision: "v1", owner: true };
  const replies: AgentConversationReply[] = [], privateReplies: ReturnReply[] = [];
  const plan = vi.fn(() => ({ goal: "Search", steps: ["Read catalog"] }));
  const agent = defineSuperAgent({
    name: "books", source: { kind: "catalog", instanceId: "desk", selfActorId: "assistant", principalId: "reader",
      revision: "v1", start(fn, api) { receive = fn; inbox = api!; } },
    readPolicy: q => ({ revision: access.revision, sourceEnabled: true, principalAuthorized: true, revoked: access.revoked,
      allowedScopes: ["catalog"], workBinding: q.taskId && access.owner ? { taskId: q.taskId, localWorkKey: q.localWorkKey,
        ownedByPrincipal: true, status: "open", mandateScope: "catalog", mandatePolicyRevision: "v1" } : null }),
    durableIntake: { isMember: () => access.member, ttlMs: 120000 },
    conversation: { name: "library", replies: { hello: "你好！" }, questions: { topic: "Which topic?" },
      propose: () => greet, authorize: () => true, deliver(reply) { replies.push(reply); return "sent"; }, ...overrides },
    plan, execute: async (_, control) => "Shelf " + await control.ask("Which shelf?"),
    verify: (job, text) => text === "Shelf " + job.input,
    authorize: () => true, deliver(reply) { privateReplies.push(reply); return "sent"; }, ...options,
  });
  const store = new SqliteStore(path), plugins = new PluginRegistry();
  const generic = vi.fn(async () => {});
  await plugins.use({ name: "public", register(ctx) { ctx.registerNotifier({ name: "public", notify: generic }); } });
  await plugins.use(agent.plugin);
  const workerId = "worker", authToken = "test";
  const router = new RouterService({ store, plugins, allowedWorkers: [workerId],
    returnChannels: agent.channels, now: () => new Date(time.ms) });
  const server = new HttpWsServer({ router, host: "127.0.0.1", port: 0, authToken });
  const { url } = await server.start();
  const worker = agent.worker({ workerId, authToken, routerUrl: url, autoReconnect: false });
  return { access, receive, inbox, replies, privateReplies, worker, store, plan, time, generic, router,
    async close() { await worker.stop(); await server.stop(); store.close(); } };
}

describe("one private destination", () => {
  const settings = {
    ttlMs: 5000, isMember: () => true, deliver: () => "sent",
    conversation: { name: "desk", replies: { hello: "Hi" }, questions: {}, propose: () => greet },
    attention: { windowMs: 500, maxChars: 300, decide: () => "hold" },
  } satisfies AgentPrivateDelivery;

  it("shares the sender but checks current membership at every boundary", () => {
    let active = true;
    const channel = privateAgentDelivery({ ...settings, isMember: target => active && target.conversationRef === "one" });
    const target = { principalId: "reader", conversationRef: "one" };
    expect(channel.durableIntake.isMember(target)).toBe(true);
    expect(channel.conversation.authorize(target)).toBe(true);
    expect(channel.authorize(target)).toBe(true);
    active = false;
    expect(channel.durableIntake.isMember(target)).toBe(false);
    expect(channel.conversation.authorize(target)).toBe(false);
    expect(channel.authorize(target)).toBe(false);
    expect(channel.deliver).toBe(channel.conversation.deliver);
    expect(channel.deliver).toBe(channel.attention.deliver);
  });

  it("never masks more specific delivery policies", () => {
    const own = { ...settings.conversation, authorize: () => false };
    const inherited = Object.assign(new class { authorize() { return false; } }, settings.conversation);
    const hidden = Object.defineProperty({ ...settings.attention }, "receipt", { value: () => "sent" });
    for (const conversation of [own, inherited]) {
      expect(() => privateAgentDelivery({ ...settings, conversation })).toThrow(/separate delivery/);
    }
    expect(() => privateAgentDelivery({ ...settings, attention: hidden })).toThrow(/separate delivery/);
  });
});

describe("one private assistant stream", () => {
  it("keeps observations and failed authentication away from the provider and deduplicates known turns", async () => {
    const propose = vi.fn<AgentConversation["propose"]>(() => greet);
    const h = await host({ propose });
    try {
      for (const m of [{ ...find, kind: "observation" as const }, { ...find, principal: { actorId: "other", verified: true } },
        { ...find, principal: { actorId: "reader", verified: false } }, { ...find, inReplyTo: "unconfirmed" },
        { ...find, text: "" }]) expect((await h.receive(m)).deliveryId).toBeUndefined();
      for (const key of ["member", "revoked"] as const) {
        h.access[key] = !h.access[key];
        expect((await h.receive(find)).deliveryId).toBeUndefined();
        h.access[key] = !h.access[key];
      }
      expect(propose).not.toHaveBeenCalled();
      const first = await h.receive(find);
      expect(first).toMatchObject({ stage: "replied", deliveryId: h.replies[0].deliveryId });
      expect(h.replies[0]).toMatchObject({ kind: "reply", text: "你好！", conversationRef: "one" });
      expect((await h.receive(find)).disposition).toBe("duplicate");
      expect((await h.receive({ ...find, text: "Changed" })).deliveryId).toBeUndefined();
      expect(propose).toHaveBeenCalledOnce();
      expect(h.replies).toHaveLength(1);
      expect(h.store.listTasks()).toEqual([]);
      expect(h.store.listPendingEvents()).toEqual([]);
      expect(h.generic).not.toHaveBeenCalled();
      h.access.revision = "v2";
      expect((await h.inbox.lookup(find)).deliveryId).toBeUndefined();
    } finally { await h.close(); }
    expect((await h.inbox.lookup(find)).deliveryId).toBeUndefined();
  });

  it("admits only the first authenticated clarification answer with the original words intact", async () => {
    const propose = vi.fn<AgentConversation["propose"]>(v => v.clarification ? delegate : clarify);
    const h = await host({ propose });
    try {
      const { deliveryId } = await h.receive(find);
      expect(h.plan).not.toHaveBeenCalled();
      const answer = request("answer", "  Rivers  ", deliveryId);
      for (const invalid of [{ ...answer, conversationRef: "other" }, { ...answer, text: "a".repeat(4000) },
        { ...answer, inReplyTo: "invalid" }]) expect((await h.receive(invalid)).taskId).toBeUndefined();
      const [winner, other] = await Promise.all([h.receive(answer), h.receive({ ...answer, id: "another" })]);
      expect(winner.stage).toBe("routed");
      expect(other.taskId).toBeUndefined();
      expect(h.plan).toHaveBeenCalledWith({ text: "Find\nbooks\n  Rivers  ", scope: "catalog", summary: "Books",
        clarification: { request: find.text, answer: answer.text } });
      expect(await h.inbox.lookup(answer)).toMatchObject({ taskId: winner.taskId, stage: "routed" });
      expect((await h.receive(answer)).taskId).toBe(winner.taskId);
      expect((await h.receive({ ...answer, text: "Mountains" })).taskId).toBeUndefined();
      expect(propose).toHaveBeenCalledTimes(2);
      expect(propose.mock.calls[1][0]).toEqual({ text: answer.text, clarification: { question: "Which topic?",
        request: find.text }, openCandidateCount: 0, permittedScopes: ["catalog"] });
      expect(h.store.listTasks()).toHaveLength(1);
      h.time.ms += 120000;
      expect((await h.inbox.lookup(answer)).taskId).toBeUndefined();
    } finally { await h.close(); }
  });

  it("rejects invented authority and status and accepts general answers only with an independent check", async () => {
    const propose = vi.fn().mockReturnValueOnce({ ...progress, taskId: "forged", status: "verified" })
      .mockReturnValueOnce({ kind: "result_ready", conclusion: "verified" })
      .mockReturnValueOnce({ ...delegate, scope: "admin" }).mockReturnValueOnce({ ...delegate, principalId: "reader" })
      .mockReturnValueOnce({ kind: "reply", answer: "Your task passed verification." })
      .mockReturnValueOnce({ kind: "reply", answer: "Open at 9" }).mockReturnValue(progress);
    const h = await host({ propose, checkAnswer: (text, answer) => text === "Hours?" && answer === "Open at 9" });
    try {
      for (let i = 0; i < 5; i++) expect((await h.receive(request(String(i), "Hello"))).deliveryId).toBeUndefined();
      expect(h.replies).toHaveLength(0);
      await h.receive(request("hours", "Hours?"));
      await h.receive(request("empty", "Status?"));
      expect(h.replies).toMatchObject([{ kind: "reply", text: "Open at 9" }, { kind: "progress", text: "No active tasks in this conversation." }]);
      expect(h.plan).not.toHaveBeenCalled();
      expect(h.store.listTasks()).toHaveLength(0);
    } finally { await h.close(); }
  });

  it("requires a checked answer even when the provider supplies plausible text", async () => {
    const h = await host({ propose: () => ({ kind: "reply", answer: "Open at 9" }) });
    try {
      expect((await h.receive(find)).disposition).toBe("withheld");
      expect(h.replies).toEqual([]);
      expect(h.store.listTasks()).toEqual([]);
    } finally { await h.close(); }
  });

  it("never reassigns a numbered choice after a task disappears or ownership changes", async () => {
    const propose = vi.fn<AgentConversation["propose"]>(v => v.text === "status" ? progress :
      v.text === "1" || v.text === "2" ? { kind: "progress", position: Number(v.text) } : delegate);
    const h = await host({ propose });
    try {
      const first = await h.receive(find);
      h.time.ms++;
      const second = await h.receive(request("b", "Count"));
      expect(first.taskId).toBeDefined();
      expect(second.taskId).toBeDefined();
      const choice = await h.receive(request("choose", "status"));
      expect(h.replies).toMatchObject([{ kind: "choose", deliveryId: choice.deliveryId }]);
      expect((await h.receive(request("unbound", "1"))).deliveryId).toBeUndefined();
      expect((await h.receive({ ...request("wrong", "1", choice.deliveryId), conversationRef: "other" })).deliveryId)
        .toBeUndefined();
      h.store.updateTask(first.taskId!, { status: "CANCELLED", activeAttemptId: null });
      expect((await h.receive(request("gone", "1", choice.deliveryId))).deliveryId).toBeUndefined();
      expect(propose.mock.calls.at(-1)![0]).toEqual({ text: "1", selectionCount: 2, openCandidateCount: 1,
        permittedScopes: ["catalog"] });
      h.access.owner = false;
      expect((await h.receive(request("lost", "2", choice.deliveryId))).deliveryId).toBeUndefined();
      expect(propose.mock.calls.at(-1)![0].openCandidateCount).toBe(0);
      expect(h.replies).toHaveLength(1);
      expect(h.plan).toHaveBeenCalledTimes(2);
    } finally { await h.close(); }
  });

  it("rechecks membership across the provider call before sending or delegating", async () => {
    for (const answer of [delegate, greet]) {
      const h = await host({ async propose() {
        await Promise.resolve();
        h.access.member = false;
        return answer;
      } });
      try {
        expect((await h.receive(find)).disposition).toBe("withheld");
        expect(h.replies).toEqual([]);
        expect(h.plan).not.toHaveBeenCalled();
        expect(h.store.listTasks()).toEqual([]);
      } finally { await h.close(); }
    }
  });

  it("does not re-propose or resend a lost clarification, even when proof remains absent", async () => {
    const tmp = createTempDbPath();
    const propose = vi.fn(() => clarify), receipt = vi.fn(() => "unknown" as const);
    const deliver = vi.fn<AgentConversation["deliver"]>(() => "unknown");
    try {
      let link: string;
      const first = await host({ propose, deliver }, tmp.dbPath);
      try {
        expect((await first.receive(find)).stage).toBe("uncertain");
        link = deliver.mock.calls[0][0].deliveryId;
      } finally { await first.close(); }
      const second = await host({ propose, deliver, receipt }, tmp.dbPath);
      try {
        await waitUntil(() => receipt.mock.calls.length === 1);
        for (const ms of [0, 5000, 30000, 30000, 30000]) {
          second.time.ms += ms;
          expect((await second.receive(find)).taskId).toBeUndefined();
          expect((await second.receive(request("answer", "Rivers", link))).taskId).toBeUndefined();
        }
        expect((await second.inbox.lookup(find)).stage).toBe("uncertain");
        expect(second.store.listTasks()).toEqual([]);
        expect(receipt).toHaveBeenCalledTimes(3);
        expect(deliver).toHaveBeenCalledOnce();
        expect(propose).toHaveBeenCalledOnce();
      } finally { await second.close(); }
    } finally { tmp.cleanup(); }
  });

  it("uses the prior proposal on recovery and only repeats delivery on explicit not_sent", async () => {
    const propose = vi.fn(() => { throw new Error("no response"); });
    const reconcile = vi.fn(() => greet);
    const deliver = vi.fn<AgentConversation["deliver"]>().mockReturnValueOnce("not_sent").mockReturnValue("sent");
    const h = await host({ propose, reconcile, deliver });
    try {
      expect((await h.receive(find)).stage).toBe("uncertain");
      expect((await h.receive(find)).reason).toBe("not_sent");
      expect((await h.receive(find)).stage).toBe("replied");
      expect(deliver.mock.calls[1]).toEqual(deliver.mock.calls[0]);
      expect(propose).toHaveBeenCalledOnce();
      expect(reconcile).toHaveBeenCalledOnce();
    } finally { await h.close(); }
  });

  it("rechecks the question after waiting for transport approval and bypasses the provider for a quoted answer", async () => {
    let release!: () => void, entered!: () => void;
    const held = new Promise<void>(r => { release = r; });
    const atApproval = new Promise<void>(r => { entered = r; });
    const propose = vi.fn<AgentConversation["propose"]>(v => v.text === "status" ? progress : delegate);
    const h = await host({ propose, async authorize(t) {
      if (t.kind === "progress") { entered(); await held; }
      return true;
    } });
    try {
      await h.worker.connect();
      const root = await h.receive(find);
      await waitUntil(() => h.privateReplies.length === 1);
      const question = h.privateReplies[0];
      const pending = h.receive(request("check", "status"));
      await atApproval;
      expect(propose.mock.calls[1][0]).toEqual({ text: "status", openCandidateCount: 1, permittedScopes: ["catalog"] });
      const answer = request("answer", "east", question.deliveryId);
      expect((await h.receive({ ...answer, conversationRef: "other" })).taskId).toBeUndefined();
      expect((await h.receive(answer)).taskId).toBe(root.taskId);
      await waitUntil(() => h.privateReplies.length === 2);
      release();
      expect((await pending).deliveryId).toBeUndefined();
      expect(h.replies).toEqual([]);
      expect(h.privateReplies[1]).toMatchObject({ kind: "result_ready", conclusion: "Shelf east",
        attemptId: question.attemptId, taskId: root.taskId });
      expect((await h.receive({ ...answer, id: "late" })).taskId).toBeUndefined();
      expect(propose).toHaveBeenCalledTimes(2);
    } finally { release(); await h.close(); }
  });
});
