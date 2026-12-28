import { describe, expect, it, onTestFinished, vi } from "vitest";
import { HttpWsServer, PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import { defineSuperAgentHost, defineSuperAgentWorker, type AgentInbox, type AgentMessage, type AgentReceipt,
  type AgentReceive, type ReturnReceipt, type ReturnReply } from "../src/sdk/index.js";
import { createTempDbPath, waitUntil } from "./helpers.js";

const prompt = "Saturday or Sunday?", words = "  Sunday, please!  ";
const pending = { disposition: "unavailable", stage: "received", reason: "answer_received" };
const stored = { disposition: "duplicate", stage: "routed" };
const principal = { actorId: "reader", verified: true };
const start = Date.now();
const request = (id: string): AgentMessage => ({ kind: "request", id, text: "Check hours", principal,
  occurredAt: new Date(start).toISOString(), conversationRef: "desk" });

function fixture({ optIn = true, sent = true, withdrawal = false, simple = false, liveAsk = false, barrier = false } = {}) {
  const tmp = createTempDbPath();
  const replies: ReturnReply[] = [];
  const policy = { optIn, member: true, grant: true, compatible: true, confirm: false, now: start };
  const propose = vi.fn(() => ({ kind: "delegate" as const, scope: "library", summary: "Hours" }));
  const planner = vi.fn(() => ({ goal: "Hours", steps: ["Read the selected day"] }));
  const execute = vi.fn(), resume = vi.fn(), verify = vi.fn();
  let settle!: (outcome: ReturnReceipt) => void;
  const sending = new Promise<ReturnReceipt>(resolve => { settle = resolve; });
  const probe = vi.fn<() => ReturnReceipt>(() => "unknown");
  let close: (() => Promise<void>) | undefined;
  onTestFinished(async () => { settle("unknown"); await close?.(); tmp.cleanup(); });

  async function boot(duringStartup?: AgentMessage) {
    await close?.();
    let receive!: AgentReceive, inbox!: AgentInbox, receipt: AgentReceipt | undefined;
    const host = defineSuperAgentHost({
      name: "hours", execution: { revision: "v1", continuation: "days" }, ownership: "router", overview: true,
      ...(simple ? { plan: planner } : { memory: {} }),
      source: { kind: "desk", instanceId: "private", selfActorId: "bot", principalId: principal.actorId, revision: "s1",
        async start(fn, access) {
          receive = fn; inbox = access!;
          if (duringStartup) receipt = await fn(duringStartup);
        } },
      durableIntake: { ttlMs: 600_000, isMember: () => policy.member },
      readPolicy: () => ({ revision: "p1", sourceEnabled: true, principalAuthorized: true,
        allowedScopes: policy.grant ? ["library"] : ["archive"] }),
      conversation: { name: "days", propose, replies: {}, questions: {}, authorize: () => true, deliver: () => "sent" },
      ...(policy.optIn && { recoverAnswers: { accepts: (text: string, question: string) =>
        question === prompt && [words, "Saturday"].includes(text) } }),
      ...(withdrawal && { withdrawal: { classifyReply: () => policy.confirm ? "confirm" as const : "answer" as const } }),
      authorize: () => true, deliver(reply) {
        replies.push(reply);
        if (barrier && replies.length === 1 && reply.kind === "needs_input") return sending;
        return sent ? "sent" : "unknown";
      },
      ...(barrier && { receipt: probe }),
      verify(job, result) { verify(job.input); return job.inputVersion === 2 && result === "Open " + job.input; },
    });
    const store = new SqliteStore(tmp.dbPath), plugins = new PluginRegistry();
    await plugins.use(host.plugin);
    const workerId = "librarian", authToken = "fixture";
    const router = new RouterService({ store, plugins, allowedWorkers: [workerId], returnChannels: host.channels,
      now: () => new Date(policy.now) });
    const server = new HttpWsServer({ router, host: "127.0.0.1", port: 0, authToken });
    const { url } = await server.start();
    const worker = defineSuperAgentWorker<string>({
      name: "hours", scope: "library", revision: "v1", ...(!simple && { memory: {}, planner }),
      execute(job, control) {
        execute(job.request);
        if (liveAsk) return control.ask(prompt, job.request);
        return control.suspend!(prompt, job.request);
      },
      continuation: {
        revision: "days",
        parse(raw) { if (!policy.compatible || raw !== "Check hours") throw Error(); return raw; },
        resume(job, state) { resume(state, job.input, job.inputVersion); return "Open " + job.input; },
      },
    })({ workerId, authToken, routerUrl: url, autoReconnect: false });
    close = async () => { await worker.stop(); await server.stop(); store.close(); };
    const delivered = async (taskId: string, kind: ReturnReply["kind"]) => {
      const reply = () => replies.find(r => r.taskId === taskId && r.kind === kind);
      await waitUntil(() => !!reply() && (sent ? !store.returns!.pending().length : store.returns!.pending()[0]?.state === "unknown"));
      return reply()!;
    };
    const ask = async (id: string) => {
      const root = request(id);
      const { taskId } = await receive(root);
      const question = await delivered(taskId!, "needs_input");
      const answer = { ...root, id: "answer-" + id, inReplyTo: question.deliveryId, text: words };
      return { question, answer, taskId: taskId! };
    };
    return { receive, inbox, store, router, connect: () => worker.connect(), receipt, delivered, ask };
  }
  async function suspend() {
    const first = await boot();
    await first.connect();
    return first.ask("hours");
  }
  return { boot, suspend, replies, policy, propose, planner, execute, resume, verify, settle, probe };
}

async function duringSend(options: Parameters<typeof fixture>[0] = {}) {
  const h = fixture({ withdrawal: true, barrier: true, ...options });
  const s = await h.boot();
  await s.connect();
  const root = request("hours");
  const { taskId } = await s.receive(root);
  await waitUntil(() => h.replies.length === 1);
  const [question] = h.replies;
  expect(s.store.returns!.pending()).toMatchObject([{ deliveryId: question.deliveryId, state: "unknown", generation: 1 }]);
  h.policy.now += 100;
  const quote = { ...root, id: "early", text: words, inReplyTo: question.deliveryId, occurredAt: new Date(h.policy.now).toISOString() };
  return { h, s, root, quote, question, id: taskId! };
}

describe("answers while the private question is being delivered", () => {
  it("holds a single quote before the transport resolves and applies it only after sent", async () => {
    const { h, s, quote, question, id } = await duringSend();
    expect(await s.receive(quote)).toEqual(pending);
    expect(await s.inbox.lookup(quote)).toEqual(pending);
    const held = s.store.returns!.inbox!.answer!(question.attemptId, 1);
    expect(held).toMatchObject({ message: quote, state: "received" });
    const page = await s.inbox.overview!({ principal, conversationRef: "desk" });
    expect(page).toMatchObject({ items: [{ group: "blocked", reason: "input_queued" }] });
    expect(JSON.stringify(page)).not.toContain("Sunday");
    expect(s.store.getTask(id)).toMatchObject({ inputVersion: 1, status: "WAITING_INPUT" });
    expect(s.store.listMessagesByTask(id).some(m => m.msgType === "attempt.append_input")).toBe(false);
    expect(s.store.listEventsByTask(id)).toHaveLength(1);
    expect(h.resume).not.toHaveBeenCalled();
    h.policy.now += 500;
    h.settle("sent");
    expect(await s.delivered(id, "result_ready")).toMatchObject({ attemptId: question.attemptId, inputVersion: 2 });
    expect(await s.inbox.lookup(quote)).toMatchObject({ ...stored, taskId: id });
    expect(h.replies.map(r => r.kind)).toEqual(["needs_input", "result_ready"]);
    expect(h.resume.mock.calls).toEqual([["Check hours", words, 2]]);
    expect(h.verify.mock.calls).toEqual([[words]]);
    for (const callback of [h.propose, h.planner, h.execute]) expect(callback).toHaveBeenCalledOnce();
    expect(h.probe).not.toHaveBeenCalled();
  });
  it("requires a typed current quote, preserves the first answer and conceals conflicts", async () => {
    const { h, s, quote, question, id } = await duringSend({ simple: true });
    for (const invalid of [{ principal: { actorId: "other", verified: true } }, { principal: { ...principal, verified: false } },
      { principal: { ...principal, isBot: true } }, { conversationRef: "other" }, { inReplyTo: "invented" },
      { text: "yes" }, { occurredAt: new Date(start - 1).toISOString() }, { replyTo: "hours" }]) {
      expect((await s.receive({ ...quote, ...invalid })).stage).not.toBe("received");
    }
    expect(s.store.returns!.inbox!.answer!(question.attemptId, 1)).toBeUndefined();
    const rival = { ...quote, id: "second", text: "Saturday" };
    const [first, second] = await Promise.all([s.receive(quote), s.receive(rival)]);
    expect(first).toEqual(pending);
    expect(second.stage).not.toBe("received");
    expect(await s.receive(quote)).toEqual(pending);
    expect(await s.inbox.lookup(rival)).toEqual({ disposition: "unavailable", reason: "no_receipt" });
    for (const changed of [{ ...quote, text: rival.text }, { ...quote, conversationRef: "other" }]) {
      expect((await s.inbox.lookup(changed)).disposition).toBe("withheld");
    }
    h.settle("sent");
    await s.delivered(id, "result_ready");
    expect(await s.receive(quote)).toMatchObject({ ...stored, taskId: id });
    expect(h.resume.mock.calls).toEqual([["Check hours", words, 2]]);
    expect(s.store.listMessagesByTask(id).filter(m => m.msgType === "attempt.append_input")).toHaveLength(1);
  });

  it.each(["scope", "membership", "expiry", "classifier", "withdraw", "correction"])(
    "does not consume the held answer after a change to %s", async change => {
      const { s, h, quote, id } = await duringSend();
      expect(await s.receive(quote)).toEqual(pending);
      if (change === "scope") h.policy.grant = false;
      if (change === "membership") h.policy.member = false;
      if (change === "expiry") h.policy.now += 600_000;
      if (change === "classifier" || change === "correction") h.policy.confirm = true;
      if (change === "withdraw") {
        expect(await s.receive({ kind: "withdraw", replyTo: "hours", id: "stop", principal, conversationRef: "desk",
          occurredAt: quote.occurredAt })).toMatchObject({ disposition: "accepted" });
      }
      h.settle("sent");
      await waitUntil(() => !s.store.returns!.pending().length);
      if (change === "correction") {
        const correction = { ...request("update"), kind: "correction" as const, replyTo: "hours", text: "Saturday" };
        expect((await s.receive(correction)).disposition).toBe("accepted_follow_up");
        await s.delivered(id, "result_ready");
        expect(h.resume.mock.calls).toEqual([["Check hours", "Saturday", 2]]);
        expect((await s.inbox.lookup(quote)).disposition).toBe("withheld");
      } else {
        expect(s.store.getTask(id)?.inputVersion).toBe(1);
        expect(s.store.listMessagesByTask(id).some(m => m.msgType === "attempt.append_input")).toBe(false);
        expect(h.resume).not.toHaveBeenCalled();
        expect(h.verify).not.toHaveBeenCalled();
        if (change !== "classifier") expect((await s.inbox.lookup(quote)).stage).not.toBe("received");
      }
    });

  it.each([false, true])("honors a superseding correction to the root before confirmation (restart=%s)", async restart => {
    const { s, h, quote, id, question } = await duringSend();
    expect(await s.receive(quote)).toEqual(pending);
    h.policy.now += 100;
    const correction = { ...request("update"), kind: "correction" as const, replyTo: "hours", text: "Saturday",
      occurredAt: new Date(h.policy.now).toISOString() };
    expect((await s.receive(correction)).taskId).toBeUndefined();
    expect(s.store.getTask(id)?.inputVersion).toBe(1);
    expect(h.resume).not.toHaveBeenCalled();
    h.settle(restart ? "unknown" : "sent");
    h.probe.mockReturnValue("sent");
    const current = restart ? await h.boot() : s;
    if (restart) await current.connect();
    expect(await current.delivered(id, "result_ready")).toMatchObject({ attemptId: question.attemptId, inputVersion: 2 });
    expect(h.resume.mock.calls).toEqual([["Check hours", "Saturday", 2]]);
    expect((await current.inbox.lookup(quote)).disposition).toBe("withheld");
    expect(current.store.listPendingEvents()).toHaveLength(0);
  });

  it("keeps the latest correction when an older one arrives out of order", async () => {
    const { s, h, quote, id } = await duringSend();
    expect(await s.receive(quote)).toEqual(pending);
    h.policy.now += 100;
    const latest = { ...request("latest"), kind: "correction" as const, replyTo: "hours", text: "Saturday",
      occurredAt: new Date(h.policy.now).toISOString() };
    const earlier = { ...latest, id: "delayed", text: "Monday", occurredAt: new Date(h.policy.now - 50).toISOString() };
    await s.receive(latest);
    await s.receive(earlier);
    expect(s.store.listPendingEvents().map(e => e.rawText)).toEqual(["Saturday"]);
    h.settle("sent");
    await s.delivered(id, "result_ready");
    expect(h.resume.mock.calls).toEqual([["Check hours", "Saturday", 2]]);
    expect(s.store.listPendingEvents()).toHaveLength(0);
  });

  it("waits to query a reconnected Worker until the matching send is confirmed", async () => {
    const { h, s, quote, id, question } = await duringSend();
    expect(await s.receive(quote)).toEqual(pending);
    h.settle("unknown");
    const gap = await h.boot();
    await gap.connect();
    const queries = () => gap.store.listMessagesByTask(id).filter(m => m.msgType === "attempt.query");
    await waitUntil(() => queries().length > 0);
    expect(queries().map(m => m.deliveryState)).toEqual(["pending"]);
    expect(h.resume).not.toHaveBeenCalled();
    h.policy.now += 5000;
    h.probe.mockReturnValue("sent");
    await gap.router.flushPendingNotifications();
    expect(await gap.delivered(id, "result_ready")).toMatchObject({ attemptId: question.attemptId, inputVersion: 2 });
    expect(queries()).toHaveLength(1);
    expect(h.resume.mock.calls).toEqual([["Check hours", words, 2]]);
    expect(h.verify).toHaveBeenCalledOnce();
  });

  it("retires the quote on not_sent even if the same delivery ID is later confirmed", async () => {
    const { h, s, quote, question, id } = await duringSend();
    expect(await s.receive(quote)).toEqual(pending);
    h.settle("not_sent");
    await waitUntil(() => !s.store.returns!.inbox!.answer!(question.attemptId, 1));
    h.policy.now += 100;
    await s.router.flushPendingNotifications();
    await s.delivered(id, "needs_input");
    expect(h.replies.map(r => r.deliveryId)).toEqual([question.deliveryId, question.deliveryId]);
    expect((await s.receive(quote)).disposition).toBe("withheld");
    expect(h.resume).not.toHaveBeenCalled();
    const fresh = { ...quote, id: "after-retry", text: "Saturday", occurredAt: new Date(h.policy.now).toISOString() };
    expect(await s.receive(fresh)).toMatchObject({ disposition: "accepted_follow_up", taskId: id });
    await s.delivered(id, "result_ready");
    expect(h.resume.mock.calls).toEqual([["Check hours", "Saturday", 2]]);
  });

  it("keeps an uncertain delivery inert until its exact probe confirms it across restart", async () => {
    const { h, s, quote, id, question } = await duringSend();
    expect(await s.receive(quote)).toEqual(pending);
    h.settle("unknown");
    const gap = await h.boot();
    expect(h.probe).toHaveBeenCalledOnce();
    expect(await gap.inbox.lookup(quote)).toEqual(pending);
    expect(gap.store.getTask(id)).toMatchObject({ status: "NEEDS_RECONCILE", inputVersion: 1 });
    expect(h.resume).not.toHaveBeenCalled();
    h.policy.now += 5000;
    h.probe.mockReturnValue("sent");
    const after = await h.boot();
    expect(h.probe).toHaveBeenCalledTimes(2);
    expect(after.store.returns!.sentQuestionTask!(question.deliveryId)).toBe(id);
    expect(await after.inbox.lookup(quote)).toEqual(pending);
    expect(h.resume).not.toHaveBeenCalled();
    await after.connect();
    expect(await after.delivered(id, "result_ready")).toMatchObject({ attemptId: question.attemptId, inputVersion: 2 });
    expect(h.resume.mock.calls).toEqual([["Check hours", words, 2]]);
    expect(h.verify).toHaveBeenCalledOnce();
    expect(h.replies.map(r => r.kind)).toEqual(["needs_input", "result_ready"]);
  });

  it.each([{ optIn: false }, { liveAsk: true }])("keeps the existing boundaries for %j", async options => {
    const { h, s, quote, question } = await duringSend(options);
    expect((await s.receive(quote)).stage).not.toBe("received");
    h.settle("sent");
    await waitUntil(() => !s.store.returns!.pending().length);
    expect(s.store.returns!.inbox!.answer!(question.attemptId, 1)).toBeUndefined();
    expect(h.resume).not.toHaveBeenCalled();
  });

  it.each(["live", "restart-before-retry", "restart-after-retry"] as const)(
    "reconciles a deferred original-task correction after early quote not_sent (%s)", async mode => {
      const { h, s, quote, question, id } = await duringSend();
      expect(await s.receive(quote)).toEqual(pending);
      h.policy.now += 100;
      const correction = { ...request("update"), kind: "correction" as const, replyTo: "hours", text: "Saturday",
        occurredAt: new Date(h.policy.now).toISOString() };
      const deferred = await s.receive(correction);
      expect(deferred).toMatchObject({ disposition: "unavailable", reason: "submission_outcome_uncertain" });
      expect(deferred.taskId).toBeUndefined();
      expect(s.store.listPendingEvents().map(e => e.rawText)).toEqual(["Saturday"]);
      expect(s.store.returns!.inbox!.deferredCorrection!(question.attemptId, 1)?.taskId).toBe(id);

      h.settle("not_sent");
      await waitUntil(() => !s.store.returns!.inbox!.answer!(question.attemptId, 1));
      expect(s.store.returns!.pending()).toMatchObject([{ deliveryId: question.deliveryId, state: "ready" }]);
      expect(s.store.getTask(id)).toMatchObject({ inputVersion: 1, status: "WAITING_INPUT" });
      expect(s.store.listPendingEvents().map(e => e.rawText)).toEqual(["Saturday"]);
      expect(h.resume).not.toHaveBeenCalled();

      let current = s;
      if (mode === "restart-before-retry") {
        current = await h.boot();
        await current.connect();
      } else if (mode === "restart-after-retry") {
        // Fresh Router #2 retries delivery to "sent" while no Worker is connected.
        const mid = await h.boot();
        await waitUntil(() => mid.store.returns!.sentQuestionTask!(question.deliveryId) === id);
        expect(mid.store.getTask(id)).toMatchObject({ status: "NEEDS_RECONCILE", inputVersion: 1 });
        expect(mid.store.listPendingEvents().map(e => e.rawText)).toEqual(["Saturday"]);
        expect(h.resume).not.toHaveBeenCalled();
        // Fresh Router #3 + Worker reconciles after retry already confirmed "sent".
        current = await h.boot();
        await current.connect();
      } else {
        h.policy.now += 100;
        await s.router.flushPendingNotifications();
        await s.delivered(id, "needs_input");
      }

      expect(await current.delivered(id, "result_ready")).toMatchObject({ attemptId: question.attemptId, inputVersion: 2 });
      expect(h.replies.map(r => r.deliveryId).slice(0, 2)).toEqual([question.deliveryId, question.deliveryId]);
      expect(h.resume.mock.calls).toEqual([["Check hours", "Saturday", 2]]);
      expect(h.verify.mock.calls).toEqual([["Saturday"]]);
      expect((await current.inbox.lookup(quote)).disposition).toBe("withheld");
      expect((await current.receive(quote)).disposition).toBe("withheld");
      expect(current.store.listPendingEvents()).toHaveLength(0);
      expect(current.store.returns!.inbox!.deferredCorrection!(question.attemptId, 1)).toBeUndefined();
      expect(current.store.listMessagesByTask(id).filter(m => m.msgType === "attempt.append_input")).toHaveLength(1);
    });

  it.each(["live-sent", "unknown-probe-sent", "not-sent-retry-live", "not-sent-retry-restart"] as const)(
    "reconciles a direct original-task correction without an early quote (%s)", async mode => {
      const { h, s, question, id } = await duringSend();
      const correction = { ...request("direct-update"), kind: "correction" as const, replyTo: "hours", text: "Saturday",
        occurredAt: new Date(h.policy.now).toISOString() };
      const deferred = await s.receive(correction);
      expect(deferred).toMatchObject({ disposition: "unavailable", reason: "submission_outcome_uncertain" });
      expect(deferred.taskId).toBeUndefined();
      expect(s.store.listPendingEvents().map(e => e.rawText)).toEqual(["Saturday"]);
      expect(s.store.returns!.inbox!.deferredCorrection!(question.attemptId, 1)?.taskId).toBe(id);

      let current = s;
      if (mode === "live-sent") {
        h.settle("sent");
      } else if (mode === "unknown-probe-sent") {
        h.settle("unknown");
        current = await h.boot();
        expect(current.store.getTask(id)).toMatchObject({ status: "NEEDS_RECONCILE", inputVersion: 1 });
        expect(current.store.listPendingEvents().map(e => e.rawText)).toEqual(["Saturday"]);
        expect(h.resume).not.toHaveBeenCalled();
        h.policy.now += 5000;
        h.probe.mockReturnValue("sent");
        await current.router.flushPendingNotifications();
        await current.connect();
      } else {
        h.settle("not_sent");
        await waitUntil(() => s.store.returns!.pending()[0]?.state === "ready");
        expect(s.store.getTask(id)).toMatchObject({ inputVersion: 1, status: "WAITING_INPUT" });
        expect(h.resume).not.toHaveBeenCalled();
        if (mode === "not-sent-retry-restart") {
          current = await h.boot();
          await current.connect();
        } else {
          h.policy.now += 100;
          await s.router.flushPendingNotifications();
        }
      }

      expect(await current.delivered(id, "result_ready")).toMatchObject({ attemptId: question.attemptId, inputVersion: 2 });
      expect(h.resume.mock.calls).toEqual([["Check hours", "Saturday", 2]]);
      expect(h.verify.mock.calls).toEqual([["Saturday"]]);
      expect(current.store.listPendingEvents()).toHaveLength(0);
      expect(current.store.returns!.inbox!.deferredCorrection!(question.attemptId, 1)).toBeUndefined();
      expect(current.store.listMessagesByTask(id).filter(m => m.msgType === "attempt.append_input")).toHaveLength(1);
    });

  it("handles unknown -> probe not_sent -> retry sent across restart without inferring send", async () => {
    const { h, s, quote, question, id } = await duringSend();
    expect(await s.receive(quote)).toEqual(pending);
    h.policy.now += 100;
    const correction = { ...request("update"), kind: "correction" as const, replyTo: "hours", text: "Saturday",
      occurredAt: new Date(h.policy.now).toISOString() };
    expect((await s.receive(correction)).taskId).toBeUndefined();
    h.settle("unknown");

    const gap = await h.boot();
    expect(h.probe).toHaveBeenCalledOnce();
    expect(gap.store.getTask(id)).toMatchObject({ status: "NEEDS_RECONCILE", inputVersion: 1 });
    expect(gap.store.listPendingEvents().map(e => e.rawText)).toEqual(["Saturday"]);
    expect(h.resume).not.toHaveBeenCalled();

    h.policy.now += 5000;
    h.probe.mockReturnValue("not_sent");
    await gap.router.flushPendingNotifications();
    expect(gap.store.returns!.inbox!.answer!(question.attemptId, 1)).toBeUndefined();
    expect(gap.store.returns!.pending()).toMatchObject([{ deliveryId: question.deliveryId, state: "ready" }]);
    expect(h.replies).toHaveLength(1);
    expect(h.resume).not.toHaveBeenCalled();

    // Second flush delivers the retry; still no resume until Worker reconnect confirms WAITING_INPUT.
    h.policy.now += 100;
    await gap.router.flushPendingNotifications();
    await waitUntil(() => h.replies.length === 2);
    expect(h.resume).not.toHaveBeenCalled();
    await gap.connect();
    expect(await gap.delivered(id, "result_ready")).toMatchObject({ attemptId: question.attemptId, inputVersion: 2 });
    expect(h.resume.mock.calls).toEqual([["Check hours", "Saturday", 2]]);
    expect((await gap.inbox.lookup(quote)).disposition).toBe("withheld");
    expect(gap.store.listPendingEvents()).toHaveLength(0);
    expect(gap.store.listMessagesByTask(id).filter(m => m.msgType === "attempt.append_input")).toHaveLength(1);
  });

  it.each(["withdraw", "scope", "membership", "expiry"] as const)(
    "blocks stale execution of a deferred correction after %s before retry sent", async change => {
      const { h, s, quote, question, id } = await duringSend();
      expect(await s.receive(quote)).toEqual(pending);
      h.policy.now += 100;
      const correction = { ...request("update"), kind: "correction" as const, replyTo: "hours", text: "Saturday",
        occurredAt: new Date(h.policy.now).toISOString() };
      expect((await s.receive(correction)).taskId).toBeUndefined();
      h.settle("not_sent");
      await waitUntil(() => !s.store.returns!.inbox!.answer!(question.attemptId, 1));

      if (change === "withdraw") {
        expect(await s.receive({ kind: "withdraw", replyTo: "hours", id: "stop", principal, conversationRef: "desk",
          occurredAt: new Date(h.policy.now).toISOString() })).toMatchObject({ disposition: "accepted" });
      }
      if (change === "scope") h.policy.grant = false;
      if (change === "membership") h.policy.member = false;
      if (change === "expiry") h.policy.now += 600_000;

      h.policy.now += 100;
      await s.router.flushPendingNotifications();
      expect(s.store.getTask(id)?.inputVersion).toBe(1);
      expect(s.store.listMessagesByTask(id).some(m => m.msgType === "attempt.append_input")).toBe(false);
      expect(h.resume).not.toHaveBeenCalled();
      expect(h.verify).not.toHaveBeenCalled();
      if (change === "withdraw") {
        await waitUntil(() => s.store.getTask(id)?.status === "CANCELLED");
        expect(s.store.listPendingEvents().every(e => e.rawText !== "Saturday") ||
          s.store.returns!.inbox!.deferredCorrection!(question.attemptId, 1)?.taskId === id).toBe(true);
      }
    });

  it("handles superseding and delayed corrections after not_sent and rejects competing quoted replies", async () => {
    const { h, s, quote, question, id } = await duringSend();
    expect(await s.receive(quote)).toEqual(pending);
    h.policy.now += 100;
    const first = { ...request("c1"), kind: "correction" as const, replyTo: "hours", text: "Saturday",
      occurredAt: new Date(h.policy.now).toISOString() };
    expect((await s.receive(first)).taskId).toBeUndefined();
    h.settle("not_sent");
    await waitUntil(() => !s.store.returns!.inbox!.answer!(question.attemptId, 1));

    // Newer correction supersedes earlier deferred correction; delayed/equal is ignored.
    h.policy.now += 100;
    const newer = { ...request("c2"), kind: "correction" as const, replyTo: "hours", text: "Monday",
      occurredAt: new Date(h.policy.now).toISOString() };
    const delayed = { ...request("c0"), kind: "correction" as const, replyTo: "hours", text: "Tuesday",
      occurredAt: new Date(h.policy.now - 50).toISOString() };
    expect((await s.receive(newer)).taskId).toBeUndefined();
    await s.receive(delayed);
    expect(s.store.listPendingEvents().map(e => e.rawText)).toEqual(["Monday"]);

    // Restore delivery; competing quoted reply must not displace or duplicate the correction.
    h.policy.now += 100;
    await s.router.flushPendingNotifications();
    await s.delivered(id, "needs_input");
    expect(await s.delivered(id, "result_ready")).toMatchObject({ attemptId: question.attemptId, inputVersion: 2 });
    expect((await s.receive({ ...quote, id: "rival-quote", text: "Saturday",
      occurredAt: new Date(h.policy.now).toISOString() })).disposition).toBe("withheld");
    expect(h.resume.mock.calls).toEqual([["Check hours", "Monday", 2]]);
    expect(s.store.listPendingEvents()).toHaveLength(0);
    expect(s.store.listMessagesByTask(id).filter(m => m.msgType === "attempt.append_input")).toHaveLength(1);
  });

  it("rejects a competing quoted reply during send while a deferred correction is already stored", async () => {
    const { h, s, question, id } = await duringSend();
    const correction = { ...request("direct-first"), kind: "correction" as const, replyTo: "hours", text: "Saturday",
      occurredAt: new Date(h.policy.now).toISOString() };
    expect((await s.receive(correction)).taskId).toBeUndefined();
    const rival = { ...request("late-quote"), text: words, inReplyTo: question.deliveryId,
      occurredAt: new Date(h.policy.now).toISOString() };
    expect((await s.receive(rival)).disposition).toBe("withheld");
    h.settle("sent");
    expect(await s.delivered(id, "result_ready")).toMatchObject({ attemptId: question.attemptId, inputVersion: 2 });
    expect(h.resume.mock.calls).toEqual([["Check hours", "Saturday", 2]]);
    expect(s.store.listPendingEvents()).toHaveLength(0);
    expect(s.store.listMessagesByTask(id).filter(m => m.msgType === "attempt.append_input")).toHaveLength(1);
  });

  it.each([
    { optIn: true, missing: "inbox" as const },
    { optIn: true, missing: "pendingQuestion" as const },
    { optIn: false, missing: "inbox" as const },
  ])("enforces deferred correction store capabilities (%j)", async ({ optIn, missing }) => {
    const tmp = createTempDbPath();
    const store = new SqliteStore(tmp.dbPath);
    let close: (() => Promise<void>) | undefined;
    onTestFinished(async () => { await close?.(); store.close(); tmp.cleanup(); });

    const returns = store.returns!;
    if (missing === "inbox") {
      const origInbox = returns.inbox!;
      const legacyInbox = {
        transaction: origInbox.transaction.bind(origInbox),
        references: origInbox.references.bind(origInbox),
        read: origInbox.read.bind(origInbox),
        answer: origInbox.answer?.bind(origInbox),
        successor: origInbox.successor?.bind(origInbox),
        pending: origInbox.pending.bind(origInbox),
        work: origInbox.work?.bind(origInbox),
        insert: origInbox.insert.bind(origInbox),
        advance: origInbox.advance.bind(origInbox),
        scans: origInbox.scans,
        controls: origInbox.controls,
      };
      Object.defineProperty(returns, "inbox", { value: legacyInbox, configurable: true });
    } else {
      Object.defineProperty(returns, "pendingQuestion", { value: undefined, configurable: true });
    }

    let receive!: AgentReceive;
    const host = defineSuperAgentHost({
      name: "hours", execution: { revision: "v1", continuation: "days" }, ownership: "router", memory: {},
      source: { kind: "desk", instanceId: "private", selfActorId: "bot", principalId: principal.actorId, revision: "s1",
        start(fn) { receive = fn; } },
      durableIntake: { ttlMs: 600_000, isMember: () => true },
      readPolicy: () => ({ revision: "p1", sourceEnabled: true, principalAuthorized: true, allowedScopes: ["library"] }),
      conversation: { name: "days", propose: () => ({ kind: "delegate" as const, scope: "library", summary: "Hours" }),
        replies: {}, questions: {}, authorize: () => true, deliver: () => "sent" },
      ...(optIn && { recoverAnswers: { accepts: (text: string, question: string) =>
        question === prompt && [words, "Saturday"].includes(text) } }),
      authorize: () => true, deliver: () => "sent",
      verify: () => true,
    });
    const plugins = new PluginRegistry();
    await plugins.use(host.plugin);
    const router = new RouterService({ store, plugins, allowedWorkers: ["librarian"], returnChannels: host.channels });
    const server = new HttpWsServer({ router, host: "127.0.0.1", port: 0, authToken: "fixture" });
    close = () => server.stop();

    if (optIn) {
      await expect(server.start()).rejects.toThrow("Return channel startup failed");
      expect(store.listPendingEvents()).toHaveLength(0);
    } else {
      await server.start();
      const res = await receive(request("legacy-ok"));
      expect(res.taskId).toBeTruthy();
    }
  });

  it.each(["scope", "membership"] as const)(
    "recovers a deferred correction after temporary %s denial is restored without latching", async denied => {
      const { h, s, question, id } = await duringSend();
      const correction = { ...request("direct-denied"), kind: "correction" as const, replyTo: "hours", text: "Saturday",
        occurredAt: new Date(h.policy.now).toISOString() };
      expect((await s.receive(correction)).taskId).toBeUndefined();

      if (denied === "scope") h.policy.grant = false;
      else h.policy.member = false;
      h.settle("sent");
      await waitUntil(() => !s.store.returns!.pending().length);
      await s.router.flushPendingNotifications();
      await s.router.tickSupervisor();
      expect(s.store.getTask(id)).toMatchObject({ status: "WAITING_INPUT", inputVersion: 1 });
      expect(h.resume).not.toHaveBeenCalled();

      // Restore the same authority; normal flush must reconcile the original correction once.
      if (denied === "scope") h.policy.grant = true;
      else h.policy.member = true;
      await s.router.flushPendingNotifications();
      expect(await s.delivered(id, "result_ready")).toMatchObject({ attemptId: question.attemptId, inputVersion: 2 });
      expect(h.resume.mock.calls).toEqual([["Check hours", "Saturday", 2]]);
      expect(h.verify.mock.calls).toEqual([["Saturday"]]);
      expect(s.store.listPendingEvents()).toHaveLength(0);
      expect(s.store.returns!.inbox!.deferredCorrection!(question.attemptId, 1)).toBeUndefined();
      expect(s.store.listMessagesByTask(id).filter(m => m.msgType === "attempt.append_input")).toHaveLength(1);
    });

  it.each(["original-wins", "newer-wins", "race"] as const)(
    "enforces monotonic deferred correction ordering after confirmed wait (%s)", async scenario => {
      const { h, s, question, id } = await duringSend();
      h.policy.now += 100;
      const baseTs = h.policy.now;
      const saturday = { ...request("sat"), kind: "correction" as const, replyTo: "hours", text: "Saturday",
        occurredAt: new Date(baseTs).toISOString() };
      expect((await s.receive(saturday)).taskId).toBeUndefined();

      // Revoke membership during the sent callback so Saturday stays deferred after confirmation.
      h.policy.member = false;
      h.settle("sent");
      await waitUntil(() => !s.store.returns!.pending().length);
      await s.router.flushPendingNotifications();
      expect(s.store.getTask(id)).toMatchObject({ status: "WAITING_INPUT", inputVersion: 1 });
      expect(h.resume).not.toHaveBeenCalled();

      // Restore membership after receipt is already confirmed.
      h.policy.member = true;
      const older = { ...request("old"), kind: "correction" as const, replyTo: "hours", text: "Monday",
        occurredAt: new Date(baseTs - 50).toISOString() };
      const equal = { ...request("eq"), kind: "correction" as const, replyTo: "hours", text: "MondayEq",
        occurredAt: new Date(baseTs).toISOString() };

      if (scenario === "race") {
        const [oldRes] = await Promise.all([s.receive(older), s.router.flushPendingNotifications()]);
        if (oldRes.disposition === "withheld") {
          expect(oldRes).toMatchObject({ disposition: "withheld", reason: "stale_or_ignored_follow_up" });
          expect(oldRes.taskId).toBeUndefined();
          expect(await s.delivered(id, "result_ready")).toMatchObject({ attemptId: question.attemptId, inputVersion: 2 });
          expect(h.resume.mock.calls).toEqual([["Check hours", "Saturday", 2]]);
          expect(s.store.listMessagesByTask(id).filter(m => m.msgType === "attempt.append_input")).toHaveLength(1);
        } else {
          // flush committed Saturday at v2 before older arrived; verify Saturday won v2 strictly.
          expect(s.store.returns!.inputAt!(id, 2)?.eventId).toBe(
            s.store.listEventsByTask(id).find(e => e.rawText === "Saturday")?.eventId,
          );
          expect(s.store.returns!.inbox!.deferredCorrection!(question.attemptId, 1)).toBeUndefined();
        }
        expect(s.store.listPendingEvents()).toHaveLength(0);
        return;
      } else {
        const r1 = await s.receive(older);
        expect(r1).toMatchObject({ disposition: "withheld", reason: "stale_or_ignored_follow_up" });
        expect(r1.taskId).toBeUndefined();
        const r2 = await s.receive(equal);
        expect(r2).toMatchObject({ disposition: "withheld", reason: "stale_or_ignored_follow_up" });
        expect(r2.taskId).toBeUndefined();
        // Exact replay of ignored older correction keeps honest terminal receipt.
        const r1Replay = await s.receive(older);
        expect(r1Replay).toMatchObject({ disposition: "withheld", reason: "stale_or_ignored_follow_up" });
        expect(r1Replay.taskId).toBeUndefined();
        expect(s.store.listPendingEvents().map(e => e.rawText)).toEqual(["Saturday"]);
        expect(h.resume).not.toHaveBeenCalled();

        if (scenario === "original-wins") {
          await s.router.flushPendingNotifications();
          expect(await s.delivered(id, "result_ready")).toMatchObject({ attemptId: question.attemptId, inputVersion: 2 });
          expect(h.resume.mock.calls).toEqual([["Check hours", "Saturday", 2]]);
        } else {
          h.policy.now += 100;
          const newer = { ...request("sun"), kind: "correction" as const, replyTo: "hours", text: "Sunday",
            occurredAt: new Date(baseTs + 100).toISOString() };
          const rNew = await s.receive(newer);
          expect(rNew).toMatchObject({ disposition: "accepted_follow_up", taskId: id });
          expect(await s.delivered(id, "result_ready")).toMatchObject({ attemptId: question.attemptId, inputVersion: 2 });
          expect(h.resume.mock.calls).toEqual([["Check hours", "Sunday", 2]]);
        }
      }
      expect(s.store.listPendingEvents()).toHaveLength(0);
      expect(s.store.returns!.inbox!.deferredCorrection!(question.attemptId, 1)).toBeUndefined();
      expect(s.store.listMessagesByTask(id).filter(m => m.msgType === "attempt.append_input")).toHaveLength(1);
    });
});

describe("private suspended answers across a handoff", () => {
  it.each([true, false])("persists custody through another restart (during source startup=%s)", async startup => {
    const h = fixture({ simple: !startup });
    const { taskId, question, answer } = await h.suspend();
    const gap = await h.boot(startup ? answer : undefined);
    expect(startup ? gap.receipt : await gap.receive(answer)).toEqual(pending);
    const next = await h.boot();
    h.policy.now += 60_000;
    await next.router.tickSupervisor();
    expect(await next.inbox.lookup(answer)).toEqual(pending);
    expect(next.inbox.observe(request("hours"))).toMatchObject({
      task: { taskId, inputVersion: 1, status: "NEEDS_RECONCILE", activeAttemptId: question.attemptId }, pendingInput: true });
    expect(await next.inbox.overview!({ principal, conversationRef: "desk" })).toMatchObject({
      items: [{ group: "blocked" }] });
    expect(next.store.listMessagesByTask(taskId).some(m => m.msgType === "attempt.append_input")).toBe(false);
    expect(h.resume).not.toHaveBeenCalled();

    await next.connect();
    expect(await next.delivered(taskId, "result_ready")).toMatchObject({ attemptId: question.attemptId, inputVersion: 2 });
    expect(h.resume.mock.calls).toEqual([["Check hours", words, 2]]);
    expect(h.verify.mock.calls).toEqual([[words]]);
    expect(next.store.getTask(taskId)).toMatchObject({ status: "COMPLETED", inputVersion: 2 });
    expect(next.store.listMessagesByTask(taskId).filter(m => m.msgType === "attempt.append_input")).toHaveLength(1);

    const after = await h.boot();
    expect(await after.inbox.lookup(answer)).toMatchObject({ ...stored, taskId });
    expect(await after.receive(answer)).toMatchObject({ ...stored, taskId });
    expect((await after.receive({ ...answer, id: "late" })).taskId).toBeUndefined();
    for (const changed of [{ text: "Saturday" }, { conversationRef: "other" }, { inReplyTo: "other" },
      { principal: { actorId: "guest", verified: true } }, { occurredAt: new Date(start + 1).toISOString() }]) {
      expect((await after.inbox.lookup({ ...answer, ...changed })).taskId).toBeUndefined();
    }
    h.policy.member = false;
    expect((await after.inbox.lookup(answer)).taskId).toBeUndefined();
    expect(h.replies.map(r => r.kind)).toEqual(["needs_input", "result_ready"]);
    for (const callback of [h.propose, h.planner, h.execute]) expect(callback).toHaveBeenCalledOnce();
  });

  it("holds just the first exact answer and keeps another confirmed question independent", async () => {
    const h = fixture({ withdrawal: true });
    const { taskId, answer } = await h.suspend();
    const gap = await h.boot();
    for (const invalid of [{ ...answer, principal: { actorId: "guest", verified: true } },
      { ...answer, principal: { ...principal, isBot: true } }, { ...answer, principal: { ...principal, verified: false } },
      { ...answer, conversationRef: "other" }, { ...answer, text: "yes" }, { ...answer, inReplyTo: "guessed" },
      { ...answer, occurredAt: new Date(start - 1).toISOString() }]) {
      expect((await gap.receive(invalid)).stage).not.toBe("received");
    }
    const rival = { ...answer, id: "rival", text: "Saturday" };
    const [one, two] = await Promise.all([gap.receive(answer), gap.receive(rival)]);
    expect(one).toEqual(pending);
    expect(two.stage).not.toBe("received");
    expect(await gap.receive(answer)).toEqual(pending);
    expect((await gap.receive({ ...answer, text: rival.text })).stage).not.toBe("received");
    await gap.connect();
    await gap.delivered(taskId, "result_ready");
    expect((await gap.inbox.lookup(rival)).taskId).toBeUndefined();
    const fresh = await gap.ask("again");
    const live = { ...fresh.answer, text: rival.text };
    expect(await gap.receive(live)).toMatchObject({
      disposition: "accepted_follow_up", taskId: fresh.taskId, stage: "routed" });
    await gap.delivered(fresh.taskId, "result_ready");
    expect(await gap.inbox.lookup(live)).toMatchObject({ ...stored, taskId: fresh.taskId });
    expect(h.resume.mock.calls.map(([, text]) => text)).toEqual([words, rival.text]);
    expect(h.propose).toHaveBeenCalledTimes(2);
    expect(h.replies).toHaveLength(4);
  });

  it("lets a later explicit correction supersede a held answer without adopting both", async () => {
    const h = fixture({ withdrawal: true });
    const { answer, taskId } = await h.suspend();
    const gap = await h.boot();
    expect(await gap.receive(answer)).toEqual(pending);
    h.policy.confirm = true;
    await gap.connect();
    await waitUntil(() => gap.store.getTask(taskId)?.status === "WAITING_INPUT");
    const correction = { ...request("update"), kind: "correction" as const, replyTo: "hours", text: "Saturday" };
    expect((await gap.receive(correction)).disposition).toBe("accepted_follow_up");
    await gap.delivered(taskId, "result_ready");
    h.policy.confirm = false;
    const after = await h.boot();
    expect((await after.inbox.lookup(answer)).disposition).toBe("withheld");
    expect((await after.receive(answer)).disposition).toBe("withheld");
    expect(h.resume.mock.calls).toEqual([["Check hours", "Saturday", 2]]);
  });

  const changes = ["membership", "scope", "expiry", "withdrawal", "quote withdrawal", "checkpoint", "receipt", "question", "confirmation required"];
  it.each(changes)("rechecks before applying an answer (%s)", async reason => {
    const h = fixture({ withdrawal: true });
    const { answer, taskId } = await h.suspend();
    const gap = await h.boot();
    expect(await gap.receive(answer)).toEqual(pending);
    if (reason === "membership") h.policy.member = false;
    if (reason === "scope") h.policy.grant = false;
    if (reason === "confirmation required") h.policy.confirm = true;
    if (reason === "expiry") h.policy.now += 600_000;
    if (reason === "checkpoint") h.policy.compatible = false;
    if (reason === "receipt") gap.store.updateNotificationStatus(answer.inReplyTo, "suppressed", answer.occurredAt);
    if (reason === "question") {
      const question = JSON.parse(gap.store.getTask(taskId)!.pendingInputRequestJson!);
      gap.store.updateTask(taskId, { pendingInputRequestJson: JSON.stringify({ ...question, prompt: "Another day?" }) });
    }
    if (reason.endsWith("withdrawal")) {
      const target = reason === "withdrawal" ? { replyTo: "hours" } : { inReplyTo: answer.inReplyTo };
      expect(await gap.receive({ kind: "withdraw", id: "stop", ...target, conversationRef: "desk", principal,
        occurredAt: answer.occurredAt })).toMatchObject({ disposition: "accepted", withdrawal: "pending" });
    }
    await gap.connect();
    const messages = () => gap.store.listMessagesByTask(taskId);
    await waitUntil(() => messages().some(m => ["attempt.query_response", "attempt.cancel_ack"].includes(m.msgType)));
    if (reason === "confirmation required") {
      expect(gap.store.getTask(taskId)?.status).toBe("WAITING_INPUT");
      expect(await gap.inbox.lookup(answer)).toEqual(pending);
      expect(await gap.inbox.overview!({ principal, conversationRef: "desk" })).toMatchObject({
        items: [{ group: "blocked", reason: "input_queued" }] });
    }
    expect(gap.store.getTask(taskId)?.inputVersion).toBe(1);
    expect(messages().some(m => m.msgType === "attempt.append_input")).toBe(false);
    expect((await gap.inbox.lookup(answer)).taskId).toBeUndefined();
    expect(h.resume).not.toHaveBeenCalled();
    expect(h.verify).not.toHaveBeenCalled();
    expect(h.replies).toHaveLength(1);
    expect(h.execute).toHaveBeenCalledOnce();
  });

  it("keeps custody inert when the host removes its opt-in", async () => {
    const h = fixture();
    const { answer, taskId } = await h.suspend();
    const gap = await h.boot();
    expect(await gap.receive(answer)).toEqual(pending);
    h.policy.optIn = false;
    const next = await h.boot();
    await next.connect();
    await waitUntil(() => next.store.getTask(taskId)?.status === "WAITING_INPUT");
    expect((await next.receive(answer)).disposition).toBe("withheld");
    expect((await next.inbox.lookup(answer)).disposition).toBe("withheld");
    expect(next.store.getTask(taskId)?.inputVersion).toBe(1);
    expect(h.propose).toHaveBeenCalledOnce();
    expect(h.resume).not.toHaveBeenCalled();
  });

  it.each(["default", "unconfirmed", "live ask"])("does not take custody for %s delivery", async mode => {
    const h = fixture({ optIn: mode !== "default", sent: mode !== "unconfirmed", liveAsk: mode === "live ask" });
    const { taskId, answer } = await h.suspend();
    const gap = await h.boot();
    expect((await gap.receive(answer)).stage).not.toBe("received");
    expect((await gap.inbox.lookup(answer)).stage).not.toBe("received");
    await gap.connect();
    await waitUntil(() => gap.store.getTask(taskId)?.status === (mode === "unconfirmed" ? "UNKNOWN" : "WAITING_INPUT"));
    expect(gap.store.getTask(taskId)?.inputVersion).toBe(1);
    expect(h.resume).not.toHaveBeenCalled();
    expect(h.propose).toHaveBeenCalledOnce();
  });
});
