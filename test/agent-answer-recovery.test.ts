import { describe, expect, it, onTestFinished, vi } from "vitest";
import { HttpWsServer, PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import { defineSuperAgentHost, defineSuperAgentWorker, type AgentInbox, type AgentMessage, type AgentReceipt,
  type AgentReceive, type ReturnReply } from "../src/sdk/index.js";
import { createTempDbPath, waitUntil } from "./helpers.js";

const prompt = "Saturday or Sunday?", words = "  Sunday, please!  ";
const pending = { disposition: "unavailable", stage: "received", reason: "answer_received" };
const stored = { disposition: "duplicate", stage: "routed" };
const principal = { actorId: "reader", verified: true };
const start = Date.now();
const request = (id: string): AgentMessage => ({ kind: "request", id, text: "Check hours", principal,
  occurredAt: new Date(start).toISOString(), conversationRef: "desk" });

function fixture({ optIn = true, sent = true, withdrawal = false, simple = false, liveAsk = false } = {}) {
  const tmp = createTempDbPath();
  const replies: ReturnReply[] = [];
  const policy = { optIn, member: true, grant: true, compatible: true, confirm: false, now: start };
  const propose = vi.fn(() => ({ kind: "delegate" as const, scope: "library", summary: "Hours" }));
  const planner = vi.fn(() => ({ goal: "Hours", steps: ["Read the selected day"] }));
  const execute = vi.fn(), resume = vi.fn(), verify = vi.fn();
  let close: (() => Promise<void>) | undefined;
  onTestFinished(async () => { await close?.(); tmp.cleanup(); });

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
      authorize: () => true, deliver(reply) { replies.push(reply); return sent ? "sent" : "unknown"; },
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
  return { boot, suspend, replies, policy, propose, planner, execute, resume, verify };
}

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
