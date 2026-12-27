import Database from "better-sqlite3";
import { describe, expect, it, onTestFinished, vi } from "vitest";
import { HttpWsServer, PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import { defineSuperAgentHost, defineSuperAgentWorker, type AgentAction, type AgentConversationView,
  type AgentInbox, type AgentJob, type AgentMessage, type AgentPlanningInput, type AgentReceive,
  type ReturnChannel, type ReturnReply, type SuperAgentWorkerOptions } from "../src/sdk/index.js";
import { createTempDbPath, waitUntil } from "./helpers.js";

const principal = { actorId: "reader", verified: true };
const words = ["  Exclude alpha  ", "Also skip beta", " Only June "];
const original = (input: string) => ({ input, inputVersion: 1, kind: "request" });

function fixture() {
  const tmp = createTempDbPath();
  let close: (() => Promise<void>) | undefined;
  onTestFinished(async () => { await close?.(); tmp.cleanup(); });
  let ms = Date.parse("2026-01-01T00:00:00Z");
  const message = (id: string) => ({ id, conversationRef: "desk", principal, occurredAt: new Date(ms += 10).toISOString() });
  const request = (id: string, text = id) => ({ ...message(id), kind: "request" as const, text });
  const revise = (id: string, target: ReturnReply, text = id) =>
    ({ ...request(id, text), kind: "revise" as const, inReplyTo: target.deliveryId });
  const grant = { enabled: true, member: true, authorized: true, revoked: false, revision: "p1",
    scopes: ["catalog"], confirmed: true, approved: true, successors: true };
  const deliveries: ReturnReply[] = [];
  const authorize = vi.fn<ReturnChannel["authorize"]>(() => true);
  const approve = vi.fn(({ text, scope }: { text: string; scope: string }) =>
    scope === "catalog" && text !== "Include restricted files" && grant.approved);
  const propose = vi.fn((view: AgentConversationView) => view.text === "Which records?"
    ? { kind: "clarify" as const, key: "period" }
    : { kind: "delegate" as const, scope: "catalog", summary: "Read the catalog" });
  const planner = vi.fn((input: AgentPlanningInput) => ({ goal: "Plan " + input.request.trim(), steps: ["Read"] }));
  const execute = vi.fn<SuperAgentWorkerOptions["execute"]>(async (job, control) => "Report " +
    (job.request === words[0] || job.request === "Pause" ? await control.ask("Which period?") : job.input));
  const verify = vi.fn((job: AgentJob, text: string) => text === "Report " + job.input);
  async function boot(connect = true, revision = "s1") {
    await close?.();
    let inbox!: AgentInbox, receive!: AgentReceive;
    const host = defineSuperAgentHost({
      name: "catalog", execution: { revision: "v1" }, memory: {}, ownership: "router",
      successor: grant.successors ? { approve } : undefined,
      source: { kind: "library", instanceId: "shop", principalId: "reader", selfActorId: "bot",
        revision, start(fn, access) { receive = fn; inbox = access!; } },
      durableIntake: { ttlMs: 60_000, isMember: () => grant.member },
      readPolicy: () => ({ revision: grant.revision, sourceEnabled: grant.enabled, principalAuthorized: grant.authorized,
        revoked: grant.revoked, allowedScopes: grant.scopes }),
      conversation: { name: "desk", questions: { period: "Which period?" }, replies: {}, propose,
        authorize: () => true, deliver: () => "sent" },
      withdrawal: { classifyReply: () => "answer" },
      verify, authorize, deliver(reply) { deliveries.push(reply); return grant.confirmed ? "sent" : "unknown"; },
    });
    const store = new SqliteStore(tmp.dbPath), plugins = new PluginRegistry();
    await plugins.use(host.plugin);
    const workerId = "reader", authToken = "fixture";
    const router = new RouterService({ store, plugins, allowedWorkers: [workerId], returnChannels: host.channels,
      now: () => new Date(ms) });
    const server = new HttpWsServer({ router, host: "127.0.0.1", port: 0, authToken });
    const { url } = await server.start();
    const worker = defineSuperAgentWorker({ name: "catalog", scope: "catalog", revision: "v1", memory: {},
      planner, execute })({ workerId, routerUrl: url, authToken, autoReconnect: false });
    close = async () => { await worker.stop(); await server.stop(); store.close(); };
    if (connect) await worker.connect();

    const delivered = async (taskId: string, kind: "result_ready" | "needs_input" = "result_ready") => {
      const reply = () => deliveries.find(r => r.taskId === taskId && r.kind === kind);
      await waitUntil(() => !!reply() && (!grant.confirmed || !store.returns!.pending().length), 5000, 20, kind);
      return reply()!;
    };
    const complete = async (input: AgentMessage | AgentAction) => {
      const receipt = await receive(input);
      expect(receipt.taskId, receipt.reason).toBeTruthy();
      return delivered(receipt.taskId!);
    };
    const sealed = (id: string) => ({ task: store.getTask(id), attempts: store.listAttemptsByTask(id),
      artifacts: store.listArtifactsByTask(id), notices: store.listNotificationsByTask(id),
      report: store.returns!.digests!.report(id) });
    return { receive, inbox, worker, store, delivered, complete, sealed };
  }
  async function answered() {
    const first = await boot(false);
    const { taskId } = await first.receive(request("root", words[0]));
    expect(await first.receive({ ...request("edit", words[1]), kind: "correction", replyTo: "root" }))
      .toMatchObject({ disposition: "accepted_follow_up", taskId });
    await first.worker.connect();
    const question = await first.delivered(taskId!, "needs_input");
    expect((await first.receive(revise("not-a-result", question))).taskId).toBeUndefined();
    expect(await first.receive({ ...request("answer", words[2]), inReplyTo: question.deliveryId }))
      .toMatchObject({ disposition: "accepted_follow_up", taskId });
    const result = await first.delivered(taskId!);
    expect(result).toMatchObject({ inputVersion: 3, conclusion: "Report " + words[2] });
    return { ...first, result };
  }
  function tamper(fault: string, result: ReturnReply) {
    const db = new Database(tmp.dbPath);
    try {
      if (fault === "missing receipt") expect(db.prepare("DELETE FROM return_receipts WHERE notification_id = ?")
        .run(result.deliveryId).changes).toBe(1);
      else if (fault === "changed artifact") expect(db.prepare("UPDATE artifacts SET uri = 'bad' WHERE task_id = ?")
        .run(result.taskId).changes).toBe(1);
      else if (fault === "changed correction") expect(db.prepare(`UPDATE events SET raw_text = 'bad' WHERE event_id =
        (SELECT event_id FROM agent_input_versions WHERE task_id = ? AND version = 2)`).run(result.taskId).changes).toBe(1);
      else throw Error("Unknown fault");
    } finally { db.close(); }
  }
  return { boot, answered, message, request, revise, grant, deliveries, approve, propose, planner, execute, verify,
    authorize, tamper, advance(msToAdd: number) { ms += msToAdd; } };
}

describe("private successors of delivered reports", () => {
  it("uses the exact original, correction and quoted answer after restart without rewriting the old report", async () => {
    const h = fixture(), first = await h.answered();
    const old = first.sealed(first.result.taskId);
    const second = await h.boot();
    const action = h.revise("next", first.result, "Keep the filters and count only");
    const result = await second.complete(action);
    expect(result.taskId).not.toBe(first.result.taskId);
    expect(result).toMatchObject({ inputVersion: 1, conversationRef: "desk", conclusion: "Report " + action.text });
    const previous = [{ inputVersion: 3, history: [original(words[0]),
      { input: words[1], kind: "correction", inputVersion: 2 }, { input: words[2], kind: "answer", inputVersion: 3 }] }];
    expect(h.approve).toHaveBeenCalledWith({ text: action.text, scope: "catalog", previous });
    for (const [input] of [h.planner.mock.calls[1], h.execute.mock.calls[1], h.verify.mock.calls[1]]) {
      expect(input.previous).toEqual(previous);
      expect(input).toMatchObject({ request: action.text, input: action.text, scope: "catalog", inputVersion: 1 });
      expect(input.history).toEqual([original(action.text)]);
    }
    expect(h.propose).toHaveBeenCalledOnce();
    const third = await h.boot();
    for (const replay of [await third.receive(action), await third.inbox.lookup(action)]) {
      expect(replay).toMatchObject({ disposition: "duplicate", taskId: result.taskId });
    }
    expect((await third.receive({ ...action, text: "Changed" })).taskId).toBeUndefined();
    expect((await third.receive({ ...action, inReplyTo: result.deliveryId })).taskId).toBeUndefined();
    expect((await third.receive(h.revise("late", first.result))).taskId).toBeUndefined();
    expect(third.sealed(first.result.taskId)).toEqual(old);
    expect(h.approve).toHaveBeenCalledOnce();
    expect(h.deliveries).toHaveLength(3);
    expect(h.planner).toHaveBeenCalledTimes(2);
    expect(h.verify).toHaveBeenCalledTimes(2);
    await third.complete(h.request("fresh", "Unrelated request"));
    expect(h.execute.mock.calls[2][0].previous).toBeUndefined();
    expect(h.propose).toHaveBeenCalledTimes(2);
  });

  it("denies forged, passive, unapproved and stale inputs before new work", async () => {
    const h = fixture(), s = await h.boot();
    const root = await s.complete(h.request("root"));
    let sequence = 0;
    const action = () => h.revise("next-" + ++sequence, root);
    for (const bad of [
      { conversationRef: "other" }, { principal: { ...principal, actorId: "other" } },
      { principal: { ...principal, verified: false } }, { principal: { ...principal, isBot: true } },
      { kind: "observation" }, { kind: "request" }, { inReplyTo: root.taskId }, { replyTo: "root" },
      { scope: "admin" }, { previous: [] }, { id: "root" }, { text: " " }, { occurredAt: "2024-01-01T00:00:00Z" },
      { occurredAt: "2026-01-01T00:00:00Z" },
    ]) expect((await s.receive({ ...action(), ...bad } as AgentAction)).taskId).toBeUndefined();
    for (const change of [{ member: false }, { enabled: false }, { authorized: false }, { revoked: true },
      { revision: "p2" }, { scopes: ["other"] }]) {
      const saved = { ...h.grant };
      Object.assign(h.grant, change);
      expect((await s.receive(action())).taskId).toBeUndefined();
      Object.assign(h.grant, saved);
    }
    expect(h.approve).not.toHaveBeenCalled();
    h.grant.scopes.push("other");
    expect((await s.receive(h.revise("wide", root, "Include restricted files"))).taskId).toBeUndefined();
    expect(h.approve).toHaveBeenCalledWith(expect.objectContaining({ scope: "catalog" }));
    Object.assign(h.grant, { approved: 1 });
    expect((await s.receive(action())).taskId).toBeUndefined();
    expect(h.approve).toHaveReturnedWith(1);
    expect(s.store.listTasks()).toHaveLength(1);
    expect(h.propose).toHaveBeenCalledOnce();
    expect(h.planner).toHaveBeenCalledOnce();
    expect(h.verify).toHaveBeenCalledOnce();
  });

  it("rechecks policy after authorizing the exact prior destination", async () => {
    const h = fixture(), s = await h.boot();
    const root = await s.complete(h.request("root"));
    h.authorize.mockClear().mockResolvedValueOnce(false).mockImplementationOnce(async () => {
      await Promise.resolve();
      h.grant.revoked = true;
      return true;
    });
    for (const id of ["denied", "revoked"]) {
      expect((await s.receive(h.revise(id, root))).taskId).toBeUndefined();
      expect(h.authorize).toHaveBeenLastCalledWith(expect.objectContaining({
        taskId: root.taskId, deliveryId: root.deliveryId, kind: "result_ready", conversationRef: "desk", principalId: "reader",
      }));
    }
    expect(h.authorize).toHaveBeenCalledTimes(2);
    expect(h.approve).not.toHaveBeenCalled();
    expect(s.store.listTasks()).toHaveLength(1);
    expect(h.planner).toHaveBeenCalledOnce();
  });

  it.each(["current", "revoked", "missing receipt", "changed artifact"])(
    "rechecks the queued successor before dispatch after restart (%s)", async fault => {
      const h = fixture(), first = await h.boot();
      const root = await first.complete(h.request("root"));
      const queued = await h.boot(false);
      const { taskId } = await queued.receive(h.revise("next", root));
      expect(queued.store.getTask(taskId!)?.status).toBe("OPEN");
      if (fault === "revoked") h.grant.revoked = true;
      if (fault === "missing receipt" || fault === "changed artifact") h.tamper(fault, root);
      const next = await h.boot();
      if (fault === "current") {
        await next.delivered(taskId!);
        expect(h.execute.mock.calls[1][0].previous).toEqual([{ inputVersion: 1, history: [original("root")] }]);
        expect(h.approve).toHaveBeenCalledOnce();
      } else {
        expect(next.store.listAttemptsByTask(taskId!)).toHaveLength(0);
        expect(h.planner).toHaveBeenCalledOnce();
        expect(h.execute).toHaveBeenCalledOnce();
        expect(h.deliveries).toHaveLength(1);
      }
    });

  it("keeps the answer to a successor question with that successor across restarts", async () => {
    const h = fixture(), first = await h.boot();
    const root = await first.complete(h.request("root"));
    const action = h.revise("later", root, "Pause");
    const accepted = await first.receive(action);
    const question = await first.delivered(accepted.taskId!, "needs_input");
    const { inReplyTo: _, ...unlinked } = action;
    const ordinary = { ...unlinked, kind: "request" as const };
    expect((await first.inbox.lookup(ordinary)).taskId).toBeUndefined();
    expect(first.inbox.observe(ordinary)).toBeNull();
    const answer = h.request("answer", "This summer");
    const second = await first.complete({ ...answer, inReplyTo: question.deliveryId });
    expect(second).toMatchObject({ taskId: accepted.taskId, inputVersion: 2 });
    const next = await h.boot();
    await next.complete(h.revise("count", second));
    const previous = [
      { inputVersion: 1, history: [original("root")] },
      { inputVersion: 2, history: [original("Pause"), { input: answer.text, inputVersion: 2, kind: "answer" }] },
    ];
    expect(h.planner.mock.calls.at(-1)![0].previous).toEqual(previous);
    expect(h.verify.mock.calls.at(-1)![0].previous).toEqual(previous);
    h.tamper("changed artifact", root);
    expect((await next.inbox.lookup(action)).taskId).toBeUndefined();
    expect(h.approve).toHaveBeenCalledTimes(2);
  });

  it("allows only one branch under concurrent inputs and keeps a stopped successor sealed", async () => {
    const h = fixture(), s = await h.boot();
    const root = await s.complete(h.request("root"));
    const a = h.revise("one", root, "Pause"), b = h.revise("two", root, "Pause");
    const receipts = await Promise.all([s.receive(a), s.receive(b), s.receive(a)]);
    const chosen = receipts.findIndex(r => !!r.taskId);
    expect(chosen).toBeGreaterThanOrEqual(0);
    const id = receipts[chosen].taskId!;
    expect(new Set(receipts.flatMap(r => r.taskId ?? []))).toEqual(new Set([id]));
    await s.delivered(id, "needs_input");
    const winner = chosen === 1 ? b : a;
    const stop = { ...h.message("stop"), kind: "withdraw" as const, replyTo: winner.id };
    expect(await s.receive(stop)).toMatchObject({ disposition: "accepted" });
    await waitUntil(async () => (await s.inbox.lookup(stop)).withdrawal === "stopped");
    const next = await h.boot();
    expect((await next.receive(h.revise("late", root))).taskId).toBeUndefined();
    await next.receive(winner);
    expect(next.store.listTasks()).toHaveLength(2);
    expect(next.store.getTask(id)?.status).toBe("CANCELLED");
    expect(h.approve).toHaveBeenCalledOnce();
    expect(h.planner).toHaveBeenCalledTimes(2);
    expect(h.deliveries).toHaveLength(2);
  });

  it("preserves a clarified request at the start of the oldest-first chain and bounds carryover", async () => {
    const h = fixture(), s = await h.boot();
    const begin = h.request("begin", "Which records?");
    const question = await s.receive(begin);
    expect(question.deliveryId).toBeTruthy();
    const answer = h.request("answer", "June");
    let latest = await s.complete({ ...answer, inReplyTo: question.deliveryId });
    const previous: unknown[] = [{ inputVersion: 1, history: [original(begin.text + "\n" + answer.text)],
      clarification: { request: begin.text, answer: answer.text } }];
    for (let i = 1; i <= 4; i++) {
      const action = h.revise("r" + i, latest, "Revision " + i);
      latest = await s.complete(action);
      expect(h.verify.mock.calls[i][0].previous).toEqual(previous);
      previous.push({ inputVersion: 1, history: [original(action.text)] });
    }
    expect((await s.receive(h.revise("overflow", latest))).taskId).toBeUndefined();
    expect(h.propose).toHaveBeenCalledTimes(2);
    expect(h.planner).toHaveBeenCalledTimes(5);
    expect(s.store.listTasks()).toHaveLength(5);
  });

  it("never renews an ancestor's authorization by linking to a more recent delivery", async () => {
    const h = fixture(), s = await h.boot();
    const root = await s.complete(h.request("root"));
    h.advance(40_000);
    const second = await s.complete(h.revise("next", root));
    h.advance(20_000);
    expect((await s.receive(h.revise("expired", second))).taskId).toBeUndefined();
    expect(s.store.listTasks()).toHaveLength(2);
    expect(h.planner).toHaveBeenCalledTimes(2);
  });

  it.each(["disabled", "uncertain", "source change", "missing receipt", "changed artifact", "changed correction"])(
    "requires live authority and the full delivery record (%s)", async fault => {
      const h = fixture();
      h.grant.confirmed = fault !== "uncertain";
      h.grant.successors = fault !== "disabled";
      const result = fault === "changed correction" ? (await h.answered()).result
        : await (await h.boot()).complete(h.request("root"));
      if (fault === "missing receipt" || fault.startsWith("changed")) h.tamper(fault, result);
      const next = await h.boot(true, fault === "source change" ? "s2" : "s1");
      expect((await next.receive(h.revise("next", result))).taskId).toBeUndefined();
      expect(h.approve).not.toHaveBeenCalled();
      expect(h.execute).toHaveBeenCalledOnce();
      expect(next.store.listTasks()).toHaveLength(1);
    });
});
