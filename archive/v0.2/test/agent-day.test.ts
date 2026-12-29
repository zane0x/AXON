import Database from "better-sqlite3";
import { describe, expect, it, onTestFinished, vi } from "vitest";
import { HttpWsServer, PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import { defineSuperAgentHost, defineSuperAgentWorker, type AgentConversation, type AgentConversationReply,
  type AgentDigest, type AgentInbox, type AgentJob, type AgentMessage, type AgentReceive,
  type ReturnChannel, type ReturnReply, type SuperAgentWorkerOptions } from "../src/sdk/index.js";
import { createTempDbPath, waitUntil } from "./helpers.js";

const principal = { actorId: "reader", verified: true };
const desk = { conversationRef: "desk", principal };
const rejected = "Never disclose the unverified locker";
const report = (job: AgentJob) => "Verified shelf for " + job.input;

function fixture(overview = true) {
  const tmp = createTempDbPath();
  let close: (() => Promise<void>) | undefined, ms = Date.parse("2026-01-01T00:00:00Z");
  onTestFinished(async () => { await close?.(); tmp.cleanup(); });
  const message = (id: string, text = id, conversationRef = "desk"): AgentMessage =>
    ({ id, text, principal, conversationRef, kind: "request", occurredAt: new Date(ms += 10).toISOString() });
  const conversations: AgentConversationReply[] = [], replies: ReturnReply[] = [], digests: AgentDigest[] = [];
  const gate = { member: true, enabled: true, authorized: true, revoked: false, revision: "private-policy",
    scopes: ["books", "archive"], busy: true, unknown: false };
  const hidden = new Set<string>();
  const authorize = vi.fn<ReturnChannel["authorize"]>(target => !hidden.has(target.taskId));
  const allowConversation = vi.fn<AgentConversation["authorize"]>(() => true);
  const propose = vi.fn<AgentConversation["propose"]>(({ text }) => text === "Today" ? { kind: "overview" } :
    ({ kind: "delegate", scope: text === "Archive" ? "archive" : "books", summary: text }));
  const planner = vi.fn(() => ({ goal: "Find a shelf", steps: ["private-tool-step"] }));
  const execute = vi.fn<SuperAgentWorkerOptions<string>["execute"]>((job, control) => {
    if (job.request === "Question") return control.suspend!("Which branch?", "cursor-value");
    return job.request === "Failed" ? rejected : report(job);
  });
  const resume = vi.fn((job: AgentJob) => report(job));
  const verify = vi.fn((job: AgentJob, text: string) => text === report(job));

  async function boot(connect = true, label = "private-source") {
    await close?.();
    let receive!: AgentReceive, inbox!: AgentInbox;
    const host = defineSuperAgentHost({
      name: "catalog", ownership: "router", execution: { revision: "v1", continuation: "v1" }, memory: {},
      ...(overview && { overview: true }),
      source: { kind: "library", instanceId: "shop", principalId: "reader", selfActorId: "bot", eventSource: label,
        revision: "s1", start(fn, access) { receive = fn; inbox = access!; } },
      durableIntake: { ttlMs: 600_000, isMember: () => gate.member },
      readPolicy: () => ({ revision: gate.revision, sourceEnabled: gate.enabled, principalAuthorized: gate.authorized,
        revoked: gate.revoked, allowedScopes: gate.scopes }),
      conversation: { name: "desk", language: "zh-CN", questions: {}, replies: {}, propose, authorize: allowConversation,
        deliver(reply) { conversations.push(reply); return "sent"; } },
      attention: { language: "zh-CN", windowMs: 1000, maxChars: 200, decide: () => gate.busy ? "hold" : "interrupt",
        deliver(digest) { digests.push(digest); return gate.unknown ? "unknown" : "sent"; } },
      verify, authorize, deliver(reply) { replies.push(reply); return gate.unknown ? "unknown" : "sent"; },
    });
    const store = new SqliteStore(tmp.dbPath), plugins = new PluginRegistry();
    await plugins.use(host.plugin);
    const workerId = "private-worker", authToken = "fixture";
    const router = new RouterService({ store, plugins, allowedWorkers: [workerId], returnChannels: host.channels,
      now: () => new Date(ms) });
    const server = new HttpWsServer({ router, host: "127.0.0.1", port: 0, authToken });
    const { url } = await server.start();
    const worker = defineSuperAgentWorker<string>({ name: "catalog", scope: "books", revision: "v1", memory: {},
      planner, execute, continuation: { revision: "v1", resume,
        parse(raw) { if (typeof raw !== "string") throw Error(); return raw; } },
    })({ workerId, routerUrl: url, authToken, autoReconnect: false });
    close = async () => { await worker.stop(); await server.stop(); store.close(); };
    if (connect) await worker.connect();

    const submit = async (id: string, text = id, room = "desk") => {
      const receipt = await receive(message(id, text, room));
      expect(receipt).toMatchObject({ stage: "routed", disposition: "accepted" });
      const task = receipt.taskId!;
      if (text === "Question") await waitUntil(() => replies.some(r => r.taskId === task));
      else if (text === "Failed") await waitUntil(() => !!store.listAttemptsByTask(task)[0]?.verificationJson);
      else if (text !== "Archive" && connect) await waitUntil(() => store.getTask(task)?.status === "COMPLETED");
      return task;
    };
    const flush = async () => { ms += 1000; await router.flushPendingNotifications(); };
    const page = async (limit = 8, cursor?: string) => {
      const view = await inbox.overview!({ ...desk, limit, ...(cursor && { cursor }) });
      if (view.state === "unavailable") throw Error("Expected an authorized page");
      return view;
    };
    const detail = (ref: string) => inbox.detail!({ ...desk, ref });
    const records = () => store.listTasks().map(task => ({ task, attempts: store.listAttemptsByTask(task.taskId),
      notifications: store.listNotificationsByTask(task.taskId), artifacts: store.listArtifactsByTask(task.taskId),
      messages: store.listMessagesByTask(task.taskId).map(m => m.messageId) }));
    const fail = async (original: AgentMessage) => {
      execute.mockImplementationOnce(() => { throw Error("private-worker diagnostic and link"); });
      const { taskId } = await receive(original);
      expect(taskId).toBeTruthy();
      await waitUntil(() => store.getTask(taskId!)?.status === "FAILED");
      return taskId!;
    };
    return { submit, fail, receive, store, router, flush, inbox, page, detail, records };
  }
  return { boot, dbPath: tmp.dbPath, message, conversations, replies, digests, gate, hidden, authorize, allowConversation,
    propose, planner, execute, resume, verify, advance(delay: number) { ms += delay; } };
}

const unavailable = { state: "unavailable" };
const empty = { state: "empty", items: [] };
const privateData = /private-(?:worker|policy|source|tool)|tsk_ret_|cursor-value|Never disclose|Hidden|Other room/;

describe("the reader's private day", () => {
  it("keeps the exact admission across two distinct stops without granting progress, replies or reports", async () => {
    const h = fixture(), s = await h.boot();
    const original = h.message("one", "Library"), other = h.message("two", "Failed");
    const failed = await s.fail(original);
    const failedAt = s.store.listAttemptsByTask(failed)[0].updatedAt;
    const rejected = (await s.receive(other)).taskId!;
    await waitUntil(() => !!s.store.listAttemptsByTask(rejected)[0]?.verificationJson);
    await s.flush();
    const inspect = async (source: typeof s) => {
      const before = source.records();
      const view = await source.page();
      expect(view.items.map(i => i.reason)).toEqual(["verification_failed", "execution_failed"]);
      const [rejection, failure] = await Promise.all(view.items.map(i => source.detail(i.ref)));
      expect(rejection?.timeline.at(-1)?.kind).toBe("rejected");
      expect(failure?.timeline.map(e => e.kind)).toEqual(["requested", "admitted", "attempt", "accepted", "failed"]);
      expect(failure?.timeline.at(-1)).toEqual({ kind: "failed", at: failedAt, version: 1 });
      for (const detail of [rejection, failure]) {
        expect(detail).toMatchObject({ group: "blocked" });
        expect(Object.keys(detail!).sort()).toEqual(["group", "reason", "ref", "timeline", "title"]);
      }
      expect(JSON.stringify([view, rejection, failure])).not.toMatch(privateData);
      for (const [input, taskId] of [[original, failed], [other, rejected]] as const) {
        const expected = { stage: "routed", disposition: "duplicate", reason: "already_routed", taskId };
        expect(await source.inbox.lookup(input)).toEqual(expected);
        expect(await source.receive(input)).toEqual(expected);
        expect(source.inbox.observe(input)).toBeNull();
        expect(await source.inbox.report({ ...desk, taskId })).toBeUndefined();
      }
      expect(source.records()).toEqual(before);
      return view.items[1].ref;
    };
    const ref = await inspect(s);
    const restarted = await h.boot(false);
    expect(await restarted.detail(ref)).toBeUndefined();
    await inspect(restarted);
    const correction = { ...h.message("change", "More"), kind: "correction" as const, replyTo: original.id };
    expect((await restarted.receive(correction)).taskId).toBeUndefined();
    expect(restarted.store.listTasks()).toHaveLength(2);
    expect(h.propose).toHaveBeenCalledTimes(2);
    expect(h.execute).toHaveBeenCalledTimes(2);
    expect(h.verify).toHaveBeenCalledOnce();
    expect([...h.replies, ...h.digests, ...h.conversations]).toEqual([]);
  });

  it("checks the original and live authority again before disclosing a stopped assignment", async () => {
    const h = fixture(), s = await h.boot();
    const input = h.message("one", "Library");
    const taskId = await s.fail(input);
    const [item] = (await s.page()).items;
    for (const change of [{ text: "Different" }, { conversationRef: "elsewhere" },
      { occurredAt: h.message("later").occurredAt }, { principal: { ...principal, actorId: "other" } }]) {
      expect((await s.inbox.lookup({ ...input, ...change })).taskId).toBeUndefined();
    }
    for (const change of [{ enabled: false }, { authorized: false }, { member: false }, { revoked: true },
      { revision: "another" }, { scopes: ["archive"] }]) {
      const saved = { ...h.gate };
      Object.assign(h.gate, change);
      expect((await s.inbox.lookup(input)).taskId).toBeUndefined();
      expect(await s.detail(item.ref)).toBeUndefined();
      Object.assign(h.gate, saved);
    }
    h.hidden.add(taskId);
    expect(await s.page()).toEqual(empty);
    expect(await s.detail(item.ref)).toBeUndefined();
    h.hidden.clear();
    expect((await s.inbox.lookup(input)).taskId).toBe(taskId);
    h.advance(600_000);
    expect(await s.page()).toEqual(empty);
    expect((await s.inbox.lookup(input)).taskId).toBeUndefined();
    expect(h.execute).toHaveBeenCalledOnce();
  });

  it("retains admission with an uncertain outcome and hides mismatched assignment versions", async () => {
    const h = fixture(), s = await h.boot();
    const input = h.message("one");
    const id = await s.fail(input);
    const [item] = (await s.page()).items;
    const status = s.store.listMessagesByTask(id).find(row => row.msgType === "attempt.status" &&
      JSON.parse(row.payloadJson).kind === "failed")!;
    s.store.updateMessageDelivery(status.messageId, "rejected", "private-worker error", status.updatedAt);
    const unresolved = await s.detail(item.ref);
    expect(unresolved?.reason).toBe("unknown");
    expect(unresolved?.timeline.some(e => e.kind === "failed")).toBe(false);
    expect(await s.inbox.lookup(input)).toMatchObject({ stage: "routed", taskId: id });
    const [attempt] = s.store.listAttemptsByTask(id);
    s.store.updateAttempt(attempt.attemptId, { acceptedInputVersion: 0 });
    expect(await s.page()).toEqual(empty);
    expect(await s.detail(item.ref)).toBeUndefined();
    expect((await s.inbox.lookup(input)).taskId).toBeUndefined();
    expect(h.execute).toHaveBeenCalledOnce();
  });

  it("leaves the default inbox unchanged without the opt-in", async () => {
    const h = fixture(false), s = await h.boot();
    const input = h.message("one");
    await s.fail(input);
    expect(s.inbox.overview).toBeUndefined();
    expect((await s.inbox.lookup(input)).taskId).toBeUndefined();
    expect((await s.receive(input)).taskId).toBeUndefined();
    expect(h.execute).toHaveBeenCalledOnce();
  });

  it.each(["execution_failed", "verification_failed"])("distinguishes an explicit retry after %s from a new execution", async reason => {
    const h = fixture(), s = await h.boot();
    const input = h.message("one", reason === "execution_failed" ? "One" : "Failed");
    const id = reason === "execution_failed" ? await s.fail(input) : (await s.receive(input)).taskId!;
    if (reason === "verification_failed") await waitUntil(() => !!s.store.listAttemptsByTask(id)[0]?.verificationJson);
    const restarted = await h.boot(false);
    const [item] = (await restarted.page()).items;
    expect(item.reason).toBe(reason);
    expect(restarted.router.retryTask(id, { reason: "private-worker retry" }).dispatchedAttemptId).toBeNull();
    const before = restarted.records();
    const detail = await restarted.detail(item.ref);
    expect(detail?.reason).toBe("retry_pending");
    expect(detail?.timeline.some(e => e.kind === "failed" || e.kind === "rejected")).toBe(false);
    expect(JSON.stringify(detail)).not.toMatch(privateData);
    expect(await restarted.inbox.lookup(input)).toMatchObject({ taskId: id, stage: "routed" });
    expect(restarted.inbox.observe(input)).toBeNull();
    expect(restarted.records()).toEqual(before);
    expect(h.execute).toHaveBeenCalledOnce();
  });

  it("separates responsibility from blockers and held reports without sending or changing work", async () => {
    const h = fixture(), s = await h.boot();
    expect(await s.page()).toEqual(empty);
    const held = await s.submit("one", "Blue");
    await s.submit("ask", "Question");
    await s.submit("reject", "Failed");
    await s.submit("index", "Archive");
    await s.submit("other", "Other room", "elsewhere");
    h.hidden.add(await s.submit("hide", "Hidden"));
    await s.flush();
    const before = s.records();
    const view = await s.page();
    expect(view.state).toBe("ready");
    expect(view.items.map(i => i.group)).toEqual(["you", "blocked", "blocked", "results"]);
    expect(view.items.map(i => i.reason)).toEqual(["answer", "no_worker", "verification_failed", "verified"]);
    const [question, capacity, rejectedWork, result] = await Promise.all(view.items.map(i => s.detail(i.ref)));
    expect(question).toMatchObject({ question: "Which branch?", reason: "answer" });
    expect(capacity?.timeline.map(e => e.kind)).not.toContain("attempt");
    expect(rejectedWork?.timeline.map(e => e.kind)).toContain("rejected");
    expect(rejectedWork?.conclusion).toBeUndefined();
    expect(result).toMatchObject({ delivery: "held", conclusion: "Verified shelf for Blue" });
    const steps = result!.timeline.map(e => e.kind);
    expect(steps).toEqual(expect.arrayContaining(["requested", "admitted", "attempt", "verified"]));
    expect(steps).not.toContain("delivered");
    const publicView = JSON.stringify([view, question, capacity, rejectedWork, result]);
    expect(publicView).not.toMatch(privateData);
    for (const { task } of before) {
      expect(publicView).not.toContain(task.taskId);
      if (task.activeAttemptId) expect(publicView).not.toContain(task.activeAttemptId);
    }
    expect(await s.detail(held)).toBeUndefined();
    expect((await s.page()).items).toHaveLength(4);
    expect(s.records()).toEqual(before);
    expect(h.propose).toHaveBeenCalledTimes(6);
    expect(h.execute).toHaveBeenCalledTimes(5);
    expect(h.verify).toHaveBeenCalledTimes(4);
    expect(h.digests).toEqual([]);
    expect(h.replies).toHaveLength(1);
  });

  it("refreshes the question while a read is awaiting authorization and records actual delivery separately", async () => {
    const h = fixture(), s = await h.boot();
    const taskId = await s.submit("ask", "Question");
    const [waiting] = (await s.page()).items;
    expect(waiting.reason).toBe("answer");
    const answer = { ...h.message("response", "East"), inReplyTo: h.replies[0].deliveryId };
    h.authorize.mockImplementationOnce(async () => {
      await s.receive(answer);
      return true;
    });
    expect((await s.detail(waiting.ref))?.question).toBeUndefined();
    await waitUntil(() => s.store.getTask(taskId)?.status === "COMPLETED");
    const [held] = (await s.page()).items;
    expect(held).toMatchObject({ group: "results", reason: "verified", delivery: "held" });
    h.gate.busy = false;
    await s.flush();
    expect(h.digests).toHaveLength(1);
    expect(h.digests[0].summary).toContain("结果已核验");
    const [sent] = (await s.page()).items;
    const detail = await s.detail(sent.ref);
    expect(detail).toMatchObject({ delivery: "sent", conclusion: "Verified shelf for East" });
    expect(detail?.timeline).toEqual(expect.arrayContaining([
      expect.objectContaining({ kind: "input", version: 2 }), expect.objectContaining({ kind: "accepted", version: 2 }),
      expect.objectContaining({ kind: "delivered" }),
    ]));
    expect(h.resume).toHaveBeenCalledOnce();
  });

  it("never requests a reader decision from a question with an unknown receipt", async () => {
    const h = fixture(), s = await h.boot();
    h.gate.unknown = true;
    h.gate.busy = false;
    await s.submit("lost", "Question");
    await s.submit("report", "Blue");
    await s.flush();
    const view = await s.page();
    expect(view.items.some(i => i.group === "you" || i.reason === "answer")).toBe(false);
    expect(view.items).toContainEqual(expect.objectContaining({ group: "blocked", reason: "waiting" }));
    expect(view.items).toContainEqual(expect.objectContaining({ group: "results", delivery: "unknown" }));
    for (const item of view.items) expect((await s.detail(item.ref))?.question).toBeUndefined();
    expect(h.replies).toHaveLength(1);
    expect(h.digests).toHaveLength(1);
  });

  it("keeps an independently verified result readable when the group delivery proof is incomplete", async () => {
    const h = fixture(), s = await h.boot();
    h.gate.busy = false;
    await s.submit("book", "Blue");
    await s.flush();
    const [sent] = (await s.page()).items;
    expect(sent.delivery).toBe("sent");
    const db = new Database(h.dbPath);
    try {
      expect(db.prepare("UPDATE return_receipts SET digest_summary = 'changed' WHERE digest_id = ?")
        .run(h.digests[0].deliveryId).changes).toBe(1);
    } finally { db.close(); }
    const result = await s.detail(sent.ref);
    expect(result).toMatchObject({ delivery: "unknown", conclusion: "Verified shelf for Blue" });
    expect(result?.timeline.map(e => e.kind)).not.toContain("delivered");
    expect(h.digests).toHaveLength(1);
  });

  it("bounds the timeline to the latest input instead of returning a transcript", async () => {
    const h = fixture(), s = await h.boot(false);
    const taskId = await s.submit("original", "Blue");
    for (let i = 1; i <= 12; i++) {
      const edit = { ...h.message("edit-" + i, "private-edit-" + i), kind: "correction" as const, replyTo: "original" };
      expect(await s.receive(edit)).toMatchObject({ disposition: "accepted_follow_up", taskId });
    }
    const [item] = (await s.page()).items;
    const detail = await s.detail(item.ref);
    expect(detail?.timeline.filter(e => e.kind === "input")).toEqual([expect.objectContaining({ version: 13 })]);
    expect(JSON.stringify(detail)).not.toContain("private-edit-");
    expect(s.store.listAttemptsByTask(taskId)).toEqual([]);
  });

  it("binds opaque pages and details to the actor, room, time, source and current process", async () => {
    const h = fixture(), s = await h.boot();
    await s.submit("Red");
    const green = await s.submit("Green");
    await s.submit("Blue");
    h.hidden.add(await s.submit("hide", "Hidden"));
    const first = await s.page(1), second = await s.page(1, first.next), third = await s.page(1, second.next);
    expect([first.state, second.state, third.state]).toEqual(["partial", "partial", "ready"]);
    expect(third.next).toBeUndefined();
    expect([first, second, third].map(p => p.items.map(i => i.title))).toEqual([["Blue"], ["Green"], ["Red"]]);
    const ref = first.items[0].ref, cursor = first.next!;
    expect(JSON.stringify([first, second, third])).not.toMatch(privateData);
    expect(await s.detail(ref + "x")).toBeUndefined();
    for (const bad of [{ conversationRef: "another" }, { principal: { ...principal, actorId: "other" } },
      { principal: { ...principal, isBot: true } }, { principal: { ...principal, verified: false } }]) {
      expect(await s.inbox.overview!({ ...desk, ...bad, cursor, limit: 1 })).toEqual(unavailable);
      expect(await s.inbox.detail!({ ...desk, ...bad, ref })).toBeUndefined();
    }
    expect(await s.inbox.overview!({ ...desk, cursor: cursor + "x", limit: 1 })).toEqual(unavailable);
    for (const limit of [0, 11]) expect(await s.inbox.overview!({ ...desk, limit })).toEqual(unavailable);
    h.hidden.add(green);
    expect(await s.inbox.overview!({ ...desk, cursor, limit: 1 })).toEqual(unavailable);
    expect(await s.detail(second.items[0].ref)).toBeUndefined();
    h.hidden.delete(green);
    h.advance(300_001);
    expect(await s.detail(ref)).toBeUndefined();
    expect(await s.inbox.overview!({ ...desk, cursor, limit: 1 })).toEqual(unavailable);
    const [renewed] = (await s.page()).items;
    const restored = await h.boot(false);
    expect(await s.inbox.overview!(desk)).toEqual(unavailable);
    expect(await restored.detail(renewed.ref)).toBeUndefined();
    const [after] = (await restored.page()).items;
    expect(await restored.detail(after.ref)).toMatchObject({ title: "Blue" });
    const foreign = await h.boot(false, "other-source");
    expect(await foreign.detail(after.ref)).toBeUndefined();
    expect(await foreign.page()).toEqual(empty);
  });

  it("removes hidden and out-of-scope records without counting them, including after verification rejection", async () => {
    const h = fixture(), s = await h.boot();
    const failed = await s.submit("reject", "Failed");
    await s.submit("index", "Archive");
    const restored = await h.boot(false);
    expect((await restored.page()).items).toHaveLength(2);
    h.authorize.mockImplementationOnce(async () => {
      await Promise.resolve();
      h.gate.scopes = ["books"];
      return true;
    });
    const view = await restored.page(1);
    expect(view).toEqual({ state: "ready", items: [expect.objectContaining({ reason: "verification_failed" })] });
    const { ref } = view.items[0];
    expect(JSON.stringify(await restored.detail(ref))).not.toMatch(privateData);
    h.hidden.add(failed);
    expect(await restored.page()).toEqual(empty);
    expect(await restored.detail(ref)).toBeUndefined();
    expect(h.digests).toHaveLength(0);
    expect(h.verify).toHaveBeenCalledOnce();
  });

  it("rechecks read and transport authority on each use, including across async permission checks", async () => {
    const h = fixture(), s = await h.boot();
    await s.submit("one", "Blue");
    const { ref } = (await s.page()).items[0];
    for (const change of [{ enabled: false }, { authorized: false }, { member: false }, { revoked: true }]) {
      const saved = { ...h.gate };
      Object.assign(h.gate, change);
      expect(await s.inbox.overview!(desk)).toEqual(unavailable);
      expect(await s.detail(ref)).toBeUndefined();
      Object.assign(h.gate, saved);
    }
    h.allowConversation.mockResolvedValue(false);
    expect(await s.inbox.overview!(desk)).toEqual(unavailable);
    expect(await s.detail(ref)).toBeUndefined();
    h.allowConversation.mockResolvedValue(true);
    const revoke = async () => { await Promise.resolve(); h.gate.member = false; return true; };
    h.authorize.mockImplementationOnce(revoke);
    expect(await s.inbox.overview!(desk)).toEqual(unavailable);
    h.gate.member = true;
    h.authorize.mockImplementationOnce(revoke);
    expect(await s.detail(ref)).toBeUndefined();
    expect(h.digests).toEqual([]);
  });

  it("does not send a title hidden during asynchronous conversation authorization", async () => {
    const h = fixture(), s = await h.boot();
    const id = await s.submit("one", "Blue");
    h.allowConversation.mockImplementationOnce(async () => {
      await Promise.resolve();
      h.hidden.add(id);
      return true;
    });
    await s.receive(h.message("status", "Today"));
    expect(h.hidden.has(id)).toBe(true);
    expect(JSON.stringify(h.conversations)).not.toContain("Blue");
  });

  it("renders a trusted overview in this room and cannot replay it into another send", async () => {
    const h = fixture(), s = await h.boot();
    await s.submit("ask", "Question");
    await s.submit("reject", "Failed");
    await s.submit("one", "Blue");
    await s.submit("other", "Other room", "elsewhere");
    h.hidden.add(await s.submit("hidden-index", "Archive"));
    const visible = h.propose.mock.calls.at(-1)![0].openCandidateCount;
    const query = h.message("status", "Today");
    const receipt = await s.receive(query);
    expect(receipt.deliveryId).toBeTruthy();
    expect(h.conversations).toMatchObject([{ kind: "progress", conversationRef: "desk" }]);
    const output = h.conversations[0].text;
    expect(output).toContain("核验未通过");
    for (const title of ["Blue", "Question", "Failed"]) expect(output).toContain(title);
    expect(output).not.toMatch(privateData);
    const proposed = h.propose.mock.calls.at(-1)![0];
    expect(proposed.openCandidateCount).toBe(visible);
    expect(JSON.stringify(proposed)).not.toMatch(/Question|Blue|Failed|Other room|Archive/);
    expect(output).not.toContain("Archive");
    expect((await s.receive(query)).disposition).toBe("duplicate");
    h.propose.mockReturnValueOnce({ kind: "overview", text: rejected } as { kind: "overview" });
    expect((await s.receive(h.message("forgery", "Today"))).deliveryId).toBeUndefined();
    expect(h.conversations).toHaveLength(1);
    expect(h.digests).toHaveLength(0);
    expect(s.store.listTasks()).toHaveLength(5);
  });
});
