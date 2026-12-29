import assert from "node:assert/strict";
import { it, onTestFinished } from "vitest";
import { HttpWsServer, PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import { defineSuperAgentHost, defineSuperAgentWorker, type AgentConversationReply, type AgentInbox,
  type AgentMessage, type AgentReceive, type AmendmentAction, type ReturnReply } from "../src/sdk/index.js";
import { RouterToWorkerMessageSchema } from "../src/protocol/index.js";
import { createTempDbPath, waitUntil } from "./helpers.js";

const who = { principal: { actorId: "reader", verified: true }, conversationRef: "desk" };
const words = "  Change my second library request to blue books only.  ";

function fixture(options: { liveAsk?: boolean; language?: "zh-CN"; memory?: boolean } = {}) {
  const memory = options.memory === false ? undefined : {};
  const tmp = createTempDbPath();
  let stop: (() => Promise<void>) | undefined;
  onTestFinished(async () => { await stop?.(); tmp.cleanup(); });
  const now = { ms: Date.parse("2026-02-11T12:00:00Z") };
  const clock = () => new Date(now.ms += 10).toISOString();
  const request = (id: string, text: string): AgentMessage =>
    ({ ...who, kind: "request", id, text, occurredAt: clock() });
  const menus: AgentConversationReply[] = [], replies: ReturnReply[] = [];
  const executions: string[] = [], resumes: string[] = [];
  const flags = { authorized: true, proposals: 0, hide: "", member: true, unknown: false, confirmations: 0,
    running: false, authorize: undefined as (() => boolean | Promise<boolean>) | undefined };
  const edit = request("edit", words);
  async function boot(enabled = true) {
    await stop?.();
    let receive!: AgentReceive, inbox!: AgentInbox;
    const host = defineSuperAgentHost({
      name: "catalog", ownership: "router", execution: { revision: "v1", continuation: "v1" },
      overview: true, memory,
      source: { kind: "library", instanceId: "desk", eventSource: "books", revision: "s1",
        principalId: "reader", selfActorId: "assistant", start(fn, access) { receive = fn; inbox = access!; } },
      durableIntake: { ttlMs: 600000, isMember: () => flags.member },
      readPolicy: () => ({ revision: "p1", sourceEnabled: true, principalAuthorized: true, allowedScopes: ["library"] }),
      conversation: { name: "books", replies: {}, questions: {}, language: options.language,
        amendmentIntent: enabled ? m => m.id.startsWith("edit") ? "amend" : "ordinary" : undefined,
        propose() { flags.proposals++; return { kind: "delegate", scope: "library", summary: "Books" }; },
        authorize: () => flags.authorize ? flags.authorize() : flags.authorized,
        deliver(reply) { menus.push(reply); return flags.unknown ? "unknown" : "sent"; } },
      withdrawal: { classifyReply() { flags.confirmations++; return "answer"; } },
      authorize: target => target.taskId !== flags.hide,
      deliver(reply) { replies.push(reply); return "sent"; },
      verify: (job, result) => job.inputVersion === 2 && result === "Read " + job.input,
    });
    const store = new SqliteStore(tmp.dbPath), plugins = new PluginRegistry();
    await plugins.use(host.plugin);
    const workerId = "librarian", authToken = "fixture";
    const router = new RouterService({ store, plugins, allowedWorkers: [workerId], returnChannels: host.channels,
      now: () => new Date(now.ms) });
    const server = new HttpWsServer({ router, host: "127.0.0.1", port: 0, authToken });
    const { url } = await server.start();
    const worker = defineSuperAgentWorker<string>({
      name: "catalog", revision: "v1", scope: "library", memory,
      planner: () => ({ goal: "Books", steps: ["Read"] }),
      execute(job, control) {
        executions.push(job.input);
        if (job.request.startsWith("Busy ") && job.inputVersion === 1) {
          return control.ask("Which shelf?", job.request).then(text => "Read " + text);
        }
        if (flags.running && job.request === "Second library request" && job.inputVersion === 1) {
          return new Promise<string>(resolve => control.signal.addEventListener("abort", () => resolve("stale"), { once: true }));
        }
        if (options.liveAsk && job.inputVersion === 1) {
          return control.ask("Which section?", job.request).then(text => {
            resumes.push(text);
            return "Read " + text;
          });
        }
        if (job.inputVersion === 1) return control.suspend!("Which section?", job.request);
        return "Read " + job.input;
      },
      continuation: { revision: "v1", parse(raw) { if (typeof raw !== "string") throw Error(); return raw; },
        resume(job) { resumes.push(job.input); return "Read " + job.input; } },
    })({ workerId, authToken, routerUrl: url, autoReconnect: false });
    stop = async () => { await worker.stop(); await server.stop(); store.close(); };
    return { store, receive, inbox, router, connect: () => worker.connect() };
  }

  async function offer(waiting = false, uncertain = false) {
    const s = await boot();
    const a = await s.receive(request("a", "First library request"));
    const b = await s.receive(request("b", "Second library request"));
    assert.ok(a.taskId && b.taskId && a.taskId !== b.taskId, JSON.stringify([a, b]));
    if (waiting) {
      await s.connect();
      // Worker callbacks can begin before the Router records attempt.accept.
      const firstId = a.taskId, secondId = b.taskId;
      await waitUntil(() => s.store.getTask(firstId)?.status === "WAITING_INPUT" &&
        s.store.getTask(secondId)?.status === (flags.running ? "RUNNING" : "WAITING_INPUT") &&
        replies.filter(r => r.kind === "needs_input").length === (flags.running ? 1 : 2) &&
        s.store.returns!.pending().length === 0 && executions.length === 2);
    }
    flags.unknown = uncertain;
    const prompt = await s.receive({ ...edit, occurredAt: clock() });
    assert.equal(menus.length, 1, JSON.stringify(prompt));
    const menu = menus[0];
    assert.deepEqual(menu.amendmentChoices, menu.text.split("\n").slice(1));
    const [first, second] = menu.amendmentChoices!;
    assert.ok(first && second && first !== second);
    const action: AmendmentAction = { ...who, kind: "amend", confirmed: true, id: "click",
      inReplyTo: menu.deliveryId, label: second, occurredAt: clock() };
    return { ...s, a: a.taskId, b: b.taskId, first, action, prompt };
  }
  return { boot, offer, flags, menus, executions, replies, resumes, now, request, clock };
}

it("corrects only B once after a restart, concurrent clicks and another restart", async () => {
  const h = fixture();
  const { a, b, action, first } = await h.offer();
  const live = await h.boot();
  const before = live.store.getTask(a);
  assert.ok(before);
  assert.notEqual((await live.inbox.lookup(action)).stage, "routed");
  const results = await Promise.all([live.receive(action), live.receive(action),
    live.receive({ ...action, id: "second-click" })]);
  assert.equal(results.filter(r => r.disposition === "accepted_follow_up").length, 1, JSON.stringify(results));
  const proof = await live.inbox.lookup(action);
  assert.equal(proof.taskId, b, JSON.stringify(proof));
  assert.equal(proof.inputVersion, 2);
  assert.equal(proof.amendment, "routed");
  assert.equal((await live.receive({ ...action, label: first })).taskId, undefined);
  assert.equal((await live.receive({ ...action, id: "another", label: first })).taskId, undefined);
  assert.deepEqual(live.store.getTask(a), before);
  const restarted = await h.boot();
  assert.equal((await restarted.receive(action)).disposition, "duplicate");
  assert.deepEqual(await restarted.inbox.lookup(action), proof);
  assert.equal(restarted.store.listTasks().length, 2);
  assert.equal(restarted.store.getTask(a)!.inputVersion, 1);
  assert.equal(restarted.store.getTask(b)!.inputVersion, 2);
  const events = restarted.store.listEventsByTask(b).filter(e => e.kind === "super_agent.correction");
  assert.equal(events.length, 1);
  assert.equal(events[0].rawText, words);
  assert.equal(events[0].occurredAt, restarted.store.returns!.inbox!.read("books", "edit")!.message.occurredAt);
  assert.equal(h.flags.proposals, 2);
  assert.equal(h.flags.confirmations, 0);
  assert.equal(h.menus.length, 1);
});

it("lets only one button consume the same prompt when A and B race", async () => {
  const h = fixture();
  const { a, b, action, first, receive, store } = await h.offer();
  const left = { ...action, label: first, id: "click-left" };
  const buttons = [left, action], ids = [a, b];
  const receipts = await Promise.all(buttons.map(btn => receive(btn)));
  const won = receipts.findIndex(r => r.disposition === "accepted_follow_up");
  assert.ok(won >= 0, JSON.stringify(receipts));
  assert.equal(receipts[won].taskId, ids[won]);
  assert.equal(receipts[1 - won].taskId, undefined);
  for (const [i, id] of ids.entries()) {
    assert.equal(store.getTask(id)?.inputVersion, i === won ? 2 : 1);
    assert.equal(store.listEventsByTask(id).filter(e => e.kind === "super_agent.correction").length, i === won ? 1 : 0);
  }
  const next = await h.boot();
  const accepted = buttons[won];
  assert.equal((await next.receive(accepted)).disposition, "duplicate");
  assert.equal((await next.receive(buttons[1 - won])).taskId, undefined);
  assert.equal((await next.inbox.lookup(buttons[1 - won])).taskId, undefined);
  const other = h.request(accepted.id, "Another action");
  assert.equal((await next.receive(other)).taskId, undefined);
  assert.equal((await next.receive({ ...other, kind: "correction", replyTo: "a" })).taskId, undefined);
  assert.equal((await next.receive({ ...who, id: accepted.id, occurredAt: other.occurredAt,
    kind: "withdraw", replyTo: "a" })).withdrawal, undefined);
  assert.equal(next.store.listTasks().length, 2);
  assert.equal(next.store.getTask(ids[won])?.inputVersion, 2);
  assert.equal(next.store.getTask(ids[1 - won])?.inputVersion, 1);
  assert.equal(h.flags.proposals, 2);
});

it("does not apply a stale confirmation after a withdrawal or switch to a sibling", async () => {
  const h = fixture();
  const { a, b, action, first, receive, store } = await h.offer();
  const before = store.getTask(a);
  const stopped = await receive({ ...who, id: "stop", kind: "withdraw", replyTo: "b", occurredAt: action.occurredAt });
  assert.equal(stopped.withdrawal, "stopped", JSON.stringify(stopped));
  assert.equal((await receive(action)).taskId, undefined);
  assert.equal((await receive({ ...action, label: first, id: "alternative" })).taskId, undefined);
  assert.deepEqual(store.getTask(a), before);
  assert.equal(store.getTask(b)?.inputVersion, 1);
  assert.equal(store.getTask(b)?.status, "CANCELLED");
  assert.equal(store.listPendingEvents().length, 0);
});

it("corrects a waiting task as new input without answering its outstanding question", async () => {
  const h = fixture();
  const { a, b, action, store, receive, inbox } = await h.offer(true);
  const original = store.getTask(a);
  const attempt = store.getTask(b)!.activeAttemptId;
  const result = await receive(action);
  assert.equal(result.taskId, b, JSON.stringify(result));
  await waitUntil(() => store.getTask(b)?.status === "COMPLETED");
  await waitUntil(() => h.replies.some(r => r.taskId === b && r.kind === "result_ready"));
  assert.deepEqual(store.getTask(a), original);
  assert.equal((await inbox.lookup(action)).amendment, "verified");
  assert.equal((await receive(action)).disposition, "duplicate");
  assert.deepEqual(h.resumes, []);
  assert.equal(h.executions.filter(text => text === words).length, 1);
  assert.equal(store.returns!.inputAt!(b, 2)?.kind, "correction");
  const appends = store.listMessagesByTask(b).filter(m => m.msgType === "attempt.append_input");
  assert.equal(appends.length, 1);
  assert.equal(appends[0].attemptId, attempt);
  const wire = JSON.parse(appends[0].payloadJson);
  assert.equal(wire.agentQuestionCorrection, true);
  const previous = h.replies.find(r => r.kind === "needs_input" && r.taskId === b);
  assert.ok(previous?.kind === "needs_input");
  assert.equal(wire.inReplyToRequestId, previous.requestId);
  assert.equal(RouterToWorkerMessageSchema.safeParse(wire).success, true);
  for (const patch of [{ taskId: "unrelated" }, { substantive: false }, { inReplyToRequestId: undefined },
    { inputVersion: 1 }, { observationRevision: 1 }]) {
    assert.equal(RouterToWorkerMessageSchema.safeParse({ ...wire, ...patch }).success, false);
  }
  assert.equal(store.getTask(a)?.status, "WAITING_INPUT");
  assert.equal(store.getTask(b)?.inputVersion, 2);
  assert.equal(h.menus.length, 1);
  await waitUntil(() => store.returns!.pending().length === 0);
  const replacement = await h.boot();
  await replacement.connect();
  await waitUntil(() => replacement.store.getTask(a)?.status === "WAITING_INPUT");
  assert.equal((await replacement.receive(action)).disposition, "duplicate");
  assert.equal((await replacement.inbox.lookup(action)).amendment, "verified");
  assert.equal(replacement.store.getTask(b)?.inputVersion, 2);
  assert.equal(replacement.store.listAttemptsByTask(b).length, 1);
  assert.equal(replacement.store.listMessagesByTask(b).filter(m => m.msgType === "attempt.append_input").length, 1);
  assert.equal(h.executions.filter(text => text === words).length, 1);
  assert.equal(h.replies.filter(r => r.kind === "result_ready" && r.taskId === b).length, 1);
  assert.deepEqual(h.resumes, []);
});

it("uses the selected Chinese button instead of a task hint in the text, including a live ask without memory", async () => {
  const h = fixture({ language: "zh-CN", liveAsk: true, memory: false });
  const { a, b, action, first, receive, inbox, store } = await h.offer(true);
  assert.equal(first, "请求 A · v1");
  const chosen = { ...action, label: first };
  assert.equal((await receive(chosen)).taskId, a);
  await waitUntil(() => h.replies.some(r => r.taskId === a && r.kind === "result_ready"));
  assert.equal((await inbox.lookup(chosen)).amendment, "verified");
  assert.equal((await receive(chosen)).disposition, "duplicate");
  assert.equal(store.getTask(a)?.inputVersion, 2);
  assert.equal(store.getTask(b)?.inputVersion, 1);
  assert.equal(store.getTask(b)?.status, "WAITING_INPUT");
  assert.equal(store.listMessagesByTask(b).filter(r => r.msgType === "attempt.append_input").length, 0);
  assert.equal(h.executions.filter(s => s === words).length, 1);
  assert.deepEqual(h.resumes, []);
});

it("retires the previous running computation and appends the selected edit only once", async () => {
  const h = fixture();
  h.flags.running = true;
  const { a, b, action, store, receive, inbox } = await h.offer(true);
  assert.equal(store.getTask(b)?.status, "RUNNING");
  const first = await receive(action);
  assert.equal(first.taskId, b, JSON.stringify(first));
  await waitUntil(() => h.replies.some(r => r.taskId === b && r.kind === "result_ready"));
  assert.equal((await receive(action)).inputVersion, 2);
  assert.equal((await inbox.lookup(action)).amendment, "verified");
  assert.equal(store.listMessagesByTask(b).filter(r => r.msgType === "attempt.append_input").length, 1);
  assert.equal(h.executions.filter(text => text === words).length, 1);
  assert.equal(store.getTask(a)?.inputVersion, 1);
  assert.equal(store.getTask(b)?.status, "COMPLETED");
});

it("keeps a queued correction distinct from an answer through Router and Worker replacement", async () => {
  const h = fixture();
  const { a, b, action, store, receive } = await h.offer(true);
  const ids: string[] = [];
  for (let i = 0; i < 4; i++) {
    const input = { ...h.request("busy-" + i, "Busy " + i), conversationRef: "other" };
    const r = await receive(input);
    assert.ok(r.taskId);
    ids.push(r.taskId);
    await waitUntil(() => h.replies.some(q => q.taskId === r.taskId && q.kind === "needs_input"));
  }
  const waiting = h.replies.find(r => r.taskId === ids[0])!;
  const result = await receive(action);
  assert.equal(result.taskId, b, JSON.stringify(result));
  const attempt = store.getTask(b)!.activeAttemptId!;
  assert.equal(store.getAttempt(attempt)?.acceptedInputVersion, 1);
  assert.equal(store.getTask(b)?.inputVersion, 2);
  const next = await h.boot();
  await next.connect();
  await waitUntil(() => ids.every(id => next.store.getTask(id)?.status === "WAITING_INPUT") &&
    next.store.getTask(b)?.status === "RUNNING");
  assert.equal((await next.receive(action)).disposition, "duplicate");
  assert.equal(h.executions.filter(text => text === words).length, 0);
  const reply = await next.receive({ ...h.request("release", "Red"), conversationRef: "other",
    inReplyTo: waiting.deliveryId });
  assert.equal(reply.taskId, ids[0], JSON.stringify(reply));
  await waitUntil(() => h.replies.some(r => r.taskId === b && r.kind === "result_ready"));
  assert.deepEqual(h.resumes, ["Red"]);
  assert.equal(h.executions.filter(text => text === words).length, 1);
  assert.equal(next.store.getTask(a)?.inputVersion, 1);
  assert.equal(next.store.getTask(b)?.inputVersion, 2);
  assert.equal(next.store.getAttempt(attempt)?.acceptedInputVersion, 2);
  assert.equal(next.store.listMessagesByTask(b).filter(r => r.msgType === "attempt.append_input").length, 1);
  assert.equal((await next.inbox.lookup(action)).amendment, "verified");
});

it("keeps old Workers from interpreting a selected correction as an answer", async () => {
  const h = fixture();
  const { b, action, store, receive } = await h.offer(true);
  const getWorker = store.getWorker.bind(store);
  store.getWorker = id => {
    const worker = getWorker(id);
    if (!worker) return;
    const caps = JSON.parse(worker.capabilitiesJson);
    delete caps.supportsQuestionCorrection;
    return { ...worker, capabilitiesJson: JSON.stringify(caps) };
  };
  assert.equal((await receive(action)).taskId, undefined);
  store.getWorker = getWorker;
  assert.equal(store.returns!.inbox!.read("books", action.id), undefined);
  assert.equal(store.listPendingEvents().length, 0);
  assert.equal(store.getTask(b)?.inputVersion, 1);
  assert.equal(store.listMessagesByTask(b).filter(r => r.msgType === "attempt.append_input").length, 0);
  assert.deepEqual(h.resumes, []);
});

it("binds lookup to the original correction even after a later version with identical wording", async () => {
  const h = fixture();
  const { action, a, b, store, receive, inbox } = await h.offer();
  assert.equal((await receive(action)).inputVersion, 2);
  const more = { ...h.request("later", words), kind: "correction" as const, replyTo: "b" };
  assert.equal((await receive(more)).taskId, b);
  assert.equal(store.getTask(b)?.inputVersion, 3);
  assert.equal((await inbox.lookup(action)).inputVersion, 2);
  assert.equal((await receive(action)).inputVersion, 2);
  h.flags.member = false;
  assert.equal((await inbox.lookup(action)).taskId, undefined);
  assert.equal((await receive(action)).taskId, undefined);
  h.flags.member = true;
  const replaced = await h.boot();
  assert.equal((await replaced.receive(action)).inputVersion, 2);
  assert.equal(replaced.store.getTask(a)?.inputVersion, 1);
  assert.equal(replaced.store.getTask(b)?.inputVersion, 3);
  assert.equal(replaced.store.listEventsByTask(b).filter(e => e.kind === "super_agent.correction").length, 2);
});

it("requires an exact authenticated button action and the delivered menu", async () => {
  const h = fixture();
  const { a, b, action, receive, store } = await h.offer();
  for (const patch of [{ label: "2" }, { label: "B" }, { label: action.label + " " }, { confirmed: false },
    { inReplyTo: "0".repeat(64) }, { principal: { actorId: "other", verified: true } },
    { principal: { ...who.principal, verified: false } }, { principal: { ...who.principal, isBot: true } },
    { conversationRef: "other" }, { taskId: a }, { replyTo: "a" }, { id: "a" },
    { occurredAt: "2026-02-11T11:59:59Z" }]) {
    assert.equal((await receive({ ...action, ...patch } as AmendmentAction)).taskId, undefined);
  }
  await receive({ ...h.request("quote", action.label), inReplyTo: action.inReplyTo });
  assert.equal(h.flags.proposals, 2);
  assert.equal(store.listTasks().length, 2);
  assert.equal(store.getTask(a)?.inputVersion, 1);
  assert.equal(store.getTask(b)?.inputVersion, 1);
  assert.equal(store.returns!.inbox!.read("books", action.id), undefined);
  const off = await h.boot(false);
  assert.equal((await off.receive(action)).taskId, undefined);
  const restored = await h.boot();
  h.now.ms += 300000;
  assert.equal((await restored.receive(action)).taskId, undefined);
  assert.equal(restored.store.getTask(b)?.inputVersion, 1);
});

it("guards a selected version even if another menu for B was issued before either click", async () => {
  const h = fixture();
  const { a, b, action, receive, store } = await h.offer();
  const newer = h.request("edit-new", "Only red books");
  const prompt = await receive(newer);
  const second = h.menus[1];
  assert.ok(second?.amendmentChoices && prompt.deliveryId === second.deliveryId);
  const button = { ...action, id: "click-new", inReplyTo: second.deliveryId,
    occurredAt: h.clock(), label: second.amendmentChoices[1] };
  const results = await Promise.all([receive(action), receive(button)]);
  const winner = results.findIndex(r => r.disposition === "accepted_follow_up");
  assert.ok(winner >= 0, JSON.stringify(results));
  assert.equal(results[winner].taskId, b);
  assert.equal(results[1 - winner].taskId, undefined);
  assert.equal(store.getTask(a)?.inputVersion, 1);
  assert.equal(store.getTask(b)?.inputVersion, 2);
  const newInput = store.returns!.inputAt!(b, 2);
  assert.ok(newInput && newInput.kind === "correction");
  assert.equal(store.getEventById(newInput.eventId)?.rawText, winner === 0 ? words : newer.text);
  const fresh = await h.boot();
  assert.equal((await fresh.receive([action, button][1 - winner])).taskId, undefined);
  assert.equal(fresh.store.getTask(b)?.inputVersion, 2);
  assert.equal(fresh.store.listEventsByTask(b).filter(e => e.kind === "super_agent.correction").length, 1);
});

it("does not accept a menu with an unknown delivery outcome", async () => {
  const h = fixture();
  const { action, b, receive, prompt } = await h.offer(false, true);
  assert.equal(prompt.stage, "uncertain");
  assert.equal((await receive(action)).taskId, undefined);
  const s = await h.boot();
  assert.equal((await s.receive(action)).taskId, undefined);
  assert.equal(s.store.getTask(b)?.inputVersion, 1);
  assert.equal(h.menus.length, 1);
});

it("rechecks visibility after claim and never resumes a denied action", async () => {
  const h = fixture();
  const { a, b, action, receive, store } = await h.offer();
  h.flags.authorize = () => {
    if (store.returns!.inbox!.read("books", action.id)) h.flags.hide = a;
    return true;
  };
  assert.equal((await receive(action)).taskId, undefined);
  assert.equal(h.flags.hide, a);
  assert.ok(store.returns!.inbox!.read("books", action.id)?.amendmentChoice);
  h.flags.hide = "";
  h.flags.authorize = undefined;
  const s = await h.boot();
  assert.equal((await s.receive(action)).taskId, undefined);
  assert.equal((await s.receive({ ...action, id: "racer" })).taskId, undefined);
  assert.equal(s.store.getTask(b)?.inputVersion, 1);
  assert.equal(s.store.listPendingEvents().length, 0);
});

it("rejects a changed list even when the selected task itself did not change", async () => {
  const h = fixture();
  const { a, b, action, receive, store } = await h.offer();
  const changed = await receive({ ...h.request("direct", "Only atlases"), kind: "correction", replyTo: "a" });
  assert.equal(changed.taskId, a);
  assert.equal((await receive(action)).taskId, undefined);
  assert.equal(store.getTask(a)?.inputVersion, 2);
  assert.equal(store.getTask(b)?.inputVersion, 1);
});

it("leaves a pre-commit interruption pending across replays and replacement", async () => {
  const h = fixture();
  const { b, action, receive, store } = await h.offer();
  const update = store.updateTask.bind(store);
  let writeAttempts = 0;
  store.updateTask = (id, patch) => {
    if (id === b && patch.inputVersion === 2) { writeAttempts++; throw Error("synthetic interruption"); }
    return update(id, patch);
  };
  const outcome = await receive(action);
  store.updateTask = update;
  assert.equal(writeAttempts, 1);
  assert.equal(outcome.amendment, "pending", JSON.stringify(outcome));
  assert.equal((await receive(action)).amendment, "pending");
  const reopened = await h.boot();
  assert.equal((await reopened.inbox.lookup(action)).amendment, "pending");
  assert.equal((await reopened.receive(action)).amendment, "pending");
  assert.equal(reopened.store.getTask(b)?.inputVersion, 1);
  assert.equal(reopened.store.listPendingEvents().filter(e => e.kind === "super_agent.correction").length, 1);
});

it("looks up the committed version after losing the first receipt", async () => {
  const h = fixture();
  const { b, action, receive, store } = await h.offer();
  const read = store.getEventById.bind(store);
  const update = store.updateTask.bind(store);
  let committed = false;
  store.updateTask = (id, patch) => {
    const result = update(id, patch);
    if (id === b && patch.inputVersion === 2) committed = true;
    return result;
  };
  store.getEventById = id => {
    const e = read(id);
    if (committed && e?.kind === "super_agent.correction") throw Error("synthetic receipt loss");
    return e;
  };
  const outcome = await receive(action);
  store.getEventById = read;
  store.updateTask = update;
  assert.equal(outcome.stage, "uncertain", JSON.stringify(outcome));
  assert.equal(store.getTask(b)?.inputVersion, 2);
  const reopened = await h.boot();
  assert.equal((await reopened.receive(action)).inputVersion, 2);
  assert.equal(reopened.store.listEventsByTask(b).filter(e => e.kind === "super_agent.correction").length, 1);
});
