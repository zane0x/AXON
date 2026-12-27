import { describe, expect, it, onTestFinished, vi } from "vitest";
import { HttpWsServer, PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import { defineSuperAgentHost, defineSuperAgentWorker, type AgentInbox, type AgentMessage, type AgentReceive,
  type ReturnReply } from "../src/sdk/index.js";
import { createTempDbPath, waitUntil } from "./helpers.js";

const request = (id: string): AgentMessage => ({ id, kind: "request", text: id, conversationRef: id,
  principal: { actorId: "reader", verified: true }, occurredAt: new Date().toISOString() });
const quote = (question: ReturnReply, text: string): AgentMessage => ({ ...request("answer-" + question.conversationRef),
  conversationRef: question.conversationRef, inReplyTo: question.deliveryId, text });

function fixture() {
  const tmp = createTempDbPath();
  const replies: ReturnReply[] = [], starts: string[] = [], resumes: string[] = [];
  const planner = vi.fn(() => ({ goal: "Catalog", steps: ["Find the title"] }));
  const denied = new Set<string>();
  let close: (() => Promise<void>) | undefined, release!: () => void, cleaning = false;
  const cleanup = new Promise<void>(resolve => { release = resolve; });
  onTestFinished(async () => { release(); await close?.(); tmp.cleanup(); });

  async function boot() {
    await close?.();
    let receive!: AgentReceive, inbox!: AgentInbox;
    const host = defineSuperAgentHost({
      name: "catalog", ownership: "router", overview: true, execution: { revision: "v1", continuation: "titles" },
      source: { kind: "library", instanceId: "shop", principalId: "reader", selfActorId: "bot", revision: "s1",
        start(fn, access) { receive = fn; inbox = access!; } },
      durableIntake: { ttlMs: 600_000, isMember: () => true },
      readPolicy: q => ({ revision: "p1", sourceEnabled: true, principalAuthorized: true, allowedScopes: ["books"],
        revoked: !!q.conversationRef && denied.has(q.conversationRef) }),
      conversation: { name: "desk", replies: {}, questions: {}, authorize: () => true, deliver: () => "sent",
        propose: () => ({ kind: "delegate", scope: "books", summary: "Check the title" }) },
      verify: (job, text) => job.goal === "Catalog" && text === job.request + ":" + job.input,
      authorize: () => true, deliver(reply) { replies.push(reply); return "sent"; },
    });
    const store = new SqliteStore(tmp.dbPath), plugins = new PluginRegistry();
    await plugins.use(host.plugin);
    const workerId = "reader", authToken = "fixture";
    const router = new RouterService({ store, plugins, allowedWorkers: [workerId], returnChannels: host.channels });
    const server = new HttpWsServer({ router, host: "127.0.0.1", port: 0, authToken });
    const { url } = await server.start();
    const worker = defineSuperAgentWorker<string>({
      name: "catalog", scope: "books", revision: "v1", planner,
      continuation: { revision: "titles", parse(raw) { if (typeof raw !== "string") throw Error(); return raw; },
        resume(job, state) { resumes.push(state); return state + ":" + job.input; } },
      async execute(job, control) {
        starts.push(job.request);
        if (job.request.startsWith("quick")) return job.request + ":" + job.input;
        if (job.request.startsWith("live")) return job.request + ":" + await control.ask("Title?", job.request);
        try { return control.suspend!("Title?", job.request); }
        finally {
          if (job.request === "cleanup") { cleaning = true; await cleanup; cleaning = false; }
        }
      },
    })({ workerId, routerUrl: url, authToken, autoReconnect: false });
    close = async () => { await worker.stop(); await server.stop(); store.close(); };
    await worker.connect();
    const delivered = async (taskId: string, kind: "needs_input" | "result_ready") => {
      const reply = () => replies.find(r => r.taskId === taskId && r.kind === kind);
      await waitUntil(() => !!reply() && !store.returns!.pending().length, 5000, 20, kind + " " + taskId);
      return reply()!;
    };
    const submit = async (input: string | AgentMessage) => {
      const receipt = await receive(typeof input === "string" ? request(input) : input);
      expect(receipt).toMatchObject({ disposition: "accepted", stage: "routed" });
      return receipt.taskId!;
    };
    const ask = async (id: string) => {
      const message = request(id);
      const question = await delivered(await submit(message), "needs_input");
      expect(inbox.observe(message)).toMatchObject({ task: { status: "WAITING_INPUT", taskId: question.taskId },
        pendingInput: true, units: null });
      return question;
    };
    return { store, receive, delivered, submit, ask, inbox };
  }
  return { boot, denied, starts, resumes, replies, planner, release, cleaning: () => cleaning };
}

describe("private question capacity", () => {
  it("counts ordinary asks and asynchronous cleanup until suspension has actually unwound", async () => {
    const h = fixture(), first = await h.boot();
    for (let i = 0; i < 3; i++) await first.ask("live-" + i);
    const waiting = await first.submit("cleanup");
    await waitUntil(h.cleaning);
    const fifth = await first.submit("quick");
    expect(first.store.getTask(fifth)?.status).toBe("OPEN");
    expect(first.store.listAttemptsByTask(fifth)).toHaveLength(0);
    expect(h.replies).toHaveLength(3);
    expect(h.starts).toHaveLength(4);
    h.release();
    await first.delivered(waiting, "needs_input");
    await first.delivered(fifth, "result_ready");
    expect(h.starts).toHaveLength(5);
    expect(h.resumes).toEqual([]);
  });

  it.each([false, true])("retains an answer through a full Worker and restart, then checks current authority (revoked=%s)", async revoked => {
    const h = fixture(), first = await h.boot();
    const parked: ReturnReply[] = [], live: ReturnReply[] = [];
    for (let i = 0; i < 4; i++) parked.push(await first.ask("park-" + i));
    const target = parked[1];
    await first.delivered(await first.submit("quick"), "result_ready");
    for (let i = 0; i < 4; i++) live.push(await first.ask("live-" + i));
    const held = quote(target, "Blue");
    expect(await first.receive(held)).toMatchObject({ disposition: "accepted_follow_up", taskId: target.taskId });
    expect(first.store.getTask(target.taskId)?.inputVersion).toBe(2);
    expect(first.store.getAttempt(target.attemptId)?.acceptedInputVersion).toBe(1);
    const query = { principal: held.principal, conversationRef: target.conversationRef };
    expect(await first.inbox.overview!(query)).toMatchObject({ items: [{ group: "blocked", reason: "input_queued" }] });
    expect(h.resumes).toEqual([]);

    const next = await h.boot();
    await waitUntil(() => live.every(q => next.store.getTask(q.taskId)?.status === "WAITING_INPUT") &&
      next.store.getTask(target.taskId)?.status === "RUNNING");
    expect(h.resumes).toEqual([]);
    expect(h.replies).toHaveLength(9);
    expect(await next.inbox.overview!(query)).toMatchObject({ items: [{ reason: "input_queued" }] });
    if (revoked) h.denied.add(target.conversationRef);
    expect(await next.receive(quote(live[0], "Red"))).toMatchObject({ disposition: "accepted_follow_up" });
    expect(await next.delivered(live[0].taskId, "result_ready")).toMatchObject({ conclusion: "live-0:Red" });
    if (revoked) {
      await next.delivered(await next.submit("quick-after"), "result_ready");
      expect(h.resumes).toEqual(["live-0"]);
      expect(next.store.getAttempt(target.attemptId)?.acceptedInputVersion).toBe(1);
      expect(h.replies.filter(r => r.taskId === target.taskId)).toEqual([target]);
    } else {
      expect(await next.delivered(target.taskId, "result_ready")).toMatchObject({
        attemptId: target.attemptId, inputVersion: 2, conclusion: "park-1:Blue" });
      await next.receive(held);
      expect(h.resumes).toEqual(["live-0", "park-1"]);
      expect(h.replies.filter(r => r.taskId === target.taskId)).toHaveLength(2);
      expect(next.store.listAttemptsByTask(target.taskId)).toMatchObject([{ attemptId: target.attemptId, status: "COMPLETED" }]);
    }
    expect(h.planner).toHaveBeenCalledTimes(revoked ? 10 : 9);
    expect(h.starts).toHaveLength(revoked ? 10 : 9);
    expect(h.replies.filter(r => r.kind === "needs_input")).toHaveLength(8);
  });
});
