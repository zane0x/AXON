import { describe, expect, it, vi } from "vitest";
import { HttpWsServer, PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import { defineSuperAgent, type AgentMessage, type AgentReceive, type ReturnReply,
  type ReturnRoutingReceipt, type SuperAgent, type SuperAgentOptions, type WorkPlugin } from "../src/sdk/index.js";
import { createTempDbPath, waitUntil } from "./helpers.js";

const message: AgentMessage = { id: "one", kind: "request", conversationRef: "opaque-address", text: "blue",
  occurredAt: "2026-01-01T00:00:00Z", principal: { actorId: "reader", verified: true } };
const correction: AgentMessage = { ...message, id: "two", replyTo: "one", kind: "correction", text: "red" };
const grant = { revision: "v1", sourceEnabled: true, principalAuthorized: true, allowedScopes: ["catalog"] };
const policy: SuperAgentOptions["readPolicy"] = q => ({
  ...grant, workBinding: q.taskId ? { taskId: q.taskId, localWorkKey: q.localWorkKey, status: "open",
    ownedByPrincipal: true, mandateScope: "catalog", mandatePolicyRevision: "v1" } : null,
});

async function open(agent: SuperAgent, path = ":memory:") {
  const store = new SqliteStore(path);
  const plugins = new PluginRegistry();
  const generic = vi.fn(async () => {});
  await plugins.use({ name: "sink", register(ctx) { ctx.registerNotifier({ name: "sink", notify: generic }); } });
  await plugins.use(agent.plugin);
  const workerId = "reader", authToken = "fixture";
  const router = new RouterService({ store, plugins, allowedWorkers: [workerId], returnChannels: agent.channels });
  const server = new HttpWsServer({ router, host: "127.0.0.1", port: 0, authToken });
  const { url } = await server.start();
  const worker = agent.worker({ workerId, routerUrl: url, authToken, autoReconnect: false });
  return { store, router, worker, generic, async close() { await worker.stop(); await server.stop(); store.close(); } };
}

async function catalog(overrides: Partial<SuperAgentOptions> = {}, path?: string) {
  let receive!: AgentReceive;
  const replies: ReturnReply[] = [];
  const plan = vi.fn(() => ({ goal: "List books", steps: ["Select by color"] }));
  const agent = defineSuperAgent({
    name: "books", source: { kind: "catalog", instanceId: "demo", principalId: "reader",
      selfActorId: "assistant", revision: "r1", start(fn) { receive = fn; } },
    readPolicy: policy, plan, execute: job => job.input, verify: (job, text) => job.input === text,
    authorize: () => true, deliver(reply) { replies.push(reply); return "sent"; }, ...overrides,
  });
  return { ...await open(agent, path), receive, replies, plan };
}

describe("Super Agent", () => {
  it("assesses a burst once, keeps conflicts private and never plans for observations or ordinary events", async () => {
    const assess = vi.fn(async () => {
      await new Promise(resolve => setImmediate(resolve));
      return { decision: "accept" as const, scope: "catalog", summary: "List blue books" };
    });
    const h = await catalog({ assessor: { name: "selector", assess } });
    try {
      expect((await h.receive({ ...message, kind: "observation" })).disposition).toBe("observed");
      expect((await h.receive({ ...message, principal: { actorId: "other", verified: true } })).disposition).toBe("denied");
      expect((await h.router.ingestEvent({ source: "catalog:demo", kind: "super_agent.request",
        payload: { route: {} } })).routingStatus).toBe("IGNORED");
      expect(assess).not.toHaveBeenCalled();
      const [a, b, c, d, other] = await Promise.all([message, message, message, message,
        { ...message, conversationRef: "different-desk" }].map(h.receive));
      expect(a.disposition).toBe("accepted");
      for (const receipt of [b, c, d]) expect(receipt).toMatchObject({ disposition: "duplicate", taskId: a.taskId });
      expect(other.disposition).toBe("withheld");
      expect(other.taskId).toBeUndefined();
      expect(assess).toHaveBeenCalledOnce();
      expect(h.plan).toHaveBeenCalledOnce();
      expect(h.store.listTasks()).toHaveLength(1);
      expect(JSON.stringify([assess.mock.calls, h.plan.mock.calls, h.store.listTasks()])).not.toContain(message.conversationRef);
      expect((await h.receive({ ...message, conversationRef: "another" })).taskId).toBeUndefined();
      expect((await h.receive({ ...correction, conversationRef: "another" })).disposition).toBe("withheld");
    } finally { await h.close(); }
  });

  it("does not invent a final grant when the preliminary work binding was positive", async () => {
    const h = await catalog({ readPolicy: q => q.stage === "pre_effect" && q.taskId ? grant : policy(q) });
    try {
      const root = await h.receive(message);
      expect((await h.receive(correction)).disposition).toBe("withheld");
      expect(h.store.getTask(root.taskId!)?.inputVersion).toBe(1);
      await expect(h.router.appendUserInput(root.taskId!, { content: "untrusted", substantive: true })).rejects.toThrow();
    } finally { await h.close(); }
  });

  it("rechecks a pending mandate after restart before attempting to plan", async () => {
    const tmp = createTempDbPath();
    try {
      const first = await catalog({ plan() { throw new Error("offline"); } }, tmp.dbPath);
      try { expect((await first.receive(message)).disposition).toBe("unavailable"); }
      finally { await first.close(); }
      const second = await catalog({ readPolicy: () => ({ ...grant, revoked: true }) }, tmp.dbPath);
      try {
        expect(second.plan).not.toHaveBeenCalled();
        expect(second.store.listTasks()).toHaveLength(0);
        expect(second.store.listPendingEvents()).toHaveLength(1);
      } finally { await second.close(); }
      const third = await catalog({}, tmp.dbPath);
      try { expect(third.plan).toHaveBeenCalledOnce(); } finally { await third.close(); }
    } finally { tmp.cleanup(); }
  });

  it("withholds invalid output even when the Worker claims a complete result", async () => {
    const h = await catalog({ execute: () => "wrong" });
    try {
      await h.worker.connect();
      const { taskId } = await h.receive(message);
      await waitUntil(() => !!h.store.listAttemptsByTask(taskId!)[0]?.verificationJson);
      const [attempt] = h.store.listAttemptsByTask(taskId!);
      expect(JSON.parse(attempt.verificationJson!).status).toBe("rejected");
      expect(h.store.getTask(taskId!)?.status).not.toBe("COMPLETED");
      await h.router.flushPendingNotifications();
      expect(h.replies).toHaveLength(0);
      expect(h.generic).not.toHaveBeenCalled();
    } finally { await h.close(); }
  });

  it("keeps the original recipient and never retries an uncertain send as if it failed", async () => {
    const deliver = vi.fn(async (_reply: ReturnReply) => "unknown" as const);
    const h = await catalog({ deliver });
    try {
      await h.worker.connect();
      await Promise.all([h.receive(message), h.receive({ ...message, id: "two", conversationRef: "second", text: "red" })]);
      await waitUntil(() => deliver.mock.calls.length >= 2);
      await h.router.flushPendingNotifications();
      expect(deliver).toHaveBeenCalledTimes(2);
      expect(deliver.mock.calls.map(([r]) => r)).toEqual(expect.arrayContaining([
        expect.objectContaining({ conversationRef: message.conversationRef, conclusion: "blue" }),
        expect.objectContaining({ conversationRef: "second", conclusion: "red" }),
      ]));
      expect(h.generic).not.toHaveBeenCalled();
    } finally { await h.close(); }
  });

  it.each([true, false])("rechecks the pinned report contract at Worker handoff (grant still live %s)", async live => {
    const event = { source: "books", kind: "report", eventId: "local-7", occurredAt: message.occurredAt, payload: { color: "blue" } };
    const command = { event, conversationRef: message.conversationRef };
    const scope = { mode: "catalog_summary", allowedResources: ["books"],
      allowedActions: ["read", "draft"], forbiddenActions: ["write"] };
    const work: WorkPlugin = {
      name: "catalog", matches: e => e.eventId === "local-7", deriveGroupKey: () => undefined,
      createInitialPlan: e => ({ title: "Books", goal: "List books", phase: "draft", authScope: scope,
        context: { original: e }, deliverableSpec: {} }),
      recheckAttemptAuthorization: ctx => ({ decision: ctx.authScope.mode === scope.mode ? "allow" : "deny" }),
      verifyResult: (_, r) => ({ status: r.conclusion === "Sky" ? "verified" : "rejected", summary: "Checked", reasons: [] }),
    };
    const deliver = vi.fn(() => "sent" as const);
    let receipt!: ReturnRoutingReceipt;
    const execute = vi.fn(() => "Sky");
    const check = vi.fn(() => true);
    let granted = true;
    const authorize = vi.fn(() => granted);
    const h = await open(defineSuperAgent({ work, commands: [command], authorize, execute,
      readOnlyPlan: { scope, authorize: check },
      channel: { source: event.source, revision: "r1", principalId: "reader",
        async start(_, intake) { receipt = await intake!.submit(event, command.conversationRef); },
        authorize: () => true, deliver },
    }));
    try {
      expect(receipt.routingStatus).toBe("ROUTED");
      expect(check).toHaveBeenCalledWith(command, expect.objectContaining({ authScope: scope, context: { original: event } }));
      granted = live;
      authorize.mockClear();
      await h.worker.connect();
      if (!live) {
        await waitUntil(() => authorize.mock.calls.length > 0);
        expect(execute).not.toHaveBeenCalled();
        expect(deliver).not.toHaveBeenCalled();
        return;
      }
      await waitUntil(() => deliver.mock.calls.length > 0);
      expect(execute).toHaveBeenCalledWith(expect.objectContaining({ authScope: scope, context: { original: event } }), expect.any(AbortSignal));
      expect(JSON.stringify(execute.mock.calls)).not.toContain(command.conversationRef);
      expect(deliver).toHaveBeenCalledOnce();
    } finally { await h.close(); }
  });
});
