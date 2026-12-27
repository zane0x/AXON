import Database from "better-sqlite3";
import { describe, expect, it, vi } from "vitest";
import { HttpWsServer, PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import { defineSuperAgent, type AgentMessage, type AgentPlanner, type AgentReceive, type ReturnReply,
  type ReturnRoutingReceipt, type SuperAgent, type SuperAgentOptions, type WorkPlugin } from "../src/sdk/index.js";
import { textArtifact } from "../src/sdk/super-agent-worker.js";
import { createTempDbPath, waitUntil } from "./helpers.js";

const message: AgentMessage = { id: "one", kind: "request", conversationRef: "opaque-address", text: "blue",
  occurredAt: "2026-01-01T00:00:00Z", principal: { actorId: "reader", verified: true } };
const correction: AgentMessage = { ...message, id: "two", replyTo: "one", kind: "correction", text: "red" };
const grant = { revision: "v1", sourceEnabled: true, principalAuthorized: true, allowedScopes: ["catalog"] };
const policy: SuperAgentOptions["readPolicy"] = q => ({
  ...grant, workBinding: q.taskId ? { taskId: q.taskId, localWorkKey: q.localWorkKey, status: "open",
    ownedByPrincipal: true, mandateScope: "catalog", mandatePolicyRevision: "v1" } : null,
});

function latch() {
  let resolve!: () => void;
  const promise = new Promise<void>(done => { resolve = done; });
  return { promise, resolve };
}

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

async function catalog<State = never>(overrides: Partial<SuperAgentOptions<State>> = {}, path?: string) {
  let receive!: AgentReceive;
  const replies: ReturnReply[] = [];
  const plan = vi.fn(() => ({ goal: "List books", steps: ["Select by color"] }));
  const agent = defineSuperAgent<State>({
    name: "books", source: { kind: "catalog", instanceId: "demo", principalId: "reader",
      selfActorId: "assistant", revision: "r1", start(fn) { receive = fn; } },
    readPolicy: policy, plan: overrides.planner ? undefined : plan, execute: job => job.input, verify: (job, text) => job.input === text,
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

  it("keeps live ask(prompt) available without a checkpoint", async () => {
    const h = await catalog({ execute: (_, { ask }) => ask("Color?") });
    try {
      await h.worker.connect();
      await h.receive(message);
      await waitUntil(() => h.replies.length === 1);
      await h.receive(correction);
      await waitUntil(() => h.replies.length === 2);
      expect(h.replies[1]).toMatchObject({ kind: "result_ready", inputVersion: 2, conclusion: "red" });
    } finally { await h.close(); }
  });

  it.each(["resume", "missing", "changed", "obsolete", "invalid", "revoked", "unconfirmed", "lost owner", "changed scope"])
    ("reconciles a confirmed question on a fresh Worker and Router (%s)", async mode => {
      const tmp = createTempDbPath();
      type State = { prefix: string };
      const resume = vi.fn((job: { input: string }, state: State) => state.prefix + job.input);
      const execute = vi.fn<SuperAgentOptions<State>["execute"]>(async (_, { ask }) =>
        "book:" + await ask("Color?", { prefix: "book:" }));
      let owner = true;
      const options: SuperAgentOptions<State>["continuation"] = {
        revision: "catalog-v1", resume,
        parse(raw) {
          if ((raw as State)?.prefix !== "book:") throw new Error();
          return raw as State;
        },
      };
      const base = { execute, continuation: options, verify: (job: { input: string }, report: string) => report === "book:" + job.input };
      try {
        const first = await catalog<State>({ ...base, ...(mode === "unconfirmed" && { deliver: () => "unknown" as const }) }, tmp.dbPath);
        let id: string, attemptId: string, pending: string;
        try {
          await first.worker.connect();
          id = (await first.receive(message)).taskId!;
          await waitUntil(() => mode === "unconfirmed" ? first.store.returns!.pending()[0]?.state === "unknown" :
            first.replies.length === 1 && first.store.returns!.pending().length === 0);
          attemptId = first.store.getTask(id)!.activeAttemptId!;
          pending = first.store.getTask(id)!.pendingInputRequestJson!;
          expect(JSON.stringify(first.replies)).not.toContain("book:");
        } finally { await first.close(); }

        if (mode === "missing" || mode === "changed" || mode === "changed scope") {
          const db = new Database(tmp.dbPath);
          try {
            if (mode === "changed scope") db.prepare("UPDATE tasks SET auth_scope_json = '{}' WHERE task_id = ?").run(id);
            else {
              const request = JSON.parse(pending);
              const row = db.prepare("SELECT payload_json FROM messages WHERE message_id = ?").pluck().get(request.requestMessageId);
              const payload = JSON.parse(row as string);
              if (mode === "missing") delete payload.agentCheckpoint;
              else payload.agentCheckpoint.json = JSON.stringify({ prefix: "book:", extra: true });
              db.prepare("UPDATE messages SET payload_json = ? WHERE message_id = ?").run(JSON.stringify(payload), request.requestMessageId);
            }
          } finally { db.close(); }
        }

        const second = await catalog<State>({ ...base, continuation: { ...options,
          ...(mode === "obsolete" && { revision: "catalog-v2" }),
          ...(mode === "invalid" && { parse() { throw new Error("Unsupported data"); } }),
        }, readPolicy: q => mode === "revoked" ? { ...grant, revoked: true } :
          q.taskId && !owner ? grant : policy(q) }, tmp.dbPath);
        try {
          const task = () => second.store.getTask(id)!;
          if (mode === "resume") {
            // The user may leave the Worker offline past the reconcile deadline.
            second.store.updateAttempt(attemptId, { updatedAt: "2020-01-01T00:00:00Z" });
            await second.router.tickSupervisor();
            expect(task().status).toBe("NEEDS_RECONCILE");
          }
          await second.worker.connect();
          const restored = mode === "resume" || mode === "lost owner";
          await waitUntil(() => task().status === (restored ? "WAITING_INPUT" : "UNKNOWN"));
          expect(task().pendingInputRequestJson).toBe(pending);
          expect(task().activeAttemptId).toBe(attemptId);
          expect(second.replies).toHaveLength(0);
          expect(resume).not.toHaveBeenCalled();
          owner = mode !== "lost owner";
          if (mode === "resume") {
            expect((await second.receive(message)).disposition).toBe("duplicate");
            expect((await second.receive({ ...correction, conversationRef: "other" })).disposition).toBe("withheld");
            await Promise.all([second.receive(correction), second.receive(correction)]);
            await waitUntil(() => second.replies.length === 1);
            expect(second.replies[0]).toMatchObject({ taskId: id, attemptId, inputVersion: 2,
              conversationRef: message.conversationRef, kind: "result_ready", conclusion: "book:red" });
            expect(task().status).toBe("COMPLETED");
            expect(resume).toHaveBeenCalledOnce();
          } else {
            expect((await second.receive(correction)).disposition).not.toBe("accepted_follow_up");
            expect(task().inputVersion).toBe(1);
            expect(resume).not.toHaveBeenCalled();
          }
          await second.router.flushPendingNotifications();
          expect(second.replies).toHaveLength(mode === "resume" ? 1 : 0);
          expect(second.generic).not.toHaveBeenCalled();
          expect(second.plan).not.toHaveBeenCalled();
          expect(execute).toHaveBeenCalledOnce();
          expect(second.store.listAttemptsByTask(id)).toHaveLength(1);
        } finally { await second.close(); }
      } finally { tmp.cleanup(); }
    });

  it("keeps the whole mandate after two amendments, a late proposal and an actual stale wire result", async () => {
    const words = ["list the books", "exclude shelf B in every later format", "give me only the count"];
    const history = words.map((input, i) => ({ inputVersion: i + 1, input }));
    const delayed = latch(), finish = latch();
    const planner = vi.fn<AgentPlanner>(async job => {
      if (job.inputVersion === 1 && job.request === words[0]) await delayed.promise;
      return job.inputVersion === 3 ? { goal: "Count", steps: ["Exclude B", "Count rows"] } :
        { goal: "Titles", steps: ["List rows"] };
    });
    const execute = vi.fn<SuperAgentOptions["execute"]>(async job => {
      if (job.request !== words[0]) return job.input;
      await finish.promise;
      return job.goal === "Count" && job.steps[0] === "Exclude B" ? "2" : "old titles";
    });
    const verify = vi.fn<SuperAgentOptions["verify"]>((job, text) =>
      job.request !== words[0] ? text === job.input : job.history[1].input === words[1] && text === "2");
    const h = await catalog({ planner, execute, verify });
    try {
      await h.worker.connect();
      const id = (await h.receive({ ...message, text: words[0] })).taskId!;
      await waitUntil(() => planner.mock.calls.length === 1);
      const other = await h.receive({ ...message, id: "other", conversationRef: "shelf" });
      await waitUntil(() => h.replies.length === 1);
      expect(h.replies[0]).toMatchObject({ taskId: other.taskId, conclusion: message.text });
      expect((await h.receive({ ...correction, text: words[1] })).taskId).toBe(id);
      await waitUntil(() => execute.mock.calls.length === 2);
      expect(planner.mock.calls[0][1].signal.aborted).toBe(true);
      expect((await h.receive({ ...correction, id: "three", text: words[2] })).taskId).toBe(id);
      await waitUntil(() => execute.mock.calls.length === 3);
      expect(execute.mock.calls[1][1].signal.aborted).toBe(true);
      delayed.resolve();
      const attemptId = h.store.getTask(id)!.activeAttemptId!;
      const late = { type: "attempt.result" as const, messageId: "late", timestamp: message.occurredAt,
        taskId: id, attemptId, inputVersion: 1, conclusion: "old titles", artifacts: [], evidence: [], unresolved: [] };
      expect(await h.router.handleWorkerMessage("reader", late)).toMatchObject({ stage: "rejected" });
      expect(h.store.getTask(id)).toMatchObject({ status: "RUNNING", activeAttemptId: attemptId, inputVersion: 3 });
      expect(verify).toHaveBeenCalledOnce();
      finish.resolve();
      await waitUntil(() => h.replies.length === 2);
      const input = { taskId: id, request: words[0], input: words[2], scope: "catalog", history, inputVersion: 3 };
      const latest = { ...input, goal: "Count", steps: ["Exclude B", "Count rows"] };
      expect(planner.mock.calls.at(-1)![0]).toEqual(input);
      expect(execute.mock.calls.at(-1)![0]).toEqual(latest);
      expect(verify.mock.calls.at(-1)![0]).toEqual(latest);
      expect(execute).toHaveBeenCalledTimes(3);
      expect(h.replies[1]).toMatchObject({ taskId: id, attemptId, inputVersion: 3, conclusion: "2" });
      expect(h.store.listAttemptsByTask(id)).toHaveLength(1);
      expect(h.store.getTask(id)?.status).toBe("COMPLETED");
      expect(h.plan).not.toHaveBeenCalled();
    } finally { delayed.resolve(); finish.resolve(); await h.close(); }
  });

  it.each(["stale", "scope"])("rejects a %s plan attached to a current wire report", async mode => {
    const verify = vi.fn(() => true);
    const h = await catalog({ planner: async () => ({ goal: "Count", steps: ["Count rows"] }),
      execute: () => new Promise<string>(() => {}), verify });
    try {
      const id = (await h.receive(message)).taskId!;
      await h.receive(correction);
      await h.worker.connect();
      await waitUntil(() => h.store.getTask(id)?.status === "RUNNING");
      const attemptId = h.store.getTask(id)!.activeAttemptId!;
      await h.router.handleWorkerMessage("reader", {
        type: "attempt.result", messageId: "invalid-plan", timestamp: message.occurredAt,
        taskId: id, attemptId, inputVersion: 2, conclusion: "3", evidence: [], unresolved: [],
        artifacts: [textArtifact(id, 2, "3")], metadata: { agentPlan: {
          goal: "Count", steps: ["Count rows"], inputVersion: mode === "stale" ? 1 : 2,
          ...(mode === "scope" && { scope: "other" }),
        } },
      });
      expect(verify).not.toHaveBeenCalled();
      expect(JSON.parse(h.store.getAttempt(attemptId)!.verificationJson!).reasons).toEqual(["invalid_report"]);
      expect(h.replies).toHaveLength(0);
    } finally { await h.close(); }
  });

  it("can still amend a running task while independent verification is in flight", async () => {
    const hold = latch();
    const verify = vi.fn<SuperAgentOptions["verify"]>(async job => {
      if (job.inputVersion === 1) await hold.promise;
      return true;
    });
    const h = await catalog({ planner: async job => ({ goal: job.input, steps: ["Read"] }), verify });
    try {
      await h.worker.connect();
      const id = (await h.receive(message)).taskId!;
      await waitUntil(() => verify.mock.calls.length === 1);
      const attemptId = h.store.getTask(id)!.activeAttemptId;
      expect((await h.receive(correction)).taskId).toBe(id);
      hold.resolve();
      await waitUntil(() => h.replies.length === 1);
      expect(h.replies[0]).toMatchObject({ taskId: id, attemptId, inputVersion: 2, conclusion: correction.text });
      expect(h.store.listAttemptsByTask(id)).toHaveLength(1);
      expect(h.store.listArtifactsByTask(id)).toHaveLength(1);
      expect(verify).toHaveBeenCalledTimes(2);
    } finally { hold.resolve(); await h.close(); }
  });

  it.each(["throw", "deadline", "cancel", "scope", "empty", "steps"])("stops a bad or cancelled plan once (%s)", async mode => {
    const pending = latch();
    const planner = vi.fn<AgentPlanner>(async () => {
      if (mode === "throw") throw new Error("no planner");
      if (mode === "deadline" || mode === "cancel") await pending.promise;
      return { goal: mode === "empty" ? " " : "Books", steps: Array(mode === "steps" ? 13 : 1).fill("List"),
        ...(mode === "scope" && { scope: "other" }) };
    });
    const execute = vi.fn(() => "wrong"), verify = vi.fn(() => true);
    const h = await catalog({ planner, execute, verify, plannerTimeoutMs: mode === "deadline" ? 40 : 5000 });
    try {
      const receipt = await h.receive(message);
      expect(receipt.disposition).toBe("accepted");
      expect(planner).not.toHaveBeenCalled();
      const id = receipt.taskId!;
      await h.worker.connect();
      await waitUntil(() => planner.mock.calls.length === 1);
      if (mode === "cancel") h.router.requestCancel(id, "Stop");
      await waitUntil(() => h.store.getTask(id)?.status === (mode === "cancel" ? "CANCELLED" : "FAILED"));
      if (mode === "cancel" || mode === "deadline") expect(planner.mock.calls[0][1].signal.aborted).toBe(true);
      pending.resolve();
      await h.router.tickSupervisor();
      h.router.schedulePendingTasks();
      await h.router.flushPendingNotifications();
      expect(h.store.listAttemptsByTask(id)).toHaveLength(1);
      expect(planner).toHaveBeenCalledOnce();
      expect(execute).not.toHaveBeenCalled();
      expect(verify).not.toHaveBeenCalled();
      expect(h.replies).toHaveLength(0);
    } finally { pending.resolve(); await h.close(); }
  });

  it("projects queued exact inputs after restart and restores a clarification without replanning", async () => {
    const tmp = createTempDbPath();
    const words = ["  list the books  ", "exclude shelf B in every later format", "give me only the count", " blue "];
    const history = words.map((input, i) => ({ inputVersion: i + 1, input }));
    const planner = vi.fn<AgentPlanner>(async () => ({ goal: "Count by color", steps: ["Exclude B", "Ask color", "Count"] }));
    const execute = vi.fn<SuperAgentOptions<string>["execute"]>(async (_, { ask }) => ask("Color?", "data"));
    const resume = vi.fn(() => "2"), verify = vi.fn(() => true);
    const options = { planner, execute, verify, continuation: { revision: "v1", parse: String, resume } };
    let h = await catalog<string>(options, tmp.dbPath);
    try {
      const id = (await h.receive({ ...message, text: words[0] })).taskId!;
      for (const i of [1, 2]) expect((await h.receive({ ...correction, id: "m"+i, text: words[i] })).taskId).toBe(id);
      await h.close();
      h = await catalog<string>(options, tmp.dbPath);
      await h.worker.connect();
      await waitUntil(() => h.replies.length === 1 && !h.store.returns!.pending().length);
      expect(h.replies[0]).toMatchObject({ kind: "needs_input", inputVersion: 3 });
      expect(planner.mock.calls[0][0].history).toEqual(history.slice(0, 3));
      await h.close();
      h = await catalog<string>(options, tmp.dbPath);
      await h.worker.connect();
      await waitUntil(() => h.store.getTask(id)?.status === "WAITING_INPUT");
      expect((await h.receive({ ...correction, id: "answer", text: words[3] })).taskId).toBe(id);
      await waitUntil(() => h.replies.length === 1);
      expect(h.replies[0]).toMatchObject({ taskId: id, inputVersion: 4, conclusion: "2" });
      expect(planner).toHaveBeenCalledOnce();
      expect(execute).toHaveBeenCalledOnce();
      expect(resume).toHaveBeenCalledWith(expect.objectContaining({ history, goal: "Count by color",
        input: words[3] }), "data", expect.anything());
      expect(verify).toHaveBeenCalledWith(expect.objectContaining({ history, goal: "Count by color",
        steps: ["Exclude B", "Ask color", "Count"], inputVersion: 4 }), "2", expect.anything());
      expect(h.store.listAttemptsByTask(id)).toHaveLength(1);
    } finally { await h.close(); tmp.cleanup(); }
  });

  it("supersedes the previous version on overflow and never presents a shortened history", async () => {
    const planner = vi.fn(async () => ({ goal: "Books", steps: ["Count"] }));
    const h = await catalog({ planner });
    try {
      const id = (await h.receive(message)).taskId!;
      for (let n = 2; n <= 33; n++) {
        const receipt = await h.receive({ ...correction, id: "m"+n, text: "instruction " + n });
        expect(receipt.taskId).toBe(id);
        if (n === 33) expect(receipt.reason).toBe("input_history_overflow");
      }
      await h.worker.connect();
      await waitUntil(() => h.store.getTask(id)?.status === "FAILED");
      expect(h.store.getTask(id)?.inputVersion).toBe(33);
      expect(h.store.listAttemptsByTask(id)[0].error).toMatch(/history overflow/i);
      expect(planner).not.toHaveBeenCalled();
      expect(h.replies).toHaveLength(0);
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
