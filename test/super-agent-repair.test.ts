import { describe, expect, it, vi } from "vitest";
import { HttpWsServer, PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import { defineSuperAgent, type AgentMessage, type AgentReceive, type ReturnReply,
  type SuperAgentOptions, type WorkPlugin } from "../src/sdk/index.js";
import { createTempDbPath, waitUntil } from "./helpers.js";

const request: AgentMessage = { id: "one", kind: "request", conversationRef: "desk", text: "List blue books",
  occurredAt: "2026-01-01T00:00:00Z", principal: { actorId: "reader", verified: true } };
const correction: AgentMessage = { ...request, kind: "correction", id: "two", replyTo: "one", text: "Only the count" };
const instructions = "Exclude other colors before counting";
const followUp: NonNullable<WorkPlugin["followUpRejected"]> = ({ remaining }) => remaining
  ? { action: "rework", instructions }
  : { action: "review", summary: "Count not verified", prompt: "Confirm which shelves to include." };
const policy: SuperAgentOptions["readPolicy"] = q => ({
  revision: "p1", sourceEnabled: true, principalAuthorized: true, allowedScopes: ["books"],
  workBinding: q.taskId ? { taskId: q.taskId, localWorkKey: q.localWorkKey, status: "open",
    ownedByPrincipal: true, mandateScope: "books", mandatePolicyRevision: "p1" } : null,
});

async function open(options: Partial<SuperAgentOptions> = {}, path = ":memory:", revision = "v1") {
  let receive!: AgentReceive;
  const replies: ReturnReply[] = [];
  const planner = vi.fn<NonNullable<SuperAgentOptions["planner"]>>(async job =>
    ({ goal: job.input, steps: ["Select blue", job.inputVersion === 1 ? "List" : "Count"] }));
  const agent = defineSuperAgent({
    name: "catalog", source: { kind: "catalog", instanceId: "demo", principalId: "reader",
      selfActorId: "assistant", revision: "r1", start(fn) { receive = fn; } },
    readPolicy: policy, planner, execute: job => job.reworkInstructions ? "2" : "3",
    verify: (_, text) => text === "2", followUpRejected: followUp,
    authorize: () => true, deliver(reply) { replies.push(reply); return "sent"; }, ...options,
  });
  const store = new SqliteStore(path);
  const plugins = new PluginRegistry();
  const generic = vi.fn(async () => {});
  await plugins.use({ name: "sink", register(ctx) { ctx.registerNotifier({ name: "sink", notify: generic }); } });
  await plugins.use(agent.plugin, revision ? { goalPrincipal: { principalId: "verifier", revision } } : undefined);
  const workerId = "worker", authToken = "fixture";
  const router = new RouterService({ store, plugins, allowedWorkers: [workerId], returnChannels: agent.channels });
  const server = new HttpWsServer({ router, host: "127.0.0.1", port: 0, authToken });
  const { url } = await server.start();
  const worker = agent.worker({ workerId, routerUrl: url, authToken, autoReconnect: false });
  return { store, router, worker, generic, planner, receive, replies,
    async close() { await worker.stop(); await server.stop(); store.close(); } };
}

describe("private Super Agent verification follow-up", () => {
  it.each(["before", "after", "missing acceptance", "missing processing"])(
    "checks the actual v2 exchange when correction races acceptance (%s)", async mode => {
      let started!: () => void, release!: () => void, accepted!: () => void;
      const executing = new Promise<void>(resolve => { started = resolve; });
      const gate = new Promise<void>(resolve => { release = resolve; });
      const confirmed = new Promise<void>(resolve => { accepted = resolve; });
      const h = await open({ async execute(job, { signal }) {
        if (job.inputVersion === 1) {
          started();
          await new Promise(resolve => signal.addEventListener("abort", resolve));
        }
        return "3";
      } });
      const handle = h.router.handleWorkerMessage.bind(h.router);
      let firstAcceptance = true;
      vi.spyOn(h.router, "handleWorkerMessage").mockImplementation(async (...args) => {
        if (args[1].type !== "attempt.accept" || !firstAcceptance) return handle(...args);
        firstAcceptance = false;
        await gate;
        const ack = await handle(...args);
        accepted();
        return ack;
      });
      // Simulate missing durable evidence without changing the live attempt's
      // accepted version. The high-water mark alone must never grant repair.
      const messages = h.store.listMessagesByTask.bind(h.store);
      const missing = mode === "missing acceptance" ? "attempt.accept" : mode === "missing processing" ? "message.ack" : null;
      if (missing) vi.spyOn(h.store, "listMessagesByTask").mockImplementation(id =>
        messages(id).filter(row => row.msgType !== missing));
      try {
        await h.worker.connect();
        const id = (await h.receive(request)).taskId!;
        await executing;
        if (mode === "after") { release(); await confirmed; }
        expect(h.store.getTask(id)?.status).toBe(mode === "after" ? "RUNNING" : "DISPATCHING");
        expect(await h.receive(correction)).toMatchObject({ disposition: "accepted_follow_up", taskId: id });
        release();
        const attempts = () => h.store.listAttemptsByTask(id);
        await waitUntil(() => !!attempts()[0]?.verificationJson);
        const first = attempts()[0];
        const sequence = messages(id).filter(m => m.attemptId === first.attemptId).map(m => m.msgType);
        const middle = ["attempt.append_input", "attempt.accept"];
        expect(sequence).toEqual(["attempt.assign", ...(mode === "after" ? middle.reverse() : middle),
          "message.ack", "attempt.result"]);
        expect(first.acceptedInputVersion).toBe(2);
        expect(h.router.describeTaskRework(id).reworkBudget?.used).toBe(missing ? 0 : 1);
        expect(attempts()).toHaveLength(missing ? 1 : 2);
        if (!missing) await waitUntil(() => h.replies.length === 1);
        await h.router.flushPendingNotifications();
        expect(h.replies).toMatchObject(missing ? [] : [{ kind: "review_required", taskId: id, inputVersion: 2 }]);
      } finally { release(); await h.close(); }
    });

  it.each(["corrected", "exhausted", "revoked"])("pins the corrected plan and privately handles %s work", async mode => {
    const execute = vi.fn<SuperAgentOptions["execute"]>(async (job, { signal }) => {
      if (job.inputVersion === 1) await new Promise(resolve => signal.addEventListener("abort", resolve));
      return job.reworkInstructions ? mode === "corrected" ? "2" : "3" : "incomplete";
    });
    const verify = vi.fn<SuperAgentOptions["verify"]>((_, text) => text === "2");
    const decide = vi.fn(followUp);
    let authorized = true;
    const h = await open({ execute, verify, followUpRejected: decide, preflight: (_, text) => /^\d+$/.test(text),
      readPolicy: q => authorized ? policy(q) : { ...policy(q), workBinding: null },
      authorize() { if (mode === "revoked") authorized = false; return true; } });
    try {
      await h.worker.connect();
      const id = (await h.receive(request)).taskId!;
      await waitUntil(() => execute.mock.calls.length === 1);
      expect(await h.receive(correction)).toMatchObject({ disposition: "accepted_follow_up", taskId: id });
      await waitUntil(() => mode === "revoked" ? !authorized : h.replies.length > 0);
      await h.router.flushPendingNotifications();
      const attempts = h.store.listAttemptsByTask(id);
      expect(attempts).toHaveLength(2);
      expect(h.router.describeTaskRework(id).reworkBudget).toMatchObject({ used: 1, remaining: 0 });
      const plan = { goal: correction.text, steps: ["Select blue", "Count"], inputVersion: 2 };
      expect(h.planner).toHaveBeenCalledTimes(2);
      expect(JSON.parse(attempts[1].packetJson).context.reworkPlan).toEqual(plan);
      expect(attempts.map(a => JSON.parse(a.resultJson!).metadata.agentPlan)).toEqual([plan, plan]);
      expect(h.store.listArtifactsByTask(id).map(a => a.attemptId)).toEqual(attempts.map(a => a.attemptId));
      expect(decide.mock.calls[0][0]).toMatchObject({ goal: plan.goal, verification: { reasons: ["preflight_failed"] } });
      expect(verify).toHaveBeenCalledOnce();
      expect(verify.mock.calls[0][0]).toEqual(execute.mock.calls[2][0]);
      expect(verify.mock.calls[0][0]).toMatchObject({ ...plan, reworkInstructions: instructions,
        history: [{ inputVersion: 1, input: request.text }, { inputVersion: 2, input: correction.text }] });
      expect(h.store.getTask(id)?.status).toBe(mode === "corrected" ? "COMPLETED" : "VERIFYING");
      const target = { taskId: id, conversationRef: request.conversationRef, inputVersion: 2 };
      expect(h.replies).toMatchObject(mode === "revoked" ? [] : mode === "corrected"
        ? [{ ...target, kind: "result_ready", conclusion: "2" }]
        : [{ ...target, kind: "review_required", review: { used: 1, remaining: 0, prompt: "Confirm which shelves to include." } }]);
      expect(h.generic).not.toHaveBeenCalled();
    } finally { await h.close(); }
  });

  it.each(["intact", "plan changed", "owner lost", "verifier changed"])("rechecks a queued repair on restart (%s)", async mode => {
    const tmp = createTempDbPath();
    try {
      const first = await open({ verify() {
        first.store.setWorkerOnline("worker", false, new Date().toISOString());
        return false;
      } }, tmp.dbPath);
      let id: string;
      try {
        await first.worker.connect();
        id = (await first.receive(request)).taskId!;
        await waitUntil(() => first.router.describeTaskRework(id).reworkBudget?.used === 1);
        const task = first.store.getTask(id)!;
        expect(task.status).toBe("OPEN");
        if (mode === "plan changed") {
          const context = JSON.parse(task.contextJson);
          context.reworkPlan.steps = ["Count all colors"];
          first.store.updateTask(id, { contextJson: JSON.stringify(context) });
        }
      } finally { await first.close(); }
      const second = await open({ readPolicy: q => mode === "owner lost" ? { ...policy(q), workBinding: null } : policy(q) },
        tmp.dbPath, mode === "verifier changed" ? "v2" : "v1");
      try {
        await second.worker.connect();
        second.router.schedulePendingTasks();
        if (mode === "intact") await waitUntil(() => second.replies.length > 0);
        expect(second.replies).toMatchObject(mode === "intact" ? [{ taskId: id, conclusion: "2" }] : []);
        expect(second.store.listAttemptsByTask(id)).toHaveLength(mode === "intact" ? 2 : 1);
        expect(second.planner).not.toHaveBeenCalled();
      } finally { await second.close(); }
    } finally { tmp.cleanup(); }
  });

  it("does not grant verifier trust from a Super Agent declaration", async () => {
    const h = await open({}, ":memory:", "");
    try {
      expect((await h.receive(request)).disposition).toBe("unavailable");
      expect(h.store.listTasks()).toHaveLength(0);
    } finally { await h.close(); }
  });

  it.each(["missing artifact", "missing owner"])("does not debit a v1 repair for a %s", async mode => {
    const decide = vi.fn(followUp);
    const h = await open({ followUpRejected: decide,
      readPolicy: q => mode === "missing owner" ? { ...policy(q), workBinding: null } : policy(q),
      execute: () => mode === "missing artifact" ? new Promise<string>(() => {}) : "incorrect",
    });
    try {
      await h.worker.connect();
      const id = (await h.receive(request)).taskId!;
      const attempt = () => h.store.listAttemptsByTask(id)[0];
      if (mode === "missing artifact") {
        await waitUntil(() => attempt()?.status === "RUNNING");
        await h.router.handleWorkerMessage("worker", {
          type: "attempt.result", timestamp: new Date().toISOString(), messageId: "missing-artifact",
          taskId: id, attemptId: attempt().attemptId, inputVersion: 1, conclusion: "incorrect",
          evidence: [], unresolved: [], artifacts: [],
          metadata: { agentPlan: { inputVersion: 1, goal: request.text, steps: ["Select blue", "List"] } },
        });
      }
      await waitUntil(() => !!attempt()?.verificationJson);
      expect(JSON.parse(attempt().verificationJson!).status).toBe("rejected");
      expect(h.router.describeTaskRework(id).reworkBudget?.used).toBe(0);
      expect(decide).not.toHaveBeenCalled();
      expect(h.replies).toEqual([]);
    } finally { await h.close(); }
  });
});
