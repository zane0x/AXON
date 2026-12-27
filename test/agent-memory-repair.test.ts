import { describe, expect, it } from "vitest";
import { HttpWsServer, PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import { defineSuperAgent, type AgentMessage, type AgentPlanningInput, type AgentReceive,
  type ReturnReply, type SuperAgentOptions } from "../src/sdk/index.js";
import { createTempDbPath, waitUntil } from "./helpers.js";

const request: AgentMessage = { id: "root", kind: "request", conversationRef: "desk", text: "Count five books",
  occurredAt: "2026-01-01T00:00:00Z", principal: { actorId: "reader", verified: true } };
const update = (version: number, text: string): AgentMessage =>
  ({ ...request, id: "v" + version, kind: "correction", replyTo: request.id, text });
const first = "  Exclude book A.  ";
const middle = "Exclude book B.\nRetain prior filters.";
const last = "  Also exclude book C.  ";
const plan = { goal: "Count remaining books", steps: ["Apply all exclusions"] };
const memory = { maxBytes: 4096, softFraction: .6, hardFraction: .95 };

async function open(path: string, options: Pick<SuperAgentOptions<string>, "planner" | "execute" | "continuation" | "verify">) {
  const replies: ReturnReply[] = [];
  let receive!: AgentReceive;
  const agent = defineSuperAgent<string>({
    name: "books", source: { kind: "books", instanceId: "local", selfActorId: "assistant",
      principalId: "reader", revision: "r1", start(fn) { receive = fn; } },
    readPolicy: q => ({ revision: "v1", sourceEnabled: true, principalAuthorized: true, allowedScopes: ["catalog"],
      workBinding: q.taskId ? { taskId: q.taskId, localWorkKey: q.localWorkKey, status: "open",
        ownedByPrincipal: true, mandateScope: "catalog", mandatePolicyRevision: "v1" } : null }),
    memory, ...options,
    followUpRejected: ({ remaining }) => remaining ? { action: "rework", instructions: "Check all exclusions" } : null,
    authorize: () => true, deliver(reply) { replies.push(reply); return "sent"; },
  });
  const store = new SqliteStore(path);
  const plugins = new PluginRegistry();
  await plugins.use(agent.plugin, { goalPrincipal: { principalId: "verifier", revision: "v1" } });
  const workerId = "worker", authToken = "fixture";
  const router = new RouterService({ store, plugins, allowedWorkers: [workerId], returnChannels: agent.channels });
  const server = new HttpWsServer({ router, host: "127.0.0.1", port: 0, authToken });
  const { url } = await server.start();
  const worker = agent.worker({ workerId, routerUrl: url, authToken, autoReconnect: false });
  return { store, router, worker, receive, replies,
    async close() { await worker.stop(); await server.stop(); store.close(); } };
}

describe("bounded Super Agent memory", () => {
  it("repairs a long live assignment without copying its entire exchange into the new packet", async () => {
    const tmp = createTempDbPath();
    let running = 0;
    const h = await open(tmp.dbPath, {
      planner: () => plan,
      async execute(job, { signal }) {
        if (job.reworkInstructions) return (await job.memory!.recall(2)).input === first ? "2" : "wrong";
        running = job.inputVersion;
        if (running < 37) await new Promise(resolve => signal.addEventListener("abort", resolve));
        return "3";
      },
      async verify(job, text) {
        return (await job.memory!.recall(19)).input === middle && text === "2";
      },
    });
    try {
      await h.worker.connect();
      const id = (await h.receive(request)).taskId!;
      for (let n = 2; n <= 37; n++) {
        await waitUntil(() => running === n - 1);
        const input = n === 2 ? first : n === 19 ? middle : n === 37 ? last : "Label " + n + " " + "書".repeat(260);
        expect((await h.receive(update(n, input))).taskId).toBe(id);
      }
      await waitUntil(() => h.replies.length > 0);
      expect(h.replies).toMatchObject([{ taskId: id, kind: "result_ready", conclusion: "2" }]);
      const attempts = h.store.listAttemptsByTask(id);
      expect(attempts).toHaveLength(2);
      const { context } = JSON.parse(attempts[1].packetJson);
      expect(context.reworkInputs).toBeUndefined();
      expect(context.subscriptionEvents[0].inputVersion).toBeGreaterThan(19);
      expect(attempts[1].packetJson).not.toContain("Label 3 ");
    } finally { await h.close(); tmp.cleanup(); }
  });

  it.each(["answer", "correction"] as const)("preserves original inputs and the verified plan through replacement and repair (%s)", async kind => {
    const tmp = createTempDbPath();
    const calls: string[] = [];
    const views: AgentPlanningInput[] = [];
    const reads: unknown[] = [];
    async function inspect(stage: string, job: AgentPlanningInput) {
      views.push(job);
      reads.push(await job.memory!.recall(2), await job.memory!.recall(19));
      if (job.inputVersion === 37) reads.push(await job.memory!.recall(37));
      calls.push(stage + job.inputVersion);
    }
    const options: Parameters<typeof open>[1] = {
      async planner(job) { await inspect("plan", job); return plan; },
      async execute(job, { ask, signal }) {
        await inspect(job.reworkInstructions ? "repair" : "run", job);
        if (job.reworkInstructions === "Check all exclusions") return "2";
        if (kind === "answer") return ask("Any more exclusions?", "pending");
        if (job.inputVersion === 36) await new Promise(resolve => signal.addEventListener("abort", resolve));
        return "3";
      },
      continuation: { revision: "v1", parse: String,
        async resume(job, state) { await inspect("resume", job); return state === "pending" ? "3" : "unexpected"; } },
      async verify(job, text) {
        await inspect("check", job);
        if (kind === "correction" && text === "3") h.store.setWorkerOnline("worker", false, new Date().toISOString());
        return text === "2";
      },
    };
    let h = await open(tmp.dbPath, options);
    try {
      const id = (await h.receive(request)).taskId!;
      for (let n = 2; n <= 36; n++) {
        const input = n === 2 ? first : n === 19 ? middle : "Keep filters, label " + n + " " + "書".repeat(400);
        expect(await h.receive(update(n, input)), "v" + n).toMatchObject({ taskId: id, disposition: "accepted_follow_up" });
      }
      await h.worker.connect();
      if (kind === "answer") {
        await waitUntil(() => h.replies.length === 1 && !h.store.returns!.pending().length);
        expect(h.replies).toMatchObject([{ taskId: id, kind: "needs_input", inputVersion: 36 }]);
        await h.close();
        h = await open(tmp.dbPath, options);
        await h.worker.connect();
        await waitUntil(() => h.store.getTask(id)?.status === "WAITING_INPUT");
      } else await waitUntil(() => calls.includes("run36"));
      expect(await h.receive(update(37, last))).toMatchObject({ taskId: id, disposition: "accepted_follow_up" });
      if (kind === "correction") {
        await waitUntil(() => h.router.describeTaskRework(id).reworkBudget?.used === 1);
        expect(h.replies).toEqual([]);
        await h.close();
        h = await open(tmp.dbPath, options);
        await h.worker.connect();
        h.router.schedulePendingTasks();
      }
      await waitUntil(() => h.replies.length > 0);
      expect(h.replies).toMatchObject([{ taskId: id, kind: "result_ready", inputVersion: 37, conclusion: "2" }]);
      expect(calls).toEqual(["plan36", "run36", ...(kind === "answer" ? ["resume37"] : ["plan37", "run37"]),
        "check37", "repair37", "check37"]);
      expect(reads).toEqual(views.flatMap(({ inputVersion }) => [
        { inputVersion: 2, input: first, kind: "correction" }, { inputVersion: 19, input: middle, kind: "correction" },
        ...(inputVersion === 37 ? [{ inputVersion, input: last, kind }] : []),
      ]));
      for (const view of views) {
        expect(view.memory!.omittedThrough).toBeGreaterThanOrEqual(2);
        expect(view.history.some(v => v.inputVersion === 2)).toBe(false);
        expect(Buffer.byteLength(JSON.stringify(view))).toBeLessThanOrEqual(memory.maxBytes * memory.hardFraction);
      }
      await expect(views[0].memory!.recall(2)).rejects.toThrow();
      const attempts = h.store.listAttemptsByTask(id);
      expect(attempts).toHaveLength(2);
      expect(h.router.describeTaskRework(id).reworkBudget).toMatchObject({ used: 1, remaining: 0 });
      const pinned = { ...plan, inputVersion: kind === "answer" ? 36 : 37 };
      expect(JSON.parse(attempts[1].packetJson).context.reworkPlan).toEqual(pinned);
      expect(attempts.map(a => JSON.parse(a.resultJson!).metadata.agentPlan)).toEqual([pinned, pinned]);
    } finally { await h.close(); tmp.cleanup(); }
  });
});
