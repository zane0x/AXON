import { describe, expect, it, vi } from "vitest";
import { HttpWsServer, PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import { defineSuperAgentHost, defineSuperAgentWorker, type AgentConversationReply, type AgentInbox,
  type AgentMessage, type AgentReceive, type ReturnReply, type SuperAgentExistingWorkRef,
  type SuperAgentHostOptions } from "../src/sdk/index.js";
import { waitUntil } from "./helpers.js";

const principal = { actorId: "reader", verified: true };
const root: AgentMessage = { id: "request", text: "Find books", kind: "request", conversationRef: "desk",
  principal, occurredAt: new Date().toISOString() };

const explicit: SuperAgentHostOptions["readPolicy"] = q => ({ revision: "v1", sourceEnabled: true,
  principalAuthorized: q.conversationRef === undefined, allowedScopes: ["books"],
  ...(q.taskId && { workBinding: { taskId: q.taskId, localWorkKey: root.id, status: "open",
    ownedByPrincipal: true, mandateScope: "books", mandatePolicyRevision: "v1" } }) });

async function open(options: Partial<SuperAgentHostOptions> = {}) {
  let receive!: AgentReceive, inbox!: AgentInbox;
  const grant = { member: true, revoked: false, scope: "books", revision: "v1",
    binding: undefined as SuperAgentExistingWorkRef | null | undefined };
  const replies: ReturnReply[] = [], progress: AgentConversationReply[] = [];
  const memory = "memory" in options ? options.memory : { maxBytes: 4096 };
  const host = defineSuperAgentHost({
    name: "catalog", execution: { revision: "v1" }, ownership: "router", memory,
    source: { kind: "library", instanceId: "shop", principalId: "reader", selfActorId: "bot",
      revision: "v1", start(fn, access) { receive = fn; inbox = access!; } },
    durableIntake: { ttlMs: 600000, isMember: () => grant.member },
    readPolicy(q) {
      return { revision: grant.revision, sourceEnabled: true, principalAuthorized: q.conversationRef === "desk",
        allowedScopes: [grant.scope], revoked: grant.revoked,
        ...(q.taskId && grant.binding !== undefined && { workBinding: grant.binding }) };
    },
    conversation: { name: "desk", replies: {}, questions: {}, authorize: () => true,
      propose: ({ text }) => text === "status" ? { kind: "progress" } :
        { kind: "delegate", scope: "books", summary: "Find books" },
      deliver(reply) { progress.push(reply); return "sent"; } },
    authorize: () => true, deliver(reply) { replies.push(reply); return "sent"; },
    verify: async (job, text) => (await job.memory!.recall(1)).input === root.text &&
      (await job.memory!.recall(2)).kind === "answer" && text === "Shelf A",
    ...options,
  });
  const store = new SqliteStore(":memory:"), plugins = new PluginRegistry();
  await plugins.use(host.plugin, options.followUpRejected ?
    { goalPrincipal: { principalId: "verifier", revision: "v1" } } : undefined);
  const workerId = "reader-worker", authToken = "fixture";
  const router = new RouterService({ store, plugins, allowedWorkers: [workerId], returnChannels: host.channels });
  const server = new HttpWsServer({ router, host: "127.0.0.1", port: 0, authToken });
  const { url } = await server.start();
  const planner = vi.fn(() => ({ goal: "Shelf", steps: ["Read"] }));
  const worker = defineSuperAgentWorker({ name: "catalog", revision: "v1", scope: "books", memory,
    planner: options.plan ? undefined : planner, repair: options.followUpRejected && true,
    async execute(job, { ask }) {
      if ((job.memory ? (await job.memory.recall(1)).input : job.request) !== root.text) throw Error();
      if (options.followUpRejected) return job.reworkInstructions ? "Shelf A" : "Wrong";
      return "Shelf " + await ask("Which shelf?");
    },
  })({ workerId, routerUrl: url, authToken, autoReconnect: false });
  return { router, store, host, receive, inbox, worker, planner, replies, progress, grant,
    async close() { await worker.stop(); await server.stop(); store.close(); } };
}

describe("private Router ownership", () => {
  it("uses the admitted task for a verified conversation without a second work table", async () => {
    const h = await open();
    try {
      expect(h.host).not.toHaveProperty("worker");
      await h.worker.connect();
      const receipt = await h.receive(root);
      expect(receipt).toMatchObject({ stage: "routed", disposition: "accepted" });
      const taskId = receipt.taskId!;
      await waitUntil(() => h.replies.length === 1 && !h.store.returns!.pending().length);
      expect(h.replies[0]).toMatchObject({ taskId, inputVersion: 1, kind: "needs_input" });
      const answer = { ...root, id: "answer", text: "A", inReplyTo: h.replies[0].deliveryId };
      const status = { ...root, id: "progress", text: "status" };
      await h.receive(status);
      expect(h.progress[0].text).toContain("Which shelf?");
      expect((await h.receive({ ...answer, conversationRef: "other" })).taskId).toBeUndefined();
      for (const change of [{ member: false }, { revoked: true }, { revision: "v2" }, { scope: "unrelated" },
        { binding: null }, { binding: { taskId, ownedByPrincipal: false, status: "open" as const } },
        { binding: { taskId: "foreign", ownedByPrincipal: true, status: "open" as const,
          localWorkKey: "request", mandateScope: "books", mandatePolicyRevision: "v1" } }]) {
        const before = { ...h.grant };
        Object.assign(h.grant, change);
        expect((await h.receive(answer)).taskId).toBeUndefined();
        expect(h.store.getTask(taskId)?.inputVersion).toBe(1);
        Object.assign(h.grant, before);
      }
      expect(await h.receive(answer)).toMatchObject({ disposition: "accepted_follow_up", taskId });
      await waitUntil(() => h.replies.length === 2 && !h.store.returns!.pending().length);
      expect(h.replies[1]).toMatchObject({ taskId, inputVersion: 2, kind: "result_ready", conclusion: "Shelf A" });
      const report = { principal, conversationRef: "desk", taskId };
      expect((await h.inbox.report(report))?.conclusion).toBe("Shelf A");
      expect((await h.receive({ ...root, id: "late", kind: "correction", replyTo: root.id })).taskId).toBeUndefined();
      h.grant.member = false;
      expect(await h.inbox.report(report)).toBeUndefined();
      expect(h.planner).toHaveBeenCalledOnce();
      expect(h.replies).toHaveLength(2);
    } finally { await h.close(); }
  });

  it("rechecks membership before dispatch and recalls all 37 originals at 4096 bytes", async () => {
    const inputs = [root.text];
    const recalled: string[] = [];
    const h = await open({ async verify(job, text) {
      if (!job.memory || job.memory.omittedThrough < 1) return false;
      for (let i = 1; i <= job.inputVersion; i++) {
        const row = await job.memory.recall(i);
        if (row.kind !== (i === 1 ? "request" : i === job.inputVersion ? "answer" : "correction")) return false;
        recalled.push(row.input);
      }
      return text === "Shelf " + job.input;
    } });
    try {
      const { taskId } = await h.receive(root);
      expect(taskId).toBeDefined();
      for (let i = 2; i <= 36; i++) {
        const text = "Label " + i + " " + "書".repeat(145);
        inputs.push(text);
        expect(await h.receive({ ...root, kind: "correction", id: "c" + i, text, replyTo: root.id }))
          .toMatchObject({ taskId, disposition: "accepted_follow_up" });
      }
      h.grant.member = false;
      await h.worker.connect();
      expect(h.router.schedulePendingTasks()).toEqual([]);
      expect(h.store.listAttemptsByTask(taskId!)).toHaveLength(0);
      expect(h.store.getTask(taskId!)).toMatchObject({ status: "OPEN", inputVersion: 36 });
      h.grant.member = true;
      h.router.schedulePendingTasks();
      await waitUntil(() => h.replies.length === 1 && !h.store.returns!.pending().length);
      expect(h.replies[0]).toMatchObject({ taskId, kind: "needs_input", inputVersion: 36 });
      inputs.push("B");
      expect(await h.receive({ ...root, id: "answer", text: "B", inReplyTo: h.replies[0].deliveryId }))
        .toMatchObject({ taskId, disposition: "accepted_follow_up" });
      await waitUntil(() => h.replies.length === 2);
      expect(recalled).toEqual(inputs);
      expect(h.replies[1]).toMatchObject({ taskId, kind: "result_ready", conclusion: "Shelf B", inputVersion: 37 });
      expect(h.planner).toHaveBeenCalledOnce();
    } finally { await h.close(); }
  });

  it("can use the private proof without bounded memory or keep an explicit external grant", async () => {
    for (const local of [true, false]) {
      const h = await open(local ? { memory: undefined,
        verify: (job, text) => !job.memory && job.history.length === 2 && text === "Shelf A" } :
        { ownership: undefined, readPolicy: explicit });
      try {
        await h.worker.connect();
        const { taskId } = await h.receive(root);
        expect(taskId).toBeDefined();
        await waitUntil(() => h.replies.length === 1 && !h.store.returns!.pending().length);
        expect(await h.receive({ ...root, id: "answer", text: "A", inReplyTo: h.replies[0].deliveryId }))
          .toMatchObject({ taskId, disposition: "accepted_follow_up" });
        await waitUntil(() => h.replies.length === 2);
        expect(h.replies[1]).toMatchObject({ taskId, kind: "result_ready", inputVersion: 2, conclusion: "Shelf A" });
      } finally { await h.close(); }
    }
  });

  it("checks membership again after independent verification", async () => {
    const h = await open({ async verify() { h.grant.member = false; return true; } });
    try {
      await h.worker.connect();
      const { taskId } = await h.receive(root);
      await waitUntil(() => h.replies.length === 1 && !h.store.returns!.pending().length);
      expect(await h.receive({ ...root, id: "answer", text: "A", inReplyTo: h.replies[0].deliveryId }))
        .toMatchObject({ taskId, disposition: "accepted_follow_up" });
      await waitUntil(() => !!h.store.listAttemptsByTask(taskId!)[0]?.verificationJson);
      await h.router.flushPendingNotifications();
      expect(h.store.getTask(taskId!)?.status).not.toBe("COMPLETED");
      expect(h.replies).toHaveLength(1);
    } finally { await h.close(); }
  });

  it("requires explicit ownership for a synchronous plan with independent repair", async () => {
    const followUpRejected: NonNullable<SuperAgentHostOptions["followUpRejected"]> =
      () => ({ action: "rework", instructions: "Check the shelf" });
    await expect(open({ followUpRejected })).rejects.toThrow(/ownership/);
    await expect(open({ durableIntake: undefined })).rejects.toThrow(/ownership/);
    const h = await open({ ownership: undefined, followUpRejected, plan: () => ({ goal: "Books", steps: ["Check"] }),
      readPolicy: explicit, verify: (_, text) => text === "Shelf A" });
    try {
      await h.worker.connect();
      const { taskId } = await h.receive(root);
      expect(taskId).toBeDefined();
      await waitUntil(() => h.replies.length === 1);
      expect(h.replies[0]).toMatchObject({ taskId, kind: "result_ready", conclusion: "Shelf A" });
      expect(h.store.listAttemptsByTask(taskId!)).toHaveLength(2);
      expect(h.planner).not.toHaveBeenCalled();
    } finally { await h.close(); }
  });

  it("does not opt in a legacy policy by omission or override an admission denial", async () => {
    for (const ownership of [undefined, "router"] as const) {
      const h = await open({ ownership, readPolicy: q => ({ revision: "v1", sourceEnabled: true,
        principalAuthorized: true, allowedScopes: ["books"], ...(ownership && q.taskId && { workBinding: null }) }) });
      try {
        expect((await h.receive(root)).taskId).toBeUndefined();
        expect(h.store.listTasks()).toEqual([]);
        expect(h.replies).toEqual([]);
      } finally { await h.close(); }
    }
  });
});
