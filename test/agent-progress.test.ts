import { randomUUID } from "node:crypto";
import { describe, expect, it, vi } from "vitest";
import { PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import { agentProgress, describeProgress } from "../src/core/router/agent-progress.js";
import { defineSuperAgent, type AgentReceive, type ReturnReply } from "../src/sdk/index.js";

const origin = { source: "catalog:local", principalId: "reader", conversationRef: "desk",
  revision: "r1", agentPlugin: "books" };
const prompt = "Which shelf should I check?";

async function open(uncertain = false) {
  let receive!: AgentReceive;
  const replies: ReturnReply[] = [];
  let time = 100_000;
  const envelope = () => ({ messageId: randomUUID(), timestamp: new Date(++time).toISOString() });
  const agent = defineSuperAgent({
    name: "books", source: { kind: "catalog", instanceId: "local", principalId: "reader",
      selfActorId: "assistant", revision: "r1", start(fn) { receive = fn; } },
    readPolicy: () => ({ revision: "p1", sourceEnabled: true, principalAuthorized: true, allowedScopes: ["books"] }),
    plan: ({ text }) => ({ goal: text, steps: ["Check shelf"] }), execute: () => "unused", verify: () => false,
    authorize: () => true, deliver(reply) { replies.push(reply); return uncertain ? "unknown" : "sent"; },
  });
  const store = new SqliteStore(":memory:");
  const plugins = new PluginRegistry();
  await plugins.use(agent.plugin);
  const router = new RouterService({ store, plugins, allowedWorkers: ["worker"], returnChannels: agent.channels,
    now: () => new Date(time) });
  await router.startupRecovery();
  await router.startReturnChannels();
  await router.registerWorker({ ...envelope(), type: "worker.register", workerId: "worker",
    activeExecutions: [], trackedAttempts: [], capabilities: { runtime: "fixture", resources: ["books"],
      supportsQuery: true, supportsCancel: false, supportsResume: false, supportsAppendInput: true,
      inputAckGranularity: "processed", maxConcurrency: 4 } });
  async function create(text: string, conversationRef = "desk") {
    const { messageId: id, timestamp: occurredAt } = envelope();
    const receipt = await receive({ kind: "request", id, conversationRef, occurredAt, text,
      principal: { actorId: "reader", verified: true } });
    return receipt.taskId!;
  }
  async function ask(taskId: string) {
    const attemptId = store.getTask(taskId)!.activeAttemptId!;
    const assignment = store.listMessagesByTask(taskId).find(m => m.msgType === "attempt.assign")!;
    await router.handleWorkerMessage("worker", { ...envelope(), type: "attempt.accept", accepted: true,
      inReplyTo: assignment.messageId, taskId, attemptId, executionHandle: attemptId });
    await router.handleWorkerMessage("worker", { ...envelope(), type: "attempt.request_input",
      kind: "clarification", taskId, attemptId, requestId: "shelf", prompt });
    return attemptId;
  }
  return { create, ask, store, router, replies, items: () => agentProgress(store, origin, () => true)!,
    async close() { await router.stopReturnChannels(); store.close(); } };
}

describe("scoped progress", () => {
  it("reports the exact confirmed live question without exposing internal handles", async () => {
    const h = await open();
    try {
      expect(describeProgress(h.items()).kind).toBe("progress");
      const taskId = await h.create("Nature books");
      const attemptId = await h.ask(taskId);
      const [item] = h.items();
      expect(item.question).toEqual({ deliveryId: h.replies[0].deliveryId, requestId: "shelf", prompt });
      const { text } = describeProgress([item]);
      expect(text).toContain("execute phase");
      expect(text).toContain(prompt);
      for (const key of [taskId, attemptId, item.localWorkKey, item.question!.deliveryId]) expect(text).not.toContain(key);
      h.router.requestCancel(taskId, "stop");
      expect(h.items()[0].question).toBeUndefined();
      expect(h.replies).toHaveLength(1);
    } finally { await h.close(); }
  });

  it.each(["unknown", "changed prompt", "stale input"])("omits the question but keeps the task visible for %s", async mode => {
    const h = await open(mode === "unknown");
    try {
      const id = await h.create("Nature books");
      await h.ask(id);
      if (mode === "changed prompt") {
        const pending = JSON.parse(h.store.getTask(id)!.pendingInputRequestJson!);
        h.store.updateTask(id, { pendingInputRequestJson: JSON.stringify({ ...pending, prompt: "Other?" }) });
      }
      if (mode === "stale input") h.store.updateTask(id, { inputVersion: 2 });
      const items = h.items();
      expect(items).toHaveLength(1);
      expect(items[0].question).toBeUndefined();
      expect(describeProgress(items).text).not.toContain("?");
    } finally { await h.close(); }
  });

  it("numbers only matching live work without projecting other prompts or consulting unrelated bindings", async () => {
    const h = await open();
    try {
      const a = await h.create("Nature books");
      await h.ask(a);
      const b = await h.create("Count books");
      const other = await h.create("Other room", "elsewhere");
      const allowed = vi.fn((id: string) => id !== b);
      expect(agentProgress(h.store, origin, allowed)?.map(i => i.taskId)).toEqual([a]);
      expect(allowed).not.toHaveBeenCalledWith(other);
      for (const key of ["source", "revision", "agentPlugin", "principalId", "conversationRef"]) {
        expect(agentProgress(h.store, { ...origin, [key]: "different" }, () => true)).toEqual([]);
      }
      const choice = describeProgress(h.items());
      expect(choice.kind).toBe("choose");
      expect(choice.text).toContain("1. Nature books\n2. Count books");
      expect(choice.text).not.toContain(prompt);
      h.store.updateTask(a, { status: "COMPLETED", activeAttemptId: null });
      expect(h.items().map(i => i.taskId)).toEqual([b]);
    } finally { await h.close(); }
  });

  it("never truncates an ambiguous choice set to a selectable subset", async () => {
    const h = await open();
    try {
      for (let i = 1; i <= 20; i++) await h.create("Task " + i);
      expect(describeProgress(h.items()).text).toContain("20. Task 20");
      await h.create("One more");
      expect(h.items()).toBeUndefined();
    } finally { await h.close(); }
  });
});
