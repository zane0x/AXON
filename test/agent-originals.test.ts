import { randomUUID } from "node:crypto";
import { describe, expect, it, vi } from "vitest";
import { HttpWsServer, PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import { defineSuperAgent, type AgentMemory, type AgentReceive, type ReturnReply,
  type SuperAgentOptions } from "../src/sdk/index.js";
import { waitUntil } from "./helpers.js";

async function open(execute: SuperAgentOptions["execute"], verify: SuperAgentOptions["verify"], repair = false) {
  let receive!: AgentReceive;
  const replies: ReturnReply[] = [];
  const gate = { member: true, owner: true, revision: "v1", now: Date.now() };
  const agent = defineSuperAgent({
    name: "books", source: { kind: "catalog", instanceId: "local", principalId: "reader",
      revision: "r1", selfActorId: "assistant", start(fn) { receive = fn; } },
    readPolicy: q => ({ revision: gate.revision, sourceEnabled: true, principalAuthorized: true, allowedScopes: ["books"],
      workBinding: q.taskId ? { taskId: q.taskId, localWorkKey: q.localWorkKey, status: "open",
        ownedByPrincipal: gate.owner, mandateScope: "books", mandatePolicyRevision: "v1" } : null }),
    durableIntake: { isMember: () => gate.member, ttlMs: 60_000 },
    memory: {}, plan: () => ({ goal: "Count", steps: ["Read books"] }), execute, verify,
    ...(repair && { followUpRejected: () => ({ action: "rework" as const, instructions: "Check again" }) }),
    authorize: () => true, deliver(reply) { replies.push(reply); return "sent"; },
  });
  const store = new SqliteStore(":memory:");
  const plugins = new PluginRegistry();
  await plugins.use(agent.plugin, { goalPrincipal: { principalId: "verifier", revision: "v1" } });
  const workerId = "worker", authToken = "fixture";
  const router = new RouterService({ store, plugins, allowedWorkers: [workerId], returnChannels: agent.channels,
    now: () => new Date(gate.now) });
  const server = new HttpWsServer({ router, host: "127.0.0.1", port: 0, authToken });
  const { url } = await server.start();
  const worker = agent.worker({ workerId, routerUrl: url, authToken, autoReconnect: false });
  await worker.connect();
  async function send(id: string, replyTo?: string) {
    const receipt = await receive({ id, conversationRef: "desk", occurredAt: new Date(++gate.now).toISOString(),
      kind: replyTo ? "correction" : "request", ...(replyTo && { replyTo }), text: "Private " + id,
      principal: { actorId: "reader", verified: true } });
    expect(receipt.taskId, JSON.stringify(receipt)).toBeTruthy();
    return receipt.taskId!;
  }
  return { url, send, store, gate, router, replies,
    async close() { await worker.stop(); await server.stop(); store.close(); } };
}

describe("original agent inputs", () => {
  it("checks the active assignment, authority and event pointer on every read, including v1", async () => {
    const active = new Map<string, AgentMemory>();
    const h = await open(async job => {
      const memory = job.memory!;
      await memory.recall(1);
      active.set(job.taskId, memory);
      return new Promise<string>(() => {});
    }, () => true);
    try {
      const a = await h.send("first"), b = await h.send("second");
      await waitUntil(() => active.size === 2);
      const id = h.store.getTask(a)!.activeAttemptId!;
      const memory = active.get(a)!;
      const row = { inputVersion: 1, input: "Private first", kind: "request" };
      expect(await memory.recall(1)).toEqual(row);
      expect(() => h.router.getWorkerOriginal("other", a, id, 1, 1)).toThrow();
      const read = async (taskId: string, status: number, suffix = "", authorized = true) => {
        const path = "/api/v1/workers/worker/tasks/" + taskId + "/attempts/" + id + "/original";
        const result = await fetch(h.url + path + "?inputVersion=1&revision=1&requestId=" + randomUUID() + suffix,
          { headers: authorized ? { Authorization: "Bearer fixture" } : {} });
        expect(result.status).toBe(status);
        if (authorized) expect(result.headers.get("cache-control")).toBe("no-store");
        const body = await result.text();
        if (status === 200) expect(JSON.parse(body).original).toEqual(row);
        else expect(body).not.toContain("Private");
      };
      await read(a, 200);
      await read(a, 401, "", false);
      await read(a, 400, "&revision=2");
      await read(b, 409);
      const returns = h.store.returns!;
      const other = returns.inputAt!(b, 1)!;
      const pointer = returns.inputAt!(a, 1)!;
      const lookup = vi.spyOn(returns, "inputAt");
      for (const fake of [other, { ...pointer, fingerprint: "wrong" }, undefined]) {
        lookup.mockReturnValueOnce(fake);
        await read(a, 409);
      }
      lookup.mockRestore();
      h.gate.owner = false;
      await read(a, 409);
      h.gate.owner = true;
      h.gate.member = false;
      await read(a, 409);
      h.gate.member = true;
      h.gate.revision = "v2";
      await expect(memory.recall(1)).rejects.toThrow("Original input unavailable");
      h.gate.revision = "v1";
      await read(a, 200);
      await h.send("change", "first");
      await waitUntil(() => active.get(a) !== memory);
      await read(a, 409);
      await expect(memory.recall(1)).rejects.toThrow();
      h.gate.now += 61_000;
      await expect(active.get(a)!.recall(1)).rejects.toThrow();
    } finally { await h.close(); }
  });

  it("holds a swallowed invalid read until a fresh correction, then closes both readers", async () => {
    const readers: AgentMemory[] = [];
    const denied: unknown[] = [];
    const verify = vi.fn(async (job: Parameters<SuperAgentOptions["verify"]>[0]) => {
      readers.push(job.memory!);
      return (await job.memory!.recall(2)).input === "Private update";
    });
    const h = await open(async job => {
      readers.push(job.memory!);
      if (job.inputVersion === 1) {
        for (const args of [[2], [0], [1.5], [{ taskId: "other" }], [1, "other"]]) {
          try { await Reflect.apply(job.memory!.recall, undefined, args); } catch { denied.push(args); }
        }
        return "unverified";
      }
      return (await job.memory!.recall(1)).input === "Private root" ? "correct" : "wrong";
    }, verify);
    try {
      const task = await h.send("root");
      await waitUntil(() => h.store.listAttemptsByTask(task)[0]?.lastCheckpointId === "agent:input-unavailable:v1");
      expect(denied).toHaveLength(5);
      expect(verify).not.toHaveBeenCalled();
      expect(h.replies).toEqual([]);
      await h.send("update", "root");
      await waitUntil(() => h.replies.length === 1);
      expect(h.replies[0]).toMatchObject({ kind: "result_ready", inputVersion: 2, conclusion: "correct" });
      expect(readers).toHaveLength(3);
      for (const reader of readers) await expect(reader.recall(1)).rejects.toThrow();
      const [attempt] = h.store.listAttemptsByTask(task);
      expect(() => h.router.getWorkerOriginal("worker", task, attempt.attemptId, 2, 1)).toThrow();
    } finally { await h.close(); }
  });

  it.each(["before", "during"])("withholds delivery when proof disappears %s independent review", async stage => {
    const loseProof = () => vi.spyOn(h.store.returns!, "inputAt").mockReturnValueOnce(undefined);
    const verify = vi.fn<SuperAgentOptions["verify"]>(async job => {
      loseProof();
      try { await job.memory!.recall(1); } catch { /* cannot be ignored */ }
      return true;
    });
    const h = await open(() => {
      if (stage === "before") loseProof();
      return "unverified";
    }, verify, true);
    try {
      const task = await h.send("root");
      await waitUntil(() => h.store.getTask(task)?.status === "VERIFYING");
      expect(h.router.describeTaskRework(task).reworkBudget?.used).toBe(0);
      expect(verify).toHaveBeenCalledTimes(stage === "during" ? 1 : 0);
      expect(JSON.parse(h.store.listAttemptsByTask(task)[0].verificationJson!)).toMatchObject({
        status: "needs_review", reasons: ["original_input_unavailable"] });
      expect(h.replies).toEqual([]);
      expect(h.store.returns!.pending()).toEqual([]);
    } finally { await h.close(); }
  });
});
