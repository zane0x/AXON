import { describe, expect, it, vi } from "vitest";
import { HttpWsServer, PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import { defineSuperAgent, type AgentAttention, type AgentDigest, type AgentInbox, type AgentReceive,
  type ReturnReply, type SuperAgentOptions } from "../src/sdk/index.js";
import { createTempDbPath, waitUntil } from "./helpers.js";

const principal = { actorId: "reader", verified: true };
const report = (id: string) => "📚 " + id + " 🐋".repeat(400);
const clock = () => ({ time: Date.parse("2026-01-01T00:00:00Z") });

async function open(opts: { time?: ReturnType<typeof clock>; db?: string; attention?: Partial<AgentAttention>;
    options?: Partial<SuperAgentOptions>; authorize?: SuperAgentOptions["authorize"]; revoked?: Set<string> } = {}) {
  const time = opts.time ?? clock();
  const now = () => new Date(time.time);
  const digests: AgentDigest[] = [], direct: ReturnReply[] = [];
  let receive!: AgentReceive, inbox!: AgentInbox;
  const agent = defineSuperAgent({
    name: "catalog", source: { kind: "catalog", instanceId: "demo", principalId: principal.actorId,
      selfActorId: "assistant", revision: "r1", start(fn, access) { receive = fn; inbox = access!; } },
    readPolicy: q => ({ revision: "p1", sourceEnabled: true, principalAuthorized: true, allowedScopes: ["books"],
      workBinding: q.taskId && !opts.revoked?.has(q.taskId) ? { taskId: q.taskId, localWorkKey: q.localWorkKey,
        status: "open", ownedByPrincipal: true, mandateScope: "books", mandatePolicyRevision: "p1" } : null }),
    plan: ({ text }) => ({ goal: "Books " + text, steps: ["Read"] }),
    execute: (job, control) => job.input === "ask" ? control.ask("Which shelf?") : report(job.input),
    verify: (job, result) => report(job.input) === result, authorize: opts.authorize ?? (() => true),
    deliver(reply) { direct.push(reply); return "sent"; },
    attention: { windowMs: 2000, maxChars: 96, decide: () => "interrupt",
      deliver(digest) { digests.push(digest); return "sent"; }, ...opts.attention },
    ...opts.options,
  });
  const plugins = new PluginRegistry(), store = new SqliteStore(opts.db ?? ":memory:");
  await plugins.use(agent.plugin);
  const workerId = "worker", authToken = "fixture";
  const router = new RouterService({ store, plugins, allowedWorkers: [workerId], returnChannels: agent.channels, now });
  const server = new HttpWsServer({ router, host: "127.0.0.1", port: 0, authToken });
  const { url } = await server.start();
  const worker = agent.worker({ workerId, routerUrl: url, authToken, autoReconnect: false });
  const request = (id: string, conversationRef = "A") =>
    receive({ id, text: id, occurredAt: now().toISOString(), kind: "request", principal, conversationRef });
  return { digests, direct, inbox, store, request,
    async run(...refs: string[]) {
      await worker.connect();
      const tasks = await Promise.all(refs.map((ref, i) => request("task" + i, ref)));
      const ids = tasks.map(t => t.taskId!);
      await waitUntil(() => ids.every(id => store.getTask(id)?.status === "COMPLETED"));
      return ids;
    },
    async flush(ms = 0) { time.time += ms; await router.flushPendingNotifications(); },
    async close() { await worker.stop(); await server.stop(); store.close(); } };
}

describe("private result digests", () => {
  it("waits for the window, holds a busy conversation and keeps all original reports", async () => {
    let busy = true;
    const h = await open({ attention: { decide: t => busy && t.conversationRef === "A" ? "hold" : "interrupt" } });
    try {
      const ids = await h.run("A", "A", "A", "B");
      await h.flush(1999);
      expect(h.digests).toEqual([]);
      await h.flush(1);
      expect(h.digests).toMatchObject([{ conversationRef: "B", items: [{ taskId: ids[3] }] }]);
      busy = false;
      await Promise.all([h.flush(), h.flush()]);
      expect(h.digests).toHaveLength(2);
      expect(h.direct).toEqual([]);
      const digest = h.digests[1];
      expect(digest.summary).toContain("3 verified results");
      expect(digest.items.map(i => i.taskId).sort()).toEqual(ids.slice(0, 3).sort());
      for (const d of h.digests) {
        expect(Array.from(d.summary).length).toBeLessThanOrEqual(96);
        expect(d.summary.isWellFormed()).toBe(true);
        for (const item of d.items) {
          const { taskId, conversationRef, deliveryId } = item;
          expect(item).not.toHaveProperty("conclusion");
          expect(conversationRef).toBe(d.conversationRef);
          const conclusion = report("task" + ids.indexOf(taskId));
          expect(await h.inbox.report({ principal, conversationRef, taskId }))
            .toMatchObject({ state: "sent", conclusion, deliveryId, digestId: d.deliveryId });
          expect(h.store.listArtifactsByTask(taskId)[0].uri).toContain(encodeURIComponent(conclusion));
          expect(await h.inbox.report({ principal, conversationRef: "other", taskId })).toBeUndefined();
        }
      }
    } finally { await h.close(); }
  });

  it("keeps silent and available results out of transport and a real question actionable", async () => {
    const h = await open({ attention: { decide: t => t.conversationRef === "A" ? "silent" : "available" } });
    try {
      const [a, b] = await h.run("A", "B");
      await h.request("ask");
      await waitUntil(() => h.direct.length === 1);
      await h.flush(2000);
      expect(h.direct).toMatchObject([{ kind: "needs_input", prompt: "Which shelf?" }]);
      expect(h.digests).toEqual([]);
      expect(await h.inbox.report({ principal, conversationRef: "A", taskId: a })).toBeUndefined();
      expect(await h.inbox.report({ principal, conversationRef: "B", taskId: b }))
        .toMatchObject({ state: "available", conclusion: report("task1") });
    } finally { await h.close(); }
  });

  it.each(["sent", "unknown", "not_sent"] as const)("reconciles the exact lost digest after restart (%s)", async proof => {
    const tmp = createTempDbPath(), time = clock();
    let digest!: AgentDigest;
    try {
      const first = await open({ time, db: tmp.dbPath, attention: { deliver(d) { digest = d; return "unknown"; } } });
      try {
        await first.run("A", "A");
        await first.flush(2000);
        expect(digest.items).toHaveLength(2);
        for (const item of digest.items) expect(first.store.returns!.digests!.report(item.taskId))
          .toMatchObject({ state: "unknown", digestId: digest.deliveryId });
      } finally { await first.close(); }
      const receipt = vi.fn(() => proof);
      let decision: "hold" | "silent" | "interrupt" = proof === "sent" ? "hold" : "interrupt";
      let changed = false;
      const second = await open({ db: tmp.dbPath, time,
        attention: { receipt, decide: t => t.taskId === digest.items[0].taskId ? decision : "interrupt" },
        async authorize() { await Promise.resolve(); if (changed) decision = "silent"; return true; } });
      try {
        if (proof === "sent") {
          expect(receipt).not.toHaveBeenCalled();
          decision = "interrupt";
          changed = true;
          await second.flush();
          expect(receipt).not.toHaveBeenCalled();
          changed = false;
          decision = "interrupt";
          await second.flush();
        }
        expect(receipt).toHaveBeenCalledWith(digest);
        await Promise.all([second.flush(), second.flush()]);
        expect(receipt).toHaveBeenCalledOnce();
        for (const ms of [5000, 30000, 60000]) await second.flush(ms);
        expect(receipt).toHaveBeenCalledTimes(proof === "unknown" ? 3 : 1);
        expect(second.digests).toEqual(proof === "not_sent" ? [digest] : []);
        for (const item of digest.items) expect(second.store.returns!.digests!.report(item.taskId))
          .toMatchObject({ state: proof === "unknown" ? "unknown" : "sent", digestId: digest.deliveryId });
      } finally { await second.close(); }
    } finally { tmp.cleanup(); }
  });

  it("removes a member revoked during authorization without losing the other result", async () => {
    const revoked = new Set<string>();
    let denied: string | undefined;
    const h = await open({ revoked, authorize: async () => {
      await Promise.resolve();
      if (denied) revoked.add(denied);
      return true;
    } });
    try {
      const [a, b] = await h.run("A", "A");
      denied = a;
      await h.flush(2000);
      expect(h.digests).toMatchObject([{ items: [{ taskId: b }] }]);
      expect(h.digests[0].summary).not.toContain("task0");
      denied = undefined;
      revoked.clear();
      await h.flush();
      expect(h.digests[1].items).toMatchObject([{ taskId: a }]);
    } finally { await h.close(); }
  });

  it("requires the original artifact and live membership before and after async report access", async () => {
    let member = true, revokeDuringCheck = false;
    const authorize = vi.fn(async () => {
      await Promise.resolve();
      if (revokeDuringCheck) member = false;
      return true;
    });
    const h = await open({ authorize, options: { durableIntake: { ttlMs: 4000, isMember: () => member } } });
    const [taskId] = await h.run("A");
    const read = { principal, taskId, conversationRef: "A" };
    try {
      await h.flush(2000);
      expect(h.digests).toHaveLength(1);
      authorize.mockClear();
      for (const actor of [{ ...principal, verified: false }, { ...principal, isBot: true },
        { ...principal, actorId: "stranger" }]) {
        expect(await h.inbox.report({ ...read, principal: actor })).toBeUndefined();
      }
      expect(authorize).not.toHaveBeenCalled();
      revokeDuringCheck = true;
      expect(await h.inbox.report(read)).toBeUndefined();
      expect(await h.inbox.report(read)).toBeUndefined();
      expect(authorize).toHaveBeenCalledOnce();
      member = true;
      revokeDuringCheck = false;
      const artifacts = vi.spyOn(h.store, "listArtifactsByTask").mockReturnValue([]);
      expect(await h.inbox.report(read)).toBeUndefined();
      artifacts.mockRestore();
      expect(await h.inbox.report(read)).toMatchObject({ state: "sent", conclusion: report("task0") });
      await h.flush(2000);
      expect(await h.inbox.report(read)).toBeUndefined();
    } finally { await h.close(); }
    expect(await h.inbox.report(read)).toBeUndefined();
  });

  it("never downgrades a held result or an existing intake when the opt-ins disappear", async () => {
    const tmp = createTempDbPath(), time = clock();
    const db = tmp.dbPath;
    try {
      const options = { durableIntake: { ttlMs: 60000, isMember: () => true } };
      const first = await open({ db, time, attention: { decide: () => "hold" }, options });
      let id: string;
      try {
        [id] = await first.run("A");
        await first.flush(3000);
      } finally { await first.close(); }
      const assess = vi.fn(() => ({ decision: "accept" as const, summary: "Read", scope: "books" }));
      const second = await open({ db, time, options: { attention: undefined, assessor: { name: "test", assess } } });
      try {
        await second.flush();
        expect((await second.request("task0")).taskId).toBeUndefined();
        expect(assess).not.toHaveBeenCalled();
        expect(second.direct).toEqual([]);
      } finally { await second.close(); }
      const restored = await open({ db, time, options });
      try {
        expect(restored.digests).toMatchObject([{ items: [{ taskId: id }] }]);
        expect(restored.direct).toEqual([]);
      } finally { await restored.close(); }
    } finally { tmp.cleanup(); }
  });

  it("leaves a lost question receipt uncertain after three reads and never repeats the prompt", async () => {
    const deliver = vi.fn(() => "unknown" as const);
    const receipt = vi.fn(() => "unknown" as const);
    const h = await open({ options: { deliver, receipt } });
    try {
      await h.run("A");
      await h.request("ask");
      await waitUntil(() => deliver.mock.calls.length === 1);
      await h.flush();
      for (const ms of [5000, 30000, 60000, 60000]) await h.flush(ms);
      expect(deliver).toHaveBeenCalledOnce();
      expect(deliver).toHaveBeenCalledWith(expect.objectContaining({ kind: "needs_input", prompt: "Which shelf?" }));
      expect(receipt).toHaveBeenCalledTimes(3);
      expect(h.digests).toHaveLength(1);
    } finally { await h.close(); }
  });
});
