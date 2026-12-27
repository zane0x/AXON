import Database from "better-sqlite3";
import { describe, expect, it, onTestFinished, vi } from "vitest";
import { HttpWsServer, PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import { defineSuperAgentHost, defineSuperAgentWorker, selectDigestItem, type AgentAction, type AgentDigest,
  type AgentInbox, type AgentJob, type AgentReceive, type ReturnChannel, type ReturnReceipt } from "../src/sdk/index.js";
import { createTempDbPath, waitUntil } from "./helpers.js";

const principal = { actorId: "reader", verified: true };
const room = { conversationRef: "desk", principal };
const denied = { disposition: "denied", reason: "no_current_authority" };

function fixture() {
  const tmp = createTempDbPath(), deliveries: AgentDigest[] = [];
  let close: (() => Promise<void>) | undefined;
  onTestFinished(async () => { await close?.(); tmp.cleanup(); });
  let ms = Date.parse("2026-01-01T00:00:00Z");
  const identity = (id: string) => ({ ...room, id, occurredAt: new Date(ms += 10).toISOString() });
  const revise = (id: string, parent: AgentDigest, index = 0) => ({ ...identity(id), kind: "revise" as const,
    text: "When does it close?", ...selectDigestItem(parent, parent.items[index]) });
  const gate = { member: true, enabled: true, authorized: true, revoked: false, revision: "p1", scopes: ["books"],
    mode: "interrupt" as "interrupt" | "hold" | "silent", deliver: "sent" as ReturnReceipt, proof: "unknown" as ReturnReceipt };
  const authorize = vi.fn<ReturnChannel["authorize"]>(() => true);
  const direct = vi.fn<ReturnChannel["deliver"]>(() => "sent");
  const receipt = vi.fn((_digest: AgentDigest) => gate.proof);
  const propose = vi.fn(() => ({ kind: "delegate" as const, scope: "books", summary: "Check opening hours" }));
  const approve = vi.fn(() => true);
  const execute = vi.fn((job: AgentJob) => "Hours for " + job.request);
  const verify = vi.fn((job: AgentJob, text: string) => text === "Hours for " + job.input);

  async function boot(connect = true) {
    await close?.();
    let receive!: AgentReceive, inbox!: AgentInbox;
    const host = defineSuperAgentHost({
      name: "catalog", ownership: "router", execution: { revision: "v1" }, memory: {}, successor: { approve },
      source: { kind: "library", instanceId: "shop", principalId: "reader", selfActorId: "bot",
        revision: "s1", start(fn, access) { receive = fn; inbox = access!; } },
      durableIntake: { ttlMs: 60_000, isMember: () => gate.member },
      readPolicy: () => ({ revision: gate.revision, sourceEnabled: gate.enabled, principalAuthorized: gate.authorized,
        revoked: gate.revoked, allowedScopes: gate.scopes }),
      conversation: { name: "desk", questions: {}, replies: {}, propose, authorize: () => true, deliver: () => "sent" },
      attention: { windowMs: 1000, maxChars: 128, decide: () => gate.mode, receipt,
        deliver(digest) { deliveries.push(digest); return gate.deliver; } },
      verify, authorize, deliver: direct,
    });
    const store = new SqliteStore(tmp.dbPath), plugins = new PluginRegistry();
    await plugins.use(host.plugin);
    const workerId = "reader", authToken = "fixture";
    const router = new RouterService({ store, plugins, allowedWorkers: [workerId],
      returnChannels: host.channels, now: () => new Date(ms) });
    const server = new HttpWsServer({ router, host: "127.0.0.1", port: 0, authToken });
    const { url } = await server.start();
    const worker = defineSuperAgentWorker({ name: "catalog", scope: "books", revision: "v1", memory: {}, execute,
      planner: () => ({ goal: "Hours", steps: ["Read"] }) })({ workerId, routerUrl: url, authToken, autoReconnect: false });
    close = async () => { await worker.stop(); await server.stop(); store.close(); };
    if (connect) await worker.connect();

    async function flush(delay = 1000) { ms += delay; await router.flushPendingNotifications(); }
    async function complete(input: Parameters<AgentReceive>[0]) {
      const receipt = await receive(input);
      expect(receipt).toMatchObject({ disposition: "accepted", stage: "routed" });
      await waitUntil(() => store.getTask(receipt.taskId!)?.status === "COMPLETED");
      return receipt.taskId!;
    }
    const request = (id: string) => complete({ ...identity(id), kind: "request", text: "Open " + id });
    async function batch(...names: string[]) {
      const before = deliveries.length;
      for (const name of names) await request(name);
      await flush();
      expect(deliveries).toHaveLength(before + 1);
      expect(deliveries[before].items).toHaveLength(names.length);
      return deliveries[before];
    }
    return { receive, inbox, batch, request, complete, flush, store, worker };
  }
  function change(sql: string, id: string) {
    const db = new Database(tmp.dbPath);
    try { expect(db.prepare(sql).run(id).changes).toBe(1); }
    finally { db.close(); }
  }
  return { boot, revise, change, gate, authorize, direct, receipt, propose, approve, execute, verify, deliveries };
}

describe("private digest selections", () => {
  it("withholds bare quotes, missing or mismatched items and unsent reports without identifying the item", async () => {
    const h = fixture(), s = await h.boot();
    const solo = await s.batch("North"), pair = await s.batch("East", "West");
    h.gate.mode = "hold";
    const taskId = await s.request("Held");
    await s.flush();
    const held = await s.inbox.report({ ...room, taskId });
    expect(held?.state).toBe("ready");
    expect(() => selectDigestItem(pair, solo.items[0])).toThrow();
    const { item, ...bare } = h.revise("try", pair);
    h.authorize.mockClear();
    expect(await s.receive({ ...bare, item: "absent" })).toEqual(denied);
    for (const candidate of [
      bare, { ...bare, inReplyTo: solo.deliveryId }, { ...bare, inReplyTo: item },
      { ...bare, item: solo.items[0].deliveryId }, { ...bare, inReplyTo: solo.deliveryId, item },
      { ...bare, item: held!.deliveryId }, { ...bare, inReplyTo: held!.deliveryId },
      { ...bare, item: pair.items[0].taskId }, { ...bare, item: "West" }, { ...bare, item, conversationRef: "other" },
      { ...bare, item, principal: { ...principal, actorId: "other" } },
      { ...bare, item, principal: { ...principal, verified: false } }, { ...bare, item, principal: { ...principal, isBot: true } },
    ]) {
      expect(await s.receive(candidate)).toEqual(denied);
      expect(await s.inbox.lookup(candidate)).toEqual(denied);
    }
    expect(await s.receive({ ...bare, item, previous: [] } as AgentAction)).toEqual(denied);
    expect(s.store.listTasks()).toHaveLength(4);
    expect(h.authorize).not.toHaveBeenCalled();
    expect(h.approve).not.toHaveBeenCalled();
    expect(h.propose).toHaveBeenCalledTimes(4);
    expect(h.direct).not.toHaveBeenCalled();
  });

  it("requires the pair for a singleton and binds replay to the exact action", async () => {
    const h = fixture(), s = await h.boot();
    const solo = await s.batch("North");
    const selected = h.revise("pick", solo);
    const { item, ...bare } = selected;
    expect(await s.receive(bare)).toEqual(denied);
    expect(await s.receive({ ...bare, inReplyTo: item })).toEqual(denied);
    const taskId = await s.complete(selected);
    for (const submit of [s.inbox.lookup, s.receive]) {
      expect(await submit(selected)).toMatchObject({ disposition: "duplicate", taskId });
      expect(await submit({ ...selected, text: "Change the request" })).toEqual(denied);
      expect(await submit(bare)).toEqual(denied);
    }
    expect(h.approve).toHaveBeenCalledOnce();
    expect(h.verify).toHaveBeenCalledTimes(2);
  });

  it("rechecks live scope, membership, policy, authorization and the original TTL before approval", async () => {
    const h = fixture(), s = await h.boot();
    const pair = await s.batch("East", "West");
    let n = 0;
    const attempt = async () => expect(await s.receive(h.revise("try-" + ++n, pair))).toEqual(denied);
    h.authorize.mockClear();
    for (const change of [{ enabled: false }, { member: false }, { authorized: false }, { revoked: true },
      { revision: "p2" }, { scopes: ["other"] }, { mode: "silent" }]) {
      const saved = { ...h.gate };
      Object.assign(h.gate, change);
      await attempt();
      Object.assign(h.gate, saved);
    }
    expect(h.authorize).not.toHaveBeenCalled();
    h.authorize.mockResolvedValueOnce(false).mockImplementationOnce(async () => {
      await Promise.resolve();
      h.gate.member = false;
      return true;
    });
    await attempt();
    await attempt();
    h.gate.member = true;
    expect(h.authorize).toHaveBeenCalledTimes(2);
    expect(h.authorize).toHaveBeenCalledWith(pair.items[0]);
    expect(h.approve).not.toHaveBeenCalled();
    h.approve.mockReturnValueOnce(false);
    await attempt();
    await s.flush(60_000);
    await attempt();
    expect(h.approve).toHaveBeenCalledOnce();
    expect(s.store.listTasks()).toHaveLength(2);
    expect(h.execute).toHaveBeenCalledTimes(2);
  });

  it("requires a confirmed delivery after receipt loss and never resends the digest", async () => {
    const h = fixture(), first = await h.boot();
    h.gate.deliver = "unknown";
    const pair = await first.batch("East", "West"), action = h.revise("early", pair);
    expect(await first.receive(action)).toEqual(denied);
    const s = await h.boot();
    await s.flush(0);
    expect(h.receipt).toHaveBeenCalledWith(pair);
    expect(await s.inbox.lookup(action)).toEqual(denied);
    expect(await s.receive(action)).toEqual(denied);
    expect(h.approve).not.toHaveBeenCalled();
    h.gate.proof = "sent";
    await s.flush(5000);
    expect(h.receipt).toHaveBeenCalledTimes(2);
    expect(await s.receive(action)).toEqual(denied);
    await s.complete(h.revise("fresh", pair));
    expect(h.approve).toHaveBeenCalledOnce();
    expect(h.deliveries).toEqual([pair]);
    expect(h.direct).not.toHaveBeenCalled();
  });

  it("reserves only the winning item when two parallel selections reuse an action ID", async () => {
    const h = fixture(), s = await h.boot();
    const pair = await s.batch("East", "West"), a = h.revise("pick", pair);
    const b = { ...a, ...selectDigestItem(pair, pair.items[1]) };
    const receipts = await Promise.all([s.receive(a), s.receive(b)]);
    expect(receipts.filter(r => r.taskId)).toHaveLength(1);
    expect(receipts).toContainEqual(denied);
    expect(h.approve).toHaveBeenCalledOnce();
    await s.complete(h.revise("other", pair, receipts[0].taskId ? 1 : 0));
    expect(s.store.listTasks()).toHaveLength(4);
  });

  it("never uses a replayed action ID to claim its sibling after restart", async () => {
    const h = fixture(), first = await h.boot();
    const pair = await first.batch("East", "West"), action = h.revise("pick", pair);
    const chosen = await first.complete(action);
    await first.flush();
    const s = await h.boot();
    const other = { ...action, ...selectDigestItem(pair, pair.items[1]) };
    for (const submit of [s.inbox.lookup, s.receive]) {
      expect(await submit(action)).toMatchObject({ disposition: "duplicate", taskId: chosen });
      expect((await submit(other)).taskId).toBeUndefined();
      expect((await submit({ ...action, inReplyTo: "wrong" })).taskId).toBeUndefined();
    }
    expect((await s.receive(h.revise("late", pair))).taskId).toBeUndefined();
    await s.flush();
    expect(h.approve).toHaveBeenCalledOnce();
    expect(h.execute).toHaveBeenCalledTimes(3);
    expect(h.deliveries).toHaveLength(2);
    expect(await s.complete(h.revise("separate", pair, 1))).not.toBe(chosen);
    expect(s.store.listTasks()).toHaveLength(4);
    expect(h.verify).toHaveBeenCalledTimes(4);
  });

  it.each(["summary", "missing sibling", "artifact", "stripped parent"])("rejects changed evidence (%s)", async fault => {
    const h = fixture(), first = await h.boot();
    const pair = await first.batch("East", "West"), [target, sibling] = pair.items;
    const { item, ...bare } = h.revise("pick", pair);
    if (fault === "summary") h.change("UPDATE return_receipts SET digest_summary = 'changed' WHERE notification_id = ?", item);
    if (fault === "missing sibling") h.change("DELETE FROM return_receipts WHERE notification_id = ?", sibling.deliveryId);
    if (fault === "artifact") h.change("UPDATE artifacts SET uri = 'changed' WHERE task_id = ?", target.taskId);
    if (fault === "stripped parent") h.change(
      "UPDATE return_receipts SET digest_id = NULL, digest_summary = NULL WHERE notification_id = ?", item);
    const s = await h.boot();
    expect(await s.receive({ ...bare, item })).toEqual(denied);
    expect(await s.receive({ ...bare, inReplyTo: item })).toEqual(denied);
    expect(h.approve).not.toHaveBeenCalled();
    expect(s.store.listTasks()).toHaveLength(2);
  });

  it("checks the parent membership again when dispatching approved work", async () => {
    const h = fixture(), first = await h.boot();
    const pair = await first.batch("East", "West");
    const s = await h.boot(false);
    const id = (await s.receive(h.revise("pick", pair))).taskId!;
    expect(s.store.getTask(id)?.status).toBe("OPEN");
    h.change("DELETE FROM return_receipts WHERE notification_id = ?", pair.items[1].deliveryId);
    await s.worker.connect();
    expect(s.store.listAttemptsByTask(id)).toEqual([]);
    expect(h.execute).toHaveBeenCalledTimes(2);
    expect(h.direct).not.toHaveBeenCalled();
  });
});
