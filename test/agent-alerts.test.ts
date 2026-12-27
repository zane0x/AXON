import Database from "better-sqlite3";
import { describe, expect, it, onTestFinished, vi } from "vitest";
import { HttpWsServer, PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import { defineSuperAgentHost, defineSuperAgentWorker, type AgentAlertAction, type AgentAlerts, type AgentDigest,
  type AgentInbox, type AgentJob, type AgentReceive, type ReturnChannel, type ReturnReceipt,
  type SuperAgentHostOptions } from "../src/sdk/index.js";
import { createTempDbPath, waitUntil } from "./helpers.js";

const principal = { actorId: "reader", verified: true };
const room = { principal, conversationRef: "desk" };
const feed = "library", key = "book-7", prompt = "Tell you when it is available?", notice = "Blue is available.";
const loan = { available: false, branch: "East" }, available = { available: true, branch: "East" };
const proposal = { key, revision: 1, value: loan, when: available, prompt, notice };

function fixture() {
  const tmp = createTempDbPath(), deliveries: AgentDigest[] = [];
  let close: (() => Promise<void>) | undefined;
  onTestFinished(async () => { await close?.(); tmp.cleanup(); });
  let ms = Date.parse("2026-01-01T00:00:00Z");
  const now = () => new Date(ms += 10).toISOString();
  const fact = (eventId: string, revision: number, value = available) =>
    ({ feed, key, eventId, revision, value, occurredAt: now() });
  const gate = { member: true, consent: true, scopes: ["books"], policy: "p1", busy: false, silent: false,
    initial: "sent" as ReturnReceipt, reminder: "sent" as ReturnReceipt, proof: "unknown" as ReturnReceipt };
  const receipt = vi.fn((_digest: AgentDigest) => gate.proof);
  const offer = vi.fn<AgentAlerts["offer"]>(() => proposal);
  const current = vi.fn<AgentAlerts["current"]>(() => gate.consent);
  const verify = vi.fn<AgentAlerts["verify"]>(() => true);
  const authorize = vi.fn<ReturnChannel["authorize"]>(() => true);
  const direct = vi.fn<ReturnChannel["deliver"]>(() => "sent");
  const propose = vi.fn(() => ({ kind: "delegate" as const, scope: "books", summary: "Check a title" }));
  const execute = vi.fn(() => "On loan");
  const accept = vi.fn((job: AgentJob, text: string) => job.request === "Is Blue available?" && text === "On loan");

  function settings(start: SuperAgentHostOptions["source"]["start"] = () => {}) {
    return {
      name: "catalog", ownership: "router", execution: { revision: "v1" }, memory: {},
      source: { kind: "library", instanceId: "shop", eventSource: "chat", principalId: "reader", selfActorId: "bot",
        revision: "s1", start },
      durableIntake: { ttlMs: 600_000, isMember: () => gate.member },
      readPolicy: () => ({ revision: gate.policy, sourceEnabled: true, principalAuthorized: true, allowedScopes: gate.scopes }),
      conversation: { name: "desk", questions: {}, replies: {}, propose, authorize: () => true, deliver: () => "sent" },
      attention: { windowMs: 1000, maxChars: 200, decide: () => gate.silent ? "silent" : gate.busy ? "hold" : "interrupt", receipt,
        deliver(digest) { deliveries.push(digest); return digest.reminder ? gate.reminder : gate.initial; } },
      alerts: { revision: "alerts-v1", feed, ttlMs: 90_000, offer, current, verify },
      verify: accept, authorize, deliver: direct,
    } satisfies SuperAgentHostOptions;
  }

  async function boot(connect = false) {
    await close?.();
    let receive!: AgentReceive, inbox!: AgentInbox;
    const host = defineSuperAgentHost(settings((fn, access) => { receive = fn; inbox = access!; }));
    const store = new SqliteStore(tmp.dbPath), plugins = new PluginRegistry();
    await plugins.use(host.plugin);
    const workerId = "reader", authToken = "fixture";
    const router = new RouterService({ store, plugins, allowedWorkers: [workerId],
      returnChannels: host.channels, now: () => new Date(ms) });
    const server = new HttpWsServer({ router, host: "127.0.0.1", port: 0, authToken });
    const { url } = await server.start();
    const worker = defineSuperAgentWorker({ name: "catalog", scope: "books", revision: "v1", memory: {}, execute,
      planner: () => ({ goal: "Availability", steps: ["Read"] }) })({ workerId, routerUrl: url, authToken, autoReconnect: false });
    close = async () => { await worker.stop(); await server.stop(); store.close(); };
    if (connect) await worker.connect();
    const flush = async (delay = 0) => { ms += delay; await router.flushPendingNotifications(); };
    return { store, receive, flush, alerts: inbox.alerts! };
  }

  async function ask() {
    const s = await boot(true);
    const original = { ...room, id: "request", occurredAt: now(), kind: "request" as const, text: "Is Blue available?" };
    const { taskId } = await s.receive(original);
    await waitUntil(() => s.store.getTask(taskId!)?.status === "COMPLETED");
    await s.flush(1000);
    expect(deliveries).toHaveLength(1);
    return { ...s, original, digest: deliveries[0] };
  }

  async function start(confirm = true) {
    const s = await ask();
    const [item] = s.digest.items, [button] = s.digest.offers!;
    expect(button).toEqual({ item: item.deliveryId, prompt, expiresAt: expect.any(String), offerId: expect.any(String) });
    const action = (kind: "confirm" | "revoke", id: string = kind): AgentAlertAction =>
      ({ ...room, kind, id, occurredAt: now(), offerId: button.offerId });
    const confirmation = action("confirm");
    if (confirm) expect(await s.alerts.respond(confirmation)).toBe(true);
    return { ...s, action, confirmation, item, button };
  }
  return { ask, start, boot, settings, dbPath: tmp.dbPath, fact, gate, deliveries, verify, authorize,
    direct, receipt, offer, current, propose, execute, accept };
}

describe("one private availability alert", () => {
  it("rejects unsupported configurations instead of dropping the policy", () => {
    const host = fixture().settings();
    for (const patch of [{ memory: undefined }, { ownership: undefined }, { attention: undefined },
      { alerts: { ...host.alerts, feed: "" } }, { alerts: { ...host.alerts, ttlMs: 0 } }]) {
      expect(() => defineSuperAgentHost({ ...host, ...patch })).toThrow();
    }
    const { name, ownership, memory, execution, verify } = host;
    const surface = { ...host, attention: undefined };
    expect(() => defineSuperAgentHost({ name, ownership, memory, execution, verify,
      sources: [surface, surface] })).toThrow(/single private source/);
  });

  it("checks confirmation ownership and filters idle, unrelated, repeated and stale facts before verification", async () => {
    const h = fixture(), s = await h.start(false);
    const early = h.fact("before", 2);
    await s.alerts.publish(early);
    for (const bad of [{ offerId: "guess" }, { conversationRef: "elsewhere" }, { id: s.original.id },
      { principal: { ...principal, verified: false } }, { principal: { ...principal, isBot: true } },
      { principal: { ...principal, actorId: "other" } }, { occurredAt: "2025-12-31T23:59:59Z" }]) {
      expect(await s.alerts.respond({ ...s.confirmation, ...bad })).toBe(false);
    }
    await s.alerts.publish(h.fact("unconfirmed", 3));
    expect(h.verify).not.toHaveBeenCalled();
    const action = s.action("confirm", "yes");
    expect(await s.alerts.respond(action)).toBe(true);
    expect(await s.alerts.respond(action)).toBe(true);
    expect(await s.receive({ ...s.original, id: action.id })).toMatchObject({ disposition: "withheld" });
    expect(await s.alerts.respond({ ...action, kind: "revoke" })).toBe(false);
    expect(await s.alerts.respond({ ...action, offerId: "other" })).toBe(false);
    expect(await s.alerts.respond({ ...action, principal: { ...principal, actorId: "other" } })).toBe(false);
    await s.flush(10_000);
    h.current.mockClear();
    const late = h.fact("late", 117);
    await s.alerts.publish(early);
    for (let i = 2; i <= 101; i++) await s.alerts.publish(h.fact("same-" + i, i, { branch: "East", available: false }));
    await s.alerts.publish(late);
    await s.alerts.publish({ ...h.fact("bad-clock", 118), occurredAt: "2026-01-01T00:01:12+56:00" });
    await s.alerts.publish({ ...h.fact("future", 119), occurredAt: "2026-01-02T00:00:00Z" });
    await s.alerts.publish({ ...h.fact("foreign", 115), feed: "other" });
    await s.alerts.publish({ ...h.fact("other", 116), key: "book-8" });
    await s.alerts.publish(h.fact("stale", 99));
    await s.alerts.publish(h.fact("same-2", 119));
    expect(h.current).not.toHaveBeenCalled();
    expect(h.verify).not.toHaveBeenCalled();
    expect(h.deliveries).toHaveLength(1);
    const change = h.fact("available", 120);
    await Promise.all([s.alerts.publish(change), s.alerts.publish(change)]);
    await s.flush(1000);
    expect(h.verify).toHaveBeenCalledWith(expect.objectContaining({ feed, key, target: s.item, scope: "books",
      confirmationId: action.id, eventId: change.eventId, value: available, revision: 120, expiresAt: s.button.expiresAt }),
      expect.any(AbortSignal));
    expect(h.deliveries[1]).toMatchObject({ reminder: true, summary: notice, items: [],
      source: "chat", principalId: "reader", conversationRef: "desk" });
    expect(h.deliveries[1].deliveryId).not.toBe(s.digest.deliveryId);
    const next = await h.boot();
    for (const event of [change, h.fact("again", 121, loan), h.fact("new", 122)]) await next.alerts.publish(event);
    await next.flush(1000);
    for (const fn of [h.offer, h.propose, h.execute, h.accept, h.verify]) expect(fn).toHaveBeenCalledOnce();
    expect(h.deliveries).toHaveLength(2);
    expect(h.direct).not.toHaveBeenCalled();
    expect(next.store.listTasks()).toHaveLength(1);
  });

  it.each([true, false])("verifies only the freshest matching revision held for delivery (restart=%s)", async restart => {
    const h = fixture(), s = await h.start();
    h.gate.busy = true;
    await s.alerts.publish(h.fact("ready", 3));
    const grants = h.current.mock.calls.length;
    await s.alerts.publish(h.fact("same", 4));
    await s.alerts.publish(h.fact("late", 2));
    expect(h.current).toHaveBeenCalledTimes(grants);
    expect(h.verify).not.toHaveBeenCalled();
    const next = restart ? await h.boot() : s;
    h.verify.mockImplementation(change => change.revision === 4 && change.eventId === "same");
    h.gate.busy = false;
    h.gate.reminder = "unknown";
    await next.flush(2000);
    expect(h.deliveries).toHaveLength(2);
    const reminder = h.deliveries[1];
    await next.alerts.publish(h.fact("unconfirmed", 5));
    h.gate.proof = "sent";
    await next.flush();
    expect(h.receipt).toHaveBeenCalledWith(reminder);
    expect(h.verify).toHaveBeenCalledOnce();
    expect(h.deliveries).toHaveLength(2);
  });

  it("pins the new revision if the reader becomes busy again during verification", async () => {
    const h = fixture(), s = await h.start();
    h.gate.busy = true;
    await s.alerts.publish(h.fact("available", 3));
    let finish!: (ok: boolean) => void;
    h.verify.mockImplementation(change => change.revision === 4)
      .mockReturnValueOnce(new Promise<boolean>(resolve => { finish = resolve; }));
    h.gate.busy = false;
    const delivery = s.flush(2000);
    try {
      await waitUntil(() => h.verify.mock.calls.length === 1);
      h.gate.busy = true;
      await s.alerts.publish(h.fact("same", 4));
    } finally { finish(true); await delivery; }
    expect(h.deliveries).toHaveLength(1);
    const next = await h.boot();
    h.gate.busy = false;
    await next.flush();
    expect(h.verify.mock.calls.map(([change]) => change.revision)).toEqual([3, 4]);
    expect(h.deliveries).toHaveLength(2);
  });

  it("holds a change across restart and reconciles the same uncertain notice without resending", async () => {
    const h = fixture(), first = await h.start();
    h.gate.busy = true;
    await first.alerts.publish(h.fact("ready", 2));
    expect(h.verify).not.toHaveBeenCalled();
    const next = await h.boot();
    await next.flush(10_000);
    expect(h.deliveries).toHaveLength(1);
    h.gate.busy = false;
    h.gate.reminder = "unknown";
    await next.flush();
    const reminder = h.deliveries[1];
    expect(reminder).toMatchObject({ reminder: true, summary: notice, conversationRef: "desk" });
    const last = await h.boot();
    await last.flush();
    expect(h.receipt).toHaveBeenCalledWith(reminder);
    h.gate.proof = "sent";
    await last.flush(5000);
    await last.flush(30_000);
    await last.alerts.publish(h.fact("later", 3));
    expect(h.receipt).toHaveBeenCalledTimes(2);
    expect(h.deliveries).toHaveLength(2);
    expect(h.verify).toHaveBeenCalledOnce();
    expect(h.execute).toHaveBeenCalledOnce();
  });

  it("requires proof of the original delivery and reconciles the exact offer without recomputing it", async () => {
    const h = fixture();
    h.gate.initial = "unknown";
    const s = await h.start(false);
    expect(await s.alerts.respond(s.confirmation)).toBe(false);
    await s.alerts.publish(h.fact("ready", 2));
    expect(h.verify).not.toHaveBeenCalled();
    const next = await h.boot();
    await next.flush();
    expect(h.receipt).toHaveBeenCalledWith(s.digest);
    h.gate.proof = "sent";
    await next.flush(5000);
    expect(await next.alerts.respond(s.action("confirm", "after-proof"))).toBe(true);
    expect(h.offer).toHaveBeenCalledOnce();
    expect(h.deliveries).toEqual([s.digest]);
    await next.alerts.publish(h.fact("confirmed", 3));
    await next.flush(999);
    expect(h.deliveries).toHaveLength(1);
    await next.flush(1);
    expect(h.deliveries[1]).toMatchObject({ reminder: true, summary: notice });
  });

  it("replaces an expired offer only if its original digest provably never arrived", async () => {
    const h = fixture();
    h.gate.initial = "unknown";
    const s = await h.start(false);
    h.gate.busy = true;
    await s.flush(90_000);
    await s.alerts.publish(h.fact("expired", 2));
    h.gate.busy = false;
    h.gate.initial = "sent";
    h.gate.proof = "not_sent";
    await s.flush();
    await s.flush();
    const replacement = h.deliveries[1].offers![0];
    expect(replacement.offerId).not.toBe(s.button.offerId);
    expect(await s.alerts.respond(s.action("confirm"))).toBe(false);
    expect(await s.alerts.respond({ ...s.action("confirm"), offerId: replacement.offerId })).toBe(true);
    expect(h.verify).not.toHaveBeenCalled();
  });

  it.each(["consent", "membership", "expiry", "silence"])("checks %s before running the verifier", async reason => {
    const h = fixture(), s = await h.start();
    if (reason === "consent") h.gate.consent = false;
    if (reason === "membership") h.gate.member = false;
    if (reason === "expiry") await s.flush(90_000);
    if (reason === "silence") h.gate.silent = true;
    await s.alerts.publish(h.fact("ready", 2));
    expect(h.verify).not.toHaveBeenCalled();
    expect(h.deliveries).toHaveLength(1);
  });

  it.each(["confirmation.id", "change.eventId", "rule.proposal.notice", "noticeId"])(
    "does not send a held notice with a changed %s", async field => {
      const h = fixture(), s = await h.start();
      h.gate.busy = true;
      await s.alerts.publish(h.fact("ready", 2));
      expect(h.verify).not.toHaveBeenCalled();
      const db = new Database(h.dbPath);
      try {
        expect(db.prepare("UPDATE agent_alerts SET body = json_set(body, ?, 'other') WHERE state = 'ready'")
          .run("$." + field).changes).toBe(1);
      } finally { db.close(); }
      h.gate.busy = false;
      await (await h.boot()).flush(1000);
      expect(h.deliveries).toHaveLength(1);
    });

  it("releases a single reservation only on definitive non-delivery and preserves its ID", async () => {
    const h = fixture(), s = await h.start();
    h.gate.reminder = "unknown";
    await s.alerts.publish(h.fact("ready", 2));
    await s.flush(1000);
    const reminder = h.deliveries[1];
    h.gate.proof = "not_sent";
    await s.flush();
    expect(h.receipt).toHaveBeenCalledWith(reminder);
    expect(h.deliveries).toHaveLength(2);
    h.gate.reminder = "sent";
    await s.flush();
    await s.flush();
    expect(h.deliveries.slice(1)).toEqual([reminder, reminder]);
    expect(h.verify).toHaveBeenCalledTimes(2); // Each actual send requires a current fact.
    expect(await s.alerts.respond(s.action("revoke"))).toBe(false);
  });

  it("keeps an independently rejected change out of delivery even on replay", async () => {
    const h = fixture(), s = await h.start();
    h.verify.mockReturnValueOnce(false);
    const change = h.fact("ready", 2);
    await s.alerts.publish(change);
    await s.flush(1000);
    const next = await h.boot();
    await next.alerts.publish(change);
    await next.flush(1000);
    expect(h.verify).toHaveBeenCalledOnce();
    expect(h.deliveries).toHaveLength(1);
  });

  it("withholds a held change when the authoritative copy changed without another event", async () => {
    const h = fixture(), s = await h.start();
    h.gate.busy = true;
    await s.alerts.publish(h.fact("available", 2));
    await s.flush(2000);
    expect(h.verify).not.toHaveBeenCalled();
    const next = await h.boot();
    h.verify.mockReturnValue(false);
    h.gate.busy = false;
    await next.flush();
    await next.flush(5000);
    expect(h.verify).toHaveBeenCalledOnce();
    expect(h.deliveries).toHaveLength(1);
    expect(h.receipt).not.toHaveBeenCalled();
  });

  it("allows revocation while independent verification is unresolved", async () => {
    const h = fixture(), s = await h.start();
    let finish!: (ok: boolean) => void;
    h.verify.mockReturnValueOnce(new Promise<boolean>(resolve => { finish = resolve; }));
    await s.alerts.publish(h.fact("ready", 2));
    const pending = s.flush(1000);
    await waitUntil(() => h.verify.mock.calls.length === 1);
    try { expect(await s.alerts.respond(s.action("revoke"))).toBe(true); }
    finally { finish(true); await pending; }
    const next = await h.boot();
    expect(await next.alerts.respond(s.confirmation)).toBe(false);
    await next.flush(1000);
    expect(h.deliveries).toHaveLength(1);
  });

  it("rechecks revocation after asynchronous authorization at disclosure", async () => {
    const h = fixture(), s = await h.start();
    h.gate.busy = true;
    await s.alerts.publish(h.fact("ready", 2));
    let finish!: (ok: boolean) => void;
    h.authorize.mockClear().mockReturnValueOnce(new Promise<boolean>(resolve => { finish = resolve; }));
    h.gate.busy = false;
    const sending = s.flush(1000);
    try {
      await waitUntil(() => h.authorize.mock.calls.length > 0);
      expect(await s.alerts.respond(s.action("revoke"))).toBe(true);
    } finally { finish(true); await sending; }
    await s.flush();
    expect(h.verify).not.toHaveBeenCalled();
    expect(h.deliveries).toHaveLength(1);
  });

  it.each(["consent", "membership", "policy", "scope", "expiry", "return to loan"])(
    "discards an ineligible held notice (%s)", async reason => {
      const h = fixture(), s = await h.start();
      h.gate.busy = true;
      await s.alerts.publish(h.fact("ready", 2));
      expect(h.verify).not.toHaveBeenCalled();
      if (reason === "consent") h.gate.consent = false;
      if (reason === "membership") h.gate.member = false;
      if (reason === "policy") h.gate.policy = "p2";
      if (reason === "scope") h.gate.scopes = ["other"];
      if (reason === "expiry") await s.flush(90_000);
      if (reason === "return to loan") await s.alerts.publish(h.fact("loan", 3, loan));
      h.gate.busy = false;
      await s.flush(1000);
      Object.assign(h.gate, { consent: true, member: true, policy: "p1", scopes: ["books"] });
      await s.alerts.publish(h.fact("later", 4));
      await s.flush(1000);
      expect(h.deliveries).toHaveLength(1);
      expect(h.verify).not.toHaveBeenCalled();
    });

  it.each(["declined", "invalid"])("keeps the requested answer when the suggestion is %s", async kind => {
    const h = fixture();
    h.offer.mockReturnValueOnce(kind === "declined" ? false : { ...proposal, revision: 0 });
    const s = await h.ask();
    expect(s.digest.offers ?? []).toEqual([]);
    expect(s.digest.summary).toContain("On loan");
    await s.alerts.publish(h.fact("ready", 2));
    expect(h.verify).not.toHaveBeenCalled();
  });
});
