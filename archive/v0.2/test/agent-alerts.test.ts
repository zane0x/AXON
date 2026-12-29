import { spawn, type ChildProcess } from "node:child_process";
import { once } from "node:events";
import fs from "node:fs";
import path from "node:path";
import Database from "better-sqlite3";
import { describe, expect, it, onTestFinished, vi } from "vitest";
import { HttpWsServer, PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import { PrivateAlerts } from "../src/core/router/agent-alerts.js";
import { SqliteAgentAlerts } from "../src/core/store/agent-alerts.js";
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
    direct, receipt, offer, current, propose, execute, accept, nowMs: () => ms,
    shutdown: async () => { await close?.(); close = undefined; } };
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

interface ProcStats {
  authorizeCalls: number;
  currentCalls: number;
  verifyCalls: { eventId: string; revision: number; value: unknown }[];
  deliveries: AgentDigest[];
  receiptCalls: number;
}

function spawnAlertRouter(dbPath: string, config: Record<string, unknown>) {
  const script = path.resolve(process.cwd(), "test/fixtures/alert-router-proc.ts");
  const child: ChildProcess = spawn(process.execPath, [
    "--import", "tsx", script, "--db", dbPath, "--config", JSON.stringify(config),
  ], { stdio: ["ignore", "pipe", "pipe", "ipc"] });
  let stderr = "";
  child.stderr?.on("data", d => { stderr += d.toString(); });
  let seq = 0;
  const ready = new Promise<{ stats: ProcStats; nowMs: number }>((resolve, reject) => {
    const onMsg = (m: Record<string, unknown>) => {
      if (m.type === "ready") { child.off("message", onMsg); resolve(m as { stats: ProcStats; nowMs: number }); }
    };
    child.on("message", onMsg);
    child.once("exit", code => reject(new Error(`alert-router-proc exited early (${code}): ${stderr}`)));
  });
  const waitEvent = (type: string) => new Promise<Record<string, unknown>>((resolve, reject) => {
    const onMsg = (m: Record<string, unknown>) => {
      if (m.type === type) { child.off("message", onMsg); resolve(m); }
    };
    child.on("message", onMsg);
    child.once("exit", code => reject(new Error(`alert-router-proc exited waiting for ${type} (${code}): ${stderr}`)));
  });
  const call = (payload: Record<string, unknown>) => new Promise<Record<string, unknown>>((resolve, reject) => {
    const id = ++seq;
    const onMsg = (m: Record<string, unknown>) => {
      if (m.id === id) { child.off("message", onMsg); m.ok ? resolve(m) : reject(new Error(String(m.error))); }
    };
    child.on("message", onMsg);
    child.send({ id, ...payload });
  });
  let stopping: Promise<void> | undefined;
  const killHard = async () => {
    if (child.exitCode !== null || child.signalCode !== null) return;
    const done = once(child, "exit");
    child.kill("SIGKILL");
    await done;
  };
  const stop = () => stopping ??= (async () => {
    if (child.exitCode !== null || child.signalCode !== null) return;
    if (!child.connected) { await killHard(); return; }
    const exited = once(child, "exit");
    try {
      await Promise.race([
        call({ type: "stop" }),
        exited,
        new Promise<never>((_, reject) => setTimeout(() => reject(new Error("stop timeout")), 2000)),
      ]);
    } catch { await killHard(); }
    await exited;
  })();
  return { child, ready, waitEvent, call, killHard, stop, stderr: () => stderr };
}

function readAlertRow(dbPath: string) {
  const db = new Database(dbPath, { readonly: true });
  try {
    const row = db.prepare("SELECT state, generation, body FROM agent_alerts").get() as
      { state: string; generation: number; body: string } | undefined;
    return row ? { state: row.state, generation: row.generation, body: JSON.parse(row.body) } : undefined;
  } finally { db.close(); }
}

describe("alert admission recovery across Router process replacement", () => {
  it("recovers an admitted alert after SIGKILL at initial authorization without resubmission or worker", async () => {
    const h = fixture();
    await h.start();
    const change = h.fact("avail-2", 2);
    const baseMs = h.nowMs();
    await h.shutdown();

    const p1 = spawnAlertRouter(h.dbPath, { nowMs: baseMs });
    onTestFinished(() => p1.killHard());
    await p1.ready;
    await p1.call({ type: "arm_authorize_barrier" });
    const atBarrier = p1.waitEvent("authorize_barrier");
    await p1.call({ type: "publish", event: change });
    await atBarrier;

    const mid = readAlertRow(h.dbPath)!;
    expect(mid.state).toBe("admitted");
    expect(mid.body.queuedAt).toBeUndefined();
    expect(mid.body.admittedAt).toEqual(expect.any(String));
    const s1 = (await p1.call({ type: "stats" })).stats as ProcStats;
    expect(s1.verifyCalls).toHaveLength(0);
    expect(s1.deliveries).toHaveLength(0);
    await p1.killHard();

    // Fresh OS Router process with NO worker, NO feed polling, NO source resubmission.
    const p2 = spawnAlertRouter(h.dbPath, { nowMs: baseMs + 100 });
    onTestFinished(() => p2.stop());
    await p2.ready;
    const beforeWindow = (await p2.call({ type: "flush", delay: 0 })).stats as ProcStats;
    expect(beforeWindow.verifyCalls).toHaveLength(0);
    expect(beforeWindow.deliveries).toHaveLength(0);
    expect(readAlertRow(h.dbPath)!.state).toBe("ready");

    const afterWindow = (await p2.call({ type: "flush", delay: 1000 })).stats as ProcStats;
    expect(afterWindow.verifyCalls).toEqual([{ eventId: "avail-2", revision: 2, value: available }]);
    expect(afterWindow.deliveries).toHaveLength(1);
    expect(afterWindow.deliveries[0]).toMatchObject({ reminder: true, summary: notice, items: [] });
    expect(readAlertRow(h.dbPath)!.state).toBe("sent");

    // Exact replay and subsequent equal/stale events produce zero extra reads or deliveries.
    await p2.call({ type: "publish_wait", event: change });
    await p2.call({ type: "publish_wait", event: h.fact("stale-1", 1) });
    await p2.call({ type: "publish_wait", event: h.fact("equal-3", 3) });
    const finalStats = (await p2.call({ type: "flush", delay: 5000 })).stats as ProcStats;
    expect(finalStats.verifyCalls).toHaveLength(1);
    expect(finalStats.deliveries).toHaveLength(1);
    await p2.stop();
  });

  it("tracks a newer equal revision arriving while admitted and verifies only the freshest one", async () => {
    const h = fixture();
    await h.start();
    const first = h.fact("avail-2", 2);
    const newer = h.fact("avail-3", 3);
    const stale = h.fact("stale-1", 1);
    const baseMs = h.nowMs();
    await h.shutdown();

    const p1 = spawnAlertRouter(h.dbPath, { nowMs: baseMs });
    onTestFinished(() => p1.killHard());
    await p1.ready;
    await p1.call({ type: "arm_authorize_barrier" });
    const atBarrier = p1.waitEvent("authorize_barrier");
    await p1.call({ type: "publish", event: first });
    await atBarrier;
    // Equal newer revision updates the admitted candidate without invoking a duplicate verify/authorize.
    await p1.call({ type: "publish_wait", event: newer });
    await p1.call({ type: "publish_wait", event: stale });
    const mid = readAlertRow(h.dbPath)!;
    expect(mid.state).toBe("admitted");
    expect(mid.body.change.eventId).toBe("avail-3");
    expect(mid.body.change.revision).toBe(3);
    await p1.killHard();

    const p2 = spawnAlertRouter(h.dbPath, {
      nowMs: baseMs + 100,
      verifyExpectedRevision: 3,
      verifyExpectedEventId: "avail-3",
    });
    onTestFinished(() => p2.stop());
    await p2.ready;
    const stats = (await p2.call({ type: "flush", delay: 1000 })).stats as ProcStats;
    expect(stats.verifyCalls).toEqual([{ eventId: "avail-3", revision: 3, value: available }]);
    expect(stats.deliveries).toHaveLength(1);
    await p2.stop();
  });

  it.each(["consent", "member", "policy", "scopes", "revoke", "expiry"])(
    "closes an admitted alert across replacement when %s no longer permits it", async reason => {
      const h = fixture();
      const s = await h.start();
      const change = h.fact("avail-2", 2);
      const revoke = s.action("revoke", "stop-1");
      const baseMs = h.nowMs();
      await h.shutdown();

      const p1 = spawnAlertRouter(h.dbPath, { nowMs: baseMs });
      onTestFinished(() => p1.killHard());
      await p1.ready;
      await p1.call({ type: "arm_authorize_barrier" });
      const atBarrier = p1.waitEvent("authorize_barrier");
      await p1.call({ type: "publish", event: change });
      await atBarrier;
      if (reason === "revoke") {
        expect((await p1.call({ type: "respond", action: revoke })).result).toBe(true);
      }
      await p1.killHard();

      const p2 = spawnAlertRouter(h.dbPath, {
        nowMs: reason === "expiry" ? baseMs + 95_000 : baseMs + 100,
        consent: reason !== "consent",
        member: reason !== "member",
        policy: reason === "policy" ? "p2" : "p1",
        scopes: reason === "scopes" ? ["other"] : ["books"],
      });
      onTestFinished(() => p2.stop());
      await p2.ready;
      const stats = (await p2.call({ type: "flush", delay: 1000 })).stats as ProcStats;
      expect(stats.verifyCalls).toHaveLength(0);
      expect(stats.deliveries).toHaveLength(0);
      expect(readAlertRow(h.dbPath)!.state).toBe("closed");
      await p2.stop();
    });

  it("preserves busy hold across replacement after an interrupted initial authorization", async () => {
    const h = fixture();
    await h.start();
    const change = h.fact("avail-2", 2);
    const baseMs = h.nowMs();
    await h.shutdown();

    const p1 = spawnAlertRouter(h.dbPath, { nowMs: baseMs, busy: true });
    onTestFinished(() => p1.killHard());
    await p1.ready;
    await p1.call({ type: "arm_authorize_barrier" });
    const atBarrier = p1.waitEvent("authorize_barrier");
    await p1.call({ type: "publish", event: change });
    await atBarrier;
    await p1.killHard();

    const p2 = spawnAlertRouter(h.dbPath, { nowMs: baseMs + 100, busy: true });
    onTestFinished(() => p2.stop());
    await p2.ready;
    const held = (await p2.call({ type: "flush", delay: 5000 })).stats as ProcStats;
    expect(held.verifyCalls).toHaveLength(0);
    expect(held.deliveries).toHaveLength(0);
    expect(readAlertRow(h.dbPath)!.state).toBe("ready");

    await p2.call({ type: "set_gate", patch: { busy: false } });
    const sent = (await p2.call({ type: "flush", delay: 0 })).stats as ProcStats;
    expect(sent.verifyCalls).toHaveLength(1);
    expect(sent.deliveries).toHaveLength(1);
    await p2.stop();
  });

  it("stays fail-closed when interrupted during independent verification (checking)", async () => {
    const h = fixture();
    await h.start();
    const change = h.fact("avail-2", 2);
    const baseMs = h.nowMs();
    await h.shutdown();

    const p1 = spawnAlertRouter(h.dbPath, { nowMs: baseMs });
    onTestFinished(() => p1.killHard());
    await p1.ready;
    await p1.call({ type: "publish_wait", event: change });
    await p1.call({ type: "arm_verify_barrier" });
    const atVerify = p1.waitEvent("verify_barrier");
    void p1.call({ type: "flush", delay: 1000 });
    await atVerify;
    expect(readAlertRow(h.dbPath)!.state).toBe("checking");
    await p1.killHard();

    const p2 = spawnAlertRouter(h.dbPath, { nowMs: baseMs + 2000 });
    onTestFinished(() => p2.stop());
    await p2.ready;
    const stats = (await p2.call({ type: "flush", delay: 5000 })).stats as ProcStats;
    expect(stats.verifyCalls).toHaveLength(0);
    expect(stats.deliveries).toHaveLength(0);
    expect(readAlertRow(h.dbPath)!.state).toBe("checking");
    await p2.stop();
  });

  it.each([
    "noticeId",
    "change-future-mismatch",
    "change-not-a-time",
    "negative-revision",
    "change-after-now",
    "missing-claim",
  ] as const)("closes a tampered/malformed admitted row (%s) without authorizing, verifying or delivering", async variant => {
    const h = fixture();
    await h.start();
    const change = h.fact("avail-2", 2);
    const baseMs = h.nowMs();
    await h.shutdown();

    const p1 = spawnAlertRouter(h.dbPath, { nowMs: baseMs });
    onTestFinished(() => p1.killHard());
    await p1.ready;
    await p1.call({ type: "arm_authorize_barrier" });
    const atBarrier = p1.waitEvent("authorize_barrier");
    await p1.call({ type: "publish", event: change });
    await atBarrier;
    await p1.killHard();

    const db = new Database(h.dbPath);
    try {
      if (variant === "noticeId") {
        expect(db.prepare("UPDATE agent_alerts SET body = json_set(body, '$.noticeId', 'tampered') WHERE state = 'admitted'")
          .run().changes).toBe(1);
      } else if (variant === "change-future-mismatch") {
        expect(db.prepare("UPDATE agent_alerts SET body = json_set(body, '$.change.occurredAt', '2099-01-01T00:00:00Z') WHERE state = 'admitted'")
          .run().changes).toBe(1);
      } else if (variant === "change-not-a-time") {
        expect(db.prepare("UPDATE agent_alerts SET body = json_set(body, '$.change.occurredAt', 'not-a-time') WHERE state = 'admitted'")
          .run().changes).toBe(1);
      } else if (variant === "negative-revision") {
        expect(db.prepare("UPDATE agent_alerts SET body = json_set(body, '$.revision', -1, '$.change.revision', -1) WHERE state = 'admitted'")
          .run().changes).toBe(1);
      } else if (variant === "change-after-now") {
        const later = new Date(baseMs + 5000).toISOString();
        expect(db.prepare("UPDATE agent_alerts SET body = json_set(body, '$.observedAt', ?, '$.change.occurredAt', ?) WHERE state = 'admitted'")
          .run(later, later).changes).toBe(1);
      } else if (variant === "missing-claim") {
        expect(db.prepare("DELETE FROM agent_alert_seen WHERE source = 'chat' AND feed = ? AND event = ?")
          .run(feed, change.eventId).changes).toBe(1);
      }
    } finally { db.close(); }

    const p2 = spawnAlertRouter(h.dbPath, { nowMs: baseMs + 100 });
    onTestFinished(() => p2.stop());
    await p2.ready;
    const stats = (await p2.call({ type: "flush", delay: 1000 })).stats as ProcStats;
    expect(stats.authorizeCalls).toBe(0);
    expect(stats.verifyCalls).toHaveLength(0);
    expect(stats.deliveries).toHaveLength(0);
    expect(readAlertRow(h.dbPath)!.state).toBe("closed");
    await p2.stop();
  });

  it("direct reopen of PrivateAlerts/SqliteAgentAlerts recovers an admitted row with pending()=1", async () => {
    const h = fixture();
    await h.start();
    const row = readAlertRow(h.dbPath)!;
    const evidence = { scope: row.body.rule.scope, binding: row.body.rule.binding,
      expiresAt: Date.parse(row.body.rule.expiresAt), updatedAt: row.body.confirmedAt, conclusion: "On loan" };
    const change = h.fact("direct-2", 2);
    await h.shutdown();

    let ms = h.nowMs();
    const now = () => new Date(ms).toISOString();
    const make = (db: Database.Database, authorize: ReturnChannel["authorize"], flush: () => Promise<void>) => {
      const store = new SqliteAgentAlerts(db);
      const alerts = new PrivateAlerts(store, "chat",
        { revision: "alerts-v1", feed, ttlMs: 90_000, offer: () => proposal, current: () => true, verify: h.verify },
        { windowMs: 1000, maxChars: 200, decide: () => "interrupt", deliver: d => { h.deliveries.push(d); return "sent"; } },
        { active: () => true, occupied: () => false, evidence: () => evidence, authorize, flush, now });
      return { store, alerts };
    };

    let release!: (ok: boolean) => void;
    let entered!: () => void;
    const barrierHit = new Promise<void>(r => { entered = r; });
    const gatePromise = new Promise<boolean>(r => { release = r; });
    const reopenPath = h.dbPath + ".reopen";
    onTestFinished(() => {
      for (const suffix of ["", "-wal", "-shm"]) fs.rmSync(reopenPath + suffix, { force: true });
    });
    const db1 = new Database(h.dbPath);
    try {
      const first = make(db1, () => { entered(); return gatePromise; }, async () => {});
      const publishing = first.alerts.publish(change);
      await barrierHit;
      expect(first.store.pending("chat")).toHaveLength(1);
      expect(first.store.pending("chat")[0].state).toBe("admitted");
      await db1.backup(reopenPath);
      release(false);
      await publishing;
    } finally { db1.close(); }

    const db2 = new Database(reopenPath);
    try {
      const auth = vi.fn<ReturnChannel["authorize"]>(() => true);
      const second = make(db2, auth, async () => {});
      const pending = second.store.pending("chat");
      expect(pending).toHaveLength(1);
      expect(pending[0].state).toBe("admitted");
      ms += 1000;
      h.deliveries.length = 0;
      h.verify.mockClear();
      await second.alerts.send(pending[0]);
      expect(h.verify).toHaveBeenCalledOnce();
      expect(h.deliveries).toHaveLength(1);
      expect(auth).toHaveBeenCalledTimes(3);
      expect(second.store.pending("chat")).toHaveLength(0);
    } finally { db2.close(); }
  });

  it.each(["ready", "admitted"] as const)(
    "closes an outdated %s alert on source identity rotation and never revives it on restoration", async stage => {
      const h = fixture();
      await h.start();
      const change = h.fact("rot-2", 2);
      const baseMs = h.nowMs();
      await h.shutdown();

      const p1 = spawnAlertRouter(h.dbPath, { nowMs: baseMs, busy: stage === "ready", sourceRevision: "s1" });
      onTestFinished(() => p1.killHard());
      await p1.ready;
      if (stage === "ready") {
        await p1.call({ type: "publish_wait", event: change });
        expect(readAlertRow(h.dbPath)!.state).toBe("ready");
      } else {
        await p1.call({ type: "arm_authorize_barrier" });
        const atBarrier = p1.waitEvent("authorize_barrier");
        await p1.call({ type: "publish", event: change });
        await atBarrier;
        expect(readAlertRow(h.dbPath)!.state).toBe("admitted");
      }
      await p1.killHard();

      // Rotate source revision s1 -> s2: old confirmation must be closed immediately.
      const p2 = spawnAlertRouter(h.dbPath, { nowMs: baseMs + 100, sourceRevision: "s2" });
      onTestFinished(() => p2.stop());
      await p2.ready;
      const rotatedStats = (await p2.call({ type: "flush", delay: 1000 })).stats as ProcStats;
      expect(rotatedStats.verifyCalls).toHaveLength(0);
      expect(rotatedStats.deliveries).toHaveLength(0);
      expect(readAlertRow(h.dbPath)!.state).toBe("closed");
      await p2.stop();

      // Restore source revision s1 without resubmission: closed row must never revive.
      const p3 = spawnAlertRouter(h.dbPath, { nowMs: baseMs + 200, sourceRevision: "s1" });
      onTestFinished(() => p3.stop());
      await p3.ready;
      const restoredStats = (await p3.call({ type: "flush", delay: 1000 })).stats as ProcStats;
      expect(restoredStats.verifyCalls).toHaveLength(0);
      expect(restoredStats.deliveries).toHaveLength(0);
      expect(readAlertRow(h.dbPath)!.state).toBe("closed");
      await p3.stop();
    });

  it("preserves an admitted alert across graceful Router shutdown and recovers it on restart", async () => {
    const h = fixture();
    await h.start();
    const change = h.fact("graceful-2", 2);
    const baseMs = h.nowMs();
    await h.shutdown();

    const p1 = spawnAlertRouter(h.dbPath, { nowMs: baseMs, sourceRevision: "s1" });
    onTestFinished(() => p1.killHard());
    await p1.ready;
    await p1.call({ type: "arm_authorize_barrier" });
    const atBarrier = p1.waitEvent("authorize_barrier");
    await p1.call({ type: "publish", event: change });
    await atBarrier;
    expect(readAlertRow(h.dbPath)!.state).toBe("admitted");
    await p1.stop();
    expect(readAlertRow(h.dbPath)!.state).toBe("admitted");

    const p2 = spawnAlertRouter(h.dbPath, { nowMs: baseMs + 100, sourceRevision: "s1" });
    onTestFinished(() => p2.stop());
    await p2.ready;
    const stats = (await p2.call({ type: "flush", delay: 1000 })).stats as ProcStats;
    expect(stats.verifyCalls).toEqual([{ eventId: "graceful-2", revision: 2, value: available }]);
    expect(stats.deliveries).toHaveLength(1);
    expect(readAlertRow(h.dbPath)!.state).toBe("sent");
    await p2.stop();
  });

  it.each(["positive", "revoked", "equal-newer"] as const)(
    "migrates an alpha.61 pre-verification checking row safely (%s)", async mode => {
      const h = fixture();
      await h.start();
      const change = h.fact("legacy-2", 2);
      const newer = h.fact("legacy-3", 3);
      const baseMs = h.nowMs();
      await h.shutdown();

      // Reproduce exact alpha.61 pre-verification shape: state='checking', no queuedAt/checkedAt/noticeId/reservation.
      const db = new Database(h.dbPath);
      try {
        const rec = db.prepare("SELECT generation, body FROM agent_alerts").get() as { generation: number; body: string };
        const body = JSON.parse(rec.body);
        const legacyRow = {
          ...body,
          state: "checking",
          generation: rec.generation + 1,
          revision: 2,
          value: available,
          observedAt: change.occurredAt,
          change,
        };
        delete legacyRow.admittedAt;
        delete legacyRow.queuedAt;
        delete legacyRow.checkedAt;
        delete legacyRow.noticeId;
        delete legacyRow.reservation;
        db.prepare("INSERT OR IGNORE INTO agent_alert_seen VALUES (?,?,?,?)").run("chat", feed, change.eventId, null);
        db.prepare("UPDATE agent_alerts SET state = 'checking', generation = ?, body = ? WHERE offer_id = ?")
          .run(legacyRow.generation, JSON.stringify(legacyRow), legacyRow.offer.offerId);
      } finally { db.close(); }

      if (mode === "equal-newer") {
        // Open store directly (migrating to admitted), publish equal rev3 before flush.
        const dbMig = new Database(h.dbPath);
        try {
          const store = new SqliteAgentAlerts(dbMig);
          const pending = store.pending("chat");
          expect(pending).toHaveLength(1);
          expect(pending[0].state).toBe("admitted");
          const alerts = new PrivateAlerts(store, "chat",
            { revision: "alerts-v1", feed, ttlMs: 90_000, offer: () => proposal, current: () => true, verify: h.verify },
            { windowMs: 1000, maxChars: 200, decide: () => "hold", deliver: () => "sent" },
            { active: () => true, occupied: () => false,
              evidence: () => ({ scope: pending[0].rule.scope, binding: pending[0].rule.binding,
                expiresAt: Date.parse(pending[0].rule.expiresAt), updatedAt: pending[0].confirmedAt!, conclusion: "On loan" }),
              authorize: () => true, flush: async () => {}, now: () => new Date(baseMs + 50).toISOString() });
          await alerts.publish(newer);
        } finally { dbMig.close(); }
      }

      const p = spawnAlertRouter(h.dbPath, {
        nowMs: baseMs + 100,
        consent: mode !== "revoked",
        ...(mode === "equal-newer" ? { verifyExpectedRevision: 3, verifyExpectedEventId: "legacy-3" } : {}),
      });
      onTestFinished(() => p.stop());
      await p.ready;
      const stats = (await p.call({ type: "flush", delay: 1000 })).stats as ProcStats;
      if (mode === "revoked") {
        expect(stats.verifyCalls).toHaveLength(0);
        expect(stats.deliveries).toHaveLength(0);
        expect(readAlertRow(h.dbPath)!.state).toBe("closed");
      } else {
        const expected = mode === "equal-newer"
          ? { eventId: "legacy-3", revision: 3, value: available }
          : { eventId: "legacy-2", revision: 2, value: available };
        expect(stats.verifyCalls).toEqual([expected]);
        expect(stats.deliveries).toHaveLength(1);
        expect(readAlertRow(h.dbPath)!.state).toBe("sent");
        await p.call({ type: "publish_wait", event: change });
        await p.call({ type: "publish_wait", event: h.fact("legacy-4", 4) });
        const after = (await p.call({ type: "flush", delay: 2000 })).stats as ProcStats;
        expect(after.verifyCalls).toHaveLength(1);
        expect(after.deliveries).toHaveLength(1);
      }
      await p.stop();
    });

  it.each([
    "queuedAt+noticeId",
    "checkedAt",
    "reservation",
    "unclaimed",
    "change-future-mismatch",
    "change-not-a-time",
    "negative-revision",
    "baseline-revision",
    "before-confirmation",
  ] as const)("keeps an ambiguous or malformed alpha.61 checking row (%s) fail-closed during migration", async variant => {
      const h = fixture();
      await h.start();
      const change = h.fact("ambig-2", 2);
      const baseMs = h.nowMs();
      await h.shutdown();

      const db = new Database(h.dbPath);
      try {
        const rec = db.prepare("SELECT generation, body FROM agent_alerts").get() as { generation: number; body: string };
        const body = JSON.parse(rec.body);
        const row: Record<string, unknown> = {
          ...body,
          state: "checking",
          generation: rec.generation + 1,
          revision: 2,
          value: available,
          observedAt: change.occurredAt,
          change,
        };
        if (variant === "queuedAt+noticeId") {
          row.queuedAt = change.occurredAt;
          row.noticeId = "reminder:existing";
        } else if (variant === "checkedAt") {
          row.checkedAt = change.occurredAt;
        } else if (variant === "reservation") {
          row.reservation = 3;
        } else if (variant === "change-future-mismatch") {
          row.change = { ...change, occurredAt: "2099-01-01T00:00:00Z" };
        } else if (variant === "change-not-a-time") {
          row.change = { ...change, occurredAt: "not-a-time" };
        } else if (variant === "negative-revision") {
          row.revision = -1;
          row.change = { ...change, revision: -1 };
        } else if (variant === "baseline-revision") {
          row.revision = 1;
          row.change = { ...change, revision: 1 };
        } else if (variant === "before-confirmation") {
          const earlier = new Date(Date.parse(body.confirmedAt) - 1000).toISOString();
          row.observedAt = earlier;
          row.change = { ...change, occurredAt: earlier };
        }
        if (variant !== "unclaimed") {
          db.prepare("INSERT OR IGNORE INTO agent_alert_seen VALUES (?,?,?,?)").run("chat", feed, change.eventId, null);
        }
        db.prepare("UPDATE agent_alerts SET state = 'checking', generation = ?, body = ? WHERE offer_id = ?")
          .run(row.generation, JSON.stringify(row), body.offer.offerId);
      } finally { db.close(); }

      const p = spawnAlertRouter(h.dbPath, { nowMs: baseMs + 100 });
      onTestFinished(() => p.stop());
      await p.ready;
      const stats = (await p.call({ type: "flush", delay: 5000 })).stats as ProcStats;
      expect(stats.verifyCalls).toHaveLength(0);
      expect(stats.deliveries).toHaveLength(0);
      expect(readAlertRow(h.dbPath)!.state).toBe("checking");
      await p.stop();
    });

  it("evaluates the current clock after authorize await so a newer valid equal revision succeeds", async () => {
    const h = fixture(), s = await h.start();
    let release!: (ok: boolean) => void;
    let entered!: () => void;
    const hitBarrier = new Promise<void>(r => { entered = r; });
    h.authorize.mockClear().mockImplementationOnce(() => {
      entered();
      return new Promise<boolean>(r => { release = r; });
    });

    const rev2 = h.fact("rev-2", 2);
    const publishing = s.alerts.publish(rev2);
    await hitBarrier;
    const beforeAdvance = readAlertRow(h.dbPath)!;
    expect(beforeAdvance.state).toBe("admitted");
    const originalAdmittedAt = beforeAdvance.body.admittedAt;

    // Advance the Router clock past the initial authorize timestamp, then publish valid equal rev3.
    await s.flush(1500);
    const rev3 = h.fact("forward-3", 3);
    await s.alerts.publish(rev3);
    expect(h.authorize).toHaveBeenCalledTimes(1);

    release(true);
    await publishing;
    await s.flush(1000);

    expect(h.verify.mock.calls.map(([c]) => [c.eventId, c.revision])).toEqual([["forward-3", 3]]);
    expect(h.deliveries).toHaveLength(2);
    const finalRow = readAlertRow(h.dbPath)!;
    expect(finalRow.state).toBe("sent");
    expect(finalRow.body.admittedAt).toBe(originalAdmittedAt);
    expect(finalRow.body.queuedAt).toBe(originalAdmittedAt);
  });

  it("handles out-of-order equal revisions and reentrant flush during initial authorization", async () => {
    const h = fixture(), s = await h.start();
    let release!: (ok: boolean) => void;
    let entered!: () => void;
    const hitBarrier = new Promise<void>(r => { entered = r; });
    h.authorize.mockClear().mockImplementationOnce(() => {
      entered();
      return new Promise<boolean>(r => { release = r; });
    });

    const rev2 = h.fact("e2", 2);
    const publishing = s.alerts.publish(rev2);
    await hitBarrier;

    // Advance clock, send newer rev4 before delayed rev3, and reentrantly flush.
    await s.flush(1500);
    const rev4 = h.fact("e4", 4);
    const rev3 = { ...h.fact("e3", 3), occurredAt: rev2.occurredAt };
    await s.alerts.publish(rev4);
    await s.alerts.publish(rev3);
    await s.flush(0);
    expect(h.authorize).toHaveBeenCalledTimes(1);

    release(true);
    await publishing;
    await s.flush(1000);

    expect(h.verify.mock.calls.map(([c]) => [c.eventId, c.revision])).toEqual([["e4", 4]]);
    expect(h.deliveries).toHaveLength(2);
    expect(readAlertRow(h.dbPath)!.state).toBe("sent");
  });

  it("closes an admitted alert when expiry is crossed while initial authorization awaits", async () => {
    const h = fixture(), s = await h.start();
    let release!: (ok: boolean) => void;
    let entered!: () => void;
    const hitBarrier = new Promise<void>(r => { entered = r; });
    h.authorize.mockClear().mockImplementationOnce(() => {
      entered();
      return new Promise<boolean>(r => { release = r; });
    });

    const publishing = s.alerts.publish(h.fact("exp-2", 2));
    await hitBarrier;
    await s.flush(95_000);
    release(true);
    await publishing;
    await s.flush(1000);

    expect(h.verify).not.toHaveBeenCalled();
    expect(h.deliveries).toHaveLength(1);
    expect(readAlertRow(h.dbPath)!.state).toBe("closed");
  });
});
