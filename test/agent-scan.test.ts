import Database from "better-sqlite3";
import { describe, expect, it, onTestFinished, vi } from "vitest";
import { HttpWsServer, PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import { defineSuperAgentHost, defineSuperAgentWorker, observeTaskProgress, type AgentInbox, type AgentJob,
  type AgentMessage, type AgentReceive, type ProgressCheckpoint, type ReturnReply } from "../src/sdk/index.js";
import type { WorkerClientTransportHooks } from "../src/worker-sdk/index.js";
import { createTempDbPath, waitUntil } from "./helpers.js";

const workerId = "catalog-worker", authToken = "fixture";
const origin = { principal: { actorId: "reader", verified: true }, conversationRef: "desk" };
const withdraw = (receive: AgentReceive) =>
  receive({ ...origin, id: "stop", occurredAt: new Date().toISOString(), kind: "withdraw", replyTo: "root" });
const plan = { goal: "Inventory", steps: ["Read in order"] };
const catalog = ["A", "B", "C"];
const failures = ["unfenced", "revoked", "revision", "policy error", "no source", "host data", "worker data",
  "missing data", "invalid", "missing receipt", "changed marker", "changed plan", "changed input",
  "late revocation", "withdrawn", "late withdrawal", "same instance", "late snapshot change"] as const;
type Scenario = typeof failures[number] | "lose commit" | "lose resume" | "only first fenced" | "observe" |
  "late membership loss" | "late proof loss" | "no opt-in";

function fixture(recheck = false) {
  const tmp = createTempDbPath();
  const stopped = new Set<string>();
  let close: (() => Promise<void>) | undefined;
  onTestFinished(async () => { await close?.(); tmp.cleanup(); });
  const reads: string[] = [], acknowledged: number[] = [], starts: number[] = [], replies: ReturnReply[] = [];
  const planner = vi.fn(() => plan);
  const verify = vi.fn((job: AgentJob, text: string) => job.goal === plan.goal && text === "ABC");

  async function boot(instanceId: string, fault?: Scenario, pauseAt?: number) {
    await close?.();
    let receive!: AgentReceive, inbox!: AgentInbox, advance!: () => void;
    const pause = () => new Promise<void>(resolve => { advance = resolve; });
    let revoked = fault === "revoked", changed = false, member = true, proof = !recheck;
    const validate = (job: AgentJob, marker: { units: number; state: unknown }) =>
      job.scope === "books" && job.input === "List" && job.goal === plan.goal && job.steps.length === 1 &&
      job.steps[0] === plan.steps[0] && marker.units <= catalog.length && marker.state === "ABC".slice(0, marker.units);
    const fenced = vi.fn((id: string) => proof && stopped.has(id) && fault !== "unfenced" &&
      (fault !== "only first fenced" || id === "first"));
    const host = defineSuperAgentHost({
      name: "catalog", ownership: "router", overview: true, execution: { revision: "v1" },
      source: { kind: "library", instanceId: "shop", principalId: "reader", selfActorId: "bot", revision: "s1",
        start(fn, access) { receive = fn; inbox = access!; } },
      durableIntake: { ttlMs: 600_000, isMember: () => member },
      readPolicy(q) {
        if (fault === "policy error") throw new Error("unavailable");
        return { revision: fault === "revision" ? "p2" : "p1", principalAuthorized: q.conversationRef === "desk",
          sourceEnabled: true, allowedScopes: ["books"], revoked };
      },
      conversation: { name: "desk", questions: {}, replies: {}, authorize: () => true, deliver: () => "sent",
        propose: () => ({ kind: "delegate", scope: "books", summary: "Inventory" }) },
      withdrawal: { classifyReply: () => "confirm" },
      progress: { revision: "m1", isFenced: fenced, ...(recheck && fault !== "no opt-in" && { recheck: true as const }),
        dataVersion() {
          if (fault === "missing data") throw new Error("Snapshot offline");
          return changed || fault === "host data" ? "d2" : "d1";
        },
        validate: (job, marker) => fault !== "invalid" && validate(job, marker) },
      verify, authorize: () => true, deliver(reply) { replies.push(reply); return "sent"; },
    });
    const store = new SqliteStore(tmp.dbPath), plugins = new PluginRegistry();
    await plugins.use(host.plugin);
    const router = new RouterService({ store, plugins, allowedWorkers: [workerId],
      returnChannels: fault === "no source" ? undefined : host.channels });
    const server = new HttpWsServer({ router, host: "127.0.0.1", port: 0, authToken });
    const { url } = await server.start();

    // Drop the real ACK on its way back from the Router, after its transaction.
    let drop: string | undefined, answered = false, lost = false, projected = false;
    let claim: string | undefined, rejected = false;
    const responses = new Set<string>();
    const hooks: WorkerClientTransportHooks = {
      async onBeforeSend(msg) {
        if (msg.type === "attempt.status" && msg.agentProgress && fault === "lose commit") drop = msg.messageId;
        if (msg.type === "attempt.query_response" || msg.type === "attempt.cancel_ack") responses.add(msg.messageId);
        if (msg.type === "attempt.query_response" && msg.agentResume) {
          claim = msg.messageId;
          if (fault === "lose resume") drop = msg.messageId;
          if (fault === "late membership loss") member = false;
          if (fault === "late proof loss") proof = false;
          if (fault === "late revocation") revoked = true;
          if (fault === "late snapshot change") changed = true;
          if (fault === "late withdrawal") await withdraw(receive);
        }
      },
      onBeforeReceive(msg) {
        if (msg.type === "attempt.query" && msg.agentProgress) projected = true;
        if (msg.type !== "message.ack") return;
        if (msg.targetMessageId === claim && msg.stage === "rejected") rejected = true;
        if (responses.has(msg.targetMessageId)) answered = true;
        if (msg.targetMessageId !== drop) return;
        if (msg.stage === "processed") lost = true;
        return false;
      },
    };
    const connection = { routerUrl: url, authToken, workerId, autoReconnect: false, hooks };
    const seats: (() => void)[] = [];
    const worker = defineSuperAgentWorker({
      name: "catalog", scope: "books", revision: "v1", planner,
      progress: { revision: "m1", instanceId, dataVersion: () => fault === "worker data" ? "d2" : "d1", validate },
      async execute(job, { progress }) {
        if (job.request === "Occupy") return new Promise<string>(resolve => seats.push(() => resolve("ABC")));
        const start = progress?.restored?.units ?? 0;
        starts.push(start);
        if (!progress || job.goal !== plan.goal || job.input !== "List") throw new Error("Wrong assignment");
        let state = String(progress.restored?.state ?? "");
        for (let i = start; i < catalog.length; i++) {
          reads.push(catalog[i]);
          state += catalog[i];
          await progress.commit({ units: i + 1, state });
          acknowledged.push(i + 1);
          if (fault === "observe" && i === 0) {
            await pause();
            await progress.commit({ units: 1, state });
            acknowledged.push(1);
            await pause();
          }
          if (i + 1 === pauseAt) return new Promise<string>(() => {});
        }
        return state;
      },
    })(connection);
    close = async () => {
      await worker.stop(); await server.stop(); store.close();
      stopped.add(instanceId);
      close = undefined;
    };
    await worker.connect();
    return { store, router, worker, receive, inbox, url, seats, advance: () => advance(), fenced, lost: () => lost, answered: () => answered,
      projected: () => projected, revoked: () => revoked, publishProof() { proof = true; }, rejected: () => rejected };
  }

  async function interrupt(mode?: "lose commit" | "observe") {
    const first = await boot("first", mode, mode === "observe" ? 2 : 1);
    const request: AgentMessage = { ...origin, kind: "request", id: "root", occurredAt: new Date().toISOString(), text: "List" };
    const receipt = await first.receive(request);
    expect(receipt.stage).toBe("routed");
    await waitUntil(mode === "lose commit" ? first.lost : () => acknowledged.includes(1));
    const taskId = receipt.taskId!;
    const attemptId = first.store.getTask(taskId)!.activeAttemptId!;
    const marker = first.store.listMessagesByTask(taskId).find(m => m.msgType === "attempt.status" && JSON.parse(m.payloadJson).agentProgress)!;
    expect(marker.deliveryState).toBe("processed");
    expect(first.store.getAttempt(attemptId)?.lastCheckpointId).toBe(JSON.parse(marker.payloadJson).checkpointId);
    return { ...first, taskId, attemptId, marker, request };
  }

  function tamper(messageId: string, payload: string, changedPlan: boolean) {
    const db = new Database(tmp.dbPath);
    try {
      const status = JSON.parse(payload);
      if (changedPlan) status.agentProgress.plan.steps = ["Skip the rest"];
      else status.agentProgress.json = JSON.stringify("X");
      db.prepare("UPDATE messages SET payload_json = ? WHERE message_id = ?").run(JSON.stringify(status), messageId);
    } finally { db.close(); }
  }

  return { boot, interrupt, tamper, planner, verify, reads, acknowledged, starts, replies };
}

const signal = { ...origin, id: "root", ownerId: "first", instanceId: "second" };
async function awaitingProof(fault?: Scenario, pauseAt?: number) {
  const h = fixture(true);
  const first = await h.interrupt();
  const next = await h.boot("second", fault, pauseAt);
  await waitUntil(next.answered);
  expect(next.fenced).toHaveBeenCalledWith("first");
  expect(next.projected()).toBe(false);
  expect(next.store.getAttempt(first.attemptId)?.status).toBe("UNKNOWN");
  return { h, first, next };
}

describe("private progress handoff", () => {
  it("observes committed units independently, including an identical report and missing proof", async () => {
    const h = fixture();
    const { taskId, inbox, request, url, store, advance } = await h.interrupt("observe");
    const sample = (previous?: ProgressCheckpoint | null) => observeTaskProgress({
      scope: "books", taskId, intervalMs: 60_000, heartbeatMaxAgeMs: 30_000, previous,
      async readHealth(signal) {
        const health = await (await fetch(url + "/health", { signal })).json();
        return { ...health, observedAtMs: Date.now() };
      },
      readDetail: () => inbox.observe(request),
    });
    expect(inbox.observe({ ...request, text: "Changed" })).toBeNull();
    expect(inbox.observe({ ...request, conversationRef: "other" })).toBeNull();
    const first = await sample();
    expect(first).toMatchObject({ activity: "running", transition: "first", state: { units: 1 } });
    expect(await inbox.overview!(origin)).toMatchObject({ items: [{ units: 1, reason: "unknown" }] });
    advance();
    await waitUntil(() => h.acknowledged.length === 2);
    const repeated = await sample(first.state);
    expect(repeated).toMatchObject({ transition: "unchanged", checkpoint: "same", state: { units: 1 } });
    expect(await inbox.overview!(origin)).toMatchObject({ items: [{ units: 1, reason: "unchanged" }] });
    advance();
    await waitUntil(() => h.acknowledged.includes(2));
    const advanced = await sample(repeated.state);
    expect(advanced).toMatchObject({ transition: "advanced", checkpoint: "changed", state: { units: 2 } });
    expect(await inbox.overview!(origin)).toMatchObject({ items: [{ units: 2, reason: "advancing" }] });
    const latest = store.listMessagesByTask(taskId).find(m =>
      m.msgType === "attempt.status" && JSON.parse(m.payloadJson).agentProgress?.units === 2)!;
    store.updateMessageDelivery(latest.messageId, "rejected", null, latest.updatedAt);
    expect(inbox.observe(request)?.units).toBeNull();
    expect(await inbox.overview!(origin)).toMatchObject({ items: [{ reason: "unknown" }] });
    expect(await sample(advanced.state)).toMatchObject({ router: "reachable", transition: "unknown", state: null });
    expect(h.reads).toEqual(["A", "B"]);
    expect(h.replies).toEqual([]);
  });

  it("rejects a changed replay and a new marker without its registered connection", async () => {
    const first = await fixture().interrupt();
    const message = JSON.parse(first.marker.payloadJson);
    const before = first.store.getAttempt(first.attemptId);
    for (const messageId of [message.messageId, "forged"]) {
      expect(await first.router.handleWorkerMessage(workerId, { ...message, messageId,
        agentProgress: { ...message.agentProgress, json: JSON.stringify("X") } })).toMatchObject({ stage: "rejected" });
    }
    expect(first.store.getMessage(message.messageId)).toEqual(first.marker);
    expect(first.store.getAttempt(first.attemptId)?.lastCheckpointId).toBe(before?.lastCheckpointId);
  });

  it("recovers after lost commit and resume ACKs, then another interruption, without repeating work", async () => {
    const h = fixture();
    const { taskId, attemptId } = await h.interrupt("lose commit");
    expect(h.acknowledged).toEqual([]);
    const second = await h.boot("second", "lose resume");
    await waitUntil(second.lost);
    expect(h.starts).toEqual([0]);
    const third = await h.boot("third", undefined, 2);
    await waitUntil(() => h.acknowledged.includes(2));
    expect(third.fenced).toHaveBeenCalledWith("second");
    const last = await h.boot("last");
    await waitUntil(() => h.replies.length === 1 && !last.store.returns!.pending().length);
    expect(last.fenced).toHaveBeenCalledWith("third");
    expect(h.starts).toEqual([0, 1, 2]);
    expect(h.reads).toEqual(catalog);
    expect(h.acknowledged).toEqual([2, 3]);
    expect(h.planner).toHaveBeenCalledOnce();
    expect(h.verify).toHaveBeenCalledOnce();
    expect(h.replies).toMatchObject([{ taskId, attemptId, kind: "result_ready", inputVersion: 1, conclusion: "ABC" }]);
    expect(last.store.listAttemptsByTask(taskId)).toMatchObject([{ attemptId, status: "COMPLETED" }]);
    expect(last.store.listMessagesByTask(taskId).filter(m => m.msgType === "attempt.request_input")).toEqual([]);
  });

  it("requires fencing the latest approved owner even if that owner never saw the ACK", async () => {
    const h = fixture();
    await h.interrupt();
    const second = await h.boot("second", "lose resume");
    await waitUntil(second.lost);
    const third = await h.boot("third", "only first fenced");
    await waitUntil(third.answered);
    expect(third.fenced).toHaveBeenCalledWith("second");
    expect(third.projected()).toBe(false);
    expect(h.starts).toEqual([0]);
    expect(h.reads).toEqual(["A"]);
  });

  it.each(["same socket", "reconnect", "restart"])("requires a live signal after missing proof on %s", async mode => {
    const { h, first, next } = await awaitingProof();
    const active = mode === "restart" ? await h.boot("third") : next;
    const request = mode === "restart" ? { ...signal, instanceId: "third" } : signal;
    active.fenced.mockClear();
    active.publishProof();
    if (mode === "reconnect") {
      await active.worker.disconnect();
      await waitUntil(() => !active.router.isConnectionActive(workerId));
      expect(active.inbox.recheckProgress!(request)).toBe(false);
      await active.worker.connect();
    }
    expect(active.inbox.observe(first.request)).toMatchObject({ task: { status: "UNKNOWN" }, units: 1 });
    expect(await active.inbox.overview!(origin)).toMatchObject({ items: [{ reason: "reconciling" }] });
    expect(active.fenced).not.toHaveBeenCalled();
    expect(active.inbox.recheckProgress!(request)).toBe(true);
    expect(active.inbox.recheckProgress!(request)).toBe(false);
    await waitUntil(() => h.replies.length === 1 && !active.store.returns!.pending().length);
    expect(active.store.listAttemptsByTask(first.taskId)).toMatchObject([{ attemptId: first.attemptId, status: "COMPLETED" }]);
    expect(active.store.returns!.inbox!.scans!.get(first.attemptId)?.ownerId).toBe(request.instanceId);
    expect(active.store.listMessagesByTask(first.taskId).filter(row => row.msgType === "attempt.query_response" &&
      row.deliveryState === "processed" && JSON.parse(row.payloadJson).agentResume)).toHaveLength(1);
    expect(h.starts).toEqual([0, 1]);
    expect(h.reads).toEqual(catalog);
    expect(h.verify).toHaveBeenCalledOnce();
    expect(h.planner).toHaveBeenCalledOnce();
    expect(await active.inbox.overview!(origin)).toMatchObject({ items: [{ delivery: "sent" }] });
  });

  it("does not occupy capacity while uncertain or reserve against a full replacement", async () => {
    const { h, first, next } = await awaitingProof();
    for (let i = 0; i < 4; i++) {
      const receipt = await next.receive({ ...first.request, id: "other-" + i, text: "Occupy" });
      expect(receipt.stage).toBe("routed");
      await waitUntil(() => next.seats.length === i + 1);
    }
    next.publishProof();
    next.fenced.mockClear();
    expect(next.inbox.recheckProgress!(signal)).toBe(false);
    expect(next.store.getAttempt(first.attemptId)?.status).toBe("UNKNOWN");
    expect(next.store.listPendingOutboundMessages(workerId).filter(r => r.attemptId === first.attemptId)).toEqual([]);
    next.seats.shift()!();
    await waitUntil(() => h.replies.length === 1);
    expect(next.fenced).not.toHaveBeenCalled();
    expect(h.reads).toEqual(["A"]);
    expect(next.inbox.recheckProgress!(signal)).toBe(true);
    await waitUntil(() => h.replies.some(r => r.taskId === first.taskId));
    expect(h.reads).toEqual(catalog);
    for (const done of next.seats) done();
    await waitUntil(() => h.replies.length === 5);
  });

  it("binds a delayed check to the request and both incarnations, even after a lost transfer ACK", async () => {
    const { h, first, next } = await awaitingProof("lose resume");
    const check = next.inbox.recheckProgress!;
    const queries = () => next.store.listMessagesByTask(first.taskId).filter(row => row.msgType === "attempt.query");
    const before = queries();
    expect(check(signal)).toBe(false);
    next.publishProof();
    next.fenced.mockClear();
    await next.receive(first.request);
    expect(next.fenced).not.toHaveBeenCalled();
    for (const change of [{ id: "other" }, { conversationRef: "other" }, { principal: { actorId: "other", verified: true } },
      { principal: { actorId: "reader", verified: false } }, { ownerId: "other" }, { instanceId: "other" }]) {
      expect(check({ ...signal, ...change })).toBe(false);
    }
    expect(queries()).toEqual(before);
    // A second notification can arrive synchronously during the authority read.
    const race = vi.fn(() => check(signal));
    const proof = next.fenced.getMockImplementation()!;
    next.fenced.mockImplementationOnce(id => { race(); return proof(id); });
    expect(check(signal)).toBe(true);
    expect(race).toHaveReturnedWith(false);
    expect(check(signal)).toBe(false);
    expect(next.store.getTask(first.taskId)?.status).toBe("UNKNOWN");
    expect(next.inbox.observe(first.request)?.task.status).not.toBe("RUNNING");
    await waitUntil(next.lost);
    expect(check(signal)).toBe(false);
    expect(queries()).toHaveLength(before.length + 1);
    expect(next.store.returns!.inbox!.scans!.get(first.attemptId)?.ownerId).toBe("second");
    expect(h.reads).toEqual(["A"]);

    const third = await h.boot("third");
    await waitUntil(third.answered);
    expect(third.fenced).toHaveBeenCalledWith("second");
    third.publishProof();
    expect(check(signal)).toBe(false);
    expect(third.inbox.recheckProgress!({ ...signal, instanceId: "third" })).toBe(false);
    expect(third.inbox.recheckProgress!({ ...signal, ownerId: "second", instanceId: "third" })).toBe(true);
    await waitUntil(() => h.replies.length === 1 && !third.store.returns!.pending().length);
    expect(h.starts).toEqual([0, 1]);
    expect(h.reads).toEqual(catalog);
    expect(h.planner).toHaveBeenCalledOnce();
    expect(h.verify).toHaveBeenCalledOnce();
    expect(h.replies).toMatchObject([{ taskId: first.taskId, attemptId: first.attemptId, conclusion: "ABC" }]);
  });

  it("refuses a replacement already declared fenced", async () => {
    const { h, first, next } = await awaitingProof();
    next.publishProof();
    next.fenced.mockReturnValue(true);
    expect(next.inbox.recheckProgress!(signal)).toBe(false);
    expect(next.fenced).toHaveBeenCalledWith("second");
    expect(next.store.getAttempt(first.attemptId)?.status).toBe("UNKNOWN");
    expect(h.reads).toEqual(["A"]);
  });

  it("rejects a reused incarnation even when it no longer owns the latest marker", async () => {
    const { h, first, next } = await awaitingProof(undefined, 2);
    next.publishProof();
    expect(next.inbox.recheckProgress!(signal)).toBe(true);
    await waitUntil(() => h.acknowledged.includes(2));
    const reused = await h.boot("first");
    await waitUntil(reused.answered);
    reused.publishProof();
    expect(reused.inbox.recheckProgress!({ ...signal, ownerId: "second", instanceId: "first" })).toBe(false);
    expect(reused.store.returns!.inbox!.scans!.get(first.attemptId)?.ownerId).toBe("second");
    expect(h.reads).toEqual(["A", "B"]);
  });

  it.each(["same instance", "host data", "no opt-in"] as const)(
    "cannot retroactively arm an UNKNOWN caused by %s", async fault => {
      const h = fixture(true);
      const { attemptId } = await h.interrupt();
      const next = await h.boot(fault === "same instance" ? "first" : "second", fault);
      await waitUntil(next.answered);
      if (fault === "no opt-in") expect(next.inbox.recheckProgress).toBeUndefined();
      expect(next.store.getAttempt(attemptId)?.status).toBe("UNKNOWN");
      const third = await h.boot("third");
      expect(third.fenced).not.toHaveBeenCalled();
      third.publishProof();
      expect(third.inbox.recheckProgress!({ ...signal, instanceId: "third" })).toBe(false);
      expect(third.store.getAttempt(attemptId)?.status).toBe("UNKNOWN");
      expect(h.reads).toEqual(["A"]);
    });

  it.each(["changed marker", "changed plan", "missing receipt", "withdrawal"])("refuses a delayed offer after %s", async fault => {
    const { h, first: { marker, attemptId, taskId }, next } = await awaitingProof();
    next.publishProof();
    if (fault === "withdrawal") {
      expect(await withdraw(next.receive)).toMatchObject({ disposition: "accepted", reason: "withdrawn" });
    } else if (fault === "missing receipt") {
      const row = next.store.listMessagesByTask(taskId).find(m => m.msgType === "attempt.query_response")!;
      expect(row.deliveryState).toBe("processed");
      next.store.updateMessageDelivery(row.messageId, "rejected", null, row.updatedAt);
    } else h.tamper(marker.messageId, marker.payloadJson, fault === "changed plan");
    expect(next.inbox.recheckProgress!(signal)).toBe(false);
    expect(next.store.getAttempt(attemptId)?.status).toBe(fault === "withdrawal" ? "CANCEL_REQUESTED" : "UNKNOWN");
    expect(h.reads).toEqual(["A"]);
  });

  it.each(["late membership loss", "late revocation", "late withdrawal", "late snapshot change", "late proof loss"] as const)(
    "refuses the prepared delayed claim after %s", async fault => {
      const { h, first: { attemptId, taskId, marker }, next } = await awaitingProof(fault);
      next.publishProof();
      expect(next.inbox.recheckProgress!(signal)).toBe(true);
      await waitUntil(next.rejected);
      const inbox = next.store.returns!.inbox!;
      if (fault === "late withdrawal") expect(inbox.controls!.withdrawn(taskId)).toBeDefined();
      else expect(next.store.getAttempt(attemptId)?.status).toBe("UNKNOWN");
      expect(inbox.scans!.get(attemptId)).toMatchObject({ ownerId: "first", markerId: marker.messageId, takeoverId: null });
      expect(next.store.listAttemptsByTask(taskId)).toHaveLength(1);
      expect(h.starts).toEqual([0]);
      expect(h.reads).toEqual(["A"]);
      expect(h.verify).not.toHaveBeenCalled();
      expect(h.replies).toEqual([]);
    });

  it.each(failures)("does not restart a scan with %s", async fault => {
    const h = fixture();
    const first = await h.interrupt();
    const { taskId, marker } = first;
    await first.worker.stop();
    await waitUntil(() => first.store.getTask(taskId)?.status === "NEEDS_RECONCILE");
    if (fault === "changed marker" || fault === "changed plan") h.tamper(marker.messageId, marker.payloadJson, fault === "changed plan");
    if (fault === "missing receipt") first.store.updateMessageDelivery(marker.messageId, "rejected", null, marker.updatedAt);
    if (fault === "changed input") first.store.updateTask(taskId, { inputVersion: 2 });
    if (fault === "withdrawn") {
      expect(await withdraw(first.receive)).toMatchObject({ disposition: "accepted", withdrawal: "pending" });
      expect(first.store.getAttempt(first.attemptId)?.status).toBe("CANCEL_REQUESTED");
    }
    const next = await h.boot(fault === "same instance" ? "first" : "replacement", fault);
    await waitUntil(next.answered);
    expect(next.projected()).toBe(fault === "worker data" || fault.startsWith("late "));
    if (fault === "late withdrawal") expect(next.store.returns?.inbox?.controls?.withdrawn(taskId)).toBeDefined();
    if (fault === "late revocation") expect(next.revoked()).toBe(true);
    expect(next.store.listMessagesByTask(taskId).filter(row => row.msgType === "attempt.query_response" &&
      row.deliveryState === "processed" && JSON.parse(row.payloadJson).agentResume)).toEqual([]);
    expect(next.store.listAttemptsByTask(taskId)).toHaveLength(1);
    expect(h.starts).toEqual([0]);
    expect(h.reads).toEqual(["A"]);
    expect(h.planner).toHaveBeenCalledOnce();
    expect(h.verify).not.toHaveBeenCalled();
    expect(h.replies).toEqual([]);
  });
});
