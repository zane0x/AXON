import Database from "better-sqlite3";
import { describe, expect, it, onTestFinished, vi } from "vitest";
import { HttpWsServer, PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import { defineSuperAgentHost, defineSuperAgentWorker, observeTaskProgress, type AgentInbox, type AgentJob,
  type AgentMessage, type AgentReceive, type ProgressCheckpoint, type ReturnReply } from "../src/sdk/index.js";
import type { WorkerClientTransportHooks } from "../src/worker-sdk/index.js";
import { createTempDbPath, waitUntil } from "./helpers.js";

const workerId = "catalog-worker", authToken = "fixture";
const origin = { principal: { actorId: "reader", verified: true }, conversationRef: "desk" };
const plan = { goal: "Inventory", steps: ["Read in order"] };
const catalog = ["A", "B", "C"];
const failures = ["unfenced", "revoked", "revision", "policy error", "no source", "host data", "worker data",
  "missing data", "invalid", "missing receipt", "changed marker", "changed plan", "changed input",
  "late revocation", "withdrawn", "late withdrawal", "same instance", "late snapshot change"] as const;
type Scenario = typeof failures[number] | "lose commit" | "lose resume" | "only first fenced" | "observe";

function fixture() {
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
    let revoked = fault === "revoked", changed = false;
    const validate = (job: AgentJob, marker: { units: number; state: unknown }) =>
      job.scope === "books" && job.input === "List" && job.goal === plan.goal && job.steps.length === 1 &&
      job.steps[0] === plan.steps[0] && marker.units <= catalog.length && marker.state === "ABC".slice(0, marker.units);
    const fenced = vi.fn((id: string) => stopped.has(id) && fault !== "unfenced" &&
      (fault !== "only first fenced" || id === "first"));
    const host = defineSuperAgentHost({
      name: "catalog", ownership: "router", overview: true, execution: { revision: "v1" },
      source: { kind: "library", instanceId: "shop", principalId: "reader", selfActorId: "bot", revision: "s1",
        start(fn, access) { receive = fn; inbox = access!; } },
      durableIntake: { ttlMs: 600_000, isMember: () => true },
      readPolicy(q) {
        if (fault === "policy error") throw new Error("unavailable");
        return { revision: fault === "revision" ? "p2" : "p1", principalAuthorized: q.conversationRef === "desk",
          sourceEnabled: true, allowedScopes: ["books"], revoked };
      },
      conversation: { name: "desk", questions: {}, replies: {}, authorize: () => true, deliver: () => "sent",
        propose: () => ({ kind: "delegate", scope: "books", summary: "Inventory" }) },
      withdrawal: { classifyReply: () => "confirm" },
      progress: { revision: "m1", isFenced: fenced, dataVersion() {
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
    const responses = new Set<string>();
    const hooks: WorkerClientTransportHooks = {
      async onBeforeSend(msg) {
        if (msg.type === "attempt.status" && msg.agentProgress && fault === "lose commit") drop = msg.messageId;
        if (msg.type === "attempt.query_response" || msg.type === "attempt.cancel_ack") responses.add(msg.messageId);
        if (msg.type === "attempt.query_response" && msg.agentResume) {
          if (fault === "lose resume") drop = msg.messageId;
          if (fault === "late revocation") revoked = true;
          if (fault === "late snapshot change") changed = true;
          if (fault === "late withdrawal") {
            await receive({ ...origin, id: "stop", occurredAt: new Date().toISOString(), kind: "withdraw", replyTo: "root" });
          }
        }
      },
      onBeforeReceive(msg) {
        if (msg.type === "attempt.query" && msg.agentProgress) projected = true;
        if (msg.type !== "message.ack") return;
        if (responses.has(msg.targetMessageId)) answered = true;
        if (msg.targetMessageId !== drop) return;
        if (msg.stage === "processed") lost = true;
        return false;
      },
    };
    const connection = { routerUrl: url, authToken, workerId, autoReconnect: false, hooks };
    const worker = defineSuperAgentWorker({
      name: "catalog", scope: "books", revision: "v1", planner,
      progress: { revision: "m1", instanceId, dataVersion: () => fault === "worker data" ? "d2" : "d1", validate },
      async execute(job, { progress }) {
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
    return { store, router, worker, receive, inbox, url, advance: () => advance(), fenced, lost: () => lost, answered: () => answered,
      projected: () => projected, revoked: () => revoked };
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
      expect(await first.receive({ ...origin, id: "stop", occurredAt: new Date().toISOString(), kind: "withdraw", replyTo: "root" }))
        .toMatchObject({ disposition: "accepted", withdrawal: "pending" });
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
