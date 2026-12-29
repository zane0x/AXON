import crypto from "node:crypto";
import { describe, expect, it } from "vitest";
import { HttpWsServer, PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import { PanicWorkPlugin } from "../src/plugins/panic/index.js";
import type { AttemptAssignMessage, AttemptQueryMessage, AttemptResultPayload, WorkerSyncResponse } from "../src/protocol/index.js";
import { definePlugin } from "../src/sdk/index.js";
import { createTempDbPath, waitUntil } from "./helpers.js";

const envelope = () => ({ messageId: crypto.randomUUID(), timestamp: new Date().toISOString() });
const capabilities = {
  runtime: "replay-fixture", resources: [], supportsAppendInput: false, supportsQuery: true,
  supportsCancel: false, supportsResume: false, inputAckGranularity: "received", maxConcurrency: 1,
};
const proof = (label: string, unresolved: string[] = []): AttemptResultPayload => ({
  inputVersion: 1, conclusion: `Diagnosis for ${label}`, unresolved, artifacts: [],
  evidence: ["stack_frame", "code_location"].map(kind => ({ id: `${label}-${kind}`, kind, source: "fixture", excerpt: "worker.go:10" })),
  metadata: { fixture: label, extra: { a: 1, b: 2 } },
});

async function start(dbPath: string, beforeVerify?: () => Promise<void>) {
  const store = new SqliteStore(dbPath);
  const plugins = new PluginRegistry();
  const panic = new PanicWorkPlugin();
  const calls = { verifies: 0, notifications: 0 };
  await plugins.use(definePlugin({
    name: "result-replay-fixture",
    register(ctx) {
      ctx.registerWorkPlugin({
        name: panic.name,
        matches: panic.matches.bind(panic),
        deriveGroupKey: panic.deriveGroupKey.bind(panic),
        createInitialPlan: panic.createInitialPlan.bind(panic),
        onEvent: panic.onEvent.bind(panic),
        async verifyResult(ctx, result, version) {
          calls.verifies++;
          await beforeVerify?.();
          return panic.verifyResult(ctx, result, version);
        },
      });
      ctx.registerDecisionPolicy?.({
        name: "external-rework",
        matches: ctx => ctx.trigger.kind === "external_event" && ctx.task.status === "VERIFYING",
        decide(ctx) {
          return { action: "rework", reason: "new feedback", expectedInputVersion: ctx.task.inputVersion,
            idempotencyKey: "fixture-rework", reworkInstructions: "Verify the missing detail" };
        },
      });
      ctx.registerNotifier({ name: "counter", async notify() { calls.notifications++; } });
    },
  }));
  const router = new RouterService({ store, plugins, allowedWorkers: ["w"], heartbeatIntervalMs: 60_000 });
  const server = new HttpWsServer({ router, host: "127.0.0.1", port: 0, authToken: "token" });
  const addr = await server.start();
  const post = async (path: string, body: object) => {
    const r = await fetch(addr.url + "/api/v1/" + path, { method: "POST",
      headers: { authorization: "Bearer token", "content-type": "application/json" }, body: JSON.stringify(body) });
    expect(r.ok, path).toBe(true);
    return r.json();
  };
  const sync = async () => await post("workers/w/sync", { capabilities }) as WorkerSyncResponse;
  const send = (body: object) => post("workers/w/messages", body);
  const alert = (service: string) => post("events", { source: "alertmanager", kind: "panic_alert",
    payload: { service, panicType: "fixture", topFrame: "worker.go:10", requiredResources: [] } });
  const assign = async (taskId: string) => (await sync()).pendingMessages.find(
    (m): m is AttemptAssignMessage => m.type === "attempt.assign" && m.packet.taskId === taskId,
  )!;
  const recover = async (attemptId: string) => {
    router.onWorkerDisconnect("w");
    return (await sync()).pendingMessages.find(
      (m): m is AttemptQueryMessage => m.type === "attempt.query" && m.attemptId === attemptId,
    )!;
  };
  const accept = (m: AttemptAssignMessage) => send({ ...envelope(), type: "attempt.accept",
    taskId: m.packet.taskId, attemptId: m.packet.attemptId, inReplyTo: m.messageId, accepted: true });
  const direct = (m: AttemptAssignMessage, payload: AttemptResultPayload) => send({ ...envelope(),
    type: "attempt.result", taskId: m.packet.taskId, attemptId: m.packet.attemptId, ...payload });
  const recovered = (q: AttemptQueryMessage, payload: AttemptResultPayload) => send({ ...envelope(),
    type: "attempt.query_response", queryId: q.queryId, inReplyTo: q.messageId, attemptId: q.attemptId,
    querySupported: true, found: true, state: "completed", result: payload });
  return { router, store, calls, sync, alert, assign, recover, accept, direct, recovered,
    async close() { await server.stop(); store.close(); } };
}

describe("terminal Attempt result replay", () => {
  it.each([false, true])("preserves queued rework and the original evidence (restart=%s)", async restart => {
    const db = createTempDbPath("axon-result-replay-");
    let env = await start(db.dbPath);
    try {
      await env.sync();
      const a = (await env.alert("A")).taskId as string;
      const b = (await env.alert("B")).taskId as string;
      const first = await env.assign(a);
      await env.accept(first);
      const qa = await env.recover(first.packet.attemptId);
      expect(qa).toBeDefined();
      const initial = proof("A", ["Need another observation"]);
      expect((await env.direct(first, initial)).stage).toBe("processed");
      const onlySlot = await env.assign(b);
      await env.accept(onlySlot);
      await env.alert("A");
      const before = env.store.getAttempt(first.packet.attemptId)!;
      const notesBefore = env.store.listNotificationsByTask(a).length;
      expect(env.store.getTask(a)?.status).toBe("OPEN");
      expect(env.store.listAttemptsByTask(a)).toHaveLength(1);
      const applied = env.store.listDecisionsByTask(a);
      expect(applied.map(d => [d.proposedAction, d.status])).toEqual([["rework", "applied"]]);

      if (restart) {
        await env.close();
        env = await start(db.dbPath);
      }
      const callsBeforeReplay = env.calls.verifies;
      const reordered = { ...initial, metadata: { extra: { b: 2, a: 1 }, fixture: "A" } };
      const firstReplay = restart ? await env.recovered(qa, reordered) : await env.direct(first, initial);
      expect(env.store.getTask(a)?.status).toBe("OPEN");
      expect(firstReplay.stage).toBe("duplicate");
      const secondReplay = restart ? await env.direct(first, initial) : await env.recovered(qa, reordered);
      expect(secondReplay.stage).toBe("duplicate");
      const conflict = await env.direct(first, { ...initial, conclusion: "Contradictory evidence" });
      expect(conflict).toMatchObject({ stage: "rejected", detail: expect.stringContaining("conflicting result") });
      expect(env.calls.verifies).toBe(callsBeforeReplay);
      expect(env.store.getTask(a)?.status).toBe("OPEN");
      expect(env.store.getAttempt(first.packet.attemptId)).toEqual(before);
      expect(env.store.listDecisionsByTask(a)).toEqual(applied);
      expect(env.store.listNotificationsByTask(a)).toHaveLength(notesBefore);
      expect(env.store.getMessage(conflict.targetMessageId)).toMatchObject({
        deliveryState: "rejected", detail: expect.stringContaining("conflicting result"),
        payloadJson: expect.stringContaining("Contradictory evidence"),
      });

      if (restart) {
        const qb = await env.recover(onlySlot.packet.attemptId);
        expect(qb).toBeDefined();
        await env.recovered(qb, proof("B"));
      } else {
        await env.direct(onlySlot, proof("B"));
      }
      expect(env.store.getTask(a)?.status).toBe("DISPATCHING");
      const next = await env.assign(a);
      expect(next.packet.attemptId).not.toBe(first.packet.attemptId);
      expect(next.packet.context.reworkInstructions).toBe("Verify the missing detail");
      expect(env.store.listAttemptsByTask(a)).toHaveLength(2);
    } finally { await env.close(); db.cleanup(); }
  });

  it("rechecks the stored result after an async verifier returns", async () => {
    let release: (() => void) | undefined;
    let firstCall = true;
    const env = await start(":memory:", async () => {
      if (!firstCall) return;
      firstCall = false;
      await new Promise<void>(r => { release = r; });
    });
    try {
      await env.sync();
      const a = (await env.alert("A")).taskId as string;
      const b = (await env.alert("B")).taskId as string;
      const first = await env.assign(a);
      await env.accept(first);
      const q = await env.recover(first.packet.attemptId);
      const original = proof("A", ["Need another observation"]);
      const inFlight = env.recovered(q, original);
      await waitUntil(() => !!release);
      expect((await env.direct(first, original)).stage).toBe("processed");
      expect(env.store.getTask(b)?.status).toBe("DISPATCHING");
      await env.alert("A");
      expect(env.store.getTask(a)?.status).toBe("OPEN");
      release!();
      expect((await inFlight).stage).toBe("duplicate");
      expect(env.store.getTask(a)?.status).toBe("OPEN");
      expect(env.store.listDecisionsByTask(a)).toHaveLength(1);
      expect(JSON.parse(env.store.getAttempt(first.packet.attemptId)!.evidenceJson)).toHaveLength(2);
      expect(env.store.listNotificationsByTask(a)).toHaveLength(1);
    } finally { release?.(); await env.close(); }
  });
});
