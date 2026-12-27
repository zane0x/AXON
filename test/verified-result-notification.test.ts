import { describe, expect, it } from "vitest";
import { PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import { panicPlugin } from "../src/plugins/panic/index.js";
import type { Notifier } from "../src/sdk/index.js";
import { createTempDbPath } from "./helpers.js";

async function setup(path = ":memory:") {
  const store = new SqliteStore(path);
  const plugins = new PluginRegistry();
  await plugins.use(panicPlugin);
  const router = new RouterService({ store, plugins, allowedWorkers: ["worker"] });
  const listen = (...sinks: Notifier[]) => plugins.use({
    name: "receivers", register(ctx) { for (const sink of sinks) ctx.registerNotifier(sink); },
  });
  const timestamp = new Date().toISOString();
  await router.registerWorker({
    type: "worker.register", workerId: "worker", messageId: "register", timestamp, activeExecutions: [], trackedAttempts: [],
    capabilities: { runtime: "test", resources: [], supportsQuery: false, supportsCancel: false,
      supportsResume: false, supportsAppendInput: false, inputAckGranularity: "processed", maxConcurrency: 3 },
  });
  async function admit(service: string) {
    const { taskId } = await router.ingestEvent({ source: "test", kind: "panic_alert", payload: { service } });
    const attemptId = store.getTask(taskId!)!.activeAttemptId!;
    const assignment = store.listMessagesByTask(taskId!).find(m => m.msgType === "attempt.assign")!;
    const target = { taskId: taskId!, attemptId, timestamp };
    await router.handleWorkerMessage("worker", { type: "attempt.accept", ...target,
      messageId: "accept-" + service, inReplyTo: assignment.messageId, accepted: true });
    return {
      key: `result:${attemptId}:verified:v1`,
      finish: () => router.handleWorkerMessage("worker", {
        type: "attempt.result", ...target, messageId: "result-" + service, inputVersion: 1,
        evidence: ["stack_frame", "code_location"].map(kind => ({ id: kind, kind, source: service, excerpt: "entry" })),
        conclusion: service, artifacts: [], unresolved: [],
      }),
    };
  }
  return { store, router, plugins, listen, admit, flush: () => router.flushPendingNotifications() };
}

describe("ordinary verified result notifications (#188)", () => {
  it.each(["immediate", "blocked"])("fans out simultaneous results once per receiver (%s)", async mode => {
    const env = await setup();
    let release!: () => void, entered!: () => void;
    const started = new Promise<void>(resolve => { entered = resolve; });
    const blocked = new Promise<void>(resolve => { release = resolve; });
    const calls: string[] = [];
    try {
      const jobs = [await env.admit("a"), await env.admit("b"), await env.admit("c")];
      await env.listen(
        { name: "first", async notify(p) {
          calls.push("first " + p.idempotencyKey);
          if (calls.length === jobs.length) entered();
          if (mode === "blocked") await blocked;
        } },
        { name: "second", async notify(p) { calls.push("second " + p.idempotencyKey); } },
      );
      const completing = Promise.all(jobs.map(job => job.finish()));
      // Capture which results progress before allowing any blocked callback to finish.
      if (mode === "blocked") await started;
      const beforeRelease = calls.slice();
      const pending = env.store.listPendingNotifications();
      release();
      expect(await completing).toMatchObject(jobs.map(() => ({ stage: "processed" })));
      if (mode === "blocked") {
        expect(beforeRelease.sort()).toEqual(jobs.map(j => "first " + j.key).sort());
        expect(pending).toHaveLength(3);
      }
      await env.flush();
      for (const { key } of jobs) {
        expect(calls.filter(c => c.endsWith(key))).toEqual(["first " + key, "second " + key]);
        expect(env.store.getNotificationByIdempotencyKey(key)?.status).toBe("sent");
      }
      expect(calls).toHaveLength(6);
    } finally { release(); env.store.close(); }
  });

  it("skips the active row on reentry and rechecks later rows in the oldest snapshot", async () => {
    const env = await setup();
    try {
      // Start with two durable pending results and no recipients.
      for (const label of ["a", "b"]) await (await env.admit(label)).finish();
      const keys = env.store.listPendingNotifications().map(row => row.idempotencyKey);
      expect(keys).toHaveLength(2);
      const calls: string[] = [];
      let nested: string[] = [];
      await env.listen({ name: "nested", async notify(p) {
        calls.push(p.idempotencyKey);
        if (calls.length === 1) {
          await env.flush();
          nested = env.store.listPendingNotifications().map(row => row.idempotencyKey);
        }
      } });
      await env.flush();
      expect(nested).toEqual([keys[0]]);
      expect(calls).toEqual(keys);
      expect(env.store.listPendingNotifications()).toEqual([]);
    } finally { env.store.close(); }
  });

  it.each(["live", "startup"])("retries a failed call with the original key (%s)", async mode => {
    const tmp = createTempDbPath();
    const env = await setup(tmp.dbPath);
    let store = env.store;
    try {
      const calls: string[] = [];
      await env.listen({ name: "retry", async notify(p) {
        calls.push(p.idempotencyKey);
        if (calls.length === 1) throw new Error("offline");
      } });
      const job = await env.admit("retry");
      expect(await job.finish()).toMatchObject({ stage: "processed" });
      expect(store.listPendingNotifications()).toMatchObject([{ idempotencyKey: job.key }]);
      if (mode === "live") {
        await Promise.all([env.flush(), env.flush()]);
        expect(store.getNotificationByIdempotencyKey(job.key)?.status).toBe("sent");
      }
      store.close();
      store = new SqliteStore(tmp.dbPath);
      const restarted = new RouterService({ store, plugins: env.plugins, allowedWorkers: ["worker"] });
      await restarted.startupRecovery();
      expect(store.getNotificationByIdempotencyKey(job.key)?.status).toBe("sent");
      await restarted.flushPendingNotifications();
      expect(calls).toEqual([job.key, job.key]);
    } finally { store.close(); tmp.cleanup(); }
  });
});
