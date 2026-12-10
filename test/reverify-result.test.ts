import { describe, expect, it } from "vitest";
import {
  HttpWsServer,
  PluginRegistry,
  RouterService,
  SqliteStore,
} from "../src/core/index.js";
import { PanicWorkPlugin } from "../src/plugins/panic/index.js";
import { type NotificationPayload, definePlugin } from "../src/sdk/index.js";
import { SimulatedWorkerAdapter } from "../examples/sim-worker/simulated-worker.js";
import { WorkerClient } from "../src/worker-sdk/index.js";
import { createTempDbPath, waitUntil } from "./helpers.js";

function setupCheckDrivenServer(opts: {
  dbPath: string;
  getCheckState: () => "pending" | "passed";
  onVerifyStart?: () => Promise<void> | void;
  onVerifyCount?: () => void;
}) {
  const notifications: NotificationPayload[] = [];
  const store = new SqliteStore(opts.dbPath);
  const plugins = new PluginRegistry();
  const basePanic = new PanicWorkPlugin();

  const initPromise = plugins.use(
    definePlugin({
      name: "check-driven-panic",
      register(ctx) {
        ctx.registerWorkPlugin({
          name: "panic",
          matches: (e) => basePanic.matches(e),
          deriveGroupKey: (e) => basePanic.deriveGroupKey(e),
          createInitialPlan: (e) => basePanic.createInitialPlan(e),
          async verifyResult(vCtx, result, taskInputVersion) {
            opts.onVerifyCount?.();
            await opts.onVerifyStart?.();
            if (opts.getCheckState() !== "passed") {
              return {
                status: "needs_review",
                summary: "Waiting for independent external check to pass",
                reasons: ["external_check_pending"],
              };
            }
            return basePanic.verifyResult(vCtx, result, taskInputVersion);
          },
        });
        ctx.registerNotifier({
          name: "memory",
          async notify(n) {
            notifications.push(n);
          },
        });
      },
    }),
  );

  const router = new RouterService({
    store,
    plugins,
    allowedWorkers: ["w-1"],
  });
  const server = new HttpWsServer({
    router,
    host: "127.0.0.1",
    port: 0,
    authToken: "reverify-tok",
  });

  return {
    store,
    router,
    server,
    notifications,
    async start() {
      await initPromise;
      const addr = await server.start();
      return addr;
    },
    async close() {
      await server.stop();
      store.close();
    },
  };
}

describe("Issue #3: re-verifying persisted results on VERIFYING tasks", () => {
  it("3A. transitions VERIFYING -> COMPLETED across Router restart with single dispatch and idempotent concurrency", async () => {
    const tmp = createTempDbPath("axon-reverify-");
    let checkState: "pending" | "passed" = "pending";
    let verifyCalls = 0;

    let env = setupCheckDrivenServer({
      dbPath: tmp.dbPath,
      getCheckState: () => checkState,
      onVerifyCount: () => {
        verifyCalls++;
      },
    });
    let addr = await env.start();

    const adapter = new SimulatedWorkerAdapter({ mode: "controlled" });
    const client = new WorkerClient({
      workerId: "w-1",
      routerUrl: addr.url,
      authToken: "reverify-tok",
      adapter,
      autoReconnect: false,
    });

    try {
      await client.connect();
      const { taskId } = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "auth", panicType: "panic", topFrame: "auth.go:8" },
      });

      await waitUntil(() => env.store.getTask(taskId!)?.status === "RUNNING", 5000);
      const attemptId = env.store.getTask(taskId!)!.activeAttemptId!;

      // Worker delivers v1 result while independent check is pending -> VERIFYING
      await adapter.finishAttempt(attemptId, {
        inputVersion: 1,
        conclusion: "Found nil pointer in auth middleware",
      });
      await waitUntil(() => env.store.getTask(taskId!)?.status === "VERIFYING", 3000);
      expect(verifyCalls).toBe(1);
      expect(adapter.totalStarts).toBe(1);
      expect(env.store.getTask(taskId!)!.activeAttemptId).toBeNull();
      expect(env.store.getAttempt(attemptId)!.status).toBe("COMPLETED");

      // Restart Router on the SAME disk SQLite DB
      await client.stop();
      await env.close();

      env = setupCheckDrivenServer({
        dbPath: tmp.dbPath,
        getCheckState: () => checkState,
        onVerifyCount: () => {
          verifyCalls++;
        },
      });
      addr = await env.start();

      // Still pending -> reverify keeps VERIFYING cleanly
      const stillPending = await fetch(
        `${addr.url}/api/v1/tasks/${encodeURIComponent(taskId!)}/reverify`,
        {
          method: "POST",
          headers: {
            "Content-Type": "application/json",
            Authorization: "Bearer reverify-tok",
          },
          body: JSON.stringify({ attemptId, expectedInputVersion: 1 }),
        },
      );
      expect(stillPending.status).toBe(200);
      expect(env.store.getTask(taskId!)!.status).toBe("VERIFYING");
      expect(verifyCalls).toBe(2);

      // Now independent check passes -> concurrent reverify callbacks converge cleanly!
      checkState = "passed";
      const [res1, res2] = await Promise.all([
        fetch(`${addr.url}/api/v1/tasks/${encodeURIComponent(taskId!)}/reverify`, {
          method: "POST",
          headers: {
            "Content-Type": "application/json",
            Authorization: "Bearer reverify-tok",
          },
          body: JSON.stringify({ attemptId, expectedInputVersion: 1 }),
        }),
        fetch(`${addr.url}/api/v1/tasks/${encodeURIComponent(taskId!)}/reverify`, {
          method: "POST",
          headers: {
            "Content-Type": "application/json",
            Authorization: "Bearer reverify-tok",
          },
          body: JSON.stringify({ attemptId, expectedInputVersion: 1 }),
        }),
      ]);
      expect(res1.status).toBe(200);
      expect(res2.status).toBe(200);
      expect(env.store.getTask(taskId!)!.status).toBe("COMPLETED");
      expect(adapter.totalStarts).toBe(1);
      expect(env.store.listAttemptsByTask(taskId!)).toHaveLength(1);
      expect(verifyCalls).toBe(3);

      // Repeat callback after COMPLETED is idempotent and does not duplicate notifications
      const res3 = await fetch(
        `${addr.url}/api/v1/tasks/${encodeURIComponent(taskId!)}/reverify`,
        {
          method: "POST",
          headers: {
            "Content-Type": "application/json",
            Authorization: "Bearer reverify-tok",
          },
          body: JSON.stringify({ attemptId, expectedInputVersion: 1 }),
        },
      );
      expect(res3.status).toBe(200);
      expect((await res3.json()).idempotent).toBe(true);
      expect(verifyCalls).toBe(3);
      const verifiedNotifications = env.store
        .listNotificationsByTask(taskId!)
        .filter((n) => n.idempotencyKey === `result:${attemptId}:verified:v1`);
      expect(verifiedNotifications).toHaveLength(1);
    } finally {
      await client.stop();
      await env.close();
      tmp.cleanup();
    }
  });

  it("3B. prevents stale v1 reverify from completing Task when substantive input arrives before or during reverify", async () => {
    const tmp = createTempDbPath("axon-reverify-stale-");
    let checkState: "pending" | "passed" = "pending";
    let gateEntered: (() => void) | null = null;
    let releaseGate: (() => void) | null = null;

    const env = setupCheckDrivenServer({
      dbPath: tmp.dbPath,
      getCheckState: () => checkState,
      async onVerifyStart() {
        if (gateEntered) {
          gateEntered();
          await new Promise<void>((r) => {
            releaseGate = r;
          });
        }
      },
    });
    const addr = await env.start();

    const adapter = new SimulatedWorkerAdapter({ mode: "controlled" });
    const client = new WorkerClient({
      workerId: "w-1",
      routerUrl: addr.url,
      authToken: "reverify-tok",
      adapter,
      autoReconnect: false,
    });

    try {
      await client.connect();
      const { taskId } = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "stale", panicType: "panic", topFrame: "s.go:3" },
      });
      await waitUntil(() => env.store.getTask(taskId!)?.status === "RUNNING", 5000);
      const attemptId = env.store.getTask(taskId!)!.activeAttemptId!;

      await adapter.finishAttempt(attemptId, { inputVersion: 1 });
      await waitUntil(() => env.store.getTask(taskId!)?.status === "VERIFYING", 3000);

      // Pause async verifyResult on reverify while user appends substantive input -> v2
      checkState = "passed";
      const enteredPromise = new Promise<void>((r) => {
        gateEntered = r;
      });
      const reverifyFetch = fetch(
        `${addr.url}/api/v1/tasks/${encodeURIComponent(taskId!)}/reverify`,
        {
          method: "POST",
          headers: {
            "Content-Type": "application/json",
            Authorization: "Bearer reverify-tok",
          },
          body: JSON.stringify({ attemptId, expectedInputVersion: 1 }),
        },
      );
      await enteredPromise;

      await env.router.appendUserInput(taskId!, {
        content: "New stack frame from production node-2",
        substantive: true,
      });
      releaseGate!();

      const resp = await reverifyFetch;
      expect(resp.status).toBe(200);
      const body = (await resp.json()) as { decision: { status: string } };
      expect(body.decision.status).toBe("stale");
      expect(env.store.getTask(taskId!)!.status).toBe("VERIFYING");
      expect(env.store.getTask(taskId!)!.inputVersion).toBe(2);
      expect(
        JSON.parse(env.store.getAttempt(attemptId)!.resultJson!).conclusion,
      ).toBeTruthy();

      // Calling reverify again with old version stays stale and never completes Task
      const staleAgain = await fetch(
        `${addr.url}/api/v1/tasks/${encodeURIComponent(taskId!)}/reverify`,
        {
          method: "POST",
          headers: {
            "Content-Type": "application/json",
            Authorization: "Bearer reverify-tok",
          },
          body: JSON.stringify({ attemptId, expectedInputVersion: 1 }),
        },
      );
      expect(staleAgain.status).toBe(200);
      expect((await staleAgain.json()).decision.status).toBe("stale");
      expect(env.store.getTask(taskId!)!.status).toBe("VERIFYING");
    } finally {
      releaseGate?.();
      await client.stop();
      await env.close();
      tmp.cleanup();
    }
  });

  it("3C. enforces auth, schema boundaries (no caller-supplied verified), and cancellation guard", async () => {
    const tmp = createTempDbPath("axon-reverify-auth-");
    let checkState: "pending" | "passed" = "pending";
    const env = setupCheckDrivenServer({
      dbPath: tmp.dbPath,
      getCheckState: () => checkState,
    });
    const addr = await env.start();
    const adapter = new SimulatedWorkerAdapter({ mode: "controlled" });
    const client = new WorkerClient({
      workerId: "w-1",
      routerUrl: addr.url,
      authToken: "reverify-tok",
      adapter,
      autoReconnect: false,
    });

    try {
      await client.connect();
      const { taskId } = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "guard", panicType: "panic", topFrame: "g.go:5" },
      });
      await waitUntil(() => env.store.getTask(taskId!)?.status === "RUNNING", 5000);
      const attemptId = env.store.getTask(taskId!)!.activeAttemptId!;
      await adapter.finishAttempt(attemptId, { inputVersion: 1 });
      await waitUntil(() => env.store.getTask(taskId!)?.status === "VERIFYING", 3000);

      // Missing auth -> 401
      const unauth = await fetch(
        `${addr.url}/api/v1/tasks/${encodeURIComponent(taskId!)}/reverify`,
        {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ attemptId, expectedInputVersion: 1 }),
        },
      );
      expect(unauth.status).toBe(401);

      // Even if caller injects extra fields like status:"verified", plugin still governs!
      const forcedAttempt = await fetch(
        `${addr.url}/api/v1/tasks/${encodeURIComponent(taskId!)}/reverify`,
        {
          method: "POST",
          headers: {
            "Content-Type": "application/json",
            Authorization: "Bearer reverify-tok",
          },
          body: JSON.stringify({
            attemptId,
            expectedInputVersion: 1,
            status: "verified",
          }),
        },
      );
      expect(forcedAttempt.status).toBe(200);
      expect((await forcedAttempt.json()).decision.status).toBe("needs_review");
      expect(env.store.getTask(taskId!)!.status).toBe("VERIFYING");

      // Cancel task, then reverify -> stays CANCELLED and preserves evidence
      env.router.requestCancel(taskId!, "no longer needed");
      expect(env.store.getTask(taskId!)!.status).toBe("CANCELLED");

      checkState = "passed";
      const afterCancel = await fetch(
        `${addr.url}/api/v1/tasks/${encodeURIComponent(taskId!)}/reverify`,
        {
          method: "POST",
          headers: {
            "Content-Type": "application/json",
            Authorization: "Bearer reverify-tok",
          },
          body: JSON.stringify({ attemptId, expectedInputVersion: 1 }),
        },
      );
      expect(afterCancel.status).toBe(200);
      expect((await afterCancel.json()).decision.status).toBe("stale");
      expect(env.store.getTask(taskId!)!.status).toBe("CANCELLED");
      expect(env.store.getAttempt(attemptId)!.resultJson).not.toBeNull();
    } finally {
      await client.stop();
      await env.close();
      tmp.cleanup();
    }
  });
});
