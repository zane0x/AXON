import { describe, expect, it } from "vitest";
import {
  HttpWsServer,
  PluginRegistry,
  RouterService,
  SqliteStore,
} from "../src/core/index.js";
import { PanicWorkPlugin } from "../src/plugins/panic/index.js";
import {
  type DecisionPolicy,
  type NotificationPayload,
  definePlugin,
} from "../src/sdk/index.js";
import { SimulatedWorkerAdapter } from "../examples/sim-worker/simulated-worker.js";
import { WorkerClient } from "../src/worker-sdk/index.js";
import { createTempDbPath, waitUntil } from "./helpers.js";

async function setupSupersededEnv(opts: {
  dbPath: string;
  shouldVerifyPass: (attemptId: string) => Promise<boolean> | boolean;
  policy?: DecisionPolicy;
}) {
  const notifications: NotificationPayload[] = [];
  const store = new SqliteStore(opts.dbPath);
  const plugins = new PluginRegistry();
  const basePanic = new PanicWorkPlugin();

  await plugins.use(
    definePlugin({
      name: "supersede-test-plugin",
      register(ctx) {
        ctx.registerWorkPlugin({
          name: "panic",
          matches: (e) => basePanic.matches(e),
          deriveGroupKey: (e) => basePanic.deriveGroupKey(e),
          createInitialPlan: (e) => basePanic.createInitialPlan(e),
          async verifyResult(vCtx, result, taskInputVersion) {
            const lastAttempt = vCtx.attempts[vCtx.attempts.length - 1];
            const metadataAttemptId =
              typeof result.metadata?.attemptId === "string"
                ? result.metadata.attemptId
                : lastAttempt?.attemptId ?? "";
            const passed = await opts.shouldVerifyPass(metadataAttemptId);
            if (!passed) {
              return {
                status: "needs_review",
                summary: "Independent verification pending",
                reasons: ["independent_check_pending"],
              };
            }
            return basePanic.verifyResult(vCtx, result, taskInputVersion);
          },
        });
        if (opts.policy && ctx.registerDecisionPolicy) {
          ctx.registerDecisionPolicy(opts.policy);
        }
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
    authToken: "sup-tok",
  });
  const addr = await server.start();

  return {
    store,
    router,
    server,
    addr,
    notifications,
    async close() {
      await server.stop();
      store.close();
    },
  };
}

describe("Issue #8: prevent reverifying superseded attempt at same inputVersion", () => {
  it("8A. blocks reverify on Attempt A after rework Attempt B delivers at same inputVersion, including after Router restart", async () => {
    const tmp = createTempDbPath("axon-sup-8a-");
    const passedAttempts = new Set<string>();
    let targetReverifyAttempt: string | null = null;

    const policy: DecisionPolicy = {
      name: "rework-and-reverify-policy",
      decide(ctx) {
        if (
          ctx.trigger.kind === "external_event" &&
          ctx.trigger.payload?.kind === "trigger_rework"
        ) {
          return {
            action: "rework",
            expectedInputVersion: ctx.task.inputVersion,
            reason: "Dispatch rework attempt B at same inputVersion",
            idempotencyKey: "rework-B",
            reworkInstructions: "Produce updated fix B",
          };
        }
        if (
          ctx.trigger.kind === "external_event" &&
          ctx.trigger.payload?.kind === "policy_reverify_stale" &&
          targetReverifyAttempt
        ) {
          return {
            action: "reverify_result",
            expectedInputVersion: ctx.task.inputVersion,
            reason: "Attempt stale reverify via policy",
            reverify: {
              attemptId: targetReverifyAttempt,
              expectedInputVersion: ctx.task.inputVersion,
            },
          };
        }
        return {
          action: "noop",
          expectedInputVersion: ctx.task.inputVersion,
          reason: "Idle",
        };
      },
    };

    let env = await setupSupersededEnv({
      dbPath: tmp.dbPath,
      shouldVerifyPass: (attId) => passedAttempts.has(attId),
      policy,
    });
    let adapter = new SimulatedWorkerAdapter({ mode: "controlled" });
    let client = new WorkerClient({
      workerId: "w-1",
      routerUrl: env.addr.url,
      authToken: "sup-tok",
      adapter,
      autoReconnect: false,
    });

    try {
      await client.connect();

      const { taskId } = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        subscriptionKey: "sub-sup-8a",
        payload: {
          service: "orders",
          panicType: "panic",
          topFrame: "orders.go:10",
        },
      });
      await waitUntil(() => env.store.getTask(taskId!)?.status === "RUNNING", 4000);
      const attemptA = env.store.getTask(taskId!)!.activeAttemptId!;

      // Attempt A delivers at v1 -> VERIFYING (check pending)
      await adapter.finishAttempt(attemptA, {
        inputVersion: 1,
        conclusion: "Diagnosis A",
        metadata: { attemptId: attemptA },
      });
      await waitUntil(() => env.store.getTask(taskId!)?.status === "VERIFYING", 3000);

      // Rework Attempt B dispatched at SAME inputVersion = 1
      await env.router.ingestEvent({
        source: "github",
        kind: "trigger_rework",
        subscriptionKey: "sub-sup-8a",
      });
      await waitUntil(
        () =>
          env.store.getTask(taskId!)?.status === "RUNNING" &&
          env.store.getTask(taskId!)?.activeAttemptId !== null,
        4000,
      );
      const attemptB = env.store.getTask(taskId!)!.activeAttemptId!;
      expect(attemptB).not.toBe(attemptA);
      expect(env.store.getTask(taskId!)!.inputVersion).toBe(1);

      // Attempt B delivers at SAME inputVersion = 1 -> VERIFYING, activeAttemptId = null
      await adapter.finishAttempt(attemptB, {
        inputVersion: 1,
        conclusion: "Diagnosis B",
        metadata: { attemptId: attemptB },
      });
      await waitUntil(
        () =>
          env.store.getTask(taskId!)?.status === "VERIFYING" &&
          env.store.getTask(taskId!)?.activeAttemptId === null,
        3000,
      );

      // Independent checker later passes Attempt A (late receipt), while Attempt B still hasn't passed!
      passedAttempts.add(attemptA);

      // 1. Operator HTTP reverify targeting stale Attempt A MUST NOT complete Task
      const staleHttpRes = await fetch(
        `${env.addr.url}/api/v1/tasks/${encodeURIComponent(taskId!)}/reverify`,
        {
          method: "POST",
          headers: {
            "Content-Type": "application/json",
            Authorization: "Bearer sup-tok",
          },
          body: JSON.stringify({ attemptId: attemptA, expectedInputVersion: 1 }),
        },
      );
      expect(staleHttpRes.status).toBe(200);
      const staleHttpBody = (await staleHttpRes.json()) as {
        task: { status: string };
        decision: { status: string; reasons: string[] };
      };
      expect(staleHttpBody.decision.status).toBe("stale");
      expect(staleHttpBody.decision.reasons).toContain("superseded_attempt");
      expect(env.store.getTask(taskId!)!.status).toBe("VERIFYING");

      // 2. Policy reverify_result targeting stale Attempt A MUST ALSO mark stale, not complete Task
      targetReverifyAttempt = attemptA;
      await env.router.ingestEvent({
        source: "ci",
        kind: "policy_reverify_stale",
        subscriptionKey: "sub-sup-8a",
      });
      expect(env.store.getTask(taskId!)!.status).toBe("VERIFYING");
      expect(
        env.store
          .listDecisionsByTask(taskId!)
          .some((d) => d.proposedAction === "reverify_result" && d.status === "stale"),
      ).toBe(true);

      // 3. Restart Router on same SQLite WAL -> A is STILL superseded & preserved; B can complete idempotently!
      await client.stop();
      await env.close();

      env = await setupSupersededEnv({
        dbPath: tmp.dbPath,
        shouldVerifyPass: (attId) => passedAttempts.has(attId),
        policy,
      });
      await env.router.startupRecovery();

      const afterRestartA = await env.router.reverifyAttempt(taskId!, {
        attemptId: attemptA,
        expectedInputVersion: 1,
      });
      expect(afterRestartA.decision.status).toBe("stale");
      expect(env.store.getTask(taskId!)!.status).toBe("VERIFYING");
      // Evidence & result of A preserved for inspection
      expect(env.store.getAttempt(attemptA)!.resultJson).toContain("Diagnosis A");

      // Now B passes independent verification -> completes cleanly & repeat is idempotent
      passedAttempts.add(attemptB);
      const bComplete = await env.router.reverifyAttempt(taskId!, {
        attemptId: attemptB,
        expectedInputVersion: 1,
      });
      expect(bComplete.decision.status).toBe("verified");
      expect(bComplete.task.status).toBe("COMPLETED");

      const bIdempotent = await env.router.reverifyAttempt(taskId!, {
        attemptId: attemptB,
        expectedInputVersion: 1,
      });
      expect(bIdempotent.idempotent).toBe(true);
      expect(bIdempotent.task.status).toBe("COMPLETED");
    } finally {
      await client.stop();
      await env.close();
      tmp.cleanup();
    }
  });

  it("8B. in-flight reverify(A) checks ownership again before committing if B delivers while verifyResult awaits", async () => {
    const tmp = createTempDbPath("axon-sup-8b-");
    let releaseVerifyA: (() => void) | null = null;
    const passedAttempts = new Set<string>();

    const policy: DecisionPolicy = {
      name: "race-rework-policy",
      decide(ctx) {
        if (
          ctx.trigger.kind === "external_event" &&
          ctx.trigger.payload?.kind === "trigger_rework"
        ) {
          return {
            action: "rework",
            expectedInputVersion: ctx.task.inputVersion,
            reason: "Dispatch rework while A verifies",
            reworkInstructions: "Supersede A",
          };
        }
        return {
          action: "noop",
          expectedInputVersion: ctx.task.inputVersion,
          reason: "Idle",
        };
      },
    };

    let attemptAId = "";
    const env = await setupSupersededEnv({
      dbPath: tmp.dbPath,
      async shouldVerifyPass(attId) {
        if (attId === attemptAId && passedAttempts.has(attId)) {
          await new Promise<void>((resolve) => {
            releaseVerifyA = resolve;
          });
        }
        return passedAttempts.has(attId);
      },
      policy,
    });
    const adapter = new SimulatedWorkerAdapter({ mode: "controlled" });
    const client = new WorkerClient({
      workerId: "w-1",
      routerUrl: env.addr.url,
      authToken: "sup-tok",
      adapter,
      autoReconnect: false,
    });

    try {
      await client.connect();
      const { taskId } = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        subscriptionKey: "sub-sup-8b",
        payload: { service: "pay", panicType: "panic", topFrame: "pay.go:5" },
      });
      await waitUntil(() => env.store.getTask(taskId!)?.status === "RUNNING", 4000);
      attemptAId = env.store.getTask(taskId!)!.activeAttemptId!;

      await adapter.finishAttempt(attemptAId, {
        inputVersion: 1,
        conclusion: "Diagnosis A",
        metadata: { attemptId: attemptAId },
      });
      await waitUntil(() => env.store.getTask(taskId!)?.status === "VERIFYING", 3000);

      // Start async reverify(A) which pauses inside verifyResult
      passedAttempts.add(attemptAId);
      const reverifyAPromise = env.router.reverifyAttempt(taskId!, {
        attemptId: attemptAId,
        expectedInputVersion: 1,
      });
      await waitUntil(() => releaseVerifyA !== null, 2000);

      // While A is evaluating, dispatch rework B and deliver B's result (same v1, pending verification)
      await env.router.ingestEvent({
        source: "github",
        kind: "trigger_rework",
        subscriptionKey: "sub-sup-8b",
      });
      await waitUntil(
        () =>
          env.store.getTask(taskId!)?.status === "RUNNING" &&
          env.store.getTask(taskId!)?.activeAttemptId !== null,
        4000,
      );
      const attemptBId = env.store.getTask(taskId!)!.activeAttemptId!;
      await adapter.finishAttempt(attemptBId, {
        inputVersion: 1,
        conclusion: "Diagnosis B",
        metadata: { attemptId: attemptBId },
      });
      await waitUntil(
        () =>
          env.store.getTask(taskId!)?.status === "VERIFYING" &&
          env.store.getTask(taskId!)?.activeAttemptId === null,
        3000,
      );

      // Release A's async verifyResult ("verified") -> commit check MUST see B superseded A!
      releaseVerifyA!();
      const outcomeA = await reverifyAPromise;
      expect(outcomeA.decision.status).toBe("stale");
      expect(outcomeA.decision.reasons).toContain("superseded_attempt");
      expect(env.store.getTask(taskId!)!.status).toBe("VERIFYING");

      // Only verifying B completes the task
      passedAttempts.add(attemptBId);
      const outcomeB = await env.router.reverifyAttempt(taskId!, {
        attemptId: attemptBId,
        expectedInputVersion: 1,
      });
      expect(outcomeB.decision.status).toBe("verified");
      expect(outcomeB.task.status).toBe("COMPLETED");
    } finally {
      await client.stop();
      await env.close();
      tmp.cleanup();
    }
  });
});
