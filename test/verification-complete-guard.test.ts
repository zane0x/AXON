import { describe, expect, it } from "vitest";
import {
  HttpWsServer,
  PluginRegistry,
  RouterService,
  SqliteStore,
} from "../src/core/index.js";
import { PanicWorkPlugin } from "../src/plugins/panic/index.js";
import {
  type DecisionActionKind,
  type DecisionPolicy,
  type DecisionPolicyContext,
  type NotificationPayload,
  type WorkPlugin,
  definePlugin,
} from "../src/sdk/index.js";
import { SimulatedWorkerAdapter } from "../examples/sim-worker/simulated-worker.js";
import { WorkerClient } from "../src/worker-sdk/index.js";
import { createTempDbPath, waitUntil } from "./helpers.js";

describe("Issue #9: disallow complete_task while verification is pending or unverified", () => {
  it("9A & 9B. VERIFYING + needs_review excludes complete_task from allowedActions & rejects premature completion, then reverify_result completes cleanly", async () => {
    const tmp = createTempDbPath("axon-guard-9ab-");
    let checkPassed = false;
    let tryPrematureComplete = false;
    const observedSnapshots: Array<{
      triggerKind: string;
      status: string;
      verificationStatus?: string;
      allowedActions: DecisionActionKind[];
    }> = [];
    const basePanic = new PanicWorkPlugin();
    const notifications: NotificationPayload[] = [];
    const store = new SqliteStore(tmp.dbPath);
    const plugins = new PluginRegistry();

    const sharedPolicy: DecisionPolicy = {
      name: "shared-guard-policy",
      decide(ctx: DecisionPolicyContext) {
        observedSnapshots.push({
          triggerKind: ctx.trigger.kind,
          status: ctx.task.status,
          verificationStatus: ctx.latestResult?.verification?.status,
          allowedActions: [...ctx.allowedActions],
        });

        if (tryPrematureComplete && ctx.trigger.kind === "external_event") {
          return {
            action: "complete_task",
            expectedInputVersion: ctx.task.inputVersion,
            reason: "Test premature complete_task rejection",
          };
        }

        if (
          ctx.trigger.kind === "external_event" &&
          ctx.trigger.payload?.kind === "ci_passed" &&
          ctx.latestResult
        ) {
          return {
            action: "reverify_result",
            expectedInputVersion: ctx.task.inputVersion,
            reason: "Independent check passed; invoke reverify_result",
            idempotencyKey: `reverify:${ctx.latestResult.attemptId}`,
            reverify: {
              attemptId: ctx.latestResult.attemptId,
              expectedInputVersion: ctx.latestResult.inputVersion,
            },
          };
        }

        return {
          action: "noop",
          expectedInputVersion: ctx.task.inputVersion,
          reason: "Wait for check",
        };
      },
    };

    await plugins.use(
      definePlugin({
        name: "verified-and-unverified-plugins",
        register(ctx) {
          // Verified workflow (default requiresVerification = true)
          ctx.registerWorkPlugin({
            name: "panic",
            matches: (e) => basePanic.matches(e),
            deriveGroupKey: (e) => basePanic.deriveGroupKey(e),
            createInitialPlan: (e) => basePanic.createInitialPlan(e),
            verifyResult(vCtx, res, v) {
              if (!checkPassed) {
                return {
                  status: "needs_review",
                  summary: "Independent check still pending",
                  reasons: ["independent_check_pending"],
                };
              }
              return basePanic.verifyResult(vCtx, res, v);
            },
          });

          // Explicit non-verification workflow sharing the same DecisionPolicy
          const advisoryPlugin: WorkPlugin = {
            name: "advisory-note",
            requiresVerification: false,
            matches: (e) => e.kind === "advisory_request",
            deriveGroupKey: () => undefined,
            createInitialPlan: () => ({
              title: "Advisory note (no workflow verification)",
              goal: "Record advisory task without verification gate",
              phase: "triage",
              authScope: {
                mode: "read_only",
                allowedResources: [],
                allowedActions: ["read"],
                forbiddenActions: ["write"],
              },
              deliverableSpec: {},
              requiredResources: ["operator-triage"],
              context: {},
              requiresVerification: false,
            }),
            verifyResult: () => ({
              status: "verified",
              summary: "ok",
              reasons: ["ok"],
            }),
          };
          ctx.registerWorkPlugin(advisoryPlugin);
          ctx.registerDecisionPolicy?.(sharedPolicy);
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
      authToken: "guard-tok",
    });
    const addr = await server.start();
    const adapter = new SimulatedWorkerAdapter({ mode: "controlled" });
    const client = new WorkerClient({
      workerId: "w-1",
      routerUrl: addr.url,
      authToken: "guard-tok",
      adapter,
      autoReconnect: false,
    });

    try {
      await client.connect();

      // 1. Workflow requiring verification submits structured result -> VERIFYING + needs_review
      const { taskId: verifiedTaskId } = await router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        subscriptionKey: "sub-guard-1",
        payload: {
          service: "search",
          panicType: "panic",
          topFrame: "search.go:21",
        },
      });
      await waitUntil(
        () => store.getTask(verifiedTaskId!)?.status === "RUNNING",
        4000,
      );
      const attemptId = store.getTask(verifiedTaskId!)!.activeAttemptId!;

      await adapter.finishAttempt(attemptId, {
        inputVersion: 1,
        conclusion: "Search panic diagnosed",
      });
      await waitUntil(
        () => store.getTask(verifiedTaskId!)?.status === "VERIFYING",
        3000,
      );

      // On worker_result trigger with VERIFYING + needs_review, allowedActions MUST exclude complete_task and include reverify_result
      const workerResultSnap = observedSnapshots.find(
        (s) => s.triggerKind === "worker_result",
      );
      expect(workerResultSnap).toBeDefined();
      expect(workerResultSnap!.status).toBe("VERIFYING");
      expect(workerResultSnap!.verificationStatus).toBe("needs_review");
      expect(workerResultSnap!.allowedActions).not.toContain("complete_task");
      expect(workerResultSnap!.allowedActions).toContain("reverify_result");

      // Even if policy returns complete_task anyway, Router rejects it and keeps task in VERIFYING
      tryPrematureComplete = true;
      await router.ingestEvent({
        source: "cli",
        kind: "nudge",
        subscriptionKey: "sub-guard-1",
      });
      expect(store.getTask(verifiedTaskId!)!.status).toBe("VERIFYING");
      expect(
        store
          .listDecisionsByTask(verifiedTaskId!)
          .some(
            (d) => d.proposedAction === "complete_task" && d.status === "rejected",
          ),
      ).toBe(true);

      // 2. Non-verification plugin sharing SAME policy DOES allow complete_task (isolation check!)
      const advisoryInitSnapCount = observedSnapshots.length;
      const { taskId: noVerifyTaskId } = await router.ingestEvent({
        source: "cli",
        kind: "advisory_request",
        subscriptionKey: "sub-advisory-1",
      });
      const advisoryCreatedSnap = observedSnapshots[advisoryInitSnapCount];
      expect(advisoryCreatedSnap.triggerKind).toBe("task_created");
      expect(advisoryCreatedSnap.allowedActions).toContain("complete_task");

      // Policy completes advisory task via complete_task while verifiedTask stays guarded!
      await router.ingestEvent({
        source: "cli",
        kind: "nudge",
        subscriptionKey: "sub-advisory-1",
      });
      expect(store.getTask(noVerifyTaskId!)!.status).toBe("COMPLETED");
      expect(store.getTask(verifiedTaskId!)!.status).toBe("VERIFYING");

      // 3. Independent check passes -> policy triggers reverify_result -> verifiedTask completes + stays idempotent
      tryPrematureComplete = false;
      checkPassed = true;
      await router.ingestEvent({
        source: "ci",
        kind: "ci_passed",
        subscriptionKey: "sub-guard-1",
      });
      expect(store.getTask(verifiedTaskId!)!.status).toBe("COMPLETED");

      const idem = await router.reverifyAttempt(verifiedTaskId!, {
        attemptId,
        expectedInputVersion: 1,
      });
      expect(idem.idempotent).toBe(true);
      expect(idem.task.status).toBe("COMPLETED");
    } finally {
      await client.stop();
      await server.stop();
      store.close();
      tmp.cleanup();
    }
  });
});
