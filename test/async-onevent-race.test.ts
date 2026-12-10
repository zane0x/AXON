import { describe, expect, it } from "vitest";
import {
  HttpWsServer,
  PluginRegistry,
  RouterService,
  SqliteStore,
} from "../src/core/index.js";
import {
  type DecisionPolicy,
  type InboundEvent,
  type NotificationPayload,
  type WorkPlugin,
  definePlugin,
} from "../src/sdk/index.js";
import { SimulatedWorkerAdapter } from "../examples/sim-worker/simulated-worker.js";
import { WorkerClient } from "../src/worker-sdk/index.js";
import { createTempDbPath, waitUntil } from "./helpers.js";

async function setupRaceEnv(opts: {
  dbPath: string;
  workPlugin: WorkPlugin;
  policy?: DecisionPolicy;
}) {
  const notifications: NotificationPayload[] = [];
  const store = new SqliteStore(opts.dbPath);
  const plugins = new PluginRegistry();

  await plugins.use(
    definePlugin({
      name: "async-race-plugin",
      register(ctx) {
        ctx.registerWorkPlugin(opts.workPlugin);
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
    authToken: "race-tok",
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

describe("Issue #6: async onEvent stale snapshot & stop-intent protection", () => {
  it("6A. subscription path: stale async onEvent cannot overwrite newer hold=true intent, bump inputVersion, or emit outbox/rework", async () => {
    const tmp = createTempDbPath("axon-race-6a-");
    let releaseA: (() => void) | null = null;
    let onEventCalls = 0;
    let reworkDispatched = 0;

    const workPlugin: WorkPlugin = {
      name: "review-sub",
      matches: (e) => e.kind === "task_init" || e.kind === "review_event",
      deriveGroupKey: (e) =>
        typeof e.payload.taskKey === "string"
          ? `task:${e.payload.taskKey}`
          : undefined,
      createInitialPlan: () => ({
        title: "Subscription race test",
        goal: "Initial design",
        phase: "design",
        authScope: {
          mode: "read_only",
          allowedResources: ["repo:axon"],
          allowedActions: ["read"],
          forbiddenActions: ["write"],
        },
        deliverableSpec: { summaryRequired: true },
        context: { hold: false },
      }),
      async onEvent(_ctx, event: InboundEvent) {
        onEventCalls++;
        if (event.payload.eventRole === "A") {
          await new Promise<void>((resolve) => {
            releaseA = resolve;
          });
          // Stale v1 proposal attempting to overwrite hold=false
          return {
            action: "update_input",
            substantive: true,
            summary: "Stale event A proceed",
            contextPatch: { hold: false },
          };
        }
        // Event B commits newer human stop intent: hold=true
        return {
          action: "update_input",
          substantive: true,
          summary: "Event B sets hold=true",
          contextPatch: { hold: true },
        };
      },
      verifyResult: () => ({
        status: "verified",
        summary: "ok",
        reasons: ["ok"],
      }),
    };

    const policy: DecisionPolicy = {
      name: "rework-guard-policy",
      decide(ctx) {
        if (
          ctx.trigger.kind === "external_event" &&
          ctx.task.context.hold !== true
        ) {
          reworkDispatched++;
          return {
            action: "rework",
            expectedInputVersion: ctx.task.inputVersion,
            reason: "Proceed rework when not held",
            reworkInstructions: "Continue",
          };
        }
        return {
          action: "noop",
          expectedInputVersion: ctx.task.inputVersion,
          reason: "Hold active or initial creation",
        };
      },
    };

    const env = await setupRaceEnv({ dbPath: tmp.dbPath, workPlugin, policy });
    try {
      const init = await env.router.ingestEvent({
        source: "cli",
        kind: "task_init",
        subscriptionKey: "sub-race-1",
        payload: { taskKey: "r1" },
      });
      const taskId = init.taskId!;
      expect(env.store.getTask(taskId)!.inputVersion).toBe(1);

      // Start Event A on subscription -> pauses on barrier after reading v1 (hold=false)
      const promiseA = env.router.ingestEvent({
        source: "github",
        kind: "review_event",
        subscriptionKey: "sub-race-1",
        dedupKey: "rev-A",
        payload: { eventRole: "A" },
      });
      await waitUntil(() => releaseA !== null, 2000);

      // Event B arrives concurrently -> commits v2, hold=true
      const resB = await env.router.ingestEvent({
        source: "im",
        kind: "review_event",
        subscriptionKey: "sub-race-1",
        dedupKey: "rev-B",
        payload: { eventRole: "B" },
      });
      expect(resB.routingStatus).toBe("ROUTED");
      const midTask = env.store.getTask(taskId)!;
      expect(midTask.inputVersion).toBe(2);
      expect(JSON.parse(midTask.contextJson).hold).toBe(true);

      // Release stale Event A barrier -> must NOT overwrite hold=true or bump v2 -> v3
      releaseA!();
      const resA = await promiseA;
      expect(resA.routingStatus).toBe("IGNORED");

      const finalTask = env.store.getTask(taskId)!;
      expect(finalTask.inputVersion).toBe(2);
      expect(JSON.parse(finalTask.contextJson).hold).toBe(true);
      expect(env.store.listMessagesByTask(taskId).length).toBe(0);
      expect(reworkDispatched).toBe(0);
      expect(
        env.notifications.some(
          (n) =>
            n.taskId === taskId &&
            n.kind === "stale_result" &&
            n.summary.includes("Discarded stale async onEvent"),
        ),
      ).toBe(true);
      expect(onEventCalls).toBe(2);
    } finally {
      await env.close();
      tmp.cleanup();
    }
  });

  it("6B. grouping path & terminal task: discards stale proposal on concurrent mutation or cancellation with zero outbox writes", async () => {
    const tmp = createTempDbPath("axon-race-6b-");
    let releaseGrp: (() => void) | null = null;
    let releaseCancel: (() => void) | null = null;

    const workPlugin: WorkPlugin = {
      name: "grp-race",
      matches: (e) => e.kind === "grp_event",
      deriveGroupKey: (e) => `grp:${String(e.payload.group)}`,
      createInitialPlan: () => ({
        title: "Grouping race test",
        goal: "Test grouping safety",
        phase: "investigate",
        authScope: {
          mode: "read_only",
          allowedResources: [],
          allowedActions: ["read"],
          forbiddenActions: [],
        },
        deliverableSpec: {},
        context: { hold: false },
      }),
      async onEvent(_ctx, event) {
        if (event.payload.role === "stale_grp") {
          await new Promise<void>((r) => {
            releaseGrp = r;
          });
          return {
            action: "update_input",
            substantive: true,
            summary: "Old grouped update",
            contextPatch: { hold: false, overwritten: true },
          };
        }
        if (event.payload.role === "wait_cancel") {
          await new Promise<void>((r) => {
            releaseCancel = r;
          });
          return {
            action: "update_input",
            substantive: true,
            summary: "Should fail because task was cancelled",
            contextPatch: { zombieWrite: true },
          };
        }
        return {
          action: "update_input",
          substantive: true,
          summary: "Newer grouped update",
          contextPatch: { hold: true },
        };
      },
      verifyResult: () => ({ status: "verified", summary: "ok", reasons: [] }),
    };

    const env = await setupRaceEnv({ dbPath: tmp.dbPath, workPlugin });
    const adapter = new SimulatedWorkerAdapter({ mode: "controlled" });
    const client = new WorkerClient({
      workerId: "w-1",
      routerUrl: env.addr.url,
      authToken: "race-tok",
      adapter,
      autoReconnect: false,
    });

    try {
      await client.connect();

      // Part 1: Grouping path stale snapshot
      const t1Init = await env.router.ingestEvent({
        source: "alert",
        kind: "grp_event",
        payload: { group: "g1" },
      });
      const t1 = t1Init.taskId!;
      await waitUntil(() => env.store.getTask(t1)?.status === "RUNNING", 3000);

      const pGrpA = env.router.ingestEvent({
        source: "alert",
        kind: "grp_event",
        payload: { group: "g1", role: "stale_grp" },
      });
      await waitUntil(() => releaseGrp !== null, 2000);

      await env.router.ingestEvent({
        source: "alert",
        kind: "grp_event",
        payload: { group: "g1", role: "newer" },
      });
      expect(env.store.getTask(t1)!.inputVersion).toBe(2);
      const msgsAfterNewer = env.store.listMessagesByTask(t1).length;

      releaseGrp!();
      const resGrpA = await pGrpA;
      expect(resGrpA.routingStatus).toBe("IGNORED");
      const finalT1 = env.store.getTask(t1)!;
      expect(finalT1.inputVersion).toBe(2);
      expect(JSON.parse(finalT1.contextJson).overwritten).toBeUndefined();
      expect(JSON.parse(finalT1.contextJson).hold).toBe(true);
      // Zero extra outbound messages emitted by stale proposal
      expect(env.store.listMessagesByTask(t1).length).toBe(msgsAfterNewer);

      // Part 2: Task cancelled during async onEvent on subscription
      const t2Init = await env.router.ingestEvent({
        source: "alert",
        kind: "grp_event",
        subscriptionKey: "sub-t2",
        payload: { group: "g2" },
      });
      const t2 = t2Init.taskId!;
      await waitUntil(() => env.store.getTask(t2)?.status === "RUNNING", 3000);

      const pCancelRace = env.router.ingestEvent({
        source: "alert",
        kind: "grp_event",
        subscriptionKey: "sub-t2",
        payload: { group: "g2", role: "wait_cancel" },
      });
      await waitUntil(() => releaseCancel !== null, 2000);
      env.router.requestCancel(t2, "operator stop");
      await waitUntil(() => env.store.getTask(t2)?.status === "CANCELLED", 3000);
      expect(env.store.getTask(t2)!.status).toBe("CANCELLED");

      releaseCancel!();
      const cancelRaceRes = await pCancelRace;
      expect(cancelRaceRes.routingStatus).toBe("IGNORED");
      const finalT2 = env.store.getTask(t2)!;
      expect(finalT2.inputVersion).toBe(1);
      expect(finalT2.status).toBe("CANCELLED");
      expect(JSON.parse(finalT2.contextJson).zombieWrite).toBeUndefined();
    } finally {
      await client.stop();
      await env.close();
      tmp.cleanup();
    }
  });

  it("6C. delivering identical review event 3 times invokes onEvent once and commits at most one update", async () => {
    const tmp = createTempDbPath("axon-race-6c-");
    let onEventCalls = 0;

    const workPlugin: WorkPlugin = {
      name: "dedup-review",
      matches: (e) => e.kind === "init" || e.kind === "review",
      deriveGroupKey: () => undefined,
      createInitialPlan: () => ({
        title: "Triple delivery test",
        goal: "Single evaluation",
        phase: "implement",
        authScope: {
          mode: "read_only",
          allowedResources: [],
          allowedActions: ["read"],
          forbiddenActions: [],
        },
        deliverableSpec: {},
        context: {},
      }),
      async onEvent() {
        onEventCalls++;
        await new Promise((r) => setTimeout(r, 25));
        return {
          action: "update_input",
          substantive: true,
          summary: "Committed review feedback",
          contextPatch: { reviewed: true },
        };
      },
      verifyResult: () => ({ status: "verified", summary: "ok", reasons: [] }),
    };

    const env = await setupRaceEnv({ dbPath: tmp.dbPath, workPlugin });
    try {
      const { taskId } = await env.router.ingestEvent({
        source: "cli",
        kind: "init",
        subscriptionKey: "sub-dedup",
      });

      const [r1, r2, r3] = await Promise.all([
        env.router.ingestEvent({
          source: "github",
          kind: "review",
          subscriptionKey: "sub-dedup",
          dedupKey: "pr-comment-999",
          payload: { comment: "fix typo" },
        }),
        env.router.ingestEvent({
          source: "github",
          kind: "review",
          subscriptionKey: "sub-dedup",
          dedupKey: "pr-comment-999",
          payload: { comment: "fix typo" },
        }),
        env.router.ingestEvent({
          source: "github",
          kind: "review",
          subscriptionKey: "sub-dedup",
          dedupKey: "pr-comment-999",
          payload: { comment: "fix typo" },
        }),
      ]);

      expect([r1, r2, r3].filter((r) => !r.duplicate).length).toBe(1);
      expect([r1, r2, r3].filter((r) => r.duplicate).length).toBe(2);
      expect(onEventCalls).toBe(1);
      expect(env.store.getTask(taskId!)!.inputVersion).toBe(2);
    } finally {
      await env.close();
      tmp.cleanup();
    }
  });
});
