import { describe, expect, it } from "vitest";
import {
  PluginRegistry,
  RouterService,
  SqliteStore,
} from "../src/core/index.js";
import { PanicWorkPlugin } from "../src/plugins/panic/index.js";
import { definePlugin } from "../src/sdk/index.js";
import { createTempDbPath } from "./helpers.js";

describe("Issue #4: resumable inbound event routing & dedup separation", () => {
  it("4A. recovers routing on retry after createInitialPlan throws transient error", async () => {
    const tmp = createTempDbPath("axon-evt-retry-");
    const store = new SqliteStore(tmp.dbPath);
    const plugins = new PluginRegistry();
    const basePanic = new PanicWorkPlugin();

    let planCalls = 0;
    let shouldFail = true;

    await plugins.use(
      definePlugin({
        name: "flaky-plan-panic",
        register(ctx) {
          ctx.registerWorkPlugin({
            name: "panic",
            matches: (e) => basePanic.matches(e),
            deriveGroupKey: (e) => basePanic.deriveGroupKey(e),
            createInitialPlan(e) {
              planCalls++;
              if (shouldFail) {
                throw new Error("temporary dependency outage");
              }
              return basePanic.createInitialPlan(e);
            },
            verifyResult: (vCtx, res, ver) =>
              basePanic.verifyResult(vCtx, res, ver),
          });
        },
      }),
    );

    const router = new RouterService({
      store,
      plugins,
      allowedWorkers: ["w-1"],
    });

    try {
      const eventInput = {
        eventId: "evt_fixed_flaky_1",
        source: "alertmanager",
        kind: "panic_alert",
        dedupKey: "dk_flaky_1",
        payload: {
          service: "orders",
          panicType: "nil_deref",
          topFrame: "orders.go:22",
        },
      };

      // 1. First attempt fails inside createInitialPlan
      await expect(router.ingestEvent(eventInput)).rejects.toThrow(
        "temporary dependency outage",
      );
      expect(planCalls).toBe(1);
      const pendingEvt = store.getEventById("evt_fixed_flaky_1")!;
      expect(pendingEvt.routingStatus).toBe("PENDING");
      expect(pendingEvt.taskId).toBeNull();
      expect(store.listTasks()).toHaveLength(0);

      // 2. Recover dependency & retry with exact same eventId -> creates task once!
      shouldFail = false;
      const retryRes = await router.ingestEvent(eventInput);
      expect(retryRes.duplicate).toBe(false);
      expect(retryRes.routingStatus).toBe("ROUTED");
      expect(retryRes.taskId).toBeTruthy();
      expect(planCalls).toBe(2);
      expect(store.listTasks()).toHaveLength(1);
      expect(store.getEventById("evt_fixed_flaky_1")!.routingStatus).toBe(
        "ROUTED",
      );

      // 3. Subsequent retry (e.g. client lost response) returns duplicate=true with original taskId
      const dupRes = await router.ingestEvent(eventInput);
      expect(dupRes.duplicate).toBe(true);
      expect(dupRes.routingStatus).toBe("ROUTED");
      expect(dupRes.taskId).toBe(retryRes.taskId);
      expect(planCalls).toBe(2);
      expect(store.listTasks()).toHaveLength(1);
    } finally {
      store.close();
      tmp.cleanup();
    }
  });

  it("4B. resumes PENDING event on Router startupRecovery using same on-disk SQLite DB", async () => {
    const tmp = createTempDbPath("axon-evt-boot-");
    let store = new SqliteStore(tmp.dbPath);

    try {
      // Simulate process crash right after persisting PENDING event before Task commit
      store.insertEvent({
        eventId: "evt_crash_before_task",
        source: "alertmanager",
        kind: "panic_alert",
        occurredAt: new Date().toISOString(),
        dedupKey: "dk_crash_1",
        groupKey: null,
        subscriptionKey: "inc:crash-1",
        payloadJson: JSON.stringify({
          service: "payments",
          panicType: "panic",
          topFrame: "pay.go:44",
        }),
        rawText: "panic in pay.go:44",
        taskId: null,
        routingStatus: "PENDING",
        createdAt: new Date().toISOString(),
      });
      store.close();

      // Restart Router on SAME SQLite file
      store = new SqliteStore(tmp.dbPath);
      const plugins = new PluginRegistry();
      const basePanic = new PanicWorkPlugin();
      await plugins.use(
        definePlugin({
          name: "panic",
          register(ctx) {
            ctx.registerWorkPlugin(basePanic);
          },
        }),
      );
      const router = new RouterService({
        store,
        plugins,
        allowedWorkers: ["w-1"],
      });

      await router.startupRecovery();

      const recoveredEvt = store.getEventById("evt_crash_before_task")!;
      expect(recoveredEvt.routingStatus).toBe("ROUTED");
      expect(recoveredEvt.taskId).toBeTruthy();
      expect(store.listTasks()).toHaveLength(1);

      // Client retry returns duplicate=true with recovered taskId
      const retry = await router.ingestEvent({
        eventId: "evt_crash_before_task",
        source: "alertmanager",
        kind: "panic_alert",
        dedupKey: "dk_crash_1",
        payload: {
          service: "payments",
          panicType: "panic",
          topFrame: "pay.go:44",
        },
      });
      expect(retry.duplicate).toBe(true);
      expect(retry.routingStatus).toBe("ROUTED");
      expect(retry.taskId).toBe(recoveredEvt.taskId);
      expect(store.listTasks()).toHaveLength(1);
    } finally {
      store.close();
      tmp.cleanup();
    }
  });

  it("4C. serializes concurrent duplicate ingestEvent calls and creates at most one Task", async () => {
    const tmp = createTempDbPath("axon-evt-conc-");
    const store = new SqliteStore(tmp.dbPath);
    const plugins = new PluginRegistry();
    const basePanic = new PanicWorkPlugin();
    let planCalls = 0;

    await plugins.use(
      definePlugin({
        name: "counting-panic",
        register(ctx) {
          ctx.registerWorkPlugin({
            name: "panic",
            matches: (e) => basePanic.matches(e),
            deriveGroupKey: (e) => basePanic.deriveGroupKey(e),
            createInitialPlan(e) {
              planCalls++;
              return basePanic.createInitialPlan(e);
            },
            verifyResult: (vCtx, res, ver) =>
              basePanic.verifyResult(vCtx, res, ver),
          });
        },
      }),
    );

    const router = new RouterService({
      store,
      plugins,
      allowedWorkers: ["w-1"],
    });

    try {
      const payload = {
        eventId: "evt_conc_1",
        source: "alertmanager",
        kind: "panic_alert",
        dedupKey: "dk_conc_1",
        payload: { service: "api", panicType: "panic", topFrame: "api.go:5" },
      };

      const [r1, r2, r3] = await Promise.all([
        router.ingestEvent(payload),
        router.ingestEvent(payload),
        router.ingestEvent({ ...payload, eventId: "evt_conc_other_id" }),
      ]);

      expect(planCalls).toBe(1);
      expect(store.listTasks()).toHaveLength(1);
      expect(r1.taskId).toBeTruthy();
      expect(r2.taskId).toBe(r1.taskId);
      expect(r3.taskId).toBe(r1.taskId);
      expect([r1, r2, r3].filter((r) => !r.duplicate)).toHaveLength(1);
      expect([r1, r2, r3].filter((r) => r.duplicate)).toHaveLength(2);
    } finally {
      store.close();
      tmp.cleanup();
    }
  });

  it("4D. marks unmatched events as IGNORED and returns stable duplicate=true, taskId=null on retry", async () => {
    const tmp = createTempDbPath("axon-evt-ignore-");
    const store = new SqliteStore(tmp.dbPath);
    const plugins = new PluginRegistry();
    const basePanic = new PanicWorkPlugin();
    let matchCalls = 0;

    await plugins.use(
      definePlugin({
        name: "panic",
        register(ctx) {
          ctx.registerWorkPlugin({
            name: "panic",
            matches(e) {
              matchCalls++;
              return basePanic.matches(e);
            },
            deriveGroupKey: (e) => basePanic.deriveGroupKey(e),
            createInitialPlan: (e) => basePanic.createInitialPlan(e),
            verifyResult: (vCtx, res, ver) =>
              basePanic.verifyResult(vCtx, res, ver),
          });
        },
      }),
    );

    const router = new RouterService({
      store,
      plugins,
      allowedWorkers: ["w-1"],
    });

    try {
      const unknownEvent = {
        eventId: "evt_unknown_1",
        source: "chat",
        kind: "random_chatter",
        dedupKey: "dk_unknown_1",
        payload: { text: "hello world" },
      };

      const first = await router.ingestEvent(unknownEvent);
      expect(first.duplicate).toBe(false);
      expect(first.routingStatus).toBe("IGNORED");
      expect(first.taskId).toBeNull();
      expect(matchCalls).toBe(1);
      expect(store.getEventById("evt_unknown_1")!.routingStatus).toBe("IGNORED");

      const retry = await router.ingestEvent(unknownEvent);
      expect(retry.duplicate).toBe(true);
      expect(retry.routingStatus).toBe("IGNORED");
      expect(retry.taskId).toBeNull();
      // Ignored events are already finalized, so plugin.matches is not called again
      expect(matchCalls).toBe(1);
    } finally {
      store.close();
      tmp.cleanup();
    }
  });
});
