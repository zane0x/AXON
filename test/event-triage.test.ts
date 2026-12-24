import Database from "better-sqlite3";
import { describe, expect, it } from "vitest";
import {
  HttpWsServer,
  PluginRegistry,
  RouterConflictError,
  RouterService,
  SqliteStore,
  type EventTriageAuthorityContext,
  type EventTriagePolicy,
} from "../src/core/index.js";
import { defineEventTriagePolicy, definePlugin } from "../src/sdk/index.js";
import { panicPlugin } from "../src/plugins/panic/index.js";
import type { AttemptAssignMessage, WorkerSyncResponse } from "../src/protocol/index.js";
import { createTempDbPath } from "./helpers.js";

function makeTriagePlugin(name = "generic-triage") {
  let createCalls = 0;
  let onEventCalls = 0;
  const plugin = definePlugin({
    name,
    register(ctx) {
      ctx.registerWorkPlugin({
        name,
        matches(event) {
          return event.kind === "generic_signal";
        },
        deriveGroupKey(event) {
          const fp = event.payload.fingerprint;
          return typeof fp === "string" ? `generic:${fp}` : undefined;
        },
        createInitialPlan(event) {
          createCalls++;
          return {
            title: `Triage: ${String(event.payload.label ?? event.eventId)}`,
            goal: "Investigate grouped generic signal in read-only mode",
            phase: "investigate",
            authScope: {
              mode: "read_only",
              allowedResources: ["svc:alpha"],
              allowedActions: ["read_logs"],
              forbiddenActions: ["write_state"],
            },
            requiredResources: ["svc:alpha"],
            deliverableSpec: {
              requiredEvidenceKinds: ["finding"],
            },
            context: {
              label: event.payload.label ?? null,
              createdByEvent: event.eventId,
            },
          };
        },
        onEvent() {
          onEventCalls++;
          return { action: "attach_evidence", summary: "legacy onEvent" };
        },
        verifyResult(_ctx, result, taskInputVersion) {
          if (result.inputVersion < taskInputVersion) {
            return { status: "stale", summary: "stale version", reasons: ["stale"] };
          }
          const hasFinding = result.evidence.some((e) => e.kind === "finding");
          if (!hasFinding) {
            return { status: "rejected", summary: "missing finding", reasons: ["missing_finding"] };
          }
          return { status: "verified", summary: result.conclusion, reasons: ["ok"] };
        },
      });
    },
  });
  return {
    plugin,
    counts: () => ({ createCalls, onEventCalls }),
  };
}

function makeClock(initialIso = "2026-12-24T12:00:00.000Z") {
  let ms = Date.parse(initialIso);
  return {
    now: () => new Date(ms),
    advance: (deltaMs: number) => {
      ms += deltaMs;
    },
    setIso: (iso: string) => {
      ms = Date.parse(iso);
    },
    currentIso: () => new Date(ms).toISOString(),
  };
}

function countTableRows(dbPath: string) {
  const db = new Database(dbPath, { readonly: true });
  try {
    const get = (sql: string) => Number((db.prepare(sql).get() as { c: number }).c);
    const clockRow = db
      .prepare("SELECT highwater_ms FROM event_triage_clock WHERE singleton = 1")
      .get() as { highwater_ms: number } | undefined;
    return {
      tasks: get("SELECT COUNT(*) AS c FROM tasks"),
      events: get("SELECT COUNT(*) AS c FROM events"),
      cycles: get("SELECT COUNT(*) AS c FROM event_triage_cycles"),
      evidence: get("SELECT COUNT(*) AS c FROM event_triage_evidence"),
      receipts: get("SELECT COUNT(*) AS c FROM event_triage_receipts"),
      leases: get("SELECT COUNT(*) AS c FROM event_triage_leases"),
      subscriptions: get("SELECT COUNT(*) AS c FROM subscriptions"),
      clockHighwater: clockRow?.highwater_ms ?? null,
    };
  } finally {
    db.close();
  }
}

async function createRouter(opts: {
  dbPath: string;
  eventTriage?: EventTriagePolicy;
  clock?: ReturnType<typeof makeClock>;
  allowedWorkers?: string[];
  withPanic?: boolean;
}) {
  const store = new SqliteStore(opts.dbPath);
  const plugins = new PluginRegistry();
  const triagePlugin = makeTriagePlugin();
  await plugins.use(triagePlugin.plugin);
  if (opts.withPanic) {
    await plugins.use(panicPlugin);
  }
  const router = new RouterService({
    store,
    plugins,
    allowedWorkers: opts.allowedWorkers ?? ["worker-a"],
    eventTriage: opts.eventTriage,
    now: opts.clock?.now,
  });
  return {
    store,
    router,
    triagePlugin,
    close: () => store.close(),
  };
}

const baseEvent = (overrides: Partial<Parameters<RouterService["routeEventTriage"]>[0]["event"]> = {}) => ({
  eventId: "evt-1",
  source: "synthetic-source",
  kind: "generic_signal",
  occurredAt: "2026-12-24T12:00:00.000Z",
  payload: { fingerprint: "fp-shared", label: "alpha" },
  ...overrides,
});

describe("scoped event triage", () => {
  it("fails closed when disabled and strictly validates malformed inputs", async () => {
    const tmp = createTempDbPath();
    const disabled = await createRouter({ dbPath: tmp.dbPath });
    try {
      expect(
        disabled.router.previewEventTriage({
          scopeId: "scope:a",
          fingerprint: "fp-1",
          event: { source: "src", kind: "generic_signal", payload: {} },
        }),
      ).toEqual({ status: "disabled" });
      expect(
        await disabled.router.routeEventTriage({
          scopeId: "scope:a",
          fingerprint: "fp-1",
          event: baseEvent(),
        }),
      ).toEqual({ status: "disabled" });
      expect(disabled.router.inspectEventTriage({ scopeId: "scope:a", fingerprint: "fp-1" })).toEqual({
        status: "disabled",
      });
      expect(disabled.router.readEventTriageReceipt({ scopeId: "scope:a", eventId: "evt-1" })).toEqual({
        status: "disabled",
      });
      expect(
        disabled.router.acquireTriageLease({
          scopeId: "scope:a",
          fingerprint: "fp-1",
          holderId: "h1",
          ttlMs: 1000,
        }),
      ).toEqual({ status: "disabled" });
      expect(
        await disabled.router.queryTriageOperation({ scopeId: "scope:a", fingerprint: "fp-1" }),
      ).toEqual({ status: "disabled" });
    } finally {
      disabled.close();
      tmp.cleanup();
    }

    const tmp2 = createTempDbPath();
    const enabled = await createRouter({
      dbPath: tmp2.dbPath,
      eventTriage: defineEventTriagePolicy({
        authorize: () => true,
        maxLeaseTtlMs: 5_000,
      }),
    });
    try {
      expect(
        (
          await enabled.router.routeEventTriage({
            scopeId: "bad scope!",
            fingerprint: "fp-1",
            event: baseEvent(),
          })
        ).status,
      ).toBe("invalid");
      expect(
        (
          await enabled.router.routeEventTriage({
            scopeId: "scope:a",
            fingerprint: "fp\nctrl",
            event: baseEvent(),
          })
        ).status,
      ).toBe("invalid");
      expect(
        (
          await enabled.router.routeEventTriage({
            scopeId: "scope:a",
            fingerprint: "fp-1",
            event: baseEvent({ payload: { big: "x".repeat(70_000) } }),
          })
        ).status,
      ).toBe("invalid");
      expect(
        (
          await enabled.router.routeEventTriage({
            scopeId: "scope:a",
            fingerprint: "fp-1",
            event: baseEvent(),
            acquireLease: { holderId: "h1", ttlMs: 10_000 },
          })
        ).status,
      ).toBe("invalid");
      expect(
        enabled.router.readEventTriageReceipt({
          scopeId: "scope:a",
          eventId: "e1",
          dedupKey: "d1",
        }).status,
      ).toBe("invalid");
    } finally {
      enabled.close();
      tmp2.cleanup();
    }
  });

  it("enforces live authorization, cross-scope isolation, and blocks legacy event hijacking", async () => {
    const tmp = createTempDbPath();
    const allowedScopes = new Set(["scope:a", "scope:b"]);
    const allowWrite = new Set(["scope:a", "scope:b"]);
    const throwOnScope = new Set<string>();
    const policy = defineEventTriagePolicy({
      authorize(ctx: EventTriageAuthorityContext) {
        if (throwOnScope.has(ctx.scopeId)) throw new Error("boom");
        if (!allowedScopes.has(ctx.scopeId)) return false;
        if (ctx.action === "preview" || ctx.action === "inspect" || ctx.action === "read_receipt") {
          return true;
        }
        return allowWrite.has(ctx.scopeId);
      },
    });
    const env = await createRouter({ dbPath: tmp.dbPath, eventTriage: policy });
    const server = new HttpWsServer({
      router: env.router,
      host: "127.0.0.1",
      port: 0,
      authToken: "test-token",
    });
    const addr = await server.start();

    try {
      // Unauthorized and throwing policies fail closed
      expect(
        await env.router.routeEventTriage({
          scopeId: "scope:denied",
          fingerprint: "fp-shared",
          event: baseEvent(),
        }),
      ).toEqual({ status: "denied" });
      throwOnScope.add("scope:a");
      expect(
        env.router.previewEventTriage({
          scopeId: "scope:a",
          fingerprint: "fp-shared",
          event: { source: "synthetic-source", kind: "generic_signal", payload: {} },
        }),
      ).toEqual({ status: "denied" });
      throwOnScope.delete("scope:a");

      // Identical fingerprint, eventId, and dedupKey in two scopes remain completely isolated
      const ev = baseEvent({ eventId: "same-evt", dedupKey: "same-dedup" });
      const rA = await env.router.routeEventTriage({
        scopeId: "scope:a",
        fingerprint: "fp-shared",
        event: ev,
      });
      const rB = await env.router.routeEventTriage({
        scopeId: "scope:b",
        fingerprint: "fp-shared",
        event: ev,
      });
      expect(rA.status).toBe("routed");
      expect(rB.status).toBe("routed");
      if (rA.status !== "routed" || rB.status !== "routed") throw new Error("expected routed");
      expect(rA.taskId).not.toBe(rB.taskId);
      expect(rA.cycleId).not.toBe(rB.cycleId);
      expect(rA.evidenceId).not.toBe(rB.evidenceId);
      expect(env.store.getTask(rA.taskId)?.groupKey).toBeNull();
      expect(env.store.listSubscriptionsByTask(rA.taskId)).toHaveLength(0);

      // Legacy POST /api/v1/events cannot hijack or coalesce into scoped triage Goals
      const legacyGroup = await fetch(`${addr.url}/api/v1/events`, {
        method: "POST",
        headers: { authorization: "Bearer test-token", "content-type": "application/json" },
        body: JSON.stringify({
          eventId: "legacy-1",
          source: "legacy",
          kind: "generic_signal",
          groupKey: "generic:fp-shared",
          subscriptionKey: rA.taskId,
          payload: { fingerprint: "fp-shared", label: "legacy" },
        }),
      });
      const legacyBody = (await legacyGroup.json()) as { taskId: string | null; coalesced: boolean };
      expect(legacyBody.coalesced).toBe(false);
      expect(legacyBody.taskId).not.toBe(rA.taskId);
      expect(legacyBody.taskId).not.toBe(rB.taskId);

      // GET /api/v1/tasks/:taskId does not leak triage evidence/lease internals
      const taskRes = await fetch(`${addr.url}/api/v1/tasks/${rA.taskId}`, {
        headers: { authorization: "Bearer test-token" },
      });
      const taskJsonText = await taskRes.text();
      expect(taskJsonText).not.toContain(rA.evidenceId);
      expect(taskJsonText).not.toContain(rA.cycleId);

      // Revoking write permission immediately blocks replay and adoption
      allowWrite.delete("scope:a");
      expect(
        await env.router.routeEventTriage({
          scopeId: "scope:a",
          fingerprint: "fp-shared",
          event: baseEvent({ eventId: "evt-new" }),
        }),
      ).toEqual({ status: "denied" });
      expect(
        await env.router.routeEventTriage({
          scopeId: "scope:a",
          fingerprint: "fp-shared",
          event: ev,
        }),
      ).toEqual({ status: "denied" });
    } finally {
      await server.stop();
      env.close();
      tmp.cleanup();
    }
  });

  it("keeps preview strictly read-only with zero SQLite writes and separates preview from live routing", async () => {
    const tmp = createTempDbPath();
    const clock = makeClock("2026-12-24T12:00:00.000Z");
    const policy = defineEventTriagePolicy({
      authorize(ctx) {
        return ctx.action === "preview" || ctx.action === "create_goal" || ctx.action === "adopt";
      },
    });
    const env = await createRouter({ dbPath: tmp.dbPath, clock, eventTriage: policy });
    try {
      const before = countTableRows(tmp.dbPath);

      const noMatch = env.router.previewEventTriage({
        scopeId: "scope:ro",
        fingerprint: "fp-none",
        event: { source: "src", kind: "unmatched_kind", payload: {} },
      });
      expect(noMatch).toMatchObject({
        status: "preview",
        mode: "preview",
        readOnly: true,
        decision: "no_matching_plugin",
        wouldCreateGoal: false,
        wouldIncrementInputVersion: false,
      });

      const wouldCreate = env.router.previewEventTriage({
        scopeId: "scope:ro",
        fingerprint: "fp-ro",
        event: { source: "src", kind: "generic_signal", payload: { fingerprint: "fp-ro" } },
      });
      expect(wouldCreate).toMatchObject({
        status: "preview",
        mode: "preview",
        readOnly: true,
        decision: "start_new_cycle",
        wouldCreateGoal: true,
        wouldIncrementInputVersion: false,
        nextCycleNumber: 1,
      });

      // Strictly zero writes (including clock high-water) and zero plugin invocations
      expect(countTableRows(tmp.dbPath)).toEqual(before);
      expect(env.triagePlugin.counts()).toEqual({ createCalls: 0, onEventCalls: 0 });

      // Live route creates cycle 1
      const ev1 = baseEvent({ eventId: "evt-1", payload: { fingerprint: "fp-ro" } });
      const created = await env.router.routeEventTriage({
        scopeId: "scope:ro",
        fingerprint: "fp-ro",
        event: ev1,
        revision: { revisionId: "rev-1", sourceRevision: "v1" },
      });
      expect(created.status).toBe("routed");
      if (created.status !== "routed") throw new Error("expected routed");
      const afterCreate = countTableRows(tmp.dbPath);

      // Preview duplicate, conflict, and adopt_existing without writing anything
      expect(
        env.router.previewEventTriage({
          scopeId: "scope:ro",
          fingerprint: "fp-ro",
          event: ev1,
          revision: { revisionId: "rev-1", sourceRevision: "v1" },
        }),
      ).toMatchObject({
        status: "preview",
        decision: "duplicate_event",
        wouldCreateGoal: false,
        wouldIncrementInputVersion: false,
      });
      expect(
        env.router.previewEventTriage({
          scopeId: "scope:ro",
          fingerprint: "fp-ro",
          event: { ...ev1, payload: { fingerprint: "fp-ro", mutated: true } },
          revision: { revisionId: "rev-1", sourceRevision: "v1" },
        }),
      ).toMatchObject({
        status: "preview",
        decision: "conflict",
      });
      expect(
        env.router.previewEventTriage({
          scopeId: "scope:ro",
          fingerprint: "fp-ro",
          event: { source: "src", kind: "generic_signal", payload: { fingerprint: "fp-ro" } },
        }),
      ).toMatchObject({
        status: "preview",
        decision: "adopt_existing",
        wouldCreateGoal: false,
        wouldIncrementInputVersion: false,
        activeGoal: { taskId: created.taskId, inputVersion: 1, evidenceCount: 1 },
      });

      clock.advance(5_000);
      env.router.previewEventTriage({
        scopeId: "scope:ro",
        fingerprint: "fp-ro",
        event: { source: "src", kind: "generic_signal", payload: { fingerprint: "fp-ro" } },
      });
      expect(countTableRows(tmp.dbPath)).toEqual(afterCreate);
    } finally {
      env.close();
      tmp.cleanup();
    }
  });

  it("adopts repeated events into one active Goal without bumping inputVersion and replays durable receipts", async () => {
    const tmp = createTempDbPath();
    const clock = makeClock();
    const env = await createRouter({
      dbPath: tmp.dbPath,
      clock,
      eventTriage: defineEventTriagePolicy({ authorize: () => true }),
    });
    try {
      const r1 = await env.router.routeEventTriage({
        scopeId: "scope:prod",
        fingerprint: "fp-dedup",
        event: baseEvent({
          eventId: "e-1",
          dedupKey: "d-1",
          summary: "first occurrence",
          payload: { b: 2, a: 1 },
        }),
        revision: {
          revisionId: "rev-1",
          sourceRevision: "build-10",
          attributes: { severity: "high" },
        },
      });
      expect(r1).toMatchObject({
        status: "routed",
        outcome: "created",
        duplicate: false,
        cycleNumber: 1,
        inputVersion: 1,
      });
      if (r1.status !== "routed") throw new Error("expected routed");

      // Exact retry with reordered JSON object keys returns durable receipt
      const r1Retry = await env.router.routeEventTriage({
        scopeId: "scope:prod",
        fingerprint: "fp-dedup",
        event: baseEvent({
          eventId: "e-1",
          dedupKey: "d-1",
          summary: "first occurrence",
          payload: { a: 1, b: 2 },
        }),
        revision: {
          revisionId: "rev-1",
          sourceRevision: "build-10",
          attributes: { severity: "high" },
        },
      });
      expect(r1Retry).toMatchObject({
        status: "routed",
        outcome: "created",
        duplicate: true,
        taskId: r1.taskId,
        evidenceId: r1.evidenceId,
      });

      // Mutated payload under same eventId or dedupKey conflicts
      expect(
        await env.router.routeEventTriage({
          scopeId: "scope:prod",
          fingerprint: "fp-dedup",
          event: baseEvent({ eventId: "e-1", dedupKey: "d-1", payload: { a: 1, b: 999 } }),
        }),
      ).toMatchObject({ status: "conflict" });
      expect(
        await env.router.routeEventTriage({
          scopeId: "scope:prod",
          fingerprint: "fp-dedup",
          event: baseEvent({ eventId: "e-other", dedupKey: "d-1", payload: { b: 2, a: 1 } }),
        }),
      ).toMatchObject({ status: "conflict" });

      // Second and third distinct events adopt without creating Goals or bumping inputVersion
      const r2 = await env.router.routeEventTriage({
        scopeId: "scope:prod",
        fingerprint: "fp-dedup",
        event: baseEvent({ eventId: "e-2", summary: "second occurrence" }),
        revision: { revisionId: "rev-2", sourceRevision: "build-11" },
      });
      const r3 = await env.router.routeEventTriage({
        scopeId: "scope:prod",
        fingerprint: "fp-dedup",
        event: baseEvent({ eventId: "e-3", summary: "third occurrence" }),
      });
      expect(r2).toMatchObject({ status: "routed", outcome: "adopted", taskId: r1.taskId, inputVersion: 1 });
      expect(r3).toMatchObject({ status: "routed", outcome: "adopted", taskId: r1.taskId, inputVersion: 1 });

      expect(env.store.listTasks()).toHaveLength(1);
      expect(env.store.getTask(r1.taskId)?.inputVersion).toBe(1);
      const inspected = env.router.inspectEventTriage({ scopeId: "scope:prod", fingerprint: "fp-dedup" });
      expect(inspected.status).toBe("ok");
      if (inspected.status !== "ok") throw new Error("expected ok");
      expect(inspected.activeGoal?.evidenceCount).toBe(3);
      expect(inspected.activeGoal?.initialRevision?.revisionId).toBe("rev-1");
      expect(inspected.activeGoal?.latestRevision?.revisionId).toBe("rev-2");
      expect(inspected.evidence.map((e) => e.eventId)).toEqual(["e-1", "e-2", "e-3"]);
      expect(
        env.router.readEventTriageReceipt({ scopeId: "scope:prod", dedupKey: "d-1" }),
      ).toMatchObject({ status: "found", receipt: { eventId: "e-1", taskId: r1.taskId } });
    } finally {
      env.close();
      tmp.cleanup();
    }
  });

  it("enforces monotonic fenced leases, clock high-water, and query-before-takeover", async () => {
    const tmp = createTempDbPath();
    const clock = makeClock("2026-12-24T12:00:00.000Z");

    const env = await createRouter({
      dbPath: tmp.dbPath,
      clock,
      eventTriage: defineEventTriagePolicy({
        authorize: () => true,
      }),
    });
    try {
      const created = await env.router.routeEventTriage({
        scopeId: "scope:lease",
        fingerprint: "fp-lease",
        event: baseEvent({ eventId: "l-1" }),
        acquireLease: { holderId: "holder-1", ttlMs: 10_000 },
      });
      if (created.status !== "routed" || !created.lease) throw new Error("expected lease");
      const token1 = created.lease.fencingToken;
      expect(token1).toBe(1);

      const now = clock.currentIso();
      env.store.insertAttempt({
        attemptId: "att-lease-1",
        taskId: created.taskId,
        workerId: "worker-1",
        phase: "investigate",
        status: "DISPATCHED",
        executionHandle: "exec-lease-1",
        dispatchedInputVersion: 1,
        acceptedInputVersion: 1,
        packetJson: "{}",
        lastHeartbeatAt: null,
        lastProgressAt: null,
        lastCheckpointId: null,
        evidenceJson: "[]",
        resultJson: null,
        verificationJson: null,
        error: null,
        createdAt: now,
        updatedAt: now,
      });

      // Concurrent holder cannot steal active unexpired lease
      expect(
        env.router.acquireTriageLease({
          scopeId: "scope:lease",
          fingerprint: "fp-lease",
          holderId: "holder-2",
          ttlMs: 10_000,
        }).status,
      ).toBe("held");

      // Record an in-flight operation bound to Router-owned attempt under holder-1
      expect(
        env.router.recordTriageOperation({
          scopeId: "scope:lease",
          fingerprint: "fp-lease",
          holderId: "holder-1",
          fencingToken: token1,
          operationId: "op-1",
          state: "in_flight",
          attemptId: "att-lease-1",
        }).status,
      ).toBe("recorded");

      // Cannot release lease while op-1 is unsettled
      expect(
        env.router.releaseTriageLease({
          scopeId: "scope:lease",
          fingerprint: "fp-lease",
          holderId: "holder-1",
          fencingToken: token1,
        }).status,
      ).toBe("operation_active");

      // Expire lease and test clock rollback resistance
      clock.advance(15_000);
      expect(
        env.router.renewTriageLease({
          scopeId: "scope:lease",
          fingerprint: "fp-lease",
          holderId: "holder-1",
          fencingToken: token1,
          ttlMs: 10_000,
        }).status,
      ).toBe("lease_expired");
      clock.advance(-10_000); // roll clock backward
      expect(
        env.router.renewTriageLease({
          scopeId: "scope:lease",
          fingerprint: "fp-lease",
          holderId: "holder-1",
          fencingToken: token1,
          ttlMs: 10_000,
        }).status,
      ).toBe("lease_expired");

      // acquireTriageLease refuses silent steal of expired lease
      expect(
        env.router.acquireTriageLease({
          scopeId: "scope:lease",
          fingerprint: "fp-lease",
          holderId: "holder-2",
          ttlMs: 10_000,
        }).status,
      ).toBe("expired_requires_takeover");

      // Takeover without query is rejected
      expect(
        env.router.takeoverTriageLease({
          scopeId: "scope:lease",
          fingerprint: "fp-lease",
          newHolderId: "holder-2",
          expectedFencingToken: token1,
          ttlMs: 10_000,
        }).status,
      ).toBe("query_required");

      // Query sees DISPATCHED attempt -> in_flight -> blocks takeover
      const q1 = await env.router.queryTriageOperation({
        scopeId: "scope:lease",
        fingerprint: "fp-lease",
      });
      expect(q1).toMatchObject({ status: "ok", operationState: "in_flight", takeoverEligible: false });
      expect(
        env.router.takeoverTriageLease({
          scopeId: "scope:lease",
          fingerprint: "fp-lease",
          newHolderId: "holder-2",
          expectedFencingToken: token1,
          expectedOperationId: "op-1",
          ttlMs: 10_000,
        }).status,
      ).toBe("operation_in_flight");

      // Authoritative attempt UNKNOWN -> unknown -> blocks takeover
      env.store.updateAttempt("att-lease-1", {
        status: "UNKNOWN",
        error: "worker unreachable",
        updatedAt: clock.currentIso(),
      });
      const q2 = await env.router.queryTriageOperation({
        scopeId: "scope:lease",
        fingerprint: "fp-lease",
      });
      expect(q2).toMatchObject({ status: "ok", operationState: "unknown", takeoverEligible: false });
      expect(
        env.router.takeoverTriageLease({
          scopeId: "scope:lease",
          fingerprint: "fp-lease",
          newHolderId: "holder-2",
          expectedFencingToken: token1,
          expectedOperationId: "op-1",
          ttlMs: 10_000,
        }).status,
      ).toBe("operation_unknown");

      // Authoritative attempt COMPLETED -> takeover succeeds with strictly higher token
      env.store.updateAttempt("att-lease-1", {
        status: "COMPLETED",
        error: null,
        updatedAt: clock.currentIso(),
      });
      const q3 = await env.router.queryTriageOperation({
        scopeId: "scope:lease",
        fingerprint: "fp-lease",
      });
      expect(q3).toMatchObject({ status: "ok", operationState: "completed", takeoverEligible: true });

      const taken = env.router.takeoverTriageLease({
        scopeId: "scope:lease",
        fingerprint: "fp-lease",
        newHolderId: "holder-2",
        expectedFencingToken: token1,
        expectedOperationId: "op-1",
        ttlMs: 10_000,
      });
      expect(taken.status).toBe("acquired");
      if (taken.status !== "acquired") throw new Error("expected acquired");
      const token2 = taken.lease.fencingToken;
      expect(token2).toBeGreaterThan(token1);
      expect(taken.lease.holderId).toBe("holder-2");

      // Old holder-1 writes are rejected with stale_fence
      expect(
        (
          await env.router.routeEventTriage({
            scopeId: "scope:lease",
            fingerprint: "fp-lease",
            event: baseEvent({ eventId: "l-stale" }),
            leaseFence: { holderId: "holder-1", fencingToken: token1 },
          })
        ).status,
      ).toBe("stale_fence");
      expect(
        env.router.renewTriageLease({
          scopeId: "scope:lease",
          fingerprint: "fp-lease",
          holderId: "holder-1",
          fencingToken: token1,
          ttlMs: 10_000,
        }).status,
      ).toBe("stale_fence");
      expect(
        env.router.recordTriageOperation({
          scopeId: "scope:lease",
          fingerprint: "fp-lease",
          holderId: "holder-1",
          fencingToken: token1,
          operationId: "op-stale",
          state: "in_flight",
          attemptId: "att-lease-1",
        }).status,
      ).toBe("stale_fence");
      expect(
        env.router.releaseTriageLease({
          scopeId: "scope:lease",
          fingerprint: "fp-lease",
          holderId: "holder-1",
          fencingToken: token1,
        }).status,
      ).toBe("stale_fence");

      // Same-holder reconnect bumps fencingToken and fences pre-reconnect token
      const reconnected = env.router.takeoverTriageLease({
        scopeId: "scope:lease",
        fingerprint: "fp-lease",
        newHolderId: "holder-2",
        expectedFencingToken: token2,
        ttlMs: 10_000,
        reconnect: true,
      });
      expect(reconnected.status).toBe("acquired");
      if (reconnected.status !== "acquired") throw new Error("expected reconnected");
      expect(reconnected.lease.fencingToken).toBeGreaterThan(token2);
      expect(
        env.router.renewTriageLease({
          scopeId: "scope:lease",
          fingerprint: "fp-lease",
          holderId: "holder-2",
          fencingToken: token2,
          ttlMs: 10_000,
        }).status,
      ).toBe("stale_fence");
    } finally {
      env.close();
      tmp.cleanup();
    }
  });

  it("closes cycles atomically on terminal transitions, blocks resurrection, and isolates new cycles", async () => {
    const tmp = createTempDbPath();
    const clock = makeClock();
    let allowCreateCycle2 = false;
    const env = await createRouter({
      dbPath: tmp.dbPath,
      clock,
      eventTriage: defineEventTriagePolicy({
        authorize(ctx) {
          if (ctx.action === "create_goal" && ctx.cycleNumber === 2) {
            return allowCreateCycle2;
          }
          return true;
        },
      }),
    });
    try {
      const c1 = await env.router.routeEventTriage({
        scopeId: "scope:cycle",
        fingerprint: "fp-c",
        event: baseEvent({ eventId: "c-1" }),
        acquireLease: { holderId: "h1", ttlMs: 30_000 },
      });
      if (c1.status !== "routed" || !c1.lease) throw new Error("expected routed with lease");

      // Record an approval on cycle 1 to confirm cycle 2 inherits nothing
      await env.router.approveTask(c1.taskId, {
        approvalKey: "deploy-c1",
        approvedBy: "op-1",
        grantActions: ["special_action"],
      });

      // Cancel cycle 1 Goal -> cycle and lease close atomically
      env.router.requestCancel(c1.taskId, "done");
      // Direct terminal transition via store also covers FAILED
      const task1 = env.store.getTask(c1.taskId)!;
      expect(task1.status).toBe("CANCELLED");
      expect(env.store.eventTriage?.getCycleByTaskId(c1.taskId)?.active).toBe(false);
      expect(env.store.eventTriage?.getLeaseByTaskId(c1.taskId)?.state).toBe("closed");

      // Late writes from closed holder are rejected
      expect(
        (
          await env.router.routeEventTriage({
            scopeId: "scope:cycle",
            fingerprint: "fp-c",
            event: baseEvent({ eventId: "c-late" }),
            leaseFence: { holderId: "h1", fencingToken: c1.lease.fencingToken },
          })
        ).status,
      ).toBe("goal_closed");
      expect(
        env.router.renewTriageLease({
          scopeId: "scope:cycle",
          fingerprint: "fp-c",
          holderId: "h1",
          fencingToken: c1.lease.fencingToken,
          ttlMs: 30_000,
        }).status,
      ).toBe("goal_closed");

      // Closed triage Goal cannot be resurrected by retry, appendUserInput, approve, or store.updateTask
      expect(() => env.router.retryTask(c1.taskId, { reason: "reopen" })).toThrow(RouterConflictError);
      await expect(
        env.router.appendUserInput(c1.taskId, { content: "reopen", substantive: true }),
      ).rejects.toThrow(RouterConflictError);
      await expect(
        env.router.approveTask(c1.taskId, { approvalKey: "reapprove", approvedBy: "op-1" }),
      ).rejects.toThrow(RouterConflictError);
      expect(() =>
        env.store.updateTask(c1.taskId, { status: "OPEN", updatedAt: clock.currentIso() }),
      ).toThrow();

      // Recurrence requires fresh host authorization for cycle 2
      expect(
        await env.router.routeEventTriage({
          scopeId: "scope:cycle",
          fingerprint: "fp-c",
          event: baseEvent({ eventId: "c-2" }),
        }),
      ).toEqual({ status: "denied" });

      allowCreateCycle2 = true;
      const c2 = await env.router.routeEventTriage({
        scopeId: "scope:cycle",
        fingerprint: "fp-c",
        event: baseEvent({ eventId: "c-2" }),
        acquireLease: { holderId: "h2", ttlMs: 30_000 },
      });
      expect(c2.status).toBe("routed");
      if (c2.status !== "routed" || !c2.lease) throw new Error("expected cycle 2");
      expect(c2.cycleNumber).toBe(2);
      expect(c2.taskId).not.toBe(c1.taskId);
      expect(c2.lease.fencingToken).toBeGreaterThan(c1.lease.fencingToken);
      const task2 = env.store.getTask(c2.taskId)!;
      expect(JSON.parse(task2.approvedKeysJson ?? "[]")).toEqual([]);
      expect(task2.inputVersion).toBe(1);

      // Verify FAILED terminal transition also closes cycle atomically
      env.store.updateTask(c2.taskId, { status: "FAILED", updatedAt: clock.currentIso() });
      expect(env.store.eventTriage?.getCycleByTaskId(c2.taskId)?.active).toBe(false);
      expect(env.store.eventTriage?.getCycleByTaskId(c2.taskId)?.closedStatus).toBe("FAILED");
      expect(env.store.eventTriage?.getLeaseByTaskId(c2.taskId)?.state).toBe("closed");
    } finally {
      env.close();
      tmp.cleanup();
    }
  });

  it("integrates with a live worker over HTTP without marking results stale on event adoption", async () => {
    const tmp = createTempDbPath();
    const clock = makeClock();
    const env = await createRouter({
      dbPath: tmp.dbPath,
      clock,
      eventTriage: defineEventTriagePolicy({ authorize: () => true }),
      allowedWorkers: ["worker-e2e"],
    });
    const server = new HttpWsServer({
      router: env.router,
      host: "127.0.0.1",
      port: 0,
      authToken: "e2e-token",
    });
    const addr = await server.start();

    const api = async (route: string, body: object) => {
      const res = await fetch(`${addr.url}/api/v1/${route}`, {
        method: "POST",
        headers: { authorization: "Bearer e2e-token", "content-type": "application/json" },
        body: JSON.stringify(body),
      });
      expect(res.ok).toBe(true);
      return res.json();
    };
    const sync = () =>
      api("workers/worker-e2e/sync", {
        capabilities: {
          runtime: "synthetic",
          resources: ["svc:alpha"],
          supportsAppendInput: true,
          supportsQuery: true,
          supportsCancel: true,
          supportsResume: false,
          inputAckGranularity: "processed",
          maxConcurrency: 2,
        },
      }) as Promise<WorkerSyncResponse>;

    try {
      await sync();
      const c1 = await env.router.routeEventTriage({
        scopeId: "scope:e2e",
        fingerprint: "fp-e2e",
        event: baseEvent({ eventId: "e2e-1" }),
        acquireLease: { holderId: "h-e2e", ttlMs: 60_000 },
      });
      if (c1.status !== "routed" || !c1.lease) throw new Error("expected routed");

      const assign = (await sync()).pendingMessages.find(
        (m): m is AttemptAssignMessage => m.type === "attempt.assign" && m.packet.taskId === c1.taskId,
      )!;
      expect(assign).toBeDefined();

      await api("workers/worker-e2e/messages", {
        messageId: "m-accept",
        timestamp: clock.currentIso(),
        type: "attempt.accept",
        taskId: c1.taskId,
        attemptId: assign.packet.attemptId,
        inReplyTo: assign.messageId,
        accepted: true,
        executionHandle: "exec-1",
      });

      // Track the real AXON attempt on the triage lease
      expect(
        env.router.recordTriageOperation({
          scopeId: "scope:e2e",
          fingerprint: "fp-e2e",
          holderId: "h-e2e",
          fencingToken: c1.lease.fencingToken,
          operationId: "op-attempt-1",
          state: "in_flight",
          attemptId: assign.packet.attemptId,
        }).status,
      ).toBe("recorded");

      // While worker runs, adopt repeated events without bumping inputVersion
      const adopted = await env.router.routeEventTriage({
        scopeId: "scope:e2e",
        fingerprint: "fp-e2e",
        event: baseEvent({ eventId: "e2e-2", summary: "repeat during run" }),
      });
      expect(adopted).toMatchObject({ status: "routed", outcome: "adopted", taskId: c1.taskId, inputVersion: 1 });

      // Query sees linked AXON attempt is in_flight
      const qRunning = await env.router.queryTriageOperation({
        scopeId: "scope:e2e",
        fingerprint: "fp-e2e",
      });
      expect(qRunning).toMatchObject({ status: "ok", operationState: "in_flight", takeoverEligible: false });

      // Worker delivers inputVersion 1 result -> verified -> COMPLETED -> cycle closed atomically
      await api("workers/worker-e2e/messages", {
        messageId: "m-result",
        timestamp: clock.currentIso(),
        type: "attempt.result",
        taskId: c1.taskId,
        attemptId: assign.packet.attemptId,
        inputVersion: 1,
        conclusion: "root cause identified",
        evidence: [{ id: "ev1", kind: "finding", source: "log:1", excerpt: "synthetic finding" }],
        artifacts: [],
        unresolved: [],
      });

      expect(env.store.getTask(c1.taskId)?.status).toBe("COMPLETED");
      expect(env.store.eventTriage?.getCycleByTaskId(c1.taskId)?.active).toBe(false);
      expect(env.store.eventTriage?.getLeaseByTaskId(c1.taskId)?.state).toBe("closed");

      // Next event starts isolated cycle 2
      const c2 = await env.router.routeEventTriage({
        scopeId: "scope:e2e",
        fingerprint: "fp-e2e",
        event: baseEvent({ eventId: "e2e-3" }),
      });
      expect(c2).toMatchObject({ status: "routed", outcome: "created", cycleNumber: 2 });
      if (c2.status === "routed") {
        expect(c2.taskId).not.toBe(c1.taskId);
      }
    } finally {
      await server.stop();
      env.close();
      tmp.cleanup();
    }
  });

  it("serializes concurrent multi-connection SQLite WAL races to a single active Goal and single takeover winner", async () => {
    const tmp = createTempDbPath();
    const clock = makeClock();
    const envA = await createRouter({
      dbPath: tmp.dbPath,
      clock,
      eventTriage: defineEventTriagePolicy({ authorize: () => true }),
    });
    const envB = await createRouter({
      dbPath: tmp.dbPath,
      clock,
      eventTriage: defineEventTriagePolicy({ authorize: () => true }),
    });
    try {
      const results = await Promise.all(
        Array.from({ length: 12 }, (_, idx) => {
          const target = idx % 2 === 0 ? envA.router : envB.router;
          return target.routeEventTriage({
            scopeId: "scope:race",
            fingerprint: "fp-race",
            event: baseEvent({ eventId: `race-${idx}` }),
          });
        }),
      );
      expect(results.every((r) => r.status === "routed")).toBe(true);
      const routed = results.filter((r): r is Extract<typeof r, { status: "routed" }> => r.status === "routed");
      const created = routed.filter((r) => r.outcome === "created");
      expect(created).toHaveLength(1);
      expect(new Set(routed.map((r) => r.taskId)).size).toBe(1);
      expect(envA.store.listTasks()).toHaveLength(1);

      const taskId = created[0].taskId;
      const acq = envA.router.acquireTriageLease({
        scopeId: "scope:race",
        fingerprint: "fp-race",
        taskId,
        holderId: "h0",
        ttlMs: 5_000,
      });
      if (acq.status !== "acquired") throw new Error("expected acquired");
      clock.advance(10_000);

      // Two racing takeovers on expired lease -> strictly one winner, one stale_fence
      const [tA, tB] = await Promise.all([
        Promise.resolve().then(() =>
          envA.router.takeoverTriageLease({
            scopeId: "scope:race",
            fingerprint: "fp-race",
            newHolderId: "winner-a",
            expectedFencingToken: acq.lease.fencingToken,
            ttlMs: 5_000,
          }),
        ),
        Promise.resolve().then(() =>
          envB.router.takeoverTriageLease({
            scopeId: "scope:race",
            fingerprint: "fp-race",
            newHolderId: "winner-b",
            expectedFencingToken: acq.lease.fencingToken,
            ttlMs: 5_000,
          }),
        ),
      ]);
      const statuses = [tA.status, tB.status].sort();
      expect(statuses).toEqual(["acquired", "stale_fence"]);
    } finally {
      envA.close();
      envB.close();
      tmp.cleanup();
    }
  });

  it("preserves matching, receipts, fencing monotonicity, clock high-water, and unqueried op guards across restart", async () => {
    const tmp = createTempDbPath();
    const clock = makeClock("2026-12-24T12:00:00.000Z");
    let first = await createRouter({
      dbPath: tmp.dbPath,
      clock,
      eventTriage: defineEventTriagePolicy({
        authorize: () => true,
      }),
    });

    let taskId: string;
    let evidenceId: string;
    let token1: number;
    const ev1 = baseEvent({ eventId: "rst-1", dedupKey: "rst-dedup-1" });
    try {
      const r1 = await first.router.routeEventTriage({
        scopeId: "scope:restart",
        fingerprint: "fp-rst",
        event: ev1,
        acquireLease: { holderId: "h-rst", ttlMs: 10_000 },
      });
      if (r1.status !== "routed" || !r1.lease) throw new Error("expected routed");
      taskId = r1.taskId;
      evidenceId = r1.evidenceId;
      token1 = r1.lease.fencingToken;

      const now = clock.currentIso();
      first.store.insertAttempt({
        attemptId: "att-rst-1",
        taskId,
        workerId: "worker-1",
        phase: "investigate",
        status: "DISPATCHED",
        executionHandle: "exec-rst-1",
        dispatchedInputVersion: 1,
        acceptedInputVersion: 1,
        packetJson: "{}",
        lastHeartbeatAt: null,
        lastProgressAt: null,
        lastCheckpointId: null,
        evidenceJson: "[]",
        resultJson: null,
        verificationJson: null,
        error: null,
        createdAt: now,
        updatedAt: now,
      });

      expect(
        first.router.recordTriageOperation({
          scopeId: "scope:restart",
          fingerprint: "fp-rst",
          holderId: "h-rst",
          fencingToken: token1,
          operationId: "op-rst",
          state: "in_flight",
          attemptId: "att-rst-1",
        }).status,
      ).toBe("recorded");
      // Advance clock past expiry before crash/restart
      clock.advance(20_000);
      first.router.renewTriageLease({
        scopeId: "scope:restart",
        fingerprint: "fp-rst",
        holderId: "h-rst",
        fencingToken: token1,
        ttlMs: 10_000,
      }); // observes new wall time into event_triage_clock
    } finally {
      first.close();
    }

    // Reopen with clock rolled backward to verify persistent high-water
    clock.setIso("2026-12-24T12:00:05.000Z");
    const second = await createRouter({
      dbPath: tmp.dbPath,
      clock,
      eventTriage: defineEventTriagePolicy({
        authorize: () => true,
      }),
    });
    try {
      await second.router.startupRecovery();

      // Receipt replay still returns exact original receipt after restart
      const replay = await second.router.routeEventTriage({
        scopeId: "scope:restart",
        fingerprint: "fp-rst",
        event: ev1,
      });
      expect(replay).toMatchObject({
        status: "routed",
        duplicate: true,
        taskId,
        evidenceId,
      });

      // Lease remains expired despite clock rollback
      expect(
        second.router.renewTriageLease({
          scopeId: "scope:restart",
          fingerprint: "fp-rst",
          holderId: "h-rst",
          fencingToken: token1,
          ttlMs: 10_000,
        }).status,
      ).toBe("lease_expired");

      // In-flight op still requires query before takeover after restart
      expect(
        second.router.takeoverTriageLease({
          scopeId: "scope:restart",
          fingerprint: "fp-rst",
          newHolderId: "h-rst-2",
          expectedFencingToken: token1,
          ttlMs: 10_000,
        }).status,
      ).toBe("query_required");

      second.store.updateAttempt("att-rst-1", {
        status: "CANCELLED",
        error: "verified cancelled",
        updatedAt: clock.currentIso(),
      });

      const queried = await second.router.queryTriageOperation({
        scopeId: "scope:restart",
        fingerprint: "fp-rst",
      });
      expect(queried).toMatchObject({ status: "ok", operationState: "cancelled", takeoverEligible: true });

      const taken = second.router.takeoverTriageLease({
        scopeId: "scope:restart",
        fingerprint: "fp-rst",
        newHolderId: "h-rst-2",
        expectedFencingToken: token1,
        expectedOperationId: "op-rst",
        ttlMs: 10_000,
      });
      expect(taken.status).toBe("acquired");
      if (taken.status !== "acquired") throw new Error("expected acquired");
      expect(taken.lease.fencingToken).toBeGreaterThan(token1);
    } finally {
      second.close();
      tmp.cleanup();
    }
  });

  it("enforces live authorization before capacity observability on create, adopt, and replay", async () => {
    const tmp = createTempDbPath();
    const clock = makeClock();
    let allow = true;
    const { router, close } = await createRouter({
      dbPath: tmp.dbPath,
      clock,
      eventTriage: defineEventTriagePolicy({
        authorize: () => allow,
        maxReceiptsPerScope: 2,
        maxEvidencePerCycle: 2,
      }),
    });
    try {
      const baseEvent = (eventId: string, label: string) => ({
        eventId,
        source: "sensor:generic",
        kind: "generic_signal",
        occurredAt: clock.currentIso(),
        payload: { label },
      });

      // Below cap: denied caller gets denied (not capacity) for create_goal
      allow = false;
      expect(
        await router.routeEventTriage({
          scopeId: "scope:cap",
          fingerprint: "fp-cap",
          event: baseEvent("ev-denied-below", "denied"),
        }),
      ).toEqual({ status: "denied" });

      // Authorized create_goal fills slot 1 of 2
      allow = true;
      const created = await router.routeEventTriage({
        scopeId: "scope:cap",
        fingerprint: "fp-cap",
        event: baseEvent("ev-1", "first"),
      });
      expect(created).toMatchObject({ status: "routed", outcome: "created", duplicate: false });

      // Below cap: denied caller gets denied for adopt
      allow = false;
      expect(
        await router.routeEventTriage({
          scopeId: "scope:cap",
          fingerprint: "fp-cap",
          event: baseEvent("ev-denied-adopt-below", "denied"),
        }),
      ).toEqual({ status: "denied" });

      // Authorized adopt fills slot 2 of 2 (both scope receipts and cycle evidence at cap)
      allow = true;
      const adopted = await router.routeEventTriage({
        scopeId: "scope:cap",
        fingerprint: "fp-cap",
        event: baseEvent("ev-2", "second"),
      });
      expect(adopted).toMatchObject({ status: "routed", outcome: "adopted", duplicate: false });

      const rowsAtCap = countTableRows(tmp.dbPath);

      // At cap: denied caller ALWAYS receives denied (never capacity) for create_goal, adopt, and replay
      allow = false;
      expect(
        await router.routeEventTriage({
          scopeId: "scope:cap",
          fingerprint: "fp-cap-new",
          event: baseEvent("ev-denied-create-at-cap", "denied"),
        }),
      ).toEqual({ status: "denied" });
      expect(
        await router.routeEventTriage({
          scopeId: "scope:cap",
          fingerprint: "fp-cap",
          event: baseEvent("ev-denied-adopt-at-cap", "denied"),
        }),
      ).toEqual({ status: "denied" });
      expect(
        await router.routeEventTriage({
          scopeId: "scope:cap",
          fingerprint: "fp-cap",
          event: baseEvent("ev-1", "first"),
        }),
      ).toEqual({ status: "denied" });
      expect(
        await router.routeEventTriage({
          scopeId: "scope:cap",
          fingerprint: "fp-cap",
          event: baseEvent("ev-2", "second"),
        }),
      ).toEqual({ status: "denied" });

      // Authorized caller at cap observes capacity for new create_goal & adopt without mutating state
      allow = true;
      expect(
        await router.routeEventTriage({
          scopeId: "scope:cap",
          fingerprint: "fp-cap-new",
          event: baseEvent("ev-auth-create-at-cap", "new"),
        }),
      ).toEqual({ status: "capacity", reason: "scope_receipt_capacity_reached" });
      expect(
        await router.routeEventTriage({
          scopeId: "scope:cap",
          fingerprint: "fp-cap",
          event: baseEvent("ev-auth-adopt-at-cap", "adopt"),
        }),
      ).toEqual({ status: "capacity", reason: "scope_receipt_capacity_reached" });
      expect(countTableRows(tmp.dbPath)).toEqual(rowsAtCap);

      // Authorized exact-request retry still replays durable receipt while at cap
      const replay = await router.routeEventTriage({
        scopeId: "scope:cap",
        fingerprint: "fp-cap",
        event: baseEvent("ev-1", "first"),
      });
      expect(replay).toMatchObject({ status: "routed", outcome: "created", duplicate: true });

      // Separate test for cycle evidence capacity check ordering after authorization
      // Create a second router with maxReceiptsPerScope > maxEvidencePerCycle
      const tmp2 = createTempDbPath();
      const evCap = await createRouter({
        dbPath: tmp2.dbPath,
        clock,
        eventTriage: defineEventTriagePolicy({
          authorize: () => allow,
          maxReceiptsPerScope: 10,
          maxEvidencePerCycle: 1,
        }),
      });
      try {
        allow = true;
        expect(
          await evCap.router.routeEventTriage({
            scopeId: "scope:evcap",
            fingerprint: "fp-evcap",
            event: baseEvent("ev-c1", "first"),
          }),
        ).toMatchObject({ status: "routed", outcome: "created", duplicate: false });

        const evCapRowsBefore = countTableRows(tmp2.dbPath);
        clock.advance(5_000);

        allow = false;
        expect(
          await evCap.router.routeEventTriage({
            scopeId: "scope:evcap",
            fingerprint: "fp-evcap",
            event: baseEvent("ev-c2-denied", "second"),
          }),
        ).toEqual({ status: "denied" });

        allow = true;
        expect(
          await evCap.router.routeEventTriage({
            scopeId: "scope:evcap",
            fingerprint: "fp-evcap",
            event: baseEvent("ev-c2-auth", "second"),
          }),
        ).toEqual({ status: "capacity", reason: "cycle_evidence_capacity_reached" });
        expect(countTableRows(tmp2.dbPath)).toEqual(evCapRowsBefore);
      } finally {
        evCap.close();
        tmp2.cleanup();
      }
    } finally {
      close();
      tmp.cleanup();
    }
  });

  it("handles exact 64 KiB payloads with max metadata and returns invalid (not throwing) on bad inputs", async () => {
    const tmp = createTempDbPath();
    const clock = makeClock();
    const { router, close } = await createRouter({
      dbPath: tmp.dbPath,
      clock,
      eventTriage: defineEventTriagePolicy({
        authorize: () => true,
      }),
    });
    try {
      const makeExactPayload = (targetBytes: number) => {
        const prefix = '{"pad":"';
        const suffix = '"}';
        const padLen = targetBytes - Buffer.byteLength(prefix + suffix, "utf8");
        return { pad: "x".repeat(padLen) };
      };
      const exact64KiB = makeExactPayload(65_536);
      expect(Buffer.byteLength(JSON.stringify(exact64KiB), "utf8")).toBe(65_536);

      const attributes: Record<string, string> = {};
      for (let i = 0; i < 16; i++) {
        attributes[`k${String(i).padStart(2, "0")}`] = "a".repeat(256);
      }
      const maxRevision = {
        revisionId: "r".repeat(128),
        sourceRevision: "s".repeat(128),
        observedAt: clock.currentIso(),
        attributes,
      };
      const maxEvent = {
        eventId: "e".repeat(256),
        source: "sensor:generic",
        kind: "generic_signal",
        occurredAt: clock.currentIso(),
        dedupKey: "d".repeat(256),
        summary: "m".repeat(1000),
        payload: exact64KiB,
        rawText: "t".repeat(8000),
      };
      const maxScopeId = `s${"a".repeat(127)}`;
      const maxFingerprint = "f".repeat(256);

      // Preview start_new_cycle succeeds without throwing
      const previewStart = router.previewEventTriage({
        scopeId: maxScopeId,
        fingerprint: maxFingerprint,
        event: maxEvent,
        revision: maxRevision,
      });
      expect(previewStart).toMatchObject({ status: "preview", decision: "start_new_cycle" });

      // Route create_goal succeeds without throwing
      const routed = await router.routeEventTriage({
        scopeId: maxScopeId,
        fingerprint: maxFingerprint,
        event: maxEvent,
        revision: maxRevision,
      });
      expect(routed).toMatchObject({ status: "routed", outcome: "created", duplicate: false });

      // Preview duplicate_event succeeds without throwing
      const previewDup = router.previewEventTriage({
        scopeId: maxScopeId,
        fingerprint: maxFingerprint,
        event: maxEvent,
        revision: maxRevision,
      });
      expect(previewDup).toMatchObject({ status: "preview", decision: "duplicate_event" });

      // Route exact retry replays duplicate without throwing
      const routedDup = await router.routeEventTriage({
        scopeId: maxScopeId,
        fingerprint: maxFingerprint,
        event: maxEvent,
        revision: maxRevision,
      });
      expect(routedDup).toMatchObject({ status: "routed", outcome: "created", duplicate: true });

      // Preview conflict with mutated summary (same eventId) succeeds without throwing
      const previewConflict = router.previewEventTriage({
        scopeId: maxScopeId,
        fingerprint: maxFingerprint,
        event: { ...maxEvent, summary: "n".repeat(1000) },
        revision: maxRevision,
      });
      expect(previewConflict).toMatchObject({ status: "preview", decision: "conflict" });

      // Preview & route adopt_existing with exact 64 KiB payload + max metadata succeed
      const adoptEvent = { ...maxEvent, eventId: "g".repeat(256), dedupKey: "h".repeat(256) };
      const previewAdopt = router.previewEventTriage({
        scopeId: maxScopeId,
        fingerprint: maxFingerprint,
        event: adoptEvent,
        revision: maxRevision,
      });
      expect(previewAdopt).toMatchObject({ status: "preview", decision: "adopt_existing" });

      const routedAdopt = await router.routeEventTriage({
        scopeId: maxScopeId,
        fingerprint: maxFingerprint,
        event: adoptEvent,
        revision: maxRevision,
      });
      expect(routedAdopt).toMatchObject({ status: "routed", outcome: "adopted", duplicate: false });

      // Genuinely invalid inputs return typed invalid (never throw) on both preview and route
      const badPayloads: Array<Record<string, unknown>> = [
        makeExactPayload(65_537),
        Object.defineProperty({}, "constructor", { value: "bad", enumerable: true }),
        Object.defineProperty({}, "prototype", { value: "bad", enumerable: true }),
        { nonFinite: Number.POSITIVE_INFINITY },
        { notPlain: new Date() },
      ];
      for (const [idx, badPayload] of badPayloads.entries()) {
        const badReq = {
          scopeId: "scope:invalid",
          fingerprint: "fp-invalid",
          event: {
            eventId: `bad-${idx}`,
            source: "sensor:generic",
            kind: "generic_signal",
            occurredAt: clock.currentIso(),
            payload: badPayload,
          },
        };
        expect(router.previewEventTriage(badReq).status).toBe("invalid");
        expect((await router.routeEventTriage(badReq)).status).toBe("invalid");
      }

      // Forbidden keys in revision.attributes return typed invalid (never throw)
      for (const badKey of ["constructor", "prototype", "__proto__"]) {
        const badAttrs: Record<string, string> = {};
        Object.defineProperty(badAttrs, badKey, { value: "bad", enumerable: true });
        const badRevReq = {
          scopeId: "scope:invalid",
          fingerprint: "fp-invalid",
          event: {
            eventId: `bad-rev-${badKey}`,
            source: "sensor:generic",
            kind: "generic_signal",
            occurredAt: clock.currentIso(),
            payload: {},
          },
          revision: {
            revisionId: "rev-bad",
            attributes: badAttrs,
          },
        };
        expect(router.previewEventTriage(badRevReq).status).toBe("invalid");
        expect((await router.routeEventTriage(badRevReq)).status).toBe("invalid");
      }
    } finally {
      close();
      tmp.cleanup();
    }
  });

  it("persists monotonic clock high-water on live adopt lease_expired rejection across rollback and restart", async () => {
    const tmp = createTempDbPath();
    const clock = makeClock("2026-12-24T12:00:00.000Z");
    let allow = true;
    const baseEvent = (eventId: string) => ({
      eventId,
      source: "sensor:generic",
      kind: "generic_signal",
      occurredAt: clock.currentIso(),
      payload: { seq: eventId },
    });

    let token1 = 0;
    let initialHighwater = 0;

    const first = await createRouter({
      dbPath: tmp.dbPath,
      clock,
      eventTriage: defineEventTriagePolicy({
        authorize: () => allow,
      }),
    });
    try {
      const created = await first.router.routeEventTriage({
        scopeId: "scope:expiry",
        fingerprint: "fp-expiry",
        event: baseEvent("ev-exp-1"),
        acquireLease: { holderId: "holder-a", ttlMs: 10_000 },
      });
      expect(created.status).toBe("routed");
      if (created.status !== "routed" || !created.lease) throw new Error("expected lease");
      token1 = created.lease.fencingToken;
      initialHighwater = Date.parse(clock.currentIso());
      expect(countTableRows(tmp.dbPath).clockHighwater).toBe(initialHighwater);

      // Advance past lease expiry (10s TTL)
      clock.advance(15_000);
      const expiredTimeMs = Date.parse(clock.currentIso());

      // Zero-write preview must observe expiry WITHOUT persisting clock high-water
      const previewExpired = first.router.previewEventTriage({
        scopeId: "scope:expiry",
        fingerprint: "fp-expiry",
        event: baseEvent("ev-exp-preview"),
        leaseFence: { holderId: "holder-a", fencingToken: token1 },
      });
      expect(previewExpired).toMatchObject({ status: "preview", decision: "conflict", reason: "lease_expired" });
      expect(countTableRows(tmp.dbPath).clockHighwater).toBe(initialHighwater);

      // Denied live adopt must NOT advance clock high-water
      allow = false;
      expect(
        await first.router.routeEventTriage({
          scopeId: "scope:expiry",
          fingerprint: "fp-expiry",
          event: baseEvent("ev-exp-denied"),
          leaseFence: { holderId: "holder-a", fencingToken: token1 },
        }),
      ).toEqual({ status: "denied" });
      expect(countTableRows(tmp.dbPath).clockHighwater).toBe(initialHighwater);

      // Authorized live adopt rejected with lease_expired MUST persist clock high-water
      allow = true;
      const rejected = await first.router.routeEventTriage({
        scopeId: "scope:expiry",
        fingerprint: "fp-expiry",
        event: baseEvent("ev-exp-live-1"),
        leaseFence: { holderId: "holder-a", fencingToken: token1 },
      });
      expect(rejected).toEqual({ status: "lease_expired", reason: "lease_expired" });
      expect(countTableRows(tmp.dbPath).clockHighwater).toBe(expiredTimeMs);

      // Same-process wall-clock rollback must NOT revive the expired lease
      clock.setIso("2026-12-24T12:00:05.000Z");
      expect(
        await first.router.routeEventTriage({
          scopeId: "scope:expiry",
          fingerprint: "fp-expiry",
          event: baseEvent("ev-exp-live-rollback"),
          leaseFence: { holderId: "holder-a", fencingToken: token1 },
        }),
      ).toEqual({ status: "lease_expired", reason: "lease_expired" });
    } finally {
      first.close();
    }

    // Reopen after restart with rolled-back wall clock: lease must remain expired
    clock.setIso("2026-12-24T12:00:02.000Z");
    const second = await createRouter({
      dbPath: tmp.dbPath,
      clock,
      eventTriage: defineEventTriagePolicy({
        authorize: () => true,
      }),
    });
    try {
      await second.router.startupRecovery();
      expect(
        await second.router.routeEventTriage({
          scopeId: "scope:expiry",
          fingerprint: "fp-expiry",
          event: baseEvent("ev-exp-after-restart"),
          leaseFence: { holderId: "holder-a", fencingToken: token1 },
        }),
      ).toEqual({ status: "lease_expired", reason: "lease_expired" });
      expect(
        second.router.renewTriageLease({
          scopeId: "scope:expiry",
          fingerprint: "fp-expiry",
          holderId: "holder-a",
          fencingToken: token1,
          ttlMs: 10_000,
        }).status,
      ).toBe("lease_expired");
    } finally {
      second.close();
      tmp.cleanup();
    }
  });

  it("fails closed on unsettled/contradictory attempt-bound settlements and changed attempt bindings", async () => {
    const tmp = createTempDbPath();
    const clock = makeClock("2026-12-24T12:00:00.000Z");
    const env = await createRouter({
      dbPath: tmp.dbPath,
      clock,
      eventTriage: defineEventTriagePolicy({
        authorize: () => true,
      }),
    });
    try {
      const routed = await env.router.routeEventTriage({
        scopeId: "scope:attempt-bind",
        fingerprint: "fp-bind",
        event: {
          eventId: "ev-bind-1",
          source: "sensor:generic",
          kind: "generic_signal",
          occurredAt: clock.currentIso(),
          payload: { label: "bind-test" },
        },
        acquireLease: { holderId: "holder-b", ttlMs: 60_000 },
      });
      if (routed.status !== "routed" || !routed.lease) throw new Error("expected routed with lease");
      const { taskId, cycleId } = routed;
      const token = routed.lease.fencingToken;

      const makeAttempt = (attemptId: string, status: "DISPATCHED" | "FAILED") => {
        const now = clock.currentIso();
        env.store.insertAttempt({
          attemptId,
          taskId,
          workerId: "worker-1",
          phase: "investigate",
          status,
          executionHandle: `exec-${attemptId}`,
          dispatchedInputVersion: 1,
          acceptedInputVersion: 1,
          packetJson: "{}",
          lastHeartbeatAt: null,
          lastProgressAt: null,
          lastCheckpointId: null,
          evidenceJson: "[]",
          resultJson: null,
          verificationJson: null,
          error: status === "FAILED" ? "synthetic failure" : null,
          createdAt: now,
          updatedAt: now,
        });
      };

      makeAttempt("att-1", "DISPATCHED");
      makeAttempt("att-2", "FAILED");

      // Non-AXON / unlinked operations without attemptId are deferred and rejected as invalid
      expect(
        env.router.recordTriageOperation({
          scopeId: "scope:attempt-bind",
          fingerprint: "fp-bind",
          holderId: "holder-b",
          fencingToken: token,
          operationId: "op-external",
          state: "in_flight",
        } as Parameters<typeof env.router.recordTriageOperation>[0]).status,
      ).toBe("invalid");

      // Bind op-1 to active attempt att-1
      expect(
        env.router.recordTriageOperation({
          scopeId: "scope:attempt-bind",
          fingerprint: "fp-bind",
          holderId: "holder-b",
          fencingToken: token,
          operationId: "op-1",
          state: "in_flight",
          attemptId: "att-1",
        }).status,
      ).toBe("recorded");

      // Changing attemptId binding under the same operationId must fail closed with conflict
      expect(
        env.router.recordTriageOperation({
          scopeId: "scope:attempt-bind",
          fingerprint: "fp-bind",
          holderId: "holder-b",
          fencingToken: token,
          operationId: "op-1",
          state: "in_flight",
          attemptId: "att-2",
        }).status,
      ).toBe("conflict");

      // Settling with a mismatched attemptId must fail closed with conflict
      expect(
        env.router.recordTriageOperation({
          scopeId: "scope:attempt-bind",
          fingerprint: "fp-bind",
          holderId: "holder-b",
          fencingToken: token,
          operationId: "op-1",
          state: "failed",
          attemptId: "att-2",
        }).status,
      ).toBe("conflict");

      // Caller-reported definitive settlement while Router attempt att-1 is still DISPATCHED fails closed
      expect(
        env.router.recordTriageOperation({
          scopeId: "scope:attempt-bind",
          fingerprint: "fp-bind",
          holderId: "holder-b",
          fencingToken: token,
          operationId: "op-1",
          state: "completed",
          attemptId: "att-1",
        }).status,
      ).toBe("operation_active");

      // Even if a stored lease row carries a stale settled state while attempt att-1 is still DISPATCHED,
      // releaseTriageLease and replacing with a new operationId must both fail closed.
      env.store.eventTriage!.updateLease(cycleId, {
        inFlightOpState: "completed",
        lastQueriedOpId: "op-1",
        lastQueriedOutcome: "completed",
        lastQueriedAt: clock.currentIso(),
        updatedAt: clock.currentIso(),
      });
      expect(
        env.router.releaseTriageLease({
          scopeId: "scope:attempt-bind",
          fingerprint: "fp-bind",
          holderId: "holder-b",
          fencingToken: token,
        }).status,
      ).toBe("operation_active");
      expect(
        env.router.recordTriageOperation({
          scopeId: "scope:attempt-bind",
          fingerprint: "fp-bind",
          holderId: "holder-b",
          fencingToken: token,
          operationId: "op-2",
          state: "in_flight",
          attemptId: "att-2",
        }).status,
      ).toBe("operation_active");

      // Transition authoritative Router attempt att-1 to FAILED
      env.store.updateAttempt("att-1", {
        status: "FAILED",
        error: "authoritative failure",
        updatedAt: clock.currentIso(),
      });

      // Contradictory caller-reported settlement must fail closed with conflict
      expect(
        env.router.recordTriageOperation({
          scopeId: "scope:attempt-bind",
          fingerprint: "fp-bind",
          holderId: "holder-b",
          fencingToken: token,
          operationId: "op-1",
          state: "cancelled",
          attemptId: "att-1",
        }).status,
      ).toBe("conflict");

      // Matching authoritative state succeeds and allows lease release
      expect(
        env.router.recordTriageOperation({
          scopeId: "scope:attempt-bind",
          fingerprint: "fp-bind",
          holderId: "holder-b",
          fencingToken: token,
          operationId: "op-1",
          state: "failed",
          attemptId: "att-1",
        }).status,
      ).toBe("recorded");

      // Reopening a definitively settled operationId to in_flight must fail closed with conflict
      expect(
        env.router.recordTriageOperation({
          scopeId: "scope:attempt-bind",
          fingerprint: "fp-bind",
          holderId: "holder-b",
          fencingToken: token,
          operationId: "op-1",
          state: "in_flight",
          attemptId: "att-1",
        }).status,
      ).toBe("conflict");

      expect(
        env.router.releaseTriageLease({
          scopeId: "scope:attempt-bind",
          fingerprint: "fp-bind",
          holderId: "holder-b",
          fencingToken: token,
        }).status,
      ).toBe("released");

      // Unlinked legacy SQLite lease row (inFlightOpId with null inFlightAttemptId) must fail closed
      // across queryTriageOperation, releaseTriageLease, recordTriageOperation, and takeoverTriageLease.
      const reacquired = env.router.acquireTriageLease({
        scopeId: "scope:attempt-bind",
        fingerprint: "fp-bind",
        holderId: "holder-b",
        ttlMs: 10_000,
      });
      if (reacquired.status !== "acquired") throw new Error("expected reacquired");
      env.store.eventTriage!.updateLease(cycleId, {
        inFlightOpId: "op-legacy-unlinked",
        inFlightOpState: "completed",
        inFlightAttemptId: null,
        lastQueriedOpId: "op-legacy-unlinked",
        lastQueriedOutcome: "completed",
        lastQueriedAt: clock.currentIso(),
        updatedAt: clock.currentIso(),
      });
      const legacyQuery = await env.router.queryTriageOperation({
        scopeId: "scope:attempt-bind",
        fingerprint: "fp-bind",
      });
      expect(legacyQuery).toMatchObject({
        status: "ok",
        operationState: "unknown",
        takeoverEligible: false,
        detail: "unlinked_external_operation_unsupported",
      });
      expect(
        env.router.releaseTriageLease({
          scopeId: "scope:attempt-bind",
          fingerprint: "fp-bind",
          holderId: "holder-b",
          fencingToken: reacquired.lease.fencingToken,
        }).status,
      ).toBe("operation_active");
      expect(
        env.router.recordTriageOperation({
          scopeId: "scope:attempt-bind",
          fingerprint: "fp-bind",
          holderId: "holder-b",
          fencingToken: reacquired.lease.fencingToken,
          operationId: "op-new",
          state: "in_flight",
          attemptId: "att-2",
        }).status,
      ).toBe("operation_active");
      clock.advance(15_000);
      expect(
        env.router.takeoverTriageLease({
          scopeId: "scope:attempt-bind",
          fingerprint: "fp-bind",
          newHolderId: "holder-c",
          expectedFencingToken: reacquired.lease.fencingToken,
          expectedOperationId: "op-legacy-unlinked",
          ttlMs: 10_000,
        }).status,
      ).toBe("operation_unknown");
    } finally {
      env.close();
      tmp.cleanup();
    }
  });
});
