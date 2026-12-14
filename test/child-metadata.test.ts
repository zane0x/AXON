import { describe, expect, it } from "vitest";
import { HttpWsServer, PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import type { AttemptAssignMessage, WorkerSyncResponse } from "../src/protocol/index.js";
import { definePlugin, type ChildTaskSpec } from "../src/sdk/index.js";
import { createTempDbPath } from "./helpers.js";

const scope = { mode: "read_only", allowedResources: ["repo:axon"], allowedActions: ["read"], forbiddenActions: ["write"] };
const capabilities = { runtime: "test", resources: ["repo:axon"], supportsAppendInput: true,
  supportsQuery: false, supportsCancel: false, supportsResume: false, inputAckGranularity: "received", maxConcurrency: 3 };

const design: ChildTaskSpec = { key: "a", title: "Design", goal: "Design", phase: "delivery",
  authScope: scope, deliverableSpec: {},
  metadata: { taskKind: "design", executionProfile: "read-only" } };
const implement: ChildTaskSpec = { key: "b", title: "Implement", goal: "Implement", phase: "delivery",
  authScope: scope, deliverableSpec: {},
  metadata: { taskKind: "implementation", executionProfile: "scratch", evidenceContract: "diff-and-tests.v1" } };
const legacy: ChildTaskSpec = { key: "c", title: "Legacy", goal: "Legacy", phase: "delivery",
  authScope: scope, deliverableSpec: {} };

async function start(db: string, choices: { plan: () => unknown }) {
  const store = new SqliteStore(db);
  const plugins = new PluginRegistry();
  await plugins.use(definePlugin({
    name: "metadata-test",
    register(ctx) {
      ctx.registerWorkPlugin({
        name: "test-work",
        matches: (event) => event.kind === "goal",
        deriveGroupKey: () => undefined,
        createInitialPlan: () => ({ title: "Parent", goal: "Parent", phase: "plan", authScope: scope,
          requiredResources: ["repo:axon"], deliverableSpec: {}, context: {} }),
        async verifyResult() {
          return { status: "verified", summary: "Independent review", reasons: [] };
        },
      });
      ctx.registerDecisionPolicy?.({
        name: "test-plan",
        async decide(ctx) {
          const base = { expectedInputVersion: ctx.task.inputVersion, reason: "test" };
          if (ctx.allowedActions.includes("dispatch_children")) {
            return { ...base, action: "dispatch_children",
              children: choices.plan() as ChildTaskSpec[], idempotencyKey: "plan-key" };
          }
          return { ...base, action: "noop" };
        },
      });
    },
  }));
  const router = new RouterService({ store, plugins, allowedWorkers: ["w", "w2"] });
  const server = new HttpWsServer({ router, host: "127.0.0.1", port: 0, authToken: "test-token" });
  const addr = await server.start();
  const api = async (path: string, data?: object) => {
    const r = await fetch(addr.url + "/api/v1/" + path, {
      headers: { authorization: "Bearer test-token", "content-type": "application/json" },
      ...(data === undefined ? {} : { method: "POST", body: JSON.stringify(data) }),
    });
    return { status: r.status, body: await r.json() };
  };
  return {
    api,
    inspect: async (id: string) => (await api("tasks/" + id)).body,
    admit: async (eventId: string) =>
      (await api("events", { eventId, source: "test", kind: "goal" })).body,
    sync: async (worker = "w") => ((await api(`workers/${worker}/sync`, { capabilities })).body as WorkerSyncResponse)
      .pendingMessages.filter((msg): msg is AttemptAssignMessage => msg.type === "attempt.assign"),
    close: async () => { await server.stop(); store.close(); },
  };
}

describe("schema-constrained read-only child metadata", () => {
  it("persists metadata, delivers it verbatim in TaskPacket.context, and survives restart and replay", async () => {
    const tmp = createTempDbPath("axon-child-metadata-");
    const choices = { plan: () => [design, implement, legacy] };
    let env = await start(tmp.dbPath, choices);
    try {
      const parent = (await env.admit("goal")).taskId as string;
      // Duplicate admission replays the same parent and plan.
      expect((await env.admit("goal")).taskId).toBe(parent);
      const children = (await env.inspect(parent)).childPlans[0].children;
      expect(children.map((c: { metadata: unknown }) => c.metadata)).toEqual([
        design.metadata, implement.metadata, null,
      ]);
      const [a, b, c] = children;

      await env.close();
      env = await start(tmp.dbPath, choices);
      await env.sync("w");
      const assignments = await env.sync("w");
      const byTask = new Map(assignments.map((m) => [m.packet.taskId, m]));
      // A second, independent Worker sees no duplicate assignments.
      expect(await env.sync("w2")).toEqual([]);

      const packetB = byTask.get(b.taskId)!.packet;
      expect(packetB.context).toMatchObject({
        parentTaskId: parent, parentInputVersion: 1, childKey: "b",
        metadata: implement.metadata,
      });
      expect(byTask.get(a.taskId)!.packet.context.metadata).toEqual(design.metadata);
      // Older clients without metadata keep the previous context shape.
      expect(byTask.get(c.taskId)!.packet.context).not.toHaveProperty("metadata");
      // Metadata does not widen authorization.
      expect(packetB.authScope.allowedActions).toEqual(["read"]);
      expect(packetB.authScope.forbiddenActions).toContain("write");

      // Persisted on the task itself, bound to the same parent/child identity.
      const taskB = await env.inspect(b.taskId);
      expect(JSON.parse(taskB.task.contextJson)).toMatchObject({
        parentTaskId: parent, parentInputVersion: 1, childKey: "b",
        metadata: implement.metadata,
      });
      expect(taskB.parent.metadata).toEqual(implement.metadata);
    } finally { await env.close(); tmp.cleanup(); }
  });

  it("rejects arbitrary, reserved, oversized, and incomplete metadata without a fallback plan", async () => {
    const tmp = createTempDbPath("axon-child-metadata-invalid-");
    let current: unknown = [design];
    const env = await start(tmp.dbPath, { plan: () => current });
    try {
      const variants: Array<[string, unknown]> = [
        ["arbitrary-object", [{ ...implement, metadata: { taskKind: "implementation", executionProfile: "scratch", payload: { x: 1 } } }]],
        ["reserved-field", [{ ...implement, metadata: { taskKind: "implementation", executionProfile: "scratch", parentTaskId: "tsk_evil" } }]],
        ["oversized", [{ ...implement, metadata: { taskKind: "i".repeat(100), executionProfile: "scratch" } }]],
        ["incomplete", [{ ...implement, metadata: { taskKind: "implementation" } }]],
        ["not-an-object", [{ ...implement, metadata: "implementation" }]],
        ["unknown-spec-field", [{ ...implement, taskKind: "implementation" }]],
        // Metadata never grants scope beyond the parent.
        ["scope-escalation", [{ ...implement, authScope: { ...scope, allowedActions: ["read", "write"], forbiddenActions: [] } }]],
      ];
      for (const [name, plan] of variants) {
        current = plan;
        const parent = (await env.admit("goal-" + name)).taskId as string;
        const view = await env.inspect(parent);
        expect(view.childPlans, name).toEqual([]);
        expect(view.decisions.some((d: { status: string }) => d.status === "rejected"), name).toBe(true);
      }
      expect(await env.sync("w")).toEqual([]);
    } finally { await env.close(); tmp.cleanup(); }
  });
});
