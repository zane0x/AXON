import crypto from "node:crypto";
import { describe, expect, it } from "vitest";
import { HttpWsServer, PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import type { AttemptAssignMessage, WorkerSyncResponse } from "../src/protocol/index.js";
import { definePlugin, type ChildTaskSpec } from "../src/sdk/index.js";
import { createTempDbPath } from "./helpers.js";

const scope = { mode: "read_only", allowedResources: ["repo:axon"], allowedActions: ["read"], forbiddenActions: ["write"] };
const makePlan = (): ChildTaskSpec[] => [
  { key: "a", title: "A", goal: "A", phase: "delivery", authScope: scope, deliverableSpec: {}, approvalPrompt: "Approve A" },
  { key: "b", title: "B", goal: "B", phase: "delivery", authScope: scope, deliverableSpec: {} },
  { key: "c", title: "C", goal: "C", phase: "delivery", authScope: scope, deliverableSpec: {}, dependsOn: ["a"] },
];
const capabilities = { runtime: "test", resources: ["repo:axon"], supportsAppendInput: false,
  supportsQuery: false, supportsCancel: false, supportsResume: false, inputAckGranularity: "received", maxConcurrency: 3 };
const envelope = () => ({ messageId: crypto.randomUUID(), timestamp: new Date().toISOString() });

async function start(db: string, choices: { plan: ChildTaskSpec[]; verifyA: boolean; deferPlan?: boolean; noPlan?: boolean }) {
  const store = new SqliteStore(db);
  const plugins = new PluginRegistry();
  await plugins.use(definePlugin({
    name: "child-test",
    register(ctx) {
      ctx.registerWorkPlugin({
        name: "test-work",
        matches: (event) => event.kind === "goal",
        deriveGroupKey: () => undefined,
        createInitialPlan: () => ({ title: "Parent", goal: "Parent", phase: "plan", authScope: scope,
          requiredResources: ["repo:axon"], deliverableSpec: {}, context: { privateParentContext: true } }),
        verifyResult(ctx) {
          const verified = ctx.parent ? ctx.parent.childKey !== "a" || choices.verifyA : false;
          return { status: verified ? "verified" : "needs_review", summary: "Independent review", reasons: [] };
        },
      });
      ctx.registerDecisionPolicy?.({
        name: "test-plan",
        decide(ctx) {
          const base = { expectedInputVersion: ctx.task.inputVersion, reason: "test" };
          if (!choices.noPlan && (!choices.deferPlan || ctx.trigger.kind === "worker_result") && ctx.allowedActions.includes("dispatch_children")) {
            return { ...base, action: "dispatch_children", children: choices.plan, idempotencyKey: "same-policy-key" };
          }
          return { ...base, action: "noop" };
        },
      });
    },
  }));
  const router = new RouterService({ store, plugins, allowedWorkers: ["w"] });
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
    router, store, api,
    inspect: async (id: string) => (await api("tasks/" + id)).body,
    admit: async (eventId: string) => api("events", { eventId, source: "test", kind: "goal" }),
    sync: async () => ((await api("workers/w/sync", { capabilities })).body as WorkerSyncResponse)
      .pendingMessages.filter((msg): msg is AttemptAssignMessage => msg.type === "attempt.assign"),
    complete: async (assignment: AttemptAssignMessage, inputVersion = assignment.packet.inputVersion) => {
      const { taskId, attemptId } = assignment.packet;
      await api("workers/w/messages", { ...envelope(), type: "attempt.accept", taskId, attemptId,
        inReplyTo: assignment.messageId, accepted: true });
      return api("workers/w/messages", { ...envelope(), type: "attempt.result", taskId, attemptId,
        inputVersion, conclusion: "Done", evidence: [], artifacts: [], unresolved: [] });
    },
    close: async () => { await server.stop(); store.close(); },
  };
}

describe("one-level child plans through the Router HTTP API", () => {
  it("keeps approval local, releases dependencies only on verification, and reuses the plan across replay and boot", async () => {
    const tmp = createTempDbPath("axon-child-plan-");
    const choices = { plan: makePlan(), verifyA: false, deferPlan: true };
    let env = await start(tmp.dbPath, choices);
    try {
      const [{ body: first }, { body: duplicate }] = await Promise.all([env.admit("goal"), env.admit("goal")]);
      expect(first.taskId).toBeTruthy();
      expect(duplicate.taskId).toBe(first.taskId);
      const parent = first.taskId;
      await env.sync();
      const [planning] = await env.sync();
      expect(planning.packet.taskId).toBe(parent);
      await env.complete(planning);
      expect((await env.inspect(parent)).task.status).toBe("VERIFYING");
      const [{ taskId: a, approvalKey }, { taskId: b }, { taskId: c }] = (await env.inspect(parent)).childPlans[0].children;
      expect((await env.inspect(c)).parent.blockers).toContain("dependency:a");
      expect((await env.inspect(a)).parent.blockers).toContain("approval_required");
      const [independent] = await env.sync();
      expect(independent.packet.taskId).toBe(b);
      expect(independent.packet.context).not.toHaveProperty("privateParentContext");
      await env.complete(independent);
      await env.close();
      env = await start(tmp.dbPath, choices);
      expect((await env.admit("goal")).body.duplicate).toBe(true);
      const states = (await env.inspect(parent)).childPlans[0].children;
      expect(states.map((x: { taskId: string }) => x.taskId)).toEqual([a, b, c]);
      expect((await env.sync()).map((x) => x.packet.taskId)).toEqual([]);
      expect((await env.api("tasks/" + parent + "/approve", { approvalKey })).status).toBe(200);
      expect(await env.sync()).toEqual([]);
      expect((await env.api("tasks/" + a + "/approve", { approvalKey: "wrong" })).status).toBe(409);
      expect((await env.api("tasks/" + a + "/approve", { approvalKey })).status).toBe(200);
      const [approved] = await env.sync();
      expect(approved.packet.taskId).toBe(a);
      await env.complete(approved, 2); // a future child version is not accepted
      expect(await env.sync()).toEqual([]);
      expect((await env.inspect(a)).task.status).not.toBe("COMPLETED");
      await env.complete(approved);
      expect((await env.inspect(a)).task.status).toBe("VERIFYING");
      expect(await env.sync()).toEqual([]);
      choices.verifyA = true;
      expect((await env.api("tasks/" + a + "/reverify", {
        attemptId: approved.packet.attemptId, expectedInputVersion: approved.packet.inputVersion,
      })).status).toBe(200);
      const [dependent] = await env.sync();
      expect(dependent.packet.taskId).toBe(c);
      expect((await env.inspect(parent)).task.status).toBe("VERIFYING");
      await env.complete(dependent);
      await env.complete(dependent); // new message ID, same already-verified attempt
      const out = await env.inspect(parent);
      expect(out.task.status).toBe("COMPLETED");
      expect(out.childPlans[0].children.map((x: { verifiedAttemptId: string }) => x.verifiedAttemptId))
        .toEqual([approved.packet.attemptId, independent.packet.attemptId, dependent.packet.attemptId]);
      expect(out.notifications).toEqual(expect.arrayContaining([expect.objectContaining({ idempotencyKey: `child_plan_verified:${parent}:v1` })]));
      for (const id of [a, b, c]) expect((await env.inspect(id)).attempts).toHaveLength(1);
    } finally { await env.close(); tmp.cleanup(); }
  });

  it("does not release an old graph after parent revision or cancellation, and retains late evidence", async () => {
    const tmp = createTempDbPath("axon-child-revision-");
    const env = await start(tmp.dbPath, { plan: makePlan(), verifyA: true });
    try {
      const { body: { taskId: parent } } = await env.admit("goal");
      const [oldA, oldB, oldC] = (await env.inspect(parent)).childPlans[0].children;
      await env.sync();
      const [inFlight] = await env.sync();
      expect(inFlight.packet.taskId).toBe(oldB.taskId);
      expect((await env.api("tasks/" + parent + "/input", { content: "Revised requirements", substantive: true })).status).toBe(200);
      const revised = await env.inspect(parent);
      expect(revised.childPlans.map((p: { inputVersion: number }) => p.inputVersion)).toEqual([1, 2]);
      const [newA, , newC] = revised.childPlans[1].children;
      expect(newA.taskId).not.toBe(oldA.taskId);
      expect((await env.api("tasks/" + oldA.taskId + "/approve", { approvalKey: oldA.approvalKey })).status).toBe(409);
      expect((await env.api("tasks/" + newA.taskId + "/approve", { approvalKey: oldA.approvalKey })).status).toBe(409);
      await env.complete(inFlight);
      const oldProof = await env.inspect(oldB.taskId);
      expect(JSON.parse(oldProof.attempts[0].verificationJson).status).toBe("stale");
      expect(oldProof.attempts[0].resultJson).not.toBeNull();
      expect((await env.api("tasks/" + parent + "/cancel", { reason: "Stop" })).status).toBe(200);
      expect((await env.api("tasks/" + newA.taskId + "/approve", { approvalKey: newA.approvalKey })).status).toBe(409);
      expect(await env.sync()).toEqual([]);
      for (const id of [oldC.taskId, newC.taskId]) expect((await env.inspect(id)).attempts).toHaveLength(0);
      expect((await env.inspect(parent)).task.status).toBe("CANCELLED");
    } finally { await env.close(); tmp.cleanup(); }
  });

  it("rejects cycles, missing dependencies, and scope expansion atomically; repeated plans cannot rewrite slots", async () => {
    const tmp = createTempDbPath("axon-child-invalid-");
    const choices = { plan: makePlan(), verifyA: true };
    const env = await start(tmp.dbPath, choices);
    try {
      for (const [key, plan] of [
        ["cycle", makePlan().map((c) => c.key === "a" ? { ...c, dependsOn: ["c"] } : c)],
        ["unknown", makePlan().map((c) => c.key === "c" ? { ...c, dependsOn: ["missing"] } : c)],
        ["scope", makePlan().map((c) => c.key === "b" ? { ...c, authScope: { ...scope, allowedActions: ["write"] } } : c)],
      ] as const) {
        choices.plan = plan;
        const { body: { taskId } } = await env.admit(key);
        const result = await env.inspect(taskId);
        expect(result.childPlans).toEqual([]);
        expect(result.decisions[0]).toMatchObject({ status: "rejected", reason: "invalid_child_plan" });
      }
      choices.plan = makePlan();
      const { body: { taskId: parent } } = await env.admit("valid");
      const initial = (await env.inspect(parent)).childPlans;
      await Promise.all(["note-one", "note-two"].map((content) =>
        env.api("tasks/" + parent + "/input", { content, substantive: false })));
      expect((await env.inspect(parent)).childPlans).toEqual(initial);
      choices.plan = makePlan().map((c) => c.key === "b" ? { ...c, goal: "Changed" } : c);
      await env.api("tasks/" + parent + "/input", { content: "conflict", substantive: false });
      const conflict = await env.inspect(parent);
      expect(conflict.childPlans).toEqual(initial);
      expect(conflict.decisions).toEqual(expect.arrayContaining([expect.objectContaining({ reason: "invalid_child_plan",
        error: "child plan already fixed for this input version" })]));
      expect(env.store.listTasks()).toHaveLength(7);
    } finally { await env.close(); tmp.cleanup(); }
  });
});
