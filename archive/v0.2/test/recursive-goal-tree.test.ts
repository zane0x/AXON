import crypto from "node:crypto";
import { describe, expect, it } from "vitest";
import { HttpWsServer, PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import type { AttemptAssignMessage, WorkerSyncResponse } from "../src/protocol/index.js";
import {
  definePlugin,
  type ChildPlanLimits,
  type ChildTaskSpec,
  type DecisionPolicyContext,
  type TaskReworkPolicy,
} from "../src/sdk/index.js";
import { createTempDbPath } from "./helpers.js";

const scope = {
  mode: "read_only",
  allowedResources: ["repo:axon"],
  allowedActions: ["read"],
  forbiddenActions: ["write"],
};
const leaf = (key: string, title: string, extra: Partial<ChildTaskSpec> = {}): ChildTaskSpec => ({
  key, title, goal: title, phase: "delivery", authScope: scope, deliverableSpec: {}, ...extra,
});
const planning = (key: string, title: string, extra: Partial<ChildTaskSpec> = {}): ChildTaskSpec => ({
  ...leaf(key, title), kind: "planning", ...extra,
});
const capabilities = {
  runtime: "test", resources: ["repo:axon"], supportsAppendInput: true,
  supportsQuery: false, supportsCancel: false, supportsResume: false,
  inputAckGranularity: "received", maxConcurrency: 10,
};
const envelope = () => ({ messageId: crypto.randomUUID(), timestamp: new Date().toISOString() });

interface Choices {
  planFor: (ctx: DecisionPolicyContext) => ChildTaskSpec[] | null;
  limits?: ChildPlanLimits;
  reworkPolicy?: TaskReworkPolicy;
  verifyTitle?: (title: string) => boolean;
  observations?: DecisionPolicyContext[];
}

async function start(db: string, choices: Choices) {
  const store = new SqliteStore(db);
  const plugins = new PluginRegistry();
  await plugins.use(definePlugin({
    name: "tree-test",
    register(ctx) {
      ctx.registerWorkPlugin({
        name: "test-work",
        matches: (event) => event.kind === "goal",
        deriveGroupKey: () => undefined,
        createInitialPlan: () => ({
          childPlanLimits: choices.limits,
          reworkPolicy: choices.reworkPolicy,
          title: "Project", goal: "Project", phase: "plan", authScope: scope,
          requiredResources: ["repo:axon"], deliverableSpec: {}, context: {},
        }),
        verifyResult: (ctx) => {
          const verified = choices.verifyTitle?.(ctx.title) ?? true;
          return { status: verified ? "verified" : "needs_review", summary: "review", reasons: [] };
        },
      });
      ctx.registerDecisionPolicy?.({
        name: "tree-policy",
        decide(ctx) {
          const base = { expectedInputVersion: ctx.task.inputVersion, reason: "test" };
          if (ctx.trigger.kind === "child_state_changed" || ctx.trigger.kind === "timer_expired") {
            choices.observations?.push(ctx);
            return { ...base, action: "noop" as const };
          }
          const children = ctx.allowedActions.includes("dispatch_children") ? choices.planFor(ctx) : null;
          if (children) return { ...base, action: "dispatch_children" as const, children };
          return { ...base, action: "noop" as const };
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
    sync: async () => {
      const seen = new Set<string>();
      const out: AttemptAssignMessage[] = [];
      for (let i = 0; i < 2; i++) {
        const body = (await api("workers/w/sync", { capabilities })).body as WorkerSyncResponse;
        for (const msg of body.pendingMessages) {
          if (msg.type === "attempt.assign" && !seen.has(msg.messageId)) {
            seen.add(msg.messageId);
            out.push(msg);
          }
        }
      }
      return out;
    },
    complete: async (assignment: AttemptAssignMessage) => {
      const { taskId, attemptId } = assignment.packet;
      await api("workers/w/messages", {
        ...envelope(), type: "attempt.accept", taskId, attemptId,
        inReplyTo: assignment.messageId, accepted: true,
      });
      return api("workers/w/messages", {
        ...envelope(), type: "attempt.result", taskId, attemptId,
        inputVersion: assignment.packet.inputVersion,
        conclusion: "Done", evidence: [], artifacts: [], unresolved: [],
      });
    },
    close: async () => { await server.stop(); store.close(); },
  };
}

const projectTree = (): ChildTaskSpec[] => [
  planning("a", "Story A", {
    children: [
      leaf("d", "Design", { approvalPrompt: "Approve design" }),
      leaf("t", "Test", { dependsOn: ["d"] }),
    ],
  }),
  planning("b", "Story B", {
    children: [
      leaf("v", "Acceptance", { dependsOn: ["/a/t"] }),
      leaf("w", "Independent"),
    ],
  }),
];

describe("recursive goal trees (issue #56)", () => {
  it("inherits per-goal rework ceilings transitively and only allows tightening", async () => {
    const tmp = createTempDbPath("axon-tree-rework-ceiling-");
    const env = await start(tmp.dbPath, {
      reworkPolicy: { affinity: "none", maxReworks: 3, reworkBefore: "2099-01-02T00:00:00Z" },
      planFor: (ctx) => ctx.task.title === "Project" ? [
        planning("a", "Story A", {
          children: [leaf("a1", "Leaf A", {
            reworkPolicy: { affinity: "same_worker", maxReworks: 10, reworkBefore: "2099-01-01T00:00:00Z" },
          })],
        }),
        leaf("b", "Sibling B", { reworkPolicy: { affinity: "none", maxReworks: 2 } }),
      ] : null,
    });
    try {
      const root = (await env.admit("rework-ceiling")).body.taskId;
      const [a, b] = (await env.inspect(root)).childPlans[0].children;
      expect(a.reworkBudget).toMatchObject({ used: 0, remaining: 3, reworkBefore: "2099-01-02T00:00:00.000Z" });
      expect(a.children[0]).toMatchObject({
        reworkPolicy: { affinity: "same_worker" },
        reworkBudget: { used: 0, remaining: 3, reworkBefore: "2099-01-01T00:00:00.000Z" },
      });
      expect(b.reworkBudget).toMatchObject({ used: 0, remaining: 2, reworkBefore: "2099-01-02T00:00:00.000Z" });
    } finally {
      await env.close();
      tmp.cleanup();
    }
  });

  it("builds Project -> Story -> Task -> Attempt, releases cross-subtree deps only on verification, and survives restart without duplicates", async () => {
    const tmp = createTempDbPath("axon-tree-");
    const observations: DecisionPolicyContext[] = [];
    const choices: Choices = {
      observations,
      planFor: (ctx) => (ctx.task.title === "Project" ? projectTree() : null),
    };
    let env = await start(tmp.dbPath, choices);
    try {
      const root = (await env.admit("project")).body.taskId;
      const rootView = await env.inspect(root);
      const [a, b] = rootView.childPlans[0].children;
      expect(a).toMatchObject({ kind: "planning", path: "a", status: "VERIFYING", satisfied: false });
      expect(b).toMatchObject({ kind: "planning", path: "b" });
      const [d, t] = a.children;
      const [v, w] = b.children;
      expect(d).toMatchObject({ kind: "task", path: "a/d", parentTaskId: a.taskId, inputVersion: 1 });
      expect(d.authScope.allowedResources).toEqual(["repo:axon"]);
      expect(v.dependsOn).toEqual(["/a/t"]);
      expect(v.dependencies).toEqual([
        expect.objectContaining({ ref: "/a/t", taskId: t.taskId, satisfied: false }),
      ]);
      expect(v.blockers).toContain("dependency:/a/t");
      expect(d.blockers).toContain("approval_required");

      // Only the independent leaf reaches a Worker while D waits for approval;
      // planning nodes A/B and the project are never dispatched.
      const first = await env.sync();
      expect(first.map((msg) => msg.packet.taskId)).toEqual([w.taskId]);

      await env.close();
      env = await start(tmp.dbPath, choices);
      expect((await env.admit("project")).body).toMatchObject({ taskId: root, duplicate: true });
      const afterRestart = await env.inspect(root);
      expect(afterRestart.childPlans[0].children.map((x: { taskId: string }) => x.taskId))
        .toEqual([a.taskId, b.taskId]);
      expect(env.store.listTasks()).toHaveLength(7);
      // Identical resubmission reuses the same tree slots.
      await env.api("tasks/" + root + "/input", { content: "again", substantive: false });
      expect(env.store.listTasks()).toHaveLength(7);
      expect((await env.inspect(root)).childPlans[0].children.map((x: { taskId: string }) => x.taskId))
        .toEqual([a.taskId, b.taskId]);

      await env.api("tasks/" + d.taskId + "/approve", { approvalKey: d.approvalKey });
      const [design] = await env.sync();
      expect(design.packet.taskId).toBe(d.taskId);
      await env.complete(design);

      // T starts exactly once after D verifies; V still waits for T itself.
      const testAssignments = await env.sync();
      expect(testAssignments.map((msg) => msg.packet.taskId)).toEqual([t.taskId]);
      expect(await env.sync()).toEqual([]);
      expect((await env.inspect(v.taskId)).parent.blockers).toContain("dependency:/a/t");
      expect((await env.inspect(root)).task.status).toBe("VERIFYING");

      await env.complete(testAssignments[0]);
      const aView = await env.inspect(a.taskId);
      expect(aView.task.status).toBe("COMPLETED");
      expect(aView.parent.satisfied).toBe(true);
      expect(aView.parent.verifiedAttemptIds).toHaveLength(2);
      expect(aView.attempts).toHaveLength(0);
      // One subtree finishing does not complete the project.
      expect((await env.inspect(root)).task.status).toBe("VERIFYING");

      const [acceptance] = await env.sync();
      expect(acceptance.packet.taskId).toBe(v.taskId);
      await env.complete(acceptance);
      expect((await env.inspect(root)).task.status).toBe("VERIFYING");
      await env.complete(first[0]);
      const done = await env.inspect(root);
      expect(done.task.status).toBe("COMPLETED");
      expect(done.childPlans[0].children.every((x: { satisfied: boolean }) => x.satisfied)).toBe(true);
      for (const id of [d.taskId, t.taskId, v.taskId, w.taskId]) {
        expect((await env.inspect(id)).attempts).toHaveLength(1);
      }
      // Planning parents observe child transitions; the project observes A/B.
      expect(observations.some((ctx) => ctx.task.title === "Story A")).toBe(true);
      expect(observations.some((ctx) => ctx.task.title === "Project" &&
        ctx.childPlan?.children.some((child) => child.key === "a" && child.satisfied))).toBe(true);
    } finally { await env.close(); tmp.cleanup(); }
  });

  it("lets a planning node propose the next level from its own trigger", async () => {
    const tmp = createTempDbPath("axon-tree-event-");
    const env = await start(tmp.dbPath, {
      planFor: (ctx) => {
        if (ctx.task.title === "Project") {
          return [
            planning("a", "Story A"),
            planning("b", "Story B", { children: [leaf("v", "Acceptance", { dependsOn: ["/a"] })] }),
          ];
        }
        if (ctx.task.title === "Story A") {
          return [leaf("d", "Design"), leaf("t", "Test", { dependsOn: ["d"] })];
        }
        return null;
      },
    });
    try {
      const root = (await env.admit("project")).body.taskId;
      const [a, b] = (await env.inspect(root)).childPlans[0].children;
      const aView = await env.inspect(a.taskId);
      expect(aView.childPlans).toHaveLength(1);
      expect(aView.childPlans[0].children.map((x: { path: string }) => x.path)).toEqual(["a/d", "a/t"]);
      const assignments = await env.sync();
      expect(assignments.map((msg) => msg.packet.goal)).toEqual(["Design"]);
      await env.complete(assignments[0]);
      const [test] = await env.sync();
      expect(test.packet.goal).toBe("Test");
      await env.complete(test);
      const [acceptance] = await env.sync();
      expect(acceptance.packet.goal).toBe("Acceptance");
      await env.complete(acceptance);
      expect((await env.inspect(b.taskId)).task.status).toBe("COMPLETED");
      expect((await env.inspect(root)).task.status).toBe("COMPLETED");
    } finally { await env.close(); tmp.cleanup(); }
  });

  it("rejects unknown, cyclic, out-of-scope, over-budget, and cross-project trees without leaving half a tree", async () => {
    const cases: Array<{ name: string; choices: Choices; error: string }> = [
      {
        name: "unknown",
        choices: { planFor: () => [planning("b", "Story B", { children: [leaf("v", "V", { dependsOn: ["/a/nope"] })] })] },
        error: "unknown dependency '/a/nope'",
      },
      {
        name: "cycle",
        choices: {
          planFor: () => [
            planning("a", "Story A", { children: [leaf("t", "T", { dependsOn: ["/b/v"] })] }),
            planning("b", "Story B", { children: [leaf("v", "V", { dependsOn: ["/a/t"] })] }),
          ],
        },
        error: "cyclic child dependencies",
      },
      {
        name: "scope",
        choices: {
          planFor: () => [planning("a", "Story A", {
            children: [leaf("d", "D", {
              authScope: { ...scope, allowedActions: ["read", "write"] },
            })],
          })],
        },
        error: "exceeds parent authorization",
      },
      {
        name: "budget",
        choices: {
          limits: { maxStarts: 2 },
          planFor: () => [planning("a", "Story A", {
            childPlanLimits: { maxStarts: 3 },
            children: [leaf("d", "D")],
          })],
        },
        error: "exceeds configured maxStarts",
      },
    ];
    for (const { name, choices, error } of cases) {
      const tmp = createTempDbPath(`axon-tree-${name}-`);
      const env = await start(tmp.dbPath, choices);
      try {
        const root = (await env.admit("project")).body.taskId;
        const view = await env.inspect(root);
        expect(view.childPlans).toEqual([]);
        expect(env.store.listTasks()).toHaveLength(1);
        expect(view.decisions).toEqual(expect.arrayContaining([
          expect.objectContaining({ status: "rejected", reason: "invalid_child_plan", error: expect.stringContaining(error) }),
        ]));
      } finally { await env.close(); tmp.cleanup(); }
    }

    // Cross-project task: reference.
    const tmp = createTempDbPath("axon-tree-cross-");
    let foreignTaskId = "";
    const env = await start(tmp.dbPath, {
      planFor: (ctx) => {
        if (!foreignTaskId) return [leaf("x", "Foreign")];
        if (ctx.task.title === "Project") {
          return [leaf("v", "V", { dependsOn: [`task:${foreignTaskId}`] })];
        }
        return null;
      },
    });
    try {
      const first = (await env.admit("one")).body.taskId;
      foreignTaskId = (await env.inspect(first)).childPlans[0].children[0].taskId;
      const second = (await env.admit("two")).body.taskId;
      const view = await env.inspect(second);
      expect(view.childPlans).toEqual([]);
      expect(view.decisions).toEqual(expect.arrayContaining([
        expect.objectContaining({ reason: "invalid_child_plan", error: expect.stringContaining("outside this goal tree") }),
      ]));
    } finally { await env.close(); tmp.cleanup(); }
  });

  it("counts starts and concurrency across the whole subtree", async () => {
    const tmp = createTempDbPath("axon-tree-budget-");
    const env = await start(tmp.dbPath, {
      limits: { maxConcurrent: 1, maxStarts: 2 },
      planFor: (ctx) => (ctx.task.title === "Project" ? [
        planning("a", "Story A", { children: [leaf("d", "Design"), leaf("t", "Test", { dependsOn: ["d"] })] }),
        planning("b", "Story B", { children: [leaf("w", "Independent")] }),
      ] : null),
    });
    try {
      const root = (await env.admit("project")).body.taskId;
      const first = await env.sync();
      expect(first).toHaveLength(1);
      expect((await env.inspect(root)).childPlans[0]).toMatchObject({
        startsUsed: 1, startsRemaining: 1, concurrencyUsed: 1,
      });
      await env.complete(first[0]);
      const second = await env.sync();
      expect(second).toHaveLength(1);
      await env.complete(second[0]);
      expect(await env.sync()).toEqual([]);
      const view = await env.inspect(root);
      expect(view.childPlans[0]).toMatchObject({ startsUsed: 2, startsRemaining: 0 });
      expect(view.task.status).toBe("VERIFYING");
      const blockers = JSON.stringify(view.childPlans[0].children);
      expect(blockers).toContain("start_budget_exhausted");
    } finally { await env.close(); tmp.cleanup(); }
  });

  it("keeps a cross-subtree dependency blocked after the planning ancestor is revised", async () => {
    const tmp = createTempDbPath("axon-tree-version-");
    const env = await start(tmp.dbPath, {
      planFor: (ctx) => {
        if (ctx.task.title === "Project") return projectTree();
        if (ctx.task.title === "Story A" && ctx.task.inputVersion === 2) {
          return [leaf("d", "Design v2"), leaf("t", "Test v2", { dependsOn: ["d"] })];
        }
        return null;
      },
    });
    try {
      const root = (await env.admit("project")).body.taskId;
      const [a, b] = (await env.inspect(root)).childPlans[0].children;
      const [d] = a.children;
      const [v, w] = b.children;
      await env.api("tasks/" + d.taskId + "/approve", { approvalKey: d.approvalKey });
      const assignments = await env.sync();
      const design = assignments.find((msg) => msg.packet.taskId === d.taskId)!;
      await env.complete(design);
      const [test] = await env.sync();
      expect(test.packet.goal).toBe("Test");

      // Revise Story A before T finishes: the old generation inactivates and
      // the policy replans A at input version 2.
      const revised = await env.api("tasks/" + a.taskId + "/input", {
        content: "Replan story A", substantive: true,
      });
      expect(revised.status).toBe(200);
      const aView = await env.inspect(a.taskId);
      expect(aView.task.inputVersion).toBe(2);
      expect(aView.childPlans).toHaveLength(2);

      // The late old-generation result cannot release B's acceptance task.
      await env.complete(test);
      expect((await env.inspect(v.taskId)).parent.blockers).toContain("dependency:/a/t");

      const next = await env.sync();
      const design2 = next.find((msg) => msg.packet.goal === "Design v2")!;
      expect(design2).toBeTruthy();
      await env.complete(design2);
      const [test2] = await env.sync();
      expect(test2.packet.goal).toBe("Test v2");
      await env.complete(test2);
      expect((await env.inspect(a.taskId)).task.status).toBe("COMPLETED");
      // B's dependency was bound to the superseded A generation; it stays
      // visibly blocked instead of being released by the new subtree.
      expect((await env.inspect(v.taskId)).parent.blockers).toContain("dependency:/a/t");
      expect((await env.inspect(root)).task.status).toBe("VERIFYING");
      expect(w).toBeTruthy();
    } finally { await env.close(); tmp.cleanup(); }
  });

  it("binds a later plan to an existing node by stable task ID and gates planning on approval", async () => {
    const tmp = createTempDbPath("axon-tree-task-ref-");
    let depTaskId = "";
    const env = await start(tmp.dbPath, {
      planFor: (ctx) => {
        if (ctx.task.title === "Project") {
          return [
            planning("a", "Story A", { approvalPrompt: "Approve story A plan" }),
            planning("b", "Story B"),
          ];
        }
        if (ctx.task.title === "Story A") {
          return [leaf("d", "Design"), leaf("t", "Test", { dependsOn: ["d"] })];
        }
        if (ctx.task.title === "Story B" && depTaskId) {
          return [leaf("v", "Acceptance", { dependsOn: [`task:${depTaskId}`] })];
        }
        return null;
      },
    });
    try {
      const root = (await env.admit("project")).body.taskId;
      const [a, b] = (await env.inspect(root)).childPlans[0].children;
      // Planning approval gate: no subtree and no Worker assignment yet.
      expect((await env.inspect(a.taskId)).childPlans).toEqual([]);
      expect(await env.sync()).toEqual([]);
      await env.api("tasks/" + a.taskId + "/approve", { approvalKey: a.approvalKey });
      const aChildren = (await env.inspect(a.taskId)).childPlans[0].children;
      depTaskId = aChildren.find((x: { key: string }) => x.key === "t").taskId;
      await env.api("tasks/" + b.taskId + "/input", { content: "plan B now", substantive: false });
      const bChildren = (await env.inspect(b.taskId)).childPlans[0].children;
      expect(bChildren[0].blockers).toContain(`dependency:task:${depTaskId}`);
      const [design] = await env.sync();
      await env.complete(design);
      const [test] = await env.sync();
      expect(test.packet.goal).toBe("Test");
      await env.complete(test);
      const [acceptance] = await env.sync();
      expect(acceptance.packet.goal).toBe("Acceptance");
      await env.complete(acceptance);
      expect((await env.inspect(root)).task.status).toBe("COMPLETED");
    } finally { await env.close(); tmp.cleanup(); }
  });

  it("rejects trees beyond the depth bound", async () => {
    const tmp = createTempDbPath("axon-tree-depth-");
    let node: ChildTaskSpec = leaf("leaf", "Leaf");
    for (let i = 0; i < 9; i++) node = planning(`p${i}`, `Level ${i}`, { children: [node] });
    const env = await start(tmp.dbPath, { planFor: () => [node] });
    try {
      const root = (await env.admit("project")).body.taskId;
      const view = await env.inspect(root);
      expect(view.childPlans).toEqual([]);
      expect(env.store.listTasks()).toHaveLength(1);
      expect(view.decisions).toEqual(expect.arrayContaining([
        expect.objectContaining({ reason: "invalid_child_plan", error: expect.stringContaining("maximum depth") }),
      ]));
    } finally { await env.close(); tmp.cleanup(); }
  });
});
