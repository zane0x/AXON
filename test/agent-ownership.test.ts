import { expect, it } from "vitest";
import { PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import { routerBinding } from "../src/core/router/agent-ownership.js";
import { defineSuperAgentHost, type AgentReceive } from "../src/sdk/index.js";

const owner = { source: "catalog:demo", principalId: "reader", revision: "r1", agentPlugin: "books" };

it("derives the exact admitted private owner and fails closed on conflicting Router evidence", async () => {
  const occurredAt = "2026-01-01T00:00:00Z";
  let receive!: AgentReceive;
  const agent = defineSuperAgentHost({
    name: "books", ownership: "router", memory: {}, execution: { revision: "v1" },
    source: { kind: "catalog", instanceId: "demo", principalId: "reader", revision: "r1",
      selfActorId: "assistant", start(fn) { receive = fn; } },
    durableIntake: { ttlMs: 60_000, isMember: () => true },
    readPolicy: () => ({ revision: "p1", sourceEnabled: true, principalAuthorized: true, allowedScopes: ["catalog"] }),
    authorize: () => true, verify: () => true, deliver: () => "sent",
  });
  const store = new SqliteStore(":memory:");
  const plugins = new PluginRegistry();
  await plugins.use(agent.plugin);
  const router = new RouterService({ store, plugins, allowedWorkers: [], returnChannels: agent.channels, now: () => new Date(occurredAt) });
  try {
    await router.startupRecovery();
    await router.startReturnChannels();
    const receipt = await receive({ id: "book", conversationRef: "room", kind: "request", occurredAt,
      principal: { actorId: "reader", verified: true }, text: "Find the blue books" });
    expect(receipt.stage).toBe("routed");
    const taskId = receipt.taskId!;
    const task = store.getTask(taskId)!;
    const proof = () => routerBinding(store, taskId, owner, true);
    expect(routerBinding(store, taskId, owner)).toEqual({ taskId, localWorkKey: "book", status: "open",
      ownedByPrincipal: true, mandatePolicyRevision: "p1", mandateScope: "catalog" });
    for (const key of Object.keys(owner)) {
      expect(routerBinding(store, taskId, { ...owner, [key]: "other" })).toBeUndefined();
    }

    // Mutations are isolated so one denial cannot hide a second, unrelated failure.
    const conflict = (change: () => void) => {
      expect(() => store.transaction(() => {
        change();
        expect(proof()).toBeUndefined();
        throw new Error("roll back mutation");
      })).toThrow("roll back mutation");
      expect(proof()?.status).toBe("open");
    };
    for (const status of ["CANCELLED", "FAILED", "UNKNOWN", "WAITING_INPUT", "NEEDS_RECONCILE", "COMPLETED"] as const) {
      conflict(() => store.updateTask(taskId, { status }));
    }
    const context = JSON.parse(task.contextJson);
    context.agent.route.policyRevision = "changed";
    for (const patch of [{ contextJson: JSON.stringify(context) }, { approvalGateJson: "{}" },
      { approvedKeysJson: '["key"]' }, { revokedActionsJson: '["action"]' }, { requiredResourcesJson: '["different"]' },
      { activeAttemptId: "different" }, { inputVersion: 2 }, { authScopeJson: "{}" }]) {
      conflict(() => store.updateTask(taskId, patch));
    }
    const subscription = store.listSubscriptionsByTask(taskId).find(row => row.matchType === "event_key")!;
    for (const matchKey of [subscription.matchKey, "other"]) {
      conflict(() => store.insertSubscription({ ...subscription, matchKey, subscriptionId: "conflict" }));
    }
    conflict(() => store.insertMessage({ messageId: "cancel", direction: "outbound", taskId, attemptId: null,
      workerId: "worker", msgType: "attempt.cancel", payloadJson: "{}", deliveryState: "pending", detail: null,
      createdAt: occurredAt, updatedAt: occurredAt }));
  } finally {
    await router.stopReturnChannels();
    store.close();
  }
});
