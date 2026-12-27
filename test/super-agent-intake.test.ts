import path from "node:path";
import ts from "typescript";
import { describe, expect, it } from "vitest";
import { PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import type { AttemptAssignMessage, AttemptAppendInputMessage } from "../src/protocol/index.js";
import {
  createSuperAgentIntake,
  definePlugin,
  deriveSuperAgentScopedKeys,
  readSuperAgentInboundEnvelope,
  type InboundEvent,
  type SuperAgentAssessmentProposal,
  type SuperAgentExistingWorkRef,
  type SuperAgentPolicySnapshot,
  type SuperAgentSourceInstance,
  type SuperAgentTrigger,
} from "../src/sdk/index.js";
import { createTempDbPath, waitUntil } from "./helpers.js";

const sourceA: SuperAgentSourceInstance = {
  kind: "catalog",
  instanceId: "catalog-a",
  selfActorId: "bot-a",
};
const sourceB: SuperAgentSourceInstance = {
  kind: "catalog",
  instanceId: "catalog-b",
  selfActorId: "bot-b",
};

function basePolicy(overrides: Partial<SuperAgentPolicySnapshot> = {}): SuperAgentPolicySnapshot {
  return {
    revision: "pol-v1",
    sourceEnabled: true,
    principalAuthorized: true,
    allowedScopes: ["catalog.triage", "catalog.fix"],
    ...overrides,
  };
}

function positiveWorkBinding(overrides: Partial<SuperAgentExistingWorkRef> = {}): SuperAgentExistingWorkRef {
  return {
    localWorkKey: "7",
    status: "open",
    ownedByPrincipal: true,
    mandateScope: "catalog.fix",
    mandatePolicyRevision: "pol-v1",
    ...overrides,
  };
}

function makeDirectTrigger(
  source: SuperAgentSourceInstance,
  overrides: Partial<SuperAgentTrigger> = {},
): SuperAgentTrigger {
  return {
    source,
    localEventId: "7",
    thread: { localThreadId: "3" },
    principal: { actorId: "alice", verified: true },
    kind: "direct_request",
    occurredAt: "2026-12-27T07:00:00.000Z",
    text: "Fix item 7",
    ...overrides,
  };
}

function createCatalogPlugin() {
  return definePlugin({
    name: "super-agent-catalog-plugin",
    register(ctx) {
      ctx.registerWorkPlugin({
        name: "super-agent-catalog",
        matches(event) {
          const env = readSuperAgentInboundEnvelope(event);
          return env !== null && env.action === "start_work" && env.mandate !== undefined;
        },
        deriveGroupKey() {
          return undefined;
        },
        createInitialPlan(event) {
          const env = readSuperAgentInboundEnvelope(event)!;
          return {
            title: env.summary,
            goal: `${env.sourceInstanceId}: ${env.summary}`,
            phase: "execute",
            authScope: {
              mode: "read_only",
              allowedResources: [env.mandate!.scope],
              allowedActions: [],
              forbiddenActions: [],
            },
            deliverableSpec: {},
            context: {
              sourceInstanceId: env.sourceInstanceId,
              threadKey: env.threadKey,
              scope: env.mandate!.scope,
              strength: env.mandate!.strength,
            },
            requiredCapabilities: { supportsAppendInput: true },
          };
        },
        onEvent(_ctx, event) {
          const env = readSuperAgentInboundEnvelope(event);
          if (!env || env.action === "start_work") return { action: "ignore" };
          return {
            action: "update_input",
            substantive: env.substantive,
            summary: env.summary,
          };
        },
        verifyResult(_ctx, result) {
          return {
            status: result.conclusion.includes("ok") ? "verified" : "rejected",
            summary: result.conclusion,
            reasons: [],
          };
        },
      });
    },
  });
}

describe("Super Agent intake (#185)", () => {
  it("derives domain-separated, collision-resistant keys for identical local IDs across sources", () => {
    const keysA = deriveSuperAgentScopedKeys({
      source: sourceA,
      localEventId: "7",
      localThreadId: "3",
      localWorkKey: "7",
    });
    const keysB = deriveSuperAgentScopedKeys({
      source: sourceB,
      localEventId: "7",
      localThreadId: "3",
      localWorkKey: "7",
    });
    const keysAOtherWork = deriveSuperAgentScopedKeys({
      source: sourceA,
      localEventId: "8",
      localThreadId: "3",
      localWorkKey: "99",
    });

    expect(keysA.eventId).not.toBe(keysB.eventId);
    expect(keysA.dedupKey).not.toBe(keysB.dedupKey);
    expect(keysA.threadKey).not.toBe(keysB.threadKey);
    expect(keysA.relationKey).not.toBe(keysB.relationKey);
    expect(keysA.sourceLabel).toBe("catalog:catalog-a");
    expect(keysB.sourceLabel).toBe("catalog:catalog-b");

    expect(keysAOtherWork.threadKey).toBe(keysA.threadKey);
    expect(keysAOtherWork.relationKey).not.toBe(keysA.relationKey);
  });

  it("gates untrusted, self-generated, bot, unauthorized, and unsolicited/observe traffic before assessment", async () => {
    let assessorCalls = 0;
    let submitted = 0;
    const intake = createSuperAgentIntake({
      readPolicy: ({ triggerKind, principalId }) => {
        if (principalId === "mallory") return basePolicy({ principalAuthorized: false });
        if (triggerKind === "observation") {
          return basePolicy({
            proactiveRules: {
              "rule-observe": { ruleId: "rule-observe", mode: "observe" },
            },
          });
        }
        return basePolicy();
      },
      submitEvent: () => {
        submitted++;
      },
      assessor: {
        name: "counting-assessor",
        assess: () => {
          assessorCalls++;
          return { decision: "accept", scope: "catalog.fix", summary: "should not run" };
        },
      },
    });

    expect(
      await intake.handle(makeDirectTrigger(sourceA, { principal: { actorId: "alice", verified: false } })),
    ).toMatchObject({ disposition: "denied", reason: "untrusted_principal", assessorCalled: false });

    expect(
      await intake.handle(makeDirectTrigger(sourceA, { principal: { actorId: "bot-a", verified: true } })),
    ).toMatchObject({ disposition: "denied", reason: "self_generated", assessorCalled: false });

    expect(
      await intake.handle(
        makeDirectTrigger(sourceA, { principal: { actorId: "other-bot", verified: true, isBot: true } }),
      ),
    ).toMatchObject({ disposition: "denied", reason: "untrusted_bot", assessorCalled: false });

    expect(
      await intake.handle(makeDirectTrigger(sourceA, { principal: { actorId: "mallory", verified: true } })),
    ).toMatchObject({ disposition: "denied", reason: "unauthorized_principal", assessorCalled: false });

    expect(
      await intake.handle(
        makeDirectTrigger(sourceA, { kind: "observation", ruleId: "unknown-rule", text: "noise" }),
      ),
    ).toMatchObject({ disposition: "observed", reason: "unsolicited_observation", assessorCalled: false });

    expect(
      await intake.handle(
        makeDirectTrigger(sourceA, { kind: "observation", ruleId: "toString", text: "proto" }),
      ),
    ).toMatchObject({ disposition: "observed", reason: "unsolicited_observation", assessorCalled: false });

    expect(
      await intake.handle(
        makeDirectTrigger(sourceA, { kind: "observation", ruleId: "rule-observe", text: "watch" }),
      ),
    ).toMatchObject({ disposition: "observed", reason: "proactive_observe_only", assessorCalled: false });

    expect(
      await intake.handle(
        makeDirectTrigger(sourceA, {
          context: { attributes: { subscriptionKey: "hijack", note: "bad" } },
        }),
      ),
    ).toMatchObject({ disposition: "denied", reason: "invalid_trigger", assessorCalled: false });

    expect(assessorCalls).toBe(0);
    expect(submitted).toBe(0);
  });

  it("handles attributed follow-up fast path and enforces positive live work bindings, scope, and revision", async () => {
    let assessorCalls = 0;
    const events: InboundEvent[] = [];
    const seenPolicyQueries: Array<{
      stage: string;
      relationKey?: string;
      taskId?: string;
      localWorkKey?: string;
      scope?: string;
      mandatePolicyRevision?: string;
    }> = [];
    let currentPolicy = basePolicy();
    let currentWorkBinding: SuperAgentExistingWorkRef | null | undefined = positiveWorkBinding();
    const intake = createSuperAgentIntake({
      readPolicy: (q) => {
        seenPolicyQueries.push({
          stage: q.stage,
          relationKey: q.relationKey,
          taskId: q.taskId,
          localWorkKey: q.localWorkKey,
          scope: q.scope,
          mandatePolicyRevision: q.mandatePolicyRevision,
        });
        return currentWorkBinding === undefined
          ? currentPolicy
          : { ...currentPolicy, workBinding: currentWorkBinding };
      },
      submitEvent: (event) => {
        events.push(event);
        return { duplicate: false, routingStatus: "ROUTED", eventId: event.eventId, taskId: "tsk_orig" };
      },
      assessor: {
        name: "ambiguity-assessor",
        assess: (view) => {
          assessorCalls++;
          if (view.ambiguous) {
            return { decision: "clarify", reason: "Multiple active items share this thread." };
          }
          return { decision: "accept", scope: "catalog.fix", summary: "ok" };
        },
      },
    });

    const expectedKeys = deriveSuperAgentScopedKeys({
      source: sourceA,
      localEventId: "8",
      localThreadId: "3",
      localWorkKey: "7",
    });

    // Fast attributed correction with complete positive atomic binding -> 0 assessor calls
    const fast = await intake.handle(
      makeDirectTrigger(sourceA, {
        localEventId: "8",
        kind: "follow_up",
        correction: true,
        text: "Actually keep zero rows",
        attributedWork: { localWorkKey: "7" },
      }),
    );
    expect(fast).toMatchObject({
      disposition: "accepted_follow_up",
      reason: "attributed_correction",
      taskId: "tsk_orig",
      assessorCalled: false,
    });
    expect(seenPolicyQueries).toEqual([
      {
        stage: "pre_gate",
        relationKey: expectedKeys.relationKey,
        taskId: undefined,
        localWorkKey: "7",
        scope: undefined,
        mandatePolicyRevision: undefined,
      },
      {
        stage: "pre_effect",
        relationKey: expectedKeys.relationKey,
        taskId: undefined,
        localWorkKey: "7",
        scope: "catalog.fix",
        mandatePolicyRevision: "pol-v1",
      },
    ]);
    expect(events).toHaveLength(1);
    expect(events[0].groupKey).toBeUndefined();
    expect(readSuperAgentInboundEnvelope(events[0])).toMatchObject({
      action: "correction",
      substantive: true,
      admittedScope: "catalog.fix",
      admittedPolicyRevision: "pol-v1",
    });

    // Static attributedWork alone (no resolveWorkBinding, no policy.workBinding) -> live_work_binding_required
    currentWorkBinding = undefined;
    expect(
      await intake.handle(
        makeDirectTrigger(sourceA, {
          localEventId: "static-only",
          kind: "follow_up",
          attributedWork: positiveWorkBinding(),
        }),
      ),
    ).toMatchObject({
      disposition: "withheld",
      reason: "live_work_binding_required",
      assessorCalled: false,
    });

    // Explicit negative flags on static attributedWork still honor terminal/revoked/unowned
    expect(
      await intake.handle(
        makeDirectTrigger(sourceA, {
          localEventId: "static-term",
          kind: "follow_up",
          attributedWork: positiveWorkBinding({ taskId: "tsk_done", status: "terminal" }),
        }),
      ),
    ).toMatchObject({ disposition: "withheld", reason: "target_terminal", assessorCalled: false });

    expect(
      await intake.handle(
        makeDirectTrigger(sourceA, {
          localEventId: "static-rev",
          kind: "follow_up",
          attributedWork: positiveWorkBinding({ taskId: "tsk_rev", status: "revoked" }),
        }),
      ),
    ).toMatchObject({ disposition: "denied", reason: "mandate_revoked", assessorCalled: false });

    expect(
      await intake.handle(
        makeDirectTrigger(sourceA, {
          localEventId: "static-unowned",
          kind: "follow_up",
          attributedWork: positiveWorkBinding({ taskId: "tsk_other", ownedByPrincipal: false }),
        }),
      ),
    ).toMatchObject({ disposition: "denied", reason: "unowned_follow_up", assessorCalled: false });

    // Explicit null policy.workBinding -> withheld/incomplete_work_binding
    currentWorkBinding = null;
    expect(
      await intake.handle(
        makeDirectTrigger(sourceA, {
          localEventId: "null-binding",
          kind: "follow_up",
          attributedWork: { localWorkKey: "7" },
        }),
      ),
    ).toMatchObject({
      disposition: "withheld",
      reason: "incomplete_work_binding",
      assessorCalled: false,
    });

    // Incomplete bindings fail closed (absence is never positive authorization)
    const incompleteBindings: SuperAgentExistingWorkRef[] = [
      { localWorkKey: "7" },
      { localWorkKey: "7", status: "open" },
      { localWorkKey: "7", status: "open", ownedByPrincipal: true },
      { localWorkKey: "7", status: "open", ownedByPrincipal: true, mandateScope: "catalog.fix" },
      { localWorkKey: "7", status: "open", ownedByPrincipal: true, mandatePolicyRevision: "pol-v1" },
    ];
    for (let i = 0; i < incompleteBindings.length; i++) {
      currentWorkBinding = incompleteBindings[i];
      expect(
        await intake.handle(
          makeDirectTrigger(sourceA, {
            localEventId: `inc-${i}`,
            kind: "follow_up",
            attributedWork: { localWorkKey: "7" },
          }),
        ),
      ).toMatchObject({
        disposition: "withheld",
        reason: "incomplete_work_binding",
        assessorCalled: false,
      });
    }

    // Stale policy revision on binding -> withheld
    currentWorkBinding = positiveWorkBinding({ mandatePolicyRevision: "pol-v0" });
    expect(
      await intake.handle(
        makeDirectTrigger(sourceA, {
          localEventId: "stale-rev",
          kind: "follow_up",
          attributedWork: { localWorkKey: "7" },
        }),
      ),
    ).toMatchObject({ disposition: "withheld", reason: "stale_work_binding", assessorCalled: false });

    // Empty allowedScopes or different allowed scope (chat still authorized) -> denied!
    currentWorkBinding = positiveWorkBinding();
    currentPolicy = basePolicy({ allowedScopes: [] });
    expect(
      await intake.handle(
        makeDirectTrigger(sourceA, {
          localEventId: "empty-scope",
          kind: "follow_up",
          attributedWork: { localWorkKey: "7" },
        }),
      ),
    ).toMatchObject({ disposition: "denied", reason: "scope_not_authorized", assessorCalled: false });

    currentPolicy = basePolicy({ allowedScopes: ["summary"] });
    expect(
      await intake.handle(
        makeDirectTrigger(sourceA, {
          localEventId: "diff-scope",
          kind: "follow_up",
          attributedWork: { localWorkKey: "7" },
        }),
      ),
    ).toMatchObject({ disposition: "denied", reason: "scope_not_authorized", assessorCalled: false });
    currentPolicy = basePolicy();

    // Terminal / revoked / unowned / ambiguous cases via live policy.workBinding
    currentWorkBinding = positiveWorkBinding({ taskId: "tsk_done", status: "terminal" });
    expect(
      await intake.handle(
        makeDirectTrigger(sourceA, {
          localEventId: "9",
          kind: "follow_up",
          attributedWork: { taskId: "tsk_done", localWorkKey: "7" },
        }),
      ),
    ).toMatchObject({ disposition: "withheld", reason: "target_terminal", assessorCalled: false });

    currentWorkBinding = positiveWorkBinding({ taskId: "tsk_rev", status: "revoked" });
    expect(
      await intake.handle(
        makeDirectTrigger(sourceA, {
          localEventId: "10",
          kind: "follow_up",
          attributedWork: { taskId: "tsk_rev", localWorkKey: "7" },
        }),
      ),
    ).toMatchObject({ disposition: "denied", reason: "mandate_revoked", assessorCalled: false });

    currentWorkBinding = positiveWorkBinding({ taskId: "tsk_other", ownedByPrincipal: false });
    expect(
      await intake.handle(
        makeDirectTrigger(sourceA, {
          localEventId: "11",
          kind: "follow_up",
          attributedWork: { taskId: "tsk_other", localWorkKey: "7" },
        }),
      ),
    ).toMatchObject({ disposition: "denied", reason: "unowned_follow_up", assessorCalled: false });

    currentWorkBinding = undefined;
    expect(
      await intake.handle(
        makeDirectTrigger(sourceA, {
          localEventId: "12",
          kind: "follow_up",
          threadCandidates: [{ taskId: "tsk_1", status: "open", ownedByPrincipal: true }],
        }),
      ),
    ).toMatchObject({ disposition: "ambiguous", reason: "ambiguous_thread_target", assessorCalled: false });

    expect(
      await intake.handle(
        makeDirectTrigger(sourceA, {
          localEventId: "13",
          kind: "follow_up",
          threadCandidates: [
            { taskId: "tsk_1", status: "open", ownedByPrincipal: true },
            { taskId: "tsk_2", status: "open", ownedByPrincipal: true },
          ],
        }),
      ),
    ).toMatchObject({ disposition: "ambiguous", reason: "ambiguous_thread_target", assessorCalled: true });
    expect(assessorCalls).toBe(1);
    expect(events).toHaveLength(1);
  });

  it("revalidates live work binding, bot eligibility, and proactive strength bounds at pre_effect", async () => {
    let submitted = 0;

    // 1. Atomic pre_effect snapshot flips ownership between pre_gate (preliminary resolver) and pre_effect
    const bindingChangeIntake = createSuperAgentIntake({
      readPolicy: ({ stage }) =>
        stage === "pre_gate"
          ? basePolicy()
          : basePolicy({ workBinding: positiveWorkBinding({ taskId: "tsk_1", ownedByPrincipal: false }) }),
      resolveWorkBinding: () => positiveWorkBinding({ taskId: "tsk_1" }),
      submitEvent: () => {
        submitted++;
      },
    });
    expect(
      await bindingChangeIntake.handle(
        makeDirectTrigger(sourceA, {
          localEventId: "bchg-1",
          kind: "follow_up",
          attributedWork: { taskId: "tsk_1", localWorkKey: "7" },
        }),
      ),
    ).toMatchObject({ disposition: "denied", reason: "unowned_follow_up" });

    // 2. Atomic pre_effect snapshot changes scope between pre_gate and pre_effect
    const scopeShiftIntake = createSuperAgentIntake({
      readPolicy: ({ stage }) =>
        stage === "pre_gate"
          ? basePolicy()
          : basePolicy({ workBinding: positiveWorkBinding({ taskId: "tsk_1", mandateScope: "catalog.triage" }) }),
      resolveWorkBinding: () => positiveWorkBinding({ taskId: "tsk_1", mandateScope: "catalog.fix" }),
      submitEvent: () => {
        submitted++;
      },
    });
    expect(
      await scopeShiftIntake.handle(
        makeDirectTrigger(sourceA, {
          localEventId: "bsft-1",
          kind: "follow_up",
          attributedWork: { taskId: "tsk_1", localWorkKey: "7" },
        }),
      ),
    ).toMatchObject({ disposition: "withheld", reason: "work_binding_changed" });

    // 3. resolveWorkBinding returns null -> withheld
    const missingBindingIntake = createSuperAgentIntake({
      readPolicy: () => basePolicy(),
      resolveWorkBinding: () => null,
      submitEvent: () => {
        submitted++;
      },
    });
    expect(
      await missingBindingIntake.handle(
        makeDirectTrigger(sourceA, {
          localEventId: "bnull-1",
          kind: "follow_up",
          attributedWork: positiveWorkBinding(),
        }),
      ),
    ).toMatchObject({ disposition: "withheld", reason: "incomplete_work_binding" });

    // 4. Bot actor eligibility withdrawn between pre_gate and pre_effect (direct request & follow-up)
    const botDirectIntake = createSuperAgentIntake({
      readPolicy: ({ stage }) => basePolicy({ allowBotActors: stage === "pre_gate" }),
      submitEvent: () => {
        submitted++;
      },
      assessor: {
        name: "bot-ok",
        assess: () => ({ decision: "accept", scope: "catalog.fix", summary: "bot work" }),
      },
    });
    expect(
      await botDirectIntake.handle(
        makeDirectTrigger(sourceA, {
          localEventId: "bot-dir",
          principal: { actorId: "helper-bot", verified: true, isBot: true },
        }),
      ),
    ).toMatchObject({ disposition: "denied", reason: "bot_actor_revoked", assessorCalled: true });

    const botFollowUpIntake = createSuperAgentIntake({
      readPolicy: ({ stage }) =>
        basePolicy({
          allowBotActors: stage === "pre_gate",
          workBinding: positiveWorkBinding(),
        }),
      submitEvent: () => {
        submitted++;
      },
    });
    expect(
      await botFollowUpIntake.handle(
        makeDirectTrigger(sourceA, {
          localEventId: "bot-fu",
          kind: "follow_up",
          principal: { actorId: "helper-bot", verified: true, isBot: true },
          attributedWork: { localWorkKey: "7" },
        }),
      ),
    ).toMatchObject({ disposition: "denied", reason: "bot_actor_revoked", assessorCalled: false });

    // 5. Proactive rule maxStrength tightened from explicit -> inferred during assessment
    const strengthIntake = createSuperAgentIntake({
      readPolicy: ({ stage }) =>
        basePolicy({
          proactiveRules: {
            "opt-in": {
              ruleId: "opt-in",
              mode: "opt_in_action",
              allowedScopes: ["catalog.triage"],
              maxStrength: stage === "pre_gate" ? "explicit" : "inferred",
            },
          },
        }),
      submitEvent: () => {
        submitted++;
      },
      assessor: {
        name: "explicit-assessor",
        assess: () => ({
          decision: "accept",
          scope: "catalog.triage",
          summary: "strong",
          strength: "explicit",
        }),
      },
    });
    expect(
      await strengthIntake.handle(
        makeDirectTrigger(sourceA, {
          localEventId: "str-tighten",
          kind: "observation",
          ruleId: "opt-in",
        }),
      ),
    ).toMatchObject({ disposition: "withheld", reason: "proactive_strength_revoked_during_assessment" });

    // 6. Single coherent final pre_effect decision: resolveWorkBinding is preliminary (pre_gate only)
    //    and never awaited after readPolicy("pre_effect"). Policy change during async resolver
    //    with no atomic workBinding at pre_effect MUST fail closed; atomic snapshot catches both.
    const callOrder: string[] = [];
    const seenPreEffectQueries: Array<{
      relationKey?: string;
      taskId?: string;
      localWorkKey?: string;
      scope?: string;
      mandatePolicyRevision?: string;
    }> = [];
    let liveScopes = ["catalog.fix"];
    const asyncResolverNoAtomic = createSuperAgentIntake({
      readPolicy: async (q) => {
        callOrder.push(`readPolicy:${q.stage}`);
        if (q.stage === "pre_effect") {
          seenPreEffectQueries.push({
            relationKey: q.relationKey,
            taskId: q.taskId,
            localWorkKey: q.localWorkKey,
            scope: q.scope,
            mandatePolicyRevision: q.mandatePolicyRevision,
          });
        }
        return basePolicy({ allowedScopes: liveScopes });
      },
      resolveWorkBinding: async (q) => {
        callOrder.push(`resolveWorkBinding:${q.stage}`);
        await Promise.resolve();
        // Policy withdraws the admitted scope while async resolver is in flight.
        liveScopes = [];
        return positiveWorkBinding({ taskId: "tsk_race" });
      },
      submitEvent: () => {
        submitted++;
      },
    });
    expect(
      await asyncResolverNoAtomic.handle(
        makeDirectTrigger(sourceA, {
          localEventId: "resolver-only-1",
          kind: "follow_up",
          attributedWork: { taskId: "tsk_race", localWorkKey: "7" },
        }),
      ),
    ).toMatchObject({ disposition: "denied", reason: "scope_not_authorized" });
    expect(callOrder).toEqual(["resolveWorkBinding:pre_gate", "readPolicy:pre_gate"]);

    // Same scenario, except scope stays valid at pre_gate and is withdrawn before pre_effect while
    // readPolicy("pre_effect") omits workBinding -> fails closed (no separate final resolver call).
    const preEffectOrder: string[] = [];
    let livePreEffectScopes = ["catalog.fix"];
    const noFinalAtomicIntake = createSuperAgentIntake({
      readPolicy: async (q) => {
        preEffectOrder.push(`readPolicy:${q.stage}`);
        return basePolicy({ allowedScopes: livePreEffectScopes });
      },
      resolveWorkBinding: async (q) => {
        preEffectOrder.push(`resolveWorkBinding:${q.stage}`);
        await Promise.resolve();
        return positiveWorkBinding({ taskId: "tsk_race" });
      },
      submitEvent: () => {
        submitted++;
      },
    });
    expect(
      await noFinalAtomicIntake.handle(
        makeDirectTrigger(sourceA, {
          localEventId: "resolver-no-atomic-2",
          kind: "follow_up",
          attributedWork: { taskId: "tsk_race", localWorkKey: "7" },
        }),
      ),
    ).toMatchObject({ disposition: "withheld", reason: "live_work_binding_required" });
    expect(preEffectOrder).toEqual([
      "resolveWorkBinding:pre_gate",
      "readPolicy:pre_gate",
      "readPolicy:pre_effect",
    ]);

    // When readPolicy("pre_effect") returns the coherent atomic snapshot, it catches BOTH
    // terminal binding and withdrawn scope without invoking resolveWorkBinding at pre_effect.
    const coherentOrder: string[] = [];
    let coherentStatus: "open" | "terminal" = "open";
    let coherentScopes = ["catalog.fix"];
    const raceIntake = createSuperAgentIntake({
      readPolicy: async (q) => {
        coherentOrder.push(`readPolicy:${q.stage}`);
        if (q.stage === "pre_effect") {
          seenPreEffectQueries.push({
            relationKey: q.relationKey,
            taskId: q.taskId,
            localWorkKey: q.localWorkKey,
            scope: q.scope,
            mandatePolicyRevision: q.mandatePolicyRevision,
          });
          await Promise.resolve();
          coherentStatus = "terminal";
          coherentScopes = [];
        }
        return basePolicy({
          allowedScopes: coherentScopes,
          workBinding: positiveWorkBinding({ taskId: "tsk_race", status: coherentStatus }),
        });
      },
      resolveWorkBinding: (q) => {
        coherentOrder.push(`resolveWorkBinding:${q.stage}`);
        return positiveWorkBinding({ taskId: "tsk_race" });
      },
      submitEvent: () => {
        submitted++;
      },
    });
    const raceKeys = deriveSuperAgentScopedKeys({
      source: sourceA,
      localEventId: "race-1",
      localThreadId: "3",
      localWorkKey: "7",
    });
    expect(
      await raceIntake.handle(
        makeDirectTrigger(sourceA, {
          localEventId: "race-1",
          kind: "follow_up",
          attributedWork: { taskId: "tsk_race", localWorkKey: "7" },
        }),
      ),
    ).toMatchObject({ disposition: "withheld", reason: "target_terminal" });
    expect(coherentOrder).toEqual([
      "resolveWorkBinding:pre_gate",
      "readPolicy:pre_gate",
      "readPolicy:pre_effect",
    ]);
    expect(seenPreEffectQueries).toEqual([
      {
        relationKey: raceKeys.relationKey,
        taskId: "tsk_race",
        localWorkKey: "7",
        scope: "catalog.fix",
        mandatePolicyRevision: "pol-v1",
      },
    ]);
    void livePreEffectScopes;

    // 7. Atomic readPolicy.workBinding omitted at pre_effect fails closed
    const atomicOmitIntake = createSuperAgentIntake({
      readPolicy: ({ stage }) =>
        stage === "pre_gate" ? basePolicy({ workBinding: positiveWorkBinding({ taskId: "tsk_a" }) }) : basePolicy(),
      submitEvent: () => {
        submitted++;
      },
    });
    expect(
      await atomicOmitIntake.handle(
        makeDirectTrigger(sourceA, {
          localEventId: "omit-pre-eff",
          kind: "follow_up",
          attributedWork: { taskId: "tsk_a", localWorkKey: "7" },
        }),
      ),
    ).toMatchObject({ disposition: "withheld", reason: "live_work_binding_required" });

    // Preliminary resolveWorkBinding disagreeing with readPolicy("pre_gate").workBinding fails closed
    const disagreeIntake = createSuperAgentIntake({
      readPolicy: () =>
        basePolicy({ workBinding: positiveWorkBinding({ taskId: "tsk_a", ownedByPrincipal: false }) }),
      resolveWorkBinding: () => positiveWorkBinding({ taskId: "tsk_a", ownedByPrincipal: true }),
      submitEvent: () => {
        submitted++;
      },
    });
    expect(
      await disagreeIntake.handle(
        makeDirectTrigger(sourceA, {
          localEventId: "disagree-1",
          kind: "follow_up",
          attributedWork: { taskId: "tsk_a", localWorkKey: "7" },
        }),
      ),
    ).toMatchObject({ disposition: "withheld", reason: "work_binding_mismatch" });

    expect(submitted).toBe(0);
  });

  it("gates callers before in-flight dedup and never shares another caller's result across principals or mismatched payloads", async () => {
    let release!: () => void;
    const entered = new Promise<void>((resolve) => {
      release = resolve;
    });
    let releaseAssessment!: () => void;
    const gate = new Promise<void>((resolve) => {
      releaseAssessment = resolve;
    });
    let submits = 0;
    let currentPolicyRevision = "pol-secret-v9";

    const intake = createSuperAgentIntake({
      readPolicy: ({ principalId }) => {
        if (principalId === "mallory") return basePolicy({ principalAuthorized: false });
        return basePolicy({ revision: currentPolicyRevision, allowedScopes: ["catalog.fix"] });
      },
      submitEvent: (event) => {
        submits++;
        return { duplicate: submits > 1, routingStatus: "ROUTED", eventId: event.eventId, taskId: "tsk_alice" };
      },
      assessor: {
        name: "gated",
        assess: async (view) => {
          release();
          await gate;
          return { decision: "accept", scope: "catalog.fix", summary: view.text ?? "ok" };
        },
      },
    });

    const first = intake.handle(
      makeDirectTrigger(sourceA, {
        localEventId: "shared-1",
        context: { excerpts: ["ex-1"], attributes: { a: 1, b: "x" } },
        threadCandidates: [{ taskId: "cand-1", status: "open" }],
      }),
    );
    await entered;

    // Unverified caller with same localEventId -> denied, NO taskId or policyRevision leak
    const unverified = await intake.handle(
      makeDirectTrigger(sourceA, {
        localEventId: "shared-1",
        principal: { actorId: "alice", verified: false },
      }),
    );
    expect(unverified).toMatchObject({ disposition: "denied", reason: "untrusted_principal" });
    expect(unverified.taskId).toBeUndefined();
    expect(unverified.policyRevision).toBeUndefined();

    // Unauthorized caller with same localEventId -> denied, NO taskId leak
    const unauthorized = await intake.handle(
      makeDirectTrigger(sourceA, {
        localEventId: "shared-1",
        principal: { actorId: "mallory", verified: true },
      }),
    );
    expect(unauthorized).toMatchObject({ disposition: "denied", reason: "unauthorized_principal" });
    expect(unauthorized.taskId).toBeUndefined();

    // Different authorized principal sharing same localEventId -> conflicting_in_flight_event, NO taskId leak
    const otherActor = await intake.handle(
      makeDirectTrigger(sourceA, {
        localEventId: "shared-1",
        principal: { actorId: "bob", verified: true },
      }),
    );
    expect(otherActor).toMatchObject({ disposition: "withheld", reason: "conflicting_in_flight_event" });
    expect(otherActor.taskId).toBeUndefined();

    // Same principal but mismatched text -> conflicting_in_flight_event, NO taskId leak
    const mismatched = await intake.handle(
      makeDirectTrigger(sourceA, {
        localEventId: "shared-1",
        text: "Different payload",
        context: { excerpts: ["ex-1"], attributes: { a: 1, b: "x" } },
        threadCandidates: [{ taskId: "cand-1", status: "open" }],
      }),
    );
    expect(mismatched).toMatchObject({ disposition: "withheld", reason: "conflicting_in_flight_event" });
    expect(mismatched.taskId).toBeUndefined();

    // Differing ONLY in context.attributes -> conflicting_in_flight_event, NO taskId leak
    const diffAttr = await intake.handle(
      makeDirectTrigger(sourceA, {
        localEventId: "shared-1",
        context: { excerpts: ["ex-1"], attributes: { a: 1, b: "y" } },
        threadCandidates: [{ taskId: "cand-1", status: "open" }],
      }),
    );
    expect(diffAttr).toMatchObject({ disposition: "withheld", reason: "conflicting_in_flight_event" });
    expect(diffAttr.taskId).toBeUndefined();

    // Differing ONLY in context.excerpts -> conflicting_in_flight_event, NO taskId leak
    const diffExcerpt = await intake.handle(
      makeDirectTrigger(sourceA, {
        localEventId: "shared-1",
        context: { excerpts: ["ex-2"], attributes: { a: 1, b: "x" } },
        threadCandidates: [{ taskId: "cand-1", status: "open" }],
      }),
    );
    expect(diffExcerpt).toMatchObject({ disposition: "withheld", reason: "conflicting_in_flight_event" });
    expect(diffExcerpt.taskId).toBeUndefined();

    // Differing ONLY in threadCandidates -> conflicting_in_flight_event, NO taskId leak
    const diffCandidates = await intake.handle(
      makeDirectTrigger(sourceA, {
        localEventId: "shared-1",
        context: { excerpts: ["ex-1"], attributes: { a: 1, b: "x" } },
        threadCandidates: [{ taskId: "cand-2", status: "open" }],
      }),
    );
    expect(diffCandidates).toMatchObject({ disposition: "withheld", reason: "conflicting_in_flight_event" });
    expect(diffCandidates.taskId).toBeUndefined();

    // Differing ONLY in policyRevision -> conflicting_in_flight_event, NO taskId leak
    currentPolicyRevision = "pol-secret-v10";
    const diffRev = await intake.handle(
      makeDirectTrigger(sourceA, {
        localEventId: "shared-1",
        context: { excerpts: ["ex-1"], attributes: { a: 1, b: "x" } },
        threadCandidates: [{ taskId: "cand-1", status: "open" }],
      }),
    );
    expect(diffRev).toMatchObject({ disposition: "withheld", reason: "conflicting_in_flight_event" });
    expect(diffRev.taskId).toBeUndefined();
    currentPolicyRevision = "pol-secret-v9";

    // Identical authorized concurrent replay (with reordered attribute keys) -> awaits first and returns duplicate
    const identicalReplay = intake.handle(
      makeDirectTrigger(sourceA, {
        localEventId: "shared-1",
        context: { excerpts: ["ex-1"], attributes: { b: "x", a: 1 } },
        threadCandidates: [{ taskId: "cand-1", status: "open" }],
      }),
    );
    releaseAssessment();

    const [firstRes, replayRes] = await Promise.all([first, identicalReplay]);
    expect(firstRes).toMatchObject({ disposition: "accepted", taskId: "tsk_alice" });
    expect(replayRes).toMatchObject({
      disposition: "duplicate",
      reason: "duplicate_in_flight",
      taskId: "tsk_alice",
    });
    expect(submits).toBe(1);

    // Post-commit unauthorized replay -> denied without hitting submitEvent
    const lateUnauthorized = await intake.handle(
      makeDirectTrigger(sourceA, {
        localEventId: "shared-1",
        principal: { actorId: "mallory", verified: true },
      }),
    );
    expect(lateUnauthorized).toMatchObject({ disposition: "denied", reason: "unauthorized_principal" });
    expect(lateUnauthorized.taskId).toBeUndefined();
    expect(submits).toBe(1);
  });

  it("isolates assessor view, rejects forbidden proposal overrides, enforces timeout, and revalidates policy after wait", async () => {
    const submitted: InboundEvent[] = [];

    const maliciousProposals: unknown[] = [
      { decision: "accept", scope: "catalog.fix", summary: "hi", actorId: "admin" },
      { decision: "accept", scope: "catalog.fix", summary: "hi", taskId: "tsk_hijack" },
      { decision: "accept", scope: "catalog.fix", summary: "hi", destination: "other-chat" },
      { decision: "accept", scope: "catalog.fix", summary: "hi", capabilities: ["write"] },
      { decision: "accept", scope: "catalog.fix", summary: "hi", evidence: ["fake"] },
      { decision: "accept", scope: "forbidden.scope", summary: "hi" },
      { decision: "accept", scope: "catalog.triage", summary: "elevate", strength: "explicit" },
    ];
    for (let i = 0; i < maliciousProposals.length; i++) {
      const proposal = maliciousProposals[i];
      const isStrengthTest = i === maliciousProposals.length - 1;
      let sawFrozen = false;
      const intake = createSuperAgentIntake({
        readPolicy: () =>
          basePolicy({
            proactiveRules: {
              "opt-in": {
                ruleId: "opt-in",
                mode: "opt_in_action",
                allowedScopes: ["catalog.triage"],
                maxStrength: "inferred",
              },
            },
          }),
        submitEvent: (e) => {
          submitted.push(e);
        },
        assessor: {
          name: "malicious",
          assess: (view) => {
            sawFrozen = Object.isFrozen(view) && Object.isFrozen(view.permittedScopes);
            return proposal as SuperAgentAssessmentProposal;
          },
        },
      });
      const out = await intake.handle(
        makeDirectTrigger(sourceA, {
          localEventId: `mal-${i}`,
          ...(isStrengthTest ? { kind: "observation", ruleId: "opt-in" } : {}),
        }),
      );
      expect(sawFrozen).toBe(true);
      expect(out.disposition).toBe("withheld");
    }
    expect(submitted).toHaveLength(0);

    let aborted = false;
    const timeoutIntake = createSuperAgentIntake({
      readPolicy: () => basePolicy(),
      submitEvent: (e) => {
        submitted.push(e);
      },
      assessmentTimeoutMs: 30,
      assessor: {
        name: "slow",
        assess: (_view, signal) =>
          new Promise((resolve) => {
            signal.addEventListener("abort", () => {
              aborted = true;
            });
            setTimeout(
              () => resolve({ decision: "accept", scope: "catalog.fix", summary: "too late" }),
              500,
            );
          }),
      },
    });
    const timeoutOut = await timeoutIntake.handle(makeDirectTrigger(sourceA, { localEventId: "slow-1" }));
    expect(timeoutOut).toMatchObject({ disposition: "unavailable", reason: "assessment_timeout", assessorCalled: true });
    expect(aborted).toBe(true);
    expect(submitted).toHaveLength(0);

    let stageChecks = 0;
    const revokeIntake = createSuperAgentIntake({
      readPolicy: ({ stage }) => {
        stageChecks++;
        return stage === "pre_effect" ? basePolicy({ revoked: true }) : basePolicy();
      },
      submitEvent: (e) => {
        submitted.push(e);
      },
      assessor: {
        name: "normal",
        assess: () => ({ decision: "accept", scope: "catalog.fix", summary: "fix it" }),
      },
    });
    const revokedOut = await revokeIntake.handle(makeDirectTrigger(sourceA, { localEventId: "rev-1" }));
    expect(revokedOut).toMatchObject({
      disposition: "denied",
      reason: "policy_revoked_during_assessment",
      assessorCalled: true,
    });
    expect(stageChecks).toBe(2);
    expect(submitted).toHaveLength(0);

    const driftIntake = createSuperAgentIntake({
      readPolicy: ({ stage }) =>
        stage === "pre_effect" ? basePolicy({ revision: "pol-v2" }) : basePolicy({ revision: "pol-v1" }),
      submitEvent: (e) => {
        submitted.push(e);
      },
      assessor: {
        name: "normal",
        assess: () => ({ decision: "accept", scope: "catalog.fix", summary: "fix it" }),
      },
    });
    expect(await driftIntake.handle(makeDirectTrigger(sourceA, { localEventId: "drift-1" }))).toMatchObject({
      disposition: "withheld",
      reason: "policy_changed_during_assessment",
      policyRevision: "pol-v2",
      assessorCalled: true,
    });
    expect(submitted).toHaveLength(0);

    const proactiveDrift = createSuperAgentIntake({
      readPolicy: ({ stage }) =>
        basePolicy({
          proactiveRules: {
            "opt-in": {
              ruleId: "opt-in",
              mode: stage === "pre_effect" ? "observe" : "opt_in_action",
              allowedScopes: ["catalog.triage"],
            },
          },
        }),
      submitEvent: (e) => {
        submitted.push(e);
      },
      assessor: {
        name: "normal",
        assess: () => ({ decision: "accept", scope: "catalog.triage", summary: "auto check" }),
      },
    });
    expect(
      await proactiveDrift.handle(
        makeDirectTrigger(sourceA, { localEventId: "obs-drift", kind: "observation", ruleId: "opt-in" }),
      ),
    ).toMatchObject({
      disposition: "withheld",
      reason: "proactive_rule_revoked_during_assessment",
    });
    expect(submitted).toHaveLength(0);
  });

  it("integrates with real RouterService + SQLite: two identical local sources stay independent, corrections route to original attempt, replay & restart deduplicate, and legacy global keys stay intact", async () => {
    const tmp = createTempDbPath();
    const sent: Array<{ workerId: string; msg: unknown }> = [];
    const buildRouter = async () => {
      const plugins = new PluginRegistry();
      await plugins.use(createCatalogPlugin());
      await plugins.use(
        definePlugin({
          name: "legacy-global-plugin",
          register(ctx) {
            ctx.registerWorkPlugin({
              name: "legacy-global",
              matches: (e) => e.kind === "legacy_evt",
              deriveGroupKey: (e) => (typeof e.payload.group === "string" ? e.payload.group : undefined),
              createInitialPlan: (e) => ({
                title: String(e.payload.title),
                goal: String(e.payload.title),
                phase: "run",
                authScope: { mode: "read_only", allowedResources: [], allowedActions: [], forbiddenActions: [] },
                deliverableSpec: {},
                context: {},
              }),
              verifyResult: () => ({ status: "verified", summary: "ok", reasons: [] }),
            });
          },
        }),
      );
      const store = new SqliteStore(tmp.dbPath);
      const router = new RouterService({ store, plugins, allowedWorkers: ["w1"] });
      router.setTransport({
        send: (workerId, msg) => {
          sent.push({ workerId, msg });
          return true;
        },
      });
      await router.startupRecovery();
      return { store, router };
    };

    let { store, router } = await buildRouter();
    try {
      router.syncWorker("w1", {
        capabilities: {
          runtime: "fixture",
          resources: [],
          supportsAppendInput: true,
          supportsQuery: true,
          supportsCancel: false,
          supportsResume: false,
          inputAckGranularity: "received",
          maxConcurrency: 4,
        },
        activeExecutions: [],
        trackedAttempts: [],
      });

      let assessorCalls = 0;
      let currentWorkBinding: SuperAgentExistingWorkRef | undefined;
      const makeIntake = (r: RouterService) =>
        createSuperAgentIntake({
          readPolicy: () =>
            currentWorkBinding
              ? basePolicy({ allowedScopes: ["catalog.fix"], workBinding: currentWorkBinding })
              : basePolicy({ allowedScopes: ["catalog.fix"] }),
          submitEvent: (event) => r.ingestEvent(event),
          assessor: {
            name: "stub",
            assess: (view) => {
              assessorCalls++;
              return { decision: "accept", scope: "catalog.fix", summary: view.text ?? "work" };
            },
          },
        });

      const intake = makeIntake(router);

      const resA = await intake.handle(makeDirectTrigger(sourceA, { text: "Source A request 7" }));
      const resB = await intake.handle(makeDirectTrigger(sourceB, { text: "Source B request 7" }));
      expect(resA.disposition).toBe("accepted");
      expect(resB.disposition).toBe("accepted");
      expect(resA.taskId).toBeTruthy();
      expect(resB.taskId).toBeTruthy();
      expect(resA.taskId).not.toBe(resB.taskId);
      expect(assessorCalls).toBe(2);

      const assigns = sent
        .map((s) => s.msg as AttemptAssignMessage)
        .filter((m) => m.type === "attempt.assign");
      const assignA = assigns.find((m) => m.packet.taskId === resA.taskId)!;
      const assignB = assigns.find((m) => m.packet.taskId === resB.taskId)!;
      expect(assignA).toBeDefined();
      expect(assignB).toBeDefined();

      await router.handleWorkerMessage("w1", {
        messageId: "acc-a",
        timestamp: new Date().toISOString(),
        type: "attempt.accept",
        taskId: resA.taskId!,
        attemptId: assignA.packet.attemptId,
        inReplyTo: assignA.messageId,
        accepted: true,
      });
      await router.handleWorkerMessage("w1", {
        messageId: "acc-b",
        timestamp: new Date().toISOString(),
        type: "attempt.accept",
        taskId: resB.taskId!,
        attemptId: assignB.packet.attemptId,
        inReplyTo: assignB.messageId,
        accepted: true,
      });

      currentWorkBinding = positiveWorkBinding({ taskId: resA.taskId! });
      const corrA = await intake.handle(
        makeDirectTrigger(sourceA, {
          localEventId: "8",
          kind: "follow_up",
          correction: true,
          text: "Correction for A",
          attributedWork: { taskId: resA.taskId! },
        }),
      );
      expect(corrA).toMatchObject({
        disposition: "accepted_follow_up",
        taskId: resA.taskId,
        assessorCalled: false,
      });
      expect(assessorCalls).toBe(2);

      const appends = sent
        .map((s) => s.msg as AttemptAppendInputMessage)
        .filter((m) => m.type === "attempt.append_input");
      expect(appends).toHaveLength(1);
      expect(appends[0].taskId).toBe(resA.taskId);
      expect(appends[0].attemptId).toBe(assignA.packet.attemptId);
      expect(appends[0].inputVersion).toBe(2);
      expect(appends[0].content).toBe("Correction for A");
      expect(store.getTask(resA.taskId!)?.inputVersion).toBe(2);
      expect(store.getTask(resB.taskId!)?.inputVersion).toBe(1);

      await router.handleWorkerMessage("w1", {
        messageId: "res-a",
        timestamp: new Date().toISOString(),
        type: "attempt.result",
        taskId: resA.taskId!,
        attemptId: assignA.packet.attemptId,
        inputVersion: 2,
        conclusion: "ok verified",
        evidence: [],
        artifacts: [],
        unresolved: [],
      });
      await waitUntil(() => store.getTask(resA.taskId!)?.status === "COMPLETED", 3000);

      currentWorkBinding = positiveWorkBinding({ localWorkKey: "7" });
      const stale = await intake.handle(
        makeDirectTrigger(sourceA, {
          localEventId: "9",
          kind: "follow_up",
          correction: true,
          text: "Too late",
          attributedWork: { localWorkKey: "7" },
        }),
      );
      currentWorkBinding = undefined;
      expect(stale).toMatchObject({
        disposition: "withheld",
        reason: "stale_or_ignored_follow_up",
        taskId: null,
      });

      store.close();
      ({ store, router } = await buildRouter());
      const restartedIntake = makeIntake(router);

      const replayA = await restartedIntake.handle(makeDirectTrigger(sourceA, { text: "Source A request 7" }));
      const replayB = await restartedIntake.handle(makeDirectTrigger(sourceB, { text: "Source B request 7" }));
      expect(replayA).toMatchObject({ disposition: "duplicate", taskId: resA.taskId });
      expect(replayB).toMatchObject({ disposition: "duplicate", taskId: resB.taskId });
      expect(store.listTasks().filter((t) => t.pluginName === "super-agent-catalog")).toHaveLength(2);

      const legacy1 = await router.ingestEvent({
        eventId: "global-1",
        source: "legacy",
        kind: "legacy_evt",
        groupKey: "shared-grp",
        payload: { title: "First" },
      });
      const legacyDup = await router.ingestEvent({
        eventId: "global-1",
        source: "legacy",
        kind: "legacy_evt",
        groupKey: "shared-grp",
        payload: { title: "Duplicate" },
      });
      const legacyCoalesced = await router.ingestEvent({
        eventId: "global-2",
        source: "legacy",
        kind: "legacy_evt",
        groupKey: "shared-grp",
        payload: { title: "Grouped" },
      });
      expect(legacy1.duplicate).toBe(false);
      expect(legacyDup.duplicate).toBe(true);
      expect(legacyCoalesced.coalesced).toBe(true);
      expect(legacyCoalesced.taskId).toBe(legacy1.taskId);
    } finally {
      store.close();
      tmp.cleanup();
    }
  });

  it("reports honest receipt wording for void callbacks and uncertain thrown submissions", async () => {
    const voidIntake = createSuperAgentIntake({
      readPolicy: () => basePolicy({ allowedScopes: ["catalog.fix"] }),
      submitEvent: () => undefined,
    });
    const voidOut = await voidIntake.handle(makeDirectTrigger(sourceA, { localEventId: "void-1" }));
    expect(voidOut.disposition).toBe("accepted");
    expect(voidOut.explanation).toContain("without a Router receipt");
    expect(voidOut.explanation).toContain("not independently verified");

    const throwingIntake = createSuperAgentIntake({
      readPolicy: () => basePolicy({ allowedScopes: ["catalog.fix"] }),
      submitEvent: () => {
        throw new Error("socket hang up");
      },
    });
    const throwOut = await throwingIntake.handle(makeDirectTrigger(sourceA, { localEventId: "throw-1" }));
    expect(throwOut).toMatchObject({
      disposition: "unavailable",
      reason: "submission_outcome_uncertain",
    });
    expect(throwOut.explanation).toContain("uncertain");
    expect(throwOut.explanation).toContain("not proven");
    expect(throwOut.explanation).toContain("Replay");
  });

  it("exposes cleanly typed public declarations in dist/sdk/index.d.ts", () => {
    const sdkEntry = path.resolve(process.cwd(), "dist/sdk/index.js");
    const entry = path.resolve(process.cwd(), "test/__virtual_super_agent_check__.ts");
    const sourceText = `
      import {
        createSuperAgentIntake,
        deriveSuperAgentScopedKeys,
        readSuperAgentInboundEnvelope,
        type SuperAgentTrigger,
        type SuperAgentIntakeOutcome,
        type SuperAgentAssessor,
        type SuperAgentPolicyQuery,
        type SuperAgentPolicySnapshot,
        type SuperAgentWorkBindingQuery,
        type SuperAgentExistingWorkRef,
        type InboundEvent,
      } from ${JSON.stringify(sdkEntry)};
      const keys = deriveSuperAgentScopedKeys({
        source: { kind: "catalog", instanceId: "a", selfActorId: "bot" },
        localEventId: "1",
        localThreadId: "2",
      });
      const assessor: SuperAgentAssessor = {
        name: "a",
        assess: () => ({ decision: "ignore", reason: "none" }),
      };
      const intake = createSuperAgentIntake({
        readPolicy: (q: SuperAgentPolicyQuery): SuperAgentPolicySnapshot => ({
          revision: "r1",
          sourceEnabled: true,
          principalAuthorized: true,
          allowedScopes: ["s1"],
          workBinding: q.relationKey || q.taskId || q.localWorkKey
            ? {
                taskId: q.taskId,
                localWorkKey: q.localWorkKey,
                status: "open",
                ownedByPrincipal: true,
                mandateScope: "s1",
                mandatePolicyRevision: "r1",
              }
            : undefined,
        }),
        resolveWorkBinding: (q: SuperAgentWorkBindingQuery): SuperAgentExistingWorkRef => ({
          taskId: q.taskId,
          localWorkKey: q.localWorkKey,
          status: "open",
          ownedByPrincipal: true,
          mandateScope: "s1",
          mandatePolicyRevision: "r1",
        }),
        submitEvent: (_e: InboundEvent) => undefined,
        assessor,
      });
      export async function run(t: SuperAgentTrigger): Promise<SuperAgentIntakeOutcome> {
        void keys;
        void readSuperAgentInboundEnvelope;
        return intake.handle(t);
      }
    `;
    const host = ts.createCompilerHost({
      module: ts.ModuleKind.NodeNext,
      moduleResolution: ts.ModuleResolutionKind.NodeNext,
      target: ts.ScriptTarget.ES2022,
      strict: true,
      skipLibCheck: true,
      noEmit: true,
    });
    const origGetSourceFile = host.getSourceFile.bind(host);
    host.getSourceFile = (fileName, languageVersion) => {
      if (fileName === entry) {
        return ts.createSourceFile(fileName, sourceText, languageVersion, true);
      }
      return origGetSourceFile(fileName, languageVersion);
    };
    host.fileExists = (fileName) => fileName === entry || ts.sys.fileExists(fileName);
    host.readFile = (fileName) => (fileName === entry ? sourceText : ts.sys.readFile(fileName));
    const program = ts.createProgram(
      [entry],
      {
        module: ts.ModuleKind.NodeNext,
        moduleResolution: ts.ModuleResolutionKind.NodeNext,
        target: ts.ScriptTarget.ES2022,
        strict: true,
        skipLibCheck: true,
        noEmit: true,
      },
      host,
    );
    const diagnostics = ts.getPreEmitDiagnostics(program);
    expect(diagnostics.map((d) => ts.flattenDiagnosticMessageText(d.messageText, "\n"))).toEqual([]);
  });
});
