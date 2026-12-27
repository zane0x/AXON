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

    // Different work keys on the same thread keep distinct relation keys.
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

    // Unverified principal
    expect(
      await intake.handle(makeDirectTrigger(sourceA, { principal: { actorId: "alice", verified: false } })),
    ).toMatchObject({ disposition: "denied", reason: "untrusted_principal", assessorCalled: false });

    // Self-generated event
    expect(
      await intake.handle(makeDirectTrigger(sourceA, { principal: { actorId: "bot-a", verified: true } })),
    ).toMatchObject({ disposition: "denied", reason: "self_generated", assessorCalled: false });

    // Bot actor without allowBotActors
    expect(
      await intake.handle(
        makeDirectTrigger(sourceA, { principal: { actorId: "other-bot", verified: true, isBot: true } }),
      ),
    ).toMatchObject({ disposition: "denied", reason: "untrusted_bot", assessorCalled: false });

    // Unauthorized direct request
    expect(
      await intake.handle(makeDirectTrigger(sourceA, { principal: { actorId: "mallory", verified: true } })),
    ).toMatchObject({ disposition: "denied", reason: "unauthorized_principal", assessorCalled: false });

    // Unsolicited observation (no matching rule)
    expect(
      await intake.handle(
        makeDirectTrigger(sourceA, { kind: "observation", ruleId: "unknown-rule", text: "noise" }),
      ),
    ).toMatchObject({ disposition: "observed", reason: "unsolicited_observation", assessorCalled: false });

    // Prototype key ruleId is ignored safely
    expect(
      await intake.handle(
        makeDirectTrigger(sourceA, { kind: "observation", ruleId: "toString", text: "proto" }),
      ),
    ).toMatchObject({ disposition: "observed", reason: "unsolicited_observation", assessorCalled: false });

    // Proactive rule in observe mode
    expect(
      await intake.handle(
        makeDirectTrigger(sourceA, { kind: "observation", ruleId: "rule-observe", text: "watch" }),
      ),
    ).toMatchObject({ disposition: "observed", reason: "proactive_observe_only", assessorCalled: false });

    // Forbidden routing/global override key in context.attributes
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

  it("handles attributed follow-up fast path and retains ambiguous, unowned, terminal, and revoked cases", async () => {
    let assessorCalls = 0;
    const events: InboundEvent[] = [];
    const intake = createSuperAgentIntake({
      readPolicy: () => basePolicy(),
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

    // Fast attributed correction -> 0 assessor calls
    const fast = await intake.handle(
      makeDirectTrigger(sourceA, {
        localEventId: "8",
        kind: "follow_up",
        correction: true,
        text: "Actually keep zero rows",
        attributedWork: { localWorkKey: "7", status: "open", ownedByPrincipal: true },
      }),
    );
    expect(fast).toMatchObject({
      disposition: "accepted_follow_up",
      reason: "attributed_correction",
      taskId: "tsk_orig",
      assessorCalled: false,
    });
    expect(events).toHaveLength(1);
    expect(events[0].groupKey).toBeUndefined();
    expect(readSuperAgentInboundEnvelope(events[0])).toMatchObject({
      action: "correction",
      substantive: true,
    });

    // Terminal target -> withheld
    expect(
      await intake.handle(
        makeDirectTrigger(sourceA, {
          localEventId: "9",
          kind: "follow_up",
          attributedWork: { taskId: "tsk_done", status: "terminal" },
        }),
      ),
    ).toMatchObject({ disposition: "withheld", reason: "target_terminal", assessorCalled: false });

    // Revoked target -> denied
    expect(
      await intake.handle(
        makeDirectTrigger(sourceA, {
          localEventId: "10",
          kind: "follow_up",
          attributedWork: { taskId: "tsk_rev", status: "revoked" },
        }),
      ),
    ).toMatchObject({ disposition: "denied", reason: "mandate_revoked", assessorCalled: false });

    // Unowned follow-up -> denied
    expect(
      await intake.handle(
        makeDirectTrigger(sourceA, {
          localEventId: "11",
          kind: "follow_up",
          attributedWork: { taskId: "tsk_other", status: "open", ownedByPrincipal: false },
        }),
      ),
    ).toMatchObject({ disposition: "denied", reason: "unowned_follow_up", assessorCalled: false });

    // Single unattributed open candidate on thread -> NEVER guess (ambient thread is not standing authority)
    expect(
      await intake.handle(
        makeDirectTrigger(sourceA, {
          localEventId: "12",
          kind: "follow_up",
          threadCandidates: [{ taskId: "tsk_1", status: "open", ownedByPrincipal: true }],
        }),
      ),
    ).toMatchObject({ disposition: "ambiguous", reason: "ambiguous_thread_target", assessorCalled: false });

    // Multiple open candidates -> assessor allowed to clarify only, never bind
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

  it("isolates assessor view, rejects forbidden proposal overrides, enforces timeout, and revalidates policy after wait", async () => {
    const submitted: InboundEvent[] = [];

    // 1. Frozen view + rejected malicious override fields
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
              "opt-in": { ruleId: "opt-in", mode: "opt_in_action", allowedScopes: ["catalog.triage"], maxStrength: "inferred" },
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

    // 2. Timeout aborts signal and returns unavailable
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

    // 3. Revocation during assessment denies admission
    let stageChecks = 0;
    const revokeIntake = createSuperAgentIntake({
      readPolicy: ({ stage }) => {
        stageChecks++;
        return stage === "pre_effect"
          ? basePolicy({ revoked: true })
          : basePolicy();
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

    // 4. Policy revision drift during assessment withholds admission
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

    // 5. Proactive opt-in action revoked to observe during assessment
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
      const makeIntake = (r: RouterService) =>
        createSuperAgentIntake({
          readPolicy: () => basePolicy({ allowedScopes: ["catalog.fix"] }),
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

      // Identical local eventId "7" and localThreadId "3" on two distinct sources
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

      // Attributed corrections route fast (0 additional assessor calls) to each original attempt
      const corrA = await intake.handle(
        makeDirectTrigger(sourceA, {
          localEventId: "8",
          kind: "follow_up",
          correction: true,
          text: "Correction for A",
          attributedWork: { localWorkKey: "7", status: "open", ownedByPrincipal: true },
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

      // Complete task A with v2 result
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

      // Stale follow-up targeting completed task A -> ignored by Router, withheld cleanly
      const stale = await intake.handle(
        makeDirectTrigger(sourceA, {
          localEventId: "9",
          kind: "follow_up",
          correction: true,
          text: "Too late",
          attributedWork: { localWorkKey: "7", status: "open", ownedByPrincipal: true },
        }),
      );
      expect(stale).toMatchObject({
        disposition: "withheld",
        reason: "stale_or_ignored_follow_up",
        taskId: null,
      });

      // Restart Router on the same SQLite DB and replay original events
      store.close();
      ({ store, router } = await buildRouter());
      const restartedIntake = makeIntake(router);

      const replayA = await restartedIntake.handle(makeDirectTrigger(sourceA, { text: "Source A request 7" }));
      const replayB = await restartedIntake.handle(makeDirectTrigger(sourceB, { text: "Source B request 7" }));
      expect(replayA).toMatchObject({ disposition: "duplicate", taskId: resA.taskId });
      expect(replayB).toMatchObject({ disposition: "duplicate", taskId: resB.taskId });
      expect(store.listTasks().filter((t) => t.pluginName === "super-agent-catalog")).toHaveLength(2);

      // Existing low-level global eventId / groupKey semantics stay intact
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
        type SuperAgentPolicySnapshot,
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
        readPolicy: (): SuperAgentPolicySnapshot => ({
          revision: "r1",
          sourceEnabled: true,
          principalAuthorized: true,
          allowedScopes: ["s1"],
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
    const program = ts.createProgram([entry], {
      module: ts.ModuleKind.NodeNext,
      moduleResolution: ts.ModuleResolutionKind.NodeNext,
      target: ts.ScriptTarget.ES2022,
      strict: true,
      skipLibCheck: true,
      noEmit: true,
    }, host);
    const diagnostics = ts.getPreEmitDiagnostics(program);
    expect(diagnostics.map((d) => ts.flattenDiagnosticMessageText(d.messageText, "\n"))).toEqual([]);
  });
});
