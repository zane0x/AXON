import { describe, expect, it } from "vitest";
import {
  HttpWsServer,
  PluginRegistry,
  RouterService,
  SqliteStore,
} from "../src/core/index.js";
import { PanicWorkPlugin } from "../src/plugins/panic/index.js";
import {
  type DecisionPolicy,
  type DecisionPolicyContext,
  type DecisionProposal,
  type InboundEvent,
  type NotificationPayload,
  type WorkPlugin,
  definePlugin,
} from "../src/sdk/index.js";
import { SimulatedWorkerAdapter } from "../examples/sim-worker/simulated-worker.js";
import { WorkerClient } from "../src/worker-sdk/index.js";
import { createTempDbPath, startTestRouter, waitUntil } from "./helpers.js";

function makeDeliveryWorkPlugin(getCheckPassed: () => boolean): WorkPlugin {
  return {
    name: "feature-delivery",
    matches(event: InboundEvent) {
      return event.kind === "feature_goal" || event.kind === "cr_feedback";
    },
    deriveGroupKey(event: InboundEvent) {
      const reqId = event.payload.reqId;
      return typeof reqId === "string" ? `feature:${reqId}` : undefined;
    },
    createInitialPlan(event: InboundEvent) {
      return {
        title: `Deliver ${String(event.payload.reqId ?? "feature")}`,
        goal: String(event.rawText ?? event.payload.goal ?? "Design and deliver feature"),
        phase: "design",
        authScope: {
          mode: "read_only",
          allowedResources: ["repo:axon"],
          allowedActions: ["read", "analyze"],
          forbiddenActions: ["write", "push", "deploy"],
        },
        requiredResources: ["repo:axon"],
        deliverableSpec: {
          summaryRequired: true,
          requiredEvidenceKinds: ["code_ref"],
        },
        context: {
          reqId: event.payload.reqId ?? "feat-1",
          goal: event.rawText ?? event.payload.goal,
        },
        approvalGate: {
          key: "implement_phase",
          requiredForActions: ["dispatch_phase"],
          prompt: "Approve design plan before entering write-capable implement phase.",
        },
      };
    },
    onEvent(_ctx, event) {
      if (event.kind === "cr_feedback") {
        return {
          action: "attach_evidence",
          summary: String(event.payload.comment ?? event.rawText ?? "CR feedback"),
          contextPatch: {
            lastReviewComment: event.payload.comment ?? event.rawText,
            feedbackKey: event.payload.feedbackId ?? "fb-1",
          },
        };
      }
      return { action: "attach_evidence" };
    },
    verifyResult(_ctx, result, taskInputVersion) {
      if (result.inputVersion < taskInputVersion) {
        return {
          status: "stale",
          summary: "Stale result",
          reasons: ["stale_input_version"],
        };
      }
      if (result.unresolved.length > 0) {
        return {
          status: "needs_review",
          summary: "Has unresolved items",
          reasons: ["unresolved"],
        };
      }
      if (!getCheckPassed()) {
        return {
          status: "needs_review",
          summary: "Design or independent CI check pending operator approval/verification",
          reasons: ["check_pending"],
        };
      }
      return {
        status: "verified",
        summary: "All checks and verification passed",
        reasons: ["verified"],
      };
    },
  };
}

async function setupPolicyServer(opts: {
  dbPath: string;
  policy?: DecisionPolicy;
  workPlugin?: WorkPlugin;
  decisionTimeoutMs?: number;
  now?: () => Date;
}) {
  const notifications: NotificationPayload[] = [];
  const store = new SqliteStore(opts.dbPath);
  const plugins = new PluginRegistry();

  await plugins.use(
    definePlugin({
      name: "policy-test-plugin",
      register(ctx) {
        if (opts.workPlugin) {
          ctx.registerWorkPlugin(opts.workPlugin);
        } else {
          ctx.registerWorkPlugin(new PanicWorkPlugin());
        }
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
    decisionTimeoutMs: opts.decisionTimeoutMs ?? 500,
    now: opts.now,
  });

  const server = new HttpWsServer({
    router,
    host: "127.0.0.1",
    port: 0,
    authToken: "policy-tok",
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

describe("Issue #5: pluggable DecisionPolicy control loop", () => {
  it("5A. design -> blocked premature dispatch -> human approve -> single implement -> dedup rework -> reverify -> COMPLETED", async () => {
    const tmp = createTempDbPath("axon-policy-5a-");
    let checkPassed = false;
    let tryPrematureDispatchAfterDesign = true;

    const deliveryPolicy: DecisionPolicy = {
      name: "rule-delivery-policy",
      decide(ctx: DecisionPolicyContext): DecisionProposal {
        const v = ctx.task.inputVersion;

        if (ctx.trigger.kind === "worker_result" && ctx.task.phase === "design") {
          if (tryPrematureDispatchAfterDesign) {
            // Deliberately propose unauthorized dispatch_phase to prove Router blocks policy bypass!
            return {
              action: "dispatch_phase",
              expectedInputVersion: v,
              reason: "Attempt premature transition before human approval",
              nextPhase: {
                phase: "implement",
                goal: "Implement feature",
              },
            };
          }
          return {
            action: "wait_approval",
            expectedInputVersion: v,
            reason: "Design complete; waiting for operator approval",
            approvalPrompt: {
              approvalKey: "implement_phase",
              prompt: "Approve implementation phase?",
              requiredForActions: ["dispatch_phase"],
            },
          };
        }

        if (
          ctx.trigger.kind === "user_directive" &&
          ctx.trigger.payload?.kind === "approval" &&
          ctx.trigger.payload?.approvalKey === "implement_phase"
        ) {
          return {
            action: "dispatch_phase",
            expectedInputVersion: v,
            reason: "Human operator approved implement phase",
            idempotencyKey: `enter-implement-v${v}`,
            nextPhase: {
              phase: "implement",
              goal: "Implement approved design with scoped repo write permission",
              authScope: {
                mode: "write_scoped",
                allowedResources: ["repo:axon"],
                allowedActions: ["read", "edit", "test"],
                forbiddenActions: ["deploy", "force_push"],
              },
            },
          };
        }

        if (
          ctx.trigger.kind === "external_event" &&
          ctx.trigger.payload?.kind === "cr_feedback"
        ) {
          const innerPayload = (ctx.trigger.payload.payload ?? {}) as Record<
            string,
            unknown
          >;
          const fbId = String(innerPayload.feedbackId ?? "fb-1");
          return {
            action: "rework",
            expectedInputVersion: v,
            reason: `Address review feedback ${fbId}`,
            idempotencyKey: `cr-rework:${fbId}`,
            reworkInstructions: String(
              innerPayload.comment ?? "Fix CR issue",
            ),
          };
        }

        if (
          ctx.trigger.kind === "external_event" &&
          ctx.trigger.payload?.kind === "check_passed" &&
          ctx.latestResult
        ) {
          return {
            action: "reverify_result",
            expectedInputVersion: v,
            reason: "Independent check passed; invoke reverify_result",
            idempotencyKey: `reverify:${ctx.latestResult.attemptId}:v${v}`,
            reverify: {
              attemptId: ctx.latestResult.attemptId,
              expectedInputVersion: ctx.latestResult.inputVersion,
            },
          };
        }

        return {
          action: "noop",
          expectedInputVersion: v,
          reason: "No transition needed",
        };
      },
    };

    const env = await setupPolicyServer({
      dbPath: tmp.dbPath,
      workPlugin: makeDeliveryWorkPlugin(() => checkPassed),
      policy: deliveryPolicy,
    });
    const adapter = new SimulatedWorkerAdapter({
      mode: "controlled",
      capabilities: { resources: ["repo:axon"] },
    });
    const client = new WorkerClient({
      workerId: "w-1",
      routerUrl: env.addr.url,
      authToken: "policy-tok",
      adapter,
      autoReconnect: false,
    });

    try {
      await client.connect();

      // 1. Natural-language goal enters design phase automatically
      const ingestRes = await env.router.ingestEvent({
        source: "cli",
        kind: "feature_goal",
        payload: { reqId: "feat-101" },
        rawText: "Add pluggable DecisionPolicy support",
      });
      const taskId = ingestRes.taskId!;
      await waitUntil(() => env.store.getTask(taskId)?.status === "RUNNING", 5000);
      expect(env.store.getTask(taskId)!.phase).toBe("design");
      const designAttemptId = env.store.getTask(taskId)!.activeAttemptId!;

      // 2. Worker finishes design phase -> Router blocks premature dispatch_phase proposal!
      await adapter.finishAttempt(designAttemptId, {
        inputVersion: 1,
        conclusion: "Design proposal ready",
      });
      await waitUntil(
        () =>
          env.store
            .listDecisionsByTask(taskId)
            .some(
              (d) =>
                d.proposedAction === "dispatch_phase" &&
                d.status === "rejected",
            ),
        3000,
      );
      expect(adapter.totalStarts).toBe(1);
      expect(env.store.getTask(taskId)!.phase).toBe("design");

      // 3. Policy now explicitly requests approval; duplicate approve only yields ONE implement attempt
      tryPrematureDispatchAfterDesign = false;
      const approveResp = await fetch(
        `${env.addr.url}/api/v1/tasks/${encodeURIComponent(taskId)}/approve`,
        {
          method: "POST",
          headers: {
            "Content-Type": "application/json",
            Authorization: "Bearer policy-tok",
          },
          body: JSON.stringify({
            approvalKey: "implement_phase",
            approvedBy: "alice",
            note: "LGTM",
          }),
        },
      );
      expect(approveResp.status).toBe(200);

      // Duplicate approval call should be deduplicated by actionKey ("duplicate"), never launching a second implement attempt
      await env.router.approveTask(taskId, {
        approvalKey: "implement_phase",
        approvedBy: "alice",
      });

      await waitUntil(
        () =>
          env.store.getTask(taskId)?.phase === "implement" &&
          env.store.getTask(taskId)?.status === "RUNNING",
        5000,
      );
      expect(adapter.totalStarts).toBe(2);
      const implAttemptId = env.store.getTask(taskId)!.activeAttemptId!;
      expect(implAttemptId).not.toBe(designAttemptId);

      // Worker delivers initial implementation while independent check is still pending -> VERIFYING
      await adapter.finishAttempt(implAttemptId, {
        inputVersion: 1,
        conclusion: "Initial implementation complete",
      });
      await waitUntil(() => env.store.getTask(taskId)?.status === "VERIFYING", 3000);

      // 4. Duplicate review feedback arrives -> only ONE rework attempt dispatched
      await env.router.ingestEvent({
        source: "github",
        kind: "cr_feedback",
        subscriptionKey: taskId,
        payload: { feedbackId: "cr-42", comment: "Handle edge case X" },
      });
      await env.router.ingestEvent({
        source: "github",
        kind: "cr_feedback",
        subscriptionKey: taskId,
        payload: { feedbackId: "cr-42", comment: "Handle edge case X (duplicate)" },
      });

      await waitUntil(
        () =>
          env.store.getTask(taskId)?.status === "RUNNING" &&
          adapter.totalStarts === 3,
        5000,
      );
      const reworkAttemptId = env.store.getTask(taskId)!.activeAttemptId!;
      await adapter.finishAttempt(reworkAttemptId, {
        inputVersion: 1,
        conclusion: "Handled edge case X",
      });
      await waitUntil(() => env.store.getTask(taskId)?.status === "VERIFYING", 3000);

      const decisionsAfterCr = env.store.listDecisionsByTask(taskId);
      expect(
        decisionsAfterCr.filter(
          (d) => d.proposedAction === "rework" && d.status === "applied",
        ).length,
      ).toBe(1);
      expect(
        decisionsAfterCr.filter(
          (d) => d.proposedAction === "rework" && d.status === "duplicate",
        ).length,
      ).toBe(1);

      // 5. Independent check passes -> check_passed event triggers policy reverify_result -> COMPLETED
      checkPassed = true;
      await env.router.ingestEvent({
        source: "ci",
        kind: "check_passed",
        subscriptionKey: taskId,
        payload: { check: "vitest", status: "passed" },
      });

      await waitUntil(() => env.store.getTask(taskId)?.status === "COMPLETED", 3000);
      expect(adapter.totalStarts).toBe(3);
      expect(env.store.listTasks().length).toBe(1);

      const showRes = await fetch(
        `${env.addr.url}/api/v1/tasks/${encodeURIComponent(taskId)}`,
        {
          headers: { Authorization: "Bearer policy-tok" },
        },
      );
      const showJson = (await showRes.json()) as {
        decisions: Array<{ status: string; proposedAction: string }>;
      };
      expect(showJson.decisions.length).toBeGreaterThanOrEqual(4);
    } finally {
      await client.stop();
      await env.close();
      tmp.cleanup();
    }
  });

  it("5B. blocks stale or revoked proposals when cancel, revokePermission, or inputVersion bump happens while policy awaits", async () => {
    const tmp = createTempDbPath("axon-policy-5b-");
    let pausePolicy: (() => void) | null = null;
    let proposalAction: "rework" | "notify" = "rework";

    const asyncTestPolicy: DecisionPolicy = {
      name: "slow-test-policy",
      async decide(ctx) {
        if (ctx.trigger.kind === "task_created" || ctx.task.inputVersion > 1) {
          return {
            action: "noop",
            expectedInputVersion: ctx.task.inputVersion,
            reason: "initial or superseded",
          };
        }
        await new Promise<void>((resolve) => {
          pausePolicy = resolve;
        });
        return {
          action: proposalAction,
          expectedInputVersion: ctx.task.inputVersion,
          reason: "Delayed proposal after in-flight mutation",
          reworkInstructions: "Should never execute if mutated!",
          notification: { summary: "Should not notify!" },
        };
      },
    };

    const env = await setupPolicyServer({
      dbPath: tmp.dbPath,
      policy: asyncTestPolicy,
    });

    try {
      // Case 1: Concurrent inputVersion bump while policy is awaiting
      const { taskId: t1 } = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "svc-1", panicType: "panic", topFrame: "a.go:1" },
      });
      const triggerInputPromise = env.router.appendUserInput(t1!, {
        content: "Initial question",
        substantive: false,
      });
      await waitUntil(() => pausePolicy !== null, 2000);
      await env.router.appendUserInput(t1!, {
        content: "Substantive spec update bumps version to v2",
        substantive: true,
      });
      pausePolicy!();
      pausePolicy = null;
      await triggerInputPromise;

      const t1Decisions = env.store.listDecisionsByTask(t1!);
      const staleDec = t1Decisions.find((d) => d.status === "stale");
      expect(staleDec).toBeDefined();
      expect(env.store.listAttemptsByTask(t1!).length).toBe(0);

      // Case 2: Concurrent revokePermission while policy is awaiting
      const { taskId: t2 } = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "svc-2", panicType: "panic", topFrame: "b.go:2" },
      });
      const triggerRevokePromise = env.router.appendUserInput(t2!, {
        content: "Check revoke guard",
        substantive: false,
      });
      await waitUntil(() => pausePolicy !== null, 2000);
      const revokeRes = await fetch(
        `${env.addr.url}/api/v1/tasks/${encodeURIComponent(t2!)}/revoke`,
        {
          method: "POST",
          headers: {
            "Content-Type": "application/json",
            Authorization: "Bearer policy-tok",
          },
          body: JSON.stringify({
            actions: ["rework"],
            reason: "Freeze autonomous rework",
          }),
        },
      );
      expect(revokeRes.status).toBe(200);
      pausePolicy!();
      pausePolicy = null;
      await triggerRevokePromise;

      const t2Decisions = env.store.listDecisionsByTask(t2!);
      expect(t2Decisions.some((d) => d.status === "rejected")).toBe(true);
      expect(env.store.listAttemptsByTask(t2!).length).toBe(0);

      // Case 3: Concurrent cancel while policy is awaiting
      proposalAction = "notify";
      const { taskId: t3 } = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "svc-3", panicType: "panic", topFrame: "c.go:3" },
      });
      const triggerCancelPromise = env.router.appendUserInput(t3!, {
        content: "Check cancel guard",
        substantive: false,
      });
      await waitUntil(() => pausePolicy !== null, 2000);
      env.router.requestCancel(t3!, "cancelled mid-policy");
      pausePolicy!();
      pausePolicy = null;
      await triggerCancelPromise;

      const t3Decisions = env.store.listDecisionsByTask(t3!);
      expect(
        t3Decisions.some(
          (d) =>
            d.status === "stale" &&
            (d.reason ?? "").includes("CANCELLED"),
        ),
      ).toBe(true);
      expect(env.notifications.filter((n) => n.taskId === t3).length).toBe(0);
    } finally {
      await env.close();
      tmp.cleanup();
    }
  });

  it("5C. audits timeout & malformed output, fires schedule_timer, and recovers pending triggers on Router restart without re-applying committed actions", async () => {
    const tmp = createTempDbPath("axon-policy-5c-");
    let nowMs = Date.parse("2026-12-10T10:00:00.000Z");
    let mode: "timeout" | "malformed" | "schedule_timer" | "recover_notify" =
      "schedule_timer";

    const edgePolicy = (): DecisionPolicy => ({
      name: "edge-test-policy",
      async decide(ctx) {
        if (ctx.trigger.kind === "task_created") {
          return {
            action: "noop",
            expectedInputVersion: ctx.task.inputVersion,
            reason: "start",
          };
        }
        if (ctx.trigger.kind === "timer_expired") {
          return {
            action: "notify",
            expectedInputVersion: ctx.task.inputVersion,
            reason: "Timer fired cleanly",
            idempotencyKey: `timer-ntf-${String(ctx.trigger.payload?.timerKey ?? "t")}`,
            notification: {
              summary: "Timer expiration follow-up notification",
              kind: "needs_input",
            },
          };
        }
        if (mode === "timeout") {
          return new Promise<DecisionProposal>(() => {
            // Never resolves -> triggers decisionTimeoutMs
          });
        }
        if (mode === "malformed") {
          return {
            action: "invalid_action_xyz",
            bad: true,
          } as unknown as DecisionProposal;
        }
        if (mode === "schedule_timer") {
          return {
            action: "schedule_timer",
            expectedInputVersion: ctx.task.inputVersion,
            reason: "Schedule reminder timer",
            timer: {
              timerKey: "followup-1",
              delayMs: 1000,
              reason: "Follow up on pending work",
            },
          };
        }
        return {
          action: "notify",
          expectedInputVersion: ctx.task.inputVersion,
          reason: "Recovered pending trigger",
          idempotencyKey: "recovered-notify-1",
          notification: {
            summary: "Recovered trigger notification",
          },
        };
      },
    });

    let env = await setupPolicyServer({
      dbPath: tmp.dbPath,
      policy: edgePolicy(),
      decisionTimeoutMs: 60,
      now: () => new Date(nowMs),
    });

    let restartedEnv: Awaited<ReturnType<typeof setupPolicyServer>> | null =
      null;

    try {
      const { taskId } = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "timer-svc", panicType: "panic", topFrame: "t.go:1" },
      });

      // 1. schedule_timer & tickSupervisor firing
      await env.router.appendUserInput(taskId!, {
        content: "Please remind me in 1s",
        substantive: false,
      });
      const timerRow = env.store.getTimerByKey("followup-1");
      expect(timerRow?.status).toBe("SCHEDULED");

      nowMs += 2000;
      await env.router.tickSupervisor();
      expect(env.store.getTimerByKey("followup-1")?.status).toBe("FIRED");
      expect(
        env.notifications.some(
          (n) =>
            n.taskId === taskId &&
            n.summary === "Timer expiration follow-up notification",
        ),
      ).toBe(true);

      // 2. Policy timeout stays recoverable & audited as "failed"
      mode = "timeout";
      await env.router.appendUserInput(taskId!, {
        content: "Trigger timeout",
        substantive: false,
      });
      const timeoutDec = env.store
        .listDecisionsByTask(taskId!)
        .find((d) => d.status === "failed");
      expect(timeoutDec).toBeDefined();
      expect(timeoutDec!.error).toContain("timed out");
      expect(env.store.getTask(taskId!)?.status).toBe("OPEN");

      // 3. Malformed policy output audited as "rejected"
      mode = "malformed";
      await env.router.appendUserInput(taskId!, {
        content: "Trigger malformed",
        substantive: false,
      });
      const malformedDec = env.store
        .listDecisionsByTask(taskId!)
        .find((d) => d.reason === "invalid_proposal_schema");
      expect(malformedDec?.status).toBe("rejected");
      expect(env.store.getTask(taskId!)?.status).toBe("OPEN");

      // 4. Router restart recovery of PENDING triggers without re-applying committed action_key
      const preAppliedTimerNtf = env.store.getDecisionByActionKey(
        `${taskId}:notify:timer-ntf-followup-1`,
      );
      expect(preAppliedTimerNtf?.status).toBe("applied");

      const crashNow = new Date(nowMs).toISOString();
      env.store.insertTrigger({
        triggerId: "trg_pending_restart_1",
        taskId: taskId!,
        kind: "external_event",
        dedupKey: "restart-pend-1",
        summary: "Unprocessed trigger before crash",
        payloadJson: JSON.stringify({ info: "recover me" }),
        status: "PENDING",
        error: null,
        createdAt: crashNow,
        updatedAt: crashNow,
      });
      // Also enqueue a duplicate timer trigger that maps to an already-applied action_key
      env.store.insertTrigger({
        triggerId: "trg_dup_action_restart",
        taskId: taskId!,
        kind: "timer_expired",
        dedupKey: "restart-dup-action",
        summary: "Duplicate action key check",
        payloadJson: JSON.stringify({ timerKey: "followup-1" }),
        status: "PENDING",
        error: null,
        createdAt: crashNow,
        updatedAt: crashNow,
      });

      await env.close();
      mode = "recover_notify";
      restartedEnv = await setupPolicyServer({
        dbPath: tmp.dbPath,
        policy: edgePolicy(),
        decisionTimeoutMs: 500,
        now: () => new Date(nowMs),
      });
      await restartedEnv.router.startupRecovery();

      expect(
        restartedEnv.notifications.some(
          (n) => n.summary === "Recovered trigger notification",
        ),
      ).toBe(true);
      const afterRestartDecs = restartedEnv.store.listDecisionsByTask(taskId!);
      // Already-applied timer-ntf actionKey must be marked duplicate, NOT re-applied!
      expect(
        afterRestartDecs.some(
          (d) =>
            d.triggerId === "trg_dup_action_restart" &&
            d.status === "duplicate",
        ),
      ).toBe(true);
      expect(restartedEnv.store.listPendingTriggers().length).toBe(0);
    } finally {
      if (restartedEnv) {
        await restartedEnv.close();
      } else {
        await env.close();
      }
      tmp.cleanup();
    }
  });

  it("5D. default rule mode with zero DecisionPolicy runs unchanged without triggers or LLM config", async () => {
    const tmp = createTempDbPath("axon-policy-5d-");
    const env = await startTestRouter({ dbPath: tmp.dbPath });
    try {
      const { taskId } = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: {
          service: "billing",
          panicType: "nil pointer",
          topFrame: "bill.go:12",
        },
      });
      expect(env.store.getTask(taskId!)?.status).toBe("OPEN");
      expect(env.store.listPendingTriggers().length).toBe(0);
      expect(env.store.listDecisionsByTask(taskId!).length).toBe(0);
    } finally {
      await env.close();
      tmp.cleanup();
    }
  });
});

describe("budgeted autonomous rework", () => {
  const proposal = (ctx: DecisionPolicyContext, key: string): DecisionProposal => ({
    action: "rework",
    expectedInputVersion: ctx.task.inputVersion,
    idempotencyKey: key,
    reason: "new review feedback",
    reworkInstructions: "Collect independent evidence",
  });

  function workWithBudget(reworkPolicy: NonNullable<ReturnType<WorkPlugin["createInitialPlan"]>["reworkPolicy"]>): WorkPlugin {
    const base = makeDeliveryWorkPlugin(() => false);
    return {
      ...base,
      createInitialPlan(event) {
        return { ...base.createInitialPlan(event), reworkPolicy };
      },
    };
  }

  it("keeps each goal's accepted reworks separate and durable across replay and restart", async () => {
    const db = createTempDbPath("axon-budgeted-rework-");
    let key = "first";
    const policy: DecisionPolicy = {
      name: "review-feedback",
      matches: (ctx) => ctx.trigger.kind === "user_directive",
      decide: (ctx) => proposal(ctx, key),
    };
    const opts = { dbPath: db.dbPath, policy, workPlugin: workWithBudget({ affinity: "none", maxReworks: 1 }) };
    let env = await setupPolicyServer(opts);
    const ask = (id: string) => env.router.appendUserInput(id, { content: "Review feedback", substantive: false });
    try {
      const makeGoal = async (reqId: string) => (await env.router.ingestEvent({
        source: "test", kind: "feature_goal", payload: { reqId },
      })).taskId!;
      const a = await makeGoal("one");
      const b = await makeGoal("two");
      await ask(a);
      await ask(a);
      expect(env.store.listDecisionsByTask(a).map((x) => x.status)).toEqual(["applied", "duplicate"]);
      expect(env.router.describeTaskRework(a).reworkBudget).toMatchObject({ used: 1, remaining: 0 });
      expect(env.router.describeTaskRework(b).reworkBudget).toMatchObject({ used: 0, remaining: 1 });

      await env.close();
      env = await setupPolicyServer(opts);
      key = "different-review";
      await ask(a);
      await ask(b);
      expect(env.store.listDecisionsByTask(a).at(-1)).toMatchObject({
        status: "rejected", reason: "rework_budget_exhausted",
      });
      expect(env.store.listDecisionsByTask(b).at(-1)).toMatchObject({ status: "applied" });
      expect(env.router.describeTaskRework(a).reworkBudget?.used).toBe(1);
    } finally {
      await env.close();
      db.cleanup();
    }
  });

  it("applies one persisted trigger only once even if overlapping evaluations propose different keys", async () => {
    const db = createTempDbPath("axon-rework-concurrent-");
    const releases: (() => void)[] = [];
    const policy: DecisionPolicy = {
      name: "concurrent-review-feedback",
      matches: (ctx) => ctx.trigger.kind === "user_directive",
      async decide(ctx) {
        const key = String(releases.length);
        await new Promise<void>((resolve) => { releases.push(resolve); });
        return { ...proposal(ctx, key), reworkInstructions: `candidate ${key}` };
      },
    };
    const env = await setupPolicyServer({
      dbPath: db.dbPath, policy, decisionTimeoutMs: 2000,
      workPlugin: workWithBudget({ affinity: "none", maxReworks: 2 }),
    });
    try {
      const { taskId } = await env.router.ingestEvent({
        source: "test", kind: "feature_goal", payload: { reqId: "same-trigger" },
      });
      const first = env.router.appendUserInput(taskId!, { content: "Review feedback", substantive: false });
      await waitUntil(() => releases.length === 1, 1000);
      const trigger = env.store.listPendingTriggers().find((candidate) => candidate.taskId === taskId)!;
      const second = env.router["evaluateAndApplyTrigger"](trigger);
      await waitUntil(() => releases.length === 2, 1000);
      releases.forEach((resolve) => resolve());
      await Promise.all([first, second]);
      expect(env.store.listDecisionsByTask(taskId!).filter((decision) => decision.status === "applied")).toHaveLength(1);
      expect(env.router.describeTaskRework(taskId!).reworkBudget).toMatchObject({ used: 1, remaining: 1 });
      expect(JSON.parse(env.store.getTask(taskId!)!.contextJson).reworkHistory).toHaveLength(1);
    } finally {
      releases.forEach((resolve) => resolve());
      await env.close();
      db.cleanup();
    }
  });

  it("does not debit while the current execution outcome is unknown", async () => {
    const db = createTempDbPath("axon-rework-unresolved-");
    const env = await setupPolicyServer({
      dbPath: db.dbPath,
      policy: {
        name: "requires-current-outcome",
        matches: (ctx) => ctx.trigger.kind === "user_directive",
        decide: (ctx) => proposal(ctx, "new-evidence"),
      },
      workPlugin: workWithBudget({ affinity: "none", maxReworks: 2 }),
    });
    try {
      const { taskId } = await env.router.ingestEvent({
        source: "test", kind: "feature_goal", payload: { reqId: "unresolved" },
      });
      const ask = () => env.router.appendUserInput(taskId!, { content: "Review feedback", substantive: false });
      env.store.updateTask(taskId!, { status: "UNKNOWN" });
      await ask();
      expect(env.store.listDecisionsByTask(taskId!).at(-1)).toMatchObject({
        status: "rejected", reason: "rework_execution_unresolved",
      });
      expect(env.router.describeTaskRework(taskId!).reworkBudget?.used).toBe(0);
      // Simulate the store state after reconciliation determines the terminal result.
      env.store.updateTask(taskId!, { status: "VERIFYING" });
      await ask();
      expect(env.store.listDecisionsByTask(taskId!).at(-1)).toMatchObject({ status: "applied" });
      expect(env.router.describeTaskRework(taskId!).reworkBudget?.used).toBe(1);
    } finally {
      await env.close();
      db.cleanup();
    }
  });

  it("rechecks the exclusive deadline after an async decision and does not debit a blocked proposal", async () => {
    const db = createTempDbPath("axon-rework-cutoff-");
    let clock = Date.parse("2026-01-01T00:00:00Z");
    const cutoff = new Date(clock + 1000).toISOString();
    let release: (() => void) | undefined;
    const policy: DecisionPolicy = {
      name: "async-review-feedback",
      matches: (ctx) => ctx.trigger.kind === "user_directive",
      async decide(ctx) {
        expect(ctx.reworkBudget?.blockers).toEqual([]);
        expect(ctx.allowedActions).toContain("rework");
        await new Promise<void>((resolve) => { release = resolve; });
        return proposal(ctx, "after-cutoff");
      },
    };
    const env = await setupPolicyServer({
      dbPath: db.dbPath,
      policy,
      now: () => new Date(clock),
      workPlugin: workWithBudget({ affinity: "none", maxReworks: 2, reworkBefore: cutoff }),
    });
    try {
      const { taskId } = await env.router.ingestEvent({
        source: "test", kind: "feature_goal", payload: { reqId: "clock" },
      });
      const pending = env.router.appendUserInput(taskId!, { content: "Review feedback", substantive: false });
      await waitUntil(() => release !== undefined, 200);
      clock += 1000;
      release!();
      await pending;
      expect(env.store.listDecisionsByTask(taskId!).at(-1)).toMatchObject({
        status: "rejected", reason: "rework_window_closed",
      });
      expect(env.router.describeTaskRework(taskId!).reworkBudget).toMatchObject({
        used: 0, remaining: 2, blockers: ["rework_window_closed"],
      });
    } finally {
      await env.close();
      db.cleanup();
    }
  });
});
