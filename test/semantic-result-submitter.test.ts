import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, expect, it } from "vitest";
import { SimulatedWorkerAdapter } from "../examples/sim-worker/simulated-worker.js";
import {
  HttpWsServer,
  PluginRegistry,
  RouterService,
  SqliteStore,
} from "../src/core/index.js";
import { PanicWorkPlugin } from "../src/plugins/panic/index.js";
import type {
  AttemptResultPayload,
  TaskPacket,
  WorkerToRouterMessage,
} from "../src/protocol/index.js";
import { definePlugin, type NotificationPayload } from "../src/sdk/index.js";
import {
  type AppendInputPayload,
  type AttemptResultSubmitter,
  FileWorkerStateStore,
  InvalidHostProvenanceError,
  type QueryAttemptResult,
  type SemanticHostProvenance,
  type SemanticResultSubmissionOutcome,
  type SemanticResultSubmitOptions,
  type WorkerAdapter,
  WorkerClient,
  type WorkerExecutionCallbacks,
} from "../src/worker-sdk/index.js";
import { createTempDbPath, waitUntil } from "./helpers.js";

/**
 * Adapter #1: Tool-call adapter.
 * Models/remote agents invoke `invokeTool(attemptId, rawToolArgs)` without any
 * protocol fields (`taskId`, `attemptId`, `inputVersion`, `messageId`, `status`).
 */
class ToolCallWorkerAdapter implements WorkerAdapter {
  readonly capabilities = {
    runtime: "tool-call-agent",
    resources: [],
    supportsAppendInput: true,
    supportsQuery: true,
    supportsCancel: true,
    supportsResume: true,
    inputAckGranularity: "processed" as const,
    maxConcurrency: 4,
  };

  readonly submitters = new Map<string, AttemptResultSubmitter>();
  readonly staleHandles: AttemptResultSubmitter[] = [];
  readonly states = new Map<string, "running" | "completed" | "cancelled">();

  async startAttempt(
    packet: TaskPacket,
    callbacks: WorkerExecutionCallbacks,
  ) {
    this.submitters.set(packet.attemptId, callbacks.resultSubmitter);
    this.states.set(packet.attemptId, "running");
    await callbacks.reportStarted(`tool_exec_${packet.attemptId}`);
    return { accepted: true, executionHandle: `tool_exec_${packet.attemptId}` };
  }

  attachAttempt(
    ref: { taskId: string; attemptId: string; executionHandle?: string },
    callbacks: WorkerExecutionCallbacks,
  ) {
    this.submitters.set(ref.attemptId, callbacks.resultSubmitter);
    if (!this.states.has(ref.attemptId)) {
      this.states.set(ref.attemptId, "running");
    }
  }

  async appendInput(payload: AppendInputPayload) {
    if (payload.substantive && payload.resultSubmitter) {
      const prev = this.submitters.get(payload.attemptId);
      if (prev) this.staleHandles.push(prev);
      this.submitters.set(payload.attemptId, payload.resultSubmitter);
    }
    return { stage: "processed" as const, detail: "tool context updated" };
  }

  async queryAttempt(attemptId: string): Promise<QueryAttemptResult> {
    const state = this.states.get(attemptId);
    if (!state) return { found: false, querySupported: true };
    return {
      found: true,
      querySupported: true,
      executionHandle: `tool_exec_${attemptId}`,
      state,
      inputVersion: this.submitters.get(attemptId)?.inputVersion,
    };
  }

  async cancelAttempt(attemptId: string) {
    this.states.set(attemptId, "cancelled");
    return { status: "cancel_confirmed" as const, detail: "tool executor stopped" };
  }

  async invokeSubmitTool(
    attemptId: string,
    rawArgs: unknown,
    options?: SemanticResultSubmitOptions,
  ): Promise<SemanticResultSubmissionOutcome> {
    const submitter = this.submitters.get(attemptId);
    if (!submitter) {
      throw new Error(`No submitter bound for ${attemptId}`);
    }
    const outcome = await submitter.submit(rawArgs, options);
    if (outcome.ok) {
      this.states.set(attemptId, "completed");
    }
    return outcome;
  }
}

/**
 * Adapter #2: Controlled file submission adapter.
 * An external runtime writes pure semantic JSON to a controlled file path and
 * the adapter ingests it via the same SDK `AttemptResultSubmitter`, never
 * constructing `AttemptResultPayload` or `attempt.result` directly.
 */
class ControlledFileWorkerAdapter implements WorkerAdapter {
  readonly capabilities = {
    runtime: "controlled-file-agent",
    resources: [],
    supportsAppendInput: true,
    supportsQuery: true,
    supportsCancel: false,
    supportsResume: true,
    inputAckGranularity: "processed" as const,
    maxConcurrency: 4,
  };

  readonly submitters = new Map<string, AttemptResultSubmitter>();
  readonly inputVersions = new Map<string, number>();
  readonly states = new Map<string, "running" | "completed">();

  constructor(private readonly dropDir: string) {}

  resultFilePath(attemptId: string): string {
    return path.join(this.dropDir, `${attemptId}.semantic.json`);
  }

  async startAttempt(
    packet: TaskPacket,
    callbacks: WorkerExecutionCallbacks,
  ) {
    this.submitters.set(packet.attemptId, callbacks.resultSubmitter);
    this.inputVersions.set(packet.attemptId, callbacks.resultSubmitter.inputVersion);
    this.states.set(packet.attemptId, "running");
    return { accepted: true, executionHandle: `file_exec_${packet.attemptId}` };
  }

  attachAttempt(
    ref: { taskId: string; attemptId: string; executionHandle?: string },
    callbacks: WorkerExecutionCallbacks,
  ) {
    this.submitters.set(ref.attemptId, callbacks.resultSubmitter);
    this.inputVersions.set(ref.attemptId, callbacks.resultSubmitter.inputVersion);
    if (!this.states.has(ref.attemptId)) {
      this.states.set(ref.attemptId, "running");
    }
  }

  async appendInput(payload: AppendInputPayload) {
    if (payload.substantive && payload.resultSubmitter) {
      this.submitters.set(payload.attemptId, payload.resultSubmitter);
      this.inputVersions.set(payload.attemptId, payload.resultSubmitter.inputVersion);
    }
    return { stage: "processed" as const, detail: "controlled file input synced" };
  }

  async queryAttempt(attemptId: string): Promise<QueryAttemptResult> {
    const state = this.states.get(attemptId);
    if (!state) return { found: false, querySupported: true };
    // Intentionally omits `result` — Worker SDK supplies persisted result + resultMessageId
    return {
      found: true,
      querySupported: true,
      executionHandle: `file_exec_${attemptId}`,
      state,
      inputVersion: this.inputVersions.get(attemptId),
    };
  }

  async ingestControlledFile(
    attemptId: string,
    options?: SemanticResultSubmitOptions,
  ): Promise<SemanticResultSubmissionOutcome> {
    const submitter = this.submitters.get(attemptId);
    if (!submitter) {
      throw new Error(`No submitter bound for ${attemptId}`);
    }
    const raw = JSON.parse(
      fs.readFileSync(this.resultFilePath(attemptId), "utf8"),
    ) as unknown;
    const outcome = await submitter.submit(raw, options);
    if (outcome.ok) {
      this.states.set(attemptId, "completed");
    }
    return outcome;
  }
}

async function startHarness(
  dbPath: string,
  allowedWorkers: string[],
  opts?: { enableReworkPolicy?: boolean },
) {
  const store = new SqliteStore(dbPath);
  const plugins = new PluginRegistry();
  const panic = new PanicWorkPlugin();
  const notifications: NotificationPayload[] = [];
  let verifyCalls = 0;

  await plugins.use(
    definePlugin({
      name: "semantic-submitter-fixture",
      register(ctx) {
        ctx.registerWorkPlugin({
          name: panic.name,
          matches: panic.matches.bind(panic),
          deriveGroupKey: panic.deriveGroupKey.bind(panic),
          createInitialPlan: panic.createInitialPlan.bind(panic),
          onEvent: panic.onEvent.bind(panic),
          async verifyResult(vCtx, result, version) {
            verifyCalls++;
            return panic.verifyResult(vCtx, result, version);
          },
        });
        if (opts?.enableReworkPolicy) {
          ctx.registerDecisionPolicy?.({
            name: "rework-on-supplement",
            matches: (dCtx) =>
              dCtx.trigger.kind === "external_event" &&
              dCtx.task.status === "VERIFYING",
            decide(dCtx) {
              return {
                action: "rework",
                reason: "operator requested rework",
                expectedInputVersion: dCtx.task.inputVersion,
                idempotencyKey: `rework:${dCtx.task.taskId}:${dCtx.task.inputVersion}`,
                reworkInstructions: "Investigate deeper",
              };
            },
          });
        }
        ctx.registerNotifier({
          name: "memory",
          async notify(payload) {
            notifications.push(payload);
          },
        });
      },
    }),
  );

  const router = new RouterService({
    store,
    plugins,
    allowedWorkers,
    heartbeatIntervalMs: 60_000,
    heartbeatTimeoutMs: 60_000,
    reconcileTimeoutMs: 60_000,
  });
  const server = new HttpWsServer({
    router,
    host: "127.0.0.1",
    port: 0,
    authToken: "semantic-token",
  });
  const addr = await server.start();

  return {
    store,
    router,
    server,
    addr,
    notifications,
    getVerifyCalls: () => verifyCalls,
    async close() {
      await server.stop();
      store.close();
    },
  };
}

const validSemanticEvidence = [
  {
    id: "ev_1",
    kind: "stack_frame",
    source: "logs/panic.log:12",
    excerpt: "nil pointer dereference at handler.go:12",
  },
  {
    id: "ev_2",
    kind: "code_location",
    source: "src/handler.go:12",
    excerpt: "missing guard on req.User",
  },
];

describe("Attempt-bound semantic result submission (#69)", () => {
  it("supports tool-call and controlled-file adapters sharing the same semantic submitter interface, alongside legacy deliverResult adapters", async () => {
    const tmp = createTempDbPath("axon-sem-adapters-");
    const dropDir = fs.mkdtempSync(path.join(os.tmpdir(), "axon-drop-"));
    const env = await startHarness(tmp.dbPath, ["w-tool", "w-file", "w-legacy"]);

    const toolAdapter = new ToolCallWorkerAdapter();
    const fileAdapter = new ControlledFileWorkerAdapter(dropDir);
    const legacyAdapter = new SimulatedWorkerAdapter({ mode: "controlled" });

    const sentTool: WorkerToRouterMessage[] = [];
    const sentFile: WorkerToRouterMessage[] = [];

    const toolClient = new WorkerClient({
      workerId: "w-tool",
      routerUrl: env.addr.url,
      authToken: "semantic-token",
      adapter: toolAdapter,
      autoReconnect: false,
      hooks: {
        onBeforeSend: (m) => {
          sentTool.push(m);
        },
      },
    });
    const fileClient = new WorkerClient({
      workerId: "w-file",
      routerUrl: env.addr.url,
      authToken: "semantic-token",
      adapter: fileAdapter,
      autoReconnect: false,
      hooks: {
        onBeforeSend: (m) => {
          sentFile.push(m);
        },
      },
    });
    const legacyClient = new WorkerClient({
      workerId: "w-legacy",
      routerUrl: env.addr.url,
      authToken: "semantic-token",
      adapter: legacyAdapter,
      autoReconnect: false,
    });

    try {
      await toolClient.connect();
      const t1 = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "svc-tool", panicType: "panic", topFrame: "t.go:1" },
      });
      await waitUntil(() => env.store.getTask(t1.taskId!)?.status === "RUNNING", 5000);
      const a1 = env.store.getTask(t1.taskId!)!.activeAttemptId!;

      const toolOutcome = await toolAdapter.invokeSubmitTool(a1, {
        conclusion: "Tool executor found nil pointer in svc-tool",
        evidence: validSemanticEvidence,
        suggestion: {
          kind: "ready_for_verification",
          summary: "Evidence verified in local checkout",
          confidence: "high",
        },
      });
      expect(toolOutcome.ok).toBe(true);
      if (toolOutcome.ok) {
        expect(toolOutcome.status).toBe("accepted");
        expect(toolOutcome.taskId).toBe(t1.taskId);
        expect(toolOutcome.attemptId).toBe(a1);
        expect(toolOutcome.inputVersion).toBe(1);
        expect(toolOutcome.payload.metadata).toEqual({
          semanticSuggestion: {
            kind: "ready_for_verification",
            summary: "Evidence verified in local checkout",
            confidence: "high",
          },
        });
      }
      await waitUntil(() => env.store.getTask(t1.taskId!)?.status === "COMPLETED", 5000);
      const wire1 = sentTool.find((m) => m.type === "attempt.result");
      expect(wire1).toMatchObject({
        type: "attempt.result",
        taskId: t1.taskId,
        attemptId: a1,
        inputVersion: 1,
      });

      await toolClient.stop();
      await fileClient.connect();

      const t2 = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "svc-file", panicType: "panic", topFrame: "f.go:2" },
      });
      await waitUntil(() => env.store.getTask(t2.taskId!)?.status === "RUNNING", 5000);
      const a2 = env.store.getTask(t2.taskId!)!.activeAttemptId!;

      fs.writeFileSync(
        fileAdapter.resultFilePath(a2),
        JSON.stringify({
          conclusion: "File executor identified nil deref in svc-file",
          evidence: validSemanticEvidence,
          artifacts: [
            {
              id: "art_file_1",
              kind: "diagnosis_report",
              uri: "file:///tmp/file-diag.json",
            },
          ],
          suggestion: {
            kind: "needs_followup",
            nextSteps: ["Add nil guard"],
          },
        }),
        "utf8",
      );
      const fileOutcome = await fileAdapter.ingestControlledFile(a2);
      expect(fileOutcome.ok).toBe(true);
      if (fileOutcome.ok) {
        expect(fileOutcome.status).toBe("accepted");
        expect(fileOutcome.taskId).toBe(t2.taskId);
        expect(fileOutcome.attemptId).toBe(a2);
        expect(fileOutcome.inputVersion).toBe(1);
      }
      await waitUntil(() => env.store.getTask(t2.taskId!)?.status === "COMPLETED", 5000);
      const wire2 = sentFile.find((m) => m.type === "attempt.result");
      expect(wire2).toMatchObject({
        type: "attempt.result",
        taskId: t2.taskId,
        attemptId: a2,
        inputVersion: 1,
      });

      // Legacy deliverResult adapter still works untouched
      await fileClient.stop();
      await legacyClient.connect();
      const t3 = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "svc-legacy", panicType: "panic", topFrame: "l.go:3" },
      });
      await waitUntil(() => env.store.getTask(t3.taskId!)?.status === "RUNNING", 5000);
      const a3 = env.store.getTask(t3.taskId!)!.activeAttemptId!;
      await legacyAdapter.finishAttempt(a3, { conclusion: "Legacy diagnosis" });
      await waitUntil(() => env.store.getTask(t3.taskId!)?.status === "COMPLETED", 5000);
    } finally {
      await toolClient.stop();
      await fileClient.stop();
      await legacyClient.stop();
      await env.close();
      fs.rmSync(dropDir, { recursive: true, force: true });
      tmp.cleanup();
    }
  });

  it("returns structured validation errors without emitting attempt.result, allows executor self-correction, and keeps suggestions advisory-only", async () => {
    const tmp = createTempDbPath("axon-sem-validation-");
    const env = await startHarness(tmp.dbPath, ["w-val"]);
    const adapter = new ToolCallWorkerAdapter();
    const sentResults: WorkerToRouterMessage[] = [];
    let persistedOutbox: WorkerToRouterMessage[] = [];
    const client = new WorkerClient({
      workerId: "w-val",
      routerUrl: env.addr.url,
      authToken: "semantic-token",
      adapter,
      autoReconnect: false,
      stateStore: {
        load: () => null,
        save: (s) => {
          persistedOutbox = s.outbox;
        },
      },
      hooks: {
        onBeforeSend: (m) => {
          if (m.type === "attempt.result") sentResults.push(m);
        },
      },
    });

    try {
      await client.connect();
      const t1 = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "svc-val", panicType: "panic", topFrame: "v.go:10" },
      });
      await waitUntil(() => env.store.getTask(t1.taskId!)?.status === "RUNNING", 5000);
      const a1 = env.store.getTask(t1.taskId!)!.activeAttemptId!;

      // Invalid: forbidden protocol/terminal fields + blank conclusion + bad evidence item
      const badOutcome = await adapter.invokeSubmitTool(a1, {
        taskId: "forged-task",
        attemptId: "forged-attempt",
        inputVersion: 99,
        messageId: "forged-msg",
        status: "COMPLETED",
        conclusion: "   ",
        evidence: [{ id: "e1", kind: "stack_frame", source: "", excerpt: "x" }],
      });
      expect(badOutcome.ok).toBe(false);
      if (!badOutcome.ok && badOutcome.status === "validation_error") {
        const issueCodes = new Map(
          badOutcome.issues.map((i) => [i.path.join("."), i.code]),
        );
        expect(issueCodes.get("taskId")).toBe("forbidden_protocol_field");
        expect(issueCodes.get("attemptId")).toBe("forbidden_protocol_field");
        expect(issueCodes.get("inputVersion")).toBe("forbidden_protocol_field");
        expect(issueCodes.get("messageId")).toBe("forbidden_protocol_field");
        expect(issueCodes.get("status")).toBe("forbidden_protocol_field");
        expect(badOutcome.issues.some((i) => i.path[0] === "conclusion")).toBe(true);
        expect(badOutcome.issues.some((i) => i.path[0] === "evidence")).toBe(true);
      } else {
        expect.unreachable("expected validation_error");
      }

      // No attempt.result generated or queued; Router verifier not called
      expect(sentResults).toHaveLength(0);
      expect(persistedOutbox.some((m) => m.type === "attempt.result")).toBe(false);
      expect(env.getVerifyCalls()).toBe(0);
      expect(env.store.getAttempt(a1)!.status).toBe("RUNNING");

      // Non-object input also fails cleanly
      const scalarOutcome = await adapter.invokeSubmitTool(a1, "not-an-object");
      expect(scalarOutcome).toMatchObject({ ok: false, status: "validation_error" });
      expect(sentResults).toHaveLength(0);

      // Advisory-only check: executor claims ready_for_verification with high confidence,
      // but omits required code_location evidence -> SDK forwards, Router still rejects!
      const t2 = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "svc-adv", panicType: "panic", topFrame: "adv.go:4" },
      });
      await waitUntil(() => env.store.getTask(t2.taskId!)?.status === "RUNNING", 5000);
      const a2 = env.store.getTask(t2.taskId!)!.activeAttemptId!;

      const advisoryOutcome = await adapter.invokeSubmitTool(a2, {
        conclusion: "All done!",
        evidence: [validSemanticEvidence[0]], // missing code_location
        suggestion: {
          kind: "ready_for_verification",
          confidence: "high",
          summary: "Definitely finished",
        },
      });
      expect(advisoryOutcome).toMatchObject({ ok: true, status: "accepted" });
      await waitUntil(() => env.store.getAttempt(a2)!.verificationJson !== null, 5000);
      expect(env.store.getTask(t2.taskId!)!.status).not.toBe("COMPLETED");
      expect(JSON.parse(env.store.getAttempt(a2)!.verificationJson!).status).toBe("rejected");

      // Self-correction on a1 after earlier validation_error succeeds cleanly
      const fixedOutcome = await adapter.invokeSubmitTool(a1, {
        conclusion: "Corrected root cause analysis for svc-val",
        evidence: validSemanticEvidence,
      });
      expect(fixedOutcome).toMatchObject({ ok: true, status: "accepted", inputVersion: 1 });
      await waitUntil(() => env.store.getTask(t1.taskId!)?.status === "COMPLETED", 5000);
    } finally {
      await client.stop();
      await env.close();
      tmp.cleanup();
    }
  });

  it("enforces idempotent retries, conflict rejection, and stale/cancelled/superseded rejections", async () => {
    const tmp = createTempDbPath("axon-sem-lifecycle-");
    const env = await startHarness(tmp.dbPath, ["w-life"], {
      enableReworkPolicy: true,
    });
    const adapter = new ToolCallWorkerAdapter();
    const sentMessages: WorkerToRouterMessage[] = [];
    let dropAttemptResults = false;

    const client = new WorkerClient({
      workerId: "w-life",
      routerUrl: env.addr.url,
      authToken: "semantic-token",
      adapter,
      autoReconnect: false,
      hooks: {
        onBeforeSend: (m) => {
          sentMessages.push(m);
          if (dropAttemptResults && m.type === "attempt.result") {
            return false;
          }
          return true;
        },
      },
    });

    try {
      await client.connect();

      // 1. Idempotent retry & conflict (both before ACK and after ACK)
      dropAttemptResults = true;
      const t1 = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "svc-idem", panicType: "panic", topFrame: "i.go:1" },
      });
      await waitUntil(() => env.store.getTask(t1.taskId!)?.status === "RUNNING", 5000);
      const a1 = env.store.getTask(t1.taskId!)!.activeAttemptId!;

      const first = await adapter.invokeSubmitTool(a1, {
        conclusion: "Confirmed nil deref",
        evidence: validSemanticEvidence,
        suggestion: { kind: "ready_for_verification", confidence: "high" },
      });
      expect(first.ok).toBe(true);
      if (!first.ok) throw new Error("expected accepted");
      expect(first.status).toBe("accepted");
      const firstId = first.resultMessageId;

      // Retry before ACK with defaulted empty arrays & reordered keys -> duplicate, same ID
      const retryBeforeAck = await adapter.invokeSubmitTool(a1, {
        unresolved: [],
        artifacts: [],
        suggestion: { confidence: "high", kind: "ready_for_verification" },
        evidence: validSemanticEvidence,
        conclusion: "Confirmed nil deref",
      });
      expect(retryBeforeAck).toMatchObject({
        ok: true,
        status: "duplicate",
        resultMessageId: firstId,
      });

      // Conflicting semantic payload before ACK -> conflict
      const conflictBeforeAck = await adapter.invokeSubmitTool(a1, {
        conclusion: "Different conclusion",
        evidence: validSemanticEvidence,
      });
      expect(conflictBeforeAck).toMatchObject({
        ok: false,
        status: "conflict",
        existingResultMessageId: firstId,
      });

      // Deliver and ACK original message
      dropAttemptResults = false;
      await client.disconnect({ disableAutoReconnect: true });
      await client.connect();
      await waitUntil(() => env.store.getTask(t1.taskId!)?.status === "COMPLETED", 5000);
      const verifiesAfterT1 = env.getVerifyCalls();

      // Retry and conflict AFTER ACK
      const retryAfterAck = await adapter.invokeSubmitTool(a1, {
        conclusion: "Confirmed nil deref",
        evidence: validSemanticEvidence,
        suggestion: { kind: "ready_for_verification", confidence: "high" },
      });
      expect(retryAfterAck).toMatchObject({
        ok: true,
        status: "duplicate",
        resultMessageId: firstId,
      });

      const conflictAfterAck = await adapter.invokeSubmitTool(a1, {
        conclusion: "Mutated after ACK",
        evidence: validSemanticEvidence,
      });
      expect(conflictAfterAck).toMatchObject({
        ok: false,
        status: "conflict",
        existingResultMessageId: firstId,
      });
      expect(env.getVerifyCalls()).toBe(verifiesAfterT1);

      // 2. Stale inputVersion: v1 handle rejected after v2 append_input, v2 handle accepted
      const t2 = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "svc-ver", panicType: "panic", topFrame: "v.go:2" },
      });
      await waitUntil(() => env.store.getTask(t2.taskId!)?.status === "RUNNING", 5000);
      const a2 = env.store.getTask(t2.taskId!)!.activeAttemptId!;

      const appendRes = await env.router.appendUserInput(t2.taskId!, {
        content: "Repro happens only with empty tenant header",
        substantive: true,
      });
      expect(appendRes.inputVersion).toBe(2);
      await waitUntil(() => adapter.submitters.get(a2)?.inputVersion === 2, 5000);

      const oldV1Handle = adapter.staleHandles.at(-1)!;
      expect(oldV1Handle.inputVersion).toBe(1);
      const sentBeforeStale = sentMessages.filter((m) => m.type === "attempt.result").length;
      const staleV1Outcome = await oldV1Handle.submit({
        conclusion: "Stale v1 conclusion",
        evidence: validSemanticEvidence,
      });
      expect(staleV1Outcome).toMatchObject({
        ok: false,
        status: "stale",
        reason: "input_version_superseded",
        inputVersion: 1,
      });
      expect(sentMessages.filter((m) => m.type === "attempt.result").length).toBe(sentBeforeStale);

      const v2Outcome = await adapter.invokeSubmitTool(a2, {
        conclusion: "Updated v2 diagnosis with tenant header guard",
        evidence: validSemanticEvidence,
      });
      expect(v2Outcome).toMatchObject({
        ok: true,
        status: "accepted",
        inputVersion: 2,
      });
      await waitUntil(() => env.store.getTask(t2.taskId!)?.status === "COMPLETED", 5000);

      // 3. Cancelled Attempt rejection
      const t3 = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "svc-cancel", panicType: "panic", topFrame: "c.go:3" },
      });
      await waitUntil(() => env.store.getTask(t3.taskId!)?.status === "RUNNING", 5000);
      const a3 = env.store.getTask(t3.taskId!)!.activeAttemptId!;
      env.router.requestCancel(t3.taskId!, "no longer needed");
      await waitUntil(() => env.store.getTask(t3.taskId!)?.status === "CANCELLED", 5000);

      const sentBeforeCancelSubmit = sentMessages.filter((m) => m.type === "attempt.result").length;
      const cancelledOutcome = await adapter.invokeSubmitTool(a3, {
        conclusion: "Late result after cancel",
        evidence: validSemanticEvidence,
      });
      expect(cancelledOutcome).toMatchObject({
        ok: false,
        status: "stale",
        reason: "attempt_cancelled",
      });
      expect(sentMessages.filter((m) => m.type === "attempt.result").length).toBe(
        sentBeforeCancelSubmit,
      );

      // 4. Superseded Attempt rejection after rework creates Attempt #2
      const t4 = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "svc-sup", panicType: "panic", topFrame: "s.go:4" },
      });
      await waitUntil(() => env.store.getTask(t4.taskId!)?.status === "RUNNING", 5000);
      const a4First = env.store.getTask(t4.taskId!)!.activeAttemptId!;

      // Submit incomplete result -> VERIFYING (needs_review), then supplement triggers rework -> Attempt #2
      await adapter.invokeSubmitTool(a4First, {
        conclusion: "Initial finding with open question",
        evidence: validSemanticEvidence,
        unresolved: ["Need memory profile"],
      });
      await waitUntil(() => env.store.getTask(t4.taskId!)?.status === "VERIFYING", 5000);

      await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_supplement",
        payload: {
          service: "svc-sup",
          panicType: "panic",
          topFrame: "s.go:4",
          message: "Attached heap profile, please rework",
          substantive: true,
        },
      });
      await waitUntil(() => {
        const task = env.store.getTask(t4.taskId!);
        return task?.status === "RUNNING" && task.activeAttemptId !== a4First;
      }, 5000);
      const a4Second = env.store.getTask(t4.taskId!)!.activeAttemptId!;
      expect(a4Second).not.toBe(a4First);

      // Old Attempt #1 handle (even if somehow re-invoked) is marked superseded
      const supersededOutcome = await adapter.invokeSubmitTool(a4First, {
        conclusion: "Late retry on old attempt",
        evidence: validSemanticEvidence,
      });
      expect(supersededOutcome).toMatchObject({
        ok: false,
        status: "stale",
        reason: "attempt_superseded",
      });

      // Attempt #2 handle succeeds
      const secondAttemptOutcome = await adapter.invokeSubmitTool(a4Second, {
        conclusion: "Complete root cause on rework attempt",
        evidence: validSemanticEvidence,
      });
      expect(secondAttemptOutcome).toMatchObject({
        ok: true,
        status: "accepted",
        attemptId: a4Second,
      });
      await waitUntil(() => env.store.getTask(t4.taskId!)?.status === "COMPLETED", 5000);
    } finally {
      await client.stop();
      await env.close();
      tmp.cleanup();
    }
  });

  it("preserves result identity, prevents duplicate verification across worker restart and query recovery, and rebinds attachAttempt on running recovery", async () => {
    const tmp = createTempDbPath("axon-sem-restart-");
    const dropDir = fs.mkdtempSync(path.join(os.tmpdir(), "axon-drop-restart-"));
    const stateFile = path.join(dropDir, "worker-state.json");
    const env = await startHarness(tmp.dbPath, ["w-restart"]);

    const adapter1 = new ControlledFileWorkerAdapter(dropDir);
    let dropOutboundResult = true;
    const client1 = new WorkerClient({
      workerId: "w-restart",
      routerUrl: env.addr.url,
      authToken: "semantic-token",
      adapter: adapter1,
      stateStore: new FileWorkerStateStore(stateFile),
      autoReconnect: false,
      hooks: {
        onBeforeSend: (m) => {
          if (dropOutboundResult && m.type === "attempt.result") return false;
          return true;
        },
      },
    });

    let client2: WorkerClient | null = null;
    try {
      await client1.connect();

      // Task A: submitted before restart, wire attempt.result dropped -> outbox persists on disk
      const tA = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "svc-ra", panicType: "panic", topFrame: "ra.go:1" },
      });
      await waitUntil(() => env.store.getTask(tA.taskId!)?.status === "RUNNING", 5000);
      const aA = env.store.getTask(tA.taskId!)!.activeAttemptId!;

      const semanticA = {
        conclusion: "Recovered after worker restart",
        evidence: validSemanticEvidence,
        suggestion: { kind: "ready_for_verification" as const, confidence: "high" as const },
      };
      fs.writeFileSync(filePathFor(dropDir, aA), JSON.stringify(semanticA), "utf8");
      const subA = await adapter1.ingestControlledFile(aA);
      expect(subA.ok).toBe(true);
      if (!subA.ok) throw new Error("expected accepted");
      const originalResultId = subA.resultMessageId;
      expect(env.store.getAttempt(aA)!.resultJson).toBeNull();

      // Task B: receives v1 -> v2 substantive input while still running, then worker process restarts
      const tB = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "svc-rb", panicType: "panic", topFrame: "rb.go:2" },
      });
      await waitUntil(() => env.store.getTask(tB.taskId!)?.status === "RUNNING", 5000);
      const aB = env.store.getTask(tB.taskId!)!.activeAttemptId!;
      await env.router.appendUserInput(tB.taskId!, {
        content: "Use staging shard logs",
        substantive: true,
      });
      await waitUntil(() => adapter1.submitters.get(aB)?.inputVersion === 2, 5000);

      // Simulate worker crash / restart (fresh adapter2 has empty in-memory maps)
      await client1.stop();
      env.router.onWorkerDisconnect("w-restart");

      const adapter2 = new ControlledFileWorkerAdapter(dropDir);
      // Simulate external process still knowing running execution for aB at v2, and completed for aA
      adapter2.states.set(aA, "completed");
      adapter2.inputVersions.set(aA, 1);
      adapter2.states.set(aB, "running");
      adapter2.inputVersions.set(aB, 2);

      const sent2: WorkerToRouterMessage[] = [];
      client2 = new WorkerClient({
        workerId: "w-restart",
        routerUrl: env.addr.url,
        authToken: "semantic-token",
        adapter: adapter2,
        stateStore: new FileWorkerStateStore(stateFile),
        autoReconnect: false,
        hooks: {
          onBeforeSend: (m) => {
            sent2.push(m);
            return true;
          },
        },
      });
      await client2.connect();

      // Task A recovers via query_response referencing originalResultId and completes ONCE
      await waitUntil(() => env.store.getTask(tA.taskId!)?.status === "COMPLETED", 5000);
      const qResA = sent2.find(
        (m): m is Extract<WorkerToRouterMessage, { type: "attempt.query_response" }> =>
          m.type === "attempt.query_response" && m.attemptId === aA,
      );
      expect(qResA).toBeDefined();
      expect(qResA!.resultMessageId).toBe(originalResultId);
      expect(qResA!.result?.conclusion).toBe("Recovered after worker restart");

      const verifiesBeforeReplay = env.getVerifyCalls();
      const notesBeforeReplay = env.notifications.length;
      const decisionsBeforeReplay = env.store.listDecisionsByTask(tA.taskId!).length;

      // Retrying semantic submission on restarted client2 reuses original identity & does not re-verify
      const postRestartSubmitter = client2.getAttemptResultSubmitter(aA)!;
      expect(postRestartSubmitter).toBeDefined();
      const dupAfterRestart = await postRestartSubmitter.submit(semanticA);
      expect(dupAfterRestart).toMatchObject({
        ok: true,
        status: "duplicate",
        resultMessageId: originalResultId,
      });
      const conflictAfterRestart = await postRestartSubmitter.submit({
        conclusion: "Conflicting post-restart payload",
        evidence: validSemanticEvidence,
      });
      expect(conflictAfterRestart).toMatchObject({
        ok: false,
        status: "conflict",
        existingResultMessageId: originalResultId,
      });

      expect(env.getVerifyCalls()).toBe(verifiesBeforeReplay);
      expect(env.notifications.length).toBe(notesBeforeReplay);
      expect(env.store.listDecisionsByTask(tA.taskId!)).toHaveLength(decisionsBeforeReplay);

      // Outbox for Task A is drained cleanly
      await waitUntil(
        () =>
          new FileWorkerStateStore(stateFile)
            .load()!
            .outbox.every((m) => m.attemptId !== aA),
        5000,
      );

      // Task B re-attached with inputVersion=2 submitter and completes cleanly
      await waitUntil(() => adapter2.submitters.get(aB)?.inputVersion === 2, 5000);
      fs.writeFileSync(
        filePathFor(dropDir, aB),
        JSON.stringify({
          conclusion: "Task B completed after restart at v2",
          evidence: validSemanticEvidence,
        }),
        "utf8",
      );
      const subB = await adapter2.ingestControlledFile(aB);
      expect(subB).toMatchObject({
        ok: true,
        status: "accepted",
        inputVersion: 2,
      });
      await waitUntil(() => env.store.getTask(tB.taskId!)?.status === "COMPLETED", 5000);
    } finally {
      await client2?.stop();
      await client1.stop();
      await env.close();
      fs.rmSync(dropDir, { recursive: true, force: true });
      tmp.cleanup();
    }
  });

  it("rejects stale v1 handle after substantive append_input even when supportsAppendInput is false, and supports synchronous submit inside startAttempt", async () => {
    const tmp = createTempDbPath("axon-sem-edge-");
    const env = await startHarness(tmp.dbPath, ["w-noappend", "w-sync"]);

    const noAppendSubmitters = new Map<string, AttemptResultSubmitter>();
    const noAppendClient = new WorkerClient({
      workerId: "w-noappend",
      routerUrl: env.addr.url,
      authToken: "semantic-token",
      autoReconnect: false,
      adapter: {
        capabilities: {
          runtime: "no-append-agent",
          resources: [],
          supportsAppendInput: false,
          supportsQuery: false,
          supportsCancel: false,
          supportsResume: false,
          inputAckGranularity: "received",
          maxConcurrency: 2,
        },
        async startAttempt(packet, callbacks) {
          noAppendSubmitters.set(packet.attemptId, callbacks.resultSubmitter);
          return { accepted: true, executionHandle: `na_${packet.attemptId}` };
        },
      },
    });

    const syncOutcomes: SemanticResultSubmissionOutcome[] = [];
    const syncClient = new WorkerClient({
      workerId: "w-sync",
      routerUrl: env.addr.url,
      authToken: "semantic-token",
      autoReconnect: false,
      adapter: {
        capabilities: {
          runtime: "sync-submit-agent",
          resources: [],
          supportsAppendInput: false,
          supportsQuery: false,
          supportsCancel: false,
          supportsResume: false,
          inputAckGranularity: "processed",
          maxConcurrency: 2,
        },
        async startAttempt(_packet, callbacks) {
          // Submitting synchronously inside startAttempt must not deadlock
          const outcome = await callbacks.resultSubmitter.submit({
            conclusion: "Immediate diagnosis inside startAttempt",
            evidence: validSemanticEvidence,
          });
          syncOutcomes.push(outcome);
          return { accepted: true, executionHandle: "sync_1" };
        },
      },
    });

    try {
      await noAppendClient.connect();
      const t1 = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "svc-na", panicType: "panic", topFrame: "na.go:1" },
      });
      await waitUntil(() => env.store.getTask(t1.taskId!)?.status === "RUNNING", 5000);
      const a1 = env.store.getTask(t1.taskId!)!.activeAttemptId!;
      await waitUntil(() => noAppendSubmitters.has(a1), 5000);

      const appendOut = await env.router.appendUserInput(t1.taskId!, {
        content: "New context bumped to v2",
        substantive: true,
      });
      expect(appendOut.delivered).toBe(false);
      expect(appendOut.stage).toBe("unsupported");

      // When supportsAppendInput is false, Router did not dispatch append_input;
      // Worker still submits bound to v1, and Router classifies it as stale (not COMPLETED).
      const v1Res = await noAppendSubmitters.get(a1)!.submit({
        conclusion: "v1 result on non-append worker",
        evidence: validSemanticEvidence,
      });
      expect(v1Res).toMatchObject({
        ok: true,
        status: "accepted",
        inputVersion: 1,
      });
      await waitUntil(() => env.store.getAttempt(a1)?.verificationJson !== null, 5000);
      expect(env.store.getTask(t1.taskId!)!.status).toBe("VERIFYING");
      expect(JSON.parse(env.store.getAttempt(a1)!.verificationJson!).status).toBe("stale");

      // If an adapter rejects an append_input at runtime (e.g. stage: "rejected"),
      // the older v1 handle is still marked stale because latestKnownInputVersion advanced.
      await noAppendClient.stop();
      await syncClient.connect();

      const t2 = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "svc-sync", panicType: "panic", topFrame: "sy.go:1" },
      });
      await waitUntil(() => env.store.getTask(t2.taskId!)?.status === "COMPLETED", 5000);
      expect(syncOutcomes).toHaveLength(1);
      expect(syncOutcomes[0]).toMatchObject({
        ok: true,
        status: "accepted",
        inputVersion: 1,
      });
    } finally {
      await syncClient.stop();
      await noAppendClient.stop();
      await env.close();
      tmp.cleanup();
    }
  });
});

describe("Trusted host provenance channel for semantic submission (#72)", () => {
  it("persists adapter-observed host provenance separately from executor input across two adapters, rejects executor metadata/provenance and reserved/sensitive provenance fields, and preserves SDK suggestions", async () => {
    const tmp = createTempDbPath("axon-sem-prov-");
    const dropDir = fs.mkdtempSync(path.join(os.tmpdir(), "axon-drop-prov-"));
    const env = await startHarness(tmp.dbPath, ["w-tool-prov", "w-file-prov"]);

    const toolAdapter = new ToolCallWorkerAdapter();
    const fileAdapter = new ControlledFileWorkerAdapter(dropDir);
    const sentTool: WorkerToRouterMessage[] = [];
    const sentFile: WorkerToRouterMessage[] = [];

    const toolClient = new WorkerClient({
      workerId: "w-tool-prov",
      routerUrl: env.addr.url,
      authToken: "semantic-token",
      adapter: toolAdapter,
      autoReconnect: false,
      hooks: {
        onBeforeSend: (m) => {
          sentTool.push(m);
        },
      },
    });
    const fileClient = new WorkerClient({
      workerId: "w-file-prov",
      routerUrl: env.addr.url,
      authToken: "semantic-token",
      adapter: fileAdapter,
      autoReconnect: false,
      hooks: {
        onBeforeSend: (m) => {
          sentFile.push(m);
        },
      },
    });

    const provenanceA: SemanticHostProvenance = {
      sourceRef: "host://ci/run-A",
      engine: "codex-cli",
      externalJobId: "job-A-101",
      runtimeTags: ["isolated", "readonly"],
    };
    const provenanceFile: SemanticHostProvenance = {
      sourceRef: "host://sandbox/file-drop-1",
      engine: "flower-runtime",
      workspaceId: "ws-42",
    };

    try {
      // 1. ToolCallWorkerAdapter: executor tries to smuggle provenance in metadata/provenance -> validation_error
      await toolClient.connect();
      const t1 = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "svc-prov-1", panicType: "panic", topFrame: "p1.go:1" },
      });
      await waitUntil(() => env.store.getTask(t1.taskId!)?.status === "RUNNING", 5000);
      const a1 = env.store.getTask(t1.taskId!)!.activeAttemptId!;

      const smuggleMeta = await toolAdapter.invokeSubmitTool(
        a1,
        {
          conclusion: "Executor attempted to supply metadata",
          evidence: validSemanticEvidence,
          metadata: { sourceRef: "forged" },
        },
        { provenance: provenanceA },
      );
      expect(smuggleMeta).toMatchObject({
        ok: false,
        status: "validation_error",
      });
      if (!smuggleMeta.ok && smuggleMeta.status === "validation_error") {
        expect(smuggleMeta.issues.some((i) => i.path.join(".") === "metadata" && i.code === "forbidden_protocol_field")).toBe(true);
      }

      const smuggleProv = await toolAdapter.invokeSubmitTool(a1, {
        conclusion: "Executor attempted to supply provenance",
        evidence: validSemanticEvidence,
        provenance: { sourceRef: "forged" },
      });
      expect(smuggleProv).toMatchObject({ ok: false, status: "validation_error" });

      // 2. Reserved & sensitive field collisions on trusted provenance channel are rejected cleanly
      const reservedCollision = await toolAdapter.invokeSubmitTool(
        a1,
        {
          conclusion: "Valid executor conclusion",
          evidence: validSemanticEvidence,
        },
        {
          provenance: {
            sourceRef: "host://ci/run-A",
            semanticSuggestion: { kind: "ready_for_verification" },
            taskId: "evil-task",
            inputVersion: 99,
          } as unknown as SemanticHostProvenance,
        },
      );
      expect(reservedCollision).toMatchObject({ ok: false, status: "validation_error" });
      if (!reservedCollision.ok && reservedCollision.status === "validation_error") {
        const byPath = new Map(reservedCollision.issues.map((i) => [i.path.join("."), i.code]));
        expect(byPath.get("provenance.semanticSuggestion")).toBe("reserved_provenance_field");
        expect(byPath.get("provenance.taskId")).toBe("reserved_provenance_field");
        expect(byPath.get("provenance.inputVersion")).toBe("reserved_provenance_field");
      }

      const sensitiveCollision = await toolAdapter.invokeSubmitTool(
        a1,
        { conclusion: "Valid executor conclusion", evidence: validSemanticEvidence },
        { provenance: { sourceRef: "A", apiKey: "sk-secret-123" } },
      );
      expect(sensitiveCollision).toMatchObject({ ok: false, status: "validation_error" });
      if (!sensitiveCollision.ok && sensitiveCollision.status === "validation_error") {
        expect(sensitiveCollision.issues[0].code).toBe("sensitive_provenance_field");
      }

      // Eager handle creation rejects reserved/sensitive provenance immediately
      expect(() =>
        toolClient.getAttemptResultSubmitter(a1, {
          provenance: { status: "COMPLETED" } as unknown as SemanticHostProvenance,
        }),
      ).toThrow(InvalidHostProvenanceError);
      expect(() =>
        toolAdapter.submitters.get(a1)!.withProvenance({
          authToken: "secret",
        }),
      ).toThrow(InvalidHostProvenanceError);

      // Nothing leaked to Router yet
      expect(sentTool.some((m) => m.type === "attempt.result")).toBe(false);

      // 3. Trusted handle bound via withProvenance(A) + executor semantic suggestion coexist without collision
      const boundA = toolAdapter.submitters.get(a1)!.withProvenance(provenanceA);
      expect(boundA.hostProvenance).toEqual(provenanceA);
      // Attempting to re-bind a different provenance onto an already-bound handle fails
      expect(() => boundA.withProvenance({ sourceRef: "B", engine: "other" })).toThrow(
        InvalidHostProvenanceError,
      );
      const mismatchOnBound = await boundA.submit(
        { conclusion: "Valid", evidence: validSemanticEvidence },
        { provenance: { sourceRef: "B", engine: "other" } },
      );
      expect(mismatchOnBound).toMatchObject({ ok: false, status: "validation_error" });

      const acceptedTool = await boundA.submit({
        conclusion: "Confirmed nil deref in svc-prov-1",
        evidence: validSemanticEvidence,
        suggestion: {
          kind: "ready_for_verification",
          confidence: "high",
          summary: "All checks green",
        },
      });
      expect(acceptedTool.ok).toBe(true);
      if (acceptedTool.ok) {
        expect(acceptedTool.status).toBe("accepted");
        expect(acceptedTool.payload.metadata).toEqual({
          semanticSuggestion: {
            kind: "ready_for_verification",
            confidence: "high",
            summary: "All checks green",
          },
          hostProvenance: provenanceA,
        });
      }
      await waitUntil(() => env.store.getTask(t1.taskId!)?.status === "COMPLETED", 5000);
      const storedAttempt1 = env.store.getAttempt(a1)!;
      expect(JSON.parse(storedAttempt1.resultJson!).metadata).toEqual({
        semanticSuggestion: {
          kind: "ready_for_verification",
          confidence: "high",
          summary: "All checks green",
        },
        hostProvenance: provenanceA,
      });

      // 4. ControlledFileWorkerAdapter submits via submit(..., { provenance: provenanceFile })
      await toolClient.stop();
      await fileClient.connect();

      const t2 = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "svc-prov-2", panicType: "panic", topFrame: "p2.go:2" },
      });
      await waitUntil(() => env.store.getTask(t2.taskId!)?.status === "RUNNING", 5000);
      const a2 = env.store.getTask(t2.taskId!)!.activeAttemptId!;
      fs.writeFileSync(
        filePathFor(dropDir, a2),
        JSON.stringify({
          conclusion: "Confirmed bug via controlled file",
          evidence: validSemanticEvidence,
        }),
        "utf8",
      );
      const acceptedFile = await fileAdapter.ingestControlledFile(a2, {
        provenance: provenanceFile,
      });
      expect(acceptedFile).toMatchObject({
        ok: true,
        status: "accepted",
      });
      await waitUntil(() => env.store.getTask(t2.taskId!)?.status === "COMPLETED", 5000);
      const wireFile = sentFile.find((m) => m.type === "attempt.result");
      expect(wireFile?.type === "attempt.result" ? wireFile.metadata : undefined).toEqual({
        hostProvenance: provenanceFile,
      });
    } finally {
      await toolClient.stop();
      await fileClient.stop();
      await env.close();
      fs.rmSync(dropDir, { recursive: true, force: true });
      tmp.cleanup();
    }
  });

  it("enforces provenance consistency across duplicate replay, provenance conflict, and worker restart + query recovery", async () => {
    const tmp = createTempDbPath("axon-sem-prov-restart-");
    const dropDir = fs.mkdtempSync(path.join(os.tmpdir(), "axon-drop-prov-restart-"));
    const stateFile = path.join(dropDir, "worker-state.json");
    const env = await startHarness(tmp.dbPath, ["w-prov-restart"]);

    const provenanceA: SemanticHostProvenance = {
      sourceRef: "A",
      engine: "codex-v2",
      host: "worker-node-1",
    };
    const provenanceB: SemanticHostProvenance = {
      sourceRef: "B",
      engine: "codex-v2",
      host: "worker-node-2",
    };

    const adapter1 = new ControlledFileWorkerAdapter(dropDir);
    let dropOutboundResult = true;
    const client1 = new WorkerClient({
      workerId: "w-prov-restart",
      routerUrl: env.addr.url,
      authToken: "semantic-token",
      adapter: adapter1,
      stateStore: new FileWorkerStateStore(stateFile),
      autoReconnect: false,
      hooks: {
        onBeforeSend: (m) => {
          if (dropOutboundResult && m.type === "attempt.result") return false;
          return true;
        },
      },
    });

    let client2: WorkerClient | null = null;
    try {
      await client1.connect();

      // Task 1: Submitted with provenance A while wire attempt.result is dropped -> persisted in outbox
      const t1 = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "svc-pr-1", panicType: "panic", topFrame: "pr1.go:1" },
      });
      await waitUntil(() => env.store.getTask(t1.taskId!)?.status === "RUNNING", 5000);
      const a1 = env.store.getTask(t1.taskId!)!.activeAttemptId!;

      const semanticConclusion = {
        conclusion: "Same conclusion text",
        evidence: validSemanticEvidence,
      };
      fs.writeFileSync(filePathFor(dropDir, a1), JSON.stringify(semanticConclusion), "utf8");
      const firstSubmit = await adapter1.ingestControlledFile(a1, {
        provenance: provenanceA,
      });
      expect(firstSubmit.ok).toBe(true);
      if (!firstSubmit.ok) throw new Error("expected accepted");
      const originalId = firstSubmit.resultMessageId;

      // Verify persisted outbox carries provenance A
      const persistedBeforeRestart = new FileWorkerStateStore(stateFile).load()!;
      const outboxResult = persistedBeforeRestart.outbox.find((m) => m.type === "attempt.result");
      expect(outboxResult?.type === "attempt.result" ? outboxResult.metadata : undefined).toEqual({
        hostProvenance: provenanceA,
      });

      // Same semantic conclusion with DIFFERENT provenance B before restart -> conflict!
      const conflictB = await client1
        .getAttemptResultSubmitter(a1, { provenance: provenanceB })!
        .submit(semanticConclusion);
      expect(conflictB).toMatchObject({
        ok: false,
        status: "conflict",
        existingResultMessageId: originalId,
      });

      // Same semantic conclusion with NO provenance when A was recorded -> conflict!
      const conflictNone = await client1
        .getAttemptResultSubmitter(a1)!
        .submit(semanticConclusion);
      expect(conflictNone).toMatchObject({
        ok: false,
        status: "conflict",
        existingResultMessageId: originalId,
      });

      // Task 2: Submitted with NO provenance initially -> later submission WITH provenance B is conflict
      const t2 = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "svc-pr-2", panicType: "panic", topFrame: "pr2.go:2" },
      });
      await waitUntil(() => env.store.getTask(t2.taskId!)?.status === "RUNNING", 5000);
      const a2 = env.store.getTask(t2.taskId!)!.activeAttemptId!;
      fs.writeFileSync(filePathFor(dropDir, a2), JSON.stringify(semanticConclusion), "utf8");
      const noProvSubmit = await adapter1.ingestControlledFile(a2);
      expect(noProvSubmit).toMatchObject({ ok: true, status: "accepted" });
      if (noProvSubmit.ok) {
        expect(noProvSubmit.payload.metadata).toBeUndefined();
      }
      const addProvLater = await client1
        .getAttemptResultSubmitter(a2, { provenance: provenanceB })!
        .submit(semanticConclusion);
      expect(addProvLater).toMatchObject({
        ok: false,
        status: "conflict",
      });

      // Restart WorkerClient with fresh adapter2, reconnecting to Router
      await client1.stop();
      env.router.onWorkerDisconnect("w-prov-restart");
      dropOutboundResult = false;

      const adapter2 = new ControlledFileWorkerAdapter(dropDir);
      adapter2.states.set(a1, "completed");
      adapter2.inputVersions.set(a1, 1);
      adapter2.states.set(a2, "completed");
      adapter2.inputVersions.set(a2, 1);

      const sent2: WorkerToRouterMessage[] = [];
      client2 = new WorkerClient({
        workerId: "w-prov-restart",
        routerUrl: env.addr.url,
        authToken: "semantic-token",
        adapter: adapter2,
        stateStore: new FileWorkerStateStore(stateFile),
        autoReconnect: false,
        hooks: {
          onBeforeSend: (m) => {
            sent2.push(m);
            return true;
          },
        },
      });
      await client2.connect();

      await waitUntil(() => env.store.getTask(t1.taskId!)?.status === "COMPLETED", 5000);
      await waitUntil(() => env.store.getTask(t2.taskId!)?.status === "COMPLETED", 5000);

      // Query recovery preserved provenance A and original resultMessageId
      const qRes1 = sent2.find(
        (m): m is Extract<WorkerToRouterMessage, { type: "attempt.query_response" }> =>
          m.type === "attempt.query_response" && m.attemptId === a1,
      );
      expect(qRes1).toBeDefined();
      expect(qRes1!.resultMessageId).toBe(originalId);
      expect(qRes1!.result?.metadata).toEqual({ hostProvenance: provenanceA });
      expect(JSON.parse(env.store.getAttempt(a1)!.resultJson!).metadata).toEqual({
        hostProvenance: provenanceA,
      });

      // After restart: replaying same conclusion with DIFFERENT provenance B -> conflict (NOT duplicate!)
      const postRestartConflictB = await client2
        .getAttemptResultSubmitter(a1, { provenance: provenanceB })!
        .submit(semanticConclusion);
      expect(postRestartConflictB).toMatchObject({
        ok: false,
        status: "conflict",
        existingResultMessageId: originalId,
      });

      // After restart: replaying same conclusion with SAME provenance A (reordered keys) -> duplicate, same ID
      const postRestartDupA = await client2
        .getAttemptResultSubmitter(a1, {
          provenance: { host: "worker-node-1", engine: "codex-v2", sourceRef: "A" },
        })!
        .submit(semanticConclusion);
      expect(postRestartDupA).toMatchObject({
        ok: true,
        status: "duplicate",
        resultMessageId: originalId,
      });
      if (postRestartDupA.ok) {
        expect(postRestartDupA.payload.metadata).toEqual({
          hostProvenance: provenanceA,
        });
      }
    } finally {
      await client2?.stop();
      await client1.stop();
      await env.close();
      fs.rmSync(dropDir, { recursive: true, force: true });
      tmp.cleanup();
    }
  });
});

function filePathFor(dir: string, attemptId: string): string {
  return path.join(dir, `${attemptId}.semantic.json`);
}
