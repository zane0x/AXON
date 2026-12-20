import crypto from "node:crypto";
import path from "node:path";
import { describe, expect, it } from "vitest";
import {
  HttpWsServer,
  PluginRegistry,
  RouterResultVerificationUnavailableError,
  RouterService,
  SqliteStore,
} from "../src/core/index.js";
import { PanicWorkPlugin } from "../src/plugins/panic/index.js";
import type {
  AttemptQueryMessage,
  AttemptQueryResponseMessage,
  AttemptResultMessage,
  AttemptResultPayload,
  RouterToWorkerMessage,
  WorkerToRouterMessage,
  WorkerSyncResponse,
} from "../src/protocol/index.js";
import { definePlugin, type NotificationPayload } from "../src/sdk/index.js";
import {
  FileWorkerStateStore,
  WorkerClient,
  type QueryAttemptResult,
  type WorkerAdapter,
  type WorkerExecutionCallbacks,
} from "../src/worker-sdk/index.js";
import { createTempDbPath, waitUntil } from "./helpers.js";

const makeProof = (label: string, inputVersion = 1, unresolved: string[] = []): AttemptResultPayload => ({
  inputVersion,
  conclusion: `Diagnosis for ${label} v${inputVersion}`,
  unresolved,
  artifacts: [],
  evidence: [
    { id: `${label}-frame-v${inputVersion}`, kind: "stack_frame", source: "fixture", excerpt: "worker.go:10" },
    { id: `${label}-loc-v${inputVersion}`, kind: "code_location", source: "fixture", excerpt: "worker.go:10" },
  ],
  metadata: { fixture: label, inputVersion },
});

async function startHarness(dbPath: string, opts?: {
  onVerify?: (signal?: AbortSignal) => void | Promise<void>;
  workerResultVerificationTimeoutMs?: number;
}) {
  const store = new SqliteStore(dbPath);
  const plugins = new PluginRegistry();
  const panic = new PanicWorkPlugin();
  const notifications: NotificationPayload[] = [];
  let verifyCalls = 0;

  await plugins.use(
    definePlugin({
      name: "query-result-identity-fixture",
      register(ctx) {
        ctx.registerWorkPlugin({
          name: panic.name,
          matches: panic.matches.bind(panic),
          deriveGroupKey: panic.deriveGroupKey.bind(panic),
          createInitialPlan: panic.createInitialPlan.bind(panic),
          onEvent: panic.onEvent.bind(panic),
          async verifyResult(vCtx, result, currentVersion, signal) {
            verifyCalls++;
            if (opts?.onVerify) await opts.onVerify(signal);
            return panic.verifyResult(vCtx, result, currentVersion);
          },
        });
        ctx.registerDecisionPolicy?.({
          name: "result-followup",
          matches: (dCtx) => dCtx.trigger.kind === "worker_result",
          decide(dCtx) {
            return {
              action: "notify_human",
              reason: "notify once per distinct result",
              expectedInputVersion: dCtx.task.inputVersion,
              idempotencyKey: `followup:${dCtx.task.taskId}:${dCtx.trigger.dedupKey ?? dCtx.trigger.triggerId}`,
              summary: dCtx.trigger.summary ?? "verified",
            };
          },
        });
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
    allowedWorkers: ["w-id"],
    heartbeatIntervalMs: 60_000,
    heartbeatTimeoutMs: 60_000,
    reconcileTimeoutMs: 60_000,
    workerResultVerificationTimeoutMs: opts?.workerResultVerificationTimeoutMs,
  });
  const server = new HttpWsServer({
    router,
    host: "127.0.0.1",
    port: 0,
    authToken: "id-token",
  });
  const addr = await server.start();

  const postRawWorkerMsg = (msg: object) => fetch(`${addr.url}/api/v1/workers/w-id/messages`, {
    method: "POST",
    headers: {
      authorization: "Bearer id-token",
      "content-type": "application/json",
    },
    body: JSON.stringify(msg),
  });
  const postWorkerMsg = async (msg: object) => {
    const res = await postRawWorkerMsg(msg);
    expect(res.ok).toBe(true);
    return (await res.json()) as { stage: string; detail?: string; targetMessageId: string };
  };

  return {
    store,
    router,
    server,
    addr,
    notifications,
    getVerifyCalls: () => verifyCalls,
    postWorkerMsg,
    postRawWorkerMsg,
    async close() {
      await server.stop();
      store.close();
    },
  };
}

describe("query recovery durable result identity (#65)", () => {
  it("waits for a matching in-flight identity before deduplicating its replay", async () => {
    const tmp = createTempDbPath();
    let entered!: () => void;
    let release!: () => void;
    const verifierEntered = new Promise<void>((resolve) => { entered = resolve; });
    const verifierReleased = new Promise<void>((resolve) => { release = resolve; });
    const env = await startHarness(tmp.dbPath, {
      async onVerify() {
        entered();
        await verifierReleased;
      },
    });
    const timestamp = new Date().toISOString();
    try {
      const capabilities = {
        runtime: "fixture" as const, resources: [], supportsQuery: true, supportsCancel: false,
        supportsResume: false, supportsAppendInput: false, inputAckGranularity: "received" as const, maxConcurrency: 1,
      };
      await env.router.registerWorker({
        messageId: "register-inflight-result", timestamp, type: "worker.register", workerId: "w-id",
        capabilities, activeExecutions: [],
      });
      const { taskId } = await env.router.ingestEvent({
        source: "alertmanager", kind: "panic_alert",
        payload: { service: "inflight-result", panicType: "panic", topFrame: "worker.go:10" },
      });
      const attemptId = env.store.getTask(taskId!)!.activeAttemptId!;
      const assign = env.store.listMessagesByTask(taskId!).find((msg) => msg.msgType === "attempt.assign")!;
      await env.router.handleWorkerMessage("w-id", {
        messageId: "accept-inflight-result", type: "attempt.accept", timestamp,
        taskId: taskId!, attemptId, inReplyTo: assign.messageId, accepted: true, executionHandle: "inflight",
      });
      const result: AttemptResultMessage = {
        messageId: "inflight-result", timestamp, type: "attempt.result", taskId: taskId!, attemptId,
        ...makeProof("inflight", 1, ["Needs review"]),
      };

      const first = env.router.handleWorkerMessage("w-id", result);
      await verifierEntered;
      const replay = env.router.handleWorkerMessage("w-id", result);
      env.router.onWorkerDisconnect("w-id");
      const sync = await fetch(`${env.addr.url}/api/v1/workers/w-id/sync`, {
        method: "POST", headers: { authorization: "Bearer id-token", "content-type": "application/json" },
        body: JSON.stringify({ capabilities }),
      });
      expect(sync.ok).toBe(true);
      const query = ((await sync.json()) as WorkerSyncResponse).pendingMessages.find(
        (msg): msg is AttemptQueryMessage => msg.type === "attempt.query" && msg.attemptId === attemptId,
      )!;
      const queryReplay = env.router.handleWorkerMessage("w-id", {
        messageId: "query-alias-inflight-result", timestamp, type: "attempt.query_response",
        attemptId, queryId: query.queryId, inReplyTo: query.messageId, querySupported: true,
        found: true, state: "completed", resultMessageId: result.messageId, result: makeProof("inflight", 1, ["Needs review"]),
      });
      const verifiesWhileWaiting = env.getVerifyCalls();
      release();

      const acks = await Promise.all([first, replay, queryReplay]);
      expect(verifiesWhileWaiting).toBe(1);
      expect(env.getVerifyCalls()).toBe(1);
      expect(acks.map((ack) => ack.stage)).toEqual(["processed", "duplicate", "duplicate"]);
      expect(JSON.parse(env.store.getAttempt(attemptId)!.resultJson!).conclusion).toBe(result.conclusion);
    } finally {
      release();
      await env.close();
      tmp.cleanup();
    }
  });

  it("does not ACK or commit a timed-out result and keeps the Worker outbox replayable", async () => {
    const tmp = createTempDbPath();
    let callbacks: WorkerExecutionCallbacks | undefined;
    let release!: () => void;
    let entered!: () => void;
    let cancelled = false;
    let attemptCount = 0;
    const firstVerifier = new Promise<void>((resolve) => { release = resolve; });
    const verifierEntered = new Promise<void>((resolve) => { entered = resolve; });
    const stateStore = new FileWorkerStateStore(path.join(tmp.dir, "retryable-result.json"));
    const env = await startHarness(tmp.dbPath, {
      workerResultVerificationTimeoutMs: 1_500,
      async onVerify(signal) {
        if (++attemptCount !== 1) return;
        signal?.addEventListener("abort", () => { cancelled = true; }, { once: true });
        entered();
        await firstVerifier; // A non-cooperative verifier must never commit its late verdict.
      },
    });
    const client = new WorkerClient({
      workerId: "w-id", routerUrl: env.addr.url, authToken: "id-token", stateStore, autoReconnect: false,
      adapter: {
        capabilities: {
          runtime: "fixture", resources: [], supportsQuery: false, supportsCancel: false,
          supportsResume: false, supportsAppendInput: false, inputAckGranularity: "received", maxConcurrency: 1,
        },
        async startAttempt(_packet, cbs) {
          callbacks = cbs;
          return { accepted: true, executionHandle: "retryable-result" };
        },
      },
    });
    try {
      await client.connect();
      const { taskId } = await env.router.ingestEvent({
        source: "alertmanager", kind: "panic_alert",
        payload: { service: "retryable-result", panicType: "panic", topFrame: "worker.go:10" },
      });
      await waitUntil(() => !!callbacks && env.store.getTask(taskId!)?.status === "RUNNING");
      const attemptId = env.store.getTask(taskId!)!.activeAttemptId!;
      const proof = makeProof("retryable", 1, ["Needs review"]);
      await callbacks!.deliverResult(proof);
      await verifierEntered;
      const saved = stateStore.load()!.outbox.find((msg) => msg.type === "attempt.result")!;

      // Bound waiting replays. Overflow and timed-out requests are transient HTTP
      // failures, not acknowledgements that would clear a durable envelope.
      const waiters = Array.from({ length: 8 }, () =>
        env.router.handleWorkerMessage("w-id", saved).then(() => null, (error: unknown) => error));
      const overflow = await env.postRawWorkerMsg(saved);
      expect(overflow.status).toBe(503);
      expect(cancelled).toBe(false); // Capacity was enforced before the verifier's deadline.
      await waitUntil(() => !client.isConnected());
      const failures = await Promise.all(waiters);
      expect(failures).toEqual(Array(8).fill(expect.any(RouterResultVerificationUnavailableError)));
      expect(cancelled).toBe(true);
      expect(attemptCount).toBe(1);
      expect(stateStore.load()!.outbox.some((msg) => msg.messageId === saved.messageId)).toBe(true);
      expect(env.store.getMessage(saved.messageId)).toBeUndefined();
      expect(env.store.getAttempt(attemptId)!.resultJson).toBeNull();

      release();
      await new Promise<void>((resolve) => { setImmediate(resolve); });
      expect(env.store.getAttempt(attemptId)!.resultJson).toBeNull();

      await client.connect();
      await waitUntil(() => env.store.getMessage(saved.messageId)?.deliveryState === "processed");
      await waitUntil(() => !stateStore.load()!.outbox.some((msg) => msg.messageId === saved.messageId));
      expect(attemptCount).toBe(2);
      expect(JSON.parse(env.store.getAttempt(attemptId)!.resultJson!).conclusion).toBe(proof.conclusion);
    } finally {
      release();
      await client.stop();
      await env.close();
      tmp.cleanup();
    }
  });

  it("rejects an overdue verdict even when its resolution runs before the timer", async () => {
    const tmp = createTempDbPath();
    let elapsedMs = 0;
    let cancelled = false;
    let firstVerification = true;
    const originalClock = Object.getOwnPropertyDescriptor(performance, "now");
    const env = await startHarness(tmp.dbPath, {
      workerResultVerificationTimeoutMs: 60_000,
      onVerify(signal) {
        if (!firstVerification) return;
        firstVerification = false;
        signal?.addEventListener("abort", () => { cancelled = true; }, { once: true });
        // Simulate elapsed monotonic time while leaving the real JS timer pending.
        elapsedMs += 60_001;
      },
    });
    const timestamp = new Date().toISOString();
    try {
      await env.router.registerWorker({
        messageId: "register-overdue-result", timestamp, type: "worker.register", workerId: "w-id",
        capabilities: {
          runtime: "fixture", resources: [], supportsQuery: false, supportsCancel: false,
          supportsResume: false, supportsAppendInput: false, inputAckGranularity: "received", maxConcurrency: 1,
        },
        activeExecutions: [],
      });
      const { taskId } = await env.router.ingestEvent({
        source: "alertmanager", kind: "panic_alert",
        payload: { service: "overdue-result", panicType: "panic", topFrame: "worker.go:10" },
      });
      const attemptId = env.store.getTask(taskId!)!.activeAttemptId!;
      const assign = env.store.listMessagesByTask(taskId!).find((msg) => msg.msgType === "attempt.assign")!;
      await env.router.handleWorkerMessage("w-id", {
        messageId: "accept-overdue-result", type: "attempt.accept", timestamp,
        taskId: taskId!, attemptId, inReplyTo: assign.messageId, accepted: true, executionHandle: "overdue",
      });
      const result: AttemptResultMessage = {
        messageId: "overdue-result", timestamp, type: "attempt.result", taskId: taskId!, attemptId,
        ...makeProof("overdue", 1, ["Needs review"]),
      };

      Object.defineProperty(performance, "now", { value: () => elapsedMs, configurable: true });
      const response = await env.postRawWorkerMsg(result);
      expect(response.status).toBe(503);
      expect(cancelled).toBe(true);
      expect(env.store.getMessage(result.messageId)).toBeUndefined();
      expect(env.store.getAttempt(attemptId)!.resultJson).toBeNull();

      expect((await env.postWorkerMsg(result)).stage).toBe("processed");
      expect(env.getVerifyCalls()).toBe(2);
      expect(JSON.parse(env.store.getAttempt(attemptId)!.resultJson!).conclusion).toBe(result.conclusion);
    } finally {
      if (originalClock) Object.defineProperty(performance, "now", originalClock);
      else Reflect.deleteProperty(performance, "now");
      await env.close();
      tmp.cleanup();
    }
  });

  it.each(["runtime_found", "outbox_fallback"] as const)(
    "primary regression (%s): query_response confirms first, drains pending outbox attempt.result, and deduplicates late replay",
    async (mode) => {
      const tmp = createTempDbPath("axon-qres-primary-");
      const statePath = path.join(tmp.dir, "worker-state.json");
      const env = await startHarness(tmp.dbPath);
      const stateStore = new FileWorkerStateStore(statePath);

      let callbacksRef: WorkerExecutionCallbacks | undefined;
      const startedAttempts = new Set<string>();
      const proof = makeProof(mode, 1, ["Needs follow-up confirmation"]);
      let blockAttemptResult = true;
      let capturedResultMsg: AttemptResultMessage | undefined;
      let sentQueryResp: AttemptQueryResponseMessage | undefined;
      let ackedQueryResp = false;

      const adapter: WorkerAdapter = {
        capabilities: {
          runtime: "id-fixture",
          resources: [],
          supportsAppendInput: false,
          supportsQuery: true,
          supportsCancel: false,
          supportsResume: false,
          inputAckGranularity: "received",
          maxConcurrency: 1,
        },
        async startAttempt(packet, callbacks) {
          startedAttempts.add(packet.attemptId);
          callbacksRef = callbacks;
          return { accepted: true, executionHandle: `exec-${packet.attemptId}` };
        },
        async queryAttempt(attemptId): Promise<QueryAttemptResult> {
          if (!startedAttempts.has(attemptId) || mode === "outbox_fallback") {
            return { found: false, querySupported: true };
          }
          return {
            found: true,
            querySupported: true,
            executionHandle: `exec-${attemptId}`,
            state: "completed",
            inputVersion: 1,
            result: proof,
          };
        },
      };

      const client = new WorkerClient({
        workerId: "w-id",
        routerUrl: env.addr.url,
        authToken: "id-token",
        adapter,
        stateStore,
        autoReconnect: false,
        hooks: {
          onBeforeSend(msg: WorkerToRouterMessage) {
            if (msg.type === "attempt.result") {
              capturedResultMsg = msg;
              if (blockAttemptResult) return false;
            }
            if (msg.type === "attempt.query_response") {
              sentQueryResp = msg;
            }
            return true;
          },
          onBeforeReceive(msg: RouterToWorkerMessage) {
            if (msg.type === "message.ack" && sentQueryResp && msg.targetMessageId === sentQueryResp.messageId) {
              ackedQueryResp = true;
            }
            return true;
          },
        },
      });
      try {
        await client.connect();
        const { taskId } = await env.router.ingestEvent({
          source: "alertmanager",
          kind: "panic_alert",
          payload: { service: `svc-${mode}`, panicType: "panic", topFrame: "worker.go:10" },
        });
        await waitUntil(
          () => !!callbacksRef && env.store.getTask(taskId!)?.status === "RUNNING",
          5000,
          20,
          `running (${mode})`,
        );

        // Produce attempt.result while outbound wire is blocked so res-1 stays in FileWorkerStateStore outbox
        await callbacksRef!.deliverResult(proof);
        expect(capturedResultMsg).toBeDefined();
        expect(stateStore.load()!.outbox.some((m) => m.messageId === capturedResultMsg!.messageId)).toBe(true);
        expect(env.getVerifyCalls()).toBe(0);

        // Simulate disconnect + reconnect -> Router sends attempt.query
        await client.disconnect({ disableAutoReconnect: true });
        env.router.onWorkerDisconnect("w-id");
        await client.connect();

        await waitUntil(
          () =>
            ackedQueryResp &&
            env.store.getTask(taskId!)?.status === "VERIFYING" &&
            !stateStore.load()!.outbox.some((m) => m.messageId === sentQueryResp?.messageId),
          5000,
          20,
          `verifying (${mode})`,
        );

        expect(sentQueryResp).toBeDefined();
        expect(sentQueryResp!.messageId).not.toBe(capturedResultMsg!.messageId);
        expect(sentQueryResp!.resultMessageId).toBe(capturedResultMsg!.messageId);

        // Once query_response is ACKed, both qres-1 and the pending res-1 must be drained from outbox
        const savedAfterAck = stateStore.load()!;
        expect(savedAfterAck.outbox.some((m) => m.messageId === capturedResultMsg!.messageId)).toBe(false);
        expect(savedAfterAck.outbox.some((m) => m.messageId === sentQueryResp!.messageId)).toBe(false);

        const verifiesAfterQuery = env.getVerifyCalls();
        const decisionsAfterQuery = env.store.listDecisionsByTask(taskId!).length;
        const notesAfterQuery = env.notifications.length;
        expect(verifiesAfterQuery).toBe(1);
        expect(decisionsAfterQuery).toBe(1);
        expect(notesAfterQuery).toBeGreaterThanOrEqual(1);

        // Late replay of the captured original attempt.result (res-1) must be deduplicated cleanly
        blockAttemptResult = false;
        const lateReplayAck = await env.postWorkerMsg(capturedResultMsg!);
        expect(lateReplayAck.stage).toBe("duplicate");
        expect(env.getVerifyCalls()).toBe(verifiesAfterQuery);
        expect(env.store.listDecisionsByTask(taskId!)).toHaveLength(decisionsAfterQuery);
        expect(env.notifications).toHaveLength(notesAfterQuery);
      } finally {
        await client.stop();
        await env.close();
        tmp.cleanup();
      }
    },
  );

  it("compatibility check: after attempt.result is processed, replayed query_response (with or without resultMessageId) is duplicate", async () => {
    const tmp = createTempDbPath("axon-qres-compat-");
    const env = await startHarness(tmp.dbPath);

    try {
      const capabilities = {
        runtime: "compat-fixture",
        resources: [],
        supportsAppendInput: false,
        supportsQuery: true,
        supportsCancel: false,
        supportsResume: false,
        inputAckGranularity: "received",
        maxConcurrency: 1,
      };
      const sync = async () => {
        const res = await fetch(`${env.addr.url}/api/v1/workers/w-id/sync`, {
          method: "POST",
          headers: { authorization: "Bearer id-token", "content-type": "application/json" },
          body: JSON.stringify({ capabilities }),
        });
        return (await res.json()) as { pendingMessages: RouterToWorkerMessage[] };
      };

      await sync();
      const { taskId } = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "compat-svc", panicType: "panic", topFrame: "worker.go:10" },
      });
      const assign = (await sync()).pendingMessages.find((m) => m.type === "attempt.assign")!;
      expect(assign).toBeDefined();
      const attemptId = assign.packet.attemptId;

      await env.postWorkerMsg({
        messageId: "acc-1",
        timestamp: new Date().toISOString(),
        type: "attempt.accept",
        taskId: taskId!,
        attemptId,
        inReplyTo: assign.messageId,
        accepted: true,
      });

      const proof = makeProof("compat", 1, ["Needs follow-up confirmation"]);
      // Simulate a disconnect + reconnect while running so attempt.query is issued before direct result arrives
      env.router.onWorkerDisconnect("w-id");
      const queryMsg = (await sync()).pendingMessages.find((m) => m.type === "attempt.query");
      expect(queryMsg).toBeDefined();

      const resAck = await env.postWorkerMsg({
        messageId: "res-compat-1",
        timestamp: new Date().toISOString(),
        type: "attempt.result",
        taskId: taskId!,
        attemptId,
        ...proof,
      });
      expect(resAck.stage).toBe("processed");
      expect(env.getVerifyCalls()).toBe(1);
      const decisionsBefore = env.store.listDecisionsByTask(taskId!).length;
      const notesBefore = env.notifications.length;

      // Legacy query_response without resultMessageId
      const legacyReplayAck = await env.postWorkerMsg({
        messageId: "qres-legacy-1",
        timestamp: new Date().toISOString(),
        type: "attempt.query_response",
        queryId: queryMsg!.queryId,
        inReplyTo: queryMsg!.messageId,
        attemptId,
        found: true,
        querySupported: true,
        state: "completed",
        inputVersion: 1,
        result: proof,
      });
      expect(legacyReplayAck.stage).toBe("duplicate");
      expect(env.store.getMessage(queryMsg!.messageId)?.deliveryState).toBe("processed");

      // New-format query_response with resultMessageId matching res-compat-1
      const idReplayAck = await env.postWorkerMsg({
        messageId: "qres-id-1",
        timestamp: new Date().toISOString(),
        type: "attempt.query_response",
        queryId: queryMsg!.queryId,
        inReplyTo: queryMsg!.messageId,
        attemptId,
        found: true,
        querySupported: true,
        state: "completed",
        inputVersion: 1,
        resultMessageId: "res-compat-1",
        result: proof,
      });
      expect(idReplayAck.stage).toBe("duplicate");

      // Conflicting payload claiming the same confirmed resultMessageId must be rejected
      const conflictIdAck = await env.postWorkerMsg({
        messageId: "qres-id-conflict",
        timestamp: new Date().toISOString(),
        type: "attempt.query_response",
        queryId: queryMsg!.queryId,
        inReplyTo: queryMsg!.messageId,
        attemptId,
        found: true,
        querySupported: true,
        state: "completed",
        inputVersion: 1,
        resultMessageId: "res-compat-1",
        result: { ...proof, conclusion: "Tampered conclusion" },
      });
      expect(conflictIdAck).toMatchObject({
        stage: "rejected",
        detail: "conflicting result for an existing resultMessageId",
      });

      // Forged resultMessageId pointing at a non-attempt.result message must be rejected
      const forgedIdAck = await env.postWorkerMsg({
        messageId: "qres-id-forged",
        timestamp: new Date().toISOString(),
        type: "attempt.query_response",
        queryId: queryMsg!.queryId,
        inReplyTo: queryMsg!.messageId,
        attemptId,
        found: true,
        querySupported: true,
        state: "completed",
        inputVersion: 1,
        resultMessageId: assign.messageId,
        result: proof,
      });
      expect(forgedIdAck).toMatchObject({
        stage: "rejected",
        detail: "resultMessageId does not identify an attempt.result for this attempt",
      });

      expect(env.getVerifyCalls()).toBe(1);
      expect(env.store.listDecisionsByTask(taskId!)).toHaveLength(decisionsBefore);
      expect(env.notifications).toHaveLength(notesBefore);
    } finally {
      await env.close();
      tmp.cleanup();
    }
  });

  it("reuses persisted resultMessageId across worker restart recovery, handles stale->v2 upgrade, and rejects conflicting payload reuse", async () => {
    const tmp = createTempDbPath("axon-qres-stable-");
    const statePath = path.join(tmp.dir, "worker-state.json");
    const env = await startHarness(tmp.dbPath);

    const proofV1 = makeProof("stable", 1);
    const proofV2 = makeProof("stable", 2);
    let currentRuntimeResult = proofV1;
    let recordedAttemptId = "";
    let recordedTaskId = "";
    const startedAttempts = new Set<string>();

    const makeAdapter = (): WorkerAdapter => ({
      capabilities: {
        runtime: "stable-fixture",
        resources: [],
        supportsAppendInput: true,
        supportsQuery: true,
        supportsCancel: false,
        supportsResume: false,
        inputAckGranularity: "received",
        maxConcurrency: 1,
      },
      async startAttempt(packet) {
        startedAttempts.add(packet.attemptId);
        recordedAttemptId = packet.attemptId;
        recordedTaskId = packet.taskId;
        return { accepted: true, executionHandle: `exec-${packet.attemptId}` };
      },
      async appendInput() {
        return { stage: "processed" };
      },
      async queryAttempt(attemptId): Promise<QueryAttemptResult> {
        if (!startedAttempts.has(attemptId)) {
          return { found: false, querySupported: true };
        }
        return {
          found: true,
          querySupported: true,
          executionHandle: `exec-${attemptId}`,
          state: "completed",
          inputVersion: currentRuntimeResult.inputVersion,
          result: currentRuntimeResult,
        };
      },
    });

    const sentQueryResIds: Array<string | undefined> = [];

    const stateStore1 = new FileWorkerStateStore(statePath);
    const client1 = new WorkerClient({
      workerId: "w-id",
      routerUrl: env.addr.url,
      authToken: "id-token",
      adapter: makeAdapter(),
      stateStore: stateStore1,
      autoReconnect: false,
      hooks: {
        onBeforeSend(msg) {
          if (msg.type === "attempt.query_response") {
            sentQueryResIds.push(msg.resultMessageId);
          }
          return true;
        },
      },
    });

    let client2: WorkerClient | undefined;
    try {
      await client1.connect();
      const { taskId } = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "stable-svc", panicType: "panic", topFrame: "worker.go:10" },
      });
      await waitUntil(() => !!recordedAttemptId && env.store.getTask(taskId!)?.status === "RUNNING");

      // Advance inputVersion to 2 while execution still completes v1 first -> v1 is recorded as stale
      await env.router.appendUserInput(taskId!, {
        content: "extra symptom",
        substantive: true,
      });
      await client1.disconnect({ disableAutoReconnect: true });
      env.router.onWorkerDisconnect("w-id");
      await client1.connect();

      await waitUntil(() => sentQueryResIds.length >= 1 && env.store.getAttempt(recordedAttemptId)?.resultJson !== null);
      const firstResultMsgId = sentQueryResIds[0]!;
      expect(firstResultMsgId).toBeTruthy();
      expect(stateStore1.load()!.activeAttempts[recordedAttemptId]?.resultMessageIds?.["1"]).toBe(firstResultMsgId);

      // Simulate Worker process restart with cleared outbox: query recovery must reuse the same persisted resultMessageId
      await client1.stop();
      const stateStore2 = new FileWorkerStateStore(statePath);
      const client2QueryResIds: Array<string | undefined> = [];
      client2 = new WorkerClient({
        workerId: "w-id",
        routerUrl: env.addr.url,
        authToken: "id-token",
        adapter: makeAdapter(),
        stateStore: stateStore2,
        autoReconnect: false,
        hooks: {
          onBeforeSend(msg) {
            if (msg.type === "attempt.query_response") {
              client2QueryResIds.push(msg.resultMessageId);
            }
            return true;
          },
        },
      });
      env.router.onWorkerDisconnect("w-id");
      env.store.insertMessage({
        messageId: "manual-q-restart",
        direction: "outbound",
        workerId: "w-id",
        taskId: recordedTaskId,
        attemptId: recordedAttemptId,
        msgType: "attempt.query",
        payloadJson: JSON.stringify({
          messageId: "manual-q-restart",
          timestamp: new Date().toISOString(),
          type: "attempt.query",
          queryId: "q-restart-1",
          taskId: recordedTaskId,
          attemptId: recordedAttemptId,
        }),
        deliveryState: "pending",
        detail: null,
        createdAt: new Date().toISOString(),
        updatedAt: new Date().toISOString(),
      });
      await client2.connect();

      await waitUntil(() => client2QueryResIds.length >= 1);
      expect(client2QueryResIds[0]).toBe(firstResultMsgId);

      // A fresh query_response carrying resultMessageId = firstResultMsgId with conflicting payload hits classifyByResultIdentityTx
      const conflictViaQuery = await env.postWorkerMsg({
        messageId: "qres-conflict-payload",
        timestamp: new Date().toISOString(),
        type: "attempt.query_response",
        queryId: crypto.randomUUID(),
        inReplyTo: "nonexistent-q",
        attemptId: recordedAttemptId,
        found: true,
        querySupported: true,
        state: "completed",
        inputVersion: 1,
        resultMessageId: firstResultMsgId,
        result: { ...proofV1, conclusion: "Tampered conclusion" },
      });
      expect(conflictViaQuery).toMatchObject({
        stage: "rejected",
        detail: "conflicting result for an existing resultMessageId",
      });

      // Now deliver v2 for the same attempt (restore live-attempt state after stale v1 recording so stale->v2 upgrade applies)
      currentRuntimeResult = proofV2;
      env.store.updateAttempt(recordedAttemptId, { status: "RUNNING", updatedAt: new Date().toISOString() });
      env.store.updateTask(recordedTaskId, { status: "RUNNING", activeAttemptId: recordedAttemptId, updatedAt: new Date().toISOString() });
      const v2Ack = await env.postWorkerMsg({
        messageId: "res-v2-direct",
        timestamp: new Date().toISOString(),
        type: "attempt.result",
        taskId: recordedTaskId,
        attemptId: recordedAttemptId,
        ...proofV2,
      });
      expect(v2Ack.stage).toBe("processed");
      expect(env.store.getTask(recordedTaskId)?.status).toBe("COMPLETED");

      // Late arrival of original attempt.result for v1 using firstResultMsgId must be classified duplicate (not conflicting!)
      const lateV1Ack = await env.postWorkerMsg({
        messageId: firstResultMsgId,
        timestamp: new Date().toISOString(),
        type: "attempt.result",
        taskId: recordedTaskId,
        attemptId: recordedAttemptId,
        ...proofV1,
      });
      expect(lateV1Ack.stage).toBe("duplicate");
    } finally {
      await client1.stop();
      await client2?.stop();
      await env.close();
      tmp.cleanup();
    }
  });

  it("does not fabricate missing results on completed query and keeps outbox result when query_response is rejected", async () => {
    const tmp = createTempDbPath("axon-qres-edge-");
    const statePath = path.join(tmp.dir, "worker-state.json");
    const env = await startHarness(tmp.dbPath);
    const stateStore = new FileWorkerStateStore(statePath);

    let mode: "no_result" | "with_result" = "no_result";
    const startedAttempts = new Set<string>();
    let callbacksRef: WorkerExecutionCallbacks | undefined;
    let blockDirectResult = true;
    let capturedResultId: string | undefined;
    let lastQueryResp: AttemptQueryResponseMessage | undefined;
    let queryRespRejectedAcked = false;

    const adapter: WorkerAdapter = {
      capabilities: {
        runtime: "edge-fixture",
        resources: [],
        supportsAppendInput: false,
        supportsQuery: true,
        supportsCancel: false,
        supportsResume: false,
        inputAckGranularity: "received",
        maxConcurrency: 1,
      },
      async startAttempt(packet, callbacks) {
        startedAttempts.add(packet.attemptId);
        callbacksRef = callbacks;
        return { accepted: true, executionHandle: `exec-${packet.attemptId}` };
      },
      async queryAttempt(attemptId): Promise<QueryAttemptResult> {
        if (!startedAttempts.has(attemptId)) {
          return { found: false, querySupported: true };
        }
        if (mode === "no_result") {
          return {
            found: true,
            querySupported: true,
            executionHandle: `exec-${attemptId}`,
            state: "completed",
            inputVersion: 1,
          };
        }
        return {
          found: true,
          querySupported: true,
          executionHandle: `exec-${attemptId}`,
          state: "completed",
          inputVersion: 1,
          result: makeProof("edge", 1),
        };
      },
    };

    const client = new WorkerClient({
      workerId: "w-id",
      routerUrl: env.addr.url,
      authToken: "id-token",
      adapter,
      stateStore,
      autoReconnect: false,
      hooks: {
        onBeforeSend(msg) {
          if (msg.type === "attempt.result") {
            capturedResultId = msg.messageId;
            if (blockDirectResult) return false;
          }
          if (msg.type === "attempt.query_response") {
            lastQueryResp = msg;
          }
          return true;
        },
        onBeforeReceive(msg) {
          if (msg.type === "message.ack" && msg.stage === "rejected" && lastQueryResp && msg.targetMessageId === lastQueryResp.messageId) {
            queryRespRejectedAcked = true;
          }
          return true;
        },
      },
    });

    try {
      await client.connect();
      const { taskId } = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "edge-svc", panicType: "panic", topFrame: "worker.go:10" },
      });
      await waitUntil(() => !!callbacksRef && env.store.getTask(taskId!)?.status === "RUNNING");

      // Case A: completed without result -> no result fabricated, task enters VERIFYING, no duplicate attempt started
      await client.disconnect({ disableAutoReconnect: true });
      env.router.onWorkerDisconnect("w-id");
      await client.connect();

      await waitUntil(() => !!lastQueryResp && env.store.getTask(taskId!)?.status === "VERIFYING");
      expect(lastQueryResp!.state).toBe("completed");
      expect(lastQueryResp!.result).toBeUndefined();
      expect(lastQueryResp!.resultMessageId).toBeUndefined();
      expect(env.store.listAttemptsByTask(taskId!)).toHaveLength(1);

      // Case B: result exists in outbox, Router rejects attempt.query_response (e.g. failed attempt or wrong ownership) -> outbox result MUST remain
      mode = "with_result";
      const { taskId: task2 } = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "edge-svc-2", panicType: "panic", topFrame: "worker.go:11" },
      });
      // Re-open task2? Actually task1 is VERIFYING, so attempt1 is COMPLETED and worker slot is free for task2
      callbacksRef = undefined;
      await waitUntil(() => !!callbacksRef && env.store.getTask(task2!)?.status === "RUNNING");
      const att2Id = env.store.getTask(task2!)!.activeAttemptId!;
      await callbacksRef!.deliverResult(makeProof("edge-2", 1));
      expect(capturedResultId).toBeDefined();
      expect(stateStore.load()!.outbox.some((m) => m.messageId === capturedResultId)).toBe(true);

      // Force Router to mark att2 FAILED so query_response will be ACKed with stage: "rejected"
      env.store.updateAttempt(att2Id, { status: "FAILED", updatedAt: new Date().toISOString() });
      env.store.updateTask(task2!, { status: "FAILED", activeAttemptId: null, updatedAt: new Date().toISOString() });

      // Send a manual attempt.query to worker and verify rejected ACK leaves attempt.result in outbox
      env.store.insertMessage({
        messageId: "manual-q-reject",
        direction: "outbound",
        workerId: "w-id",
        taskId: task2!,
        attemptId: att2Id,
        msgType: "attempt.query",
        payloadJson: JSON.stringify({
          messageId: "manual-q-reject",
          timestamp: new Date().toISOString(),
          type: "attempt.query",
          queryId: "q-rej-1",
          taskId: task2!,
          attemptId: att2Id,
        }),
        deliveryState: "pending",
        detail: null,
        createdAt: new Date().toISOString(),
        updatedAt: new Date().toISOString(),
      });
      await client.disconnect({ disableAutoReconnect: true });
      await client.connect();

      await waitUntil(
        () =>
          queryRespRejectedAcked &&
          !stateStore.load()!.outbox.some((m) => m.messageId === lastQueryResp?.messageId),
      );
      expect(stateStore.load()!.outbox.some((m) => m.messageId === capturedResultId)).toBe(true);
      expect(queryRespRejectedAcked).toBe(true);
    } finally {
      blockDirectResult = false;
      await client.stop();
      await env.close();
      tmp.cleanup();
    }
  });
});
