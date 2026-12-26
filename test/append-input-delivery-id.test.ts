import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import ts from "typescript";
import { describe, expect, it } from "vitest";
import {
  HttpWsServer,
  PluginRegistry,
  RouterService,
  SqliteStore,
  type ScopedGoalInput,
  type ScopedGoalInputPolicy,
} from "../src/core/index.js";
import { panicPlugin } from "../src/plugins/panic/index.js";
import type { AttemptAppendInputMessage } from "../src/protocol/index.js";
import {
  WorkerClient,
  type AppendInputPayload,
  type DeliveredAppendInputPayload,
  type WorkerAdapter,
  type WorkerPersistedState,
  type WorkerStateStore,
} from "../src/worker-sdk/index.js";
import { createTempDbPath, waitUntil } from "./helpers.js";

function memoryStateStore(initial: WorkerPersistedState | null = null): WorkerStateStore & {
  snapshot(): WorkerPersistedState | null;
  setSnapshot(state: WorkerPersistedState | null): void;
} {
  let state: WorkerPersistedState | null = initial ? structuredClone(initial) : null;
  return {
    load: () => (state ? structuredClone(state) : null),
    save: (next) => {
      state = structuredClone(next);
    },
    snapshot: () => (state ? structuredClone(state) : null),
    setSnapshot: (next) => {
      state = next ? structuredClone(next) : null;
    },
  };
}

async function createRouterEnv(
  dbPath: string,
  authorize?: ScopedGoalInputPolicy["authorize"],
) {
  const store = new SqliteStore(dbPath);
  const plugins = new PluginRegistry();
  await plugins.use(panicPlugin);
  const router = new RouterService({
    store,
    plugins,
    allowedWorkers: ["worker-1", "worker-unsupported"],
    ...(authorize ? { scopedGoalInput: { authorize } } : {}),
  });
  const server = new HttpWsServer({
    router,
    host: "127.0.0.1",
    port: 0,
    authToken: "test-token",
  });
  const addr = await server.start();
  return {
    store,
    router,
    addr,
    async close() {
      await server.stop();
      store.close();
    },
  };
}

describe("AppendInputPayload.deliveryId (#165)", () => {
  it("gives distinct same-content ordinary inputs distinct frozen read-only deliveryIds matching wire messageId", async () => {
    const tmp = createTempDbPath();
    const env = await createRouterEnv(tmp.dbPath);
    const wireIds: string[] = [];
    const seenPayloads: AppendInputPayload[] = [];
    const ackTargetIds: string[] = [];
    let worker!: WorkerClient;
    try {
      const adapter: WorkerAdapter = {
        capabilities: {
          runtime: "fixture",
          resources: [],
          supportsAppendInput: true,
          supportsQuery: false,
          supportsCancel: true,
          supportsResume: false,
          inputAckGranularity: "processed",
          maxConcurrency: 4,
        },
        async startAttempt(packet, callbacks) {
          await callbacks.reportStarted(`h-${packet.attemptId}`);
          return { accepted: true, executionHandle: `h-${packet.attemptId}` };
        },
        async appendInput(payload) {
          seenPayloads.push(payload);
          const desc = Object.getOwnPropertyDescriptor(payload, "deliveryId");
          expect(desc).toMatchObject({ enumerable: true, writable: false, configurable: false });
          expect(Object.isFrozen(payload)).toBe(false);
          expect(() => {
            (payload as { deliveryId: string }).deliveryId = "forged";
          }).toThrow(TypeError);
          expect(() => {
            delete (payload as { deliveryId?: string }).deliveryId;
          }).toThrow(TypeError);
          return { stage: "processed", detail: "ok" };
        },
      };

      worker = new WorkerClient({
        workerId: "worker-1",
        routerUrl: env.addr.url,
        authToken: "test-token",
        adapter,
        autoReconnect: false,
        hooks: {
          onBeforeReceive(msg) {
            if (msg.type === "attempt.append_input") wireIds.push(msg.messageId);
          },
          onBeforeSend(msg) {
            if (msg.type === "message.ack") ackTargetIds.push(msg.targetMessageId);
          },
        },
      });
      await worker.connect();

      const ingested = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "orders", panicType: "fixture", topFrame: "orders.go:1" },
      });
      await waitUntil(() => env.store.getTask(ingested.taskId!)?.status === "RUNNING", 5000);

      const content = "same non-substantive note";
      const first = await env.router.appendUserInput(ingested.taskId!, { content, substantive: false });
      const second = await env.router.appendUserInput(ingested.taskId!, { content, substantive: false });
      expect(first.delivered).toBe(true);
      expect(second.delivered).toBe(true);
      await waitUntil(() => ackTargetIds.length === 2, 5000);

      expect(seenPayloads).toHaveLength(2);
      expect(wireIds).toHaveLength(2);
      expect(seenPayloads[0].deliveryId).toBe(wireIds[0]);
      expect(seenPayloads[1].deliveryId).toBe(wireIds[1]);
      expect(seenPayloads[0].deliveryId).not.toBe(seenPayloads[1].deliveryId);
      expect(seenPayloads[0].deliveryId).not.toContain(content);
      expect(ackTargetIds).toEqual(wireIds);
    } finally {
      await worker?.stop();
      await env.close();
      tmp.cleanup();
    }
  });

  it("preserves deliveryId across pre-ACK restart redelivery and keeps post-ACK seenInbound dedup intact", async () => {
    const tmp = createTempDbPath();
    const env = await createRouterEnv(tmp.dbPath);
    const appliedDeliveryIds = new Set<string>();
    const observedDeliveryIds: string[] = [];
    let applyCount = 0;
    let firstClient!: WorkerClient;
    let secondClient!: WorkerClient;
    let preAckSnapshot: WorkerPersistedState | null = null;
    try {
      const stateStore = memoryStateStore();
      let dropNextAppend = true;
      let capturePreAck = false;
      const sinkAdapter: WorkerAdapter = {
        capabilities: {
          runtime: "fixture",
          resources: [],
          supportsAppendInput: true,
          supportsQuery: true,
          supportsCancel: true,
          supportsResume: false,
          inputAckGranularity: "processed",
          maxConcurrency: 4,
        },
        async startAttempt(packet, callbacks) {
          await callbacks.reportStarted(`h-${packet.attemptId}`);
          return { accepted: true, executionHandle: `h-${packet.attemptId}` };
        },
        async appendInput(payload) {
          expect(typeof payload.deliveryId).toBe("string");
          const deliveryId = payload.deliveryId!;
          observedDeliveryIds.push(deliveryId);
          if (!appliedDeliveryIds.has(deliveryId)) {
            appliedDeliveryIds.add(deliveryId);
            applyCount++;
          }
          if (capturePreAck) {
            // Simulate a crash right after durable sink application, before WorkerClient persists seenInbound/ACK.
            preAckSnapshot = stateStore.snapshot();
          }
          return { stage: "processed", detail: "applied" };
        },
      };

      firstClient = new WorkerClient({
        workerId: "worker-1",
        routerUrl: env.addr.url,
        authToken: "test-token",
        adapter: sinkAdapter,
        stateStore,
        autoReconnect: false,
        hooks: {
          onBeforeSend(msg) {
            if (msg.type === "message.ack" && dropNextAppend) {
              dropNextAppend = false;
              return false;
            }
          },
        },
      });
      await firstClient.connect();

      const ingested = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "billing", panicType: "fixture", topFrame: "billing.go:1" },
      });
      await waitUntil(() => env.store.getTask(ingested.taskId!)?.status === "RUNNING", 5000);

      capturePreAck = true;
      const appendRes = await env.router.appendUserInput(ingested.taskId!, {
        content: "idempotent note",
        substantive: false,
      });
      await waitUntil(() => observedDeliveryIds.length === 1, 5000);
      expect(appendRes.messageId).toBeDefined();
      expect(observedDeliveryIds[0]).toBe(appendRes.messageId);
      expect(applyCount).toBe(1);
      await firstClient.stop();

      // Restart WorkerClient with the pre-ACK persisted state (seenInbound does NOT contain appendRes.messageId).
      const restartStore = memoryStateStore(preAckSnapshot);
      capturePreAck = false;
      const replayedAcks: string[] = [];
      secondClient = new WorkerClient({
        workerId: "worker-1",
        routerUrl: env.addr.url,
        authToken: "test-token",
        adapter: sinkAdapter,
        stateStore: restartStore,
        autoReconnect: false,
        hooks: {
          onBeforeSend(msg) {
            if (msg.type === "message.ack") replayedAcks.push(msg.targetMessageId);
          },
        },
      });
      await secondClient.connect();
      await waitUntil(
        () => observedDeliveryIds.length === 2 && replayedAcks.includes(appendRes.messageId!),
        5000,
      );

      // Same envelope redelivered -> same deliveryId -> sink applied only ONCE
      expect(observedDeliveryIds[1]).toBe(observedDeliveryIds[0]);
      expect(applyCount).toBe(1);

      // Replay the exact envelope again AFTER seenInbound is persisted -> WorkerClient dedups without calling appendInput
      const outboundMsg = env.store.getMessage(appendRes.messageId!)!;
      const parsedEnvelope: AttemptAppendInputMessage = JSON.parse(outboundMsg.payloadJson);
      await (secondClient as unknown as { handleRouterCommand(m: AttemptAppendInputMessage): Promise<void> }).handleRouterCommand(parsedEnvelope);
      expect(observedDeliveryIds).toHaveLength(2);
      expect(applyCount).toBe(1);
      expect(replayedAcks.filter((id) => id === appendRes.messageId)).toHaveLength(2);
    } finally {
      await firstClient?.stop();
      await secondClient?.stop();
      await env.close();
      tmp.cleanup();
    }
  });

  it("handles opaque deliveryId for scoped revision/clarification and preserves rules and pre-ACK restart safety", async () => {
    const tmp = createTempDbPath();
    const grants = new Set<string>();
    const authorize = ({ actorId, conversationId, taskId }: Pick<ScopedGoalInput, "actorId" | "conversationId" | "taskId">) =>
      actorId === "actor:secret-owner" && conversationId === "conv:secret-room" && grants.has(taskId);
    const env = await createRouterEnv(tmp.dbPath, authorize);
    const seenPayloads: AppendInputPayload[] = [];
    const appliedIds = new Set<string>();
    let applyCount = 0;
    let activeExec:
      | { taskId: string; attemptId: string; executionHandle: string; inputVersion: number }
      | undefined;
    let worker!: WorkerClient;
    let restarted!: WorkerClient;
    let dropFirstRevisionAck = true;
    let preAckSnapshot: WorkerPersistedState | null = null;
    try {
      const stateStore = memoryStateStore();
      const adapter: WorkerAdapter = {
        capabilities: {
          runtime: "fixture",
          resources: [],
          supportsAppendInput: true,
          supportsQuery: true,
          supportsCancel: true,
          supportsResume: false,
          inputAckGranularity: "processed",
          maxConcurrency: 4,
        },
        listActiveExecutions() {
          return activeExec ? [{ ...activeExec, state: "running" as const }] : [];
        },
        async queryAttempt(attemptId) {
          if (activeExec?.attemptId === attemptId) {
            return {
              found: true,
              querySupported: true,
              executionHandle: activeExec.executionHandle,
              state: "running" as const,
              inputVersion: activeExec.inputVersion,
            };
          }
          return { found: false, querySupported: true };
        },
        async startAttempt(packet, callbacks) {
          const executionHandle = `h-${packet.attemptId}`;
          activeExec = {
            taskId: packet.taskId,
            attemptId: packet.attemptId,
            executionHandle,
            inputVersion: packet.inputVersion,
          };
          await callbacks.reportStarted(executionHandle);
          return { accepted: true, executionHandle };
        },
        async appendInput(payload) {
          seenPayloads.push(payload);
          expect(typeof payload.deliveryId).toBe("string");
          const deliveryId = payload.deliveryId!;
          if (!appliedIds.has(deliveryId)) {
            appliedIds.add(deliveryId);
            applyCount++;
          }
          if (dropFirstRevisionAck && payload.substantive) {
            preAckSnapshot = stateStore.snapshot();
          }
          return { stage: "processed" };
        },
      };

      worker = new WorkerClient({
        workerId: "worker-1",
        routerUrl: env.addr.url,
        authToken: "test-token",
        adapter,
        stateStore,
        autoReconnect: false,
        hooks: {
          onBeforeSend(msg) {
            if (msg.type === "message.ack" && dropFirstRevisionAck) {
              dropFirstRevisionAck = false;
              return false;
            }
          },
        },
      });
      await worker.connect();

      const ingested = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "inventory", panicType: "fixture", topFrame: "inv.go:1" },
      });
      await waitUntil(() => env.store.getTask(ingested.taskId!)?.status === "RUNNING", 5000);
      const task = env.store.getTask(ingested.taskId!)!;
      const attemptId = task.activeAttemptId!;
      grants.add(task.taskId);

      // Unauthorized actor still denied
      expect(
        env.router.appendScopedGoalInput({
          actorId: "actor:other",
          conversationId: "conv:secret-room",
          messageId: "ingress-denied",
          taskId: task.taskId,
          attemptId,
          workerId: "worker-1",
          executionHandle: `h-${attemptId}`,
          expectedVersion: 1,
          expiresAt: new Date(Date.now() + 120_000).toISOString(),
          content: "blocked",
          action: { kind: "revision" },
        }),
      ).toEqual({ status: "denied" });

      // 1. Scoped revision with dropped first ACK -> restart -> same deliveryId, applied once, version bumped only on ACK
      const revReceipt = env.router.appendScopedGoalInput({
        actorId: "actor:secret-owner",
        conversationId: "conv:secret-room",
        messageId: "ingress-secret-42",
        taskId: task.taskId,
        attemptId,
        workerId: "worker-1",
        executionHandle: `h-${attemptId}`,
        expectedVersion: 1,
        expiresAt: new Date(Date.now() + 120_000).toISOString(),
        content: "Keep secret-payload rows",
        action: { kind: "revision" },
      });
      expect(revReceipt).toMatchObject({ status: "recorded", inputVersion: 2 });
      await waitUntil(() => seenPayloads.length === 1, 5000);
      // Not bumped yet while ACK was dropped
      expect(env.store.getTask(task.taskId)?.inputVersion).toBe(1);
      await worker.stop();

      expect(typeof seenPayloads[0].deliveryId).toBe("string");
      const revDeliveryId = seenPayloads[0].deliveryId!;
      expect(revDeliveryId).toMatch(/^msg_/);
      for (const secret of ["Keep secret-payload rows", "actor:secret-owner", "conv:secret-room", "ingress-secret-42"]) {
        expect(revDeliveryId).not.toContain(secret);
      }

      restarted = new WorkerClient({
        workerId: "worker-1",
        routerUrl: env.addr.url,
        authToken: "test-token",
        adapter,
        stateStore: memoryStateStore(preAckSnapshot),
        autoReconnect: false,
      });
      await restarted.connect();
      await waitUntil(() => env.store.getTask(task.taskId)?.inputVersion === 2, 5000);
      expect(seenPayloads[1].deliveryId).toBe(revDeliveryId);
      expect(applyCount).toBe(1);

      // Ordinary task inspection still leaks no scoped plaintext
      const taskText = JSON.stringify(env.store.getTask(task.taskId));
      expect(taskText).not.toContain("Keep secret-payload rows");

      // 2. Scoped clarification through restarted client -> opaque distinct deliveryId, clears question only after ACK
      const reqRes = await fetch(`${env.addr.url}/api/v1/workers/worker-1/messages`, {
        method: "POST",
        headers: { "content-type": "application/json", authorization: "Bearer test-token" },
        body: JSON.stringify({
          messageId: "wmsg-clar-req-1",
          timestamp: new Date().toISOString(),
          type: "attempt.request_input",
          taskId: task.taskId,
          attemptId,
          requestId: "q-clarify",
          kind: "clarification",
          prompt: "Which region?",
        }),
      });
      expect(reqRes.ok).toBe(true);
      await waitUntil(() => env.store.getTask(task.taskId)?.status === "WAITING_INPUT", 5000);
      const pending = JSON.parse(env.store.getTask(task.taskId)!.pendingInputRequestJson!);
      const clarReceipt = env.router.appendScopedGoalInput({
        actorId: "actor:secret-owner",
        conversationId: "conv:secret-room",
        messageId: "ingress-clar-99",
        taskId: task.taskId,
        attemptId,
        workerId: "worker-1",
        executionHandle: `h-${attemptId}`,
        expectedVersion: 2,
        expiresAt: new Date(Date.now() + 120_000).toISOString(),
        content: "us-west secret",
        action: {
          kind: "clarification",
          requestId: "q-clarify",
          requestedAt: pending.requestedAt,
          requestMessageId: pending.requestMessageId,
        },
      });
      expect(clarReceipt).toMatchObject({ status: "recorded", inputVersion: 2 });
      await waitUntil(() => env.store.getTask(task.taskId)?.pendingInputRequestJson === null, 5000);
      expect(typeof seenPayloads[2].deliveryId).toBe("string");
      const clarDeliveryId = seenPayloads[2].deliveryId!;
      expect(clarDeliveryId).toMatch(/^msg_/);
      expect(clarDeliveryId).not.toBe(revDeliveryId);
      for (const secret of ["us-west secret", "actor:secret-owner", "conv:secret-room", "ingress-clar-99"]) {
        expect(clarDeliveryId).not.toContain(secret);
      }
    } finally {
      await worker?.stop();
      await restarted?.stop();
      await env.close();
      tmp.cleanup();
    }
  });

  it("preserves backward-compatible mutable AppendInputPayload literals and adapters while protecting deliveryId", async () => {
    // Old typed literal without deliveryId with mutable content must still construct and mutate cleanly.
    const literal: AppendInputPayload = {
      taskId: "task-old",
      attemptId: "att-old",
      inputVersion: 1,
      content: "  note  ",
      substantive: false,
    };
    literal.content = literal.content.trim();
    expect(literal.content).toBe("note");
    expect(literal.deliveryId).toBeUndefined();

    // Direct call-site compatibility: external harness calling WorkerAdapter.appendInput with old literal
    const oldAdapter: Pick<WorkerAdapter, "appendInput"> = {
      appendInput: async (p: AppendInputPayload) => {
        p.content = p.content.trim();
        return { stage: "processed" };
      },
    };
    const directRes = await oldAdapter.appendInput!(literal);
    expect(directRes.stage).toBe("processed");

    const tmp = createTempDbPath();
    const env = await createRouterEnv(tmp.dbPath);
    const sinkContents: string[] = [];
    const seenIds: string[] = [];
    const wireIds: string[] = [];
    const ackTargetIds: string[] = [];
    let worker!: WorkerClient;
    try {
      // Legacy-typed adapter taking base AppendInputPayload and mutating payload.content in place
      const legacyAppend = async (payload: AppendInputPayload) => {
        payload.content = payload.content.trim();
        sinkContents.push(payload.content);
        if (payload.deliveryId !== undefined) seenIds.push(payload.deliveryId);
        expect(() => {
          (payload as { deliveryId: string }).deliveryId = "tampered";
        }).toThrow(TypeError);
        return { stage: "processed" as const, detail: "normalized" };
      };
      const adapter: WorkerAdapter = {
        capabilities: {
          runtime: "fixture",
          resources: [],
          supportsAppendInput: true,
          supportsQuery: false,
          supportsCancel: true,
          supportsResume: false,
          inputAckGranularity: "processed",
          maxConcurrency: 4,
        },
        async startAttempt(packet, callbacks) {
          await callbacks.reportStarted(`h-${packet.attemptId}`);
          return { accepted: true, executionHandle: `h-${packet.attemptId}` };
        },
        appendInput: legacyAppend,
      };
      // Type-level check: DeliveredAppendInputPayload guarantees non-optional string deliveryId
      const _typedCheck: (p: DeliveredAppendInputPayload) => string = (p) => p.deliveryId;
      expect(typeof _typedCheck).toBe("function");

      worker = new WorkerClient({
        workerId: "worker-1",
        routerUrl: env.addr.url,
        authToken: "test-token",
        adapter,
        autoReconnect: false,
        hooks: {
          onBeforeReceive(msg) {
            if (msg.type === "attempt.append_input") wireIds.push(msg.messageId);
          },
          onBeforeSend(msg) {
            if (msg.type === "message.ack") ackTargetIds.push(msg.targetMessageId);
          },
        },
      });
      await worker.connect();

      const ingested = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "compat", panicType: "fixture", topFrame: "compat.go:1" },
      });
      await waitUntil(() => env.store.getTask(ingested.taskId!)?.status === "RUNNING", 5000);

      const res = await env.router.appendUserInput(ingested.taskId!, {
        content: "  note  ",
        substantive: false,
      });
      expect(res.delivered).toBe(true);
      await waitUntil(
        () =>
          ackTargetIds.length === 1 &&
          env.store.getMessage(res.messageId!)?.deliveryState === "processed",
        5000,
      );
      expect(sinkContents).toEqual(["note"]);
      expect(seenIds).toEqual(wireIds);
      expect(ackTargetIds).toEqual(wireIds);
    } finally {
      await worker?.stop();
      await env.close();
      tmp.cleanup();
    }
  });

  it("never invokes appendInput for unsupported workers on ordinary or scoped inputs", async () => {
    const tmp = createTempDbPath();
    const env = await createRouterEnv(tmp.dbPath, () => true);
    let appendCalls = 0;
    let worker!: WorkerClient;
    try {
      const adapter: WorkerAdapter = {
        capabilities: {
          runtime: "fixture",
          resources: [],
          supportsAppendInput: false,
          supportsQuery: false,
          supportsCancel: true,
          supportsResume: false,
          inputAckGranularity: "processed",
          maxConcurrency: 4,
        },
        async startAttempt(packet, callbacks) {
          await callbacks.reportStarted(`h-${packet.attemptId}`);
          return { accepted: true, executionHandle: `h-${packet.attemptId}` };
        },
        async appendInput() {
          appendCalls++;
          return { stage: "processed" };
        },
      };

      worker = new WorkerClient({
        workerId: "worker-unsupported",
        routerUrl: env.addr.url,
        authToken: "test-token",
        adapter,
        autoReconnect: false,
      });
      await worker.connect();

      const ingested = await env.router.ingestEvent({
        source: "alertmanager",
        kind: "panic_alert",
        payload: { service: "edge", panicType: "fixture", topFrame: "edge.go:1" },
      });
      await waitUntil(() => env.store.getTask(ingested.taskId!)?.status === "RUNNING", 5000);
      const task = env.store.getTask(ingested.taskId!)!;
      const attemptId = task.activeAttemptId!;

      // Scoped first (while task/attempt versions are aligned at v1) -> recorded with stage unsupported, zero calls
      const scoped = env.router.appendScopedGoalInput({
        actorId: "actor:u",
        conversationId: "conv:u",
        messageId: "m-unsup",
        taskId: task.taskId,
        attemptId,
        workerId: "worker-unsupported",
        executionHandle: `h-${attemptId}`,
        expectedVersion: env.store.getTask(task.taskId)!.inputVersion,
        expiresAt: new Date(Date.now() + 120_000).toISOString(),
        content: "never applied",
        action: { kind: "revision" },
      });
      expect(scoped).toMatchObject({ status: "recorded", stage: "unsupported" });

      const ord = await env.router.appendUserInput(task.taskId, { content: "ignored", substantive: true });
      expect(ord.delivered).toBe(false);
      expect(ord.stage).toBe("unsupported");
      expect(appendCalls).toBe(0);
    } finally {
      await worker?.stop();
      await env.close();
      tmp.cleanup();
    }
  });

  it("compiles legacy direct WorkerAdapter.appendInput callers and enforces readonly deliveryId against emitted declarations", () => {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "axon-decl-165-"));
    try {
      const declDir = path.join(tmpDir, "decl");
      const srcEntry = path.resolve("src/worker-sdk/index.ts");
      const srcRoot = path.resolve("src");

      const emitProgram = ts.createProgram([srcEntry], {
        target: ts.ScriptTarget.ES2023,
        module: ts.ModuleKind.NodeNext,
        moduleResolution: ts.ModuleResolutionKind.NodeNext,
        strict: true,
        esModuleInterop: true,
        skipLibCheck: true,
        declaration: true,
        emitDeclarationOnly: true,
        outDir: declDir,
        rootDir: srcRoot,
      });
      const emitPreDiagnostics = ts.getPreEmitDiagnostics(emitProgram);
      const emitResult = emitProgram.emit();
      const formatDiags = (diags: readonly ts.Diagnostic[]) =>
        diags.map((d) => `TS${d.code}: ${ts.flattenDiagnosticMessageText(d.messageText, "\n")}`);
      expect(formatDiags([...emitPreDiagnostics, ...emitResult.diagnostics])).toEqual([]);
      expect(fs.existsSync(path.join(declDir, "worker-sdk", "index.d.ts"))).toBe(true);

      const okFile = path.join(tmpDir, "consumer-ok.ts");
      fs.writeFileSync(
        okFile,
        [
          `import type { AppendInputPayload, DeliveredAppendInputPayload, WorkerAdapter } from "./decl/worker-sdk/index.js";`,
          ``,
          `const oldLiteral: AppendInputPayload = {`,
          `  taskId: "task-1",`,
          `  attemptId: "att-1",`,
          `  inputVersion: 1,`,
          `  content: "  hello  ",`,
          `  substantive: false,`,
          `};`,
          `oldLiteral.content = oldLiteral.content.trim();`,
          ``,
          `const oldAdapter: Pick<WorkerAdapter, "appendInput"> = {`,
          `  appendInput: async (p: AppendInputPayload) => {`,
          `    p.content = p.content.trim();`,
          `    return { stage: "processed" };`,
          `  },`,
          `};`,
          ``,
          `export async function invokeDirect() {`,
          `  return oldAdapter.appendInput!(oldLiteral);`,
          `}`,
          ``,
          `export function consumeDelivered(p: DeliveredAppendInputPayload): string {`,
          `  const widened: AppendInputPayload = p;`,
          `  widened.content = widened.content.trim();`,
          `  return p.deliveryId;`,
          `}`,
        ].join("\n"),
        "utf8",
      );

      const okProgram = ts.createProgram([okFile], {
        target: ts.ScriptTarget.ES2023,
        module: ts.ModuleKind.NodeNext,
        moduleResolution: ts.ModuleResolutionKind.NodeNext,
        strict: true,
        noEmit: true,
        skipLibCheck: true,
      });
      expect(formatDiags(ts.getPreEmitDiagnostics(okProgram))).toEqual([]);

      const errFile = path.join(tmpDir, "consumer-readonly-err.ts");
      fs.writeFileSync(
        errFile,
        [
          `import type { AppendInputPayload, DeliveredAppendInputPayload } from "./decl/worker-sdk/index.js";`,
          ``,
          `export function tamperLegacy(p: AppendInputPayload): void {`,
          `  p.deliveryId = "forged";`,
          `}`,
          ``,
          `export function tamperDelivered(p: DeliveredAppendInputPayload): void {`,
          `  p.deliveryId = "forged";`,
          `}`,
        ].join("\n"),
        "utf8",
      );

      const errProgram = ts.createProgram([errFile], {
        target: ts.ScriptTarget.ES2023,
        module: ts.ModuleKind.NodeNext,
        moduleResolution: ts.ModuleResolutionKind.NodeNext,
        strict: true,
        noEmit: true,
        skipLibCheck: true,
      });
      const errDiags = ts.getPreEmitDiagnostics(errProgram);
      const ts2540Diags = errDiags.filter((d) => d.code === 2540);
      expect(ts2540Diags).toHaveLength(2);
    } finally {
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });
});
