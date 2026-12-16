import crypto from "node:crypto";
import { WebSocket } from "ws";
import {
  type AttemptResultMessage,
  type AttemptResultPayload,
  type EvidenceRef,
  RouterToWorkerMessageSchema,
  type RouterToWorkerMessage,
  type WorkerRegisterMessage,
  WorkerDynamicResourcesMessageSchema,
  type WorkerAttemptAdviceResponse,
  WorkerAttemptAdviceResponseSchema,
  WorkerSyncResponseSchema,
  type WorkerToRouterMessage,
} from "../protocol/index.js";
import type {
  QueryAttemptResult,
  WorkerActiveAttemptState,
  WorkerClientOptions,
  WorkerExecutionCallbacks,
  WorkerStateStore,
} from "./types.js";

function genMsgId(prefix = "wmsg"): string {
  return `${prefix}_${crypto.randomUUID().replace(/-/g, "").slice(0, 16)}`;
}

export class WorkerClient {
  readonly workerId: string;
  private routerUrl: string;
  private readonly authToken: string;
  private readonly adapter: WorkerClientOptions["adapter"];
  private autoReconnect: boolean;
  private readonly reconnectDelayMs: number;
  private readonly hooks?: WorkerClientOptions["hooks"];
  private readonly tls?: WorkerClientOptions["tls"];
  private readonly stateStore?: WorkerStateStore;

  private ws: WebSocket | null = null;
  private stopped = false;
  private registered = false;
  private dynamicResourceVersion = 0;
  private dynamicResources: { ws: WebSocket; expiresAt: number; labels: Set<string> } | null = null;
  private heartbeatTimer: NodeJS.Timeout | null = null;
  private reconnectTimer: NodeJS.Timeout | null = null;

  private readonly outbox = new Map<string, WorkerToRouterMessage>();
  private readonly ackWaiters = new Map<string, () => void>();
  private readonly seenInbound = new Map<string, WorkerToRouterMessage[]>();
  private readonly inFlightInbound = new Set<string>();
  private readonly activeAttempts = new Map<string, WorkerActiveAttemptState>();
  private readonly abortedAttempts = new Set<string>();
  private readonly attemptChains = new Map<string, Promise<void>>();
  private connectPromise: Promise<void> | null = null;

  constructor(opts: WorkerClientOptions) {
    this.workerId = opts.workerId;
    this.routerUrl = opts.routerUrl.replace(/\/+$/, "");
    this.authToken = opts.authToken;
    this.adapter = opts.adapter;
    this.stateStore = opts.stateStore;
    this.autoReconnect = opts.autoReconnect ?? true;
    this.reconnectDelayMs = opts.reconnectDelayMs ?? 300;
    this.hooks = opts.hooks;
    this.tls = opts.tls;

    const saved = this.stateStore?.load();
    if (saved) {
      for (const m of saved.outbox) {
        this.outbox.set(m.messageId, m);
      }
      for (const [k, v] of Object.entries(saved.seenInbound)) {
        this.seenInbound.set(k, v);
      }
      for (const [k, v] of Object.entries(saved.activeAttempts)) {
        this.activeAttempts.set(k, v);
      }
      for (const id of saved.abortedAttempts ?? []) {
        this.abortedAttempts.add(id);
      }
    }
  }

  private persistState(): void {
    if (!this.stateStore) return;
    this.stateStore.save({
      outbox: [...this.outbox.values()],
      seenInbound: Object.fromEntries(this.seenInbound.entries()),
      activeAttempts: Object.fromEntries(this.activeAttempts.entries()),
      abortedAttempts: [...this.abortedAttempts],
    });
  }

  /**
   * Allows updating routerUrl when reconnecting to a restarted Router on a new port.
   */
  setRouterUrl(url: string): void {
    this.routerUrl = url.replace(/\/+$/, "");
  }

  isConnected(): boolean {
    return (
      this.ws !== null &&
      this.ws.readyState === WebSocket.OPEN &&
      this.registered
    );
  }

  async connect(): Promise<void> {
    if (this.connectPromise) return this.connectPromise;
    this.stopped = false;
    this.connectPromise = this.openSocket().finally(() => {
      this.connectPromise = null;
    });
    return this.connectPromise;
  }

  /**
   * Simulates an abrupt network drop / laptop sleep without cancelling adapter executions.
   */
  async disconnect(opts?: { disableAutoReconnect?: boolean }): Promise<void> {
    if (opts?.disableAutoReconnect) {
      this.autoReconnect = false;
    }
    this.clearTimers();
    this.registered = false;
    if (this.ws) {
      const sock = this.ws;
      this.ws = null;
      await new Promise<void>((resolve) => {
        sock.once("close", () => resolve());
        sock.terminate();
      });
    }
  }

  async stop(): Promise<void> {
    this.stopped = true;
    this.autoReconnect = false;
    this.clearTimers();
    this.registered = false;
    if (this.ws) {
      const sock = this.ws;
      this.ws = null;
      await new Promise<void>((resolve) => {
        sock.once("close", () => resolve());
        sock.close();
      });
    }
  }

  /**
   * Replace dynamic resource labels on the current registered socket. Publish an
   * empty snapshot on lookup failure. Snapshots are not buffered or replayed;
   * refresh again after each reconnect and before TTL expiry.
   * Returns whether the refresh was sent, not whether Router applied it.
   */
  updateDynamicResources(resources: readonly string[], ttlMs: number): boolean {
    const ws = this.ws;
    if (!ws || !this.isConnected()) return false;
    const snapshot = WorkerDynamicResourcesMessageSchema.parse({
      type: "worker.dynamic_resources", messageId: genMsgId("caps"), timestamp: new Date().toISOString(),
      version: this.dynamicResourceVersion + 1, ttlMs, resources: [...resources],
    });
    this.dynamicResourceVersion = snapshot.version;
    this.dynamicResources = { ws, expiresAt: performance.now() + snapshot.ttlMs, labels: new Set(snapshot.resources) };
    ws.send(JSON.stringify(snapshot));
    return true;
  }

  private clearTimers(): void {
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
  }

  private buildWsUrl(): string {
    const httpUrl = new URL(this.routerUrl);
    const wsProto = httpUrl.protocol === "https:" ? "wss:" : "ws:";
    return `${wsProto}//${httpUrl.host}/ws/workers/${encodeURIComponent(this.workerId)}`;
  }

  private openSocket(): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      const wsUrl = this.buildWsUrl();
      const ws = new WebSocket(wsUrl, {
        headers: {
          Authorization: `Bearer ${this.authToken}`,
        },
        ca: this.tls?.ca,
        rejectUnauthorized: this.tls?.rejectUnauthorized,
      });

      let settled = false;
      const failConnect = (err: Error) => {
        if (!settled) {
          settled = true;
          reject(err);
        }
      };

      ws.once("open", () => {
        this.ws = ws;
        this.registered = false;
        void this.sendRegister(ws).catch(failConnect);
      });

      ws.on("message", (raw) => {
        void this.onSocketMessage(ws, raw.toString(), () => {
          if (!settled) {
            settled = true;
            resolve();
          }
        });
      });

      ws.once("error", (err) => {
        failConnect(err instanceof Error ? err : new Error(String(err)));
      });

      ws.once("close", () => {
        if (this.ws === ws) {
          this.ws = null;
          this.registered = false;
          this.clearTimers();
        }
        if (!settled) {
          settled = true;
          reject(new Error("WebSocket closed before registration completed"));
        }
        if (!this.stopped && this.autoReconnect) {
          this.scheduleReconnect();
        }
      });
    });
  }

  private scheduleReconnect(): void {
    if (this.reconnectTimer || this.stopped) return;
    // Keep standalone workers alive between sockets so automatic reconnect can run.
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      if (!this.stopped && this.autoReconnect) {
        void this.connect().catch(() => {
          if (!this.stopped && this.autoReconnect) {
            this.scheduleReconnect();
          }
        });
      }
    }, this.reconnectDelayMs);
  }

  private async sendRegister(ws: WebSocket): Promise<void> {
    const activeExecutions = this.adapter.listActiveExecutions
      ? await this.adapter.listActiveExecutions()
      : [];

    const regMsg: WorkerRegisterMessage = {
      messageId: genMsgId("reg"),
      timestamp: new Date().toISOString(),
      type: "worker.register",
      workerId: this.workerId,
      capabilities: this.adapter.capabilities,
      activeExecutions,
    };

    if (ws.readyState === WebSocket.OPEN) {
      ws.send(JSON.stringify(regMsg));
    }
  }

  private async onSocketMessage(
    ws: WebSocket,
    rawText: string,
    onRegisteredResolved: () => void,
  ): Promise<void> {
    let jsonObj: unknown;
    try {
      jsonObj = JSON.parse(rawText);
    } catch {
      return;
    }

    const parsed = RouterToWorkerMessageSchema.safeParse(jsonObj);
    if (!parsed.success) return;
    const msg = parsed.data;

    if (this.hooks?.onBeforeReceive) {
      const keep = await this.hooks.onBeforeReceive(msg);
      if (keep === false) return;
    }

    if (msg.type === "worker.registered") {
      if (this.ws !== ws) return;
      this.dynamicResources = null;
      this.registered = true;
      this.startHeartbeatLoop(msg.heartbeatIntervalMs);
      await this.flushOutbox();
      await this.performHttpSync();
      onRegisteredResolved();
      return;
    }

    if (msg.type === "message.ack") {
      const acked = this.outbox.get(msg.targetMessageId);
      this.outbox.delete(msg.targetMessageId);
      // Confirming a query_response that carried resultMessageId + result also
      // confirms the matching pending attempt.result; rejected/received keeps it.
      let confirmedResultId: string | undefined;
      if (
        acked?.type === "attempt.query_response" &&
        acked.resultMessageId &&
        acked.result &&
        (msg.stage === "processed" || msg.stage === "duplicate")
      ) {
        const pendingResult = this.outbox.get(acked.resultMessageId);
        if (
          pendingResult?.type === "attempt.result" &&
          pendingResult.attemptId === acked.attemptId &&
          pendingResult.inputVersion === acked.result.inputVersion
        ) {
          this.outbox.delete(acked.resultMessageId);
          confirmedResultId = acked.resultMessageId;
        }
      }
      this.persistState();
      for (const id of [msg.targetMessageId, confirmedResultId]) {
        if (!id) continue;
        const waiter = this.ackWaiters.get(id);
        if (waiter) {
          this.ackWaiters.delete(id);
          waiter();
        }
      }
      return;
    }

    await this.handleRouterCommand(msg);
  }

  private startHeartbeatLoop(intervalMs: number): void {
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
    }
    this.heartbeatTimer = setInterval(() => {
      if (!this.isConnected()) return;
      for (const [attemptId, info] of this.activeAttempts.entries()) {
        if (info.terminal) continue;
        void this.sendEphemeral({
          messageId: genMsgId("hb"),
          timestamp: new Date().toISOString(),
          type: "attempt.status",
          taskId: info.taskId,
          attemptId,
          kind: "heartbeat",
          executionHandle: info.executionHandle,
        });
      }
    }, intervalMs);
    this.heartbeatTimer.unref();
  }

  private async performHttpSync(): Promise<void> {
    const activeExecutions = this.adapter.listActiveExecutions
      ? await this.adapter.listActiveExecutions()
      : [];

    const res = await fetch(
      `${this.routerUrl}/api/v1/workers/${encodeURIComponent(this.workerId)}/sync`,
      {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          Authorization: `Bearer ${this.authToken}`,
        },
        body: JSON.stringify({
          capabilities: this.adapter.capabilities,
          activeExecutions,
        }),
      },
    );
    if (!res.ok) return;

    const json = await res.json();
    const parsed = WorkerSyncResponseSchema.safeParse(json);
    if (!parsed.success) return;

    for (const msg of parsed.data.pendingMessages) {
      await this.handleRouterCommand(msg);
    }
  }

  private async handleRouterCommand(
    msg: RouterToWorkerMessage,
  ): Promise<void> {
    // Deduplicate inbound commands by messageId
    const cached = this.seenInbound.get(msg.messageId);
    if (cached) {
      for (const reply of cached) {
        await this.enqueueReliable(reply);
      }
      return;
    }
    if (this.inFlightInbound.has(msg.messageId)) {
      return;
    }
    this.inFlightInbound.add(msg.messageId);
    try {
      const attemptId = this.extractAttemptId(msg);
      if (attemptId) {
        await this.withAttemptLock(attemptId, () =>
          this.processRouterCommand(msg),
        );
      } else {
        await this.processRouterCommand(msg);
      }
    } finally {
      this.inFlightInbound.delete(msg.messageId);
    }
  }

  private extractAttemptId(msg: RouterToWorkerMessage): string | undefined {
    if (msg.type === "attempt.assign") {
      return msg.packet.attemptId;
    }
    if ("attemptId" in msg && typeof msg.attemptId === "string") {
      return msg.attemptId;
    }
    return undefined;
  }

  private async withAttemptLock(
    attemptId: string,
    fn: () => Promise<void>,
  ): Promise<void> {
    const prev = this.attemptChains.get(attemptId) ?? Promise.resolve();
    const next = prev.catch(() => undefined).then(fn);
    const tail = next.finally(() => {
      if (this.attemptChains.get(attemptId) === tail) {
        this.attemptChains.delete(attemptId);
      }
    });
    this.attemptChains.set(attemptId, tail);
    return next;
  }

  private async processRouterCommand(
    msg: RouterToWorkerMessage,
  ): Promise<void> {

    if (msg.type === "attempt.assign") {
      const { packet } = msg;
      if (this.abortedAttempts.has(packet.attemptId)) {
        const rejectMsg: WorkerToRouterMessage = {
          messageId: genMsgId("acc"),
          timestamp: new Date().toISOString(),
          type: "attempt.accept",
          taskId: packet.taskId,
          attemptId: packet.attemptId,
          inReplyTo: msg.messageId,
          accepted: false,
          reason: "stale assignment superseded by prior query not_found",
        };
        this.seenInbound.set(msg.messageId, [rejectMsg]);
        this.persistState();
        await this.enqueueReliable(rejectMsg);
        return;
      }
      const existing = this.activeAttempts.get(packet.attemptId);
      let existingExec: QueryAttemptResult | undefined;
      if (!existing?.terminal && this.adapter.capabilities.supportsQuery && this.adapter.queryAttempt) {
        const lookup = this.adapter.queryAttempt(packet.attemptId, existing?.executionHandle);
        // If the adapter is temporarily unavailable, reuse a known assignment
        // rather than discarding it or restarting an execution.
        existingExec = await (existing ? lookup.catch(() => undefined) : lookup);
      }
      if (existingExec?.found && existingExec.querySupported && existingExec.state === "failed") {
        const marker = existingExec.decodeFailureReceipt;
        const handle = existingExec.executionHandle ?? existing?.executionHandle;
        const failed: WorkerToRouterMessage = {
          messageId: genMsgId("fail"),
          timestamp: new Date().toISOString(),
          type: "attempt.status",
          taskId: packet.taskId,
          attemptId: packet.attemptId,
          kind: "failed",
          error: "assignment replay found failed execution",
          executionHandle: handle,
          // Do not send a new acceptance before the failure: only a previously
          // bound execution can qualify, using the Router's existing binding.
          decodeFailureReceipt: marker && marker.inputVersion === packet.inputVersion &&
            (existingExec.inputVersion === undefined || existingExec.inputVersion === marker.inputVersion) &&
            (handle === undefined || handle === marker.externalJobId) ? marker : undefined,
        };
        this.upsertActiveAttempt(packet.attemptId, {
          taskId: packet.taskId,
          executionHandle: handle,
          terminal: true,
        });
        this.seenInbound.set(msg.messageId, [failed]);
        await this.enqueueReliable(failed);
        return;
      }
      // Guard against duplicate assignment of the same attemptId even with a new messageId
      if (existing) {
        const acceptMsg: WorkerToRouterMessage = {
          messageId: genMsgId("acc"),
          timestamp: new Date().toISOString(),
          type: "attempt.accept",
          taskId: packet.taskId,
          attemptId: packet.attemptId,
          inReplyTo: msg.messageId,
          accepted: true,
          executionHandle: existing.executionHandle,
        };
        this.seenInbound.set(msg.messageId, [acceptMsg]);
        this.persistState();
        await this.enqueueReliable(acceptMsg);
        return;
      }

      // Check queryable external runtime before starting a fresh execution
      if (existingExec?.found) {
        const handle = existingExec.executionHandle;
        const isTerminal =
          existingExec.state === "completed" ||
          existingExec.state === "failed" ||
          existingExec.state === "cancelled";
        this.upsertActiveAttempt(packet.attemptId, {
          taskId: packet.taskId,
          executionHandle: handle,
          terminal: isTerminal,
        });
        const callbacks = this.createCallbacks(packet.taskId, packet.attemptId);
        if (!isTerminal && this.adapter.attachAttempt) {
          await this.adapter.attachAttempt(
            {
              taskId: packet.taskId,
              attemptId: packet.attemptId,
              executionHandle: handle,
            },
            callbacks,
          );
        }
        const acceptMsg: WorkerToRouterMessage = {
          messageId: genMsgId("acc"),
          timestamp: new Date().toISOString(),
          type: "attempt.accept",
          taskId: packet.taskId,
          attemptId: packet.attemptId,
          inReplyTo: msg.messageId,
          accepted: true,
          executionHandle: handle,
        };
        this.seenInbound.set(msg.messageId, [acceptMsg]);
        this.persistState();
        await this.enqueueReliable(acceptMsg);
        if (existingExec.state === "completed" && existingExec.result) {
          await callbacks.deliverResult(existingExec.result);
        }
        return;
      }

      const callbacks = this.createCallbacks(packet.taskId, packet.attemptId, packet.inputVersion);
      const needs = packet.requiredDynamicResources;
      const snapshot = this.dynamicResources;
      const haveResources = !needs?.length || (snapshot && snapshot.ws === this.ws &&
        performance.now() < snapshot.expiresAt && needs.every(label => snapshot.labels.has(label)));
      const outcome = haveResources ? await this.adapter.startAttempt(packet, callbacks) : {
        accepted: false, rejectionCode: "dynamic_resources_unavailable" as const,
      };
      const dynamicMiss = !outcome.accepted && outcome.rejectionCode === "dynamic_resources_unavailable";
      // A handle means an external action may already exist. Preserve it and
      // reconcile as accepted rather than advertising a safe-to-retry rejection.
      const accepted = outcome.accepted || (dynamicMiss && !!outcome.executionHandle);
      if (dynamicMiss) {
        if (!accepted) this.abortedAttempts.add(packet.attemptId);
        if (this.dynamicResources === snapshot) this.dynamicResources = null;
      }
      if (accepted) {
        this.upsertActiveAttempt(packet.attemptId, {
          taskId: packet.taskId,
          executionHandle: outcome.executionHandle,
          terminal: false,
        });
      }

      const acceptMsg: WorkerToRouterMessage = {
        messageId: genMsgId("acc"),
        timestamp: new Date().toISOString(),
        type: "attempt.accept",
        taskId: packet.taskId,
        attemptId: packet.attemptId,
        inReplyTo: msg.messageId,
        accepted,
        executionHandle: outcome.executionHandle,
        reason: dynamicMiss ? undefined : outcome.reason,
        ...(dynamicMiss && !accepted ? { rejectionCode: "dynamic_resources_unavailable" as const } : {}),
      };
      this.seenInbound.set(msg.messageId, [acceptMsg]);
      this.persistState();
      await this.enqueueReliable(acceptMsg);
      return;
    }

    if (msg.type === "attempt.append_input") {
      if (
        !this.adapter.capabilities.supportsAppendInput ||
        !this.adapter.appendInput
      ) {
        const ack: WorkerToRouterMessage = {
          messageId: genMsgId("ack"),
          timestamp: new Date().toISOString(),
          type: "message.ack",
          targetMessageId: msg.messageId,
          stage: "unsupported",
          detail: "adapter does not support append_input",
          attemptId: msg.attemptId,
          inputVersion: msg.inputVersion,
        };
        this.seenInbound.set(msg.messageId, [ack]);
        this.persistState();
        await this.enqueueReliable(ack);
        return;
      }

      const result = await this.adapter.appendInput({
        taskId: msg.taskId,
        attemptId: msg.attemptId,
        inputVersion: msg.inputVersion,
        content: msg.content,
        substantive: msg.substantive,
        inReplyToRequestId: msg.inReplyToRequestId,
      });

      const ack: WorkerToRouterMessage = {
        messageId: genMsgId("ack"),
        timestamp: new Date().toISOString(),
        type: "message.ack",
        targetMessageId: msg.messageId,
        stage: result.stage,
        detail: result.detail,
        attemptId: msg.attemptId,
        inputVersion: msg.inputVersion,
      };
      this.seenInbound.set(msg.messageId, [ack]);
      this.persistState();
      await this.enqueueReliable(ack);
      return;
    }

    if (msg.type === "attempt.query") {
      if (
        !this.adapter.capabilities.supportsQuery ||
        !this.adapter.queryAttempt
      ) {
        const resp: WorkerToRouterMessage = {
          messageId: genMsgId("qres"),
          timestamp: new Date().toISOString(),
          type: "attempt.query_response",
          queryId: msg.queryId,
          inReplyTo: msg.messageId,
          attemptId: msg.attemptId,
          found: false,
          querySupported: false,
        };
        this.seenInbound.set(msg.messageId, [resp]);
        this.persistState();
        await this.enqueueReliable(resp);
        return;
      }

      const q = await this.adapter.queryAttempt(
        msg.attemptId,
        msg.executionHandle,
      );
      const outboxResult = this.findOutboxResult(
        msg.attemptId,
        q.found ? q.inputVersion : undefined,
      );
      if (!q.found && outboxResult) {
        const resultMessageId = this.getOrCreateResultMessageId(
          msg.taskId,
          msg.attemptId,
          outboxResult.inputVersion,
          outboxResult.messageId,
        );
        const resp: WorkerToRouterMessage = {
          messageId: genMsgId("qres"),
          timestamp: new Date().toISOString(),
          type: "attempt.query_response",
          queryId: msg.queryId,
          inReplyTo: msg.messageId,
          attemptId: msg.attemptId,
          found: true,
          querySupported: true,
          executionHandle:
            this.activeAttempts.get(msg.attemptId)?.executionHandle ??
            msg.executionHandle,
          state: "completed",
          inputVersion: outboxResult.inputVersion,
          resultMessageId,
          result: {
            inputVersion: outboxResult.inputVersion,
            conclusion: outboxResult.conclusion,
            evidence: outboxResult.evidence,
            artifacts: outboxResult.artifacts,
            unresolved: outboxResult.unresolved,
            metadata: outboxResult.metadata,
          },
        };
        this.seenInbound.set(msg.messageId, [resp]);
        this.persistState();
        await this.enqueueReliable(resp);
        return;
      }
      if (q.found && q.querySupported) {
        const handle = q.executionHandle ?? msg.executionHandle;
        const isTerminal =
          q.state === "completed" ||
          q.state === "failed" ||
          q.state === "cancelled";
        this.upsertActiveAttempt(msg.attemptId, {
          taskId: msg.taskId,
          executionHandle: handle,
          terminal: isTerminal,
        });
        if (
          (q.state === "running" || q.state === "waiting") &&
          this.adapter.attachAttempt
        ) {
          await this.adapter.attachAttempt(
            {
              taskId: msg.taskId,
              attemptId: msg.attemptId,
              executionHandle: handle,
            },
            this.createCallbacks(msg.taskId, msg.attemptId),
          );
        }
      }
      if (
        !q.found &&
        q.querySupported &&
        !this.activeAttempts.has(msg.attemptId)
      ) {
        // Tombstone attemptId so any delayed/stale attempt.assign for it cannot start a duplicate execution
        this.abortedAttempts.add(msg.attemptId);
        this.persistState();
      }
      const queryResult =
        q.state === "failed"
          ? undefined
          : q.result ??
            (q.found &&
            q.querySupported &&
            q.state === "completed" &&
            outboxResult
              ? {
                  inputVersion: outboxResult.inputVersion,
                  conclusion: outboxResult.conclusion,
                  evidence: outboxResult.evidence,
                  artifacts: outboxResult.artifacts,
                  unresolved: outboxResult.unresolved,
                  metadata: outboxResult.metadata,
                }
              : undefined);
      const resultMessageId = queryResult
        ? this.getOrCreateResultMessageId(
            msg.taskId,
            msg.attemptId,
            queryResult.inputVersion,
            outboxResult && outboxResult.inputVersion === queryResult.inputVersion
              ? outboxResult.messageId
              : undefined,
          )
        : undefined;
      const resp: WorkerToRouterMessage = {
        messageId: genMsgId("qres"),
        timestamp: new Date().toISOString(),
        type: "attempt.query_response",
        queryId: msg.queryId,
        inReplyTo: msg.messageId,
        attemptId: msg.attemptId,
        found: q.found,
        querySupported: q.querySupported,
        executionHandle: q.executionHandle,
        state: q.state,
        inputVersion: q.inputVersion ?? queryResult?.inputVersion,
        lastCheckpointId: q.lastCheckpointId,
        result: queryResult,
        ...(resultMessageId ? { resultMessageId } : {}),
        decodeFailureReceipt:
          q.found && q.querySupported && q.state === "failed"
            ? q.decodeFailureReceipt
            : undefined,
      };
      this.seenInbound.set(msg.messageId, [resp]);
      this.persistState();
      await this.enqueueReliable(resp);
      return;
    }

    if (msg.type === "attempt.cancel") {
      if (
        !this.adapter.capabilities.supportsCancel ||
        !this.adapter.cancelAttempt
      ) {
        const cack: WorkerToRouterMessage = {
          messageId: genMsgId("cack"),
          timestamp: new Date().toISOString(),
          type: "attempt.cancel_ack",
          taskId: msg.taskId,
          attemptId: msg.attemptId,
          inReplyTo: msg.messageId,
          status: "unsupported",
          detail: "adapter does not support cancel",
        };
        this.seenInbound.set(msg.messageId, [cack]);
        await this.enqueueReliable(cack);
        return;
      }

      const res = await this.adapter.cancelAttempt(msg.attemptId, msg.reason);
      if (res.status === "cancel_confirmed") {
        const entry = this.activeAttempts.get(msg.attemptId);
        if (entry) entry.terminal = true;
      }
      const cack: WorkerToRouterMessage = {
        messageId: genMsgId("cack"),
        timestamp: new Date().toISOString(),
        type: "attempt.cancel_ack",
        taskId: msg.taskId,
        attemptId: msg.attemptId,
        inReplyTo: msg.messageId,
        status: res.status,
        detail: res.detail,
      };
      this.seenInbound.set(msg.messageId, [cack]);
      this.persistState();
      await this.enqueueReliable(cack);
    }
  }

  private async readAttemptAdvice(taskId: string, attemptId: string, inputVersion: number): Promise<WorkerAttemptAdviceResponse | null> {
    const w = encodeURIComponent(this.workerId);
    const t = encodeURIComponent(taskId);
    const a = encodeURIComponent(attemptId);
    try {
      const response = await fetch(`${this.routerUrl}/api/v1/workers/${w}/tasks/${t}/attempts/${a}/advice?inputVersion=${inputVersion}`, {
        headers: { Authorization: `Bearer ${this.authToken}` },
        redirect: "error", cache: "no-store", signal: AbortSignal.timeout(2_500),
      });
      if (!response.ok) return null;
      const parsed = WorkerAttemptAdviceResponseSchema.safeParse(await response.json());
      if (parsed.success && parsed.data.workerId === this.workerId && parsed.data.taskId === taskId &&
          parsed.data.attemptId === attemptId && parsed.data.inputVersion === inputVersion &&
          parsed.data.dispatchedInputVersion === inputVersion) return parsed.data;
    } catch { /* Optional advice must not change the existing adapter start contract. */ }
    return null;
  }

  private createCallbacks(
    taskId: string,
    attemptId: string,
    dispatchedInputVersion?: number,
  ): WorkerExecutionCallbacks {
    return {
      ...(dispatchedInputVersion === undefined ? {} : {
        readAttemptAdvice: () => this.readAttemptAdvice(taskId, attemptId, dispatchedInputVersion),
      }),
      reportStarted: async (executionHandle?: string) => {
        const entry = this.activeAttempts.get(attemptId);
        if (entry && executionHandle) entry.executionHandle = executionHandle;
        await this.enqueueReliable({
          messageId: genMsgId("st"),
          timestamp: new Date().toISOString(),
          type: "attempt.status",
          taskId,
          attemptId,
          kind: "started",
          executionHandle,
        });
      },
      reportProgress: async (opts: {
        checkpointId?: string;
        summary?: string;
        evidence?: EvidenceRef[];
        executionHandle?: string;
      }) => {
        const entry = this.activeAttempts.get(attemptId);
        if (entry && opts.executionHandle) {
          entry.executionHandle = opts.executionHandle;
        }
        await this.enqueueReliable({
          messageId: genMsgId("prog"),
          timestamp: new Date().toISOString(),
          type: "attempt.status",
          taskId,
          attemptId,
          kind: "progress",
          checkpointId: opts.checkpointId,
          summary: opts.summary,
          evidence: opts.evidence,
          executionHandle: opts.executionHandle,
        });
      },
      requestInput: async (opts) => {
        await this.enqueueReliable({
          messageId: genMsgId("req"),
          timestamp: new Date().toISOString(),
          type: "attempt.request_input",
          taskId,
          attemptId,
          requestId: opts.requestId ?? genMsgId("ireq"),
          kind: opts.kind,
          prompt: opts.prompt,
          options: opts.options,
        });
      },
      deliverResult: async (result: AttemptResultPayload) => {
        const messageId = this.getOrCreateResultMessageId(
          taskId,
          attemptId,
          result.inputVersion,
        );
        const existingOutbox = this.outbox.get(messageId);
        if (
          existingOutbox?.type === "attempt.result" &&
          existingOutbox.attemptId === attemptId &&
          existingOutbox.inputVersion === result.inputVersion
        ) {
          this.persistState();
          await this.trySendOutboxMsg(existingOutbox);
          return;
        }
        await this.enqueueReliable({
          messageId,
          timestamp: new Date().toISOString(),
          type: "attempt.result",
          taskId,
          attemptId,
          inputVersion: result.inputVersion,
          conclusion: result.conclusion,
          evidence: result.evidence,
          artifacts: result.artifacts,
          unresolved: result.unresolved,
          metadata: result.metadata,
        });
      },
      reportFailed: async (error, decodeFailureReceipt) => {
        const entry = this.activeAttempts.get(attemptId);
        if (entry) entry.terminal = true;
        await this.enqueueReliable({
          messageId: genMsgId("fail"),
          timestamp: new Date().toISOString(),
          type: "attempt.status",
          taskId,
          attemptId,
          kind: "failed",
          error,
          ...(decodeFailureReceipt ? { decodeFailureReceipt } : {}),
        });
      },
    };
  }

  private upsertActiveAttempt(
    attemptId: string,
    update: { taskId: string; executionHandle?: string; terminal: boolean },
  ): WorkerActiveAttemptState {
    const prev = this.activeAttempts.get(attemptId);
    const next: WorkerActiveAttemptState = {
      taskId: update.taskId,
      executionHandle: update.executionHandle ?? prev?.executionHandle,
      terminal: update.terminal,
      ...(prev?.resultMessageIds
        ? { resultMessageIds: { ...prev.resultMessageIds } }
        : {}),
    };
    this.activeAttempts.set(attemptId, next);
    return next;
  }

  private getOrCreateResultMessageId(
    taskId: string,
    attemptId: string,
    inputVersion: number,
    preferredMessageId?: string,
  ): string {
    const versionKey = String(inputVersion);
    const prev = this.activeAttempts.get(attemptId);
    const existingId =
      this.findOutboxResult(attemptId, inputVersion)?.messageId ??
      prev?.resultMessageIds?.[versionKey] ??
      preferredMessageId ??
      genMsgId("res");
    this.activeAttempts.set(attemptId, {
      taskId: prev?.taskId ?? taskId,
      executionHandle: prev?.executionHandle,
      terminal: true,
      resultMessageIds: {
        ...(prev?.resultMessageIds ?? {}),
        [versionKey]: existingId,
      },
    });
    return existingId;
  }

  private findOutboxResult(
    attemptId: string,
    inputVersion?: number,
  ): AttemptResultMessage | undefined {
    let best: AttemptResultMessage | undefined;
    for (const msg of this.outbox.values()) {
      if (msg.type !== "attempt.result" || msg.attemptId !== attemptId) {
        continue;
      }
      if (inputVersion !== undefined) {
        if (msg.inputVersion === inputVersion) return msg;
        continue;
      }
      if (!best || msg.inputVersion > best.inputVersion) {
        best = msg;
      }
    }
    return best;
  }

  private async enqueueReliable(msg: WorkerToRouterMessage): Promise<void> {
    this.outbox.set(msg.messageId, msg);
    this.persistState();
    await this.trySendOutboxMsg(msg);
  }

  private async flushOutbox(): Promise<void> {
    for (const msg of this.outbox.values()) {
      await this.trySendOutboxMsg(msg);
    }
  }

  private async trySendOutboxMsg(msg: WorkerToRouterMessage): Promise<void> {
    if (!this.isConnected() || !this.ws) return;
    if (this.hooks?.onBeforeSend) {
      const allow = await this.hooks.onBeforeSend(msg);
      if (allow === false) {
        return;
      }
    }
    if (this.ws && this.ws.readyState === WebSocket.OPEN) {
      this.ws.send(JSON.stringify(msg));
    }
  }

  private async sendEphemeral(msg: WorkerToRouterMessage): Promise<void> {
    if (!this.isConnected() || !this.ws) return;
    if (this.hooks?.onBeforeSend) {
      const allow = await this.hooks.onBeforeSend(msg);
      if (allow === false) return;
    }
    if (this.ws && this.ws.readyState === WebSocket.OPEN) {
      this.ws.send(JSON.stringify(msg));
    }
  }
}
