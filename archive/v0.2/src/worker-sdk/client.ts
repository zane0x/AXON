import crypto from "node:crypto";
import { WebSocket } from "ws";
import {
  AgentProgressMarkerSchema,
  type AttemptAppendInputMessage,
  type AttemptQueryMessage,
  type RouterMessageAck,
  type AttemptResultMessage,
  type AttemptResultPayload,
  type EvidenceRef,
  DeliveredResultReceiptSchema,
  type DeliveredResultReceipt,
  RouterToWorkerMessageSchema,
  type RouterTerminalAttempt,
  type RouterToWorkerMessage,
  type WorkerRegisterMessage,
  WorkerDynamicResourcesMessageSchema,
  type WorkerAttemptAdviceResponse,
  WorkerOriginalSchema,
  WorkerAttemptAdviceResponseSchema,
  WorkerAttemptAuthorizationResponseSchema,
  authScopeSha256,
  type TaskPacket,
  WorkerSyncResponseSchema,
  type WorkerToRouterMessage,
  WorkerToRouterMessageSchema,
  type WorkerTrackedAttemptRef,
} from "../protocol/index.js";
import {
  type AttemptResultSubmitter,
  InvalidHostProvenanceError,
  type SemanticHostProvenance,
  type SemanticResultSubmissionOutcome,
  type SemanticResultSubmitOptions,
  buildAttemptResultPayload,
  canonicalResultJson,
  validateHostProvenance,
  validateSemanticResultInput,
} from "./semantic-result.js";
import type {
  AppendInputResult,
  DeliveredAppendInputPayload,
  QueryAttemptResult,
  WorkerActiveAttemptState,
  WorkerAttemptAuthorizationCheckResult,
  WorkerClientOptions,
  WorkerExecutionCallbacks,
  WorkerStateStore,
  WorkerSubmittedResultRecord,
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
  private readonly requirePreStartAuthorization: boolean;

  private ws: WebSocket | null = null;
  private stopped = false;
  private registered = false;
  private dynamicResourceVersion = 0;
  private dynamicResources: { ws: WebSocket; expiresAt: number; labels: Set<string> } | null = null;
  private heartbeatTimer: NodeJS.Timeout | null = null;
  private reconnectTimer: NodeJS.Timeout | null = null;

  private readonly outbox = new Map<string, WorkerToRouterMessage>();
  private readonly ackWaiters = new Map<string, Set<() => void>>();
  private readonly progressAcks = new Map<string, {
    ws: WebSocket; attemptId: string; settle(ack?: RouterMessageAck): void;
  }>();
  private readonly progressQueries = new Map<string, AttemptQueryMessage>();
  // A negative lookup still fences every delayed assignment. Only the
  // supervisor's specific progress query may prepare on this live client.
  private readonly absentScans = new Map<string, string>();
  private readonly seenInbound = new Map<string, WorkerToRouterMessage[]>();
  private readonly inFlightInbound = new Set<string>();
  private readonly activeAttempts = new Map<string, WorkerActiveAttemptState>();
  private readonly abortedAttempts = new Set<string>();
  private readonly submittedResults = new Map<string, WorkerSubmittedResultRecord>();
  private readonly pendingAppendInputVersions = new Map<string, number>();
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
    this.requirePreStartAuthorization = opts.requirePreStartAuthorization === true;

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
      for (const [k, v] of Object.entries(saved.submittedResults ?? {})) {
        this.submittedResults.set(k, v);
      }
      for (const m of saved.outbox) {
        if (m.type !== "attempt.result") continue;
        const key = this.submittedResultKey(m.attemptId, m.inputVersion);
        if (!this.submittedResults.has(key)) {
          const payload: AttemptResultPayload = {
            inputVersion: m.inputVersion,
            conclusion: m.conclusion,
            evidence: m.evidence,
            artifacts: m.artifacts,
            unresolved: m.unresolved,
            ...(m.metadata !== undefined ? { metadata: m.metadata } : {}),
            ...(m.capabilityGrantUses ? {capabilityGrantUses:m.capabilityGrantUses} : {}),
          };
          this.submittedResults.set(key, {
            taskId: m.taskId,
            attemptId: m.attemptId,
            inputVersion: m.inputVersion,
            resultMessageId: m.messageId,
            payloadCanonical: canonicalResultJson(payload),
            payload,
          });
        }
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
      submittedResults: Object.fromEntries(this.submittedResults.entries()),
    });
  }

  /**
   * Returns an Attempt-bound semantic result submitter for a known Attempt
   * (e.g. after Worker restart or out-of-band adapter trigger).
   * Trusted adapters may optionally bind `options.provenance` at handle creation.
   */
  getNativeResultDelivery(attemptId:string): "queued"|"recorded"|"unavailable"|undefined {
    return this.activeAttempts.get(attemptId)?.nativeUnresolvedDelivery;
  }

  getAttemptResultSubmitter(
    attemptId: string,
    options?: SemanticResultSubmitOptions,
  ): AttemptResultSubmitter | undefined {
    let boundProvenance: SemanticHostProvenance | undefined;
    if (options?.provenance !== undefined) {
      const checked = validateHostProvenance(options.provenance);
      if (!checked.ok) {
        throw new InvalidHostProvenanceError(checked.detail, checked.issues);
      }
      boundProvenance = checked.data;
    }
    const entry = this.activeAttempts.get(attemptId);
    if (!entry) return undefined;
    return this.createResultSubmitter(
      entry.taskId,
      attemptId,
      entry.inputVersion ?? 1,
      boundProvenance,
    );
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
        for (const pending of this.progressAcks.values()) if (pending.ws === ws) pending.settle();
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
      trackedAttempts: this.listNonTerminalTrackedAttempts(),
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
      this.applyRouterTerminalAttempts(msg.terminalAttempts);
      await this.flushOutbox();
      await this.performHttpSync();
      if (this.ws !== ws || !this.registered || this.stopped) return;
      this.startHeartbeatLoop(msg.heartbeatIntervalMs);
      onRegisteredResolved();
      return;
    }

    if (msg.type === "message.ack") {
      const pending = this.progressAcks.get(msg.targetMessageId);
      if (pending?.ws === ws) pending.settle(msg);
      if (msg.terminalAttempt) {
        this.applyRouterTerminalAttempts([msg.terminalAttempt], { persist: false });
      }
      const acked = this.outbox.get(msg.targetMessageId);
      this.outbox.delete(msg.targetMessageId);
      if ((acked?.type === "attempt.status" || acked?.type === "attempt.query_response") && acked.decodeFailureReceipt?.nativeReason) {
        const entry=this.activeAttempts.get(acked.attemptId);
        if (entry?.nativeUnresolvedReceipt &&
            canonicalResultJson(entry.nativeUnresolvedReceipt)===canonicalResultJson(acked.decodeFailureReceipt)) {
          const confirmed=msg.stage==="processed"||msg.stage==="duplicate";
          if (confirmed) entry.nativeUnresolvedDelivery="recorded";
          else if (entry.nativeUnresolvedDelivery!=="recorded") entry.nativeUnresolvedDelivery="unavailable";
        }
      }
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
        const waiters = this.ackWaiters.get(id);
        this.ackWaiters.delete(id);
        waiters?.forEach(done => done());
      }
      return;
    }

    await this.handleRouterCommand(msg, ws);
  }

  private startHeartbeatLoop(intervalMs: number): void {
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
    }
    this.heartbeatTimer = setInterval(() => {
      if (!this.isConnected()) return;
      for (const [attemptId, info] of this.activeAttempts.entries()) {
        if (info.terminal || info.observationWaitId) continue;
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
    const trackedAttempts = this.listNonTerminalTrackedAttempts();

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
          trackedAttempts,
        }),
      },
    );
    if (!res.ok) return;

    const json = await res.json();
    const parsed = WorkerSyncResponseSchema.safeParse(json);
    if (!parsed.success) return;

    this.applyRouterTerminalAttempts(parsed.data.terminalAttempts);
    for (const msg of parsed.data.pendingMessages) {
      await this.handleRouterCommand(msg);
    }
  }

  private async handleRouterCommand(
    msg: RouterToWorkerMessage,
    ws?: WebSocket,
  ): Promise<void> {
    // An HTTP sync copy cannot authorize a launch or consume the later
    // WebSocket query's identity. Only the originating socket can finish it.
    const progress = msg.type === "attempt.query" && msg.agentProgress ? msg : undefined;
    const release = msg.type === "attempt.append_input" && msg.agentObservationResume;
    if ((progress || release) && (!ws || this.ws !== ws || !this.isConnected() || this.stopped)) return;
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
    const id = this.extractAttemptId(msg);
    const recheck = progress?.messageId.startsWith("scan_recheck_") &&
      this.absentScans.get(progress.attemptId) === progress.taskId;
    if (id) this.absentScans.delete(id);
    for (const [attemptId, query] of this.progressQueries) {
      if (attemptId !== id && !(msg.type === "attempt.assign" && msg.packet.taskId === query.taskId)) continue;
      this.progressQueries.delete(attemptId);
      this.abortedAttempts.add(attemptId);
      for (const pending of this.progressAcks.values()) if (pending.attemptId === attemptId) pending.settle();
    }
    if (progress && !this.activeAttempts.has(progress.attemptId) &&
        (recheck || !this.abortedAttempts.has(progress.attemptId))) {
      this.progressQueries.set(progress.attemptId, progress);
    }
    if (msg.type === "attempt.cancel" || msg.type === "attempt.append_input") {
      for (const pending of this.progressAcks.values()) if (pending.attemptId === id) pending.settle();
    }
    this.inFlightInbound.add(msg.messageId);
    if (msg.type === "attempt.cancel") {
      const activeEntry = this.activeAttempts.get(msg.attemptId);
      if (activeEntry && activeEntry.taskId === msg.taskId) {
        activeEntry.cancelRequested = true;
      }
    } else if (msg.type === "attempt.append_input" && msg.substantive && !release) {
      const activeEntry = this.activeAttempts.get(msg.attemptId);
      if (activeEntry && activeEntry.taskId === msg.taskId && !activeEntry.nativeUnresolvedReceipt) {
        activeEntry.latestKnownInputVersion = Math.max(
          activeEntry.latestKnownInputVersion ?? activeEntry.inputVersion ?? 1,
          msg.inputVersion,
        );
      }
    }
    try {
      const attemptId = this.extractAttemptId(msg);
      if (attemptId) {
        await this.withAttemptLock(attemptId, () =>
          this.processRouterCommand(msg, ws),
        );
      } else {
        await this.processRouterCommand(msg);
      }
    } finally {
      if (progress && this.progressQueries.get(progress.attemptId) === progress) this.progressQueries.delete(progress.attemptId);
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
    ws?: WebSocket,
  ): Promise<void> {

    if (msg.type === "attempt.assign") {
      const { packet } = msg;
      this.markTaskAttemptsSuperseded(packet.taskId, packet.attemptId);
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
      if (existing?.nativeUnresolvedReceipt && existing.taskId === packet.taskId &&
          existing.nativeUnresolvedReceipt.inputVersion === packet.inputVersion) {
        const marker=existing.nativeUnresolvedReceipt;
        const pending: WorkerToRouterMessage={messageId:genMsgId("native"),timestamp:new Date().toISOString(),type:"attempt.status",
          taskId:packet.taskId,attemptId:packet.attemptId,kind:"unresolved_result",executionHandle:marker.externalJobId,decodeFailureReceipt:marker};
        this.seenInbound.set(msg.messageId,[pending]); await this.enqueueReliable(pending); return;
      }
      let existingExec: QueryAttemptResult | undefined;
      if (!existing?.terminal && this.adapter.capabilities.supportsQuery && this.adapter.queryAttempt) {
        const lookup = this.adapter.queryAttempt(packet.attemptId, existing?.executionHandle);
        // If the adapter is temporarily unavailable, reuse a known assignment
        // rather than discarding it or restarting an execution.
        existingExec = await (existing ? lookup.catch(() => undefined) : lookup);
      }
      if (packet.nativeResultRecovery && existingExec?.found && existingExec.querySupported && existingExec.state === "completed" && existingExec.decodeFailureReceipt?.nativeReason) {
        const marker = existingExec.decodeFailureReceipt;
        if (marker.inputVersion === packet.inputVersion && existingExec.executionHandle === marker.externalJobId &&
            (existingExec.inputVersion === undefined || existingExec.inputVersion === marker.inputVersion)) {
          const unresolved: WorkerToRouterMessage = {messageId: genMsgId("native"), timestamp: new Date().toISOString(), type: "attempt.status", taskId: packet.taskId, attemptId: packet.attemptId, kind: "unresolved_result", executionHandle: marker.externalJobId, decodeFailureReceipt: marker};
          this.upsertActiveAttempt(packet.attemptId, {taskId: packet.taskId, executionHandle: marker.externalJobId, terminal: true, inputVersion: marker.inputVersion, latestKnownInputVersion: marker.inputVersion, nativeUnresolvedReceipt: marker, nativeUnresolvedDelivery:"queued", nativeResultRecoveryEnabled:true});
          this.seenInbound.set(msg.messageId,[unresolved]);
          await this.enqueueReliable(unresolved);
          return;
        }
      }
      if (existingExec?.found && existingExec.querySupported && existingExec.state === "failed") {
        const marker = existingExec.decodeFailureReceipt;
        const handle = existingExec.executionHandle ?? existing?.executionHandle;
        const failedVersion = existingExec.inputVersion ?? packet.inputVersion;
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
          failed: true,
          inputVersion: failedVersion,
          latestKnownInputVersion: Math.max(
            existing?.latestKnownInputVersion ?? 0,
            failedVersion,
          ),
        });
        this.seenInbound.set(msg.messageId, [failed]);
        this.persistState();
        await this.enqueueReliable(failed);
        return;
      }
      // Guard against duplicate assignment of the same attemptId even with a new messageId
      if (existing) {
        if (existing.inputVersion === undefined) {
          existing.inputVersion = packet.inputVersion;
        }
        existing.latestKnownInputVersion = Math.max(
          existing.latestKnownInputVersion ?? existing.inputVersion,
          packet.inputVersion,
        );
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
        const boundVersion = Math.max(
          packet.inputVersion,
          existingExec.inputVersion ?? packet.inputVersion,
        );
        this.upsertActiveAttempt(packet.attemptId, {
          taskId: packet.taskId,
          executionHandle: handle,
          terminal: isTerminal,
          inputVersion: boundVersion,
          latestKnownInputVersion: boundVersion,
          ...(packet.nativeResultRecovery ? {nativeResultRecoveryEnabled:true as const} : {}),
          ...(existingExec.state === "cancelled" ? { cancelRequested: true } : {}),
          ...(existingExec.state === "failed" ? { failed: true } : {}),
        });
        const callbacks = this.createCallbacks(packet.taskId, packet.attemptId, undefined, boundVersion);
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

      if (packet.priorAttempt && packet.priorAttempt.workerId !== this.workerId) {
        const rejectMsg: WorkerToRouterMessage = {
          messageId: genMsgId("acc"),
          timestamp: new Date().toISOString(),
          type: "attempt.accept",
          taskId: packet.taskId,
          attemptId: packet.attemptId,
          inReplyTo: msg.messageId,
          accepted: false,
          reason: "priorAttempt workerId does not match this worker",
        };
        this.seenInbound.set(msg.messageId, [rejectMsg]);
        this.persistState();
        await this.enqueueReliable(rejectMsg);
        return;
      }

      if (packet.childWriteLease && (!this.adapter.capabilities.supportsChildWriteLeases ||
          !this.adapter.capabilities.supportsQuery || packet.childWriteLease.operationId !== packet.attemptId ||
          Date.now() >= Date.parse(packet.childWriteLease.startBefore) ||
          packet.authScope.mode !== "write_scoped" ||
          !packet.childWriteLease.resources.every(resource =>
            packet.authScope.allowedResources.includes(resource) && this.adapter.capabilities.resources.includes(resource)))) {
        const reject: WorkerToRouterMessage = {messageId:genMsgId("acc"),timestamp:new Date().toISOString(),
          type:"attempt.accept",taskId:packet.taskId,attemptId:packet.attemptId,inReplyTo:msg.messageId,
          accepted:false,preExecutionRejected:true,reason:"write-resource start contract unavailable"};
        this.abortedAttempts.add(packet.attemptId);
        this.seenInbound.set(msg.messageId,[reject]);this.persistState();await this.enqueueReliable(reject);return;
      }
      if (
        packet.monetaryReservation &&
        (!this.adapter.capabilities.supportsMonetaryCaps ||
          !this.adapter.capabilities.supportsQuery ||
          packet.monetaryReservation.taskId !== packet.taskId ||
          packet.monetaryReservation.operationId !== packet.attemptId ||
          packet.monetaryReservation.inputVersion !== packet.inputVersion ||
          packet.monetaryReservation.maxAmount <= 0 ||
          Date.now() >= Date.parse(packet.monetaryReservation.expiresAt))
      ) {
        const reject: WorkerToRouterMessage = {
          messageId: genMsgId("acc"),
          timestamp: new Date().toISOString(),
          type: "attempt.accept",
          taskId: packet.taskId,
          attemptId: packet.attemptId,
          inReplyTo: msg.messageId,
          accepted: false,
          preExecutionRejected: true,
          reason: "monetary spend limit contract unavailable",
        };
        this.abortedAttempts.add(packet.attemptId);
        this.seenInbound.set(msg.messageId, [reject]);
        this.persistState();
        await this.enqueueReliable(reject);
        return;
      }
      if(packet.capabilityGrants?.length && (!this.adapter.capabilities.supportsCapabilityGrants ||
          packet.capabilityGrants.some(g=>Date.now()>=Date.parse(g.request.expiresAt) ||
            g.taskId!==packet.taskId || g.request.inputVersion!==packet.inputVersion || g.request.phase!==packet.phase ||
            (g.request.attemptId && g.request.attemptId!==packet.attemptId)))) {
        const reject:WorkerToRouterMessage={messageId:genMsgId("acc"),timestamp:new Date().toISOString(),
          type:"attempt.accept",taskId:packet.taskId,attemptId:packet.attemptId,inReplyTo:msg.messageId,
          accepted:false,reason:"capability grant unavailable"};
        this.seenInbound.set(msg.messageId,[reject]);this.persistState();await this.enqueueReliable(reject);return;
      }
      if(packet.nativeResultProtectionSha256 && (!this.adapter.capabilities.supportsProtectedNativeResultRecovery ||
          !this.adapter.capabilities.supportsQuery)) {
        const reject:WorkerToRouterMessage={messageId:genMsgId("acc"),timestamp:new Date().toISOString(),
          type:"attempt.accept",taskId:packet.taskId,attemptId:packet.attemptId,inReplyTo:msg.messageId,
          accepted:false,reason:"protected native recovery capability unavailable"};
        this.seenInbound.set(msg.messageId,[reject]);this.persistState();await this.enqueueReliable(reject);return;
      }
      const wsAtStart = this.ws;
      const invocation = { active: true };
      const needs = packet.requiredDynamicResources;
      const snapshot = this.dynamicResources;
      const haveResources = !needs?.length || (snapshot && snapshot.ws === this.ws &&
        performance.now() < snapshot.expiresAt && needs.every(label => snapshot.labels.has(label)));
      if (haveResources) {
        this.upsertActiveAttempt(packet.attemptId, {
          taskId: packet.taskId,
          terminal: false,
          inputVersion: packet.inputVersion,
          latestKnownInputVersion: packet.inputVersion,
          ...(packet.nativeResultRecovery ? {nativeResultRecoveryEnabled:true as const} : {}),
        });
      }
      const preStartBinding = haveResources ? { packet, wsAtStart, invocation } : undefined;
      const callbacks = this.createCallbacks(
        packet.taskId,
        packet.attemptId,
        packet.inputVersion,
        packet.inputVersion,
        packet.nativeResultRecovery,
        preStartBinding,
      );
      let outcome: Awaited<ReturnType<WorkerClientOptions["adapter"]["startAttempt"]>>;
      try {
        if (!haveResources || !preStartBinding) {
          outcome = { accepted: false, rejectionCode: "dynamic_resources_unavailable" as const };
        } else if (this.requirePreStartAuthorization) {
          const authCheck = await this.recheckAttemptAuthorization(preStartBinding);
          if (!authCheck.allowed) {
            outcome = {
              accepted: false,
              preExecutionRejected: true as const,
              reason: authCheck.reason
                ? `pre-start authorization ${authCheck.status}:${authCheck.reason}`
                : `pre-start authorization ${authCheck.status}`,
            };
          } else if (needs?.length && (
            this.dynamicResources !== snapshot ||
            !snapshot ||
            snapshot.ws !== this.ws ||
            performance.now() >= snapshot.expiresAt ||
            !needs.every(label => snapshot.labels.has(label))
          )) {
            outcome = { accepted: false, rejectionCode: "dynamic_resources_unavailable" as const };
          } else {
            outcome = await this.adapter.startAttempt(packet, callbacks);
          }
        } else {
          outcome = await this.adapter.startAttempt(packet, callbacks);
        }
      } finally {
        invocation.active = false;
      }
      const dynamicMiss = !outcome.accepted && outcome.rejectionCode === "dynamic_resources_unavailable";
      // A handle means an external action may already exist. Preserve it and
      // reconcile as accepted rather than advertising a safe-to-retry rejection.
      const accepted = outcome.accepted || ((dynamicMiss || outcome.preExecutionRejected === true) && !!outcome.executionHandle);
      const noStart = !accepted && !dynamicMiss && outcome.preExecutionRejected === true &&
        outcome.executionHandle === undefined;
      if (noStart) this.abortedAttempts.add(packet.attemptId);
      if (dynamicMiss) {
        if (!accepted) this.abortedAttempts.add(packet.attemptId);
        if (this.dynamicResources === snapshot) this.dynamicResources = null;
      }
      if (accepted) {
        const currentEntry = this.activeAttempts.get(packet.attemptId);
        this.upsertActiveAttempt(packet.attemptId, {
          taskId: packet.taskId,
          executionHandle: outcome.executionHandle,
          terminal: currentEntry?.terminal ?? false,
          inputVersion: currentEntry?.inputVersion ?? packet.inputVersion,
          latestKnownInputVersion: currentEntry?.latestKnownInputVersion ?? packet.inputVersion,
        });
      } else if (haveResources) {
        this.activeAttempts.delete(packet.attemptId);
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
        ...(noStart ? { preExecutionRejected: true as const } : {}),
      };
      this.seenInbound.set(msg.messageId, [acceptMsg]);
      this.persistState();
      await this.enqueueReliable(acceptMsg);
      return;
    }

    if (msg.type === "attempt.append_input") {
      if (msg.agentObservationResume) {
        if (ws) await this.prepareObservation(msg, ws);
        return;
      }
      const entry = this.activeAttempts.get(msg.attemptId);
      if (entry?.nativeUnresolvedReceipt) {
        const ack:WorkerToRouterMessage={messageId:genMsgId("ack"),timestamp:new Date().toISOString(),type:"message.ack",
          targetMessageId:msg.messageId,stage:"rejected",detail:"native output is awaiting independent review",attemptId:msg.attemptId,inputVersion:msg.inputVersion};
        this.seenInbound.set(msg.messageId,[ack]); await this.enqueueReliable(ack); return;
      }
      if (entry && msg.substantive) {
        entry.latestKnownInputVersion = Math.max(
          entry.latestKnownInputVersion ?? entry.inputVersion ?? 1,
          msg.inputVersion,
        );
      }
      if (
        !this.adapter.capabilities.supportsAppendInput ||
        (msg.agentQuestionCorrection && !this.adapter.capabilities.supportsQuestionCorrection) ||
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

      const boundVersion = msg.substantive
        ? Math.max(entry?.inputVersion ?? 1, msg.inputVersion)
        : (entry?.inputVersion ?? msg.inputVersion);
      const resultSubmitter = this.createResultSubmitter(msg.taskId, msg.attemptId, boundVersion);
      let result: AppendInputResult;
      if (msg.substantive) {
        this.pendingAppendInputVersions.set(msg.attemptId, boundVersion);
      }
      try {
        const payload = {
          taskId: msg.taskId,
          attemptId: msg.attemptId,
          inputVersion: msg.inputVersion,
          content: msg.content,
          substantive: msg.substantive,
          inReplyToRequestId: msg.inReplyToRequestId,
          ...(msg.agentQuestionCorrection && { agentQuestionCorrection: true as const }),
          ...(msg.observationRevision !== undefined && { observationRevision: msg.observationRevision }),
          resultSubmitter,
        } as DeliveredAppendInputPayload;
        Object.defineProperty(payload, "deliveryId", {
          value: msg.messageId,
          enumerable: true,
          writable: false,
          configurable: false,
        });
        result = await this.adapter.appendInput(payload);
      } finally {
        if (msg.substantive) {
          this.pendingAppendInputVersions.delete(msg.attemptId);
        }
      }

      if (
        entry &&
        msg.substantive &&
        (result.stage === "received" ||
          result.stage === "submitted" ||
          result.stage === "processed")
      ) {
        entry.inputVersion = boundVersion;
        delete entry.observationWaitId;
        if (
          !entry.cancelRequested &&
          !entry.supersededByAttemptId &&
          !entry.failed &&
          !this.submittedResults.has(this.submittedResultKey(msg.attemptId, boundVersion))
        ) {
          entry.terminal = false;
        }
      }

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
        (!this.adapter.capabilities.supportsQuery || !this.adapter.queryAttempt) &&
        !this.activeAttempts.get(msg.attemptId)?.nativeUnresolvedReceipt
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

      const localNative = this.activeAttempts.get(msg.attemptId);
      let q: QueryAttemptResult = localNative?.nativeUnresolvedReceipt &&
        localNative.taskId === msg.taskId && (!msg.executionHandle || msg.executionHandle === localNative.executionHandle)
        ? {found:true,querySupported:true,state:"completed",executionHandle:localNative.executionHandle,
          inputVersion:localNative.nativeUnresolvedReceipt.inputVersion,decodeFailureReceipt:localNative.nativeUnresolvedReceipt}
        : this.adapter.queryAttempt ? await this.adapter.queryAttempt(msg.attemptId,msg.executionHandle) : {found:false,querySupported:false};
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
      if (msg.agentProgress && ws && !q.found && q.querySupported && !localNative &&
          await this.prepareProgress(msg, ws)) return;
      const wait = msg.agentWait;
      if (wait && !q.found && q.querySupported && !localNative && !this.abortedAttempts.has(msg.attemptId) &&
          this.adapter.capabilities.supportsResume && wait.packet.taskId === msg.taskId && wait.packet.attemptId === msg.attemptId &&
          msg.executionHandle === msg.attemptId &&
          this.adapter.restoreWaiting?.(wait, this.createCallbacks(msg.taskId, msg.attemptId, undefined, wait.packet.inputVersion))) {
        q = { found: true, querySupported: true, state: "waiting", executionHandle: msg.executionHandle,
          inputVersion: wait.packet.inputVersion, lastCheckpointId: wait.requestId };
      }
      if (q.found && q.querySupported) {
        const prev = this.activeAttempts.get(msg.attemptId);
        const boundVersion = q.inputVersion ?? prev?.inputVersion ?? 1;
        const handle = q.executionHandle ?? msg.executionHandle;
        const alreadyConfirmedTerminal = Boolean(
          prev?.terminal &&
            (prev.cancelRequested || prev.failed || prev.supersededByAttemptId),
        );
        const isTerminal =
          alreadyConfirmedTerminal ||
          q.state === "completed" ||
          q.state === "failed" ||
          q.state === "cancelled";
        this.upsertActiveAttempt(msg.attemptId, {
          taskId: msg.taskId,
          executionHandle: handle,
          terminal: isTerminal,
          inputVersion: boundVersion,
          latestKnownInputVersion: Math.max(
            prev?.latestKnownInputVersion ?? boundVersion,
            boundVersion,
          ),
          ...(q.state === "cancelled" ? { cancelRequested: true } : {}),
          ...(q.state === "failed" ? { failed: true } : {}),
          ...(q.state === "completed" && q.decodeFailureReceipt?.nativeReason &&
            q.decodeFailureReceipt.nativeOperation && q.decodeFailureReceipt.externalJobId===handle &&
            q.inputVersion===q.decodeFailureReceipt.inputVersion && !q.result ?
              {nativeUnresolvedReceipt:q.decodeFailureReceipt,nativeUnresolvedDelivery:prev?.nativeUnresolvedDelivery??"queued"} : {}),
        });
        if (
          !isTerminal &&
          (q.state === "running" || q.state === "waiting") &&
          this.adapter.attachAttempt
        ) {
          await this.adapter.attachAttempt(
            {
              taskId: msg.taskId,
              attemptId: msg.attemptId,
              executionHandle: handle,
            },
            this.createCallbacks(msg.taskId, msg.attemptId, undefined, boundVersion),
          );
        }
      }
      if (
        !q.found &&
        q.querySupported &&
        !this.activeAttempts.has(msg.attemptId)
      ) {
        // Tombstone attemptId so any delayed/stale attempt.assign for it cannot start a duplicate execution
        if (ws && !msg.agentProgress && !msg.agentWait && this.adapter.prepareProgress &&
            msg.executionHandle === msg.attemptId && !this.abortedAttempts.has(msg.attemptId)) {
          this.absentScans.set(msg.attemptId, msg.taskId);
        }
        this.abortedAttempts.add(msg.attemptId);
        this.persistState();
      }
      const submittedRecord =
        q.found && q.querySupported && q.state === "completed"
          ? this.findSubmittedResult(msg.attemptId, q.inputVersion ?? q.result?.inputVersion)
          : undefined;
      const queryResult =
        q.state === "failed"
          ? undefined
          : q.result ??
            (q.found &&
            q.querySupported &&
            q.state === "completed"
              ? (outboxResult
                  ? {
                      inputVersion: outboxResult.inputVersion,
                      conclusion: outboxResult.conclusion,
                      evidence: outboxResult.evidence,
                      artifacts: outboxResult.artifacts,
                      unresolved: outboxResult.unresolved,
                      metadata: outboxResult.metadata,
                    }
                  : submittedRecord?.payload)
              : undefined);
      const preferredResultId =
        outboxResult && outboxResult.inputVersion === queryResult?.inputVersion
          ? outboxResult.messageId
          : submittedRecord &&
              queryResult &&
              canonicalResultJson(queryResult) === submittedRecord.payloadCanonical
            ? submittedRecord.resultMessageId
            : undefined;
      const resultMessageId = queryResult
        ? this.getOrCreateResultMessageId(
            msg.taskId,
            msg.attemptId,
            queryResult.inputVersion,
            preferredResultId,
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
          q.found && q.querySupported && (q.state === "failed" || (q.state === "completed" && q.decodeFailureReceipt?.nativeReason))
            ? q.decodeFailureReceipt
            : undefined,
      };
      this.seenInbound.set(msg.messageId, [resp]);
      this.persistState();
      await this.enqueueReliable(resp);
      return;
    }

    if (msg.type === "attempt.cancel") {
      const activeEntry = this.activeAttempts.get(msg.attemptId);
      if (activeEntry) {
        activeEntry.cancelRequested = true;
      }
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
        this.persistState();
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

  // These exchanges are bound to the current socket, never the replay
  // outbox. An ordinary delivery waiter also fires on a negative ACK.
  private sendProgress(ws: WebSocket, frame: WorkerToRouterMessage & { attemptId: string },
      current: () => boolean, signal?: AbortSignal): Promise<boolean> {
    if (Array.from(this.progressAcks.values()).some(p => p.attemptId === frame.attemptId)) return Promise.resolve(false);
    const body = JSON.stringify(frame);
    return new Promise(resolve => {
      let sent = false;
      const valid = () => !signal?.aborted && this.ws === ws && this.isConnected() && !this.stopped && current();
      const stop = () => settle();
      const timer = setTimeout(stop, 2500);
      const settle = (ack?: RouterMessageAck) => {
        if (!this.progressAcks.delete(frame.messageId)) return;
        clearTimeout(timer);
        signal?.removeEventListener("abort", stop);
        resolve(sent && !!ack && !ack.terminalAttempt && valid() &&
          (ack.stage === "processed" || (frame.type === "attempt.status" && ack.stage === "duplicate")));
      };
      this.progressAcks.set(frame.messageId, { ws, attemptId: frame.attemptId, settle });
      signal?.addEventListener("abort", stop, { once: true });
      void (async () => {
        if (!valid() || await this.hooks?.onBeforeSend?.(structuredClone(frame)) === false ||
            !this.progressAcks.has(frame.messageId) || !valid()) return stop();
        sent = true;
        ws.send(body, error => { if (error) stop(); });
      })().catch(stop);
    });
  }

  private async prepareObservation(message: AttemptAppendInputMessage, ws: WebSocket) {
    const { taskId, attemptId, inputVersion, agentObservationResume: release } = message;
    const prior = this.activeAttempts.get(attemptId);
    const current = () => this.ws === ws && this.isConnected() && !this.stopped &&
      this.activeAttempts.get(attemptId) === prior && !this.abortedAttempts.has(attemptId) &&
      !this.findOutboxResult(attemptId) && !this.findSubmittedResult(attemptId) &&
      !this.pendingAppendInputVersions.has(attemptId) && (!prior || (prior.taskId === taskId &&
        prior.observationWaitId === release?.checkpointId && prior.inputVersion === release?.saved.inputVersion &&
        prior.latestKnownInputVersion === prior.inputVersion && !prior.terminal && !prior.cancelRequested &&
        !prior.failed && !prior.supersededByAttemptId));
    let finish;
    if (release && current() && this.adapter.capabilities.supportsObservationWait) {
      try {
        finish = this.adapter.prepareObservation?.(message, this.createCallbacks(taskId, attemptId, undefined, inputVersion));
      } catch { /* Invalid or incompatible checkpoint. */ }
    }
    let approved = false;
    try {
      // An old receipt, including an HTTP sync copy, cannot authorize launch.
      this.seenInbound.set(message.messageId, []);
      this.persistState();
      const ack = { messageId: genMsgId("ack"), timestamp: new Date().toISOString(), type: "message.ack" as const,
        targetMessageId: message.messageId, attemptId, inputVersion };
      if (!finish) {
        await this.sendEphemeral({ ...ack, stage: "rejected" }, ws);
        return;
      }
      if (await this.sendProgress(ws, { ...ack, stage: "processed" }, current) && current()) {
        this.upsertActiveAttempt(attemptId, { taskId, executionHandle: attemptId, inputVersion,
          latestKnownInputVersion: inputVersion, terminal: false });
        this.persistState();
        approved = true;
      }
    } finally { finish?.(approved); }
  }

  private async prepareProgress(query: AttemptQueryMessage, ws: WebSocket): Promise<boolean> {
    const { taskId, attemptId, agentProgress: value } = query;
    const current = () => this.progressQueries.get(attemptId) === query && this.ws === ws &&
      this.isConnected() && !this.stopped && !this.activeAttempts.has(attemptId) &&
      !this.findOutboxResult(attemptId) && !this.findSubmittedResult(attemptId) &&
      !this.pendingAppendInputVersions.has(attemptId);
    if (!value || !current() || !this.adapter.capabilities.supportsResume || !this.adapter.prepareProgress ||
        query.agentWait || query.executionHandle !== attemptId ||
        value.packet.taskId !== taskId || value.packet.attemptId !== attemptId ||
        value.packet.authScope.mode !== "read_only" || value.packet.childWriteLease ||
        value.packet.capabilityGrants || value.packet.monetaryReservation || value.packet.nativeResultRecovery) return false;
    const { inputVersion } = value.packet;
    const checkpointId = "agent-progress:" + value.marker.binding;
    const { ownerId } = value;
    let prepared;
    try {
      prepared = this.adapter.prepareProgress(value, this.createCallbacks(taskId, attemptId, undefined, inputVersion));
    } catch { return false; }
    if (!prepared) return false;
    let approved = false;
    try {
      const response = {
        type: "attempt.query_response" as const, messageId: genMsgId("qres"), timestamp: new Date().toISOString(),
        inReplyTo: query.messageId, queryId: query.queryId, attemptId, state: "running" as const,
        found: true, querySupported: true, executionHandle: attemptId, inputVersion, lastCheckpointId: checkpointId,
        agentResume: { instanceId: prepared.instanceId, ownerId, checkpointId },
      };
      if (!WorkerToRouterMessageSchema.safeParse(response).success) return false;
      // Never resend this claim. A replayed receipt cannot authorize a new
      // invocation, including when the Worker state store survives a crash.
      this.abortedAttempts.add(attemptId);
      this.seenInbound.set(query.messageId, []);
      this.persistState();
      if (await this.sendProgress(ws, response, current) && current()) {
        this.abortedAttempts.delete(attemptId);
        this.upsertActiveAttempt(attemptId, { taskId, executionHandle: attemptId,
          inputVersion, latestKnownInputVersion: inputVersion, terminal: false });
        this.persistState();
        approved = true;
      }
    } catch { this.abortedAttempts.add(attemptId); }
    finally {
      try { await prepared.finish(approved); } catch { /* Never repeat an uncertain invocation. */ }
    }
    return true;
  }

  private waitForAck(id: string, signal?: AbortSignal) {
    return new Promise<void>((resolve, reject) => {
      signal?.throwIfAborted();
      const waiters = this.ackWaiters.get(id) ?? new Set<() => void>();
      const done = () => {
        signal?.removeEventListener("abort", abort);
        resolve();
      };
      const abort = () => {
        waiters.delete(done);
        if (!waiters.size) this.ackWaiters.delete(id);
        reject(new Error("Unconfirmed agent input"));
      };
      signal?.addEventListener("abort", abort, { once: true });
      waiters.add(done);
      this.ackWaiters.set(id, waiters);
    });
  }

  private async readAgentOriginal(taskId: string, attemptId: string, version: number, revision: number, parent: AbortSignal) {
    const ws = this.ws;
    const signal = AbortSignal.any([parent, AbortSignal.timeout(2500)]);
    const current = () => {
      const entry = this.activeAttempts.get(attemptId);
      if (signal.aborted || !this.isConnected() || this.ws !== ws || this.stopped ||
          entry?.taskId !== taskId || entry.inputVersion !== version || entry.latestKnownInputVersion !== version ||
          entry.terminal || entry.cancelRequested || entry.supersededByAttemptId || entry.failed) {
        throw new Error("Original input unavailable");
      }
    };
    current();
    // The HTTP read must not overtake acceptance or a processed append on
    // the WebSocket. Wait for the actual Router receipts, never a timer guess.
    for (const msg of this.outbox.values()) {
      if ((msg.type !== "attempt.accept" && msg.type !== "message.ack" && msg.type !== "attempt.query_response") ||
          msg.attemptId !== attemptId) continue;
      await this.waitForAck(msg.messageId, signal);
      current();
    }
    const requestId = crypto.randomUUID();
    const [w, t, a] = [this.workerId, taskId, attemptId].map(encodeURIComponent);
    const path = "/api/v1/workers/" + w + "/tasks/" + t + "/attempts/" + a + "/original";
    const response = await fetch(this.routerUrl + path + "?inputVersion=" + version + "&revision=" + revision + "&requestId=" + requestId, {
      headers: { Authorization: "Bearer " + this.authToken }, redirect: "error", cache: "no-store", signal,
    });
    if (!response.ok) throw new Error("Original input unavailable");
    const data = WorkerOriginalSchema.parse(await response.json());
    current();
    if (data.workerId !== this.workerId || data.taskId !== taskId || data.attemptId !== attemptId ||
        data.inputVersion !== version || data.original.inputVersion !== revision || data.requestId !== requestId) {
      throw new Error("Mismatched original input");
    }
    return data.original;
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

  private isPreStartLocallyCurrent(
    binding: { packet: TaskPacket; wsAtStart: WebSocket | null; invocation: { active: boolean } },
  ): boolean {
    const { packet, wsAtStart, invocation } = binding;
    if (
      !invocation.active ||
      this.stopped ||
      this.abortedAttempts.has(packet.attemptId) ||
      wsAtStart === null ||
      this.ws !== wsAtStart ||
      !this.registered ||
      wsAtStart.readyState !== WebSocket.OPEN
    ) {
      return false;
    }
    const entry = this.activeAttempts.get(packet.attemptId);
    if (
      !entry ||
      entry.taskId !== packet.taskId ||
      entry.executionHandle !== undefined ||
      entry.terminal ||
      entry.cancelRequested ||
      entry.supersededByAttemptId ||
      entry.failed ||
      entry.nativeUnresolvedReceipt !== undefined ||
      entry.nativeUnresolvedDelivery !== undefined ||
      entry.inputVersion !== packet.inputVersion ||
      entry.latestKnownInputVersion !== packet.inputVersion ||
      this.findSubmittedResult(packet.attemptId, packet.inputVersion) !== undefined ||
      this.pendingAppendInputVersions.has(packet.attemptId)
    ) {
      return false;
    }
    for (const m of this.outbox.values()) {
      if (
        (m.type === "attempt.result" && m.attemptId === packet.attemptId) ||
        (m.type === "attempt.accept" && m.attemptId === packet.attemptId) ||
        (m.type === "attempt.status" &&
          m.attemptId === packet.attemptId &&
          (m.kind === "started" || m.kind === "progress" || m.kind === "failed" || m.kind === "unresolved_result"))
      ) {
        return false;
      }
    }
    return true;
  }

  private async recheckAttemptAuthorization(
    binding: { packet: TaskPacket; wsAtStart: WebSocket | null; invocation: { active: boolean } },
    callerSignal?: AbortSignal,
  ): Promise<WorkerAttemptAuthorizationCheckResult> {
    const { packet } = binding;
    if (callerSignal?.aborted) {
      return { allowed: false, status: "unavailable" };
    }
    if (!this.isPreStartLocallyCurrent(binding)) {
      return { allowed: false, status: "conflict" };
    }
    const expectedScopeSha = authScopeSha256(packet.authScope);
    const requestId = `preauth_${crypto.randomUUID().replace(/-/g, "")}`;
    const w = encodeURIComponent(this.workerId);
    const t = encodeURIComponent(packet.taskId);
    const a = encodeURIComponent(packet.attemptId);
    const startedAtMs = performance.now();
    const signal = callerSignal
      ? AbortSignal.any([callerSignal, AbortSignal.timeout(2_500)])
      : AbortSignal.timeout(2_500);
    try {
      const response = await fetch(
        `${this.routerUrl}/api/v1/workers/${w}/tasks/${t}/attempts/${a}/authorization?inputVersion=${packet.inputVersion}&requestId=${encodeURIComponent(requestId)}`,
        {
          headers: { Authorization: `Bearer ${this.authToken}` },
          redirect: "error",
          cache: "no-store",
          signal,
        },
      );
      if (response.status === 409) {
        return { allowed: false, status: "conflict" };
      }
      if (!response.ok) {
        return { allowed: false, status: "unavailable" };
      }
      const parsed = WorkerAttemptAuthorizationResponseSchema.safeParse(await response.json());
      if (signal.aborted || callerSignal?.aborted || performance.now() - startedAtMs >= 2_500) {
        return { allowed: false, status: "unavailable" };
      }
      if (
        !parsed.success ||
        parsed.data.workerId !== this.workerId ||
        parsed.data.taskId !== packet.taskId ||
        parsed.data.attemptId !== packet.attemptId ||
        parsed.data.inputVersion !== packet.inputVersion ||
        parsed.data.dispatchedInputVersion !== packet.inputVersion ||
        parsed.data.phase !== packet.phase ||
        parsed.data.authScopeSha256 !== expectedScopeSha ||
        parsed.data.requestId !== requestId
      ) {
        return { allowed: false, status: "rejected_response" };
      }
      if (!this.isPreStartLocallyCurrent(binding)) {
        return { allowed: false, status: "conflict" };
      }
      if (parsed.data.status === "allowed") {
        return { allowed: true, status: "allowed", response: parsed.data };
      }
      if (parsed.data.status === "denied") {
        return {
          allowed: false,
          status: "denied",
          ...(parsed.data.reason !== undefined ? { reason: parsed.data.reason } : {}),
          response: parsed.data,
        };
      }
      return {
        allowed: false,
        status: parsed.data.status,
        response: parsed.data,
      };
    } catch {
      return { allowed: false, status: "unavailable" };
    }
  }

  private createCallbacks(
    taskId: string,
    attemptId: string,
    dispatchedInputVersion?: number,
    submitterInputVersion = dispatchedInputVersion ?? 1,
    nativeEnabled?: true,
    preStartBinding?: { packet: TaskPacket; wsAtStart: WebSocket | null; invocation: { active: boolean } },
  ): WorkerExecutionCallbacks {
    const resultSubmitter = this.createResultSubmitter(
      taskId,
      attemptId,
      submitterInputVersion,
    );
    return {
      ...((nativeEnabled || this.activeAttempts.get(attemptId)?.nativeResultRecoveryEnabled) ? {nativeResultRecoveryEnabled:true as const} : {}),
      readAgentOriginal: (version, revision, signal) => this.readAgentOriginal(taskId, attemptId, version, revision, signal),
      commitAgentObservationWait: async (inputVersion, checkpointId, checkpoint, signal) => {
        const ws = this.ws;
        const entry = this.activeAttempts.get(attemptId);
        const current = () => !!entry && this.activeAttempts.get(attemptId) === entry && entry.taskId === taskId &&
          entry.executionHandle === attemptId && entry.inputVersion === inputVersion && entry.latestKnownInputVersion === inputVersion &&
          !entry.terminal && !entry.cancelRequested && !entry.supersededByAttemptId && !entry.failed &&
          !this.abortedAttempts.has(attemptId) && !this.pendingAppendInputVersions.has(attemptId) &&
          !this.findSubmittedResult(attemptId);
        if (!ws || !entry || !current() || !checkpoint.suspended) return false;
        entry.observationWaitId = checkpointId;
        const committed = await this.sendProgress(ws, {
          type: "attempt.status", messageId: genMsgId("park"), timestamp: new Date().toISOString(),
          taskId, attemptId, kind: "progress", executionHandle: attemptId, checkpointId,
          agentObservationWait: { inputVersion, checkpoint: { ...checkpoint, suspended: true } },
        }, current, signal);
        if (!committed || !current() || signal.aborted) return false;
        this.activeAttempts.delete(attemptId);
        this.persistState();
        return true;
      },
      commitAgentProgress: async (marker, signal) => {
        const ws = this.ws;
        const current = () => {
          const entry = this.activeAttempts.get(attemptId);
          return !!entry && entry.taskId === taskId && entry.executionHandle === attemptId &&
            entry.inputVersion === submitterInputVersion && entry.latestKnownInputVersion === submitterInputVersion &&
            !entry.terminal && !entry.cancelRequested && !entry.supersededByAttemptId && !entry.failed &&
            !this.abortedAttempts.has(attemptId) && !this.pendingAppendInputVersions.has(attemptId) &&
            !this.findSubmittedResult(attemptId);
        };
        const agentProgress = AgentProgressMarkerSchema.parse(marker);
        if (!ws || !current() || !await this.sendProgress(ws, {
          type: "attempt.status", messageId: genMsgId("prog"), timestamp: new Date().toISOString(),
          taskId, attemptId, kind: "progress", executionHandle: attemptId, agentProgress,
          checkpointId: "agent-progress:" + agentProgress.binding,
        }, current, signal) || this.ws !== ws || signal.aborted || !current()) throw new Error("Unconfirmed agent progress");
      },
      assertNativeOutputBinding: (externalJobId) => {
        const entry=this.activeAttempts.get(attemptId);
        if (!entry?.nativeResultRecoveryEnabled || entry.taskId!==taskId || entry.executionHandle!==externalJobId ||
            entry.inputVersion!==submitterInputVersion || entry.latestKnownInputVersion!==submitterInputVersion ||
            entry.cancelRequested || entry.supersededByAttemptId || entry.failed ||
            (entry.terminal && !entry.nativeUnresolvedReceipt && !this.findSubmittedResult(attemptId,submitterInputVersion)))
          throw new Error("native output does not bind the current execution");
      },
      ...(dispatchedInputVersion === undefined ? {} : {
        readAttemptAdvice: () => this.readAttemptAdvice(taskId, attemptId, dispatchedInputVersion),
      }),
      ...(preStartBinding === undefined ? {} : {
        recheckAttemptAuthorization: (opts?: { signal?: AbortSignal }) =>
          this.recheckAttemptAuthorization(preStartBinding, opts?.signal),
      }),
      resultSubmitter,
      reportStarted: async (executionHandle?: string) => {
        if (preStartBinding) preStartBinding.invocation.active = false;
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
        if (preStartBinding) preStartBinding.invocation.active = false;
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
          ...(opts.agentCheckpoint && { agentCheckpoint: opts.agentCheckpoint }),
        });
      },
      deliverResult: async (result: AttemptResultPayload, options) => {
        if (this.activeAttempts.get(attemptId)?.nativeUnresolvedReceipt) throw new Error("native delivery already recorded");
        if (preStartBinding) preStartBinding.invocation.active = false;
        const messageId = this.getOrCreateResultMessageId(
          taskId,
          attemptId,
          result.inputVersion,
        );
        const recordKey = this.submittedResultKey(attemptId, result.inputVersion);
        if (!this.submittedResults.has(recordKey)) {
          this.submittedResults.set(recordKey, {
            taskId,
            attemptId,
            inputVersion: result.inputVersion,
            resultMessageId: messageId,
            payloadCanonical: canonicalResultJson(result),
            payload: result,
          });
        }
        const existingOutbox = this.outbox.get(messageId);
        if (
          existingOutbox?.type === "attempt.result" &&
          existingOutbox.attemptId === attemptId &&
          existingOutbox.inputVersion === result.inputVersion
        ) {
          this.persistState();
          await this.trySendOutboxMsg(existingOutbox);
        } else await this.enqueueReliable({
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
          ...(result.capabilityGrantUses ? {capabilityGrantUses:result.capabilityGrantUses} : {}),
        });
        if (options?.waitForAck && this.outbox.has(messageId)) {
          await this.waitForAck(messageId);
        }
      },
      reportUnresolvedResult: async (raw) => {
        const receipt = DeliveredResultReceiptSchema.parse(raw);
        const entry = this.activeAttempts.get(attemptId);
        if (entry?.nativeUnresolvedReceipt && entry.taskId === taskId) {
          if (canonicalResultJson(entry.nativeUnresolvedReceipt) !== canonicalResultJson(receipt))
            throw new Error("conflicting native delivery receipt");
          const pending = Array.from(this.outbox.values()).find(m => m.type === "attempt.status" &&
            m.attemptId === attemptId && m.kind === "unresolved_result");
          if (pending) await this.trySendOutboxMsg(pending);
          return entry.nativeUnresolvedDelivery??"queued";
        }
        if (!receipt.nativeReason || !receipt.nativeOperation || !entry?.nativeResultRecoveryEnabled || entry.taskId !== taskId || entry.terminal ||
            entry.cancelRequested || entry.supersededByAttemptId || entry.executionHandle !== receipt.externalJobId ||
            receipt.inputVersion !== submitterInputVersion || entry.inputVersion !== receipt.inputVersion ||
            entry.latestKnownInputVersion !== receipt.inputVersion || this.findSubmittedResult(attemptId, receipt.inputVersion))
          throw new Error("native unresolved result does not bind the current execution");
        entry.terminal = true;
        entry.nativeUnresolvedReceipt = receipt;
        entry.nativeUnresolvedDelivery = "queued";
        if (preStartBinding) preStartBinding.invocation.active = false;
        await this.enqueueReliable({messageId: genMsgId("native"), timestamp: new Date().toISOString(),
          type: "attempt.status", taskId, attemptId, kind: "unresolved_result",
          executionHandle: receipt.externalJobId, decodeFailureReceipt: receipt});
        return entry.nativeUnresolvedDelivery??"queued";
      },
      reportFailed: async (error, decodeFailureReceipt) => {
        const entry = this.activeAttempts.get(attemptId);
        if (entry?.nativeUnresolvedReceipt) throw new Error("native delivery already recorded");
        if (preStartBinding) preStartBinding.invocation.active = false;
        if (entry) {
          entry.terminal = true;
          entry.failed = true;
        }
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

  private createResultSubmitter(
    taskId: string,
    attemptId: string,
    inputVersion: number,
    boundProvenance?: SemanticHostProvenance,
  ): AttemptResultSubmitter {
    return {
      taskId,
      attemptId,
      inputVersion,
      ...(boundProvenance ? { hostProvenance: boundProvenance } : {}),
      withProvenance: (provenance: SemanticHostProvenance) => {
        const checked = validateHostProvenance(provenance);
        if (!checked.ok) {
          throw new InvalidHostProvenanceError(checked.detail, checked.issues);
        }
        if (
          boundProvenance &&
          canonicalResultJson(boundProvenance) !== canonicalResultJson(checked.data)
        ) {
          throw new InvalidHostProvenanceError(
            "Host provenance is already bound to a different value on this submitter handle",
            [
              {
                path: ["provenance"],
                code: "provenance_already_bound",
                message:
                  "Host provenance is already bound to a different value on this submitter handle",
              },
            ],
          );
        }
        return this.createResultSubmitter(
          taskId,
          attemptId,
          inputVersion,
          checked.data,
        );
      },
      submit: (input: unknown, options?: SemanticResultSubmitOptions) =>
        this.submitSemanticResult(
          taskId,
          attemptId,
          inputVersion,
          input,
          boundProvenance,
          options,
        ),
    };
  }

  private async submitSemanticResult(
    taskId: string,
    attemptId: string,
    boundInputVersion: number,
    rawInput: unknown,
    boundProvenance?: SemanticHostProvenance,
    options?: SemanticResultSubmitOptions,
  ): Promise<SemanticResultSubmissionOutcome> {
    if (this.abortedAttempts.has(attemptId)) {
      return {
        ok: false,
        status: "stale",
        taskId,
        attemptId,
        inputVersion: boundInputVersion,
        reason: "attempt_aborted",
        detail: `attempt ${attemptId} was aborted`,
      };
    }

    const entry = this.activeAttempts.get(attemptId);
    if (!entry || entry.taskId !== taskId) {
      return {
        ok: false,
        status: "stale",
        taskId,
        attemptId,
        inputVersion: boundInputVersion,
        reason: "attempt_not_active",
        detail: `attempt ${attemptId} is not active on this worker`,
      };
    }

    if (entry.supersededByAttemptId) {
      return {
        ok: false,
        status: "stale",
        taskId,
        attemptId,
        inputVersion: boundInputVersion,
        reason: "attempt_superseded",
        detail: `attempt ${attemptId} was superseded by ${entry.supersededByAttemptId}`,
      };
    }

    if (entry.cancelRequested) {
      return {
        ok: false,
        status: "stale",
        taskId,
        attemptId,
        inputVersion: boundInputVersion,
        reason: "attempt_cancelled",
        detail: `attempt ${attemptId} has been cancelled`,
      };
    }

    if (entry.failed || entry.nativeUnresolvedReceipt) {
      return {
        ok: false,
        status: "stale",
        taskId,
        attemptId,
        inputVersion: boundInputVersion,
        reason: "attempt_failed",
        detail: `attempt ${attemptId} already failed`,
      };
    }

    const currentVersion = entry.inputVersion ?? 1;
    const latestKnownVersion = Math.max(
      currentVersion,
      entry.latestKnownInputVersion ?? currentVersion,
    );
    const pendingVersion = this.pendingAppendInputVersions.get(attemptId);
    if (boundInputVersion < latestKnownVersion) {
      return {
        ok: false,
        status: "stale",
        taskId,
        attemptId,
        inputVersion: boundInputVersion,
        reason: "input_version_superseded",
        detail: `inputVersion ${boundInputVersion} was superseded by ${latestKnownVersion}`,
      };
    }
    if (
      boundInputVersion !== currentVersion &&
      boundInputVersion !== pendingVersion
    ) {
      return {
        ok: false,
        status: "stale",
        taskId,
        attemptId,
        inputVersion: boundInputVersion,
        reason: "input_version_not_active",
        detail: `inputVersion ${boundInputVersion} is not the active inputVersion (${currentVersion})`,
      };
    }

    let effectiveProvenance = boundProvenance;
    if (options !== undefined) {
      if (
        typeof options !== "object" ||
        options === null ||
        Array.isArray(options)
      ) {
        return {
          ok: false,
          status: "validation_error",
          taskId,
          attemptId,
          inputVersion: boundInputVersion,
          issues: [
            {
              path: ["options"],
              code: "invalid_type",
              message: "Expected an options object for submit()",
            },
          ],
          detail: "options: Expected an options object for submit()",
        };
      }
      if (options.provenance !== undefined) {
        const checkedProvenance = validateHostProvenance(options.provenance);
        if (!checkedProvenance.ok) {
          return {
            ok: false,
            status: "validation_error",
            taskId,
            attemptId,
            inputVersion: boundInputVersion,
            issues: checkedProvenance.issues,
            detail: checkedProvenance.detail,
          };
        }
        if (
          boundProvenance &&
          canonicalResultJson(boundProvenance) !==
            canonicalResultJson(checkedProvenance.data)
        ) {
          return {
            ok: false,
            status: "validation_error",
            taskId,
            attemptId,
            inputVersion: boundInputVersion,
            issues: [
              {
                path: ["provenance"],
                code: "provenance_already_bound",
                message:
                  "Host provenance passed to submit() conflicts with handle-bound provenance",
              },
            ],
            detail:
              "provenance: Host provenance passed to submit() conflicts with handle-bound provenance",
          };
        }
        effectiveProvenance = checkedProvenance.data;
      }
    }

    const validated = validateSemanticResultInput(rawInput);
    if (!validated.ok) {
      return {
        ok: false,
        status: "validation_error",
        taskId,
        attemptId,
        inputVersion: boundInputVersion,
        issues: validated.issues,
        detail: validated.detail,
      };
    }

    const payload = buildAttemptResultPayload(
      boundInputVersion,
      validated.data,
      effectiveProvenance,
    );
    const payloadCanonical = canonicalResultJson(payload);
    const recordKey = this.submittedResultKey(attemptId, boundInputVersion);
    const existingRecord = this.submittedResults.get(recordKey);

    if (existingRecord) {
      if (existingRecord.payloadCanonical === payloadCanonical) {
        const pendingMsg = this.outbox.get(existingRecord.resultMessageId);
        if (pendingMsg) {
          await this.trySendOutboxMsg(pendingMsg);
        }
        return {
          ok: true,
          status: "duplicate",
          taskId,
          attemptId,
          inputVersion: boundInputVersion,
          resultMessageId: existingRecord.resultMessageId,
          payload,
        };
      }
      const existingProvenanceCanonical = canonicalResultJson(
        existingRecord.hostProvenance ??
          existingRecord.payload.metadata?.hostProvenance,
      );
      const nextProvenanceCanonical = canonicalResultJson(effectiveProvenance);
      const provenanceMismatch =
        existingProvenanceCanonical !== nextProvenanceCanonical;
      return {
        ok: false,
        status: "conflict",
        taskId,
        attemptId,
        inputVersion: boundInputVersion,
        existingResultMessageId: existingRecord.resultMessageId,
        detail: provenanceMismatch
          ? `conflicting host provenance for attempt ${attemptId} at inputVersion ${boundInputVersion}`
          : `conflicting semantic result for attempt ${attemptId} at inputVersion ${boundInputVersion}`,
      };
    }

    const resultMessageId = this.getOrCreateResultMessageId(
      taskId,
      attemptId,
      boundInputVersion,
    );
    this.submittedResults.set(recordKey, {
      taskId,
      attemptId,
      inputVersion: boundInputVersion,
      resultMessageId,
      payloadCanonical,
      payload,
      ...(effectiveProvenance ? { hostProvenance: effectiveProvenance } : {}),
    });

    await this.enqueueReliable({
      messageId: resultMessageId,
      timestamp: new Date().toISOString(),
      type: "attempt.result",
      taskId,
      attemptId,
      inputVersion: payload.inputVersion,
      conclusion: payload.conclusion,
      evidence: payload.evidence,
      artifacts: payload.artifacts,
      unresolved: payload.unresolved,
      metadata: payload.metadata,
    });

    return {
      ok: true,
      status: "accepted",
      taskId,
      attemptId,
      inputVersion: boundInputVersion,
      resultMessageId,
      payload,
    };
  }

  private submittedResultKey(attemptId: string, inputVersion: number): string {
    return `${attemptId}:${inputVersion}`;
  }

  private findSubmittedResult(
    attemptId: string,
    inputVersion?: number,
  ): WorkerSubmittedResultRecord | undefined {
    if (inputVersion !== undefined) {
      return this.submittedResults.get(
        this.submittedResultKey(attemptId, inputVersion),
      );
    }
    let best: WorkerSubmittedResultRecord | undefined;
    for (const rec of this.submittedResults.values()) {
      if (rec.attemptId !== attemptId) continue;
      if (!best || rec.inputVersion > best.inputVersion) {
        best = rec;
      }
    }
    return best;
  }

  private listNonTerminalTrackedAttempts(): WorkerTrackedAttemptRef[] {
    const out: WorkerTrackedAttemptRef[] = [];
    for (const [attemptId, info] of this.activeAttempts.entries()) {
      if (info.terminal || info.observationWaitId) continue;
      out.push({ taskId: info.taskId, attemptId });
    }
    return out;
  }

  private applyRouterTerminalAttempts(
    terminalAttempts?: RouterTerminalAttempt[],
    opts?: { persist?: boolean },
  ): boolean {
    if (!terminalAttempts?.length) return false;
    let changed = false;
    for (const item of terminalAttempts) {
      if (item.workerId !== this.workerId) continue;
      const entry = this.activeAttempts.get(item.attemptId);
      if (!entry || entry.taskId !== item.taskId) continue;
      if (!entry.terminal) {
        entry.terminal = true;
        changed = true;
      }
      if (item.status === "CANCELLED" && !entry.cancelRequested) {
        entry.cancelRequested = true;
        changed = true;
      } else if (item.status === "FAILED" && !entry.failed) {
        entry.failed = true;
        changed = true;
      }
    }
    if (changed && opts?.persist !== false) {
      this.persistState();
    }
    return changed;
  }

  private markTaskAttemptsSuperseded(taskId: string, newAttemptId: string): void {
    for (const [otherId, otherState] of this.activeAttempts.entries()) {
      if (
        otherId !== newAttemptId &&
        otherState.taskId === taskId &&
        !otherState.supersededByAttemptId
      ) {
        otherState.supersededByAttemptId = newAttemptId;
        otherState.terminal = true;
      }
    }
  }

  private upsertActiveAttempt(
    attemptId: string,
    update: {
      taskId: string;
      executionHandle?: string;
      terminal: boolean;
      inputVersion?: number;
      latestKnownInputVersion?: number;
      cancelRequested?: boolean;
      supersededByAttemptId?: string;
      failed?: boolean;
      nativeUnresolvedReceipt?: DeliveredResultReceipt;
      nativeUnresolvedDelivery?: "queued"|"recorded"|"unavailable";
      nativeResultRecoveryEnabled?: true;
    },
  ): WorkerActiveAttemptState {
    const prev = this.activeAttempts.get(attemptId);
    const inputVersion = update.inputVersion ?? prev?.inputVersion;
    const latestKnownInputVersion =
      update.latestKnownInputVersion ?? prev?.latestKnownInputVersion;
    const cancelRequested = update.cancelRequested ?? prev?.cancelRequested;
    const supersededByAttemptId =
      update.supersededByAttemptId ?? prev?.supersededByAttemptId;
    const failed = update.failed ?? prev?.failed;
    const next: WorkerActiveAttemptState = {
      taskId: update.taskId,
      executionHandle: update.executionHandle ?? prev?.executionHandle,
      terminal: update.terminal,
      ...(prev?.resultMessageIds
        ? { resultMessageIds: { ...prev.resultMessageIds } }
        : {}),
      ...(inputVersion !== undefined ? { inputVersion } : {}),
      ...(latestKnownInputVersion !== undefined ? { latestKnownInputVersion } : {}),
      ...(cancelRequested !== undefined ? { cancelRequested } : {}),
      ...(supersededByAttemptId !== undefined ? { supersededByAttemptId } : {}),
      ...(failed !== undefined ? { failed } : {}),
      ...(update.nativeResultRecoveryEnabled || prev?.nativeResultRecoveryEnabled ? {nativeResultRecoveryEnabled:true as const} : {}),
      ...(update.nativeUnresolvedDelivery || prev?.nativeUnresolvedDelivery ? {nativeUnresolvedDelivery:update.nativeUnresolvedDelivery??prev?.nativeUnresolvedDelivery} : {}),
      ...(update.nativeUnresolvedReceipt || prev?.nativeUnresolvedReceipt ? {nativeUnresolvedReceipt:update.nativeUnresolvedReceipt ?? prev?.nativeUnresolvedReceipt} : {}),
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
      ...(prev?.inputVersion !== undefined ? { inputVersion: prev.inputVersion } : {}),
      ...(prev?.latestKnownInputVersion !== undefined
        ? { latestKnownInputVersion: prev.latestKnownInputVersion }
        : {}),
      ...(prev?.cancelRequested !== undefined
        ? { cancelRequested: prev.cancelRequested }
        : {}),
      ...(prev?.supersededByAttemptId !== undefined
        ? { supersededByAttemptId: prev.supersededByAttemptId }
        : {}),
      ...(prev?.failed !== undefined ? { failed: prev.failed } : {}),
      ...(prev?.nativeResultRecoveryEnabled ? {nativeResultRecoveryEnabled:true as const} : {}),
      ...(prev?.nativeUnresolvedDelivery ? {nativeUnresolvedDelivery:prev.nativeUnresolvedDelivery} : {}),
      ...(prev?.nativeUnresolvedReceipt ? {nativeUnresolvedReceipt:prev.nativeUnresolvedReceipt} : {}),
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

  private async sendEphemeral(msg: WorkerToRouterMessage, ws = this.ws): Promise<void> {
    if (!ws || this.ws !== ws || !this.isConnected()) return;
    if (this.hooks?.onBeforeSend) {
      const allow = await this.hooks.onBeforeSend(msg);
      if (allow === false) return;
    }
    if (this.ws === ws && this.isConnected()) ws.send(JSON.stringify(msg));
  }
}
