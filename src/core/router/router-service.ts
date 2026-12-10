import crypto from "node:crypto";
import {
  type ActiveExecutionSummary,
  type AppendTaskInputRequest,
  type AttemptAcceptMessage,
  type AttemptAppendInputMessage,
  type AttemptAssignMessage,
  type AttemptCancelAckMessage,
  type AttemptCancelMessage,
  type AttemptQueryMessage,
  type AttemptQueryResponseMessage,
  type AttemptRequestInputMessage,
  type AttemptResultMessage,
  type AttemptResultPayload,
  type AttemptStatusMessage,
  type EvidenceRef,
  type IngestEventRequest,
  type ReconcileAttemptRequest,
  type ReverifyAttemptRequest,
  type RouterMessageAck,
  type RouterToWorkerMessage,
  type TaskPacket,
  type WorkerCapabilities,
  type WorkerMessageAck,
  type WorkerRegisterMessage,
  type WorkerRegisteredMessage,
  type WorkerSyncRequest,
  type WorkerSyncResponse,
  type WorkerToRouterMessage,
} from "../../protocol/index.js";
import type {
  InboundEvent,
  NotificationPayload,
  RequiredWorkerCapabilities,
  VerificationDecision,
  WorkPluginContext,
} from "../../sdk/index.js";
import type { PluginRegistry } from "../plugins/registry.js";
import type {
  AttemptRecord,
  AttemptStatus,
  EventRecord,
  EventRoutingStatus,
  MessageDeliveryState,
  MessageRecord,
  PendingInputRequest,
  Store,
  TaskRecord,
} from "../store/types.js";

export class RouterAuthError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "RouterAuthError";
  }
}

export class RouterNotFoundError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "RouterNotFoundError";
  }
}

export class RouterConflictError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "RouterConflictError";
  }
}

export interface WorkerTransport {
  send(workerId: string, message: RouterToWorkerMessage): boolean;
}

export interface RouterServiceOptions {
  store: Store;
  plugins: PluginRegistry;
  allowedWorkers: Iterable<string>;
  heartbeatIntervalMs?: number;
  heartbeatTimeoutMs?: number;
  progressStallTimeoutMs?: number;
  reconcileTimeoutMs?: number;
  serverInstanceId?: string;
  now?: () => Date;
}

export interface IngestEventResult {
  duplicate: boolean;
  routingStatus: EventRoutingStatus;
  eventId: string;
  taskId: string | null;
  coalesced: boolean;
  routedBySubscription: boolean;
}

export interface ReverifyAttemptResult {
  task: TaskRecord;
  attempt: AttemptRecord;
  decision: VerificationDecision;
  idempotent: boolean;
}

export interface AppendInputResult {
  taskId: string;
  inputVersion: number;
  delivered: boolean;
  stage:
    | "sent"
    | "pending"
    | "queued_on_task"
    | "unsupported";
  messageId?: string;
  detail?: string;
}

export interface CancelTaskResult {
  taskId: string;
  status: "cancelled" | "cancel_requested";
  attemptId?: string;
  messageId?: string;
}

export interface RegisterWorkerOutcome {
  registered: WorkerRegisteredMessage;
  outboundToPush: RouterToWorkerMessage[];
}

export function newId(prefix: string): string {
  return `${prefix}_${crypto.randomUUID().replace(/-/g, "").slice(0, 16)}`;
}

export class RouterService {
  readonly store: Store;
  readonly plugins: PluginRegistry;
  readonly serverInstanceId: string;
  readonly heartbeatIntervalMs: number;
  readonly heartbeatTimeoutMs: number;
  readonly progressStallTimeoutMs: number;
  readonly reconcileTimeoutMs: number;

  private readonly allowedWorkers: Set<string>;
  private readonly nowFn: () => Date;
  private readonly activeConnections = new Map<string, object>();
  private readonly inFlightEvents = new Map<string, Promise<IngestEventResult>>();
  private readonly inFlightReverify = new Map<string, Promise<ReverifyAttemptResult>>();
  private transport: WorkerTransport | null = null;

  constructor(opts: RouterServiceOptions) {
    this.store = opts.store;
    this.plugins = opts.plugins;
    this.allowedWorkers = new Set(opts.allowedWorkers);
    this.heartbeatIntervalMs = opts.heartbeatIntervalMs ?? 5000;
    this.heartbeatTimeoutMs = opts.heartbeatTimeoutMs ?? 15000;
    this.progressStallTimeoutMs = opts.progressStallTimeoutMs ?? 60000;
    this.reconcileTimeoutMs = opts.reconcileTimeoutMs ?? 30000;
    this.serverInstanceId = opts.serverInstanceId ?? newId("srv");
    this.nowFn = opts.now ?? (() => new Date());
  }

  setTransport(transport: WorkerTransport | null): void {
    this.transport = transport;
  }

  private nowIso(): string {
    return this.nowFn().toISOString();
  }

  private ensureWorkerAllowed(workerId: string): void {
    if (!this.allowedWorkers.has(workerId)) {
      throw new RouterAuthError(`worker '${workerId}' is not in allowlist`);
    }
  }

  /**
   * Registers an active socket/connection token for connection-takeover guarding.
   */
  attachConnection(workerId: string, connToken: object): void {
    this.ensureWorkerAllowed(workerId);
    this.activeConnections.set(workerId, connToken);
  }

  /**
   * Detaches a socket only if it is still the current active connection for workerId.
   * Old zombie socket close events never mark a newly connected socket offline.
   */
  detachConnection(workerId: string, connToken: object): boolean {
    if (this.activeConnections.get(workerId) !== connToken) {
      return false;
    }
    this.activeConnections.delete(workerId);
    this.onWorkerDisconnect(workerId);
    return true;
  }

  isConnectionActive(workerId: string): boolean {
    return this.activeConnections.has(workerId);
  }

  /**
   * Runs once on Router boot to recover persisted state safely without blind retries.
   */
  async startupRecovery(): Promise<void> {
    const now = this.nowIso();
    const pendingEvents = this.store.transaction(() => {
      this.store.markAllWorkersOffline(now);
      const activeAttempts = this.store.listAttemptsByStatuses([
        "DISPATCHING",
        "RUNNING",
        "WAITING_INPUT",
      ]);
      for (const att of activeAttempts) {
        this.store.updateAttempt(att.attemptId, {
          status: "NEEDS_RECONCILE",
          updatedAt: now,
        });
        const task = this.store.getTask(att.taskId);
        if (task && task.activeAttemptId === att.attemptId) {
          this.store.updateTask(task.taskId, {
            status: "NEEDS_RECONCILE",
            updatedAt: now,
          });
        }
      }
      return this.store.listPendingEvents();
    });

    for (const evt of pendingEvents) {
      try {
        await this.routeEvent(eventRecordToInbound(evt), now);
      } catch {
        // Leave event PENDING if a plugin transiently fails during boot
      }
    }
    await this.flushPendingNotifications();
  }

  /**
   * Called when a worker's active connection closes unexpectedly.
   * Moves active attempts to NEEDS_RECONCILE rather than FAILED or blind retry.
   */
  onWorkerDisconnect(workerId: string): void {
    const now = this.nowIso();
    this.store.transaction(() => {
      const worker = this.store.getWorker(workerId);
      if (worker) {
        this.store.setWorkerOnline(workerId, false, now);
      }
      const attempts = this.store.listActiveAttemptsForWorker(workerId);
      for (const att of attempts) {
        if (
          att.status === "DISPATCHING" ||
          att.status === "RUNNING" ||
          att.status === "WAITING_INPUT"
        ) {
          this.store.updateAttempt(att.attemptId, {
            status: "NEEDS_RECONCILE",
            updatedAt: now,
          });
          const task = this.store.getTask(att.taskId);
          if (task && task.activeAttemptId === att.attemptId) {
            this.store.updateTask(task.taskId, {
              status: "NEEDS_RECONCILE",
              updatedAt: now,
            });
          }
        }
      }
    });
  }

  // ── Event Ingestion (Dedup -> Subscription -> Grouping -> Task) ────────────

  async ingestEvent(raw: IngestEventRequest): Promise<IngestEventResult> {
    const flightKeys: string[] = [];
    if (raw.eventId) flightKeys.push(`id:${raw.eventId}`);
    if (raw.dedupKey) flightKeys.push(`dedup:${raw.dedupKey}`);

    for (const key of flightKeys) {
      const existingFlight = this.inFlightEvents.get(key);
      if (existingFlight) {
        const res = await existingFlight;
        return {
          duplicate: true,
          routingStatus: res.routingStatus,
          eventId: res.eventId,
          taskId: res.taskId,
          coalesced: false,
          routedBySubscription: false,
        };
      }
    }

    const promise = this.ingestEventInternal(raw);
    for (const key of flightKeys) {
      this.inFlightEvents.set(key, promise);
    }
    try {
      return await promise;
    } finally {
      for (const key of flightKeys) {
        if (this.inFlightEvents.get(key) === promise) {
          this.inFlightEvents.delete(key);
        }
      }
    }
  }

  private async ingestEventInternal(
    raw: IngestEventRequest,
  ): Promise<IngestEventResult> {
    const now = this.nowIso();
    const candidateEvent: InboundEvent = {
      eventId: raw.eventId ?? newId("evt"),
      source: raw.source,
      kind: raw.kind,
      occurredAt: raw.occurredAt ?? now,
      dedupKey: raw.dedupKey,
      groupKey: raw.groupKey,
      subscriptionKey: raw.subscriptionKey,
      payload: raw.payload ?? {},
      rawText: raw.rawText,
    };

    const preCheck = this.store.transaction(() => {
      const byId = this.store.getEventById(candidateEvent.eventId);
      const byDedup =
        !byId && candidateEvent.dedupKey
          ? this.store.getEventByDedupKey(candidateEvent.dedupKey)
          : undefined;
      const existing = byId ?? byDedup;

      if (existing) {
        if (existing.routingStatus !== "PENDING") {
          return {
            kind: "duplicate" as const,
            routingStatus: existing.routingStatus,
            eventId: existing.eventId,
            taskId: existing.taskId,
          };
        }
        return {
          kind: "route" as const,
          event: eventRecordToInbound(existing),
        };
      }

      this.store.insertEvent({
        eventId: candidateEvent.eventId,
        source: candidateEvent.source,
        kind: candidateEvent.kind,
        occurredAt: candidateEvent.occurredAt,
        dedupKey: candidateEvent.dedupKey ?? null,
        groupKey: candidateEvent.groupKey ?? null,
        subscriptionKey: candidateEvent.subscriptionKey ?? null,
        payloadJson: JSON.stringify(candidateEvent.payload),
        rawText: candidateEvent.rawText ?? null,
        taskId: null,
        routingStatus: "PENDING",
        createdAt: now,
      });

      return {
        kind: "route" as const,
        event: candidateEvent,
      };
    });

    if (preCheck.kind === "duplicate") {
      return {
        duplicate: true,
        routingStatus: preCheck.routingStatus,
        eventId: preCheck.eventId,
        taskId: preCheck.taskId,
        coalesced: false,
        routedBySubscription: false,
      };
    }

    return this.routeEvent(preCheck.event, now);
  }

  private async routeEvent(
    event: InboundEvent,
    now: string,
  ): Promise<IngestEventResult> {
    // 1. Subscription routing first (kept separate from grouping)
    const subscribedTaskId = event.subscriptionKey
      ? this.store.findActiveTaskIdBySubscription(
          "event_key",
          event.subscriptionKey,
        )
      : undefined;

    if (subscribedTaskId) {
      const task = this.store.getTask(subscribedTaskId);
      if (task) {
        const plugin = this.plugins.getWorkPlugin(task.pluginName);
        const ctx = this.buildWorkPluginContext(task);
        const proposal = plugin?.onEvent
          ? await plugin.onEvent(ctx, event)
          : { action: "attach_evidence" as const, summary: event.rawText };

        let outboundToPush: RouterToWorkerMessage | null = null;
        let targetWorkerId: string | null = null;

        const subOutcome = this.store.transaction(() => {
          const latestEvt = this.store.getEventById(event.eventId);
          if (latestEvt && latestEvt.routingStatus !== "PENDING") {
            return {
              alreadyFinalized: true as const,
              routingStatus: latestEvt.routingStatus,
              taskId: latestEvt.taskId,
            };
          }

          const freshTask = this.store.getTask(task.taskId)!;
          if (proposal.action === "ignore") {
            this.store.updateEventRouting(
              event.eventId,
              "IGNORED",
              freshTask.taskId,
            );
            return {
              alreadyFinalized: false as const,
              routingStatus: "IGNORED" as EventRoutingStatus,
              taskId: freshTask.taskId,
            };
          }

          this.store.updateEventRouting(
            event.eventId,
            "ROUTED",
            freshTask.taskId,
          );

          const contextObj = safeParseJson<Record<string, unknown>>(
            freshTask.contextJson,
            {},
          );
          const subEvents = Array.isArray(contextObj.subscriptionEvents)
            ? [...(contextObj.subscriptionEvents as unknown[])]
            : [];
          subEvents.push({
            eventId: event.eventId,
            kind: event.kind,
            source: event.source,
            summary: proposal.summary ?? event.rawText ?? event.kind,
            occurredAt: event.occurredAt,
          });
          const mergedContext: Record<string, unknown> = {
            ...contextObj,
            ...(proposal.contextPatch ?? {}),
            subscriptionEvents: subEvents,
          };

          if (proposal.action === "update_input") {
            const substantive = proposal.substantive ?? true;
            const nextVersion = substantive
              ? freshTask.inputVersion + 1
              : freshTask.inputVersion;
            this.store.updateTask(freshTask.taskId, {
              inputVersion: nextVersion,
              contextJson: JSON.stringify(mergedContext),
              updatedAt: now,
            });
            const prepared = this.prepareOutboundInputForActiveAttempt(
              freshTask,
              nextVersion,
              proposal.summary ?? JSON.stringify(event.payload),
              substantive,
              undefined,
              now,
            );
            outboundToPush = prepared.outbound;
            targetWorkerId = prepared.workerId;
          } else {
            this.store.updateTask(freshTask.taskId, {
              contextJson: JSON.stringify(mergedContext),
              updatedAt: now,
            });
          }

          return {
            alreadyFinalized: false as const,
            routingStatus: "ROUTED" as EventRoutingStatus,
            taskId: freshTask.taskId,
          };
        });

        if (subOutcome.alreadyFinalized) {
          return {
            duplicate: true,
            routingStatus: subOutcome.routingStatus,
            eventId: event.eventId,
            taskId: subOutcome.taskId,
            coalesced: false,
            routedBySubscription: false,
          };
        }

        if (outboundToPush && targetWorkerId) {
          this.trySendOutbound(targetWorkerId, outboundToPush);
        }

        return {
          duplicate: false,
          routingStatus: subOutcome.routingStatus,
          eventId: event.eventId,
          taskId: subOutcome.taskId,
          coalesced: false,
          routedBySubscription: true,
        };
      }
    }

    // 2. WorkPlugin match + grouping
    const plugin = this.plugins.matchWorkPlugin(event);
    if (!plugin) {
      const outcome = this.store.transaction(() => {
        const latestEvt = this.store.getEventById(event.eventId);
        if (latestEvt && latestEvt.routingStatus !== "PENDING") {
          return {
            duplicate: true,
            routingStatus: latestEvt.routingStatus,
            taskId: latestEvt.taskId,
          };
        }
        this.store.updateEventRouting(event.eventId, "IGNORED", null);
        return {
          duplicate: false,
          routingStatus: "IGNORED" as EventRoutingStatus,
          taskId: null,
        };
      });
      return {
        duplicate: outcome.duplicate,
        routingStatus: outcome.routingStatus,
        eventId: event.eventId,
        taskId: outcome.taskId,
        coalesced: false,
        routedBySubscription: false,
      };
    }

    const derivedGroupKey = event.groupKey ?? plugin.deriveGroupKey(event);
    const existingGroupedTask = derivedGroupKey
      ? this.store.findOpenTaskByGroupKey(derivedGroupKey)
      : undefined;

    if (existingGroupedTask) {
      const ctx = this.buildWorkPluginContext(existingGroupedTask);
      const proposal = plugin.onEvent
        ? await plugin.onEvent(ctx, event)
        : { action: "attach_evidence" as const };

      const grpOutcome = this.store.transaction(() => {
        const latestEvt = this.store.getEventById(event.eventId);
        if (latestEvt && latestEvt.routingStatus !== "PENDING") {
          return {
            alreadyFinalized: true as const,
            routingStatus: latestEvt.routingStatus,
            taskId: latestEvt.taskId,
          };
        }

        const fresh = this.store.getTask(existingGroupedTask.taskId)!;
        const nextStatus: EventRoutingStatus =
          proposal.action === "ignore" ? "IGNORED" : "ROUTED";
        this.store.updateEventRouting(event.eventId, nextStatus, fresh.taskId);

        if (proposal.action !== "ignore") {
          const contextObj = safeParseJson<Record<string, unknown>>(
            fresh.contextJson,
            {},
          );
          const grouped = Array.isArray(contextObj.coalescedEvents)
            ? [...(contextObj.coalescedEvents as unknown[])]
            : [];
          grouped.push({
            eventId: event.eventId,
            occurredAt: event.occurredAt,
            kind: event.kind,
            summary: proposal.summary ?? event.rawText ?? event.kind,
          });
          const nextVersion =
            proposal.action === "update_input" && (proposal.substantive ?? true)
              ? fresh.inputVersion + 1
              : fresh.inputVersion;

          this.store.updateTask(fresh.taskId, {
            inputVersion: nextVersion,
            contextJson: JSON.stringify({
              ...contextObj,
              ...(proposal.contextPatch ?? {}),
              coalescedEvents: grouped,
            }),
            updatedAt: now,
          });
        }

        if (event.subscriptionKey) {
          this.store.insertSubscription({
            subscriptionId: newId("sub"),
            taskId: fresh.taskId,
            matchType: "event_key",
            matchKey: event.subscriptionKey,
            active: true,
            createdAt: now,
          });
        }

        return {
          alreadyFinalized: false as const,
          routingStatus: nextStatus,
          taskId: fresh.taskId,
        };
      });

      if (grpOutcome.alreadyFinalized) {
        return {
          duplicate: true,
          routingStatus: grpOutcome.routingStatus,
          eventId: event.eventId,
          taskId: grpOutcome.taskId,
          coalesced: false,
          routedBySubscription: false,
        };
      }

      this.schedulePendingTasks();
      return {
        duplicate: false,
        routingStatus: grpOutcome.routingStatus,
        eventId: event.eventId,
        taskId: grpOutcome.taskId,
        coalesced: true,
        routedBySubscription: false,
      };
    }

    // 3. Create brand new Task (if createInitialPlan throws, event stays PENDING for safe retry/recovery)
    const plan = plugin.createInitialPlan(event);
    const candidateTaskId = newId("tsk");

    const createOutcome = this.store.transaction(() => {
      const latestEvt = this.store.getEventById(event.eventId);
      if (latestEvt && latestEvt.routingStatus !== "PENDING") {
        return {
          kind: "duplicate" as const,
          routingStatus: latestEvt.routingStatus,
          taskId: latestEvt.taskId,
        };
      }

      const concurrentTask = derivedGroupKey
        ? this.store.findOpenTaskByGroupKey(derivedGroupKey)
        : undefined;
      if (concurrentTask) {
        const contextObj = safeParseJson<Record<string, unknown>>(
          concurrentTask.contextJson,
          {},
        );
        const grouped = Array.isArray(contextObj.coalescedEvents)
          ? [...(contextObj.coalescedEvents as unknown[])]
          : [];
        grouped.push({
          eventId: event.eventId,
          occurredAt: event.occurredAt,
          kind: event.kind,
          summary: event.rawText ?? event.kind,
        });
        this.store.updateTask(concurrentTask.taskId, {
          contextJson: JSON.stringify({
            ...contextObj,
            coalescedEvents: grouped,
          }),
          updatedAt: now,
        });
        this.store.updateEventRouting(
          event.eventId,
          "ROUTED",
          concurrentTask.taskId,
        );
        return {
          kind: "coalesced" as const,
          taskId: concurrentTask.taskId,
        };
      }

      this.store.insertTask({
        taskId: candidateTaskId,
        pluginName: plugin.name,
        title: plan.title,
        goal: plan.goal,
        phase: plan.phase,
        status: "OPEN",
        inputVersion: 1,
        groupKey: derivedGroupKey ?? null,
        requiredResourcesJson: JSON.stringify(plan.requiredResources ?? []),
        requiredCapabilitiesJson: JSON.stringify(
          plan.requiredCapabilities ?? {},
        ),
        authScopeJson: JSON.stringify(plan.authScope),
        contextJson: JSON.stringify(plan.context),
        deliverableSpecJson: JSON.stringify(plan.deliverableSpec),
        activeAttemptId: null,
        pendingInputRequestJson: null,
        createdAt: now,
        updatedAt: now,
      });

      this.store.updateEventRouting(event.eventId, "ROUTED", candidateTaskId);

      // Register task_id subscription and optional explicit event subscriptionKey
      this.store.insertSubscription({
        subscriptionId: newId("sub"),
        taskId: candidateTaskId,
        matchType: "task_id",
        matchKey: candidateTaskId,
        active: true,
        createdAt: now,
      });
      if (event.subscriptionKey) {
        this.store.insertSubscription({
          subscriptionId: newId("sub"),
          taskId: candidateTaskId,
          matchType: "event_key",
          matchKey: event.subscriptionKey,
          active: true,
          createdAt: now,
        });
      }

      return {
        kind: "created" as const,
        taskId: candidateTaskId,
      };
    });

    if (createOutcome.kind === "duplicate") {
      return {
        duplicate: true,
        routingStatus: createOutcome.routingStatus,
        eventId: event.eventId,
        taskId: createOutcome.taskId,
        coalesced: false,
        routedBySubscription: false,
      };
    }

    this.schedulePendingTasks();
    return {
      duplicate: false,
      routingStatus: "ROUTED",
      eventId: event.eventId,
      taskId: createOutcome.taskId,
      coalesced: createOutcome.kind === "coalesced",
      routedBySubscription: false,
    };
  }

  // ── Worker Registration, Reconciliation & Catch-Up Sync ────────────────────

  async registerWorker(
    msg: WorkerRegisterMessage,
  ): Promise<RegisterWorkerOutcome> {
    this.ensureWorkerAllowed(msg.workerId);
    const now = this.nowIso();

    const txResult = this.store.transaction(() => {
      this.store.upsertWorker({
        workerId: msg.workerId,
        runtime: msg.capabilities.runtime,
        capabilitiesJson: JSON.stringify(msg.capabilities),
        online: true,
        lastSeenAt: now,
        updatedAt: now,
      });

      const { reconcileAttemptIds, outboundToPush } =
        this.reconcileWorkerOnConnectTx(
          msg.workerId,
          msg.capabilities,
          msg.activeExecutions,
          now,
        );

      const registered: WorkerRegisteredMessage = {
        messageId: newId("msg"),
        timestamp: now,
        type: "worker.registered",
        workerId: msg.workerId,
        serverInstanceId: this.serverInstanceId,
        heartbeatIntervalMs: this.heartbeatIntervalMs,
        reconcileAttemptIds,
      };

      return { registered, outboundToPush };
    });

    await this.flushPendingNotifications();
    // Schedule new tasks ONLY after reconciliation pass completed
    this.schedulePendingTasks();

    return txResult;
  }

  async syncWorker(
    workerId: string,
    req: WorkerSyncRequest,
  ): Promise<WorkerSyncResponse> {
    this.ensureWorkerAllowed(workerId);
    const now = this.nowIso();

    const response = this.store.transaction(() => {
      const existingWorker = this.store.getWorker(workerId);
      const caps: WorkerCapabilities =
        req.capabilities ??
        (existingWorker
          ? JSON.parse(existingWorker.capabilitiesJson)
          : {
              runtime: "unknown",
              resources: [],
              supportsAppendInput: false,
              supportsQuery: false,
              supportsCancel: false,
              supportsResume: false,
              inputAckGranularity: "received",
              maxConcurrency: 1,
            });

      if (req.capabilities || existingWorker) {
        this.store.upsertWorker({
          workerId,
          runtime: caps.runtime,
          capabilitiesJson: JSON.stringify(caps),
          online: true,
          lastSeenAt: now,
          updatedAt: now,
        });
      }

      const { reconcileAttemptIds } = this.reconcileWorkerOnConnectTx(
        workerId,
        caps,
        req.activeExecutions,
        now,
      );

      const pendingRows = this.store.listPendingOutboundMessages(workerId);
      const queryPendingAttempts = new Set(
        pendingRows
          .filter((r) => r.msgType === "attempt.query" && r.attemptId)
          .map((r) => r.attemptId!),
      );
      const pendingMessages: RouterToWorkerMessage[] = [];
      for (const row of pendingRows) {
        if (row.msgType === "attempt.assign" && row.attemptId) {
          const att = this.store.getAttempt(row.attemptId);
          if (
            !att ||
            att.status !== "DISPATCHING" ||
            queryPendingAttempts.has(att.attemptId)
          ) {
            continue;
          }
        }
        pendingMessages.push(JSON.parse(row.payloadJson));
        if (row.deliveryState === "pending") {
          this.store.updateMessageDelivery(
            row.messageId,
            "sent",
            row.detail,
            now,
          );
        }
      }

      return {
        workerId,
        serverInstanceId: this.serverInstanceId,
        pendingMessages,
        reconcileAttemptIds,
      };
    });

    await this.flushPendingNotifications();
    this.schedulePendingTasks();
    return response;
  }

  private reconcileWorkerOnConnectTx(
    workerId: string,
    capabilities: WorkerCapabilities,
    activeExecutions: ActiveExecutionSummary[],
    now: string,
  ): {
    reconcileAttemptIds: string[];
    outboundToPush: RouterToWorkerMessage[];
  } {
    const activeMap = new Map(
      activeExecutions.map((item) => [item.attemptId, item]),
    );
    const activeAttempts = this.store.listActiveAttemptsForWorker(workerId);
    const reconcileAttemptIds: string[] = [];
    const outboundToPush: RouterToWorkerMessage[] = [];

    for (const att of activeAttempts) {
      if (
        att.status !== "DISPATCHING" &&
        att.status !== "NEEDS_RECONCILE" &&
        att.status !== "RUNNING" &&
        att.status !== "WAITING_INPUT" &&
        att.status !== "CANCEL_REQUESTED"
      ) {
        continue;
      }

      const reported = activeMap.get(att.attemptId);
      if (reported?.executionHandle && !att.executionHandle) {
        this.store.updateAttempt(att.attemptId, {
          executionHandle: reported.executionHandle,
          updatedAt: now,
        });
      }

      if (capabilities.supportsQuery) {
        // Persist attempt.query only if there isn't already an unacked attempt.query for this attempt
        const existingPending = this.store
          .listPendingOutboundMessages(workerId)
          .find(
            (m) =>
              m.attemptId === att.attemptId && m.msgType === "attempt.query",
          );
        if (!existingPending) {
          const queryMsg: AttemptQueryMessage = {
            messageId: newId("msg"),
            timestamp: now,
            type: "attempt.query",
            queryId: newId("qry"),
            taskId: att.taskId,
            attemptId: att.attemptId,
            executionHandle: reported?.executionHandle ?? att.executionHandle ?? undefined,
          };
          this.insertOutboundMessageTx(
            workerId,
            att.taskId,
            att.attemptId,
            queryMsg,
            "pending",
            now,
          );
          outboundToPush.push(queryMsg);
        } else {
          outboundToPush.push(JSON.parse(existingPending.payloadJson));
        }
        reconcileAttemptIds.push(att.attemptId);
      } else {
        // Worker does NOT support query: use credible activeExecutions if available,
        // otherwise transition DISPATCHING/NEEDS_RECONCILE to UNKNOWN (never auto-relaunch).
        if (
          reported &&
          (reported.state === "running" || reported.state === "waiting")
        ) {
          const restoredAttemptStatus: AttemptStatus =
            reported.state === "waiting" ? "WAITING_INPUT" : "RUNNING";
          this.store.updateAttempt(att.attemptId, {
            status: restoredAttemptStatus,
            executionHandle: reported.executionHandle ?? att.executionHandle,
            lastHeartbeatAt: now,
            updatedAt: now,
          });
          this.store.updateTask(att.taskId, {
            status: restoredAttemptStatus,
            updatedAt: now,
          });
        } else if (
          att.status === "DISPATCHING" ||
          att.status === "NEEDS_RECONCILE"
        ) {
          this.markAttemptUnknownTx(
            att,
            "worker does not support query and did not report active execution on reconnect",
            now,
          );
          reconcileAttemptIds.push(att.attemptId);
        }
      }
    }

    return { reconcileAttemptIds, outboundToPush };
  }

  // ── Inbound Worker Message Processing (Shared by WS & HTTP) ────────────────

  async handleWorkerMessage(
    workerId: string,
    msg: WorkerToRouterMessage,
  ): Promise<RouterMessageAck | RegisterWorkerOutcome> {
    this.ensureWorkerAllowed(workerId);
    const now = this.nowIso();

    if (msg.type === "worker.register") {
      if (msg.workerId !== workerId) {
        throw new RouterAuthError(
          `workerId mismatch: connection '${workerId}' vs register '${msg.workerId}'`,
        );
      }
      return this.registerWorker(msg);
    }

    // Dedup inbound messageId
    const existingInbound = this.store.getMessage(msg.messageId);
    if (existingInbound) {
      return {
        messageId: newId("msg"),
        timestamp: now,
        type: "message.ack",
        targetMessageId: msg.messageId,
        stage: "duplicate",
      };
    }

    // Special async handling for attempt.result and query_response with result
    if (msg.type === "attempt.result") {
      return this.handleAttemptResult(workerId, msg, now);
    }

    if (msg.type === "attempt.query_response" && msg.result) {
      return this.handleQueryResponseWithResult(workerId, msg, now);
    }

    const ack = this.store.transaction((): RouterMessageAck => {
      // Re-check inside tx
      if (this.store.getMessage(msg.messageId)) {
        return {
          messageId: newId("msg"),
          timestamp: now,
          type: "message.ack",
          targetMessageId: msg.messageId,
          stage: "duplicate",
        };
      }

      const attemptId =
        "attemptId" in msg ? msg.attemptId : undefined;
      let taskId: string | null =
        "taskId" in msg ? msg.taskId : null;

      if (attemptId) {
        const att = this.store.getAttempt(attemptId);
        if (!att) {
          this.insertInboundMessageTx(
            workerId,
            taskId,
            attemptId,
            msg,
            "rejected",
            "attempt not found",
            now,
          );
          return {
            messageId: newId("msg"),
            timestamp: now,
            type: "message.ack",
            targetMessageId: msg.messageId,
            stage: "rejected",
            detail: "attempt not found",
          };
        }
        if (att.workerId !== workerId) {
          this.insertInboundMessageTx(
            workerId,
            att.taskId,
            attemptId,
            msg,
            "rejected",
            `ownership mismatch: owned by ${att.workerId}`,
            now,
          );
          return {
            messageId: newId("msg"),
            timestamp: now,
            type: "message.ack",
            targetMessageId: msg.messageId,
            stage: "rejected",
            detail: "attempt belongs to another worker",
          };
        }
        taskId = att.taskId;
      }

      // Skip persisting noisy heartbeats into messages table while still processing them
      if (
        !(msg.type === "attempt.status" && msg.kind === "heartbeat")
      ) {
        this.insertInboundMessageTx(
          workerId,
          taskId,
          attemptId ?? null,
          msg,
          "processed",
          null,
          now,
        );
      }

      switch (msg.type) {
        case "attempt.accept":
          this.applyAttemptAcceptTx(msg, now);
          break;
        case "attempt.status":
          this.applyAttemptStatusTx(workerId, msg, now);
          break;
        case "attempt.request_input":
          this.applyRequestInputTx(msg, now);
          break;
        case "attempt.cancel_ack":
          this.applyCancelAckTx(msg, now);
          break;
        case "attempt.query_response":
          this.applyQueryResponseWithoutResultTx(msg, now);
          break;
        case "message.ack":
          this.applyWorkerMessageAckTx(workerId, msg, now);
          break;
      }

      return {
        messageId: newId("msg"),
        timestamp: now,
        type: "message.ack",
        targetMessageId: msg.messageId,
        stage: "processed",
      };
    });

    await this.flushPendingNotifications();
    this.schedulePendingTasks();
    return ack;
  }

  private applyAttemptAcceptTx(msg: AttemptAcceptMessage, now: string): void {
    const att = this.store.getAttempt(msg.attemptId)!;
    if (msg.accepted) {
      this.store.updateAttempt(att.attemptId, {
        status: "RUNNING",
        executionHandle: msg.executionHandle ?? att.executionHandle,
        acceptedInputVersion: Math.max(
          att.acceptedInputVersion,
          att.dispatchedInputVersion,
        ),
        lastHeartbeatAt: now,
        updatedAt: now,
      });
      this.store.updateTask(att.taskId, {
        status: "RUNNING",
        updatedAt: now,
      });
      this.store.updateMessageDelivery(
        msg.inReplyTo,
        "processed",
        "accepted",
        now,
      );
    } else {
      this.store.updateAttempt(att.attemptId, {
        status: "FAILED",
        error: msg.reason ?? "rejected by worker",
        updatedAt: now,
      });
      const task = this.store.getTask(att.taskId);
      if (task && task.activeAttemptId === att.attemptId) {
        this.store.updateTask(att.taskId, {
          status: "OPEN",
          activeAttemptId: null,
          updatedAt: now,
        });
      }
      this.store.updateMessageDelivery(
        msg.inReplyTo,
        "rejected",
        msg.reason ?? "rejected",
        now,
      );
    }
  }

  private applyAttemptStatusTx(
    workerId: string,
    msg: AttemptStatusMessage,
    now: string,
  ): void {
    const att = this.store.getAttempt(msg.attemptId)!;
    const worker = this.store.getWorker(workerId);
    if (worker) {
      this.store.setWorkerOnline(workerId, true, now);
    }

    switch (msg.kind) {
      case "heartbeat": {
        // Heartbeat ONLY updates lastHeartbeatAt; NEVER touches lastProgressAt!
        this.store.updateAttempt(att.attemptId, {
          lastHeartbeatAt: now,
          executionHandle: msg.executionHandle ?? att.executionHandle,
          updatedAt: now,
        });
        break;
      }
      case "started": {
        const nextStatus =
          att.status === "DISPATCHING" || att.status === "NEEDS_RECONCILE"
            ? "RUNNING"
            : att.status;
        this.store.updateAttempt(att.attemptId, {
          status: nextStatus,
          executionHandle: msg.executionHandle ?? att.executionHandle,
          lastHeartbeatAt: now,
          updatedAt: now,
        });
        if (nextStatus === "RUNNING") {
          this.store.updateTask(att.taskId, {
            status: "RUNNING",
            updatedAt: now,
          });
        }
        break;
      }
      case "progress": {
        const existingEvidence = safeParseJson<EvidenceRef[]>(
          att.evidenceJson,
          [],
        );
        const mergedEvidence = msg.evidence
          ? [...existingEvidence, ...msg.evidence]
          : existingEvidence;
        const nextStatus =
          att.status === "DISPATCHING" ||
          att.status === "WAITING_INPUT" ||
          att.status === "NEEDS_RECONCILE"
            ? "RUNNING"
            : att.status;
        this.store.updateAttempt(att.attemptId, {
          status: nextStatus,
          executionHandle: msg.executionHandle ?? att.executionHandle,
          lastHeartbeatAt: now,
          lastProgressAt: now,
          lastCheckpointId: msg.checkpointId ?? att.lastCheckpointId,
          evidenceJson: JSON.stringify(mergedEvidence),
          updatedAt: now,
        });
        if (nextStatus === "RUNNING") {
          this.store.updateTask(att.taskId, {
            status: "RUNNING",
            updatedAt: now,
          });
        }
        break;
      }
      case "waiting": {
        this.store.updateAttempt(att.attemptId, {
          status: "WAITING_INPUT",
          lastHeartbeatAt: now,
          updatedAt: now,
        });
        this.store.updateTask(att.taskId, {
          status: "WAITING_INPUT",
          updatedAt: now,
        });
        break;
      }
      case "failed":
      case "aborted": {
        this.store.updateAttempt(att.attemptId, {
          status: "FAILED",
          error: msg.error ?? msg.summary ?? msg.kind,
          updatedAt: now,
        });
        this.store.updateTask(att.taskId, {
          status: "FAILED",
          activeAttemptId: null,
          updatedAt: now,
        });
        this.insertNotificationTx(
          {
            idempotencyKey: `anomaly:${att.attemptId}:${msg.kind}`,
            taskId: att.taskId,
            attemptId: att.attemptId,
            kind: "anomaly",
            summary: `Attempt ${att.attemptId} ${msg.kind}: ${msg.error ?? msg.summary ?? "no detail"}`,
          },
          now,
        );
        break;
      }
    }
  }

  private applyRequestInputTx(
    msg: AttemptRequestInputMessage,
    now: string,
  ): void {
    const att = this.store.getAttempt(msg.attemptId)!;
    const req: PendingInputRequest = {
      requestId: msg.requestId,
      attemptId: msg.attemptId,
      kind: msg.kind,
      prompt: msg.prompt,
      options: msg.options,
      requestedAt: now,
    };
    this.store.updateAttempt(att.attemptId, {
      status: "WAITING_INPUT",
      lastHeartbeatAt: now,
      updatedAt: now,
    });
    this.store.updateTask(att.taskId, {
      status: "WAITING_INPUT",
      pendingInputRequestJson: JSON.stringify(req),
      updatedAt: now,
    });
    this.insertNotificationTx(
      {
        idempotencyKey: `needs_input:${msg.requestId}`,
        taskId: att.taskId,
        attemptId: att.attemptId,
        kind: "needs_input",
        summary: `Worker requested ${msg.kind}: ${msg.prompt}`,
        details: {
          requestId: msg.requestId,
          options: msg.options,
        },
      },
      now,
    );
  }

  private applyCancelAckTx(msg: AttemptCancelAckMessage, now: string): void {
    const att = this.store.getAttempt(msg.attemptId)!;
    this.store.updateMessageDelivery(
      msg.inReplyTo,
      msg.status === "unsupported" ? "unsupported" : "processed",
      msg.detail ?? msg.status,
      now,
    );

    if (msg.status === "cancel_requested") {
      this.store.updateAttempt(att.attemptId, {
        status: "CANCEL_REQUESTED",
        updatedAt: now,
      });
    } else if (msg.status === "cancel_confirmed") {
      this.store.updateAttempt(att.attemptId, {
        status: "CANCELLED",
        updatedAt: now,
      });
      const task = this.store.getTask(att.taskId);
      if (task && task.activeAttemptId === att.attemptId) {
        this.store.updateTask(att.taskId, {
          status: "CANCELLED",
          activeAttemptId: null,
          updatedAt: now,
        });
      }
    } else if (msg.status === "unsupported") {
      this.insertNotificationTx(
        {
          idempotencyKey: `cancel_unsupported:${att.attemptId}:${msg.inReplyTo}`,
          taskId: att.taskId,
          attemptId: att.attemptId,
          kind: "anomaly",
          summary: `Worker reported cancel unsupported for attempt ${att.attemptId}`,
          details: { detail: msg.detail },
        },
        now,
      );
    }
  }

  private applyQueryResponseWithoutResultTx(
    msg: AttemptQueryResponseMessage,
    now: string,
  ): void {
    const att = this.store.getAttempt(msg.attemptId)!;
    this.store.updateMessageDelivery(
      msg.inReplyTo,
      msg.querySupported ? "processed" : "unsupported",
      msg.found ? `found:${msg.state ?? "unknown"}` : "not_found",
      now,
    );

    if (!msg.querySupported) {
      this.markAttemptUnknownTx(
        att,
        "worker query_response reported querySupported=false",
        now,
      );
      return;
    }

    if (!msg.found) {
      // Worker reliably supports query and confirmed it does NOT have this execution.
      if (
        att.status === "DISPATCHING" ||
        att.status === "NEEDS_RECONCILE"
      ) {
        this.store.updateAttempt(att.attemptId, {
          status: "FAILED",
          error: "reconcile query confirmed execution not found on worker",
          updatedAt: now,
        });
        const task = this.store.getTask(att.taskId);
        if (task && task.activeAttemptId === att.attemptId) {
          this.store.updateTask(att.taskId, {
            status: "OPEN",
            activeAttemptId: null,
            updatedAt: now,
          });
        }
      }
      return;
    }

    // Found! Mark any pending attempt.assign outbound message as processed
    this.markOutboundAssignProcessedTx(att.workerId, att.attemptId, now);
    const handle = msg.executionHandle ?? att.executionHandle;
    const checkpoint = msg.lastCheckpointId ?? att.lastCheckpointId;
    const acceptedVer = Math.max(
      att.acceptedInputVersion,
      msg.inputVersion ?? att.dispatchedInputVersion,
    );

    switch (msg.state) {
      case "running":
        this.store.updateAttempt(att.attemptId, {
          status: "RUNNING",
          executionHandle: handle,
          lastCheckpointId: checkpoint,
          acceptedInputVersion: acceptedVer,
          lastHeartbeatAt: now,
          updatedAt: now,
        });
        this.store.updateTask(att.taskId, {
          status: "RUNNING",
          updatedAt: now,
        });
        break;
      case "waiting":
        this.store.updateAttempt(att.attemptId, {
          status: "WAITING_INPUT",
          executionHandle: handle,
          lastCheckpointId: checkpoint,
          lastHeartbeatAt: now,
          updatedAt: now,
        });
        this.store.updateTask(att.taskId, {
          status: "WAITING_INPUT",
          updatedAt: now,
        });
        break;
      case "cancelled":
        this.store.updateAttempt(att.attemptId, {
          status: "CANCELLED",
          executionHandle: handle,
          updatedAt: now,
        });
        this.store.updateTask(att.taskId, {
          status: "CANCELLED",
          activeAttemptId: null,
          updatedAt: now,
        });
        break;
      case "failed":
        this.store.updateAttempt(att.attemptId, {
          status: "FAILED",
          executionHandle: handle,
          error: "reconcile query reported failed",
          updatedAt: now,
        });
        this.store.updateTask(att.taskId, {
          status: "FAILED",
          activeAttemptId: null,
          updatedAt: now,
        });
        break;
      case "unknown":
        this.markAttemptUnknownTx(
          att,
          "worker reported execution state unknown",
          now,
        );
        break;
      case "completed":
        // Completed without inline result: mark VERIFYING and await result or manual review
        this.store.updateAttempt(att.attemptId, {
          status: "COMPLETED",
          executionHandle: handle,
          lastCheckpointId: checkpoint,
          updatedAt: now,
        });
        this.store.updateTask(att.taskId, {
          status: "VERIFYING",
          activeAttemptId: null,
          updatedAt: now,
        });
        break;
    }
  }

  private applyWorkerMessageAckTx(
    workerId: string,
    msg: WorkerMessageAck,
    now: string,
  ): void {
    const outbound = this.store.getMessage(msg.targetMessageId);
    if (!outbound || outbound.workerId !== workerId) {
      return;
    }
    this.store.updateMessageDelivery(
      outbound.messageId,
      msg.stage,
      msg.detail ?? null,
      now,
    );

    if (outbound.msgType === "attempt.append_input" && outbound.attemptId) {
      const att = this.store.getAttempt(outbound.attemptId);
      if (!att) return;
      const worker = this.store.getWorker(workerId);
      const caps = worker
        ? safeParseJson<WorkerCapabilities | null>(worker.capabilitiesJson, null)
        : null;
      const parsedPayload = safeParseJson<{ inputVersion?: number }>(
        outbound.payloadJson,
        {},
      );
      const msgInputVer = msg.inputVersion ?? parsedPayload.inputVersion;

      // Only advance acceptedInputVersion if processed, or submitted when worker's granularity is submitted
      const reachedAccepted =
        msg.stage === "processed" ||
        (msg.stage === "submitted" &&
          caps?.inputAckGranularity === "submitted");

      if (reachedAccepted && typeof msgInputVer === "number") {
        this.store.updateAttempt(att.attemptId, {
          acceptedInputVersion: Math.max(att.acceptedInputVersion, msgInputVer),
          updatedAt: now,
        });
      }
    }
  }

  private async handleAttemptResult(
    workerId: string,
    msg: AttemptResultMessage,
    now: string,
  ): Promise<RouterMessageAck> {
    const pre = this.store.transaction(() => {
      if (this.store.getMessage(msg.messageId)) {
        return { kind: "duplicate" as const };
      }
      const att = this.store.getAttempt(msg.attemptId);
      if (!att) {
        this.insertInboundMessageTx(
          workerId,
          msg.taskId,
          msg.attemptId,
          msg,
          "rejected",
          "attempt not found",
          now,
        );
        return { kind: "rejected" as const, detail: "attempt not found" };
      }
      if (att.workerId !== workerId) {
        this.insertInboundMessageTx(
          workerId,
          att.taskId,
          msg.attemptId,
          msg,
          "rejected",
          "attempt belongs to another worker",
          now,
        );
        return {
          kind: "rejected" as const,
          detail: "attempt belongs to another worker",
        };
      }
      const task = this.store.getTask(att.taskId)!;
      return { kind: "ok" as const, att, task };
    });

    if (pre.kind === "duplicate") {
      return {
        messageId: newId("msg"),
        timestamp: now,
        type: "message.ack",
        targetMessageId: msg.messageId,
        stage: "duplicate",
      };
    }
    if (pre.kind === "rejected") {
      return {
        messageId: newId("msg"),
        timestamp: now,
        type: "message.ack",
        targetMessageId: msg.messageId,
        stage: "rejected",
        detail: pre.detail,
      };
    }

    const payload: AttemptResultPayload = {
      inputVersion: msg.inputVersion,
      conclusion: msg.conclusion,
      evidence: msg.evidence,
      artifacts: msg.artifacts,
      unresolved: msg.unresolved,
      metadata: msg.metadata,
    };

    const decision = await this.evaluateVerification(pre.task, payload);

    this.store.transaction(() => {
      if (this.store.getMessage(msg.messageId)) return;
      this.insertInboundMessageTx(
        workerId,
        pre.task.taskId,
        pre.att.attemptId,
        msg,
        "processed",
        null,
        now,
      );
      this.applyVerifiedResultTx(pre.task.taskId, pre.att.attemptId, payload, decision, now);
    });

    await this.flushPendingNotifications();
    return {
      messageId: newId("msg"),
      timestamp: now,
      type: "message.ack",
      targetMessageId: msg.messageId,
      stage: "processed",
    };
  }

  private async handleQueryResponseWithResult(
    workerId: string,
    msg: AttemptQueryResponseMessage,
    now: string,
  ): Promise<RouterMessageAck> {
    const pre = this.store.transaction(() => {
      if (this.store.getMessage(msg.messageId)) {
        return { kind: "duplicate" as const };
      }
      const att = this.store.getAttempt(msg.attemptId);
      if (!att || att.workerId !== workerId) {
        this.insertInboundMessageTx(
          workerId,
          att?.taskId ?? null,
          msg.attemptId,
          msg,
          "rejected",
          "invalid attempt ownership",
          now,
        );
        return { kind: "rejected" as const };
      }
      const task = this.store.getTask(att.taskId)!;
      return { kind: "ok" as const, att, task };
    });

    if (pre.kind === "duplicate") {
      return {
        messageId: newId("msg"),
        timestamp: now,
        type: "message.ack",
        targetMessageId: msg.messageId,
        stage: "duplicate",
      };
    }
    if (pre.kind === "rejected") {
      return {
        messageId: newId("msg"),
        timestamp: now,
        type: "message.ack",
        targetMessageId: msg.messageId,
        stage: "rejected",
        detail: "invalid attempt ownership",
      };
    }

    const decision = await this.evaluateVerification(pre.task, msg.result!);

    this.store.transaction(() => {
      if (this.store.getMessage(msg.messageId)) return;
      this.insertInboundMessageTx(
        workerId,
        pre.task.taskId,
        pre.att.attemptId,
        msg,
        "processed",
        null,
        now,
      );
      this.store.updateMessageDelivery(
        msg.inReplyTo,
        "processed",
        "found:completed",
        now,
      );
      this.markOutboundAssignProcessedTx(workerId, pre.att.attemptId, now);
      this.applyVerifiedResultTx(
        pre.task.taskId,
        pre.att.attemptId,
        msg.result!,
        decision,
        now,
      );
    });

    await this.flushPendingNotifications();
    return {
      messageId: newId("msg"),
      timestamp: now,
      type: "message.ack",
      targetMessageId: msg.messageId,
      stage: "processed",
    };
  }

  private async evaluateVerification(
    task: TaskRecord,
    result: AttemptResultPayload,
  ): Promise<VerificationDecision> {
    // Hard stale-input gate enforced by Router regardless of plugin implementation
    if (result.inputVersion < task.inputVersion) {
      return {
        status: "stale",
        summary: `Result bound to inputVersion ${result.inputVersion}, but current task inputVersion is ${task.inputVersion}. Retained for reference; not auto-accepted.`,
        reasons: [
          `stale_input_version:${result.inputVersion}<${task.inputVersion}`,
        ],
      };
    }

    const plugin = this.plugins.getWorkPlugin(task.pluginName);
    if (!plugin) {
      return {
        status: result.unresolved.length > 0 ? "needs_review" : "verified",
        summary: result.conclusion,
        reasons:
          result.unresolved.length > 0
            ? ["has_unresolved_items"]
            : ["verified_default"],
      };
    }

    const ctx = this.buildWorkPluginContext(task);
    const decision = await plugin.verifyResult(ctx, result, task.inputVersion);
    if (result.inputVersion < task.inputVersion && decision.status === "verified") {
      return {
        status: "stale",
        summary: "Stale inputVersion prevented auto-acceptance",
        reasons: ["stale_input_version"],
      };
    }
    return decision;
  }

  private applyVerifiedResultTx(
    taskId: string,
    attemptId: string,
    payload: AttemptResultPayload,
    decision: VerificationDecision,
    now: string,
  ): void {
    const task = this.store.getTask(taskId)!;
    const att = this.store.getAttempt(attemptId)!;

    // Persist artifact references in SQLite
    for (const art of payload.artifacts) {
      this.store.insertArtifact({
        artifactId: art.id,
        taskId,
        attemptId,
        kind: art.kind,
        uri: art.uri,
        summary: art.summary ?? null,
        sha256: art.sha256 ?? null,
        createdAt: now,
      });
    }

    const existingEvidence = safeParseJson<EvidenceRef[]>(
      att.evidenceJson,
      [],
    );
    const mergedEvidence = [...existingEvidence, ...payload.evidence];

    // 1. Re-check cancellation inside transaction (guards TOCTOU during async verifyResult)
    if (
      task.status === "CANCELLED" ||
      att.status === "CANCELLED" ||
      att.status === "CANCEL_REQUESTED"
    ) {
      const cancelDecision: VerificationDecision = {
        status: "stale",
        summary:
          "Late result arrived after cancellation; retained for reference only.",
        reasons: ["late_result_after_cancel"],
      };
      this.store.updateAttempt(attemptId, {
        evidenceJson: JSON.stringify(mergedEvidence),
        resultJson: JSON.stringify(payload),
        verificationJson: JSON.stringify(cancelDecision),
        lastProgressAt: now,
        lastHeartbeatAt: now,
        updatedAt: now,
      });
      this.insertNotificationTx(
        {
          idempotencyKey: `result:${attemptId}:stale_cancel:v${payload.inputVersion}`,
          taskId,
          attemptId,
          kind: "stale_result",
          summary: cancelDecision.summary,
          details: {
            verificationStatus: cancelDecision.status,
            reasons: cancelDecision.reasons,
            inputVersion: payload.inputVersion,
            currentTaskInputVersion: task.inputVersion,
          },
        },
        now,
      );
      return;
    }

    // 2. Re-check superseded attempt inside transaction
    if (
      (task.activeAttemptId !== null && task.activeAttemptId !== attemptId) ||
      (task.status === "COMPLETED" && task.activeAttemptId !== attemptId)
    ) {
      const supersededDecision: VerificationDecision = {
        status: "stale",
        summary:
          "Late result from superseded attempt; retained for reference without altering active attempt or task.",
        reasons: ["superseded_attempt"],
      };
      this.store.updateAttempt(attemptId, {
        status: "COMPLETED",
        evidenceJson: JSON.stringify(mergedEvidence),
        resultJson: JSON.stringify(payload),
        verificationJson: JSON.stringify(supersededDecision),
        lastProgressAt: now,
        lastHeartbeatAt: now,
        updatedAt: now,
      });
      this.insertNotificationTx(
        {
          idempotencyKey: `result:${attemptId}:superseded:v${payload.inputVersion}`,
          taskId,
          attemptId,
          kind: "stale_result",
          summary: supersededDecision.summary,
          details: {
            verificationStatus: supersededDecision.status,
            reasons: supersededDecision.reasons,
            activeAttemptId: task.activeAttemptId,
            inputVersion: payload.inputVersion,
            currentTaskInputVersion: task.inputVersion,
          },
        },
        now,
      );
      return;
    }

    // 3. Re-check inputVersion inside transaction (guards concurrent appendUserInput during verifyResult)
    if (payload.inputVersion < task.inputVersion) {
      const staleDecision: VerificationDecision = {
        status: "stale",
        summary: `Result bound to inputVersion ${payload.inputVersion}, but current task inputVersion is ${task.inputVersion}. Retained for reference; not auto-accepted.`,
        reasons: [
          `stale_input_version:${payload.inputVersion}<${task.inputVersion}`,
        ],
      };
      this.store.updateAttempt(attemptId, {
        status: "COMPLETED",
        evidenceJson: JSON.stringify(mergedEvidence),
        resultJson: JSON.stringify(payload),
        verificationJson: JSON.stringify(staleDecision),
        lastProgressAt: now,
        lastHeartbeatAt: now,
        updatedAt: now,
      });
      this.store.updateTask(taskId, {
        status: "VERIFYING",
        activeAttemptId:
          task.activeAttemptId === attemptId ? null : task.activeAttemptId,
        pendingInputRequestJson: null,
        updatedAt: now,
      });
      this.insertNotificationTx(
        {
          idempotencyKey: `result:${attemptId}:stale:v${payload.inputVersion}:cur${task.inputVersion}`,
          taskId,
          attemptId,
          kind: "stale_result",
          summary: staleDecision.summary,
          details: {
            verificationStatus: staleDecision.status,
            reasons: staleDecision.reasons,
            unresolved: payload.unresolved,
            inputVersion: payload.inputVersion,
            currentTaskInputVersion: task.inputVersion,
          },
        },
        now,
      );
      return;
    }

    this.store.updateAttempt(attemptId, {
      status: "COMPLETED",
      evidenceJson: JSON.stringify(mergedEvidence),
      resultJson: JSON.stringify(payload),
      verificationJson: JSON.stringify(decision),
      lastProgressAt: now,
      lastHeartbeatAt: now,
      updatedAt: now,
    });

    const nextTaskStatus =
      decision.status === "verified" ? "COMPLETED" : "VERIFYING";
    this.store.updateTask(taskId, {
      status: nextTaskStatus,
      activeAttemptId:
        task.activeAttemptId === attemptId ? null : task.activeAttemptId,
      pendingInputRequestJson: null,
      updatedAt: now,
    });

    const notifyKind =
      decision.status === "stale"
        ? "stale_result"
        : decision.status === "rejected"
          ? "anomaly"
          : "result_ready";

    this.insertNotificationTx(
      {
        idempotencyKey: `result:${attemptId}:${decision.status}:v${payload.inputVersion}`,
        taskId,
        attemptId,
        kind: notifyKind,
        summary: decision.summary,
        details: {
          verificationStatus: decision.status,
          reasons: decision.reasons,
          unresolved: payload.unresolved,
          inputVersion: payload.inputVersion,
          currentTaskInputVersion: task.inputVersion,
        },
      },
      now,
    );
  }

  // ── Operator / Control Actions ─────────────────────────────────────────────

  async appendUserInput(
    taskId: string,
    req: AppendTaskInputRequest,
  ): Promise<AppendInputResult> {
    const now = this.nowIso();

    const txOut = this.store.transaction(() => {
      const task = this.store.getTask(taskId);
      if (!task) {
        throw new RouterNotFoundError(`task '${taskId}' not found`);
      }

      const nextVersion = req.substantive
        ? task.inputVersion + 1
        : task.inputVersion;

      const contextObj = safeParseJson<Record<string, unknown>>(
        task.contextJson,
        {},
      );
      const userInputs = Array.isArray(contextObj.userInputs)
        ? [...(contextObj.userInputs as unknown[])]
        : [];
      userInputs.push({
        content: req.content,
        substantive: req.substantive,
        inputVersion: nextVersion,
        replyToRequestId: req.replyToRequestId,
        at: now,
      });

      const pendingReq = safeParseJson<PendingInputRequest | null>(
        task.pendingInputRequestJson,
        null,
      );
      const shouldClearPending =
        pendingReq &&
        (!req.replyToRequestId || pendingReq.requestId === req.replyToRequestId);

      this.store.updateTask(taskId, {
        inputVersion: nextVersion,
        contextJson: JSON.stringify({
          ...contextObj,
          userInputs,
        }),
        pendingInputRequestJson: shouldClearPending
          ? null
          : task.pendingInputRequestJson,
        updatedAt: now,
      });

      const updatedTask = this.store.getTask(taskId)!;
      return this.prepareOutboundInputForActiveAttempt(
        updatedTask,
        nextVersion,
        req.content,
        req.substantive,
        req.replyToRequestId,
        now,
      );
    });

    if (txOut.outbound && txOut.workerId) {
      const sent = this.trySendOutbound(txOut.workerId, txOut.outbound);
      return {
        taskId,
        inputVersion: txOut.inputVersion,
        delivered: true,
        stage: sent ? "sent" : "pending",
        messageId: txOut.outbound.messageId,
      };
    }

    return {
      taskId,
      inputVersion: txOut.inputVersion,
      delivered: false,
      stage: txOut.stage,
      detail: txOut.detail,
    };
  }

  private prepareOutboundInputForActiveAttempt(
    task: TaskRecord,
    nextVersion: number,
    content: string,
    substantive: boolean,
    replyToRequestId: string | undefined,
    now: string,
  ): {
    inputVersion: number;
    outbound: AttemptAppendInputMessage | null;
    workerId: string | null;
    stage: "pending" | "queued_on_task" | "unsupported";
    detail?: string;
  } {
    if (!task.activeAttemptId) {
      return {
        inputVersion: nextVersion,
        outbound: null,
        workerId: null,
        stage: "queued_on_task",
      };
    }

    const att = this.store.getAttempt(task.activeAttemptId);
    if (
      !att ||
      att.status === "COMPLETED" ||
      att.status === "FAILED" ||
      att.status === "CANCELLED"
    ) {
      return {
        inputVersion: nextVersion,
        outbound: null,
        workerId: null,
        stage: "queued_on_task",
      };
    }

    const worker = this.store.getWorker(att.workerId);
    const caps = worker
      ? safeParseJson<WorkerCapabilities | null>(worker.capabilitiesJson, null)
      : null;

    if (!caps || !caps.supportsAppendInput) {
      // Honest capability reporting: persist on Task, NEVER send or fake delivery!
      return {
        inputVersion: nextVersion,
        outbound: null,
        workerId: att.workerId,
        stage: "unsupported",
        detail: `worker '${att.workerId}' does not support runtime append_input`,
      };
    }

    const outbound: AttemptAppendInputMessage = {
      messageId: newId("msg"),
      timestamp: now,
      type: "attempt.append_input",
      taskId: task.taskId,
      attemptId: att.attemptId,
      inputVersion: nextVersion,
      content,
      substantive,
      inReplyToRequestId: replyToRequestId,
    };

    this.insertOutboundMessageTx(
      att.workerId,
      task.taskId,
      att.attemptId,
      outbound,
      "pending",
      now,
    );

    const nextAttemptStatus: AttemptStatus =
      att.status === "WAITING_INPUT" ? "RUNNING" : att.status;
    this.store.updateAttempt(att.attemptId, {
      status: nextAttemptStatus,
      dispatchedInputVersion: nextVersion,
      updatedAt: now,
    });
    if (task.status === "WAITING_INPUT") {
      this.store.updateTask(task.taskId, {
        status: "RUNNING",
        updatedAt: now,
      });
    }

    return {
      inputVersion: nextVersion,
      outbound,
      workerId: att.workerId,
      stage: "pending",
    };
  }

  requestCancel(taskId: string, reason: string): CancelTaskResult {
    const now = this.nowIso();

    const txOut = this.store.transaction(() => {
      const task = this.store.getTask(taskId);
      if (!task) {
        throw new RouterNotFoundError(`task '${taskId}' not found`);
      }

      if (!task.activeAttemptId) {
        this.store.updateTask(taskId, {
          status: "CANCELLED",
          updatedAt: now,
        });
        return { kind: "cancelled" as const };
      }

      const att = this.store.getAttempt(task.activeAttemptId)!;
      this.store.updateAttempt(att.attemptId, {
        status: "CANCEL_REQUESTED",
        updatedAt: now,
      });

      const cancelMsg: AttemptCancelMessage = {
        messageId: newId("msg"),
        timestamp: now,
        type: "attempt.cancel",
        taskId,
        attemptId: att.attemptId,
        reason,
      };
      this.insertOutboundMessageTx(
        att.workerId,
        taskId,
        att.attemptId,
        cancelMsg,
        "pending",
        now,
      );

      return {
        kind: "cancel_requested" as const,
        attemptId: att.attemptId,
        workerId: att.workerId,
        cancelMsg,
      };
    });

    if (txOut.kind === "cancelled") {
      return { taskId, status: "cancelled" };
    }

    this.trySendOutbound(txOut.workerId, txOut.cancelMsg);
    return {
      taskId,
      status: "cancel_requested",
      attemptId: txOut.attemptId,
      messageId: txOut.cancelMsg.messageId,
    };
  }

  /**
   * Recover an UNKNOWN or NEEDS_RECONCILE attempt using credible external evidence.
   */
  async reconcileAttemptWithEvidence(
    taskId: string,
    req: ReconcileAttemptRequest,
  ): Promise<AttemptRecord> {
    const now = this.nowIso();

    const existing = this.store.getAttempt(req.attemptId);
    if (!existing || existing.taskId !== taskId) {
      throw new RouterNotFoundError(
        `attempt '${req.attemptId}' not found for task '${taskId}'`,
      );
    }
    if (
      existing.status !== "UNKNOWN" &&
      existing.status !== "NEEDS_RECONCILE" &&
      existing.status !== "DISPATCHING"
    ) {
      throw new RouterConflictError(
        `attempt '${req.attemptId}' in status '${existing.status}' does not need reconciliation`,
      );
    }

    if (req.outcome === "completed") {
      if (!req.result) {
        throw new RouterConflictError(
          "reconciling as completed requires a result payload",
        );
      }
      const task = this.store.getTask(taskId)!;
      const decision = await this.evaluateVerification(task, req.result);
      this.store.transaction(() => {
        this.applyVerifiedResultTx(
          taskId,
          req.attemptId,
          req.result!,
          decision,
          now,
        );
      });
      await this.flushPendingNotifications();
      return this.store.getAttempt(req.attemptId)!;
    }

    this.store.transaction(() => {
      if (req.outcome === "running") {
        this.store.updateAttempt(req.attemptId, {
          status: "RUNNING",
          executionHandle: req.executionHandle ?? existing.executionHandle,
          lastHeartbeatAt: now,
          updatedAt: now,
        });
        this.store.updateTask(taskId, {
          status: "RUNNING",
          updatedAt: now,
        });
      } else if (req.outcome === "failed") {
        this.store.updateAttempt(req.attemptId, {
          status: "FAILED",
          error: req.detail ?? "reconciled as failed",
          updatedAt: now,
        });
        this.store.updateTask(taskId, {
          status: "OPEN",
          activeAttemptId: null,
          updatedAt: now,
        });
      } else if (req.outcome === "cancelled") {
        this.store.updateAttempt(req.attemptId, {
          status: "CANCELLED",
          updatedAt: now,
        });
        this.store.updateTask(taskId, {
          status: "CANCELLED",
          activeAttemptId: null,
          updatedAt: now,
        });
      }
    });

    if (req.outcome === "failed") {
      this.schedulePendingTasks();
    }
    return this.store.getAttempt(req.attemptId)!;
  }

  /**
   * Re-verifies a persisted attempt result for a VERIFYING task without requiring the worker
   * to re-deliver the result or letting callers force a verification outcome.
   */
  async reverifyAttempt(
    taskId: string,
    req: ReverifyAttemptRequest,
  ): Promise<ReverifyAttemptResult> {
    const flightKey = `${taskId}:${req.attemptId}`;
    const existingFlight = this.inFlightReverify.get(flightKey);
    if (existingFlight) {
      return existingFlight;
    }
    const promise = this.reverifyAttemptInternal(taskId, req);
    this.inFlightReverify.set(flightKey, promise);
    try {
      return await promise;
    } finally {
      if (this.inFlightReverify.get(flightKey) === promise) {
        this.inFlightReverify.delete(flightKey);
      }
    }
  }

  private async reverifyAttemptInternal(
    taskId: string,
    req: ReverifyAttemptRequest,
  ): Promise<ReverifyAttemptResult> {
    const now = this.nowIso();

    const pre = this.store.transaction(() => {
      const task = this.store.getTask(taskId);
      if (!task) {
        throw new RouterNotFoundError(`task '${taskId}' not found`);
      }
      const att = this.store.getAttempt(req.attemptId);
      if (!att || att.taskId !== taskId) {
        throw new RouterNotFoundError(
          `attempt '${req.attemptId}' not found for task '${taskId}'`,
        );
      }
      if (!att.resultJson) {
        throw new RouterConflictError(
          `attempt '${req.attemptId}' has no persisted result to reverify`,
        );
      }
      const persistedResult = JSON.parse(att.resultJson) as AttemptResultPayload;

      if (
        task.status === "CANCELLED" ||
        att.status === "CANCELLED" ||
        att.status === "CANCEL_REQUESTED"
      ) {
        const cancelDecision: VerificationDecision = {
          status: "stale",
          summary:
            "Result cannot complete task after cancellation; retained for reference only.",
          reasons: ["late_result_after_cancel"],
        };
        this.store.updateAttempt(att.attemptId, {
          verificationJson: JSON.stringify(cancelDecision),
          updatedAt: now,
        });
        this.insertNotificationTx(
          {
            idempotencyKey: `result:${att.attemptId}:stale_cancel:v${persistedResult.inputVersion}`,
            taskId,
            attemptId: att.attemptId,
            kind: "stale_result",
            summary: cancelDecision.summary,
            details: {
              verificationStatus: cancelDecision.status,
              reasons: cancelDecision.reasons,
              inputVersion: persistedResult.inputVersion,
              currentTaskInputVersion: task.inputVersion,
            },
          },
          now,
        );
        return {
          kind: "done" as const,
          task: this.store.getTask(taskId)!,
          attempt: this.store.getAttempt(att.attemptId)!,
          decision: cancelDecision,
          idempotent: false,
        };
      }

      if (task.activeAttemptId !== null && task.activeAttemptId !== att.attemptId) {
        const supersededDecision: VerificationDecision = {
          status: "stale",
          summary:
            "Result belongs to a superseded attempt; retained without altering active attempt or task.",
          reasons: ["superseded_attempt"],
        };
        this.store.updateAttempt(att.attemptId, {
          verificationJson: JSON.stringify(supersededDecision),
          updatedAt: now,
        });
        this.insertNotificationTx(
          {
            idempotencyKey: `result:${att.attemptId}:superseded:v${persistedResult.inputVersion}`,
            taskId,
            attemptId: att.attemptId,
            kind: "stale_result",
            summary: supersededDecision.summary,
            details: {
              verificationStatus: supersededDecision.status,
              reasons: supersededDecision.reasons,
              activeAttemptId: task.activeAttemptId,
              inputVersion: persistedResult.inputVersion,
              currentTaskInputVersion: task.inputVersion,
            },
          },
          now,
        );
        return {
          kind: "done" as const,
          task: this.store.getTask(taskId)!,
          attempt: this.store.getAttempt(att.attemptId)!,
          decision: supersededDecision,
          idempotent: false,
        };
      }

      if (task.status === "COMPLETED" && att.status === "COMPLETED") {
        const existingDecision = safeParseJson<VerificationDecision | null>(
          att.verificationJson,
          null,
        );
        if (
          existingDecision?.status === "verified" &&
          persistedResult.inputVersion === task.inputVersion &&
          req.expectedInputVersion === task.inputVersion
        ) {
          return {
            kind: "done" as const,
            task,
            attempt: att,
            decision: existingDecision,
            idempotent: true,
          };
        }
        throw new RouterConflictError(
          `task '${taskId}' is already COMPLETED`,
        );
      }

      if (task.status !== "VERIFYING" || att.status !== "COMPLETED") {
        throw new RouterConflictError(
          `task '${taskId}' (status=${task.status}) / attempt '${att.attemptId}' (status=${att.status}) cannot be reverified`,
        );
      }

      if (
        req.expectedInputVersion !== task.inputVersion ||
        persistedResult.inputVersion < task.inputVersion
      ) {
        const staleDecision: VerificationDecision = {
          status: "stale",
          summary: `Result bound to inputVersion ${persistedResult.inputVersion} (expected ${req.expectedInputVersion}), but current task inputVersion is ${task.inputVersion}. Retained for reference; not auto-accepted.`,
          reasons: [
            `stale_input_version:${persistedResult.inputVersion}<${task.inputVersion}`,
          ],
        };
        this.store.updateAttempt(att.attemptId, {
          verificationJson: JSON.stringify(staleDecision),
          updatedAt: now,
        });
        this.insertNotificationTx(
          {
            idempotencyKey: `result:${att.attemptId}:stale:v${persistedResult.inputVersion}:cur${task.inputVersion}`,
            taskId,
            attemptId: att.attemptId,
            kind: "stale_result",
            summary: staleDecision.summary,
            details: {
              verificationStatus: staleDecision.status,
              reasons: staleDecision.reasons,
              unresolved: persistedResult.unresolved,
              inputVersion: persistedResult.inputVersion,
              currentTaskInputVersion: task.inputVersion,
            },
          },
          now,
        );
        return {
          kind: "done" as const,
          task: this.store.getTask(taskId)!,
          attempt: this.store.getAttempt(att.attemptId)!,
          decision: staleDecision,
          idempotent: false,
        };
      }

      return {
        kind: "evaluate" as const,
        task,
        att,
        persistedResult,
      };
    });

    if (pre.kind === "done") {
      await this.flushPendingNotifications();
      return {
        task: pre.task,
        attempt: pre.attempt,
        decision: pre.decision,
        idempotent: pre.idempotent,
      };
    }

    const decision = await this.evaluateVerification(
      pre.task,
      pre.persistedResult,
    );

    const committed = this.store.transaction(() => {
      const task = this.store.getTask(taskId)!;
      const att = this.store.getAttempt(req.attemptId)!;

      if (
        task.status === "CANCELLED" ||
        att.status === "CANCELLED" ||
        att.status === "CANCEL_REQUESTED"
      ) {
        const cancelDecision: VerificationDecision = {
          status: "stale",
          summary:
            "Result cannot complete task after cancellation; retained for reference only.",
          reasons: ["late_result_after_cancel"],
        };
        this.store.updateAttempt(att.attemptId, {
          verificationJson: JSON.stringify(cancelDecision),
          updatedAt: now,
        });
        this.insertNotificationTx(
          {
            idempotencyKey: `result:${att.attemptId}:stale_cancel:v${pre.persistedResult.inputVersion}`,
            taskId,
            attemptId: att.attemptId,
            kind: "stale_result",
            summary: cancelDecision.summary,
            details: {
              verificationStatus: cancelDecision.status,
              reasons: cancelDecision.reasons,
              inputVersion: pre.persistedResult.inputVersion,
              currentTaskInputVersion: task.inputVersion,
            },
          },
          now,
        );
        return {
          task: this.store.getTask(taskId)!,
          attempt: this.store.getAttempt(att.attemptId)!,
          decision: cancelDecision,
          idempotent: false,
        };
      }

      if (task.activeAttemptId !== null && task.activeAttemptId !== att.attemptId) {
        const supersededDecision: VerificationDecision = {
          status: "stale",
          summary:
            "Result belongs to a superseded attempt; retained without altering active attempt or task.",
          reasons: ["superseded_attempt"],
        };
        this.store.updateAttempt(att.attemptId, {
          verificationJson: JSON.stringify(supersededDecision),
          updatedAt: now,
        });
        this.insertNotificationTx(
          {
            idempotencyKey: `result:${att.attemptId}:superseded:v${pre.persistedResult.inputVersion}`,
            taskId,
            attemptId: att.attemptId,
            kind: "stale_result",
            summary: supersededDecision.summary,
            details: {
              verificationStatus: supersededDecision.status,
              reasons: supersededDecision.reasons,
              activeAttemptId: task.activeAttemptId,
              inputVersion: pre.persistedResult.inputVersion,
              currentTaskInputVersion: task.inputVersion,
            },
          },
          now,
        );
        return {
          task: this.store.getTask(taskId)!,
          attempt: this.store.getAttempt(att.attemptId)!,
          decision: supersededDecision,
          idempotent: false,
        };
      }

      if (task.status === "COMPLETED") {
        const existingDecision = safeParseJson<VerificationDecision>(
          att.verificationJson,
          decision,
        );
        return {
          task,
          attempt: att,
          decision: existingDecision,
          idempotent: true,
        };
      }

      if (
        pre.persistedResult.inputVersion < task.inputVersion ||
        req.expectedInputVersion < task.inputVersion
      ) {
        const staleDecision: VerificationDecision = {
          status: "stale",
          summary: `Result bound to inputVersion ${pre.persistedResult.inputVersion}, but current task inputVersion is ${task.inputVersion}. Retained for reference; not auto-accepted.`,
          reasons: [
            `stale_input_version:${pre.persistedResult.inputVersion}<${task.inputVersion}`,
          ],
        };
        this.store.updateAttempt(att.attemptId, {
          verificationJson: JSON.stringify(staleDecision),
          updatedAt: now,
        });
        this.store.updateTask(taskId, {
          status: "VERIFYING",
          updatedAt: now,
        });
        this.insertNotificationTx(
          {
            idempotencyKey: `result:${att.attemptId}:stale:v${pre.persistedResult.inputVersion}:cur${task.inputVersion}`,
            taskId,
            attemptId: att.attemptId,
            kind: "stale_result",
            summary: staleDecision.summary,
            details: {
              verificationStatus: staleDecision.status,
              reasons: staleDecision.reasons,
              unresolved: pre.persistedResult.unresolved,
              inputVersion: pre.persistedResult.inputVersion,
              currentTaskInputVersion: task.inputVersion,
            },
          },
          now,
        );
        return {
          task: this.store.getTask(taskId)!,
          attempt: this.store.getAttempt(att.attemptId)!,
          decision: staleDecision,
          idempotent: false,
        };
      }

      this.store.updateAttempt(att.attemptId, {
        verificationJson: JSON.stringify(decision),
        updatedAt: now,
      });

      const nextTaskStatus =
        decision.status === "verified" ? "COMPLETED" : "VERIFYING";
      this.store.updateTask(taskId, {
        status: nextTaskStatus,
        pendingInputRequestJson: null,
        updatedAt: now,
      });

      const notifyKind =
        decision.status === "stale"
          ? "stale_result"
          : decision.status === "rejected"
            ? "anomaly"
            : "result_ready";

      this.insertNotificationTx(
        {
          idempotencyKey: `result:${att.attemptId}:${decision.status}:v${pre.persistedResult.inputVersion}`,
          taskId,
          attemptId: att.attemptId,
          kind: notifyKind,
          summary: decision.summary,
          details: {
            verificationStatus: decision.status,
            reasons: decision.reasons,
            unresolved: pre.persistedResult.unresolved,
            inputVersion: pre.persistedResult.inputVersion,
            currentTaskInputVersion: task.inputVersion,
          },
        },
        now,
      );

      return {
        task: this.store.getTask(taskId)!,
        attempt: this.store.getAttempt(att.attemptId)!,
        decision,
        idempotent: false,
      };
    });

    await this.flushPendingNotifications();
    return committed;
  }

  // ── Scheduler & Supervisor ─────────────────────────────────────────────────

  schedulePendingTasks(): AttemptRecord[] {
    const now = this.nowIso();
    const dispatched: Array<{
      workerId: string;
      attempt: AttemptRecord;
      assignMsg: AttemptAssignMessage;
    }> = [];

    this.store.transaction(() => {
      const openTasks = this.store.listOpenSchedulableTasks();
      if (openTasks.length === 0) return;

      const workers = this.store.listWorkers().filter((w) => w.online);
      if (workers.length === 0) return;

      const activeCounts = new Map<string, number>();
      for (const w of workers) {
        activeCounts.set(
          w.workerId,
          this.store.listActiveAttemptsForWorker(w.workerId).length,
        );
      }

      for (const task of openTasks) {
        const requiredResources = safeParseJson<string[]>(
          task.requiredResourcesJson,
          [],
        );
        const requiredCaps = safeParseJson<RequiredWorkerCapabilities>(
          task.requiredCapabilitiesJson,
          {},
        );

        const chosen = workers.find((w) => {
          const caps = safeParseJson<WorkerCapabilities>(
            w.capabilitiesJson,
            {
              runtime: w.runtime,
              resources: [],
              supportsAppendInput: false,
              supportsQuery: false,
              supportsCancel: false,
              supportsResume: false,
              inputAckGranularity: "received",
              maxConcurrency: 1,
            },
          );
          const count = activeCounts.get(w.workerId) ?? 0;
          if (count >= caps.maxConcurrency) return false;
          for (const res of requiredResources) {
            if (!caps.resources.includes(res)) return false;
          }
          if (requiredCaps.supportsAppendInput && !caps.supportsAppendInput)
            return false;
          if (requiredCaps.supportsQuery && !caps.supportsQuery) return false;
          if (requiredCaps.supportsCancel && !caps.supportsCancel) return false;
          if (requiredCaps.supportsResume && !caps.supportsResume) return false;
          return true;
        });

        if (!chosen) continue;

        const attemptId = newId("att");
        const packet: TaskPacket = {
          taskId: task.taskId,
          attemptId,
          inputVersion: task.inputVersion,
          phase: task.phase,
          goal: task.goal,
          context: safeParseJson<Record<string, unknown>>(task.contextJson, {}),
          authScope: safeParseJson(task.authScopeJson, {
            mode: "read_only",
            allowedResources: [],
            allowedActions: [],
            forbiddenActions: [],
          }),
          deliverableSpec: safeParseJson(task.deliverableSpecJson, {}),
        };

        const assignMsg: AttemptAssignMessage = {
          messageId: newId("msg"),
          timestamp: now,
          type: "attempt.assign",
          packet,
        };

        const attempt: AttemptRecord = {
          attemptId,
          taskId: task.taskId,
          workerId: chosen.workerId,
          phase: task.phase,
          status: "DISPATCHING",
          executionHandle: null,
          dispatchedInputVersion: task.inputVersion,
          acceptedInputVersion: 0,
          packetJson: JSON.stringify(packet),
          lastHeartbeatAt: null,
          lastProgressAt: null,
          lastCheckpointId: null,
          evidenceJson: "[]",
          resultJson: null,
          verificationJson: null,
          error: null,
          createdAt: now,
          updatedAt: now,
        };

        this.store.insertAttempt(attempt);
        this.store.updateTask(task.taskId, {
          status: "DISPATCHING",
          activeAttemptId: attemptId,
          updatedAt: now,
        });
        this.insertOutboundMessageTx(
          chosen.workerId,
          task.taskId,
          attemptId,
          assignMsg,
          "pending",
          now,
        );

        activeCounts.set(chosen.workerId, (activeCounts.get(chosen.workerId) ?? 0) + 1);
        dispatched.push({
          workerId: chosen.workerId,
          attempt,
          assignMsg,
        });
      }
    });

    for (const item of dispatched) {
      this.trySendOutbound(item.workerId, item.assignMsg);
    }

    return dispatched.map((d) => d.attempt);
  }

  /**
   * Periodic supervision check separating heartbeat liveness from progress stalls.
   */
  async tickSupervisor(): Promise<void> {
    const nowDate = this.nowFn();
    const nowMs = nowDate.getTime();
    const now = nowDate.toISOString();
    const queriesToSend: Array<{ workerId: string; msg: AttemptQueryMessage }> =
      [];

    this.store.transaction(() => {
      const active = this.store.listAttemptsByStatuses([
        "DISPATCHING",
        "RUNNING",
      ]);
      for (const att of active) {
        const hbRef = Date.parse(att.lastHeartbeatAt ?? att.updatedAt);
        if (nowMs - hbRef > this.heartbeatTimeoutMs) {
          const worker = this.store.getWorker(att.workerId);
          const caps = worker
            ? safeParseJson<WorkerCapabilities | null>(
                worker.capabilitiesJson,
                null,
              )
            : null;
          if (caps?.supportsQuery) {
            this.store.updateAttempt(att.attemptId, {
              status: "NEEDS_RECONCILE",
              updatedAt: now,
            });
            this.store.updateTask(att.taskId, {
              status: "NEEDS_RECONCILE",
              updatedAt: now,
            });
            const queryMsg: AttemptQueryMessage = {
              messageId: newId("msg"),
              timestamp: now,
              type: "attempt.query",
              queryId: newId("qry"),
              taskId: att.taskId,
              attemptId: att.attemptId,
              executionHandle: att.executionHandle ?? undefined,
            };
            this.insertOutboundMessageTx(
              att.workerId,
              att.taskId,
              att.attemptId,
              queryMsg,
              "pending",
              now,
            );
            queriesToSend.push({ workerId: att.workerId, msg: queryMsg });
          } else {
            this.markAttemptUnknownTx(
              att,
              "heartbeat timeout and worker does not support query",
              now,
            );
          }
          continue;
        }

        if (att.status === "RUNNING") {
          const progRef = Date.parse(att.lastProgressAt ?? att.createdAt);
          if (nowMs - progRef > this.progressStallTimeoutMs) {
            this.insertNotificationTx(
              {
                idempotencyKey: `progress_stall:${att.attemptId}:${att.lastProgressAt ?? "init"}`,
                taskId: att.taskId,
                attemptId: att.attemptId,
                kind: "anomaly",
                summary: `Attempt ${att.attemptId} is alive (heartbeat ok) but has made no progress for ${this.progressStallTimeoutMs}ms`,
              },
              now,
            );
          }
        }
      }

      const reconciling = this.store.listAttemptsByStatuses([
        "NEEDS_RECONCILE",
      ]);
      for (const att of reconciling) {
        const recRef = Date.parse(att.updatedAt);
        if (nowMs - recRef > this.reconcileTimeoutMs) {
          this.markAttemptUnknownTx(
            att,
            `reconcile timed out after ${this.reconcileTimeoutMs}ms without confirmation`,
            now,
          );
        }
      }
    });

    for (const q of queriesToSend) {
      this.trySendOutbound(q.workerId, q.msg);
    }
    await this.flushPendingNotifications();
  }

  // ── Internal Helpers ───────────────────────────────────────────────────────

  private markOutboundAssignProcessedTx(
    workerId: string,
    attemptId: string,
    now: string,
  ): void {
    const pending = this.store.listPendingOutboundMessages(workerId);
    for (const row of pending) {
      if (row.attemptId === attemptId && row.msgType === "attempt.assign") {
        this.store.updateMessageDelivery(
          row.messageId,
          "processed",
          "reconciled_found",
          now,
        );
      }
    }
  }

  markOutboundSent(messageId: string): void {
    const current = this.store.getMessage(messageId);
    if (current && current.deliveryState === "pending") {
      this.store.updateMessageDelivery(
        messageId,
        "sent",
        current.detail,
        this.nowIso(),
      );
    }
  }

  private trySendOutbound(
    workerId: string,
    msg: RouterToWorkerMessage,
  ): boolean {
    if (!this.transport) return false;
    const sent = this.transport.send(workerId, msg);
    if (sent) {
      const current = this.store.getMessage(msg.messageId);
      if (current && current.deliveryState === "pending") {
        this.store.updateMessageDelivery(
          msg.messageId,
          "sent",
          current.detail,
          this.nowIso(),
        );
      }
    }
    return sent;
  }

  private insertOutboundMessageTx(
    workerId: string,
    taskId: string | null,
    attemptId: string | null,
    msg: RouterToWorkerMessage,
    deliveryState: MessageDeliveryState,
    now: string,
  ): void {
    this.store.insertMessage({
      messageId: msg.messageId,
      direction: "outbound",
      workerId,
      taskId,
      attemptId,
      msgType: msg.type,
      payloadJson: JSON.stringify(msg),
      deliveryState,
      detail: null,
      createdAt: now,
      updatedAt: now,
    });
  }

  private insertInboundMessageTx(
    workerId: string,
    taskId: string | null,
    attemptId: string | null,
    msg: WorkerToRouterMessage,
    deliveryState: MessageDeliveryState,
    detail: string | null,
    now: string,
  ): void {
    this.store.insertMessage({
      messageId: msg.messageId,
      direction: "inbound",
      workerId,
      taskId,
      attemptId,
      msgType: msg.type,
      payloadJson: JSON.stringify(msg),
      deliveryState,
      detail,
      createdAt: now,
      updatedAt: now,
    });
  }

  private markAttemptUnknownTx(
    att: AttemptRecord,
    reason: string,
    now: string,
  ): void {
    this.store.updateAttempt(att.attemptId, {
      status: "UNKNOWN",
      error: reason,
      updatedAt: now,
    });
    const task = this.store.getTask(att.taskId);
    if (task && task.activeAttemptId === att.attemptId) {
      this.store.updateTask(att.taskId, {
        status: "UNKNOWN",
        updatedAt: now,
      });
    }
    this.insertNotificationTx(
      {
        idempotencyKey: `unknown:${att.attemptId}`,
        taskId: att.taskId,
        attemptId: att.attemptId,
        kind: "unknown_state",
        summary: `Attempt ${att.attemptId} entered UNKNOWN state: ${reason}`,
      },
      now,
    );
  }

  private insertNotificationTx(
    payload: NotificationPayload,
    now: string,
  ): void {
    this.store.insertNotification({
      notificationId: newId("ntf"),
      idempotencyKey: payload.idempotencyKey,
      taskId: payload.taskId,
      attemptId: payload.attemptId ?? null,
      kind: payload.kind,
      summary: payload.summary,
      payloadJson: JSON.stringify(payload),
      status: "pending",
      createdAt: now,
      updatedAt: now,
    });
  }

  async flushPendingNotifications(): Promise<void> {
    const pending = this.store.listPendingNotifications();
    if (pending.length === 0) return;
    const notifiers = this.plugins.listNotifiers();
    if (notifiers.length === 0) return;

    for (const row of pending) {
      const payload = JSON.parse(row.payloadJson) as NotificationPayload;
      let anyFailed = false;
      for (const n of notifiers) {
        try {
          await n.notify(payload);
        } catch {
          anyFailed = true;
        }
      }
      if (!anyFailed) {
        this.store.updateNotificationStatus(
          row.notificationId,
          "sent",
          this.nowIso(),
        );
      }
    }
  }

  private buildWorkPluginContext(task: TaskRecord): WorkPluginContext {
    const attempts = this.store.listAttemptsByTask(task.taskId);
    const evidence: EvidenceRef[] = [];
    for (const a of attempts) {
      evidence.push(...safeParseJson<EvidenceRef[]>(a.evidenceJson, []));
    }
    return {
      taskId: task.taskId,
      pluginName: task.pluginName,
      title: task.title,
      goal: task.goal,
      phase: task.phase,
      status: task.status,
      inputVersion: task.inputVersion,
      groupKey: task.groupKey ?? undefined,
      context: safeParseJson<Record<string, unknown>>(task.contextJson, {}),
      attempts: attempts.map((a) => ({
        attemptId: a.attemptId,
        workerId: a.workerId,
        phase: a.phase,
        status: a.status,
        dispatchedInputVersion: a.dispatchedInputVersion,
        acceptedInputVersion: a.acceptedInputVersion,
        lastCheckpointId: a.lastCheckpointId ?? undefined,
      })),
      evidence,
    };
  }
}

function eventRecordToInbound(rec: EventRecord): InboundEvent {
  return {
    eventId: rec.eventId,
    source: rec.source,
    kind: rec.kind,
    occurredAt: rec.occurredAt,
    dedupKey: rec.dedupKey ?? undefined,
    groupKey: rec.groupKey ?? undefined,
    subscriptionKey: rec.subscriptionKey ?? undefined,
    payload: safeParseJson<Record<string, unknown>>(rec.payloadJson, {}),
    rawText: rec.rawText ?? undefined,
  };
}

function safeParseJson<T>(raw: string | null | undefined, fallback: T): T {
  if (!raw) return fallback;
  try {
    return JSON.parse(raw) as T;
  } catch {
    return fallback;
  }
}
