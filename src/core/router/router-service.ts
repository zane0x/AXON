import { appendRecent, verificationReader, type VerificationContext } from "../../sdk/agent-history.js";
import type { AgentOriginal } from "../../sdk/agent-memory.js";
import { indexOriginal } from "./agent-originals.js";
import crypto from "node:crypto";
import type { ReturnChannel } from "../../sdk/return-channel.js";
import type { ReturnOrigin } from "../store/return-channels.js";
import { advanceScan, awaitingFence, missingProof, offerScan, scanEvidence } from "./agent-scan.js";
import { readerRevision } from "../../sdk/agent-reader-progress.js";
import type { ScanHead } from "../store/agent-scans.js";
import { observationEnvelope, observationOffer, observationReceipt, parked, parkObservation, retireOffer } from "./agent-observation-wait.js";
import { confirmedWait, durableAgent, occupiesSlot, pendingAnswer, queuedAnswer, reservedAnswer, suspendedId } from "./agent-wait.js";
import { withdrawalProbeDue } from "./withdrawal-evidence.js";
import { ReturnHost } from "./return-channels.js";
import { VerificationFollowUps, type ReworkInput } from "./verification-follow-up.js";
import { privateTask, reservedKey, sameOrigin, scopedKey, storedReturnEvent } from "./return-intake.js";
import {
  CapabilityGrantSchema, CapabilityGrantRequestSchema, CapabilityGrantRevokeSchema, CapabilityGrantCheckSchema,
  MONETARY_MAX_RECEIPTS_PER_RESERVATION,
  MonetaryAuthorizationReviseRequestSchema,
  MonetaryAuthorizationRevokeRequestSchema,
  MonetarySettlementRequestSchema,
  MonetaryUsageVerificationResultSchema,
  TaskMonetaryBudgetConfigSchema,
  canonicalMonetaryJson,
  monetaryGoalDigest,
  monetaryScopeDigest,
  monetarySha256,
  type CapabilityGrant, type CapabilityGrantRequest, type CapabilityGrantRevoke, type CapabilityGrantCheck,
  type MonetaryAuthorizationReviseRequest,
  type MonetaryAuthorizationRevokeRequest,
  type MonetaryOperationKind,
  type MonetarySettlementRequest,
  type MonetaryUsageVerificationResult,
  type TaskPacketMonetaryReservation,
} from "../../protocol/index.js";
import type {
  CapabilityGrantRecord,
  MonetaryAuthorizationRecord,
  MonetaryConflictRecord,
  MonetaryReservationRecord,
} from "../store/types.js";
import {
  computeMonetaryBudgetSummary,
  parseStrategyMaxSpend,
  toMonetaryAuthorizationView,
  toMonetaryConflictSummary,
  toMonetaryReservationReceipt,
} from "./monetary-budget.js";
import type { ScopedGoalInput, ScopedGoalInputAuthority, ScopedGoalInputPolicy, ScopedGoalInputResult, ScopedInputReceipt } from "./conversation-input.js";
import {
  EVENT_TRIAGE_DEFAULT_MAX_LEASE_TTL_MS,
  EVENT_TRIAGE_HARD_MAX_LEASE_TTL_MS,
  EVENT_TRIAGE_MAX_EVIDENCE_PER_CYCLE,
  EVENT_TRIAGE_MAX_INSPECT_EVIDENCE,
  EVENT_TRIAGE_MAX_PAYLOAD_BYTES,
  EVENT_TRIAGE_MAX_RECEIPTS_PER_SCOPE,
  EVENT_TRIAGE_MAX_REQUEST_ENVELOPE_BYTES,
  EventTriageInspectRequestSchema,
  EventTriagePreviewRequestSchema,
  EventTriageReceiptQuerySchema,
  EventTriageRouteRequestSchema,
  TriageLeaseAcquireRequestSchema,
  TriageLeaseReleaseRequestSchema,
  TriageLeaseRenewRequestSchema,
  TriageLeaseTakeoverRequestSchema,
  TriageOperationQueryRequestSchema,
  TriageOperationRecordRequestSchema,
  canonicalTriageHash,
  isDefinitiveSettledOperationState,
  type EventTriageAuthorityContext,
  type EventTriageCycleRecord,
  type EventTriageEvidenceRecord,
  type EventTriageInspectRequest,
  type EventTriageInspectResult,
  type EventTriageLeaseRecord,
  type EventTriagePolicy,
  type EventTriagePreviewRequest,
  type EventTriagePreviewResult,
  type EventTriageReceiptQuery,
  type EventTriageReceiptRecord,
  type EventTriageReceiptResult,
  type EventTriageRouteRequest,
  type EventTriageRouteResult,
  type TriageEvidenceView,
  type TriageGoalSummary,
  type TriageLeaseAcquireRequest,
  type TriageLeaseReleaseRequest,
  type TriageLeaseRenewRequest,
  type TriageLeaseResult,
  type TriageLeaseTakeoverRequest,
  type TriageLeaseView,
  type TriageOperationObservedState,
  type TriageOperationQueryRequest,
  type TriageOperationQueryResult,
  type TriageOperationRecordRequest,
  type TriageOperationRecordResult,
  type TriageReceiptView,
  type TriageRevisionMetadata,
} from "./event-triage.js";
import { isDeepStrictEqual } from "node:util";
import { z } from "zod";
import {
  type ActiveExecutionSummary,
  type AppendTaskInputRequest,
  type ApproveTaskRequest,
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
  type DeliveredResultReceipt,
  validNativeResultEnvelope,
  AttemptResultPayloadSchema,
  type AdoptDeliveredResultRequest,
  GrantChildPlanStartsRequestSchema,
  type GrantChildPlanStartsRequest,
  type RebindTaskRequest,
  type VerifyDeliveredResultRequest,
  WorkerAttemptAdviceNotesSchema,
  type WorkerAttemptAdviceResponse,
  WorkPluginAttemptAuthorizationResultSchema,
  WorkerAttemptAuthorizationRequestIdSchema,
  type WorkerAttemptAuthorizationResponse,
  AuthScopeSchema,
  authScopeSha256,
  DeliverableSpecSchema,
  DynamicResourceLabelsSchema,
  type EvidenceRef,
  type IngestEventRequest,
  type ReconcileAttemptRequest,
  type RetryTaskRequest,
  RecoverDispatchRejectionRequestSchema,
  type RecoverDispatchRejectionRequest,
  type RecoverDispatchRejectionReceipt,
  type ReverifyAttemptRequest,
  type RevokePermissionRequest,
  type RouterMessageAck,
  type RouterTerminalAttempt,
  type RouterToWorkerMessage,
  type TaskPacket,
  type WorkerCapabilities,
  type WorkerMessageAck,
  type WorkerRegisterMessage,
  type WorkerRegisteredMessage,
  type WorkerSyncRequest,
  type WorkerSyncResponse,
  type WorkerTrackedAttemptRef,
  type WorkerToRouterMessage,
} from "../../protocol/index.js";
import type {
  ChildPlanLimits,
  ContinuationExecutorInput,
  ContinuationMonetaryBudgetView,
  ContinuationRecoveryAction,
  MonetaryBudgetSummary,
  MonetaryUsageVerificationContext,
  TaskContinuationPolicy,
  TrustedGoalPrincipal,
  ChildDispatchOrderContext,
  DeliveredResultBinding,
  ChildTaskMetadata,
  ChildStartReceipt,
  ChildWriteResources,
  ChildTaskSpec,
  DecisionActionKind,
  DecisionPolicyChildView,
  DecisionPolicyContext,
  DecisionProposal,
  DecisionTriggerKind,
  InboundEvent,
  NotificationPayload,
  RequiredWorkerCapabilities,
  TaskApprovalGate,
  TaskPlan,
  TaskReworkPolicy,
  VerificationDecision,
  GoalArbitrationInput,
  GoalArbitrationVerdict,
  GoalCounterevidence,
  GoalParentHandoffSummary,
  GoalParentDecisionInput,
  GoalParentLocalDecision,
  GoalParentNativeReviewInput,
  GoalRootNativeDecisionInput,
  GoalParentNativeHandoffSummary,
  WorkPlugin,
  WorkPluginAttemptAdviceContext,
  WorkPluginAttemptAuthorizationContext,
  WorkPluginContext,
} from "../../sdk/index.js";
import { validateSemanticResultInput, buildAttemptResultPayload, canonicalResultJson } from "../../worker-sdk/semantic-result.js";
import type { PluginRegistry } from "../plugins/registry.js";
import type {
  AttemptRecord,
  AttemptStatus,
  ChildDispatchChoice,
  ContinuationCallRecord,
  ContinuationProgressRecord,
  ChildPlanStartGrant,
  DeliveredResultRecovery,
  ChildPlanSource,
  ChildSlotRecord,
  EventRecord,
  EventRoutingStatus,
  GoalOwnerRecord,
  GoalReviewCase,
  GoalArbitrationRecord,
  GoalParentHandoffEdge,
  GoalParentHandoffRecord,
  GoalParentDecisionJob,
  GoalParentNativeAssessment,
  GoalParentNativeHandoffRecord,
  GoalRootNativeDecisionJob,
  GoalRootDecisionNotice,
  GoalRootDecisionNoticeSource,
  NotificationRecord,
  MessageDeliveryState,
  MessageRecord,
  PendingInputRequest,
  Store,
  TaskDecisionRecord,
  TaskRecord,
  TaskReworkBinding,
  TaskReworkRebindRecord,
  TaskStatus,
  TaskTriggerRecord,
} from "../store/types.js";

import { attentionDeliverability, prepareNotificationAttention } from "./notification-attention.js";

import { ChildPlanLimitsSchema, ChildPlanSchema, TaskReworkPolicySchema, OwnerReviewDeadlineSchema, childPlanLimits, normalizeChildPlan, scopeWithin, type NormalizedChildTaskSpec } from "./child-plan.js";

import { applyStrategy, ContinuationStrategySchema, hasNewVerifiedProgress, observeStrategy, StrategyIdSchema } from "./continuation-strategy.js";

/** A dependency bound at plan admission to one node generation. It releases
 * only while that exact node and ancestor chain are still current. */
interface ChildDependencyBinding {
  ref: string;
  taskId: string;
  inputVersion: number;
  ancestors: Array<{ taskId: string; inputVersion: number }>;
}

const ChildReviewSnapshotSchema = z.object({
  attemptId: z.string().min(1),
  inputVersion: z.number().int().positive(),
  snapshotSha256: z.string().regex(/^[a-f0-9]{64}$/),
});
type ChildReviewSnapshot = z.infer<typeof ChildReviewSnapshotSchema>;
const childReviewTriggerPrefix = "child_review:";
const childReviewNoticePrefix = "child_review_notice:";
const goalRootNoticePrefix = "goal_root_decision_notice:";
const workerInputSummary = ({ kind, prompt }: Pick<PendingInputRequest, "kind" | "prompt">) =>
  `Worker requested ${kind}: ${prompt}`;
const ChildReviewNoticeGuardSchema = z.object({ source: z.string(), snapshot: ChildReviewSnapshotSchema });

const ChildDispatchPreferenceSchema = z.object({
  order: z.array(z.string()).max(32),
  reason: z.string().trim().min(1).max(300),
}).strict();

interface ChildDispatchGroup {
  slot: ChildSlotRecord;
  remaining: Map<string, { task: TaskRecord; slot: ChildSlotRecord }>;
}

const confirmedFailedAttemptDetail = "attempt already confirmed failed";

const DecisionActionKindSchema = z.enum([
  "wait_approval",
  "dispatch_children",
  "dispatch_phase",
  "rework",
  "reverify_result",
  "schedule_timer",
  "notify",
  "complete_task",
  "noop",
]);

const DecisionProposalSchema = z.object({
  action: DecisionActionKindSchema,
  expectedInputVersion: z.number().int().positive(),
  reason: z.string().min(1),
  idempotencyKey: z.string().min(1).optional(),
  children: ChildPlanSchema.optional(),
  childPlanLimits: ChildPlanLimitsSchema.optional(),
  nextPhase: z
    .object({
      phase: z.string().min(1),
      goal: z.string().min(1),
      authScope: AuthScopeSchema.optional(),
      requiredResources: z.array(z.string()).optional(),
      deliverableSpec: DeliverableSpecSchema.optional(),
      contextPatch: z.record(z.unknown()).optional(),
    })
    .optional(),
  reworkInstructions: z.string().min(1).optional(),
  reverify: z
    .object({
      attemptId: z.string().min(1),
      expectedInputVersion: z.number().int().positive(),
    })
    .optional(),
  approvalPrompt: z
    .object({
      approvalKey: z.string().min(1).optional(),
      prompt: z.string().min(1),
      requiredForActions: z.array(DecisionActionKindSchema).optional(),
    })
    .optional(),
  timer: z
    .object({
      timerKey: z.string().min(1).optional(),
      delayMs: z.number().int().positive().optional(),
      fireAt: z.string().min(1).optional(),
      reason: z.string().min(1),
      payload: z.record(z.unknown()).optional(),
    })
    .optional(),
  notification: z
    .object({
      summary: z.string().min(1),
      kind: z
        .enum([
          "result_ready",
          "needs_input",
          "anomaly",
          "unknown_state",
          "stale_result",
        ])
        .optional(),
    })
    .optional(),
});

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

/** Retryable result-verification pressure. Do not acknowledge an uncommitted result. */
export class RouterResultVerificationUnavailableError extends Error {
  constructor() {
    super("result verification temporarily unavailable");
    this.name = "RouterResultVerificationUnavailableError";
  }
}

interface WorkerResultGate {
  readonly done: Promise<void>;
  waiters: number;
  retryableFailure?: RouterResultVerificationUnavailableError;
}

const maxWorkerResultWaiters = 8;

export interface WorkerTransport {
  send(workerId: string, message: RouterToWorkerMessage): boolean;
}

const ContinuationPolicySchema = z.object({
  executor: z.string().min(1).max(128),
  maxCalls: z.number().int().min(0).max(Number.MAX_SAFE_INTEGER),
  decideBefore: z.string().datetime({ offset: true })
    .refine((value) => Number.isFinite(Date.parse(value)), "invalid continuation cutoff")
    .transform((value) => new Date(value).toISOString()),
  strategy: ContinuationStrategySchema.optional(),
}).strict();

const GoalOwnerBindingSchema = z.object({
  deferredVerification: z.boolean().optional(),
  executor: z.string().min(1).max(128),
  principalId: z.string().min(1).max(128),
  reviewBefore: OwnerReviewDeadlineSchema,
  applyAdvice: z.object({
    approvalKey: z.string().min(1).max(128).refine((key) => key.trim() === key, "approval key must be nonblank and exact"),
    useChildApprovalGate: z.boolean().optional(),
  }).strict().optional(),
  arbitration: z.object({
    arbiter: z.string().min(1).max(128),
    principalId: z.string().min(1).max(128),
    requireWorkerPrincipal: z.boolean().optional(),
  }).strict().optional(),
  handoffUnresolved: z.boolean().optional(),
  parentDecision: z.object({
    handler: z.string().min(1).max(128),
    principalId: z.string().min(1).max(128),
    approvalKey: z.string().min(1).max(128).refine((value) => value.trim() === value),
    useChildApprovalGate: z.boolean().optional(),
    acceptNativeAtRoot: z.boolean().optional(),
  }).strict().optional(),
  rootDecisionNotice: z.object({
    notifier: z.string().min(1).max(128),
    principalId: z.string().min(1).max(128),
    approvalKey: z.string().min(1).max(128).refine((value) => value.trim() === value),
  }).strict().optional(),
  parentNativeReview: z.object({ verifier: z.string().min(1).max(128),
    principalId: z.string().min(1).max(128) }).strict().optional(),
}).strict();

const GoalCounterevidenceSchema = z.object({
  statement: z.string().min(1).max(1200).refine((value) => !!value.trim()),
  evidenceIds: z.array(z.string().min(1).max(128)).min(1).max(12)
    .refine((ids) => new Set(ids).size === ids.length, "duplicate evidence references"),
}).strict();
const GoalArbitrationVerdictSchema = z.object({
  disposition: z.enum(["uphold", "suggest_local_follow_up", "unresolved"]),
  reason: z.string().min(1).max(1200).refine((value) => !!value.trim()),
}).strict();

const GoalParentNativeVerdictSchema = z.object({
  outcome: z.enum(["confirmed", "not_confirmed", "indeterminate"]),
}).strict();

const GoalParentLocalDecisionSchema = z.object({
  outcome: z.enum(["acknowledge", "await_local_follow_up", "unresolved"]),
}).strict();

const ContinuationProposalSchema = z.discriminatedUnion("action", [
  z.object({ action: z.literal("noop"), expectedInputVersion: z.number().int().positive(), reason: z.string().min(1).max(2000), counterevidence: GoalCounterevidenceSchema.optional() }).strict(),
  z.object({ action: z.literal("rework"), expectedInputVersion: z.number().int().positive(), reason: z.string().min(1).max(2000),
    reworkInstructions: z.string().min(1).max(8000), strategyId: StrategyIdSchema.optional(),
    counterevidence: GoalCounterevidenceSchema.optional() }).strict(),
]);

export interface RouterServiceOptions {
  returnChannels?: readonly ReturnChannel[];
  scopedGoalInput?: ScopedGoalInputPolicy;
  eventTriage?: EventTriagePolicy;
  store: Store;
  plugins: PluginRegistry;
  /** Host opt-in for the local machine result metadata journal. */
  recordMachineResults?: boolean;
  allowedWorkers: Iterable<string>;
  heartbeatIntervalMs?: number;
  heartbeatTimeoutMs?: number;
  progressStallTimeoutMs?: number;
  reconcileTimeoutMs?: number;
  decisionTimeoutMs?: number;
  workerResultVerificationTimeoutMs?: number;
  serverInstanceId?: string;
  now?: () => Date;
  continuationMonotonicNow?: () => number;
}

export interface IngestEventResult {
  duplicate: boolean;
  routingStatus: EventRoutingStatus;
  eventId: string;
  taskId: string | null;
  coalesced: boolean;
  routedBySubscription: boolean;
  reviewReason?: string;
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

export interface ApproveTaskResult {
  task: TaskRecord;
  approvedKeys: string[];
  triggerId?: string;
}

export interface RevokePermissionResult {
  task: TaskRecord;
  revokedActions: DecisionActionKind[];
  approvedKeys: string[];
}

export interface GrantChildPlanStartsResult {
  grant: ChildPlanStartGrant;
  idempotent: boolean;
  childPlan: {
    inputVersion: number;
    planSha256: string;
    limits: ChildPlanLimits;
    startsUsed: number;
    startsRemaining: number | null;
    concurrencyUsed: number;
  };
}

export interface RetryTaskResult {
  task: TaskRecord;
  dispatchGeneration: number;
  dispatchedAttemptId: string | null;
  resumedFromAttemptId: string | null;
}

export type DispatchWaitInfo =
  | { reason: "dynamic_resources_unavailable"; required: string[] }
  | {
      reason:
        | "pinned_worker_busy"
        | "pinned_worker_offline"
        | "pinned_worker_incompatible"
        | "pinned_rework_input_changed"
        | "pinned_rework_authorization_changed";
      workerId: string;
      priorAttemptId: string;
      priorInputVersion: number;
      bindingInputVersion: number;
      currentInputVersion: number;
      details?: string[];
      rebindAllowed: boolean;
    };

export interface RebindTaskResult {
  idempotent: boolean;
  task: TaskRecord;
  binding: TaskReworkBinding;
  dispatchedAttemptId: string | null;
}

interface DispatchRejectionEntry {
  attemptId: string;
  workerId: string;
  phase: string;
  inputVersion: number;
  dispatchGeneration: number;
  reason: string;
  rejectedAt: string;
}

export interface RegisterWorkerOutcome {
  registered: WorkerRegisteredMessage;
  outboundToPush: RouterToWorkerMessage[];
}

interface TaskEventSnapshot {
  taskId: string;
  inputVersion: number;
  updatedAt: string;
  status: TaskStatus;
  contextJson: string;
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
  readonly decisionTimeoutMs: number;

  private readonly recordMachineResults: boolean;
  private readonly scopedGoalInput?: ScopedGoalInputPolicy;
  private readonly eventTriage?: EventTriagePolicy;
  private readonly allowedWorkers: Set<string>;
  private readonly nowFn: () => Date;
  private readonly dynamicNowMs: () => number;
  private readonly continuationMonotonicNow: () => number;
  private continuationClockBase: { wallMs: number; monoMs: number };
  private readonly activeConnections = new Map<string, object>();
  private readonly registeredGrantConnections=new Map<string,object>();
  private readonly observationWorkers = new WeakMap<object, WorkerCapabilities>();
  private readonly scanWorkers = new WeakMap<object, WorkerCapabilities>();
  private readonly missingFences = new WeakMap<object, Map<string, { query: AttemptQueryMessage; head: ScanHead }>>();
  private readonly scanChecks = new WeakMap<object, Map<string, {
    query: AttemptQueryMessage; ownerId: string; expires: number; projected: boolean;
  }>>();
  private readonly registeredNativeConnections=new Map<string,object>();
  // Availability is connection-local, never restored from the durable worker record.
  private readonly dynamicResourceSnapshots = new Map<string, {
    version: number; expiresAt: number; resources: Set<string>;
  }>();
  private readonly inFlightEvents = new Map<string, Promise<IngestEventResult>>();
  private readonly workerResultGates = new Map<string, WorkerResultGate>();
  private readonly workerResultVerificationTimeoutMs: number;
  private readonly inFlightReverify = new Map<string, Promise<ReverifyAttemptResult>>();
  private transport: WorkerTransport | null = null;
  private readonly runningChildTriggers = new Set<string>();
  private capabilityGrantOperator?: string;
  private monetaryBudgetOperator?: string;
  private readonly grantEgress = new Set<string>();
  /** Host-only configuration. Never derive the principal from request bodies. */
  configureCapabilityGrantOperator(actorId: string): void {
    if (!/^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}(?![\s\S])/.test(actorId) || this.allowedWorkers.has(actorId) ||
        actorId === this.monetaryBudgetOperator ||
        !this.store.capabilityGrants || !this.store.dispatchRecovery) throw new Error("Capability grant operator or durable store unavailable");
    this.capabilityGrantOperator = actorId;
  }
  configureMonetaryBudgetOperator(actorId: string): void {
    if (!/^[A-Za-z0-9][A-Za-z0-9_.:/@-]{0,127}(?![\s\S])/.test(actorId) || this.allowedWorkers.has(actorId) ||
        actorId === this.capabilityGrantOperator ||
        !this.store.monetaryBudget) throw new Error("Monetary budget operator or durable store unavailable");
    this.monetaryBudgetOperator = actorId;
  }
  private nativeResultRecoveryConfigured = false;
  /** Trusted server enables this only when a distinct protected operator is configured. */
  setNativeResultRecoveryConfigured(enabled: boolean): void { this.nativeResultRecoveryConfigured = enabled; }
  private readonly runningResultRecoveries = new Map<string, Promise<DeliveredResultRecovery>>();
  private readonly sendingGuardedNotices = new Set<string>();
  private readonly returnHost?: ReturnHost;
  private readonly followUps: VerificationFollowUps;

  constructor(opts: RouterServiceOptions) {
    this.store = opts.store;
    this.scopedGoalInput = opts.scopedGoalInput;
    if (this.scopedGoalInput && !opts.store.scopedInputs) throw new Error("Scoped goal input requires transactional receipts");
    this.eventTriage = opts.eventTriage;
    if (this.eventTriage && !opts.store.eventTriage) throw new Error("Event triage requires a durable event triage store");
    this.recordMachineResults = opts.recordMachineResults === true;
    if (this.recordMachineResults && !this.store.machineResults) {
      throw new Error("recordMachineResults requires a store with a durable machine-result journal");
    }
    this.plugins = opts.plugins;
    this.allowedWorkers = new Set(opts.allowedWorkers);
    this.heartbeatIntervalMs = opts.heartbeatIntervalMs ?? 5000;
    this.heartbeatTimeoutMs = opts.heartbeatTimeoutMs ?? 15000;
    this.progressStallTimeoutMs = opts.progressStallTimeoutMs ?? 60000;
    this.reconcileTimeoutMs = opts.reconcileTimeoutMs ?? 30000;
    this.decisionTimeoutMs = opts.decisionTimeoutMs ?? 5000;
    const resultTimeout = opts.workerResultVerificationTimeoutMs ?? 60_000;
    if (!Number.isFinite(resultTimeout) || resultTimeout < 1 || resultTimeout > 2_147_483_647) {
      throw new RangeError("workerResultVerificationTimeoutMs must be between 1 and 2147483647");
    }
    this.workerResultVerificationTimeoutMs = resultTimeout;
    this.serverInstanceId = opts.serverInstanceId ?? newId("srv");
    this.nowFn = opts.now ?? (() => new Date());
    this.followUps = new VerificationFollowUps(this.store, this.plugins,
      task => this.describeReworkBudget(task), () => this.nowIso(), (task, origin, requireBinding) => {
        const agent = this.returnHost?.agent(origin);
        return agent?.work.name === task.pluginName && this.returnHost!.permitsAgent(task.taskId) &&
          agent.current(JSON.parse(task.contextJson), task.taskId, requireBinding);
      });
    if (opts.returnChannels !== undefined) {
      this.returnHost = new ReturnHost(this.store, opts.returnChannels,
        (event, origin) => this.ingest(event, origin), name => this.plugins.getWorkPlugin(name),
        () => this.nowIso(), this.followUps, taskId => {
          const now = this.nowIso();
          const result = this.requestCancelTx(taskId, "private withdrawal", now);
          if (result.kind === "cancelled") return { send() {} };
          // A pre-stop query cannot attest the outcome of this operation.
          for (const row of this.store.listPendingOutboundMessages(result.workerId)) {
            if (row.attemptId === result.attemptId && row.msgType === "attempt.query") {
              this.store.updateMessageDelivery(row.messageId, "rejected", "superseded by withdrawal", now);
            }
          }
          return { cancelId: result.cancelMsg.messageId, send: () => {
            this.trySendOutbound(result.workerId, result.cancelMsg);
          } };
        }, this.serverInstanceId, {
          intervalMs: this.progressStallTimeoutMs, heartbeatMaxAgeMs: this.heartbeatTimeoutMs,
          noWorker: task => !this.store.listWorkers().some(w => w.online && this.workerMatchesTaskRequirements(w, task)),
        }, (id, owner, instance) => this.recheckProgress(id, owner, instance));
    }
    this.continuationMonotonicNow = opts.continuationMonotonicNow ?? (() => performance.now());
    this.continuationClockBase = { wallMs: this.nowFn().getTime(), monoMs: this.continuationMonotonicNow() };
    // Use a monotonic clock in production: NTP adjustments cannot revive leases.
    this.dynamicNowMs = opts.now ? () => this.nowFn().getTime() : () => performance.now();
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
    this.dynamicResourceSnapshots.delete(workerId);
    this.registeredGrantConnections.delete(workerId);
    this.registeredNativeConnections.delete(workerId);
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
    this.registeredGrantConnections.delete(workerId);
    this.registeredNativeConnections.delete(workerId);
    this.onWorkerDisconnect(workerId);
    return true;
  }

  /** Trusted server calls only after successful registration on the actual connection. */
  markConnectionRegistered(workerId:string,connToken:object,capabilities:WorkerCapabilities):void {
    if(this.activeConnections.get(workerId)!==connToken)return;
    this.registeredGrantConnections.delete(workerId);
    this.registeredNativeConnections.delete(workerId);
    this.scanWorkers.delete(connToken);
    this.missingFences.delete(connToken);
    this.scanChecks.delete(connToken);
    this.observationWorkers.delete(connToken);
    if (capabilities.supportsObservationWait && capabilities.runtime === "axon.super-agent" &&
        capabilities.supportsResume && capabilities.supportsAppendInput && capabilities.supportsQuery) {
      this.observationWorkers.set(connToken, structuredClone(capabilities));
    }
    if (capabilities.agentInstanceId && capabilities.supportsQuery && capabilities.supportsResume &&
        capabilities.runtime === "axon.super-agent") this.scanWorkers.set(connToken, structuredClone(capabilities));
    if(capabilities.supportsCapabilityGrants===true && capabilities.supportsQuery===true)
      this.registeredGrantConnections.set(workerId,connToken);
    if(capabilities.supportsProtectedNativeResultRecovery===true && capabilities.supportsQuery===true)
      this.registeredNativeConnections.set(workerId,connToken);
  }
  private isGrantConnectionActive(workerId:string,token?:object):boolean {
    const current=this.activeConnections.get(workerId);
    return !!current && this.registeredGrantConnections.get(workerId)===current && (!token || current===token);
  }

  private isProtectedNativeConnectionActive(workerId:string,token?:object):boolean {
    const active=this.activeConnections.get(workerId);
    return !!active && this.registeredNativeConnections.get(workerId)===active && (!token || token===active);
  }

  isConnectionActive(workerId: string): boolean {
    return this.activeConnections.has(workerId);
  }

  /**
   * Runs once on Router boot to recover persisted state safely without blind retries.
   */
  async startupRecovery(): Promise<void> {
    this.dynamicResourceSnapshots.clear();
    const now = this.nowIso();
    const { pendingEvents, pendingTriggers } = this.store.transaction(() => {
      this.store.markAllWorkersOffline(now);
      const activeAttempts = this.store.listAttemptsByStatuses([
        "DISPATCHING",
        "RUNNING",
        "WAITING_INPUT",
      ]);
      for (const att of activeAttempts) {
        const wait = parked(this.store, att);
        if (wait) {
          retireOffer(this.store, att, wait, now);
          continue;
        }
        if (att.status === "DISPATCHING" && this.store.getChildDispatchExposure(att.attemptId) === false) continue;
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
          this.recordContinuationWorkerRecovery(task, att.attemptId, now);
        }
      }
      this.syncMonetaryReservationStatesTx(undefined, now);
      return {
        pendingEvents: this.store.listPendingEvents(),
        pendingTriggers: this.store.listPendingTriggers(),
      };
    });

    for (const evt of pendingEvents) {
      try {
        const origin = reservedKey(evt.eventId) ? this.store.returns?.origin(evt.eventId) : undefined;
        if (origin?.commandPlugin || origin?.agentPlugin) continue;
        await this.routeEvent(eventRecordToInbound(evt), now);
      } catch {
        // Leave event PENDING if a plugin transiently fails during boot
      }
    }
    for (const trig of pendingTriggers) {
      await this.evaluateAndApplyTrigger(trig);
    }
    if (this.store.listActiveChildPlans().length) this.schedulePendingTasks();
    await this.flushPendingNotifications();
  }

  /**
   * Called when a worker's active connection closes unexpectedly.
   * Moves active attempts to NEEDS_RECONCILE rather than FAILED or blind retry.
   */
  onWorkerDisconnect(workerId: string): void {
    this.dynamicResourceSnapshots.delete(workerId);
    const now = this.nowIso();
    this.store.transaction(() => {
      const worker = this.store.getWorker(workerId);
      if (worker) {
        this.store.setWorkerOnline(workerId, false, now);
      }
      const attempts = this.store.listActiveAttemptsForWorker(workerId);
      for (const att of attempts) {
        const wait = parked(this.store, att);
        if (wait) {
          retireOffer(this.store, att, wait, now);
          continue;
        }
        if (att.status === "DISPATCHING" && this.store.getChildDispatchExposure(att.attemptId) === false) continue;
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
            this.recordContinuationWorkerRecovery(task, att.attemptId, now);
          }
        }
      }
      this.syncMonetaryReservationStatesTx(undefined, now);
    });
  }

  // ── Event Ingestion (Dedup -> Subscription -> Grouping -> Task) ────────────

  async ingestEvent(raw: IngestEventRequest): Promise<IngestEventResult> {
    if ([raw.eventId, raw.dedupKey, raw.groupKey, raw.subscriptionKey].some(reservedKey)) {
      throw new Error("Reserved return key");
    }
    return this.ingest(raw);
  }

  async startReturnChannels(): Promise<void> {
    if (!this.returnHost) return;
    // Startup recovery runs before transports start. Wait for the selected
    // channel and its current grants before considering a pending command.
    const pending = this.store.listPendingEvents().filter(e => reservedKey(e.eventId));
    await this.returnHost.start();
    for (const row of pending) {
      try {
        const origin = this.store.returns?.origin(row.eventId);
        if ((origin?.commandPlugin || origin?.agentPlugin) && this.store.getEventById(row.eventId)?.routingStatus === "PENDING") {
          await this.ingest(storedReturnEvent(row), origin);
        }
      } catch { /* Still pending. Only an exact, currently authorized retry can proceed. */ }
    }
  }

  stopReturnChannels(): Promise<void> {
    return this.returnHost?.stop() ?? Promise.resolve();
  }

  private async ingest(raw: IngestEventRequest, origin?: ReturnOrigin): Promise<IngestEventResult> {
    const flightKeys: string[] = [];
    if (raw.eventId) flightKeys.push(`id:${raw.eventId}`);
    if (raw.dedupKey) flightKeys.push(`dedup:${raw.dedupKey}`);

    for (const key of flightKeys) {
      const existingFlight = this.inFlightEvents.get(key);
      if (existingFlight) {
        const res = await existingFlight;
        if (origin && !sameOrigin(origin, this.store.returns?.origin(res.eventId))) throw new Error("Different origin");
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

    const promise = this.ingestEventInternal(raw, origin);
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
    origin?: ReturnOrigin,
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
        if (origin && !sameOrigin(origin, this.store.returns?.origin(existing.eventId))) throw new Error("Different origin");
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
      if (origin) this.store.returns!.record(candidateEvent.eventId, origin);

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

  private async routeChildReview(event: InboundEvent, now: string): Promise<IngestEventResult> {
    const slot = event.subscriptionKey ? this.store.getChildSlot(event.subscriptionKey) : undefined;
    const task = slot ? this.store.getTask(slot.taskId) : undefined;
    const plugin = task ? this.plugins.getWorkPlugin(task.pluginName) : undefined;
    const parsed = ChildReviewSnapshotSchema.safeParse(event.payload);
    let reason = !task ? "child_not_found"
      : this.store.goalOwners?.getBinding(task.taskId) ? "owner_review_requires_trusted_case"
      : !plugin?.onEvent || !plugin.childReviewSources?.includes(event.source) ? "child_review_not_enabled"
      : !parsed.success ? "invalid_child_review_snapshot"
      : !this.matchesChildReview(task, parsed.data) ? "stale_child_review" : undefined;
    let summary: string | undefined;
    if (!reason && task && plugin?.onEvent) {
      try {
        const proposal = await plugin.onEvent(this.buildWorkPluginContext(task), event);
        if (proposal.action !== "attach_evidence" || proposal.substantive === true || proposal.contextPatch) {
          reason = "child_review_not_accepted";
        }
        else summary = proposal.summary;
      } catch {
        reason = "child_review_hook_failed";
      }
    }

    const result = this.store.transaction(() => {
      const stored = this.store.getEventById(event.eventId)!;
      if (stored.routingStatus !== "PENDING") return { duplicate: true, status: stored.routingStatus, taskId: stored.taskId };
      const fresh = task ? this.store.getTask(task.taskId) : undefined;
      if (!reason && (!fresh || !parsed.success || !this.matchesChildReview(fresh, parsed.data))) {
        reason = "stale_child_review";
      }
      const status = reason ? "IGNORED" as const : "ROUTED" as const;
      const taskId = fresh?.taskId ?? null;
      this.store.updateEventRouting(event.eventId, status, taskId);
      if (reason || !fresh || !parsed.success) return { duplicate: false, status, taskId };
      const trigger = this.enqueueTriggerTx(fresh.taskId, "external_event", childReviewTriggerPrefix + event.eventId,
        summary ?? event.rawText ?? "Child review", {
          kind: event.kind, source: event.source, eventId: event.eventId, snapshot: parsed.data, payload: event.payload,
        }, now, true);
      return { duplicate: false, status, taskId, trigger };
    });

    if (result.trigger) {
      await this.evaluateAndApplyTrigger(result.trigger);
      await this.flushPendingNotifications();
    }

    return {
      duplicate: result.duplicate, routingStatus: result.status, eventId: event.eventId,
      taskId: result.taskId, coalesced: false, routedBySubscription: !result.duplicate && result.status === "ROUTED",
      ...(reason && !result.duplicate ? { reviewReason: reason } : {}),
    };
  }

  private async routeEvent(
    event: InboundEvent,
    now: string,
  ): Promise<IngestEventResult> {
    const origin = reservedKey(event.eventId) ? this.store.returns?.origin(event.eventId) : undefined;
    if (reservedKey(event.eventId) && (!origin || origin.source !== event.source || !this.returnHost?.configured(origin))) {
      // A recovery without the exact admission principal leaves the event pending.
      throw new Error("Return origin unavailable");
    }
    const compatible = (id: string) => privateTask(id)
      ? !!origin && sameOrigin(origin, this.store.returns?.destination(id)) : !origin;
    const command = origin && this.returnHost!.command(event, origin);
    const agent = origin && this.returnHost!.agent(origin);
    const observed = !!agent && event.kind === "super_agent.observation";
    const checkAccess = () => {
      if (observed && !this.returnHost!.observations.accepts(event, origin!)) throw Error("Inactive subscription");
      if (agent && !agent.access(event, origin!.conversationRef, this.store.returns?.inbox, this.nowIso())) {
        throw new Error("Agent intake unavailable");
      }
    };
    checkAccess();
    // Reserved review events are addressed to a native child and never fall through to task admission.
    if (event.kind === "axon.child_review") return this.routeChildReview(event, now);

    // 1. Subscription routing first (kept separate from grouping)
    const subscribedTaskId = event.subscriptionKey
      ? (this.store.findActiveTaskIdBySubscription(
          "event_key",
          event.subscriptionKey,
        ) ??
        this.store.findActiveTaskIdBySubscription(
          "task_id",
          event.subscriptionKey,
        ))
      : undefined;

    if (agent && (event.groupKey || !event.subscriptionKey || !origin ||
        scopedKey(origin, agent.relation(event)) !== event.subscriptionKey ||
        (event.kind === "super_agent.request" ? !!subscribedTaskId : !subscribedTaskId))) {
      throw new Error("No exact Super Agent relation");
    }
    if (command && subscribedTaskId) throw new Error("Private command requires a new root");
    if (subscribedTaskId) {
      if (!compatible(subscribedTaskId) || this.store.eventTriage?.getCycleByTaskId(subscribedTaskId)) {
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
      const task = this.store.getTask(subscribedTaskId);
      if (task) {
        if (task.status === "CANCELLED" || task.status === "COMPLETED") {
          const termOutcome = this.store.transaction(() => {
            const latestEvt = this.store.getEventById(event.eventId);
            if (latestEvt && latestEvt.routingStatus !== "PENDING") {
              return {
                duplicate: true,
                routingStatus: latestEvt.routingStatus,
                taskId: latestEvt.taskId,
              };
            }
            this.store.updateEventRouting(event.eventId, "IGNORED", task.taskId);
            this.insertNotificationTx(
              {
                idempotencyKey: `stale_event:${event.eventId}`,
                taskId: task.taskId,
                kind: "stale_result",
                summary: `Ignored event ${event.eventId} because task ${task.taskId} is already ${task.status}`,
                details: {
                  eventId: event.eventId,
                  reason: "task_terminal_before_eval",
                  taskStatus: task.status,
                },
              },
              now,
            );
            return {
              duplicate: false,
              routingStatus: "IGNORED" as EventRoutingStatus,
              taskId: task.taskId,
            };
          });
          await this.flushPendingNotifications();
          return {
            duplicate: termOutcome.duplicate,
            routingStatus: termOutcome.routingStatus,
            eventId: event.eventId,
            taskId: termOutcome.taskId,
            coalesced: false,
            routedBySubscription: false,
          };
        }

        const snapshot: TaskEventSnapshot = {
          taskId: task.taskId,
          inputVersion: task.inputVersion,
          updatedAt: task.updatedAt,
          status: task.status,
          contextJson: task.contextJson,
        };
        const plugin = this.plugins.getWorkPlugin(task.pluginName);
        const ctx = this.buildWorkPluginContext(task);
        if (agent && (agent.work !== plugin || !this.returnHost!.permitsAgent(task.taskId) ||
            !this.returnHost!.permitsAnswer(event, origin!, task.taskId))) {
          throw new Error("Unexpected agent subscription");
        }
        const proposal = agent ? agent.amend(ctx, event, !!task.pendingInputRequestJson) : plugin?.onEvent
          ? await plugin.onEvent(ctx, event)
          : { action: "attach_evidence" as const, summary: event.rawText };

        let parkedInput = false;
        let outboundToPush: RouterToWorkerMessage | null = null;
        let targetWorkerId: string | null = null;

        const subOutcome = this.store.transaction(() => {
          const latestEvt = this.store.getEventById(event.eventId);
          if (latestEvt && latestEvt.routingStatus !== "PENDING") {
            return {
              alreadyFinalized: true as const,
              routingStatus: latestEvt.routingStatus,
              taskId: latestEvt.taskId,
              conflict: false,
            };
          }

          const guard = this.checkEventProposalSnapshotTx(
            event,
            snapshot,
            proposal.action,
            now,
          );
          if (!guard.fresh) {
            return {
              alreadyFinalized: false as const,
              routingStatus: "IGNORED" as EventRoutingStatus,
              taskId: guard.taskId,
              trigger: null,
              conflict: true,
            };
          }

          const freshTask = guard.task;
          checkAccess();
          if (agent && (!this.returnHost!.permitsAgent(freshTask.taskId) ||
              (agent.routerOwned && !agent.current(JSON.parse(freshTask.contextJson), freshTask.taskId)) ||
              !this.returnHost!.permitsAnswer(event, origin!, freshTask.taskId))) throw new Error("Agent authorization changed");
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
              conflict: false,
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
          if (!agent?.memoryBytes) subEvents.push({
            eventId: event.eventId,
            kind: event.kind,
            source: event.source,
            summary: proposal.summary ?? event.rawText ?? event.kind,
            occurredAt: event.occurredAt,
          });
          const mergedContext: Record<string, unknown> = preserveReservedChildContext(contextObj, {
            ...contextObj,
            ...(proposal.contextPatch ?? {}),
            subscriptionEvents: subEvents,
          });

          if (proposal.action === "update_input") {
            const substantive = proposal.substantive ?? true;
            const nextVersion = substantive
              ? freshTask.inputVersion + 1
              : freshTask.inputVersion;
            const pending = agent && freshTask.pendingInputRequestJson
              ? JSON.parse(freshTask.pendingInputRequestJson) as PendingInputRequest : undefined;
            if (pending && (pending.attemptId !== freshTask.activeAttemptId || pending.kind !== "clarification")) {
              throw new Error("Not a current clarification");
            }
            if (pending) {
              const attempt = this.store.getAttempt(pending.attemptId);
              if (!attempt || (durableAgent(this.store, freshTask, attempt) && (freshTask.status !== "WAITING_INPUT" ||
                  !confirmedWait(this.store, this.returnHost, freshTask, attempt)))) {
                throw new Error("Unconfirmed agent question");
              }
              // Close custody atomically even if another authorized input
              // won. Only the exact routed event can prove whose words won.
              const inbox = this.store.returns?.inbox;
              const held = inbox?.answer?.(attempt.attemptId, freshTask.inputVersion);
              if (held) inbox!.advance(held, { state: "closed" });
            }
            if (agent?.memoryBytes) {
              const kind = observed ? "observation" : pending ? "answer" : "correction";
              indexOriginal(this.store, event.eventId, freshTask.taskId, nextVersion, kind);
              mergedContext.subscriptionEvents = appendRecent(subEvents as AgentOriginal[],
                { inputVersion: nextVersion, input: event.rawText!, kind }, agent.memoryBytes);
            }
            const attempt = agent && freshTask.activeAttemptId && this.store.getAttempt(freshTask.activeAttemptId);
            const wait = attempt && parked(this.store, attempt);
            if (wait && attempt) {
              if (pending || !observationReceipt(this.store, freshTask, attempt, wait)) throw Error("Invalid parked input");
              retireOffer(this.store, attempt, wait, now);
              // An observed fact supplies data for the existing plan. A
              // human correction above has its own new planning version.
              if (observed && contextObj.agent && mergedContext.agent) {
                const planVersion = (contextObj.agent as { planVersion?: number }).planVersion;
                if (planVersion) (mergedContext.agent as { planVersion?: number }).planVersion = planVersion;
              }
              this.store.updateAttempt(attempt.attemptId, { dispatchedInputVersion: nextVersion, updatedAt: now });
              parkedInput = true;
            }
            this.store.updateTask(freshTask.taskId, {
              ...(pending && { pendingInputRequestJson: null }),
              inputVersion: nextVersion,
              contextJson: JSON.stringify(mergedContext),
              updatedAt: now,
            });
            if (!wait) {
              const prepared = this.prepareOutboundInputForActiveAttempt(
                this.store.getTask(freshTask.taskId)!, nextVersion, proposal.summary ?? JSON.stringify(event.payload),
                substantive, pending?.requestId, now, observed ? event.payload.revision as number : undefined,
              );
              outboundToPush = prepared.outbound;
              targetWorkerId = prepared.workerId;
            }
          } else {
            this.store.updateTask(freshTask.taskId, {
              contextJson: JSON.stringify(mergedContext),
              updatedAt: now,
            });
          }

          // Subscribed evidence already has one explicit target. It carries
          // no policy decision, instruction or authority to start new work.
          const trigger = observed ? null : this.enqueueTriggerTx(
            freshTask.taskId,
            "external_event",
            `evt_trig:${event.eventId}:${freshTask.taskId}`,
            proposal.summary ?? event.rawText ?? event.kind,
            {
              eventId: event.eventId,
              kind: event.kind,
              source: event.source,
              action: proposal.action,
              summary: proposal.summary,
              payload: event.payload,
            },
            now,
          );

          return {
            alreadyFinalized: false as const,
            routingStatus: "ROUTED" as EventRoutingStatus,
            taskId: freshTask.taskId,
            trigger,
            conflict: false,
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

        if (subOutcome.conflict) {
          await this.flushPendingNotifications();
          return {
            duplicate: false,
            routingStatus: "IGNORED",
            eventId: event.eventId,
            taskId: subOutcome.taskId,
            coalesced: false,
            routedBySubscription: false,
          };
        }

        if (parkedInput) this.schedulePendingTasks();
        if (outboundToPush && targetWorkerId) {
          if (suspendedId((outboundToPush as AttemptAppendInputMessage).inReplyToRequestId)) this.schedulePendingTasks();
          else this.trySendOutbound(targetWorkerId, outboundToPush);
        }
        if (subOutcome.trigger) {
          await this.evaluateAndApplyTrigger(subOutcome.trigger);
          await this.flushPendingNotifications();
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
    const plugin = agent?.work ?? (command ? (command.matches() ? command.work : undefined) : this.plugins.matchWorkPlugin(event));
    if (!plugin) {
      const outcome = this.store.transaction(() => {
        command?.check();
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

    const group = event.groupKey ?? (command ? command.group() : plugin.deriveGroupKey(event));
    const derivedGroupKey = origin && !event.groupKey && group ? scopedKey(origin, group) : group;
    if (!origin && reservedKey(derivedGroupKey)) throw new Error("Reserved return group");
    const matchedGroupedTask = derivedGroupKey
      ? this.store.findOpenTaskByGroupKey(derivedGroupKey)
      : undefined;
    if (command && matchedGroupedTask) throw new Error("Private command requires a new root");
    const existingGroupedTask =
      matchedGroupedTask && compatible(matchedGroupedTask.taskId) && !this.store.eventTriage?.getCycleByTaskId(matchedGroupedTask.taskId)
        ? matchedGroupedTask
        : undefined;

    if (existingGroupedTask) {
      const snapshot: TaskEventSnapshot = {
        taskId: existingGroupedTask.taskId,
        inputVersion: existingGroupedTask.inputVersion,
        updatedAt: existingGroupedTask.updatedAt,
        status: existingGroupedTask.status,
        contextJson: existingGroupedTask.contextJson,
      };
      const ctx = this.buildWorkPluginContext(existingGroupedTask);
      const proposal = plugin.onEvent
        ? await plugin.onEvent(ctx, event)
        : { action: "attach_evidence" as const };

      let outboundToPush: RouterToWorkerMessage | null = null;
      let targetWorkerId: string | null = null;

      const grpOutcome = this.store.transaction(() => {
        const latestEvt = this.store.getEventById(event.eventId);
        if (latestEvt && latestEvt.routingStatus !== "PENDING") {
          return {
            alreadyFinalized: true as const,
            routingStatus: latestEvt.routingStatus,
            taskId: latestEvt.taskId,
            conflict: false,
          };
        }

        const guard = this.checkEventProposalSnapshotTx(
          event,
          snapshot,
          proposal.action,
          now,
        );
        if (!guard.fresh) {
          return {
            alreadyFinalized: false as const,
            routingStatus: "IGNORED" as EventRoutingStatus,
            taskId: guard.taskId,
            trigger: null,
            conflict: true,
          };
        }

        const fresh = guard.task;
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
          const mergedContext = preserveReservedChildContext(contextObj, {
            ...contextObj,
            ...(proposal.contextPatch ?? {}),
            coalescedEvents: grouped,
          });

          if (proposal.action === "update_input") {
            const substantive = proposal.substantive ?? true;
            const nextVersion = substantive
              ? fresh.inputVersion + 1
              : fresh.inputVersion;
            this.store.updateTask(fresh.taskId, {
              inputVersion: nextVersion,
              contextJson: JSON.stringify(mergedContext),
              updatedAt: now,
            });
            const updatedForOutbound = this.store.getTask(fresh.taskId)!;
            const prepared = this.prepareOutboundInputForActiveAttempt(
              updatedForOutbound,
              nextVersion,
              proposal.summary ?? JSON.stringify(event.payload),
              substantive,
              undefined,
              now,
            );
            outboundToPush = prepared.outbound;
            targetWorkerId = prepared.workerId;
          } else {
            this.store.updateTask(fresh.taskId, {
              contextJson: JSON.stringify(mergedContext),
              updatedAt: now,
            });
          }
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

        const trigger =
          proposal.action === "ignore"
            ? null
            : this.enqueueTriggerTx(
                fresh.taskId,
                "external_event",
                `evt_trig:${event.eventId}:${fresh.taskId}`,
                proposal.summary ?? event.rawText ?? event.kind,
                {
                  eventId: event.eventId,
                  kind: event.kind,
                  source: event.source,
                  action: proposal.action,
                  summary: proposal.summary,
                  payload: event.payload,
                },
                now,
              );

        return {
          alreadyFinalized: false as const,
          routingStatus: nextStatus,
          taskId: fresh.taskId,
          trigger,
          conflict: false,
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

      if (grpOutcome.conflict) {
        await this.flushPendingNotifications();
        return {
          duplicate: false,
          routingStatus: "IGNORED",
          eventId: event.eventId,
          taskId: grpOutcome.taskId,
          coalesced: false,
          routedBySubscription: false,
        };
      }

      if (outboundToPush && targetWorkerId) {
        this.trySendOutbound(targetWorkerId, outboundToPush);
      }

      if (grpOutcome.trigger) {
        await this.evaluateAndApplyTrigger(grpOutcome.trigger);
        await this.flushPendingNotifications();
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
    const plan = agent ? agent.plan(event) : command ? command.plan() : plugin.createInitialPlan(event);
    if (origin && (plan.goalOwner || plan.childPlanLimits || plan.continuation || plan.approvalGate ||
        plan.monetaryBudget || (plan.requiresVerification ?? plugin.requiresVerification) === false)) {
      throw new Error("Return channels require an ordinary verified root plan");
    }
    const candidateTaskId = newId(origin ? "tsk_ret" : "tsk");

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
      if (command && concurrentTask) throw new Error("Private command requires a new root");
      if (concurrentTask) {
        if (!compatible(concurrentTask.taskId)) throw new Error("Different origin");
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

      checkAccess();
      if (agent && !agent.routerOwned && !agent.current(plan.context, candidateTaskId)) throw new Error("Agent authorization changed");
      command?.checkPlan(plan);
      command?.check();
      this.admitTaskPlanTx(candidateTaskId, plugin, plan, derivedGroupKey ?? null, now, true);
      if (origin) this.store.returns!.bind(event.eventId, candidateTaskId);
      this.store.updateEventRouting(event.eventId, "ROUTED", candidateTaskId);
      if (agent?.memoryBytes) indexOriginal(this.store, event.eventId, candidateTaskId, 1, "request");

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

      // A candidate ID alone proves nothing. Resolve ownership only after
      // binding the original event and subscriptions, still inside admission.
      if (agent?.routerOwned && !agent.current(plan.context, candidateTaskId)) {
        throw new Error("Private work could not be established");
      }
      const trigger = this.enqueueTriggerTx(
        candidateTaskId,
        "task_created",
        `task_created:${candidateTaskId}`,
        plan.title,
        {
          eventId: event.eventId,
          kind: event.kind,
          source: event.source,
          phase: plan.phase,
          goal: plan.goal,
          payload: event.payload,
        },
        now,
      );

      return {
        kind: "created" as const,
        taskId: candidateTaskId,
        trigger,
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

    if (createOutcome.kind === "created" && createOutcome.trigger) {
      await this.evaluateAndApplyTrigger(createOutcome.trigger);
      await this.flushPendingNotifications();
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

  private admitTaskPlanTx(
    candidateTaskId: string,
    plugin: WorkPlugin,
    plan: TaskPlan,
    groupKey: string | null,
    now: string,
    ordinaryRoot = false,
  ): void {
    const initialRequiresVerification =
      plan.requiresVerification ?? plugin.requiresVerification ?? true;
    const initialContext =
      initialRequiresVerification === false
        ? { ...plan.context, __requiresVerification: false }
        : plan.context;

    this.store.insertTask({
      taskId: candidateTaskId,
      pluginName: plugin.name,
      title: plan.title,
      goal: plan.goal,
      phase: plan.phase,
      status: "OPEN",
      inputVersion: 1,
      groupKey,
      requiredResourcesJson: JSON.stringify(plan.requiredResources ?? []),
      requiredCapabilitiesJson: JSON.stringify({
        ...plan.requiredCapabilities,
        ...(plan.requiredCapabilities?.dynamicResources !== undefined ? {
          dynamicResources: DynamicResourceLabelsSchema.parse(plan.requiredCapabilities.dynamicResources),
        } : {}),
      }),
      authScopeJson: JSON.stringify(plan.authScope),
      contextJson: JSON.stringify(initialContext),
      deliverableSpecJson: JSON.stringify(plan.deliverableSpec),
      activeAttemptId: null,
      pendingInputRequestJson: null,
      approvalGateJson: plan.approvalGate
        ? JSON.stringify(plan.approvalGate)
        : null,
      approvedKeysJson: "[]",
      revokedActionsJson: "[]",
      createdAt: now,
      updatedAt: now,
    });

    if (plan.childPlanLimits !== undefined) {
      this.store.setTaskChildPlanLimits(candidateTaskId, ChildPlanLimitsSchema.parse(plan.childPlanLimits));
    }
    if (plan.continuation !== undefined) {
      if (!this.store.continuation) throw new Error("continuation requires a durable continuation store");
      this.store.continuation.setContinuationPolicy(candidateTaskId, ContinuationPolicySchema.parse(plan.continuation));
    }
    if (plan.verificationFollowUp === true) {
      const policy = TaskReworkPolicySchema.parse(plan.reworkPolicy);
      const followUpBinding = this.followUps.binding(this.store.getTask(candidateTaskId)!, policy);
      if (!ordinaryRoot || !followUpBinding || !initialRequiresVerification || !this.store.notificationIncidents ||
          plan.goalOwner || plan.continuation || plan.approvalGate || plan.childPlanLimits || plan.monetaryBudget ||
          (this.nativeResultRecoveryConfigured && plugin.readNativeResult)) {
        throw new Error("Verification follow-up requires a trusted, bounded read-only root");
      }
      this.store.setTaskReworkPolicy(candidateTaskId, { ...policy, followUpBinding });
    } else if (plan.reworkPolicy !== undefined) {
      this.store.setTaskReworkPolicy(candidateTaskId, TaskReworkPolicySchema.parse(plan.reworkPolicy));
    }
    if (plan.goalOwner !== undefined) {
      if (!this.store.goalOwners || !plan.continuation || !initialRequiresVerification) {
        throw new Error("goal ownership requires a durable continuation budget, owner store, and independent verification");
      }
      const owner = GoalOwnerBindingSchema.parse(plan.goalOwner);
      if (owner.deferredVerification && (!this.store.goalOwners.getDeferredVerification ||
          !this.store.goalOwners.putDeferredVerification)) {
        throw new Error("deferred verification requires a durable protected review store");
      }
      const evaluator = this.plugins.getContinuationExecutor(owner.executor);
      const ownerPrincipal = evaluator && this.plugins.getTrustedOwnerPrincipal(evaluator);
      const verifierPrincipal = this.plugins.getTrustedVerifierPrincipal(plugin);
      if (!ownerPrincipal || ownerPrincipal.principalId !== owner.principalId || !verifierPrincipal ||
          verifierPrincipal.principalId === owner.principalId || owner.executor !== plan.continuation.executor) {
        throw new Error("goal ownership requires distinct host-registered verifier and matching budgeted owner principals");
      }
      if (Date.parse(owner.reviewBefore) > Date.parse(plan.continuation.decideBefore)) {
        throw new Error("goal owner review deadline exceeds continuation budget");
      }
      if (owner.handoffUnresolved && !owner.arbitration) {
        throw new Error("goal handoff requires an independently arbitrated dispute");
      }
      let arbiterRevision: string | undefined;
      if (owner.arbitration) {
        if (owner.arbitration.requireWorkerPrincipal) {
          throw new Error("arbiter cannot require producer independence: no authenticated Worker administrative principal is available");
        }
        const arbiter = this.plugins.getGoalArbiter(owner.arbitration.arbiter);
        const principal = arbiter && this.plugins.getTrustedArbiterRegistration(arbiter)?.principal;
        if (!principal || principal.principalId !== owner.arbitration.principalId ||
            principal.principalId === owner.principalId || principal.principalId === verifierPrincipal.principalId) {
          throw new Error("goal arbitration requires a distinct host-registered arbiter principal");
        }
        arbiterRevision = principal.revision;
      }
      let parentDecisionRevision: string | undefined;
      if (owner.parentDecision) {
        if (!owner.handoffUnresolved || !owner.arbitration) {
          throw new Error("parent-local decision requires trusted handoff and arbitration opt-in");
        }
        const handler = this.plugins.getTrustedParentDecisionHandler(owner.parentDecision.handler);
        const principal = handler?.principal;
        if (!principal || principal.principalId !== owner.parentDecision.principalId ||
            [owner.principalId, verifierPrincipal.principalId, owner.arbitration.principalId].includes(principal.principalId)) {
          throw new Error("parent-local decision requires a distinct host-registered handler principal");
        }
        if (owner.parentDecision.acceptNativeAtRoot && (!owner.parentNativeReview || !handler?.invokeNativeRoot)) {
          throw new Error("root native decisions require parent-native review and an explicit typed root callback");
        }
        parentDecisionRevision = principal.revision;
      }
      let rootDecisionNotifierRevision: string | undefined;
      if (owner.rootDecisionNotice) {
        if (!owner.arbitration) throw new Error("root decision notice requires trusted independent arbitration");
        const notifier = this.plugins.getTrustedGoalDecisionNotifier(owner.rootDecisionNotice.notifier);
        const principal = notifier?.principal;
        if (!principal || principal.principalId !== owner.rootDecisionNotice.principalId ||
            [owner.principalId, verifierPrincipal.principalId, owner.arbitration.principalId,
              owner.parentDecision?.principalId].includes(principal.principalId)) {
          throw new Error("root decision notice requires a distinct host-registered protected notifier");
        }
        rootDecisionNotifierRevision = principal.revision;
      }
      let parentNativeRevision: string | undefined;
      if (owner.parentNativeReview) {
        if (!owner.parentDecision?.useChildApprovalGate || !owner.handoffUnresolved || !owner.arbitration) {
          throw new Error("parent-native review requires explicitly approved parent-local decisions and handoff");
        }
        const registration = this.plugins.getTrustedParentNativeVerifier(owner.parentNativeReview.verifier);
        const principal = registration?.principal;
        if (!principal || principal.principalId !== owner.parentNativeReview.principalId ||
            [owner.principalId, verifierPrincipal.principalId, owner.arbitration.principalId,
              owner.parentDecision.principalId, owner.rootDecisionNotice?.principalId].includes(principal.principalId)) {
          throw new Error("parent-native review requires a separate host verifier principal");
        }
        parentNativeRevision = principal.revision;
      }
      this.store.goalOwners.setBinding(candidateTaskId, {
        ...owner, revision: ownerPrincipal.revision,
        verifierPrincipalId: verifierPrincipal.principalId, verifierRevision: verifierPrincipal.revision,
        ...(arbiterRevision ? { arbiterRevision } : {}),
        ...(parentDecisionRevision ? { parentDecisionRevision } : {}),
        ...(rootDecisionNotifierRevision ? { rootDecisionNotifierRevision } : {}),
        ...(parentNativeRevision ? { parentNativeRevision } : {}),
      });
    }
    if (plan.monetaryBudget !== undefined) {
      if (!this.store.monetaryBudget) {
        throw new Error("monetary budget requires a durable monetary budget store");
      }
      const cfg = TaskMonetaryBudgetConfigSchema.parse(plan.monetaryBudget);
      if (this.allowedWorkers.has(cfg.principalId)) {
        throw new Error("monetary budget principal cannot be an allowed worker");
      }
      const meter = this.plugins.getTrustedMonetaryMeteringAdapter(cfg.meteringAdapter);
      if (!meter || meter.principal.principalId !== cfg.meteringPrincipalId) {
        throw new Error("monetary budget requires a host-registered trusted metering adapter");
      }
      this.assertDistinctMonetaryMeterPrincipal(
        candidateTaskId,
        plugin.name,
        meter.principal.principalId,
        Error,
        plan.continuation?.executor,
      );
      if (plan.continuation && cfg.continuationCallMaxSpend === undefined) {
        throw new Error("monetary budget requires continuationCallMaxSpend when continuation is enabled");
      }
      if (cfg.strategyMaxSpend !== undefined) {
        const allowedStrategies = plan.continuation?.strategy?.allowed;
        if (!allowedStrategies) {
          throw new Error("strategyMaxSpend requires continuation.strategy to be configured");
        }
        for (const strategyId of Object.keys(cfg.strategyMaxSpend)) {
          if (!allowedStrategies.includes(strategyId)) {
            throw new Error(`strategyMaxSpend references unknown strategy '${strategyId}'`);
          }
        }
      }
      const goalDigest = monetaryGoalDigest(plan.title, plan.goal, plan.deliverableSpec);
      const scopeDigest = monetaryScopeDigest(plan.authScope);
      const requestSha256 = monetarySha256(cfg);
      this.store.monetaryBudget.insertAuthorization({
        rootTaskId: candidateTaskId,
        version: 1,
        authorizationId: cfg.authorizationId,
        idempotencyKey: `initial:${cfg.authorizationId}`,
        requestSha256,
        principalId: cfg.principalId,
        costUnit: cfg.costUnit,
        capAmount: cfg.capAmount,
        expiresAt: cfg.expiresAt,
        meteringAdapter: cfg.meteringAdapter,
        meteringPrincipalId: cfg.meteringPrincipalId,
        meteringRevision: meter.principal.revision,
        defaultAttemptMaxSpend: cfg.defaultAttemptMaxSpend ?? null,
        continuationCallMaxSpend: cfg.continuationCallMaxSpend ?? null,
        strategyMaxSpendJson: cfg.strategyMaxSpend ? JSON.stringify(cfg.strategyMaxSpend) : null,
        status: "active",
        goalDigest,
        scopeDigest,
        issuedAt: now,
        issuedBy: cfg.principalId,
        reason: "initial_task_admission",
        revokedAt: null,
        revokedBy: null,
        revokeReason: null,
        revokeDecisionRef: null,
        revokeIdempotencyKey: null,
        revokeRequestSha256: null,
      });
      this.store.monetaryBudget.observeClock(candidateTaskId, Math.max(Date.parse(now), this.nowFn().getTime()));
    }
  }

  // ── Scoped Event Triage (Atomic Matching, Evidence & Fenced Leases) ───────

  private authorizeEventTriage(ctx: EventTriageAuthorityContext): boolean {
    if (!this.eventTriage) return false;
    try {
      return this.eventTriage.authorize(Object.freeze({ ...ctx })) === true;
    } catch {
      return false;
    }
  }

  private eventTriageMaxLeaseTtlMs(): number {
    const configured = this.eventTriage?.maxLeaseTtlMs ?? EVENT_TRIAGE_DEFAULT_MAX_LEASE_TTL_MS;
    if (!Number.isSafeInteger(configured) || configured < 1) {
      return EVENT_TRIAGE_DEFAULT_MAX_LEASE_TTL_MS;
    }
    return Math.min(configured, EVENT_TRIAGE_HARD_MAX_LEASE_TTL_MS);
  }

  private eventTriageMaxReceiptsPerScope(): number {
    const configured = this.eventTriage?.maxReceiptsPerScope ?? EVENT_TRIAGE_MAX_RECEIPTS_PER_SCOPE;
    return Number.isSafeInteger(configured) && configured >= 1 ? configured : EVENT_TRIAGE_MAX_RECEIPTS_PER_SCOPE;
  }

  private eventTriageMaxEvidencePerCycle(): number {
    const configured = this.eventTriage?.maxEvidencePerCycle ?? EVENT_TRIAGE_MAX_EVIDENCE_PER_CYCLE;
    return Number.isSafeInteger(configured) && configured >= 1 ? configured : EVENT_TRIAGE_MAX_EVIDENCE_PER_CYCLE;
  }

  private isTerminalTaskStatus(status: TaskStatus): boolean {
    return status === "COMPLETED" || status === "FAILED" || status === "CANCELLED";
  }

  private mapTriageAttemptState(attemptId: string): { state: TriageOperationObservedState; detail?: string } {
    const attempt = this.store.getAttempt(attemptId);
    if (!attempt) return { state: "unknown", detail: "attempt_not_found" };
    switch (attempt.status) {
      case "COMPLETED":
        return { state: "completed" };
      case "FAILED":
        return { state: "failed", detail: attempt.error ?? undefined };
      case "CANCELLED":
        return { state: "cancelled", detail: attempt.error ?? undefined };
      case "UNKNOWN":
        return { state: "unknown", detail: attempt.error ?? undefined };
      default:
        return { state: "in_flight", detail: `attempt_status:${attempt.status}` };
    }
  }

  private parseTriageRevision(json: string | null): TriageRevisionMetadata | null {
    return json ? safeParseJson<TriageRevisionMetadata | null>(json, null) : null;
  }

  private toTriageGoalSummary(cycle: EventTriageCycleRecord): TriageGoalSummary {
    const task = this.store.getTask(cycle.taskId);
    return {
      taskId: cycle.taskId,
      cycleId: cycle.cycleId,
      cycleNumber: cycle.cycleNumber,
      active: cycle.active && (!task || !this.isTerminalTaskStatus(task.status)),
      taskStatus: task?.status ?? cycle.closedStatus ?? "UNKNOWN",
      phase: task?.phase ?? "",
      inputVersion: task?.inputVersion ?? 0,
      evidenceCount: cycle.evidenceCount,
      initialRevision: this.parseTriageRevision(cycle.initialRevisionJson),
      latestRevision: this.parseTriageRevision(cycle.latestRevisionJson),
      createdAt: cycle.createdAt,
      updatedAt: cycle.updatedAt,
      closedAt: cycle.closedAt,
      closedStatus: cycle.closedStatus ?? (task && this.isTerminalTaskStatus(task.status) ? task.status : null),
    };
  }

  private toTriageLeaseView(lease: EventTriageLeaseRecord, observedNowMs: number): TriageLeaseView {
    const expired = lease.state === "active" && observedNowMs >= lease.expiresAtMs;
    return {
      cycleId: lease.cycleId,
      taskId: lease.taskId,
      holderId: lease.holderId,
      fencingToken: lease.fencingToken,
      state: lease.state,
      expired,
      acquiredAt: lease.acquiredAt,
      renewedAt: lease.renewedAt,
      expiresAt: lease.expiresAt,
      inFlightOperation: lease.inFlightOpId
        ? {
            operationId: lease.inFlightOpId,
            state: lease.inFlightOpState ?? "unknown",
            attemptId: lease.inFlightAttemptId,
            detail: lease.inFlightOpDetail,
            lastQueriedOutcome: lease.lastQueriedOutcome,
            lastQueriedAt: lease.lastQueriedAt,
          }
        : null,
    };
  }

  private toTriageEvidenceView(ev: EventTriageEvidenceRecord): TriageEvidenceView {
    return {
      evidenceId: ev.evidenceId,
      eventId: ev.eventId,
      dedupKey: ev.dedupKey,
      source: ev.source,
      kind: ev.kind,
      occurredAt: ev.occurredAt,
      summary: ev.summary,
      revision: this.parseTriageRevision(ev.revisionJson),
      payloadSha256: ev.payloadSha256,
      fencingToken: ev.fencingToken,
      holderId: ev.holderId,
      recordedAt: ev.recordedAt,
    };
  }

  private toTriageReceiptView(receipt: EventTriageReceiptRecord): TriageReceiptView {
    return {
      scopeId: receipt.scopeId,
      eventId: receipt.eventId,
      dedupKey: receipt.dedupKey,
      fingerprint: receipt.fingerprint,
      outcome: receipt.outcome,
      cycleId: receipt.cycleId,
      cycleNumber: receipt.cycleNumber,
      taskId: receipt.taskId,
      evidenceId: receipt.evidenceId,
      inputVersion: receipt.inputVersion,
      fencingToken: receipt.fencingToken,
      recordedAt: receipt.recordedAt,
    };
  }

  private resolveTriageCycle(
    scopeId: string,
    fingerprint: string,
    taskId?: string,
  ): EventTriageCycleRecord | undefined {
    const triage = this.store.eventTriage!;
    if (taskId) {
      const cycle = triage.getCycleByTaskId(taskId);
      if (!cycle || cycle.scopeId !== scopeId || cycle.fingerprint !== fingerprint) {
        return undefined;
      }
      return cycle;
    }
    return triage.getActiveCycle(scopeId, fingerprint) ?? triage.getLatestCycle(scopeId, fingerprint);
  }

  private assertNotClosedEventTriageTask(taskId: string): void {
    const cycle = this.store.eventTriage?.getCycleByTaskId(taskId);
    if (cycle && !cycle.active) {
      throw new RouterConflictError(`event triage task '${taskId}' belongs to closed cycle ${cycle.cycleNumber}`);
    }
  }

  private computeTriageRequestHash(args: {
    scopeId: string;
    fingerprint: string;
    eventId: string;
    source: string;
    kind: string;
    occurredAt: string;
    dedupKey?: string;
    summary?: string;
    payload: Record<string, unknown>;
    rawText?: string;
    revision?: TriageRevisionMetadata;
  }): { requestSha256: string; payloadSha256: string } {
    const payloadSha256 = canonicalTriageHash(args.payload, EVENT_TRIAGE_MAX_PAYLOAD_BYTES);
    const requestSha256 = canonicalTriageHash(
      {
        scopeId: args.scopeId,
        fingerprint: args.fingerprint,
        eventId: args.eventId,
        source: args.source,
        kind: args.kind,
        occurredAt: args.occurredAt,
        dedupKey: args.dedupKey ?? null,
        summary: args.summary ?? null,
        payloadSha256,
        rawText: args.rawText ?? null,
        revision: args.revision ?? null,
      },
      EVENT_TRIAGE_MAX_REQUEST_ENVELOPE_BYTES,
    );
    return { requestSha256, payloadSha256 };
  }

  private tryComputeTriageHashes(args: {
    scopeId: string;
    fingerprint: string;
    eventId: string;
    source: string;
    kind: string;
    occurredAt: string;
    dedupKey?: string;
    summary?: string;
    payload: Record<string, unknown>;
    rawText?: string;
    revision?: TriageRevisionMetadata;
  }): { ok: true; requestSha256: string; payloadSha256: string } | { ok: false; reason: string } {
    try {
      const { requestSha256, payloadSha256 } = this.computeTriageRequestHash(args);
      return { ok: true, requestSha256, payloadSha256 };
    } catch (err) {
      return {
        ok: false,
        reason: err instanceof Error ? err.message : "invalid triage request payload",
      };
    }
  }

  /**
   * Read-only preview of scoped event triage routing.
   * Performs zero database writes (including clock high-water) and never invokes
   * WorkPlugin.createInitialPlan, WorkPlugin.onEvent, triggers, or the scheduler.
   */
  previewEventTriage(input: EventTriagePreviewRequest): EventTriagePreviewResult {
    const triage = this.store.eventTriage;
    if (!this.eventTriage || !triage) {
      return { status: "disabled" };
    }
    const parsed = EventTriagePreviewRequestSchema.safeParse(input);
    if (!parsed.success) {
      return { status: "invalid", reason: parsed.error.issues[0]?.message ?? "invalid preview request" };
    }
    const req = parsed.data;
    if (
      !this.authorizeEventTriage({
        scopeId: req.scopeId,
        fingerprint: req.fingerprint,
        action: "preview",
        taskId: req.expectedTaskId,
        holderId: req.leaseFence?.holderId,
        fencingToken: req.leaseFence?.fencingToken,
        eventId: req.event.eventId,
        dedupKey: req.event.dedupKey,
      })
    ) {
      return { status: "denied" };
    }

    return this.store.transaction(() => {
      const nowMs = triage.clock(this.nowFn().getTime(), false);

      // 1. Check durable scoped receipts first (read-only)
      const byEvent = req.event.eventId
        ? triage.getReceiptByEventId(req.scopeId, req.event.eventId)
        : undefined;
      const byDedup =
        !byEvent && req.event.dedupKey
          ? triage.getReceiptByDedupKey(req.scopeId, req.event.dedupKey)
          : undefined;
      const existing = byEvent ?? byDedup;
      if (existing) {
        let sameRequest: boolean;
        if (req.event.eventId && req.event.occurredAt) {
          const hashed = this.tryComputeTriageHashes({
            scopeId: req.scopeId,
            fingerprint: req.fingerprint,
            eventId: req.event.eventId,
            source: req.event.source,
            kind: req.event.kind,
            occurredAt: req.event.occurredAt,
            dedupKey: req.event.dedupKey,
            summary: req.event.summary,
            payload: req.event.payload,
            rawText: req.event.rawText,
            revision: req.revision,
          });
          if (!hashed.ok) {
            return { status: "invalid" as const, reason: hashed.reason };
          }
          sameRequest = hashed.requestSha256 === existing.requestSha256;
        } else {
          sameRequest = existing.fingerprint === req.fingerprint;
        }
        return {
          status: "preview" as const,
          mode: "preview" as const,
          readOnly: true as const,
          decision: sameRequest ? ("duplicate_event" as const) : ("conflict" as const),
          scopeId: req.scopeId,
          fingerprint: req.fingerprint,
          wouldCreateGoal: false,
          wouldIncrementInputVersion: false as const,
          existingReceipt: sameRequest ? this.toTriageReceiptView(existing) : undefined,
          reason: sameRequest ? "event_already_recorded" : "receipt_payload_mismatch",
        };
      }

      const activeCycle = triage.getActiveCycle(req.scopeId, req.fingerprint);
      const activeTask = activeCycle ? this.store.getTask(activeCycle.taskId) : undefined;
      const activeIsLive =
        Boolean(activeCycle && activeCycle.active && activeTask && !this.isTerminalTaskStatus(activeTask.status));

      if (activeIsLive && activeCycle && activeTask) {
        const leaseRecord = triage.getLeaseByCycleId(activeCycle.cycleId);
        const leaseView = leaseRecord ? this.toTriageLeaseView(leaseRecord, nowMs) : undefined;
        const goalView = this.toTriageGoalSummary(activeCycle);

        if (req.expectedTaskId && req.expectedTaskId !== activeCycle.taskId) {
          return {
            status: "preview" as const,
            mode: "preview" as const,
            readOnly: true as const,
            decision: "conflict" as const,
            scopeId: req.scopeId,
            fingerprint: req.fingerprint,
            wouldCreateGoal: false,
            wouldIncrementInputVersion: false as const,
            activeGoal: goalView,
            lease: leaseView,
            reason: "expected_task_mismatch",
          };
        }
        if (req.leaseFence) {
          if (
            !leaseRecord ||
            leaseRecord.state !== "active" ||
            leaseRecord.holderId !== req.leaseFence.holderId ||
            leaseRecord.fencingToken !== req.leaseFence.fencingToken
          ) {
            return {
              status: "preview" as const,
              mode: "preview" as const,
              readOnly: true as const,
              decision: "conflict" as const,
              scopeId: req.scopeId,
              fingerprint: req.fingerprint,
              wouldCreateGoal: false,
              wouldIncrementInputVersion: false as const,
              activeGoal: goalView,
              lease: leaseView,
              reason: "stale_fence",
            };
          }
          if (nowMs >= leaseRecord.expiresAtMs) {
            return {
              status: "preview" as const,
              mode: "preview" as const,
              readOnly: true as const,
              decision: "conflict" as const,
              scopeId: req.scopeId,
              fingerprint: req.fingerprint,
              wouldCreateGoal: false,
              wouldIncrementInputVersion: false as const,
              activeGoal: goalView,
              lease: leaseView,
              reason: "lease_expired",
            };
          }
        }
        return {
          status: "preview" as const,
          mode: "preview" as const,
          readOnly: true as const,
          decision: "adopt_existing" as const,
          scopeId: req.scopeId,
          fingerprint: req.fingerprint,
          wouldCreateGoal: false,
          wouldIncrementInputVersion: false as const,
          activeGoal: goalView,
          lease: leaseView,
        };
      }

      // No active cycle — check caller expectations for an existing goal/lease
      const latestClosed = triage.getLatestCycle(req.scopeId, req.fingerprint);
      const previousClosedCycle = latestClosed ? this.toTriageGoalSummary(latestClosed) : undefined;
      if (req.expectedTaskId || req.leaseFence) {
        return {
          status: "preview" as const,
          mode: "preview" as const,
          readOnly: true as const,
          decision: "conflict" as const,
          scopeId: req.scopeId,
          fingerprint: req.fingerprint,
          wouldCreateGoal: false,
          wouldIncrementInputVersion: false as const,
          previousClosedCycle,
          reason: "goal_closed",
        };
      }

      const counters = triage.getKeyCounters(req.scopeId, req.fingerprint);
      const nextCycleNumber = (counters?.lastCycle ?? 0) + 1;
      const candidateEvent: InboundEvent = {
        eventId: req.event.eventId ?? "preview",
        source: req.event.source,
        kind: req.event.kind,
        occurredAt: req.event.occurredAt ?? this.nowIso(),
        dedupKey: req.event.dedupKey,
        payload: req.event.payload,
        rawText: req.event.rawText,
      };
      const plugin = this.plugins.matchWorkPlugin(candidateEvent);
      if (!plugin) {
        return {
          status: "preview" as const,
          mode: "preview" as const,
          readOnly: true as const,
          decision: "no_matching_plugin" as const,
          scopeId: req.scopeId,
          fingerprint: req.fingerprint,
          wouldCreateGoal: false,
          wouldIncrementInputVersion: false as const,
          previousClosedCycle,
          reason: "no_matching_plugin",
        };
      }
      return {
        status: "preview" as const,
        mode: "preview" as const,
        readOnly: true as const,
        decision: "start_new_cycle" as const,
        scopeId: req.scopeId,
        fingerprint: req.fingerprint,
        wouldCreateGoal: true,
        wouldIncrementInputVersion: false as const,
        nextCycleNumber,
        previousClosedCycle,
      };
    });
  }

  /**
   * Atomically match/adopt an incoming event into the single active Goal for
   * `(scopeId, fingerprint)` without bumping `inputVersion` or creating a duplicate
   * Goal, or start a fresh isolated cycle when none is active.
   */
  async routeEventTriage(input: EventTriageRouteRequest): Promise<EventTriageRouteResult> {
    const triage = this.store.eventTriage;
    if (!this.eventTriage || !triage) {
      return { status: "disabled" };
    }
    const parsed = EventTriageRouteRequestSchema.safeParse(input);
    if (!parsed.success) {
      return { status: "invalid", reason: parsed.error.issues[0]?.message ?? "invalid route request" };
    }
    const req = parsed.data;
    if (req.acquireLease && req.acquireLease.ttlMs > this.eventTriageMaxLeaseTtlMs()) {
      return { status: "invalid", reason: "lease ttlMs exceeds configured maxLeaseTtlMs" };
    }

    const hashed = this.tryComputeTriageHashes({
      scopeId: req.scopeId,
      fingerprint: req.fingerprint,
      eventId: req.event.eventId,
      source: req.event.source,
      kind: req.event.kind,
      occurredAt: req.event.occurredAt,
      dedupKey: req.event.dedupKey,
      summary: req.event.summary,
      payload: req.event.payload,
      rawText: req.event.rawText,
      revision: req.revision,
    });
    if (!hashed.ok) {
      return { status: "invalid", reason: hashed.reason };
    }
    const { requestSha256, payloadSha256 } = hashed;
    const now = this.nowIso();
    const wallNowMs = Date.parse(now);

    const txResult = triage.writeTransaction(() => {
      // 1. Scoped idempotency/conflict check before any state mutation
      const byEvent = triage.getReceiptByEventId(req.scopeId, req.event.eventId);
      const byDedup =
        !byEvent && req.event.dedupKey
          ? triage.getReceiptByDedupKey(req.scopeId, req.event.dedupKey)
          : undefined;
      const existing = byEvent ?? byDedup;
      if (existing) {
        const replayAction = existing.outcome === "created" ? "create_goal" : "adopt";
        if (
          !this.authorizeEventTriage({
            scopeId: req.scopeId,
            fingerprint: req.fingerprint,
            action: replayAction,
            taskId: existing.fingerprint === req.fingerprint ? existing.taskId : undefined,
            cycleId: existing.fingerprint === req.fingerprint ? existing.cycleId : undefined,
            cycleNumber: existing.fingerprint === req.fingerprint ? existing.cycleNumber : undefined,
            holderId: req.leaseFence?.holderId,
            fencingToken: req.leaseFence?.fencingToken,
            eventId: req.event.eventId,
            dedupKey: req.event.dedupKey,
          })
        ) {
          return { result: { status: "denied" as const } };
        }
        if (existing.requestSha256 !== requestSha256) {
          return { result: { status: "conflict" as const, reason: "event_or_dedup_conflict" } };
        }
        const existingCycle = triage.getCycleByTaskId(existing.taskId);
        const existingLease = existingCycle ? triage.getLeaseByCycleId(existingCycle.cycleId) : undefined;
        const observedNowMs = triage.clock(wallNowMs, false);
        return {
          result: {
            status: "routed" as const,
            mode: "live" as const,
            outcome: existing.outcome,
            duplicate: true,
            scopeId: existing.scopeId,
            fingerprint: existing.fingerprint,
            taskId: existing.taskId,
            cycleId: existing.cycleId,
            cycleNumber: existing.cycleNumber,
            evidenceId: existing.evidenceId,
            inputVersion: existing.inputVersion,
            latestRevision: existingCycle ? this.parseTriageRevision(existingCycle.latestRevisionJson) : null,
            ...(existingLease ? { lease: this.toTriageLeaseView(existingLease, observedNowMs) } : {}),
          },
        };
      }

      // 2. Active cycle lookup (at most one active cycle per (scopeId, fingerprint))
      const activeCycle = triage.getActiveCycle(req.scopeId, req.fingerprint);
      const activeTask = activeCycle ? this.store.getTask(activeCycle.taskId) : undefined;
      const activeIsLive =
        Boolean(activeCycle && activeCycle.active && activeTask && !this.isTerminalTaskStatus(activeTask.status));

      // Handle callers asserting an existing Goal / lease fence
      if (!activeIsLive && (req.expectedTaskId || req.leaseFence)) {
        if (
          !this.authorizeEventTriage({
            scopeId: req.scopeId,
            fingerprint: req.fingerprint,
            action: "adopt",
            taskId: req.expectedTaskId,
            holderId: req.leaseFence?.holderId,
            fencingToken: req.leaseFence?.fencingToken,
            eventId: req.event.eventId,
            dedupKey: req.event.dedupKey,
          })
        ) {
          return { result: { status: "denied" as const } };
        }
        return { result: { status: "goal_closed" as const, reason: "no_active_cycle" } };
      }

      if (activeIsLive && activeCycle && activeTask) {
        if (
          !this.authorizeEventTriage({
            scopeId: req.scopeId,
            fingerprint: req.fingerprint,
            action: "adopt",
            taskId: activeCycle.taskId,
            cycleId: activeCycle.cycleId,
            cycleNumber: activeCycle.cycleNumber,
            holderId: req.leaseFence?.holderId,
            fencingToken: req.leaseFence?.fencingToken,
            eventId: req.event.eventId,
            dedupKey: req.event.dedupKey,
          })
        ) {
          return { result: { status: "denied" as const } };
        }
        if (req.expectedTaskId && req.expectedTaskId !== activeCycle.taskId) {
          return { result: { status: "conflict" as const, reason: "expected_task_mismatch" } };
        }
        const readNowMs = triage.clock(wallNowMs, false);
        let leaseRecord = triage.getLeaseByCycleId(activeCycle.cycleId);
        if (req.leaseFence) {
          if (
            !leaseRecord ||
            leaseRecord.state !== "active" ||
            leaseRecord.holderId !== req.leaseFence.holderId ||
            leaseRecord.fencingToken !== req.leaseFence.fencingToken
          ) {
            return { result: { status: "stale_fence" as const, reason: "lease_fence_mismatch" } };
          }
          if (readNowMs >= leaseRecord.expiresAtMs) {
            // Persist the monotonic high-water clock observation on authorized live
            // expiry rejection so wall-clock rollback or restart cannot revive the lease.
            triage.clock(wallNowMs, true);
            return { result: { status: "lease_expired" as const, reason: "lease_expired" } };
          }
        }
        // Capacity checks execute only after live authorization so denied callers
        // cannot observe scope/cycle saturation state.
        if (triage.countReceiptsByScope(req.scopeId) >= this.eventTriageMaxReceiptsPerScope()) {
          return { result: { status: "capacity" as const, reason: "scope_receipt_capacity_reached" } };
        }
        if (activeCycle.evidenceCount >= this.eventTriageMaxEvidencePerCycle()) {
          return { result: { status: "capacity" as const, reason: "cycle_evidence_capacity_reached" } };
        }
        const observedNowMs = triage.clock(wallNowMs, true);

        const evidenceId = newId("tev");
        const revisionJson = req.revision ? JSON.stringify(req.revision) : null;
        triage.insertEvidence({
          evidenceId,
          cycleId: activeCycle.cycleId,
          scopeId: req.scopeId,
          fingerprint: req.fingerprint,
          taskId: activeCycle.taskId,
          eventId: req.event.eventId,
          dedupKey: req.event.dedupKey ?? null,
          source: req.event.source,
          kind: req.event.kind,
          occurredAt: req.event.occurredAt,
          summary: req.event.summary ?? null,
          revisionJson,
          payloadSha256,
          fencingToken: req.leaseFence?.fencingToken ?? null,
          holderId: req.leaseFence?.holderId ?? null,
          recordedAt: now,
        });
        const nextLatestRevisionJson = revisionJson ?? activeCycle.latestRevisionJson;
        triage.updateCycleEvidence(
          activeCycle.cycleId,
          nextLatestRevisionJson,
          activeCycle.evidenceCount + 1,
          now,
        );
        triage.insertReceipt({
          scopeId: req.scopeId,
          eventId: req.event.eventId,
          dedupKey: req.event.dedupKey ?? null,
          fingerprint: req.fingerprint,
          requestSha256,
          outcome: "adopted",
          cycleId: activeCycle.cycleId,
          cycleNumber: activeCycle.cycleNumber,
          taskId: activeCycle.taskId,
          evidenceId,
          inputVersion: activeTask.inputVersion,
          fencingToken: req.leaseFence?.fencingToken ?? null,
          recordedAt: now,
        });
        return {
          result: {
            status: "routed" as const,
            mode: "live" as const,
            outcome: "adopted" as const,
            duplicate: false,
            scopeId: req.scopeId,
            fingerprint: req.fingerprint,
            taskId: activeCycle.taskId,
            cycleId: activeCycle.cycleId,
            cycleNumber: activeCycle.cycleNumber,
            evidenceId,
            inputVersion: activeTask.inputVersion,
            latestRevision: this.parseTriageRevision(nextLatestRevisionJson),
            ...(leaseRecord ? { lease: this.toTriageLeaseView(leaseRecord, observedNowMs) } : {}),
          },
        };
      }

      // 3. No active cycle — start a fresh isolated cycle
      const counters = triage.getKeyCounters(req.scopeId, req.fingerprint);
      const nextCycleNumber = (counters?.lastCycle ?? 0) + 1;
      if (
        !this.authorizeEventTriage({
          scopeId: req.scopeId,
          fingerprint: req.fingerprint,
          action: "create_goal",
          cycleNumber: nextCycleNumber,
          eventId: req.event.eventId,
          dedupKey: req.event.dedupKey,
        })
      ) {
        return { result: { status: "denied" as const } };
      }
      if (
        req.acquireLease &&
        !this.authorizeEventTriage({
          scopeId: req.scopeId,
          fingerprint: req.fingerprint,
          action: "acquire_lease",
          cycleNumber: nextCycleNumber,
          holderId: req.acquireLease.holderId,
          eventId: req.event.eventId,
          dedupKey: req.event.dedupKey,
        })
      ) {
        return { result: { status: "denied" as const } };
      }

      // Capacity check executes only after live authorization so denied callers
      // cannot observe scope saturation state (authorized retries replay above).
      if (triage.countReceiptsByScope(req.scopeId) >= this.eventTriageMaxReceiptsPerScope()) {
        return { result: { status: "capacity" as const, reason: "scope_receipt_capacity_reached" } };
      }

      const candidateEvent: InboundEvent = {
        eventId: req.event.eventId,
        source: req.event.source,
        kind: req.event.kind,
        occurredAt: req.event.occurredAt,
        dedupKey: req.event.dedupKey,
        payload: req.event.payload,
        rawText: req.event.rawText,
      };
      const plugin = this.plugins.matchWorkPlugin(candidateEvent);
      if (!plugin) {
        return { result: { status: "no_matching_plugin" as const } };
      }

      const plan = plugin.createInitialPlan(candidateEvent);
      const taskId = newId("tsk");
      const cycleId = newId("tcy");
      const evidenceId = newId("tev");
      const revisionJson = req.revision ? JSON.stringify(req.revision) : null;
      const observedNowMs = triage.clock(wallNowMs, true);

      // Keep groupKey null and insert NO unscoped subscriptions so legacy
      // POST /api/v1/events cannot bypass EventTriagePolicy.authorize.
      this.admitTaskPlanTx(taskId, plugin, plan, null, now);
      const cycleNumber = triage.advanceCycle(req.scopeId, req.fingerprint, now);
      triage.insertCycle({
        cycleId,
        scopeId: req.scopeId,
        fingerprint: req.fingerprint,
        taskId,
        cycleNumber,
        active: true,
        initialRevisionJson: revisionJson,
        latestRevisionJson: revisionJson,
        evidenceCount: 1,
        createdAt: now,
        updatedAt: now,
        closedAt: null,
        closedStatus: null,
      });

      let leaseRecord: EventTriageLeaseRecord | undefined;
      if (req.acquireLease) {
        const fencingToken = triage.advanceFencingToken(req.scopeId, req.fingerprint, now);
        const expiresAtMs = observedNowMs + req.acquireLease.ttlMs;
        leaseRecord = {
          cycleId,
          scopeId: req.scopeId,
          fingerprint: req.fingerprint,
          taskId,
          fencingToken,
          holderId: req.acquireLease.holderId,
          state: "active",
          acquiredAt: now,
          renewedAt: now,
          expiresAt: new Date(expiresAtMs).toISOString(),
          expiresAtMs,
          inFlightOpId: null,
          inFlightOpState: null,
          inFlightAttemptId: null,
          inFlightOpDetail: null,
          lastQueriedOpId: null,
          lastQueriedOutcome: null,
          lastQueriedAt: null,
          updatedAt: now,
        };
        triage.upsertLease(leaseRecord);
      }

      triage.insertEvidence({
        evidenceId,
        cycleId,
        scopeId: req.scopeId,
        fingerprint: req.fingerprint,
        taskId,
        eventId: req.event.eventId,
        dedupKey: req.event.dedupKey ?? null,
        source: req.event.source,
        kind: req.event.kind,
        occurredAt: req.event.occurredAt,
        summary: req.event.summary ?? null,
        revisionJson,
        payloadSha256,
        fencingToken: leaseRecord?.fencingToken ?? null,
        holderId: leaseRecord?.holderId ?? null,
        recordedAt: now,
      });

      triage.insertReceipt({
        scopeId: req.scopeId,
        eventId: req.event.eventId,
        dedupKey: req.event.dedupKey ?? null,
        fingerprint: req.fingerprint,
        requestSha256,
        outcome: "created",
        cycleId,
        cycleNumber,
        taskId,
        evidenceId,
        inputVersion: 1,
        fencingToken: leaseRecord?.fencingToken ?? null,
        recordedAt: now,
      });

      const trigger = this.enqueueTriggerTx(
        taskId,
        "task_created",
        `task_created:${taskId}`,
        plan.title,
        {
          eventId: req.event.eventId,
          kind: req.event.kind,
          source: req.event.source,
          phase: plan.phase,
          goal: plan.goal,
          payload: req.event.payload,
        },
        now,
      );

      return {
        trigger,
        result: {
          status: "routed" as const,
          mode: "live" as const,
          outcome: "created" as const,
          duplicate: false,
          scopeId: req.scopeId,
          fingerprint: req.fingerprint,
          taskId,
          cycleId,
          cycleNumber,
          evidenceId,
          inputVersion: 1,
          latestRevision: this.parseTriageRevision(revisionJson),
          ...(leaseRecord ? { lease: this.toTriageLeaseView(leaseRecord, observedNowMs) } : {}),
        },
      };
    });

    if (txResult.trigger) {
      await this.evaluateAndApplyTrigger(txResult.trigger);
      await this.flushPendingNotifications();
    }
    if (
      txResult.result.status === "routed" &&
      !txResult.result.duplicate &&
      txResult.result.outcome === "created"
    ) {
      this.schedulePendingTasks();
    }
    return txResult.result;
  }

  /**
   * Read-only inspection of the active or latest closed triage cycle, lease, and
   * bounded evidence list for `(scopeId, fingerprint)`. Performs zero DB writes.
   */
  inspectEventTriage(input: EventTriageInspectRequest): EventTriageInspectResult {
    const triage = this.store.eventTriage;
    if (!this.eventTriage || !triage) return { status: "disabled" };
    const parsed = EventTriageInspectRequestSchema.safeParse(input);
    if (!parsed.success) {
      return { status: "invalid", reason: parsed.error.issues[0]?.message ?? "invalid inspect request" };
    }
    const req = parsed.data;
    if (
      !this.authorizeEventTriage({
        scopeId: req.scopeId,
        fingerprint: req.fingerprint,
        action: "inspect",
      })
    ) {
      return { status: "denied" };
    }

    return this.store.transaction(() => {
      const nowMs = triage.clock(this.nowFn().getTime(), false);
      const counters = triage.getKeyCounters(req.scopeId, req.fingerprint);
      const activeCycle = triage.getActiveCycle(req.scopeId, req.fingerprint);
      const latestCycle = triage.getLatestCycle(req.scopeId, req.fingerprint);
      if (!counters && !activeCycle && !latestCycle) {
        return { status: "not_found" as const };
      }
      const focusCycle = activeCycle ?? latestCycle;
      const leaseRecord = focusCycle ? triage.getLeaseByCycleId(focusCycle.cycleId) : undefined;
      const evidenceLimit = req.evidenceLimit ?? EVENT_TRIAGE_MAX_INSPECT_EVIDENCE;
      const evidence =
        req.includeEvidence !== false && focusCycle
          ? triage.listEvidenceByCycle(focusCycle.cycleId, evidenceLimit).map((e) => this.toTriageEvidenceView(e))
          : [];
      const latestClosed =
        latestCycle && !latestCycle.active ? this.toTriageGoalSummary(latestCycle) : null;
      return {
        status: "ok" as const,
        scopeId: req.scopeId,
        fingerprint: req.fingerprint,
        lastCycle: counters?.lastCycle ?? 0,
        lastFencingToken: counters?.lastFencingToken ?? 0,
        activeGoal: activeCycle ? this.toTriageGoalSummary(activeCycle) : null,
        latestClosedCycle: latestClosed,
        lease: leaseRecord ? this.toTriageLeaseView(leaseRecord, nowMs) : null,
        evidence,
      };
    });
  }

  /**
   * Read-only lookup of a durable scoped triage receipt by `(scopeId, eventId)`
   * or `(scopeId, dedupKey)`. Performs zero DB writes.
   */
  readEventTriageReceipt(input: EventTriageReceiptQuery): EventTriageReceiptResult {
    const triage = this.store.eventTriage;
    if (!this.eventTriage || !triage) return { status: "disabled" };
    const parsed = EventTriageReceiptQuerySchema.safeParse(input);
    if (!parsed.success) {
      return { status: "invalid", reason: parsed.error.issues[0]?.message ?? "invalid receipt query" };
    }
    const req = parsed.data;
    return this.store.transaction(() => {
      const receipt = req.eventId
        ? triage.getReceiptByEventId(req.scopeId, req.eventId)
        : triage.getReceiptByDedupKey(req.scopeId, req.dedupKey!);
      if (!receipt) {
        // Still fail-closed if unauthorized caller probes existence
        if (
          !this.authorizeEventTriage({
            scopeId: req.scopeId,
            fingerprint: "*",
            action: "read_receipt",
            eventId: req.eventId,
            dedupKey: req.dedupKey,
          })
        ) {
          return { status: "denied" as const };
        }
        return { status: "not_found" as const };
      }
      if (
        !this.authorizeEventTriage({
          scopeId: req.scopeId,
          fingerprint: receipt.fingerprint,
          action: "read_receipt",
          taskId: receipt.taskId,
          cycleId: receipt.cycleId,
          cycleNumber: receipt.cycleNumber,
          eventId: receipt.eventId,
          dedupKey: receipt.dedupKey ?? undefined,
        })
      ) {
        return { status: "denied" as const };
      }
      return { status: "found" as const, receipt: this.toTriageReceiptView(receipt) };
    });
  }

  acquireTriageLease(input: TriageLeaseAcquireRequest): TriageLeaseResult {
    const triage = this.store.eventTriage;
    if (!this.eventTriage || !triage) return { status: "disabled" };
    const parsed = TriageLeaseAcquireRequestSchema.safeParse(input);
    if (!parsed.success) {
      return { status: "invalid", reason: parsed.error.issues[0]?.message ?? "invalid lease acquire request" };
    }
    const req = parsed.data;
    if (req.ttlMs > this.eventTriageMaxLeaseTtlMs()) {
      return { status: "invalid", reason: "lease ttlMs exceeds configured maxLeaseTtlMs" };
    }
    if (
      !this.authorizeEventTriage({
        scopeId: req.scopeId,
        fingerprint: req.fingerprint,
        action: "acquire_lease",
        taskId: req.taskId,
        holderId: req.holderId,
      })
    ) {
      return { status: "denied" };
    }

    const now = this.nowIso();
    const wallNowMs = Date.parse(now);
    return triage.writeTransaction(() => {
      const cycle = this.resolveTriageCycle(req.scopeId, req.fingerprint, req.taskId);
      if (!cycle) return { status: "not_found" as const };
      if (
        !this.authorizeEventTriage({
          scopeId: req.scopeId,
          fingerprint: req.fingerprint,
          action: "acquire_lease",
          taskId: cycle.taskId,
          cycleId: cycle.cycleId,
          cycleNumber: cycle.cycleNumber,
          holderId: req.holderId,
        })
      ) {
        return { status: "denied" as const };
      }
      const task = this.store.getTask(cycle.taskId);
      if (!cycle.active || !task || this.isTerminalTaskStatus(task.status)) {
        return { status: "goal_closed" as const };
      }
      const observedNowMs = triage.clock(wallNowMs, true);
      const existing = triage.getLeaseByCycleId(cycle.cycleId);
      if (existing && existing.state === "active") {
        const view = this.toTriageLeaseView(existing, observedNowMs);
        if (observedNowMs >= existing.expiresAtMs) {
          return {
            status: "expired_requires_takeover" as const,
            reason: "expired lease requires query-before-takeover",
            lease: view,
          };
        }
        return { status: "held" as const, lease: view };
      }

      const fencingToken = triage.advanceFencingToken(req.scopeId, req.fingerprint, now);
      const expiresAtMs = observedNowMs + req.ttlMs;
      const lease: EventTriageLeaseRecord = {
        cycleId: cycle.cycleId,
        scopeId: req.scopeId,
        fingerprint: req.fingerprint,
        taskId: cycle.taskId,
        fencingToken,
        holderId: req.holderId,
        state: "active",
        acquiredAt: now,
        renewedAt: now,
        expiresAt: new Date(expiresAtMs).toISOString(),
        expiresAtMs,
        inFlightOpId: null,
        inFlightOpState: null,
        inFlightAttemptId: null,
        inFlightOpDetail: null,
        lastQueriedOpId: null,
        lastQueriedOutcome: null,
        lastQueriedAt: null,
        updatedAt: now,
      };
      triage.upsertLease(lease);
      return { status: "acquired" as const, lease: this.toTriageLeaseView(lease, observedNowMs) };
    });
  }

  renewTriageLease(input: TriageLeaseRenewRequest): TriageLeaseResult {
    const triage = this.store.eventTriage;
    if (!this.eventTriage || !triage) return { status: "disabled" };
    const parsed = TriageLeaseRenewRequestSchema.safeParse(input);
    if (!parsed.success) {
      return { status: "invalid", reason: parsed.error.issues[0]?.message ?? "invalid lease renew request" };
    }
    const req = parsed.data;
    if (req.ttlMs > this.eventTriageMaxLeaseTtlMs()) {
      return { status: "invalid", reason: "lease ttlMs exceeds configured maxLeaseTtlMs" };
    }
    if (
      !this.authorizeEventTriage({
        scopeId: req.scopeId,
        fingerprint: req.fingerprint,
        action: "renew_lease",
        taskId: req.taskId,
        holderId: req.holderId,
        fencingToken: req.fencingToken,
      })
    ) {
      return { status: "denied" };
    }

    const now = this.nowIso();
    const wallNowMs = Date.parse(now);
    return triage.writeTransaction(() => {
      const cycle = this.resolveTriageCycle(req.scopeId, req.fingerprint, req.taskId);
      if (!cycle) return { status: "not_found" as const };
      if (
        !this.authorizeEventTriage({
          scopeId: req.scopeId,
          fingerprint: req.fingerprint,
          action: "renew_lease",
          taskId: cycle.taskId,
          cycleId: cycle.cycleId,
          cycleNumber: cycle.cycleNumber,
          holderId: req.holderId,
          fencingToken: req.fencingToken,
        })
      ) {
        return { status: "denied" as const };
      }
      const task = this.store.getTask(cycle.taskId);
      if (!cycle.active || !task || this.isTerminalTaskStatus(task.status)) {
        return { status: "goal_closed" as const };
      }
      const observedNowMs = triage.clock(wallNowMs, true);
      const existing = triage.getLeaseByCycleId(cycle.cycleId);
      if (!existing) return { status: "no_lease" as const };
      const view = this.toTriageLeaseView(existing, observedNowMs);
      if (
        existing.state !== "active" ||
        existing.holderId !== req.holderId ||
        existing.fencingToken !== req.fencingToken
      ) {
        return { status: "stale_fence" as const, lease: view };
      }
      if (observedNowMs >= existing.expiresAtMs) {
        return { status: "lease_expired" as const, lease: view };
      }
      const expiresAtMs = observedNowMs + req.ttlMs;
      const expiresAt = new Date(expiresAtMs).toISOString();
      triage.updateLease(cycle.cycleId, {
        renewedAt: now,
        expiresAt,
        expiresAtMs,
        updatedAt: now,
      });
      const updated = triage.getLeaseByCycleId(cycle.cycleId)!;
      return { status: "renewed" as const, lease: this.toTriageLeaseView(updated, observedNowMs) };
    });
  }

  releaseTriageLease(input: TriageLeaseReleaseRequest): TriageLeaseResult {
    const triage = this.store.eventTriage;
    if (!this.eventTriage || !triage) return { status: "disabled" };
    const parsed = TriageLeaseReleaseRequestSchema.safeParse(input);
    if (!parsed.success) {
      return { status: "invalid", reason: parsed.error.issues[0]?.message ?? "invalid lease release request" };
    }
    const req = parsed.data;
    if (
      !this.authorizeEventTriage({
        scopeId: req.scopeId,
        fingerprint: req.fingerprint,
        action: "release_lease",
        taskId: req.taskId,
        holderId: req.holderId,
        fencingToken: req.fencingToken,
      })
    ) {
      return { status: "denied" };
    }

    const now = this.nowIso();
    const wallNowMs = Date.parse(now);
    return triage.writeTransaction(() => {
      const cycle = this.resolveTriageCycle(req.scopeId, req.fingerprint, req.taskId);
      if (!cycle) return { status: "not_found" as const };
      if (
        !this.authorizeEventTriage({
          scopeId: req.scopeId,
          fingerprint: req.fingerprint,
          action: "release_lease",
          taskId: cycle.taskId,
          cycleId: cycle.cycleId,
          cycleNumber: cycle.cycleNumber,
          holderId: req.holderId,
          fencingToken: req.fencingToken,
        })
      ) {
        return { status: "denied" as const };
      }
      const task = this.store.getTask(cycle.taskId);
      if (!cycle.active || !task || this.isTerminalTaskStatus(task.status)) {
        return { status: "goal_closed" as const };
      }
      const observedNowMs = triage.clock(wallNowMs, true);
      const existing = triage.getLeaseByCycleId(cycle.cycleId);
      if (!existing) return { status: "no_lease" as const };
      const view = this.toTriageLeaseView(existing, observedNowMs);
      if (
        existing.state !== "active" ||
        existing.holderId !== req.holderId ||
        existing.fencingToken !== req.fencingToken
      ) {
        return { status: "stale_fence" as const, lease: view };
      }
      if (existing.inFlightOpId) {
        if (!existing.inFlightAttemptId) {
          return {
            status: "operation_active" as const,
            reason: "unlinked external operation is unsupported",
            lease: view,
          };
        }
        if (!isDefinitiveSettledOperationState(existing.inFlightOpState)) {
          return {
            status: "operation_active" as const,
            reason: "cannot release lease while an operation is unsettled",
            lease: view,
          };
        }
        const liveAttemptState = this.mapTriageAttemptState(existing.inFlightAttemptId).state;
        if (!isDefinitiveSettledOperationState(liveAttemptState)) {
          return {
            status: "operation_active" as const,
            reason: "cannot release lease while linked attempt is unsettled in router",
            lease: view,
          };
        }
      }
      triage.updateLease(cycle.cycleId, {
        state: "released",
        updatedAt: now,
      });
      const updated = triage.getLeaseByCycleId(cycle.cycleId)!;
      return { status: "released" as const, lease: this.toTriageLeaseView(updated, observedNowMs) };
    });
  }

  recordTriageOperation(input: TriageOperationRecordRequest): TriageOperationRecordResult {
    const triage = this.store.eventTriage;
    if (!this.eventTriage || !triage) return { status: "disabled" };
    const parsed = TriageOperationRecordRequestSchema.safeParse(input);
    if (!parsed.success) {
      return { status: "invalid", reason: parsed.error.issues[0]?.message ?? "invalid operation record request" };
    }
    const req = parsed.data;
    if (
      !this.authorizeEventTriage({
        scopeId: req.scopeId,
        fingerprint: req.fingerprint,
        action: "record_operation",
        taskId: req.taskId,
        holderId: req.holderId,
        fencingToken: req.fencingToken,
        operationId: req.operationId,
      })
    ) {
      return { status: "denied" };
    }

    const now = this.nowIso();
    const wallNowMs = Date.parse(now);
    return triage.writeTransaction(() => {
      const cycle = this.resolveTriageCycle(req.scopeId, req.fingerprint, req.taskId);
      if (!cycle) return { status: "not_found" as const };
      if (
        !this.authorizeEventTriage({
          scopeId: req.scopeId,
          fingerprint: req.fingerprint,
          action: "record_operation",
          taskId: cycle.taskId,
          cycleId: cycle.cycleId,
          cycleNumber: cycle.cycleNumber,
          holderId: req.holderId,
          fencingToken: req.fencingToken,
          operationId: req.operationId,
        })
      ) {
        return { status: "denied" as const };
      }
      const task = this.store.getTask(cycle.taskId);
      if (!cycle.active || !task || this.isTerminalTaskStatus(task.status)) {
        return { status: "goal_closed" as const };
      }
      const observedNowMs = triage.clock(wallNowMs, true);
      const existing = triage.getLeaseByCycleId(cycle.cycleId);
      if (!existing) return { status: "no_lease" as const };
      const view = this.toTriageLeaseView(existing, observedNowMs);
      if (
        existing.state !== "active" ||
        existing.holderId !== req.holderId ||
        existing.fencingToken !== req.fencingToken
      ) {
        return { status: "stale_fence" as const, lease: view };
      }

      const attempt = this.store.getAttempt(req.attemptId);
      if (!attempt || attempt.taskId !== cycle.taskId) {
        return { status: "invalid" as const, reason: "attemptId does not belong to triage task" };
      }

      if (existing.inFlightOpId && !existing.inFlightAttemptId) {
        if (req.state === "in_flight") {
          return {
            status: "operation_active" as const,
            reason: "unlinked external operation is unsupported",
            lease: view,
          };
        }
        return {
          status: "conflict" as const,
          reason: "unlinked external operation is unsupported",
          lease: view,
        };
      }

      const existingLiveAttempt = existing.inFlightAttemptId
        ? this.mapTriageAttemptState(existing.inFlightAttemptId)
        : undefined;

      if (req.state === "in_flight") {
        if (observedNowMs >= existing.expiresAtMs) {
          return { status: "lease_expired" as const, lease: view };
        }
        if (
          existing.inFlightOpId &&
          existing.inFlightOpId !== req.operationId &&
          (!isDefinitiveSettledOperationState(existing.inFlightOpState) ||
            (existingLiveAttempt !== undefined &&
              !isDefinitiveSettledOperationState(existingLiveAttempt.state)))
        ) {
          return { status: "operation_active" as const, lease: view };
        }
        if (existing.inFlightOpId === req.operationId) {
          if (req.attemptId !== existing.inFlightAttemptId) {
            return {
              status: "conflict" as const,
              reason: "attemptId binding cannot change for an existing operationId",
              lease: view,
            };
          }
          if (existing.inFlightOpState === "in_flight") {
            return { status: "recorded" as const, lease: view };
          }
          if (isDefinitiveSettledOperationState(existing.inFlightOpState)) {
            return {
              status: "conflict" as const,
              reason: "cannot reopen settled operationId",
              lease: view,
            };
          }
        }
        triage.updateLease(cycle.cycleId, {
          inFlightOpId: req.operationId,
          inFlightOpState: "in_flight",
          inFlightAttemptId: req.attemptId,
          inFlightOpDetail: req.detail ?? null,
          lastQueriedOpId: null,
          lastQueriedOutcome: null,
          lastQueriedAt: null,
          updatedAt: now,
        });
      } else {
        // Settling an operation is allowed for the exact owning (holderId, fencingToken)
        // on the non-closed cycle even after the lease expiry timestamp, provided it
        // matches the tracked operation identity and authoritative Router attempt state.
        if (existing.inFlightOpId !== req.operationId) {
          return {
            status: "conflict" as const,
            reason: "operationId does not match current tracked operation",
            lease: view,
          };
        }
        if (req.attemptId !== existing.inFlightAttemptId) {
          return {
            status: "conflict" as const,
            reason: "attemptId does not match tracked operation binding",
            lease: view,
          };
        }
        if (!existingLiveAttempt || !isDefinitiveSettledOperationState(existingLiveAttempt.state)) {
          return {
            status: "operation_active" as const,
            reason: "linked attempt is still unsettled in router",
            lease: view,
          };
        }
        if (req.state !== existingLiveAttempt.state) {
          return {
            status: "conflict" as const,
            reason: "reported state contradicts authoritative router attempt state",
            lease: view,
          };
        }
        triage.updateLease(cycle.cycleId, {
          inFlightOpState: req.state,
          inFlightOpDetail: req.detail ?? existing.inFlightOpDetail,
          lastQueriedOpId: req.operationId,
          lastQueriedOutcome: req.state,
          lastQueriedAt: now,
          updatedAt: now,
        });
      }
      const updated = triage.getLeaseByCycleId(cycle.cycleId)!;
      return { status: "recorded" as const, lease: this.toTriageLeaseView(updated, observedNowMs) };
    });
  }

  /**
   * Atomically inspect the authoritative Router-owned attempt status linked to a
   * triage lease and persist the observation for takeover gating. Non-AXON
   * external operation probes are intentionally deferred.
   */
  async queryTriageOperation(input: TriageOperationQueryRequest): Promise<TriageOperationQueryResult> {
    const triage = this.store.eventTriage;
    if (!this.eventTriage || !triage) return { status: "disabled" };
    const parsed = TriageOperationQueryRequestSchema.safeParse(input);
    if (!parsed.success) {
      return { status: "invalid", reason: parsed.error.issues[0]?.message ?? "invalid operation query request" };
    }
    const req = parsed.data;
    if (
      !this.authorizeEventTriage({
        scopeId: req.scopeId,
        fingerprint: req.fingerprint,
        action: "query_operation",
        taskId: req.taskId,
        operationId: req.operationId,
      })
    ) {
      return { status: "denied" };
    }

    const now = this.nowIso();
    const wallNowMs = Date.parse(now);
    return triage.writeTransaction(() => {
      const cycle = this.resolveTriageCycle(req.scopeId, req.fingerprint, req.taskId);
      if (!cycle) return { status: "not_found" as const };
      const task = this.store.getTask(cycle.taskId);
      const lease = triage.getLeaseByCycleId(cycle.cycleId);
      if (
        !this.authorizeEventTriage({
          scopeId: req.scopeId,
          fingerprint: req.fingerprint,
          action: "query_operation",
          taskId: cycle.taskId,
          cycleId: cycle.cycleId,
          cycleNumber: cycle.cycleNumber,
          holderId: lease?.holderId,
          fencingToken: lease?.fencingToken,
          operationId: req.operationId ?? lease?.inFlightOpId ?? undefined,
        })
      ) {
        return { status: "denied" as const };
      }
      if (!lease) return { status: "no_lease" as const };
      if (req.operationId && lease.inFlightOpId !== req.operationId) {
        return { status: "conflict" as const, reason: "operationId does not match tracked operation" };
      }

      const goalClosed = !cycle.active || !task || this.isTerminalTaskStatus(task.status);
      if (!lease.inFlightOpId) {
        const nowMs = triage.clock(wallNowMs, false);
        const leaseExpired = lease.state === "active" && nowMs >= lease.expiresAtMs;
        return {
          status: "ok" as const,
          scopeId: req.scopeId,
          fingerprint: req.fingerprint,
          taskId: cycle.taskId,
          cycleId: cycle.cycleId,
          cycleNumber: cycle.cycleNumber,
          goalClosed,
          leaseExpired,
          holderId: lease.holderId,
          fencingToken: lease.fencingToken,
          operationId: null,
          operationState: "none" as const,
          attemptId: null,
          takeoverEligible: !goalClosed && (lease.state === "released" || leaseExpired),
        };
      }

      const nowMs = triage.clock(wallNowMs, !goalClosed);
      const leaseExpired = lease.state === "active" && nowMs >= lease.expiresAtMs;

      let observedState: TriageOperationObservedState;
      let detail: string | undefined;
      if (!lease.inFlightAttemptId) {
        observedState = "unknown";
        detail = "unlinked_external_operation_unsupported";
      } else {
        const mapped = this.mapTriageAttemptState(lease.inFlightAttemptId);
        observedState = mapped.state;
        detail = mapped.detail ?? lease.inFlightOpDetail ?? undefined;
      }

      if (!goalClosed) {
        triage.updateLease(cycle.cycleId, {
          lastQueriedOpId: lease.inFlightOpId,
          lastQueriedOutcome: observedState,
          lastQueriedAt: now,
          inFlightOpState: observedState,
          inFlightOpDetail: detail ?? lease.inFlightOpDetail,
          updatedAt: now,
        });
      }

      const takeoverEligible =
        !goalClosed &&
        Boolean(lease.inFlightAttemptId) &&
        isDefinitiveSettledOperationState(observedState) &&
        (lease.state === "released" || leaseExpired);

      return {
        status: "ok" as const,
        scopeId: req.scopeId,
        fingerprint: req.fingerprint,
        taskId: cycle.taskId,
        cycleId: cycle.cycleId,
        cycleNumber: cycle.cycleNumber,
        goalClosed,
        leaseExpired,
        holderId: lease.holderId,
        fencingToken: lease.fencingToken,
        operationId: lease.inFlightOpId,
        operationState: observedState,
        attemptId: lease.inFlightAttemptId,
        takeoverEligible,
        ...(detail !== undefined ? { detail } : {}),
      };
    });
  }

  /**
   * Take over a fenced triage lease after expiry, release, or explicit same-holder
   * reconnect. Enforces query-before-takeover whenever an in-flight operation is tracked.
   */
  takeoverTriageLease(input: TriageLeaseTakeoverRequest): TriageLeaseResult {
    const triage = this.store.eventTriage;
    if (!this.eventTriage || !triage) return { status: "disabled" };
    const parsed = TriageLeaseTakeoverRequestSchema.safeParse(input);
    if (!parsed.success) {
      return { status: "invalid", reason: parsed.error.issues[0]?.message ?? "invalid lease takeover request" };
    }
    const req = parsed.data;
    if (req.ttlMs > this.eventTriageMaxLeaseTtlMs()) {
      return { status: "invalid", reason: "lease ttlMs exceeds configured maxLeaseTtlMs" };
    }
    if (
      !this.authorizeEventTriage({
        scopeId: req.scopeId,
        fingerprint: req.fingerprint,
        action: "takeover_lease",
        taskId: req.taskId,
        holderId: req.newHolderId,
        fencingToken: req.expectedFencingToken,
        operationId: req.expectedOperationId,
      })
    ) {
      return { status: "denied" };
    }

    const now = this.nowIso();
    const wallNowMs = Date.parse(now);
    return triage.writeTransaction(() => {
      const cycle = this.resolveTriageCycle(req.scopeId, req.fingerprint, req.taskId);
      if (!cycle) return { status: "not_found" as const };
      if (
        !this.authorizeEventTriage({
          scopeId: req.scopeId,
          fingerprint: req.fingerprint,
          action: "takeover_lease",
          taskId: cycle.taskId,
          cycleId: cycle.cycleId,
          cycleNumber: cycle.cycleNumber,
          holderId: req.newHolderId,
          fencingToken: req.expectedFencingToken,
          operationId: req.expectedOperationId,
        })
      ) {
        return { status: "denied" as const };
      }
      const task = this.store.getTask(cycle.taskId);
      if (!cycle.active || !task || this.isTerminalTaskStatus(task.status)) {
        return { status: "goal_closed" as const };
      }
      const observedNowMs = triage.clock(wallNowMs, true);
      const existing = triage.getLeaseByCycleId(cycle.cycleId);
      if (!existing) return { status: "no_lease" as const };
      const view = this.toTriageLeaseView(existing, observedNowMs);
      if (existing.fencingToken !== req.expectedFencingToken) {
        return { status: "stale_fence" as const, lease: view };
      }
      const expired = existing.state === "active" && observedNowMs >= existing.expiresAtMs;
      const isReconnect =
        req.reconnect === true &&
        existing.state === "active" &&
        req.newHolderId === existing.holderId;
      if (!expired && existing.state !== "released" && !isReconnect) {
        return { status: "lease_not_expired" as const, lease: view };
      }

      if (existing.inFlightOpId) {
        if (req.expectedOperationId !== existing.inFlightOpId) {
          return {
            status: "query_required" as const,
            reason: "expectedOperationId must match the tracked in-flight operation",
            lease: view,
          };
        }
        const wasQueried = existing.lastQueriedOpId === existing.inFlightOpId;
        if (!wasQueried && !isDefinitiveSettledOperationState(existing.inFlightOpState)) {
          return {
            status: "query_required" as const,
            reason: "queryTriageOperation must be run before taking over an in-flight operation",
            lease: view,
          };
        }
        if (!existing.inFlightAttemptId) {
          return {
            status: "operation_unknown" as const,
            reason: "unlinked external operation is unsupported",
            lease: view,
          };
        }
        const effectiveState = this.mapTriageAttemptState(existing.inFlightAttemptId).state;
        if (effectiveState === "in_flight") {
          return { status: "operation_in_flight" as const, lease: view };
        }
        if (!isDefinitiveSettledOperationState(effectiveState)) {
          return { status: "operation_unknown" as const, lease: view };
        }
      }

      const nextFencingToken = triage.advanceFencingToken(req.scopeId, req.fingerprint, now);
      const expiresAtMs = observedNowMs + req.ttlMs;
      const updatedLease: EventTriageLeaseRecord = {
        cycleId: cycle.cycleId,
        scopeId: req.scopeId,
        fingerprint: req.fingerprint,
        taskId: cycle.taskId,
        fencingToken: nextFencingToken,
        holderId: req.newHolderId,
        state: "active",
        acquiredAt: now,
        renewedAt: now,
        expiresAt: new Date(expiresAtMs).toISOString(),
        expiresAtMs,
        inFlightOpId: null,
        inFlightOpState: null,
        inFlightAttemptId: null,
        inFlightOpDetail: null,
        lastQueriedOpId: null,
        lastQueriedOutcome: null,
        lastQueriedAt: null,
        updatedAt: now,
      };
      triage.upsertLease(updatedLease);
      return { status: "acquired" as const, lease: this.toTriageLeaseView(updatedLease, observedNowMs) };
    });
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
      const terminalAttempts = this.resolveTerminalTrackedAttemptsTx(
        msg.workerId,
        msg.trackedAttempts ?? [],
      );

      // Reopen tasks blocked by other workers' rejections if this newly registered worker can run them
      const blockedTasks = this.store
        .listTasks()
        .filter(
          (t) => t.status === "WAITING_INPUT" && t.activeAttemptId === null,
        );
      const tempWorkerRecord = this.store.getWorker(msg.workerId)!;
      for (const blockedTask of blockedTasks) {
        const ctxObj = safeParseJson<Record<string, unknown>>(
          blockedTask.contextJson,
          {},
        );
        if (ctxObj.dispatchBlocked !== true) continue;
        const binding = this.store.getTaskReworkBinding(blockedTask.taskId);
        if (binding?.mode === "pinned" && binding.targetWorkerId !== msg.workerId) continue;
        const excluded = this.getRejectedWorkerIdsForCurrentCycle(blockedTask);
        if (excluded.has(msg.workerId)) continue;
        if (this.workerMatchesTaskRequirements(tempWorkerRecord, blockedTask)) {
          this.store.updateTask(blockedTask.taskId, {
            status: "OPEN",
            pendingInputRequestJson: null,
            contextJson: JSON.stringify({
              ...ctxObj,
              dispatchBlocked: false,
            }),
            updatedAt: now,
          });
        }
      }

      for (const row of this.store.listPendingOutboundMessages(msg.workerId)) {
        if (row.msgType !== "attempt.assign" || !row.attemptId || !row.taskId ||
            this.store.getChildDispatchExposure(row.attemptId) !== false) continue;
        // Deadline-bound assignments use the post-registration scheduler/transport check, not the
        // register response: sending that response may await other work past the cutoff.
        const slot = this.store.getChildSlot(row.taskId);
        const assign: AttemptAssignMessage = JSON.parse(row.payloadJson);
        // Dynamic assignments are sent only by the guarded WS transport after a fresh refresh.
        if (assign.packet.childWriteLease || assign.packet.capabilityGrants?.length || assign.packet.monetaryReservation || assign.packet.nativeResultProtectionSha256 || assign.packet.requiredDynamicResources?.length || (slot && this.childPlanStartBefore(slot)) ||
            this.store.dispatchRecovery?.hasRecoveredInput(row.taskId,assign.packet.inputVersion)) continue;
        const target = this.store.getTask(row.taskId);
        if (target && (this.followUps.enabled(target.taskId) || this.queuedOwnerRework(target, assign.packet.inputVersion))) continue;
        if (this.store.getAttempt(row.attemptId)?.status !== "DISPATCHING" ||
            !this.canDeliverChildAssignment(row.taskId, assign.packet) ||
            !this.canDeliverPinnedReworkAssignment(msg.workerId, assign.packet) ||
            !this.workerCanExposeChildDispatch(msg.workerId, row.taskId)) continue;
        this.store.setChildDispatchExposure(row.attemptId, true);
        outboundToPush.push(assign);
      }

      const registered: WorkerRegisteredMessage = {
        messageId: newId("msg"),
        timestamp: now,
        type: "worker.registered",
        workerId: msg.workerId,
        serverInstanceId: this.serverInstanceId,
        heartbeatIntervalMs: this.heartbeatIntervalMs,
        reconcileAttemptIds,
        terminalAttempts,
      };

      return { registered, outboundToPush };
    });

    await this.flushPendingNotifications();
    return txResult;
  }

  async syncWorker(
    workerId: string,
    req: WorkerSyncRequest,
  ): Promise<WorkerSyncResponse> {
    this.ensureWorkerAllowed(workerId);
    const now = this.nowIso();
    const deadlineAssignments: MessageRecord[] = [];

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
        { onlyNeedsReconcile: this.isConnectionActive(workerId),fromHttpSync:true },
      );
      const terminalAttempts = this.resolveTerminalTrackedAttemptsTx(
        workerId,
        req.trackedAttempts ?? [],
      );

      const pendingRows = this.store.listPendingOutboundMessages(workerId);
      const queryPendingAttempts = new Set(
        pendingRows
          .filter((r) => r.msgType === "attempt.query" && r.attemptId)
          .map((r) => r.attemptId!),
      );
      const pendingMessages: RouterToWorkerMessage[] = [];
      for (const row of pendingRows) {
        if(row.attemptId && (this.attemptGrantPacket(this.store.getAttempt(row.attemptId)) || this.protectedNativePacket(this.store.getAttempt(row.attemptId))))continue;
        if (row.msgType === "attempt.assign" && row.attemptId) {
          const assign: AttemptAssignMessage = JSON.parse(row.payloadJson);
          if (assign.packet.capabilityGrants?.length || assign.packet.requiredDynamicResources?.length) continue;
          const att = this.store.getAttempt(row.attemptId);
          if (
            !att ||
            !this.canDeliverChildAssignment(att.taskId, assign.packet) ||
            !this.canDeliverPinnedReworkAssignment(workerId, assign.packet) ||
            att.status !== "DISPATCHING" ||
            queryPendingAttempts.has(att.attemptId)
          ) {
            continue;
          }
          const slot = this.store.getChildSlot(att.taskId);
          const target = this.store.getTask(att.taskId);
          if (assign.packet.childWriteLease || assign.packet.capabilityGrants?.length || assign.packet.monetaryReservation || (slot && this.childPlanStartBefore(slot)) || (target && this.queuedOwnerRework(target, assign.packet.inputVersion)) ||
              this.followUps.enabled(att.taskId) || this.store.dispatchRecovery?.hasRecoveredInput(att.taskId,assign.packet.inputVersion)) {
            // Notifications and scheduling can await or move the clock before this response leaves the Router.
            deadlineAssignments.push(row);
            continue;
          }
        }
        if (row.msgType === "attempt.query" && row.attemptId &&
            this.store.returns?.inbox?.scans?.get(row.attemptId)?.markerId) continue;
        if (row.msgType === "attempt.append_input" && row.taskId) {
          // Suspended answers and observations have a single guarded WebSocket handoff.
          if (observationOffer(row.messageId)) continue;
          if (suspendedId(safeParseJson<AttemptAppendInputMessage | null>(row.payloadJson, null)?.inReplyToRequestId)) continue;
          if (!this.scopedInputMayExpose(row.messageId, workerId)) continue;
          const slot = this.store.getChildSlot(row.taskId);
          if (slot && !this.childParentIsCurrent(slot)) continue;
        }
        if (row.msgType === "attempt.assign" && row.attemptId &&
            this.store.getChildDispatchExposure(row.attemptId) === false) {
          if (!row.taskId || !this.workerCanExposeChildDispatch(workerId, row.taskId)) continue;
          this.store.setChildDispatchExposure(row.attemptId, true);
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
        terminalAttempts,
      };
    });

    await this.flushPendingNotifications();
    this.schedulePendingTasks();
    if (deadlineAssignments.length) {
      this.store.transaction(() => {
        const queries = new Set(this.store.listPendingOutboundMessages(workerId)
          .filter((row) => row.msgType === "attempt.query").map((row) => row.attemptId));
        for (const candidate of deadlineAssignments) {
          const att = this.store.getAttempt(candidate.attemptId!);
          const row = this.store.getMessage(candidate.messageId);
          if (!att || !row || (row.deliveryState !== "pending" && row.deliveryState !== "sent") ||
              att.status !== "DISPATCHING" || queries.has(att.attemptId)) continue;
          const unexposed = this.store.getChildDispatchExposure(att.attemptId) === false;
          const assignPacket = (JSON.parse(row.payloadJson) as AttemptAssignMessage).packet;
          if ((unexposed && !this.workerCanExposeChildDispatch(workerId, att.taskId)) ||
              (assignPacket.monetaryReservation && !unexposed) ||
              !this.canDeliverChildAssignment(att.taskId, assignPacket) ||
              !this.canDeliverPinnedReworkAssignment(workerId, assignPacket)) continue;
          const recovered=!!assignPacket.childWriteLease || !!assignPacket.capabilityGrants?.length || (!!assignPacket.monetaryReservation && !!this.transport) || this.store.dispatchRecovery?.hasRecoveredInput(att.taskId,assignPacket.inputVersion);
          if (unexposed && !recovered) {
            this.store.setChildDispatchExposure(att.attemptId, true);
            if (assignPacket.monetaryReservation) {
              this.store.monetaryBudget?.markReservationExposed(assignPacket.monetaryReservation.reservationId, this.nowIso());
            }
          }
          if (row.deliveryState === "pending" && !recovered) {
            this.store.updateMessageDelivery(row.messageId, "sent", row.detail, this.nowIso());
          }
          response.pendingMessages.push(JSON.parse(row.payloadJson));
        }
      });
    }
    response.pendingMessages = this.store.transaction(() => response.pendingMessages.flatMap<RouterToWorkerMessage>(msg => {
      if (msg.type==="attempt.assign" && (msg.packet.childWriteLease || msg.packet.capabilityGrants?.length || msg.packet.monetaryReservation || this.store.dispatchRecovery?.hasRecoveredInput(msg.packet.taskId,msg.packet.inputVersion)))
        return this.canDeliverChildAssignment(msg.packet.taskId,msg.packet) ? [msg] : [];
      if (msg.type !== "attempt.append_input") return [msg];
      const envelope = this.scopedInputEnvelope(msg,workerId);
      return envelope ? [envelope] : [];
    }));
    return response;
  }

  getWorkerOriginal(workerId: string, taskId: string, attemptId: string, version: number, revision: number) {
    return this.store.transaction(() => {
      this.ensureWorkerAllowed(workerId);
      const attempt = this.store.getAttempt(attemptId);
      const worker = this.store.getWorker(workerId), task = this.store.getTask(taskId);
      if (!this.returnHost || !this.isConnectionActive(workerId) || !worker?.online || !task ||
          attempt?.workerId !== workerId || attempt.taskId !== taskId ||
          (JSON.parse(task.contextJson).agent?.route?.execution && !this.workerMatchesTaskRequirements(worker, task))) {
        throw new RouterConflictError("Original unavailable");
      }
      return this.returnHost.original(taskId, attemptId, version, revision);
    });
  }

  private currentAttemptAdviceContext(workerId: string, taskId: string, attemptId: string, inputVersion: number) {
    this.ensureWorkerAllowed(workerId);
    const attempt = this.store.getAttempt(attemptId);
    if (!attempt || attempt.workerId !== workerId || attempt.taskId !== taskId) {
      throw new RouterNotFoundError("assignment not found");
    }
    const task = this.store.getTask(taskId);
    const slot = this.store.getChildSlot(taskId);
    // pre-start reads are allowed only after the Router handed off this exact assignment;
    // ordinary tasks use outbound state, protected children also have a durable exposure bit.
    const dispatching = attempt.status === "DISPATCHING" && task?.status === "DISPATCHING" &&
      inputVersion === attempt.dispatchedInputVersion && this.store.getChildDispatchExposure(attemptId) !== false &&
      this.store.listPendingOutboundMessages(workerId).some((row) => row.attemptId === attemptId &&
        row.taskId === taskId && row.msgType === "attempt.assign" && row.deliveryState === "sent");
    const running = attempt.status === "RUNNING" && task?.status === "RUNNING" && attempt.acceptedInputVersion === inputVersion;
    const gate = safeParseJson<TaskApprovalGate | null>(task?.approvalGateJson, null);
    if (!task || !this.store.getWorker(workerId)?.online || task.activeAttemptId !== attemptId ||
        task.inputVersion !== inputVersion || (!dispatching && !running) ||
        (slot && this.childBlockers(task, slot).length > 0) ||
        safeParseJson<DecisionActionKind[]>(task.revokedActionsJson, []).includes("dispatch_phase") ||
        (gate?.requiredForActions.includes("dispatch_phase") &&
          !safeParseJson<string[]>(task.approvedKeysJson, []).includes(gate.key))) {
      throw new RouterConflictError("assignment is no longer current or executable");
    }
    const context: WorkPluginAttemptAdviceContext = {
      workerId, taskId, attemptId, inputVersion, dispatchedInputVersion: attempt.dispatchedInputVersion,
      title: task.title, goal: task.goal, phase: task.phase,
      authScope: AuthScopeSchema.parse(JSON.parse(task.authScopeJson)),
      context: safeParseJson<Record<string, unknown>>(task.contextJson, {}),
      ...(slot ? { parent: { taskId: slot.parentTaskId, inputVersion: slot.parentInputVersion, childKey: slot.childKey } } : {}),
    };
    return { context, plugin: this.plugins.getWorkPlugin(task.pluginName) };
  }

  async getWorkerAttemptAdvice(
    workerId: string, taskId: string, attemptId: string, inputVersion: number,
  ): Promise<WorkerAttemptAdviceResponse> {
    const { context, plugin } = this.currentAttemptAdviceContext(workerId, taskId, attemptId, inputVersion);
    const snapshot = JSON.stringify(context);
    const binding = { workerId, taskId, attemptId, inputVersion, dispatchedInputVersion: context.dispatchedInputVersion };
    if (!plugin?.getAttemptAdvice) return { ...binding, status: "not_configured", notes: [] };

    const controller = new AbortController();
    let timeout: ReturnType<typeof setTimeout> | undefined;
    let notes: string[] | undefined;
    try {
      const result = await Promise.race([
        Promise.resolve().then(() => plugin.getAttemptAdvice!(context, controller.signal)),
        new Promise<never>((_, reject) => {
          timeout = setTimeout(() => {
            reject(new Error("advice timed out"));
            controller.abort();
          }, 1_500);
        }),
      ]);
      const parsed = WorkerAttemptAdviceNotesSchema.safeParse(result);
      if (parsed.success && Buffer.byteLength(JSON.stringify(parsed.data)) <= 16 * 1024) notes = parsed.data;
    } catch {
      // Plugin-specific errors or malformed outputs are not exposed to remote callers.
    } finally {
      if (timeout) clearTimeout(timeout);
    }

    const current = this.currentAttemptAdviceContext(workerId, taskId, attemptId, inputVersion);
    if (current.plugin !== plugin || JSON.stringify(current.context) !== snapshot) {
      throw new RouterConflictError("assignment changed while advice was loading");
    }
    return notes ? { ...binding, status: "available", notes } : { ...binding, status: "unavailable", notes: [] };
  }

  private currentPreStartAuthorizationContext(
    workerId: string,
    taskId: string,
    attemptId: string,
    inputVersion: number,
  ) {
    this.ensureWorkerAllowed(workerId);
    const attempt = this.store.getAttempt(attemptId);
    if (!attempt || attempt.workerId !== workerId || attempt.taskId !== taskId) {
      throw new RouterNotFoundError("assignment not found");
    }
    const task = this.store.getTask(taskId);
    const slot = this.store.getChildSlot(taskId);
    const worker = this.store.getWorker(workerId);
    const packet = safeParseJson<TaskPacket | null>(attempt.packetJson, null);
    const exposedAssign = this.store.listPendingOutboundMessages(workerId).find(
      (row) => row.attemptId === attemptId && row.taskId === taskId &&
        row.msgType === "attempt.assign" && row.deliveryState === "sent",
    );
    const exposedPacket = exposedAssign
      ? safeParseJson<AttemptAssignMessage | null>(exposedAssign.payloadJson, null)?.packet ?? null
      : null;
    const gate = safeParseJson<TaskApprovalGate | null>(task?.approvalGateJson, null);
    const approvedKeys = safeParseJson<string[]>(task?.approvedKeysJson, []);
    const revokedActions = safeParseJson<DecisionActionKind[]>(task?.revokedActionsJson, []);
    const currentAuthScope = task ? AuthScopeSchema.parse(JSON.parse(task.authScopeJson)) : null;
    const currentDeliverableSpec = task ? DeliverableSpecSchema.parse(safeParseJson(task.deliverableSpecJson, {})) : null;
    const isReworkAttempt = Boolean(
      task && (
        packet?.priorAttempt ||
        this.store.getTaskReworkBinding(taskId)?.inputVersion === inputVersion ||
        this.queuedOwnerRework(task, inputVersion) ||
        this.store.listAttemptsByTask(taskId).some(
          (a) =>
            a.attemptId !== attemptId &&
            a.phase === task.phase &&
            a.dispatchedInputVersion <= inputVersion &&
            a.status === "COMPLETED",
        )
      ),
    );
    if (
      !task ||
      !worker?.online ||
      task.activeAttemptId !== attemptId ||
      task.status !== "DISPATCHING" ||
      attempt.status !== "DISPATCHING" ||
      attempt.executionHandle !== null ||
      attempt.acceptedInputVersion !== 0 ||
      attempt.resultJson !== null ||
      task.inputVersion !== inputVersion ||
      attempt.dispatchedInputVersion !== inputVersion ||
      attempt.phase !== task.phase ||
      this.store.getChildDispatchExposure(attemptId) === false ||
      !exposedAssign ||
      !packet ||
      !exposedPacket ||
      !currentAuthScope ||
      !currentDeliverableSpec ||
      packet.taskId !== taskId ||
      packet.attemptId !== attemptId ||
      packet.inputVersion !== inputVersion ||
      packet.phase !== task.phase ||
      packet.goal !== task.goal ||
      !isDeepStrictEqual(exposedPacket, packet) ||
      !isDeepStrictEqual(packet.authScope, currentAuthScope) ||
      !isDeepStrictEqual(packet.deliverableSpec, currentDeliverableSpec) ||
      revokedActions.includes("dispatch_phase") ||
      (gate?.requiredForActions.includes("dispatch_phase") && !approvedKeys.includes(gate.key)) ||
      (isReworkAttempt && (
        revokedActions.includes("rework") ||
        (gate?.requiredForActions.includes("rework") && !approvedKeys.includes(gate.key))
      )) ||
      !this.canDeliverChildAssignment(taskId, packet) ||
      !this.canDeliverPinnedReworkAssignment(workerId, packet) ||
      (slot && (this.childBlockers(task, slot).length > 0 || this.childStartWindowClosed(this.childPlanStartBefore(slot)))) ||
      Boolean(packet.requiredDynamicResources?.length && !this.workerHasDynamicResources(workerId, packet.requiredDynamicResources))
    ) {
      throw new RouterConflictError("assignment is no longer current or pre-start executable");
    }
    const context: WorkPluginAttemptAuthorizationContext = {
      workerId,
      taskId,
      attemptId,
      inputVersion,
      dispatchedInputVersion: attempt.dispatchedInputVersion,
      title: task.title,
      goal: packet.goal,
      phase: packet.phase,
      context: structuredClone(packet.context),
      authScope: currentAuthScope,
      deliverableSpec: currentDeliverableSpec,
      ...(packet.priorAttempt ? { priorAttempt: { ...packet.priorAttempt } } : {}),
      ...(slot ? { parent: { taskId: slot.parentTaskId, inputVersion: slot.parentInputVersion, childKey: slot.childKey } } : {}),
    };
    const snapshot = JSON.stringify({
      context,
      taskGoal: task.goal,
      taskContextJson: task.contextJson,
      approvedKeys,
      revokedActions,
      approvalGateJson: task.approvalGateJson,
      packetJson: attempt.packetJson,
      assignMessageId: exposedAssign.messageId,
    });
    return { context, snapshot, plugin: this.plugins.getWorkPlugin(task.pluginName) };
  }

  /** Read-only, point-in-time recheck of existing host authorization before a Worker starts its first external operation. */
  async recheckWorkerAttemptAuthorization(
    workerId: string,
    taskId: string,
    attemptId: string,
    inputVersion: number,
    requestId: string,
  ): Promise<WorkerAttemptAuthorizationResponse> {
    const validatedRequestId = WorkerAttemptAuthorizationRequestIdSchema.parse(requestId);
    const before = this.currentPreStartAuthorizationContext(workerId, taskId, attemptId, inputVersion);
    const binding = {
      workerId,
      taskId,
      attemptId,
      inputVersion,
      dispatchedInputVersion: before.context.dispatchedInputVersion,
      phase: before.context.phase,
      authScopeSha256: authScopeSha256(before.context.authScope),
      requestId: validatedRequestId,
    };
    const callback = before.plugin?.recheckAttemptAuthorization;
    const beforePrincipal = before.plugin
      ? this.plugins.getTrustedVerifierPrincipal(before.plugin)
      : undefined;
    if (!callback) {
      return { ...binding, status: "not_configured", checkedAt: this.nowIso() };
    }

    const controller = new AbortController();
    const startedAtMs = performance.now();
    let timeout: ReturnType<typeof setTimeout> | undefined;
    let parsedDecision: { decision: "allow" } | { decision: "deny"; reason?: "withdrawn" | "expired" | "revision_drift" | "scope_mismatch" | "unauthorized" } | { decision: "unavailable" } | undefined;
    try {
      const raw = await Promise.race([
        Promise.resolve().then(() => callback.call(before.plugin, before.context, controller.signal)),
        new Promise<never>((_, reject) => {
          timeout = setTimeout(() => {
            reject(new Error("authorization recheck timed out"));
            controller.abort();
          }, 1_500);
        }),
      ]);
      if (!controller.signal.aborted && performance.now() - startedAtMs < 1_500) {
        const proto = raw !== null && typeof raw === "object" ? Object.getPrototypeOf(raw) : undefined;
        if (proto === Object.prototype || proto === null) {
          const parsed = WorkPluginAttemptAuthorizationResultSchema.safeParse(raw);
          if (parsed.success) parsedDecision = parsed.data;
        }
      }
    } catch {
      // Plugin-specific errors or malformed outputs are not exposed to remote callers.
    } finally {
      if (timeout) clearTimeout(timeout);
    }

    const after = this.currentPreStartAuthorizationContext(workerId, taskId, attemptId, inputVersion);
    const afterPrincipal = after.plugin
      ? this.plugins.getTrustedVerifierPrincipal(after.plugin)
      : undefined;
    if (
      after.plugin !== before.plugin ||
      after.plugin?.recheckAttemptAuthorization !== callback ||
      !isDeepStrictEqual(afterPrincipal, beforePrincipal) ||
      after.snapshot !== before.snapshot
    ) {
      throw new RouterConflictError("assignment changed while authorization was being rechecked");
    }
    if (parsedDecision?.decision === "allow") {
      if (privateTask(taskId)) {
        try {
          if (!this.returnHost?.permitsStart(taskId, after.plugin, after.context.authScope)) {
            return { ...binding, status: "denied", checkedAt: this.nowIso() };
          }
        } catch { return { ...binding, status: "unavailable", checkedAt: this.nowIso() }; }
      }
      return { ...binding, status: "allowed", checkedAt: this.nowIso() };
    }
    if (parsedDecision?.decision === "deny") {
      return {
        ...binding,
        status: "denied",
        ...(parsedDecision.reason !== undefined ? { reason: parsedDecision.reason } : {}),
        checkedAt: this.nowIso(),
      };
    }
    return { ...binding, status: "unavailable", checkedAt: this.nowIso() };
  }

  private toRouterTerminalAttempt(
    att: AttemptRecord,
    workerId: string,
    expectedTaskId?: string | null,
  ): RouterTerminalAttempt | undefined {
    if (att.workerId !== workerId) return undefined;
    if (
      expectedTaskId !== undefined &&
      expectedTaskId !== null &&
      att.taskId !== expectedTaskId
    ) {
      return undefined;
    }
    if (
      att.status !== "COMPLETED" &&
      att.status !== "FAILED" &&
      att.status !== "CANCELLED"
    ) {
      return undefined;
    }
    return {
      taskId: att.taskId,
      attemptId: att.attemptId,
      workerId: att.workerId,
      status: att.status,
    };
  }

  private resolveTerminalTrackedAttemptsTx(
    workerId: string,
    trackedAttempts: WorkerTrackedAttemptRef[],
  ): RouterTerminalAttempt[] {
    const out: RouterTerminalAttempt[] = [];
    const seen = new Set<string>();
    for (const ref of trackedAttempts) {
      const key = `${ref.taskId}\0${ref.attemptId}`;
      if (seen.has(key)) continue;
      seen.add(key);
      const att = this.store.getAttempt(ref.attemptId);
      const terminal = att
        ? this.toRouterTerminalAttempt(att, workerId, ref.taskId)
        : undefined;
      if (terminal) {
        out.push(terminal);
      }
    }
    return out;
  }

  private reconcileWorkerOnConnectTx(
    workerId: string,
    capabilities: WorkerCapabilities,
    activeExecutions: ActiveExecutionSummary[],
    now: string,
    opts?: { onlyNeedsReconcile?: boolean;fromHttpSync?:boolean },
  ): {
    reconcileAttemptIds: string[];
    outboundToPush: RouterToWorkerMessage[];
  } {
    // A later inventory that reports an execution for a supposedly no-start
    // attempt contradicts the Worker assertion, regardless of terminal status.
    for (const item of activeExecutions) {
      const attempt=this.store.getAttempt(item.attemptId);
      if (attempt?.workerId===workerId && (attempt.status==="DISPATCHING" || this.store.dispatchRecovery?.proof(item.attemptId)))
        this.store.dispatchRecovery?.invalidateProof(item.attemptId);
    }
    const activeMap = new Map(
      activeExecutions.map((item) => [item.attemptId, item]),
    );
    const activeAttempts = this.store.listActiveAttemptsForWorker(workerId);
    const pendingOutboundForWorker = this.store.listPendingOutboundMessages(workerId);
    const reconcileAttemptIds: string[] = [];
    const outboundToPush: RouterToWorkerMessage[] = [];

    for (const att of activeAttempts) {
      const wait = parked(this.store, att);
      if (wait) {
        // A dormant callback belongs to the Router until the reservation
        // is accepted. A replacement has no live computation to query.
        if (!opts?.fromHttpSync) retireOffer(this.store, att, wait, now);
        continue;
      }
      const grantBearing=!!this.attemptGrantPacket(att);
      const writeLease=!!this.writeLeasePacket(att);
      const pinnedLifecycle=grantBearing || !!this.protectedNativePacket(att) || writeLease;
      if((grantBearing || this.protectedNativePacket(att)) && opts?.fromHttpSync)continue;
      if (this.ownerReworkUnexposed(att)) continue;
      if (opts?.onlyNeedsReconcile && att.status !== "NEEDS_RECONCILE" && !(writeLease && att.status==="UNKNOWN")) {
        continue;
      }
      if (
        att.status !== "DISPATCHING" &&
        att.status !== "NEEDS_RECONCILE" &&
        att.status !== "RUNNING" &&
        att.status !== "WAITING_INPUT" &&
        att.status !== "CANCEL_REQUESTED" &&
        !(writeLease && att.status==="UNKNOWN")
      ) {
        continue;
      }

      // Skip querying DISPATCHING attempts whose outbound assignment was never even pushed yet
      if (att.status === "DISPATCHING") {
        const unsentAssign = pendingOutboundForWorker.find(
          (m) =>
            m.attemptId === att.attemptId &&
            m.msgType === "attempt.assign" &&
            m.deliveryState === "pending",
        );
        if (unsentAssign && this.store.getChildDispatchExposure(att.attemptId) !== true) {
          continue;
        }
      }

      const withdrawn = privateTask(att.taskId) && this.store.returns?.inbox?.controls?.withdrawn(att.taskId);
      const reported = withdrawn ? undefined : activeMap.get(att.attemptId);
      if (!opts?.fromHttpSync && att.status === "NEEDS_RECONCILE" && privateTask(att.taskId)) {
        const task = this.store.getTask(att.taskId);
        if (task?.pendingInputRequestJson && durableAgent(this.store, task, att)) {
          this.store.updateAttempt(att.attemptId, { updatedAt: now });
        }
      }
      if(pinnedLifecycle && att.status!=="CANCEL_REQUESTED"){
        this.store.updateAttempt(att.attemptId,{status:"NEEDS_RECONCILE",updatedAt:now});
        const task=this.store.getTask(att.taskId);
        if(task?.activeAttemptId===att.attemptId)this.store.updateTask(task.taskId,{status:"NEEDS_RECONCILE",updatedAt:now});
      }
      if (!pinnedLifecycle && reported?.executionHandle && !att.executionHandle) {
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
            executionHandle: pinnedLifecycle ? att.executionHandle ?? undefined : reported?.executionHandle ?? att.executionHandle ?? undefined,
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
        if(pinnedLifecycle){
          this.markAttemptUnknownTx(att,"protected execution requires exact query reconciliation",now);
          reconcileAttemptIds.push(att.attemptId);
          continue;
        }
        // Worker does NOT support query: use credible activeExecutions if available,
        // otherwise transition DISPATCHING/NEEDS_RECONCILE to UNKNOWN (never auto-relaunch).
        if (
          reported &&
          (reported.state === "running" || reported.state === "waiting")
        ) {
          // As with a query response, a live inventory does not withdraw a pending stop.
          const restoredAttemptStatus: AttemptStatus =
            att.status === "CANCEL_REQUESTED" ? att.status :
            reported.state === "waiting" ? "WAITING_INPUT" : "RUNNING";
          this.store.updateAttempt(att.attemptId, {
            status: restoredAttemptStatus,
            executionHandle: reported.executionHandle ?? att.executionHandle,
            lastHeartbeatAt: now,
            updatedAt: now,
          });
          if (restoredAttemptStatus !== "CANCEL_REQUESTED") {
            this.store.updateTask(att.taskId, {
              status: restoredAttemptStatus,
              updatedAt: now,
            });
          }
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
    registeredConnection?: object,
  ): Promise<RouterMessageAck | RegisterWorkerOutcome> {
    this.ensureWorkerAllowed(workerId);
    const now = this.nowIso();
    if ((msg.type === "attempt.status" && msg.agentObservationWait) ||
        (msg.type === "message.ack" && observationOffer(msg.targetMessageId))) {
      return this.observationMessage(workerId, msg, registeredConnection, now);
    }
    // No callback is running while a wait is parked, including while the
    // replacement validates an offer. No ordinary Worker frame can wake it.
    if ("attemptId" in msg && msg.attemptId && (!("taskId" in msg) || privateTask(msg.taskId))) {
      const att = this.store.getAttempt(msg.attemptId);
      if (att && parked(this.store, att) && !this.store.getMessage(msg.messageId)) return {
        type: "message.ack", messageId: newId("msg"), timestamp: now, targetMessageId: msg.messageId, stage: "rejected",
      };
    }
    if (msg.type === "attempt.request_input" && msg.agentCheckpoint?.suspended &&
        (!registeredConnection || this.activeConnections.get(workerId) !== registeredConnection ||
         !suspendedId(msg.requestId) || !privateTask(msg.taskId))) {
      return { messageId: newId("msg"), timestamp: now, type: "message.ack", targetMessageId: msg.messageId,
        stage: "rejected", detail: "Suspension requires the registered private Worker" };
    }
    if ((msg.type === "attempt.status" && msg.agentProgress) ||
        (msg.type === "attempt.query_response" && (msg.agentResume || msg.inReplyTo.startsWith("scan_recheck_")))) {
      // Dedicated synchronous ACK path. A rejected or stale message must
      // never inherit the generic duplicate acknowledgement.
      const ack = (stage: RouterMessageAck["stage"]): RouterMessageAck => ({
        messageId: newId("msg"), timestamp: now, type: "message.ack", targetMessageId: msg.messageId, stage,
      });
      const instance = registeredConnection && this.scanWorkers.get(registeredConnection)?.agentInstanceId;
      if (!registeredConnection || !instance || this.activeConnections.get(workerId) !== registeredConnection) return ack("rejected");
      try {
        return this.store.transaction(() => {
          const att = this.store.getAttempt(msg.attemptId);
          const task = att && this.store.getTask(att.taskId);
          const worker = this.store.getWorker(workerId);
          if (!att || !task || att.workerId !== workerId || !worker?.online ||
              !this.workerMatchesTaskRequirements(worker, task) ||
              JSON.parse(worker.capabilitiesJson).agentInstanceId !== instance) return ack("rejected");
          const check = msg.type === "attempt.query_response" && this.scanChecks.get(registeredConnection)?.get(att.attemptId);
          if (check) {
            if (!msg.agentResume || !check.projected || msg.inReplyTo !== check.query.messageId ||
                check.expires <= performance.now() || !this.scanCapacity(task, att, registeredConnection) ||
                att.status !== "UNKNOWN") return ack("rejected");
            // This one-shot query never enters a replay queue. Journal its bare
            // envelope only with a successful compare-and-swap of the owner.
            this.insertOutboundMessageTx(workerId, task.taskId, att.attemptId, check.query, "sent", check.query.timestamp);
          }
          const stage = advanceScan(this.store, this.returnHost, task, att, instance, msg, check ? check.ownerId : undefined);
          if (check) {
            if (stage !== "processed" || check.expires <= performance.now() ||
                !this.scanCapacity(task, att, registeredConnection)) throw Error("Stale supervisor check");
            this.store.updateAttempt(att.attemptId, { error: null });
          }
          if (stage !== "processed") return ack(stage);
          if (this.activeConnections.get(workerId) !== registeredConnection) throw Error("Stale scan connection");
          this.insertInboundMessageTx(workerId, att.taskId, att.attemptId, msg, "processed", null, now);
          if (msg.type === "attempt.status") this.applyAttemptStatusTx(workerId, msg, now);
          else this.applyQueryResponseWithoutResultTx(msg, now);
          return ack(stage);
        });
      } catch { return ack("rejected"); }
      finally {
        const checks = this.scanChecks.get(registeredConnection);
        if (msg.type === "attempt.query_response" && checks?.get(msg.attemptId)?.query.messageId === msg.inReplyTo) {
          checks.delete(msg.attemptId);
        }
      }
    }
    if (!validNativeResultEnvelope(msg)) return {messageId:newId("msg"),timestamp:now,type:"message.ack",targetMessageId:msg.messageId,stage:"rejected",detail:"invalid native result envelope"};
    if ((msg.type==="attempt.status"||msg.type==="attempt.query_response") && msg.decodeFailureReceipt?.nativeReason &&
        (!registeredConnection || this.activeConnections.get(workerId)!==registeredConnection)) {
      return {messageId:newId("msg"),timestamp:now,type:"message.ack",targetMessageId:msg.messageId,
        stage:this.nativeReceiptMatches(workerId,msg)?"duplicate":"rejected",detail:"current registered connection required for native receipt"};
    }
    const grantAttemptId="attemptId" in msg && msg.attemptId ? msg.attemptId :
      msg.type==="message.ack" ? this.store.getMessage(msg.targetMessageId)?.attemptId : undefined;
    const grantAttempt=grantAttemptId ? this.store.getAttempt(grantAttemptId) : undefined;
    if(this.protectedNativePacket(grantAttempt) && ["attempt.accept","attempt.status","attempt.query_response"].includes(msg.type) &&
        (!registeredConnection || !this.isProtectedNativeConnectionActive(workerId,registeredConnection))) {
      const prior=this.store.getMessage(msg.messageId);
      const duplicate=prior?.direction==="inbound" && prior.workerId===workerId && prior.deliveryState==="processed" &&
        isDeepStrictEqual(safeParseJson(prior.payloadJson,null),msg);
      return {messageId:newId("msg"),timestamp:now,type:"message.ack",targetMessageId:msg.messageId,
        stage:duplicate?"duplicate":"rejected",detail:"protected native attempt requires its registered connection"};
    }
    if(this.attemptGrantPacket(grantAttempt) && (!registeredConnection || !this.isGrantConnectionActive(workerId,registeredConnection))){
      const prior=this.store.getMessage(msg.messageId);
      const duplicate=prior?.direction==="inbound" && prior.workerId===workerId && prior.deliveryState==="processed" &&
        isDeepStrictEqual(safeParseJson(prior.payloadJson,null),msg);
      return {messageId:newId("msg"),timestamp:now,type:"message.ack",targetMessageId:msg.messageId,
        stage:duplicate?"duplicate":"rejected",detail:"grant-bearing attempt requires a current registered connection"};
    }
    if(this.attemptGrantPacket(grantAttempt) && this.store.getChildDispatchExposure(grantAttempt!.attemptId)!==true)
      return {messageId:newId("msg"),timestamp:now,type:"message.ack",targetMessageId:msg.messageId,stage:"rejected",detail:"grant assignment not exposed"};
    if(msg.type==="message.ack"){
      const row=this.store.getMessage(msg.targetMessageId);
      if (row?.msgType==="attempt.assign" && row.attemptId && this.writeLeasePacket(this.store.getAttempt(row.attemptId)))
        return {messageId:newId("msg"),timestamp:now,type:"message.ack",targetMessageId:msg.messageId,
          stage:"rejected",detail:"write lease needs exact acceptance or query receipt"};
      if(row?.attemptId && this.attemptGrantPacket(this.store.getAttempt(row.attemptId)))
        return {messageId:newId("msg"),timestamp:now,type:"message.ack",targetMessageId:msg.messageId,
          stage:"rejected",detail:"grant lifecycle requires exact accept, query or cancel receipt"};
    }
    const scopedAck = msg.type === "message.ack" && !!this.store.scopedInputs?.byOutbound(msg.targetMessageId);

    if (msg.type === "worker.dynamic_resources") {
      const ack = (stage: RouterMessageAck["stage"], detail?: string): RouterMessageAck => ({
        messageId: newId("msg"), timestamp: now, type: "message.ack", targetMessageId: msg.messageId,
        stage, ...(detail ? { detail } : {}),
      });
      if (!registeredConnection || this.activeConnections.get(workerId) !== registeredConnection ||
          !this.store.getWorker(workerId)?.online) return ack("rejected", "current registered connection required");
      const previous = this.dynamicResourceSnapshots.get(workerId);
      if (previous && msg.version <= previous.version) return ack("duplicate", "unchanged or stale dynamic resources");
      this.dynamicResourceSnapshots.set(workerId, {
        version: msg.version, expiresAt: this.dynamicNowMs() + msg.ttlMs, resources: new Set(msg.resources),
      });
      this.schedulePendingTasks();
      return ack("processed");
    }

    if (msg.type === "attempt.accept" && (msg.rejectionCode || msg.preExecutionRejected) &&
        (!registeredConnection || this.activeConnections.get(workerId) !== registeredConnection)) {
      return { messageId: newId("msg"), timestamp: now, type: "message.ack", targetMessageId: msg.messageId,
        stage: "rejected", detail: "current registered connection required" };
    }
    if (msg.type === "worker.register") {
      if (msg.workerId !== workerId) {
        throw new RouterAuthError(
          `workerId mismatch: connection '${workerId}' vs register '${msg.workerId}'`,
        );
      }
      return this.registerWorker(msg);
    }

    // Durable contradiction tombstones also fence a proof which another Router
    // might not have recorded yet. Compare the entire authenticated inbound
    // envelope: reusing a message ID with a different payload is NOT replay.
    if ("attemptId" in msg && msg.attemptId && this.store.dispatchRecovery &&
        ["attempt.accept","attempt.status","attempt.request_input","attempt.result","attempt.query_response","attempt.cancel_ack"].includes(msg.type)) {
      const gate=this.store.dispatchRecovery, id=msg.attemptId;
      gate.transaction(()=>{
        const attempt=this.store.getAttempt(id);
        if (attempt?.workerId!==workerId || (attempt.status!=="DISPATCHING" && !gate.proof(id))) return;
        const existing=this.store.getMessage(msg.messageId);
        const exactReplay=existing?.direction==="inbound" && existing.workerId===workerId &&
          existing.attemptId===id && existing.msgType===msg.type &&
          isDeepStrictEqual(safeParseJson(existing.payloadJson,null),msg);
        if (exactReplay) return;
        if (msg.type==="attempt.accept" && msg.preExecutionRejected && !existing && !gate.proof(id)) return;
        gate.invalidateProof(id);
      });
    }

    // Special async handling for attempt.result and query_response with result
    if (msg.type === "attempt.result") {
      return this.handleAttemptResult(workerId, msg, now,registeredConnection);
    }

    if (msg.type === "attempt.query_response" && msg.result && !msg.decodeFailureReceipt) {
      return this.handleQueryResponseWithResult(workerId, msg, now,registeredConnection);
    }

    // Dedup inbound messageId
    const existingInbound = this.store.getMessage(msg.messageId);
    // A request ID is meaningful only inside the authenticated attempt. The wire
    // message identity remains distinct: exact replays must retain their original
    // disposition, and a conflicting reuse must not be acknowledged as a duplicate.
    const requestInputReplayAck = (row: MessageRecord): RouterMessageAck => {
      const exact = row.direction === "inbound" && row.workerId === workerId &&
        row.msgType === "attempt.request_input" &&
        isDeepStrictEqual(safeParseJson(row.payloadJson, null), msg);
      const processed = exact && row.deliveryState === "processed";
      return {
        messageId: newId("msg"), timestamp: now, type: "message.ack", targetMessageId: msg.messageId,
        stage: processed ? "duplicate" : "rejected",
        ...(processed ? {} : { detail: exact
          ? row.detail === "conflicting request ID reuse within task attempt" ? row.detail : "request input rejected"
          : "conflicting request input replay" }),
      };
    };
    const nativeMessage=(msg.type==="attempt.status"||msg.type==="attempt.query_response") && !!msg.decodeFailureReceipt?.nativeReason;
    const nativeDuplicate=()=> nativeMessage && this.nativeReceiptMatches(workerId,msg as AttemptStatusMessage|AttemptQueryResponseMessage);
    if (existingInbound) {
      if (msg.type === "attempt.request_input") return requestInputReplayAck(existingInbound);
      if(this.attemptGrantPacket(grantAttempt) && (existingInbound.direction!=="inbound" ||
          existingInbound.workerId!==workerId || existingInbound.deliveryState==="rejected" ||
          !isDeepStrictEqual(safeParseJson(existingInbound.payloadJson,null),msg)))
        return {messageId:newId("msg"),timestamp:now,type:"message.ack",targetMessageId:msg.messageId,stage:"rejected",detail:"conflicting grant lifecycle replay"};
      return {
        messageId: newId("msg"),
        timestamp: now,
        type: "message.ack",
        targetMessageId: msg.messageId,
        stage: nativeMessage && (!nativeDuplicate() || existingInbound.workerId!==workerId ||
          !isDeepStrictEqual(safeParseJson(existingInbound.payloadJson,null),msg)) ? "rejected" : "duplicate",
      };
    }

    let reconciledAnswer = false;
    const ack = this.store.transaction((): RouterMessageAck => {
      // Re-check inside tx
      const collision=this.store.getMessage(msg.messageId);
      if (collision) {
        if (msg.type === "attempt.request_input") return requestInputReplayAck(collision);
        return {
          messageId: newId("msg"),
          timestamp: now,
          type: "message.ack",
          targetMessageId: msg.messageId,
          stage: nativeMessage && (!nativeDuplicate() || collision.workerId!==workerId || !isDeepStrictEqual(safeParseJson(collision.payloadJson,null),msg)) ? "rejected":"duplicate",
        };
      }

      if (msg.type === "message.ack") {
        const target = this.store.getMessage(msg.targetMessageId);
        const attempt = target?.attemptId && this.store.getAttempt(target.attemptId);
        if (target?.direction === "outbound" && target.msgType === "attempt.assign" &&
            target.workerId === workerId && attempt && this.ownerReworkUnexposed(attempt)) {
          return { messageId: newId("msg"), timestamp: now, type: "message.ack",
            targetMessageId: msg.messageId, stage: "rejected", detail: "owner rework was not handed off" };
        }
      }
      const attemptId =
        "attemptId" in msg ? msg.attemptId : undefined;
      const msgTaskId: string | null =
        "taskId" in msg ? msg.taskId : null;
      let taskId: string | null = msgTaskId;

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
        const grantError=this.privateStopError(att, msg) ?? this.childWriteLifecycleError(att,msg) ?? this.grantLifecycleError(att,msg) ?? this.protectedNativeLifecycleError(att,msg);
        if(grantError){
          if(!(msg.type==="attempt.status" && msg.kind==="heartbeat"))
            this.insertInboundMessageTx(workerId,att.taskId,attemptId,msg,"rejected",grantError,now);
          return {messageId:newId("msg"),timestamp:now,type:"message.ack",targetMessageId:msg.messageId,stage:"rejected",detail:grantError};
        }
        if (this.ownerReworkUnexposed(att)) {
          return { messageId: newId("msg"), timestamp: now, type: "message.ack",
            targetMessageId: msg.messageId, stage: "rejected", detail: "owner rework was not handed off" };
        }
        taskId = att.taskId;
        const packet=this.protectedNativePacket(att);
        const current=this.store.getTask(att.taskId);
        const slot=this.store.getChildSlot(att.taskId);
        if(packet && nativeMessage && current &&
            (current.activeAttemptId!==att.attemptId || current.inputVersion!==packet.inputVersion ||
              current.phase!==packet.phase || (slot && !this.childParentIsCurrent(slot)))) {
          const native=msg as AttemptStatusMessage|AttemptQueryResponseMessage;
          const marker=native.decodeFailureReceipt!;
          const existing=this.store.getDeliveredResultRecovery?.(att.attemptId);
          const valid=!!marker.nativeReason && !!marker.nativeOperation && /^[A-Za-z0-9][A-Za-z0-9_.:-]{0,159}$/.test(marker.receiptId) && this.protectedNativeAcceptance(att,packet) &&
            native.executionHandle===att.executionHandle && marker.externalJobId===att.executionHandle &&
            marker.inputVersion===att.dispatchedInputVersion && marker.inputVersion===att.acceptedInputVersion &&
            !att.resultJson && !this.store.scopedInputs?.quarantined(att.attemptId) &&
            (native.type==="attempt.status" ? native.kind==="unresolved_result" && native.taskId===att.taskId :
              native.state==="completed" && native.found && native.querySupported && !native.result &&
                native.inputVersion===marker.inputVersion && this.isCurrentAttemptQuery(workerId,native));
          if(existing && this.nativeReceiptMatches(workerId,native))return {messageId:newId("msg"),timestamp:now,type:"message.ack",targetMessageId:msg.messageId,stage:"duplicate"};
          if(valid && !existing && this.store.insertDeliveredResultRecovery){
            // A late completion cannot reopen a superseded/cancelled task, but the original
            // opaque proof is retained in the protected audit stream.
            this.store.insertDeliveredResultRecovery({binding:{...marker,taskId:att.taskId,attemptId:att.attemptId,workerId},
              taskSnapshotSha256:this.deliveredResultTaskSnapshot(current),nativeReviewer:packet.nativeResultReviewer,
              nativeProtectionSha256:packet.nativeResultProtectionSha256,originalFailure:{messageId:msg.messageId,error:"Protected native result superseded",at:now},
              status:"stale",outcomeReason:"recovery_assignment_changed",nativeNextAction:"cancel_or_supersede"});
            this.insertInboundMessageTx(workerId,att.taskId,att.attemptId,msg,"processed",null,now);
            // Preserve terminal cancellation/failure history, but close the
            // old exposed execution slot if its exact completion was delayed.
            // Never mark a newer active attempt or task complete.
            if(["RUNNING","WAITING_INPUT","NEEDS_RECONCILE","UNKNOWN","CANCEL_REQUESTED"].includes(att.status)){
              this.store.updateAttempt(att.attemptId,{status:"COMPLETED",error:"Protected native result superseded",updatedAt:now});
              if(current.activeAttemptId===att.attemptId){
                const before=slot?this.childLifecycle(current.taskId):null;
                this.store.updateTask(current.taskId,{status:current.status==="CANCELLED" || (slot && !this.childParentIsCurrent(slot)) ? "CANCELLED":"VERIFYING",
                  activeAttemptId:null,pendingInputRequestJson:null,updatedAt:now});
                if(before)this.captureChildLifecycleTx(current.taskId,before,now);
              }
            }
            if(native.type==="attempt.query_response")this.closeAttemptQueryTx(workerId,native,"native result superseded",now);
            return {messageId:newId("msg"),timestamp:now,type:"message.ack",targetMessageId:msg.messageId,stage:"processed"};
          }
        }
        const terminalAttempt = this.toRouterTerminalAttempt(att, workerId, msgTaskId);
        if (att.status === "COMPLETED" && (msg.type === "attempt.status" || msg.type === "attempt.query_response") &&
            msg.decodeFailureReceipt?.nativeReason && this.nativeReceiptMatches(workerId,msg) &&
            (msg.type!=="attempt.query_response" || this.isCurrentAttemptQuery(workerId,msg))) {
          if (msg.type==="attempt.query_response") this.closeAttemptQueryTx(workerId,msg,"native result already recorded",now);
          return {messageId:newId("msg"),timestamp:now,type:"message.ack",targetMessageId:msg.messageId,stage:"duplicate",...(terminalAttempt?{terminalAttempt}:{})};
        }
        // A delayed lifecycle message must not reopen a failed assignment before its late result arrives.
        if (att.status === "FAILED" && (msg.type === "attempt.status" || msg.type === "attempt.request_input" ||
            msg.type === "attempt.query_response" || msg.type === "attempt.cancel_ack")) {
          if (!(msg.type === "attempt.status" && msg.kind === "heartbeat")) {
            this.insertInboundMessageTx(workerId, taskId, attemptId, msg, "rejected", confirmedFailedAttemptDetail, now);
          }
          if (msg.type === "attempt.query_response") this.closeAttemptQueryTx(workerId, msg, confirmedFailedAttemptDetail, now);
          return {
            messageId: newId("msg"), timestamp: now, type: "message.ack",
            targetMessageId: msg.messageId, stage: "rejected", detail: confirmedFailedAttemptDetail,
            ...(terminalAttempt ? { terminalAttempt } : {}),
          };
        }
        if (
          msg.type === "attempt.status" &&
          msg.kind === "heartbeat" &&
          msgTaskId !== null &&
          msgTaskId !== att.taskId
        ) {
          return {
            messageId: newId("msg"),
            timestamp: now,
            type: "message.ack",
            targetMessageId: msg.messageId,
            stage: "rejected",
            detail: "attempt task mismatch",
          };
        }
        if (
          (att.status === "CANCELLED" || att.status === "COMPLETED") &&
          (msg.type === "attempt.status" ||
            msg.type === "attempt.request_input" ||
            msg.type === "attempt.query_response")
        ) {
          const detail = `attempt is terminal (${att.status})`;
          if (!(msg.type === "attempt.status" && msg.kind === "heartbeat")) {
            this.insertInboundMessageTx(workerId, taskId, attemptId, msg, "rejected", detail, now);
          }
          if (msg.type === "attempt.query_response") {
            this.closeAttemptQueryTx(workerId, msg, detail, now);
          }
          return {
            messageId: newId("msg"),
            timestamp: now,
            type: "message.ack",
            targetMessageId: msg.messageId,
            stage: "rejected",
            detail,
            ...(terminalAttempt ? { terminalAttempt } : {}),
          };
        }
      }

      if (msg.type === "message.ack" && scopedAck) {
        const receipt = this.store.scopedInputs?.byOutbound(msg.targetMessageId);
        if (receipt?.authority.workerId === workerId && msg.attemptId === receipt.authority.attemptId &&
            msg.inputVersion === receipt.version && this.scopedInputCurrent(receipt,true)) {
          throw new RouterResultVerificationUnavailableError();
        }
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

      const slot = taskId ? this.store.getChildSlot(taskId) : undefined;
      if (slot && attemptId && (msg.type === "attempt.request_input" || msg.type === "attempt.status") &&
          (!this.childParentIsCurrent(slot) || this.store.getTask(slot.taskId)?.activeAttemptId !== attemptId)) {
        if (!(msg.type === "attempt.status" && msg.kind === "heartbeat")) {
          this.store.updateMessageDelivery(msg.messageId, "rejected", "inactive child attempt", now);
        }
        return { messageId: newId("msg"), timestamp: now, type: "message.ack",
          targetMessageId: msg.messageId, stage: "rejected", detail: "inactive child attempt" };
      }
      if (msg.type === "attempt.query_response" && msg.decodeFailureReceipt &&
          (msg.result || !msg.found || !msg.querySupported || (msg.decodeFailureReceipt.nativeReason ? msg.state !== "completed" : msg.state !== "failed") ||
            !this.isCurrentAttemptQuery(workerId, msg))) {
        const detail = "not a current failed query receipt";
        this.store.updateMessageDelivery(msg.messageId, "rejected", detail, now);
        return { messageId: newId("msg"), timestamp: now, type: "message.ack",
          targetMessageId: msg.messageId, stage: "rejected", detail };
      }
      if ((msg.type === "attempt.status" && (msg.kind === "unresolved_result" || msg.decodeFailureReceipt?.nativeReason)) ||
          (msg.type === "attempt.query_response" && msg.decodeFailureReceipt?.nativeReason)) {
        const marker = msg.decodeFailureReceipt;
        const att = this.store.getAttempt(msg.attemptId);
        const valid = marker?.nativeReason && att && (
          msg.type === "attempt.status" ? msg.kind === "unresolved_result" && msg.taskId === att.taskId &&
            msg.executionHandle === att.executionHandle :
            msg.state === "completed" && msg.executionHandle === att.executionHandle &&
            msg.inputVersion === marker.inputVersion && this.isCurrentAttemptQuery(workerId,msg));
        if (!valid || !this.recordNativeUnresolvedTx(att!, marker!, msg.messageId, now)) {
          this.store.updateMessageDelivery(msg.messageId,"rejected","not a current native result",now);
          return {messageId:newId("msg"),timestamp:now,type:"message.ack",targetMessageId:msg.messageId,stage:"rejected",detail:"not a current native result"};
        }
        if (msg.type === "attempt.query_response") this.closeAttemptQueryTx(workerId,msg,"native result unresolved",now);
        return {messageId:newId("msg"),timestamp:now,type:"message.ack",targetMessageId:msg.messageId,stage:"processed"};
      }
      const childBefore = scopedAck || (msg.type === "attempt.status" && msg.kind === "heartbeat")
        ? null : slot ? this.childLifecycle(slot.taskId) : null;
      switch (msg.type) {
        case "attempt.accept":
          if (msg.preExecutionRejected) {
            if (!this.applyExplicitNoStartRejectionTx(msg, now)) {
              const detail = "not a current explicit no-start assignment rejection";
              this.store.updateMessageDelivery(msg.messageId, "rejected", detail, now);
              return { messageId: newId("msg"), timestamp: now, type:"message.ack",
                targetMessageId:msg.messageId, stage:"rejected", detail };
            }
          } else if (msg.rejectionCode) {
            if (!this.applyDynamicResourceRejectionTx(msg, now)) {
              const detail = "not an unaccepted dynamic assignment or an execution may exist";
              this.store.updateMessageDelivery(msg.messageId, "rejected", detail, now);
              return { messageId: newId("msg"), timestamp: now, type: "message.ack",
                targetMessageId: msg.messageId, stage: "rejected", detail };
            }
          } else {
            const instance = registeredConnection && this.scanWorkers.get(registeredConnection)?.agentInstanceId;
            if (instance && msg.accepted && msg.executionHandle === msg.attemptId && privateTask(msg.taskId) &&
                this.activeConnections.get(workerId) === registeredConnection &&
                this.store.getAttempt(msg.attemptId)?.status === "DISPATCHING") {
              this.store.returns?.inbox?.scans?.accept(msg.attemptId, msg.messageId, instance);
            }
            this.applyAttemptAcceptTx(msg, now);
          }
          break;
        case "attempt.status":
          this.applyAttemptStatusTx(workerId, msg, now);
          break;
        case "attempt.request_input": {
          const scan = this.store.returns?.inbox?.scans?.get(msg.attemptId);
          const detail = scan?.markerId ? "A running scan cannot also wait for an answer" : this.applyRequestInputTx(msg, now);
          if (detail) {
            this.store.updateMessageDelivery(msg.messageId, "rejected", detail, now);
            return { messageId: newId("msg"), timestamp: now, type: "message.ack",
              targetMessageId: msg.messageId, stage: "rejected", detail };
          }
          break;
        }
        case "attempt.cancel_ack":
          this.applyCancelAckTx(msg, now);
          break;
        case "attempt.query_response":
          reconciledAnswer = this.applyQueryResponseWithoutResultTx(msg, now, registeredConnection) === true;
          break;
        case "message.ack":
          this.applyWorkerMessageAckTx(workerId, msg, now);
          break;
      }

      if (childBefore && taskId) this.captureChildLifecycleTx(taskId, childBefore, now);
      const postAtt = attemptId ? this.store.getAttempt(attemptId) : undefined;
      if (taskId && this.store.monetaryBudget?.getLatestAuthorization(this.monetaryRootTaskId(taskId))) {
        this.syncMonetaryReservationStatesTx(this.monetaryRootTaskId(taskId), now);
      }
      const terminalAttempt = postAtt
        ? this.toRouterTerminalAttempt(postAtt, workerId, msgTaskId)
        : undefined;
      return {
        messageId: newId("msg"),
        timestamp: now,
        type: "message.ack",
        targetMessageId: msg.messageId,
        stage: "processed",
        ...(terminalAttempt ? { terminalAttempt } : {}),
      };
    });

    if (reconciledAnswer && msg.type === "attempt.query_response") {
      this.returnHost?.reconcileAnswer(msg.attemptId, msg.inputVersion!);
    }
    if (!scopedAck) {
      await this.flushPendingNotifications();
      this.schedulePendingTasks();
    }
    return ack;
  }

  private capabilityRecords(taskId:string,inputVersion:number): CapabilityGrantRecord[] {
    return (this.store.capabilityGrants?.list(taskId) ?? []).filter(r=>r.grant.request.inputVersion===inputVersion);
  }

  private attemptGrantPacket(attempt:AttemptRecord|undefined): TaskPacket["capabilityGrants"] {
    return attempt ? safeParseJson<TaskPacket|null>(attempt.packetJson,null)?.capabilityGrants : undefined;
  }

  private grantSourceDigest(source:AttemptRecord):string {
    return crypto.createHash("sha256").update(JSON.stringify([
      source.attemptId,source.taskId,source.phase,source.dispatchedInputVersion,
      source.acceptedInputVersion,source.resultJson,source.evidenceJson,source.verificationJson,
    ])).digest("hex");
  }

  private grantScopeDigest(task:TaskRecord):string {
    return crypto.createHash("sha256").update(JSON.stringify([task.authScopeJson,task.deliverableSpecJson,
      task.requiredResourcesJson,task.requiredCapabilitiesJson])).digest("hex");
  }

  private grantNow(taskId:string):number {
    return this.store.capabilityGrants!.observeClock(taskId,this.continuationNow());
  }

  private grantFactsCurrent(task:TaskRecord, record:CapabilityGrantRecord, nowMs:number):boolean {
    const grant=record.grant, req=grant.request;
    if (record.revocation || record.invalidation || grant.taskId!==task.taskId || req.inputVersion!==task.inputVersion ||
        nowMs<Date.parse(grant.issuedAt) || nowMs>=Date.parse(req.expiresAt) ||
        grant.actorId!==this.capabilityGrantOperator ||
        !this.ordinaryDispatchRecovery(task) || this.nativeReviewPending(task) || this.grantScopeDigest(task)!==grant.scopeDigest) return false;
    const scope=AuthScopeSchema.safeParse(safeParseJson(task.authScopeJson,null));
    if (!scope.success || req.permissions.some(p=>scope.data.forbiddenActions.includes(p.action) ||
        scope.data.forbiddenActions.includes("*"))) return false;
    const source=this.store.getAttempt(req.sourceAttemptId);
    if (!source || source.taskId!==task.taskId || source.status!=="COMPLETED" ||
        !source.resultJson || !source.verificationJson || source.dispatchedInputVersion!==req.inputVersion ||
        this.grantSourceDigest(source)!==grant.sourceDigest) return false;
    const plugin=this.plugins.getWorkPlugin(task.pluginName);
    const verifier=plugin && this.plugins.getTrustedVerifierPrincipal(plugin);
    const policy=plugin && this.plugins.getTrustedCapabilityPolicy(plugin);
    if (!policy || !verifier || !isDeepStrictEqual(verifier,grant.verifier) ||
        verifier.principalId===grant.actorId || this.allowedWorkers.has(verifier.principalId)) return false;
    return true;
  }

  private grantPolicyCurrent(task:TaskRecord,record:CapabilityGrantRecord,observedMs:number):boolean {
    const grant=record.grant;
    if(!this.grantFactsCurrent(task,record,Math.max(observedMs,this.grantNow(task.taskId))))return false;
    const plugin=this.plugins.getWorkPlugin(task.pluginName)!;
    const policy=this.plugins.getTrustedCapabilityPolicy(plugin)!;
    const prior=this.store.capabilityGrants!.get(grant.request.grantId);
    try {
      const verdict:unknown=policy(this.buildWorkPluginContext(task,false),structuredClone(grant));
      if(verdict instanceof Promise) void verdict.catch(()=>{});
      const currentTask=this.store.getTask(task.taskId);
      const current=this.store.capabilityGrants!.get(grant.request.grantId);
      return verdict===true && !!currentTask && isDeepStrictEqual(currentTask,task) &&
        isDeepStrictEqual(current,prior) && this.grantFactsCurrent(currentTask,record,this.grantNow(task.taskId));
    } catch { return false; }
  }

  /** Every hook executes before the shared final expiry fence, not after. */
  private allGrantPoliciesCurrent(task:TaskRecord,records:CapabilityGrantRecord[]):boolean {
    if(!records.length)return true;
    if(!records.every(r=>this.grantPolicyCurrent(task,r,this.grantNow(task.taskId))))return false;
    return this.allGrantFactsCurrent(task,records);
  }
  private allGrantFactsCurrent(task:TaskRecord,records:CapabilityGrantRecord[]):boolean {
    if(!records.length)return true;
    const now=this.grantNow(task.taskId);
    return isDeepStrictEqual(this.store.getTask(task.taskId),task) &&
      isDeepStrictEqual(this.capabilityRecords(task.taskId,task.inputVersion),records) &&
      records.every(r=>this.grantFactsCurrent(task,r,now));
  }

  private grantExecutionGates(task:TaskRecord):boolean {
    const actions:DecisionActionKind[]=["dispatch_phase","complete_task","reverify_result"];
    const revoked=safeParseJson<DecisionActionKind[]>(task.revokedActionsJson,[]);
    const gate=safeParseJson<TaskApprovalGate|null>(task.approvalGateJson,null);
    const approvedKeys=safeParseJson<string[]>(task.approvedKeysJson,[]);
    return this.capabilityRecords(task.taskId,task.inputVersion).every(r=>r.grant.approvalKeys.every(key=>approvedKeys.includes(key))) &&
      !actions.some(a=>revoked.includes(a)) && (!gate ||
      !actions.some(a=>gate.requiredForActions.includes(a)) ||
      safeParseJson<string[]>(task.approvedKeysJson,[]).includes(gate.key));
  }

  private grantPacketCurrent(task:TaskRecord,attempt:AttemptRecord, packet:TaskPacket):boolean {
    const grants=packet.capabilityGrants;
    if (!grants?.length) return !this.capabilityRecords(task.taskId,packet.inputVersion)
      .some(r=>r.binding?.attemptId===attempt.attemptId);
    const records=this.capabilityRecords(task.taskId,packet.inputVersion);
    return task.status!=="CANCELLED" && task.status!=="COMPLETED" && task.phase===packet.phase &&
      task.inputVersion===packet.inputVersion && attempt.phase===packet.phase &&
      attempt.dispatchedInputVersion===packet.inputVersion &&
      attempt.workerId!==this.capabilityGrantOperator &&
      this.grantExecutionGates(task) && records.length===grants.length &&
      records.every((r,i)=>r.binding?.attemptId===attempt.attemptId && r.binding.workerId===attempt.workerId &&
        r.grant.request.phase===task.phase && r.grant.verifier.principalId!==attempt.workerId &&
        (!r.grant.request.attemptId || r.grant.request.attemptId===attempt.attemptId) &&
        isDeepStrictEqual(r.grant,grants[i])) && this.allGrantPoliciesCurrent(task,records);
  }

  /** Read-back includes immutable records and separate binding/revocation facts. */
  describeCapabilityGrants(taskId:string) {
    const task=this.store.getTask(taskId);
    const records=this.store.capabilityGrants?.list(taskId) ?? [];
    if (!task || !records.length) return {};
    const now=this.grantNow(taskId);
    return {capabilityGrants:records.map(r=>({...r,
      state:r.revocation || r.invalidation ? "revoked" : now>=Date.parse(r.grant.request.expiresAt) ? "expired" :
        !this.grantPolicyCurrent(task,r,now) ? "inactive" :
        r.binding ? (task.activeAttemptId===r.binding.attemptId && this.grantExecutionGates(task) ?
          (this.store.getChildDispatchExposure(r.binding.attemptId)===true?
            (task.status==="RUNNING" && this.isGrantConnectionActive(r.binding.workerId)?"active":"inactive"):"reserved") : "spent") : "staged",
    }))};
  }

  issueCapabilityGrant(taskId:string,raw:CapabilityGrantRequest,actorId:string):CapabilityGrant {
    const request=CapabilityGrantRequestSchema.parse(raw);
    const store=this.store.capabilityGrants;
    if (!store || actorId!==this.capabilityGrantOperator) throw new RouterAuthError("grant operator unavailable");
    return store.transaction(()=>{
      const previous=store.get(request.grantId);
      if(previous){
        if(previous.grant.taskId!==taskId || previous.grant.actorId!==actorId ||
            !isDeepStrictEqual(previous.grant.request,request)) throw new RouterConflictError("grant id already used");
        return previous.grant;
      }
      const task=this.store.getTask(taskId);
      if (!task) throw new RouterNotFoundError("task not found");
      const source=this.store.getAttempt(request.sourceAttemptId);
      const plugin=this.plugins.getWorkPlugin(task.pluginName);
      const verifier=plugin && this.plugins.getTrustedVerifierPrincipal(plugin);
      const now=new Date(this.grantNow(taskId)).toISOString();
      const records=this.capabilityRecords(taskId,request.inputVersion);
      if (!source || !verifier || !["VERIFYING","OPEN","WAITING_INPUT"].includes(task.status) || task.activeAttemptId ||
          task.inputVersion!==request.inputVersion || source.taskId!==taskId ||
          this.store.listAttemptsByTask(taskId).some(a=>!["COMPLETED","FAILED","CANCELLED"].includes(a.status)) ||
          this.store.listAttemptsByTask(taskId).at(-1)?.attemptId!==source.attemptId ||
          records.length>=16 || records.some(r=>r.binding || r.grant.request.sourceAttemptId!==source.attemptId ||
            r.grant.request.phase!==request.phase || r.grant.request.attemptId!==request.attemptId) ||
          (request.attemptId && (this.store.getAttempt(request.attemptId) ||
            (store.nominatedTask(request.attemptId) && store.nominatedTask(request.attemptId)!==taskId) ||
            this.store.capabilityGrants!.list(taskId).some(r=>r.grant.request.inputVersion!==request.inputVersion &&
              r.grant.request.attemptId===request.attemptId))) ||
          Date.parse(request.expiresAt)-Date.parse(now)>24*60*60*1000) throw new RouterConflictError("grant target or lifetime unavailable");
      const gate=safeParseJson<TaskApprovalGate|null>(task.approvalGateJson,null);
      const pinnedKeys=[...new Set([...safeParseJson<string[]>(task.approvedKeysJson,[]),
        ...(gate ? [gate.key] : [])])].sort();
      const parsed=CapabilityGrantSchema.safeParse({taskId,actorId,request,verifier,issuedAt:now,
        sourceDigest:this.grantSourceDigest(source),scopeDigest:this.grantScopeDigest(task),approvalKeys:pinnedKeys});
      if(!parsed.success)throw new RouterConflictError("grant authority binding unavailable");
      const grant=parsed.data;
      if (!this.grantPolicyCurrent(task,{grant},Date.parse(now))) throw new RouterConflictError("grant not authorized by current trusted policy");
      store.insert(grant);
      return grant;
    });
  }

  getCapabilityGrant(taskId:string,id:string,actorId:string):CapabilityGrantRecord {
    if (actorId!==this.capabilityGrantOperator) throw new RouterAuthError("grant operator unavailable");
    const record=this.store.capabilityGrants?.get(id);
    if (!record || record.grant.taskId!==taskId || record.grant.actorId!==actorId) throw new RouterNotFoundError("grant not found");
    return record;
  }

  revokeCapabilityGrant(taskId:string,id:string,raw:CapabilityGrantRevoke,actorId:string) {
    const request=CapabilityGrantRevokeSchema.parse(raw);
    const store=this.store.capabilityGrants;
    if(!store || actorId!==this.capabilityGrantOperator) throw new RouterAuthError("grant operator unavailable");
    return store.transaction(()=>{
      const record=this.getCapabilityGrant(taskId,id,actorId);
      if(record.revocation){
        if(!isDeepStrictEqual(record.revocation.request,request)) throw new RouterConflictError("conflicting revocation");
        return record.revocation;
      }
      const revocation={actorId,request,at:this.nowIso()};
      store.revoke(id,revocation);
      return revocation;
    });
  }

  /** A trusted resource broker checks every use, never gives this credential to a Worker.
   * This is a point-in-time decision, not a bearer token or exactly-once external action. */
  checkCapabilityGrant(taskId:string,id:string,raw:CapabilityGrantCheck,actorId:string):{allowed:boolean} {
    const req=CapabilityGrantCheckSchema.parse(raw);
    return this.store.capabilityGrants!.transaction(()=>{
      const record=this.getCapabilityGrant(taskId,id,actorId);
      const task=this.store.getTask(taskId), att=this.store.getAttempt(req.attemptId);
      const packet=att && safeParseJson<TaskPacket|null>(att.packetJson,null);
      return {allowed:!!task && !!att && !!packet && att.taskId===taskId &&
        task.activeAttemptId===att.attemptId && task.status==="RUNNING" && att.status==="RUNNING" &&
        req.workerId===att.workerId && this.isGrantConnectionActive(att.workerId) && req.executionHandle===att.executionHandle &&
        req.inputVersion===att.acceptedInputVersion && req.inputVersion===packet.inputVersion &&
        this.store.getChildDispatchExposure(att.attemptId)===true &&
        record.binding?.attemptId===att.attemptId && record.grant.request.revision===req.revision &&
        record.grant.request.permissions.some(p=>isDeepStrictEqual(p,req.permission)) &&
        this.grantPacketCurrent(task,att,packet)};
    });
  }

  private retireInvalidGrantReservationsTx(now:string):void {
    for(const att of this.store.listAttemptsByStatuses(["DISPATCHING"])){
      const packet=safeParseJson<TaskPacket|null>(att.packetJson,null);
      if(!packet?.capabilityGrants?.length || this.store.getChildDispatchExposure(att.attemptId)!==false)continue;
      const task=this.store.getTask(att.taskId);
      if(!task || task.activeAttemptId!==att.attemptId || this.grantPacketCurrent(task,att,packet))continue;
      this.store.updateAttempt(att.attemptId,{status:"CANCELLED",error:"capability_grant_unavailable_before_exposure",updatedAt:now});
      for(const row of this.store.listPendingOutboundMessages(att.workerId))
        if(row.msgType==="attempt.assign" && row.attemptId===att.attemptId)
          this.store.updateMessageDelivery(row.messageId,"rejected","capability grant unavailable",now);
      this.store.updateTask(task.taskId,{status:"VERIFYING",activeAttemptId:null,updatedAt:now});
    }
  }

  private retireInvalidProtectedNativeReservationsTx(now:string):void {
    for(const att of this.store.listAttemptsByStatuses(["DISPATCHING"])){
      const packet=this.protectedNativePacket(att);
      if(!packet || this.store.getChildDispatchExposure(att.attemptId)!==false)continue;
      const task=this.store.getTask(att.taskId);
      if(!task || task.activeAttemptId!==att.attemptId || this.canDeliverChildAssignment(task.taskId,packet))continue;
      this.store.updateAttempt(att.attemptId,{status:"CANCELLED",error:"protected native authority changed before exposure",updatedAt:now});
      for(const row of this.store.listPendingOutboundMessages(att.workerId))
        if(row.msgType==="attempt.assign" && row.attemptId===att.attemptId)
          this.store.updateMessageDelivery(row.messageId,"rejected","protected native authority changed",now);
      this.store.updateTask(task.taskId,{status:"VERIFYING",activeAttemptId:null,updatedAt:now});
      this.insertNotificationTx({idempotencyKey:`native-reservation-stale:${att.attemptId}`,taskId:task.taskId,attemptId:att.attemptId,
        kind:"anomaly",summary:"Protected execution was not handed off; review current permissions"},now);
    }
  }

  private grantLifecycleError(att:AttemptRecord,msg:WorkerToRouterMessage):string|undefined {
    if(!this.attemptGrantPacket(att))return;
    const packet=safeParseJson<TaskPacket|null>(att.packetJson,null);
    const task=this.store.getTask(att.taskId);
    if(!packet || !task || ("taskId" in msg && msg.taskId!==att.taskId) ||
      this.store.getChildDispatchExposure(att.attemptId)!==true) return "grant assignment identity mismatch";
    if(msg.type==="attempt.accept"){
      const row=this.store.getMessage(msg.inReplyTo);
      const assignment=row && safeParseJson<AttemptAssignMessage|null>(row.payloadJson,null);
      if(row?.direction!=="outbound" || row.msgType!=="attempt.assign" || row.workerId!==att.workerId ||
          row.attemptId!==att.attemptId || row.taskId!==task.taskId || assignment?.messageId!==msg.inReplyTo ||
          !isDeepStrictEqual(assignment.packet,packet) || !["pending","sent"].includes(row.deliveryState) ||
          task.activeAttemptId!==att.attemptId || !["DISPATCHING","NEEDS_RECONCILE"].includes(att.status) ||
          att.acceptedInputVersion!==0 || att.executionHandle!==null ||
          (msg.accepted ? !msg.executionHandle || msg.executionHandle.length>1024 ||
             msg.executionHandle!==msg.executionHandle.trim() || /[\p{C}]/u.test(msg.executionHandle)
            : msg.executionHandle!==undefined)) return "grant acceptance must bind the exact assignment and a fresh execution handle";
      return;
    }
    if(msg.type==="attempt.cancel_ack"){
      const row=this.store.getMessage(msg.inReplyTo);
      if(row?.workerId!==att.workerId || row.direction!=="outbound" || row.msgType!=="attempt.cancel" ||
          row.attemptId!==att.attemptId || row.taskId!==task.taskId || att.status!=="CANCEL_REQUESTED")
        return "grant cancellation does not bind pending cancel";
      return;
    }
    if(msg.type==="attempt.request_input" || msg.type==="message.ack")return "unsupported grant lifecycle mutation";
    if(msg.type==="attempt.query_response"){
      if(!this.isCurrentAttemptQuery(att.workerId,msg) ||
          (msg.found && (msg.executionHandle!==att.executionHandle || !att.executionHandle ||
             msg.inputVersion!==packet.inputVersion || att.acceptedInputVersion!==packet.inputVersion)) ||
          (msg.result && (!msg.found || !msg.querySupported || msg.state!=="completed" || !msg.resultMessageId)) ||
          msg.decodeFailureReceipt) return "grant query does not bind the original execution";
      return;
    }
    if(msg.type==="attempt.status"){
      if(!att.executionHandle || att.acceptedInputVersion!==packet.inputVersion ||
          (msg.executionHandle!==undefined && msg.executionHandle!==att.executionHandle) ||
          (att.status==="NEEDS_RECONCILE" && ["started","progress","waiting"].includes(msg.kind)) ||
          msg.decodeFailureReceipt || msg.kind==="unresolved_result" || task.activeAttemptId!==att.attemptId)
        return "grant lifecycle cannot replace or establish the execution handle";
      return;
    }
    if(msg.type==="attempt.result" && (!att.executionHandle || att.acceptedInputVersion!==packet.inputVersion))
      return "grant result requires accepted original execution handle";
  }

  private grantContextBindings(records:CapabilityGrantRecord[]) {
    return records.flatMap(r=>{
      if(!r.binding)return [];
      const attempt=this.store.getAttempt(r.binding.attemptId);
      return [{grantId:r.grant.request.grantId,...r.binding,
        ...(attempt?.executionHandle ? {executionHandle:attempt.executionHandle} : {})}];
    });
  }

  private grantVerificationSnapshot(task:TaskRecord,attempt:AttemptRecord,context?:WorkPluginContext):string|undefined {
    if(!this.attemptGrantPacket(attempt))return;
    const records=this.capabilityRecords(task.taskId,task.inputVersion);
    // Capture exactly the verifier-visible context, including status, all
    // attempt checkpoints and aggregate evidence. Heartbeat/timing columns
    // are not in WorkPluginContext and must not invalidate a live verifier.
    const visible=context ?? {...this.buildWorkPluginContext(task,false),
      capabilityGrants:records.map(r=>r.grant),capabilityGrantBindings:this.grantContextBindings(records)};
    return crypto.createHash("sha256").update(JSON.stringify([
      visible,task.activeAttemptId,task.authScopeJson,task.deliverableSpecJson,task.approvalGateJson,
      task.approvedKeysJson,task.revokedActionsJson,task.requiredResourcesJson,task.requiredCapabilitiesJson,
      attempt.attemptId,attempt.workerId,attempt.executionHandle,attempt.packetJson,
      attempt.dispatchedInputVersion,attempt.acceptedInputVersion,records,
    ])).digest("hex");
  }

  private grantResultDecision(task:TaskRecord,att:AttemptRecord,payload:AttemptResultPayload,
    decision:VerificationDecision,verifier?:TrustedGoalPrincipal):VerificationDecision {
    const packet=safeParseJson<TaskPacket|null>(att.packetJson,null);
    const grants=packet?.capabilityGrants;
    if (!grants?.length && !this.capabilityRecords(task.taskId,payload.inputVersion).some(r=>r.binding?.attemptId===att.attemptId)) {
      if(!payload.capabilityGrantUses?.length) return decision;
    } else if (packet && grants?.length && this.grantPacketCurrent(task,att,packet) &&
        payload.inputVersion===packet.inputVersion && att.acceptedInputVersion===packet.inputVersion &&
        (task.activeAttemptId===att.attemptId || (task.status==="VERIFYING" && !task.activeAttemptId &&
          this.store.listAttemptsByTask(task.taskId).at(-1)?.attemptId===att.attemptId)) &&
        this.store.getChildDispatchExposure(att.attemptId)===true &&
        grants.every(g=>isDeepStrictEqual(verifier,g.verifier)) &&
        payload.capabilityGrantUses?.length===grants.length &&
        new Set(payload.capabilityGrantUses.map(u=>u.grantId)).size===grants.length &&
        new Set(payload.evidence.map(e=>e.id)).size===payload.evidence.length &&
        (packet.deliverableSpec.requiredEvidenceKinds ?? []).every(k=>payload.evidence.some(e=>e.kind===k)) &&
        grants.every(g=>{
          const use=payload.capabilityGrantUses!.find(u=>u.grantId===g.request.grantId);
          if (!use || use.revision!==g.request.revision) return false;
          const refs=payload.evidence.filter(e=>use.evidenceIds.includes(e.id));
          return refs.length===use.evidenceIds.length && g.request.requiredEvidenceKinds.every(k=>refs.some(e=>e.kind===k));
        }) && this.allGrantFactsCurrent(task,this.capabilityRecords(task.taskId,payload.inputVersion))) return decision;
    return {status:"needs_review",summary:"Capability grant proof or authority is unavailable",reasons:["capability_grant_invalid"]};
  }

  private ordinaryDispatchRecovery(task: TaskRecord): boolean {
    return !this.store.getChildSlot(task.taskId) && !this.isPlanningNode(task.taskId) &&
      !this.store.listChildPlans(task.taskId).length && !this.store.getTaskChildPlanLimits(task.taskId) &&
      !this.store.getTaskReworkBinding(task.taskId) && !this.taskHasReworkBudget(task.taskId) &&
      this.taskReworkPolicy(task.taskId).affinity === "none" &&
      !this.continuationConfig(task.taskId) && !this.store.goalOwners?.getBinding(task.taskId) &&
      !this.requiredDynamicResources(task).length;
  }

  private recoveredDispatchProofsCurrent(taskId:string,inputVersion:number): boolean {
    const gate=this.store.dispatchRecovery;
    if (!gate?.hasRecoveredInput(taskId,inputVersion)) return true;
    const ids=gate.recoveredDependencies(taskId,inputVersion);
    return ids.length>0 && ids.every(id=>{
      const proof=gate.proof(id), attempt=this.store.getAttempt(id);
      return !!proof && !!attempt && proof.taskId===taskId && proof.version===inputVersion &&
        attempt.status==="FAILED" && this.dispatchRecoveryDigest(attempt)===proof.attemptSha256;
    });
  }

  private dispatchRecoveryDigest(value: unknown): string {
    return crypto.createHash("sha256").update(JSON.stringify(value)).digest("hex");
  }

  private applyExplicitNoStartRejectionTx(msg: AttemptAcceptMessage, now: string): boolean {
    const att = this.store.getAttempt(msg.attemptId)!;
    const task = this.store.getTask(att.taskId);
    const assignment = this.store.getMessage(msg.inReplyTo);
    const packet = safeParseJson<TaskPacket | null>(att.packetJson,null);
    // Acceptance is a positive assertion by the currently registered trusted Worker.
    // Legacy generic rejection and reconciliation/unknown states cannot establish this proof.
    if (msg.accepted || msg.executionHandle !== undefined || msg.rejectionCode || !task ||
        task.taskId !== msg.taskId || task.status !== "DISPATCHING" || task.activeAttemptId !== att.attemptId ||
        att.status !== "DISPATCHING" || att.acceptedInputVersion !== 0 || att.executionHandle !== null ||
        att.lastHeartbeatAt !== null || att.lastProgressAt !== null || att.lastCheckpointId !== null ||
        att.resultJson !== null || att.verificationJson !== null || att.evidenceJson !== "[]" ||
        att.dispatchedInputVersion !== task.inputVersion || att.phase !== task.phase ||
        !packet || packet.taskId !== task.taskId || packet.attemptId !== att.attemptId ||
        packet.inputVersion !== task.inputVersion || packet.phase !== task.phase ||
        assignment?.direction !== "outbound" || assignment.msgType !== "attempt.assign" ||
        assignment.taskId !== task.taskId || assignment.attemptId !== att.attemptId || assignment.workerId !== att.workerId ||
        assignment.deliveryState !== "sent") return false;
    const previous = this.store.listMessagesByTask(task.taskId).filter(row=>row.attemptId===att.attemptId);
    if (previous.some(row=>row.messageId!==msg.messageId && row.messageId!==assignment.messageId &&
        row.msgType!=="message.ack")) return false;
    const originalContext = safeParseJson<Record<string,unknown>>(task.contextJson,{});
    const generation = originalContext.dispatchGeneration ?? 0;
    const eligible = !this.capabilityRecords(task.taskId,task.inputVersion).length && this.ordinaryDispatchRecovery(task) && typeof generation==="number" &&
      Number.isSafeInteger(generation) && generation>=0 && this.dynamicDispatchAuthorized(task);
    this.applyAttemptAcceptTx(msg,now);
    // This preserves normal rejection behavior even for other task classes, but
    // never grants them the separately protected recovery capability.
    const blocked = this.store.getTask(task.taskId);
    const rejected = this.store.getAttempt(att.attemptId);
    if (eligible && blocked && rejected?.status==="FAILED" && blocked.activeAttemptId===null) {
      this.store.dispatchRecovery?.insertProof({attemptId:att.attemptId,taskId:task.taskId,
        inboundId:msg.messageId,assignmentId:assignment.messageId,generation:generation as number,
        version:task.inputVersion,blockedTaskSha256:this.dispatchRecoveryDigest(blocked),
        attemptSha256:this.dispatchRecoveryDigest(rejected)});
    }
    return true;
  }

  private applyDynamicResourceRejectionTx(msg: AttemptAcceptMessage, now: string): boolean {
    const att = this.store.getAttempt(msg.attemptId)!;
    const task = this.store.getTask(att.taskId);
    const assignment = this.store.getMessage(msg.inReplyTo);
    // Only an exact no-effect rejection of the unaccepted handoff may reopen.
    if (msg.accepted || msg.executionHandle || msg.taskId !== att.taskId || !task ||
        task.activeAttemptId !== att.attemptId || !this.requiredDynamicResources(task).length ||
        !["DISPATCHING", "NEEDS_RECONCILE"].includes(att.status) || att.acceptedInputVersion !== 0 || att.executionHandle ||
        this.store.getChildDispatchExposure(att.attemptId) !== true ||
        assignment?.direction !== "outbound" || assignment.msgType !== "attempt.assign" ||
        assignment.attemptId !== att.attemptId || assignment.workerId !== att.workerId ||
        !["pending", "sent"].includes(assignment.deliveryState)) return false;
    const reason = "dynamic_resources_unavailable";
    const snapshot = this.dynamicResourceSnapshots.get(att.workerId);
    if (snapshot) snapshot.resources.clear(); // Keep the version fence until the next fresh refresh.
    this.store.updateAttempt(att.attemptId, { status: "FAILED", error: reason, updatedAt: now });
    this.store.updateMessageDelivery(msg.inReplyTo, "rejected", reason, now);
    this.store.updateTask(task.taskId, { status: "OPEN", activeAttemptId: null, updatedAt: now });
    return true;
  }

  private applyAttemptAcceptTx(msg: AttemptAcceptMessage, now: string): void {
    const att = this.store.getAttempt(msg.attemptId)!;
    if (
      att.status === "FAILED" ||
      att.status === "CANCELLED" ||
      att.status === "COMPLETED"
    ) {
      return;
    }
    if (this.writeLeasePacket(att) && !msg.accepted && !msg.preExecutionRejected) {
      this.markAttemptUnknownTx(att, "write-resource handoff rejection was not a definitive no-start proof", now);
      return;
    }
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
      const rejectReason = msg.reason ?? "rejected by worker";
      this.store.updateAttempt(att.attemptId, {
        status: "FAILED",
        error: rejectReason,
        updatedAt: now,
      });
      const task = this.store.getTask(att.taskId);
      if (task && task.activeAttemptId === att.attemptId) {
        const contextObj = safeParseJson<Record<string, unknown>>(
          task.contextJson,
          {},
        );
        const dispatchGeneration =
          typeof contextObj.dispatchGeneration === "number"
            ? contextObj.dispatchGeneration
            : 0;
        const rejections = Array.isArray(contextObj.dispatchRejections)
          ? [...(contextObj.dispatchRejections as DispatchRejectionEntry[])]
          : [];
        rejections.push({
          attemptId: att.attemptId,
          workerId: att.workerId,
          phase: att.phase,
          inputVersion: att.dispatchedInputVersion,
          dispatchGeneration,
          reason: rejectReason,
          rejectedAt: now,
        });

        const updatedContextBase: Record<string, unknown> = {
          ...contextObj,
          dispatchGeneration,
          dispatchRejections: rejections,
          lastRejectedAttemptId: att.attemptId,
          previousRejection: {
            attemptId: att.attemptId,
            workerId: att.workerId,
            reason: rejectReason,
            rejectedAt: now,
          },
        };

        const excluded = new Set(
          rejections
            .filter(
              (r) =>
                r.dispatchGeneration === dispatchGeneration &&
                r.phase === task.phase &&
                r.inputVersion === task.inputVersion,
            )
            .map((r) => r.workerId),
        );
        const onlineWorkers = this.store.listWorkers().filter((w) => w.online);
        const altCounts = new Map<string, number>();
        for (const w of onlineWorkers) {
          altCounts.set(
            w.workerId,
            this.occupied(w.workerId),
          );
        }
        const altWorker = this.findEligibleWorkerForTask(
          task,
          onlineWorkers,
          altCounts,
          excluded,
        );

        if (altWorker) {
          this.store.updateTask(att.taskId, {
            status: "OPEN",
            activeAttemptId: null,
            contextJson: JSON.stringify({
              ...updatedContextBase,
              dispatchBlocked: false,
            }),
            updatedAt: now,
          });
        } else {
          this.markTaskDispatchBlockedTx(
            task,
            att.attemptId,
            rejectReason,
            updatedContextBase,
            dispatchGeneration,
            now,
          );
        }
      }
      this.store.updateMessageDelivery(
        msg.inReplyTo,
        "rejected",
        rejectReason,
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
    if (
      att.status === "CANCELLED" ||
      att.status === "COMPLETED" ||
      att.status === "FAILED"
    ) {
      return;
    }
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
          const slot = this.store.getChildSlot(att.taskId);
          const task = slot ? this.store.getTask(att.taskId) : undefined;
          const pending = safeParseJson<PendingInputRequest | null>(task?.pendingInputRequestJson, null);
          const resumed = att.status === "WAITING_INPUT" && task?.activeAttemptId === att.attemptId &&
            pending?.kind === "clarification" && pending.attemptId === att.attemptId &&
            !!slot && this.childParentIsCurrent(slot);
          this.store.updateTask(att.taskId, {
            status: "RUNNING",
            ...(resumed ? { pendingInputRequestJson: null } : {}),
            updatedAt: now,
          });
        }
        break;
      }
      case "waiting": {
        // Waiting proves liveness, not that the outstanding stop was resolved.
        const nextStatus = att.status === "CANCEL_REQUESTED" ? att.status : "WAITING_INPUT";
        this.store.updateAttempt(att.attemptId, {
          status: nextStatus,
          lastHeartbeatAt: now,
          updatedAt: now,
        });
        if (nextStatus === "WAITING_INPUT") {
          this.store.updateTask(att.taskId, { status: nextStatus, updatedAt: now });
        }
        break;
      }
      case "failed":
      case "aborted": {
        const error = msg.error ?? msg.summary ?? msg.kind;
        if (msg.kind === "failed") {
          if (msg.decodeFailureReceipt && msg.taskId === att.taskId &&
              (msg.executionHandle === undefined || msg.executionHandle === att.executionHandle)) {
            this.recordDecodeFailureTx(att, msg.decodeFailureReceipt, msg.messageId, error, now);
          }
          if (msg.taskId === att.taskId && this.store.getTask(att.taskId)?.activeAttemptId === att.attemptId) {
            this.markOutboundAssignProcessedTx(workerId, att.attemptId, now);
          }
        }
        this.store.updateAttempt(att.attemptId, {
          status: "FAILED",
          error,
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
  ): string | undefined {
    const att = this.store.getAttempt(msg.attemptId)!;
    const slot = this.store.getChildSlot(att.taskId);
    if (msg.taskId !== att.taskId) return "attempt task mismatch";
    if (slot) {
      const task = this.store.getTask(att.taskId)!;
      if (!this.childParentIsCurrent(slot) || task.activeAttemptId !== att.attemptId ||
          !["DISPATCHING", "RUNNING", "WAITING_INPUT"].includes(att.status)) return;
    }

    // Hash the exact tuple rather than concatenating caller-controlled request IDs.
    // A new namespace cannot collide with old needs_input:<requestId> rows, even
    // if an older caller's requestId happens to resemble the new key.
    const idempotencyKey = slot
      ? `child_input:${att.attemptId}:${msg.requestId}`
      : `needs_input_v2:${crypto.createHash("sha256").update(JSON.stringify([att.taskId, att.attemptId, msg.requestId])).digest("hex")}`;
    const legacy = slot ? undefined : this.store.getNotificationByIdempotencyKey(`needs_input:${msg.requestId}`);
    const legacyCollision = !!legacy && (legacy.taskId !== att.taskId || legacy.attemptId !== att.attemptId);
    // A legacy row is a claim on this question only if its persisted owner is
    // exactly the same task and attempt. Never rename it: pending retries and
    // already-delivered destination deduplication still use its original key.
    const previous = this.store.getNotificationByIdempotencyKey(idempotencyKey) ??
      (legacy?.taskId === att.taskId && legacy.attemptId === att.attemptId ? legacy : undefined);
    const summary = workerInputSummary(msg);
    if (previous) {
      const payload = safeParseJson<NotificationPayload | null>(previous.payloadJson, null);
      if (previous.taskId !== att.taskId || previous.attemptId !== att.attemptId ||
          previous.kind !== "needs_input" || previous.summary !== summary ||
          payload?.taskId !== att.taskId || payload.attemptId !== att.attemptId ||
          payload.kind !== "needs_input" || payload.summary !== summary ||
          payload.idempotencyKey !== previous.idempotencyKey || payload.details?.requestId !== msg.requestId ||
          !isDeepStrictEqual(payload.details?.options, msg.options)) {
        return "conflicting request ID reuse within task attempt";
      }
      // A logical replay with a distinct wire ID must not recreate a cleared
      // request, overwrite its original correlation ID, or refresh its timestamp.
      return;
    }
    // Preserve the recorded disposition and replay checks above, but never
    // install or repair a question while this attempt is stopping.
    if (att.status === "CANCEL_REQUESTED") return;

    // An older binary could have persisted this exact pending question while
    // another task's legacy row masked its notification. A fresh logical retry
    // can repair that missing notice, without changing the pending binding.
    const pending = legacyCollision ? safeParseJson<PendingInputRequest | null>(
      this.store.getTask(att.taskId)?.pendingInputRequestJson, null) : null;
    if (pending?.attemptId === att.attemptId && pending.requestId === msg.requestId) {
      if (pending.kind !== msg.kind || pending.prompt !== msg.prompt ||
          !isDeepStrictEqual(pending.options, msg.options)) return "conflicting request ID reuse within task attempt";
    } else {
      if (legacyCollision) {
        // A historical collision may have already been answered or superseded.
        // Only scan the old message history on this exceptional upgrade path,
        // not for ordinary new questions. Never resurrect a handled old request.
        const historical = this.store.listMessagesByTask(att.taskId)
          .filter(row => row.direction === "inbound" && row.workerId === att.workerId &&
            row.attemptId === att.attemptId && row.msgType === "attempt.request_input" &&
            row.deliveryState === "processed" && row.messageId !== msg.messageId)
          .map(row => safeParseJson<AttemptRequestInputMessage | null>(row.payloadJson, null))
          .find(question => question?.taskId === att.taskId && question.attemptId === att.attemptId &&
            question.requestId === msg.requestId);
        if (historical) {
          if (historical.kind !== msg.kind || historical.prompt !== msg.prompt ||
              !isDeepStrictEqual(historical.options, msg.options)) return "conflicting request ID reuse within task attempt";
          return;
        }
      }
      const req: PendingInputRequest = {
        requestId: msg.requestId,
        requestMessageId: msg.messageId,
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
    }
    this.insertNotificationTx(
      {
        idempotencyKey,
        taskId: att.taskId,
        attemptId: att.attemptId,
        kind: "needs_input",
        summary,
        details: {
          requestId: msg.requestId,
          options: msg.options,
        },
      },
      now,
    );
  }

  // After private withdrawal only observations of this exact stop may
  // advance the attempt. Neither inventory nor an unrelated ACK is proof.
  private privateStopError(att: AttemptRecord, msg: WorkerToRouterMessage) {
    if (!privateTask(att.taskId)) return;
    const stop = this.store.returns?.inbox?.controls?.withdrawn(att.taskId);
    if (!stop) return;
    const denied = "private assignment withdrawn";
    if (att.status !== "CANCEL_REQUESTED" || stop.workerId !== att.workerId ||
        stop.attemptId !== att.attemptId || !stop.cancelId ||
        this.store.getTask(att.taskId)?.activeAttemptId !== att.attemptId) return denied;
    if (msg.type === "attempt.cancel_ack") {
      const row = this.store.getMessage(msg.inReplyTo);
      if (msg.inReplyTo === stop.cancelId && msg.taskId === att.taskId && row?.taskId === att.taskId &&
          row.attemptId === att.attemptId && row.workerId === att.workerId && row.direction === "outbound" &&
          row.msgType === "attempt.cancel" && ["pending", "sent"].includes(row.deliveryState)) return;
    }
    if (msg.type === "attempt.query_response" && !msg.result && !msg.resultMessageId && !msg.decodeFailureReceipt &&
        this.isCurrentAttemptQuery(att.workerId, msg)) {
      const rows = this.store.listMessagesByTask(att.taskId);
      const last = rows.findLastIndex(row => row.attemptId === att.attemptId && row.msgType === "attempt.query" &&
        row.direction === "outbound" && row.workerId === att.workerId);
      const cancel = rows.findIndex(row => row.messageId === stop.cancelId);
      if (cancel >= 0 && last > cancel && rows[last].messageId === msg.inReplyTo &&
          (!msg.found || (msg.executionHandle === att.attemptId && msg.inputVersion === stop.inputVersion &&
            att.executionHandle === att.attemptId && JSON.parse(rows[last].payloadJson).executionHandle === att.attemptId))) return;
    }
    return denied;
  }

  private applyCancelAckTx(msg: AttemptCancelAckMessage, now: string): void {
    const att = this.store.getAttempt(msg.attemptId)!;
    this.store.updateMessageDelivery(
      msg.inReplyTo,
      msg.status === "unsupported" ? "unsupported" : "processed",
      msg.detail ?? msg.status,
      now,
    );
    if (
      att.status === "CANCELLED" ||
      att.status === "COMPLETED" ||
      att.status === "FAILED"
    ) {
      return;
    }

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
        this.store.deleteTaskReworkBinding(att.taskId);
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

  private isCurrentChildDispatchQuery(workerId: string, msg: AttemptQueryResponseMessage): boolean {
    return this.store.getChildDispatchExposure(msg.attemptId) === null || this.isCurrentAttemptQuery(workerId, msg);
  }

  private isCurrentAttemptQuery(workerId: string, msg: AttemptQueryResponseMessage): boolean {
    const row = this.store.getMessage(msg.inReplyTo);
    if (!row || row.direction !== "outbound" || row.msgType !== "attempt.query" ||
        row.workerId !== workerId || row.attemptId !== msg.attemptId ||
        (row.deliveryState !== "pending" && row.deliveryState !== "sent")) return false;
    return safeParseJson<AttemptQueryMessage | null>(row.payloadJson, null)?.queryId === msg.queryId;
  }

  private closeAttemptQueryTx(workerId: string, msg: AttemptQueryResponseMessage, detail: string, now: string): void {
    const row = this.store.getMessage(msg.inReplyTo);
    if (row?.direction === "outbound" && row.msgType === "attempt.query" &&
        row.workerId === workerId && row.attemptId === msg.attemptId &&
        (row.deliveryState === "pending" || row.deliveryState === "sent") &&
        safeParseJson<AttemptQueryMessage | null>(row.payloadJson, null)?.queryId === msg.queryId) {
      this.store.updateMessageDelivery(row.messageId, "rejected", detail, now);
    }
  }

  private applyQueryResponseWithoutResultTx(
    msg: AttemptQueryResponseMessage,
    now: string,
    connection?: object,
  ): true | void {
    const att = this.store.getAttempt(msg.attemptId)!;
    if (!this.isCurrentChildDispatchQuery(att.workerId, msg)) return;
    const owner = privateTask(att.taskId) && this.store.getTask(att.taskId);
    const durable = owner && durableAgent(this.store, owner, att);
    if (durable && !this.isCurrentAttemptQuery(att.workerId, msg)) return;

    this.store.updateMessageDelivery(
      msg.inReplyTo,
      msg.querySupported ? "processed" : "unsupported",
      msg.found ? `found:${msg.state ?? "unknown"}` : "not_found",
      now,
    );

    if (
      att.status === "CANCELLED" ||
      att.status === "COMPLETED" ||
      att.status === "FAILED"
    ) {
      return;
    }

    // A replacement process can honestly report not_found while the
    // previous callback is still running. Keep the original stop pending.
    if (owner && this.store.returns?.inbox?.controls?.withdrawn(att.taskId) &&
        (!msg.querySupported || !msg.found || msg.state !== "cancelled")) return;

    if (!msg.querySupported) {
      this.markAttemptUnknownTx(
        att,
        "worker query_response reported querySupported=false",
        now,
      );
      return;
    }

    if (durable && owner && att.status !== "CANCEL_REQUESTED") {
      const queued = pendingAnswer(this.store, att);
      if (queued) {
        const wait = confirmedWait(this.store, this.returnHost, owner, att, queued);
        if (!wait?.checkpoint.suspended || !msg.found || msg.state !== "waiting" ||
            msg.executionHandle !== att.executionHandle || msg.inputVersion !== att.acceptedInputVersion ||
            msg.lastCheckpointId !== wait.requestId) {
          this.markAttemptUnknownTx(att, "No confirmed suspended answer", now);
          return;
        }
        // The Worker reattached the old question. Keep the new version
        // dispatched but unaccepted until the reserved append is processed.
        this.store.updateAttempt(att.attemptId, { status: "RUNNING", lastHeartbeatAt: now, updatedAt: now });
        this.store.updateTask(owner.taskId, { status: "RUNNING", updatedAt: now });
        return;
      }
      const waiting = owner.pendingInputRequestJson && confirmedWait(this.store, this.returnHost, owner, att);
      if (!msg.found || ((owner.pendingInputRequestJson || msg.state === "waiting") &&
          (!waiting || msg.state !== "waiting" || msg.executionHandle !== att.executionHandle ||
           msg.inputVersion !== owner.inputVersion || msg.lastCheckpointId !== waiting.requestId))) {
        const missing = connection && this.missingFences.get(connection)?.get(att.attemptId);
        if (!msg.found && missing && missing.query.messageId === msg.inReplyTo &&
            this.activeConnections.get(att.workerId) === connection && att.status === "NEEDS_RECONCILE" &&
            isDeepStrictEqual(missing.head, this.store.returns?.inbox?.scans?.get(att.attemptId))) {
          this.missingFences.get(connection!)!.delete(att.attemptId);
          const proof = missingProof(missing.head, att.lastCheckpointId, missing.query, msg);
          this.store.updateMessageDelivery(msg.messageId, "processed", proof, now);
          this.markAttemptUnknownTx(att, awaitingFence, now);
        } else this.markAttemptUnknownTx(att, "No confirmed Super Agent continuation", now);
        return;
      }
    }

    if (!msg.found) {
      if (this.writeLeasePacket(att) && this.store.getChildDispatchExposure(att.attemptId) === true) {
        this.markAttemptUnknownTx(att,"write-resource execution outcome remains unconfirmed",now);
        return;
      }
      // Worker reliably supports query and confirmed it does NOT have this execution.
      if (att.status === "CANCEL_REQUESTED") {
        const outboundForWorker = this.store.listPendingOutboundMessages(att.workerId);
        for (const row of outboundForWorker) {
          if (row.attemptId === att.attemptId && row.msgType === "attempt.assign") {
            this.store.updateMessageDelivery(
              row.messageId,
              "rejected",
              "superseded_by_cancel_query_not_found",
              now,
            );
          }
        }
        this.store.updateAttempt(att.attemptId, {
          status: "CANCELLED",
          updatedAt: now,
        });
        const task = this.store.getTask(att.taskId);
        if (task && task.activeAttemptId === att.attemptId) {
          this.store.deleteTaskReworkBinding(att.taskId);
          this.store.updateTask(att.taskId, {
            status: "CANCELLED",
            activeAttemptId: null,
            updatedAt: now,
          });
        }
        return;
      }
      if (
        att.status !== "DISPATCHING" &&
        att.status !== "NEEDS_RECONCILE"
      ) {
        return;
      }
      if (att.status === "DISPATCHING") {
        const pendingAssign = this.store
          .listPendingOutboundMessages(att.workerId)
          .find(
            (m) =>
              m.attemptId === att.attemptId &&
              m.msgType === "attempt.assign" &&
              m.deliveryState === "pending",
          );
        if (pendingAssign && this.store.getChildDispatchExposure(att.attemptId) !== true) {
          // Assignment hasn't even been sent to worker yet; do not race-fail it
          return;
        }
      }

      // Supersede any pending/sent outbound attempt.assign for att so it can never launch later
      const outboundForWorker = this.store.listPendingOutboundMessages(
        att.workerId,
      );
      for (const row of outboundForWorker) {
        if (row.attemptId === att.attemptId && row.msgType === "attempt.assign") {
          this.store.updateMessageDelivery(
            row.messageId,
            "rejected",
            "superseded_by_reconcile_not_found",
            now,
          );
        }
      }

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
      return;
    }

    // A leased exact pending query may establish the original execution
    // handle when acceptance was lost. Never use unsolicited inventory.
    if (this.writeLeasePacket(att) && !att.executionHandle) {
      this.store.updateAttempt(att.attemptId,{executionHandle:msg.executionHandle!,acceptedInputVersion:att.dispatchedInputVersion,updatedAt:now});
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
      case "running": {
        const nextAttemptStatus =
          att.status === "CANCEL_REQUESTED" ? "CANCEL_REQUESTED" : "RUNNING";
        this.store.updateAttempt(att.attemptId, {
          status: nextAttemptStatus,
          executionHandle: handle,
          lastCheckpointId: checkpoint,
          acceptedInputVersion: acceptedVer,
          lastHeartbeatAt: now,
          updatedAt: now,
        });
        if (att.status !== "CANCEL_REQUESTED") {
          this.store.updateTask(att.taskId, {
            status: "RUNNING",
            updatedAt: now,
          });
        }
        break;
      }
      case "waiting": {
        const nextAttemptStatus =
          att.status === "CANCEL_REQUESTED" ? "CANCEL_REQUESTED" : "WAITING_INPUT";
        this.store.updateAttempt(att.attemptId, {
          status: nextAttemptStatus,
          executionHandle: handle,
          lastCheckpointId: checkpoint,
          lastHeartbeatAt: now,
          updatedAt: now,
        });
        if (att.status !== "CANCEL_REQUESTED") {
          this.store.updateTask(att.taskId, {
            status: "WAITING_INPUT",
            updatedAt: now,
          });
          if (durable && owner.pendingInputRequestJson && att.status === "NEEDS_RECONCILE" &&
              connection && this.activeConnections.get(att.workerId) === connection) {
            const worker = this.store.getWorker(att.workerId);
            if (worker?.online && worker.runtime === "axon.super-agent" && this.workerMatchesTaskRequirements(worker, owner))
              return true;
          }
        }
        break;
      }
      case "cancelled":
        this.store.updateAttempt(att.attemptId, {
          status: "CANCELLED",
          executionHandle: handle,
          updatedAt: now,
        });
        this.store.deleteTaskReworkBinding(att.taskId);
        this.store.updateTask(att.taskId, {
          status: "CANCELLED",
          activeAttemptId: null,
          updatedAt: now,
        });
        break;
      case "failed": {
        const error = "reconcile query reported failed";
        const marker = msg.decodeFailureReceipt;
        if (marker && handle === att.executionHandle &&
            (msg.inputVersion === undefined || msg.inputVersion === marker.inputVersion)) {
          const query = safeParseJson<AttemptQueryMessage | null>(this.store.getMessage(msg.inReplyTo)?.payloadJson, null);
          if (query && (query.executionHandle === undefined || query.executionHandle === att.executionHandle)) {
            this.recordDecodeFailureTx(att, marker, msg.messageId, error, now);
          }
        }
        this.store.updateAttempt(att.attemptId, {
          status: "FAILED",
          executionHandle: handle,
          error,
          updatedAt: now,
        });
        this.store.updateTask(att.taskId, {
          status: "FAILED",
          activeAttemptId: null,
          updatedAt: now,
        });
        break;
      }
      case "unknown":
        this.markAttemptUnknownTx(
          att,
          "worker reported execution state unknown",
          now,
        );
        break;
      case "completed":
        if (this.writeLeasePacket(att)) {
          this.markAttemptUnknownTx(att,"write-resource completion requires original terminal result",now);
          break;
        }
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
    const scoped = this.store.scopedInputs?.byOutbound(outbound.messageId);
    if (scoped) {
      this.applyScopedInputAckTx(scoped,outbound,workerId,msg,now);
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

  private handleAttemptResult(
    workerId: string,
    msg: AttemptResultMessage,
    now: string, registeredConnection?:object,
  ): Promise<RouterMessageAck> {
    const { inputVersion, conclusion, evidence, artifacts, unresolved, metadata, capabilityGrantUses } = msg;
    return this.handleWorkerResult(workerId, msg, { inputVersion, conclusion, evidence, artifacts, unresolved, metadata, ...(capabilityGrantUses ? {capabilityGrantUses} : {}) }, now,registeredConnection);
  }

  private handleQueryResponseWithResult(
    workerId: string,
    msg: AttemptQueryResponseMessage,
    now: string, registeredConnection?:object,
  ): Promise<RouterMessageAck> {
    return this.handleWorkerResult(workerId, msg, msg.result!, now,registeredConnection);
  }

  private classifyByResultIdentityTx(
    workerId: string,
    task: TaskRecord,
    att: AttemptRecord,
    canonicalResultId: string | undefined,
    payload: AttemptResultPayload,
    isQueryResponse: boolean,
  ): { stage: "duplicate" | "rejected"; detail: string } | null {
    if (!canonicalResultId) return null;
    const normalized = JSON.parse(JSON.stringify(payload)) as AttemptResultPayload;
    const direct = this.store.getMessage(canonicalResultId);
    if (
      isQueryResponse &&
      direct &&
      (direct.direction !== "inbound" ||
        direct.msgType !== "attempt.result" ||
        direct.workerId !== workerId ||
        direct.attemptId !== att.attemptId)
    ) {
      return {
        stage: "rejected",
        detail: "resultMessageId does not identify an attempt.result for this attempt",
      };
    }
    if (
      direct &&
      direct.direction === "inbound" &&
      direct.workerId === workerId &&
      direct.attemptId === att.attemptId &&
      direct.msgType === "attempt.result"
    ) {
      if (direct.deliveryState === "processed") {
        const parsed = safeParseJson<AttemptResultMessage | null>(direct.payloadJson, null);
        if (parsed) {
          const recordedPayload = JSON.parse(
            JSON.stringify({
              inputVersion: parsed.inputVersion,
              conclusion: parsed.conclusion,
              evidence: parsed.evidence,
              artifacts: parsed.artifacts,
              unresolved: parsed.unresolved,
              metadata: parsed.metadata,
              capabilityGrantUses:parsed.capabilityGrantUses,
            }),
          ) as AttemptResultPayload;
          return isDeepStrictEqual(recordedPayload, normalized)
            ? { stage: "duplicate", detail: "result already recorded for this attempt" }
            : { stage: "rejected", detail: "conflicting result for an existing resultMessageId" };
        }
      } else if (
        direct.deliveryState === "rejected" &&
        direct.detail === confirmedFailedAttemptDetail
      ) {
        return { stage: "rejected", detail: confirmedFailedAttemptDetail };
      }
    }

    for (const row of this.store.listMessagesByTask(task.taskId)) {
      if (
        row.direction !== "inbound" ||
        row.workerId !== workerId ||
        row.attemptId !== att.attemptId ||
        row.msgType !== "attempt.query_response"
      ) {
        continue;
      }
      const parsed = safeParseJson<AttemptQueryResponseMessage | null>(row.payloadJson, null);
      if (parsed?.resultMessageId !== canonicalResultId) continue;
      if (row.deliveryState === "processed" && parsed.result) {
        const recordedPayload = JSON.parse(JSON.stringify(parsed.result)) as AttemptResultPayload;
        return isDeepStrictEqual(recordedPayload, normalized)
          ? { stage: "duplicate", detail: "result already recorded for this attempt" }
          : { stage: "rejected", detail: "conflicting result for an existing resultMessageId" };
      }
      if (row.deliveryState === "rejected" && row.detail === confirmedFailedAttemptDetail) {
        return { stage: "rejected", detail: confirmedFailedAttemptDetail };
      }
    }
    return null;
  }

  private classifyStoredResult(
    task: TaskRecord,
    attempt: AttemptRecord,
    payload: AttemptResultPayload,
  ): { stage: "duplicate" | "rejected"; detail: string } | null {
    if (this.store.getDeliveredResultRecovery?.(attempt.attemptId)?.binding.nativeReason) return {stage:"rejected",detail:"native result requires protected recovery"};
    const failed = attempt.status === "FAILED";
    if (attempt.resultJson === null) return failed ? { stage: "rejected", detail: confirmedFailedAttemptDetail } : null;
    const saved = safeParseJson<AttemptResultPayload | null>(attempt.resultJson, null);
    const normalized = JSON.parse(JSON.stringify(payload)) as AttemptResultPayload;
    if (saved && isDeepStrictEqual(saved, normalized)) {
      return { stage: "duplicate", detail: "result already recorded for this attempt" };
    }
    if (failed) return { stage: "rejected", detail: confirmedFailedAttemptDetail };
    // An older, stale report must not preclude first receipt of the current result
    // if the same attempt is still live and owns the newer input.
    if (saved && task.activeAttemptId === attempt.attemptId &&
        ["DISPATCHING", "RUNNING", "WAITING_INPUT", "NEEDS_RECONCILE", "UNKNOWN"].includes(attempt.status) &&
        saved.inputVersion < payload.inputVersion && payload.inputVersion === task.inputVersion &&
        safeParseJson<VerificationDecision | null>(attempt.verificationJson, null)?.status === "stale") {
      return null;
    }
    return { stage: "rejected", detail: "conflicting result for an attempt with an existing result" };
  }

  private async handleWorkerResult(
    workerId: string,
    msg: AttemptResultMessage | AttemptQueryResponseMessage,
    payload: AttemptResultPayload,
    now: string, registeredConnection?:object,
  ): Promise<RouterMessageAck> {
    const ack = (stage: RouterMessageAck["stage"], detail?: string): RouterMessageAck => ({
      messageId: newId("msg"), timestamp: now, type: "message.ack",
      targetMessageId: msg.messageId, stage, ...(detail ? { detail } : {}),
    });
    const query = msg.type === "attempt.query_response" ? msg : null;
    const canonicalResultId = query ? query.resultMessageId : msg.messageId;
    const settleQueryTx = () => {
      if (!query) return;
      const row = this.store.getMessage(query.inReplyTo);
      if (row?.direction !== "outbound" || row.msgType !== "attempt.query" ||
          row.workerId !== workerId || row.attemptId !== msg.attemptId ||
          (row.deliveryState !== "pending" && row.deliveryState !== "sent") ||
          safeParseJson<AttemptQueryMessage | null>(row.payloadJson, null)?.queryId !== query.queryId) return;
      this.store.updateMessageDelivery(query.inReplyTo, "processed", "found:completed", now);
    };
    const readResultTargetTx = () => {
      const recorded = this.store.getMessage(msg.messageId);
      if (recorded) {
        if(this.attemptGrantPacket(this.store.getAttempt(msg.attemptId)) && (recorded.direction!=="inbound" ||
            recorded.workerId!==workerId || recorded.deliveryState==="rejected" ||
            !isDeepStrictEqual(safeParseJson(recorded.payloadJson,null),msg)))
          return {ack:ack("rejected","conflicting grant result replay")};
        // A rejected late report stays rejected on exact-message replay. Successful replay is unchanged.
        if (recorded.direction === "inbound" && recorded.workerId === workerId &&
            recorded.attemptId === msg.attemptId && recorded.msgType === msg.type &&
            recorded.deliveryState === "rejected" && recorded.detail === confirmedFailedAttemptDetail) {
          return { ack: ack("rejected", recorded.detail) };
        }
        return { ack: ack("duplicate") };
      }
      const att = this.store.getAttempt(msg.attemptId);
      const task = att ? this.store.getTask(att.taskId) : undefined;
      if (!att || !task || att.workerId !== workerId ||
          (msg.type === "attempt.result" && msg.taskId !== att.taskId)) {
        const detail = query ? "invalid attempt ownership"
          : !att ? "attempt not found"
          : att.workerId !== workerId ? "attempt belongs to another worker" : "invalid attempt ownership";
        this.insertInboundMessageTx(workerId, att?.taskId ?? (msg.type === "attempt.result" ? msg.taskId : null),
          msg.attemptId, msg, "rejected", detail, now);
        return { ack: ack("rejected", detail) };
      }

      if(this.attemptGrantPacket(att) && (!registeredConnection || !this.isGrantConnectionActive(workerId,registeredConnection))){
        throw new RouterResultVerificationUnavailableError();
      }
      if (privateTask(att.taskId) && this.store.returns?.inbox?.controls?.withdrawn(att.taskId)) {
        const detail = "private assignment withdrawn";
        this.insertInboundMessageTx(workerId, att.taskId, att.attemptId, msg, "rejected", detail, now);
        return { ack: ack("rejected", detail) };
      }
      if (this.ownerReworkUnexposed(att)) return { ack: ack("rejected", "owner rework was not handed off") };
      if (this.store.scopedInputs?.quarantined(att.attemptId)) {
        return {ack:ack("rejected","scoped input outcome is unconfirmed; exact accepted input or explicit reconciliation required")};
      }
      if (payload.inputVersion > task.inputVersion && this.store.scopedInputs?.proposedVersion(att.attemptId,payload.inputVersion)) {
        return {ack:ack("rejected","scoped input version has not been accepted")};
      }

      const alreadyRecorded =
        this.classifyByResultIdentityTx(
          workerId,
          task,
          att,
          canonicalResultId,
          payload,
          !!query,
        ) ?? this.classifyStoredResult(task, att, payload);
      if (alreadyRecorded) {
        this.insertInboundMessageTx(workerId, task.taskId, att.attemptId, msg, alreadyRecorded.stage, alreadyRecorded.detail, now);
        if (alreadyRecorded.stage === "duplicate" && query?.querySupported && query.found) settleQueryTx();
        if (query && alreadyRecorded.detail === confirmedFailedAttemptDetail) this.closeAttemptQueryTx(workerId, query, confirmedFailedAttemptDetail, now);
        return { ack: ack(alreadyRecorded.stage, alreadyRecorded.detail) };
      }
      // Bind both sides of async verification to the last confirmed scan.
      // An obsolete connection cannot submit a result for its successor.
      const reader = privateTask(task.taskId) && readerRevision(
        safeParseJson<{ agent?: { progressRevision?: string } }>(task.contextJson, {})?.agent?.progressRevision);
      if (reader || (privateTask(task.taskId) && this.store.returns?.inbox?.scans?.get(att.attemptId)?.markerId)) {
        const live = scanEvidence(this.store, this.returnHost, task, att);
        if (!live?.marker || !registeredConnection || this.activeConnections.get(workerId) !== registeredConnection ||
            this.scanWorkers.get(registeredConnection)?.agentInstanceId !== live.head.ownerId ||
            (reader && JSON.parse(live.marker.json).report !== crypto.createHash("sha256").update(payload.conclusion).digest("hex")) ||
            !isDeepStrictEqual(payload.metadata?.agentPlan, live.marker.plan)) {
          const detail = "Unconfirmed scan result";
          this.insertInboundMessageTx(workerId, task.taskId, att.attemptId, msg, "rejected", detail, now);
          return { ack: ack("rejected", detail) };
        }
      }
      // An amended Super Agent keeps the live attempt. Reject obsolete wire
      // reports both before verification and on commit, before they can spend
      // that attempt, replace artifacts or trigger a verification follow-up.
      if (payload.inputVersion !== task.inputVersion && privateTask(task.taskId) &&
          this.store.returns?.destination(task.taskId)?.agentPlugin) {
        const detail = "Report does not match the current agent input version";
        this.insertInboundMessageTx(workerId, task.taskId, att.attemptId, msg, "rejected", detail, now);
        return { ack: ack("rejected", detail) };
      }
      const grantError=this.childWriteLifecycleError(att,msg) ?? this.grantLifecycleError(att,msg) ?? this.protectedNativeLifecycleError(att,msg);
      if(grantError){
        this.insertInboundMessageTx(workerId,task.taskId,att.attemptId,msg,"rejected",grantError,now);
        return {ack:ack("rejected",grantError)};
      }
      if (query && (!this.isCurrentChildDispatchQuery(workerId, query) ||
          (this.store.getChildDispatchExposure(msg.attemptId) !== null && (!query.found || !query.querySupported)))) {
        const detail = "not a current query result";
        this.insertInboundMessageTx(workerId, task.taskId, att.attemptId, msg, "rejected", detail, now);
        return { ack: ack("rejected", detail) };
      }
      return { att, task };
    };

    // The Worker can replay a pending query response before the first async verifier
    // commits. Serialize only reports that claim the same result identity. A
    // distinct result (including a legacy query without a canonical ID) keeps
    // the existing race semantics; the transaction still rechecks durable state.
    const gateKey = JSON.stringify([workerId, msg.attemptId, canonicalResultId ?? msg.messageId]);
    const committed = await this.withWorkerResultGate(gateKey, async () => {
      const pre = this.store.transaction(readResultTargetTx);
      if (pre.ack) return { ack: pre.ack, trigger: null, schedule: false };
      // A late acknowledgement during independent verification cannot
      // retroactively authorize a repair for the submitted result.
      const inputProof = this.followUps.enabled(pre.task.taskId)
        ? this.followUps.revisions(pre.task, this.store.listAttemptsByTask(pre.task.taskId))?.proof : null;
      const ownerAuthority = this.store.goalOwners?.getBinding(pre.task.taskId)
        ? this.goalReviewAuthorityBinding(pre.task) : undefined;
      const grantSnapshot=this.grantVerificationSnapshot(pre.task,pre.att);
      const { verdict, assertBeforeDeadline, verifier } = await this.verifyWorkerResultWithinDeadline(pre.task, payload,
        grantSnapshot ? {attemptId:pre.att.attemptId,snapshot:grantSnapshot} : undefined);

      return this.store.transaction(() => {
        // Other reports, reconciliation, or operator actions may have run while the verifier awaited.
        const current = readResultTargetTx();
        if (current.ack) return { ack: current.ack, trigger: null, schedule: false };
        assertBeforeDeadline();
        const { att, task } = current;
        const followUp = this.followUps.enabled(task.taskId);
        // An already obsolete input is classified by the Router before any plugin call.
        if (followUp && verdict.status !== "stale" && (!verifier || !this.followUps.verificationBound(task))) {
          throw new RouterResultVerificationUnavailableError();
        }
        const decision=this.grantVerificationSnapshot(task,att)!==grantSnapshot
          ? {status:"needs_review" as const,summary:"Grant verification snapshot changed",reasons:["capability_grant_snapshot_changed"]}
          : this.grantResultDecision(task,att,payload,verdict,verifier);
        this.insertInboundMessageTx(workerId, task.taskId, att.attemptId, msg, "processed", null, now);
        if (query) {
          if (this.writeLeasePacket(att) && !att.executionHandle) {
            this.store.updateAttempt(att.attemptId,{executionHandle:query.executionHandle!,acceptedInputVersion:att.dispatchedInputVersion,updatedAt:now});
          }
          settleQueryTx();
          this.markOutboundAssignProcessedTx(workerId, att.attemptId, now);
        }
        const slotReleased = this.applyResultAndCheckWorkerSlotTx(task.taskId, att.attemptId, payload, decision, now);
        const deferred = this.store.goalOwners?.getBinding(task.taskId)?.deferredVerification && decision.status === "needs_review";
        this.captureDeferredGoalTx(task, att.attemptId, decision, ownerAuthority);
        const updatedTask = this.store.getTask(task.taskId)!;
        if (followUp) {
          // The verification, budget debit or handoff, and audit commit together.
          if (decision.status === "rejected" && task.status === "RUNNING" &&
              att.status === "RUNNING" && task.activeAttemptId === att.attemptId &&
              pre.task.status === "RUNNING" && pre.att.status === "RUNNING" &&
              pre.task.activeAttemptId === att.attemptId && task.inputVersion === payload.inputVersion &&
              pre.task.inputVersion === task.inputVersion && inputProof !== undefined &&
              (inputProof === null || pre.task.contextJson === task.contextJson)) {
            this.applyVerificationFollowUpTx(updatedTask, att, now, inputProof);
          }
          return { ack: ack("processed"), trigger: null, schedule: slotReleased };
        }
        const owner = this.store.goalOwners?.getBinding(task.taskId);
        const continuationSource = !owner && this.continuationConfig(task.taskId) && !this.store.getChildSlot(task.taskId)
          ? this.continuationSource(updatedTask) : null;
        const trigger = owner
          ? !deferred && ownerAuthority === this.goalReviewAuthorityBinding(updatedTask)
            ? this.enqueueGoalOwnerCaseTx(updatedTask, att.attemptId, owner, verifier, now) : null
          : updatedTask.status !== "CANCELLED" && updatedTask.status !== "COMPLETED"
          ? this.enqueueTriggerTx(
            task.taskId, "worker_result", `result_trig:${att.attemptId}:v${payload.inputVersion}`,
            payload.conclusion, {
              attemptId: att.attemptId, inputVersion: payload.inputVersion, phase: att.phase,
              verificationStatus: decision.status, unresolvedCount: payload.unresolved.length,
              ...(continuationSource ? { continuationSnapshotSha256: continuationSource.snapshotSha256 } : {}),
            }, now,
          ) : null;
        const nativeWake = deferred ? null : this.enqueueParentNativeAfterTerminalTx(task.taskId, att.attemptId);
        return { ack: ack("processed"), trigger, nativeWake, schedule: slotReleased || !!this.store.getChildSlot(task.taskId) };
      });
    });

    if (committed.ack.stage !== "processed") return committed.ack;
    if (committed.trigger) await this.evaluateAndApplyTrigger(committed.trigger);
    if ("nativeWake" in committed && committed.nativeWake) await this.evaluateGoalParentNativeReview(committed.nativeWake);
    if (committed.schedule) this.schedulePendingTasks();
    await this.flushPendingNotifications();
    return committed.ack;
  }

  private applyVerificationFollowUpTx(task: TaskRecord, attempt: AttemptRecord, now: string, inputProof: string | null) {
    const { taskId, inputVersion } = task;
    const result = this.followUps.evaluate(task);
    if (!result || result.revision.proof !== inputProof || result.attemptId !== attempt.attemptId ||
        this.store.getDecisionByActionKey(result.key)) return;
    const { choice, key, proof } = result;
    const repair = choice.action === "rework";
    const allowed = this.computeAllowedActions(task, attempt);
    if (!allowed.includes(repair ? "rework" : "notify") || (repair && !allowed.includes("dispatch_phase"))) return;
    const trigger = this.enqueueTriggerTx(taskId, "worker_result", key, null,
      { attemptId: attempt.attemptId, inputVersion, verificationStatus: "rejected" }, now, true);
    if (!trigger) return;
    const reason = repair ? "verification_rejected" : "rework_budget_exhausted";
    const receivers = repair || privateTask(taskId) ? undefined : this.plugins.listNotifiers().map(n => n.name);
    if (repair) this.queueReworkTx(task, choice.instructions, reason, now,
      { advanceInput: false, reworkInputs: result.revision.inputs, reworkPlan: result.reworkPlan });
    else this.insertNotificationTx(this.followUps.notice(task, result), now);
    this.recordDecisionAuditTx({
      actionKey: key, triggerId: trigger.triggerId, taskId, inputVersion, policyName: task.pluginName,
      triggerKind: "worker_result", proposedAction: repair ? "rework" : "notify", status: "applied",
      reason, payloadJson: JSON.stringify({ proof, receivers }), error: null,
    }, "PROCESSED", null, now);
  }

  private async withWorkerResultGate<T>(key: string, process: () => Promise<T>): Promise<T> {
    while (true) {
      const current = this.workerResultGates.get(key);
      if (!current) break;
      if (current.waiters >= maxWorkerResultWaiters) throw new RouterResultVerificationUnavailableError();
      current.waiters++;
      try {
        await current.done;
      } finally {
        current.waiters--;
      }
      // The caller should retry on a fresh transport delivery rather than starting
      // a fresh verification for every replay that was queued behind a timeout.
      if (current.retryableFailure) throw current.retryableFailure;
    }

    let release!: () => void;
    const gate: WorkerResultGate = { done: new Promise<void>((resolve) => { release = resolve; }), waiters: 0 };
    this.workerResultGates.set(key, gate);
    try {
      return await process();
    } catch (error) {
      if (error instanceof RouterResultVerificationUnavailableError) gate.retryableFailure = error;
      throw error;
    } finally {
      this.workerResultGates.delete(key);
      release();
    }
  }

  private async verifyWorkerResultWithinDeadline(task: TaskRecord, payload: AttemptResultPayload,
    grantGuard?:{attemptId:string;snapshot:string}) {
    const controller = new AbortController();
    const startedAt = performance.now();
    const assertBeforeDeadline = () => {
      if (performance.now() - startedAt >= this.workerResultVerificationTimeoutMs) {
        controller.abort();
        throw new RouterResultVerificationUnavailableError();
      }
    };
    let timeout: ReturnType<typeof setTimeout> | undefined;
    try {
      const deadline = new Promise<never>((_, reject) => {
        timeout = setTimeout(() => {
          reject(new RouterResultVerificationUnavailableError());
          controller.abort();
        }, this.workerResultVerificationTimeoutMs);
      });
      // Only the winning verdict returns to the commit path. A plugin ignoring
      // cancellation can settle late, but its verdict will never be used.
      let verifier: TrustedGoalPrincipal | undefined;
      const verdict = await Promise.race([deadline, this.evaluateVerification(task, payload, controller.signal,
        (origin) => { verifier = origin; },grantGuard)]);
      // Verifier resolution can run ahead of an overdue timer after an event-loop
      // stall. Reject by elapsed monotonic time even if the timer did not fire.
      assertBeforeDeadline();
      return { verdict, assertBeforeDeadline, verifier };
    } catch (error) {
      // A late verifier exception is also transient, not a terminal rejection.
      assertBeforeDeadline();
      throw error;
    } finally {
      if (timeout) clearTimeout(timeout);
    }
  }

  private async evaluateVerification(
    task: TaskRecord,
    result: AttemptResultPayload,
    signal?: AbortSignal,
    captureVerifier?: (origin: TrustedGoalPrincipal) => void,
    grantGuard?:{attemptId:string;snapshot:string},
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
    const owner = this.store.goalOwners?.getBinding(task.taskId);
    const registered = plugin && this.plugins.getTrustedVerifierPrincipal(plugin);
    const boundFollowUp = this.followUps.enabled(task.taskId);
    if (boundFollowUp && !this.followUps.verificationBound(task)) throw new RouterResultVerificationUnavailableError();
    if (owner && (!registered || registered.principalId !== owner.verifierPrincipalId ||
        registered.revision !== owner.verifierRevision)) {
      return { status: "needs_review", summary: "The bound trusted verifier is unavailable", reasons: ["missing_bound_goal_verifier"] };
    }
    const origin = privateTask(task.taskId) ? this.store.returns?.destination(task.taskId) : undefined;
    if (privateTask(task.taskId) && (!origin || !plugin ||
        (origin.agentPlugin && this.returnHost?.agent(origin)?.work !== plugin))) {
      throw new RouterResultVerificationUnavailableError();
    }
    const unauthorized = () => origin?.agentPlugin && !this.returnHost?.permitsAgent(task.taskId);
    const denied = { status: "rejected" as const, summary: "Report not verified", reasons: ["not_authorized"] };
    if (unauthorized()) return denied;
    if (!plugin && this.store.getChildSlot(task.taskId)) {
      return {
        status: "needs_review",
        summary: "The parent WorkPlugin verifier is unavailable",
        reasons: ["missing_child_verifier"],
      };
    }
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

    const grantAttempt=grantGuard ? this.store.getAttempt(grantGuard.attemptId) :
      task.activeAttemptId ? this.store.getAttempt(task.activeAttemptId) : undefined;
    if (grantAttempt && this.attemptGrantPacket(grantAttempt)) {
      const preflight=this.grantResultDecision(task,grantAttempt,result,{status:"verified",summary:"preflight",reasons:[]},registered);
      if (preflight.status!=="verified") return preflight;
    }
    const ctx = this.buildWorkPluginContext(task);
    if(grantGuard && (!grantAttempt || this.grantVerificationSnapshot(task,grantAttempt,ctx)!==grantGuard.snapshot))
      return {status:"needs_review",summary:"Grant verification snapshot changed before review",reasons:["capability_grant_snapshot_changed"]};
    const memory = origin?.agentPlugin && this.returnHost?.agent(origin)?.memoryBytes;
    const unavailable = { status: "needs_review" as const, summary: "Original input unavailable",
      reasons: ["original_input_unavailable"] };
    const { taskId, activeAttemptId, inputVersion } = task;
    // A missing reader yields review inside the paired plugin. Still finish
    // the normal verifier registration checks for a repair-enabled task.
    if (memory && activeAttemptId && this.returnHost!.complete(taskId, activeAttemptId, inputVersion)) {
      (ctx as VerificationContext)[verificationReader] = async revision =>
        this.returnHost!.original(taskId, activeAttemptId, inputVersion, revision);
    }
    let decision = await plugin.verifyResult(ctx, grantGuard || boundFollowUp ? structuredClone(result) : result, task.inputVersion, signal);
    if (unauthorized()) return denied;
    if (memory && (!activeAttemptId || !this.returnHost!.complete(taskId, activeAttemptId, inputVersion))) decision = unavailable;
    if (boundFollowUp && (!this.followUps.verificationBound(task) || this.plugins.getTrustedVerifierPrincipal(plugin) !== registered)) {
      throw new RouterResultVerificationUnavailableError();
    }
    if (owner && this.plugins.getTrustedVerifierPrincipal(plugin) !== registered) {
      return { status: "needs_review", summary: "The bound verification registration changed", reasons: ["stale_goal_verifier"] };
    }
    if (result.inputVersion < task.inputVersion && decision.status === "verified") {
      return {
        status: "stale",
        summary: "Stale inputVersion prevented auto-acceptance",
        reasons: ["stale_input_version"],
      };
    }
    if (registered && this.plugins.getTrustedVerifierPrincipal(plugin) === registered) captureVerifier?.(registered);
    return decision;
  }

  private applyResultAndCheckWorkerSlotTx(
    taskId: string,
    attemptId: string,
    payload: AttemptResultPayload,
    decision: VerificationDecision,
    now: string,
  ): boolean {
    // Match the capacity accounting in Store.listActiveAttemptsForWorker.
    const terminal = (status: AttemptStatus) =>
      status === "COMPLETED" || status === "FAILED" || status === "CANCELLED";
    const before = this.store.getAttempt(attemptId)!.status;
    this.applyVerifiedResultTx(taskId, attemptId, payload, decision, now);
    const after = this.store.getAttempt(attemptId)!.status;
    return !terminal(before) && terminal(after);
  }

  private recordMachineOutcomeTx(
    task: TaskRecord, attemptId: string, inputVersion: number, status: VerificationDecision["status"], now: string,
  ): string {
    const eventId = `result:${attemptId}:${status}:v${inputVersion}`;
    // An already emitted canonical outcome is not retroactively journaled after enabling capture.
    if (this.recordMachineResults && !privateTask(task.taskId) && status !== "stale" && inputVersion === task.inputVersion &&
        !this.store.getNotificationByIdempotencyKey(eventId)) {
      const taskId = task.taskId;
      // Never export the protected owner path or results within its delegated tree.
      let ancestor: string | undefined = taskId;
      const seen = new Set<string>();
      while (ancestor) {
        if (seen.has(ancestor) || this.store.goalOwners?.getBinding(ancestor)) return eventId;
        seen.add(ancestor);
        ancestor = this.store.getChildSlot(ancestor)?.parentTaskId;
      }
      this.store.machineResults!.append({ eventId, taskId, attemptId, inputVersion, verificationStatus: status, recordedAt: now });
    }
    return eventId;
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
    const protectedReview = this.store.goalOwners?.getBinding(taskId)?.deferredVerification || !!this.adoptedProtectedNative(att);

    // Re-delivery with a fresh message ID must not erase an accepted child proof.
    if (this.store.getChildSlot(taskId) &&
        (this.verifiedChildAttempt(taskId)?.attemptId === attemptId ||
          (att.status === "COMPLETED" && att.resultJson !== null &&
            att.dispatchedInputVersion === payload.inputVersion))) return;

    const childBefore = this.childLifecycle(taskId);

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
    const slot = this.store.getChildSlot(taskId);
    if (
      (slot && !this.childParentIsCurrent(slot) && task.status !== "COMPLETED") ||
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
      if (slot && !this.childParentIsCurrent(slot) &&
          task.status !== "COMPLETED" && task.activeAttemptId === attemptId) {
        this.store.updateTask(taskId, { status: "CANCELLED", activeAttemptId: null, updatedAt: now });
      }
      this.store.updateAttempt(attemptId, {
        ...(slot && !this.childParentIsCurrent(slot) && task.status !== "COMPLETED" ? { status: "COMPLETED" as const } : {}),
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
      this.isAttemptSupersededTx(task, att) ||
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

    if (this.store.getChildPlan(taskId, task.inputVersion)) {
      this.store.updateAttempt(attemptId, {
        evidenceJson: JSON.stringify(mergedEvidence), resultJson: JSON.stringify(payload),
        verificationJson: JSON.stringify({ status: "stale", summary: "Parent completion is owned by the current child plan", reasons: ["active_child_plan"] }),
        updatedAt: now,
      });
      return;
    }

    // 3. Re-check inputVersion inside transaction (guards concurrent appendUserInput during verifyResult)
    if (slot && payload.inputVersion > task.inputVersion) {
      this.insertNotificationTx({
        idempotencyKey: `result:${attemptId}:unexpected_version:v${payload.inputVersion}`,
        taskId, attemptId, kind: "stale_result", summary: "Result is not bound to the current child input",
        details: { inputVersion: payload.inputVersion, currentTaskInputVersion: task.inputVersion },
      }, now);
      return;
    }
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
            ...(!protectedReview ? { unresolved: payload.unresolved } : {}),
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

    const pendingBinding = this.store.getTaskReworkBinding(taskId);
    if (pendingBinding && pendingBinding.inputVersion <= payload.inputVersion) {
      this.store.deleteTaskReworkBinding(taskId);
    }

    const nextTaskStatus =
      decision.status === "verified" ? "COMPLETED" : "VERIFYING";
    this.store.updateTask(taskId, {
      status: nextTaskStatus,
      activeAttemptId:
        task.activeAttemptId === attemptId ? null : task.activeAttemptId,
      pendingInputRequestJson: null,
      updatedAt: now,
    });

    if (childBefore) this.captureChildLifecycleTx(taskId, childBefore, now);

    const notifyKind =
      decision.status === "stale"
        ? "stale_result"
        : decision.status === "rejected"
          ? "anomaly"
          : "result_ready";

    this.insertNotificationTx(
      {
        idempotencyKey: this.recordMachineOutcomeTx(task, attemptId, payload.inputVersion, decision.status, now),
        taskId,
        attemptId,
        kind: notifyKind,
        summary: protectedReview ? "Protected goal verification updated" : decision.summary,
        details: {
          verificationStatus: decision.status,
          ...(!protectedReview ? { reasons: decision.reasons, unresolved: payload.unresolved } : {}),
          inputVersion: payload.inputVersion,
          currentTaskInputVersion: task.inputVersion,
        },
      },
      now,
    );
  }

  // ── Operator / Control Actions ─────────────────────────────────────────────

  /** Embedding only: never call with identity supplied by a request or model. */
  appendScopedGoalInput(input: ScopedGoalInput): ScopedGoalInputResult {
    if (!this.scopedGoalInput || !this.store.scopedInputs) return {status:"disabled"};
    const id = (value: unknown): value is string => typeof value === "string" &&
      value.length > 0 && value.length <= 160 && !/[\p{C}\s]/u.test(value);
    if (!input || ![input.actorId,input.conversationId,input.messageId,input.taskId,input.attemptId,input.workerId].every(id) ||
        typeof input.executionHandle !== "string" || !input.executionHandle || input.executionHandle.length > 1024 ||
        !id(input.expiresAt) || !Number.isFinite(Date.parse(input.expiresAt)) ||
        (input.child !== undefined && (!input.child || !id(input.child.parentTaskId) || !id(input.child.childKey) ||
          !Number.isSafeInteger(input.child.parentInputVersion) || input.child.parentInputVersion < 1)) ||
        !Number.isSafeInteger(input.expectedVersion) || input.expectedVersion < 1 || typeof input.content !== "string" ||
        !input.content.trim() || input.content.length > 4000 || !input.action ||
        (input.action.kind !== "revision" && (input.action.kind !== "clarification" || !id(input.action.requestId) ||
          !id(input.action.requestedAt) || !id(input.action.requestMessageId) || !Number.isFinite(Date.parse(input.action.requestedAt))))) return {status:"invalid"};

    const authority = Object.freeze({
      actorId:input.actorId, conversationId:input.conversationId, taskId:input.taskId,
      expectedVersion:input.expectedVersion, attemptId:input.attemptId, workerId:input.workerId,
      executionHandle:input.executionHandle, expiresAt:new Date(input.expiresAt).toISOString(),
      ...(input.child ? {child:Object.freeze({parentTaskId:input.child.parentTaskId,
        parentInputVersion:input.child.parentInputVersion,childKey:input.child.childKey})} : {}),
      action:Object.freeze(input.action.kind === "revision" ? {kind:"revision" as const} :
        {kind:"clarification" as const,requestId:input.action.requestId,requestedAt:input.action.requestedAt,requestMessageId:input.action.requestMessageId}),
    });
    const hash = (value: unknown) => crypto.createHash("sha256").update(JSON.stringify(value)).digest("hex");
    const key = hash(["axon.scoped_input.v1",authority.actorId,authority.conversationId,input.messageId]);
    const content = input.content.replace(/\r\n?/g, "\n").normalize("NFC").trim();
    if (content.length > 4000) return {status:"invalid"};
    const fingerprint = hash([authority,content]);
    const store = this.store.scopedInputs;
    let pending: AttemptAppendInputMessage | null = null;
    const result = this.store.transaction((): ScopedGoalInputResult => {
      if (!this.scopedInputAllowed(authority)) return {status:"denied"};
      const previous = store.byId(key);
      if (previous) return previous.fingerprint === fingerprint
        ? this.scopedInputOutcome(previous, true) : {status:"conflict"};
      const expiry = Date.parse(authority.expiresAt), nowMs = this.nowFn().getTime();
      if (expiry <= nowMs || expiry - nowMs > 300_000) return {status:"stale"};
      if (store.count() >= 100_000) return {status:"capacity"};
      const task = this.store.getTask(authority.taskId), attempt = this.store.getAttempt(authority.attemptId);
      const question = safeParseJson<PendingInputRequest | null>(task?.pendingInputRequestJson ?? null, null);
      const action = authority.action;
      if (!task || !attempt || task.activeAttemptId !== attempt.attemptId || attempt.taskId !== task.taskId ||
          task.inputVersion !== authority.expectedVersion || attempt.workerId !== authority.workerId ||
          attempt.executionHandle !== authority.executionHandle || attempt.phase !== task.phase ||
          attempt.dispatchedInputVersion !== task.inputVersion || attempt.acceptedInputVersion !== task.inputVersion ||
          !this.scopedInputChildCurrent(authority,task)) return {status:"stale"};
      if (action.kind === "clarification" ?
          task.status !== "WAITING_INPUT" || attempt.status !== "WAITING_INPUT" ||
          question?.kind !== "clarification" || question.attemptId !== attempt.attemptId ||
          question.requestId !== action.requestId || question.requestedAt !== action.requestedAt ||
          question.requestMessageId !== action.requestMessageId :
          task.status !== "RUNNING" || attempt.status !== "RUNNING" || !!question ||
          task.inputVersion >= Number.MAX_SAFE_INTEGER) return {status:"stale"};

      if (store.quarantined(attempt.attemptId)) return {status:"conflict"};
      for (const queued of store.activeForAttempt(attempt.attemptId)) {
        if (this.scopedInputCurrent(queued)) return {status:"conflict"};
        this.retireScopedInput(queued);
      }
      const worker = this.store.getWorker(attempt.workerId);
      const caps = safeParseJson<WorkerCapabilities | null>(worker?.capabilitiesJson ?? null, null);
      const record: ScopedInputReceipt = {id:key,fingerprint,authority,outboundId:null,version:task.inputVersion,content:null};
      if (caps?.supportsAppendInput === true) {
        record.version += Number(action.kind === "revision");
        const now = this.nowIso();
        const outbound: AttemptAppendInputMessage = {
          type:"attempt.append_input",messageId:newId("msg"),timestamp:now,taskId:task.taskId,attemptId:attempt.attemptId,
          inputVersion:record.version,content:"",substantive:action.kind === "revision",
          ...(action.kind === "clarification" ? {inReplyToRequestId:action.requestId} : {}),
        };
        // Ordinary task/message inspectors never see scoped text. Only eligible Worker egress hydrates it.
        this.insertOutboundMessageTx(attempt.workerId,task.taskId,attempt.attemptId,outbound,"pending",now);
        record.outboundId = outbound.messageId;
        record.content = content;
        pending = outbound;
      }
      store.insert(record);
      return this.scopedInputOutcome(record,false);
    });
    if (pending && result.status === "recorded" && this.trySendOutbound(authority.workerId,pending)) {
      return {...result,stage:"sent"};
    }
    return result;
  }

  readScopedGoalInputReceipt(actorId: string, conversationId: string, receiptId: string): ScopedGoalInputResult {
    if (!this.scopedGoalInput || !this.store.scopedInputs) return {status:"disabled"};
    if (typeof receiptId !== "string" || !/^[a-f0-9]{64}(?![\s\S])/.test(receiptId)) return {status:"denied"};
    return this.store.transaction(() => {
      const receipt = this.store.scopedInputs!.byId(receiptId);
      if (!receipt || receipt.authority.actorId !== actorId || receipt.authority.conversationId !== conversationId ||
          !this.scopedInputAllowed(receipt.authority)) return {status:"denied"};
      return this.scopedInputOutcome(receipt, false);
    });
  }

  private scopedInputAllowed(authority: ScopedGoalInputAuthority): boolean {
    try {
      const decision: unknown = this.scopedGoalInput?.authorize(authority);
      if (decision instanceof Promise) void decision.catch(() => undefined);
      return decision === true;
    } catch { return false; }
  }

  private scopedInputOutcome(receipt: ScopedInputReceipt, duplicate: boolean): ScopedGoalInputResult {
    const outbound = receipt.outboundId ? this.store.getMessage(receipt.outboundId) : undefined;
    const stage = !receipt.outboundId ? "unsupported" : !outbound ||
      outbound.detail === "scoped_input_retired" || outbound.deliveryState === "duplicate" ? "retired" : outbound.deliveryState;
    return {status:"recorded",receiptId:receipt.id,inputVersion:receipt.version,stage,duplicate};
  }

  private scopedInputChildCurrent(binding: ScopedGoalInputAuthority, task: TaskRecord): boolean {
    if(this.attemptGrantPacket(this.store.getAttempt(binding.attemptId)) || this.writeLeasePacket(this.store.getAttempt(binding.attemptId)))return false;
    if (this.isPlanningNode(task.taskId) || this.store.getChildPlan(task.taskId,task.inputVersion)) return false;
    const slot = this.store.getChildSlot(task.taskId);
    if (!slot) return binding.child === undefined;
    const child = binding.child;
    if (!child || binding.action.kind !== "clarification" || child.parentTaskId !== slot.parentTaskId ||
        child.parentInputVersion !== slot.parentInputVersion || child.childKey !== slot.childKey ||
        this.store.getChildDispatchExposure(binding.attemptId) === false ||
        !this.store.getChildPlan(slot.parentTaskId,slot.parentInputVersion)) return false;
    try { return this.childParentIsCurrent(slot) && this.childBlockers(task,slot).length === 0; }
    catch { return false; }
  }

  private scopedInputCurrent(receipt: ScopedInputReceipt, reconciling = false): boolean {
    const binding = receipt.authority;
    const task = this.store.getTask(binding.taskId), attempt = this.store.getAttempt(binding.attemptId);
    const question = safeParseJson<PendingInputRequest | null>(task?.pendingInputRequestJson ?? null,null);
    const caps = safeParseJson<WorkerCapabilities | null>(this.store.getWorker(binding.workerId)?.capabilitiesJson ?? null,null);
    if (Date.parse(binding.expiresAt) <= this.nowFn().getTime() || !this.scopedInputAllowed(binding) ||
        receipt.content === null || !task || !attempt || task.activeAttemptId !== binding.attemptId ||
        task.inputVersion !== binding.expectedVersion || attempt.taskId !== task.taskId || attempt.workerId !== binding.workerId ||
        attempt.executionHandle !== binding.executionHandle || attempt.phase !== task.phase ||
        attempt.dispatchedInputVersion !== task.inputVersion || attempt.acceptedInputVersion !== task.inputVersion ||
        caps?.supportsAppendInput !== true || !this.scopedInputChildCurrent(binding,task)) return false;
    const action = binding.action;
    const matchesState = (state: "RUNNING"|"WAITING_INPUT") => reconciling
      ? task.status === "NEEDS_RECONCILE" && attempt.status === "NEEDS_RECONCILE"
      : task.status === state && attempt.status === state;
    return action.kind === "revision" ? matchesState("RUNNING") && !question :
      matchesState("WAITING_INPUT") && question?.kind === "clarification" &&
      question.attemptId === attempt.attemptId && question.requestId === action.requestId &&
      question.requestedAt === action.requestedAt && question.requestMessageId === action.requestMessageId;
  }

  private retireScopedInput(receipt: ScopedInputReceipt): void {
    if (receipt.outboundId) this.store.updateMessageDelivery(receipt.outboundId,"rejected","scoped_input_retired",this.nowIso());
    this.store.scopedInputs!.redact(receipt);
  }

  private scopedInputMayExpose(messageId: string, workerId: string): boolean {
    const receipt = this.store.scopedInputs?.byOutbound(messageId);
    if (!receipt) return true;
    const row = this.store.getMessage(messageId);
    if (!row || workerId !== receipt.authority.workerId ||
        (row.deliveryState !== "pending" && row.deliveryState !== "sent")) return false;
    if (this.scopedInputCurrent(receipt)) return true;
    if (this.scopedInputCurrent(receipt,true)) return false;
    this.retireScopedInput(receipt);
    return false;
  }

  private scopedInputEnvelope(msg: AttemptAppendInputMessage, workerId: string):
    AttemptAppendInputMessage | null {
    if (!this.scopedInputMayExpose(msg.messageId,workerId)) return null;
    const receipt = this.store.scopedInputs?.byOutbound(msg.messageId);
    if (!receipt) return msg;
    // Exposure is monotone; a different Router may already be handing off this exact message.
    this.store.scopedInputs!.markExposed(receipt.id);
    return {...msg,content:receipt.content!};
  }

  private applyScopedInputAckTx(receipt: ScopedInputReceipt, row: MessageRecord, workerId: string,
    msg: WorkerMessageAck, now: string): void {
    if (row.msgType !== "attempt.append_input" || row.direction !== "outbound" ||
        receipt.authority.workerId !== workerId || msg.attemptId !== receipt.authority.attemptId ||
        msg.inputVersion !== receipt.version || !["sent","received","submitted"].includes(row.deliveryState) ||
        (row.deliveryState === "submitted" && msg.stage === "received")) return;
    if (receipt.content === null) {
      // An accepted submitted acknowledgment can later be upgraded, but cannot reapply state.
      if (row.deliveryState === "submitted" && msg.stage === "processed") this.store.updateMessageDelivery(row.messageId,"processed",null,now);
      return;
    }
    if (!this.scopedInputCurrent(receipt)) { this.retireScopedInput(receipt); return; }
    this.store.updateMessageDelivery(row.messageId,msg.stage,null,now);
    const caps = safeParseJson<WorkerCapabilities | null>(this.store.getWorker(workerId)?.capabilitiesJson ?? null,null);
    if (msg.stage === "processed" || (msg.stage === "submitted" && caps?.inputAckGranularity === "submitted")) {
      const {taskId,attemptId} = receipt.authority;
      // Never copy scoped text into ordinary task context or future assignments.
      this.store.updateTask(taskId,{inputVersion:receipt.version,pendingInputRequestJson:null,status:"RUNNING",updatedAt:now});
      this.store.updateAttempt(attemptId,{status:"RUNNING",dispatchedInputVersion:receipt.version,
        acceptedInputVersion:receipt.version,updatedAt:now});
      this.store.scopedInputs!.redact(receipt,true);
    } else if (msg.stage === "rejected" || msg.stage === "unsupported") {
      this.store.scopedInputs!.redact(receipt);
    }
  }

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
      this.assertNotClosedEventTriageTask(taskId);

      if (privateTask(taskId) && this.store.returns?.destination(taskId)?.agentPlugin) {
        throw new RouterConflictError("Use the original authenticated agent channel");
      }
      if (this.attemptGrantPacket(task.activeAttemptId ? this.store.getAttempt(task.activeAttemptId) : undefined))
        throw new RouterConflictError("cannot change input of active grant-bearing attempt");
      if (this.nativeReviewPending(task) && !req.substantive) throw new RouterConflictError("native result requires protected recovery");
      const slot = this.store.getChildSlot(taskId);
      const childBefore = slot ? this.childLifecycle(taskId) : null;
      if (slot && this.isPlanningNode(taskId)) {
        // Revising a planning node bumps its input version: its old subtree
        // generation inactivates and dependencies bound to it stay blocked.
        if (!this.childParentIsCurrent(slot) || task.status === "COMPLETED" || task.activeAttemptId) {
          throw new RouterConflictError("planning node is not revisable in its current state");
        }
      } else if (slot) {
        const pending = safeParseJson<PendingInputRequest | null>(task.pendingInputRequestJson, null);
        if (!this.childParentIsCurrent(slot) || req.substantive || !req.replyToRequestId ||
            pending?.kind !== "clarification" || pending.requestId !== req.replyToRequestId ||
            pending.attemptId !== task.activeAttemptId || task.status !== "WAITING_INPUT") {
          throw new RouterConflictError("only a non-substantive reply to the current child clarification is allowed");
        }
      }
      if (this.store.getChildPlan(taskId, task.inputVersion) && task.status === "CANCELLED") {
        throw new RouterConflictError("cannot revise a cancelled parent");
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

      const isBlockedReopen =
        req.substantive &&
        task.status === "WAITING_INPUT" &&
        task.activeAttemptId === null &&
        contextObj.dispatchBlocked === true;

      this.store.updateTask(taskId, {
        inputVersion: nextVersion,
        status: isBlockedReopen || (req.substantive && this.isPlanningNode(taskId)) ? "OPEN" : task.status,
        contextJson: JSON.stringify({
          ...contextObj,
          ...(isBlockedReopen ? { dispatchBlocked: false } : {}),
          userInputs,
        }),
        pendingInputRequestJson:
          shouldClearPending || isBlockedReopen
            ? null
            : task.pendingInputRequestJson,
        updatedAt: now,
      });

      const updatedTask = this.store.getTask(taskId)!;
      const prepared = this.prepareOutboundInputForActiveAttempt(
        updatedTask,
        nextVersion,
        req.content,
        req.substantive,
        req.replyToRequestId,
        now,
      );
      if (slot && !this.isPlanningNode(taskId) && !prepared.outbound) {
        throw new RouterConflictError("the current Worker attempt cannot accept the clarification");
      }
      if (childBefore) this.captureChildLifecycleTx(taskId, childBefore, now);
      const trigger =
        !prepared.outbound && updatedTask.status !== "CANCELLED"
          ? this.enqueueTriggerTx(
              taskId,
              "user_directive",
              null,
              req.content,
              {
                kind: "append_input",
                content: req.content,
                substantive: req.substantive,
                inputVersion: nextVersion,
                replyToRequestId: req.replyToRequestId,
              },
              now,
            )
          : null;
      return {
        ...prepared,
        trigger,
        shouldSchedule: isBlockedReopen && !prepared.outbound,
      };
    });

    if (txOut.outbound && txOut.workerId) {
      const sent = this.trySendOutbound(txOut.workerId, txOut.outbound);
      if (this.store.getChildSlot(taskId)) await this.flushPendingNotifications();
      return {
        taskId,
        inputVersion: txOut.inputVersion,
        delivered: true,
        stage: sent ? "sent" : "pending",
        messageId: txOut.outbound.messageId,
      };
    }

    if (txOut.trigger) {
      await this.evaluateAndApplyTrigger(txOut.trigger);
      await this.flushPendingNotifications();
    } else if (txOut.shouldSchedule) {
      this.schedulePendingTasks();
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
    observationRevision?: number,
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
      ...(observationRevision !== undefined && { observationRevision }),
    };

    this.insertOutboundMessageTx(
      att.workerId,
      task.taskId,
      att.attemptId,
      outbound,
      "pending",
      now,
    );

    if (suspendedId(replyToRequestId) && privateTask(task.taskId)) {
      this.store.updateMessageDelivery(outbound.messageId, "pending", queuedAnswer, now);
    }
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

  private requestCancelTx(taskId: string, reason: string, now: string) {
    const task = this.store.getTask(taskId);
    if (!task) {
      throw new RouterNotFoundError(`task '${taskId}' not found`);
    }
    if (!task.activeAttemptId) {
      this.store.deleteTaskReworkBinding(taskId);
      this.store.updateTask(taskId, {
        status: "CANCELLED",
        updatedAt: now,
      });
      return { kind: "cancelled" as const };
    }
    const att = this.store.getAttempt(task.activeAttemptId)!;
    const wait = parked(this.store, att);
    if (wait && observationReceipt(this.store, task, att, wait)) {
      retireOffer(this.store, att, wait, now);
      this.store.updateAttempt(att.attemptId, { status: "CANCELLED", updatedAt: now });
      this.store.updateTask(taskId, { status: "CANCELLED", activeAttemptId: null, updatedAt: now });
      return { kind: "cancelled" as const };
    }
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
  }

  requestCancel(taskId: string, reason: string): CancelTaskResult {
    const now = this.nowIso();

    const txOut = this.store.transaction(() => this.requestCancelTx(taskId, reason, now));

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

  private deliveredResultTaskSnapshot(task: TaskRecord): string {
    return crypto.createHash("sha256").update(JSON.stringify([
      task.taskId, task.inputVersion, task.pluginName, task.phase, task.goal, task.authScopeJson,
      task.deliverableSpecJson, task.requiredResourcesJson, task.requiredCapabilitiesJson,
    ])).digest("hex");
  }

  private deliveredResultParent(slot: ChildSlotRecord): DeliveredResultBinding["parent"] {
    const plan = this.store.getChildPlan(slot.parentTaskId, slot.parentInputVersion);
    if (!plan) return;
    const parent = this.store.getTask(slot.parentTaskId);
    if (!parent) return;
    const control = this.store.getChildPlanControl(slot.parentTaskId, slot.parentInputVersion);
    return { taskId: slot.parentTaskId, inputVersion: slot.parentInputVersion, childKey: slot.childKey,
      planSha256: crypto.createHash("sha256").update(JSON.stringify([
        plan, control, slot, this.deliveredResultTaskSnapshot(parent),
      ])).digest("hex") };
  }

  private nativeReviewer(task:TaskRecord) {
    const plugin=this.plugins.getWorkPlugin(task.pluginName);
    return plugin && this.plugins.getTrustedNativeResultPrincipal(plugin);
  }
  private protectedNativePacket(attempt?:AttemptRecord):TaskPacket|undefined {
    const packet=attempt && safeParseJson<TaskPacket|null>(attempt.packetJson,null);
    return packet?.nativeResultProtectionSha256 ? packet : undefined;
  }

  private protectedNativeLifecycleError(attempt:AttemptRecord,msg:WorkerToRouterMessage):string|undefined {
    const packet=this.protectedNativePacket(attempt);
    if(!packet)return;
    if(msg.type==="attempt.accept"){
      const row=this.store.getMessage(msg.inReplyTo);
      const assign=row && safeParseJson<AttemptAssignMessage|null>(row.payloadJson,null);
      if(row?.direction!=="outbound" || row.msgType!=="attempt.assign" || row.workerId!==attempt.workerId ||
          row.attemptId!==attempt.attemptId || row.taskId!==attempt.taskId || !isDeepStrictEqual(assign?.packet,packet) ||
          !["pending","sent"].includes(row.deliveryState) || msg.taskId!==attempt.taskId ||
          this.store.getChildDispatchExposure(attempt.attemptId)!==true ||
          this.store.getTask(attempt.taskId)?.activeAttemptId!==attempt.attemptId ||
          !["DISPATCHING","NEEDS_RECONCILE"].includes(attempt.status) ||
          attempt.acceptedInputVersion!==0 || attempt.executionHandle!==null)
        return "protected native acceptance must bind the original assignment";
    }
    if(msg.type==="attempt.status" && msg.executionHandle!==undefined && msg.executionHandle!==attempt.executionHandle)
      return "protected native execution handle is immutable";
    if(msg.type==="attempt.query_response" && msg.found &&
        (msg.executionHandle!==attempt.executionHandle || msg.inputVersion!==packet.inputVersion))
      return "protected native query must bind the original execution";
    return;
  }

  private protectedNativeAcceptance(attempt:AttemptRecord,packet:TaskPacket):boolean {
    if(this.store.getChildDispatchExposure(attempt.attemptId)!==true || !attempt.executionHandle)return false;
    const messages=this.store.listMessagesByTask(attempt.taskId).filter(m=>m.attemptId===attempt.attemptId);
    const accepts=messages.filter(m=>m.direction==="inbound" && m.msgType==="attempt.accept" &&
      m.workerId===attempt.workerId && m.deliveryState==="processed");
    if(accepts.length!==1)return false;
    const accept=safeParseJson<AttemptAcceptMessage|null>(accepts[0].payloadJson,null);
    const assign=accept && this.store.getMessage(accept.inReplyTo);
    return !!accept?.accepted && accept.taskId===attempt.taskId && accept.attemptId===attempt.attemptId &&
      accept.executionHandle===attempt.executionHandle && assign?.direction==="outbound" && assign.msgType==="attempt.assign" &&
      assign.workerId===attempt.workerId && assign.attemptId===attempt.attemptId &&
      isDeepStrictEqual(safeParseJson<AttemptAssignMessage|null>(assign.payloadJson,null)?.packet,packet);
  }

  /** The protected path pins all generations/slots/control and host bindings.
   * No counters are spent by resolving an already-executed result. */
  private nativeProtectedTree(task:TaskRecord): boolean {
    return [task.taskId,...this.childSlotChain(task.taskId).map(s=>s.parentTaskId)].some(id=>
      !!this.store.goalOwners?.getBinding(id) || !!this.continuationConfig(id) ||
      !!this.store.getTaskReworkBinding(id) || this.taskHasReworkBudget(id) ||
      this.taskReworkPolicy(id).affinity!=="none");
  }

  private nativeProtectionSnapshot(task:TaskRecord): string {
    const slots=this.childSlotChain(task.taskId);
    const nodes=[task,...slots.map(s=>this.store.getTask(s.parentTaskId))];
    return crypto.createHash("sha256").update(JSON.stringify([
      this.goalReviewAuthorityBinding(task),
      nodes.map(node=>node && [
        this.deliveredResultTaskSnapshot(node),node.title,node.contextJson,
        this.store.goalOwners?.getBinding(node.taskId),
        this.continuationConfig(node.taskId),(() => {
          const config=this.continuationConfig(node.taskId);
          const executor=config && this.plugins.getContinuationExecutor(config.policy.executor);
          return executor && this.plugins.getTrustedOwnerPrincipal(executor);
        })(),this.store.getTaskReworkPolicy(node.taskId),
        this.store.getTaskReworkBinding(node.taskId),
      ]),
      slots.map(slot=>this.deliveredResultParent(slot)),
    ])).digest("hex");
  }

  private nativeProtectedAuthorityCurrent(task:TaskRecord,workerId?:string): boolean {
    const reviewer=this.nativeReviewer(task);
    if(!reviewer || reviewer.principalId===workerId) return false;
    const nodes=[task,...this.childSlotChain(task.taskId).map(s=>this.store.getTask(s.parentTaskId))];
    const actions:DecisionActionKind[]=["dispatch_phase","reverify_result","complete_task"];
    for(const node of nodes){
      if(!node || this.capabilityRecords(node.taskId,node.inputVersion).length) return false;
      const gate=safeParseJson<TaskApprovalGate|null>(node.approvalGateJson,null);
      if(actions.some(a=>safeParseJson<DecisionActionKind[]>(node.revokedActionsJson,[]).includes(a)) ||
          (gate && actions.some(a=>gate.requiredForActions.includes(a)) &&
          !safeParseJson<string[]>(node.approvedKeysJson,[]).includes(gate.key))) return false;
      const owner=this.store.goalOwners?.getBinding(node.taskId);
      const config=this.continuationConfig(node.taskId);
      if(owner){
        const plugin=this.plugins.getWorkPlugin(node.pluginName);
        const verifier=plugin && this.plugins.getTrustedVerifierPrincipal(plugin);
        const exec=this.plugins.getContinuationExecutor(owner.executor);
        const principal=exec && this.plugins.getTrustedOwnerPrincipal(exec);
        if(!config || config.policy.executor!==owner.executor || !principal ||
            principal.principalId!==owner.principalId || principal.revision!==owner.revision ||
            verifier?.principalId!==owner.verifierPrincipalId || verifier?.revision!==owner.verifierRevision ||
            reviewer.principalId===owner.principalId || reviewer.principalId===workerId ||
            this.continuationNow(config.rootTaskId)>=Date.parse(owner.reviewBefore))return false;
      }
      if(config){
        const executor=this.plugins.getContinuationExecutor(config.policy.executor);
        if(!executor || this.continuationNow(config.rootTaskId)>=Date.parse(config.policy.decideBefore))return false;
        // For protected Goal Owner the immutable registration is pinned above.
        // Legacy continuation-only is supported only with host-trusted registration.
        const trusted=this.plugins.getTrustedOwnerPrincipal(executor);
        if(!trusted || trusted.principalId===reviewer.principalId || trusted.principalId===workerId)return false;
      }
    }
    const slot=this.store.getChildSlot(task.taskId);
    return !slot || (this.childParentIsCurrent(slot) && this.childBlockers(task,slot).length===0);
  }

  private nativeRecoveryEligible(task:TaskRecord,workerId?:string):boolean {
    const chain=this.childSlotChain(task.taskId);
    if(new Set([task.taskId,...chain.map(s=>s.parentTaskId)]).size!==chain.length+1 ||
        [task,...chain.map(s=>this.store.getTask(s.parentTaskId))].some(node=>!node || this.capabilityRecords(node.taskId,node.inputVersion).length) ||
        this.store.getAdoptedDeliveredResultRecovery?.(task.taskId,task.inputVersion)) return false;
    const slot=this.store.getChildSlot(task.taskId);
    // Native recovery is a separate specialized lifecycle. A leased write
    // must retain exact semantic terminal evidence; don't mix contracts.
    if(slot && (this.childWriteResources(slot) || !this.childParentIsCurrent(slot)))return false;
    const protectedTree=this.nativeProtectedTree(task);
    return !!this.store.insertDeliveredResultRecovery && !!this.store.getDeliveredResultRecovery &&
      !!this.store.updateDeliveredResultRecovery && !!this.store.getAdoptedDeliveredResultRecovery &&
      !!this.store.deliveredResultRecoveryTransaction &&
      !!this.nativeReviewer(task) &&
      !this.isPlanningNode(task.taskId) && !this.store.getChildPlan(task.taskId,task.inputVersion) &&
      (!protectedTree || (!!this.store.dispatchRecovery && this.nativeProtectedAuthorityCurrent(task,workerId)));
  }

  private nativeVerificationSnapshot(task:TaskRecord,attempt:AttemptRecord):string {
    return crypto.createHash("sha256").update(JSON.stringify([
      this.nativeProtectionSnapshot(task),this.buildWorkPluginContext(task,false),
      task.activeAttemptId,attempt.attemptId,attempt.workerId,attempt.executionHandle,attempt.packetJson,
      attempt.dispatchedInputVersion,attempt.acceptedInputVersion,attempt.resultJson,attempt.verificationJson,
    ])).digest("hex");
  }

  private adoptedProtectedNative(attempt:AttemptRecord|undefined):DeliveredResultRecovery|undefined {
    const record=attempt && this.store.getDeliveredResultRecovery?.(attempt.attemptId);
    return record?.nativeProtectionSha256 && record.status==="adopted" ? record : undefined;
  }

  private nativeAdoptionCurrent(task:TaskRecord,attempt:AttemptRecord,record:DeliveredResultRecovery):boolean {
    const payload=safeParseJson<AttemptResultPayload|null>(attempt.resultJson,null);
    const packet=this.protectedNativePacket(attempt);
    return !!packet && !!payload && !!record.result && !!record.verifiedResultSha256 &&
      record.binding.taskId===task.taskId && record.binding.attemptId===attempt.attemptId &&
      record.binding.workerId===attempt.workerId && record.binding.externalJobId===attempt.executionHandle &&
      record.binding.inputVersion===task.inputVersion && attempt.dispatchedInputVersion===task.inputVersion &&
      attempt.acceptedInputVersion===task.inputVersion && attempt.phase===task.phase &&
      task.status==="VERIFYING" && !task.activeAttemptId && attempt.status==="COMPLETED" &&
      this.store.listAttemptsByTask(task.taskId).at(-1)?.attemptId===attempt.attemptId &&
      !this.store.getChildPlan(task.taskId,task.inputVersion) && this.nativeProtectedAuthorityCurrent(task,attempt.workerId) &&
      this.nativeResultRecoveryConfigured && isDeepStrictEqual(record.nativeReviewer,this.nativeReviewer(task)) &&
      packet.nativeResultProtectionSha256===record.nativeProtectionSha256 && this.protectedNativeAcceptance(attempt,packet) &&
      !payload.capabilityGrantUses?.length &&
      crypto.createHash("sha256").update(canonicalResultJson(payload)).digest("hex")===record.verifiedResultSha256 &&
      (safeParseJson<{requiredEvidenceKinds?:string[]}>(task.deliverableSpecJson,{}).requiredEvidenceKinds ?? [])
        .every(kind=>payload.evidence.some(e=>e.kind===kind)) &&
      record.nativeAdoptionSnapshotSha256===this.nativeVerificationSnapshot(task,attempt);
  }

  private nativeAdoptedSourceCurrent(task:TaskRecord,attempt:AttemptRecord):boolean {
    const record=this.adoptedProtectedNative(attempt);
    return !record || this.nativeAdoptionCurrent(task,attempt,record);
  }

  private refreshNativeAdoptionSnapshotTx(task:TaskRecord,attempt:AttemptRecord):void {
    const record=this.adoptedProtectedNative(attempt);
    if(!record)return;
    record.nativeAdoptionSnapshotSha256=this.nativeVerificationSnapshot(task,attempt);
    this.store.updateDeliveredResultRecovery!(record);
  }

  private recordNativeUnresolvedTx(attempt: AttemptRecord, marker: DeliveredResultReceipt, messageId: string, now: string): boolean {
    const task = this.store.getTask(attempt.taskId);
    const packet=safeParseJson<TaskPacket|null>(attempt.packetJson,null);
    if (!task || !marker.nativeReason || !marker.nativeOperation ||
        !/^[A-Za-z0-9][A-Za-z0-9_.:-]{0,159}$/.test(marker.receiptId) ||
        !packet?.nativeResultRecovery || !packet.nativeResultReviewer ||
        packet.taskId!==task.taskId || packet.attemptId!==attempt.attemptId ||
        packet.phase!==attempt.phase || task.phase!==attempt.phase || packet.inputVersion!==marker.inputVersion ||
        packet.nativeResultReviewer.principalId===attempt.workerId || this.attemptGrantPacket(attempt) ||
        (packet.nativeResultProtectionSha256 && (!this.protectedNativeAcceptance(attempt,packet) ||
          (packet.priorAttempt && packet.priorAttempt.workerId!==attempt.workerId))) ||
        this.isAttemptSupersededTx(task,attempt) || this.store.scopedInputs?.quarantined(attempt.attemptId)) return false;
    const before = this.store.getDeliveredResultRecovery?.(attempt.attemptId);
    if (before) return false;
    const error = "Native execution ended; semantic result requires independent review";
    this.recordDecodeFailureTx(attempt, marker, messageId, error, now);
    if (!this.store.getDeliveredResultRecovery?.(attempt.attemptId)) return false;
    const beforeChild = this.store.getChildSlot(task.taskId) ? this.childLifecycle(task.taskId) : null;
    this.markOutboundAssignProcessedTx(attempt.workerId,attempt.attemptId,now);
    this.store.updateAttempt(attempt.attemptId,{status:"COMPLETED",error,updatedAt:now});
    this.store.updateTask(task.taskId,{status:"VERIFYING",activeAttemptId:null,pendingInputRequestJson:null,updatedAt:now});
    this.insertNotificationTx({idempotencyKey:`native-review:${attempt.attemptId}`,taskId:task.taskId,attemptId:attempt.attemptId,
      kind:"anomaly",summary:error},now);
    if (beforeChild) this.captureChildLifecycleTx(task.taskId,beforeChild,now);
    return true;
  }

  private nativeReceiptMatches(workerId:string,msg:AttemptStatusMessage|AttemptQueryResponseMessage):boolean {
    const record=this.store.getDeliveredResultRecovery?.(msg.attemptId), att=this.store.getAttempt(msg.attemptId);
    if (!record?.binding.nativeReason || !att || att.workerId!==workerId || (att.status!=="COMPLETED" && !(record.nativeProtectionSha256 && record.status==="stale")) ||
        msg.executionHandle!==att.executionHandle || (msg.type==="attempt.status" ?
          msg.kind!=="unresolved_result" || msg.taskId!==att.taskId : !msg.found || !msg.querySupported ||
          msg.state!=="completed" || !!msg.result || msg.inputVersion!==record.binding.inputVersion)) return false;
    const {taskId,attemptId,workerId:boundWorker,parent,...receipt}=record.binding;
    return taskId===att.taskId && attemptId===att.attemptId && boundWorker===workerId &&
      isDeepStrictEqual(receipt,msg.decodeFailureReceipt);
  }

  private nativeReviewPending(task: TaskRecord): boolean {
    const last = this.store.listAttemptsByTask(task.taskId).at(-1);
    const recovery = last && this.store.getDeliveredResultRecovery?.(last.attemptId);
    return !!recovery?.binding.nativeReason && recovery.binding.inputVersion === task.inputVersion && recovery.status !== "adopted";
  }

  private recordDecodeFailureTx(
    attempt: AttemptRecord, marker: DeliveredResultReceipt, messageId: string, error: string, now: string,
  ): void {
    const task = this.store.getTask(attempt.taskId);
    const liveStatuses = ["RUNNING", "WAITING_INPUT", "NEEDS_RECONCILE"];
    if (!this.store.insertDeliveredResultRecovery || !this.store.getDeliveredResultRecovery ||
        !this.store.updateDeliveredResultRecovery || !this.store.getAdoptedDeliveredResultRecovery ||
        !task || task.activeAttemptId !== attempt.attemptId || !liveStatuses.includes(task.status) ||
        !liveStatuses.includes(attempt.status) ||
        !attempt.executionHandle || attempt.executionHandle !== marker.externalJobId ||
        attempt.resultJson !== null || attempt.dispatchedInputVersion !== marker.inputVersion ||
        attempt.acceptedInputVersion !== marker.inputVersion || task.inputVersion !== marker.inputVersion ||
        (!marker.nativeReason && !this.plugins.getWorkPlugin(task.pluginName)?.readDeliveredResult) ||
        this.store.getDeliveredResultRecovery(attempt.attemptId)) return;
    const slot = this.store.getChildSlot(task.taskId);
    const parent = slot && this.deliveredResultParent(slot);
    if (slot && (!parent || !this.childParentIsCurrent(slot) ||
        (!marker.nativeReason || !safeParseJson<TaskPacket|null>(attempt.packetJson,null)?.nativeResultProtectionSha256) &&
        this.childStartWindowClosed(this.childPlanStartBefore(slot)))) return;
    const packet=safeParseJson<TaskPacket|null>(attempt.packetJson,null);
    const protection=marker.nativeReason && packet?.nativeResultProtectionSha256;
    const stale=!!protection && (protection!==this.nativeProtectionSnapshot(task) ||
      !this.nativeProtectedAuthorityCurrent(task,attempt.workerId) || !isDeepStrictEqual(packet?.nativeResultReviewer,this.nativeReviewer(task)));
    this.store.insertDeliveredResultRecovery({
      binding: { ...marker, taskId: task.taskId, attemptId: attempt.attemptId, workerId: attempt.workerId,
        ...(parent ? { parent } : {}) },
      taskSnapshotSha256: this.deliveredResultTaskSnapshot(task),
      ...(marker.nativeReason ? {nativeReviewer:safeParseJson<TaskPacket|null>(attempt.packetJson,null)?.nativeResultReviewer,
        nativeProtectionSha256:safeParseJson<TaskPacket|null>(attempt.packetJson,null)?.nativeResultProtectionSha256} : {}),
      originalFailure: { messageId, error, at: now },
      status: stale ? "stale" : "eligible",
      ...(stale ? {outcomeReason:"recovery_assignment_changed"} : {}),
      ...(marker.nativeReason ? {nativeNextAction:stale?"cancel_or_supersede" as const:"verify_original" as const} : {}),
    });
  }

  getDeliveredResultRecovery(taskId: string, attemptId: string): DeliveredResultRecovery {
    const record = this.store.getDeliveredResultRecovery?.(attemptId);
    if (!record || record.binding.taskId !== taskId) throw new RouterNotFoundError("no eligible delivery recovery");
    return record;
  }

  getDeliveredResultRecoveryForOperator(taskId:string,attemptId:string,operatorId:string):DeliveredResultRecovery {
    const record=this.getDeliveredResultRecovery(taskId,attemptId);
    if(record.binding.nativeReason && (record.binding.workerId===operatorId || record.request && record.request.by!==operatorId)) throw new RouterNotFoundError("no eligible delivery recovery");
    return record;
  }

  private matchDeliveredResultRecovery(record: DeliveredResultRecovery, expectedInputVersion: number) {
    const b = record.binding;
    const task = this.store.getTask(b.taskId);
    const attempt = this.store.getAttempt(b.attemptId);
    const attempts = task && this.store.listAttemptsByTask(b.taskId);
    if (this.attemptGrantPacket(attempt)) return;
    if (!task || !attempt || task.status !== (b.nativeReason ? "VERIFYING" : "FAILED") || task.activeAttemptId ||
        task.inputVersion !== expectedInputVersion || b.inputVersion !== expectedInputVersion ||
        attempt.taskId !== task.taskId || attempt.workerId !== b.workerId || attempt.status !== (b.nativeReason ? "COMPLETED" : "FAILED") ||
        attempt.executionHandle !== b.externalJobId || attempt.resultJson !== null ||
        attempt.error !== record.originalFailure.error || attempt.dispatchedInputVersion !== expectedInputVersion ||
        attempt.acceptedInputVersion !== expectedInputVersion || attempts?.at(-1)?.attemptId !== b.attemptId ||
        this.deliveredResultTaskSnapshot(task) !== record.taskSnapshotSha256) return;
    const slot = this.store.getChildSlot(task.taskId);
    if (slot ? (!b.parent || !isDeepStrictEqual(this.deliveredResultParent(slot), b.parent) ||
        !this.childParentIsCurrent(slot) || (!record.nativeProtectionSha256 && this.childStartWindowClosed(this.childPlanStartBefore(slot)))) : b.parent) return;
    if (this.store.getChildPlan(task.taskId, task.inputVersion)) return;
    const plugin = this.plugins.getWorkPlugin(task.pluginName);
    if (!plugin || !(b.nativeReason ? plugin.readNativeResult : plugin.readDeliveredResult)) return;
    if (b.nativeReason) {
      const packet=safeParseJson<TaskPacket|null>(attempt.packetJson,null);
      if (!this.nativeResultRecoveryConfigured || !this.nativeRecoveryEligible(task,attempt.workerId) ||
          !record.nativeReviewer || !isDeepStrictEqual(record.nativeReviewer,this.nativeReviewer(task)) ||
          !packet?.nativeResultRecovery || !isDeepStrictEqual(packet.nativeResultReviewer,record.nativeReviewer) ||
          packet.nativeResultProtectionSha256!==record.nativeProtectionSha256 ||
          (this.nativeProtectedTree(task) !== !!record.nativeProtectionSha256) ||
          (record.nativeProtectionSha256 && (record.nativeProtectionSha256!==this.nativeProtectionSnapshot(task) ||
            packet.taskId!==task.taskId || packet.attemptId!==attempt.attemptId || packet.phase!==task.phase ||
            packet.inputVersion!==expectedInputVersion || attempt.phase!==task.phase || !this.protectedNativeAcceptance(attempt,packet) ||
            (packet.priorAttempt && packet.priorAttempt.workerId!==attempt.workerId)))) return;
      const parent = slot && this.store.getTask(slot.parentTaskId);
      const actions: DecisionActionKind[] = ["dispatch_phase","reverify_result","complete_task"];
      for (const record of [task,...(parent ? [parent] : [])]) {
        const revoked = safeParseJson<DecisionActionKind[]>(record.revokedActionsJson, []);
        const gate = safeParseJson<TaskApprovalGate | null>(record.approvalGateJson,null);
        if (actions.some(a=>revoked.includes(a)) ||
            (gate && actions.some(a=>gate.requiredForActions.includes(a)) &&
              !safeParseJson<string[]>(record.approvedKeysJson,[]).includes(gate.key))) return;
      }
      if (slot && (!parent || this.childBlockers(task,slot).length > 0)) return;
    }
    return { task, slot, plugin };
  }

  verifyDeliveredResult(
    taskId: string, attemptId: string, req: VerifyDeliveredResultRequest, operatorId: string,
  ): Promise<DeliveredResultRecovery> {
    const record = this.getDeliveredResultRecovery(taskId, attemptId);
    if ((record.binding.nativeReason && operatorId===record.binding.workerId) || req.expectedInputVersion !== record.binding.inputVersion ||
        (record.request && (record.request.id !== req.requestId || record.request.by !== operatorId ||
          record.request.reason !== req.reason))) throw new RouterConflictError("conflicting recovery request");
    const pending = this.runningResultRecoveries.get(attemptId);
    if (pending) return pending;
    const run = this.verifyDeliveredResultInternal(record, req, operatorId).finally(() => {
      this.runningResultRecoveries.delete(attemptId);
    });
    this.runningResultRecoveries.set(attemptId, run);
    return run;
  }

  private async verifyDeliveredResultInternal(
    initial: DeliveredResultRecovery, req: VerifyDeliveredResultRequest, operatorId: string,
  ): Promise<DeliveredResultRecovery> {
    if (!this.store.updateDeliveredResultRecovery) throw new RouterConflictError("recovery store unavailable");
    const { taskId, attemptId } = initial.binding;
    const native=!!initial.binding.nativeReason;
    if(native && !this.store.deliveredResultRecoveryTransaction)throw new RouterConflictError("native recovery transaction unavailable");
    const transact=<T>(fn:()=>T):T=>native?this.store.deliveredResultRecoveryTransaction!(fn):this.store.transaction(fn);
    const claimId=crypto.randomUUID();
    const pre = transact(() => {
      const record = this.getDeliveredResultRecovery(taskId, attemptId);
      if (record.request && (record.request.id !== req.requestId || record.request.by !== operatorId ||
          record.request.reason !== req.reason)) throw new RouterConflictError("conflicting recovery request");
      if (record.status !== "eligible" && record.status !== "pending") return { record };
      const target = this.matchDeliveredResultRecovery(record, req.expectedInputVersion);
      if (!target) throw new RouterConflictError("recovery assignment is no longer current");
      if (native && record.nativeReviewClaim && record.nativeReviewClaim.expiresAtMs>Date.now()) return {record};
      if (!record.request) {
        record.request = { id: req.requestId, by: operatorId, reason: req.reason, at: this.nowIso() };
        record.status = "pending";
      }
      if(native) record.nativeReviewClaim={id:claimId,expiresAtMs:Date.now()+6_000};
      if(native || initial.status==="eligible") this.store.updateDeliveredResultRecovery!(record);
      return { record, target, protectedSnapshot:record.nativeProtectionSha256 ? this.nativeVerificationSnapshot(target.task,this.store.getAttempt(attemptId)!) : undefined };
    });
    if (!pre.target) return pre.record;

    const binding = pre.record.binding;
    const controller = new AbortController();
    let timeout: ReturnType<typeof setTimeout> | undefined;
    let result: AttemptResultPayload | undefined;
    let verification: VerificationDecision | undefined;
    let outcomeReason: string;
    try {
      const check = async () => {
        const freshBeforeRead=this.matchDeliveredResultRecovery(pre.record,req.expectedInputVersion);
        if (!freshBeforeRead || freshBeforeRead.plugin!==pre.target!.plugin) return {reason:"recovery_assignment_changed"};
        const proof = binding.nativeReason
          ? await pre.target!.plugin.readNativeResult!(structuredClone(binding),controller.signal)
          : await pre.target!.plugin.readDeliveredResult!(structuredClone(binding),controller.signal);
        if (controller.signal.aborted) return { reason: "receipt_provider_unavailable" };
        if (!proof || proof.outcome !== (binding.nativeReason ? "native_unresolved" : "delivered_decode_failure") || !isDeepStrictEqual(proof.binding, binding) ||
            !(proof.originalBytes instanceof Uint8Array) || (!binding.nativeReason && !proof.originalBytes.byteLength) ||
            proof.originalBytes.byteLength > 1024 * 1024 ||
            crypto.createHash("sha256").update(proof.originalBytes).digest("hex") !== binding.sha256) {
          return { reason: "delivery_proof_mismatch" };
        }
        if (binding.nativeReason && !proof.originalBytes.byteLength) return {reason:"original_evidence_missing"};
        if (Buffer.byteLength(JSON.stringify(proof.result) ?? "") > 256 * 1024) return {reason:"decoded_result_invalid"};
        let decoded:AttemptResultPayload;
        if (proof.outcome==="native_unresolved") {
          const normalized=validateSemanticResultInput(proof.result);
          if (!normalized.ok) return {reason:"decoded_result_invalid"};
          decoded=buildAttemptResultPayload(binding.inputVersion,normalized.data,{nativeOutputSha256:binding.sha256,nativeOperation:binding.nativeOperation!});
        } else {
          const parsed=AttemptResultPayloadSchema.safeParse(proof.result);
          if (!parsed.success || parsed.data.inputVersion!==binding.inputVersion) return {reason:"decoded_result_invalid"};
          decoded=parsed.data;
        }
        if (decoded.capabilityGrantUses?.length || Buffer.byteLength(JSON.stringify(decoded)) > 256*1024) return {reason:"decoded_result_invalid"};
        // Check again before invoking the usual verifier, and after it resolves before saving.
        const target = this.matchDeliveredResultRecovery(pre.record, req.expectedInputVersion);
        if (!target || target.plugin !== pre.target!.plugin) return { reason: "recovery_assignment_changed" };
        if(pre.protectedSnapshot && pre.protectedSnapshot!==this.nativeVerificationSnapshot(target.task,this.store.getAttempt(attemptId)!))
          return {reason:"recovery_assignment_changed"};
        const required=JSON.parse(target.task.deliverableSpecJson) as {requiredEvidenceKinds?:string[]};
        // A missing required evidence kind cannot be laundered into a
        // provisional semantic result and later accepted by deferred reverify.
        // Retain the original receipt and allow only the same request to retry
        // normalization against those original bytes.
        if(pre.protectedSnapshot && !(required.requiredEvidenceKinds ?? []).every(k=>decoded.evidence.some(e=>e.kind===k)))
          return {reason:"required_evidence_missing"};
        let verifier:TrustedGoalPrincipal|undefined;
        const decision = await this.evaluateVerification(target.task, structuredClone(decoded), controller.signal, origin=>{verifier=origin});
        if(pre.protectedSnapshot && !isDeepStrictEqual(verifier,pre.record.nativeReviewer))
          return {reason:"recovery_assignment_changed"};
        return { result: decoded, verification: decision, reason: decision.status === "verified" ? "verified" : "plugin_did_not_verify" };
      };
      const out = await Promise.race([check(), new Promise<never>((_, reject) => {
        timeout = setTimeout(() => { reject(new Error("recovery timed out")); controller.abort(); }, 5_000);
      })]);
      result = out.result;
      verification = out.verification;
      outcomeReason = out.reason;
    } catch {
      // Leave the same request resumable. Do not leak provider failure details or create a new recovery.
      outcomeReason = "receipt_provider_unavailable";
    } finally {
      if (timeout) clearTimeout(timeout);
    }

    return transact(() => {
      const record = this.getDeliveredResultRecovery(taskId, attemptId);
      if (record.status !== "pending") return record;
      if(native && (record.nativeReviewClaim?.id!==claimId || record.nativeReviewClaim.expiresAtMs<=Date.now()))return record;
      if(native && !controller.signal.aborted)delete record.nativeReviewClaim;
      const target = this.matchDeliveredResultRecovery(record, req.expectedInputVersion);
      if (!target || target.plugin !== pre.target!.plugin || outcomeReason === "recovery_assignment_changed" ||
          (pre.protectedSnapshot && pre.protectedSnapshot!==this.nativeVerificationSnapshot(target.task,this.store.getAttempt(attemptId)!))) {
        record.status = "stale";
        record.outcomeReason = "recovery_assignment_changed";
      } else {
        record.outcomeReason = outcomeReason;
        if (outcomeReason !== "receipt_provider_unavailable" && outcomeReason !== "required_evidence_missing") {
          record.status = verification?.status === "verified" && result ? "verified" :
            record.nativeProtectionSha256 && result && (verification?.status==="needs_review" || verification?.status==="rejected") ? "reviewed" : "rejected";
          record.verification = verification;
          record.result = result;
          if (binding.nativeReason && (record.status==="verified" || record.status==="reviewed") && result) {
            record.verifiedResultSha256=crypto.createHash("sha256").update(canonicalResultJson(result)).digest("hex");
            if(pre.protectedSnapshot)record.nativeVerificationSnapshotSha256=pre.protectedSnapshot;
          }
        }
      }
      if(native && record.status!=="pending")delete record.nativeReviewClaim;
      if(binding.nativeReason)record.nativeNextAction=record.status==="verified"?"adopt_verified":
        record.status==="reviewed"?"adopt_reviewed":record.status==="pending"?"restore_provider_and_retry_same_request":"cancel_or_supersede";
      record.decidedAt = this.nowIso();
      this.store.updateDeliveredResultRecovery!(record);
      return record;
    });
  }

  adoptDeliveredResult(
    taskId: string, attemptId: string, req: AdoptDeliveredResultRequest, operatorId: string,
  ): DeliveredResultRecovery {
    if (!this.store.updateDeliveredResultRecovery) throw new RouterConflictError("recovery store unavailable");
    const initial=this.getDeliveredResultRecovery(taskId,attemptId);
    if(initial.binding.nativeReason && !this.store.deliveredResultRecoveryTransaction)throw new RouterConflictError("native recovery transaction unavailable");
    const transact=<T>(fn:()=>T):T=>initial.binding.nativeReason?this.store.deliveredResultRecoveryTransaction!(fn):this.store.transaction(fn);
    const committed=transact(() => {
      const record = this.getDeliveredResultRecovery(taskId, attemptId);
      if (record.request?.id !== req.requestId || record.binding.inputVersion !== req.expectedInputVersion ||
          record.binding.sha256 !== req.verifiedSha256 || (record.binding.nativeReason &&
            (operatorId===record.binding.workerId || record.request?.by!==operatorId || !record.result || !record.verifiedResultSha256 ||
              req.verifiedResultSha256!==record.verifiedResultSha256 ||
              crypto.createHash("sha256").update(canonicalResultJson(record.result)).digest("hex")!==record.verifiedResultSha256))) throw new RouterConflictError("adoption does not match verified receipt");
      if (record.status === "adopted") {
        if (record.adoption?.by === operatorId && record.adoption.reason === req.reason) return {record};
        throw new RouterConflictError("receipt already adopted under a different decision");
      }
      if (this.store.getAdoptedDeliveredResultRecovery?.(taskId, req.expectedInputVersion)) {
        throw new RouterConflictError("a delivered result has already been adopted at this input version");
      }
      const target = this.matchDeliveredResultRecovery(record, req.expectedInputVersion);
      const protectedPath=!!record.nativeProtectionSha256;
      const validDecision=record.status==="verified" && record.verification?.status==="verified" ||
        protectedPath && record.status==="reviewed" && (record.verification?.status==="needs_review" || record.verification?.status==="rejected");
      if (!validDecision || !record.result || record.result.capabilityGrantUses?.length || !record.verification || !target ||
          (protectedPath && (record.nativeVerificationSnapshotSha256!==this.nativeVerificationSnapshot(target.task,this.store.getAttempt(attemptId)!) ||
            !(safeParseJson<{requiredEvidenceKinds?:string[]}>(target.task.deliverableSpecJson,{}).requiredEvidenceKinds ?? [])
              .every(kind=>record.result!.evidence.some(e=>e.kind===kind))))) {
        throw new RouterConflictError("recovery is not verified or no longer current");
      }
      const actions: DecisionActionKind[] = ["dispatch_phase", "reverify_result", "complete_task"];
      const permitted = (task: TaskRecord) => {
        const revoked = safeParseJson<DecisionActionKind[]>(task.revokedActionsJson, []);
        const gate = safeParseJson<TaskApprovalGate | null>(task.approvalGateJson, null);
        return !actions.some((action) => revoked.includes(action)) &&
          (!gate || !actions.some((action) => gate.requiredForActions.includes(action)) ||
            safeParseJson<string[]>(task.approvedKeysJson, []).includes(gate.key));
      };
      const parent = target.slot && this.store.getTask(target.slot.parentTaskId);
      if (!permitted(target.task) || (target.slot && (!parent || !permitted(parent) ||
          this.childBlockers(target.task, target.slot).length > 0 || (!protectedPath && this.childStartWindowClosed(this.childPlanStartBefore(target.slot)))))) {
        throw new RouterConflictError("recovery adoption is blocked by approval or execution constraints");
      }
      const now = this.nowIso();
      const before = this.childLifecycle(taskId);
      record.status = "adopted";
      if(record.binding.nativeReason)delete record.nativeNextAction;
      record.adoption = { by: operatorId, reason: req.reason, at: now };
      this.store.updateDeliveredResultRecovery!(record);
      if(protectedPath){
        // Re-enter the same semantic lifecycle as an ordinary Worker result.
        // The receipt, evidence/result, owner/deferred case and parent wake commit atomically.
        const authority=this.goalReviewAuthorityBinding(target.task);
        this.applyVerifiedResultTx(taskId,attemptId,record.result,record.verification,now);
        this.captureDeferredGoalTx(target.task,attemptId,record.verification,authority);
        const updated=this.store.getTask(taskId)!;
        record.nativeAdoptionSnapshotSha256=this.nativeVerificationSnapshot(updated,this.store.getAttempt(attemptId)!);
        this.store.updateDeliveredResultRecovery!(record);
        const owner=this.store.goalOwners?.getBinding(taskId);
        const deferred=owner?.deferredVerification && record.verification.status==="needs_review";
        const source=!owner && this.continuationConfig(taskId) && !target.slot ? this.continuationSource(updated) : null;
        const trigger=owner ? !deferred && authority===this.goalReviewAuthorityBinding(updated)
          ? this.enqueueGoalOwnerCaseTx(updated,attemptId,owner,record.nativeReviewer,now) : null
          : updated.status!=="COMPLETED" && updated.status!=="CANCELLED"
            ? this.enqueueTriggerTx(taskId,"worker_result",`result_trig:${attemptId}:v${record.result.inputVersion}`,
              record.result.conclusion,{attemptId,inputVersion:record.result.inputVersion,phase:updated.phase,
                verificationStatus:record.verification.status,unresolvedCount:record.result.unresolved.length,
                ...(source ? {continuationSnapshotSha256:source.snapshotSha256} : {})},now) : null;
        const nativeWake=deferred ? null : this.enqueueParentNativeAfterTerminalTx(taskId,attemptId);
        return {record,trigger,nativeWake,schedule:!!target.slot};
      }
      this.store.updateTask(taskId, { status: "COMPLETED", activeAttemptId: null, pendingInputRequestJson: null, updatedAt: now });
      if (before) this.captureChildLifecycleTx(taskId, before, now);
      return {record};
    });
    // A crash before this immediate wake is recovered from the durable trigger ledger.
    if("trigger" in committed || "nativeWake" in committed || "schedule" in committed) {
      void (async()=>{
        if(committed.trigger)await this.evaluateAndApplyTrigger(committed.trigger);
        if(committed.nativeWake)await this.evaluateGoalParentNativeReview(committed.nativeWake);
        if(committed.schedule)this.schedulePendingTasks();
        await this.flushPendingNotifications();
      })().catch(()=>{ /* Durable trigger remains recoverable. */ });
    }
    return committed.record;
  }

  private adoptedDeliveredResult(task: TaskRecord): DeliveredResultRecovery | undefined {
    if (task.status !== "COMPLETED" || task.activeAttemptId) return;
    const recovered = this.store.getAdoptedDeliveredResultRecovery?.(task.taskId, task.inputVersion);
    if (!recovered?.nativeProtectionSha256 && recovered?.binding.inputVersion === task.inputVersion && recovered.verification?.status === "verified" &&
        recovered.result?.inputVersion === task.inputVersion) return recovered;
  }

  /**
   * Recover an UNKNOWN or NEEDS_RECONCILE attempt using credible external evidence.
   */
  private assertChildWriteReconcile(taskId:string, att:AttemptRecord, req:ReconcileAttemptRequest):void {
    if (!this.writeLeasePacket(att)) return;
    const task=this.store.getTask(taskId);
    if (!task || task.activeAttemptId!==att.attemptId || task.inputVersion!==att.dispatchedInputVersion ||
        req.expectedInputVersion!==att.dispatchedInputVersion || !req.detail?.trim() || att.taskId!==taskId ||
        this.store.getChildDispatchExposure(att.attemptId)!==true ||
        !["UNKNOWN","NEEDS_RECONCILE","DISPATCHING","CANCEL_REQUESTED"].includes(att.status) ||
        (att.status==="CANCEL_REQUESTED" && req.outcome!=="cancelled") ||
        (att.executionHandle!==null && req.executionHandle!==att.executionHandle) ||
        ((req.outcome==="running" || req.outcome==="completed") && !req.executionHandle?.trim()) ||
        (req.outcome==="completed" && req.result?.inputVersion!==att.dispatchedInputVersion)) {
      throw new RouterConflictError("write-lease reconciliation requires exact current attempt/input, handle and operator evidence");
    }
  }

  async reconcileAttemptWithEvidence(
    taskId: string,
    req: ReconcileAttemptRequest,
  ): Promise<AttemptRecord> {
    const now = this.nowIso();

    const existing = this.store.getAttempt(req.attemptId);
    if (this.attemptGrantPacket(existing) || req.result?.capabilityGrantUses?.length) throw new RouterConflictError("grant-bearing attempt requires original Worker result");
    if (!existing || existing.taskId !== taskId) {
      throw new RouterNotFoundError(
        `attempt '${req.attemptId}' not found for task '${taskId}'`,
      );
    }
    if (
      existing.status !== "UNKNOWN" &&
      existing.status !== "NEEDS_RECONCILE" &&
      existing.status !== "DISPATCHING" &&
      !(existing.status === "CANCEL_REQUESTED" && req.outcome === "cancelled")
    ) {
      throw new RouterConflictError(
        `attempt '${req.attemptId}' in status '${existing.status}' does not need reconciliation`,
      );
    }

    this.assertChildWriteReconcile(taskId,existing,req);
    if (req.outcome === "completed") {
      if (!req.result) {
        throw new RouterConflictError(
          "reconciling as completed requires a result payload",
        );
      }
      const task = this.store.getTask(taskId)!;
      const stored = this.classifyStoredResult(task, existing, req.result);
      if (stored?.stage === "duplicate") return existing;
      if (stored) throw new RouterConflictError(stored.detail);
      const deferred = this.store.goalOwners?.getBinding(taskId)?.deferredVerification;
      const authority = deferred ? this.goalReviewAuthorityBinding(task) : undefined;
      const evaluated = deferred ? await this.verifyWorkerResultWithinDeadline(task, req.result) : undefined;
      const decision = evaluated?.verdict ?? await this.evaluateVerification(task, req.result);
      const workerSlotReleased = this.store.transaction(() => {
        const currentTask = this.store.getTask(taskId)!;
        const currentAttempt = this.store.getAttempt(req.attemptId)!;
        const replay = this.classifyStoredResult(currentTask, currentAttempt, req.result!);
        if (replay?.stage === "duplicate") return false;
        if (replay) throw new RouterConflictError(replay.detail);
        evaluated?.assertBeforeDeadline();
        this.assertChildWriteReconcile(taskId,currentAttempt,req);
        if (this.writeLeasePacket(currentAttempt) && !currentAttempt.executionHandle) {
          this.store.updateAttempt(currentAttempt.attemptId,{executionHandle:req.executionHandle!,acceptedInputVersion:currentAttempt.dispatchedInputVersion,updatedAt:now});
        }
        const freed = this.applyResultAndCheckWorkerSlotTx(taskId, req.attemptId, req.result!, decision, now);
        this.captureDeferredGoalTx(currentTask, req.attemptId, decision, authority);
        return freed;
      });
      if (workerSlotReleased || this.store.getChildSlot(taskId)) this.schedulePendingTasks();
      await this.flushPendingNotifications();
      return this.store.getAttempt(req.attemptId)!;
    }

    this.store.transaction(() => {
      const current=this.store.getAttempt(req.attemptId)!;
      this.assertChildWriteReconcile(taskId,current,req);
      if (req.outcome === "running") {
        this.store.updateAttempt(req.attemptId, {
          ...(this.writeLeasePacket(current) ? {acceptedInputVersion:current.dispatchedInputVersion} : {}),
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
        this.store.deleteTaskReworkBinding(taskId);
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
      if (this.store.monetaryBudget?.getLatestAuthorization(this.monetaryRootTaskId(taskId))) {
        this.syncMonetaryReservationStatesTx(this.monetaryRootTaskId(taskId), now);
      }
    });

    if (req.outcome === "failed" || req.outcome === "cancelled") {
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
    if(this.attemptGrantPacket(this.store.getAttempt(req.attemptId)) || this.capabilityRecords(taskId,req.expectedInputVersion).length ||
        safeParseJson<AttemptResultPayload|null>(this.store.getAttempt(req.attemptId)?.resultJson ?? null,null)?.capabilityGrantUses?.length) throw new RouterConflictError("grant-bearing task requires original Worker result; no generic reverify");
    const protectedReview = this.store.goalOwners?.getBinding(taskId)?.deferredVerification;
    if (protectedReview && Object.keys(req).some(key => key !== "attemptId" && key !== "expectedInputVersion")) {
      throw new RouterConflictError("protected verification accepts only an attempt and expected input version");
    }
    const flightKey = JSON.stringify(protectedReview
      ? [taskId, req.attemptId, req.expectedInputVersion] : [taskId, req.attemptId]);
    const existingFlight = this.inFlightReverify.get(flightKey);
    if (existingFlight) {
      return existingFlight;
    }
    const promise = protectedReview ? this.reverifyDeferredGoal(taskId, req) : this.reverifyAttemptInternal(taskId, req);
    this.inFlightReverify.set(flightKey, promise);
    try {
      return await promise;
    } finally {
      if (this.inFlightReverify.get(flightKey) === promise) {
        this.inFlightReverify.delete(flightKey);
      }
    }
  }

  private captureDeferredGoalTx(task: TaskRecord, attemptId: string, decision: VerificationDecision, authority?: string): void {
    const goals = this.store.goalOwners;
    if (!goals?.getBinding(task.taskId)?.deferredVerification || decision.status !== "needs_review" ||
        !authority || authority !== this.goalReviewAuthorityBinding(task)) return;
    const saved = this.store.getAttempt(attemptId)!;
    const current = this.store.getTask(task.taskId)!;
    if (saved.verificationJson === JSON.stringify(decision) && this.deferredTargetIsCurrent(current, saved) &&
        !goals.getDeferredVerification!(attemptId)) {
      goals.putDeferredVerification!(attemptId, { snapshot: this.deferredSnapshot(current, saved), final: null });
    }
  }

  private deferredTargetIsCurrent(task: TaskRecord, attempt: AttemptRecord): boolean {
    const slot = this.store.getChildSlot(task.taskId);
    return task.status === "VERIFYING" && attempt.status === "COMPLETED" &&
      attempt.phase === task.phase && attempt.dispatchedInputVersion === task.inputVersion &&
      !this.isAttemptSupersededTx(task, attempt) && !this.store.getChildPlan(task.taskId, task.inputVersion) &&
      (!slot || (this.childParentIsCurrent(slot) && this.childBlockers(task, slot).length === 0));
  }

  private deferredSnapshot(task: TaskRecord, attempt: AttemptRecord): string {
    return crypto.createHash("sha256").update(JSON.stringify([
      task.taskId, attempt.attemptId, task.inputVersion, task.pluginName, attempt.phase,
      attempt.resultJson, attempt.evidenceJson, attempt.verificationJson,
      this.store.goalOwners?.getBinding(task.taskId), this.goalReviewAuthorityBinding(task),
    ])).digest("hex");
  }

  private async reverifyDeferredGoal(taskId: string, req: ReverifyAttemptRequest): Promise<ReverifyAttemptResult> {
    const goals = this.store.goalOwners!;
    const read = () => {
      const task = this.store.getTask(taskId);
      const attempt = this.store.getAttempt(req.attemptId);
      if (!task || !attempt || attempt.taskId !== taskId) throw new RouterNotFoundError("protected verification attempt not found");
      const record = goals.getDeferredVerification!(attempt.attemptId);
      if (!record || !attempt.resultJson || req.expectedInputVersion !== attempt.dispatchedInputVersion) {
        throw new RouterConflictError("no exact pending protected verification for this attempt");
      }
      return { task, attempt, record };
    };
    const replay = (current: ReturnType<typeof read>) => {
      const decision = safeParseJson<VerificationDecision | null>(current.attempt.verificationJson, null);
      if (decision && decision.status === current.record.final &&
          current.record.snapshot === this.deferredSnapshot(current.task, current.attempt)) {
        return { task: current.task, attempt: current.attempt, decision, idempotent: true };
      }
      throw new RouterConflictError("protected verification is no longer current");
    };
    const assertCurrent = (current: ReturnType<typeof read>) => {
      const { task, attempt, record } = current;
      const owner = goals.getBinding(taskId);
      const config = this.continuationConfig(taskId);
      const plugin = this.plugins.getWorkPlugin(task.pluginName);
      const verifier = plugin && this.plugins.getTrustedVerifierPrincipal(plugin);
      const executor = owner && this.plugins.getContinuationExecutor(owner.executor);
      const currentOwner = executor && this.plugins.getTrustedOwnerPrincipal(executor);
      if (!owner?.deferredVerification || !config || config.policy.executor !== owner.executor ||
          !currentOwner || currentOwner.principalId !== owner.principalId || currentOwner.revision !== owner.revision ||
          this.continuationNow(config.rootTaskId) >= Date.parse(owner.reviewBefore) ||
          !verifier || verifier.principalId !== owner.verifierPrincipalId || verifier.revision !== owner.verifierRevision ||
          !this.deferredTargetIsCurrent(task, attempt) || record.snapshot !== this.deferredSnapshot(task, attempt) ||
          !this.nativeAdoptedSourceCurrent(task,attempt)) {
        throw new RouterConflictError("protected verification lease or snapshot is no longer current");
      }
      return { owner, verifier };
    };
    const pre = this.store.transaction(() => {
      const current = read();
      if (!current.record.final) assertCurrent(current);
      return current;
    });
    if (pre.record.final) return replay(pre);
    const payload = JSON.parse(pre.attempt.resultJson!) as AttemptResultPayload;
    const evaluated = await this.verifyWorkerResultWithinDeadline(pre.task, structuredClone(payload));
    const committed = this.store.transaction(() => {
      const fresh = read();
      if (fresh.record.final) return { outcome: replay(fresh), trigger: null, nativeWake: null };
      const { task, attempt } = fresh;
      const { owner, verifier } = assertCurrent(fresh);
      evaluated.assertBeforeDeadline();
      const decision = evaluated.verdict;
      if (fresh.record.snapshot !== pre.record.snapshot || evaluated.verifier !== verifier ||
          payload.inputVersion !== task.inputVersion || (decision.status !== "needs_review" && decision.status !== "verified" && decision.status !== "rejected")) {
        throw new RouterConflictError("protected verification authority or snapshot changed");
      }
      if (decision.status === "needs_review") {
        const persisted = JSON.parse(attempt.verificationJson!) as VerificationDecision;
        return { outcome: { task, attempt, decision: persisted, idempotent: true }, trigger: null, nativeWake: null };
      }
      const now = this.nowIso();
      const childBefore = this.childLifecycle(taskId);
      this.store.updateAttempt(attempt.attemptId, { verificationJson: JSON.stringify(decision), updatedAt: now });
      this.store.updateTask(taskId, { status: decision.status === "verified" ? "COMPLETED" : "VERIFYING",
        pendingInputRequestJson: null, updatedAt: now });
      if (childBefore) this.captureChildLifecycleTx(taskId, childBefore, now);
      const updated = this.store.getTask(taskId)!;
      const result = this.store.getAttempt(attempt.attemptId)!;
      this.refreshNativeAdoptionSnapshotTx(updated,result);
      goals.putDeferredVerification!(attempt.attemptId, {
        snapshot: this.deferredSnapshot(updated, result), final: decision.status,
      });
      const trigger = decision.status === "rejected"
        ? this.enqueueGoalOwnerCaseTx(updated, attempt.attemptId, owner, evaluated.verifier, now) : null;
      this.insertNotificationTx({
        idempotencyKey: this.recordMachineOutcomeTx(updated, attempt.attemptId, payload.inputVersion, decision.status, now),
        taskId, attemptId: attempt.attemptId, kind: decision.status === "rejected" ? "anomaly" : "result_ready",
        summary: "Protected goal verification updated",
        details: { verificationStatus: decision.status, inputVersion: payload.inputVersion },
      }, now);
      // The exact terminal proof and any independently eligible parent-native wake
      // commit together, so startup recovery can finish a wake after process loss.
      const nativeWake = this.enqueueParentNativeAfterTerminalTx(taskId, attempt.attemptId);
      return { outcome: { task: updated, attempt: result, decision, idempotent: false }, trigger, nativeWake };
    });
    if (committed.trigger) await this.evaluateAndApplyTrigger(committed.trigger);
    if (committed.nativeWake) await this.evaluateGoalParentNativeReview(committed.nativeWake);
    if (this.store.getChildSlot(taskId)) this.schedulePendingTasks();
    await this.flushPendingNotifications();
    return committed.trigger ? { ...committed.outcome, task: this.store.getTask(taskId)! } : committed.outcome;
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
      const native=this.adoptedProtectedNative(att);
      if(native && (req.expectedInputVersion!==native.binding.inputVersion || task.inputVersion!==native.binding.inputVersion ||
          (task.status!=="COMPLETED" && !this.nativeAdoptionCurrent(task,att,native))))
        throw new RouterConflictError("protected native review lineage is no longer current");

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

      if (this.isAttemptSupersededTx(task, att)) {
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
        persistedResult,native,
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

    const nativeEvaluation=pre.native ? await this.verifyWorkerResultWithinDeadline(pre.task,structuredClone(pre.persistedResult)) : undefined;
    const decision = nativeEvaluation?.verdict ?? await this.evaluateVerification(pre.task,pre.persistedResult);

    const committed = this.store.transaction(() => {
      const task = this.store.getTask(taskId)!;
      const att = this.store.getAttempt(req.attemptId)!;

      if (att.status === "FAILED") throw new RouterConflictError(confirmedFailedAttemptDetail);
      if(pre.native){
        nativeEvaluation!.assertBeforeDeadline();
        const current=this.adoptedProtectedNative(att);
        if(!current || !isDeepStrictEqual(nativeEvaluation?.verifier,current.nativeReviewer) ||
            current.nativeAdoptionSnapshotSha256!==pre.native.nativeAdoptionSnapshotSha256 ||
            !this.nativeAdoptionCurrent(task,att,current) ||
            !["verified","needs_review","rejected"].includes(decision.status))
          throw new RouterConflictError("protected native review authority or evidence changed");
      }
      const childBefore = this.childLifecycle(taskId);
      const slot = this.store.getChildSlot(taskId);
      // A reverify started before a review must not put the newly queued revision back in VERIFYING.
      const reviewed = slot && safeParseJson<{ childReviewRework?: { snapshot?: ChildReviewSnapshot } }>(
        task.contextJson, {},
      ).childReviewRework?.snapshot;
      if (reviewed && reviewed.attemptId === att.attemptId && reviewed.inputVersion < task.inputVersion) {
        return {
          task, attempt: att, idempotent: false,
          decision: { status: "stale" as const, summary: "Child result superseded by review rework", reasons: ["child_review_rework"] },
        };
      }
      if (this.store.getChildPlan(taskId, task.inputVersion)) {
        throw new RouterConflictError("parent completion is owned by the current child plan");
      }
      if (
        (slot && !this.childParentIsCurrent(slot) && task.status !== "COMPLETED") ||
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

      if (this.isAttemptSupersededTx(task, att)) {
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
        (slot && pre.persistedResult.inputVersion !== task.inputVersion) ||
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

      const rootContinuation = !slot && !this.store.goalOwners?.getBinding(taskId) ? this.continuationConfig(taskId) : undefined;
      const strategy = rootContinuation?.policy.strategy;
      if (strategy && (att.resultJson !== pre.att.resultJson || att.verificationJson !== pre.att.verificationJson)) {
        throw new RouterConflictError("continuation source changed during independent reverification");
      }
      const previousSource = strategy ? this.continuationSource(task) : null;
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

      if (childBefore) this.captureChildLifecycleTx(taskId, childBefore, now);

      const notifyKind =
        decision.status === "stale"
          ? "stale_result"
          : decision.status === "rejected"
            ? "anomaly"
            : "result_ready";

      this.insertNotificationTx(
        {
          idempotencyKey: this.recordMachineOutcomeTx(task, att.attemptId, pre.persistedResult.inputVersion, decision.status, now),
          taskId,
          attemptId: att.attemptId,
          kind: notifyKind,
          summary: pre.native ? "Protected goal verification updated" : decision.summary,
          details: {
            verificationStatus: decision.status,
            ...(!pre.native ? {reasons: decision.reasons,unresolved:pre.persistedResult.unresolved} : {}),
            inputVersion: pre.persistedResult.inputVersion,
            currentTaskInputVersion: task.inputVersion,
          },
        },
        now,
      );

      const updatedTask = this.store.getTask(taskId)!;
      if(pre.native)this.refreshNativeAdoptionSnapshotTx(updatedTask,this.store.getAttempt(att.attemptId)!);
      let continuationTrigger: TaskTriggerRecord | null = null;
      if (strategy) {
        const currentSource = this.continuationSource(updatedTask);
        const previousVerification = safeParseJson<VerificationDecision | null>(att.verificationJson, null);
        if (currentSource && currentSource.attemptId === att.attemptId &&
            currentSource.snapshotSha256 !== previousSource?.snapshotSha256 &&
            hasNewVerifiedProgress(previousVerification?.continuationProgress, decision.continuationProgress)) {
          const observation = observeStrategy(strategy, this.store.continuation!.getContinuationProgress(taskId), decision.continuationProgress);
          if (observation.novel) {
            // The new independent evidence and its exact guarded trigger are
            // committed together. No legacy or child reverification is rerouted.
            continuationTrigger = this.enqueueTriggerTx(
              taskId, "worker_result",
              `continuation_reverify:${att.attemptId}:${currentSource.inputVersion}:${currentSource.snapshotSha256}`,
              decision.summary,
              {
                attemptId: att.attemptId, inputVersion: currentSource.inputVersion,
                continuationSnapshotSha256: currentSource.snapshotSha256,
              },
              now,
            );
          }
        }
      }

      const owner=pre.native && this.store.goalOwners?.getBinding(taskId);
      const ownerTrigger=owner && decision.status!=="verified"
        ? this.enqueueGoalOwnerCaseTx(updatedTask,att.attemptId,owner,nativeEvaluation?.verifier,now) : null;
      const nativeWake=pre.native ? this.enqueueParentNativeAfterTerminalTx(taskId,att.attemptId):null;
      return {
        task: updatedTask,
        attempt: this.store.getAttempt(att.attemptId)!,
        decision,
        idempotent: false,
        continuationTrigger,ownerTrigger,nativeWake,
      };
    });

    const { continuationTrigger, ownerTrigger, nativeWake, ...outcome } = committed;
    if (continuationTrigger) await this.evaluateAndApplyTrigger(continuationTrigger);
    if(ownerTrigger)await this.evaluateAndApplyTrigger(ownerTrigger);
    if(nativeWake)await this.evaluateGoalParentNativeReview(nativeWake);
    if (this.store.getChildSlot(taskId)) this.schedulePendingTasks();
    await this.flushPendingNotifications();
    return continuationTrigger ? { ...outcome, task: this.store.getTask(taskId) ?? outcome.task } : outcome;
  }

  // ── Scheduler & Supervisor ─────────────────────────────────────────────────

  /** Kind of a tree node, from the authoritative parent plan spec. */
  private childNodeKind(taskId: string): "task" | "planning" {
    const slot = this.store.getChildSlot(taskId);
    if (!slot) return "task";
    const plan = this.store.getChildPlan(slot.parentTaskId, slot.parentInputVersion);
    const specs = plan ? safeParseJson<NormalizedChildTaskSpec[]>(plan.specJson, []) : [];
    return specs.find((spec) => spec.key === slot.childKey)?.kind ?? "task";
  }

  /** Scheduler-attached read-only metadata bound to this child at admission. */
  private childMetadata(task: TaskRecord): ChildTaskMetadata | null {
    const context = safeParseJson<Record<string, unknown>>(task.contextJson, {});
    const metadata = context.metadata;
    return metadata && typeof metadata === "object" && !Array.isArray(metadata)
      ? metadata as ChildTaskMetadata : null;
  }

  private isPlanningNode(taskId: string): boolean {
    return this.childNodeKind(taskId) === "planning";
  }

  /** Slot chain from this node up to the tree root, nearest first. */
  private childSlotChain(taskId: string): ChildSlotRecord[] {
    const chain: ChildSlotRecord[] = [];
    const seen = new Set<string>();
    let slot = this.store.getChildSlot(taskId);
    while (slot && !seen.has(slot.taskId)) {
      seen.add(slot.taskId);
      chain.push(slot);
      slot = this.store.getChildSlot(slot.parentTaskId);
    }
    return chain;
  }

  /** Slash path from the tree root's plan, e.g. "a/t". Root task itself: "". */
  private childNodePath(taskId: string): string {
    return this.childSlotChain(taskId).map((slot) => slot.childKey).reverse().join("/");
  }

  private childTreeRootId(taskId: string): string {
    const chain = this.childSlotChain(taskId);
    return chain.length ? chain[chain.length - 1].parentTaskId : taskId;
  }

  private parseDependencyBindings(slot: ChildSlotRecord): ChildDependencyBinding[] {
    const raw = safeParseJson<unknown[]>(slot.dependenciesJson, []);
    return raw.map((entry) => {
      if (typeof entry === "string") {
        // Legacy one-level plans stored sibling keys only.
        const sibling = this.store.listChildSlots(slot.parentTaskId, slot.parentInputVersion)
          .find((s) => s.childKey === entry);
        return { ref: entry, taskId: sibling?.taskId ?? "", inputVersion: 1, ancestors: [] };
      }
      return entry as ChildDependencyBinding;
    });
  }

  /** A node is satisfied when a leaf's current result is independently
   * verified, or a planning node completed with every child satisfied. */
  private childNodeSatisfied(taskId: string, seen = new Set<string>()): boolean {
    if (seen.has(taskId)) return false;
    seen.add(taskId);
    const task = this.store.getTask(taskId);
    if (!task || task.status !== "COMPLETED" || task.activeAttemptId) return false;
    if (this.verifiedChildAttempt(taskId)) return true;
    const plan = this.store.getChildPlan(taskId, task.inputVersion);
    if (!plan) return false;
    const children = this.store.listChildSlots(taskId, task.inputVersion);
    return children.length > 0 && children.every((child) => this.childNodeSatisfied(child.taskId, seen));
  }

  private satisfiedAttemptIds(taskId: string, seen = new Set<string>()): string[] {
    if (seen.has(taskId)) return [];
    seen.add(taskId);
    const verified = this.verifiedChildAttempt(taskId);
    if (verified) return [verified.attemptId];
    const task = this.store.getTask(taskId);
    if (!task) return [];
    return this.store.listChildSlots(taskId, task.inputVersion)
      .flatMap((child) => this.satisfiedAttemptIds(child.taskId, seen));
  }

  private dependencySatisfied(binding: ChildDependencyBinding): boolean {
    const target = this.store.getTask(binding.taskId);
    if (!target) return false;
    // The target itself may be reworked/replanned to a newer input version;
    // only its current-version satisfaction releases the dependency, never
    // an old result. Ancestor generations below stay pinned.
    for (const ancestor of binding.ancestors) {
      const task = this.store.getTask(ancestor.taskId);
      if (!task || task.inputVersion !== ancestor.inputVersion ||
          task.status === "CANCELLED" || task.status === "FAILED") return false;
    }
    return this.childNodeSatisfied(binding.taskId);
  }

  /** Validate a `task:<taskId>` dependency against the existing tree before
   * anything is written: same project, current generation, no cycle back to
   * the submitting parent or its ancestors, within the parent's authority. */
  private validateExternalDependency(parent: TaskRecord, ref: string): void {
    const targetId = ref.slice("task:".length);
    const target = this.store.getTask(targetId);
    if (!target || !this.store.getChildSlot(targetId)) {
      throw new Error(`unknown dependency '${ref}'`);
    }
    if (this.childTreeRootId(targetId) !== this.childTreeRootId(parent.taskId)) {
      throw new Error(`dependency '${ref}' is outside this goal tree`);
    }
    const chain = this.childSlotChain(targetId);
    for (const slot of chain) {
      const ancestor = this.store.getTask(slot.parentTaskId);
      if (!ancestor || ancestor.inputVersion !== slot.parentInputVersion ||
          ancestor.status === "CANCELLED" || ancestor.status === "FAILED") {
        throw new Error(`dependency '${ref}' belongs to a superseded plan generation`);
      }
    }
    const forbidden = new Set([parent.taskId,
      ...this.childSlotChain(parent.taskId).map((slot) => slot.parentTaskId)]);
    if (forbidden.has(targetId)) throw new Error("cyclic child dependencies");
    // The target must not already (transitively) wait on the submitting
    // parent or an ancestor: that parent completes only through this plan.
    const seen = new Set<string>();
    const stack = [targetId];
    while (stack.length) {
      const current = stack.pop()!;
      if (seen.has(current)) continue;
      seen.add(current);
      const slot = this.store.getChildSlot(current);
      if (!slot) continue;
      for (const binding of this.parseDependencyBindings(slot)) {
        if (forbidden.has(binding.taskId)) throw new Error("cyclic child dependencies");
        stack.push(binding.taskId);
      }
      // A planning node also waits on its children for completion.
      const task = this.store.getTask(current);
      if (task) {
        for (const child of this.store.listChildSlots(current, task.inputVersion)) {
          if (forbidden.has(child.taskId)) throw new Error("cyclic child dependencies");
          stack.push(child.taskId);
        }
      }
    }
    const parentScope = AuthScopeSchema.parse(JSON.parse(parent.authScopeJson));
    const targetScope = AuthScopeSchema.parse(JSON.parse(target.authScopeJson));
    if (!scopeWithin(targetScope, parentScope)) {
      throw new Error(`dependency '${ref}' exceeds parent authorization`);
    }
  }

  private admitChildPlanTx(parent: TaskRecord, proposed: ChildTaskSpec[], proposedLimits: ChildPlanLimits,
    source: ChildPlanSource | null, now: string): void {
    const plan = normalizeChildPlan(proposed, AuthScopeSchema.parse(JSON.parse(parent.authScopeJson)));
    const limits = childPlanLimits(this.store.getTaskChildPlanLimits(parent.taskId) ?? {}, proposedLimits);
    const specJson = JSON.stringify(plan);
    const existing = this.store.getChildPlan(parent.taskId, parent.inputVersion);
    if (existing) {
      const prior = this.store.getChildPlanControl(parent.taskId, parent.inputVersion);
      if (existing.specJson !== specJson || JSON.stringify(prior?.limits ?? {}) !== JSON.stringify(limits) ||
          (prior && JSON.stringify(prior.source) !== JSON.stringify(source))) {
        throw new RouterConflictError("child plan already fixed for this input version");
      }
      return;
    }

    // Validate the whole tree before writing anything: nested budgets must
    // tighten (never raise) ancestor ceilings, and external dependencies
    // must resolve inside this project. Admission runs in a savepoint, so a
    // rejection never leaves half a tree.
    const effectiveLimits = new Map<string, ChildPlanLimits>();
    const effectiveOwners = new Map<string, GoalOwnerRecord>();
    const rootAuth = this.store.monetaryBudget?.getLatestAuthorization(this.monetaryRootTaskId(parent.taskId));
    const validateLevel = (nodes: NormalizedChildTaskSpec[], ceiling: ChildPlanLimits, parentOwner?: GoalOwnerRecord) => {
      for (const node of nodes) {
        if (node.exclusiveWriteResources && (!this.store.childStarts || !this.store.dispatchRecovery)) {
          throw new Error("exclusive write-resource scheduling requires durable child-start receipts");
        }
        if (node.monetaryMaxSpend) {
          if (!rootAuth) {
            throw new Error("child monetaryMaxSpend requires root task monetaryBudget configuration");
          }
          if (node.monetaryMaxSpend.costUnit !== rootAuth.costUnit) {
            throw new Error("monetary_currency_mismatch: child monetaryMaxSpend costUnit must match root envelope");
          }
        } else if (rootAuth && node.kind === "task" && rootAuth.defaultAttemptMaxSpend === null) {
          throw new Error("monetary_max_spend_required: leaf child must declare monetaryMaxSpend when defaultAttemptMaxSpend is unset");
        }
        const before = node.ownerReviewBefore;
        if (before && (!parentOwner || Date.parse(before) > Date.parse(parentOwner.reviewBefore))) {
          throw new Error("child may only tighten the inherited goal-owner review deadline");
        }
        if (node.ownerHandoffToParent && (!parentOwner?.handoffUnresolved || !parentOwner.arbitration)) {
          throw new Error("child handoff requires the trusted owning goal's arbitration and handoff opt-in");
        }
        if (node.ownerParentStopHandoff && (node.kind !== "planning" || !node.ownerHandoffToParent ||
            !node.approvalPrompt || node.approvalPrompt.length > 1800 || !node.childPlanLimits?.maxStarts ||
            !parentOwner?.parentNativeReview || !parentOwner.parentNativeRevision || !parentOwner.parentDecision?.useChildApprovalGate)) {
          throw new Error("parent-native handoff requires an explicit own start cap, approved planning edge and trusted verifier");
        }
        const owner = parentOwner && { ...parentOwner, ...(before ? { reviewBefore: before } : {}) };
        if (owner) {
          delete owner.parentNativeApprovalKey;
          delete owner.parentNativeConfiguredStartCap;
          if (!owner.applyAdvice?.useChildApprovalGate) delete owner.applyAdvice;
          delete owner.rootDecisionNotice;
          delete owner.rootDecisionNotifierRevision;
          delete owner.handoffToParent; // An admitted door does not grant the same permission to other edges.
          if (node.ownerHandoffToParent) owner.handoffToParent = true;
          effectiveOwners.set(node.path, owner);
        }
        for (const ref of node.dependsOn) {
          if (ref.startsWith("task:")) this.validateExternalDependency(parent, ref);
        }
        if (node.kind === "planning") {
          const effective = childPlanLimits(ceiling, node.childPlanLimits ?? {});
          effectiveLimits.set(node.path, effective);
          if (node.children) validateLevel(node.children, effective, owner);
        }
      }
    };
    validateLevel(plan, limits, this.store.goalOwners?.getBinding(parent.taskId));

    interface CreatedNode {
      spec: NormalizedChildTaskSpec;
      taskId: string;
      parentTaskId: string;
      parentInputVersion: number;
      parentNode: CreatedNode | null;
      approvalKey: string | null;
    }
    const created: CreatedNode[] = [];
    const byPath = new Map<string, CreatedNode>();

    const admitLevel = (
      parentTask: TaskRecord,
      nodes: NormalizedChildTaskSpec[],
      levelLimits: ChildPlanLimits,
      levelSource: ChildPlanSource | null,
      parentNode: CreatedNode | null,
    ) => {
      // Store each level's spec with paths relative to that planning node,
      // so an identical later proposal to the node itself is idempotent.
      const specPrefix = parentNode ? parentNode.spec.path + "/" : "";
      const stripPrefix = (node: NormalizedChildTaskSpec): NormalizedChildTaskSpec => ({
        ...node,
        path: node.path.startsWith(specPrefix) ? node.path.slice(specPrefix.length) : node.path,
        ...(node.children ? { children: node.children.map(stripPrefix) } : {}),
      });
      this.store.insertChildPlan({
        parentTaskId: parentTask.taskId, parentInputVersion: parentTask.inputVersion,
        specJson: JSON.stringify(nodes.map(stripPrefix)),
      });
      this.store.insertChildPlanControl({
        parentTaskId: parentTask.taskId, parentInputVersion: parentTask.inputVersion,
        limits: levelLimits, source: levelSource,
      });
      const parentPolicy = this.publicReworkPolicy(parentTask.taskId);
      const levelNodes: CreatedNode[] = [];
      for (const child of nodes) {
        const taskId = newId("tsk");
        const approvalKey = child.approvalPrompt ? newId("gate") : null;
        const hasInlinePlan = child.kind === "planning" && child.children !== undefined;
        this.store.insertTask({
          taskId, pluginName: parentTask.pluginName, title: child.title, goal: child.goal, phase: child.phase,
          status: hasInlinePlan ? "VERIFYING" : "OPEN", inputVersion: 1, groupKey: null,
          requiredResourcesJson: parentTask.requiredResourcesJson,
          requiredCapabilitiesJson: parentTask.requiredCapabilitiesJson,
          authScopeJson: JSON.stringify(child.authScope),
          contextJson: JSON.stringify({
            parentTaskId: parentTask.taskId, parentInputVersion: parentTask.inputVersion,
            childKey: child.key, kind: child.kind,
            path: (this.childNodePath(parent.taskId) ? `${this.childNodePath(parent.taskId)}/` : "") + child.path,
            ...(child.metadata !== undefined ? { metadata: child.metadata } : {}),
          }),
          deliverableSpecJson: JSON.stringify(child.deliverableSpec),
          activeAttemptId: null, pendingInputRequestJson: null,
          approvalGateJson: approvalKey ? JSON.stringify({
            key: approvalKey, prompt: child.ownerParentStopHandoff
              ? this.parentNativeApprovalPrompt(child.approvalPrompt!) : child.approvalPrompt!,
            requiredForActions: [child.kind === "planning" ? "dispatch_children" : "dispatch_phase"],
          } satisfies TaskApprovalGate) : null,
          approvedKeysJson: "[]", revokedActionsJson: "[]", createdAt: now, updatedAt: now,
        });
        const owner = effectiveOwners.get(child.path);
        if (owner) this.store.goalOwners!.setBinding(taskId, {
          ...owner, ...(child.ownerParentStopHandoff && approvalKey && child.childPlanLimits?.maxStarts
            ? { parentNativeApprovalKey: approvalKey, parentNativeConfiguredStartCap: child.childPlanLimits.maxStarts } : {}),
        });
        const effectiveReworkPolicy = (() => {
          const policy = child.reworkPolicy ?? parentPolicy;
          if (!policy) return undefined;
          const counts = [parentPolicy?.maxReworks, policy.maxReworks].filter((n): n is number => n !== undefined);
          const cutoffs = [parentPolicy?.reworkBefore, policy.reworkBefore].filter((s): s is string => s !== undefined);
          return {
            ...policy,
            ...(counts.length ? { maxReworks: Math.min(...counts) } : {}),
            ...(cutoffs.length ? { reworkBefore: cutoffs.sort((a, b) => Date.parse(a) - Date.parse(b))[0] } : {}),
          };
        })();
        if (effectiveReworkPolicy) {
          this.store.setTaskReworkPolicy(taskId, effectiveReworkPolicy);
        }
        const node: CreatedNode = {
          spec: child, taskId, parentTaskId: parentTask.taskId,
          parentInputVersion: parentTask.inputVersion, parentNode, approvalKey,
        };
        created.push(node);
        levelNodes.push(node);
        byPath.set(child.path, node);
        if (child.kind === "planning") {
          this.store.setTaskChildPlanLimits(taskId, effectiveLimits.get(child.path) ?? levelLimits);
        }
      }
      for (const node of levelNodes) {
        if (node.spec.kind === "planning" && node.spec.children) {
          admitLevel(this.store.getTask(node.taskId)!, node.spec.children,
            effectiveLimits.get(node.spec.path) ?? levelLimits, null, node);
        }
      }
    };
    admitLevel(parent, plan, limits, source, null);

    // Slots last, once every node exists, so cross-subtree dependencies bind
    // to stable task IDs and the exact ancestor generations admitted here.
    const ancestorBinding = (node: CreatedNode): Array<{ taskId: string; inputVersion: number }> => {
      const ancestors: Array<{ taskId: string; inputVersion: number }> = [];
      let current: CreatedNode | null = node;
      while (current) {
        ancestors.push({ taskId: current.parentTaskId, inputVersion: current.parentInputVersion });
        current = current.parentNode;
      }
      // Above the submitting parent, keep the existing chain generations.
      for (const slot of this.childSlotChain(parent.taskId)) {
        ancestors.push({ taskId: slot.parentTaskId, inputVersion: slot.parentInputVersion });
      }
      return ancestors;
    };
    for (const node of created) {
      const bindings: ChildDependencyBinding[] = node.spec.dependsOn.map((ref) => {
        if (ref.startsWith("task:")) {
          const targetId = ref.slice("task:".length);
          const target = this.store.getTask(targetId)!;
          return {
            ref, taskId: targetId, inputVersion: target.inputVersion,
            ancestors: this.childSlotChain(targetId)
              .map((slot) => ({ taskId: slot.parentTaskId, inputVersion: slot.parentInputVersion })),
          };
        }
        const targetPath = ref.startsWith("/")
          ? ref.slice(1)
          : node.spec.path.includes("/")
            ? `${node.spec.path.slice(0, node.spec.path.lastIndexOf("/"))}/${ref}`
            : ref;
        const target = byPath.get(targetPath)!;
        return { ref, taskId: target.taskId, inputVersion: 1, ancestors: ancestorBinding(target) };
      });
      this.store.insertChildSlot({
        parentTaskId: node.parentTaskId, parentInputVersion: node.parentInputVersion,
        childKey: node.spec.key, taskId: node.taskId,
        dependenciesJson: JSON.stringify(bindings), approvalKey: node.approvalKey,
      });
      if (node.approvalKey) this.insertNotificationTx({
        idempotencyKey: `child_approval:${node.taskId}`, taskId: node.taskId, kind: "needs_input",
        summary: node.spec.ownerParentStopHandoff
          ? this.parentNativeApprovalPrompt(node.spec.approvalPrompt!) : node.spec.approvalPrompt!,
        details: {
          parentTaskId: node.parentTaskId, parentInputVersion: node.parentInputVersion,
          childKey: node.spec.key, approvalKey: node.approvalKey,
        },
      }, now);
      if (node.spec.kind === "planning" && node.spec.children === undefined) {
        // Event-driven planning: the policy gets a trigger for this node and
        // may propose the next level; Workers never receive planning nodes.
        this.enqueueTriggerTx(node.taskId, "task_created", `planning:${node.taskId}:v1`,
          `Plan ${node.spec.key}`, { kind: "planning_node", path: node.spec.path }, now);
      }
    }
    this.store.updateTask(parent.taskId, { status: "VERIFYING", updatedAt: now });
  }

  private verifiedChildAttempt(taskId: string): AttemptRecord | undefined {
    const task = this.store.getTask(taskId);
    if (!task || task.status !== "COMPLETED" || task.activeAttemptId) return;
    const attempt = this.getCurrentVerifiableAttempt(task, this.store.listAttemptsByTask(taskId));
    if (attempt?.status === "COMPLETED" &&
        attempt.dispatchedInputVersion === task.inputVersion &&
        safeParseJson<AttemptResultPayload | null>(attempt.resultJson, null)?.inputVersion === task.inputVersion &&
        safeParseJson<VerificationDecision | null>(attempt.verificationJson, null)?.status === "verified") return attempt;
    const recovered = this.adoptedDeliveredResult(task);
    return recovered && this.store.getAttempt(recovered.binding.attemptId);
  }

  private childParentIsCurrent(slot: ChildSlotRecord): boolean {
    // Every ancestor generation must still be current: superseding or
    // cancelling any planning ancestor inactivates the whole subtree.
    for (const link of this.childSlotChain(slot.taskId)) {
      const parent = this.store.getTask(link.parentTaskId);
      if (!parent || parent.inputVersion !== link.parentInputVersion ||
          parent.status === "CANCELLED" || parent.status === "FAILED" || parent.status === "COMPLETED") {
        return false;
      }
    }
    return true;
  }

  private currentChildPlanSource(parent: TaskRecord): ChildPlanSource | null {
    const attempt = this.getCurrentVerifiableAttempt(parent, this.store.listAttemptsByTask(parent.taskId));
    if (!attempt || attempt.status !== "COMPLETED" || attempt.dispatchedInputVersion !== parent.inputVersion ||
        safeParseJson<AttemptResultPayload | null>(attempt.resultJson, null)?.inputVersion !== parent.inputVersion) return null;
    return {
      attemptId: attempt.attemptId,
      inputVersion: parent.inputVersion,
      snapshotSha256: crypto.createHash("sha256").update(JSON.stringify([attempt.resultJson, attempt.verificationJson])).digest("hex"),
    };
  }

  /** All descendant slots under one plan generation, across nested plans. */
  private descendantChildSlots(parentTaskId: string, version: number): ChildSlotRecord[] {
    const out: ChildSlotRecord[] = [];
    const seen = new Set<string>();
    const walk = (taskId: string, planVersion: number) => {
      for (const slot of this.store.listChildSlots(taskId, planVersion)) {
        if (seen.has(slot.taskId)) continue;
        seen.add(slot.taskId);
        out.push(slot);
        for (const subPlan of this.store.listChildPlans(slot.taskId)) {
          walk(slot.taskId, subPlan.parentInputVersion);
        }
      }
    };
    walk(parentTaskId, version);
    return out;
  }

  private childPlanCapacity(parentTaskId: string, version: number) {
    const control = this.store.getChildPlanControl(parentTaskId, version);
    const limits = control?.limits ?? {};
    // Budgets cover the whole subtree: a root maxStarts/maxConcurrent caps
    // every descendant leaf start, not only direct children.
    const dispatches = this.descendantChildSlots(parentTaskId, version)
      .flatMap((slot) => this.store.listAttemptsByTask(slot.taskId).map((attempt) => ({
        attemptId: attempt.attemptId, taskId: attempt.taskId, workerId: attempt.workerId,
        status: attempt.status, exposed: this.store.getChildDispatchExposure(attempt.attemptId),
      })));
    const terminal = new Set<AttemptStatus>(["COMPLETED", "FAILED", "CANCELLED"]);
    const reservations = dispatches.filter((dispatch) => !terminal.has(dispatch.status));
    const used = dispatches.filter((dispatch) => !terminal.has(dispatch.status) || dispatch.exposed !== false).length;
    return {
      limits, source: control?.source ?? null, startsUsed: used,
      startsRemaining: limits.maxStarts === undefined ? null : Math.max(0, limits.maxStarts - used),
      concurrencyUsed: reservations.length, reservations,
    };
  }

  private childWriteResources(slot: ChildSlotRecord): ChildWriteResources | undefined {
    const plan = this.store.getChildPlan(slot.parentTaskId, slot.parentInputVersion);
    return safeParseJson<NormalizedChildTaskSpec[]>(plan?.specJson, [])
      .find(child => child.key === slot.childKey)?.exclusiveWriteResources;
  }

  private childWriteBlockers(slot: ChildSlotRecord): string[] {
    const lease = this.childWriteResources(slot);
    const store = this.store.childStarts;
    const task = this.store.getTask(slot.taskId);
    const scope = safeParseJson<z.infer<typeof AuthScopeSchema> | null>(task?.authScopeJson, null);
    if (!lease) return store && scope?.mode === "write_scoped"
      ? store.conflicts(scope.allowedResources).map(resource=>`write_resource_conflict:${resource}`) : [];
    if (!store) return ["write_resource_store_unavailable"];
    if (scope?.mode !== "write_scoped" || lease.resources.some(resource => !scope.allowedResources.includes(resource)))
      return ["write_resource_authorization_changed"];
    if (store.clock(this.nowFn().getTime()) >= Date.parse(this.childPlanStartBefore(slot)!)) return ["write_resource_start_window_closed"];
    return store.conflicts(lease.resources,true).map(resource=>`write_resource_conflict:${resource}`);
  }

  private effectiveChildWriteLease(slot: ChildSlotRecord): ChildWriteResources | undefined {
    const declaration = this.childWriteResources(slot);
    return declaration && {resources: declaration.resources, startBefore: this.childPlanStartBefore(slot)!};
  }

  private childStartProof(slot: ChildSlotRecord, attempt: AttemptRecord, assignmentId: string, now: string): ChildStartReceipt {
    const writeLease = this.effectiveChildWriteLease(slot);
    return {
      operationId: attempt.attemptId, attemptId: attempt.attemptId, assignmentId,
      taskId: attempt.taskId, inputVersion: attempt.dispatchedInputVersion, workerId: attempt.workerId,
      reservedAt: now, outcome: "reserved",
      budgets: this.childSlotChain(slot.taskId).map(link => {
        const {limits, startsUsed, startsRemaining, concurrencyUsed} = this.childPlanCapacity(link.parentTaskId, link.parentInputVersion);
        const plan = this.store.getChildPlan(link.parentTaskId, link.parentInputVersion)!;
        return {parentTaskId: link.parentTaskId, parentInputVersion: link.parentInputVersion,
          planSha256: this.childPlanSha256(link.parentTaskId, link.parentInputVersion, plan.specJson),
          limits, startsUsed, startsRemaining, concurrencyUsed};
      }),
      ...(writeLease ? {writeLease} : {}),
    };
  }

  childStartOutcome(taskId: string, inputVersion: number, operationId: string) {
    return this.store.transaction(() => {
      const receipt = this.store.childStarts?.get(operationId);
      if (!receipt || receipt.taskId !== taskId) throw new RouterNotFoundError("child start operation not found");
      if (receipt.inputVersion !== inputVersion) throw new RouterConflictError("child start input version mismatch");
      const attempt = this.store.getAttempt(receipt.attemptId)!;
      return {receipt, state: {status: attempt.status, exposed: this.store.getChildDispatchExposure(attempt.attemptId)}};
    });
  }

  private writeLeasePacket(attempt: AttemptRecord | undefined): TaskPacket["childWriteLease"] {
    return safeParseJson<TaskPacket | null>(attempt?.packetJson, null)?.childWriteLease;
  }

  private childWriteLifecycleError(att: AttemptRecord, msg: WorkerToRouterMessage): string | undefined {
    const lease = this.writeLeasePacket(att);
    if (!lease) return;
    const task = this.store.getTask(att.taskId);
    const receipt = this.store.childStarts?.get(att.attemptId);
    if (!task || task.activeAttemptId!==att.attemptId || task.inputVersion!==att.dispatchedInputVersion ||
        receipt?.taskId!==att.taskId || receipt.inputVersion!==att.dispatchedInputVersion ||
        ("taskId" in msg && msg.taskId !== att.taskId) || this.store.getChildDispatchExposure(att.attemptId) !== true ||
        ["COMPLETED","FAILED","CANCELLED"].includes(att.status))
      return "write lease is not current for this execution";
    if (msg.type === "attempt.accept") {
      const row = this.store.getMessage(msg.inReplyTo);
      if (task.activeAttemptId !== att.attemptId || task.inputVersion !== att.dispatchedInputVersion ||
          att.acceptedInputVersion !== 0 || att.executionHandle !== null ||
          (!["DISPATCHING","NEEDS_RECONCILE"].includes(att.status) && !(att.status==="UNKNOWN" && msg.accepted)) ||
          row?.workerId !== att.workerId || row.attemptId !== att.attemptId || row.taskId!==att.taskId ||
          row.direction !== "outbound" || row.msgType !== "attempt.assign" || row.messageId!==receipt.assignmentId ||
          !isDeepStrictEqual(safeParseJson<AttemptAssignMessage|null>(row.payloadJson,null)?.packet,safeParseJson(att.packetJson,null)) ||
          !["pending","sent"].includes(row.deliveryState) ||
          (msg.accepted ? !msg.executionHandle?.trim() : msg.executionHandle!==undefined)) return "write lease acceptance requires exact assignment";
    } else if (msg.type === "attempt.query_response") {
      const row = this.store.getMessage(msg.inReplyTo);
      const request=safeParseJson<AttemptQueryMessage|null>(row?.payloadJson,null);
      const canLearnHandle = att.executionHandle===null && att.acceptedInputVersion===0 &&
        ["DISPATCHING","NEEDS_RECONCILE","UNKNOWN","CANCEL_REQUESTED"].includes(att.status) &&
        request?.executionHandle===undefined;
      if (!this.isCurrentAttemptQuery(att.workerId,msg) || row?.taskId!==att.taskId ||
          request?.taskId!==att.taskId || request.attemptId!==att.attemptId || !msg.querySupported ||
          (msg.found && (!msg.executionHandle?.trim() || msg.inputVersion!==att.dispatchedInputVersion ||
            (!canLearnHandle && (msg.executionHandle!==att.executionHandle || att.acceptedInputVersion!==att.dispatchedInputVersion)))) ||
          (msg.result && (!msg.found || msg.state!=="completed" || !msg.resultMessageId ||
            msg.result.inputVersion!==att.dispatchedInputVersion)))
        return "write lease query must bind the original execution";
    } else if (msg.type === "attempt.cancel_ack") {
      const row = this.store.getMessage(msg.inReplyTo);
      if (row?.workerId !== att.workerId || row.attemptId !== att.attemptId || row.direction !== "outbound" ||
          row.msgType !== "attempt.cancel" || att.status !== "CANCEL_REQUESTED")
        return "write lease cancellation requires exact pending cancel";
    } else if (task.activeAttemptId !== att.attemptId || task.inputVersion !== att.dispatchedInputVersion ||
        !att.executionHandle || att.acceptedInputVersion !== att.dispatchedInputVersion ||
        ("executionHandle" in msg && msg.executionHandle !== undefined && msg.executionHandle !== att.executionHandle)) {
      return "write lease report must bind current execution and input";
    }
    if (msg.type === "attempt.result" && msg.inputVersion !== att.dispatchedInputVersion) return "write lease result input mismatch";
  }

  private childPlanStartBefore(slot: ChildSlotRecord): string | undefined {
    // The earliest cutoff on any ancestor plan binds the leaf.
    let earliest: string | undefined = this.childWriteResources(slot)?.startBefore;
    for (const link of this.childSlotChain(slot.taskId)) {
      const startBefore = this.store.getChildPlanControl(link.parentTaskId, link.parentInputVersion)?.limits.startBefore;
      if (startBefore && (!earliest || Date.parse(startBefore) < Date.parse(earliest))) earliest = startBefore;
    }
    return earliest;
  }

  private childStartWindowClosed(startBefore: string | undefined, now = this.nowFn().getTime()): boolean {
    return startBefore !== undefined && now >= Date.parse(startBefore);
  }

  private childPlanNewDispatchBlockers(slot: ChildSlotRecord): string[] {
    const blockers = new Set<string>(this.childWriteBlockers(slot));
    for (const link of this.childSlotChain(slot.taskId)) {
      const control = this.store.getChildPlanControl(link.parentTaskId, link.parentInputVersion);
      if (!control) continue;
      if (this.childStartWindowClosed(control.limits.startBefore)) blockers.add("start_window_closed");
      if (control.limits.maxConcurrent === undefined && control.limits.maxStarts === undefined) continue;
      const capacity = this.childPlanCapacity(link.parentTaskId, link.parentInputVersion);
      if (capacity.startsRemaining === 0) blockers.add("start_budget_exhausted");
      if (capacity.limits.maxConcurrent !== undefined && capacity.concurrencyUsed >= capacity.limits.maxConcurrent) {
        blockers.add("plan_concurrency_limit");
      }
    }
    const monetaryStore = this.store.monetaryBudget;
    if (monetaryStore) {
      const rootTaskId = this.monetaryRootTaskId(slot.taskId);
      const auth = monetaryStore.getLatestAuthorization(rootTaskId);
      const task = this.store.getTask(slot.taskId);
      if (auth && task && !this.isPlanningNode(slot.taskId)) {
        const nowMs = this.monetaryNow(rootTaskId, false);
        for (const blocker of this.monetaryEnvelopeBlockers(rootTaskId, auth, nowMs)) {
          blockers.add(blocker);
        }
        const req = this.requiredAttemptMonetarySpend(task, auth);
        if (!req) {
          blockers.add("monetary_max_spend_required");
        } else if (req.costUnit !== auth.costUnit) {
          blockers.add("monetary_currency_mismatch");
        } else if (this.monetaryUnblockedHeadroom(monetaryStore.listReservations(rootTaskId), auth.capAmount) < req.maxAmount) {
          blockers.add("monetary_budget_exhausted");
        }
      }
    }
    return [...blockers];
  }

  private workerCanExposeChildDispatch(workerId: string, taskId: string): boolean {
    const worker = this.store.getWorker(workerId);
    const task = this.store.getTask(taskId);
    if (!worker?.online || !task || !this.workerMatchesTaskRequirements(worker, task)) return false;
    const caps = safeParseJson<WorkerCapabilities | null>(worker.capabilitiesJson, null);
    const alreadyExposed = this.store.listActiveAttemptsForWorker(workerId)
      .filter((attempt) => this.store.getChildDispatchExposure(attempt.attemptId) !== false)
      .length;
    return !!caps && alreadyExposed < caps.maxConcurrency;
  }

  private queuedOwnerRework(task: TaskRecord, inputVersion = task.inputVersion): TaskDecisionRecord | undefined {
    if (!this.store.goalOwners?.getBinding(task.taskId)?.applyAdvice) return undefined;
    return this.store.listDecisionsByTask(task.taskId).find((entry) => entry.status === "applied" &&
      entry.proposedAction === "rework" && entry.triggerKind === "goal_owner_review" &&
      entry.inputVersion + 1 === inputVersion && entry.actionKey === `goal_owner_apply:${entry.triggerId}`);
  }

  private ownerReworkUnexposed(attempt: AttemptRecord): boolean {
    if (this.store.getChildDispatchExposure(attempt.attemptId) === true) return false;
    const task = this.store.getTask(attempt.taskId);
    return !!task && !!this.queuedOwnerRework(task, attempt.dispatchedInputVersion);
  }

  private ownerReworkDispatchBlocker(task: TaskRecord, applied: TaskDecisionRecord): string | undefined {
    const lease = this.store.goalOwners?.getCase(applied.triggerId);
    const { dispatch } = safeParseJson<{ dispatch?: { authority: string; before: number } }>(applied.payloadJson, {});
    const config = this.continuationConfig(task.taskId);
    const recovery = this.store.continuation?.getContinuationRecovery(task.taskId);
    if (recovery?.triggerId === applied.triggerId && recovery.inputVersion === task.inputVersion) {
      if (recovery.action.kind === "review_existing_permissions") return "continuation_not_authorized";
      if (recovery.action.kind === "review_goal" && recovery.action.reason === "deadline") return "continuation_deadline";
    }
    if (!dispatch || !config || !lease?.owner.applyAdvice ||
        !isDeepStrictEqual(this.store.goalOwners?.getBinding(task.taskId), lease.owner) ||
        dispatch.authority !== this.goalReviewAuthorityBinding(task) ||
        !this.dynamicDispatchAuthorized(task)) return "continuation_not_authorized";
    const plugin = this.plugins.getWorkPlugin(task.pluginName);
    const executor = this.plugins.getContinuationExecutor(lease.owner.executor);
    const verifier = plugin && this.plugins.getTrustedVerifierPrincipal(plugin);
    const owner = executor && this.plugins.getTrustedOwnerPrincipal(executor);
    const result = this.store.getAttempt(lease.attemptId);
    if (!isDeepStrictEqual(verifier, lease.verifier) || owner?.principalId !== lease.owner.principalId ||
        owner?.revision !== lease.owner.revision || !result || result.taskId !== task.taskId ||
        crypto.createHash("sha256").update(JSON.stringify([result.resultJson, result.verificationJson])).digest("hex") !== lease.snapshotSha256 ||
        crypto.createHash("sha256").update(result.evidenceJson).digest("hex") !== lease.evidenceSha256) return "continuation_not_authorized";
    return this.continuationNow(config.rootTaskId) >= dispatch.before ? "continuation_deadline" : undefined;
  }

  private blockQueuedOwnerReworkTx(task: TaskRecord, applied: TaskDecisionRecord, reason: string, now: string): void {
    const recovery = this.continuationRecoveryAction(task, reason, applied.triggerId);
    if (recovery && this.store.continuation?.getContinuationRecovery(task.taskId)?.triggerId !== applied.triggerId) {
      this.recordContinuationRecovery(task, recovery, now, applied.triggerId);
    }
  }

  private retireBlockedOwnerReworkReservationsTx(now: string): void {
    for (const attempt of this.store.listAttemptsByStatuses(["DISPATCHING"])) {
      if (this.store.getChildDispatchExposure(attempt.attemptId) !== false) continue;
      const task = this.store.getTask(attempt.taskId);
      if (!task || task.activeAttemptId !== attempt.attemptId) continue;
      const rework = this.queuedOwnerRework(task, attempt.dispatchedInputVersion);
      const reason = rework && this.ownerReworkDispatchBlocker(task, rework);
      if (!rework || !reason) continue;
      this.blockQueuedOwnerReworkTx(task, rework, reason, now);
      this.store.updateAttempt(attempt.attemptId, { status: "CANCELLED", error: reason, updatedAt: now });
      for (const message of this.store.listPendingOutboundMessages(attempt.workerId)) {
        if (message.msgType === "attempt.assign" && message.attemptId === attempt.attemptId) {
          this.store.updateMessageDelivery(message.messageId, "rejected", reason, now);
        }
      }
      this.store.updateTask(task.taskId, { status: "OPEN", activeAttemptId: null, updatedAt: now });
    }
  }

  // Avoid exposing a queued private assignment after access or the execution
  // contract changes, including HTTP catch-up and a replacement Worker.
  private agentDispatchAllowed(task: TaskRecord, packet?: TaskPacket): boolean {
    if (!privateTask(task.taskId)) return true;
    try {
      const { taskId } = task;
      const context = JSON.parse(task.contextJson);
      const route = context.agent?.route;
      if (!route?.execution && !route?.ownership) return true;
      const origin = this.store.returns?.destination(taskId);
      const agent = origin && this.returnHost?.agent(origin);
      if (!agent || !this.returnHost!.permitsAgent(taskId) || !agent.current(context, taskId) ||
          !isDeepStrictEqual(JSON.parse(task.requiredResourcesJson), [route.execution ?? agent.work.name])) return false;
      if (!packet) return true;
      const attempt = this.store.getAttempt(packet.attemptId);
      const worker = attempt && this.store.getWorker(attempt.workerId);
      return task.status === "DISPATCHING" && task.activeAttemptId === packet.attemptId &&
        task.inputVersion === packet.inputVersion && !!worker && this.workerMatchesTaskRequirements(worker, task) &&
        isDeepStrictEqual(packet.context, context) && isDeepStrictEqual(JSON.parse(attempt.packetJson), packet);
    } catch { return false; }
  }

  private canDeliverChildAssignment(taskId: string, packet?: TaskPacket): boolean {
    const task = this.store.getTask(taskId);
    if (task && packet && (!this.followUps.canDispatch(task, packet) || !this.agentDispatchAllowed(task, packet))) return false;
    if(packet){
      const att=this.store.getAttempt(packet.attemptId);
      if (packet.childWriteLease || this.writeLeasePacket(att)) {
        const receipt = this.store.childStarts?.get(packet.attemptId);
        const slot = task && this.store.getChildSlot(taskId);
        if (!att || !task || !slot || !receipt?.writeLease ||
            att.status !== "DISPATCHING" || task.status !== "DISPATCHING" || task.activeAttemptId !== att.attemptId ||
            task.inputVersion !== packet.inputVersion || att.taskId !== taskId ||
            !isDeepStrictEqual(packet,safeParseJson(att.packetJson,null)) ||
            !isDeepStrictEqual(receipt.writeLease.resources,this.childWriteResources(slot)?.resources) ||
            !isDeepStrictEqual(packet.childWriteLease,{...receipt.writeLease,operationId:receipt.operationId}) ||
            !isDeepStrictEqual(packet.authScope,safeParseJson(task.authScopeJson,null)) ||
            (this.store.childStarts?.clock(this.nowFn().getTime()) ?? Infinity) >= Math.min(
              Date.parse(receipt.writeLease.startBefore), Date.parse(this.childPlanStartBefore(slot)!))) return false;
      }
      if(packet.nativeResultProtectionSha256 || this.protectedNativePacket(att)){
        if(!att || !task || att.status!=="DISPATCHING" || task.activeAttemptId!==att.attemptId ||
            !isDeepStrictEqual(safeParseJson(att.packetJson,null),packet) ||
            !this.nativeRecoveryEligible(task,att.workerId) ||
            packet.nativeResultProtectionSha256!==this.nativeProtectionSnapshot(task) ||
            !isDeepStrictEqual(packet.nativeResultReviewer,this.nativeReviewer(task)))return false;
      }
      if(packet.capabilityGrants?.length || this.attemptGrantPacket(att)){
        if(!att || !task || att.status!=="DISPATCHING" || task.activeAttemptId!==att.attemptId ||
            !isDeepStrictEqual(safeParseJson(att.packetJson,null),packet) || !this.grantPacketCurrent(task,att,packet)) return false;
      }
      if (packet.monetaryReservation || this.monetaryReservationPacket(att)) {
        if (!att || !task || att.status !== "DISPATCHING" || task.status !== "DISPATCHING" ||
            task.activeAttemptId !== att.attemptId || task.inputVersion !== packet.inputVersion ||
            att.taskId !== taskId || !isDeepStrictEqual(safeParseJson(att.packetJson, null), packet) ||
            !this.monetaryReservationDeliveryCurrent(taskId, att, packet)) return false;
      }
    }
    // Recovery-derived reservations cannot bypass later permission changes at
    // any transport handoff (including a delayed or replayed assignment).
    if (packet && this.store.dispatchRecovery?.hasRecoveredInput(taskId,packet.inputVersion)) {
      const attempt=this.store.getAttempt(packet.attemptId);
      if (!attempt || attempt.taskId!==taskId || attempt.status!=="DISPATCHING" ||
          attempt.phase!==packet.phase || attempt.dispatchedInputVersion!==packet.inputVersion ||
          !isDeepStrictEqual(safeParseJson(attempt.packetJson,null),packet) || !task || task.status!=="DISPATCHING" || task.activeAttemptId!==packet.attemptId ||
          task.inputVersion!==packet.inputVersion || !this.ordinaryDispatchRecovery(task) ||
          !this.dynamicDispatchAuthorized(task) || !this.recoveredDispatchProofsCurrent(taskId,packet.inputVersion) ||
          !isDeepStrictEqual(safeParseJson(task.authScopeJson,null),packet.authScope)) return false;
    }
    const rework = task && this.queuedOwnerRework(task, packet?.inputVersion);
    if (task && rework && ((packet && (task.inputVersion !== packet.inputVersion ||
        task.activeAttemptId !== packet.attemptId)) || this.ownerReworkDispatchBlocker(task, rework))) return false;
    const slot = this.store.getChildSlot(taskId);
    if (!slot) return true;
    return !!task && task.status !== "CANCELLED" && this.childBlockers(task, slot).length === 0 &&
      !this.childStartWindowClosed(this.childPlanStartBefore(slot));
  }

  private childReviewSnapshot(task: TaskRecord): ChildReviewSnapshot | null {
    const slot = this.store.getChildSlot(task.taskId);
    if (!slot || !this.childParentIsCurrent(slot) || task.status !== "VERIFYING" || task.activeAttemptId) return null;
    const snapshot = this.currentChildPlanSource(task);
    const attempt = snapshot && this.store.getAttempt(snapshot.attemptId);
    if(attempt && !this.nativeAdoptedSourceCurrent(task,attempt))return null;
    const status = attempt && safeParseJson<VerificationDecision | null>(attempt.verificationJson, null)?.status;
    return status === "needs_review" || status === "rejected" ? snapshot : null;
  }

  private matchesChildReview(task: TaskRecord, snapshot: ChildReviewSnapshot): boolean {
    const current = this.childReviewSnapshot(task);
    return !!current && current.inputVersion === snapshot.inputVersion &&
      current.attemptId === snapshot.attemptId && current.snapshotSha256 === snapshot.snapshotSha256;
  }

  private childReviewPermissionBlockers(task: TaskRecord, parent: TaskRecord, source?: string): string[] {
    const plugin = this.plugins.getWorkPlugin(task.pluginName);
    const blockers: string[] = [];
    if (source !== undefined && (!plugin?.onEvent || !plugin.childReviewSources?.includes(source))) blockers.push("child_review_not_enabled");
    for (const record of [task, parent]) {
      if (safeParseJson<DecisionActionKind[]>(record.revokedActionsJson, []).includes("rework")) blockers.push("rework_revoked");
      const gate = safeParseJson<TaskApprovalGate | null>(record.approvalGateJson, null);
      if (gate?.requiredForActions.includes("rework") && !safeParseJson<string[]>(record.approvedKeysJson, []).includes(gate.key)) {
        blockers.push(record === parent ? "parent_rework_approval_required" : "rework_approval_required");
      }
    }
    return [...new Set(blockers)];
  }

  private canNotifyChildReview(task: TaskRecord, source: string): boolean {
    const slot = this.store.getChildSlot(task.taskId);
    if (!slot || !this.childParentIsCurrent(slot)) return false;
    const parent = this.store.getTask(slot.parentTaskId)!;
    const plugin = this.plugins.getWorkPlugin(task.pluginName);
    return !!plugin?.onEvent && !!plugin.childReviewSources?.includes(source) &&
      this.computeAllowedActions(task, undefined).includes("notify") &&
      this.computeAllowedActions(parent, undefined).includes("notify");
  }

  private childReviewNoticeIsCurrent(payload: NotificationPayload): boolean {
    const guard = ChildReviewNoticeGuardSchema.safeParse(payload.details?.childReviewGuard);
    const task = this.store.getTask(payload.taskId);
    return !!task && guard.success && this.matchesChildReview(task, guard.data.snapshot) &&
      this.canNotifyChildReview(task, guard.data.source);
  }

  private childReviewReworkBlockers(task: TaskRecord, source: string): string[] {
    const slot = this.store.getChildSlot(task.taskId)!;
    const parent = this.store.getTask(slot.parentTaskId)!;
    return [...new Set([
      ...this.childBlockers(task, slot),
      ...this.childReviewPermissionBlockers(task, parent, source),
      ...(this.describeReworkBudget(task)?.blockers ?? []),
      // Concurrency is a queue condition, whereas an exhausted start budget cannot be exceeded.
      ...this.childPlanNewDispatchBlockers(slot).filter((reason) =>
        reason !== "plan_concurrency_limit" &&
        reason !== "monetary_budget_exhausted" &&
        !reason.startsWith("write_resource_conflict:")),
    ])];
  }

  private childBlockers(task: TaskRecord, slot: ChildSlotRecord): string[] {
    if (!this.childParentIsCurrent(slot)) return ["parent_inactive_or_superseded"];
    const blockers: string[] = [];
    const review = safeParseJson<{ childReviewRework?: { source: string } }>(task.contextJson, {}).childReviewRework;
    if (review) {
      const parent = this.store.getTask(slot.parentTaskId)!;
      blockers.push(...this.childReviewPermissionBlockers(task, parent, review.source));
    }
    if (safeParseJson<DecisionActionKind[]>(task.revokedActionsJson, []).includes("dispatch_phase")) {
      blockers.push("dispatch_revoked");
    }
    // Walk every ancestor: an unapproved, revoked, out-of-scope, or
    // dependency-blocked planning ancestor blocks its whole subtree, with
    // the reason kept explainable on the leaf.
    for (const link of this.childSlotChain(slot.taskId)) {
      const parent = this.store.getTask(link.parentTaskId)!;
      const child = this.store.getTask(link.taskId)!;
      if (safeParseJson<DecisionActionKind[]>(parent.revokedActionsJson, []).includes("dispatch_children")) {
        blockers.push("dispatch_revoked");
      }
      const parentGate = safeParseJson<TaskApprovalGate | null>(parent.approvalGateJson, null);
      if (parentGate?.requiredForActions.includes("dispatch_children") &&
          !safeParseJson<string[]>(parent.approvedKeysJson, []).includes(parentGate.key)) {
        blockers.push("parent_approval_required");
      }
      if (!scopeWithin(AuthScopeSchema.parse(JSON.parse(child.authScopeJson)),
          AuthScopeSchema.parse(JSON.parse(parent.authScopeJson)))) {
        blockers.push("authorization_no_longer_within_parent");
      }
      if (link.approvalKey && !safeParseJson<string[]>(child.approvedKeysJson, []).includes(link.approvalKey)) {
        blockers.push("approval_required");
      }
      for (const binding of this.parseDependencyBindings(link)) {
        if (!this.dependencySatisfied(binding)) blockers.push(`dependency:${binding.ref}`);
      }
    }
    return [...new Set(blockers)];
  }

  private childQueryCutoffBlocker(task: TaskRecord, slot: ChildSlotRecord): string[] {
    if (task.activeAttemptId && this.store.getChildDispatchExposure(task.activeAttemptId) !== false) return [];
    return this.childStartWindowClosed(this.childPlanStartBefore(slot)) ? ["start_window_closed"] : [];
  }

  private childPlanSha256(parentTaskId: string, parentInputVersion: number, specJson: string): string {
    let spec: unknown;
    try { spec = JSON.parse(specJson); } catch { spec = specJson; }
    return crypto.createHash("sha256")
      .update(JSON.stringify({ parentTaskId, parentInputVersion, spec }))
      .digest("hex");
  }

  /**
   * Explicit operator grant of starts to an existing, immutable child plan.
   * The grant only raises the plan's total start budget (to the exact
   * authorized `maxStarts`); children, dependencies, goals and scopes are
   * never touched, concurrency and the start window can only be retained
   * or narrowed, and an expired window cannot be revived. Replaying the
   * same idempotency key with the same request returns the durable grant.
   */
  grantChildPlanStarts(taskId: string, rawReq: GrantChildPlanStartsRequest): GrantChildPlanStartsResult {
    const req = GrantChildPlanStartsRequestSchema.parse(rawReq);
    const now = this.nowIso();
    const txOut = this.store.transaction((): { grant: ChildPlanStartGrant; idempotent: boolean } => {
      const parent = this.store.getTask(taskId);
      if (!parent) throw new RouterNotFoundError(`task '${taskId}' not found`);
      if (!this.store.getChildPlanStartGrant || !this.store.insertChildPlanStartGrant ||
          !this.store.updateChildPlanControlLimits) {
        throw new RouterConflictError("child plan start grants are unavailable with this store");
      }
      const existing = this.store.getChildPlanStartGrant(taskId, req.childPlanVersion, req.idempotencyKey);
      if (existing) {
        if (!isDeepStrictEqual(existing.request, req)) {
          throw new RouterConflictError("conflicting child plan start grant for idempotency key");
        }
        return { grant: existing, idempotent: true };
      }
      if (req.expectedInputVersion !== parent.inputVersion || req.childPlanVersion !== req.expectedInputVersion) {
        throw new RouterConflictError("stale parent input version for child plan start grant");
      }
      if (parent.status === "CANCELLED" || parent.status === "FAILED" || parent.status === "COMPLETED") {
        throw new RouterConflictError(`cannot grant starts to child plan of task '${taskId}' in status '${parent.status}'`);
      }
      const plan = this.store.getChildPlan(taskId, req.childPlanVersion);
      if (!plan) throw new RouterNotFoundError(`child plan for task '${taskId}' version ${req.childPlanVersion} not found`);
      const planSha256 = this.childPlanSha256(taskId, req.childPlanVersion, plan.specJson);
      if (req.expectedPlanSha256 !== planSha256) {
        throw new RouterConflictError("child plan digest does not match the existing plan");
      }
      const capacity = this.childPlanCapacity(taskId, req.childPlanVersion);
      if (req.expectedStartsUsed !== capacity.startsUsed) {
        throw new RouterConflictError("stale startsUsed for child plan start grant");
      }
      const current = capacity.limits;
      if (current.maxStarts === undefined || req.maxStarts < current.maxStarts || req.maxStarts < capacity.startsUsed) {
        throw new RouterConflictError("start grant budget is lower than the existing child plan budget");
      }
      if (req.maxConcurrent !== undefined && current.maxConcurrent !== undefined &&
          req.maxConcurrent > current.maxConcurrent) {
        throw new RouterConflictError("start grant cannot expand the configured maxConcurrent");
      }
      const nowMs = this.nowFn().getTime();
      if (current.startBefore !== undefined && nowMs >= Date.parse(current.startBefore)) {
        throw new RouterConflictError("child plan start window has expired and cannot be revived");
      }
      if (req.startBefore !== undefined && current.startBefore !== undefined &&
          Date.parse(req.startBefore) > Date.parse(current.startBefore)) {
        throw new RouterConflictError("start grant cannot extend the configured startBefore");
      }
      const startBefore = req.startBefore ?? current.startBefore;
      if (startBefore !== undefined && nowMs >= Date.parse(startBefore)) {
        throw new RouterConflictError("child plan start window has expired and cannot be revived");
      }
      const limits: ChildPlanLimits = {
        ...((req.maxConcurrent ?? current.maxConcurrent) !== undefined
          ? { maxConcurrent: req.maxConcurrent ?? current.maxConcurrent } : {}),
        maxStarts: req.maxStarts,
        ...(startBefore !== undefined ? { startBefore } : {}),
      };
      const grant: ChildPlanStartGrant = {
        parentTaskId: taskId,
        parentInputVersion: req.childPlanVersion,
        idempotencyKey: req.idempotencyKey,
        request: req,
        planSha256,
        limits,
        startsUsed: capacity.startsUsed,
        grantedAt: now,
      };
      this.store.insertChildPlanStartGrant(grant);
      this.store.updateChildPlanControlLimits(taskId, req.childPlanVersion, limits);
      return { grant, idempotent: false };
    });
    this.schedulePendingTasks();
    const capacity = this.childPlanCapacity(taskId, req.childPlanVersion);
    return {
      grant: txOut.grant,
      idempotent: txOut.idempotent,
      childPlan: {
        inputVersion: req.childPlanVersion,
        planSha256: txOut.grant.planSha256,
        limits: capacity.limits,
        startsUsed: capacity.startsUsed,
        startsRemaining: capacity.startsRemaining,
        concurrencyUsed: capacity.concurrencyUsed,
      },
    };
  }

  describeChildWork(taskId: string) {
    const slot = this.store.getChildSlot(taskId);
    const plans = this.store.listChildPlans(taskId);
    const describe = (child: ChildSlotRecord, seen = new Set<string>()): Record<string, unknown> => {
      const task = this.store.getTask(child.taskId)!;
      const kind = this.childNodeKind(child.taskId);
      const verifiedAttempt = this.verifiedChildAttempt(child.taskId);
      const satisfied = this.childNodeSatisfied(child.taskId);
      const recovered = this.adoptedDeliveredResult(task);
      const reviewSnapshot = this.childReviewSnapshot(task);
      const bindings = this.parseDependencyBindings(child);
      const awaitingPlan = kind === "planning" && !this.store.getChildPlan(task.taskId, task.inputVersion);
      const nested = kind === "planning" && !seen.has(child.taskId)
        ? this.store.listChildSlots(child.taskId, task.inputVersion)
            .map((grandchild) => describe(grandchild, new Set([...seen, child.taskId])))
        : undefined;
      const reworkPolicy = this.store.getTaskReworkPolicy(child.taskId);
      const reworkBinding = this.store.getTaskReworkBinding(child.taskId);
      const reworkBudget = this.describeReworkBudget(task);
      const dispatchWait = this.describeDispatchWait(task);
      return {
        taskId: child.taskId, key: child.childKey, kind, path: this.childNodePath(child.taskId),
        parentTaskId: child.parentTaskId, parentInputVersion: child.parentInputVersion,
        metadata: this.childMetadata(task),
        ...(this.childWriteResources(child) ? {writeResources:this.childWriteResources(child)} : {}),
        ...(this.store.childStarts ? {startReceipts:this.store.childStarts.list(task.taskId)} : {}),
        ...(reworkPolicy ? { reworkPolicy } : {}),
        ...(reworkBinding ? { reworkBinding } : {}),
        ...(reworkBudget ? { reworkBudget } : {}),
        ...(dispatchWait ? { dispatchWait } : {}),
        status: task.status, inputVersion: task.inputVersion,
        authScope: safeParseJson(task.authScopeJson, null),
        ...(kind === "planning"
          ? { childPlanLimits: this.store.getTaskChildPlanLimits(child.taskId) ?? {},
              ...this.childPlanCapacity(child.taskId, task.inputVersion) }
          : {}),
        dependsOn: bindings.map((binding) => binding.ref),
        dependencies: bindings.map((binding) => ({
          ref: binding.ref, taskId: binding.taskId, inputVersion: binding.inputVersion,
          satisfied: this.dependencySatisfied(binding),
        })),
        satisfied,
        blockers: satisfied ? [] : task.status === "CANCELLED" ? ["cancelled"] : [
          ...this.childBlockers(task, child),
          ...(awaitingPlan ? ["planning_awaiting_plan"] : []),
          ...(task.status === "VERIFYING" && kind === "task"
            ? [...this.childQueryCutoffBlocker(task, child), "verification_required"]
            : task.status === "OPEN" && !task.activeAttemptId && kind === "task"
              ? this.childPlanNewDispatchBlockers(child)
              : this.childQueryCutoffBlocker(task, child)),
        ],
        ...(reviewSnapshot ? { reviewSnapshot } : {}),
        lastDispatchChoice: this.store.getLatestChildDispatchChoice?.(task.taskId) ?? null,
        approvalKey: child.approvalKey, verifiedAttemptId: verifiedAttempt?.attemptId ?? null,
        verifiedAttemptIds: this.satisfiedAttemptIds(child.taskId),
        attempts: this.store.listAttemptsByTask(child.taskId).map((attempt) => ({
          attemptId: attempt.attemptId, status: attempt.status,
          dispatchedInputVersion: attempt.dispatchedInputVersion,
        })),
        ...(nested !== undefined ? { children: nested } : {}),
        ...(recovered ? { verifiedVia: "delivered_result_recovery" } : {}),
      };
    };
    const task = this.store.getTask(taskId);
    const recovered = task && this.adoptedDeliveredResult(task);
    return {
      ...(recovered ? { recoveredResult: { attemptId: recovered.binding.attemptId, inputVersion: recovered.binding.inputVersion } } : {}),
      parent: slot && { ...describe(slot), parentTaskId: slot.parentTaskId, parentInputVersion: slot.parentInputVersion },
      childPlans: plans.map((plan) => ({
        inputVersion: plan.parentInputVersion,
        planSha256: this.childPlanSha256(taskId, plan.parentInputVersion, plan.specJson),
        startGrants: this.store.listChildPlanStartGrants?.(taskId, plan.parentInputVersion) ?? [],
        ...this.childPlanCapacity(taskId, plan.parentInputVersion),
        startWindowClosed: this.childStartWindowClosed(
          this.store.getChildPlanControl(taskId, plan.parentInputVersion)?.limits.startBefore,
        ),
        children: this.store.listChildSlots(taskId, plan.parentInputVersion).map((child) => describe(child)),
      })),
    };
  }

  private childView(slot: ChildSlotRecord): DecisionPolicyChildView {
    const task = this.store.getTask(slot.taskId)!;
    const attempts = this.store.listAttemptsByTask(task.taskId);
    const attempt = this.getCurrentVerifiableAttempt(task, attempts);
    const decision = safeParseJson<VerificationDecision | null>(attempt?.verificationJson, null);
    const pending = safeParseJson<PendingInputRequest | null>(task.pendingInputRequestJson, null);
    const recovered = this.adoptedDeliveredResult(task);
    const satisfied = this.childNodeSatisfied(task.taskId);
    return {
      key: slot.childKey, taskId: task.taskId, kind: this.childNodeKind(task.taskId),
      path: this.childNodePath(task.taskId),
      status: task.status, inputVersion: task.inputVersion,
      dependsOn: this.parseDependencyBindings(slot).map((binding) => binding.ref),
      metadata: this.childMetadata(task),
      ...(this.childWriteResources(slot) ? {writeResources:this.childWriteResources(slot)} : {}),
      ...(this.store.childStarts ? {startReceipts:this.store.childStarts.list(task.taskId)} : {}),
      satisfied,
      blockers: satisfied ? [] : [
        ...this.childBlockers(task, slot),
        ...(task.status === "OPEN" && !task.activeAttemptId && this.childNodeKind(task.taskId) === "task"
          ? this.childPlanNewDispatchBlockers(slot) : this.childQueryCutoffBlocker(task, slot)),
      ],
      activeAttemptId: task.activeAttemptId,
      inputRequestId: pending?.requestId ?? null,
      approvalPending: !!slot.approvalKey && !safeParseJson<string[]>(task.approvedKeysJson, []).includes(slot.approvalKey),
      verification: recovered ? { attemptId: recovered.binding.attemptId, status: "verified" } :
        attempt && decision && attempt.dispatchedInputVersion === task.inputVersion
          ? { attemptId: attempt.attemptId, status: decision.status } : null,
    };
  }

  private childLifecycle(taskId: string) {
    const slot = this.store.getChildSlot(taskId);
    if (!slot || !this.childParentIsCurrent(slot) || !this.plugins.hasDecisionPolicies()) return null;
    const view = this.childView(slot);
    return { view, key: this.childLifecycleKey(view) };
  }

  private childLifecycleKey(view: DecisionPolicyChildView): string {
    return JSON.stringify([view.inputRequestId, view.approvalPending, view.verification, view.satisfied]);
  }

  private captureChildLifecycleTx(
    taskId: string, before: NonNullable<ReturnType<RouterService["childLifecycle"]>>, now: string,
  ): void {
    const after = this.childLifecycle(taskId);
    if (!after || after.key === before.key) return;
    const slot = this.store.getChildSlot(taskId)!;
    this.enqueueTriggerTx(slot.parentTaskId, "child_state_changed", newId("child_observation"),
      `Child ${slot.childKey} changed`, {
        parentInputVersion: slot.parentInputVersion,
        childTaskId: taskId,
        childKey: slot.childKey,
        stateKey: after.key,
        attemptId: after.view.activeAttemptId ?? after.view.verification?.attemptId ?? before.view.activeAttemptId,
        previous: before.view,
        current: after.view,
      }, now);
  }

  private childObserverPlan(parent: TaskRecord): DecisionPolicyContext["childPlan"] {
    if (!this.store.getChildPlan(parent.taskId, parent.inputVersion)) return undefined;
    return { inputVersion: parent.inputVersion,
      children: this.store.listChildSlots(parent.taskId, parent.inputVersion).map((slot) => this.childView(slot)) };
  }

  private childObserverGuard(parent: TaskRecord): string {
    return crypto.createHash("sha256").update(JSON.stringify({
      status: parent.status, enabled: parent.approvedKeysJson, revoked: parent.revokedActionsJson,
      gate: parent.approvalGateJson, scope: parent.authScopeJson, context: parent.contextJson,
      plan: this.childObserverPlan(parent),
    })).digest("hex");
  }

  private childObserverActions(actions: DecisionActionKind[]): DecisionActionKind[] {
    return actions.filter((a) => a === "notify" || a === "schedule_timer" || a === "noop");
  }

  private runningPlanningTriggers = new Set<string>();

  private async drainPlanningTriggers(): Promise<void> {
    for (const trigger of this.store.listPendingTriggers()) {
      if (!trigger.dedupKey?.startsWith("planning:") || this.runningPlanningTriggers.has(trigger.triggerId) ||
          this.store.getTriggerByDedupKey(trigger.dedupKey)?.status !== "PENDING") continue;
      this.runningPlanningTriggers.add(trigger.triggerId);
      try { await this.evaluateAndApplyTrigger(trigger); }
      finally { this.runningPlanningTriggers.delete(trigger.triggerId); }
    }
  }

  private async drainChildLifecycle(): Promise<void> {
    for (const trigger of this.store.listPendingTriggers()) {
      if (trigger.kind !== "child_state_changed" || this.runningChildTriggers.has(trigger.triggerId) ||
          !trigger.dedupKey || this.store.getTriggerByDedupKey(trigger.dedupKey)?.status !== "PENDING") continue;
      this.runningChildTriggers.add(trigger.triggerId);
      try { await this.evaluateAndApplyTrigger(trigger); }
      finally { this.runningChildTriggers.delete(trigger.triggerId); }
    }
  }

  private completeVerifiedParentsTx(now: string): void {
    // Fixpoint: completing a planning node can satisfy its parent in the
    // same pass, so a deep tree aggregates bottom-up without extra ticks.
    let progressed = true;
    while (progressed) {
      progressed = false;
      for (const plan of this.store.listActiveChildPlans()) {
        const parent = this.store.getTask(plan.parentTaskId)!;
        if (parent.activeAttemptId || safeParseJson<DecisionActionKind[]>(parent.revokedActionsJson, []).includes("complete_task")) continue;
        const gate = safeParseJson<TaskApprovalGate | null>(parent.approvalGateJson, null);
        if (gate?.requiredForActions.includes("complete_task") &&
            !safeParseJson<string[]>(parent.approvedKeysJson, []).includes(gate.key)) continue;
        const children = this.store.listChildSlots(parent.taskId, parent.inputVersion);
        if (children.length === 0 || !children.every((child) => this.childNodeSatisfied(child.taskId))) continue;
        const before = this.childLifecycle(parent.taskId);
        this.store.updateTask(parent.taskId, { status: "COMPLETED", updatedAt: now });
        progressed = true;
        this.insertNotificationTx({
          idempotencyKey: `child_plan_verified:${parent.taskId}:v${parent.inputVersion}`, taskId: parent.taskId,
          kind: "result_ready", summary: "All required child deliverables independently verified",
          details: { inputVersion: parent.inputVersion, children: children.map((child) => ({
            key: child.childKey, taskId: child.taskId, kind: this.childNodeKind(child.taskId),
            attemptId: this.verifiedChildAttempt(child.taskId)?.attemptId ?? null,
            verifiedAttemptIds: this.satisfiedAttemptIds(child.taskId),
          })) },
        }, now);
        // Let the grandparent policy observe a planning node completing.
        const slot = this.store.getChildSlot(parent.taskId);
        if (slot && before && this.plugins.hasDecisionPolicies()) {
          const after = this.childLifecycle(parent.taskId);
          if (after) {
            this.enqueueTriggerTx(slot.parentTaskId, "child_state_changed", newId("child_observation"),
              `Child ${slot.childKey} changed`, {
                parentInputVersion: slot.parentInputVersion,
                childTaskId: parent.taskId,
                childKey: slot.childKey,
                stateKey: after.key,
                attemptId: after.view.activeAttemptId ?? after.view.verification?.attemptId ?? null,
                previous: before.view,
                current: after.view,
              }, now);
          }
        }
      }
    }
  }

  private retireExpiredChildReservationsTx(now: string): void {
    const stamp = Date.parse(now);
    // Only definitely unexposed work can expire without evidence of settlement.
    for (const att of this.store.listAttemptsByStatuses(["DISPATCHING"])) {
      const lease = this.writeLeasePacket(att);
      const slot = this.store.getChildSlot(att.taskId);
      const liveCutoff = slot && this.childPlanStartBefore(slot);
      if (!lease || this.store.getChildDispatchExposure(att.attemptId) !== false ||
          (this.store.childStarts?.clock(stamp) ?? Infinity) < Math.min(Date.parse(lease.startBefore),
            liveCutoff ? Date.parse(liveCutoff) : Infinity)) continue;
      const task = this.store.getTask(att.taskId);
      if (!task || task.activeAttemptId !== att.attemptId) continue;
      this.store.updateAttempt(att.attemptId,{status:"CANCELLED", error:"write_resource_start_window_closed", updatedAt:now});
      for (const row of this.store.listPendingOutboundMessages(att.workerId)) {
        if (row.msgType==="attempt.assign" && row.attemptId===att.attemptId)
          this.store.updateMessageDelivery(row.messageId,"rejected","write_resource_start_window_closed",now);
      }
      this.store.updateTask(task.taskId,{status:"OPEN",activeAttemptId:null,updatedAt:now});
    }
    for (const plan of this.store.listActiveChildPlans()) {
      const control = this.store.getChildPlanControl(plan.parentTaskId, plan.parentInputVersion);
      if (!this.childStartWindowClosed(control?.limits.startBefore, stamp)) continue;
      for (const attempt of this.store.listChildPlanDispatches(plan.parentTaskId, plan.parentInputVersion)) {
        // Unknown or possibly handed-off work continues through reconciliation unchanged.
        if (attempt.status !== "DISPATCHING" || attempt.exposed !== false) continue;
        const task = this.store.getTask(attempt.taskId);
        if (!task || task.status !== "DISPATCHING" || task.activeAttemptId !== attempt.attemptId) continue;
        this.store.updateAttempt(attempt.attemptId, {
          status: "CANCELLED", error: "start_window_closed_before_dispatch", updatedAt: now,
        });
        for (const msg of this.store.listPendingOutboundMessages(attempt.workerId)) {
          if (msg.msgType === "attempt.assign" && msg.attemptId === attempt.attemptId) {
            this.store.updateMessageDelivery(msg.messageId, "rejected", "start_window_closed_before_dispatch", now);
          }
        }
        this.store.updateTask(task.taskId, { status: "OPEN", activeAttemptId: null, updatedAt: now });
      }
    }
  }

  private groupRankableChildren(openTasks: TaskRecord[]): Map<string, ChildDispatchGroup> {
    const slots = new Map<string, ChildDispatchGroup>();
    if (!this.store.recordChildDispatchChoice || !this.store.getLatestChildDispatchChoice) return slots;
    const byParent = new Map<string, ChildDispatchGroup>();
    for (const task of openTasks) {
      const slot = this.store.getChildSlot(task.taskId);
      if (!slot || this.isPlanningNode(task.taskId) || !this.plugins.getWorkPlugin(task.pluginName)?.rankReadyChildren ||
          this.queuedOwnerRework(task) || this.childBlockers(task, slot).length || this.childPlanNewDispatchBlockers(slot).length ||
          this.pinnedReworkBlocked(task)) continue;
      // Only replace these same-plan ready positions, never positions owned by other plans or ordinary tasks.
      let group = byParent.get(slot.parentTaskId);
      if (!group) {
        group = { slot, remaining: new Map() };
        byParent.set(slot.parentTaskId, group);
      }
      group.remaining.set(slot.childKey, { task, slot });
      slots.set(task.taskId, group);
    }
    return slots;
  }

  private rankNextChild(group: ChildDispatchGroup): {
    task: TaskRecord; choice: Omit<ChildDispatchChoice, "attemptId" | "taskId">;
  } | undefined {
    const { parentTaskId, parentInputVersion } = group.slot;
    for (const [key, candidate] of group.remaining) {
      const task = this.store.getTask(candidate.task.taskId);
      if (!task || task.status !== "OPEN" || task.activeAttemptId ||
          this.childBlockers(task, candidate.slot).length || this.childPlanNewDispatchBlockers(candidate.slot).length ||
          this.pinnedReworkBlocked(task)) {
        group.remaining.delete(key);
      } else candidate.task = task;
    }
    const readyKeys = [...group.remaining.keys()];
    if (!readyKeys.length) return;
    const plugin = this.plugins.getWorkPlugin(group.remaining.get(readyKeys[0])!.task.pluginName);
    const capacity = this.childPlanCapacity(parentTaskId, parentInputVersion);
    const ctx: ChildDispatchOrderContext = {
      parentTaskId, parentInputVersion, readyKeys: [...readyKeys], limits: { ...capacity.limits },
      startsRemaining: capacity.startsRemaining, concurrencyUsed: capacity.concurrencyUsed,
      children: this.store.listChildSlots(parentTaskId, parentInputVersion).map((slot) => this.childView(slot)),
    };
    let preferredKeys: string[] = [];
    let reason = "Default ready-child order";
    let mode: ChildDispatchChoice["mode"] = "fifo";
    try {
      const proposal = plugin?.rankReadyChildren?.(ctx);
      if (proposal instanceof Promise) void proposal.catch(() => {});
      const parsed = ChildDispatchPreferenceSchema.safeParse(proposal);
      if (!parsed.success || new Set(parsed.data.order).size !== parsed.data.order.length ||
          parsed.data.order.some((key) => !group.remaining.has(key))) {
        mode = "fallback";
        reason = "Invalid ready-child preference";
      } else {
        preferredKeys = parsed.data.order;
        reason = parsed.data.reason;
        if (preferredKeys.length) mode = "plugin";
      }
    } catch {
      mode = "fallback";
      reason = "Ready-child preference threw";
    }
    const order = [...preferredKeys, ...readyKeys.filter((key) => !preferredKeys.includes(key))];
    let selectedKey = order[0];
    if (preferredKeys.length && readyKeys.length > 1) {
      const counts = new Map([...group.remaining.values()].map(({ task }) => [task.taskId, 0]));
      for (const prior of this.store.listChildPlanDispatches(parentTaskId, parentInputVersion)) {
        if (counts.has(prior.taskId)) counts.set(prior.taskId, counts.get(prior.taskId)! + 1);
      }
      const count = (key: string) => counts.get(group.remaining.get(key)!.task.taskId)!;
      const least = readyKeys.reduce((a, b) => count(a) <= count(b) ? a : b);
      if (count(selectedKey) >= count(least) + 2) {
        selectedKey = least;
        mode = "fairness";
        reason = "Ready child with fewer prior dispatch selections";
      }
    }
    const { task } = group.remaining.get(selectedKey)!;
    group.remaining.delete(selectedKey);
    return { task, choice: { parentInputVersion, selectedKey, readyKeys, preferredKeys, mode, reason } };
  }

  private observationCapacity(workerId: string, task?: TaskRecord) {
    const token = this.activeConnections.get(workerId);
    const caps = token && this.observationWorkers.get(token);
    const worker = this.store.getWorker(workerId);
    if (!caps || !worker?.online || !isDeepStrictEqual(safeParseJson(worker.capabilitiesJson, null), caps) ||
        (task && !this.workerMatchesTaskRequirements(worker, task))) return 0;
    return caps.maxConcurrency;
  }

  private reserveObservations(workerId: string,
      resumes: { workerId: string; message: AttemptAppendInputMessage }[], now: string) {
    if (!this.returnHost || !this.observationCapacity(workerId)) return;
    for (const att of this.store.listActiveAttemptsForWorker(workerId)) {
      const wait = parked(this.store, att);
      if (!wait || wait.offer || att.dispatchedInputVersion <= wait.version) continue;
      const task = this.store.getTask(att.taskId);
      if (!task || this.occupied(workerId) >= this.observationCapacity(workerId, task)) continue;
      const envelope = observationEnvelope(this.store, this.returnHost, task, att, wait,
        newId("observation_resume"), now);
      if (!envelope) continue;
      // Never store a replayable resume command. Generate its private view
      // again on the registered socket and again on Worker acceptance.
      const { agentObservationResume: _, ...message } = envelope;
      this.insertOutboundMessageTx(workerId, task.taskId, att.attemptId, message, "pending", now);
      this.store.returns!.links!.advance(att.attemptId, wait, message.messageId);
      resumes.push({ workerId, message });
    }
  }

  private currentOffer(workerId: string, messageId: string, delivery: "pending" | "sent") {
    const row = this.store.getMessage(messageId);
    if (!this.returnHost || !row?.attemptId || row.workerId !== workerId || row.direction !== "outbound" ||
        row.msgType !== "attempt.append_input" || row.deliveryState !== delivery) return;
    const att = this.store.getAttempt(row.attemptId);
    const wait = att && parked(this.store, att);
    const task = att && this.store.getTask(att.taskId);
    if (!att || !wait || wait.offer !== messageId || !task || row.taskId !== task.taskId ||
        att.workerId !== workerId) return;
    const capacity = this.observationCapacity(workerId, task);
    if (!capacity || this.occupied(workerId) > capacity) return;
    const offer = observationEnvelope(this.store, this.returnHost, task, att, wait, messageId, row.createdAt);
    if (!offer) return;
    const { agentObservationResume: _, ...expected } = offer;
    if (isDeepStrictEqual(safeParseJson(row.payloadJson, null), expected)) return offer;
  }

  private observationMessage(workerId: string, msg: AttemptStatusMessage | WorkerMessageAck,
      connection: object | undefined, now: string): RouterMessageAck {
    const ack = (stage: RouterMessageAck["stage"]): RouterMessageAck => ({
      type: "message.ack", messageId: newId("msg"), timestamp: now, stage, targetMessageId: msg.messageId,
    });
    if (!connection || this.activeConnections.get(workerId) !== connection || !this.returnHost) return ack("rejected");
    try {
      const stage = this.store.transaction((): RouterMessageAck["stage"] => {
        const prior = this.store.getMessage(msg.messageId);
        if (prior) return msg.type === "attempt.status" && prior.direction === "inbound" &&
          prior.workerId === workerId && prior.deliveryState === "processed" &&
          isDeepStrictEqual(safeParseJson(prior.payloadJson, null), msg) ? "duplicate" : "rejected";
        const att = msg.attemptId && this.store.getAttempt(msg.attemptId);
        const task = att && this.store.getTask(att.taskId);
        if (!att || !task || att.workerId !== workerId || !this.observationCapacity(workerId, task)) return "rejected";
        if (msg.type === "attempt.status") {
          if (!parkObservation(this.store, this.returnHost!, task, att, msg)) return "rejected";
          this.applyAttemptStatusTx(workerId, msg, now);
        } else {
          const wait = parked(this.store, att);
          if (!wait || wait.offer !== msg.targetMessageId || msg.inputVersion !== task.inputVersion) return "rejected";
          if (msg.stage !== "processed" || !this.currentOffer(workerId, msg.targetMessageId, "sent")) {
            this.store.updateMessageDelivery(msg.targetMessageId, "rejected", "Unconfirmed observation continuation", now);
            return "rejected";
          }
          this.store.returns!.links!.advance(att.attemptId, wait, msg.targetMessageId, true);
          this.store.updateMessageDelivery(msg.targetMessageId, "processed", null, now);
          this.store.updateAttempt(att.attemptId, { acceptedInputVersion: task.inputVersion, lastHeartbeatAt: now,
            lastProgressAt: now, lastCheckpointId: null, updatedAt: now });
        }
        if (this.activeConnections.get(workerId) !== connection) throw Error("Worker connection changed");
        this.insertInboundMessageTx(workerId, task.taskId, att.attemptId, msg, "processed", null, now);
        return "processed";
      });
      if (msg.type === "attempt.status" && stage === "processed") this.schedulePendingTasks();
      return ack(stage);
    } catch { return ack("rejected"); }
  }

  private scanCapacity(task: TaskRecord, att: AttemptRecord, connection: object) {
    const caps = this.scanWorkers.get(connection);
    const worker = this.store.getWorker(att.workerId);
    return !!caps && !!worker?.online && this.activeConnections.get(att.workerId) === connection &&
      isDeepStrictEqual(safeParseJson(worker.capabilitiesJson, null), caps) &&
      this.workerMatchesTaskRequirements(worker, task) && this.occupied(att.workerId, att.attemptId) < caps.maxConcurrency;
  }

  private recheckProgress(id: string, ownerId: string, instanceId: string): boolean {
    const task = this.store.getTask(id);
    const att = task?.activeAttemptId && this.store.getAttempt(task.activeAttemptId);
    if (!task || !att || task.status !== "UNKNOWN" || att.status !== "UNKNOWN" || att.error !== awaitingFence) return false;
    const connection = this.activeConnections.get(att.workerId);
    if (!connection || this.scanWorkers.get(connection)?.agentInstanceId !== instanceId ||
        !this.scanCapacity(task, att, connection) || !this.transport) return false;
    let checks = this.scanChecks.get(connection);
    if (!checks) this.scanChecks.set(connection, checks = new Map());
    const now = performance.now();
    for (const [key, check] of checks) if (check.expires <= now) checks.delete(key);
    if (checks.has(att.attemptId)) return false;
    const query: AttemptQueryMessage = { type: "attempt.query", queryId: newId("qry"), messageId: newId("scan_recheck"),
      taskId: id, attemptId: att.attemptId, executionHandle: att.attemptId, timestamp: this.nowIso() };
    const check = { query, ownerId, expires: now + 2500, projected: false };
    checks.set(att.attemptId, check);
    let sent = false;
    try {
      sent = this.transport.send(att.workerId, query) && check.projected;
      return sent;
    } finally {
      if (!sent) checks.delete(att.attemptId);
    }
  }

  private occupied(workerId: string, except?: string) {
    const connection = this.activeConnections.get(workerId);
    const instance = connection && this.scanWorkers.get(connection)?.agentInstanceId;
    return this.store.listActiveAttemptsForWorker(workerId).filter(att => {
      if (att.attemptId === except) return false;
      // A replacement has no computation for this scan. Count only the short
      // preparation handshake, never an indefinite reservation for UNKNOWN.
      if (connection && instance && att.status === "UNKNOWN" && att.error === awaitingFence && privateTask(att.taskId)) {
        const head = this.store.returns?.inbox?.scans?.get(att.attemptId);
        if (head?.markerId && head.ownerId !== instance) {
          const check = this.scanChecks.get(connection)?.get(att.attemptId);
          return !!check && check.expires > performance.now();
        }
      }
      return occupiesSlot(this.store, att);
    }).length;
  }

  schedulePendingTasks(): AttemptRecord[] {
    const now = this.nowIso();
    const resumes: Array<{ workerId: string; message: AttemptAppendInputMessage }> = [];
    const unexposed: Array<{ workerId: string; message: AttemptAssignMessage }> = [];
    const dispatched: Array<{
      workerId: string;
      attempt: AttemptRecord;
      assignMsg: AttemptAssignMessage;
    }> = [];

    this.store.childStarts?.clock(Date.parse(now), true);
    const reserve = () => {
      this.syncMonetaryReservationStatesTx(undefined, now);
      this.retireInvalidMonetaryReservationsTx(now);
      this.retireInvalidGrantReservationsTx(now);
      this.retireInvalidProtectedNativeReservationsTx(now);
      this.retireExpiredChildReservationsTx(now);
      this.retireBlockedOwnerReworkReservationsTx(now);
      this.retireStaleDynamicReservationsTx(now);
      this.retireStalePinnedReservationsTx(now);
      this.completeVerifiedParentsTx(now);
      for (const workerId of this.activeConnections.keys()) {
        this.reserveObservations(workerId, resumes, now);
        const pending = this.store.listPendingOutboundMessages(workerId);
        for (const row of pending) {
          if (row.detail === queuedAnswer && row.msgType === "attempt.append_input" && row.attemptId &&
              !pending.some(q => q.msgType === "attempt.query" && q.attemptId === row.attemptId)) {
            const att = this.store.getAttempt(row.attemptId);
            const task = att && this.store.getTask(att.taskId);
            const worker = this.store.getWorker(workerId);
            const caps = worker && safeParseJson<WorkerCapabilities | null>(worker.capabilitiesJson, null);
            const message = att && pendingAnswer(this.store, att);
            if (att && task && task.status === "RUNNING" && message?.messageId === row.messageId &&
                worker?.online && caps && this.workerMatchesTaskRequirements(worker, task) &&
                confirmedWait(this.store, this.returnHost, task, att, message)?.checkpoint.suspended &&
                this.returnHost?.permitsAppend(message) &&
                this.occupied(workerId) < caps.maxConcurrency) {
              this.store.updateMessageDelivery(row.messageId, "pending", reservedAnswer, now);
              resumes.push({ workerId, message });
            }
          }
          if (row.msgType === "attempt.assign" && row.attemptId &&
              this.store.getChildDispatchExposure(row.attemptId) === false &&
              this.store.getAttempt(row.attemptId)?.status === "DISPATCHING") {
            unexposed.push({ workerId, message: JSON.parse(row.payloadJson) });
          }
        }
      }
      const openTasks = this.store.listOpenSchedulableTasks();
      if (openTasks.length === 0) return;

      const workers = this.store.listWorkers().filter((w) => w.online);
      if (workers.length === 0) return;

      const activeCounts = new Map<string, number>();
      for (const w of workers) {
        activeCounts.set(
          w.workerId,
          this.occupied(w.workerId),
        );
      }

      const rankable = this.groupRankableChildren(openTasks);
      for (const queued of openTasks) {
        const group = rankable.get(queued.taskId);
        const pick = group && this.rankNextChild(group);
        if (group && !pick) continue;
        const task = pick?.task ?? queued;
        if (!this.followUps.canDispatch(task) || !this.agentDispatchAllowed(task)) continue;
        const grants=this.capabilityRecords(task.taskId,task.inputVersion);
        if(grants.length && (!this.grantExecutionGates(task) || grants.some(r=>r.binding ||
            r.grant.request.phase!==task.phase) || !this.allGrantPoliciesCurrent(task,grants))) continue;
        const grantWorkers=grants.length ? workers.filter(w=>this.isGrantConnectionActive(w.workerId) &&
          safeParseJson<WorkerCapabilities|null>(w.capabilitiesJson,null)?.supportsCapabilityGrants===true &&
          safeParseJson<WorkerCapabilities|null>(w.capabilitiesJson,null)?.supportsQuery===true &&
          grants.every(r=>r.grant.actorId!==w.workerId && r.grant.verifier.principalId!==w.workerId)) : workers;
        if (this.store.dispatchRecovery?.hasRecoveredInput(task.taskId,task.inputVersion) &&
            (!this.ordinaryDispatchRecovery(task) || !this.dynamicDispatchAuthorized(task) ||
              !this.recoveredDispatchProofsCurrent(task.taskId,task.inputVersion))) continue;
        if (this.store.getChildPlan(task.taskId, task.inputVersion)) continue;
        if (this.isPlanningNode(task.taskId)) continue; // planning nodes never reach a Worker
        const ownerRework = this.queuedOwnerRework(task);
        const ownerBlocker = ownerRework && this.ownerReworkDispatchBlocker(task, ownerRework);
        if (ownerRework && ownerBlocker) {
          this.blockQueuedOwnerReworkTx(task, ownerRework, ownerBlocker, now);
          continue;
        }
        const slot = this.store.getChildSlot(task.taskId);
        const requiredDynamic = this.requiredDynamicResources(task);
        if (requiredDynamic.length && !this.dynamicDispatchAuthorized(task)) continue;
        if (slot && (this.childBlockers(task, slot).length || this.childPlanNewDispatchBlockers(slot).length)) continue;
        const binding = this.store.getTaskReworkBinding(task.taskId);
        if (binding?.mode === "pinned" && this.pinnedReworkBlocked(task, binding)) continue;
        const excludedWorkers = this.getRejectedWorkerIdsForCurrentCycle(task);
        let eligibleWorkers = grantWorkers;
        if (this.followUps.enabled(task.taskId)) {
          const verifier = this.plugins.getWorkPlugin(task.pluginName);
          const principal = verifier && this.plugins.getTrustedVerifierPrincipal(verifier);
          if (!principal) continue;
          eligibleWorkers = grantWorkers.filter(w => w.workerId !== principal.principalId);
        }
        const chosen = this.findEligibleWorkerForTask(
          task,
          eligibleWorkers,
          activeCounts,
          excludedWorkers,
        );

        if (!chosen) {
          if (
            excludedWorkers.size > 0 &&
            (binding?.mode === "pinned"
              ? excludedWorkers.has(binding.targetWorkerId)
              : workers.some((w) => this.workerMatchesTaskRequirements(w, task)) &&
                workers
                  .filter((w) => this.workerMatchesTaskRequirements(w, task))
                  .every((w) => excludedWorkers.has(w.workerId)))
          ) {
            const ctxObj = safeParseJson<Record<string, unknown>>(
              task.contextJson,
              {},
            );
            const gen =
              typeof ctxObj.dispatchGeneration === "number"
                ? ctxObj.dispatchGeneration
                : 0;
            const lastAttemptId =
              typeof ctxObj.lastRejectedAttemptId === "string"
                ? ctxObj.lastRejectedAttemptId
                : "none";
            const reason =
              typeof ctxObj.dispatchBlockedReason === "string"
                ? ctxObj.dispatchBlockedReason
                : "all capable online workers rejected task";
            this.markTaskDispatchBlockedTx(
              task,
              lastAttemptId,
              reason,
              ctxObj,
              gen,
              now,
            );
          }
          continue;
        }

        const attemptId = grants[0]?.grant.request.attemptId ?? newId("att");
        const writeLease = slot && this.effectiveChildWriteLease(slot);
        if(grants.length && this.store.getAttempt(attemptId)) continue;
        const monetaryPlan = this.prepareAttemptMonetaryReservationTx(task, attemptId, now);
        if (monetaryPlan.blocked) continue;
        const monetaryReservation = monetaryPlan.packet;
        const dispatchContext = safeParseJson<Record<string, unknown>>(task.contextJson, {});
        if (this.store.goalOwners?.getBinding(task.taskId)?.applyAdvice) {
          const staleOwner = this.store.listDecisionsByTask(task.taskId).filter((entry) =>
            entry.status === "applied" && entry.proposedAction === "rework" &&
            entry.inputVersion + 1 < task.inputVersion && entry.actionKey === `goal_owner_apply:${entry.triggerId}`);
          const staleCases = new Set(staleOwner.map((entry) => entry.triggerId));
          if (!ownerRework && staleOwner.some((entry) =>
            safeParseJson<{ advice?: { reworkInstructions?: string } }>(entry.payloadJson, {}).advice?.reworkInstructions ===
              dispatchContext.reworkInstructions)) delete dispatchContext.reworkInstructions;
          if (staleCases.size && Array.isArray(dispatchContext.reworkHistory)) {
            dispatchContext.reworkHistory = dispatchContext.reworkHistory.filter((item: unknown) =>
              !(item && typeof item === "object" && "ownerCaseId" in item &&
                typeof item.ownerCaseId === "string" && staleCases.has(item.ownerCaseId)));
          }
        }
        const packet: TaskPacket = {
          taskId: task.taskId,
          attemptId,
          inputVersion: task.inputVersion,
          phase: task.phase,
          goal: task.goal,
          context: dispatchContext,
          authScope: safeParseJson(task.authScopeJson, {
            mode: "read_only",
            allowedResources: [],
            allowedActions: [],
            forbiddenActions: [],
          }),
          deliverableSpec: safeParseJson(task.deliverableSpecJson, {}),
          ...(requiredDynamic.length ? { requiredDynamicResources: requiredDynamic } : {}),
          ...(grants.length ? {capabilityGrants:grants.map(r=>r.grant)} : {}),
          ...(writeLease ? {childWriteLease: {...writeLease,operationId:attemptId}} : {}),
          ...(monetaryReservation ? { monetaryReservation } : {}),
          ...(this.nativeResultRecoveryConfigured && this.nativeRecoveryEligible(task,chosen.workerId) && (!this.nativeProtectedTree(task) || this.isProtectedNativeConnectionActive(chosen.workerId)) && this.nativeReviewer(task)?.principalId!==chosen.workerId ? {nativeResultRecovery:true as const,nativeResultReviewer:this.nativeReviewer(task)!, ...(this.nativeProtectedTree(task) ? {nativeResultProtectionSha256:this.nativeProtectionSnapshot(task)} : {})} : {}),
          ...(binding?.mode === "pinned"
            ? {
                priorAttempt: {
                  attemptId: binding.priorAttemptId,
                  workerId: binding.targetWorkerId,
                  inputVersion: binding.priorInputVersion,
                },
              }
            : {}),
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

        const control = slot && this.store.getChildPlanControl(slot.parentTaskId, slot.parentInputVersion);
        // Use the live clock inside the final reservation transaction, not an earlier policy or queue snapshot.
        if (slot && (this.childPlanNewDispatchBlockers(slot).length || this.childBlockers(task,slot).length)) continue;
        if (control && this.childStartWindowClosed(control.limits.startBefore)) continue;
        if (!this.workerHasDynamicResources(chosen.workerId, requiredDynamic)) continue;
        this.store.insertAttempt(attempt);
        if (monetaryPlan.record) this.store.monetaryBudget!.insertReservation(monetaryPlan.record);
        for(const r of grants) this.store.capabilityGrants!.bind(r.grant.request.grantId,{attemptId,workerId:chosen.workerId,boundAt:now});
        if (pick) this.store.recordChildDispatchChoice?.({ ...pick.choice, attemptId, taskId: task.taskId });
        if (writeLease || monetaryPlan.record || packet.nativeResultProtectionSha256 || grants.length || this.store.dispatchRecovery?.hasRecoveredInput(task.taskId,task.inputVersion) ||
            requiredDynamic.length || binding?.mode === "pinned" || ownerRework ||
            (control && (control.limits.maxConcurrent !== undefined ||
            control.limits.maxStarts !== undefined || control.limits.startBefore !== undefined))) {
          this.store.recordChildDispatch(attemptId);
        }
        if (slot && this.store.childStarts) {
          this.store.childStarts.insert(this.childStartProof(slot,attempt,assignMsg.messageId,now));
        }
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
    };
    if (this.store.childStarts) this.store.childStarts.transaction(reserve);
    else if (this.store.monetaryBudget) this.store.monetaryBudget.transaction(reserve);
    else this.store.transaction(reserve);

    for (const item of resumes) {
      if (!this.trySendOutbound(item.workerId, item.message) && observationOffer(item.message.messageId)) {
        this.store.updateMessageDelivery(item.message.messageId, "rejected", "Observation handoff unavailable", now);
      }
    }
    for (const queued of unexposed) this.trySendOutbound(queued.workerId, queued.message);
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
    this.store.childStarts?.clock(nowDate.getTime(),true);
    const nowMs = nowDate.getTime();
    const now = nowDate.toISOString();
    const queriesToSend: Array<{ workerId: string; msg: AttemptQueryMessage }> =
      [];
    const triggersToRun: TaskTriggerRecord[] = [];
    let retiredDynamicReservation = false;
    let retiredPinnedReservation = false;

    this.store.transaction(() => {
      this.syncMonetaryReservationStatesTx(undefined, now);
      this.retireInvalidMonetaryReservationsTx(now);
      this.retireInvalidGrantReservationsTx(now);
      this.retireInvalidProtectedNativeReservationsTx(now);
      this.retireExpiredChildReservationsTx(now);
      this.retireBlockedOwnerReworkReservationsTx(now);
      for (const receipt of this.store.scopedInputs?.expired(now) ?? []) this.retireScopedInput(receipt);
      const continuationStore = this.store.continuation;
      for (const call of continuationStore?.listExpiredContinuationReservations(this.continuationNow()) ?? []) {
        const task = this.store.getTask(call.taskId);
        const trigger = this.store.getTriggerById
          ? this.store.getTriggerById(call.triggerId)
          : this.store.listPendingTriggers().find((pending) => pending.triggerId === call.triggerId);
        const config = task && this.continuationConfig(task.taskId);
        this.continuationNow(call.rootTaskId);
        continuationStore!.markContinuationReconcilePending(call.triggerId);
        if (task && trigger && config && this.isContinuationTriggerPending(trigger.triggerId)) {
          const rootNative = trigger.kind === "goal_root_native_local_decision" && this.store.goalOwners?.getRootNativeDecision(trigger.triggerId);
          if (rootNative) {
            this.finishRootNativeDecisionTx(trigger, rootNative, "root_native_result_unknown");
            continue;
          }
          const native = trigger.kind === "goal_parent_native_review" && this.store.goalOwners?.getParentNativeAssessment(trigger.triggerId);
          if (native) {
            this.finishParentNativeTx(trigger, native, "parent_native_result_unknown");
            continue;
          }
          const local = trigger.kind === "goal_parent_local_decision" && this.store.goalOwners?.getParentDecision(trigger.triggerId);
          if (local) {
            this.finishGoalParentDecisionTx(trigger, local, "parent_local_result_unknown");
            continue;
          }
          const arbiter = trigger.kind === "goal_arbitration" && this.store.goalOwners?.getBinding(task.taskId)?.arbitration?.arbiter;
          this.finishContinuationTrigger(trigger, task, arbiter ? { ...config.policy, executor: arbiter } : config.policy,
            "continuation_result_unknown");
        }
      }
      retiredDynamicReservation = this.retireStaleDynamicReservationsTx(now);
      retiredPinnedReservation = this.retireStalePinnedReservationsTx(now);
      this.syncMonetaryReservationStatesTx(undefined, now);
      // Reuse the supervisor and its reliable query protocol. A slow
      // cooperative cleanup can settle after the first cancellation ACK.
      const controls = this.store.returns?.inbox?.controls;
      if (controls) for (const att of this.store.listAttemptsByStatuses(["CANCEL_REQUESTED"])) {
        if (!privateTask(att.taskId) || !this.isConnectionActive(att.workerId)) continue;
        const proof = controls.withdrawn(att.taskId);
        if (!proof?.cancelId || att.attemptId !== proof.attemptId || att.executionHandle !== att.attemptId ||
            att.workerId !== proof.workerId || this.store.getTask(att.taskId)?.activeAttemptId !== att.attemptId) continue;
        if (!withdrawalProbeDue(this.store, proof, now)) continue;
        const msg: AttemptQueryMessage = { type: "attempt.query", messageId: newId("msg"), queryId: newId("qry"),
          taskId: att.taskId, attemptId: att.attemptId, executionHandle: att.attemptId, timestamp: now };
        this.insertOutboundMessageTx(att.workerId, att.taskId, att.attemptId, msg, "pending", now);
        queriesToSend.push({ workerId: att.workerId, msg });
      }
      const active = this.store.listAttemptsByStatuses([
        "DISPATCHING",
        "RUNNING",
      ]);
      for (const att of active) {
        if (att.status === "DISPATCHING" && this.store.getChildDispatchExposure(att.attemptId) === false) continue;
        if (parked(this.store, att)) continue;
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
            const task = this.store.getTask(att.taskId);
            if (task?.activeAttemptId === att.attemptId) this.recordContinuationWorkerRecovery(task, att.attemptId, now);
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
          // An offline human wait has no running computation to time out.
          // Check the complete receipt and live mandate on actual reconnect.
          const task = privateTask(att.taskId) && this.store.getTask(att.taskId);
          if (task && task.pendingInputRequestJson && durableAgent(this.store, task, att) &&
              !this.isConnectionActive(att.workerId)) continue;
          this.markAttemptUnknownTx(
            att,
            `reconcile timed out after ${this.reconcileTimeoutMs}ms without confirmation`,
            now,
          );
        }
      }

      const dueTimers = this.store.listDueTimers(now);
      for (const timer of dueTimers) {
        const saved = safeParseJson<Record<string, unknown>>(timer.payloadJson, {});
        const guard = typeof saved.childObserverGuard === "string" ? saved.childObserverGuard : undefined;
        const parent = guard ? this.store.getTask(timer.taskId) : undefined;
        if (guard && (!parent || parent.status === "CANCELLED" || parent.status === "COMPLETED" ||
            this.childObserverGuard(parent) !== guard)) {
          this.store.updateTimerStatus(timer.timerId, "CANCELLED", now);
          continue;
        }
        this.store.updateTimerStatus(timer.timerId, "FIRED", now);
        const trig = this.enqueueTriggerTx(
          timer.taskId,
          "timer_expired",
          `timer:${timer.timerId}`,
          timer.reason,
          {
            timerId: timer.timerId,
            timerKey: timer.timerKey,
            fireAt: timer.fireAt,
            reason: timer.reason,
            payload: guard ? saved.payload : saved,
            ...(guard ? { childObserverGuard: guard } : {}),
          },
          now,
        );
        if (trig) {
          triggersToRun.push(trig);
        }
      }
    });

    for (const q of queriesToSend) {
      this.trySendOutbound(q.workerId, q.msg);
    }
    for (const trig of triggersToRun) {
      await this.evaluateAndApplyTrigger(trig);
    }
    if (retiredDynamicReservation || retiredPinnedReservation || this.store.listActiveChildPlans().length) this.schedulePendingTasks();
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

  private protectedDispatchAssignment(msg:RouterToWorkerMessage): boolean {
    const gate=this.store.dispatchRecovery;
    if (!gate || msg.type!=="attempt.assign") return false;
    if (msg.packet.childWriteLease || msg.packet.capabilityGrants?.length || msg.packet.monetaryReservation || msg.packet.nativeResultProtectionSha256 || gate.hasRecoveredInput(msg.packet.taskId,msg.packet.inputVersion)) return true;
    const row=this.store.getMessage(msg.messageId);
    // A mismatched claimed task/version cannot declassify a protected
    // reservation identified by the original attempt or assignment ID.
    return [this.store.getAttempt(msg.packet.attemptId),
      row?.attemptId ? this.store.getAttempt(row.attemptId) : undefined].some(attempt=>
        !!attempt && (!!this.writeLeasePacket(attempt) || !!this.attemptGrantPacket(attempt)?.length || !!this.monetaryReservationPacket(attempt) || !!this.protectedNativePacket(attempt) || gate.hasRecoveredInput(attempt.taskId,attempt.dispatchedInputVersion)));
  }

  /** Trusted transport calls this at actual egress, including HTTP catch-up.
   * Persist possible exposure first, never undo it, then revalidate under a
   * second immediate transaction held across the synchronous send operation.
   * A concurrent contradiction before egress cannot release the assignment.
   */
  withProtectedDispatchEgress<T>(messages: readonly RouterToWorkerMessage[], workerId:string,
    send: (current: readonly RouterToWorkerMessage[])=>T): T {
    // Project recovery data only onto a live, exact query. Never cache it in
    // the outbox. Both WebSocket and HTTP catch-up pass this boundary.
    messages = messages.flatMap<RouterToWorkerMessage>(msg => {
      if ((msg.type !== "attempt.query" && msg.type !== "attempt.append_input") || !privateTask(msg.taskId)) return [msg];
      const task = this.store.getTask(msg.taskId), att = this.store.getAttempt(msg.attemptId);
      if (msg.type === "attempt.query") {
        const { agentWait: _, agentProgress: _progress, ...query } = msg;
        const connection = this.activeConnections.get(workerId);
        const instance = connection && this.scanWorkers.get(connection)?.agentInstanceId;
        if (query.messageId.startsWith("scan_recheck_")) {
          const check = connection && this.scanChecks.get(connection)?.get(query.attemptId);
          if (!connection || !check || !instance || !task || !att || att.workerId !== workerId || check.query !== msg ||
              check.projected || check.expires <= performance.now() || !this.scanCapacity(task, att, connection)) return [];
          const agentProgress = offerScan(this.store, this.returnHost, task, att, instance, { ownerId: check.ownerId });
          if (!agentProgress || check.expires <= performance.now() || !this.scanCapacity(task, att, connection)) return [];
          check.projected = true;
          return [{ ...query, agentProgress }];
        }
        const worker = this.store.getWorker(workerId);
        if (!task || !att || !durableAgent(this.store, task, att) || att.workerId !== workerId ||
            query.executionHandle !== att.executionHandle || !this.isConnectionActive(workerId) ||
            !worker?.online || worker.runtime !== "axon.super-agent" || !this.workerMatchesTaskRequirements(worker, task)) return [query];
        const row = this.store.getMessage(query.messageId);
        if (row?.workerId !== workerId || row.direction !== "outbound" || row.taskId !== task.taskId ||
            row.attemptId !== att.attemptId || row.msgType !== "attempt.query" ||
            !["pending", "sent"].includes(row.deliveryState) ||
            !isDeepStrictEqual(safeParseJson(row.payloadJson, null), query)) return [query];
        if (connection && instance && !task.pendingInputRequestJson) {
          this.missingFences.get(connection)?.delete(att.attemptId);
          const agentProgress = offerScan(this.store, this.returnHost, task, att, instance, { missing: head => {
            const pending = this.missingFences.get(connection) ?? new Map();
            pending.set(att.attemptId, { query, head });
            this.missingFences.set(connection, pending);
          } });
          if (agentProgress) return [{ ...query, agentProgress }];
        }
        const wait = confirmedWait(this.store, this.returnHost, task, att, pendingAnswer(this.store, att));
        return wait ? [{ ...query, agentWait: wait }] : [query];
      }
      if (observationOffer(msg.messageId)) {
        const envelope = this.currentOffer(workerId, msg.messageId, "pending");
        return envelope ? [envelope] : [];
      }
      if (msg.agentObservationResume || !task || (att && parked(this.store, att))) return [];
      const context = safeParseJson<{ agent?: { memory?: unknown; route?: { ownership?: string; execution?: string } } } | null>(
        task.contextJson, null);
      if (!context) return [];
      const route = context.agent?.route;
      if (context.agent?.memory || route?.ownership || route?.execution) {
        const worker = this.store.getWorker(workerId);
        if (!att || att.workerId !== workerId || task.activeAttemptId !== msg.attemptId ||
            (route?.execution && (!worker || !this.workerMatchesTaskRequirements(worker, task))) ||
            !this.returnHost?.permitsAppend(msg)) return [];
      }
      if (suspendedId(msg.inReplyToRequestId)) {
        const row = this.store.getMessage(msg.messageId);
        if (row?.deliveryState !== "pending" || row.detail !== reservedAnswer || row.workerId !== workerId ||
            task.status !== "RUNNING" || !isDeepStrictEqual(safeParseJson(row.payloadJson, null), msg)) return [];
      }
      if (msg.inReplyToRequestId?.startsWith("agent-wait:") &&
          (!task || !att || att.workerId !== workerId || !confirmedWait(this.store, this.returnHost, task, att, msg))) return [];
      return [msg];
    });
    const gate=this.store.dispatchRecovery;
    const protectedAssign=(msg:RouterToWorkerMessage):msg is AttemptAssignMessage =>
      msg.type==="attempt.assign" && this.protectedDispatchAssignment(msg);
    if (!gate || !messages.some(protectedAssign)) return send(messages);
    const exactAssignment=(msg:AttemptAssignMessage):boolean=>{
      const attempt=this.store.getAttempt(msg.packet.attemptId);
      const row=this.store.getMessage(msg.messageId);
      return attempt?.workerId===workerId && row?.workerId===workerId &&
        row.direction==="outbound" && row.msgType==="attempt.assign" &&
        row.taskId===msg.packet.taskId && row.attemptId===msg.packet.attemptId &&
        (row.deliveryState==="pending" || row.deliveryState==="sent") &&
        isDeepStrictEqual(safeParseJson(row.payloadJson,null),msg) &&
        this.canDeliverChildAssignment(msg.packet.taskId,msg.packet);
    };
    if (messages.some(msg => msg.type==="attempt.assign" && !!msg.packet.childWriteLease))
      this.store.childStarts?.clock(this.nowFn().getTime(),true);
    const current=gate.transaction(()=>messages.filter(msg=>{
      if (!protectedAssign(msg)) return true;
      if (!exactAssignment(msg)) return false;
      const exposure=this.store.getChildDispatchExposure(msg.packet.attemptId);
      if (exposure===null) return false; // a protected reservation must be durable
      if(msg.packet.capabilityGrants?.length && (!this.isGrantConnectionActive(workerId) || (exposure && !this.grantEgress.has(msg.messageId)))) return false;
      if(msg.packet.childWriteLease && exposure && !this.grantEgress.has(msg.messageId)) return false;
      if(msg.packet.monetaryReservation && exposure && !this.grantEgress.has(msg.messageId)) return false;
      if(msg.packet.nativeResultProtectionSha256 && (!this.isProtectedNativeConnectionActive(workerId) || (exposure && !this.grantEgress.has(msg.messageId)))) return false;
      if (!exposure) {
        if (!this.workerCanExposeChildDispatch(this.store.getAttempt(msg.packet.attemptId)!.workerId,msg.packet.taskId)) return false;
        this.store.setChildDispatchExposure(msg.packet.attemptId,true);
        if (msg.packet.monetaryReservation) {
          this.store.monetaryBudget?.markReservationExposed(msg.packet.monetaryReservation.reservationId, this.nowIso());
        }
      }
      return true;
    }));
    return gate.transaction(()=>{
      const allowed=current.filter(msg=>{
      if (!protectedAssign(msg)) return true;
      const attempt=this.store.getAttempt(msg.packet.attemptId);
      const worker=attempt && this.store.getWorker(attempt.workerId);
      const task=this.store.getTask(msg.packet.taskId);
      const caps=worker && safeParseJson<WorkerCapabilities|null>(worker.capabilitiesJson,null);
      return this.store.getChildDispatchExposure(msg.packet.attemptId)===true &&
        exactAssignment(msg) && !!worker?.online && !!task && !!caps &&
        (!msg.packet.capabilityGrants?.length || (caps.supportsCapabilityGrants===true && this.isGrantConnectionActive(workerId))) &&
        (!msg.packet.monetaryReservation || (caps.supportsMonetaryCaps===true && caps.supportsQuery===true)) &&
        (!msg.packet.nativeResultProtectionSha256 || (caps.supportsProtectedNativeResultRecovery===true && caps.supportsQuery===true && this.isProtectedNativeConnectionActive(workerId))) &&
        (!this.allowedWorkers || this.allowedWorkers.has(worker.workerId)) &&
        this.workerMatchesTaskRequirements(worker,task) &&
        this.store.listActiveAttemptsForWorker(worker.workerId)
          .filter(a=>this.store.getChildDispatchExposure(a.attemptId)!==false).length<=caps.maxConcurrency;
      });
      // A nested server transport may revalidate the very same synchronous
      // handoff, but future timers/sync/reconnect may not replay an exposed grant.
      const final=allowed.filter(msg=>{
        if(msg.type!=="attempt.assign" || !msg.packet.capabilityGrants?.length)return true;
        const task=this.store.getTask(msg.packet.taskId);
        return !!task && this.allGrantFactsCurrent(task,this.capabilityRecords(task.taskId,task.inputVersion)) &&
          this.grantExecutionGates(task);
      });
      const claimed=final.filter((msg):msg is AttemptAssignMessage=>msg.type==="attempt.assign" &&
        (!!msg.packet.childWriteLease || !!msg.packet.monetaryReservation || !!msg.packet.capabilityGrants?.length || !!msg.packet.nativeResultProtectionSha256) && !this.grantEgress.has(msg.messageId));
      for(const msg of claimed)this.grantEgress.add(msg.messageId);
      try{return send(final);} finally {for(const msg of claimed)this.grantEgress.delete(msg.messageId);}
    });
  }

  private trySendOutbound(
    workerId: string,
    msg: RouterToWorkerMessage,
  ): boolean {
    if (!this.transport) return false;
    if (msg.type === "attempt.append_input") {
      const append = msg;
      const guarded = this.store.transaction(() => this.scopedInputEnvelope(append,workerId));
      if (!guarded) return false;
      msg = guarded;
    }
    if (msg.type === "attempt.assign") {
      if (!this.canDeliverChildAssignment(msg.packet.taskId, msg.packet)) return false;
      if (!this.canDeliverPinnedReworkAssignment(workerId, msg.packet)) return false;
      const required = msg.packet.requiredDynamicResources ?? [];
      if (required.length) {
        const task = this.store.getTask(msg.packet.taskId);
        if (!task || task.activeAttemptId !== msg.packet.attemptId || task.inputVersion !== msg.packet.inputVersion ||
            !this.dynamicDispatchAuthorized(task) || !this.workerHasDynamicResources(workerId, required)) return false;
      }
    }
    if (msg.type==="attempt.assign" && (msg.packet.childWriteLease || msg.packet.monetaryReservation) && !this.isConnectionActive(workerId)) return false;
    if (msg.type==="attempt.assign" && this.protectedDispatchAssignment(msg)) {
      return this.withProtectedDispatchEgress([msg],workerId,current=>{
        if (!current.length) return false;
        const sent=this.transport!.send(workerId,current[0]);
        if (sent) this.markOutboundSent(current[0].messageId);
        return sent;
      });
    }
    const expose = msg.type === "attempt.assign" &&
      this.store.getChildDispatchExposure(msg.packet.attemptId) === false ? msg.packet.attemptId : null;
    if (expose) {
      if (msg.type !== "attempt.assign" || !this.workerCanExposeChildDispatch(workerId, msg.packet.taskId)) return false;
      const slot = this.store.getChildSlot(msg.packet.taskId);
      if (slot && this.childStartWindowClosed(this.childPlanStartBefore(slot))) return false;
      this.store.setChildDispatchExposure(expose, true);
    }
    const sent = this.transport.send(workerId, msg);
    if (!sent && expose) {
      // The transport contract guarantees that false means no message was handed off.
      this.store.setChildDispatchExposure(expose, false);
    }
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
      payloadJson: JSON.stringify(attemptId && this.store.getDeliveredResultRecovery?.(attemptId)?.binding.nativeReason &&
        (msg.type==="attempt.result" || msg.type==="attempt.query_response" && !msg.decodeFailureReceipt?.nativeReason ||
          msg.type==="attempt.status" && !msg.decodeFailureReceipt?.nativeReason)
        ? {type:msg.type,messageId:msg.messageId,timestamp:msg.timestamp,attemptId,summary:"native result under protected review"}
        : msg.type === "message.ack" && this.store.scopedInputs?.byOutbound(msg.targetMessageId)
        ? {...msg,detail:undefined} : msg),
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
      this.recordContinuationWorkerRecovery(task, att.attemptId, now);
    }
    this.syncMonetaryReservationStatesTx(this.monetaryRootTaskId(att.taskId), now);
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
    const slot = this.store.getChildSlot(payload.taskId);
    const notification = slot
      ? { ...payload, details: {
          inputVersion: this.store.getTask(payload.taskId)?.inputVersion,
          ...payload.details, parentTaskId: slot.parentTaskId,
          parentInputVersion: slot.parentInputVersion, childKey: slot.childKey,
        } }
      : payload;
    const task = this.store.notificationIncidents && this.plugins.hasNotificationPolicies() &&
      payload.kind !== "needs_input" && payload.kind !== "result_ready" && payload.kind !== "review_required"
        ? this.store.getTask(payload.taskId) : undefined;
    const diagnostic = (payload.kind === "result_ready" && payload.details?.verificationStatus !== "verified" ||
      payload.kind === "anomaly" && payload.details?.verificationStatus === "rejected" && !task) &&
      this.followUps.enabled(payload.taskId);
    this.store.insertNotification({
      notificationId: newId("ntf"),
      ...(task ? { binding: { inputVersion: task.inputVersion, phase: task.phase } } : {}),
      idempotencyKey: payload.idempotencyKey,
      taskId: payload.taskId,
      attemptId: payload.attemptId ?? null,
      kind: payload.kind,
      summary: payload.summary,
      payloadJson: JSON.stringify(notification),
      status: diagnostic ? "suppressed" : "pending",
      createdAt: now,
      updatedAt: now,
    });
  }

  private workerInputDeliverability(row: NotificationRecord, payload: NotificationPayload): "send" | "hold" | "expired" {
    const task = this.store.getTask(row.taskId);
    const attempt = row.attemptId && this.store.getAttempt(row.attemptId);
    if (!task || !attempt || attempt.taskId !== task.taskId || task.activeAttemptId !== attempt.attemptId ||
        this.isTerminalTaskStatus(task.status) || ["COMPLETED", "FAILED", "CANCELLED"].includes(attempt.status) ||
        task.pendingInputRequestJson === null) return "expired";

    const pending = safeParseJson<PendingInputRequest | null>(task.pendingInputRequestJson, null);
    if (!pending) return "hold";
    if (payload.idempotencyKey !== row.idempotencyKey || payload.kind !== row.kind ||
        payload.taskId !== task.taskId || payload.attemptId !== attempt.attemptId ||
        pending.attemptId !== attempt.attemptId || pending.requestId !== payload.details?.requestId ||
        payload.summary !== workerInputSummary(pending) ||
        !isDeepStrictEqual(payload.details?.options, pending.options)) return "expired";

    const slot = this.store.getChildSlot(task.taskId);
    if (!!slot !== row.idempotencyKey.startsWith("child_input:")) return "expired";
    if (slot && (!this.childParentIsCurrent(slot) || payload.details?.parentTaskId !== slot.parentTaskId ||
        payload.details.parentInputVersion !== slot.parentInputVersion || payload.details.childKey !== slot.childKey ||
        payload.details.inputVersion !== task.inputVersion)) return "expired";

    // Recovery and cancellation can leave the question intact while the outcome
    // is unresolved. Root progress can also leave a live question on a running attempt.
    if ((slot && task.status !== "WAITING_INPUT") || !["RUNNING", "WAITING_INPUT"].includes(task.status) ||
        !["RUNNING", "WAITING_INPUT"].includes(attempt.status)) return "hold";
    return "send";
  }

  async flushPendingNotifications(): Promise<void> {
    if (this.plugins.hasDecisionPolicies()) await this.drainChildLifecycle();
    let pending = this.store.listPendingNotifications();
    if (this.store.notificationIncidents &&
        (pending.some((row) => row.binding) || this.store.notificationIncidents.hasActive())) {
      prepareNotificationAttention(this.store, this.plugins, this.nowIso(), this.sendingGuardedNotices);
      pending = this.store.listPendingNotifications();
    }
    const notifiers = pending.length ? this.plugins.listNotifiers() : [];
    for (const row of pending) {
      if (row.kind === "review_required") {
        if (this.sendingGuardedNotices.has(row.notificationId)) continue;
        this.sendingGuardedNotices.add(row.notificationId);
        try { await this.followUps.send(row); }
        finally { this.sendingGuardedNotices.delete(row.notificationId); }
        continue;
      }
      if (row.idempotencyKey.startsWith(goalRootNoticePrefix)) {
        await this.flushGoalRootDecisionNotice(row);
        continue;
      }
      if (row.binding) continue; // Raw diagnostics are never delivered directly once bound.
      const payload = JSON.parse(row.payloadJson) as NotificationPayload;
      const childReview = row.idempotencyKey.startsWith(childReviewNoticePrefix);
      const workerInput = row.kind === "needs_input" && (
        row.idempotencyKey.startsWith("needs_input_v2:") ||
        row.idempotencyKey.startsWith("needs_input:") ||
        row.idempotencyKey.startsWith("child_input:"));
      // Policy notices and results awaiting review can also be result_ready.
      const verifiedResult = row.kind === "result_ready" && row.attemptId !== null &&
        payload.details?.verificationStatus === "verified" &&
        row.idempotencyKey === `result:${row.attemptId}:verified:v${payload.details.inputVersion}`;
      const guarded = childReview || !!payload.attention || workerInput || verifiedResult;
      // Skip active sends without joining a reentrant callback. A later row in
      // this snapshot may already have been sent while an earlier one awaited.
      if (guarded && (this.sendingGuardedNotices.has(row.notificationId) ||
          this.store.getNotificationByIdempotencyKey(row.idempotencyKey)?.status !== "pending")) continue;
      if (guarded) this.sendingGuardedNotices.add(row.notificationId);
      try {
        if (childReview && !this.childReviewNoticeIsCurrent(payload)) {
          this.store.updateNotificationStatus(row.notificationId, "failed", this.nowIso());
          continue;
        }
        const deliverability = () => workerInput
          ? this.workerInputDeliverability(row, payload)
          : attentionDeliverability(this.store, this.plugins, payload, this.nowIso());
        const eligibility = deliverability();
        if (eligibility !== "send") {
          if (eligibility === "expired") this.store.updateNotificationStatus(row.notificationId, "suppressed", this.nowIso());
          continue;
        }
        if (!notifiers.length) continue;
        let anyFailed = false;
        let stale = false;
        const receipts = payload.attention ? this.store.notificationIncidents : undefined;
        const delivered = receipts?.deliveredTo(row.notificationId) ?? [];
        const recipients = payload.attention && payload.attention.stage !== "escalated" ? payload.details?.deliveredTo : undefined;
        for (const n of notifiers) {
          if (delivered.includes(n.name) || (Array.isArray(recipients) && !recipients.includes(n.name))) continue;
          // A prior notifier may have awaited while a question was answered or permission was revoked.
          if (childReview && !this.childReviewNoticeIsCurrent(payload)) {
            stale = true;
            break;
          }
          const eligibility = deliverability();
          if (eligibility !== "send") {
            if (workerInput && eligibility === "expired") {
              this.store.updateNotificationStatus(row.notificationId, "suppressed", this.nowIso());
            }
            anyFailed = true;
            break;
          }
          try {
            const invoke = this.plugins.getGenericNotifierInvoker(n);
            if (!invoke) { anyFailed = true; continue; }
            // Keep the stored question used for subsequent checks isolated from notifier edits.
            await invoke(workerInput ? structuredClone(payload) : payload);
            receipts?.markDelivered(row.notificationId, n.name);
          } catch {
            anyFailed = true;
          }
        }
        const finalReceipts = Array.isArray(recipients) ? receipts?.deliveredTo(row.notificationId) : undefined;
        const deliveredToExpectedAudience = !Array.isArray(recipients) ||
          recipients.every((name) => finalReceipts?.includes(String(name)));
        if (stale || (!anyFailed && deliveredToExpectedAudience)) {
          this.store.updateNotificationStatus(row.notificationId, stale ? "failed" : "sent", this.nowIso());
        }
      } finally {
        if (guarded) this.sendingGuardedNotices.delete(row.notificationId);
      }
    }
    if (this.returnHost) await this.returnHost.flush();
  }

  private currentGoalRootDecisionNotifier(root: TaskRecord) {
    const owner = this.store.goalOwners?.getBinding(root.taskId);
    const profile = owner?.rootDecisionNotice;
    if (!owner || !profile || this.store.getChildSlot(root.taskId) ||
        (root.status !== "OPEN" && root.status !== "VERIFYING") || root.activeAttemptId ||
        this.unresolvedContinuationAttempt(root)) return undefined;
    const config = this.continuationConfig(root.taskId);
    if (!config || config.rootTaskId !== root.taskId) return undefined;
    const approved = safeParseJson<string[]>(root.approvedKeysJson, []);
    const gate = safeParseJson<TaskApprovalGate | null>(root.approvalGateJson, null);
    const revoked = safeParseJson<DecisionActionKind[]>(root.revokedActionsJson, []);
    if (!approved.includes(profile.approvalKey) || (gate && !approved.includes(gate.key)) || revoked.includes("notify")) return undefined;
    const notifier = this.plugins.getTrustedGoalDecisionNotifier(profile.notifier);
    return notifier?.principal.principalId === profile.principalId && notifier.principal.revision === owner.rootDecisionNotifierRevision &&
      ![owner.principalId, owner.verifierPrincipalId, owner.arbitration?.principalId, owner.parentDecision?.principalId]
        .includes(notifier.principal.principalId) ? notifier : undefined;
  }

  private goalRootDecisionSourceReviewBefore(source: GoalRootDecisionNoticeSource): string | undefined {
    return source.kind === "root_native_decision"
      ? this.store.goalOwners?.getParentNativeAssessment(source.assessmentId)?.reviewBefore
      : this.store.goalOwners?.getCase(source.caseId)?.owner.reviewBefore;
  }

  private goalRootDecisionSourceDigest(root: TaskRecord, source: GoalRootDecisionNoticeSource): string | null {
    const goals = this.store.goalOwners;
    const calls = this.store.continuation;
    if (source.kind === "root_native_decision") {
      const job = goals?.getRootNativeDecisionForAssessment(source.assessmentId);
      const trigger = job && this.store.getTriggerById?.(job.triggerId);
      const call = job && calls?.getContinuationCall(job.triggerId);
      const audit = this.store.getDecisionByActionKey(`goal_root_native_local:${source.assessmentId}`);
      if (!job || !this.currentRootNativeDecisionInput(root, job) || trigger?.kind !== "goal_root_native_local_decision" ||
          trigger.status !== "PROCESSED" || audit?.status !== "applied" || audit.triggerId !== job.triggerId ||
          audit.taskId !== root.taskId || audit.inputVersion !== job.rootInputVersion ||
          call?.state !== "returned" || call.taskId !== root.taskId || call.rootTaskId !== root.taskId ||
          call.inputVersion !== root.inputVersion || call.attemptId !== this.rootNativeReservationSubject(job.assessmentId) ||
          call.snapshotSha256 !== crypto.createHash("sha256").update(JSON.stringify(job)).digest("hex")) return null;
      const auditable = GoalParentLocalDecisionSchema.safeParse(safeParseJson(audit.payloadJson, null));
      return auditable.success && auditable.data.outcome === "unresolved" &&
        isDeepStrictEqual(auditable.data, safeParseJson(call.proposalJson, null))
        ? crypto.createHash("sha256").update(JSON.stringify([job.triggerId, job.receiptDigest, auditable.data])).digest("hex") : null;
    }
    const goalCase = goals?.getCase(source.caseId);
    if (!goals || !calls || !goalCase) return null;
    const config = this.continuationConfig(root.taskId);
    if (!config || config.rootTaskId !== root.taskId ||
        this.continuationNow(root.taskId) >= Math.min(Date.parse(goalCase.owner.reviewBefore), Date.parse(config.policy.decideBefore))) {
      return null;
    }
    if (source.kind === "root_parent_decision") {
      const handoff = goals.getParentHandoff(source.caseId);
      const job = goals.getParentDecisionForCase(source.caseId);
      const decided = this.store.getDecisionByActionKey(`goal_parent_local:${source.caseId}`);
      const trigger = job && this.store.getTriggerById?.(job.triggerId);
      const call = job && calls.getContinuationCall(job.triggerId);
      if (!handoff || !job || job.parentTaskId !== root.taskId || job.parentInputVersion !== root.inputVersion ||
          job.disputeDigest !== handoff.disputeDigest || !this.goalParentDecisionApproved(root) || !this.currentGoalParentHandler(root) ||
          !this.currentGoalParentHandoffSummary(root, handoff) || trigger?.kind !== "goal_parent_local_decision" ||
          trigger.status !== "PROCESSED" || decided?.status !== "applied" || decided.triggerId !== job.triggerId ||
          decided.taskId !== root.taskId || decided.inputVersion !== root.inputVersion ||
          call?.state !== "returned" || call.taskId !== root.taskId || call.rootTaskId !== root.taskId ||
          call.inputVersion !== root.inputVersion || call.attemptId !== handoff.attemptId || call.snapshotSha256 !== handoff.disputeDigest) return null;
      const decision = GoalParentLocalDecisionSchema.safeParse(safeParseJson<{ decision?: unknown }>(decided.payloadJson, {}).decision);
      return decision.success && decision.data.outcome === "unresolved" &&
        isDeepStrictEqual(decision.data, safeParseJson(call.proposalJson, null))
        ? crypto.createHash("sha256").update(JSON.stringify([job.triggerId, job.disputeDigest, decision.data])).digest("hex") : null;
    }
    if (source.kind !== "root_arbitration") return null;
    const arb = goals.getArbitrationForCase(source.caseId);
    const trigger = arb && this.store.getTriggerById?.(arb.triggerId);
    const decided = this.store.getDecisionByActionKey(`goal_arbitration_advice:${source.caseId}`);
    const call = arb && calls.getContinuationCall(arb.triggerId);
    if (root.taskId !== goalCase.taskId || !arb || !trigger || trigger.kind !== "goal_arbitration" || trigger.status !== "PROCESSED" ||
        decided?.status !== "applied" || decided.triggerId !== trigger.triggerId || decided.taskId !== root.taskId ||
        call?.state !== "returned" || call.taskId !== root.taskId || call.rootTaskId !== root.taskId ||
        call.attemptId !== goalCase.attemptId || call.snapshotSha256 !== goalCase.snapshotSha256 ||
        !this.currentGoalArbiter(goalCase) || !this.currentGoalArbitrationInput(trigger, arb, goalCase, root)) return null;
    const decision = GoalArbitrationVerdictSchema.safeParse(safeParseJson<{ verdict?: unknown }>(decided.payloadJson, {}).verdict);
    return decision.success && decision.data.disposition === "unresolved" &&
      isDeepStrictEqual(decision.data, safeParseJson(call.proposalJson, null))
      ? this.goalHandoffDisputeDigest(goalCase, arb, decision.data) : null;
  }

  private goalRootDecisionPayload(notice: GoalRootDecisionNotice): NotificationPayload {
    return {
      idempotencyKey: notice.key, taskId: notice.rootTaskId, kind: "needs_input",
      summary: "An unresolved goal needs an operator decision.",
      details: { reason: "unresolved_goal_dispute", impact: "root_goal_requires_review" },
    };
  }

  private enqueueGoalRootDecisionNoticeTx(root: TaskRecord, source: GoalRootDecisionNoticeSource): void {
    const store = this.store.goalOwners;
    if (!store || !this.currentGoalRootDecisionNotifier(root)) return;
    const key = `${goalRootNoticePrefix}${root.taskId}:v${root.inputVersion}`;
    if (store.getRootDecisionNotice(key) || this.store.getNotificationByIdempotencyKey(key)) return;
    const sourceDigest = this.goalRootDecisionSourceDigest(root, source);
    if (!sourceDigest) return;
    const record: GoalRootDecisionNotice = {
      key, rootTaskId: root.taskId, inputVersion: root.inputVersion, rootAuthority: this.goalReviewAuthorityBinding(root),
      source, sourceDigest, state: "ready",
    };
    store.insertRootDecisionNotice(record);
    this.insertNotificationTx(this.goalRootDecisionPayload(record), this.nowIso());
  }

  private async flushGoalRootDecisionNotice(row: NotificationRecord): Promise<void> {
    const store = this.store.goalOwners;
    if (!store) return;
    const key = row.idempotencyKey;
    const eligible = (record: GoalRootDecisionNotice) => {
      const root = this.store.getTask(record.rootTaskId);
      return root && root.inputVersion === record.inputVersion && row.kind === "needs_input" && row.taskId === root.taskId &&
        key === `${goalRootNoticePrefix}${root.taskId}:v${root.inputVersion}` &&
        record.rootAuthority === this.goalReviewAuthorityBinding(root) &&
        record.sourceDigest === this.goalRootDecisionSourceDigest(root, record.source)
        ? this.currentGoalRootDecisionNotifier(root) : undefined;
    };
    const finishTx = (expected: GoalRootDecisionNotice["state"], state: GoalRootDecisionNotice["state"],
      status: NotificationRecord["status"]) => {
      if (store.advanceRootDecisionNotice(key, expected, state)) {
        this.store.updateNotificationStatus(row.notificationId, status, this.nowIso());
      }
    };
    const claimed = this.store.transaction(() => {
      if (this.store.getNotificationByIdempotencyKey(key)?.status !== "pending") return null;
      const record = store.getRootDecisionNotice(key);
      if (!record) {
        this.store.updateNotificationStatus(row.notificationId, "suppressed", this.nowIso());
        return null;
      }
      if (record.state !== "ready") return null; // A possibly exposed invocation must never replay.
      if (!eligible(record)) {
        finishTx("ready", "suppressed", "suppressed");
        return null;
      }
      return store.advanceRootDecisionNotice(key, "ready", "claimed") ? record : null;
    });
    if (!claimed) return;
    // Recheck last, with no await between this check and handing off to the pinned notifier.
    const delivery = this.store.transaction(() => {
      const saved = store.getRootDecisionNotice(key);
      if (saved?.state !== "claimed") return null;
      const notifier = this.store.getNotificationByIdempotencyKey(key)?.status === "pending" ? eligible(saved) : undefined;
      const reviewBefore = this.goalRootDecisionSourceReviewBefore(saved.source);
      const config = this.continuationConfig(saved.rootTaskId);
      const deadline = reviewBefore && config
        ? Math.min(Date.parse(reviewBefore), Date.parse(config.policy.decideBefore)) : 0;
      const timeoutMs = Math.min(30_000, this.decisionTimeoutMs, deadline - this.continuationNow(saved.rootTaskId));
      if (notifier && timeoutMs > 0) return { invoke: notifier.invoke, timeoutMs };
      finishTx("claimed", "suppressed", "suppressed");
      return null;
    });
    if (!delivery) return;
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      await Promise.race([
        delivery.invoke(this.goalRootDecisionPayload(claimed)),
        new Promise<never>((_, reject) => {
          timer = setTimeout(() => reject(new Error("protected root notice delivery outcome unknown")), delivery.timeoutMs);
        }),
      ]);
      this.store.transaction(() => finishTx("claimed", "delivered", "sent"));
    } catch {
      this.store.transaction(() => finishTx("claimed", "indeterminate", "failed"));
    } finally { if (timer) clearTimeout(timer); }
  }

  private buildWorkPluginContext(task: TaskRecord, includeGrants=true): WorkPluginContext {
    const attempts = this.store.listAttemptsByTask(task.taskId);
    const evidence: EvidenceRef[] = [];
    for (const a of attempts) {
      evidence.push(...safeParseJson<EvidenceRef[]>(a.evidenceJson, []));
    }
    const slot = this.store.getChildSlot(task.taskId);
    return {
      taskId: task.taskId,
      ...(slot ? { parent: { taskId: slot.parentTaskId, inputVersion: slot.parentInputVersion, childKey: slot.childKey } } : {}),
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
      ...(includeGrants ? (() => {
        const current=this.capabilityRecords(task.taskId,task.inputVersion)
          .filter(r=>this.grantPolicyCurrent(task,r,this.nowFn().getTime()));
        return current.length ? {capabilityGrants:current.map(r=>r.grant),
          capabilityGrantBindings:this.grantContextBindings(current)} : {};
      })() : {}),
    };
  }

  // ── Approval, Revocation & Pluggable Decision Policy ───────────────────────

  async approveTask(
    taskId: string,
    req: ApproveTaskRequest,
  ): Promise<ApproveTaskResult> {
    const now = this.nowIso();

    const txOut = this.store.transaction(() => {
      const task = this.store.getTask(taskId);
      if (!task) {
        throw new RouterNotFoundError(`task '${taskId}' not found`);
      }
      this.assertNotClosedEventTriageTask(taskId);
      if (task.status === "CANCELLED" || task.status === "COMPLETED") {
        throw new RouterConflictError(
          `cannot approve task '${taskId}' in status '${task.status}'`,
        );
      }

      const childBefore = this.childLifecycle(taskId);
      const slot = this.store.getChildSlot(taskId);
      if (slot && (!this.childParentIsCurrent(slot) ||
          !slot.approvalKey || slot.approvalKey !== req.approvalKey || req.grantActions?.length)) {
        throw new RouterConflictError("approval must match the current child gate");
      }

      const approvedKeys = safeParseJson<string[]>(task.approvedKeysJson, []);
      if (!approvedKeys.includes(req.approvalKey)) {
        approvedKeys.push(req.approvalKey);
      }

      const gate = safeParseJson<TaskApprovalGate | null>(
        task.approvalGateJson,
        null,
      );
      const nextGateJson =
        gate && gate.key === req.approvalKey
          ? null
          : (task.approvalGateJson ?? null);

      const contextObj = safeParseJson<Record<string, unknown>>(
        task.contextJson,
        {},
      );
      const approvals = Array.isArray(contextObj.approvals)
        ? [...(contextObj.approvals as unknown[])]
        : [];
      approvals.push({
        approvalKey: req.approvalKey,
        approvedBy: req.approvedBy ?? null,
        note: req.note ?? null,
        at: now,
      });

      const nextStatus =
        !this.plugins.hasDecisionPolicies() && task.status === "WAITING_INPUT"
          ? "OPEN"
          : task.status;

      this.store.updateTask(taskId, {
        approvedKeysJson: JSON.stringify(approvedKeys),
        approvalGateJson: nextGateJson,
        status: nextStatus,
        contextJson: JSON.stringify({
          ...contextObj,
          approvals,
        }),
        updatedAt: now,
      });

      if (this.needsGoalAuthorityRevision(taskId) &&
          (JSON.stringify(approvedKeys) !== task.approvedKeysJson || nextGateJson !== task.approvalGateJson ||
            (req.grantActions?.length ?? 0) > 0)) {
        this.store.goalOwners!.advanceAuthorityRevision(taskId);
      }
      if (childBefore) this.captureChildLifecycleTx(taskId, childBefore, now);
      const trigger = this.enqueueTriggerTx(
        taskId,
        "user_directive",
        null,
        `approval:${req.approvalKey}`,
        {
          kind: "approval",
          approvalKey: req.approvalKey,
          approvedBy: req.approvedBy,
          note: req.note,
        },
        now,
      );

      return {
        task: this.store.getTask(taskId)!,
        approvedKeys,
        trigger,
      };
    });

    if (txOut.trigger) {
      await this.evaluateAndApplyTrigger(txOut.trigger);
      await this.flushPendingNotifications();
    }

    if (this.store.getChildSlot(taskId) || this.store.getChildPlan(taskId, txOut.task.inputVersion)) {
      await this.drainChildLifecycle();
      this.schedulePendingTasks();
      await this.flushPendingNotifications();
    } else if (this.requiredDynamicResources(txOut.task).length || this.store.getTaskReworkBinding(taskId)) {
      this.schedulePendingTasks();
    }

    return {
      task: this.store.getTask(taskId)!,
      approvedKeys: txOut.approvedKeys,
      triggerId: txOut.trigger?.triggerId,
    };
  }

  revokePermission(
    taskId: string,
    req: RevokePermissionRequest,
  ): RevokePermissionResult {
    const now = this.nowIso();

    return this.store.transaction(() => {
      const task = this.store.getTask(taskId);
      if (!task) {
        throw new RouterNotFoundError(`task '${taskId}' not found`);
      }

      const childBefore = this.childLifecycle(taskId);
      const revokedActions = safeParseJson<DecisionActionKind[]>(
        task.revokedActionsJson,
        [],
      );
      for (const act of req.actions ?? []) {
        const parsedAct = DecisionActionKindSchema.safeParse(act);
        if (parsedAct.success && !revokedActions.includes(parsedAct.data)) {
          revokedActions.push(parsedAct.data);
        }
      }

      const approvedKeys = safeParseJson<string[]>(task.approvedKeysJson, []);
      const filteredKeys = req.approvalKeys?.length
        ? approvedKeys.filter((k) => !req.approvalKeys!.includes(k))
        : approvedKeys;

      const actions:DecisionActionKind[]=["dispatch_phase","complete_task","reverify_result"];
      for(const r of this.capabilityRecords(taskId,task.inputVersion))
        if(req.approvalKeys?.some(key=>r.grant.approvalKeys.includes(key)) ||
            req.actions?.some(action=>actions.includes(action as DecisionActionKind)))
          this.store.capabilityGrants!.invalidate(r.grant.request.grantId,{kind:"task_permission_revoked",at:now});
      const contextObj = safeParseJson<Record<string, unknown>>(
        task.contextJson,
        {},
      );
      const revocations = Array.isArray(contextObj.revocations)
        ? [...(contextObj.revocations as unknown[])]
        : [];
      revocations.push({
        actions: req.actions ?? [],
        approvalKeys: req.approvalKeys ?? [],
        reason: req.reason,
        at: now,
      });

      this.store.updateTask(taskId, {
        revokedActionsJson: JSON.stringify(revokedActions),
        approvedKeysJson: JSON.stringify(filteredKeys),
        contextJson: JSON.stringify({
          ...contextObj,
          revocations,
        }),
        updatedAt: now,
      });

      if (this.needsGoalAuthorityRevision(taskId) &&
          (JSON.stringify(revokedActions) !== task.revokedActionsJson || JSON.stringify(filteredKeys) !== task.approvedKeysJson)) {
        this.store.goalOwners!.advanceAuthorityRevision(taskId);
        const targets = [taskId, ...this.descendantChildSlots(taskId, task.inputVersion).map((slot) => slot.taskId)];
        for (const target of targets) {
          const current = this.store.getTask(target);
          const queued = current && this.queuedOwnerRework(current);
          if (!current || !queued || (current.activeAttemptId &&
              this.store.getChildDispatchExposure(current.activeAttemptId) !== false)) continue;
          const blocker = this.ownerReworkDispatchBlocker(current, queued);
          if (blocker) this.blockQueuedOwnerReworkTx(current, queued, blocker, now);
        }
        this.retireBlockedOwnerReworkReservationsTx(now);
      }
      if (childBefore) this.captureChildLifecycleTx(taskId, childBefore, now);
      return {
        task: this.store.getTask(taskId)!,
        revokedActions,
        approvedKeys: filteredKeys,
      };
    });
  }

  private checkEventProposalSnapshotTx(
    event: InboundEvent,
    snapshot: TaskEventSnapshot,
    proposalAction: string,
    now: string,
  ): { fresh: true; task: TaskRecord } | { fresh: false; taskId: string | null } {
    const freshTask = this.store.getTask(snapshot.taskId);
    if (freshTask && proposalAction==="update_input" &&
        this.capabilityRecords(freshTask.taskId,freshTask.inputVersion).length) {
      this.store.updateEventRouting(event.eventId,"IGNORED",freshTask.taskId);
      return {fresh:false,taskId:freshTask.taskId};
    }
    if (freshTask && this.nativeReviewPending(freshTask)) {
      this.store.updateEventRouting(event.eventId,"IGNORED",freshTask.taskId);
      return {fresh:false,taskId:freshTask.taskId};
    }
    const activeAttempt =
      freshTask?.activeAttemptId
        ? this.store.getAttempt(freshTask.activeAttemptId)
        : undefined;
    if (
      !freshTask ||
      freshTask.status === "CANCELLED" ||
      freshTask.status === "COMPLETED" ||
      activeAttempt?.status === "CANCEL_REQUESTED"
    ) {
      this.store.updateEventRouting(
        event.eventId,
        "IGNORED",
        freshTask?.taskId ?? null,
      );
      if (freshTask) {
        this.insertNotificationTx(
          {
            idempotencyKey: `stale_event:${event.eventId}`,
            taskId: freshTask.taskId,
            kind: "stale_result",
            summary: `Discarded async onEvent proposal (${proposalAction}) because task became ${freshTask.status}`,
            details: {
              eventId: event.eventId,
              proposalAction,
              reason: "task_terminal_during_eval",
              taskStatus: freshTask.status,
            },
          },
          now,
        );
      }
      return { fresh: false, taskId: freshTask?.taskId ?? null };
    }

    if (
      freshTask.inputVersion !== snapshot.inputVersion ||
      freshTask.updatedAt !== snapshot.updatedAt ||
      freshTask.status !== snapshot.status ||
      freshTask.contextJson !== snapshot.contextJson
    ) {
      this.store.updateEventRouting(
        event.eventId,
        "IGNORED",
        freshTask.taskId,
      );
      this.insertNotificationTx(
        {
          idempotencyKey: `stale_event:${event.eventId}`,
          taskId: freshTask.taskId,
          kind: "stale_result",
          summary: `Discarded stale async onEvent proposal (${proposalAction}) evaluated against v${snapshot.inputVersion}, current task is v${freshTask.inputVersion}`,
          details: {
            eventId: event.eventId,
            proposalAction,
            snapshotVersion: snapshot.inputVersion,
            currentVersion: freshTask.inputVersion,
            reason: "stale_snapshot_conflict",
          },
        },
        now,
      );
      return { fresh: false, taskId: freshTask.taskId };
    }

    return { fresh: true, task: freshTask };
  }

  /** Trusted operator surface. The transport must authenticate a separate current principal first. */
  recoverDispatchRejection(taskId: string, request: RecoverDispatchRejectionRequest,
    operatorId: string): RecoverDispatchRejectionReceipt {
    const gate = this.store.dispatchRecovery;
    const parsed = RecoverDispatchRejectionRequestSchema.safeParse(request);
    if (!gate || !parsed.success || !operatorId?.trim() || operatorId !== operatorId.trim() ||
        operatorId.length>128) throw new RouterConflictError("dispatch recovery unavailable");
    const req = parsed.data;
    const conflict = () => { throw new RouterConflictError("dispatch rejection recovery conflict"); };
    const txOut = gate.transaction(()=>{
      const prior = gate.receipt(operatorId,taskId,req.idempotencyKey);
      if (prior) {
        if (!isDeepStrictEqual(prior.request,req)) return conflict();
        return { receipt:prior.receipt, replay:true };
      }
      const task = this.store.getTask(taskId);
      this.assertNotClosedEventTriageTask(taskId);
      const proof = gate.proof(req.expectedRejectedAttemptId);
      if (!task || !proof || proof.taskId!==taskId || proof.version!==req.expectedInputVersion ||
          proof.generation!==req.expectedDispatchGeneration || task.status!=="WAITING_INPUT" ||
          task.inputVersion!==req.expectedInputVersion || task.activeAttemptId!==null ||
          !this.ordinaryDispatchRecovery(task) || this.capabilityRecords(task.taskId,task.inputVersion).length || !this.dynamicDispatchAuthorized(task) ||
          this.dispatchRecoveryDigest(task)!==proof.blockedTaskSha256) return conflict();
      const ctx = safeParseJson<Record<string,unknown>>(task.contextJson,{});
      const pending = safeParseJson<PendingInputRequest | null>(task.pendingInputRequestJson,null);
      const att = this.store.getAttempt(proof.attemptId);
      if (ctx.dispatchBlocked!==true || ctx.lastRejectedAttemptId!==proof.attemptId ||
          ctx.dispatchGeneration!==req.expectedDispatchGeneration || !pending ||
          pending.kind!=="decision" || pending.attemptId!==proof.attemptId || !att ||
          att.status!=="FAILED" || this.dispatchRecoveryDigest(att)!==proof.attemptSha256) return conflict();
      const attempts = this.store.listAttemptsByTask(taskId);
      const relevant = attempts.filter(a=>a.dispatchedInputVersion===task.inputVersion && a.phase===task.phase);
      if (attempts.at(-1)?.attemptId!==proof.attemptId || !this.recoveredDispatchProofsCurrent(taskId,task.inputVersion) ||
          attempts.some(a=>["UNKNOWN","NEEDS_RECONCILE","CANCEL_REQUESTED","RUNNING","DISPATCHING"].includes(a.status)) ||
          relevant.some(a=>{
            const previous=gate.proof(a.attemptId);
            return a.status!=="FAILED" || !previous || previous.taskId!==taskId || previous.version!==task.inputVersion ||
              this.dispatchRecoveryDigest(a)!==previous.attemptSha256;
          })) return conflict();
      const inbound = this.store.getMessage(proof.inboundId), assignment = this.store.getMessage(proof.assignmentId);
      if (!inbound || !assignment || inbound.direction!=="inbound" || inbound.msgType!=="attempt.accept" ||
          inbound.deliveryState!=="processed" || inbound.taskId!==taskId || inbound.attemptId!==att.attemptId ||
          inbound.workerId!==att.workerId || assignment.direction!=="outbound" || assignment.msgType!=="attempt.assign" ||
          assignment.deliveryState!=="rejected" || assignment.taskId!==taskId || assignment.attemptId!==att.attemptId ||
          assignment.workerId!==att.workerId) return conflict();
      const now = this.nowIso();
      const generation = req.expectedDispatchGeneration+1;
      const receipt: RecoverDispatchRejectionReceipt = {taskId,recoveredAttemptId:att.attemptId,
        inputVersion:task.inputVersion,dispatchGeneration:generation,status:"reopened"};
      this.store.updateTask(taskId,{status:"OPEN",pendingInputRequestJson:null,
        contextJson:JSON.stringify({...ctx,dispatchGeneration:generation,dispatchBlocked:false,
          dispatchBlockedReason:null,resumedFromAttemptId:att.attemptId,retryReason:req.reason,retriedAt:now}),updatedAt:now});
      gate.insertReceipt(operatorId,taskId,req.idempotencyKey,req,receipt,relevant.map(a=>a.attemptId));
      return {receipt,replay:false};
    });
    // The receipt commits before scheduling and describes only that commit.
    // Neither retries nor a failed response can enqueue another dispatch cycle.
    if (!txOut.replay) this.schedulePendingTasks();
    return txOut.receipt;
  }

  retryTask(taskId: string, req: RetryTaskRequest): RetryTaskResult {
    const now = this.nowIso();

    const txOut = this.store.transaction(() => {
      const task = this.store.getTask(taskId);
      if (!task) {
        throw new RouterNotFoundError(`task '${taskId}' not found`);
      }
      this.assertNotClosedEventTriageTask(taskId);
      if (this.nativeReviewPending(task)) throw new RouterConflictError("native result requires protected recovery");
      if (this.capabilityRecords(taskId,task.inputVersion).length) throw new RouterConflictError("grant-bearing work requires explicit new authorization, not generic retry");
      if (
        task.status === "CANCELLED" ||
        task.status === "COMPLETED" ||
        task.status === "UNKNOWN" ||
        task.status === "NEEDS_RECONCILE" ||
        task.activeAttemptId !== null
      ) {
        throw new RouterConflictError(
          `cannot retry task '${taskId}' in status '${task.status}' (activeAttemptId=${task.activeAttemptId ?? "null"})`,
        );
      }

      const contextObj = safeParseJson<Record<string, unknown>>(
        task.contextJson,
        {},
      );
      const nextGeneration =
        (typeof contextObj.dispatchGeneration === "number"
          ? contextObj.dispatchGeneration
          : 0) + 1;
      const resumedFromAttemptId =
        typeof contextObj.lastRejectedAttemptId === "string"
          ? contextObj.lastRejectedAttemptId
          : null;

      this.store.updateTask(taskId, {
        status: "OPEN",
        pendingInputRequestJson: null,
        contextJson: JSON.stringify({
          ...contextObj,
          dispatchGeneration: nextGeneration,
          dispatchBlocked: false,
          dispatchBlockedReason: null,
          resumedFromAttemptId,
          retryReason: req.reason,
          retriedAt: now,
        }),
        updatedAt: now,
      });

      return { nextGeneration, resumedFromAttemptId };
    });

    const dispatched = this.schedulePendingTasks();
    const dispatchedForTask = dispatched.find((a) => a.taskId === taskId);

    return {
      task: this.store.getTask(taskId)!,
      dispatchGeneration: txOut.nextGeneration,
      dispatchedAttemptId: dispatchedForTask?.attemptId ?? null,
      resumedFromAttemptId: txOut.resumedFromAttemptId,
    };
  }

  private getRejectedWorkerIdsForCurrentCycle(task: TaskRecord): Set<string> {
    const contextObj = safeParseJson<Record<string, unknown>>(
      task.contextJson,
      {},
    );
    const currentGen =
      typeof contextObj.dispatchGeneration === "number"
        ? contextObj.dispatchGeneration
        : 0;
    const rejections = Array.isArray(contextObj.dispatchRejections)
      ? (contextObj.dispatchRejections as DispatchRejectionEntry[])
      : [];
    return new Set(
      rejections
        .filter(
          (r) =>
            r.dispatchGeneration === currentGen &&
            r.phase === task.phase &&
            r.inputVersion === task.inputVersion,
        )
        .map((r) => r.workerId),
    );
  }

  private requiredDynamicResources(task: TaskRecord): string[] {
    return safeParseJson<RequiredWorkerCapabilities>(task.requiredCapabilitiesJson, {}).dynamicResources ?? [];
  }

  private workerHasDynamicResources(workerId: string, required: readonly string[]): boolean {
    if (required.length === 0) return true;
    const snapshot = this.dynamicResourceSnapshots.get(workerId);
    if (!snapshot || !this.activeConnections.has(workerId)) return false;
    if (this.dynamicNowMs() >= snapshot.expiresAt) snapshot.resources.clear();
    return required.every(label => snapshot.resources.has(label));
  }

  private dynamicDispatchAuthorized(task: TaskRecord): boolean {
    const gate = safeParseJson<TaskApprovalGate | null>(task.approvalGateJson, null);
    return !safeParseJson<DecisionActionKind[]>(task.revokedActionsJson, []).includes("dispatch_phase") &&
      (!gate?.requiredForActions.includes("dispatch_phase") ||
        safeParseJson<string[]>(task.approvedKeysJson, []).includes(gate.key));
  }

  rebindTask(taskId: string, req: RebindTaskRequest): RebindTaskResult {
    const now = this.nowIso();

    const txOut = this.store.transaction(() => {
      const existingRebind = this.store.getTaskReworkRebind(taskId, req.idempotencyKey);
      if (existingRebind) {
        if (isDeepStrictEqual(existingRebind.request, req)) {
          const currentTask = this.store.getTask(taskId);
          if (!currentTask) {
            throw new RouterNotFoundError(`task '${taskId}' not found`);
          }
          return {
            idempotent: true as const,
            binding: existingRebind.binding,
          };
        }
        throw new RouterConflictError("rebind idempotencyKey already used with a different request");
      }

      const task = this.store.getTask(taskId);
      if (!task) {
        throw new RouterNotFoundError(`task '${taskId}' not found`);
      }
      if (
        task.status === "CANCELLED" ||
        task.status === "COMPLETED" ||
        task.status === "FAILED" ||
        task.status === "RUNNING" ||
        task.status === "NEEDS_RECONCILE" ||
        task.status === "UNKNOWN" ||
        task.status === "VERIFYING"
      ) {
        throw new RouterConflictError(
          `cannot rebind task '${taskId}' in status '${task.status}'`,
        );
      }

      const binding = this.store.getTaskReworkBinding(taskId);
      if (!binding || binding.mode !== "pinned") {
        throw new RouterConflictError(
          `task '${taskId}' does not have an active pinned rework binding`,
        );
      }
      if (req.expectedInputVersion !== task.inputVersion) {
        throw new RouterConflictError(
          `rebind expectedInputVersion ${req.expectedInputVersion} does not match current task inputVersion ${task.inputVersion}`,
        );
      }
      if (req.expectedPriorAttemptId !== binding.priorAttemptId) {
        throw new RouterConflictError(
          `rebind expectedPriorAttemptId '${req.expectedPriorAttemptId}' does not match bound priorAttempt '${binding.priorAttemptId}'`,
        );
      }

      if (task.activeAttemptId !== null) {
        const unexposed =
          task.status === "DISPATCHING" &&
          this.store.getChildDispatchExposure(task.activeAttemptId) === false;
        if (!unexposed) {
          throw new RouterConflictError(
            `cannot rebind task '${taskId}' with live attempt '${task.activeAttemptId}'`,
          );
        }
        const activeAtt = this.store.getAttempt(task.activeAttemptId);
        if (activeAtt) {
          const reason = "rebound_before_dispatch";
          this.store.updateAttempt(activeAtt.attemptId, {
            status: "CANCELLED",
            error: reason,
            updatedAt: now,
          });
          for (const msg of this.store.listPendingOutboundMessages(activeAtt.workerId)) {
            if (msg.msgType === "attempt.assign" && msg.attemptId === activeAtt.attemptId) {
              this.store.updateMessageDelivery(msg.messageId, "rejected", reason, now);
            }
          }
        }
      }

      const slot = this.store.getChildSlot(taskId);
      if (slot) {
        if (!this.childParentIsCurrent(slot)) {
          throw new RouterConflictError("child task parent plan is inactive or superseded");
        }
        const blockers = this.childBlockers(task, slot);
        if (blockers.length > 0) {
          throw new RouterConflictError(`child rework rebind blocked: ${blockers.join(",")}`);
        }
        if (this.childStartWindowClosed(this.childPlanStartBefore(slot))) {
          throw new RouterConflictError("child rework rebind blocked: start_window_closed");
        }
      } else {
        const revoked = safeParseJson<DecisionActionKind[]>(task.revokedActionsJson, []);
        if (revoked.includes("rework") || revoked.includes("dispatch_phase")) {
          throw new RouterConflictError("rework or dispatch permission is revoked");
        }
        const gate = safeParseJson<TaskApprovalGate | null>(task.approvalGateJson, null);
        const approvedKeys = safeParseJson<string[]>(task.approvedKeysJson, []);
        if (
          gate &&
          (gate.requiredForActions.includes("rework") || gate.requiredForActions.includes("dispatch_phase")) &&
          !approvedKeys.includes(gate.key)
        ) {
          throw new RouterConflictError(`approval required for gate '${gate.key}'`);
        }
      }

      const nextBinding: TaskReworkBinding = {
        inputVersion: task.inputVersion,
        phase: task.phase,
        priorAttemptId: binding.priorAttemptId,
        targetWorkerId: binding.targetWorkerId,
        priorInputVersion: binding.priorInputVersion,
        authScopeSha256: this.taskAuthScopeSha256(task),
        inputConstraintsSha256: this.taskInputConstraintsSha256(task),
        mode: req.mode === "release_worker_pin" ? "rebound" : "pinned",
        rebound: {
          idempotencyKey: req.idempotencyKey,
          mode: req.mode,
          reason: req.reason,
          at: now,
          previousWorkerId: binding.targetWorkerId,
          previousAttemptId: binding.priorAttemptId,
        },
        createdAt: binding.createdAt,
        updatedAt: now,
      };
      this.store.upsertTaskReworkBinding(taskId, nextBinding);
      this.store.insertTaskReworkRebind({
        taskId,
        idempotencyKey: req.idempotencyKey,
        request: req,
        binding: nextBinding,
        reboundAt: now,
      });

      const contextObj = safeParseJson<Record<string, unknown>>(task.contextJson, {});
      const hadRejected =
        contextObj.dispatchBlocked === true ||
        this.getRejectedWorkerIdsForCurrentCycle(task).size > 0;
      const bumpGeneration = req.mode === "reconfirm_same_worker" && hadRejected;
      const nextGeneration =
        (typeof contextObj.dispatchGeneration === "number" ? contextObj.dispatchGeneration : 0) +
        (bumpGeneration ? 1 : 0);
      const shouldUpdateContext = contextObj.dispatchBlocked === true || bumpGeneration;

      this.store.updateTask(taskId, {
        status: "OPEN",
        activeAttemptId: null,
        pendingInputRequestJson: null,
        ...(shouldUpdateContext
          ? {
              contextJson: JSON.stringify({
                ...contextObj,
                ...(bumpGeneration ? { dispatchGeneration: nextGeneration } : {}),
                dispatchBlocked: false,
                dispatchBlockedReason: null,
                reboundAt: now,
              }),
            }
          : {}),
        updatedAt: now,
      });

      return {
        idempotent: false as const,
        binding: nextBinding,
      };
    });

    if (txOut.idempotent) {
      return {
        idempotent: true,
        task: this.store.getTask(taskId)!,
        binding: txOut.binding,
        dispatchedAttemptId: null,
      };
    }

    const dispatched = this.schedulePendingTasks();
    const dispatchedForTask = dispatched.find((a) => a.taskId === taskId);
    return {
      idempotent: false,
      task: this.store.getTask(taskId)!,
      binding: txOut.binding,
      dispatchedAttemptId: dispatchedForTask?.attemptId ?? null,
    };
  }

  private publicReworkPolicy(taskId: string): TaskReworkPolicy | undefined {
    const stored = this.store.getTaskReworkPolicy(taskId);
    if (!stored) return;
    const { followUpBinding, ...policy } = stored;
    return policy;
  }

  describeTaskRework(taskId: string) {
    const policy = this.publicReworkPolicy(taskId);
    const binding = this.store.getTaskReworkBinding(taskId);
    const rebinds = this.store.listTaskReworkRebinds(taskId);
    const task = this.store.getTask(taskId);
    const budget = task ? this.describeReworkBudget(task) : undefined;
    return {
      ...(policy ? { reworkPolicy: policy } : {}),
      ...(binding ? { reworkBinding: binding } : {}),
      ...(rebinds.length ? { reworkRebinds: rebinds } : {}),
      ...(budget ? { reworkBudget: budget } : {}),
    };
  }

  private taskReworkPolicy(taskId: string): TaskReworkPolicy {
    return this.store.getTaskReworkPolicy(taskId) ?? { affinity: "none" };
  }

  private taskHasReworkBudget(taskId: string): boolean {
    const policy = this.taskReworkPolicy(taskId);
    return policy.maxReworks !== undefined || policy.reworkBefore !== undefined;
  }

  private describeReworkBudget(task: TaskRecord) {
    const { maxReworks, reworkBefore } = this.taskReworkPolicy(task.taskId);
    if (maxReworks === undefined && reworkBefore === undefined) return undefined;
    // The durable audit row "applied" is written in the same SQLite
    // transaction as the state change; duplicate, stale and rejected rows
    // never debit the budget.
    const used = this.store.countAppliedReworks?.(task.taskId) ??
      this.store.listDecisionsByTask(task.taskId)
        .filter((entry) => entry.status === "applied" && entry.proposedAction === "rework").length;
    const remaining = maxReworks === undefined ? null : Math.max(0, maxReworks - used);
    const blockers: string[] = [];
    if (remaining === 0) blockers.push("rework_budget_exhausted");
    if (reworkBefore !== undefined && this.nowFn().getTime() >= Date.parse(reworkBefore)) blockers.push("rework_window_closed");
    if (task.status === "UNKNOWN" || task.status === "NEEDS_RECONCILE" ||
        this.store.listAttemptsByTask(task.taskId).some(({ status }) =>
          status === "UNKNOWN" || status === "NEEDS_RECONCILE" || status === "CANCEL_REQUESTED")) {
      blockers.push("rework_execution_unresolved");
    }
    return { used, remaining, ...(reworkBefore === undefined ? {} : { reworkBefore }), blockers };
  }

  private taskAuthScopeSha256(task: TaskRecord): string {
    return authScopeSha256(
      safeParseJson(task.authScopeJson, {
        mode: "read_only",
        allowedResources: [],
        allowedActions: [],
        forbiddenActions: [],
      }),
    );
  }

  private taskInputConstraintsSha256(task: TaskRecord): string {
    const requiredResources = [...new Set(safeParseJson<string[]>(task.requiredResourcesJson, []))].sort();
    const requiredCaps = safeParseJson<RequiredWorkerCapabilities>(task.requiredCapabilitiesJson, {});
    const canonicalCaps = {
      ...requiredCaps,
      ...(requiredCaps.dynamicResources !== undefined
        ? { dynamicResources: [...new Set(requiredCaps.dynamicResources)].sort() }
        : {}),
    };
    const deliverableSpec = safeParseJson<Record<string, unknown>>(task.deliverableSpecJson, {});
    return crypto
      .createHash("sha256")
      .update(
        JSON.stringify({
          inputVersion: task.inputVersion,
          phase: task.phase,
          requiredResources,
          requiredCapabilities: canonicalCaps,
          deliverableSpec,
        }),
      )
      .digest("hex");
  }

  private resolveTrustedPriorAttemptForReworkTx(
    task: TaskRecord,
    attempts: AttemptRecord[],
    reviewAttemptId?: string,
  ): AttemptRecord | undefined {
    const isUsablePrior = (att: AttemptRecord | undefined): att is AttemptRecord => {
      if (!att || att.taskId !== task.taskId) return false;
      if (att.status !== "COMPLETED" || att.phase !== task.phase || att.resultJson === null) {
        return false;
      }
      const parsedResult = safeParseJson<AttemptResultPayload | null>(att.resultJson, null);
      if (!parsedResult || parsedResult.inputVersion !== att.dispatchedInputVersion) {
        return false;
      }
      return att.dispatchedInputVersion <= task.inputVersion;
    };

    if (reviewAttemptId) {
      const att = this.store.getAttempt(reviewAttemptId);
      if (!isUsablePrior(att) || att.dispatchedInputVersion !== task.inputVersion) {
        return undefined;
      }
      return att;
    }

    const att = this.getCurrentVerifiableAttempt(task, attempts);
    if (!isUsablePrior(att)) return undefined;
    const verification = safeParseJson<VerificationDecision | null>(att.verificationJson, null);
    if (verification?.status === "stale") return undefined;
    return att;
  }

  private pinnedReworkAuthBlockers(task: TaskRecord, binding: TaskReworkBinding): string[] {
    const blockers: string[] = [];
    if (this.taskAuthScopeSha256(task) !== binding.authScopeSha256) {
      blockers.push("auth_scope_changed");
    }
    const slot = this.store.getChildSlot(task.taskId);
    if (slot) {
      for (const b of this.childBlockers(task, slot)) {
        if (!b.startsWith("dependency:")) blockers.push(b);
      }
    } else {
      const revoked = safeParseJson<DecisionActionKind[]>(task.revokedActionsJson, []);
      if (revoked.includes("rework")) blockers.push("rework_revoked");
      if (revoked.includes("dispatch_phase")) blockers.push("dispatch_revoked");
      const gate = safeParseJson<TaskApprovalGate | null>(task.approvalGateJson, null);
      const approvedKeys = safeParseJson<string[]>(task.approvedKeysJson, []);
      if (
        gate &&
        (gate.requiredForActions.includes("rework") || gate.requiredForActions.includes("dispatch_phase")) &&
        !approvedKeys.includes(gate.key)
      ) {
        blockers.push("approval_required");
      }
    }
    return [...new Set(blockers)];
  }

  private pinnedReworkInputDiff(task: TaskRecord, binding: TaskReworkBinding): string[] {
    const diff: string[] = [];
    if (task.inputVersion !== binding.inputVersion) diff.push("input_version_changed");
    if (task.phase !== binding.phase) diff.push("phase_changed");
    if (this.taskInputConstraintsSha256(task) !== binding.inputConstraintsSha256 && diff.length === 0) {
      diff.push("input_constraints_changed");
    }
    return diff;
  }

  private pinnedReworkBlocked(task: TaskRecord, binding = this.store.getTaskReworkBinding(task.taskId)): boolean {
    if (!binding || binding.mode !== "pinned") return false;
    return (
      this.pinnedReworkAuthBlockers(task, binding).length > 0 ||
      this.pinnedReworkInputDiff(task, binding).length > 0
    );
  }

  private canDeliverPinnedReworkAssignment(workerId: string, packet: TaskPacket): boolean {
    if (!packet.priorAttempt) return true;
    const task = this.store.getTask(packet.taskId);
    if (
      !task ||
      task.activeAttemptId !== packet.attemptId ||
      task.inputVersion !== packet.inputVersion ||
      task.phase !== packet.phase
    ) {
      return false;
    }
    const binding = this.store.getTaskReworkBinding(task.taskId);
    if (
      !binding ||
      binding.mode !== "pinned" ||
      binding.targetWorkerId !== workerId ||
      binding.priorAttemptId !== packet.priorAttempt.attemptId ||
      binding.priorInputVersion !== packet.priorAttempt.inputVersion
    ) {
      return false;
    }
    return !this.pinnedReworkBlocked(task, binding);
  }

  private workerStaticMismatchDetails(
    worker: { workerId: string; runtime: string; capabilitiesJson: string },
    task: TaskRecord,
  ): string[] {
    const details: string[] = [];
    if (this.allowedWorkers && !this.allowedWorkers.has(worker.workerId)) {
      details.push("worker_not_allowed");
    }
    const requiredResources = safeParseJson<string[]>(task.requiredResourcesJson, []);
    const requiredCaps = safeParseJson<RequiredWorkerCapabilities>(task.requiredCapabilitiesJson, {});
    const caps = safeParseJson<WorkerCapabilities>(worker.capabilitiesJson, {
      runtime: worker.runtime,
      resources: [],
      supportsAppendInput: false,
      supportsQuery: false,
      supportsCancel: false,
      supportsResume: false,
      inputAckGranularity: "received",
      maxConcurrency: 1,
    });
    for (const res of requiredResources) {
      if (!caps.resources.includes(res)) {
        details.push(`missing_resource:${res}`);
      }
    }
    if (requiredCaps.supportsAppendInput && !caps.supportsAppendInput) details.push("missing_cap:supportsAppendInput");
    if (requiredCaps.supportsQuery && !caps.supportsQuery) details.push("missing_cap:supportsQuery");
    if (requiredCaps.supportsCancel && !caps.supportsCancel) details.push("missing_cap:supportsCancel");
    if (requiredCaps.supportsResume && !caps.supportsResume) details.push("missing_cap:supportsResume");
    const dynamicReq = requiredCaps.dynamicResources ?? [];
    if (dynamicReq.length > 0 && !this.workerHasDynamicResources(worker.workerId, dynamicReq)) {
      details.push("dynamic_resources_unavailable");
    }
    return details;
  }

  private evaluatePinnedReworkWait(
    task: TaskRecord,
    binding: TaskReworkBinding,
    activeCounts?: Map<string, number>,
  ): DispatchWaitInfo | undefined {
    const slot = this.store.getChildSlot(task.taskId);
    const startWindowClosed = !!slot && this.childStartWindowClosed(this.childPlanStartBefore(slot));
    const authBlockers = this.pinnedReworkAuthBlockers(task, binding);
    if (authBlockers.length > 0) {
      return {
        reason: "pinned_rework_authorization_changed",
        workerId: binding.targetWorkerId,
        priorAttemptId: binding.priorAttemptId,
        priorInputVersion: binding.priorInputVersion,
        bindingInputVersion: binding.inputVersion,
        currentInputVersion: task.inputVersion,
        details: authBlockers,
        rebindAllowed: !startWindowClosed && authBlockers.every((b) => b === "auth_scope_changed"),
      };
    }

    const inputDiff = this.pinnedReworkInputDiff(task, binding);
    if (inputDiff.length > 0) {
      return {
        reason: "pinned_rework_input_changed",
        workerId: binding.targetWorkerId,
        priorAttemptId: binding.priorAttemptId,
        priorInputVersion: binding.priorInputVersion,
        bindingInputVersion: binding.inputVersion,
        currentInputVersion: task.inputVersion,
        details: inputDiff,
        rebindAllowed: !startWindowClosed,
      };
    }

    const excludedWorkers = this.getRejectedWorkerIdsForCurrentCycle(task);
    if (excludedWorkers.has(binding.targetWorkerId)) {
      return {
        reason: "pinned_worker_incompatible",
        workerId: binding.targetWorkerId,
        priorAttemptId: binding.priorAttemptId,
        priorInputVersion: binding.priorInputVersion,
        bindingInputVersion: binding.inputVersion,
        currentInputVersion: task.inputVersion,
        details: ["worker_rejected_attempt"],
        rebindAllowed: !startWindowClosed,
      };
    }

    const worker = this.store.getWorker(binding.targetWorkerId);
    if (!worker || !worker.online) {
      return {
        reason: "pinned_worker_offline",
        workerId: binding.targetWorkerId,
        priorAttemptId: binding.priorAttemptId,
        priorInputVersion: binding.priorInputVersion,
        bindingInputVersion: binding.inputVersion,
        currentInputVersion: task.inputVersion,
        rebindAllowed: !startWindowClosed,
      };
    }

    const mismatches = this.workerStaticMismatchDetails(worker, task);
    if (mismatches.length > 0) {
      return {
        reason: "pinned_worker_incompatible",
        workerId: binding.targetWorkerId,
        priorAttemptId: binding.priorAttemptId,
        priorInputVersion: binding.priorInputVersion,
        bindingInputVersion: binding.inputVersion,
        currentInputVersion: task.inputVersion,
        details: mismatches,
        rebindAllowed: !startWindowClosed,
      };
    }

    const caps = safeParseJson<WorkerCapabilities>(worker.capabilitiesJson, {
      runtime: worker.runtime,
      resources: [],
      supportsAppendInput: false,
      supportsQuery: false,
      supportsCancel: false,
      supportsResume: false,
      inputAckGranularity: "received",
      maxConcurrency: 1,
    });
    const count = activeCounts?.get(worker.workerId) ?? this.occupied(worker.workerId);
    if (count >= caps.maxConcurrency) {
      return {
        reason: "pinned_worker_busy",
        workerId: binding.targetWorkerId,
        priorAttemptId: binding.priorAttemptId,
        priorInputVersion: binding.priorInputVersion,
        bindingInputVersion: binding.inputVersion,
        currentInputVersion: task.inputVersion,
        rebindAllowed: !startWindowClosed,
      };
    }

    return undefined;
  }

  describeDispatchWait(task: TaskRecord): DispatchWaitInfo | undefined {
    const unsent = task.activeAttemptId && task.status === "DISPATCHING" &&
      this.store.getChildDispatchExposure(task.activeAttemptId) === false;
    const contextObj = safeParseJson<Record<string, unknown>>(task.contextJson, {});
    const dispatchBlocked = task.status === "WAITING_INPUT" && contextObj.dispatchBlocked === true;
    const binding = this.store.getTaskReworkBinding(task.taskId);
    if (binding?.mode === "pinned" && (task.status === "OPEN" || unsent || dispatchBlocked)) {
      const pinnedWait = this.evaluatePinnedReworkWait(task, binding);
      if (pinnedWait) return pinnedWait;
    }
    const required = this.requiredDynamicResources(task);
    if (required.length && (task.status === "OPEN" || unsent) && this.dynamicDispatchAuthorized(task) &&
        !this.store.listWorkers().some(worker => worker.online && this.workerMatchesTaskRequirements(worker, task))) {
      return { reason: "dynamic_resources_unavailable", required };
    }
  }

  private retireStalePinnedReservationsTx(now: string): boolean {
    let retired = false;
    for (const att of this.store.listAttemptsByStatuses(["DISPATCHING"])) {
      if (this.store.getChildDispatchExposure(att.attemptId) !== false) continue;
      const packet = safeParseJson<TaskPacket | null>(att.packetJson, null);
      if (!packet?.priorAttempt) continue;
      if (this.canDeliverPinnedReworkAssignment(att.workerId, packet)) continue;
      const reason = "pinned_rework_constraints_changed_before_dispatch";
      this.store.updateAttempt(att.attemptId, { status: "CANCELLED", error: reason, updatedAt: now });
      for (const msg of this.store.listPendingOutboundMessages(att.workerId)) {
        if (msg.msgType === "attempt.assign" && msg.attemptId === att.attemptId) {
          this.store.updateMessageDelivery(msg.messageId, "rejected", reason, now);
        }
      }
      const task = this.store.getTask(att.taskId);
      if (task && task.status === "DISPATCHING" && task.activeAttemptId === att.attemptId) {
        this.store.updateTask(task.taskId, { status: "OPEN", activeAttemptId: null, updatedAt: now });
      }
      retired = true;
    }
    return retired;
  }

  private retireStaleDynamicReservationsTx(now: string): boolean {
    let retired = false;
    for (const att of this.store.listAttemptsByStatuses(["DISPATCHING"])) {
      if (this.store.getChildDispatchExposure(att.attemptId) !== false) continue;
      const task = this.store.getTask(att.taskId);
      if (!task || task.status !== "DISPATCHING" || task.activeAttemptId !== att.attemptId) continue;
      const required = this.requiredDynamicResources(task);
      if (!required.length || (this.workerHasDynamicResources(att.workerId, required) && this.dynamicDispatchAuthorized(task))) continue;
      const reason = "dynamic_resources_unavailable_before_dispatch";
      this.store.updateAttempt(att.attemptId, { status: "CANCELLED", error: reason, updatedAt: now });
      for (const msg of this.store.listPendingOutboundMessages(att.workerId)) {
        if (msg.msgType === "attempt.assign" && msg.attemptId === att.attemptId) {
          this.store.updateMessageDelivery(msg.messageId, "rejected", reason, now);
        }
      }
      this.store.updateTask(task.taskId, { status: "OPEN", activeAttemptId: null, updatedAt: now });
      retired = true;
    }
    return retired;
  }

  private workerMatchesTaskRequirements(
    worker: { workerId: string; runtime: string; capabilitiesJson: string },
    task: TaskRecord,
  ): boolean {
    const requiredResources = safeParseJson<string[]>(
      task.requiredResourcesJson,
      [],
    );
    const requiredCaps = safeParseJson<RequiredWorkerCapabilities>(
      task.requiredCapabilitiesJson,
      {},
    );
    const caps = safeParseJson<WorkerCapabilities>(worker.capabilitiesJson, {
      runtime: worker.runtime,
      resources: [],
      supportsAppendInput: false,
      supportsQuery: false,
      supportsCancel: false,
      supportsResume: false,
      inputAckGranularity: "received",
      maxConcurrency: 1,
    });
    for (const res of requiredResources) {
      if (!caps.resources.includes(res)) return false;
    }
    const slot = this.store.getChildSlot(task.taskId);
    const lease = slot && this.childWriteResources(slot);
    if (lease && (!caps.supportsChildWriteLeases || !caps.supportsQuery ||
        !lease.resources.every(resource=>caps.resources.includes(resource)))) return false;
    if (this.store.monetaryBudget?.getLatestAuthorization(this.monetaryRootTaskId(task.taskId)) &&
        (!caps.supportsMonetaryCaps || !caps.supportsQuery)) return false;
    if (requiredCaps.supportsAppendInput && !caps.supportsAppendInput)
      return false;
    if (requiredCaps.supportsQuery && !caps.supportsQuery) return false;
    if (requiredCaps.supportsCancel && !caps.supportsCancel) return false;
    if (requiredCaps.supportsResume && !caps.supportsResume) return false;
    return this.workerHasDynamicResources(worker.workerId, requiredCaps.dynamicResources ?? []);
  }

  private findEligibleWorkerForTask<
    T extends { workerId: string; runtime: string; capabilitiesJson: string },
  >(
    task: TaskRecord,
    workers: T[],
    activeCounts: Map<string, number>,
    excludedWorkerIds: Set<string>,
  ): T | undefined {
    const binding = this.store.getTaskReworkBinding(task.taskId);
    if (binding?.mode === "pinned") {
      if (this.pinnedReworkBlocked(task, binding)) return undefined;
      if (this.allowedWorkers && !this.allowedWorkers.has(binding.targetWorkerId)) return undefined;
      const target = workers.find((w) => w.workerId === binding.targetWorkerId);
      if (!target || excludedWorkerIds.has(target.workerId)) return undefined;
      const caps = safeParseJson<WorkerCapabilities>(target.capabilitiesJson, {
        runtime: target.runtime,
        resources: [],
        supportsAppendInput: false,
        supportsQuery: false,
        supportsCancel: false,
        supportsResume: false,
        inputAckGranularity: "received",
        maxConcurrency: 1,
      });
      const count = activeCounts.get(target.workerId) ?? 0;
      if (count >= caps.maxConcurrency) return undefined;
      return this.workerMatchesTaskRequirements(target, task) ? target : undefined;
    }

    return workers.find((w) => {
      if (excludedWorkerIds.has(w.workerId)) return false;
      const caps = safeParseJson<WorkerCapabilities>(w.capabilitiesJson, {
        runtime: w.runtime,
        resources: [],
        supportsAppendInput: false,
        supportsQuery: false,
        supportsCancel: false,
        supportsResume: false,
        inputAckGranularity: "received",
        maxConcurrency: 1,
      });
      const count = activeCounts.get(w.workerId) ?? 0;
      if (count >= caps.maxConcurrency) return false;
      return this.workerMatchesTaskRequirements(w, task);
    });
  }

  private markTaskDispatchBlockedTx(
    task: TaskRecord,
    attemptId: string,
    reason: string,
    contextObj: Record<string, unknown>,
    dispatchGeneration: number,
    now: string,
  ): void {
    const req: PendingInputRequest = {
      requestId: newId("req"),
      attemptId,
      kind: "decision",
      prompt: `Dispatch blocked: worker rejected attempt ${attemptId} (${reason}). Adjust worker/environment or retry task.`,
      requestedAt: now,
    };
    this.store.updateTask(task.taskId, {
      status: "WAITING_INPUT",
      activeAttemptId: null,
      pendingInputRequestJson: JSON.stringify(req),
      contextJson: JSON.stringify({
        ...contextObj,
        dispatchBlocked: true,
        dispatchBlockedReason: reason,
        dispatchBlockedAt: now,
      }),
      updatedAt: now,
    });
    this.insertNotificationTx(
      {
        idempotencyKey: `dispatch_blocked:${task.taskId}:g${dispatchGeneration}:v${task.inputVersion}:${attemptId}`,
        taskId: task.taskId,
        attemptId,
        kind: "anomaly",
        summary: `Task ${task.taskId} dispatch blocked after worker rejection: ${reason}`,
        details: {
          attemptId,
          reason,
          dispatchGeneration,
          inputVersion: task.inputVersion,
        },
      },
      now,
    );
  }

  private enqueueTriggerTx(
    taskId: string,
    kind: DecisionTriggerKind,
    dedupKey: string | null,
    summary: string | null,
    payload: Record<string, unknown>,
    now: string,
    explicitPolicy = false,
  ): TaskTriggerRecord | null {
    if (!explicitPolicy && this.followUps.enabled(taskId)) return null;
    const continuationTrigger = kind === "worker_result" && !this.store.getChildSlot(taskId) &&
      this.continuationConfig(taskId) !== undefined;
    if (!explicitPolicy && !continuationTrigger && (!this.plugins.hasDecisionPolicies() ||
        (this.store.getChildSlot(taskId) && !this.isPlanningNode(taskId)))) {
      return null;
    }
    if (dedupKey) {
      const existing = this.store.getTriggerByDedupKey(dedupKey);
      if (existing) {
        return null;
      }
    }
    const trigger: TaskTriggerRecord = {
      triggerId: newId("trg"),
      taskId,
      kind,
      dedupKey,
      summary,
      payloadJson: JSON.stringify(payload),
      status: "PENDING",
      error: null,
      createdAt: now,
      updatedAt: now,
    };
    this.store.insertTrigger(trigger);
    return trigger;
  }

  private getCurrentVerifiableAttempt(
    task: TaskRecord,
    attempts: AttemptRecord[],
  ): AttemptRecord | undefined {
    const withResults = [...attempts]
      .reverse()
      .filter((a) => a.resultJson !== null);
    for (const candidate of withResults) {
      if (!this.isAttemptSupersededTx(task, candidate, attempts)) {
        return candidate;
      }
    }
    return undefined;
  }

  private isAttemptSupersededTx(
    task: TaskRecord,
    att: AttemptRecord,
    preloadedAttempts?: AttemptRecord[],
  ): boolean {
    if (task.activeAttemptId !== null && task.activeAttemptId !== att.attemptId) {
      return true;
    }
    const attempts =
      preloadedAttempts ?? this.store.listAttemptsByTask(task.taskId);
    const idx = attempts.findIndex((a) => a.attemptId === att.attemptId);
    if (idx === -1) return false;
    for (let i = idx + 1; i < attempts.length; i++) {
      const later = attempts[i];
      if (
        later.resultJson !== null ||
        later.status === "DISPATCHING" ||
        later.status === "RUNNING" ||
        later.status === "WAITING_INPUT" ||
        later.status === "NEEDS_RECONCILE" ||
        later.status === "UNKNOWN"
      ) {
        return true;
      }
    }
    return false;
  }

  private taskRequiresVerification(task: TaskRecord): boolean {
    if (this.store.goalOwners?.getBinding(task.taskId) ||
        this.store.listAttemptsByTask(task.taskId).some(attempt=>attempt.dispatchedInputVersion===task.inputVersion &&
          !!this.adoptedProtectedNative(attempt))) return true;
    const ctxObj = safeParseJson<Record<string, unknown>>(task.contextJson, {});
    if (typeof ctxObj.__requiresVerification === "boolean") {
      return ctxObj.__requiresVerification;
    }
    const plugin = this.plugins.getWorkPlugin(task.pluginName);
    if (plugin && typeof plugin.requiresVerification === "boolean") {
      return plugin.requiresVerification;
    }
    return true;
  }

  private computeAllowedActions(
    task: TaskRecord,
    _latestAttempt: AttemptRecord | undefined,
  ): DecisionActionKind[] {
    if (task.status === "CANCELLED" || task.status === "COMPLETED") {
      return [];
    }

    if (this.nativeReviewPending(task)) return ["noop"];
    const last=this.store.listAttemptsByTask(task.taskId).at(-1);
    if(last && last.dispatchedInputVersion===task.inputVersion && !this.nativeAdoptedSourceCurrent(task,last))return ["noop"];
    const grantRecords=this.capabilityRecords(task.taskId,task.inputVersion);
    const revoked = new Set(
      safeParseJson<DecisionActionKind[]>(task.revokedActionsJson, []),
    );
    const approvedKeys = new Set(
      safeParseJson<string[]>(task.approvedKeysJson, []),
    );
    const gate = safeParseJson<TaskApprovalGate | null>(
      task.approvalGateJson,
      null,
    );
    const gateLockedActions = new Set<DecisionActionKind>();
    if (gate && !approvedKeys.has(gate.key)) {
      for (const act of gate.requiredForActions ?? ["dispatch_phase"]) {
        gateLockedActions.add(act);
      }
    }

    const hasLiveAttempt =
      task.activeAttemptId !== null &&
      (() => {
        const active = this.store.getAttempt(task.activeAttemptId);
        return (
          active !== undefined &&
          active.status !== "COMPLETED" &&
          active.status !== "FAILED" &&
          active.status !== "CANCELLED"
        );
      })();

    const attempts = this.store.listAttemptsByTask(task.taskId);
    const currentVerifiableAttempt = this.getCurrentVerifiableAttempt(
      task,
      attempts,
    );

    const candidate: DecisionActionKind[] = [
      "noop",
      "notify",
      "schedule_timer",
      "wait_approval",
    ];
    const parentPlan = this.store.getChildPlan(task.taskId, task.inputVersion);
    const planning = this.isPlanningNode(task.taskId);
    if (!hasLiveAttempt && !this.store.getChildSlot(task.taskId)) {
      candidate.push("dispatch_children");
      if (!parentPlan) {
        candidate.push("dispatch_phase");
        if (!(this.describeReworkBudget(task)?.blockers.length)) candidate.push("rework");
      }
    } else if (!hasLiveAttempt && planning && !parentPlan) {
      // A planning node may propose the next level; it is never dispatched
      // to a Worker and cannot complete itself.
      candidate.push("dispatch_children");
    }
    if (
      task.status === "VERIFYING" &&
      currentVerifiableAttempt &&
      currentVerifiableAttempt.status === "COMPLETED" &&
      currentVerifiableAttempt.resultJson !== null
    ) {
      candidate.push("reverify_result");
    }

    const requiresVerification = this.taskRequiresVerification(task);
    if (!requiresVerification) {
      if (task.status === "OPEN" || task.status === "VERIFYING") {
        candidate.push("complete_task");
      }
    } else if (currentVerifiableAttempt?.verificationJson) {
      const latestVerification = safeParseJson<VerificationDecision | null>(
        currentVerifiableAttempt.verificationJson,
        null,
      );
      if (
        latestVerification?.status === "verified" &&
        currentVerifiableAttempt.dispatchedInputVersion === task.inputVersion
      ) {
        candidate.push("complete_task");
      }
    }

    return candidate.filter(
      (act) => !revoked.has(act) && !gateLockedActions.has(act) &&
        !(grantRecords.length && (["dispatch_children","rework","complete_task","reverify_result","wait_approval"].includes(act) ||
          (act==="dispatch_phase" && grantRecords.some(r=>r.binding)))) &&
        !(parentPlan && (act === "complete_task" || act === "reverify_result")) &&
        !(planning && (act === "complete_task" || act === "dispatch_phase" || act === "rework")),
    );
  }

  private buildDecisionPolicyContext(
    trigger: TaskTriggerRecord,
    task: TaskRecord,
  ): DecisionPolicyContext {
    const attempts = this.store.listAttemptsByTask(task.taskId);
    const latestAttempt =
      attempts.length > 0 ? attempts[attempts.length - 1] : undefined;
    const currentVerifiableAttempt = this.getCurrentVerifiableAttempt(
      task,
      attempts,
    );

    const pendingApprovalRaw = safeParseJson<TaskApprovalGate | null>(
      task.approvalGateJson,
      null,
    );
    const approvedKeys = safeParseJson<string[]>(task.approvedKeysJson, []);
    const pendingApproval =
      pendingApprovalRaw && !approvedKeys.includes(pendingApprovalRaw.key)
        ? pendingApprovalRaw
        : undefined;

    return {
      trigger: {
        triggerId: trigger.triggerId,
        kind: trigger.kind,
        occurredAt: trigger.createdAt,
        summary: trigger.summary ?? undefined,
        payload: safeParseJson<Record<string, unknown>>(trigger.payloadJson, {}),
      },
      task: {
        ...this.buildWorkPluginContext(task),
        authScope: safeParseJson(task.authScopeJson, {
          mode: "read_only",
          allowedResources: [],
          allowedActions: [],
          forbiddenActions: [],
        }),
        activeAttemptId: task.activeAttemptId,
        approvedKeys,
        revokedActions: safeParseJson<DecisionActionKind[]>(
          task.revokedActionsJson,
          [],
        ),
        pendingApproval,
      },
      allowedActions: this.computeAllowedActions(task, latestAttempt),
      reworkBudget: this.describeReworkBudget(task),
      ...(this.store.monetaryBudget?.getLatestAuthorization(this.monetaryRootTaskId(task.taskId))
        ? { monetaryBudget: this.buildMonetaryBudgetSummaryTx(this.monetaryRootTaskId(task.taskId), false) }
        : {}),
      childPlan: this.childObserverPlan(task),
      latestResult: currentVerifiableAttempt
        ? {
            attemptId: currentVerifiableAttempt.attemptId,
            inputVersion: currentVerifiableAttempt.dispatchedInputVersion,
            payload: JSON.parse(
              currentVerifiableAttempt.resultJson!,
            ) as AttemptResultPayload,
            verification: currentVerifiableAttempt.verificationJson
              ? (JSON.parse(
                  currentVerifiableAttempt.verificationJson,
                ) as VerificationDecision)
              : undefined,
          }
        : undefined,
    };
  }

  private recordDecisionAuditTx(
    entry: Omit<TaskDecisionRecord, "decisionId" | "createdAt">,
    triggerStatus: "PROCESSED" | "FAILED",
    triggerError: string | null,
    now: string,
  ): void {
    this.store.insertDecision({
      decisionId: newId("dec"),
      createdAt: now,
      ...entry,
    });
    this.store.updateTriggerStatus(
      entry.triggerId,
      triggerStatus,
      triggerError,
      now,
    );
  }

  describeTaskContinuation(taskId: string) {
    const config = this.continuationConfig(taskId);
    if (!config) return {};
    const { rootTaskId, policy } = config;
    const used = this.store.continuation!.countContinuationCalls(rootTaskId);
    const progress = policy.strategy ? this.store.continuation!.getContinuationProgress(taskId) : undefined;
    const recovery = this.currentContinuationRecovery(taskId);
    return { continuationBudget: {
      rootTaskId, used, remaining: Math.max(0, policy.maxCalls - used), decideBefore: policy.decideBefore,
      reconcilePending: this.store.continuation!.countContinuationCalls(rootTaskId, "reconcile_pending"),
      ...(recovery ? { recovery } : {}),
      ...(policy.strategy ? { strategy: {
        selected: progress?.selected ?? policy.strategy.initial,
        tried: progress?.tried ?? [],
        stalledReworks: progress?.stalledReworks ?? 0,
        maxStalledReworks: policy.strategy.maxStalledReworks,
        waiting: progress?.waiting ?? false,
        progressFingerprint: progress?.progressFingerprint ?? null,
        ...(policy.strategy.maxLocalReworks === undefined ? {} : {
          maxLocalReworks: policy.strategy.maxLocalReworks,
          localReworks: progress?.localReworks ?? {},
        }),
      } } : {}),
    } };
  }

  private continuationConfig(taskId: string): { rootTaskId: string; policy: TaskContinuationPolicy } | undefined {
    if (!this.store.continuation) return undefined;
    const rootTaskId = this.childSlotChain(taskId).at(-1)?.parentTaskId ?? taskId;
    const policy = this.store.continuation.getContinuationPolicy(rootTaskId);
    return policy ? { rootTaskId, policy } : undefined;
  }

  /** Call inside a transaction when a root clock observation must be durable. */
  private continuationNow(rootTaskId?: string): number {
    const monoMs = this.continuationMonotonicNow();
    const projected = this.continuationClockBase.wallMs + Math.max(0, monoMs - this.continuationClockBase.monoMs);
    const wallMs = this.nowFn().getTime();
    const savedMs = rootTaskId ? this.store.continuation?.getContinuationClock(rootTaskId) ?? 0 : 0;
    const current = Math.max(projected, wallMs, savedMs);
    if (current > projected) this.continuationClockBase = { wallMs: current, monoMs };
    if (rootTaskId) this.store.continuation?.observeContinuationClock(rootTaskId, current);
    return current;
  }

  private isContinuationTriggerPending(triggerId: string): boolean {
    return this.store.getTriggerById
      ? this.store.getTriggerById(triggerId)?.status === "PENDING"
      : this.store.listPendingTriggers().some((pending) => pending.triggerId === triggerId);
  }

  private continuationWorkerOutcomeUnresolved(status: AttemptStatus): boolean {
    return status === "UNKNOWN" || status === "NEEDS_RECONCILE" || status === "CANCEL_REQUESTED";
  }

  private unresolvedContinuationAttempt(task: TaskRecord): AttemptRecord | undefined {
    const active = task.activeAttemptId ? this.store.getAttempt(task.activeAttemptId) : undefined;
    return active && this.continuationWorkerOutcomeUnresolved(active.status) ? active :
      this.store.listAttemptsByTask(task.taskId).find(({ status }) => this.continuationWorkerOutcomeUnresolved(status));
  }

  private currentContinuationRecovery(taskId: string) {
    const task = this.store.getTask(taskId);
    const saved = this.store.continuation?.getContinuationRecovery(taskId);
    if (!task || !saved || saved.inputVersion !== task.inputVersion ||
        task.status === "CANCELLED" || task.status === "COMPLETED") return undefined;
    const slot = this.store.getChildSlot(taskId);
    if (slot && !this.childParentIsCurrent(slot)) return undefined;
    if (saved.action.kind === "reconcile_worker_execution") {
      const att = this.store.getAttempt(saved.action.attemptId);
      if (!att || att.taskId !== taskId || !this.continuationWorkerOutcomeUnresolved(att.status)) return undefined;
    }
    if (saved.action.kind === "inspect_indeterminate_call" &&
        !this.isCurrentIndeterminateCall(task, saved.action.triggerId)) return undefined;
    if (saved.action.kind === "review_existing_permissions" && saved.triggerId) {
      if (this.queuedOwnerRework(task)?.triggerId === saved.triggerId) return saved;
      const trigger = this.store.getTriggerById?.(saved.triggerId);
      if (trigger) {
        const review = trigger.kind === "external_event" && trigger.dedupKey?.startsWith(childReviewTriggerPrefix);
        const payload = review ? safeParseJson<{ source?: string }>(trigger.payloadJson, {}) : undefined;
        if (this.continuationGlobalBlocker(task, this.buildDecisionPolicyContext(trigger, task),
            review ? payload?.source ?? "" : null, this.nowFn().getTime(), trigger.kind === "goal_owner_review") !== "continuation_not_authorized") return undefined;
      }
    }
    return saved;
  }

  private isCurrentIndeterminateCall(task: TaskRecord, triggerId: string): boolean {
    const call = this.store.continuation?.getContinuationCall(triggerId);
    if (!call || (call.state !== "reserved" && call.state !== "reconcile_pending") || call.taskId !== task.taskId) return false;
    const source = this.continuationSource(task);
    return !!source && call.inputVersion === source.inputVersion &&
      call.attemptId === source.attemptId && call.snapshotSha256 === source.snapshotSha256;
  }

  private recordContinuationRecovery(
    task: TaskRecord, action: ContinuationRecoveryAction, observedAt: string, triggerId?: string,
  ): void {
    const current = this.store.getTask(task.taskId);
    if (!current || current.inputVersion !== task.inputVersion || current.status === "CANCELLED" ||
        current.status === "COMPLETED") return;
    const slot = this.store.getChildSlot(task.taskId);
    if (slot && !this.childParentIsCurrent(slot)) return;
    if (action.kind === "inspect_indeterminate_call" &&
        !this.isCurrentIndeterminateCall(current, action.triggerId)) return;
    this.store.continuation?.putContinuationRecovery(task.taskId, {
      action, observedAt, inputVersion: task.inputVersion, ...(triggerId ? { triggerId } : {}),
    });
  }

  private recordContinuationWorkerRecovery(task: TaskRecord, attemptId: string, now: string): void {
    if (!this.continuationConfig(task.taskId)) return;
    this.recordContinuationRecovery(task, { kind: "reconcile_worker_execution", reason: "worker_outcome_unknown", attemptId }, now);
  }

  private continuationRecoveryAction(task: TaskRecord, reason: string, callId: string): ContinuationRecoveryAction | undefined {
    switch (reason) {
      case "continuation_waiting_for_progress": return { kind: "await_verified_progress", reason: "explicit_wait" };
      case "continuation_no_progress": return { kind: "await_verified_progress", reason: "stalled" };
      case "continuation_no_alternative": return { kind: "await_verified_progress", reason: "no_alternative" };
      case "continuation_deadline": return { kind: "review_goal", reason: "deadline" };
      case "continuation_budget_exhausted": return { kind: "review_goal", reason: "global_budget" };
      case "monetary_budget_exhausted":
      case "monetary_callback_not_supported":
      case "monetary_authorization_revoked":
      case "monetary_authorization_expired":
      case "monetary_authorization_stale":
      case "monetary_meter_missing":
      case "monetary_conflict_unresolved":
        return { kind: "review_goal", reason: "monetary_budget" };
      case "continuation_not_authorized": return { kind: "review_existing_permissions", reason: "permission" };
      case "continuation_result_unknown": return { kind: "inspect_indeterminate_call", reason: "executor_outcome_unknown", triggerId: callId };
      case "continuation_worker_outcome_unknown": {
        const attempt = this.unresolvedContinuationAttempt(task);
        return attempt && { kind: "reconcile_worker_execution", reason: "worker_outcome_unknown", attemptId: attempt.attemptId };
      }
    }
  }

  private continuationGlobalBlocker(
    task: TaskRecord, context: DecisionPolicyContext, reviewSource: string | null, now: number, ownerCase = false,
  ): string | undefined {
    const rework = this.describeReworkBudget(task);
    const slot = this.store.getChildSlot(task.taskId);
    if ((rework?.reworkBefore !== undefined && now >= Date.parse(rework.reworkBefore)) ||
        (slot && this.childStartWindowClosed(this.childPlanStartBefore(slot), now))) return "continuation_deadline";
    if (rework?.remaining === 0) return "continuation_budget_exhausted";
    const monetaryBlocker = this.continuationMonetaryBlocker(task, now);
    if (monetaryBlocker) return monetaryBlocker;
    const application = ownerCase && this.store.goalOwners?.getBinding(task.taskId)?.applyAdvice;
    const exactApproval = application && (slot ? application.useChildApprovalGate && slot.approvalKey : application.approvalKey);
    if (application && (!exactApproval || !safeParseJson<string[]>(task.approvedKeysJson, []).includes(exactApproval) ||
        this.childSlotChain(task.taskId).some((link) => {
          const ancestor = this.store.getTask(link.parentTaskId);
          return !ancestor || this.childReviewPermissionBlockers(task, ancestor).length > 0;
        }))) return "continuation_not_authorized";
    const ownerChild = ownerCase && slot;
    const reviewBlockers = ownerChild ? [
      ...this.childBlockers(task, slot),
      ...this.childReviewPermissionBlockers(task, this.store.getTask(slot.parentTaskId)!),
      ...this.childPlanNewDispatchBlockers(slot).filter((reason) =>
        reason !== "plan_concurrency_limit" &&
        reason !== "monetary_budget_exhausted" &&
        !reason.startsWith("write_resource_conflict:")),
    ] : reviewSource === null ? [] : this.childReviewReworkBlockers(task, reviewSource);
    if (reviewBlockers.includes("start_budget_exhausted")) return "continuation_budget_exhausted";
    if (context.task.pendingApproval || context.task.revokedActions.some((a) => a === "dispatch_phase" || a === "rework") ||
        reviewBlockers.some((reason) => [
          "rework_revoked", "dispatch_revoked", "approval_required", "parent_approval_required",
          "rework_approval_required", "parent_rework_approval_required", "authorization_no_longer_within_parent",
        ].includes(reason))) return "continuation_not_authorized";
    const reworkAllowed = ownerChild || reviewSource !== null
      ? reviewBlockers.length === 0 : context.allowedActions.includes("rework");
    return reworkAllowed ? undefined : "continuation_rework_ineligible";
  }

  private finishContinuationTrigger(
    trigger: TaskTriggerRecord, task: TaskRecord, policy: TaskContinuationPolicy, reason: string, callId = trigger.triggerId,
  ): void {
    const now = this.nowIso();
    const recovery = this.continuationRecoveryAction(task, reason, callId);
    if (recovery) this.recordContinuationRecovery(task, recovery, now, trigger.triggerId);
    this.recordDecisionAuditTx({
      actionKey: null, triggerId: trigger.triggerId, taskId: task.taskId, policyName: policy.executor,
      triggerKind: trigger.kind, inputVersion: task.inputVersion, proposedAction: "noop", status: "rejected",
      reason, payloadJson: JSON.stringify(recovery ? { recovery } : {}), error: null,
    }, "PROCESSED", null, now);
  }

  private continuationSource(task: TaskRecord): ChildPlanSource | null {
    if (task.status !== "VERIFYING" || task.activeAttemptId) return null;
    const slot = this.store.getChildSlot(task.taskId);
    if (slot && !this.childParentIsCurrent(slot)) return null;
    if (this.unresolvedContinuationAttempt(task)) return null;
    const snapshot = this.currentChildPlanSource(task);
    if (!snapshot) return null;
    const attempt = this.store.getAttempt(snapshot.attemptId);
    if(attempt && !this.nativeAdoptedSourceCurrent(task,attempt))return null;
    const verification = safeParseJson<VerificationDecision | null>(attempt?.verificationJson, null);
    return verification?.status === "rejected" || verification?.status === "needs_review" ? snapshot : null;
  }

  private goalCounterevidenceRecords(caseRecord: GoalReviewCase) {
    const attempt = this.store.getAttempt(caseRecord.attemptId);
    const byId = new Map<string, Readonly<{ id: string; kind: string; excerpt: string }> | null>();
    if (!attempt || attempt.taskId !== caseRecord.taskId) return byId;
    const raw = safeParseJson<unknown>(attempt.evidenceJson, []);
    if (!Array.isArray(raw)) return byId;
    for (const item of raw as unknown[]) {
      if (!item || typeof item !== "object" || !("id" in item) ||
          typeof item.id !== "string" || !/^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$/.test(item.id)) continue;
      const id = item.id;
      // Reject ambiguous IDs even when the conflicting occurrence is not otherwise visible.
      const kind = "kind" in item && item.kind;
      const excerpt = "excerpt" in item && item.excerpt;
      byId.set(id, byId.has(id) || typeof kind !== "string" || !kind || kind.length > 80 ||
        typeof excerpt !== "string" || !excerpt || excerpt.length > 1200 ? null : Object.freeze({ id, kind, excerpt }));
    }
    return byId;
  }

  private goalCounterevidenceRefs(caseRecord: GoalReviewCase): readonly string[] {
    return Object.freeze([...this.goalCounterevidenceRecords(caseRecord)].filter(([, item]) => !!item)
      .map(([id]) => id).sort().slice(0, 32));
  }

  private async evaluateContinuation(
    trigger: TaskTriggerRecord,
    inputTask: TaskRecord,
    sourceTrigger: ChildPlanSource | null,
    reviewSource: string | null,
    config: { rootTaskId: string; policy: TaskContinuationPolicy },
    goalCase?: GoalReviewCase,
  ): Promise<{ proposal: unknown; call: ContinuationCallRecord } | null> {
    const store = this.store.continuation!;
    const { rootTaskId, policy } = config;
    const executor = this.plugins.getContinuationExecutor(policy.executor);
    const prepared = store.transaction(() => {
      if (!this.isContinuationTriggerPending(trigger.triggerId)) return null;
      const task = this.store.getTask(inputTask.taskId);
      const call = store.getContinuationCall(trigger.triggerId);
      const now = this.continuationNow(rootTaskId);
      const currentConfig = task && this.continuationConfig(task.taskId);
      if (!task || !currentConfig || currentConfig.rootTaskId !== rootTaskId ||
          !isDeepStrictEqual(currentConfig.policy, policy)) return null;
      const reject = (reason: string, callId?: string) => {
        this.finishContinuationTrigger(trigger, task, policy, reason, callId);
        return null;
      };
      if (call?.state === "reconcile_pending") return reject("continuation_result_unknown");
      if (call?.state === "rejected") return reject("invalid_continuation_proposal");
      if (call?.state === "reserved") {
        if (now < call.expiresAtMs) return null;
        store.markContinuationReconcilePending(trigger.triggerId);
        return reject("continuation_result_unknown");
      }
      if (this.unresolvedContinuationAttempt(task)) return reject("continuation_worker_outcome_unknown");
      if (goalCase && !this.goalReviewCaseIsCurrent(goalCase, task)) return reject("stale_goal_owner_case");
      const snapshot = this.continuationSource(task);
      if (!snapshot || !sourceTrigger || snapshot.attemptId !== sourceTrigger.attemptId ||
          snapshot.inputVersion !== sourceTrigger.inputVersion ||
          snapshot.snapshotSha256 !== sourceTrigger.snapshotSha256) {
        return reject("stale_continuation_source");
      }
      const monetaryAuth = this.store.monetaryBudget?.getLatestAuthorization(rootTaskId);
      const deadline = Math.min(
        Date.parse(policy.decideBefore),
        goalCase ? Date.parse(goalCase.owner.reviewBefore) : Infinity,
        monetaryAuth ? Date.parse(monetaryAuth.expiresAt) : Infinity,
      );
      if (now >= deadline) return reject(monetaryAuth && now >= Date.parse(monetaryAuth.expiresAt) ? "monetary_authorization_expired" : "continuation_deadline");
      if (call?.state === "returned") return { call, cached: true as const };
      if (!executor) return reject("continuation_executor_missing");
      const preparedExecPrincipal = monetaryAuth ? this.plugins.getTrustedOwnerPrincipal(executor) : undefined;
      if (monetaryAuth && !preparedExecPrincipal) return reject("monetary_role_separation_violated");
      const freshContext = this.buildDecisionPolicyContext(trigger, task);
      const globalBlocker = this.continuationGlobalBlocker(task, freshContext, reviewSource, now, goalCase !== undefined);
      if (globalBlocker) return reject(globalBlocker);
      const unresolved = store.findUnresolvedContinuation({ ...snapshot, taskId: task.taskId });
      if (unresolved) return reject("continuation_result_unknown", unresolved.triggerId);
      if (store.countContinuationCalls(rootTaskId) >= policy.maxCalls) return reject("continuation_budget_exhausted");
      const result = freshContext.latestResult;
      const status = result?.verification?.status;
      if (!result || result.attemptId !== snapshot.attemptId || (status !== "rejected" && status !== "needs_review")) {
        return reject("stale_continuation_source");
      }
      const strategy = policy.strategy && observeStrategy(
        policy.strategy, store.getContinuationProgress(task.taskId), result.verification?.continuationProgress,
      );
      if (strategy?.blocked) return reject(strategy.blocked);
      const monetaryRes = this.reserveMonetaryContinuationCallTx(
        rootTaskId, task.taskId, "continuation_call", trigger.triggerId, snapshot.inputVersion, this.nowIso(),
      );
      if (monetaryRes.blocked) return reject(monetaryRes.blocked);
      const continuationMonetaryView = monetaryRes.view;
      const request: ContinuationExecutorInput = Object.freeze({
        requestId: trigger.triggerId, taskId: task.taskId, inputVersion: task.inputVersion,
        title: task.title, goal: task.goal, phase: task.phase,
        result: Object.freeze({
          attemptId: snapshot.attemptId, conclusion: result.payload.conclusion, status,
          reasons: Object.freeze([...result.verification!.reasons]),
        }),
        allowedActions: Object.freeze([
          ...(freshContext.allowedActions.includes("noop") ? ["noop" as const] : []), "rework" as const,
        ]),
        ...(strategy?.view ? { strategy: strategy.view } : {}),
        ...(continuationMonetaryView ? { monetaryBudget: continuationMonetaryView } : {}),
        ...(goalCase ? { goalReview: Object.freeze({
          caseId: goalCase.triggerId, verifierPrincipalId: goalCase.verifier.principalId,
          evidenceSha256: goalCase.evidenceSha256, reviewBefore: goalCase.owner.reviewBefore,
          ...(goalCase.owner.arbitration ? { counterevidenceRefs: this.goalCounterevidenceRefs(goalCase) } : {}),
        }) } : {}),
      });
      const reserved: ContinuationCallRecord = {
        triggerId: trigger.triggerId, taskId: task.taskId, rootTaskId, inputVersion: snapshot.inputVersion,
        attemptId: snapshot.attemptId, snapshotSha256: snapshot.snapshotSha256,
        state: "reserved", proposalJson: null,
        expiresAtMs: Math.min(deadline, now + this.decisionTimeoutMs),
      };
      store.reserveContinuationCall(reserved);
      return {
        call: reserved,
        request,
        invoke: executor.decide.bind(executor),
        timeoutMs: reserved.expiresAtMs - now,
        monetaryReservation: monetaryRes.record,
        expectedExecutorPrincipalId: preparedExecPrincipal?.principalId,
        expectedExecutorRevision: preparedExecPrincipal?.revision,
        cached: false as const,
      };
    });
    if (!prepared) return null;
    if (prepared.cached) return { proposal: JSON.parse(prepared.call.proposalJson!), call: prepared.call };

    // Revalidate current envelope, deadline, and exact still-reserved call/monetary binding
    // immediately before invoking the callback (no await between this check and invocation).
    const entryCheck = store.transaction(() => {
      if (!this.isContinuationTriggerPending(trigger.triggerId)) return { proceed: false as const };
      if (store.getContinuationCall(trigger.triggerId)?.state !== "reserved") return { proceed: false as const };
      const nowMs = this.continuationNow(rootTaskId);
      const mRes = prepared.monetaryReservation;
      if (mRes && this.store.monetaryBudget) {
        const mStore = this.store.monetaryBudget;
        const freshRes = mStore.getReservation(mRes.reservationId);
        const freshAuth = mStore.getLatestAuthorization(rootTaskId);
        const effectiveNow = Math.max(nowMs, this.monetaryNow(rootTaskId, true));
        const blockers = freshAuth ? this.monetaryEnvelopeBlockers(rootTaskId, freshAuth, effectiveNow) : ["monetary_authorization_stale"];
        const liveExec = this.plugins.getContinuationExecutor(policy.executor);
        const liveExecPrincipal = liveExec ? this.plugins.getTrustedOwnerPrincipal(liveExec) : undefined;
        const execDrift =
          liveExec !== executor ||
          !liveExecPrincipal ||
          (prepared.expectedExecutorPrincipalId !== undefined &&
            (liveExecPrincipal.principalId !== prepared.expectedExecutorPrincipalId ||
              liveExecPrincipal.revision !== prepared.expectedExecutorRevision));
        const invalidReason =
          !freshRes || freshRes.status !== "reserved" || freshRes.operationId !== trigger.triggerId ||
          !freshAuth || freshAuth.version !== mRes.authorizationVersion || freshAuth.authorizationId !== mRes.authorizationId
            ? "monetary_authorization_stale"
            : execDrift
              ? "monetary_role_separation_violated"
              : effectiveNow >= Date.parse(freshAuth.expiresAt)
                ? "monetary_authorization_expired"
                : blockers[0];
        if (invalidReason) {
          store.markContinuationRejected(trigger.triggerId);
          mStore.markReservationReconcilePending(mRes.reservationId, invalidReason, this.nowIso());
          this.finishContinuationTrigger(trigger, inputTask, policy, invalidReason);
          return { proceed: false as const };
        }
      }
      if (nowMs >= prepared.call.expiresAtMs) {
        store.markContinuationRejected(trigger.triggerId);
        if (mRes) this.store.monetaryBudget?.markReservationReconcilePending(mRes.reservationId, "continuation_deadline", this.nowIso());
        this.finishContinuationTrigger(trigger, inputTask, policy, "continuation_deadline");
        return { proceed: false as const };
      }
      return { proceed: true as const, remainingMs: Math.max(1, prepared.call.expiresAtMs - nowMs) };
    });
    if (!entryCheck.proceed) return null;

    let timer: ReturnType<typeof setTimeout> | undefined;
    let raw: unknown;
    try {
      raw = await Promise.race([
        Promise.resolve(prepared.invoke(prepared.request)),
        new Promise<never>((_, reject) => {
          timer = setTimeout(() => reject(new Error("continuation invocation timed out")), entryCheck.remainingMs);
        }),
      ]);
    } catch {
      store.transaction(() => {
        if (!this.isContinuationTriggerPending(trigger.triggerId)) return;
        this.continuationNow(rootTaskId);
        store.markContinuationReconcilePending(trigger.triggerId);
        this.syncMonetaryReservationStatesTx(rootTaskId, this.nowIso());
        this.finishContinuationTrigger(trigger, inputTask, policy, "continuation_result_unknown");
      });
      return null;
    } finally {
      if (timer) clearTimeout(timer);
    }

    const parsed = ContinuationProposalSchema.safeParse(raw);
    return store.transaction(() => {
      if (!this.isContinuationTriggerPending(trigger.triggerId)) return null;
      const now = this.continuationNow(rootTaskId);
      if (now >= prepared.call.expiresAtMs || !parsed.success ||
          (parsed.data.counterevidence && !goalCase?.owner.arbitration)) {
        const reason = now >= prepared.call.expiresAtMs ? "continuation_deadline" : "invalid_continuation_proposal";
        store.markContinuationRejected(trigger.triggerId);
        this.syncMonetaryReservationStatesTx(rootTaskId, this.nowIso());
        this.finishContinuationTrigger(trigger, inputTask, policy, reason);
        return null;
      }
      if (!store.markContinuationReturned(trigger.triggerId, JSON.stringify(parsed.data))) return null;
      this.syncMonetaryReservationStatesTx(rootTaskId, this.nowIso());
      return { proposal: parsed.data, call: prepared.call };
    });
  }

  /** Current authority from the durable task and its admitted generation, never a review payload. */
  private needsGoalAuthorityRevision(taskId: string): boolean {
    const owner = this.store.goalOwners?.getBinding(taskId);
    return !!(owner?.applyAdvice || owner?.arbitration || owner?.deferredVerification);
  }

  private goalReviewAuthorityBinding(task: TaskRecord): string {
    const nodes = [task, ...this.childSlotChain(task.taskId).map((slot) => this.store.getTask(slot.parentTaskId))];
    return crypto.createHash("sha256").update(JSON.stringify(nodes.map((node) => node && [
      node.taskId, node.inputVersion, node.phase, node.authScopeJson, node.requiredResourcesJson,
      node.requiredCapabilitiesJson, node.approvalGateJson, node.approvedKeysJson, node.revokedActionsJson,
      ...(this.needsGoalAuthorityRevision(node.taskId) ?
        [node.title, node.goal, node.deliverableSpecJson, this.store.goalOwners!.authorityRevision(node.taskId)] : []),
    ]))).digest("hex");
  }

  private goalReviewCaseIsCurrent(goalCase: GoalReviewCase, task: TaskRecord): boolean {
    const owner = this.store.goalOwners?.getBinding(task.taskId);
    const config = this.continuationConfig(task.taskId);
    if (!owner || !config || config.policy.executor !== owner.executor || task.taskId !== goalCase.taskId ||
        !isDeepStrictEqual(owner, goalCase.owner) || task.inputVersion !== goalCase.inputVersion ||
        task.phase !== goalCase.phase || this.goalReviewAuthorityBinding(task) !== goalCase.authorityBinding) return false;
    const verifier = this.plugins.getWorkPlugin(task.pluginName);
    const decisionExecutor = this.plugins.getContinuationExecutor(owner.executor);
    const currentVerifier = verifier && this.plugins.getTrustedVerifierPrincipal(verifier);
    const currentOwner = decisionExecutor && this.plugins.getTrustedOwnerPrincipal(decisionExecutor);
    if (!currentVerifier || !currentOwner || currentVerifier.principalId === currentOwner.principalId ||
        !isDeepStrictEqual(currentVerifier, goalCase.verifier) ||
        currentOwner.principalId !== owner.principalId || currentOwner.revision !== owner.revision) return false;
    const current = this.continuationSource(task);
    const attempt = current && this.store.getAttempt(current.attemptId);
    return !!attempt && attempt.phase === goalCase.phase && current.attemptId === goalCase.attemptId &&
      current.inputVersion === goalCase.inputVersion && current.snapshotSha256 === goalCase.snapshotSha256 && attempt.verificationJson === goalCase.opinionJson &&
      crypto.createHash("sha256").update(attempt.evidenceJson).digest("hex") === goalCase.evidenceSha256;
  }

  private parentNativeApprovalPrompt(prompt: string): string {
    return `${prompt} This also permits independent review of this planning goal’s exhausted start cap and one read-only note to its actual parent.`;
  }

  private currentGoalParentHandoffEdge(child: TaskRecord, owner: GoalOwnerRecord): GoalParentHandoffEdge | null {
    if (!owner.handoffUnresolved || !owner.handoffToParent || !owner.arbitration) return null;
    const slot = this.store.getChildSlot(child.taskId);
    if (!slot || slot.taskId !== child.taskId || slot.parentTaskId === child.taskId ||
        !this.childParentIsCurrent(slot) || this.childBlockers(child, slot).length) return null;
    const parent = this.store.getTask(slot.parentTaskId);
    const parentOwner = parent && this.store.goalOwners?.getBinding(parent.taskId);
    if (!parent || !parentOwner?.handoffUnresolved || parentOwner.principalId !== owner.principalId ||
        !isDeepStrictEqual(parentOwner.arbitration, owner.arbitration) || parentOwner.arbiterRevision !== owner.arbiterRevision ||
        parent.activeAttemptId || (parent.status !== "OPEN" && parent.status !== "VERIFYING")) return null;
    return {
      parentTaskId: parent.taskId, parentInputVersion: slot.parentInputVersion, childKey: slot.childKey,
      parentAuthority: this.goalReviewAuthorityBinding(parent),
    };
  }

  private enqueueGoalOwnerCaseTx(
    task: TaskRecord, attemptId: string, owner: GoalOwnerRecord, verifier: TrustedGoalPrincipal | undefined, now: string,
  ): TaskTriggerRecord | null {
    if (!verifier || verifier.principalId === owner.principalId || verifier.principalId !== owner.verifierPrincipalId ||
        verifier.revision !== owner.verifierRevision) return null;
    const snapshot = this.continuationSource(task);
    const attempt = snapshot && this.store.getAttempt(snapshot.attemptId);
    if (!snapshot || !attempt?.verificationJson || attempt.attemptId !== attemptId || attempt.phase !== task.phase) return null;
    const parentHandoffEdge = this.currentGoalParentHandoffEdge(task, owner);
    const proof = {
      taskId: task.taskId, inputVersion: task.inputVersion, phase: task.phase, attemptId,
      ...(parentHandoffEdge ? { parentHandoffEdge } : {}),
      snapshotSha256: snapshot.snapshotSha256,
      evidenceSha256: crypto.createHash("sha256").update(attempt.evidenceJson).digest("hex"),
      opinionJson: attempt.verificationJson, authorityBinding: this.goalReviewAuthorityBinding(task), verifier, owner,
    };
    if (!this.goalReviewCaseIsCurrent({ ...proof, triggerId: "" }, task)) return null;
    const caseDigest = crypto.createHash("sha256").update(JSON.stringify(proof)).digest("hex");
    const trigger = this.enqueueTriggerTx(
      task.taskId, "goal_owner_review", `goal_owner_review:${caseDigest}`, "Independent review requires attention", {}, now, true,
    );
    if (trigger) this.store.goalOwners!.insertCase({ ...proof, triggerId: trigger.triggerId });
    return trigger;
  }

  private queueReworkTx(
    task: TaskRecord, instructions: string, reason: string, now: string,
    opts: { strategy?: ContinuationProgressRecord; prior?: AttemptRecord; advanceInput: boolean; ownerCaseId?: string;
      reworkPlan?: Record<string, unknown>;
      reworkInputs?: ReworkInput[]; review?: { source: string | null; eventId?: string; snapshot?: ChildReviewSnapshot } },
  ): void {
    const context = safeParseJson<Record<string, unknown>>(task.contextJson, {});
    const history = Array.isArray(context.reworkHistory) ? [...context.reworkHistory] : [];
    history.push({ instructions, reason, at: now, ...(opts.strategy ? { strategyId: opts.strategy.selected } : {}),
      ...(opts.ownerCaseId ? { ownerCaseId: opts.ownerCaseId } : {}) });
    const inputVersion = task.inputVersion + (opts.advanceInput ? 1 : 0);
    this.store.updateTask(task.taskId, {
      contextJson: JSON.stringify({ ...context, reworkInstructions: instructions, reworkHistory: history,
        ...(opts.reworkInputs ? { reworkInputs: opts.reworkInputs } : {}),
        ...(opts.reworkPlan ? { reworkPlan: opts.reworkPlan } : {}),
        ...(opts.review ? { childReviewRework: opts.review } : {}) }),
      ...(opts.advanceInput ? { inputVersion } : {}), status: "OPEN", updatedAt: now,
    });
    if (!opts.prior) {
      this.store.deleteTaskReworkBinding(task.taskId);
      return;
    }
    const updated = this.store.getTask(task.taskId)!;
    this.store.upsertTaskReworkBinding(task.taskId, {
      inputVersion, phase: task.phase, priorAttemptId: opts.prior.attemptId,
      targetWorkerId: opts.prior.workerId, priorInputVersion: opts.prior.dispatchedInputVersion,
      authScopeSha256: this.taskAuthScopeSha256(updated), inputConstraintsSha256: this.taskInputConstraintsSha256(updated),
      mode: "pinned", createdAt: now, updatedAt: now,
    });
  }

  private enqueueGoalArbitrationTx(
    goalCase: GoalReviewCase, counterevidence: GoalCounterevidence, proposalJson: string, now: string,
  ): TaskTriggerRecord | null {
    const store = this.store.goalOwners!;
    if (store.getArbitrationForCase(goalCase.triggerId)) return null;
    const trigger = this.enqueueTriggerTx(goalCase.taskId, "goal_arbitration", `goal_arbitration:${goalCase.triggerId}`,
      "Trusted owner requests independent arbitration", {}, now, true);
    if (trigger) store.insertArbitration({
      triggerId: trigger.triggerId, caseId: goalCase.triggerId, counterevidence,
      ownerProposalDigest: crypto.createHash("sha256").update(proposalJson).digest("hex"),
    });
    return trigger;
  }

  private async evaluateGoalOwnerCase(trigger: TaskTriggerRecord): Promise<void> {
    const goalCase = this.store.goalOwners?.getCase(trigger.triggerId);
    const task = this.store.getTask(trigger.taskId);
    const config = task && this.continuationConfig(task.taskId);
    if (!this.isContinuationTriggerPending(trigger.triggerId)) return;
    if (!goalCase || !task || !config || !this.goalReviewCaseIsCurrent(goalCase, task)) {
      this.store.updateTriggerStatus(trigger.triggerId, "PROCESSED", "stale_goal_owner_case", this.nowIso());
      return;
    }
    const outcome = await this.evaluateContinuation(trigger, task, goalCase, null, config, goalCase);
    if (!outcome) return;
    const parsed = ContinuationProposalSchema.safeParse(outcome.proposal);
    let arbitration: TaskTriggerRecord | null = null;
    const needsSchedule = this.store.continuation!.transaction(() => {
      if (!this.isContinuationTriggerPending(trigger.triggerId)) return false;
      const current = this.store.getTask(trigger.taskId);
      const saved = this.store.continuation!.getContinuationCall(trigger.triggerId);
      const reject = (why: string, callId?: string) => {
        this.finishContinuationTrigger(trigger, current ?? task, config.policy, why, callId);
        return false;
      };
      if (current && this.unresolvedContinuationAttempt(current)) return reject("continuation_worker_outcome_unknown");
      if (!current || !isDeepStrictEqual(this.continuationConfig(current.taskId), config) ||
          !this.goalReviewCaseIsCurrent(goalCase, current) || !parsed.success ||
          saved?.state !== "returned" || saved.taskId !== current.taskId || saved.rootTaskId !== config.rootTaskId ||
          saved.inputVersion !== goalCase.inputVersion || saved.attemptId !== goalCase.attemptId ||
          saved.snapshotSha256 !== goalCase.snapshotSha256 ||
          !isDeepStrictEqual(safeParseJson(saved.proposalJson, null), parsed.data) ||
          parsed.data.expectedInputVersion !== current.inputVersion) return reject("stale_goal_owner_case");
      const proposal = parsed.data;
      const nowMs = this.continuationNow(config.rootTaskId);
      const deadline = Math.min(Date.parse(config.policy.decideBefore), Date.parse(goalCase.owner.reviewBefore));
      const context = this.buildDecisionPolicyContext(trigger, current);
      const reason = nowMs >= deadline ? "continuation_deadline" :
        this.continuationGlobalBlocker(current, context, null, nowMs, true);
      if (reason) return reject(reason);
      const strategy = config.policy.strategy && observeStrategy(config.policy.strategy,
        this.store.continuation!.getContinuationProgress(current.taskId), context.latestResult?.verification?.continuationProgress);
      if (proposal.action === "rework" && proposal.strategyId !== undefined &&
          !strategy?.view?.available.includes(proposal.strategyId)) return reject("continuation_strategy_not_allowed");

      const now = this.nowIso();
      const audit = { triggerId: trigger.triggerId, taskId: current.taskId, inputVersion: current.inputVersion,
        policyName: goalCase.owner.executor, triggerKind: trigger.kind, status: "applied" as const, error: null };
      const payload = { caseId: trigger.triggerId, advice: proposal };
      if (proposal.counterevidence) {
        const acceptedIds = this.goalCounterevidenceRefs(goalCase);
        if (!goalCase.owner.arbitration || !proposal.counterevidence.evidenceIds.every((id) => acceptedIds.includes(id))) {
          return reject("invalid_goal_counterevidence");
        }
      }
      if (!goalCase.owner.applyAdvice || proposal.counterevidence) {
        this.recordDecisionAuditTx({ ...audit, actionKey: `goal_owner_advice:${trigger.triggerId}`,
          proposedAction: "goal_owner_advice", reason: proposal.counterevidence ? "arbitration_pending" : "advisory_only",
          payloadJson: JSON.stringify(payload) }, "PROCESSED", null, now);
        if (proposal.counterevidence && saved.proposalJson) {
          arbitration = this.enqueueGoalArbitrationTx(goalCase, proposal.counterevidence, saved.proposalJson, now);
        }
        return false;
      }

      const unresolved = this.store.continuation!.findUnresolvedContinuation(goalCase, trigger.triggerId);
      if (unresolved) return reject("continuation_result_unknown", unresolved.triggerId);
      if (this.store.continuation!.countContinuationCalls(config.rootTaskId) > config.policy.maxCalls) {
        return reject("continuation_budget_exhausted");
      }
      const actionKey = `goal_owner_apply:${trigger.triggerId}`;
      if (this.store.getDecisionByActionKey(actionKey)) return reject("stale_goal_owner_case");
      const strategyUpdate = strategy && (strategy.blocked === undefined ? applyStrategy(strategy, proposal) : null);
      if (strategy && !strategyUpdate) return reject(strategy.blocked ?? "continuation_strategy_not_allowed");
      let dispatch: { authority: string; before: number } | undefined;
      if (proposal.action === "rework") {
        const strategySpendBlocker = this.strategyMonetaryBlockerTx(
          current, proposal.strategyId ?? strategy?.view?.selected,
        );
        if (strategySpendBlocker) return reject(strategySpendBlocker);
        const affinity = this.taskReworkPolicy(current.taskId).affinity;
        const prior = affinity === "same_worker" ? this.resolveTrustedPriorAttemptForReworkTx(
          current, this.store.listAttemptsByTask(current.taskId), goalCase.attemptId) : undefined;
        if (affinity === "same_worker" && !prior) return reject("missing_prior_attempt");
        this.queueReworkTx(current, proposal.reworkInstructions, proposal.reason, now,
          { strategy: strategyUpdate ?? undefined, prior, advanceInput: true, ownerCaseId: trigger.triggerId });
        const bound = this.store.getTask(current.taskId)!;
        const slot = this.store.getChildSlot(bound.taskId);
        const reworkBefore = this.taskReworkPolicy(bound.taskId).reworkBefore;
        const startsBefore = slot && this.childPlanStartBefore(slot);
        dispatch = { authority: this.goalReviewAuthorityBinding(bound), before: Math.min(deadline,
          reworkBefore ? Date.parse(reworkBefore) : Infinity, startsBefore ? Date.parse(startsBefore) : Infinity) };
        this.store.continuation!.clearContinuationRecovery(current.taskId);
      } else {
        this.recordContinuationRecovery(current, { kind: "await_verified_progress", reason: "explicit_wait" }, now, trigger.triggerId);
      }
      if (strategyUpdate) this.store.continuation!.putContinuationProgress(current.taskId, strategyUpdate);
      this.recordDecisionAuditTx({ ...audit, actionKey, proposedAction: proposal.action, reason: proposal.reason,
        payloadJson: JSON.stringify({ ...payload, dispatch }) }, "PROCESSED", null, now);
      return proposal.action === "rework";
    });
    if (needsSchedule) this.schedulePendingTasks();
    if (arbitration) await this.evaluateGoalArbitration(arbitration);
  }

  private currentGoalArbitrationInput(
    trigger: TaskTriggerRecord, arbitration: GoalArbitrationRecord, goalCase: GoalReviewCase, task: TaskRecord,
  ): GoalArbitrationInput | null {
    if (trigger.taskId !== goalCase.taskId || trigger.triggerId !== arbitration.triggerId ||
        arbitration.caseId !== goalCase.triggerId || !this.goalReviewCaseIsCurrent(goalCase, task)) return null;
    const saved = this.store.continuation?.getContinuationCall(goalCase.triggerId);
    const decision = this.store.getDecisionByActionKey(`goal_owner_advice:${goalCase.triggerId}`);
    if (saved?.state !== "returned" || saved.taskId !== goalCase.taskId || saved.attemptId !== goalCase.attemptId ||
        saved.inputVersion !== goalCase.inputVersion || saved.snapshotSha256 !== goalCase.snapshotSha256 ||
        !saved.proposalJson || crypto.createHash("sha256").update(saved.proposalJson).digest("hex") !== arbitration.ownerProposalDigest ||
        decision?.reason !== "arbitration_pending" || decision.status !== "applied") return null;
    const proposal = ContinuationProposalSchema.safeParse(safeParseJson(saved.proposalJson, null));
    const evidence = this.goalCounterevidenceRecords(goalCase);
    const references = arbitration.counterevidence.evidenceIds.flatMap((id) => {
      const item = evidence.get(id);
      return item ? [item] : [];
    });
    if (!proposal.success || !isDeepStrictEqual(proposal.data.counterevidence, arbitration.counterevidence) ||
        references.length !== arbitration.counterevidence.evidenceIds.length) return null;

    const opinion = z.object({
      status: z.enum(["rejected", "needs_review"]),
      summary: z.string().max(4000),
      reasons: z.array(z.string().max(2000)).max(24),
    }).safeParse(safeParseJson(goalCase.opinionJson, null));
    // No result body, artifact links, sibling/parent context, or Worker credentials are sent.
    if (!opinion.success) return null;
    return Object.freeze({
      caseId: goalCase.triggerId, taskId: goalCase.taskId, inputVersion: goalCase.inputVersion,
      phase: goalCase.phase, attemptId: goalCase.attemptId, reviewBefore: goalCase.owner.reviewBefore,
      verifierPrincipalId: goalCase.verifier.principalId, ownerPrincipalId: goalCase.owner.principalId,
      originalOpinion: Object.freeze({ ...opinion.data, reasons: Object.freeze(opinion.data.reasons) }),
      counterevidence: Object.freeze({ ...arbitration.counterevidence,
        evidenceIds: Object.freeze([...arbitration.counterevidence.evidenceIds]), references: Object.freeze(references) }),
    });
  }

  private goalHandoffDisputeDigest(
    goalCase: GoalReviewCase, arbitration: GoalArbitrationRecord, verdict: GoalArbitrationVerdict,
  ): string {
    return crypto.createHash("sha256").update(JSON.stringify([
      goalCase.triggerId, goalCase.snapshotSha256, goalCase.evidenceSha256, goalCase.opinionJson,
      arbitration.triggerId, arbitration.ownerProposalDigest, verdict,
    ])).digest("hex");
  }

  private recordGoalParentHandoffTx(
    child: TaskRecord, goalCase: GoalReviewCase, arbitration: GoalArbitrationRecord, verdict: GoalArbitrationVerdict,
  ): TaskTriggerRecord | null {
    const edge = goalCase.parentHandoffEdge;
    if (verdict.disposition !== "unresolved" || !edge ||
        !isDeepStrictEqual(edge, this.currentGoalParentHandoffEdge(child, goalCase.owner))) return null;
    const handoff: GoalParentHandoffRecord = {
      edge, caseId: goalCase.triggerId, childTaskId: goalCase.taskId, childInputVersion: goalCase.inputVersion,
      childPhase: goalCase.phase, attemptId: goalCase.attemptId, reason: "independent_dispute_unresolved",
      impact: "local_goal_unresolved", evidenceIds: arbitration.counterevidence.evidenceIds,
      reviewBefore: goalCase.owner.reviewBefore, arbitrationTriggerId: arbitration.triggerId,
      disputeDigest: this.goalHandoffDisputeDigest(goalCase, arbitration, verdict),
    };
    const goals = this.store.goalOwners!;
    goals.insertParentHandoff(handoff);
    const bound = goals.getBinding(edge.parentTaskId);
    if (!bound?.parentDecision || !bound.parentDecisionRevision) return null;
    const trigger = this.enqueueTriggerTx(edge.parentTaskId, "goal_parent_local_decision",
      `goal_parent_local_decision:${handoff.caseId}`, "Direct parent case requires local review", {}, this.nowIso(), true);
    if (trigger) goals.insertParentDecision({
      triggerId: trigger.triggerId, caseId: handoff.caseId, parentTaskId: edge.parentTaskId,
      parentInputVersion: edge.parentInputVersion, disputeDigest: handoff.disputeDigest,
    });
    return trigger;
  }

  private currentGoalParentHandoffSummary(parent: TaskRecord, handoff: GoalParentHandoffRecord): GoalParentHandoffSummary | null {
    const store = this.store.goalOwners;
    if (!store || handoff.edge.parentTaskId !== parent.taskId || handoff.edge.parentInputVersion !== parent.inputVersion) return null;
    const child = this.store.getTask(handoff.childTaskId);
    const goalCase = store.getCase(handoff.caseId);
    const arb = store.getArbitration(handoff.arbitrationTriggerId);
    const trigger = arb && this.store.getTriggerById?.(arb.triggerId);
    if (!child || !goalCase || !arb || !trigger || trigger.kind !== "goal_arbitration" || trigger.status !== "PROCESSED" ||
        child.inputVersion !== handoff.childInputVersion || handoff.attemptId !== goalCase.attemptId ||
        !isDeepStrictEqual(handoff.edge, goalCase.parentHandoffEdge) ||
        !isDeepStrictEqual(handoff.edge, this.currentGoalParentHandoffEdge(child, goalCase.owner)) ||
        !this.currentGoalArbiter(goalCase) || !this.currentGoalArbitrationInput(trigger, arb, goalCase, child)) return null;
    const config = this.continuationConfig(child.taskId);
    if (!config) return null;
    const now = this.continuationNow(config.rootTaskId);
    if (now >= Date.parse(goalCase.owner.reviewBefore) || now >= Date.parse(config.policy.decideBefore)) return null;
    const audit = this.store.getDecisionByActionKey(`goal_arbitration_advice:${goalCase.triggerId}`);
    const verdict = audit && GoalArbitrationVerdictSchema.safeParse(safeParseJson<{ verdict?: unknown }>(audit.payloadJson, {}).verdict);
    if (!audit || audit.status !== "applied" || audit.triggerId !== trigger.triggerId ||
        !verdict?.success || verdict.data.disposition !== "unresolved" ||
        handoff.disputeDigest !== this.goalHandoffDisputeDigest(goalCase, arb, verdict.data)) return null;
    return {
      caseId: goalCase.triggerId, childTaskId: child.taskId, childInputVersion: child.inputVersion,
      childPhase: goalCase.phase, attemptId: goalCase.attemptId, reason: "independent_dispute_unresolved",
      impact: "local_goal_unresolved", evidenceIds: [...arb.counterevidence.evidenceIds],
      reviewBefore: goalCase.owner.reviewBefore,
    };
  }

  /** The existing task reader receives only the actual parent inbox and optional local outcomes. */
  describeGoalParentHandoffs(parentTaskId: string) {
    const store = this.store.goalOwners;
    if (!store) return {};
    return this.store.transaction(() => {
      const parent = this.store.getTask(parentTaskId);
      if (!parent || !store.getBinding(parent.taskId)?.handoffUnresolved) return {};
      const inbox = store.listParentHandoffs(parentTaskId, parent.inputVersion).flatMap((handoff) => {
        const summary = this.currentGoalParentHandoffSummary(parent, handoff);
        if (!summary) return [];
        const job = store.getParentDecisionForCase(summary.caseId);
        if (!job) return [summary];
        const saved = this.store.getDecisionByActionKey(`goal_parent_local:${job.caseId}`);
        const local = saved?.status === "applied" ? GoalParentLocalDecisionSchema.safeParse(
          safeParseJson<{ decision?: unknown }>(saved.payloadJson, {}).decision) : undefined;
        const call = this.store.continuation?.getContinuationCall(job.triggerId);
        const status = local?.success ? "recorded" : call?.state === "reconcile_pending" ? "indeterminate" :
          saved ? "rejected" : "pending";
        return [{ ...summary, parentDecision: { status, ...(local?.success ? local.data : saved ? { reason: saved.reason } : {}) } }];
      });
      return inbox.length ? { goalParentHandoffs: inbox } : {};
    });
  }

  private currentGoalParentHandler(parent: TaskRecord) {
    const bound = this.store.goalOwners?.getBinding(parent.taskId);
    const profile = bound?.parentDecision;
    if (!bound || !profile) return undefined;
    const registration = this.plugins.getTrustedParentDecisionHandler(profile.handler);
    return registration?.principal.principalId === profile.principalId &&
      registration.principal.revision === bound.parentDecisionRevision &&
      ![bound.principalId, bound.verifierPrincipalId, bound.arbitration?.principalId].includes(registration.principal.principalId)
      ? registration : undefined;
  }

  private goalParentDecisionApproved(parent: TaskRecord): boolean {
    const profile = this.store.goalOwners?.getBinding(parent.taskId)?.parentDecision;
    const slot = this.store.getChildSlot(parent.taskId);
    const exact = slot ? profile?.useChildApprovalGate && slot.approvalKey : profile?.approvalKey;
    const approved = safeParseJson<string[]>(parent.approvedKeysJson, []);
    const gate = safeParseJson<TaskApprovalGate | null>(parent.approvalGateJson, null);
    return !!exact && approved.includes(exact) && (!gate || approved.includes(gate.key)) &&
      !safeParseJson<DecisionActionKind[]>(parent.revokedActionsJson, []).includes("dispatch_children");
  }

  private finishGoalParentDecisionTx(trigger: TaskTriggerRecord, job: GoalParentDecisionJob, reason: string): null {
    const parent = this.store.getTask(job.parentTaskId);
    if (!parent || trigger.taskId !== parent.taskId || !this.isContinuationTriggerPending(trigger.triggerId)) return null;
    this.recordDecisionAuditTx({
      actionKey: `goal_parent_local:${job.caseId}`, triggerId: trigger.triggerId, taskId: parent.taskId,
      policyName: this.store.goalOwners?.getBinding(parent.taskId)?.parentDecision?.handler ?? "(unavailable)",
      triggerKind: trigger.kind, inputVersion: job.parentInputVersion, proposedAction: "goal_parent_local",
      status: "rejected", reason, payloadJson: "{}", error: null,
    }, "PROCESSED", null, this.nowIso());
    return null;
  }

  private async evaluateGoalParentDecision(trigger: TaskTriggerRecord): Promise<void> {
    const goals = this.store.goalOwners;
    const store = this.store.continuation;
    const job = goals?.getParentDecision(trigger.triggerId);
    const handoff = job && goals?.getParentHandoff(job.caseId);
    if (!job || !handoff || !store || handoff.disputeDigest !== job.disputeDigest ||
        handoff.edge.parentTaskId !== trigger.taskId || job.parentTaskId !== trigger.taskId ||
        handoff.edge.parentInputVersion !== job.parentInputVersion) return;
    const config = this.continuationConfig(trigger.taskId);
    const checkTx = () => {
      if (!this.isContinuationTriggerPending(trigger.triggerId)) return null;
      const fail = (reason: string) => this.finishGoalParentDecisionTx(trigger, job, reason);
      const parent = this.store.getTask(trigger.taskId);
      if (!parent || parent.inputVersion !== job.parentInputVersion || !config ||
          !isDeepStrictEqual(config, this.continuationConfig(parent.taskId))) return fail("stale_parent_local_case");
      const call = store.getContinuationCall(trigger.triggerId);
      const now = this.continuationNow(config.rootTaskId);
      const deadline = Math.min(Date.parse(handoff.reviewBefore), Date.parse(config.policy.decideBefore));
      if (call?.state === "reconcile_pending") return fail("parent_local_result_unknown");
      if (call?.state === "reserved" && now >= call.expiresAtMs) {
        store.markContinuationReconcilePending(trigger.triggerId);
        return fail("parent_local_result_unknown");
      }
      if (now >= deadline) return fail("parent_local_deadline");
      const inbox = this.currentGoalParentHandoffSummary(parent, handoff);
      if (!inbox || (call && (call.taskId !== parent.taskId || call.rootTaskId !== config.rootTaskId ||
          call.attemptId !== handoff.attemptId || call.inputVersion !== parent.inputVersion ||
          call.snapshotSha256 !== handoff.disputeDigest))) return fail("stale_parent_local_case");
      if (!this.goalParentDecisionApproved(parent) || this.unresolvedContinuationAttempt(parent)) {
        return fail("parent_local_not_authorized");
      }
      const handler = this.currentGoalParentHandler(parent);
      if (!handler) return fail("parent_local_principal_unavailable");
      const input: GoalParentDecisionInput = Object.freeze({
        parentTaskId: parent.taskId, parentInputVersion: parent.inputVersion, parentPhase: parent.phase,
        handoff: Object.freeze({ ...inbox, evidenceIds: Object.freeze([...inbox.evidenceIds]) }),
      });
      return { parent, call, input, invoke: handler.invoke, now, deadline, fail };
    };
    const prepared = store.transaction(() => {
      const current = checkTx();
      if (!current || current.call?.state === "reserved") return null;
      if (current.call?.state === "returned") return { cached: true as const };
      if (current.call?.state === "rejected") return current.fail("invalid_parent_local_decision");
      if (store.countContinuationCalls(config!.rootTaskId) >= config!.policy.maxCalls) return current.fail("parent_local_budget_exhausted");
      if (this.hasMonetaryBudget(config!.rootTaskId)) return current.fail("monetary_callback_not_supported");
      const expiresAtMs = Math.min(current.deadline, current.now + this.decisionTimeoutMs);
      store.reserveContinuationCall({
        triggerId: trigger.triggerId, taskId: job.parentTaskId, rootTaskId: config!.rootTaskId,
        attemptId: handoff.attemptId, inputVersion: job.parentInputVersion, snapshotSha256: handoff.disputeDigest,
        state: "reserved", proposalJson: null, expiresAtMs,
      });
      return { cached: false as const, timeoutMs: expiresAtMs - current.now };
    });
    if (!prepared) return;
    if (!prepared.cached) {
      const launch = store.transaction(checkTx);
      if (!launch || launch.call?.state !== "reserved") {
        // This Router owns the reservation and knows no callback was invoked.
        // Close it without refund; do not turn a known non-call into an unknown outcome.
        store.transaction(() => {
          if (!this.isContinuationTriggerPending(trigger.triggerId) && store.getContinuationCall(trigger.triggerId)?.state === "reserved") {
            store.markContinuationRejected(trigger.triggerId);
          }
        });
        return;
      }
      let timer: ReturnType<typeof setTimeout> | undefined;
      let raw: unknown;
      try {
        raw = await Promise.race([Promise.resolve(launch.invoke(launch.input)), new Promise<never>((_, reject) => {
          timer = setTimeout(() => reject(new Error("parent local decision deadline")), prepared.timeoutMs);
        })]);
      } catch {
        store.transaction(() => {
          if (!this.isContinuationTriggerPending(trigger.triggerId)) return;
          store.markContinuationReconcilePending(trigger.triggerId);
          this.syncMonetaryReservationStatesTx(config!.rootTaskId, this.nowIso());
          this.finishGoalParentDecisionTx(trigger, job, "parent_local_result_unknown");
        });
        return;
      } finally { if (timer) clearTimeout(timer); }
      const accepted = store.transaction(() => {
        const current = checkTx();
        if (!current || current.call?.state !== "reserved") {
          if (!this.isContinuationTriggerPending(trigger.triggerId) && store.getContinuationCall(trigger.triggerId)?.state === "reserved") {
            store.markContinuationRejected(trigger.triggerId);
          }
          return false;
        }
        const result = GoalParentLocalDecisionSchema.safeParse(raw);
        if (!result.success) {
          store.markContinuationRejected(trigger.triggerId);
          this.syncMonetaryReservationStatesTx(config!.rootTaskId, this.nowIso());
          current.fail("invalid_parent_local_decision");
          return false;
        }
        const ok = store.markContinuationReturned(trigger.triggerId, JSON.stringify(result.data));
        if (ok) this.syncMonetaryReservationStatesTx(config!.rootTaskId, this.nowIso());
        return ok;
      });
      if (!accepted) return;
    }
    const native = store.transaction(() => {
      const current = checkTx();
      if (!current || current.call?.state !== "returned") return null;
      const decision = GoalParentLocalDecisionSchema.safeParse(safeParseJson(current.call.proposalJson, null));
      if (!decision.success) return current.fail("invalid_parent_local_decision");
      this.recordDecisionAuditTx({
        actionKey: `goal_parent_local:${job.caseId}`, triggerId: trigger.triggerId, taskId: job.parentTaskId,
        policyName: this.store.goalOwners?.getBinding(job.parentTaskId)?.parentDecision?.handler ?? "(unavailable)",
        triggerKind: trigger.kind, inputVersion: job.parentInputVersion, proposedAction: "goal_parent_local",
        status: "applied", reason: "parent_local_only", payloadJson: JSON.stringify({ decision: decision.data }), error: null,
      }, "PROCESSED", null, this.nowIso());
      if (decision.data.outcome === "unresolved") {
        this.enqueueGoalRootDecisionNoticeTx(current.parent, { kind: "root_parent_decision", caseId: job.caseId });
        return this.enqueueParentNativeReviewTx(current.parent, job);
      }
      return null;
    });
    if (native) await this.evaluateGoalParentNativeReview(native);
  }

  private currentParentNativeVerifier(parent: TaskRecord) {
    const owner = this.store.goalOwners?.getBinding(parent.taskId);
    const binding = owner?.parentNativeReview;
    const registration = binding && this.plugins.getTrustedParentNativeVerifier(binding.verifier);
    if (!owner || !binding || !registration || registration.principal.principalId !== binding.principalId ||
        registration.principal.revision !== owner.parentNativeRevision ||
        [owner.principalId, owner.verifierPrincipalId, owner.arbitration?.principalId, owner.parentDecision?.principalId,
          owner.rootDecisionNotice?.principalId].includes(registration.principal.principalId)) return undefined;
    return registration;
  }

  private parentNativeAttemptSettled(attempt: AttemptRecord): boolean {
    if (!["COMPLETED", "FAILED", "CANCELLED"].includes(attempt.status)) return false;
    const native=this.store.getDeliveredResultRecovery?.(attempt.attemptId);
    if(native?.binding.nativeReason && native.status!=="adopted")return false;
    if (attempt.status === "COMPLETED" && this.store.goalOwners?.getBinding(attempt.taskId)?.deferredVerification) {
      // Worker completion releases its slot, but a provisional review does not
      // establish a settled terminal start in an independent parent proof.
      const pending = this.store.goalOwners.getDeferredVerification?.(attempt.attemptId);
      const decision = safeParseJson<VerificationDecision | null>(attempt.verificationJson, null);
      if (pending?.final === null || decision?.status === "needs_review") return false;
    }
    return this.store.getChildDispatchExposure(attempt.attemptId) === true;
  }

  private currentParentNativeEvidence(parent: TaskRecord, job: GoalParentDecisionJob):
      Omit<GoalParentNativeAssessment, "triggerId"> | null {
    const store = this.store.goalOwners;
    const owner = store?.getBinding(parent.taskId);
    const slot = this.store.getChildSlot(parent.taskId);
    if (!store || !owner?.parentNativeApprovalKey || slot?.approvalKey !== owner.parentNativeApprovalKey ||
        !this.isPlanningNode(parent.taskId) || !this.goalParentDecisionApproved(parent) ||
        !this.currentGoalParentHandler(parent) || !this.currentParentNativeVerifier(parent) ||
        this.unresolvedContinuationAttempt(parent) || job.parentTaskId !== parent.taskId || job.parentInputVersion !== parent.inputVersion) return null;
    const edge = this.currentGoalParentHandoffEdge(parent, owner);
    const next = edge && this.store.getTask(edge.parentTaskId);
    const admitted = edge && this.store.getChildPlan(edge.parentTaskId, edge.parentInputVersion);
    const admittedSpec = admitted && safeParseJson<NormalizedChildTaskSpec[]>(admitted.specJson, [])
      .find((node) => node.key === edge.childKey);
    if (!edge || !next || this.unresolvedContinuationAttempt(next) ||
        admittedSpec?.kind !== "planning" || !admittedSpec.ownerParentStopHandoff || !admittedSpec.ownerHandoffToParent ||
        !owner.parentNativeConfiguredStartCap ||
        admittedSpec.childPlanLimits?.maxStarts !== owner.parentNativeConfiguredStartCap) return null;

    // This only proves the parent's local decision was lawful and unresolved.
    // No child fact, opinion, key, or reference is used as parent-native evidence.
    const handoff = store.getParentHandoff(job.caseId);
    const localTrigger = this.store.getTriggerById?.(job.triggerId);
    const localAudit = this.store.getDecisionByActionKey(`goal_parent_local:${job.caseId}`);
    const localCall = this.store.continuation?.getContinuationCall(job.triggerId);
    const config = this.continuationConfig(parent.taskId);
    if (!handoff || !config || handoff.disputeDigest !== job.disputeDigest ||
        !this.currentGoalParentHandoffSummary(parent, handoff) ||
        localTrigger?.kind !== "goal_parent_local_decision" || localTrigger.status !== "PROCESSED" ||
        localAudit?.status !== "applied" || localAudit.triggerId !== job.triggerId || localAudit.taskId !== parent.taskId ||
        localAudit.inputVersion !== parent.inputVersion || localCall?.state !== "returned" || localCall.taskId !== parent.taskId ||
        localCall.rootTaskId !== config.rootTaskId || localCall.inputVersion !== parent.inputVersion ||
        localCall.attemptId !== handoff.attemptId || localCall.snapshotSha256 !== handoff.disputeDigest) return null;
    const local = GoalParentLocalDecisionSchema.safeParse(safeParseJson<{ decision?: unknown }>(localAudit.payloadJson, {}).decision);
    if (!local.success || local.data.outcome !== "unresolved" ||
        !isDeepStrictEqual(local.data, safeParseJson(localCall.proposalJson, null))) return null;

    const plan = this.store.getChildPlan(parent.taskId, parent.inputVersion);
    const control = this.store.getChildPlanControl(parent.taskId, parent.inputVersion);
    const grants = this.store.listChildPlanStartGrants?.(parent.taskId, parent.inputVersion);
    const maxStarts = control?.limits.maxStarts;
    if (!plan || !control || !grants || maxStarts === undefined || maxStarts < owner.parentNativeConfiguredStartCap) return null;
    const now = this.continuationNow(config.rootTaskId);
    const deadline = Math.min(Date.parse(handoff.reviewBefore), Date.parse(owner.reviewBefore),
      Date.parse(config.policy.decideBefore), control.limits.startBefore ? Date.parse(control.limits.startBefore) : Infinity);
    if (now >= deadline) return null;
    const settled = this.descendantChildSlots(parent.taskId, parent.inputVersion).flatMap((item) =>
      this.store.listAttemptsByTask(item.taskId).filter((attempt) =>
        this.parentNativeAttemptSettled(attempt)).map((attempt) => attempt.attemptId)).sort();
    // A live or only reserved start can make the general admission counter look full.
    // Here only settled, durably exposed charges establish the independent hard-cap fact.
    if (settled.length < maxStarts) return null;
    return {
      sourceParentTaskId: parent.taskId, sourceParentInputVersion: parent.inputVersion, sourceParentPhase: parent.phase,
      sourceParentAuthority: this.goalReviewAuthorityBinding(parent), localDecisionTriggerId: job.triggerId, localCaseId: job.caseId,
      parentOwnFactDigest: crypto.createHash("sha256").update(JSON.stringify([
        owner.parentNativeConfiguredStartCap, this.childPlanSha256(parent.taskId, parent.inputVersion, plan.specJson),
        control.limits, grants.map((entry) => entry.idempotencyKey).sort(), settled,
      ])).digest("hex"),
      stop: { kind: "own_child_plan_start_budget_exhausted", maxStarts, settledExposedStarts: settled.length },
      edge, reviewBefore: new Date(deadline).toISOString(),
    };
  }

  private goalParentNativeTriggerKey(source: TaskRecord, edge: GoalParentHandoffEdge): string {
    return `goal_parent_native:${source.taskId}:v${source.inputVersion}:${edge.parentTaskId}:v${edge.parentInputVersion}`;
  }

  private enqueueParentNativeReviewTx(parent: TaskRecord, job: GoalParentDecisionJob): TaskTriggerRecord | null {
    const proof = this.currentParentNativeEvidence(parent, job);
    if (!proof) return null;
    const trigger = this.enqueueTriggerTx(parent.taskId, "goal_parent_native_review",
      this.goalParentNativeTriggerKey(parent, proof.edge), "Review planning parent’s own exhausted start cap", {}, this.nowIso(), true);
    if (trigger) this.store.goalOwners!.insertParentNativeAssessment({ ...proof, triggerId: trigger.triggerId });
    return trigger;
  }

  private enqueueParentNativeAfterTerminalTx(taskId: string, attemptId: string): TaskTriggerRecord | null {
    const slot = this.store.getChildSlot(taskId);
    const store = this.store.goalOwners;
    const owner = slot && store?.getBinding(slot.parentTaskId);
    if (!slot || !store || !owner?.parentNativeApprovalKey) return null;
    const parent = this.store.getTask(slot.parentTaskId);
    const child = this.store.getTask(taskId);
    const attempt = this.store.getAttempt(attemptId);
    if (!parent || parent.inputVersion !== slot.parentInputVersion || !this.childParentIsCurrent(slot) ||
        !child || !attempt || attempt.taskId !== taskId || attempt.dispatchedInputVersion !== child.inputVersion ||
        !this.parentNativeAttemptSettled(attempt)) return null;
    const edge = this.currentGoalParentHandoffEdge(parent, owner);
    if (!edge || this.store.getTriggerByDedupKey(this.goalParentNativeTriggerKey(parent, edge))) return null;
    for (const handoff of store.listParentHandoffs(parent.taskId, parent.inputVersion)) {
      const job = store.getParentDecisionForCase(handoff.caseId);
      if (!job) continue;
      const trigger = this.enqueueParentNativeReviewTx(parent, job);
      if (trigger) return trigger;
    }
    return null;
  }

  // The shared ledger's non-null physical attempt_id column doubles as a scoped
  // correlation key here. This disjoint tag is never an AttemptRecord or Worker identity.
  private parentNativeReservationSubject(triggerId: string): string {
    return `parent-native-assessment:${triggerId}`;
  }

  private currentParentNativeAssessment(parent: TaskRecord, record: GoalParentNativeAssessment): boolean {
    const job = this.store.goalOwners?.getParentDecision(record.localDecisionTriggerId);
    const { triggerId: _id, ...snapshot } = record;
    return !!job && isDeepStrictEqual(this.currentParentNativeEvidence(parent, job), snapshot);
  }

  private finishParentNativeTx(trigger: TaskTriggerRecord, record: GoalParentNativeAssessment, reason: string): null {
    if (!this.isContinuationTriggerPending(trigger.triggerId) || trigger.taskId !== record.sourceParentTaskId) return null;
    this.recordDecisionAuditTx({
      actionKey: `goal_parent_native:${record.triggerId}`, triggerId: trigger.triggerId, taskId: record.sourceParentTaskId,
      policyName: this.store.goalOwners?.getBinding(record.sourceParentTaskId)?.parentNativeReview?.verifier ?? "(unavailable)",
      triggerKind: trigger.kind, inputVersion: record.sourceParentInputVersion, proposedAction: "goal_parent_native_review",
      status: "rejected", reason, payloadJson: "{}", error: null,
    }, "PROCESSED", null, this.nowIso());
    return null;
  }

  private async evaluateGoalParentNativeReview(trigger: TaskTriggerRecord): Promise<void> {
    const goals = this.store.goalOwners;
    const store = this.store.continuation;
    const record = goals?.getParentNativeAssessment(trigger.triggerId);
    const config = this.continuationConfig(trigger.taskId);
    if (!goals || !store || !record || !config || record.sourceParentTaskId !== trigger.taskId) return;
    const subject = this.parentNativeReservationSubject(record.triggerId);
    const digest = crypto.createHash("sha256").update(JSON.stringify(record)).digest("hex");
    const checkTx = () => {
      if (!this.isContinuationTriggerPending(trigger.triggerId)) return null;
      const fail = (reason: string) => this.finishParentNativeTx(trigger, record, reason);
      const call = store.getContinuationCall(trigger.triggerId);
      const now = this.continuationNow(config.rootTaskId);
      if (call?.state === "reconcile_pending") return fail("parent_native_result_unknown");
      if (call?.state === "reserved" && now >= call.expiresAtMs) {
        store.markContinuationReconcilePending(trigger.triggerId);
        return fail("parent_native_result_unknown");
      }
      const deadline = Math.min(Date.parse(record.reviewBefore), Date.parse(config.policy.decideBefore));
      if (now >= deadline) return fail("parent_native_deadline");
      const parent = this.store.getTask(trigger.taskId);
      if (!parent || !isDeepStrictEqual(config, this.continuationConfig(parent.taskId)) ||
          !this.currentParentNativeAssessment(parent, record) ||
          (call && (call.taskId !== parent.taskId || call.rootTaskId !== config.rootTaskId ||
            call.attemptId !== subject || call.inputVersion !== parent.inputVersion || call.snapshotSha256 !== digest))) {
        return fail("stale_parent_native_assessment");
      }
      const verifier = this.currentParentNativeVerifier(parent);
      if (!verifier) return fail("parent_native_principal_unavailable");
      const input: GoalParentNativeReviewInput = Object.freeze({
        assessmentId: record.triggerId, parentTaskId: parent.taskId, parentInputVersion: parent.inputVersion,
        parentPhase: parent.phase, stop: Object.freeze({ ...record.stop }),
      });
      return { parent, call, now, deadline, input, invoke: verifier.invoke, fail };
    };
    const prepared = store.transaction(() => {
      const current = checkTx();
      if (!current || current.call?.state === "reserved") return null;
      if (current.call?.state === "returned") return { cached: true as const };
      if (current.call?.state === "rejected") return current.fail("invalid_parent_native_verdict");
      if (store.countContinuationCalls(config.rootTaskId) >= config.policy.maxCalls) return current.fail("parent_native_budget_exhausted");
      if (this.hasMonetaryBudget(config.rootTaskId)) return current.fail("monetary_callback_not_supported");
      const expiresAtMs = Math.min(current.deadline, current.now + this.decisionTimeoutMs);
      store.reserveContinuationCall({
        triggerId: trigger.triggerId, taskId: record.sourceParentTaskId, rootTaskId: config.rootTaskId,
        inputVersion: record.sourceParentInputVersion, attemptId: subject, snapshotSha256: digest,
        state: "reserved", proposalJson: null, expiresAtMs,
      });
      return { cached: false as const, timeoutMs: expiresAtMs - current.now };
    });
    if (!prepared) return;
    if (!prepared.cached) {
      const launch = store.transaction(checkTx);
      const closeKnown = () => {
        if (!this.isContinuationTriggerPending(trigger.triggerId) && store.getContinuationCall(trigger.triggerId)?.state === "reserved") {
          store.markContinuationRejected(trigger.triggerId);
        }
      };
      if (!launch || launch.call?.state !== "reserved") { store.transaction(closeKnown); return; }
      let timer: ReturnType<typeof setTimeout> | undefined;
      let raw: unknown;
      try {
        raw = await Promise.race([Promise.resolve(launch.invoke(launch.input)), new Promise<never>((_, reject) => {
          timer = setTimeout(() => reject(new Error("parent-native review timed out")), prepared.timeoutMs);
        })]);
      } catch {
        store.transaction(() => {
          if (!this.isContinuationTriggerPending(trigger.triggerId)) return;
          store.markContinuationReconcilePending(trigger.triggerId);
          this.syncMonetaryReservationStatesTx(config.rootTaskId, this.nowIso());
          this.finishParentNativeTx(trigger, record, "parent_native_result_unknown");
        });
        return;
      } finally { if (timer) clearTimeout(timer); }
      const accepted = store.transaction(() => {
        const current = checkTx();
        if (!current || current.call?.state !== "reserved") { closeKnown(); return false; }
        const result = GoalParentNativeVerdictSchema.safeParse(raw);
        if (!result.success) {
          store.markContinuationRejected(trigger.triggerId);
          this.syncMonetaryReservationStatesTx(config.rootTaskId, this.nowIso());
          current.fail("invalid_parent_native_verdict");
          return false;
        }
        const ok = store.markContinuationReturned(trigger.triggerId, JSON.stringify(result.data));
        if (ok) this.syncMonetaryReservationStatesTx(config.rootTaskId, this.nowIso());
        return ok;
      });
      if (!accepted) return;
    }
    const rootJob = store.transaction(() => {
      const current = checkTx();
      if (!current || current.call?.state !== "returned") return null;
      const verdict = GoalParentNativeVerdictSchema.safeParse(safeParseJson(current.call.proposalJson, null));
      if (!verdict.success) return current.fail("invalid_parent_native_verdict");
      this.recordDecisionAuditTx({
        actionKey: `goal_parent_native:${record.triggerId}`, triggerId: trigger.triggerId,
        taskId: current.parent.taskId, policyName: goals.getBinding(current.parent.taskId)!.parentNativeReview!.verifier,
        triggerKind: trigger.kind, inputVersion: record.sourceParentInputVersion, proposedAction: "goal_parent_native_review",
        status: "applied", reason: "parent_native_assessment_only", payloadJson: JSON.stringify(verdict.data), error: null,
      }, "PROCESSED", null, this.nowIso());
      if (verdict.data.outcome !== "confirmed") return null;
      const note: GoalParentNativeHandoffRecord = {
        assessmentId: record.triggerId, sourceParentTaskId: record.sourceParentTaskId,
        sourceParentInputVersion: record.sourceParentInputVersion, sourceParentPhase: record.sourceParentPhase,
        reason: "own_child_plan_start_budget_exhausted", impact: "planning_parent_requires_review",
        reviewBefore: record.reviewBefore, edge: record.edge, factDigest: record.parentOwnFactDigest,
      };
      goals.insertParentNativeHandoff(note);
      return this.enqueueRootNativeDecisionTx(note);
    });
    if (rootJob) await this.evaluateGoalRootNativeDecision(rootJob);
  }

  private currentGoalParentNativeHandoff(recipient: TaskRecord, note: GoalParentNativeHandoffRecord) {
    const record = this.store.goalOwners?.getParentNativeAssessment(note.assessmentId);
    const source = record && this.store.getTask(record.sourceParentTaskId);
    if (!record || !source || record.edge.parentTaskId !== recipient.taskId ||
        record.edge.parentInputVersion !== recipient.inputVersion || !isDeepStrictEqual(note.edge, record.edge) ||
        note.factDigest !== record.parentOwnFactDigest || !this.currentParentNativeAssessment(source, record)) return null;
    const decision = this.store.getDecisionByActionKey(`goal_parent_native:${record.triggerId}`);
    const call = this.store.continuation?.getContinuationCall(record.triggerId);
    if (decision?.status !== "applied" || decision.taskId !== source.taskId || decision.inputVersion !== source.inputVersion ||
        call?.state !== "returned" || call.taskId !== source.taskId || call.inputVersion !== source.inputVersion ||
        call.attemptId !== this.parentNativeReservationSubject(record.triggerId) ||
        call.snapshotSha256 !== crypto.createHash("sha256").update(JSON.stringify(record)).digest("hex") ||
        safeParseJson<{ outcome?: string }>(decision.payloadJson, {}).outcome !== "confirmed" ||
        !isDeepStrictEqual(safeParseJson(decision.payloadJson, null), safeParseJson(call.proposalJson, null))) return null;
    const summary: GoalParentNativeHandoffSummary = {
      assessmentId: record.triggerId, sourceParentTaskId: record.sourceParentTaskId,
      sourceParentInputVersion: record.sourceParentInputVersion, sourceParentPhase: record.sourceParentPhase,
      reason: "own_child_plan_start_budget_exhausted", impact: "planning_parent_requires_review", reviewBefore: record.reviewBefore,
    };
    return { record, summary, receiptDigest: crypto.createHash("sha256").update(JSON.stringify([
      call.snapshotSha256, note.factDigest, record.edge, decision.payloadJson,
    ])).digest("hex") };
  }

  describeGoalParentNativeHandoffs(taskId: string) {
    const store = this.store.goalOwners;
    if (!store?.getBinding(taskId)?.parentNativeReview) return {};
    return this.store.transaction(() => {
      const recipient = this.store.getTask(taskId);
      if (!recipient) return {};
      const current = store.listParentNativeHandoffs(taskId, recipient.inputVersion).flatMap((note) => {
        const handoff = this.currentGoalParentNativeHandoff(recipient, note);
        if (!handoff) return [];
        const job = store.getRootNativeDecisionForAssessment(note.assessmentId);
        if (!job || job.rootTaskId !== recipient.taskId || job.rootInputVersion !== recipient.inputVersion) return [handoff.summary];
        const decision = this.store.getDecisionByActionKey(`goal_root_native_local:${job.assessmentId}`);
        const local = decision?.status === "applied" ?
          GoalParentLocalDecisionSchema.safeParse(safeParseJson(decision.payloadJson, null)) : undefined;
        const call = this.store.continuation?.getContinuationCall(job.triggerId);
        return [{ ...handoff.summary, rootLocalDecision: {
          status: local?.success ? "recorded" : call?.state === "reconcile_pending" ? "indeterminate" : decision ? "rejected" : "pending",
          ...(local?.success ? local.data : decision ? { reason: decision.reason } : {}),
        } }];
      });
      return current.length ? { goalParentNativeHandoffs: current } : {};
    });
  }

  private currentRootNativeHandler(root: TaskRecord) {
    const bound = this.store.goalOwners?.getBinding(root.taskId);
    const config = this.continuationConfig(root.taskId);
    if (!bound?.parentDecision?.acceptNativeAtRoot || config?.rootTaskId !== root.taskId ||
        this.store.getChildSlot(root.taskId) || (root.status !== "OPEN" && root.status !== "VERIFYING") ||
        root.activeAttemptId || this.unresolvedContinuationAttempt(root) || !this.goalParentDecisionApproved(root)) return undefined;
    return this.currentGoalParentHandler(root)?.invokeNativeRoot;
  }

  private enqueueRootNativeDecisionTx(note: GoalParentNativeHandoffRecord): TaskTriggerRecord | null {
    const store = this.store.goalOwners;
    const root = this.store.getTask(note.edge.parentTaskId);
    // This includes the actual root test; nested native inboxes stay pull-only.
    if (!store || !root || !this.currentRootNativeHandler(root)) return null;
    const handoff = this.currentGoalParentNativeHandoff(root, note);
    if (!handoff) return null;
    const trigger = this.enqueueTriggerTx(root.taskId, "goal_root_native_local_decision",
      `goal_root_native_local:${note.assessmentId}`, "Review confirmed native note in the addressed root", {}, this.nowIso(), true);
    if (trigger) store.insertRootNativeDecision({
      triggerId: trigger.triggerId, assessmentId: note.assessmentId, rootTaskId: root.taskId,
      rootInputVersion: root.inputVersion, rootAuthority: this.goalReviewAuthorityBinding(root), receiptDigest: handoff.receiptDigest,
    });
    return trigger;
  }

  private currentRootNativeDecisionInput(root: TaskRecord, job: GoalRootNativeDecisionJob): GoalRootNativeDecisionInput | null {
    if (job.rootTaskId !== root.taskId || job.rootInputVersion !== root.inputVersion ||
        job.rootAuthority !== this.goalReviewAuthorityBinding(root) || !this.currentRootNativeHandler(root)) return null;
    const note = this.store.goalOwners?.getParentNativeHandoff(job.assessmentId);
    const handoff = note && this.currentGoalParentNativeHandoff(root, note);
    if (!handoff || handoff.receiptDigest !== job.receiptDigest) return null;
    return Object.freeze({ rootTaskId: root.taskId, rootInputVersion: root.inputVersion, rootPhase: root.phase,
      nativeHandoff: Object.freeze(handoff.summary) });
  }

  // A typed non-Worker subject in the existing shared ledger; never a made-up execution attempt.
  private rootNativeReservationSubject(assessmentId: string): string {
    return `root-native-local:${assessmentId}`;
  }

  private finishRootNativeDecisionTx(trigger: TaskTriggerRecord, job: GoalRootNativeDecisionJob, reason: string): null {
    if (!this.isContinuationTriggerPending(trigger.triggerId) || trigger.taskId !== job.rootTaskId) return null;
    this.recordDecisionAuditTx({
      actionKey: `goal_root_native_local:${job.assessmentId}`, triggerId: trigger.triggerId, taskId: job.rootTaskId,
      policyName: this.store.goalOwners?.getBinding(job.rootTaskId)?.parentDecision?.handler ?? "(unavailable)",
      triggerKind: trigger.kind, inputVersion: job.rootInputVersion, proposedAction: "goal_root_native_local",
      status: "rejected", reason, payloadJson: "{}", error: null,
    }, "PROCESSED", null, this.nowIso());
    return null;
  }

  private async evaluateGoalRootNativeDecision(trigger: TaskTriggerRecord): Promise<void> {
    const goals = this.store.goalOwners;
    const calls = this.store.continuation;
    const job = goals?.getRootNativeDecision(trigger.triggerId);
    const assessment = job && goals?.getParentNativeAssessment(job.assessmentId);
    const config = this.continuationConfig(trigger.taskId);
    if (!goals || !calls || !job || !assessment || !config || config.rootTaskId !== trigger.taskId ||
        trigger.taskId !== job.rootTaskId || assessment.edge.parentTaskId !== job.rootTaskId) return;
    const subject = this.rootNativeReservationSubject(job.assessmentId);
    const digest = crypto.createHash("sha256").update(JSON.stringify(job)).digest("hex");
    const checkTx = () => {
      if (!this.isContinuationTriggerPending(trigger.triggerId)) return null;
      const fail = (reason: string) => this.finishRootNativeDecisionTx(trigger, job, reason);
      const call = calls.getContinuationCall(trigger.triggerId);
      const now = this.continuationNow(job.rootTaskId);
      if (call?.state === "reconcile_pending") return fail("root_native_result_unknown");
      if (call?.state === "reserved" && now >= call.expiresAtMs) {
        calls.markContinuationReconcilePending(trigger.triggerId);
        return fail("root_native_result_unknown");
      }
      const deadline = Math.min(Date.parse(assessment.reviewBefore), Date.parse(config.policy.decideBefore));
      if (now >= deadline) return fail("root_native_deadline");
      const root = this.store.getTask(job.rootTaskId);
      const input = root && this.currentRootNativeDecisionInput(root, job);
      const invoke = root && this.currentRootNativeHandler(root);
      if (!root || !input || !invoke || !isDeepStrictEqual(config, this.continuationConfig(root.taskId)) ||
          (call && (call.taskId !== root.taskId || call.rootTaskId !== root.taskId || call.inputVersion !== root.inputVersion ||
            call.attemptId !== subject || call.snapshotSha256 !== digest))) return fail("stale_root_native_case");
      return { root, input, invoke, call, now, deadline, fail };
    };
    const prepared = calls.transaction(() => {
      const current = checkTx();
      if (!current || current.call?.state === "reserved") return null;
      if (current.call?.state === "returned") return { cached: true as const };
      if (current.call?.state === "rejected") return current.fail("invalid_root_native_decision");
      if (calls.countContinuationCalls(job.rootTaskId) >= config.policy.maxCalls) return current.fail("root_native_budget_exhausted");
      if (this.hasMonetaryBudget(job.rootTaskId)) return current.fail("monetary_callback_not_supported");
      const expiresAtMs = Math.min(current.deadline, current.now + this.decisionTimeoutMs);
      calls.reserveContinuationCall({
        triggerId: trigger.triggerId, taskId: job.rootTaskId, rootTaskId: job.rootTaskId, inputVersion: job.rootInputVersion,
        attemptId: subject, snapshotSha256: digest, state: "reserved", proposalJson: null, expiresAtMs,
      });
      return { cached: false as const, timeoutMs: expiresAtMs - current.now };
    });
    if (!prepared) return;
    if (!prepared.cached) {
      const closeKnown = () => {
        if (!this.isContinuationTriggerPending(trigger.triggerId) && calls.getContinuationCall(trigger.triggerId)?.state === "reserved") {
          calls.markContinuationRejected(trigger.triggerId);
        }
      };
      const launch = calls.transaction(checkTx);
      if (!launch || launch.call?.state !== "reserved") { calls.transaction(closeKnown); return; }
      let timer: ReturnType<typeof setTimeout> | undefined;
      let raw: unknown;
      try {
        raw = await Promise.race([Promise.resolve(launch.invoke(launch.input)), new Promise<never>((_, reject) => {
          timer = setTimeout(() => reject(new Error("root-native callback timed out")), prepared.timeoutMs);
        })]);
      } catch {
        calls.transaction(() => {
          if (!this.isContinuationTriggerPending(trigger.triggerId)) return;
          calls.markContinuationReconcilePending(trigger.triggerId);
          this.syncMonetaryReservationStatesTx(job.rootTaskId, this.nowIso());
          this.finishRootNativeDecisionTx(trigger, job, "root_native_result_unknown");
        });
        return;
      } finally { if (timer) clearTimeout(timer); }
      const accepted = calls.transaction(() => {
        const current = checkTx();
        if (!current || current.call?.state !== "reserved") { closeKnown(); return false; }
        const result = GoalParentLocalDecisionSchema.safeParse(raw);
        if (!result.success) {
          calls.markContinuationRejected(trigger.triggerId);
          this.syncMonetaryReservationStatesTx(job.rootTaskId, this.nowIso());
          current.fail("invalid_root_native_decision");
          return false;
        }
        const ok = calls.markContinuationReturned(trigger.triggerId, JSON.stringify(result.data));
        if (ok) this.syncMonetaryReservationStatesTx(job.rootTaskId, this.nowIso());
        return ok;
      });
      if (!accepted) return;
    }
    calls.transaction(() => {
      const current = checkTx();
      if (!current || current.call?.state !== "returned") return;
      const decision = GoalParentLocalDecisionSchema.safeParse(safeParseJson(current.call.proposalJson, null));
      if (!decision.success) return current.fail("invalid_root_native_decision");
      this.recordDecisionAuditTx({
        actionKey: `goal_root_native_local:${job.assessmentId}`, triggerId: trigger.triggerId, taskId: current.root.taskId,
        policyName: goals.getBinding(current.root.taskId)!.parentDecision!.handler,
        triggerKind: trigger.kind, inputVersion: job.rootInputVersion, proposedAction: "goal_root_native_local",
        status: "applied", reason: "root_local_only", payloadJson: JSON.stringify(decision.data), error: null,
      }, "PROCESSED", null, this.nowIso());
      if (decision.data.outcome === "unresolved") this.enqueueGoalRootDecisionNoticeTx(current.root, {
        kind: "root_native_decision", assessmentId: job.assessmentId,
      });
    });
  }

  private currentGoalArbiter(goalCase: GoalReviewCase) {
    const binding = goalCase.owner.arbitration;
    if (!binding || binding.requireWorkerPrincipal) return undefined;
    const arbiter = this.plugins.getGoalArbiter(binding.arbiter);
    const registration = arbiter && this.plugins.getTrustedArbiterRegistration(arbiter);
    const principal = registration?.principal;
    return principal && principal.principalId === binding.principalId && principal.revision === goalCase.owner.arbiterRevision &&
      principal.principalId !== goalCase.owner.principalId && principal.principalId !== goalCase.verifier.principalId
      ? registration : undefined;
  }

  private async evaluateGoalArbitration(trigger: TaskTriggerRecord): Promise<void> {
    const goals = this.store.goalOwners;
    const store = this.store.continuation;
    if (!goals || !store) return;
    const arbitration = goals.getArbitration(trigger.triggerId);
    const goalCase = arbitration && goals.getCase(arbitration.caseId);
    const binding = goalCase?.owner.arbitration;
    const config = this.continuationConfig(trigger.taskId);
    if (!goalCase || !binding || !config || !arbitration) {
      this.store.updateTriggerStatus(trigger.triggerId, "PROCESSED", "stale_goal_arbitration", this.nowIso());
      return;
    }
    const auditPolicy = { ...config.policy, executor: binding.arbiter };
    const checkTx = () => {
      if (!this.isContinuationTriggerPending(trigger.triggerId)) return null;
      const task = this.store.getTask(trigger.taskId);
      if (!task) return null;
      const fail = (reason: string, callId?: string) => {
        this.finishContinuationTrigger(trigger, task, auditPolicy, reason, callId);
        return null;
      };
      const call = store.getContinuationCall(trigger.triggerId);
      const now = this.continuationNow(config.rootTaskId);
      const deadline = Math.min(Date.parse(config.policy.decideBefore), Date.parse(goalCase.owner.reviewBefore));
      if (call?.state === "reconcile_pending") return fail("continuation_result_unknown");
      if (call?.state === "reserved" && now >= call.expiresAtMs) {
        store.markContinuationReconcilePending(trigger.triggerId);
        return fail("continuation_result_unknown");
      }
      if (!isDeepStrictEqual(config, this.continuationConfig(task.taskId))) return fail("stale_goal_arbitration");
      if (this.unresolvedContinuationAttempt(task)) return fail("continuation_worker_outcome_unknown");
      if (now >= deadline) return fail("continuation_deadline");
      const registration = this.currentGoalArbiter(goalCase);
      if (!registration) return fail("arbiter_principal_unavailable");
      const input = this.currentGoalArbitrationInput(trigger, arbitration, goalCase, task);
      if (!input || (call && (call.taskId !== task.taskId || call.rootTaskId !== config.rootTaskId ||
          call.attemptId !== goalCase.attemptId || call.inputVersion !== goalCase.inputVersion ||
          call.snapshotSha256 !== goalCase.snapshotSha256))) return fail("stale_goal_arbitration");
      const blocker = this.continuationGlobalBlocker(task, this.buildDecisionPolicyContext(trigger, task), null, now, true);
      if (blocker) return fail(blocker);
      const other = store.findUnresolvedContinuation(goalCase, trigger.triggerId);
      if (other) return fail("continuation_result_unknown", other.triggerId);
      return { task, call, input, invoker: registration.invoke, deadline, now, fail };
    };
    const prepared = store.transaction(() => {
      const current = checkTx();
      if (!current || current.call?.state === "reserved") return null;
      if (current.call?.state === "returned") return { cached: true as const };
      if (current.call?.state === "rejected") return current.fail("invalid_goal_arbitration_verdict");
      if (store.countContinuationCalls(config.rootTaskId) >= config.policy.maxCalls) {
        return current.fail("continuation_budget_exhausted");
      }
      if (this.hasMonetaryBudget(config.rootTaskId)) return current.fail("monetary_callback_not_supported");
      const expiresAtMs = Math.min(current.deadline, current.now + this.decisionTimeoutMs);
      store.reserveContinuationCall({
        triggerId: trigger.triggerId, taskId: goalCase.taskId, rootTaskId: config.rootTaskId,
        attemptId: goalCase.attemptId, inputVersion: goalCase.inputVersion, snapshotSha256: goalCase.snapshotSha256,
        state: "reserved", proposalJson: null, expiresAtMs,
      });
      return { cached: false as const, timeoutMs: expiresAtMs - current.now };
    });
    if (!prepared) return;
    if (!prepared.cached) {
      // Re-read just before handing the bounded immutable input to the trusted callback.
      const launch = store.transaction(checkTx);
      if (!launch || launch.call?.state !== "reserved") {
        // We did not invoke it. Close a known unexposed claim, without a quota refund.
        store.transaction(() => {
          if (!this.isContinuationTriggerPending(trigger.triggerId) && store.getContinuationCall(trigger.triggerId)?.state === "reserved") {
            store.markContinuationRejected(trigger.triggerId);
          }
        });
        return;
      }
      let timer: ReturnType<typeof setTimeout> | undefined;
      let raw: unknown;
      try {
        raw = await Promise.race([
          Promise.resolve(launch.invoker(launch.input)),
          new Promise<never>((_, reject) => {
            timer = setTimeout(() => reject(new Error("arbitration timed out")), prepared.timeoutMs);
          }),
        ]);
      } catch {
        store.transaction(() => {
          const task = this.store.getTask(trigger.taskId);
          if (!task || !this.isContinuationTriggerPending(trigger.triggerId)) return;
          store.markContinuationReconcilePending(trigger.triggerId);
          this.syncMonetaryReservationStatesTx(config.rootTaskId, this.nowIso());
          this.finishContinuationTrigger(trigger, task, auditPolicy, "continuation_result_unknown");
        });
        return;
      } finally {
        if (timer) clearTimeout(timer);
      }
      const accepted = store.transaction(() => {
        const current = checkTx();
        if (!current || current.call?.state !== "reserved") {
          // A reply really arrived but became stale; do not later mislabel it as unknown.
          if (!this.isContinuationTriggerPending(trigger.triggerId) && store.getContinuationCall(trigger.triggerId)?.state === "reserved") {
            store.markContinuationRejected(trigger.triggerId);
          }
          return false;
        }
        const outcome = GoalArbitrationVerdictSchema.safeParse(raw);
        if (!outcome.success) {
          store.markContinuationRejected(trigger.triggerId);
          this.syncMonetaryReservationStatesTx(config.rootTaskId, this.nowIso());
          current.fail("invalid_goal_arbitration_verdict");
          return false;
        }
        const ok = store.markContinuationReturned(trigger.triggerId, JSON.stringify(outcome.data));
        if (ok) this.syncMonetaryReservationStatesTx(config.rootTaskId, this.nowIso());
        return ok;
      });
      if (!accepted) return;
    }
    const parentDecision = store.transaction(() => {
      const current = checkTx();
      if (!current || current.call?.state !== "returned") return null;
      const decision = GoalArbitrationVerdictSchema.safeParse(safeParseJson(current.call.proposalJson, null));
      if (!decision.success) return current.fail("invalid_goal_arbitration_verdict");
      this.recordDecisionAuditTx({
        actionKey: `goal_arbitration_advice:${goalCase.triggerId}`, triggerId: trigger.triggerId,
        taskId: goalCase.taskId, policyName: binding.arbiter, triggerKind: trigger.kind, inputVersion: goalCase.inputVersion,
        proposedAction: "goal_arbitration_advice", status: "applied", reason: "advisory_only",
        payloadJson: JSON.stringify({ caseId: goalCase.triggerId, verdict: decision.data }), error: null,
      }, "PROCESSED", null, this.nowIso());
      if (decision.data.disposition === "unresolved") {
        this.enqueueGoalRootDecisionNoticeTx(current.task, { kind: "root_arbitration", caseId: goalCase.triggerId });
      }
      return this.recordGoalParentHandoffTx(current.task, goalCase, arbitration, decision.data);
    });
    if (parentDecision) await this.evaluateGoalParentDecision(parentDecision);
  }

  describeGoalOwner(taskId: string) {
    const owner = this.store.goalOwners?.getBinding(taskId);
    if (!owner) return {};
    const review = this.store.goalOwners?.getLatestCase(taskId);
    const decision = review && this.store.listDecisionsByTask(taskId).find((d) => d.triggerId === review.triggerId);
    const applied = decision?.status === "applied" && decision.actionKey === `goal_owner_apply:${review?.triggerId}`;
    const advisory = decision && (applied || decision.proposedAction === "goal_owner_advice") ? JSON.parse(decision.payloadJson).advice : undefined;
    const task = this.store.getTask(taskId);
    const request = task && owner.rootDecisionNotice && !this.store.getChildSlot(taskId)
      ? this.store.goalOwners?.getRootDecisionNotice(`${goalRootNoticePrefix}${taskId}:v${task.inputVersion}`) : undefined;
    const arbitration = review && this.store.goalOwners?.getArbitrationForCase(review.triggerId);
    const arbitrationDecision = arbitration && this.store.listDecisionsByTask(taskId).find((entry) => entry.triggerId === arbitration.triggerId);
    const arbitrationCall = arbitration && this.store.continuation?.getContinuationCall(arbitration.triggerId);
    const verdict = arbitrationDecision?.proposedAction === "goal_arbitration_advice"
      ? safeParseJson<{ verdict?: GoalArbitrationVerdict }>(arbitrationDecision.payloadJson, {}).verdict : undefined;
    return { goalOwner: { principalId: owner.principalId, revision: owner.revision, reviewBefore: owner.reviewBefore,
      ...(request ? { rootDecisionRequest: { status: request.state === "claimed" ? "delivery_unconfirmed" : request.state } } : {}),
      ...(review ? { latestCase: {
        caseId: review.triggerId, inputVersion: review.inputVersion, phase: review.phase, attemptId: review.attemptId,
        verifierPrincipalId: review.verifier.principalId, reviewBefore: review.owner.reviewBefore,
        current: !!task && this.goalReviewCaseIsCurrent(review, task) &&
          Math.max(this.continuationNow(), this.store.continuation?.getContinuationClock(this.continuationConfig(taskId)?.rootTaskId ?? taskId) ?? 0) <
            Date.parse(review.owner.reviewBefore),
        status: applied ? "advice_applied" : advisory ? "advisory_ready" : decision?.status ?? this.store.getTriggerById?.(review.triggerId)?.status,
        ...(advisory ? { advisory } : {}),
        ...(arbitration ? { arbitration: {
          status: verdict ? "advisory_ready" : arbitrationCall?.state === "reconcile_pending" ? "indeterminate" :
            arbitrationDecision || this.store.getTriggerById?.(arbitration.triggerId)?.status === "PROCESSED" ? "rejected" : "pending",
          ...(review.owner.arbitration ? { arbiterPrincipalId: review.owner.arbitration.principalId } : {}),
          ...(verdict ? { verdict } : arbitrationDecision ? { reason: arbitrationDecision.reason } : {}),
        } } : {}),
      } } : {}),
    } };
  }

  private async evaluateAndApplyTrigger(
    trigger: TaskTriggerRecord,
  ): Promise<void> {
    if (trigger.kind === "goal_owner_review") {
      await this.evaluateGoalOwnerCase(trigger);
      return;
    }
    if (trigger.kind === "goal_arbitration") {
      await this.evaluateGoalArbitration(trigger);
      return;
    }
    if (trigger.kind === "goal_parent_local_decision") {
      await this.evaluateGoalParentDecision(trigger);
      return;
    }
    if (trigger.kind === "goal_parent_native_review") {
      await this.evaluateGoalParentNativeReview(trigger);
      return;
    }
    if (trigger.kind === "goal_root_native_local_decision") {
      await this.evaluateGoalRootNativeDecision(trigger);
      return;
    }
    const payload = safeParseJson<{
      parentInputVersion?: number; childTaskId?: string; stateKey?: string; attemptId?: string; inputVersion?: number;
      continuationSnapshotSha256?: string;
      childObserverGuard?: string; snapshot?: ChildReviewSnapshot; source?: string; eventId?: string;
    }>(trigger.payloadJson, {});
    const isChildReview = trigger.kind === "external_event" && trigger.dedupKey?.startsWith(childReviewTriggerPrefix) === true;
    if ((isChildReview || trigger.kind === "worker_result") && this.store.goalOwners?.getBinding(trigger.taskId)) {
      this.store.updateTriggerStatus(trigger.triggerId, "PROCESSED", "owner_review_requires_trusted_case", this.nowIso());
      return;
    }
    const isChildEvent = trigger.kind === "child_state_changed";
    const isChildTimer = trigger.kind === "timer_expired" && typeof payload.childObserverGuard === "string";
    const observer = isChildEvent || isChildTimer;
    const initialTask = this.store.getTask(trigger.taskId);
    if (
      !initialTask ||
      initialTask.status === "CANCELLED" ||
      (initialTask.status === "COMPLETED" && !isChildEvent && !isChildReview)
    ) {
      this.store.updateTriggerStatus(
        trigger.triggerId,
        "PROCESSED",
        "task_not_active",
        this.nowIso(),
      );
      return;
    }

    const ctx = this.buildDecisionPolicyContext(trigger, initialTask);
    const reviewSnapshot = isChildReview ? ChildReviewSnapshotSchema.safeParse(payload.snapshot) : null;
    const reviewSource = typeof payload.source === "string" ? payload.source : "";
    if (isChildReview && (!reviewSnapshot?.success || !this.matchesChildReview(initialTask, reviewSnapshot.data))) {
      this.recordDecisionAuditTx({
        actionKey: null, triggerId: trigger.triggerId, taskId: initialTask.taskId, policyName: "(none)",
        triggerKind: trigger.kind, inputVersion: initialTask.inputVersion, proposedAction: "noop",
        status: "stale", reason: "stale_child_review", payloadJson: trigger.payloadJson, error: null,
      }, "PROCESSED", null, this.nowIso());
      return;
    }
    const allowedReviewActions: DecisionActionKind[] = [];
    if (isChildReview) {
      if (ctx.allowedActions.includes("noop")) allowedReviewActions.push("noop");
      if (this.canNotifyChildReview(initialTask, reviewSource)) allowedReviewActions.push("notify");
      if (this.childReviewReworkBlockers(initialTask, reviewSource).length === 0) allowedReviewActions.push("rework");
      ctx.allowedActions = [...allowedReviewActions];
    }
    const initialPlanSource = this.currentChildPlanSource(initialTask);
    const initialGuard = observer ? this.childObserverGuard(initialTask) : undefined;
    if (observer) {
      ctx.allowedActions = this.childObserverActions(ctx.allowedActions);
      if (isChildEvent && initialTask.status === "COMPLETED") {
        const revoked = safeParseJson<DecisionActionKind[]>(initialTask.revokedActionsJson, []);
        const gate = ctx.task.pendingApproval;
        const candidates: DecisionActionKind[] = ["notify", "noop"];
        ctx.allowedActions = candidates.filter((a) => !revoked.includes(a) && !gate?.requiredForActions.includes(a));
      }
    }
    const currentChild = ctx.childPlan?.children.find((child) => child.taskId === payload.childTaskId);
    const outdatedEvent = isChildEvent && (payload.parentInputVersion !== initialTask.inputVersion || !currentChild ||
      this.childLifecycleKey(currentChild) !== payload.stateKey ||
      (currentChild.activeAttemptId ?? currentChild.verification?.attemptId ?? null) !== (payload.attemptId ?? null));
    if (outdatedEvent || (isChildTimer && initialGuard !== payload.childObserverGuard)) {
      this.store.updateTriggerStatus(trigger.triggerId, "PROCESSED", "stale_child_observation", this.nowIso());
      return;
    }
    const allowedObserverActions = observer ? [...ctx.allowedActions] : null;
    const continuation = (isChildReview || (trigger.kind === "worker_result" && !this.store.getChildSlot(initialTask.taskId)))
      ? this.continuationConfig(initialTask.taskId) : undefined;
    if (!continuation && trigger.dedupKey?.startsWith("continuation_reverify:")) {
      this.store.updateTriggerStatus(trigger.triggerId, "PROCESSED", "continuation_not_enabled", this.nowIso());
      return;
    }
    const policy = continuation
      ? { name: continuation.policy.executor, decide: null }
      : this.plugins.matchDecisionPolicy(ctx);
    if (!policy) {
      if (isChildReview) {
        this.recordDecisionAuditTx({
          actionKey: null, triggerId: trigger.triggerId, taskId: initialTask.taskId, policyName: "(none)",
          triggerKind: trigger.kind, inputVersion: initialTask.inputVersion, proposedAction: "noop",
          status: "rejected", reason: "no_matching_child_review_policy", payloadJson: trigger.payloadJson, error: null,
        }, "PROCESSED", null, this.nowIso());
        return;
      }
      this.store.updateTriggerStatus(
        trigger.triggerId,
        "PROCESSED",
        null,
        this.nowIso(),
      );
      return;
    }

    let rawProposal: unknown;
    let continuationCall: ContinuationCallRecord | undefined;
    if (continuation) {
      const result = isChildReview && reviewSnapshot?.success ? reviewSnapshot.data :
        (typeof payload.attemptId === "string" && typeof payload.inputVersion === "number" &&
          typeof payload.continuationSnapshotSha256 === "string"
          ? { attemptId: payload.attemptId, inputVersion: payload.inputVersion, snapshotSha256: payload.continuationSnapshotSha256 } : null);
      const outcome = await this.evaluateContinuation(trigger, initialTask, result, isChildReview ? reviewSource : null, continuation);
      if (!outcome) return;
      rawProposal = outcome.proposal;
      continuationCall = outcome.call;
    } else {
      let timerHandle: ReturnType<typeof setTimeout> | undefined;
      try {
        rawProposal = await Promise.race([
          Promise.resolve(policy.decide!(ctx)),
          new Promise<never>((_, reject) => {
            timerHandle = setTimeout(() => {
              reject(
                new Error(
                  `decision policy '${policy.name}' timed out after ${this.decisionTimeoutMs}ms`,
                ),
              );
            }, this.decisionTimeoutMs);
          }),
        ]);
      } catch (err) {
        const now = this.nowIso();
        const errMsg = err instanceof Error ? err.message : String(err);
        this.store.transaction(() => {
          this.recordDecisionAuditTx(
            {
              actionKey: null,
              triggerId: trigger.triggerId,
              taskId: initialTask.taskId,
              policyName: policy.name,
              triggerKind: trigger.kind,
              inputVersion: initialTask.inputVersion,
              proposedAction: "unknown",
              status: "failed",
              reason: "policy_error_or_timeout",
              payloadJson: "{}",
              error: errMsg,
            },
            "FAILED",
            errMsg,
            now,
          );
        });
        return;
      } finally {
        if (timerHandle) clearTimeout(timerHandle);
      }
    }

    const parsed = DecisionProposalSchema.safeParse(rawProposal);
    if (!parsed.success) {
      const now = this.nowIso();
      const errMsg = JSON.stringify(parsed.error.flatten());
      const attemptedAction =
        rawProposal &&
        typeof rawProposal === "object" &&
        "action" in rawProposal &&
        typeof (rawProposal as { action?: unknown }).action === "string"
          ? (rawProposal as { action: string }).action
          : "invalid";
      this.store.transaction(() => {
        this.recordDecisionAuditTx(
          {
            actionKey: null,
            triggerId: trigger.triggerId,
            taskId: initialTask.taskId,
            policyName: policy.name,
            triggerKind: trigger.kind,
            inputVersion: initialTask.inputVersion,
            proposedAction: attemptedAction,
            status: "rejected",
            reason: "invalid_proposal_schema",
            payloadJson: JSON.stringify(rawProposal ?? null),
            error: errMsg,
          },
          "FAILED",
          "invalid_proposal_schema",
          now,
        );
      });
      return;
    }

    const proposal: DecisionProposal = parsed.data;
    const continuationProposal = continuationCall ? ContinuationProposalSchema.safeParse(rawProposal) : undefined;
    const reviewNoticeKey = isChildReview && proposal.action === "notify" && reviewSnapshot?.success
      ? `${childReviewNoticePrefix}${initialTask.taskId}:${reviewSnapshot.data.attemptId}:${reviewSnapshot.data.snapshotSha256}`
      : null;
    const budgetedRework = proposal.action === "rework" && this.taskHasReworkBudget(initialTask.taskId);
    const actionKey = continuationCall ? `continuation:${continuationCall.triggerId}` :
      reviewNoticeKey ?? (proposal.action !== "dispatch_children" && proposal.idempotencyKey
      ? `${initialTask.taskId}:${proposal.action}:${proposal.idempotencyKey}`
      : budgetedRework ? `budgeted-rework:${initialTask.taskId}:${trigger.triggerId}` : null);

    const now = this.nowIso();
    const txOut = this.store.transaction(() => {
      if (proposal.action === "rework" && this.taskHasReworkBudget(trigger.taskId)) {
        const stillPending = this.store.getTriggerById
          ? this.store.getTriggerById(trigger.triggerId)?.status === "PENDING"
          : this.store.listPendingTriggers().some((pending) => pending.triggerId === trigger.triggerId);
        if (!stillPending) return { outcome: "done" as const, needSchedule: false };
      }
      const freshTask = this.store.getTask(trigger.taskId);
      let strategyUpdate: ContinuationProgressRecord | undefined;
      if (continuationCall && continuation) {
        if (!this.isContinuationTriggerPending(trigger.triggerId)) return { outcome: "done" as const, needSchedule: false };
        if (freshTask && this.unresolvedContinuationAttempt(freshTask)) {
          this.finishContinuationTrigger(trigger, freshTask, continuation.policy, "continuation_worker_outcome_unknown");
          return { outcome: "done" as const, needSchedule: false };
        }
        const current = freshTask && this.continuationSource(freshTask);
        const config = freshTask && this.continuationConfig(freshTask.taskId);
        const row = this.store.continuation!.getContinuationCall(trigger.triggerId);
        const nowMs = this.continuationNow(continuation.rootTaskId);
        const currentContext = freshTask && this.buildDecisionPolicyContext(trigger, freshTask);
        if (!freshTask || !config || !current || !currentContext || row?.state !== "returned" ||
            config.rootTaskId !== continuationCall.rootTaskId || !isDeepStrictEqual(config.policy, continuation.policy) ||
            current.inputVersion !== continuationCall.inputVersion ||
            current.attemptId !== continuationCall.attemptId || current.snapshotSha256 !== continuationCall.snapshotSha256) {
          this.finishContinuationTrigger(trigger, freshTask ?? initialTask, continuation.policy, "stale_continuation_proposal");
          return { outcome: "done" as const, needSchedule: false };
        }
        const globalBlocker = nowMs >= Date.parse(config.policy.decideBefore) ? "continuation_deadline" :
          this.continuationGlobalBlocker(freshTask, currentContext, isChildReview ? reviewSource : null, nowMs);
        if (globalBlocker) {
          this.finishContinuationTrigger(trigger, freshTask, config.policy, globalBlocker);
          return { outcome: "done" as const, needSchedule: false };
        }
        if (!continuationProposal?.success) {
          this.finishContinuationTrigger(trigger, freshTask, config.policy, "invalid_continuation_proposal");
          return { outcome: "done" as const, needSchedule: false };
        }
        if (config.policy.strategy) {
          const observation = observeStrategy(
            config.policy.strategy, this.store.continuation!.getContinuationProgress(freshTask.taskId),
            currentContext.latestResult?.verification?.continuationProgress,
          );
          const updated = observation.blocked !== undefined ? null : applyStrategy(observation, continuationProposal.data);
          if (!updated) {
            this.finishContinuationTrigger(trigger, freshTask, config.policy, observation.blocked ?? "continuation_strategy_not_allowed");
            return { outcome: "done" as const, needSchedule: false };
          }
          strategyUpdate = updated;
          if (continuationProposal.data.action === "rework") {
            const spendBlocker = this.strategyMonetaryBlockerTx(freshTask, updated.selected);
            if (spendBlocker) {
              this.finishContinuationTrigger(trigger, freshTask, config.policy, spendBlocker);
              return { outcome: "done" as const, needSchedule: false };
            }
          }
        } else if (continuationProposal.data.action === "rework" && continuationProposal.data.strategyId !== undefined) {
          this.finishContinuationTrigger(trigger, freshTask, config.policy, "continuation_strategy_not_enabled");
          return { outcome: "done" as const, needSchedule: false };
        }
      }
      const latestAttempts = this.store.listAttemptsByTask(trigger.taskId);
      const latestAttempt =
        latestAttempts.length > 0
          ? latestAttempts[latestAttempts.length - 1]
          : undefined;

      if (
        !freshTask ||
        freshTask.status === "CANCELLED" ||
        (freshTask.status === "COMPLETED" && !isChildEvent && !isChildReview)
      ) {
        this.recordDecisionAuditTx(
          {
            actionKey: null,
            triggerId: trigger.triggerId,
            taskId: trigger.taskId,
            policyName: policy.name,
            triggerKind: trigger.kind,
            inputVersion: freshTask?.inputVersion ?? initialTask.inputVersion,
            proposedAction: proposal.action,
            status: "stale",
            reason: `task_status_${freshTask?.status ?? "missing"}`,
            payloadJson: JSON.stringify(proposal),
            error: null,
          },
          "PROCESSED",
          null,
          now,
        );
        return { outcome: "done" as const, needSchedule: false };
      }

      if (isChildReview && (!reviewSnapshot?.success || !this.matchesChildReview(freshTask, reviewSnapshot.data))) {
        this.recordDecisionAuditTx({
          actionKey: null, triggerId: trigger.triggerId, taskId: freshTask.taskId, policyName: policy.name,
          triggerKind: trigger.kind, inputVersion: freshTask.inputVersion, proposedAction: proposal.action,
          status: "stale", reason: "stale_child_review", payloadJson: trigger.payloadJson, error: null,
        }, "PROCESSED", null, now);
        return { outcome: "done" as const, needSchedule: false };
      }

      if (observer && this.childObserverGuard(freshTask) !== initialGuard) {
        this.recordDecisionAuditTx({
          actionKey: null, triggerId: trigger.triggerId, taskId: freshTask.taskId, policyName: policy.name,
          triggerKind: trigger.kind, inputVersion: freshTask.inputVersion, proposedAction: proposal.action,
          status: "stale", reason: "stale_child_observation", payloadJson: JSON.stringify(proposal), error: null,
        }, "PROCESSED", null, now);
        return { outcome: "done" as const, needSchedule: false };
      }

      if (proposal.expectedInputVersion !== freshTask.inputVersion) {
        this.recordDecisionAuditTx(
          {
            actionKey: null,
            triggerId: trigger.triggerId,
            taskId: freshTask.taskId,
            policyName: policy.name,
            triggerKind: trigger.kind,
            inputVersion: freshTask.inputVersion,
            proposedAction: proposal.action,
            status: "stale",
            reason: `stale_input_version:expected_${proposal.expectedInputVersion}_actual_${freshTask.inputVersion}`,
            payloadJson: JSON.stringify(proposal),
            error: null,
          },
          "PROCESSED",
          null,
          now,
        );
        return { outcome: "done" as const, needSchedule: false };
      }

      if (actionKey && this.store.getDecisionByActionKey(actionKey)) {
        this.recordDecisionAuditTx(
          {
            actionKey: null,
            triggerId: trigger.triggerId,
            taskId: freshTask.taskId,
            policyName: policy.name,
            triggerKind: trigger.kind,
            inputVersion: freshTask.inputVersion,
            proposedAction: proposal.action,
            status: "duplicate",
            reason: `duplicate_action_key:${actionKey}`,
            payloadJson: JSON.stringify(proposal),
            error: null,
          },
          "PROCESSED",
          null,
          now,
        );
        return { outcome: "done" as const, needSchedule: false };
      }

      const reviewBlockers = isChildReview ? this.childReviewReworkBlockers(freshTask, reviewSource) : [];
      const reworkBlockers = proposal.action === "rework"
        ? (isChildReview ? reviewBlockers : this.describeReworkBudget(freshTask)?.blockers ?? [])
        : [];
      const freshAllowed = isChildReview
        ? allowedReviewActions.filter((action) => {
            if (action === "notify") return this.canNotifyChildReview(freshTask, reviewSource);
            if (action === "rework") return reviewBlockers.length === 0;
            return this.computeAllowedActions(freshTask, latestAttempt).includes("noop");
          })
        : observer
        ? allowedObserverActions!
        : this.computeAllowedActions(freshTask, latestAttempt);
      if (!freshAllowed.includes(proposal.action)) {
        this.recordDecisionAuditTx(
          {
            actionKey: null,
            triggerId: trigger.triggerId,
            taskId: freshTask.taskId,
            policyName: policy.name,
            triggerKind: trigger.kind,
            inputVersion: freshTask.inputVersion,
            proposedAction: proposal.action,
            status: "rejected",
            reason: reworkBlockers.length > 0
              ? reworkBlockers.join(",") : `action_not_allowed:${proposal.action}`,
            payloadJson: JSON.stringify(isChildReview ? { ...proposal, review: payload } : proposal),
            error: `allowedActions=${JSON.stringify(freshAllowed)}`,
          },
          "PROCESSED",
          null,
          now,
        );
        return { outcome: "done" as const, needSchedule: false };
      }

      if (proposal.action === "reverify_result") {
        if (!proposal.reverify) {
          this.recordDecisionAuditTx(
            {
              actionKey: null,
              triggerId: trigger.triggerId,
              taskId: freshTask.taskId,
              policyName: policy.name,
              triggerKind: trigger.kind,
              inputVersion: freshTask.inputVersion,
              proposedAction: proposal.action,
              status: "rejected",
              reason: "missing_reverify_spec",
              payloadJson: JSON.stringify(proposal),
              error: "reverify proposal requires attemptId and expectedInputVersion",
            },
            "FAILED",
            "missing_reverify_spec",
            now,
          );
          return { outcome: "done" as const, needSchedule: false };
        }
        return {
          outcome: "run_reverify" as const,
          needSchedule: false,
          attemptId: proposal.reverify.attemptId,
          expectedInputVersion: proposal.reverify.expectedInputVersion,
        };
      }

      let needSchedule = false;
      const rejectPayload = (reason: string, errMsg: string) => {
        this.recordDecisionAuditTx(
          {
            actionKey: null,
            triggerId: trigger.triggerId,
            taskId: freshTask.taskId,
            policyName: policy.name,
            triggerKind: trigger.kind,
            inputVersion: freshTask.inputVersion,
            proposedAction: proposal.action,
            status: "rejected",
            reason,
            payloadJson: JSON.stringify(proposal),
            error: errMsg,
          },
          "FAILED",
          reason,
          now,
        );
      };

      switch (proposal.action) {
        case "noop":
          break;

        case "wait_approval": {
          if(this.capabilityRecords(freshTask.taskId,freshTask.inputVersion).length){
            rejectPayload("capability_grant_gate_locked","Cannot replace an approval gate on grant-bearing work");
            return {outcome:"done" as const,needSchedule:false};
          }
          if (!proposal.approvalPrompt) {
            rejectPayload(
              "missing_approval_prompt",
              "wait_approval requires approvalPrompt",
            );
            return { outcome: "done" as const, needSchedule: false };
          }
          const gate: TaskApprovalGate = {
            key:
              proposal.approvalPrompt.approvalKey ??
              `approve_${freshTask.phase}_v${freshTask.inputVersion}`,
            prompt: proposal.approvalPrompt.prompt,
            requiredForActions: proposal.approvalPrompt.requiredForActions ?? [
              "dispatch_phase",
            ],
          };
          this.store.updateTask(freshTask.taskId, {
            approvalGateJson: JSON.stringify(gate),
            status: "WAITING_INPUT",
            updatedAt: now,
          });
          this.insertNotificationTx(
            {
              idempotencyKey:
                actionKey ??
                `approval_wait:${freshTask.taskId}:${gate.key}`,
              taskId: freshTask.taskId,
              kind: "needs_input",
              summary: gate.prompt,
              details: {
                approvalKey: gate.key,
                requiredForActions: gate.requiredForActions,
              },
            },
            now,
          );
          break;
        }

        case "dispatch_children": {
          if (privateTask(freshTask.taskId)) {
            rejectPayload("unsupported_return_plan", "private roots do not dispatch children");
            return { outcome: "done" as const, needSchedule: false };
          }
          if (trigger.kind === "worker_result" &&
              safeParseJson<{inputVersion?: number}>(trigger.payloadJson, {}).inputVersion !== freshTask.inputVersion) {
            rejectPayload("stale_child_plan_trigger", "worker result does not belong to the current parent input");
            return { outcome: "done" as const, needSchedule: false };
          }
          const freshSource = this.currentChildPlanSource(freshTask);
          const sourceTrigger = safeParseJson<{ attemptId?: string }>(trigger.payloadJson, {});
          if (JSON.stringify(initialPlanSource) !== JSON.stringify(freshSource) ||
              (trigger.kind === "worker_result" && (!freshSource || sourceTrigger.attemptId !== freshSource.attemptId))) {
            rejectPayload("stale_child_plan_source", "planning source was replaced or changed");
            return { outcome: "done" as const, needSchedule: false };
          }
          if (!proposal.children) {
            rejectPayload("missing_child_plan", "dispatch_children requires children");
            return { outcome: "done" as const, needSchedule: false };
          }
          try {
            // Nested transaction is a savepoint: never leave a partial graph on failure.
            this.store.transaction(() => this.admitChildPlanTx(freshTask, proposal.children!, proposal.childPlanLimits ?? {}, freshSource, now));
          } catch (err) {
            rejectPayload("invalid_child_plan", err instanceof Error ? err.message : String(err));
            return { outcome: "done" as const, needSchedule: false };
          }
          needSchedule = true;
          break;
        }

        case "dispatch_phase": {
          if (!proposal.nextPhase) {
            rejectPayload(
              "missing_next_phase",
              "dispatch_phase requires nextPhase",
            );
            return { outcome: "done" as const, needSchedule: false };
          }
          const grants=this.capabilityRecords(freshTask.taskId,freshTask.inputVersion);
          if(grants.length && (!this.grantExecutionGates(freshTask) || !this.allGrantPoliciesCurrent(freshTask,grants) ||
              grants.some(g=>g.binding || g.grant.request.phase!==proposal.nextPhase!.phase) ||
              (proposal.nextPhase.authScope && !isDeepStrictEqual(AuthScopeSchema.parse(JSON.parse(freshTask.authScopeJson)),proposal.nextPhase.authScope)) ||
              (proposal.nextPhase.deliverableSpec && !isDeepStrictEqual(DeliverableSpecSchema.parse(JSON.parse(freshTask.deliverableSpecJson)),proposal.nextPhase.deliverableSpec)) ||
              (proposal.nextPhase.requiredResources && !isDeepStrictEqual(safeParseJson(freshTask.requiredResourcesJson,[]),proposal.nextPhase.requiredResources)))){
            rejectPayload("capability_grant_phase_conflict","Grant phase must retain existing scope and deliverable");
            return {outcome:"done" as const,needSchedule:false};
          }
          const ctxObj = safeParseJson<Record<string, unknown>>(
            freshTask.contextJson,
            {},
          );
          const mergedCtx = proposal.nextPhase.contextPatch
            ? preserveReservedChildContext(ctxObj, { ...ctxObj, ...proposal.nextPhase.contextPatch })
            : ctxObj;

          const ownerAuthority = this.needsGoalAuthorityRevision(freshTask.taskId)
            ? this.goalReviewAuthorityBinding(freshTask) : undefined;
          this.store.deleteTaskReworkBinding(freshTask.taskId);
          this.store.updateTask(freshTask.taskId, {
            phase: proposal.nextPhase.phase,
            goal: proposal.nextPhase.goal,
            authScopeJson: !grants.length && proposal.nextPhase.authScope
              ? JSON.stringify(proposal.nextPhase.authScope)
              : freshTask.authScopeJson,
            requiredResourcesJson: !grants.length && proposal.nextPhase.requiredResources
              ? JSON.stringify(proposal.nextPhase.requiredResources)
              : freshTask.requiredResourcesJson,
            deliverableSpecJson: !grants.length && proposal.nextPhase.deliverableSpec
              ? JSON.stringify(proposal.nextPhase.deliverableSpec)
              : freshTask.deliverableSpecJson,
            contextJson: JSON.stringify(mergedCtx),
            approvalGateJson: grants.length ? freshTask.approvalGateJson : null,
            status: "OPEN",
            updatedAt: now,
          });
          const updated = ownerAuthority && this.store.getTask(freshTask.taskId);
          if (updated && ownerAuthority !== this.goalReviewAuthorityBinding(updated)) {
            this.store.goalOwners!.advanceAuthorityRevision(freshTask.taskId);
          }
          needSchedule = true;
          break;
        }

        case "rework": {
          if (!proposal.reworkInstructions) {
            rejectPayload(
              "missing_rework_instructions",
              "rework requires reworkInstructions",
            );
            return { outcome: "done" as const, needSchedule: false };
          }
          const reworkPolicy = this.taskReworkPolicy(freshTask.taskId);
          const priorAttempt =
            reworkPolicy.affinity === "same_worker"
              ? this.resolveTrustedPriorAttemptForReworkTx(
                  freshTask,
                  latestAttempts,
                  isChildReview && reviewSnapshot?.success ? reviewSnapshot.data.attemptId : undefined,
                )
              : undefined;
          if (reworkPolicy.affinity === "same_worker" && !priorAttempt) {
            rejectPayload(
              "missing_prior_attempt",
              "stateful rework requires a Router-confirmed completed prior attempt",
            );
            return { outcome: "done" as const, needSchedule: false };
          }
          this.queueReworkTx(freshTask, proposal.reworkInstructions, proposal.reason, now, {
            strategy: strategyUpdate, prior: priorAttempt, advanceInput: isChildReview,
            ...(isChildReview ? { review: { source: reviewSource, eventId: payload.eventId, snapshot: reviewSnapshot?.data } } : {}),
          });
          needSchedule = true;
          break;
        }

        case "schedule_timer": {
          if (
            !proposal.timer ||
            (!proposal.timer.delayMs && !proposal.timer.fireAt)
          ) {
            rejectPayload(
              "missing_timer_spec",
              "schedule_timer requires delayMs or fireAt",
            );
            return { outcome: "done" as const, needSchedule: false };
          }
          const fireAt =
            proposal.timer.fireAt ??
            new Date(
              this.nowFn().getTime() + proposal.timer.delayMs!,
            ).toISOString();
          const timerKey = observer
            ? `child_observer:${freshTask.taskId}:${freshTask.inputVersion}:${proposal.timer.timerKey ?? trigger.triggerId}`
            : proposal.timer.timerKey ?? `${freshTask.taskId}:${trigger.triggerId}:timer`;
          this.store.upsertTimer({
            timerId: newId("tmr"),
            timerKey,
            taskId: freshTask.taskId,
            fireAt,
            reason: proposal.timer.reason,
            payloadJson: JSON.stringify(observer
              ? { childObserverGuard: initialGuard, payload: proposal.timer.payload ?? {} }
              : proposal.timer.payload ?? {}),
            status: "SCHEDULED",
            createdAt: now,
            updatedAt: now,
          });
          break;
        }

        case "notify": {
          if (!proposal.notification) {
            rejectPayload(
              "missing_notification_spec",
              "notify requires notification",
            );
            return { outcome: "done" as const, needSchedule: false };
          }
          if (isChildReview && proposal.notification.kind && proposal.notification.kind !== "needs_input") {
            rejectPayload("child_review_requires_needs_input", "Child review notifications must request human input");
            return { outcome: "done" as const, needSchedule: false };
          }
          this.insertNotificationTx(
            {
              idempotencyKey: actionKey ?? `dec_notify:${trigger.triggerId}`,
              taskId: freshTask.taskId,
              ...(reviewNoticeKey && reviewSnapshot?.success ? { attemptId: reviewSnapshot.data.attemptId } : {}),
              kind: proposal.notification.kind ?? (isChildReview ? "needs_input" : "result_ready"),
              summary: proposal.notification.summary,
              details: {
                policyName: policy.name,
                triggerId: trigger.triggerId,
                reason: proposal.reason,
                ...(reviewNoticeKey && reviewSnapshot?.success ? {
                  eventId: payload.eventId, childReviewGuard: { source: reviewSource, snapshot: reviewSnapshot.data },
                } : {}),
              },
            },
            now,
          );
          break;
        }

        case "complete_task": {
          this.store.updateTask(freshTask.taskId, {
            status: "COMPLETED",
            updatedAt: now,
          });
          break;
        }
      }

      if (strategyUpdate) this.store.continuation!.putContinuationProgress(freshTask.taskId, strategyUpdate);
      if (continuationCall && proposal.action === "rework") this.store.continuation!.clearContinuationRecovery(freshTask.taskId);
      if (continuationCall && strategyUpdate?.waiting) {
        this.recordContinuationRecovery(freshTask, { kind: "await_verified_progress", reason: "explicit_wait" }, now, trigger.triggerId);
      }
      this.recordDecisionAuditTx(
        {
          actionKey,
          triggerId: trigger.triggerId,
          taskId: freshTask.taskId,
          policyName: policy.name,
          triggerKind: trigger.kind,
          inputVersion: freshTask.inputVersion,
          proposedAction: proposal.action,
          status: "applied",
          reason: proposal.reason,
          payloadJson: JSON.stringify({
            ...proposal,
            ...(isChildReview ? { review: payload, blockers: reviewBlockers } : {}),
            ...(strategyUpdate ? { strategyId: strategyUpdate.selected, progressFingerprint: strategyUpdate.progressFingerprint } : {}),
          }),
          error: null,
        },
        "PROCESSED",
        null,
        now,
      );

      return { outcome: "done" as const, needSchedule };
    });

    if (txOut.outcome === "run_reverify") {
      try {
        const reverifyOut = await this.reverifyAttempt(trigger.taskId, {
          attemptId: txOut.attemptId,
          expectedInputVersion: txOut.expectedInputVersion,
        });
        const finishNow = this.nowIso();
        this.store.transaction(() => {
          const freshTask = this.store.getTask(trigger.taskId);
          const dup = actionKey
            ? this.store.getDecisionByActionKey(actionKey)
            : undefined;
          const status = dup
            ? "duplicate"
            : reverifyOut.decision.status === "stale"
              ? "stale"
              : "applied";
          this.recordDecisionAuditTx(
            {
              actionKey: status === "applied" ? actionKey : null,
              triggerId: trigger.triggerId,
              taskId: trigger.taskId,
              policyName: policy.name,
              triggerKind: trigger.kind,
              inputVersion:
                freshTask?.inputVersion ?? initialTask.inputVersion,
              proposedAction: proposal.action,
              status,
              reason:
                status === "stale"
                  ? reverifyOut.decision.summary
                  : proposal.reason,
              payloadJson: JSON.stringify({
                ...proposal,
                reverifyDecision: reverifyOut.decision.status,
              }),
              error: null,
            },
            "PROCESSED",
            null,
            finishNow,
          );
        });
      } catch (err) {
        const errNow = this.nowIso();
        const errMsg = err instanceof Error ? err.message : String(err);
        this.store.transaction(() => {
          const freshTask = this.store.getTask(trigger.taskId);
          this.recordDecisionAuditTx(
            {
              actionKey: null,
              triggerId: trigger.triggerId,
              taskId: trigger.taskId,
              policyName: policy.name,
              triggerKind: trigger.kind,
              inputVersion:
                freshTask?.inputVersion ?? initialTask.inputVersion,
              proposedAction: proposal.action,
              status: "failed",
              reason: "reverify_failed",
              payloadJson: JSON.stringify(proposal),
              error: errMsg,
            },
            "FAILED",
            errMsg,
            errNow,
          );
        });
      }
      return;
    }

    if (txOut.needSchedule) {
      this.schedulePendingTasks();
      await this.drainPlanningTriggers();
      this.schedulePendingTasks();
    }
  }

  // ── Shared Monetary Budget & Metered Settlement (Opt-In) ──────────────────

  private monetaryRootTaskId(taskId: string): string {
    return this.childSlotChain(taskId).at(-1)?.parentTaskId ?? taskId;
  }

  private hasMonetaryBudget(rootTaskId: string): boolean {
    return !!this.store.monetaryBudget?.getLatestAuthorization(rootTaskId);
  }

  private resolveTrustedContinuationExecutorPrincipal(executorName: string): TrustedGoalPrincipal | undefined {
    const exec = this.plugins.getContinuationExecutor(executorName);
    return exec ? this.plugins.getTrustedOwnerPrincipal(exec) : undefined;
  }

  private assertMonetaryBudgetOperator(
    actorId: string,
    rootTaskId?: string,
    pinnedAuth?: MonetaryAuthorizationRecord,
  ): void {
    if (!this.store.monetaryBudget || !this.monetaryBudgetOperator || actorId !== this.monetaryBudgetOperator) {
      throw new RouterAuthError("monetary budget operator unavailable");
    }
    if (pinnedAuth && actorId === pinnedAuth.meteringPrincipalId) {
      throw new RouterAuthError("monetary budget operator must be distinct from pinned monetary metering principal");
    }
    if (!rootTaskId) return;
    const auth = this.store.monetaryBudget.getLatestAuthorization(rootTaskId);
    if (auth && actorId === auth.meteringPrincipalId) {
      throw new RouterAuthError("monetary budget operator must be distinct from monetary metering principal");
    }
    const rootTask = this.store.getTask(rootTaskId);
    const plugin = rootTask ? this.plugins.getWorkPlugin(rootTask.pluginName) : undefined;
    const verifierPrincipal = plugin ? this.plugins.getTrustedVerifierPrincipal(plugin) : undefined;
    const contConfig = this.continuationConfig(rootTaskId);
    const contExecPrincipal = contConfig
      ? this.resolveTrustedContinuationExecutorPrincipal(contConfig.policy.executor)
      : undefined;
    const ownerBinding = this.store.goalOwners?.getBinding(rootTaskId);
    const distinctPrincipals = [
      verifierPrincipal?.principalId,
      contExecPrincipal?.principalId,
      ownerBinding?.principalId,
      ownerBinding?.arbitration?.principalId,
      ownerBinding?.parentDecision?.principalId,
      ownerBinding?.rootDecisionNotice?.principalId,
      ownerBinding?.parentNativeReview?.principalId,
    ].filter((id): id is string => typeof id === "string");
    if (distinctPrincipals.includes(actorId)) {
      throw new RouterAuthError("monetary budget operator must be distinct from verifier, continuation executor, and goal-owner principals");
    }
  }

  private monetaryRoleSeparationViolation(
    rootTaskId: string,
    auth: Pick<MonetaryAuthorizationRecord, "principalId" | "meteringPrincipalId">,
  ): string | null {
    if (this.allowedWorkers.has(auth.principalId)) {
      return "monetary budget principal cannot be an allowed worker";
    }
    if (this.allowedWorkers.has(auth.meteringPrincipalId)) {
      return "monetary metering principal cannot be an allowed worker";
    }
    if (this.monetaryBudgetOperator && auth.meteringPrincipalId === this.monetaryBudgetOperator) {
      return "monetary metering principal must be distinct from monetary budget operator";
    }
    const rootTask = this.store.getTask(rootTaskId);
    const plugin = rootTask ? this.plugins.getWorkPlugin(rootTask.pluginName) : undefined;
    const verifierPrincipal = plugin ? this.plugins.getTrustedVerifierPrincipal(plugin) : undefined;
    if (!rootTask || !plugin || !verifierPrincipal) {
      return "trusted verifier principal unavailable for monetary role separation check";
    }
    const contConfig = this.continuationConfig(rootTaskId);
    if (contConfig) {
      const execPrincipal = this.resolveTrustedContinuationExecutorPrincipal(contConfig.policy.executor);
      if (!execPrincipal) {
        return "trusted continuation executor principal unavailable for monetary role separation check";
      }
      if (this.allowedWorkers.has(execPrincipal.principalId)) {
        return "continuation executor principal cannot be an allowed worker";
      }
      if (execPrincipal.principalId === auth.meteringPrincipalId) {
        return "monetary metering principal must be distinct from continuation executor principal";
      }
      if (this.monetaryBudgetOperator && execPrincipal.principalId === this.monetaryBudgetOperator) {
        return "monetary budget operator must be distinct from continuation executor principal";
      }
    }
    const ownerBinding = this.store.goalOwners?.getBinding(rootTaskId);
    const distinctPrincipals = [
      verifierPrincipal.principalId,
      ownerBinding?.principalId,
      ownerBinding?.arbitration?.principalId,
      ownerBinding?.parentDecision?.principalId,
      ownerBinding?.rootDecisionNotice?.principalId,
      ownerBinding?.parentNativeReview?.principalId,
    ].filter((id): id is string => typeof id === "string");
    if (distinctPrincipals.includes(auth.meteringPrincipalId)) {
      return "monetary metering principal must be distinct from verifier and goal-owner principals";
    }
    if (this.monetaryBudgetOperator && distinctPrincipals.includes(this.monetaryBudgetOperator)) {
      return "monetary budget operator must be distinct from verifier and goal-owner principals";
    }
    return null;
  }

  private assertDistinctMonetaryMeterPrincipal(
    rootTaskId: string,
    pluginName: string,
    meterPrincipalId: string,
    ErrorCtor: new (msg: string) => Error = Error,
    continuationExecutorName?: string,
  ): void {
    if (this.allowedWorkers.has(meterPrincipalId)) {
      throw new ErrorCtor("monetary metering principal cannot be an allowed worker");
    }
    if (this.monetaryBudgetOperator && meterPrincipalId === this.monetaryBudgetOperator) {
      throw new ErrorCtor("monetary metering principal must be distinct from monetary budget operator");
    }
    const plugin = this.plugins.getWorkPlugin(pluginName);
    const verifierPrincipal = plugin ? this.plugins.getTrustedVerifierPrincipal(plugin) : undefined;
    if (!plugin || !verifierPrincipal) {
      throw new ErrorCtor("trusted verifier principal required for monetary role separation");
    }
    const execName = continuationExecutorName ?? this.continuationConfig(rootTaskId)?.policy.executor;
    if (execName) {
      const execPrincipal = this.resolveTrustedContinuationExecutorPrincipal(execName);
      if (!execPrincipal) {
        throw new ErrorCtor("trusted continuation executor principal required for monetary role separation");
      }
      if (this.allowedWorkers.has(execPrincipal.principalId)) {
        throw new ErrorCtor("continuation executor principal cannot be an allowed worker");
      }
      if (execPrincipal.principalId === meterPrincipalId) {
        throw new ErrorCtor("monetary metering principal must be distinct from continuation executor principal");
      }
      if (this.monetaryBudgetOperator && execPrincipal.principalId === this.monetaryBudgetOperator) {
        throw new ErrorCtor("monetary budget operator must be distinct from continuation executor principal");
      }
    }
    const ownerBinding = this.store.goalOwners?.getBinding(rootTaskId);
    const distinctPrincipals = [
      verifierPrincipal.principalId,
      ownerBinding?.principalId,
      ownerBinding?.arbitration?.principalId,
      ownerBinding?.parentDecision?.principalId,
      ownerBinding?.rootDecisionNotice?.principalId,
      ownerBinding?.parentNativeReview?.principalId,
    ].filter((id): id is string => typeof id === "string");
    if (distinctPrincipals.includes(meterPrincipalId)) {
      throw new ErrorCtor("monetary metering principal must be distinct from verifier and goal-owner principals");
    }
    if (this.monetaryBudgetOperator && distinctPrincipals.includes(this.monetaryBudgetOperator)) {
      throw new ErrorCtor("monetary budget operator must be distinct from verifier and goal-owner principals");
    }
  }

  private monetaryNow(rootTaskId: string, observe = true): number {
    const monoMs = this.continuationMonotonicNow();
    const projected = this.continuationClockBase.wallMs + Math.max(0, monoMs - this.continuationClockBase.monoMs);
    const wallMs = this.nowFn().getTime();
    const store = this.store.monetaryBudget;
    const savedMs = store ? store.getClock(rootTaskId) : 0;
    const current = Math.max(projected, wallMs, savedMs);
    if (current > projected) this.continuationClockBase = { wallMs: current, monoMs };
    return store && observe ? store.observeClock(rootTaskId, current) : current;
  }

  private monetaryReservationPacket(attempt: AttemptRecord | undefined): TaskPacketMonetaryReservation | undefined {
    return safeParseJson<TaskPacket | null>(attempt?.packetJson, null)?.monetaryReservation;
  }

  private monetaryEnvelopeBlockers(
    rootTaskId: string,
    auth: MonetaryAuthorizationRecord,
    nowMs: number,
  ): string[] {
    const blockers: string[] = [];
    const store = this.store.monetaryBudget;
    if (!store) return ["monetary_store_unavailable"];
    if (auth.status === "revoked") {
      blockers.push("monetary_authorization_revoked");
    } else if (auth.status === "superseded") {
      blockers.push("monetary_authorization_stale");
    }
    const rootTask = this.store.getTask(rootTaskId);
    if (!rootTask) {
      blockers.push("monetary_authorization_stale");
    } else {
      const deliverable = safeParseJson(rootTask.deliverableSpecJson, {});
      const scope = AuthScopeSchema.safeParse(safeParseJson(rootTask.authScopeJson, null));
      if (
        !scope.success ||
        monetaryGoalDigest(rootTask.title, rootTask.goal, deliverable) !== auth.goalDigest ||
        monetaryScopeDigest(scope.data) !== auth.scopeDigest
      ) {
        blockers.push("monetary_authorization_stale");
      }
    }
    const meter = this.plugins.getTrustedMonetaryMeteringAdapter(auth.meteringAdapter);
    if (
      !meter ||
      meter.principal.principalId !== auth.meteringPrincipalId ||
      meter.principal.revision !== auth.meteringRevision
    ) {
      blockers.push("monetary_meter_missing");
    }
    if (this.monetaryRoleSeparationViolation(rootTaskId, auth)) {
      blockers.push("monetary_role_separation_violated");
    }
    if (nowMs >= Date.parse(auth.expiresAt)) {
      blockers.push("monetary_authorization_expired");
    }
    if (store.listConflicts(rootTaskId).some((c) => !c.resolved)) {
      blockers.push("monetary_conflict_unresolved");
    }
    return blockers;
  }

  private monetaryUnblockedHeadroom(reservations: readonly MonetaryReservationRecord[], capAmount: number): number {
    let actual = 0;
    let outstanding = 0;
    for (const r of reservations) {
      if (r.status === "settled") actual += r.actualAmount ?? 0;
      else if (r.status === "reserved" || r.status === "reconcile_pending") outstanding += r.reservedAmount;
    }
    return Math.max(0, capAmount - actual - outstanding);
  }

  private buildMonetaryBudgetSummaryTx(rootTaskId: string, observeClock = true): MonetaryBudgetSummary | undefined {
    const store = this.store.monetaryBudget;
    if (!store) return undefined;
    const auth = store.getLatestAuthorization(rootTaskId);
    if (!auth) return undefined;
    const nowMs = this.monetaryNow(rootTaskId, observeClock);
    const blockers = this.monetaryEnvelopeBlockers(rootTaskId, auth, nowMs);
    const reservations = store.listReservations(rootTaskId);
    const conflicts = store.listConflicts(rootTaskId);
    return computeMonetaryBudgetSummary(auth, reservations, conflicts, blockers, new Date(nowMs).toISOString());
  }

  describeTaskMonetaryBudget(taskId: string): { monetaryBudget?: MonetaryBudgetSummary } {
    const store = this.store.monetaryBudget;
    if (!store) return {};
    const rootTaskId = this.monetaryRootTaskId(taskId);
    const auth = store.getLatestAuthorization(rootTaskId);
    if (!auth) return {};
    const summary = store.transaction(() => {
      this.syncMonetaryReservationStatesTx(rootTaskId, this.nowIso());
      return this.buildMonetaryBudgetSummaryTx(rootTaskId, true);
    });
    return summary ? { monetaryBudget: summary } : {};
  }

  private childMonetaryMaxSpend(slot: ChildSlotRecord): { costUnit: string; maxAmount: number } | undefined {
    const plan = this.store.getChildPlan(slot.parentTaskId, slot.parentInputVersion);
    return safeParseJson<NormalizedChildTaskSpec[]>(plan?.specJson, [])
      .find((child) => child.key === slot.childKey)?.monetaryMaxSpend;
  }

  private requiredAttemptMonetarySpend(
    task: TaskRecord,
    auth: MonetaryAuthorizationRecord,
    strategyOverride?: string,
  ): { costUnit: string; maxAmount: number } | undefined {
    const slot = this.store.getChildSlot(task.taskId);
    if (slot) {
      const childMax = this.childMonetaryMaxSpend(slot);
      if (childMax) return childMax;
    }
    const strategyMax = parseStrategyMaxSpend(auth.strategyMaxSpendJson);
    const strategyId = strategyOverride ?? this.store.continuation?.getContinuationProgress(task.taskId)?.selected ??
      this.continuationConfig(task.taskId)?.policy.strategy?.initial;
    if (strategyMax && strategyId && strategyMax[strategyId] !== undefined) {
      return { costUnit: auth.costUnit, maxAmount: strategyMax[strategyId] };
    }
    if (auth.defaultAttemptMaxSpend !== null) {
      return { costUnit: auth.costUnit, maxAmount: auth.defaultAttemptMaxSpend };
    }
    return undefined;
  }

  private strategyMonetaryBlockerTx(task: TaskRecord, strategyId?: string): string | undefined {
    const store = this.store.monetaryBudget;
    if (!store) return undefined;
    const rootTaskId = this.monetaryRootTaskId(task.taskId);
    const auth = store.getLatestAuthorization(rootTaskId);
    if (!auth) return undefined;
    const nowMs = this.monetaryNow(rootTaskId, true);
    const blockers = this.monetaryEnvelopeBlockers(rootTaskId, auth, nowMs);
    if (blockers.length > 0) return blockers[0];
    const req = this.requiredAttemptMonetarySpend(task, auth, strategyId);
    if (!req) return "monetary_max_spend_required";
    if (req.costUnit !== auth.costUnit) return "monetary_currency_mismatch";
    const headroom = this.monetaryUnblockedHeadroom(store.listReservations(rootTaskId), auth.capAmount);
    return headroom >= req.maxAmount ? undefined : "monetary_budget_exhausted";
  }

  private continuationMonetaryBlocker(task: TaskRecord, nowMs: number): string | undefined {
    const store = this.store.monetaryBudget;
    if (!store) return undefined;
    const rootTaskId = this.monetaryRootTaskId(task.taskId);
    const auth = store.getLatestAuthorization(rootTaskId);
    if (!auth) return undefined;
    const effectiveNow = Math.max(nowMs, this.monetaryNow(rootTaskId, true));
    const blockers = this.monetaryEnvelopeBlockers(rootTaskId, auth, effectiveNow);
    if (blockers.length > 0) return blockers[0];
    if (auth.continuationCallMaxSpend === null) return "monetary_budget_exhausted";
    const headroom = this.monetaryUnblockedHeadroom(store.listReservations(rootTaskId), auth.capAmount);
    return headroom >= auth.continuationCallMaxSpend ? undefined : "monetary_budget_exhausted";
  }

  private reserveMonetaryContinuationCallTx(
    rootTaskId: string,
    taskId: string,
    operationKind: MonetaryOperationKind,
    triggerId: string,
    inputVersion: number,
    now: string,
  ): { blocked?: string; view?: ContinuationMonetaryBudgetView; record?: MonetaryReservationRecord } {
    const store = this.store.monetaryBudget;
    if (!store) return {};
    const auth = store.getLatestAuthorization(rootTaskId);
    if (!auth) return {};
    const nowMs = this.monetaryNow(rootTaskId, true);
    const blockers = this.monetaryEnvelopeBlockers(rootTaskId, auth, nowMs);
    if (blockers.length > 0) return { blocked: blockers[0] };
    if (auth.continuationCallMaxSpend === null) return { blocked: "monetary_budget_exhausted" };
    const existing = store.getReservationByOperation(rootTaskId, operationKind, triggerId);
    if (existing) return { blocked: "monetary_reservation_exists" };
    const reservations = store.listReservations(rootTaskId);
    const headroom = this.monetaryUnblockedHeadroom(reservations, auth.capAmount);
    if (headroom < auth.continuationCallMaxSpend) return { blocked: "monetary_budget_exhausted" };
    const reservationId = newId("mres");
    const record: MonetaryReservationRecord = {
      reservationId,
      rootTaskId,
      taskId,
      operationKind,
      operationId: triggerId,
      requestSha256: monetarySha256({ operationKind, operationId: triggerId, inputVersion, maxAmount: auth.continuationCallMaxSpend }),
      inputVersion,
      authorizationId: auth.authorizationId,
      authorizationVersion: auth.version,
      costUnit: auth.costUnit,
      reservedAmount: auth.continuationCallMaxSpend,
      status: "reserved",
      exposed: true,
      reservedAt: now,
      expiresAt: auth.expiresAt,
      actualAmount: null,
      overrunAmount: null,
      providerReceiptId: null,
      receiptSha256: null,
      meteredAt: null,
      settledAt: null,
      provisionalAmount: null,
      provisionalReceiptId: null,
      provisionalMeteredAt: null,
      lateAfterExpiry: false,
      lateAfterRevocation: false,
      pendingReason: null,
      updatedAt: now,
    };
    store.insertReservation(record);
    const nextReservations = [...reservations, record];
    const summary = computeMonetaryBudgetSummary(auth, nextReservations, store.listConflicts(rootTaskId), [], now);
    const view: ContinuationMonetaryBudgetView = Object.freeze({
      authorizationId: auth.authorizationId,
      authorizationVersion: auth.version,
      costUnit: auth.costUnit,
      capAmount: auth.capAmount,
      actualAmount: summary.actualAmount,
      outstandingAmount: summary.outstandingAmount,
      availableAmount: summary.availableAmount,
      expiresAt: auth.expiresAt,
      blockers: Object.freeze([...summary.blockers]),
      ...(summary.defaultAttemptMaxSpend !== undefined ? { defaultAttemptMaxSpend: summary.defaultAttemptMaxSpend } : {}),
      ...(summary.continuationCallMaxSpend !== undefined ? { continuationCallMaxSpend: summary.continuationCallMaxSpend } : {}),
      ...(summary.strategyMaxSpend !== undefined ? { strategyMaxSpend: Object.freeze({ ...summary.strategyMaxSpend }) } : {}),
      reservation: Object.freeze({
        reservationId,
        operationId: triggerId,
        maxAmount: record.reservedAmount,
      }),
    });
    return { view, record };
  }

  private prepareAttemptMonetaryReservationTx(
    task: TaskRecord,
    attemptId: string,
    now: string,
  ): { blocked?: boolean; packet?: TaskPacketMonetaryReservation; record?: MonetaryReservationRecord } {
    const store = this.store.monetaryBudget;
    if (!store) return {};
    const rootTaskId = this.monetaryRootTaskId(task.taskId);
    const auth = store.getLatestAuthorization(rootTaskId);
    if (!auth) return {};
    const nowMs = this.monetaryNow(rootTaskId, true);
    if (this.monetaryEnvelopeBlockers(rootTaskId, auth, nowMs).length > 0) return { blocked: true };
    const required = this.requiredAttemptMonetarySpend(task, auth);
    if (!required || required.costUnit !== auth.costUnit) return { blocked: true };
    const headroom = this.monetaryUnblockedHeadroom(store.listReservations(rootTaskId), auth.capAmount);
    if (headroom < required.maxAmount) return { blocked: true };
    const reservationId = newId("mres");
    const record: MonetaryReservationRecord = {
      reservationId,
      rootTaskId,
      taskId: task.taskId,
      operationKind: "worker_attempt",
      operationId: attemptId,
      requestSha256: monetarySha256({
        operationKind: "worker_attempt",
        operationId: attemptId,
        taskId: task.taskId,
        inputVersion: task.inputVersion,
        costUnit: required.costUnit,
        maxAmount: required.maxAmount,
      }),
      inputVersion: task.inputVersion,
      authorizationId: auth.authorizationId,
      authorizationVersion: auth.version,
      costUnit: auth.costUnit,
      reservedAmount: required.maxAmount,
      status: "reserved",
      exposed: false,
      reservedAt: now,
      expiresAt: auth.expiresAt,
      actualAmount: null,
      overrunAmount: null,
      providerReceiptId: null,
      receiptSha256: null,
      meteredAt: null,
      settledAt: null,
      provisionalAmount: null,
      provisionalReceiptId: null,
      provisionalMeteredAt: null,
      lateAfterExpiry: false,
      lateAfterRevocation: false,
      pendingReason: null,
      updatedAt: now,
    };
    const packet: TaskPacketMonetaryReservation = {
      reservationId,
      rootTaskId,
      taskId: task.taskId,
      operationId: attemptId,
      inputVersion: task.inputVersion,
      authorizationId: auth.authorizationId,
      authorizationVersion: auth.version,
      costUnit: auth.costUnit,
      maxAmount: required.maxAmount,
      expiresAt: auth.expiresAt,
    };
    return { packet, record };
  }

  private monetaryReservationDeliveryCurrent(
    taskId: string,
    attempt: AttemptRecord,
    packet: TaskPacket,
  ): boolean {
    const store = this.store.monetaryBudget;
    const pktRes = packet.monetaryReservation;
    if (!store || !pktRes) return false;
    const res = store.getReservation(pktRes.reservationId);
    if (
      !res ||
      res.status !== "reserved" ||
      res.operationKind !== "worker_attempt" ||
      res.operationId !== attempt.attemptId ||
      res.taskId !== taskId ||
      res.inputVersion !== packet.inputVersion ||
      res.costUnit !== pktRes.costUnit ||
      res.reservedAmount !== pktRes.maxAmount ||
      res.authorizationId !== pktRes.authorizationId ||
      res.authorizationVersion !== pktRes.authorizationVersion
    ) {
      return false;
    }
    const auth = store.getLatestAuthorization(res.rootTaskId);
    if (!auth || auth.version !== res.authorizationVersion || auth.authorizationId !== res.authorizationId) {
      return false;
    }
    const nowMs = this.monetaryNow(res.rootTaskId, true);
    return this.monetaryEnvelopeBlockers(res.rootTaskId, auth, nowMs).length === 0;
  }

  private syncMonetaryReservationStatesTx(rootTaskId?: string, now = this.nowIso()): void {
    const store = this.store.monetaryBudget;
    if (!store) return;
    const roots = rootTaskId
      ? [rootTaskId]
      : [...new Set(this.store.listTasks().map((t) => this.monetaryRootTaskId(t.taskId)))];
    for (const root of roots) {
      const auth = store.getLatestAuthorization(root);
      if (!auth) continue;
      for (const res of store.listReservations(root)) {
        if (res.status !== "reserved") continue;
        if (res.operationKind === "worker_attempt") {
          const att = this.store.getAttempt(res.operationId);
          if (!att) continue;
          if (att.status === "CANCELLED" && !res.exposed && this.store.getChildDispatchExposure(att.attemptId) === false) {
            store.markReservationCancelledUnexposed(res.reservationId, att.error ?? "attempt_cancelled_unexposed", now);
          } else if (
            att.status === "COMPLETED" ||
            att.status === "FAILED" ||
            att.status === "CANCELLED" ||
            att.status === "UNKNOWN" ||
            att.status === "NEEDS_RECONCILE"
          ) {
            store.markReservationReconcilePending(res.reservationId, `attempt_${att.status.toLowerCase()}`, now);
          }
        } else if (res.operationKind === "continuation_call" && this.store.continuation) {
          const call = this.store.continuation.getContinuationCall(res.operationId);
          if (call && (call.state === "returned" || call.state === "rejected" || call.state === "reconcile_pending")) {
            store.markReservationReconcilePending(res.reservationId, `continuation_${call.state}`, now);
          }
        }
      }
    }
  }

  private retireInvalidMonetaryReservationsTx(now: string): void {
    const store = this.store.monetaryBudget;
    if (!store) return;
    for (const att of this.store.listAttemptsByStatuses(["DISPATCHING"])) {
      const pktRes = this.monetaryReservationPacket(att);
      if (!pktRes) continue;
      if (this.store.getChildDispatchExposure(att.attemptId) !== false) continue;
      const task = this.store.getTask(att.taskId);
      if (!task || task.activeAttemptId !== att.attemptId) continue;
      const res = store.getReservation(pktRes.reservationId);
      const auth = res && store.getLatestAuthorization(res.rootTaskId);
      const nowMs = res ? this.monetaryNow(res.rootTaskId, true) : this.nowFn().getTime();
      const blockers = res && auth ? this.monetaryEnvelopeBlockers(res.rootTaskId, auth, nowMs) : ["monetary_authorization_stale"];
      const invalid =
        !res ||
        !auth ||
        res.status !== "reserved" ||
        auth.version !== res.authorizationVersion ||
        auth.authorizationId !== res.authorizationId ||
        blockers.length > 0;
      if (!invalid) continue;
      const reason = blockers[0] ?? "monetary_authorization_stale";
      store.markReservationCancelledUnexposed(res?.reservationId ?? pktRes.reservationId, reason, now);
      this.store.updateAttempt(att.attemptId, { status: "CANCELLED", error: reason, updatedAt: now });
      for (const message of this.store.listPendingOutboundMessages(att.workerId)) {
        if (message.msgType === "attempt.assign" && message.attemptId === att.attemptId) {
          this.store.updateMessageDelivery(message.messageId, "rejected", reason, now);
        }
      }
      this.store.updateTask(task.taskId, { status: "OPEN", activeAttemptId: null, updatedAt: now });
    }
  }

  private requireMonetaryBudgetStore() {
    if (!this.store.monetaryBudget) {
      throw new RouterConflictError("monetary budget store unavailable");
    }
    return this.store.monetaryBudget;
  }

  getMonetaryBudgetDetails(rootTaskId: string) {
    const store = this.requireMonetaryBudgetStore();
    return store.transaction(() => {
      this.syncMonetaryReservationStatesTx(rootTaskId, this.nowIso());
      const auth = store.getLatestAuthorization(rootTaskId);
      if (!auth) throw new RouterNotFoundError(`monetary budget not found for task '${rootTaskId}'`);
      const summary = this.buildMonetaryBudgetSummaryTx(rootTaskId, true)!;
      return {
        summary,
        authorizations: store.listAuthorizations(rootTaskId).map(toMonetaryAuthorizationView),
        reservations: store.listReservations(rootTaskId).map(toMonetaryReservationReceipt),
        conflicts: store.listConflicts(rootTaskId).map(toMonetaryConflictSummary),
      };
    });
  }

  getMonetaryReservationOutcome(rootTaskId: string, reservationId: string) {
    const store = this.requireMonetaryBudgetStore();
    return store.transaction(() => {
      this.syncMonetaryReservationStatesTx(rootTaskId, this.nowIso());
      const res = store.getReservation(reservationId);
      if (!res || res.rootTaskId !== rootTaskId) {
        throw new RouterNotFoundError(`monetary reservation '${reservationId}' not found`);
      }
      return {
        reservation: toMonetaryReservationReceipt(res),
        summary: this.buildMonetaryBudgetSummaryTx(rootTaskId, true),
      };
    });
  }

  reviseMonetaryAuthorization(
    rootTaskId: string,
    rawReq: MonetaryAuthorizationReviseRequest,
    actorId: string,
  ) {
    this.assertMonetaryBudgetOperator(actorId, rootTaskId);
    const req = MonetaryAuthorizationReviseRequestSchema.parse(rawReq);
    const store = this.requireMonetaryBudgetStore();
    const requestSha256 = monetarySha256(req);
    const now = this.nowIso();

    const result = store.transaction(() => {
      const priorIdem = store.getAuthorizationByIdempotencyKey(rootTaskId, req.idempotencyKey);
      if (priorIdem) {
        if (priorIdem.requestSha256 !== requestSha256) {
          throw new RouterConflictError("monetary authorization idempotencyKey reused with different request");
        }
        return {
          idempotent: true,
          authorization: toMonetaryAuthorizationView(priorIdem),
          summary: this.buildMonetaryBudgetSummaryTx(rootTaskId, true)!,
        };
      }
      const rootTask = this.store.getTask(rootTaskId);
      if (!rootTask) throw new RouterNotFoundError(`task '${rootTaskId}' not found`);
      if (rootTask.status === "COMPLETED" || rootTask.status === "CANCELLED") {
        throw new RouterConflictError(`cannot revise monetary authorization for terminal task '${rootTaskId}'`);
      }
      const latest = store.getLatestAuthorization(rootTaskId);
      if (!latest) throw new RouterNotFoundError(`monetary budget not found for task '${rootTaskId}'`);
      if (latest.version !== req.expectedVersion) {
        throw new RouterConflictError(
          `monetary authorization version conflict: expected ${req.expectedVersion}, current ${latest.version}`,
        );
      }
      if (latest.status === "revoked") {
        throw new RouterConflictError("cannot revise a revoked monetary authorization");
      }
      if (req.costUnit !== latest.costUnit) {
        throw new RouterConflictError("monetary_currency_mismatch: cannot change costUnit across revisions");
      }
      if (this.allowedWorkers.has(req.principalId)) {
        throw new RouterConflictError("monetary budget principal cannot be an allowed worker");
      }
      const meter = this.plugins.getTrustedMonetaryMeteringAdapter(req.meteringAdapter);
      if (!meter || meter.principal.principalId !== req.meteringPrincipalId) {
        throw new RouterConflictError("monetary_meter_missing: trusted metering adapter unavailable");
      }
      this.assertDistinctMonetaryMeterPrincipal(
        rootTaskId,
        rootTask.pluginName,
        meter.principal.principalId,
        RouterConflictError,
      );
      if (this.continuationConfig(rootTaskId) && req.continuationCallMaxSpend === undefined) {
        throw new RouterConflictError("monetary budget requires continuationCallMaxSpend when continuation is enabled");
      }
      if (req.strategyMaxSpend !== undefined) {
        const allowedStrategies = this.continuationConfig(rootTaskId)?.policy.strategy?.allowed;
        if (!allowedStrategies) {
          throw new RouterConflictError("strategyMaxSpend requires continuation.strategy to be configured");
        }
        for (const strategyId of Object.keys(req.strategyMaxSpend)) {
          if (!allowedStrategies.includes(strategyId)) {
            throw new RouterConflictError(`strategyMaxSpend references unknown strategy '${strategyId}'`);
          }
        }
      }
      const deliverable = safeParseJson(rootTask.deliverableSpecJson, {});
      const scope = AuthScopeSchema.parse(safeParseJson(rootTask.authScopeJson, null));
      const goalDigest = monetaryGoalDigest(rootTask.title, rootTask.goal, deliverable);
      const scopeDigest = monetaryScopeDigest(scope);
      if (goalDigest !== latest.goalDigest || scopeDigest !== latest.scopeDigest) {
        throw new RouterConflictError("monetary_authorization_stale: frozen goal or scope has drifted");
      }

      store.markAuthorizationSuperseded(rootTaskId, latest.version);
      const next: MonetaryAuthorizationRecord = {
        rootTaskId,
        version: latest.version + 1,
        authorizationId: req.authorizationId,
        idempotencyKey: req.idempotencyKey,
        requestSha256,
        principalId: req.principalId,
        costUnit: req.costUnit,
        capAmount: req.capAmount,
        expiresAt: req.expiresAt,
        meteringAdapter: req.meteringAdapter,
        meteringPrincipalId: req.meteringPrincipalId,
        meteringRevision: meter.principal.revision,
        defaultAttemptMaxSpend: req.defaultAttemptMaxSpend ?? null,
        continuationCallMaxSpend: req.continuationCallMaxSpend ?? null,
        strategyMaxSpendJson: req.strategyMaxSpend ? JSON.stringify(req.strategyMaxSpend) : null,
        status: "active",
        goalDigest,
        scopeDigest,
        issuedAt: now,
        issuedBy: actorId,
        reason: req.reason,
        revokedAt: null,
        revokedBy: null,
        revokeReason: null,
        revokeDecisionRef: null,
        revokeIdempotencyKey: null,
        revokeRequestSha256: null,
      };
      store.insertAuthorization(next);
      this.monetaryNow(rootTaskId, true);
      return {
        idempotent: false,
        authorization: toMonetaryAuthorizationView(next),
        summary: this.buildMonetaryBudgetSummaryTx(rootTaskId, true)!,
      };
    });

    if (!result.idempotent) {
      this.schedulePendingTasks();
    }
    return result;
  }

  revokeMonetaryAuthorization(
    rootTaskId: string,
    rawReq: MonetaryAuthorizationRevokeRequest,
    actorId: string,
  ) {
    this.assertMonetaryBudgetOperator(actorId, rootTaskId);
    const req = MonetaryAuthorizationRevokeRequestSchema.parse(rawReq);
    const store = this.requireMonetaryBudgetStore();
    const requestSha256 = monetarySha256(req);
    const now = this.nowIso();

    return store.transaction(() => {
      const priorRevoke = store.getRevocationByIdempotencyKey(rootTaskId, req.idempotencyKey);
      if (priorRevoke) {
        if (priorRevoke.revokeRequestSha256 !== requestSha256) {
          throw new RouterConflictError("monetary revocation idempotencyKey reused with different request");
        }
        return {
          idempotent: true,
          authorization: toMonetaryAuthorizationView(priorRevoke),
          summary: this.buildMonetaryBudgetSummaryTx(rootTaskId, true)!,
        };
      }
      const latest = store.getLatestAuthorization(rootTaskId);
      if (!latest) throw new RouterNotFoundError(`monetary budget not found for task '${rootTaskId}'`);
      if (latest.version !== req.expectedVersion) {
        throw new RouterConflictError(
          `monetary authorization version conflict: expected ${req.expectedVersion}, current ${latest.version}`,
        );
      }
      if (latest.status === "revoked") {
        throw new RouterConflictError("monetary authorization already revoked");
      }
      store.revokeAuthorization(rootTaskId, latest.version, {
        revokedAt: now,
        revokedBy: actorId,
        revokeReason: req.reason,
        revokeDecisionRef: req.decisionRef,
        revokeIdempotencyKey: req.idempotencyKey,
        revokeRequestSha256: requestSha256,
      });
      this.retireInvalidMonetaryReservationsTx(now);
      const updated = store.getAuthorizationVersion(rootTaskId, latest.version)!;
      return {
        idempotent: false,
        authorization: toMonetaryAuthorizationView(updated),
        summary: this.buildMonetaryBudgetSummaryTx(rootTaskId, true)!,
      };
    });
  }

  private finalizeMonetarySettlementTx(
    rootTaskId: string,
    reservationId: string,
    verification: MonetaryUsageVerificationResult,
    requestCostUnit: string | undefined,
    now: string,
  ): {
    outcome: "settled" | "settled_overrun" | "duplicate" | "provisional" | "indeterminate" | "conflict";
    reservation: ReturnType<typeof toMonetaryReservationReceipt>;
    summary: MonetaryBudgetSummary;
    conflict?: ReturnType<typeof toMonetaryConflictSummary>;
    schedule: boolean;
  } {
    const store = this.requireMonetaryBudgetStore();
    const res = store.getReservation(reservationId);
    if (!res || res.rootTaskId !== rootTaskId) {
      throw new RouterNotFoundError(`monetary reservation '${reservationId}' not found`);
    }
    const auth = store.getAuthorizationVersion(rootTaskId, res.authorizationVersion);
    if (!auth || auth.authorizationId !== res.authorizationId || auth.costUnit !== res.costUnit) {
      throw new RouterConflictError("monetary_authorization_missing: pinned historical authorization unavailable");
    }
    const latestAuth = store.getLatestAuthorization(rootTaskId);
    const nowMs = this.monetaryNow(rootTaskId, true);

    const recordConflict = (
      kind: MonetaryConflictRecord["kind"],
      detail: string,
      providerReceiptId: string | null,
      receiptSha256: string | null,
      incoming?: { actualAmount: number; costUnit: string; meteredAt: string },
    ) => {
      const existing = store.listConflicts(rootTaskId).find(
        (c) =>
          c.reservationId === res.reservationId &&
          c.kind === kind &&
          (receiptSha256 !== null ? c.receiptSha256 === receiptSha256 : c.receiptSha256 === null && c.detail === detail),
      );
      if (existing) {
        return toMonetaryConflictSummary(existing);
      }
      const conflict: MonetaryConflictRecord = {
        conflictId: newId("mconf"),
        rootTaskId,
        reservationId: res.reservationId,
        kind,
        providerReceiptId,
        receiptSha256,
        incomingAmount: incoming?.actualAmount ?? null,
        incomingCostUnit: incoming?.costUnit ?? null,
        incomingMeteredAt: incoming?.meteredAt ?? null,
        detail,
        recordedAt: now,
        resolved: false,
      };
      store.insertConflict(conflict);
      return toMonetaryConflictSummary(conflict);
    };

    if (verification.status === "indeterminate") {
      if (res.status === "reserved") {
        store.markReservationReconcilePending(res.reservationId, verification.reason ?? "indeterminate_usage", now);
      }
      const updated = store.getReservation(res.reservationId)!;
      return {
        outcome: "indeterminate",
        reservation: toMonetaryReservationReceipt(updated),
        summary: this.buildMonetaryBudgetSummaryTx(rootTaskId, true)!,
        schedule: false,
      };
    }

    if (verification.status === "rejected") {
      if (res.status === "reserved") {
        store.markReservationReconcilePending(res.reservationId, "receipt_rejected", now);
      }
      const conflict = recordConflict("conflicting_receipt", verification.reason, null, null);
      const updated = store.getReservation(res.reservationId)!;
      return {
        outcome: "conflict",
        reservation: toMonetaryReservationReceipt(updated),
        summary: this.buildMonetaryBudgetSummaryTx(rootTaskId, true)!,
        conflict,
        schedule: false,
      };
    }

    const receiptSha256 = monetarySha256({
      providerReceiptId: verification.providerReceiptId,
      costUnit: verification.costUnit,
      actualAmount: verification.actualAmount,
      meteredAt: verification.meteredAt,
      final: verification.final,
    });

    const incomingEvidence = {
      actualAmount: verification.actualAmount,
      costUnit: verification.costUnit,
      meteredAt: verification.meteredAt,
    };

    if ((requestCostUnit && requestCostUnit !== res.costUnit) || verification.costUnit !== res.costUnit) {
      if (res.status === "reserved") {
        store.markReservationReconcilePending(res.reservationId, "monetary_currency_mismatch", now);
      }
      const conflict = recordConflict(
        "currency_mismatch",
        `expected ${res.costUnit}, received ${verification.costUnit}`,
        verification.providerReceiptId,
        receiptSha256,
        incomingEvidence,
      );
      const updated = store.getReservation(res.reservationId)!;
      return {
        outcome: "conflict",
        reservation: toMonetaryReservationReceipt(updated),
        summary: this.buildMonetaryBudgetSummaryTx(rootTaskId, true)!,
        conflict,
        schedule: false,
      };
    }

    if (res.operationKind === "worker_attempt" && !res.exposed) {
      const conflict = recordConflict(
        "conflicting_receipt",
        res.status === "cancelled_unexposed"
          ? "usage receipt reported for unexposed cancelled reservation"
          : "usage receipt reported for provably unexposed worker reservation",
        verification.providerReceiptId,
        receiptSha256,
        incomingEvidence,
      );
      return {
        outcome: "conflict",
        reservation: toMonetaryReservationReceipt(res),
        summary: this.buildMonetaryBudgetSummaryTx(rootTaskId, true)!,
        conflict,
        schedule: false,
      };
    }

    const knownById = store.getReceiptEvidence(res.reservationId, verification.providerReceiptId, verification.final);
    if (knownById) {
      if (knownById.receiptSha256 === receiptSha256) {
        return {
          outcome: verification.final || res.status === "settled" ? "duplicate" : "provisional",
          reservation: toMonetaryReservationReceipt(res),
          summary: this.buildMonetaryBudgetSummaryTx(rootTaskId, true)!,
          schedule: false,
        };
      }
      if (res.status === "reserved") {
        store.markReservationReconcilePending(res.reservationId, "conflicting_receipt_reuse", now);
      }
      const conflict = recordConflict(
        "conflicting_receipt",
        `conflicting receipt for providerReceiptId '${verification.providerReceiptId}' (previously verified=${knownById.actualAmount}, incoming=${verification.actualAmount})`,
        verification.providerReceiptId,
        receiptSha256,
        incomingEvidence,
      );
      const updated = store.getReservation(res.reservationId)!;
      return {
        outcome: "conflict",
        reservation: toMonetaryReservationReceipt(updated),
        summary: this.buildMonetaryBudgetSummaryTx(rootTaskId, true)!,
        conflict,
        schedule: false,
      };
    }

    const otherEvidence = store.findReceiptEvidenceByProviderId(rootTaskId, verification.providerReceiptId);
    if (otherEvidence && otherEvidence.reservationId !== res.reservationId) {
      if (res.status === "reserved") {
        store.markReservationReconcilePending(res.reservationId, "duplicate_provider_receipt", now);
      }
      const conflict = recordConflict(
        "duplicate_receipt",
        `providerReceiptId '${verification.providerReceiptId}' already recorded for reservation '${otherEvidence.reservationId}'`,
        verification.providerReceiptId,
        receiptSha256,
        incomingEvidence,
      );
      const updated = store.getReservation(res.reservationId)!;
      return {
        outcome: "conflict",
        reservation: toMonetaryReservationReceipt(updated),
        summary: this.buildMonetaryBudgetSummaryTx(rootTaskId, true)!,
        conflict,
        schedule: false,
      };
    }

    if (verification.final === false) {
      if (res.status === "settled") {
        const conflict = recordConflict(
          "conflicting_receipt",
          "provisional receipt received for already settled reservation",
          verification.providerReceiptId,
          receiptSha256,
          incomingEvidence,
        );
        return {
          outcome: "conflict",
          reservation: toMonetaryReservationReceipt(res),
          summary: this.buildMonetaryBudgetSummaryTx(rootTaskId, true)!,
          conflict,
          schedule: false,
        };
      }
      if (
        res.provisionalAmount !== null &&
        res.provisionalAmount === verification.actualAmount &&
        res.provisionalReceiptId === verification.providerReceiptId &&
        res.provisionalMeteredAt === verification.meteredAt
      ) {
        return {
          outcome: "provisional",
          reservation: toMonetaryReservationReceipt(res),
          summary: this.buildMonetaryBudgetSummaryTx(rootTaskId, true)!,
          schedule: false,
        };
      }
      if (
        res.provisionalReceiptId !== null &&
        res.provisionalReceiptId === verification.providerReceiptId
      ) {
        const conflict = recordConflict(
          "conflicting_receipt",
          `conflicting provisional receipt for providerReceiptId '${verification.providerReceiptId}'`,
          verification.providerReceiptId,
          receiptSha256,
          incomingEvidence,
        );
        return {
          outcome: "conflict",
          reservation: toMonetaryReservationReceipt(res),
          summary: this.buildMonetaryBudgetSummaryTx(rootTaskId, true)!,
          conflict,
          schedule: false,
        };
      }
      if (res.provisionalAmount !== null && verification.actualAmount < res.provisionalAmount) {
        const conflict = recordConflict(
          "conflicting_receipt",
          `provisional usage regression: incoming ${verification.actualAmount} is lower than previously verified ${res.provisionalAmount}`,
          verification.providerReceiptId,
          receiptSha256,
          incomingEvidence,
        );
        return {
          outcome: "conflict",
          reservation: toMonetaryReservationReceipt(res),
          summary: this.buildMonetaryBudgetSummaryTx(rootTaskId, true)!,
          conflict,
          schedule: false,
        };
      }
      if (store.countReceiptEvidence(res.reservationId) >= MONETARY_MAX_RECEIPTS_PER_RESERVATION) {
        if (res.status === "reserved") {
          store.markReservationReconcilePending(res.reservationId, "monetary_receipt_capacity_exceeded", now);
        }
        const conflict = recordConflict(
          "conflicting_receipt",
          `monetary receipt evidence capacity exceeded (max=${MONETARY_MAX_RECEIPTS_PER_RESERVATION})`,
          verification.providerReceiptId,
          receiptSha256,
          incomingEvidence,
        );
        const updated = store.getReservation(res.reservationId)!;
        return {
          outcome: "conflict",
          reservation: toMonetaryReservationReceipt(updated),
          summary: this.buildMonetaryBudgetSummaryTx(rootTaskId, true)!,
          conflict,
          schedule: false,
        };
      }
      const recorded = store.recordProvisionalUsage(res.reservationId, {
        provisionalAmount: verification.actualAmount,
        provisionalReceiptId: verification.providerReceiptId,
        provisionalMeteredAt: verification.meteredAt,
        updatedAt: now,
      });
      if (!recorded) {
        const current = store.getReservation(res.reservationId) ?? res;
        const conflict = recordConflict(
          "conflicting_receipt",
          `provisional usage regression: incoming ${verification.actualAmount} could not advance verified provisional ${current.provisionalAmount ?? "none"}`,
          verification.providerReceiptId,
          receiptSha256,
          incomingEvidence,
        );
        return {
          outcome: "conflict",
          reservation: toMonetaryReservationReceipt(current),
          summary: this.buildMonetaryBudgetSummaryTx(rootTaskId, true)!,
          conflict,
          schedule: false,
        };
      }
      store.insertReceiptEvidence({
        reservationId: res.reservationId,
        rootTaskId,
        providerReceiptId: verification.providerReceiptId,
        isFinal: false,
        receiptSha256,
        actualAmount: verification.actualAmount,
        costUnit: verification.costUnit,
        meteredAt: verification.meteredAt,
        recordedAt: now,
      });
      let conflict: ReturnType<typeof toMonetaryConflictSummary> | undefined;
      if (verification.actualAmount > res.reservedAmount) {
        conflict = recordConflict(
          "overrun",
          `provisional overrun: reported ${verification.actualAmount} exceeded reservation ${res.reservedAmount}`,
          verification.providerReceiptId,
          receiptSha256,
          incomingEvidence,
        );
      }
      const updated = store.getReservation(res.reservationId)!;
      return {
        outcome: "provisional",
        reservation: toMonetaryReservationReceipt(updated),
        summary: this.buildMonetaryBudgetSummaryTx(rootTaskId, true)!,
        ...(conflict ? { conflict } : {}),
        schedule: false,
      };
    }

    if (res.status !== "settled") {
      if (res.operationKind === "worker_attempt") {
        const att = this.store.getAttempt(res.operationId);
        if (!att || !FINAL_SETTLEABLE_WORKER_ATTEMPT_STATUSES.has(att.status)) {
          const conflict = recordConflict(
            "conflicting_receipt",
            `final receipt received while worker_attempt is in non-settleable state ${att?.status ?? "missing"}`,
            verification.providerReceiptId,
            receiptSha256,
            incomingEvidence,
          );
          return {
            outcome: "conflict",
            reservation: toMonetaryReservationReceipt(res),
            summary: this.buildMonetaryBudgetSummaryTx(rootTaskId, true)!,
            conflict,
            schedule: false,
          };
        }
      } else if (res.operationKind === "continuation_call") {
        const call = this.store.continuation?.getContinuationCall(res.operationId);
        if (!call || !FINAL_SETTLEABLE_CONTINUATION_CALL_STATES.has(call.state)) {
          const conflict = recordConflict(
            "conflicting_receipt",
            `final receipt received while continuation_call is in non-settleable state ${call?.state ?? "missing"}`,
            verification.providerReceiptId,
            receiptSha256,
            incomingEvidence,
          );
          return {
            outcome: "conflict",
            reservation: toMonetaryReservationReceipt(res),
            summary: this.buildMonetaryBudgetSummaryTx(rootTaskId, true)!,
            conflict,
            schedule: false,
          };
        }
      }
    }

    if (res.status === "settled") {
      if (res.receiptSha256 === receiptSha256 && res.providerReceiptId === verification.providerReceiptId) {
        return {
          outcome: "duplicate",
          reservation: toMonetaryReservationReceipt(res),
          summary: this.buildMonetaryBudgetSummaryTx(rootTaskId, true)!,
          schedule: false,
        };
      }
      const conflict = recordConflict(
        "conflicting_receipt",
        `conflicting receipt for already settled reservation (original=${res.actualAmount}, incoming=${verification.actualAmount})`,
        verification.providerReceiptId,
        receiptSha256,
        incomingEvidence,
      );
      return {
        outcome: "conflict",
        reservation: toMonetaryReservationReceipt(res),
        summary: this.buildMonetaryBudgetSummaryTx(rootTaskId, true)!,
        conflict,
        schedule: false,
      };
    }

    const otherSettled = store.findSettledByProviderReceipt(rootTaskId, verification.providerReceiptId);
    if (otherSettled && otherSettled.reservationId !== res.reservationId) {
      store.markReservationReconcilePending(res.reservationId, "duplicate_provider_receipt", now);
      const conflict = recordConflict(
        "duplicate_receipt",
        `providerReceiptId '${verification.providerReceiptId}' already settled reservation '${otherSettled.reservationId}'`,
        verification.providerReceiptId,
        receiptSha256,
        incomingEvidence,
      );
      const updated = store.getReservation(res.reservationId)!;
      return {
        outcome: "conflict",
        reservation: toMonetaryReservationReceipt(updated),
        summary: this.buildMonetaryBudgetSummaryTx(rootTaskId, true)!,
        conflict,
        schedule: false,
      };
    }

    if (res.provisionalAmount !== null && verification.actualAmount < res.provisionalAmount) {
      if (res.status === "reserved") {
        store.markReservationReconcilePending(
          res.reservationId,
          "conflicting_final_usage_below_provisional",
          now,
        );
      }
      const conflict = recordConflict(
        "conflicting_receipt",
        `final usage regression: final ${verification.actualAmount} is lower than previously verified provisional ${res.provisionalAmount}`,
        verification.providerReceiptId,
        receiptSha256,
        incomingEvidence,
      );
      const updated = store.getReservation(res.reservationId)!;
      return {
        outcome: "conflict",
        reservation: toMonetaryReservationReceipt(updated),
        summary: this.buildMonetaryBudgetSummaryTx(rootTaskId, true)!,
        conflict,
        schedule: false,
      };
    }

    if (store.countReceiptEvidence(res.reservationId) >= MONETARY_MAX_RECEIPTS_PER_RESERVATION) {
      if (res.status === "reserved") {
        store.markReservationReconcilePending(res.reservationId, "monetary_receipt_capacity_exceeded", now);
      }
      const conflict = recordConflict(
        "conflicting_receipt",
        `monetary receipt evidence capacity exceeded (max=${MONETARY_MAX_RECEIPTS_PER_RESERVATION})`,
        verification.providerReceiptId,
        receiptSha256,
        incomingEvidence,
      );
      const updated = store.getReservation(res.reservationId)!;
      return {
        outcome: "conflict",
        reservation: toMonetaryReservationReceipt(updated),
        summary: this.buildMonetaryBudgetSummaryTx(rootTaskId, true)!,
        conflict,
        schedule: false,
      };
    }

    const overrunAmount = Math.max(0, verification.actualAmount - res.reservedAmount);
    const lateAfterExpiry = nowMs >= Date.parse(res.expiresAt);
    const lateAfterRevocation = auth.status === "revoked" || latestAuth?.status === "revoked";

    const settledOk = store.settleReservation(res.reservationId, {
      actualAmount: verification.actualAmount,
      overrunAmount,
      providerReceiptId: verification.providerReceiptId,
      receiptSha256,
      meteredAt: verification.meteredAt,
      settledAt: now,
      lateAfterExpiry,
      lateAfterRevocation,
    });
    if (!settledOk) {
      const current = store.getReservation(res.reservationId) ?? res;
      if (current.status === "reserved") {
        store.markReservationReconcilePending(
          current.reservationId,
          "conflicting_final_usage_below_provisional",
          now,
        );
      }
      const conflict = recordConflict(
        "conflicting_receipt",
        `final usage regression: final ${verification.actualAmount} could not settle below verified provisional ${current.provisionalAmount ?? "none"}`,
        verification.providerReceiptId,
        receiptSha256,
        incomingEvidence,
      );
      const updated = store.getReservation(res.reservationId) ?? current;
      return {
        outcome: "conflict",
        reservation: toMonetaryReservationReceipt(updated),
        summary: this.buildMonetaryBudgetSummaryTx(rootTaskId, true)!,
        conflict,
        schedule: false,
      };
    }
    store.insertReceiptEvidence({
      reservationId: res.reservationId,
      rootTaskId,
      providerReceiptId: verification.providerReceiptId,
      isFinal: true,
      receiptSha256,
      actualAmount: verification.actualAmount,
      costUnit: verification.costUnit,
      meteredAt: verification.meteredAt,
      recordedAt: now,
    });

    let conflict: ReturnType<typeof toMonetaryConflictSummary> | undefined;
    if (overrunAmount > 0) {
      conflict = recordConflict(
        "overrun",
        `provider overrun: actual ${verification.actualAmount} exceeded reservation ${res.reservedAmount} by ${overrunAmount}`,
        verification.providerReceiptId,
        receiptSha256,
        incomingEvidence,
      );
    }

    const updated = store.getReservation(res.reservationId)!;
    const summary = this.buildMonetaryBudgetSummaryTx(rootTaskId, true)!;
    return {
      outcome: overrunAmount > 0 ? "settled_overrun" : "settled",
      reservation: toMonetaryReservationReceipt(updated),
      summary,
      ...(conflict ? { conflict } : {}),
      schedule: overrunAmount === 0 && summary.blockers.length === 0,
    };
  }

  async settleMonetaryReservation(
    rootTaskId: string,
    rawReq: MonetarySettlementRequest,
    actorId: string,
  ) {
    this.assertMonetaryBudgetOperator(actorId, rootTaskId);
    const req = MonetarySettlementRequestSchema.parse(rawReq);
    const store = this.requireMonetaryBudgetStore();
    const now = this.nowIso();

    const pre = store.transaction(() => {
      const res = store.getReservation(req.reservationId);
      if (!res || res.rootTaskId !== rootTaskId) {
        throw new RouterNotFoundError(`monetary reservation '${req.reservationId}' not found`);
      }
      if (req.operationId !== undefined && req.operationId !== res.operationId) {
        throw new RouterConflictError("monetary settlement operationId mismatch");
      }
      if (req.costUnit !== res.costUnit) {
        throw new RouterConflictError("monetary_currency_mismatch");
      }
      const auth = store.getAuthorizationVersion(rootTaskId, res.authorizationVersion);
      if (!auth || auth.authorizationId !== res.authorizationId || auth.costUnit !== res.costUnit) {
        if (res.status === "reserved") {
          store.markReservationReconcilePending(res.reservationId, "monetary_authorization_missing", now);
        }
        return { error: "monetary_authorization_missing: pinned historical authorization unavailable" as const };
      }
      this.assertMonetaryBudgetOperator(actorId, rootTaskId, auth);
      const roleViolation = this.monetaryRoleSeparationViolation(rootTaskId, auth);
      if (roleViolation) {
        if (res.status === "reserved") {
          store.markReservationReconcilePending(res.reservationId, "monetary_role_separation_violated", now);
        }
        return { error: `monetary_role_separation_violated: ${roleViolation}` as const };
      }
      const meter = this.plugins.getTrustedMonetaryMeteringAdapter(auth.meteringAdapter);
      if (
        !meter ||
        meter.principal.principalId !== auth.meteringPrincipalId ||
        meter.principal.revision !== auth.meteringRevision
      ) {
        if (res.status === "reserved") {
          store.markReservationReconcilePending(res.reservationId, "monetary_meter_missing", now);
        }
        return { error: "monetary_meter_missing: trusted metering adapter unavailable" as const };
      }
      const ctx: MonetaryUsageVerificationContext = Object.freeze({
        rootTaskId: res.rootTaskId,
        taskId: res.taskId,
        reservationId: res.reservationId,
        operationKind: res.operationKind,
        operationId: res.operationId,
        authorizationId: res.authorizationId,
        authorizationVersion: res.authorizationVersion,
        costUnit: res.costUnit,
        reservedAmount: res.reservedAmount,
        reservedAt: res.reservedAt,
        expiresAt: res.expiresAt,
      });
      return { res, auth, meter, ctx };
    });

    if ("error" in pre) {
      throw new RouterConflictError(pre.error!);
    }

    const controller = new AbortController();
    const timeoutMs = Math.min(30_000, this.decisionTimeoutMs);
    const startMono = performance.now();
    let timer: ReturnType<typeof setTimeout> | undefined;
    let verification: MonetaryUsageVerificationResult;
    try {
      const raw = await Promise.race([
        Promise.resolve().then(() =>
          pre.meter.verify(
            pre.ctx,
            Object.freeze({
              providerReceiptId: req.providerReceiptId,
              costUnit: req.costUnit,
              ...(req.reportedAmount !== undefined ? { reportedAmount: req.reportedAmount } : {}),
              ...(req.receiptData !== undefined ? { receiptData: req.receiptData } : {}),
            }),
            controller.signal,
          ),
        ),
        new Promise<never>((_, reject) => {
          timer = setTimeout(() => {
            controller.abort();
            reject(new Error("monetary meter verification timed out"));
          }, timeoutMs);
        }),
      ]);
      if (controller.signal.aborted || performance.now() - startMono > timeoutMs) {
        verification = { status: "indeterminate", reason: "meter_verification_timeout" };
      } else {
        const parsed = MonetaryUsageVerificationResultSchema.safeParse(raw);
        if (!parsed.success) {
          verification = { status: "indeterminate", reason: "invalid_meter_response" };
        } else if (parsed.data.status === "verified" && parsed.data.providerReceiptId !== req.providerReceiptId) {
          verification = { status: "indeterminate", reason: "meter_receipt_id_mismatch" };
        } else {
          verification = parsed.data;
        }
      }
    } catch {
      verification = { status: "indeterminate", reason: "meter_verification_unavailable" };
    } finally {
      if (timer) clearTimeout(timer);
    }

    const outcome = store.transaction(() => {
      const freshAuth = store.getAuthorizationVersion(rootTaskId, pre.res.authorizationVersion);
      if (!freshAuth || freshAuth.authorizationId !== pre.res.authorizationId || freshAuth.costUnit !== pre.res.costUnit) {
        const res = store.getReservation(pre.res.reservationId)!;
        if (res.status === "reserved") {
          store.markReservationReconcilePending(res.reservationId, "monetary_authorization_missing", this.nowIso());
        }
        return { error: "monetary_authorization_missing: pinned historical authorization unavailable" as const };
      }
      this.assertMonetaryBudgetOperator(actorId, rootTaskId, freshAuth);
      const roleViolation = this.monetaryRoleSeparationViolation(rootTaskId, freshAuth);
      if (roleViolation) {
        const res = store.getReservation(pre.res.reservationId)!;
        if (res.status === "reserved") {
          store.markReservationReconcilePending(res.reservationId, "monetary_role_separation_violated", this.nowIso());
        }
        return { error: `monetary_role_separation_violated: ${roleViolation}` as const };
      }
      const currentMeter = this.plugins.getTrustedMonetaryMeteringAdapter(pre.auth.meteringAdapter);
      if (
        !currentMeter ||
        currentMeter.principal.principalId !== pre.auth.meteringPrincipalId ||
        currentMeter.principal.revision !== pre.auth.meteringRevision
      ) {
        const res = store.getReservation(pre.res.reservationId)!;
        if (res.status === "reserved") {
          store.markReservationReconcilePending(res.reservationId, "monetary_meter_missing", this.nowIso());
        }
        return { error: "monetary_meter_missing: trusted metering adapter changed during verification" as const };
      }
      return this.finalizeMonetarySettlementTx(
        rootTaskId,
        pre.res.reservationId,
        verification,
        req.costUnit,
        this.nowIso(),
      );
    });

    if ("error" in outcome) {
      throw new RouterConflictError(outcome.error!);
    }

    if (outcome.schedule) {
      this.schedulePendingTasks();
    }
    const { schedule: _, ...publicOutcome } = outcome;
    return publicOutcome;
  }

  async reconcileMonetaryReservation(
    rootTaskId: string,
    reservationId: string,
    actorId: string,
  ) {
    this.assertMonetaryBudgetOperator(actorId, rootTaskId);
    const store = this.requireMonetaryBudgetStore();
    const now = this.nowIso();

    const pre = store.transaction(() => {
      const res = store.getReservation(reservationId);
      if (!res || res.rootTaskId !== rootTaskId) {
        throw new RouterNotFoundError(`monetary reservation '${reservationId}' not found`);
      }
      const auth = store.getAuthorizationVersion(rootTaskId, res.authorizationVersion);
      if (!auth || auth.authorizationId !== res.authorizationId || auth.costUnit !== res.costUnit) {
        if (res.status === "reserved") {
          store.markReservationReconcilePending(res.reservationId, "monetary_authorization_missing", now);
        }
        return { error: "monetary_authorization_missing: pinned historical authorization unavailable" as const };
      }
      this.assertMonetaryBudgetOperator(actorId, rootTaskId, auth);
      const roleViolation = this.monetaryRoleSeparationViolation(rootTaskId, auth);
      if (roleViolation) {
        if (res.status === "reserved") {
          store.markReservationReconcilePending(res.reservationId, "monetary_role_separation_violated", now);
        }
        return { error: `monetary_role_separation_violated: ${roleViolation}` as const };
      }
      const meter = this.plugins.getTrustedMonetaryMeteringAdapter(auth.meteringAdapter);
      if (
        !meter ||
        meter.principal.principalId !== auth.meteringPrincipalId ||
        meter.principal.revision !== auth.meteringRevision
      ) {
        if (res.status === "reserved") {
          store.markReservationReconcilePending(res.reservationId, "monetary_meter_missing", now);
        }
        return { error: "monetary_meter_missing: trusted metering adapter unavailable" as const };
      }
      if (!meter.read) {
        throw new RouterConflictError("monetary metering adapter does not support readUsageReceipt");
      }
      const ctx: MonetaryUsageVerificationContext = Object.freeze({
        rootTaskId: res.rootTaskId,
        taskId: res.taskId,
        reservationId: res.reservationId,
        operationKind: res.operationKind,
        operationId: res.operationId,
        authorizationId: res.authorizationId,
        authorizationVersion: res.authorizationVersion,
        costUnit: res.costUnit,
        reservedAmount: res.reservedAmount,
        reservedAt: res.reservedAt,
        expiresAt: res.expiresAt,
      });
      return { res, auth, meter, read: meter.read, ctx };
    });

    if ("error" in pre) {
      throw new RouterConflictError(pre.error!);
    }

    const controller = new AbortController();
    const timeoutMs = Math.min(30_000, this.decisionTimeoutMs);
    const startMono = performance.now();
    let timer: ReturnType<typeof setTimeout> | undefined;
    let verification: MonetaryUsageVerificationResult;
    try {
      const raw = await Promise.race([
        Promise.resolve().then(() => pre.read(pre.ctx, controller.signal)),
        new Promise<never>((_, reject) => {
          timer = setTimeout(() => {
            controller.abort();
            reject(new Error("monetary meter reconciliation timed out"));
          }, timeoutMs);
        }),
      ]);
      if (controller.signal.aborted || performance.now() - startMono > timeoutMs) {
        verification = { status: "indeterminate", reason: "meter_reconciliation_timeout" };
      } else {
        const parsed = MonetaryUsageVerificationResultSchema.safeParse(raw);
        verification = parsed.success
          ? parsed.data
          : { status: "indeterminate", reason: "invalid_meter_response" };
      }
    } catch {
      verification = { status: "indeterminate", reason: "meter_reconciliation_unavailable" };
    } finally {
      if (timer) clearTimeout(timer);
    }

    const outcome = store.transaction(() => {
      const freshAuth = store.getAuthorizationVersion(rootTaskId, pre.res.authorizationVersion);
      if (!freshAuth || freshAuth.authorizationId !== pre.res.authorizationId || freshAuth.costUnit !== pre.res.costUnit) {
        const res = store.getReservation(pre.res.reservationId)!;
        if (res.status === "reserved") {
          store.markReservationReconcilePending(res.reservationId, "monetary_authorization_missing", this.nowIso());
        }
        return { error: "monetary_authorization_missing: pinned historical authorization unavailable" as const };
      }
      this.assertMonetaryBudgetOperator(actorId, rootTaskId, freshAuth);
      const roleViolation = this.monetaryRoleSeparationViolation(rootTaskId, freshAuth);
      if (roleViolation) {
        const res = store.getReservation(pre.res.reservationId)!;
        if (res.status === "reserved") {
          store.markReservationReconcilePending(res.reservationId, "monetary_role_separation_violated", this.nowIso());
        }
        return { error: `monetary_role_separation_violated: ${roleViolation}` as const };
      }
      const currentMeter = this.plugins.getTrustedMonetaryMeteringAdapter(pre.auth.meteringAdapter);
      if (
        !currentMeter ||
        currentMeter.principal.principalId !== pre.auth.meteringPrincipalId ||
        currentMeter.principal.revision !== pre.auth.meteringRevision
      ) {
        const res = store.getReservation(pre.res.reservationId)!;
        if (res.status === "reserved") {
          store.markReservationReconcilePending(res.reservationId, "monetary_meter_missing", this.nowIso());
        }
        return { error: "monetary_meter_missing: trusted metering adapter changed during reconciliation" as const };
      }
      return this.finalizeMonetarySettlementTx(
        rootTaskId,
        pre.res.reservationId,
        verification,
        undefined,
        this.nowIso(),
      );
    });

    if ("error" in outcome) {
      throw new RouterConflictError(outcome.error!);
    }

    if (outcome.schedule) {
      this.schedulePendingTasks();
    }
    const { schedule: _, ...publicOutcome } = outcome;
    return publicOutcome;
  }
}

const FINAL_SETTLEABLE_WORKER_ATTEMPT_STATUSES = new Set<AttemptStatus>([
  "COMPLETED",
  "FAILED",
  "CANCELLED",
  "UNKNOWN",
  "NEEDS_RECONCILE",
]);
const FINAL_SETTLEABLE_CONTINUATION_CALL_STATES = new Set<ContinuationCallRecord["state"]>([
  "returned",
  "reconcile_pending",
  "rejected",
]);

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

/** Context keys bound by the Router at child admission. A contextPatch may
 * add other keys but can never rewrite the parent binding or the
 * scheduler-attached read-only metadata. */
const reservedChildContextKeys = [
  "parentTaskId", "parentInputVersion", "childKey", "kind", "path", "metadata",
] as const;

function preserveReservedChildContext(
  original: Record<string, unknown>,
  merged: Record<string, unknown>,
): Record<string, unknown> {
  if (!("parentTaskId" in original) && !("childKey" in original)) return merged;
  const out = { ...merged };
  for (const key of reservedChildContextKeys) {
    if (key in original) out[key] = original[key];
    else delete out[key];
  }
  return out;
}

function safeParseJson<T>(raw: string | null | undefined, fallback: T): T {
  if (!raw) return fallback;
  try {
    return JSON.parse(raw) as T;
  } catch {
    return fallback;
  }
}
