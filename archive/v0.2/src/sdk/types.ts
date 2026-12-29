import type {
  AttemptResultPayload,
  AuthScope,
  DeliverableSpec,
  DeliveredResultReceipt,
  CapabilityGrant,
  EvidenceRef,
  PriorAttemptBinding,
  WorkPluginAttemptAuthorizationResult,
  WorkerAttemptAuthorizationDenyReason,
  MonetaryMaxSpendSpec,
  MonetaryOperationKind,
  MonetaryStrategyMaxSpend,
  MonetaryUsageVerificationResult,
  TaskMonetaryBudgetConfig,
  TaskPacketMonetaryReservation,
} from "../protocol/index.js";
export type {
  WorkPluginAttemptAuthorizationResult,
  WorkerAttemptAuthorizationDenyReason,
  MonetaryMaxSpendSpec,
  MonetaryOperationKind,
  MonetaryStrategyMaxSpend,
  MonetaryUsageVerificationResult,
  TaskMonetaryBudgetConfig,
  TaskPacketMonetaryReservation,
};

/**
 * Normalized event produced by a SourceAdapter or submitted over HTTP.
 */
export interface InboundEvent {
  eventId: string;
  source: string;
  kind: string;
  occurredAt: string;
  dedupKey?: string;
  groupKey?: string;
  subscriptionKey?: string;
  payload: Record<string, unknown>;
  rawText?: string;
}

/**
 * Adapts an external event source (group chat, iCafe, webhook, etc.) into InboundEvent.
 */
export interface SourceAdapter {
  readonly name: string;
  parse?(raw: unknown): InboundEvent | Promise<InboundEvent>;
  start?(emit: (event: InboundEvent) => Promise<void>): void | Promise<void>;
  stop?(): void | Promise<void>;
}

/**
 * Required worker capabilities expressed by a WorkPlugin plan.
 */
export interface RequiredWorkerCapabilities {
  supportsAppendInput?: boolean;
  supportsQuery?: boolean;
  supportsCancel?: boolean;
  supportsResume?: boolean;
  /** These labels must be present in a fresh, separate dynamic snapshot. */
  dynamicResources?: string[];
}

export interface TaskApprovalGate {
  key: string;
  requiredForActions: DecisionActionKind[];
  prompt: string;
}

/**
 * Initial execution plan proposed by a WorkPlugin for a new Task.
 */
/** Trusted WorkPlugin ceilings for each version of a parent child plan. */
export interface ChildPlanLimits {
  maxConcurrent?: number;
  maxStarts?: number;
  /** Exclusive absolute RFC 3339 cutoff for starting or first handing off a child attempt. */
  startBefore?: string;
}

export type ReworkAffinityMode = "none" | "same_worker";

export interface TaskReworkPolicy {
  affinity: ReworkAffinityMode;
  /** Maximum accepted rework proposals for this goal's lifetime, including across input revisions. */
  maxReworks?: number;
  /** Exclusive RFC 3339 cutoff for accepting a new rework proposal. */
  reworkBefore?: string;
}

export interface TaskReworkBudgetView {
  readonly used: number;
  readonly remaining: number | null;
  readonly reworkBefore?: string;
  readonly blockers: readonly string[];
}

export interface ContinuationStrategyPolicy {
  initial: string;
  allowed: readonly string[];
  /** Accepted reworks allowed for a goal without a novel verified key. */
  maxStalledReworks: number;
  /** Accepted local rounds per allowlisted strategy and verified-progress window. Omit to disable. */
  maxLocalReworks?: number;
}

/** Inspectable recovery advice, not an authorization, automatic notification, or operator action. */
export type ContinuationRecoveryAction =
  | { kind: "await_verified_progress"; reason: "explicit_wait" | "stalled" | "no_alternative" }
  | { kind: "review_goal"; reason: "deadline" | "global_budget" | "monetary_budget" }
  | { kind: "reconcile_worker_execution"; reason: "worker_outcome_unknown"; attemptId: string }
  | { kind: "inspect_indeterminate_call"; reason: "executor_outcome_unknown"; triggerId: string }
  | { kind: "review_existing_permissions"; reason: "permission" };

export interface ContinuationRecovery {
  readonly action: ContinuationRecoveryAction;
  readonly inputVersion: number;
  readonly observedAt: string;
  readonly triggerId?: string;
}

/** Stable semantic IDs assigned by the independent verifier, not by the executor. */
export interface ContinuationProgressEvidence {
  evidenceKeys?: readonly string[];
  findingKeys?: readonly string[];
}

/** Root goal's shared budget for AXON-mediated autonomous continuation calls. */
export interface TaskContinuationPolicy {
  executor: string;
  maxCalls: number;
  /** Exclusive absolute RFC 3339 cutoff for both reserving and accepting a call. */
  decideBefore: string;
  strategy?: ContinuationStrategyPolicy;
}

/** Stable administrative identity assigned by the trusted embedding Router host. */
export interface TrustedGoalPrincipal {
  principalId: string;
  revision: string;
}

/** Immutable admission-time binding; the host registration, not this name, supplies authority. */
export interface GoalOwnerBinding {
  /** Keep provisional needs_review results pending for the same registered verifier. */
  deferredVerification?: boolean;
  executor: string;
  principalId: string;
  /** Exclusive RFC 3339 deadline for the inherited review lease. */
  reviewBefore: string;
  /** Exact pre-approved key on the target goal; omission keeps advice read-only. */
  applyAdvice?: { approvalKey: string; useChildApprovalGate?: boolean };
  /** Opt-in trusted advisory arbitration of a fresh owner dispute. */
  arbitration?: { arbiter: string; principalId: string; requireWorkerPrincipal?: boolean };
  /** Enable separately opted-in direct child edges to hand unresolved arbitration to their immediate parent. */
  handoffUnresolved?: boolean;
  /** Explicit opt-in, pinned handler; each target parent must already hold its exact approval. */
  parentDecision?: { handler: string; principalId: string; approvalKey: string; useChildApprovalGate?: boolean;
    /** Root alone may opt the same pinned handler into its directly addressed confirmed native notes. */
    acceptNativeAtRoot?: boolean };
  /** Root only: opt in to one guarded decision request via a single pinned protected notifier. */
  rootDecisionNotice?: { notifier: string; principalId: string; approvalKey: string };
  /** Independently review a parent's own configured start-cap stop, on a separately approved outgoing edge. */
  parentNativeReview?: { verifier: string; principalId: string };
}

export interface ContinuationExecutorInput {
  readonly requestId: string;
  readonly taskId: string;
  readonly inputVersion: number;
  readonly title: string;
  readonly goal: string;
  readonly phase: string;
  readonly result: {
    readonly attemptId: string;
    readonly conclusion: string;
    readonly status: "rejected" | "needs_review";
    readonly reasons: readonly string[];
  };
  readonly allowedActions: readonly ("noop" | "rework")[];
  /** Internal snapshot binding, never populated from external review event labels. */
  readonly goalReview?: {
    readonly caseId: string;
    readonly verifierPrincipalId: string;
    readonly evidenceSha256: string;
    readonly reviewBefore: string;
    /** IDs from this attempt only; no artifact contents or cross-goal records. */
    readonly counterevidenceRefs?: readonly string[];
  };
  readonly strategy?: {
    readonly selected: string;
    readonly tried: readonly string[];
    readonly available: readonly string[];
    readonly progressFingerprint: string;
    readonly novelEvidenceCount: number;
    readonly novelFindingCount: number;
    readonly stalledReworks: number;
    readonly maxLocalReworks?: number;
    readonly localReworks?: Readonly<Record<string, number>>;
  };
  readonly monetaryBudget?: ContinuationMonetaryBudgetView;
}

export interface GoalCounterevidence {
  readonly statement: string;
  readonly evidenceIds: readonly string[];
}

export type ContinuationProposal = (
  | { action: "noop"; expectedInputVersion: number; reason: string }
  | { action: "rework"; expectedInputVersion: number; reason: string; reworkInstructions: string; strategyId?: string }
) & { /** Only trusted, arbitration-enabled owner review cases may submit this. */ counterevidence?: GoalCounterevidence };

export interface GoalArbitrationInput {
  readonly caseId: string;
  readonly taskId: string;
  readonly inputVersion: number;
  readonly phase: string;
  readonly attemptId: string;
  readonly reviewBefore: string;
  readonly verifierPrincipalId: string;
  readonly ownerPrincipalId: string;
  readonly originalOpinion: {
    readonly status: "rejected" | "needs_review";
    readonly summary: string;
    readonly reasons: readonly string[];
  };
  readonly counterevidence: GoalCounterevidence & {
    /** Only exact cited refs from this attempt, without source or artifact links. */
    readonly references: readonly Readonly<Pick<EvidenceRef, "id" | "kind" | "excerpt">>[];
  };
}

/** Minimal inspect-only summary for the actual immediate parent. */
export interface GoalParentHandoffSummary {
  readonly caseId: string;
  readonly childTaskId: string;
  readonly childInputVersion: number;
  readonly childPhase: string;
  readonly attemptId: string;
  readonly reason: "independent_dispute_unresolved";
  readonly impact: "local_goal_unresolved";
  readonly evidenceIds: readonly string[];
  readonly reviewBefore: string;
}

export interface GoalParentDecisionInput {
  readonly parentTaskId: string;
  readonly parentInputVersion: number;
  readonly parentPhase: string;
  readonly handoff: GoalParentHandoffSummary;
}

export type GoalParentLocalDecision = {
  readonly outcome: "acknowledge" | "await_local_follow_up" | "unresolved";
};

export interface GoalRootNativeDecisionInput {
  readonly rootTaskId: string;
  readonly rootInputVersion: number;
  readonly rootPhase: string;
  readonly nativeHandoff: GoalParentNativeHandoffSummary;
}

/** May record only a decision about a single current case on the handler's addressed parent. */
export interface GoalParentDecisionHandler {
  readonly name: string;
  decide(input: GoalParentDecisionInput): GoalParentLocalDecision | Promise<GoalParentLocalDecision>;
  /** Same registered principal; opt-in root-only typed path, never a raw child inbox. */
  decideNativeRoot?(input: GoalRootNativeDecisionInput): GoalParentLocalDecision | Promise<GoalParentLocalDecision>;
}

export interface GoalParentNativeReviewInput {
  readonly assessmentId: string;
  readonly parentTaskId: string;
  readonly parentInputVersion: number;
  readonly parentPhase: string;
  readonly stop: {
    readonly kind: "own_child_plan_start_budget_exhausted";
    readonly maxStarts: number;
    readonly settledExposedStarts: number;
  };
}

export type GoalParentNativeReviewVerdict = { readonly outcome: "confirmed" | "not_confirmed" | "indeterminate" };

export interface GoalParentNativeVerifier {
  readonly name: string;
  verify(input: GoalParentNativeReviewInput): GoalParentNativeReviewVerdict | Promise<GoalParentNativeReviewVerdict>;
}

export interface GoalParentNativeHandoffSummary {
  readonly assessmentId: string;
  readonly sourceParentTaskId: string;
  readonly sourceParentInputVersion: number;
  readonly sourceParentPhase: string;
  readonly reason: "own_child_plan_start_budget_exhausted";
  readonly impact: "planning_parent_requires_review";
  readonly reviewBefore: string;
}

export interface GoalArbitrationVerdict {
  readonly disposition: "uphold" | "suggest_local_follow_up" | "unresolved";
  readonly reason: string;
}

/** A read-only adviser; cannot grant, approve, verify, schedule, or mutate anything. */
export interface GoalArbiter {
  readonly name: string;
  decide(input: GoalArbitrationInput): GoalArbitrationVerdict | Promise<GoalArbitrationVerdict>;
}

/** Return a suggestion only; must not modify task, worker or external state. */
export interface ContinuationExecutor {
  readonly name: string;
  decide(input: ContinuationExecutorInput): ContinuationProposal | Promise<ContinuationProposal>;
}

/** Inspectable recovery advice for a shared monetary budget envelope. */
export type MonetaryBudgetRecoveryAction =
  | { kind: "await_settlement"; reason: "outstanding_reservations" }
  | { kind: "reconcile_monetary_usage"; reason: "indeterminate_usage"; reservationIds: readonly string[] }
  | { kind: "resolve_monetary_conflict"; reason: "overrun" | "conflicting_receipt" | "currency_mismatch" | "duplicate_receipt"; conflictIds: readonly string[] }
  | { kind: "review_monetary_authorization"; reason: "revoked" | "expired" | "stale" | "missing_meter" | "cap_exhausted" };

export interface MonetaryAuthorizationView {
  readonly rootTaskId: string;
  readonly version: number;
  readonly authorizationId: string;
  readonly principalId: string;
  readonly costUnit: string;
  readonly capAmount: number;
  readonly expiresAt: string;
  readonly meteringAdapter: string;
  readonly meteringPrincipalId: string;
  readonly meteringRevision: string;
  readonly defaultAttemptMaxSpend?: number;
  readonly continuationCallMaxSpend?: number;
  readonly strategyMaxSpend?: Readonly<MonetaryStrategyMaxSpend>;
  readonly status: "active" | "superseded" | "revoked";
  readonly goalDigest: string;
  readonly scopeDigest: string;
  readonly issuedAt: string;
  readonly issuedBy: string;
  readonly reason?: string;
  readonly revokedAt?: string;
  readonly revokedBy?: string;
  readonly revokeReason?: string;
  readonly revokeDecisionRef?: string;
}

export interface MonetaryReservationReceipt {
  readonly reservationId: string;
  readonly rootTaskId: string;
  readonly taskId: string;
  readonly operationKind: MonetaryOperationKind;
  readonly operationId: string;
  readonly inputVersion: number;
  readonly authorizationId: string;
  readonly authorizationVersion: number;
  readonly costUnit: string;
  readonly reservedAmount: number;
  readonly status: "reserved" | "reconcile_pending" | "settled" | "cancelled_unexposed";
  readonly exposed: boolean;
  readonly reservedAt: string;
  readonly expiresAt: string;
  readonly actualAmount?: number;
  readonly overrunAmount?: number;
  readonly providerReceiptId?: string;
  readonly meteredAt?: string;
  readonly settledAt?: string;
  readonly provisionalAmount?: number;
  readonly provisionalReceiptId?: string;
  readonly provisionalMeteredAt?: string;
  readonly lateAfterExpiry?: boolean;
  readonly lateAfterRevocation?: boolean;
  readonly pendingReason?: string;
}

export interface MonetaryConflictSummary {
  readonly conflictId: string;
  readonly reservationId: string;
  readonly kind: "overrun" | "conflicting_receipt" | "currency_mismatch" | "duplicate_receipt";
  readonly providerReceiptId?: string;
  /** Structured verified incoming receipt evidence (non-spend-authorizing record for reconciliation). */
  readonly incomingAmount?: number;
  readonly incomingCostUnit?: string;
  readonly incomingMeteredAt?: string;
  readonly detail: string;
  readonly recordedAt: string;
  readonly resolved: boolean;
}

export interface MonetaryBudgetSummary {
  readonly rootTaskId: string;
  readonly authorizationId: string;
  readonly authorizationVersion: number;
  readonly authorizationStatus: "active" | "superseded" | "revoked";
  readonly costUnit: string;
  readonly capAmount: number;
  readonly actualAmount: number;
  readonly outstandingAmount: number;
  readonly overrunAmount: number;
  readonly availableAmount: number;
  readonly expiresAt: string;
  readonly meteringAdapter: string;
  readonly meteringPrincipalId: string;
  readonly reconcilePendingCount: number;
  readonly unresolvedConflictCount: number;
  readonly blockers: readonly string[];
  readonly recovery?: {
    readonly action: MonetaryBudgetRecoveryAction;
    readonly observedAt: string;
  };
  readonly defaultAttemptMaxSpend?: number;
  readonly continuationCallMaxSpend?: number;
  readonly strategyMaxSpend?: Readonly<MonetaryStrategyMaxSpend>;
}

export interface ContinuationMonetaryBudgetView {
  readonly authorizationId: string;
  readonly authorizationVersion: number;
  readonly costUnit: string;
  readonly capAmount: number;
  readonly actualAmount: number;
  readonly outstandingAmount: number;
  readonly availableAmount: number;
  readonly expiresAt: string;
  readonly blockers: readonly string[];
  readonly defaultAttemptMaxSpend?: number;
  readonly continuationCallMaxSpend?: number;
  readonly strategyMaxSpend?: Readonly<MonetaryStrategyMaxSpend>;
  readonly reservation: {
    readonly reservationId: string;
    readonly operationId: string;
    readonly maxAmount: number;
  };
}

export interface MonetaryUsageVerificationContext {
  readonly rootTaskId: string;
  readonly taskId: string;
  readonly reservationId: string;
  readonly operationKind: MonetaryOperationKind;
  readonly operationId: string;
  readonly authorizationId: string;
  readonly authorizationVersion: number;
  readonly costUnit: string;
  readonly reservedAmount: number;
  readonly reservedAt: string;
  readonly expiresAt: string;
}

export interface MonetaryUsageReceiptInput {
  readonly providerReceiptId: string;
  readonly costUnit: string;
  readonly reportedAmount?: number;
  readonly receiptData?: Readonly<Record<string, unknown>>;
}

/**
 * Trusted host-registered metering adapter.
 * Must independently validate provider-issued usage receipts without inventing zero cost
 * for missing/indeterminate usage or executing chargeable actions.
 */
export interface MonetaryMeteringAdapter {
  readonly name: string;
  verifyUsageReceipt(
    ctx: MonetaryUsageVerificationContext,
    receipt: MonetaryUsageReceiptInput,
    signal: AbortSignal,
  ): MonetaryUsageVerificationResult | Promise<MonetaryUsageVerificationResult>;
  readUsageReceipt?(
    ctx: MonetaryUsageVerificationContext,
    signal: AbortSignal,
  ): MonetaryUsageVerificationResult | Promise<MonetaryUsageVerificationResult>;
}

export interface TaskPlan {
  title: string;
  goal: string;
  phase: string;
  authScope: AuthScope;
  requiredResources?: string[];
  requiredCapabilities?: RequiredWorkerCapabilities;
  deliverableSpec: DeliverableSpec;
  context: Record<string, unknown>;
  approvalGate?: TaskApprovalGate;
  requiresVerification?: boolean;
  childPlanLimits?: ChildPlanLimits;
  reworkPolicy?: TaskReworkPolicy;
  /** Opt this ordinary read-only root into its trusted WorkPlugin's bounded follow-up. */
  verificationFollowUp?: true;
  continuation?: TaskContinuationPolicy;
  goalOwner?: GoalOwnerBinding;
  monetaryBudget?: TaskMonetaryBudgetConfig;
}

export interface WorkPluginAttemptView {
  attemptId: string;
  workerId: string;
  phase: string;
  status: string;
  dispatchedInputVersion: number;
  acceptedInputVersion: number;
  lastCheckpointId?: string;
}

/**
 * Read-only view of a Task passed to WorkPlugin hooks.
 */
export interface WorkPluginContext {
  taskId: string;
  pluginName: string;
  title: string;
  goal: string;
  phase: string;
  status: string;
  inputVersion: number;
  groupKey?: string;
  context: Record<string, unknown>;
  parent?: { taskId: string; inputVersion: number; childKey: string; kind?: "task" | "planning"; path?: string };
  attempts: WorkPluginAttemptView[];
  evidence: EvidenceRef[];
  /** Router-projected grant leases; not inferred from context. */
  capabilityGrants?: readonly CapabilityGrant[];
  /** Exact Router-persisted assignment binding; staged grants have none. */
  capabilityGrantBindings?: readonly {grantId:string;attemptId:string;workerId:string;boundAt:string;executionHandle?:string}[];
}

export interface WorkPluginEventProposal {
  action: "attach_evidence" | "update_input" | "ignore";
  substantive?: boolean;
  summary?: string;
  contextPatch?: Record<string, unknown>;
}

/** Durable metadata for an ordinary, committed result verification outcome. */
export interface MachineResultEvent {
  cursor: number;
  eventId: string;
  taskId: string;
  attemptId: string;
  inputVersion: number;
  verificationStatus: "verified" | "needs_review" | "rejected";
  recordedAt: string;
}

export interface MachineResultPage {
  events: MachineResultEvent[];
  /** Persist after processing the page; unchanged on an empty page. */
  nextCursor: number;
}

export interface VerificationDecision {
  status: "verified" | "needs_review" | "rejected" | "stale";
  summary: string;
  reasons: string[];
  continuationProgress?: ContinuationProgressEvidence;
}

export interface RejectedResult {
  readonly taskId: string;
  readonly goal: string;
  readonly phase: string;
  readonly attemptId: string;
  readonly inputVersion: number;
  readonly verification: { readonly status: "rejected"; readonly summary: string; readonly reasons: readonly string[] };
  readonly used: number;
  readonly remaining: number;
}

export type VerificationFollowUp =
  | { action: "rework"; instructions: string }
  | { action: "review"; summary: string; prompt: string };

export interface VerificationReview {
  readonly reason: "rework_budget_exhausted";
  readonly inputVersion: number;
  readonly used: number;
  readonly remaining: 0;
  readonly prompt: string;
}

/**
 * Domain workflow plugin running inside the Router process.
 * Defines business goals, grouping keys, authorization scope, event handling, and verification.
 */
export interface WorkPlugin {
  readonly name: string;
  readonly requiresVerification?: boolean;
  /** Trusted, synchronous and side-effect free. Rechecked at handoff. Return null to withhold. */
  followUpRejected?(result: RejectedResult): VerificationFollowUp | null;
  /** Trusted principal only. Synchronous, pure, fail-closed policy, called again at dispatch and acceptance.
   * Validate actor, exact permissions, decisionRef, revision and phase against authoritative host state. */
  authorizeCapabilityGrant?(context: WorkPluginContext, grant: CapabilityGrant): boolean;
  /** Opt in to authenticated axon.child_review events from these source labels. onEvent must accept each review. */
  readonly childReviewSources?: readonly string[];
  /** Synchronous, side-effect-free preference among children the Router currently considers ready. */
  rankReadyChildren?(ctx: ChildDispatchOrderContext): ChildDispatchPreference;
  /** Optional read-only advice. Do not treat its return value as instructions, permissions or result evidence. */
  getAttemptAdvice?(ctx: WorkPluginAttemptAdviceContext, signal: AbortSignal): readonly string[] | Promise<readonly string[]>;
  /** Optional read-only pre-start host authorization recheck for an already assigned DISPATCHING Attempt.
   * Must validate the original decision, scope, and revision against authoritative host state.
   * Must not mutate state, grant new permissions, or issue transferable capabilities. */
  recheckAttemptAuthorization?(
    ctx: WorkPluginAttemptAuthorizationContext,
    signal: AbortSignal,
  ): WorkPluginAttemptAuthorizationResult | Promise<WorkPluginAttemptAuthorizationResult>;
  /** Read and decode the original immutable delivery through a trusted provider only. Never execute or retry the job. */
  readDeliveredResult?(binding: DeliveredResultBinding, signal: AbortSignal): DeliveredResultProof | null | Promise<DeliveredResultProof | null>;
  /** Separate explicit opt-in for independent native output recovery. The
   * provider must resolve exactly the immutable receipt and return the
   * independently normalized result, never invoke the original executor. */
  readNativeResult?(binding: DeliveredResultBinding, signal: AbortSignal): NativeResultProof | null | Promise<NativeResultProof | null>;
  matches(event: InboundEvent): boolean;
  deriveGroupKey(event: InboundEvent): string | undefined;
  createInitialPlan(event: InboundEvent): TaskPlan;
  onEvent?(
    ctx: WorkPluginContext,
    event: InboundEvent,
  ): WorkPluginEventProposal | Promise<WorkPluginEventProposal>;
  verifyResult(
    ctx: WorkPluginContext,
    result: AttemptResultPayload,
    taskInputVersion: number,
    /** A worker-ingress verification may time out. Cancel outstanding checks when signaled. */
    signal?: AbortSignal,
  ): VerificationDecision | Promise<VerificationDecision>;
}

/** Built by Router from the current assignment. No retrieval selectors come from the caller. */
export interface WorkPluginAttemptAdviceContext {
  readonly workerId: string;
  readonly taskId: string;
  readonly attemptId: string;
  readonly inputVersion: number;
  readonly dispatchedInputVersion: number;
  readonly title: string;
  readonly goal: string;
  readonly phase: string;
  readonly context: Readonly<Record<string, unknown>>;
  readonly authScope: Readonly<AuthScope>;
  readonly parent?: Readonly<{ taskId: string; inputVersion: number; childKey: string }>;
}

/** Built by Router from the current pre-start assignment. No selectors come from the caller. */
export interface WorkPluginAttemptAuthorizationContext {
  readonly workerId: string;
  readonly taskId: string;
  readonly attemptId: string;
  readonly inputVersion: number;
  readonly dispatchedInputVersion: number;
  readonly title: string;
  readonly goal: string;
  readonly phase: string;
  readonly context: Readonly<Record<string, unknown>>;
  readonly authScope: Readonly<AuthScope>;
  readonly deliverableSpec: Readonly<DeliverableSpec>;
  readonly priorAttempt?: Readonly<PriorAttemptBinding>;
  readonly parent?: Readonly<{ taskId: string; inputVersion: number; childKey: string }>;
}

/** Identifies one failed handoff within one original execution. Caller text is not evidence. */
export interface DeliveredResultBinding extends DeliveredResultReceipt {
  taskId: string;
  attemptId: string;
  workerId: string;
  parent?: { taskId: string; inputVersion: number; childKey: string; planSha256: string };
}

/**
 * A trusted provider attests successful delivery and a decode-only failure for the full binding.
 * Decode the exact returned original bytes. Router checks the digest and independently runs verifyResult.
 * Return null when provider identity, successful delivery, or the decode-only failure cannot be established.
 */
export interface DeliveredResultProof {
  outcome: "delivered_decode_failure";
  binding: DeliveredResultBinding;
  originalBytes: Uint8Array;
  result: AttemptResultPayload;
}

export interface NativeResultProof {
  outcome: "native_unresolved";
  binding: DeliveredResultBinding;
  originalBytes: Uint8Array;
  /** Independent normalization emits strict semantic input only. The Router
   * binds the actual input version and evaluates its usual verifier. */
  result: unknown;
}

export type NotificationKind =
  | "result_ready"
  | "review_required"
  | "needs_input"
  | "anomaly"
  | "unknown_state"
  | "stale_result";

export interface NotificationPayload {
  idempotencyKey: string;
  taskId: string;
  attemptId?: string;
  kind: NotificationKind;
  summary: string;
  /** Present only for a Router-issued review_required handoff. */
  review?: VerificationReview;
  details?: Record<string, unknown>;
  /** Actionable notifications share this correlation ID with their recovery update. */
  attention?: {
    incidentId: string;
    stage: "escalated" | "updated" | "recovered";
  };
}

export type NotificationSignalKind =
  | "progress_stall"
  | "unknown_execution"
  | "failed_execution"
  | "dispatch_blocked"
  | "cancel_unsupported"
  | "diagnostic";

export interface NotificationSignal {
  id: string;
  kind: NotificationSignalKind;
  summary: string;
  observedAt: string;
}

export interface NotificationDecisionContext {
  /** The current task/phase, not the snapshot that generated a diagnostic. */
  task: { taskId: string; inputVersion: number; phase: string; status: string };
  now: string;
  firstObservedAt: string;
  /** Only signals that are still relevant to the current task state. */
  signals: readonly NotificationSignal[];
}

export type NotificationDecision =
  | { action: "silent" | "aggregate" }
  | { action: "escalate"; reason?: string; recommendation?: string; actions?: readonly string[] };

/** Advisory only: this synchronous policy cannot authorize or execute recovery actions. */
export interface NotificationPolicy {
  readonly name: string;
  matches?(context: NotificationDecisionContext): boolean;
  decide(context: NotificationDecisionContext): NotificationDecision;
}

/**
 * Unified result & decision notifier (CLI, IM card, webhook, etc.).
 */
export interface Notifier {
  readonly name: string;
  notify(payload: NotificationPayload): Promise<void>;
}

export type DecisionTriggerKind =
  | "task_created"
  | "user_directive"
  | "child_state_changed"
  | "worker_result"
  | "goal_owner_review"
  | "goal_arbitration"
  | "goal_parent_local_decision"
  | "goal_parent_native_review"
  | "goal_root_native_local_decision"
  | "external_event"
  | "timer_expired";

export type DecisionActionKind =
  | "wait_approval"
  | "dispatch_children"
  | "dispatch_phase"
  | "rework"
  | "reverify_result"
  | "schedule_timer"
  | "notify"
  | "complete_task"
  | "noop";

export interface DecisionTriggerInfo {
  triggerId: string;
  kind: DecisionTriggerKind;
  occurredAt: string;
  summary?: string;
  payload?: Record<string, unknown>;
}

export interface DecisionPolicyLatestResult {
  attemptId: string;
  inputVersion: number;
  payload: AttemptResultPayload;
  verification?: VerificationDecision;
}

export interface DecisionPolicyChildView {
  key: string;
  taskId: string;
  /** "planning" nodes only plan and aggregate; Workers receive leaf "task" nodes. */
  kind: "task" | "planning";
  /** Slash path from the tree root's plan, e.g. "a/t". */
  path: string;
  status: string;
  inputVersion: number;
  dependsOn: string[];
  /** Scheduler-attached read-only metadata, or null when the plan set none. */
  metadata: ChildTaskMetadata | null;
  blockers: string[];
  /** Leaf: current result independently verified. Planning: every child satisfied. */
  satisfied: boolean;
  activeAttemptId: string | null;
  startReceipts?: ChildStartReceipt[];
  writeResources?: ChildWriteResources;
  inputRequestId: string | null;
  approvalPending: boolean;
  verification: {
    attemptId: string;
    status: VerificationDecision["status"];
  } | null;
}

/** A read-only scheduling snapshot for one current native child plan. */
export interface ChildDispatchOrderContext {
  readonly parentTaskId: string;
  readonly parentInputVersion: number;
  readonly children: ReadonlyArray<Readonly<Omit<DecisionPolicyChildView, "dependsOn" | "blockers" | "verification">> & {
    readonly dependsOn: readonly string[];
    readonly blockers: readonly string[];
    readonly verification: Readonly<NonNullable<DecisionPolicyChildView["verification"]>> | null;
  }>;
  readonly limits: Readonly<ChildPlanLimits>;
  readonly startsRemaining: number | null;
  readonly concurrencyUsed: number;
  /** Only these keys may be ranked. Matching Workers and all dispatch guards are checked separately. */
  readonly readyKeys: readonly string[];
}

/** Unlisted ready keys remain eligible in their original queue order. */
export interface ChildDispatchPreference {
  readonly order: readonly string[];
  readonly reason: string;
}

export interface DecisionPolicyContext {
  trigger: DecisionTriggerInfo;
  task: WorkPluginContext & {
    authScope: AuthScope;
    activeAttemptId: string | null;
    approvedKeys: string[];
    revokedActions: DecisionActionKind[];
    pendingApproval?: TaskApprovalGate;
  };
  allowedActions: DecisionActionKind[];
  childPlan?: { inputVersion: number; children: DecisionPolicyChildView[] };
  latestResult?: DecisionPolicyLatestResult;
  reworkBudget?: TaskReworkBudgetView;
  monetaryBudget?: MonetaryBudgetSummary;
}

/**
 * One required node in a bounded, recursive Router goal tree.
 *
 * A "task" node (the default) is an executable leaf dispatched to a Worker.
 * A "planning" node is never dispatched: it either carries an inline
 * `children` subtree admitted atomically with the rest of the tree, or it
 * receives its own DecisionPolicy triggers and proposes `dispatch_children`
 * for the next level later. A planning node completes only after every child
 * is satisfied; a leaf is satisfied only by independent verification of its
 * current result.
 *
 * `dependsOn` references: a sibling key ("t"), a path from the submitted
 * plan root ("/a/t", for cross-subtree dependencies), or an existing node in
 * the same tree by stable task ID ("task:<taskId>"). Dependencies release
 * only on the bound node's current-version satisfaction.
 */
/**
 * Schema-constrained, read-only execution metadata the scheduler attaches to
 * a child task. It is persisted with the child and delivered verbatim in
 * `TaskPacket.context.metadata` so a Worker never has to guess or self-report
 * its task type. It never modifies authorization: `phase`, `authScope`, and
 * `deliverableSpec` remain Router-validated. Values are short lowercase
 * identifiers (`taskKind`/`executionProfile`: `[a-z][a-z0-9_-]{0,31}`;
 * `evidenceContract`: `[a-z][a-z0-9_.-]{0,63}`); arbitrary objects, extra or
 * reserved fields, and oversized values are rejected at plan admission.
 * Omitting `metadata` entirely keeps the pre-metadata behavior.
 */
export interface ChildTaskMetadata {
  taskKind: string;
  executionProfile: string;
  evidenceContract?: string;
}

/** Exact canonical resource IDs, plus the latest safe assignment start time.
 * Potentially exposed work holds the reservation until a definitive terminal
 * outcome even after this deadline. */
export interface ChildWriteResources {
  resources: string[];
  startBefore: string;
}

export interface ChildStartBudgetProof {
  parentTaskId: string;
  parentInputVersion: number;
  planSha256: string;
  limits: ChildPlanLimits;
  startsUsed: number;
  startsRemaining: number | null;
  concurrencyUsed: number;
}

/** Immutable receipt of an atomic assignment reservation, not a claim that external work started. */
export interface ChildStartReceipt {
  operationId: string;
  taskId: string;
  attemptId: string;
  inputVersion: number;
  workerId: string;
  assignmentId: string;
  reservedAt: string;
  outcome: "reserved";
  budgets: ChildStartBudgetProof[];
  writeLease?: ChildWriteResources;
}

export interface ChildTaskSpec {
  key: string;
  title: string;
  goal: string;
  phase: string;
  kind?: "task" | "planning";
  dependsOn?: string[];
  authScope: AuthScope;
  deliverableSpec: DeliverableSpec;
  approvalPrompt?: string;
  /** May only tighten the inherited owner's review lease, never supply an owner. */
  ownerReviewBefore?: string;
  /** Request inspect-only handoff on just this admitted edge; requires the owning root capability. */
  ownerHandoffToParent?: boolean;
  /** Planning edge only: explicitly approve review of an exhausted local start cap and one next-parent note. */
  ownerParentStopHandoff?: boolean;
  metadata?: ChildTaskMetadata;
  /** Optional exclusive write-resource start contract (leaf only). */
  exclusiveWriteResources?: ChildWriteResources;
  /** Optional per-child maximum spend reservation against the root monetary envelope (leaf only). */
  monetaryMaxSpend?: MonetaryMaxSpendSpec;
  reworkPolicy?: TaskReworkPolicy;
  /** Inline subtree; planning nodes only. */
  children?: ChildTaskSpec[];
  /** Ceilings for this planning node's own plan; can only tighten ancestor limits. */
  childPlanLimits?: ChildPlanLimits;
}

export interface DecisionProposal {
  action: DecisionActionKind;
  expectedInputVersion: number;
  reason: string;
  idempotencyKey?: string;
  children?: ChildTaskSpec[];
  /** Can tighten, but never raise, the WorkPlugin ceilings. */
  childPlanLimits?: ChildPlanLimits;
  nextPhase?: {
    phase: string;
    goal: string;
    authScope?: AuthScope;
    requiredResources?: string[];
    deliverableSpec?: DeliverableSpec;
    contextPatch?: Record<string, unknown>;
  };
  reworkInstructions?: string;
  reverify?: {
    attemptId: string;
    expectedInputVersion: number;
  };
  approvalPrompt?: {
    approvalKey?: string;
    prompt: string;
    requiredForActions?: DecisionActionKind[];
  };
  timer?: {
    timerKey?: string;
    delayMs?: number;
    fireAt?: string;
    reason: string;
    payload?: Record<string, unknown>;
  };
  notification?: {
    summary: string;
    kind?: Exclude<NotificationKind, "review_required">;
  };
}

/**
 * Pluggable Router-side decision policy turning task triggers into structured, Router-verified
 * next-step proposals. Rule-based by default (zero LLM dependency).
 */
export interface DecisionPolicy {
  readonly name: string;
  matches?(ctx: DecisionPolicyContext): boolean;
  decide(
    ctx: DecisionPolicyContext,
  ): DecisionProposal | Promise<DecisionProposal>;
}

/**
 * Registration surface exposed to Router-side plugins.
 */
export interface PluginContext {
  registerSource(source: SourceAdapter): void;
  registerWorkPlugin(plugin: WorkPlugin): void;
  registerNotifier(notifier: Notifier): void;
  registerNotificationPolicy?(policy: NotificationPolicy): void;
  registerDecisionPolicy?(policy: DecisionPolicy): void;
  registerContinuationExecutor?(executor: ContinuationExecutor): void;
  /** Only a host-principal installation may register an arbiter. */
  registerGoalArbiter?(arbiter: GoalArbiter): void;
  registerGoalParentDecisionHandler?(handler: GoalParentDecisionHandler): void;
  /** Explicit host-principal adapter, never part of generic notifier fan-out. */
  registerGoalDecisionNotifier?(notifier: Notifier): void;
  registerGoalParentNativeVerifier?(verifier: GoalParentNativeVerifier): void;
  /** Only a host-principal installation may register a trusted monetary metering adapter. */
  registerMonetaryMeteringAdapter?(adapter: MonetaryMeteringAdapter): void;
}

export interface AxonPlugin {
  readonly name: string;
  register(ctx: PluginContext): void | Promise<void>;
}
