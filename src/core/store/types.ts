import type { CapabilityGrant, CapabilityGrantRevoke, MonetaryOperationKind, MonetaryStrategyMaxSpend } from "../../protocol/index.js";
import type { RecoverDispatchRejectionRequest, RecoverDispatchRejectionReceipt } from "../../protocol/index.js";
import type { ScopedInputStore } from "../router/conversation-input.js";
import type { EventTriageStore } from "../router/event-triage.js";
import type {
  AttemptResultPayload,
  AuthScope,
  DeliverableSpec,
  EvidenceRef,
  GrantChildPlanStartsRequest,
  RebindTaskRequest,
  WorkerCapabilities,
} from "../../protocol/index.js";
import type {
  ChildPlanLimits,
  ChildStartReceipt,
  DecisionTriggerKind,
  DeliveredResultBinding,
  NotificationKind,
  RequiredWorkerCapabilities,
  TaskReworkPolicy,
  TaskContinuationPolicy,
  TrustedGoalPrincipal,
  GoalOwnerBinding,
  GoalCounterevidence,
  GoalParentHandoffSummary,
  GoalParentNativeHandoffSummary,
  GoalParentNativeReviewInput,
  ContinuationRecovery,
  VerificationDecision,
} from "../../sdk/index.js";

export type TaskStatus =
  | "OPEN"
  | "DISPATCHING"
  | "RUNNING"
  | "WAITING_INPUT"
  | "NEEDS_RECONCILE"
  | "UNKNOWN"
  | "VERIFYING"
  | "COMPLETED"
  | "FAILED"
  | "CANCELLED";

export type AttemptStatus =
  | "PENDING_DISPATCH"
  | "DISPATCHING"
  | "RUNNING"
  | "WAITING_INPUT"
  | "NEEDS_RECONCILE"
  | "UNKNOWN"
  | "CANCEL_REQUESTED"
  | "CANCELLED"
  | "COMPLETED"
  | "FAILED";

export type EventRoutingStatus = "PENDING" | "ROUTED" | "IGNORED";

export interface EventRecord {
  eventId: string;
  source: string;
  kind: string;
  occurredAt: string;
  dedupKey: string | null;
  groupKey: string | null;
  subscriptionKey: string | null;
  payloadJson: string;
  rawText: string | null;
  taskId: string | null;
  routingStatus: EventRoutingStatus;
  createdAt: string;
}

export interface TaskRecord {
  taskId: string;
  pluginName: string;
  title: string;
  goal: string;
  phase: string;
  status: TaskStatus;
  inputVersion: number;
  groupKey: string | null;
  requiredResourcesJson: string;
  requiredCapabilitiesJson: string;
  authScopeJson: string;
  contextJson: string;
  deliverableSpecJson: string;
  activeAttemptId: string | null;
  pendingInputRequestJson: string | null;
  approvalGateJson?: string | null;
  approvedKeysJson?: string;
  revokedActionsJson?: string;
  createdAt: string;
  updatedAt: string;
}

export type TaskTriggerStatus = "PENDING" | "PROCESSED" | "FAILED";

export interface TaskTriggerRecord {
  triggerId: string;
  taskId: string;
  kind: DecisionTriggerKind;
  dedupKey: string | null;
  summary: string | null;
  payloadJson: string;
  status: TaskTriggerStatus;
  error: string | null;
  createdAt: string;
  updatedAt: string;
}

export type TaskTimerStatus = "SCHEDULED" | "FIRED" | "CANCELLED";

export interface TaskTimerRecord {
  timerId: string;
  timerKey: string;
  taskId: string;
  fireAt: string;
  reason: string;
  payloadJson: string;
  status: TaskTimerStatus;
  createdAt: string;
  updatedAt: string;
}

export type TaskDecisionStatus =
  | "applied"
  | "rejected"
  | "stale"
  | "failed"
  | "duplicate";

export interface TaskDecisionRecord {
  decisionId: string;
  actionKey: string | null;
  triggerId: string;
  taskId: string;
  policyName: string;
  triggerKind: DecisionTriggerKind;
  inputVersion: number;
  proposedAction: string;
  status: TaskDecisionStatus;
  reason: string | null;
  payloadJson: string;
  error: string | null;
  createdAt: string;
}

export interface AttemptRecord {
  attemptId: string;
  taskId: string;
  workerId: string;
  phase: string;
  status: AttemptStatus;
  executionHandle: string | null;
  dispatchedInputVersion: number;
  acceptedInputVersion: number;
  packetJson: string;
  lastHeartbeatAt: string | null;
  lastProgressAt: string | null;
  lastCheckpointId: string | null;
  evidenceJson: string;
  resultJson: string | null;
  verificationJson: string | null;
  error: string | null;
  createdAt: string;
  updatedAt: string;
}

export interface SubscriptionRecord {
  subscriptionId: string;
  taskId: string;
  matchType: string;
  matchKey: string;
  active: boolean;
  createdAt: string;
}

export type MessageDirection = "outbound" | "inbound";

export type MessageDeliveryState =
  | "pending"
  | "sent"
  | "received"
  | "submitted"
  | "processed"
  | "duplicate"
  | "rejected"
  | "unsupported";

export interface MessageRecord {
  messageId: string;
  direction: MessageDirection;
  workerId: string;
  taskId: string | null;
  attemptId: string | null;
  msgType: string;
  payloadJson: string;
  deliveryState: MessageDeliveryState;
  detail: string | null;
  createdAt: string;
  updatedAt: string;
}

export interface WorkerRecord {
  workerId: string;
  runtime: string;
  capabilitiesJson: string;
  online: boolean;
  lastSeenAt: string;
  updatedAt: string;
}

export interface ArtifactRecord {
  artifactId: string;
  taskId: string;
  attemptId: string;
  kind: string;
  uri: string;
  summary: string | null;
  sha256: string | null;
  createdAt: string;
}

export type NotificationStatus = "pending" | "sent" | "failed" | "suppressed";

export interface NotificationBinding {
  inputVersion: number;
  phase: string;
}

export interface NotificationIncident extends NotificationBinding {
  incidentId: string;
  taskId: string;
  firstObservedAt: string;
  diagnosticKeys: string[];
}

/** Optionally implemented by stores supporting Router-side notification decisions. */
export interface NotificationIncidentStore {
  hasActive(): boolean;
  listActive(): NotificationIncident[];
  getActive(taskId: string): NotificationIncident | undefined;
  save(incident: NotificationIncident): void;
  close(incidentId: string): void;
  refreshPending(notificationId: string, summary: string, payloadJson: string, now: string): void;
  deliveredTo(notificationId: string): readonly string[];
  markDelivered(notificationId: string, notifier: string): void;
}

export interface NotificationRecord {
  notificationId: string;
  binding?: NotificationBinding;
  idempotencyKey: string;
  taskId: string;
  attemptId: string | null;
  kind: NotificationKind;
  summary: string;
  payloadJson: string;
  status: NotificationStatus;
  createdAt: string;
  updatedAt: string;
}

export interface PendingInputRequest {
  requestMessageId?: string;
  requestId: string;
  attemptId: string;
  kind: "clarification" | "permission" | "decision";
  prompt: string;
  options?: string[];
  requestedAt: string;
}

export interface ParsedTaskFields {
  requiredResources: string[];
  requiredCapabilities: RequiredWorkerCapabilities;
  authScope: AuthScope;
  context: Record<string, unknown>;
  deliverableSpec: DeliverableSpec;
}

export interface ParsedAttemptFields {
  evidence: EvidenceRef[];
  result: AttemptResultPayload | null;
  verification: VerificationDecision | null;
}

export interface ParsedWorkerFields {
  capabilities: WorkerCapabilities;
}

/**
 * Persistence abstraction for AXON Router control plane.
 * All state + outbound message/intent writes execute inside Store.transaction().
 */
export interface ChildPlanRecord {
  parentTaskId: string;
  parentInputVersion: number;
  specJson: string;
}

export interface ChildPlanSource {
  attemptId: string;
  inputVersion: number;
  snapshotSha256: string;
}

export interface ChildPlanControl {
  parentTaskId: string;
  parentInputVersion: number;
  limits: ChildPlanLimits;
  source: ChildPlanSource | null;
}

/** Durable, auditable operator start grant for one child plan generation. */
export interface ChildPlanStartGrant {
  parentTaskId: string;
  parentInputVersion: number;
  idempotencyKey: string;
  /** The exact normalized request, replayed verbatim for idempotent retries. */
  request: GrantChildPlanStartsRequest;
  planSha256: string;
  /** Effective limits after the grant was applied. */
  limits: ChildPlanLimits;
  startsUsed: number;
  grantedAt: string;
}

export interface ChildPlanDispatch {
  attemptId: string;
  taskId: string;
  workerId: string;
  status: AttemptStatus;
  /** null for attempts from before handoff tracking was introduced. */
  exposed: boolean | null;
}

export interface ChildSlotRecord {
  parentTaskId: string;
  parentInputVersion: number;
  childKey: string;
  taskId: string;
  dependenciesJson: string;
  approvalKey: string | null;
}

export interface ChildDispatchChoice {
  attemptId: string;
  taskId: string;
  parentInputVersion: number;
  selectedKey: string;
  readyKeys: string[];
  preferredKeys: string[];
  mode: "plugin" | "fifo" | "fallback" | "fairness";
  reason: string;
}

export interface DeliveredResultRecovery {
  binding: DeliveredResultBinding;
  taskSnapshotSha256: string;
  nativeReviewer?: {principalId:string;revision:string};
  /** Protected native handoff uses normal semantic result lifecycle on adoption. */
  nativeProtectionSha256?: string;
  nativeVerificationSnapshotSha256?: string;
  /** Exact post-adoption semantic context for every later nonterminal review. */
  nativeAdoptionSnapshotSha256?: string;
  nativeReviewClaim?: {id:string;expiresAtMs:number};
  nativeNextAction?: "verify_original"|"adopt_verified"|"adopt_reviewed"|"restore_provider_and_retry_same_request"|"cancel_or_supersede";
  originalFailure: { messageId: string; error: string; at: string };
  status: "eligible" | "pending" | "verified" | "reviewed" | "rejected" | "stale" | "adopted";
  request?: { id: string; by: string; reason: string; at: string };
  verification?: VerificationDecision;
  result?: AttemptResultPayload;
  verifiedResultSha256?: string;
  outcomeReason?: string;
  decidedAt?: string;
  adoption?: { by: string; reason: string; at: string };
}

export interface TaskReworkBinding {
  inputVersion: number;
  phase: string;
  priorAttemptId: string;
  targetWorkerId: string;
  priorInputVersion: number;
  authScopeSha256: string;
  inputConstraintsSha256: string;
  mode: "pinned" | "rebound";
  rebound?: {
    idempotencyKey: string;
    mode: "release_worker_pin" | "reconfirm_same_worker";
    reason: string;
    at: string;
    previousWorkerId: string;
    previousAttemptId: string;
  };
  createdAt: string;
  updatedAt: string;
}

export interface TaskReworkRebindRecord {
  taskId: string;
  idempotencyKey: string;
  request: RebindTaskRequest;
  binding: TaskReworkBinding;
  reboundAt: string;
}

export interface ContinuationCallRecord {
  triggerId: string;
  taskId: string;
  rootTaskId: string;
  inputVersion: number;
  attemptId: string;
  snapshotSha256: string;
  state: "reserved" | "returned" | "reconcile_pending" | "rejected";
  proposalJson: string | null;
  expiresAtMs: number;
}

export interface ContinuationProgressRecord {
  selected: string;
  tried: string[];
  seenKeys: string[];
  progressFingerprint: string;
  stalledReworks: number;
  waiting: boolean;
  localReworks?: Record<string, number>;
}

export interface ContinuationStore {
  transaction<T>(fn: () => T): T;
  setContinuationPolicy(taskId: string, policy: TaskContinuationPolicy): void;
  getContinuationPolicy(taskId: string): TaskContinuationPolicy | undefined;
  getContinuationClock(taskId: string): number;
  observeContinuationClock(taskId: string, observedMs: number): void;
  countContinuationCalls(rootTaskId: string, state?: ContinuationCallRecord["state"]): number;
  getContinuationCall(triggerId: string): ContinuationCallRecord | undefined;
  findUnresolvedContinuation(snapshot: Pick<ContinuationCallRecord, "taskId" | "attemptId" | "inputVersion" | "snapshotSha256">, exceptTriggerId?: string): ContinuationCallRecord | undefined;
  reserveContinuationCall(call: ContinuationCallRecord): void;
  markContinuationReturned(triggerId: string, proposalJson: string): boolean;
  markContinuationReconcilePending(triggerId: string): void;
  markContinuationRejected(triggerId: string): void;
  listExpiredContinuationReservations(nowMs: number): ContinuationCallRecord[];
  getContinuationProgress(taskId: string): ContinuationProgressRecord | undefined;
  putContinuationProgress(taskId: string, progress: ContinuationProgressRecord): void;
  getContinuationRecovery(taskId: string): ContinuationRecovery | undefined;
  putContinuationRecovery(taskId: string, recovery: ContinuationRecovery): void;
  clearContinuationRecovery(taskId: string): void;
}

export interface GoalOwnerRecord extends GoalOwnerBinding {
  revision: string;
  verifierPrincipalId: string;
  verifierRevision: string;
  arbiterRevision?: string;
  handoffToParent?: true;
  parentDecisionRevision?: string;
  rootDecisionNotifierRevision?: string;
  parentNativeRevision?: string;
  parentNativeApprovalKey?: string;
  parentNativeConfiguredStartCap?: number;
}

export interface GoalReviewCase {
  triggerId: string;
  taskId: string;
  inputVersion: number;
  phase: string;
  attemptId: string;
  /** Exact authoritative result and verification from the committed attempt. */
  snapshotSha256: string;
  evidenceSha256: string;
  /** Original verifier opinion is captured before later reverification can replace it. */
  opinionJson: string;
  authorityBinding: string;
  verifier: TrustedGoalPrincipal;
  owner: GoalOwnerRecord;
  parentHandoffEdge?: GoalParentHandoffEdge;
}

export interface GoalArbitrationRecord {
  triggerId: string;
  caseId: string;
  ownerProposalDigest: string;
  counterevidence: GoalCounterevidence;
}

export interface GoalParentHandoffEdge {
  parentTaskId: string;
  parentInputVersion: number;
  childKey: string;
  parentAuthority: string;
}

export interface GoalParentHandoffRecord extends GoalParentHandoffSummary {
  edge: GoalParentHandoffEdge;
  arbitrationTriggerId: string;
  disputeDigest: string;
}

export interface GoalParentDecisionJob {
  triggerId: string;
  caseId: string;
  parentTaskId: string;
  parentInputVersion: number;
  disputeDigest: string;
}

export interface GoalRootNativeDecisionJob {
  triggerId: string;
  assessmentId: string;
  rootTaskId: string;
  rootInputVersion: number;
  rootAuthority: string;
  receiptDigest: string;
}

export type GoalRootDecisionNoticeSource =
  | { kind: "root_arbitration"; caseId: string }
  | { kind: "root_parent_decision"; caseId: string }
  | { kind: "root_native_decision"; assessmentId: string };

export interface GoalRootDecisionNotice {
  key: string;
  rootTaskId: string;
  inputVersion: number;
  rootAuthority: string;
  source: GoalRootDecisionNoticeSource;
  sourceDigest: string;
  state: "ready" | "claimed" | "delivered" | "suppressed" | "indeterminate";
}

export interface GoalParentNativeAssessment {
  triggerId: string;
  sourceParentTaskId: string;
  sourceParentInputVersion: number;
  sourceParentPhase: string;
  sourceParentAuthority: string;
  localDecisionTriggerId: string; // Correlation only, never sent to the parent-native verifier.
  localCaseId: string; // Correlation only, not parent evidence or attempt identity.
  parentOwnFactDigest: string;
  stop: GoalParentNativeReviewInput["stop"];
  edge: GoalParentHandoffEdge;
  reviewBefore: string;
}

export interface GoalParentNativeHandoffRecord extends GoalParentNativeHandoffSummary {
  edge: GoalParentHandoffEdge;
  factDigest: string;
}

/** Internal durable proof only; not projected into generic notification/journal records. */
export interface DeferredGoalVerification {
  snapshot: string;
  final: "verified" | "rejected" | null;
}

export interface GoalOwnerStore {
  getDeferredVerification?(attemptId: string): DeferredGoalVerification | undefined;
  putDeferredVerification?(attemptId: string, record: DeferredGoalVerification): void;
  authorityRevision(taskId: string): number;
  advanceAuthorityRevision(taskId: string): void;
  setBinding(taskId: string, owner: GoalOwnerRecord): void;
  getBinding(taskId: string): GoalOwnerRecord | undefined;
  insertCase(reviewCase: GoalReviewCase): void;
  insertArbitration(arbitration: GoalArbitrationRecord): void;
  getArbitration(triggerId: string): GoalArbitrationRecord | undefined;
  getArbitrationForCase(caseId: string): GoalArbitrationRecord | undefined;
  insertParentHandoff(handoff: GoalParentHandoffRecord): void;
  getParentHandoff(caseId: string): GoalParentHandoffRecord | undefined;
  insertParentDecision(job: GoalParentDecisionJob): void;
  getParentDecision(triggerId: string): GoalParentDecisionJob | undefined;
  getParentDecisionForCase(caseId: string): GoalParentDecisionJob | undefined;
  insertParentNativeAssessment(record: GoalParentNativeAssessment): void;
  getParentNativeAssessment(triggerId: string): GoalParentNativeAssessment | undefined;
  insertParentNativeHandoff(record: GoalParentNativeHandoffRecord): void;
  getParentNativeHandoff(assessmentId: string): GoalParentNativeHandoffRecord | undefined;
  insertRootNativeDecision(job: GoalRootNativeDecisionJob): void;
  getRootNativeDecision(triggerId: string): GoalRootNativeDecisionJob | undefined;
  getRootNativeDecisionForAssessment(assessmentId: string): GoalRootNativeDecisionJob | undefined;
  listParentNativeHandoffs(parentTaskId: string, parentInputVersion: number): GoalParentNativeHandoffRecord[];
  insertRootDecisionNotice(notice: GoalRootDecisionNotice): void;
  getRootDecisionNotice(key: string): GoalRootDecisionNotice | undefined;
  advanceRootDecisionNotice(key: string, expected: GoalRootDecisionNotice["state"], next: GoalRootDecisionNotice["state"]): boolean;
  listParentHandoffs(parentTaskId: string, parentInputVersion: number): GoalParentHandoffRecord[];
  getCase(triggerId: string): GoalReviewCase | undefined;
  getLatestCase(taskId: string): GoalReviewCase | undefined;
}

export interface MachineResultJournal {
  append(event: Omit<import("../../sdk/index.js").MachineResultEvent, "cursor">): void;
  read(after?: number, limit?: number): import("../../sdk/index.js").MachineResultPage;
}

export interface DispatchNoStartProof {
  readonly attemptId: string;
  readonly taskId: string;
  readonly inboundId: string;
  readonly assignmentId: string;
  readonly generation: number;
  readonly version: number;
  readonly blockedTaskSha256: string;
  readonly attemptSha256: string;
}
export interface DispatchRecoveryStore {
  transaction<T>(fn: () => T): T;
  proof(attemptId: string): DispatchNoStartProof | undefined;
  insertProof(record: DispatchNoStartProof): void;
  invalidateProof(attemptId: string): void;
  hasRecoveredInput(taskId: string, inputVersion: number): boolean;
  recoveredDependencies(taskId: string, inputVersion: number): readonly string[];
  receipt(operatorId: string, taskId: string, key: string):
    { request: RecoverDispatchRejectionRequest; receipt: RecoverDispatchRejectionReceipt } | undefined;
  insertReceipt(operatorId: string, taskId: string, key: string,
    request: RecoverDispatchRejectionRequest, receipt: RecoverDispatchRejectionReceipt,
    dependencies: readonly string[]): void;
}

/** Append-only issuance, reservation and revocation; each fact has its own unique key. */
export interface CapabilityGrantRecord {
  grant: CapabilityGrant;
  binding?: { attemptId:string; workerId:string; boundAt:string };
  revocation?: { actorId:string; at:string; request:CapabilityGrantRevoke };
  invalidation?: {kind:"task_permission_revoked";at:string};
}
export interface CapabilityGrantStore {
  transaction<T>(fn:()=>T):T;
  get(grantId:string):CapabilityGrantRecord|undefined;
  list(taskId:string):CapabilityGrantRecord[];
  nominatedTask(attemptId:string):string|undefined;
  observeClock(taskId:string,nowMs:number):number;
  insert(grant:CapabilityGrant):void;
  bind(grantId:string,binding:NonNullable<CapabilityGrantRecord["binding"]>):void;
  revoke(grantId:string,revocation:NonNullable<CapabilityGrantRecord["revocation"]>):void;
  invalidate(grantId:string,invalidation:NonNullable<CapabilityGrantRecord["invalidation"]>):void;
}

export interface MonetaryAuthorizationRecord {
  rootTaskId: string;
  version: number;
  authorizationId: string;
  idempotencyKey: string;
  requestSha256: string;
  principalId: string;
  costUnit: string;
  capAmount: number;
  expiresAt: string;
  meteringAdapter: string;
  meteringPrincipalId: string;
  meteringRevision: string;
  defaultAttemptMaxSpend: number | null;
  continuationCallMaxSpend: number | null;
  strategyMaxSpendJson: string | null;
  status: "active" | "superseded" | "revoked";
  goalDigest: string;
  scopeDigest: string;
  issuedAt: string;
  issuedBy: string;
  reason: string | null;
  revokedAt: string | null;
  revokedBy: string | null;
  revokeReason: string | null;
  revokeDecisionRef: string | null;
  revokeIdempotencyKey: string | null;
  revokeRequestSha256: string | null;
}

export interface MonetaryReservationRecord {
  reservationId: string;
  rootTaskId: string;
  taskId: string;
  operationKind: MonetaryOperationKind;
  operationId: string;
  requestSha256: string;
  inputVersion: number;
  authorizationId: string;
  authorizationVersion: number;
  costUnit: string;
  reservedAmount: number;
  status: "reserved" | "reconcile_pending" | "settled" | "cancelled_unexposed";
  exposed: boolean;
  reservedAt: string;
  expiresAt: string;
  actualAmount: number | null;
  overrunAmount: number | null;
  providerReceiptId: string | null;
  receiptSha256: string | null;
  meteredAt: string | null;
  settledAt: string | null;
  provisionalAmount: number | null;
  provisionalReceiptId: string | null;
  provisionalMeteredAt: string | null;
  lateAfterExpiry: boolean;
  lateAfterRevocation: boolean;
  pendingReason: string | null;
  updatedAt: string;
}

export interface MonetaryReceiptEvidenceRecord {
  reservationId: string;
  rootTaskId: string;
  providerReceiptId: string;
  isFinal: boolean;
  receiptSha256: string;
  actualAmount: number;
  costUnit: string;
  meteredAt: string;
  recordedAt: string;
}

export interface MonetaryConflictRecord {
  conflictId: string;
  rootTaskId: string;
  reservationId: string;
  kind: "overrun" | "conflicting_receipt" | "currency_mismatch" | "duplicate_receipt";
  providerReceiptId: string | null;
  receiptSha256: string | null;
  incomingAmount: number | null;
  incomingCostUnit: string | null;
  incomingMeteredAt: string | null;
  detail: string;
  recordedAt: string;
  resolved: boolean;
}

export interface MonetaryBudgetStore {
  transaction<T>(fn: () => T): T;
  getLatestAuthorization(rootTaskId: string): MonetaryAuthorizationRecord | undefined;
  getAuthorizationVersion(rootTaskId: string, version: number): MonetaryAuthorizationRecord | undefined;
  getAuthorizationByIdempotencyKey(rootTaskId: string, idempotencyKey: string): MonetaryAuthorizationRecord | undefined;
  getRevocationByIdempotencyKey(rootTaskId: string, idempotencyKey: string): MonetaryAuthorizationRecord | undefined;
  listAuthorizations(rootTaskId: string): MonetaryAuthorizationRecord[];
  insertAuthorization(record: MonetaryAuthorizationRecord): void;
  markAuthorizationSuperseded(rootTaskId: string, version: number): boolean;
  revokeAuthorization(
    rootTaskId: string,
    version: number,
    revocation: {
      revokedAt: string;
      revokedBy: string;
      revokeReason: string;
      revokeDecisionRef: string;
      revokeIdempotencyKey: string;
      revokeRequestSha256: string;
    },
  ): boolean;
  getReservation(reservationId: string): MonetaryReservationRecord | undefined;
  getReservationByOperation(
    rootTaskId: string,
    operationKind: MonetaryOperationKind,
    operationId: string,
  ): MonetaryReservationRecord | undefined;
  findSettledByProviderReceipt(
    rootTaskId: string,
    providerReceiptId: string,
  ): MonetaryReservationRecord | undefined;
  getReceiptEvidence(
    reservationId: string,
    providerReceiptId: string,
    isFinal: boolean,
  ): MonetaryReceiptEvidenceRecord | undefined;
  findReceiptEvidenceByProviderId(
    rootTaskId: string,
    providerReceiptId: string,
  ): MonetaryReceiptEvidenceRecord | undefined;
  countReceiptEvidence(reservationId: string): number;
  insertReceiptEvidence(record: MonetaryReceiptEvidenceRecord): void;
  listReservations(rootTaskId: string): MonetaryReservationRecord[];
  insertReservation(record: MonetaryReservationRecord): void;
  markReservationExposed(reservationId: string, updatedAt: string): boolean;
  markReservationReconcilePending(reservationId: string, reason: string, updatedAt: string): boolean;
  markReservationCancelledUnexposed(reservationId: string, reason: string, updatedAt: string): boolean;
  recordProvisionalUsage(
    reservationId: string,
    provisional: {
      provisionalAmount: number;
      provisionalReceiptId: string;
      provisionalMeteredAt: string;
      updatedAt: string;
    },
  ): boolean;
  settleReservation(
    reservationId: string,
    settlement: {
      actualAmount: number;
      overrunAmount: number;
      providerReceiptId: string;
      receiptSha256: string;
      meteredAt: string;
      settledAt: string;
      lateAfterExpiry: boolean;
      lateAfterRevocation: boolean;
    },
  ): boolean;
  listConflicts(rootTaskId: string): MonetaryConflictRecord[];
  insertConflict(record: MonetaryConflictRecord): void;
  getClock(rootTaskId: string): number;
  observeClock(rootTaskId: string, observedMs: number): number;
}

export interface Store {
  readonly returns?: import("./return-channels.js").ReturnStore;
  readonly monetaryBudget?: MonetaryBudgetStore;
  readonly capabilityGrants?: CapabilityGrantStore;
  /** Optional atomic, private no-start rejection recovery; absent capability fails closed. */
  readonly dispatchRecovery?: DispatchRecoveryStore;
  readonly scopedInputs?: ScopedInputStore;
  readonly eventTriage?: EventTriageStore;
  readonly machineResults?: MachineResultJournal;
  readonly continuation?: ContinuationStore;
  readonly goalOwners?: GoalOwnerStore;
  transaction<T>(fn: () => T): T;
  close(): void;

  // Events
  getEventById(eventId: string): EventRecord | undefined;
  getEventByDedupKey(dedupKey: string): EventRecord | undefined;
  insertEvent(record: EventRecord): void;
  updateEventRouting(
    eventId: string,
    routingStatus: EventRoutingStatus,
    taskId: string | null,
  ): void;
  updateEventTaskId(eventId: string, taskId: string): void;
  listPendingEvents(): EventRecord[];
  listEventsByTask(taskId: string): EventRecord[];

  // Tasks
  getTask(taskId: string): TaskRecord | undefined;
  findOpenTaskByGroupKey(groupKey: string): TaskRecord | undefined;
  listTasks(): TaskRecord[];
  listOpenSchedulableTasks(): TaskRecord[];
  insertTask(record: TaskRecord): void;
  updateTask(
    taskId: string,
    patch: Partial<
      Pick<
        TaskRecord,
        | "title"
        | "goal"
        | "phase"
        | "status"
        | "inputVersion"
        | "requiredResourcesJson"
        | "authScopeJson"
        | "contextJson"
        | "deliverableSpecJson"
        | "activeAttemptId"
        | "pendingInputRequestJson"
        | "approvalGateJson"
        | "approvedKeysJson"
        | "revokedActionsJson"
        | "updatedAt"
      >
    >,
  ): void;

  // Router-owned child plan state, never sourced from mutable task context.
  getChildPlan(parentTaskId: string, parentInputVersion: number): ChildPlanRecord | undefined;
  listChildPlans(parentTaskId: string): ChildPlanRecord[];
  listActiveChildPlans(): ChildPlanRecord[];
  insertChildPlan(plan: ChildPlanRecord): void;
  setTaskChildPlanLimits(taskId: string, limits: ChildPlanLimits): void;
  getTaskChildPlanLimits(taskId: string): ChildPlanLimits | undefined;
  insertChildPlanControl(control: ChildPlanControl): void;
  getChildPlanControl(parentTaskId: string, parentInputVersion: number): ChildPlanControl | undefined;
  /** Optional start-grant capability; stores without it reject grants. */
  updateChildPlanControlLimits?(parentTaskId: string, parentInputVersion: number, limits: ChildPlanLimits): void;
  getChildPlanStartGrant?(parentTaskId: string, parentInputVersion: number, idempotencyKey: string): ChildPlanStartGrant | undefined;
  listChildPlanStartGrants?(parentTaskId: string, parentInputVersion: number): ChildPlanStartGrant[];
  insertChildPlanStartGrant?(grant: ChildPlanStartGrant): void;
  listChildPlanDispatches(parentTaskId: string, parentInputVersion: number): ChildPlanDispatch[];
  recordChildDispatch(attemptId: string): void;
  getDeliveredResultRecovery?(attemptId: string): DeliveredResultRecovery | undefined;
  getAdoptedDeliveredResultRecovery?(taskId: string, inputVersion: number): DeliveredResultRecovery | undefined;
  insertDeliveredResultRecovery?(record: DeliveredResultRecovery): void;
  updateDeliveredResultRecovery?(record: DeliveredResultRecovery): void;
  /** Serializes protected recovery claim acquisition across live Routers. */
  deliveredResultRecoveryTransaction?<T>(fn:()=>T):T;
  /** Optional audit capability; stores without it keep FIFO scheduling. */
  recordChildDispatchChoice?(choice: ChildDispatchChoice): void;
  getLatestChildDispatchChoice?(taskId: string): ChildDispatchChoice | undefined;
  getChildDispatchExposure(attemptId: string): boolean | null;
  setChildDispatchExposure(attemptId: string, exposed: boolean): void;
  /** Optional durable child-start receipt and exclusive scheduling capability. */
  childStarts?: {
    transaction<T>(fn: () => T): T;
    insert(receipt: ChildStartReceipt): void;
    get(operationId: string): ChildStartReceipt | undefined;
    list(taskId: string): ChildStartReceipt[];
    conflicts(resources: string[], includeUnleased?: boolean): string[];
    clock(now: number, observe?: boolean): number;
  };
  getChildSlot(taskId: string): ChildSlotRecord | undefined;
  listChildSlots(parentTaskId: string, parentInputVersion: number): ChildSlotRecord[];
  insertChildSlot(slot: ChildSlotRecord): void;

  // Stateful rework policy, binding & explicit rebind audit
  setTaskReworkPolicy(taskId: string, policy: TaskReworkPolicy & { followUpBinding?: string }): void;
  getTaskReworkPolicy(taskId: string): (TaskReworkPolicy & { followUpBinding?: string }) | undefined;
  upsertTaskReworkBinding(taskId: string, binding: TaskReworkBinding): void;
  getTaskReworkBinding(taskId: string): TaskReworkBinding | undefined;
  deleteTaskReworkBinding(taskId: string): void;
  getTaskReworkRebind(taskId: string, idempotencyKey: string): TaskReworkRebindRecord | undefined;
  listTaskReworkRebinds(taskId: string): TaskReworkRebindRecord[];
  insertTaskReworkRebind(record: TaskReworkRebindRecord): void;

  // Attempts
  getAttempt(attemptId: string): AttemptRecord | undefined;
  listAttemptsByTask(taskId: string): AttemptRecord[];
  listAttemptsByWorker(workerId: string): AttemptRecord[];
  listAttemptsByStatuses(statuses: AttemptStatus[]): AttemptRecord[];
  listActiveAttemptsForWorker(workerId: string): AttemptRecord[];
  insertAttempt(record: AttemptRecord): void;
  updateAttempt(
    attemptId: string,
    patch: Partial<
      Pick<
        AttemptRecord,
        | "status"
        | "executionHandle"
        | "dispatchedInputVersion"
        | "acceptedInputVersion"
        | "lastHeartbeatAt"
        | "lastProgressAt"
        | "lastCheckpointId"
        | "evidenceJson"
        | "resultJson"
        | "verificationJson"
        | "error"
        | "updatedAt"
      >
    >,
  ): void;

  // Subscriptions
  findActiveTaskIdBySubscription(
    matchType: string,
    matchKey: string,
  ): string | undefined;
  insertSubscription(record: SubscriptionRecord): void;
  listSubscriptionsByTask(taskId: string): SubscriptionRecord[];

  // Messages
  getMessage(messageId: string): MessageRecord | undefined;
  insertMessage(record: MessageRecord): void;
  updateMessageDelivery(
    messageId: string,
    deliveryState: MessageDeliveryState,
    detail: string | null,
    updatedAt: string,
  ): void;
  listPendingOutboundMessages(workerId: string): MessageRecord[];
  listMessagesByTask(taskId: string): MessageRecord[];

  // Workers
  getWorker(workerId: string): WorkerRecord | undefined;
  listWorkers(): WorkerRecord[];
  upsertWorker(record: WorkerRecord): void;
  markAllWorkersOffline(updatedAt: string): void;
  setWorkerOnline(workerId: string, online: boolean, updatedAt: string): void;

  // Artifacts
  insertArtifact(record: ArtifactRecord): void;
  listArtifactsByTask(taskId: string): ArtifactRecord[];

  // Notifications
  readonly notificationIncidents?: NotificationIncidentStore;
  getNotificationByIdempotencyKey(
    idempotencyKey: string,
  ): NotificationRecord | undefined;
  insertNotification(record: NotificationRecord): void;
  updateNotificationStatus(
    notificationId: string,
    status: NotificationStatus,
    updatedAt: string,
  ): void;
  listPendingNotifications(): NotificationRecord[];
  listNotificationsByTask(taskId: string): NotificationRecord[];

  // Decision Triggers, Timers & Audit
  getTriggerByDedupKey(dedupKey: string): TaskTriggerRecord | undefined;
  getTriggerById?(triggerId: string): TaskTriggerRecord | undefined;
  insertTrigger(record: TaskTriggerRecord): void;
  updateTriggerStatus(
    triggerId: string,
    status: TaskTriggerStatus,
    error: string | null,
    updatedAt: string,
  ): void;
  listPendingTriggers(): TaskTriggerRecord[];

  getTimerByKey(timerKey: string): TaskTimerRecord | undefined;
  upsertTimer(record: TaskTimerRecord): void;
  listDueTimers(nowIso: string): TaskTimerRecord[];
  updateTimerStatus(
    timerId: string,
    status: TaskTimerStatus,
    updatedAt: string,
  ): void;

  getDecisionByActionKey(actionKey: string): TaskDecisionRecord | undefined;
  insertDecision(record: TaskDecisionRecord): void;
  listDecisionsByTask(taskId: string): TaskDecisionRecord[];
  countAppliedReworks?(taskId: string): number;
}
