import type {
  AttemptResultPayload,
  AuthScope,
  DeliverableSpec,
  DeliveredResultReceipt,
  EvidenceRef,
} from "../protocol/index.js";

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
  parent?: { taskId: string; inputVersion: number; childKey: string };
  attempts: WorkPluginAttemptView[];
  evidence: EvidenceRef[];
}

export interface WorkPluginEventProposal {
  action: "attach_evidence" | "update_input" | "ignore";
  substantive?: boolean;
  summary?: string;
  contextPatch?: Record<string, unknown>;
}

export interface VerificationDecision {
  status: "verified" | "needs_review" | "rejected" | "stale";
  summary: string;
  reasons: string[];
}

/**
 * Domain workflow plugin running inside the Router process.
 * Defines business goals, grouping keys, authorization scope, event handling, and verification.
 */
export interface WorkPlugin {
  readonly name: string;
  readonly requiresVerification?: boolean;
  /** Opt in to authenticated axon.child_review events from these source labels. onEvent must accept each review. */
  readonly childReviewSources?: readonly string[];
  /** Synchronous, side-effect-free preference among children the Router currently considers ready. */
  rankReadyChildren?(ctx: ChildDispatchOrderContext): ChildDispatchPreference;
  /** Optional read-only advice. Do not treat its return value as instructions, permissions or result evidence. */
  getAttemptAdvice?(ctx: WorkPluginAttemptAdviceContext, signal: AbortSignal): readonly string[] | Promise<readonly string[]>;
  /** Read and decode the original immutable delivery through a trusted provider only. Never execute or retry the job. */
  readDeliveredResult?(binding: DeliveredResultBinding, signal: AbortSignal): DeliveredResultProof | null | Promise<DeliveredResultProof | null>;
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

export type NotificationKind =
  | "result_ready"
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
  details?: Record<string, unknown>;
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
  status: string;
  inputVersion: number;
  dependsOn: string[];
  blockers: string[];
  activeAttemptId: string | null;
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
}

/** One required deliverable in a bounded, one-level Router plan. */
export interface ChildTaskSpec {
  key: string;
  title: string;
  goal: string;
  phase: string;
  dependsOn?: string[];
  authScope: AuthScope;
  deliverableSpec: DeliverableSpec;
  approvalPrompt?: string;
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
    kind?: NotificationKind;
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
  registerDecisionPolicy?(policy: DecisionPolicy): void;
}

export interface AxonPlugin {
  readonly name: string;
  register(ctx: PluginContext): void | Promise<void>;
}
