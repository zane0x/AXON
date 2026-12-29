import type {
  ActiveExecutionSummary,
  AgentCheckpoint,
  AgentProgressMarker,
  AttemptAppendInputMessage,
  AttemptQueryMessage,
  AttemptResultPayload,
  DeliveredResultReceipt,
  EvidenceRef,
  ExecutionState,
  RouterToWorkerMessage,
  TaskPacket,
  WorkerOriginal,
  WorkerAttemptAdviceResponse,
  WorkerAttemptAuthorizationDenyReason,
  WorkerAttemptAuthorizationResponse,
  WorkerCapabilities,
  WorkerMessageAckStage,
  WorkerToRouterMessage,
} from "../protocol/index.js";
import type {
  AttemptResultSubmitter,
  SemanticHostProvenance,
} from "./semantic-result.js";

export type WorkerAttemptAuthorizationCheckResult =
  | {
      readonly allowed: true;
      readonly status: "allowed";
      readonly response: WorkerAttemptAuthorizationResponse;
    }
  | {
      readonly allowed: false;
      readonly status: "denied" | "not_configured" | "unavailable" | "conflict" | "rejected_response";
      readonly reason?: WorkerAttemptAuthorizationDenyReason;
      readonly response?: WorkerAttemptAuthorizationResponse;
    };

export interface WorkerExecutionCallbacks {
  /** Stop tracking this execution only after the Router commits the wait. */
  commitAgentObservationWait?(inputVersion: number, checkpointId: string, checkpoint: AgentCheckpoint,
    signal: AbortSignal): Promise<boolean>;
  /** Wait for a durable Router receipt for this exact progress marker. */
  commitAgentProgress?(marker: AgentProgressMarker, signal: AbortSignal): Promise<void>;
  /** One authorized original for this assignment and its current version. */
  readAgentOriginal?(version: number, revision: number, signal: AbortSignal): Promise<WorkerOriginal["original"]>;
  /** On demand, for this assignment only. Null means unavailable from Router; does not grant authorization. */
  readAttemptAdvice?(): Promise<WorkerAttemptAdviceResponse | null>;
  /** On demand, point-in-time read-only recheck before starting the first external operation for this assignment. */
  recheckAttemptAuthorization?(opts?: { signal?: AbortSignal }): Promise<WorkerAttemptAuthorizationCheckResult>;
  /** Attempt-bound semantic result submission handle managed by Worker SDK. */
  readonly resultSubmitter: AttemptResultSubmitter;
  /** True only when Router opted this exact assignment into protected native recovery. */
  readonly nativeResultRecoveryEnabled?: true;
  /** Check the exact active handle and input before extracting or retaining native evidence. */
  assertNativeOutputBinding?(externalJobId: string): void;
  reportStarted(executionHandle?: string): Promise<void>;
  reportProgress(opts: {
    checkpointId?: string;
    summary?: string;
    evidence?: EvidenceRef[];
    executionHandle?: string;
  }): Promise<void>;
  requestInput(opts: {
    requestId?: string;
    kind: "clarification" | "permission" | "decision";
    prompt: string;
    options?: string[];
    agentCheckpoint?: AgentCheckpoint;
  }): Promise<void>;
  /** Optionally stay available for amendments until the Router acknowledges
   * this submission. Acknowledgement alone says nothing about verification. */
  deliverResult(result: AttemptResultPayload, options?: { waitForAck?: boolean }): Promise<void>;
  /** Adapter attests execution ended, but no semantic result could be established. */
  reportUnresolvedResult?(receipt: DeliveredResultReceipt): Promise<"queued"|"recorded"|"unavailable">;
  reportFailed(error: string, decodeFailureReceipt?: DeliveredResultReceipt): Promise<void>;
}

export interface AppendInputPayload {
  taskId: string;
  attemptId: string;
  inputVersion: number;
  content: string;
  substantive: boolean;
  inReplyToRequestId?: string;
  /** Retire the correlated question without treating the new input as its answer. */
  agentQuestionCorrection?: true;
  /** A subscribed observation is evidence, never an answer or correction. */
  observationRevision?: number;
  /** Optional on manual/test literals for backward compatibility; always present as a
   * non-writable, non-configurable own property when delivered by `WorkerClient`. */
  readonly deliveryId?: string;
  /** Updated semantic result submitter bound to this appended inputVersion. */
  readonly resultSubmitter?: AttemptResultSubmitter;
}

/** Narrowed delivered payload type for `WorkerClient` and explicit SDK consumers that
 * require non-optional `deliveryId`. `WorkerAdapter.appendInput` continues to accept
 * `AppendInputPayload` so existing direct callback callers compile unchanged. */
export interface DeliveredAppendInputPayload extends AppendInputPayload {
  /** Stable, SDK-owned read-only outbound delivery identifier from the Router
   * `attempt.append_input` envelope (`messageId`). Distinct deliveries with identical
   * content receive distinct IDs; redeliveries of an unacknowledged envelope preserve
   * the same ID. Opaque and never derived from plaintext, actor IDs, or ingress secrets. */
  readonly deliveryId: string;
}

export interface AppendInputResult {
  stage: WorkerMessageAckStage;
  detail?: string;
}

export interface QueryAttemptResult {
  found: boolean;
  querySupported: boolean;
  executionHandle?: string;
  state?: ExecutionState;
  inputVersion?: number;
  lastCheckpointId?: string;
  result?: AttemptResultPayload;
  /** Original handoff marker, only for a found, query-supported failed execution, or completed native unresolved execution. Not proof. */
  decodeFailureReceipt?: DeliveredResultReceipt;
}

export interface CancelAttemptResult {
  status: "cancel_requested" | "cancel_confirmed" | "unsupported" | "not_found";
  detail?: string;
}

export interface WorkerAttemptRef {
  taskId: string;
  attemptId: string;
  executionHandle?: string;
}

export interface WorkerActiveAttemptState {
  taskId: string;
  observationWaitId?: string;
  executionHandle?: string;
  terminal: boolean;
  /** Durable attempt.result messageId per inputVersion, shared across direct delivery and query recovery. */
  resultMessageIds?: Record<string, string>;
  inputVersion?: number;
  latestKnownInputVersion?: number;
  cancelRequested?: boolean;
  supersededByAttemptId?: string;
  failed?: boolean;
  nativeUnresolvedReceipt?: DeliveredResultReceipt;
  nativeUnresolvedDelivery?: "queued" | "recorded" | "unavailable";
  nativeResultRecoveryEnabled?: true;
}

export interface WorkerSubmittedResultRecord {
  taskId: string;
  attemptId: string;
  inputVersion: number;
  resultMessageId: string;
  payloadCanonical: string;
  payload: AttemptResultPayload;
  hostProvenance?: SemanticHostProvenance;
}

export interface WorkerPersistedState {
  outbox: WorkerToRouterMessage[];
  seenInbound: Record<string, WorkerToRouterMessage[]>;
  activeAttempts: Record<string, WorkerActiveAttemptState>;
  abortedAttempts?: string[];
  submittedResults?: Record<string, WorkerSubmittedResultRecord>;
}

/**
 * Optional persistent store for WorkerClient outbox, inbound dedup cache, and active attempts
 * across Worker process restarts.
 */
export interface WorkerStateStore {
  load(): WorkerPersistedState | null;
  save(state: WorkerPersistedState): void;
}

/**
 * Worker-side runtime adapter contract.
 * Implementations run on the Worker side (local or remote) and talk to Router over protocol.
 */
export interface WorkerAdapter {
  readonly capabilities: WorkerCapabilities;
  listActiveExecutions?():
    | ActiveExecutionSummary[]
    | Promise<ActiveExecutionSummary[]>;
  startAttempt(
    packet: TaskPacket,
    callbacks: WorkerExecutionCallbacks,
  ): Promise<{
    accepted: boolean;
    executionHandle?: string;
    reason?: string;
    /** Set only if the dynamic check failed before any external action or submission. */
    rejectionCode?: "dynamic_resources_unavailable";
    /** Only when rejecting before any execution, submission or lifecycle callbacks. */
    preExecutionRejected?: true;
  }>;
  /**
   * Re-attaches live execution callbacks to an already-running execution recovered after a
   * Worker adapter process restart (via attempt.query or duplicate attempt.assign).
   */
  attachAttempt?(
    ref: WorkerAttemptRef,
    callbacks: WorkerExecutionCallbacks,
  ): void | Promise<void>;
  /** Reattach a confirmed read-only question only. Never start or replay work here. */
  restoreWaiting?(wait: NonNullable<AttemptQueryMessage["agentWait"]>, callbacks: WorkerExecutionCallbacks): boolean;
  /** Reserve only. Launch exclusively after the live Router confirms the release. */
  prepareObservation?(message: AttemptAppendInputMessage, callbacks: WorkerExecutionCallbacks):
    ((approved: boolean) => void) | undefined;
  /** Reserve only. Execute exclusively after finish(true) on the same connection. */
  prepareProgress?(value: NonNullable<AttemptQueryMessage["agentProgress"]>, callbacks: WorkerExecutionCallbacks):
    { instanceId: string; finish(approved: boolean): void } | undefined;
  appendInput?(payload: AppendInputPayload): Promise<AppendInputResult>;
  queryAttempt?(
    attemptId: string,
    executionHandle?: string,
  ): Promise<QueryAttemptResult>;
  cancelAttempt?(
    attemptId: string,
    reason: string,
  ): Promise<CancelAttemptResult>;
}

export interface WorkerClientTransportHooks {
  /** Return false to simulate dropping an outbound message before it hits the wire. */
  onBeforeSend?(
    msg: WorkerToRouterMessage,
  ): boolean | void | Promise<boolean | void>;
  /** Return false to simulate dropping an inbound message before processing. */
  onBeforeReceive?(
    msg: RouterToWorkerMessage,
  ): boolean | void | Promise<boolean | void>;
}

export interface WorkerClientOptions {
  workerId: string;
  routerUrl: string;
  authToken: string;
  adapter: WorkerAdapter;
  stateStore?: WorkerStateStore;
  /** Opt-in: require a live Router-mediated host authorization recheck to return allowed before calling startAttempt. Defaults to false. */
  requirePreStartAuthorization?: boolean;
  /** Defaults to true. Pending reconnects keep Node alive until stopped. */
  autoReconnect?: boolean;
  reconnectDelayMs?: number;
  hooks?: WorkerClientTransportHooks;
  tls?: {
    ca?: string | Buffer;
    rejectUnauthorized?: boolean;
  };
}
