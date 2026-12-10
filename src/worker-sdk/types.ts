import type {
  ActiveExecutionSummary,
  AttemptResultPayload,
  EvidenceRef,
  ExecutionState,
  RouterToWorkerMessage,
  TaskPacket,
  WorkerCapabilities,
  WorkerMessageAckStage,
  WorkerToRouterMessage,
} from "../protocol/index.js";

export interface WorkerExecutionCallbacks {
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
  }): Promise<void>;
  deliverResult(result: AttemptResultPayload): Promise<void>;
  reportFailed(error: string): Promise<void>;
}

export interface AppendInputPayload {
  taskId: string;
  attemptId: string;
  inputVersion: number;
  content: string;
  substantive: boolean;
  inReplyToRequestId?: string;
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
}

export interface CancelAttemptResult {
  status: "cancel_requested" | "cancel_confirmed" | "unsupported" | "not_found";
  detail?: string;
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
  }>;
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
  autoReconnect?: boolean;
  reconnectDelayMs?: number;
  hooks?: WorkerClientTransportHooks;
  tls?: {
    ca?: string | Buffer;
    rejectUnauthorized?: boolean;
  };
}
