import crypto from "node:crypto";
import type {
  ActiveExecutionSummary,
  AttemptResultPayload,
  EvidenceRef,
  ExecutionState,
  TaskPacket,
  WorkerCapabilities,
  WorkerMessageAckStage,
} from "../protocol/index.js";
import {
  type AppendInputPayload,
  type AppendInputResult,
  type CancelAttemptResult,
  type QueryAttemptResult,
  type WorkerAdapter,
  WorkerClient,
  type WorkerExecutionCallbacks,
} from "../worker-sdk/index.js";

export interface SimulatedExecution {
  packet: TaskPacket;
  executionHandle: string;
  state: ExecutionState;
  inputVersion: number;
  lastCheckpointId?: string;
  callbacks: WorkerExecutionCallbacks;
  appendedInputs: AppendInputPayload[];
  result?: AttemptResultPayload;
}

export interface SimulatedWorkerOptions {
  capabilities?: Partial<WorkerCapabilities>;
  mode?: "auto" | "controlled";
  autoCompleteDelayMs?: number;
  cancelConfirmMode?: "immediate" | "delayed";
  rejectStart?: boolean;
}

/**
 * Simulated WorkerAdapter built on top of axon/worker-sdk.
 * Used for CLI demos, cross-process tests, and deterministic failure-recovery tests.
 */
export class SimulatedWorkerAdapter implements WorkerAdapter {
  readonly capabilities: WorkerCapabilities;
  readonly executions = new Map<string, SimulatedExecution>();
  readonly startCounts = new Map<string, number>();
  totalStarts = 0;

  private readonly mode: "auto" | "controlled";
  private readonly autoCompleteDelayMs: number;
  private cancelConfirmMode: "immediate" | "delayed";
  private readonly rejectStart: boolean;

  constructor(opts: SimulatedWorkerOptions = {}) {
    this.capabilities = {
      runtime: opts.capabilities?.runtime ?? "simulated-runtime",
      resources: opts.capabilities?.resources ?? [],
      supportsAppendInput: opts.capabilities?.supportsAppendInput ?? true,
      supportsQuery: opts.capabilities?.supportsQuery ?? true,
      supportsCancel: opts.capabilities?.supportsCancel ?? true,
      supportsResume: opts.capabilities?.supportsResume ?? true,
      inputAckGranularity: opts.capabilities?.inputAckGranularity ?? "processed",
      maxConcurrency: opts.capabilities?.maxConcurrency ?? 4,
    };
    this.mode = opts.mode ?? "controlled";
    this.autoCompleteDelayMs = opts.autoCompleteDelayMs ?? 100;
    this.cancelConfirmMode = opts.cancelConfirmMode ?? "immediate";
    this.rejectStart = opts.rejectStart ?? false;
  }

  setCancelConfirmMode(mode: "immediate" | "delayed"): void {
    this.cancelConfirmMode = mode;
  }

  listActiveExecutions(): ActiveExecutionSummary[] {
    return [...this.executions.values()].map((ex) => ({
      attemptId: ex.packet.attemptId,
      executionHandle: ex.executionHandle,
      state: ex.state,
      inputVersion: ex.inputVersion,
      lastCheckpointId: ex.lastCheckpointId,
    }));
  }

  async startAttempt(
    packet: TaskPacket,
    callbacks: WorkerExecutionCallbacks,
  ): Promise<{ accepted: boolean; executionHandle?: string; reason?: string }> {
    if (this.rejectStart) {
      return { accepted: false, reason: "simulated rejection" };
    }

    const prev = this.startCounts.get(packet.attemptId) ?? 0;
    this.startCounts.set(packet.attemptId, prev + 1);
    this.totalStarts++;

    const executionHandle = `sim_${crypto.randomUUID().slice(0, 8)}`;
    const exec: SimulatedExecution = {
      packet,
      executionHandle,
      state: "running",
      inputVersion: packet.inputVersion,
      callbacks,
      appendedInputs: [],
    };
    this.executions.set(packet.attemptId, exec);

    if (this.mode === "auto") {
      setTimeout(() => {
        void this.runAutoScript(exec);
      }, this.autoCompleteDelayMs).unref();
    }

    return { accepted: true, executionHandle };
  }

  private async runAutoScript(exec: SimulatedExecution): Promise<void> {
    const isCancelled = () => (exec.state as ExecutionState) === "cancelled";
    if (isCancelled()) return;
    await exec.callbacks.reportStarted(exec.executionHandle);
    await exec.callbacks.reportProgress({
      checkpointId: "cp_1_inspect_stack",
      summary: "Inspected panic stack trace and matched service source location",
      executionHandle: exec.executionHandle,
      evidence: [
        {
          id: "ev_stack_1",
          kind: "stack_frame",
          source: "logs/panic.log:42",
          excerpt: `panic at ${String(exec.packet.context.topFrame ?? "handler.go:42")}`,
        },
      ],
    });
    exec.lastCheckpointId = "cp_1_inspect_stack";

    if (isCancelled()) return;
    const artifactDigest = crypto
      .createHash("sha256")
      .update(`${exec.packet.taskId}:${exec.packet.attemptId}`)
      .digest("hex");
    const result: AttemptResultPayload = {
      inputVersion: exec.inputVersion,
      conclusion: `Root cause identified in ${String(exec.packet.context.service ?? "service")}: nil pointer dereference at ${String(exec.packet.context.topFrame ?? "handler.go:42")}`,
      evidence: [
        {
          id: "ev_stack_final",
          kind: "stack_frame",
          source: "logs/panic.log:42",
          excerpt:
            "runtime error: invalid memory address or nil pointer dereference",
        },
        {
          id: "ev_code_final",
          kind: "code_location",
          source: "src/handler.go:42",
          excerpt:
            "if req.User == nil { ... } missing guard before req.User.ID",
          artifactRefId: "art_diag_1",
        },
      ],
      artifacts: [
        {
          id: "art_diag_1",
          kind: "diagnosis_report",
          uri: `file:///tmp/axon-sim/${exec.packet.attemptId}/diagnosis.json`,
          summary: "Simulated panic diagnosis bundle",
          sha256: artifactDigest,
        },
      ],
      unresolved: [],
    };
    exec.state = "completed";
    exec.result = result;
    await exec.callbacks.deliverResult(result);
  }

  async appendInput(payload: AppendInputPayload): Promise<AppendInputResult> {
    const exec = this.executions.get(payload.attemptId);
    if (!exec) {
      return { stage: "rejected", detail: "execution not found" };
    }
    exec.appendedInputs.push(payload);
    if (payload.substantive) {
      exec.inputVersion = Math.max(exec.inputVersion, payload.inputVersion);
    }
    if (exec.state === "waiting") {
      exec.state = "running";
    }
    const stage: WorkerMessageAckStage = this.capabilities.inputAckGranularity;
    return { stage, detail: `recorded at ${stage}` };
  }

  async queryAttempt(attemptId: string): Promise<QueryAttemptResult> {
    if (!this.capabilities.supportsQuery) {
      return { found: false, querySupported: false };
    }
    const exec = this.executions.get(attemptId);
    if (!exec) {
      return { found: false, querySupported: true };
    }
    return {
      found: true,
      querySupported: true,
      executionHandle: exec.executionHandle,
      state: exec.state,
      inputVersion: exec.inputVersion,
      lastCheckpointId: exec.lastCheckpointId,
      result: exec.result,
    };
  }

  async cancelAttempt(
    attemptId: string,
    _reason: string,
  ): Promise<CancelAttemptResult> {
    if (!this.capabilities.supportsCancel) {
      return { status: "unsupported", detail: "cancel not supported" };
    }
    const exec = this.executions.get(attemptId);
    if (!exec) {
      return { status: "not_found", detail: "attempt not found" };
    }
    if (this.cancelConfirmMode === "delayed") {
      return {
        status: "cancel_requested",
        detail: "cancellation scheduled; awaiting graceful stop",
      };
    }
    exec.state = "cancelled";
    return { status: "cancel_confirmed", detail: "stopped cleanly" };
  }

  // ── Test-driver helper methods ─────────────────────────────────────────────

  async emitProgress(
    attemptId: string,
    checkpointId: string,
    summary: string,
    evidence?: EvidenceRef[],
  ): Promise<void> {
    const exec = this.executions.get(attemptId);
    if (!exec) throw new Error(`No execution ${attemptId}`);
    exec.lastCheckpointId = checkpointId;
    await exec.callbacks.reportProgress({
      checkpointId,
      summary,
      evidence,
      executionHandle: exec.executionHandle,
    });
  }

  async requestClarification(
    attemptId: string,
    requestId: string,
    prompt: string,
    options?: string[],
  ): Promise<void> {
    const exec = this.executions.get(attemptId);
    if (!exec) throw new Error(`No execution ${attemptId}`);
    exec.state = "waiting";
    await exec.callbacks.requestInput({
      requestId,
      kind: "clarification",
      prompt,
      options,
    });
  }

  async finishAttempt(
    attemptId: string,
    override?: Partial<AttemptResultPayload>,
  ): Promise<void> {
    const exec = this.executions.get(attemptId);
    if (!exec) throw new Error(`No execution ${attemptId}`);
    const result: AttemptResultPayload = {
      inputVersion: override?.inputVersion ?? exec.inputVersion,
      conclusion:
        override?.conclusion ??
        `Root cause confirmed for ${exec.packet.taskId}`,
      evidence: override?.evidence ?? [
        {
          id: "ev_sf_1",
          kind: "stack_frame",
          source: "panic.log:10",
          excerpt: "nil pointer dereference",
        },
        {
          id: "ev_cl_1",
          kind: "code_location",
          source: "service/main.go:88",
          excerpt: "missing nil check",
        },
      ],
      artifacts: override?.artifacts ?? [],
      unresolved: override?.unresolved ?? [],
      metadata: override?.metadata,
    };
    exec.state = "completed";
    exec.result = result;
    await exec.callbacks.deliverResult(result);
  }
}

function parseSimArgs(
  argv: string[],
): Record<string, string | string[] | boolean> {
  const out: Record<string, string | string[] | boolean> = {};
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (!a.startsWith("--")) continue;
    const key = a.slice(2);
    const next = argv[i + 1];
    if (!next || next.startsWith("--")) {
      out[key] = true;
    } else {
      i++;
      if (key === "resource") {
        const arr = Array.isArray(out[key]) ? (out[key] as string[]) : [];
        arr.push(next);
        out[key] = arr;
      } else {
        out[key] = next;
      }
    }
  }
  return out;
}

export async function runSimulatedWorkerCli(argv: string[]): Promise<void> {
  const args = parseSimArgs(argv);
  const routerUrl =
    (typeof args.url === "string" && args.url) ||
    process.env.AXON_ROUTER_URL ||
    "http://127.0.0.1:8787";
  const workerId =
    (typeof args["worker-id"] === "string" && args["worker-id"]) ||
    process.env.AXON_WORKER_ID ||
    "sim-worker-1";
  const authToken =
    (typeof args.token === "string" && args.token) ||
    process.env.AXON_TOKEN ||
    "dev-shared-token";
  const resources = Array.isArray(args.resource) ? args.resource : [];
  const ackStage =
    args["ack-stage"] === "received" ||
    args["ack-stage"] === "submitted" ||
    args["ack-stage"] === "processed"
      ? args["ack-stage"]
      : "processed";

  const adapter = new SimulatedWorkerAdapter({
    mode: "auto",
    autoCompleteDelayMs: Number(args["delay-ms"] ?? 50),
    capabilities: {
      runtime: "simulated-cli-worker",
      resources,
      supportsAppendInput: !args["no-append"],
      supportsQuery: !args["no-query"],
      supportsCancel: !args["no-cancel"],
      supportsResume: !args["no-resume"],
      inputAckGranularity: ackStage,
    },
  });

  const client = new WorkerClient({
    workerId,
    routerUrl,
    authToken,
    adapter,
  });

  await client.connect();
  console.log(
    JSON.stringify({
      event: "worker_connected",
      workerId,
      routerUrl,
      capabilities: adapter.capabilities,
    }),
  );

  const shutdown = async () => {
    await client.stop();
    process.exit(0);
  };
  process.on("SIGINT", () => void shutdown());
  process.on("SIGTERM", () => void shutdown());
}
