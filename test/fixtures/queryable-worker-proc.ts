import fs from "node:fs";
import path from "node:path";
import type { AttemptResultPayload } from "../../src/protocol/index.js";
import {
  type QueryAttemptResult,
  type WorkerAdapter,
  WorkerClient,
  type WorkerExecutionCallbacks,
} from "../../src/worker-sdk/index.js";

interface ExternalExecutionRecord {
  taskId: string;
  attemptId: string;
  executionHandle: string;
  externalJobId: string;
  jobStatus: "pending" | "succeeded";
  state: "running" | "completed" | "unknown";
  inputVersion: number;
  lastCheckpointId?: string;
  shouldComplete?: boolean;
  resultDelivered?: boolean;
  result?: AttemptResultPayload;
}

interface ExternalRuntimeLedger {
  startCount: number;
  externalJobCreateCount: number;
  executions: Record<string, ExternalExecutionRecord>;
}

function parseArgs(argv: string[]): Record<string, string | boolean> {
  const out: Record<string, string | boolean> = {};
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (!a.startsWith("--")) continue;
    const k = a.slice(2);
    const next = argv[i + 1];
    if (!next || next.startsWith("--")) {
      out[k] = true;
    } else {
      i++;
      out[k] = next;
    }
  }
  return out;
}

function readLedger(filePath: string): ExternalRuntimeLedger {
  if (!fs.existsSync(filePath)) {
    return { startCount: 0, externalJobCreateCount: 0, executions: {} };
  }
  return JSON.parse(fs.readFileSync(filePath, "utf8")) as ExternalRuntimeLedger;
}

function writeLedger(filePath: string, ledger: ExternalRuntimeLedger): void {
  fs.mkdirSync(path.dirname(filePath), { recursive: true });
  const tmp = `${filePath}.tmp.${process.pid}.${Date.now()}`;
  fs.writeFileSync(tmp, JSON.stringify(ledger, null, 2), "utf8");
  fs.renameSync(tmp, filePath);
}

async function main(): Promise<void> {
  const args = parseArgs(process.argv.slice(2));
  const routerUrl = String(args.url);
  const workerId = String(args["worker-id"]);
  const authToken = String(args.token);
  const runtimeFile = String(args["runtime-file"]);
  const dropAccept = Boolean(args["drop-accept"]);
  const queryMode = String(args["query-mode"] ?? "normal");

  const attachedCallbacks = new Map<string, WorkerExecutionCallbacks>();

  const adapter: WorkerAdapter = {
    capabilities: {
      runtime: "detached-external-runtime",
      resources: [],
      supportsAppendInput: true,
      supportsQuery: queryMode !== "unsupported",
      supportsCancel: false,
      supportsResume: true,
      inputAckGranularity: "processed",
      maxConcurrency: 4,
    },

    async startAttempt(packet, callbacks) {
      const ledger = readLedger(runtimeFile);
      ledger.startCount++;
      ledger.externalJobCreateCount++;
      const handle = `ext_${packet.attemptId}_${ledger.startCount}`;
      const externalJobId = `ci_job_${packet.attemptId}_${ledger.externalJobCreateCount}`;
      ledger.executions[packet.attemptId] = {
        taskId: packet.taskId,
        attemptId: packet.attemptId,
        executionHandle: handle,
        externalJobId,
        jobStatus: "pending",
        state: "running",
        inputVersion: packet.inputVersion,
      };
      writeLedger(runtimeFile, ledger);
      attachedCallbacks.set(packet.attemptId, callbacks);
      return { accepted: true, executionHandle: handle };
    },

    attachAttempt(ref, callbacks) {
      attachedCallbacks.set(ref.attemptId, callbacks);
    },

    async queryAttempt(attemptId): Promise<QueryAttemptResult> {
      if (queryMode === "unsupported") {
        return { found: false, querySupported: false };
      }
      if (queryMode === "hang") {
        // Simulate non-responding runtime query so Router hits reconcileTimeoutMs
        return new Promise<QueryAttemptResult>(() => {});
      }
      const ledger = readLedger(runtimeFile);
      const rec = ledger.executions[attemptId];
      if (!rec) {
        return { found: false, querySupported: true };
      }
      if (queryMode === "unknown") {
        return {
          found: true,
          querySupported: true,
          executionHandle: rec.executionHandle,
          state: "unknown",
        };
      }
      return {
        found: true,
        querySupported: true,
        executionHandle: rec.executionHandle,
        state: rec.state,
        inputVersion: rec.inputVersion,
        lastCheckpointId: rec.lastCheckpointId,
        result: rec.result,
      };
    },
  };

  const client = new WorkerClient({
    workerId,
    routerUrl,
    authToken,
    adapter,
    hooks: {
      onBeforeSend(msg) {
        if (dropAccept && msg.type === "attempt.accept") {
          return false;
        }
        return true;
      },
    },
  });

  await client.connect();
  console.log(JSON.stringify({ event: "worker_ready", workerId }));

  // Watch external runtime file for simulated CI job completion
  const poll = setInterval(async () => {
    const ledger = readLedger(runtimeFile);
    let dirty = false;
    for (const rec of Object.values(ledger.executions)) {
      if (
        (rec.jobStatus === "succeeded" || rec.shouldComplete) &&
        !rec.resultDelivered
      ) {
        const cb = attachedCallbacks.get(rec.attemptId);
        if (cb) {
          const result: AttemptResultPayload = rec.result ?? {
            inputVersion: rec.inputVersion,
            conclusion: `Recovered external execution and CI job ${rec.externalJobId} completed cleanly`,
            evidence: [
              {
                id: "ev_rec_1",
                kind: "stack_frame",
                source: "panic.log:12",
                excerpt: "nil pointer dereference",
              },
              {
                id: "ev_rec_2",
                kind: "code_location",
                source: "handler.go:12",
                excerpt: "missing nil guard",
              },
            ],
            artifacts: [],
            unresolved: [],
            metadata: {
              executionHandle: rec.executionHandle,
              externalJobId: rec.externalJobId,
            },
          };
          rec.jobStatus = "succeeded";
          rec.state = "completed";
          rec.result = result;
          rec.resultDelivered = true;
          dirty = true;
          await cb.deliverResult(result);
        }
      }
    }
    if (dirty) writeLedger(runtimeFile, ledger);
  }, 30);
  poll.unref();

  const shutdown = async () => {
    clearInterval(poll);
    await client.stop();
    process.exit(0);
  };
  process.on("SIGINT", () => void shutdown());
  process.on("SIGTERM", () => void shutdown());
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
