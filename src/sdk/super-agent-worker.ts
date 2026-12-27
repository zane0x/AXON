import { createHash, randomUUID } from "node:crypto";
import type { TaskPacket } from "../protocol/index.js";
import { WorkerClient, type WorkerAdapter, type WorkerExecutionCallbacks } from "../worker-sdk/index.js";
import type { AgentConnection, AgentExecution } from "./super-agent.js";

interface Execution {
  packet: TaskPacket;
  callbacks: WorkerExecutionCallbacks;
  controller: AbortController;
  waiting?: { id: string; resume(text: string): void };
}

export function textArtifact(taskId: string, version: number, text: string) {
  return { id: taskId + ":v" + version + ":report", kind: "text",
    uri: "data:text/plain;charset=utf-8," + encodeURIComponent(text),
    sha256: createHash("sha256").update(text).digest("hex") };
}

/** Only live continuations are held here. WorkerClient owns retransmission, result
 * identity and deduplication. SQLite remains the authority on routed work. */
export function createAgentWorker(connection: AgentConnection, name: string, allowUpdates: boolean,
    execute: (packet: TaskPacket, control: AgentExecution) => string | Promise<string>): WorkerClient {
  const active = new Map<string, Execution>();
  const summary = ({ packet, waiting }: Execution) => ({
    attemptId: packet.attemptId, executionHandle: packet.attemptId, inputVersion: packet.inputVersion,
    state: waiting ? "waiting" as const : "running" as const,
  });

  async function run(job: Execution) {
    const { packet, controller } = job;
    const { attemptId } = packet;
    const { signal } = controller;
    try {
      if (signal.aborted) return;
      const text = await execute(structuredClone(packet), {
        attemptId, signal,
        ask(prompt) {
          if (signal.aborted || job.waiting || !prompt.trim()) throw new Error("Invalid clarification");
          const id = randomUUID();
          return new Promise<string>((resume, reject) => {
            job.waiting = { id, resume };
            void job.callbacks.requestInput({ kind: "clarification", requestId: id, prompt }).catch(reject);
          });
        },
      });
      if (signal.aborted) return;
      if (job.waiting || typeof text !== "string" || !text.trim()) throw new Error("Missing report");
      // The report itself is the immutable text deliverable, not a claim of verification.
      await job.callbacks.deliverResult({ inputVersion: packet.inputVersion, conclusion: text,
        evidence: [], artifacts: [textArtifact(packet.taskId, packet.inputVersion, text)], unresolved: [] });
    } catch {
      if (!signal.aborted) await job.callbacks.reportFailed("Read-only execution failed");
    } finally {
      if (active.get(attemptId) === job) active.delete(attemptId);
    }
  }

  function start(packet: TaskPacket, callbacks: WorkerExecutionCallbacks) {
    const job = { packet, callbacks, controller: new AbortController() };
    active.set(packet.attemptId, job);
    // Let WorkerClient enqueue acceptance (or a processed update) first.
    setImmediate(() => void run(job));
  }

  const adapter: WorkerAdapter = {
    capabilities: { runtime: "axon.super-agent", resources: [name, ...(connection.resources ?? [])],
      supportsAppendInput: allowUpdates, supportsQuery: true, supportsCancel: false, supportsResume: false,
      maxConcurrency: 4, inputAckGranularity: "processed" },
    listActiveExecutions: () => Array.from(active.values(), summary),
    async startAttempt(packet, callbacks) {
      if (packet.childWriteLease || packet.capabilityGrants || packet.monetaryReservation ||
          !packet.taskId.startsWith("tsk_ret_") || active.has(packet.attemptId)) {
        return { accepted: false, preExecutionRejected: true };
      }
      start(structuredClone(packet), callbacks);
      return { accepted: true, executionHandle: packet.attemptId };
    },
    async queryAttempt(id, handle) {
      const job = active.get(id);
      return job && (!handle || handle === id) ? { found: true, querySupported: true, ...summary(job) }
        : { found: false, querySupported: true };
    },
    async attachAttempt(ref, callbacks) {
      const job = active.get(ref.attemptId);
      if (job && job.packet.taskId === ref.taskId) job.callbacks = callbacks;
    },
    async appendInput(update) {
      const job = active.get(update.attemptId);
      if (!allowUpdates || !job || update.taskId !== job.packet.taskId || !update.substantive ||
          update.inputVersion !== job.packet.inputVersion + 1 ||
          (update.inReplyToRequestId && job.waiting?.id !== update.inReplyToRequestId)) {
        return { stage: "rejected" };
      }
      const state = job.packet.context.agent as { version: number; input: string } | undefined;
      if (!state || state.version !== job.packet.inputVersion) return { stage: "rejected" };
      job.packet.inputVersion = state.version = update.inputVersion;
      state.input = update.content;
      if (job.waiting) {
        const { resume } = job.waiting;
        job.waiting = undefined;
        setImmediate(() => resume(update.content));
      } else {
        // A correction during computation supersedes only the old computation.
        // Never let its late result acquire the new input version.
        job.controller.abort();
        start(job.packet, job.callbacks);
      }
      return { stage: "processed" };
    },
  };
  return new WorkerClient({ ...connection, adapter, requirePreStartAuthorization: true });
}
