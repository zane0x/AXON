import { trackReader } from "./agent-reader.js";
import { subsequentFacts, type pinSnapshot } from "./agent-observation-snapshot.js";
import { AgentReaderError } from "./agent-reader-contract.js";
import { canRestore, scanControl, validateMarker, type AgentWorkerProgress } from "./agent-scan.js";
import { AgentWorkingMemory, type AgentOriginal, type PinnedMemory } from "./agent-memory.js";
import { AgentReads, appendRecent } from "./agent-history.js";
import { createHash, randomUUID } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import { plain } from "./return-keys.js";
import type { AgentCheckpoint, AgentProgressMarker, TaskPacket } from "../protocol/index.js";
import { WorkerClient, type WorkerAdapter, type WorkerExecutionCallbacks } from "../worker-sdk/index.js";
import { canonicalResultJson } from "../worker-sdk/semantic-result.js";
import { historyLimit, observationsSchema, type AgentState, type CheckedPlan } from "./agent-planning.js";
import type { AgentConnection, AgentExecution } from "./super-agent.js";
import type { PlannerSlot } from "./agent-schedule.js";

interface Execution {
  packet: TaskPacket;
  callbacks: WorkerExecutionCallbacks;
  controller: AbortController;
  initialVersion: number;
  working?: AgentWorkingMemory;
  plannerSlot?: PlannerSlot;
  submitted?: boolean;
  prepared?: boolean;
  parking?: string;
  observed?: boolean;
  waiting?: { id: string; suspended?: true; resume(text: string): void };
}

// Bind the exact data and work to the immutable request ID in the sent receipt.
// A checksum detects mismatched state. Only the trusted Router can authorize it.
export function waitId(workerId: string, packet: TaskPacket, prompt: string, checkpoint: AgentCheckpoint) {
  const { taskId, attemptId, inputVersion, context } = packet;
  const value = [workerId, taskId, attemptId, inputVersion, context.agent, prompt, checkpoint.revision, checkpoint.json,
    ...(checkpoint.plan ? [checkpoint.plan, context.subscriptionEvents ?? []] : [])];
  return (checkpoint.suspended ? "agent-wait:suspended:" : "agent-wait:") + createHash("sha256").update(JSON.stringify(value)).digest("hex");
}

export function observationWaitId(workerId: string, packet: TaskPacket, checkpoint: AgentCheckpoint) {
  const { taskId, attemptId, inputVersion, context } = packet;
  const value = [workerId, taskId, attemptId, inputVersion, context.agent, context.subscriptionEvents ?? [], checkpoint];
  return "agent-observation:" + createHash("sha256").update(canonicalResultJson(value)).digest("hex");
}

interface Continuation<State> {
  revision: string;
  parse(raw: unknown): State;
  resume(packet: TaskPacket, state: State, control: Pick<AgentExecution, "attemptId" | "signal">, plan?: CheckedPlan, reads?: AgentReads): string | Promise<string>;
}

type TrackInvocation = <T>(call: () => T | Promise<T>) => Promise<T>;

export function textArtifact(taskId: string, version: number, text: string, repair = false) {
  return { id: taskId + ":v" + version + ":report" + (repair ? ":repair" : ""), kind: "text",
    uri: "data:text/plain;charset=utf-8," + encodeURIComponent(text),
    sha256: createHash("sha256").update(text).digest("hex") };
}

/** Only live continuations are held here. WorkerClient owns retransmission, result
 * identity and deduplication. SQLite remains the authority on routed work. */
export function createAgentWorker<State = never>(connection: AgentConnection, name: string, mode: "commands" | "agent" | "planner",
    execute: (packet: TaskPacket, control: AgentExecution<State>, plan?: CheckedPlan, reads?: AgentReads) => string | Promise<string>,
    continuation?: Continuation<State>,
    prepare?: (packet: TaskPacket, signal: AbortSignal, saved: AgentCheckpoint | undefined, reads: AgentReads | undefined,
      track: TrackInvocation, observing?: boolean) => Promise<CheckedPlan | undefined>,
    memory?: PinnedMemory,
    contract?: { resource?: string; repair?: boolean; progress?: AgentWorkerProgress;
      snapshot?: ReturnType<typeof pinSnapshot>;
      plannerSlot?(): PlannerSlot;
      compatible(packet: TaskPacket, saved?: AgentCheckpoint, observing?: boolean): boolean }): WorkerClient {
  const { workerId } = connection;
  const resources = contract?.resource ? [contract.resource] : [name, ...(connection.resources ?? [])];
  const progress = contract?.progress;
  const observationWait = !!(contract?.resource && continuation && memory && !progress);
  if (contract?.snapshot && !contract.snapshot.valid()) throw Error("Observation material unavailable");
  const maxConcurrency = 4;
  const allowUpdates = mode !== "commands";
  function decode(json: string): State {
    if (!continuation || Buffer.byteLength(json) > 8192) throw new Error("Invalid checkpoint");
    const raw: unknown = JSON.parse(json);
    plain(raw);
    const state = continuation.parse(structuredClone(raw));
    if (!isDeepStrictEqual(state, raw)) throw new Error("Checkpoint must round trip");
    return state;
  }
  const active = new Map<string, Execution>();
  // Superseded callbacks may still be running after a correction. Count all
  // invocations for this attempt before confirming that execution has ended.
  const executing = new Map<string, number>();
  async function invoke<T>(id: string, call: () => T | Promise<T>): Promise<T> {
    executing.set(id, (executing.get(id) ?? 0) + 1);
    try { return await call(); }
    finally {
      const remaining = executing.get(id)! - 1;
      if (remaining) executing.set(id, remaining);
      else executing.delete(id);
    }
  }
  function hasCapacity() {
    const running = new Set(executing.keys());
    for (const [id, job] of active) if (!job.waiting?.suspended && !job.parking && !job.submitted) running.add(id);
    return running.size < maxConcurrency;
  }
  function workingFor(packet: TaskPacket) {
    if (!memory) return;
    const { summarize } = memory;
    return new AgentWorkingMemory(summarize && (continuation || (packet.context.agent as AgentState).route.withdrawal)
      ? { ...memory, summarize: (input, signal) => invoke(packet.attemptId, () => summarize(input, signal)) }
      : memory);
  }
  // A cancel can precede assignment or arrive on a replacement. Fence replays
  // in either case, but only a known local job supplies evidence of a stop.
  const cancelled = new Map<string, number | undefined>();
  const summary = ({ packet, waiting }: Execution) => ({
    attemptId: packet.attemptId, executionHandle: packet.attemptId, inputVersion: packet.inputVersion,
    state: waiting ? "waiting" as const : "running" as const,
  });

  async function run(job: Execution, restored?: { state: State; checkpoint: AgentCheckpoint }, saved?: AgentProgressMarker) {
    const { packet, controller } = job;
    const { attemptId } = packet;
    const { signal } = controller;
    const version = packet.inputVersion;
    const slot = job.plannerSlot;
    const reads = job.working && new AgentReads(job.working, version, async revision => {
      if (active.get(attemptId) !== job || packet.inputVersion !== version || !job.callbacks.readAgentOriginal) {
        throw new Error("Stale agent input");
      }
      return job.callbacks.readAgentOriginal(version, revision, signal);
    }, signal);
    let held = false;
    let scan: ReturnType<typeof scanControl> | undefined;
    try {
      if (signal.aborted) return;
      if (allowUpdates && !memory && packet.inputVersion > historyLimit) {
        await job.callbacks.reportFailed("Agent input history overflow");
        return;
      }
      // The scoped read waits for real Router acknowledgements. It also
      // fences a changed version or policy during either asynchronous gap.
      const confirm = async () => {
        if (!reads) throw Error("Missing scoped reader");
        await reads.confirmObjective((packet.context.agent as AgentState).input);
        signal.throwIfAborted();
      };
      if (restored && job.observed && contract?.snapshot && !contract.snapshot.matches(restored.checkpoint.json)) {
        throw Error("Observation material changed before launch");
      }
      if (slot?.busy) throw Error("Prior planner unresolved");
      if (slot && !restored) await confirm();
      const plan = await prepare?.(packet, signal, saved ?? restored?.checkpoint, reads,
        call => slot ? slot.invoke(() => invoke(attemptId, call)) : invoke(attemptId, call), !!restored && job.observed);
      if (signal.aborted) return;
      if (reads?.failed) throw new Error("Unverified planning input");
      if (slot && !restored) await confirm();
      if (signal.aborted) return;
      let invoked = true;
      let asked = false;
      if (progress && !restored) {
        scan = scanControl(progress, workerId, packet, plan, saved, () =>
          invoked && !asked && !signal.aborted && !reads?.failed && active.get(attemptId) === job &&
          packet.inputVersion === version && job.initialVersion === version,
          marker => job.callbacks.commitAgentProgress!(marker, signal));
      }
      let suspension: { prompt?: string; json: string } | undefined;
      const ask: AgentExecution<State>["ask"] = (prompt, ...args) => {
        if (suspension || scan?.started() || !invoked || signal.aborted || reads?.failed ||
            job.waiting || packet.context.reworkPlan || !prompt.trim()) {
          throw new Error("Invalid clarification");
        }
        asked = true;
        let agentCheckpoint: AgentCheckpoint | undefined;
        if (continuation) {
          if (packet.inputVersion !== job.initialVersion) throw new Error("One checkpoint per initial assignment");
          const [state] = args;
          plain(state);
          const json = JSON.stringify(state);
          decode(json);
          agentCheckpoint = { revision: continuation.revision, json, ...(plan && { plan }) };
        } else if (args.length) throw new Error("No continuation configured");
        signal.throwIfAborted();
        const id = agentCheckpoint ? waitId(workerId, packet, prompt, agentCheckpoint) : randomUUID();
        const answer = new Promise<string>((resolve, reject) => {
          const abort = () => reject(signal.reason);
          signal.addEventListener("abort", abort, { once: true });
          job.waiting = { id, resume(text) {
            signal.removeEventListener("abort", abort);
            resolve(text);
          } };
          void job.callbacks.requestInput({ kind: "clarification", requestId: id, prompt, agentCheckpoint }).catch(reject);
        });
        // A callback may have abandoned its wait. Awaiters still see abort.
        void answer.catch(() => {});
        return answer;
      };
      // Never publish the question from inside the callback. A finally
      // block, a pending read or an older invocation may still be working.
      const boundary = Object.freeze({});
      const park = (state: State, prompt?: string): never => {
        if (!invoked || asked || signal.aborted || (prompt !== undefined && !prompt.trim()) ||
            scan?.started() || packet.context.reworkPlan) throw Error("Invalid suspension");
        plain(state);
        suspension = { prompt, json: JSON.stringify(state) };
        asked = true;
        throw boundary;
      };
      const route = (packet.context.agent as AgentState | undefined)?.route;
      const suspend = continuation && contract?.resource && !saved && !restored && job.initialVersion === version &&
        route?.ownership === "router" ? (prompt: string, state: State) => park(state, prompt ?? "") : undefined;
      const waitForObservation = observationWait && !packet.context.reworkPlan && route?.surface && route.ownership === "router" &&
        !restored && !job.observed && job.callbacks.commitAgentObservationWait ? (state: State) => park(state) : undefined;
      // Completed reads use ordinary observer checkpoints. A question may
      // still suspend, and these status updates never authorize replay.
      const activity = {
        attemptId, signal,
        [trackReader]: <T>(call: () => T | Promise<T>) => invoke(attemptId, call),
        reportRead(units: number) {
          if (!invoked || signal.aborted || reads?.failed || scan || job.waiting || active.get(attemptId) !== job ||
              packet.inputVersion !== version || !Number.isSafeInteger(units) || units < 1) throw Error("Stale read");
          return job.callbacks.reportProgress({ checkpointId: "reader:v" + version + ":" + units,
            summary: "Completed read " + units });
        },
      };
      let text: string;
      try {
        text = await invoke(attemptId, () => restored
          ? continuation!.resume(structuredClone(packet), restored.state, activity, plan, reads)
          : execute(structuredClone(packet), { ...activity, ask, ...(suspend && { suspend }),
            ...(waitForObservation && { waitForObservation }),
            ...(scan && { progress: scan.api }) }, plan, reads));
        if (suspension) throw Error("Suspension intercepted");
      } catch (error) {
        invoked = false;
        if (error !== boundary || !suspension || !continuation || signal.aborted || job.waiting || reads?.failed ||
            executing.has(attemptId) || active.get(attemptId) !== job || scan?.started()) throw error;
        const { prompt, json } = suspension;
        const state = decode(json);
        const checkpoint: AgentCheckpoint = { suspended: true, revision: continuation.revision, json, ...(plan && { plan }) };
        reads?.close();
        if (prompt === undefined) {
          if (contract?.snapshot && !contract.snapshot.matches(json)) throw Error("Invalid observation material");
          // An ordinary append can overtake the save. Keep that path available
          // until the Router confirms the wait, without continuing the callback.
          job.parking = observationWaitId(workerId, packet, checkpoint);
          held = !await job.callbacks.commitAgentObservationWait!(version, job.parking, checkpoint, signal).catch(() => false);
          return;
        }
        const id = waitId(workerId, packet, prompt, checkpoint);
        job.working?.close();
        job.working = undefined;
        job.waiting = { id, suspended: true, resume() {
          job.working = workingFor(packet);
          void run(job, { state, checkpoint });
        } };
        held = true;
        await job.callbacks.requestInput({ kind: "clarification", requestId: id, prompt, agentCheckpoint: checkpoint });
        return;
      } finally { invoked = false; }
      if (signal.aborted) return;
      reads?.close();
      if (scan && (scan.uncertain() || (!asked && !scan.complete()))) throw Error("Unconfirmed progress");
      if (reads?.failed || job.waiting || typeof text !== "string" || !text.trim()) throw new Error("Missing report");
      // The report itself is the immutable text deliverable, not a claim of verification.
      // Until acknowledgement the Router may still commit an amendment.
      // WorkerClient owns queries and retransmission of the pending result.
      job.submitted = true;
      await job.callbacks.deliverResult({ inputVersion: packet.inputVersion, conclusion: text,
        evidence: [], artifacts: [textArtifact(packet.taskId, packet.inputVersion, text, !!packet.context.reworkPlan)],
        unresolved: [], ...(plan && { metadata: { agentPlan: plan } }) }, { waitForAck: allowUpdates });
    } catch (error) {
      if (!signal.aborted && slot?.busy) {
        // No evidence that the underlying provider stopped. Keep the
        // attempt queryable and cancellable, without an automatic retry.
        held = true;
        await job.callbacks.reportProgress({ checkpointId: "agent:planner-unconfirmed:v" + version,
          summary: "Planner did not confirm settlement by the deadline." });
      } else if (!signal.aborted && scan?.uncertain()) {
        // A lost ACK may have committed the point. Never submit a result or
        // turn uncertainty into a failure that starts unrelated work.
        held = true;
      } else if (!signal.aborted && reads?.failed) {
        // Retain the live attempt for an authorized correction. Missing
        // originals never authorize a report, including after a caught error.
        held = true;
        await job.callbacks.reportProgress({ checkpointId: "agent:input-unavailable:v" + version,
          summary: "Original input unavailable. Check access and retry with a correction." });
      } else if (!signal.aborted) await job.callbacks.reportFailed(error instanceof AgentReaderError
        ? "Read-only execution stopped: " + error.code : "Read-only execution failed");
    } finally {
      reads?.close();
      if (!held && active.get(attemptId) === job) {
        job.working?.close();
        active.delete(attemptId);
      }
    }
  }

  function start(packet: TaskPacket, callbacks: WorkerExecutionCallbacks, initialVersion = packet.inputVersion) {
    const previous = active.get(packet.attemptId);
    const working = previous?.working ?? workingFor(packet);
    const plannerSlot = previous?.plannerSlot ?? contract?.plannerSlot?.();
    const job = { packet, callbacks, initialVersion, working, plannerSlot, controller: new AbortController(),
      observed: previous?.observed };
    active.set(packet.attemptId, job);
    // Let WorkerClient enqueue acceptance (or a processed update) first.
    if (previous && plannerSlot) plannerSlot.correct(() => void run(job));
    else setImmediate(() => void run(job));
  }

  const adapter: WorkerAdapter = {
    capabilities: { runtime: "axon.super-agent", resources,
      ...(progress && { agentInstanceId: progress.instanceId }),
      ...(observationWait && { supportsObservationWait: true }),
      ...(contract?.snapshot && { agentObservationSnapshot: contract.snapshot.id }),
      ...(allowUpdates && !progress && { supportsQuestionCorrection: true as const }),
      supportsAppendInput: allowUpdates, supportsQuery: true, supportsCancel: allowUpdates, supportsResume: !!continuation || !!progress,
      maxConcurrency, inputAckGranularity: "processed" },
    listActiveExecutions() {
      const live = Array.from(active.values()).filter(job => !job.submitted && !job.parking).map(summary);
      for (const attemptId of executing.keys()) {
        const inputVersion = cancelled.get(attemptId);
        if (inputVersion) live.push({ attemptId, executionHandle: attemptId, inputVersion, state: "running" });
      }
      return live;
    },
    async startAttempt(packet, callbacks) {
      if (packet.childWriteLease || packet.capabilityGrants || packet.monetaryReservation ||
          (contract?.resource && !hasCapacity()) ||
          (contract ? !contract.compatible(packet) :
            (packet.context.agent as { route?: { execution?: string } } | undefined)?.route?.execution !== undefined) ||
          !packet.taskId.startsWith("tsk_ret_") || active.has(packet.attemptId) || cancelled.has(packet.attemptId)) {
        return { accepted: false, preExecutionRejected: true };
      }
      start(structuredClone(packet), callbacks);
      return { accepted: true, executionHandle: packet.attemptId };
    },
    async queryAttempt(id, handle) {
      const inputVersion = cancelled.get(id);
      if (inputVersion && (!handle || handle === id)) {
        return { found: true, querySupported: true, executionHandle: id, inputVersion,
          state: executing.has(id) ? "running" : "cancelled" };
      }
      const job = active.get(id);
      return job && !job.prepared && !job.submitted && (!handle || handle === id) ? { found: true, querySupported: true, ...summary(job),
        ...(continuation && job.waiting && { lastCheckpointId: job.waiting.id }) }
        : { found: false, querySupported: true };
    },
    prepareObservation(message, callbacks) {
      const { taskId, attemptId, agentObservationResume: release } = message;
      if (!release || !observationWait || !continuation || !contract || !message.substantive ||
          !message.observationRevision || message.inReplyToRequestId !== undefined || !taskId.startsWith("tsk_ret_") ||
          cancelled.has(attemptId) || executing.has(attemptId) || !hasCapacity()) return;
      const { packet, saved, checkpoint, checkpointId, transfer } = release;
      const prior = active.get(attemptId);
      if (transfer && (prior || !contract.snapshot || transfer.snapshot !== contract.snapshot.id ||
          transfer.toWorkerId !== workerId || transfer.fromWorkerId === workerId ||
          transfer.selectedVersion < saved.inputVersion || saved.attemptId === attemptId ||
          !contract.snapshot.matches(checkpoint.json))) return;
      if ((prior && prior.parking !== checkpointId) || !checkpoint.suspended ||
          checkpoint.revision !== continuation.revision || packet.inputVersion !== message.inputVersion ||
          packet.attemptId !== attemptId || (!transfer && saved.attemptId !== attemptId) ||
          saved.inputVersion >= packet.inputVersion || [packet, saved].some(p =>
            p.taskId !== taskId || p.childWriteLease || p.capabilityGrants ||
            p.monetaryReservation || p.priorAttempt || p.nativeResultRecovery || p.requiredDynamicResources) ||
          !contract.compatible(saved, checkpoint) || !contract.compatible(packet, undefined, true) ||
          observationWaitId(transfer?.fromWorkerId ?? workerId, saved, checkpoint) !== checkpointId) return;
      const before = saved.context.agent as AgentState;
      const current = packet.context.agent as AgentState;
      const facts = current.observations ?? [];
      if (transfer && (!current.route.durable || current.route.ownership !== "router" || current.route.isBot ||
          !subsequentFacts(transfer.selectedVersion, packet.inputVersion, facts))) return;
      const latest = facts.at(-1);
      if (!current.route.surface || !isDeepStrictEqual(current.route, before.route) || current.request !== before.request ||
          !isDeepStrictEqual(current.plan, before.plan) || !latest || latest.inputVersion <= saved.inputVersion ||
          latest.revision !== message.observationRevision || latest.value !== message.content ||
          !isDeepStrictEqual(facts.filter(f => f.inputVersion <= saved.inputVersion), before.observations ?? [])) return;
      // Passive facts after the last correction do not change the objective.
      let objective = packet.inputVersion;
      while (objective > saved.inputVersion && facts.some(f => f.inputVersion === objective)) objective--;
      if ((current.planVersion && current.planVersion !== objective) ||
          (objective === saved.inputVersion && current.input !== before.input)) return;
      const state = decode(checkpoint.json);
      if (cancelled.has(attemptId) || active.get(attemptId) !== prior || !hasCapacity()) return;
      prior?.controller.abort();
      prior?.working?.close();
      const job: Execution = { packet: structuredClone(packet), initialVersion: saved.inputVersion, callbacks,
        controller: new AbortController(), working: workingFor(packet), prepared: true, observed: true };
      const restored = { state, checkpoint: structuredClone(checkpoint) };
      active.set(attemptId, job);
      return approved => {
        if (!job.prepared || active.get(attemptId) !== job) return;
        job.prepared = false;
        if (approved) setImmediate(() => void run(job, restored));
        else {
          job.controller.abort();
          job.working?.close();
          active.delete(attemptId);
        }
      };
    },
    prepareProgress({ packet, marker, ownerId }, callbacks) {
      const { attemptId } = packet;
      if (!progress || ownerId === progress.instanceId || active.has(attemptId) || executing.has(attemptId) ||
          !hasCapacity() || cancelled.has(attemptId) || !packet.taskId.startsWith("tsk_ret_") ||
          packet.childWriteLease || packet.capabilityGrants || packet.monetaryReservation || packet.priorAttempt ||
          packet.nativeResultRecovery || packet.requiredDynamicResources || !contract?.compatible(packet, marker)) return;
      try {
        validateMarker(progress, workerId, packet, marker);
        if (!canRestore(progress, marker) || cancelled.has(attemptId)) return;
        const job: Execution = { packet: structuredClone(packet), initialVersion: packet.inputVersion,
          callbacks, controller: new AbortController(), working: workingFor(packet), prepared: true };
        const saved = structuredClone(marker);
        active.set(attemptId, job);
        return { instanceId: progress.instanceId, finish(approved) {
          if (!job.prepared || active.get(attemptId) !== job) return;
          job.prepared = false;
          if (approved) setImmediate(() => void run(job, undefined, saved));
          else {
            job.controller.abort();
            job.working?.close();
            active.delete(attemptId);
          }
        } };
      } catch { return; }
    },
    restoreWaiting({ packet, requestId, prompt, checkpoint }, callbacks) {
      if (!continuation || cancelled.has(packet.attemptId) || checkpoint.revision !== continuation.revision ||
          !contract?.compatible(packet, checkpoint) ||
          !packet.taskId.startsWith("tsk_ret_") || packet.authScope.mode !== "read_only" ||
          packet.childWriteLease || packet.capabilityGrants || packet.monetaryReservation || active.has(packet.attemptId) ||
          waitId(workerId, packet, prompt, checkpoint) !== requestId) return false;
      try {
        const saved = structuredClone(checkpoint);
        const state = decode(saved.json);
        if (cancelled.has(packet.attemptId)) return false;
        const job: Execution = { packet: structuredClone(packet), initialVersion: packet.inputVersion, callbacks, controller: new AbortController(),
          working: workingFor(packet), waiting: { id: requestId, suspended: saved.suspended, resume: () => void run(job, { state, checkpoint: saved }) } };
        active.set(packet.attemptId, job);
        return true;
      } catch { return false; }
    },
    async attachAttempt(ref, callbacks) {
      const job = active.get(ref.attemptId);
      if (job && job.packet.taskId === ref.taskId) job.callbacks = callbacks;
    },
    async cancelAttempt(id) {
      if (!allowUpdates) return { status: "unsupported" };
      const job = active.get(id);
      if (!cancelled.has(id)) {
        cancelled.set(id, job?.submitted ? undefined : job?.packet.inputVersion);
        active.delete(id);
        job?.controller.abort();
        job?.plannerSlot?.cancel();
        job?.working?.close();
      }
      if (!cancelled.get(id)) return { status: "not_found" };
      // An abort signal alone is not a stop. Give cooperative cleanup a turn,
      // then let a fresh query establish whether a slow callback has settled.
      if (executing.has(id)) await new Promise<void>(done => setImmediate(done));
      return { status: executing.has(id) ? "cancel_requested" : "cancel_confirmed" };
    },
    async appendInput(update) {
      const job = active.get(update.attemptId);
      const observation = update.observationRevision !== undefined;
      if (!allowUpdates || !job || (job.waiting?.suspended && !hasCapacity()) || update.taskId !== job.packet.taskId || !update.substantive ||
          update.inputVersion !== job.packet.inputVersion + 1 ||
          (observation && (job.waiting || progress || !memory || !contract?.resource)) ||
          (update.agentQuestionCorrection && (!job.waiting || progress || observation ||
            !update.taskId.startsWith("tsk_ret_"))) ||
          job.waiting?.id !== update.inReplyToRequestId || job.packet.context.reworkPlan) {
        return { stage: "rejected" };
      }
      if (progress && !job.waiting) {
        // A changed objective invalidates the immutable scan. Do not
        // silently run execute again from the beginning under a new input.
        job.controller.abort();
        job.working?.close();
        return { stage: "rejected" };
      }
      const { context } = job.packet;
      const state = context.agent as AgentState | undefined;
      if (!state || state.version !== job.packet.inputVersion) return { stage: "rejected" };
      if (observation) {
        if (!state.route.surface) return { stage: "rejected" };
        const facts = observationsSchema.safeParse([...(state.observations ?? []),
          { inputVersion: update.inputVersion, revision: update.observationRevision, value: update.content }]);
        if (!facts.success) return { stage: "rejected" };
        state.observations = facts.data;
      } else state.input = update.content;
      // An authenticated correction supersedes the wait. Drop the callback
      // before deriving history and abort the old execution below.
      if (update.agentQuestionCorrection) job.waiting = undefined;
      job.packet.inputVersion = state.version = update.inputVersion;
      const updates = (context.subscriptionEvents ??= []) as unknown[];
      if (memory) {
        context.subscriptionEvents = appendRecent(updates as AgentOriginal[], { inputVersion: update.inputVersion,
          input: update.content, kind: observation ? "observation" : job.waiting ? "answer" : "correction" }, memory.maxBytes);
      } else updates.push({ kind: "super_agent.correction", summary: update.content });
      if (!job.waiting && state.planVersion) state.planVersion = update.inputVersion;
      if (job.waiting && (memory || update.inputVersion <= historyLimit)) {
        const { resume } = job.waiting;
        job.waiting = undefined;
        setImmediate(() => { if (!job.controller.signal.aborted) resume(update.content); });
      } else {
        // A correction during computation supersedes only the old computation.
        // Never let its late result acquire the new input version.
        job.controller.abort();
        start(job.packet, job.callbacks, job.initialVersion);
      }
      return { stage: "processed" };
    },
  };
  return new WorkerClient({ ...connection, adapter, requirePreStartAuthorization: true });
}
