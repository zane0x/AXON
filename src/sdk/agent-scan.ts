import { createHash } from "node:crypto";
import { z } from "zod";
import { AgentProgressMarkerSchema, type AgentProgressMarker, type TaskPacket } from "../protocol/index.js";
import { agentJob, stateSchema, type CheckedPlan } from "./agent-planning.js";
import { plain } from "./return-keys.js";
import type { AgentJob } from "./super-agent.js";
import { parseStep, readerProgress, readerRevision, resumable } from "./agent-reader-progress.js";

/** A cumulative measure and a small JSON value. Neither grants permission to run. */
export interface AgentProgressPoint {
  readonly units: number;
  readonly state: unknown;
}

export interface AgentExecutionProgress {
  readonly [readerProgress]?: { readonly revision: string; readonly dataVersion: string };
  readonly restored?: AgentProgressPoint;
  /** Await each durable acknowledgement before reading the next unit. */
  commit(point: AgentProgressPoint): Promise<void>;
}

interface ProgressDomain {
  readonly [readerProgress]?: number;
  readonly revision: string;
  /** Immutable domain snapshot identity, independently known on both sides. */
  dataVersion(job: AgentJob): string;
  /** Pure synchronous validation of this exact input, plan, prefix and count. */
  validate(job: AgentJob, point: AgentProgressPoint): boolean;
}

export interface AgentHostProgress extends ProgressDomain {
  /** Expose a single-operation supervisor signal on the live private inbox. */
  readonly recheck?: true;
  /** Trusted supervisor evidence that this incarnation can never execute again. */
  isFenced(instanceId: string): boolean;
}
export interface AgentWorkerProgress extends ProgressDomain {
  /** Unique per process incarnation. Never reuse, even across restarts. */
  readonly instanceId: string;
}

const label = z.string().min(1).max(128).regex(/^[A-Za-z0-9_.:-]+$/);
function domain(input: ProgressDomain) {
  const limit = input[readerProgress];
  if (readerRevision(input.revision) !== !!limit) throw Error("Use the complete reader progress contract");
  return { ...(limit && { [readerProgress]: limit }),
    revision: label.parse(input.revision), dataVersion: input.dataVersion.bind(input),
    validate: input.validate.bind(input) };
}
export function hostProgress(input: AgentHostProgress) {
  return Object.freeze({ ...domain(input), recheck: z.literal(true).optional().parse(input.recheck),
    isFenced: input.isFenced.bind(input) });
}
export function workerProgress(input: AgentWorkerProgress) {
  return Object.freeze({ ...domain(input), instanceId: label.parse(input.instanceId) });
}

// Hash a stable, parsed packet and explicit fields. The Router checks its own
// stored packet, accepted message, active owner and policy independently.
function fingerprint(workerId: string, packet: TaskPacket, marker: Omit<AgentProgressMarker, "binding">) {
  const { revision, dataVersion, instanceId, units, json, plan } = marker;
  return createHash("sha256").update(JSON.stringify(["axon.scan.v1", workerId, packet,
    revision, dataVersion, instanceId, units, json, plan])).digest("hex");
}

function jobFor(packet: TaskPacket, plan?: CheckedPlan) {
  const state = stateSchema.parse(packet.context.agent);
  if (state.route.ownership !== "router" || !state.route.execution || state.repair ||
      state.version !== packet.inputVersion || !!plan !== !!state.planVersion ||
      (plan && plan.inputVersion !== packet.inputVersion)) throw Error("Invalid scan assignment");
  return agentJob(packet.taskId, packet.inputVersion, packet.context, state, plan);
}

export function validateMarker(domain: ProgressDomain, workerId: string, packet: TaskPacket,
    marker: AgentProgressMarker): AgentProgressPoint {
  const { revision, dataVersion, units, json, plan, binding } = AgentProgressMarkerSchema.parse(marker);
  if (revision !== domain.revision || binding !== fingerprint(workerId, packet, marker)) throw Error("Stale progress");
  const state: unknown = JSON.parse(json);
  plain(state);
  if (domain[readerProgress] && parseStep({ units, state }).attemptId !== packet.attemptId) {
    throw Error("Wrong reader attempt");
  }
  if (JSON.stringify(state) !== json || domain.dataVersion(jobFor(packet, plan)) !== dataVersion ||
      domain.validate(jobFor(packet, plan), { units, state: structuredClone(state) }) !== true) {
    throw Error("Invalid scan point");
  }
  return { units, state };
}

export function canRestore(domain: ProgressDomain, marker: AgentProgressMarker) {
  const limit = domain[readerProgress];
  return !limit || resumable(parseStep({ units: marker.units, state: JSON.parse(marker.json) }), limit);
}

export function scanControl(domain: AgentWorkerProgress, workerId: string, packet: TaskPacket, plan: CheckedPlan | undefined,
    saved: AgentProgressMarker | undefined, current: () => boolean, send: (marker: AgentProgressMarker) => Promise<void>) {
  const restored = saved && validateMarker(domain, workerId, packet, saved);
  if (saved && !canRestore(domain, saved)) throw Error("Reader cannot continue");
  const dataVersion = saved?.dataVersion ?? label.parse(domain.dataVersion(jobFor(packet, plan)));
  let previous = saved;
  let pending = false;
  let failed = false;
  async function commit(point: AgentProgressPoint) {
    try {
      if (pending || failed || !current()) throw Error("Stale or concurrent progress");
      pending = true;
      plain(point);
      const { units, state } = z.object({ units: z.number().int().safe().positive(), state: z.unknown() }).strict().parse(point);
      const json = JSON.stringify(state);
      if (!json || Buffer.byteLength(json) > 8192 || (previous &&
          (units < previous.units || (units === previous.units && json !== previous.json)))) throw Error("Invalid progress");
      const fields = { revision: domain.revision, instanceId: domain.instanceId, dataVersion, units, json, ...(plan && { plan }) };
      const marker = { ...fields, binding: fingerprint(workerId, packet, fields) };
      validateMarker(domain, workerId, packet, marker);
      if (failed || !current()) throw Error("Stale progress");
      await send(marker);
      if (failed || !current()) throw Error("Unconfirmed progress");
      previous = marker;
    } catch (error) {
      failed = true;
      throw error;
    } finally { pending = false; }
  }
  return {
    api: Object.freeze({
      restored, ...(domain[readerProgress] && { [readerProgress]: Object.freeze({ revision: domain.revision, dataVersion }) }),
      commit(point: AgentProgressPoint) {
        // The enclosing execution also fails closed if it forgets to await.
        const receipt = commit(point);
        void receipt.catch(() => {});
        return receipt;
      },
    }),
    started: () => !!previous || pending || failed,
    uncertain: () => pending || failed,
    complete: () => domain.dataVersion(jobFor(packet, plan)) === dataVersion,
  };
}
