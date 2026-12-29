import { bindAllowance, type AgentAllowance } from "./agent-allowance.js";
import { roleReaders } from "./agent-reader.js";
import { workerProgress, type AgentWorkerProgress } from "./agent-scan.js";
import { createHash } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import { z } from "zod";
import type { AgentCheckpoint, TaskPacket } from "../protocol/index.js";
import type { WorkerClient } from "../worker-sdk/index.js";
import type { AgentReads } from "./agent-history.js";
import { pinMemory, type PinnedMemory } from "./agent-memory.js";
import { agentJob, checkedPlan, planningInput, runPlanner, scopeFor, stateSchema, type AgentPlanner, type CheckedPlan } from "./agent-planning.js";
import { token } from "./return-keys.js";
import type { AgentConnection, SuperAgentOptions } from "./super-agent.js";
import { createAgentWorker } from "./super-agent-worker.js";
import { pinSnapshot, type AgentObservationSnapshot } from "./agent-observation-snapshot.js";
import { pinSchedule, PlannerSlot, type AgentPlannerSchedule } from "./agent-schedule.js";

type ExecutionOptions<State> = Pick<SuperAgentOptions<State>,
  "name" | "planner" | "plannerTimeoutMs" | "continuation" | "execute" | "memory"> & {
    readonly repair?: boolean;
    readonly progress?: AgentWorkerProgress;
    readonly observationSnapshot?: AgentObservationSnapshot;
    /** Group corrections only. Requires split, Router-owned private planning with memory. */
    readonly plannerSchedule?: AgentPlannerSchedule;
    readonly allowance?: AgentAllowance;
  };

/** The Worker needs only the execution contract and its local implementations. */
export interface SuperAgentWorkerOptions<State = never> extends ExecutionOptions<State> {
  readonly scope: string;
  /** Rotate on incompatible changes to the domain, planner or executor. */
  readonly revision: string;
  /** Support the Router's single, independently authorized corrective pass. */
  readonly repair?: true;
}

export function memoryLimits(memory?: PinnedMemory) {
  if (!memory) return;
  const { maxBytes, softFraction, hardFraction } = memory;
  return { maxBytes, softFraction, hardFraction };
}

// This label selects a compatible Worker. Only the Router authorizes work.
export function executionResource(name: string, scope: string, revision: string, planner: boolean,
    continuation: string | undefined, budget: ReturnType<typeof memoryLimits>, repair: boolean, progress?: string,
    schedule?: AgentPlannerSchedule, allowance?: string): string {
  const contract = ["axon.agent.execution.v1", token.parse(name), token.parse(scope), token.parse(revision),
    planner, token.optional().parse(continuation), budget, repair, ...(progress ? ["scan.v1", progress] : []),
    ...(schedule ? ["planner.v1", schedule.quietMs, schedule.maxWaitMs] : []),
    ...(allowance ? ["roles.v1", allowance] : [])];
  return "exec:" + createHash("sha256").update(JSON.stringify(contract)).digest("hex");
}

export function defineSuperAgentWorker<State = never>(options: SuperAgentWorkerOptions<State>):
    (connection: Omit<AgentConnection, "resources">) => WorkerClient {
  if (options.repair !== undefined && options.repair !== true) throw new Error("Invalid repair option");
  return executionWorker(options, { scope: options.scope, revision: options.revision });
}

export function executionWorker<State>(options: ExecutionOptions<State>, split?: { scope: string; revision: string },
    repair = !!options.repair):
    (connection: AgentConnection) => WorkerClient {
  const name = token.parse(options.name);
  const roles = split && bindAllowance(options.allowance, name, split);
  if (options.allowance !== undefined && (!roles || !options.planner || !options.memory || options.memory.summarize ||
      options.progress || options.continuation || repair)) {
    throw Error("Role profiles require a split private planner with exact memory");
  }
  const reader = roles?.meteredReader && roleReaders.get(options.execute);
  if (roles?.meteredReader && !reader) throw Error("A metered reader requires defineAgentReader().execute");
  const execute = options.execute.bind(roles ? undefined : options);
  const planner = options.planner?.bind(roles ? undefined : options);
  if (!planner && options.plannerTimeoutMs !== undefined) throw new Error("A planner deadline requires a planner");
  const timeout = z.number().int().min(1).max(30_000).parse(options.plannerTimeoutMs ?? 5000);
  const schedule = options.plannerSchedule === undefined ? undefined : pinSchedule(options.plannerSchedule);
  if (schedule && (!split || !planner || !options.memory || repair || options.progress)) {
    throw Error("Scheduled corrections require a split planner with memory and no repair or progress replay");
  }
  const opt = options.continuation;
  const continuation = opt && {
    revision: token.parse(opt.revision), parse: opt.parse.bind(opt), resume: opt.resume.bind(opt),
  };
  const memory = options.memory && pinMemory(options.memory);
  const budget = memoryLimits(memory);
  const scope = split?.scope;
  if (options.progress && (!split || repair)) throw Error("Progress requires split execution without repair");
  const progress = options.progress && workerProgress(options.progress);
  const snapshot = options.observationSnapshot && pinSnapshot(options.observationSnapshot);
  if (snapshot && (!split || !continuation || !memory || repair || progress || schedule || roles)) {
    throw Error("Observation transfer requires a split read-only continuation with memory");
  }
  const resource = split && executionResource(name, split.scope, split.revision, !!planner,
    continuation?.revision, budget, repair, progress?.revision, schedule, roles?.binding);

  function stateFor(packet: TaskPacket) {
    const state = stateSchema.parse(packet.context.agent);
    if (state.route.name !== name || state.route.execution !== resource ||
        !!schedule !== !!state.route.scheduledPlanner ||
        ((schedule || roles) && (state.route.ownership !== "router" || !state.route.durable || state.route.isBot || state.route.surface)) ||
        (scope !== undefined && state.route.scope !== scope) || !isDeepStrictEqual(state.memory, budget) ||
        state.progressRevision !== progress?.revision || (progress && state.route.ownership !== "router") ||
        state.continuationRevision !== continuation?.revision || !!state.repair !== repair ||
        !!state.planVersion !== !!planner || (state.planVersion ?? 1) > state.version ||
        state.version !== packet.inputVersion || packet.goal !== state.plan.goal || packet.phase !== "execute" ||
        !isDeepStrictEqual(packet.authScope, scopeFor(state.route.scope))) throw new Error("Invalid assignment");
    return state;
  }

  // A targeted assignment or a restored wait need not have passed through
  // resource selection. Check before even invoking the checkpoint parser.
  function compatible(packet: TaskPacket, saved?: AgentCheckpoint, observing = false) {
    try {
      const state = stateFor(packet);
      const { context } = packet;
      const corrective = context.reworkInstructions !== undefined;
      if (corrective !== (context.reworkPlan !== undefined) || (corrective && (!repair || saved)) ||
          (!corrective && planner && !observing && state.planVersion !== packet.inputVersion) ||
          (saved && !!saved.plan !== (!!planner || repair))) return false;
      if (corrective || saved) {
        agentJob(packet.taskId, packet.inputVersion, context, state, saved?.plan ?? context.reworkPlan);
      }
      return true;
    } catch { return false; }
  }

  function jobFor(packet: TaskPacket, plan?: CheckedPlan, reads?: AgentReads) {
    const job = agentJob(packet.taskId, packet.inputVersion, packet.context, stateFor(packet), plan);
    return reads ? reads.view(job) : job;
  }

  return connection => createAgentWorker(connection, name, planner ? "planner" : "agent",
    (packet, control, plan, reads) => {
      const job = jobFor(packet, plan, reads);
      return reader && roles ? reader(job, control, roles) : execute(job, control);
    },
    continuation && { ...continuation, resume: (packet, state, control, plan, reads) =>
      continuation.resume(jobFor(packet, plan, reads), state, control) },
    async (packet, signal, saved, reads, track, observing) => {
      const { context, taskId, inputVersion } = packet;
      const state = stateFor(packet);
      if (!planner && !repair) return;
      if ((saved && (!observing || saved.plan?.inputVersion === state.planVersion)) || context.reworkInstructions !== undefined) {
        return checkedPlan(saved ? saved.plan : context.reworkPlan, state.planVersion ?? 1, context);
      }
      if (!planner) return { ...state.plan, inputVersion: 1 };
      if (!state.planVersion || (!observing && state.planVersion !== inputVersion)) throw new Error("Missing clarification plan");
      const input = planningInput(taskId, inputVersion, context, state);
      // Withdrawal needs evidence of the underlying callback settling, even
      // when runPlanner has already timed out or lost its race with abort.
      const guarded: AgentPlanner = (job, control) => track(() => {
        if (!roles) return planner(job, control);
        return roles.invoke("planner", { key: taskId, inputVersion, scope: job.scope, input }, control.signal,
          id => planner(job, id ? { ...control, operationId: id } : control));
      });
      // Scheduled jobs already do these live Router reads around prepare().
      const confirm = roles && !schedule;
      if (confirm && !reads) throw Error("Missing scoped reader");
      if (confirm) await reads!.confirmObjective(input.input);
      const plan = await runPlanner(roles || state.route.withdrawal || schedule ? guarded : planner,
        reads ? reads.view(input) : input, signal, timeout);
      if (confirm) await reads!.confirmObjective(input.input);
      return { ...plan, inputVersion: state.planVersion };
    }, memory, { resource, compatible, progress, repair, snapshot,
      plannerSlot: schedule && (() => new PlannerSlot(schedule, timeout)) });
}
