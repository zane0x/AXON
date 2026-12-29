import { pinAlerts, type AgentAlerts } from "./agent-alerts.js";
import type { InboxEntry } from "../core/store/agent-inbox.js";
import { sourceHost, type AgentSourceHostOptions, type ObservationPort } from "./agent-sources.js";
import { hostProgress, type AgentHostProgress, type AgentExecutionProgress } from "./agent-scan.js";
import { readerProgress } from "./agent-reader-progress.js";
import { AgentWorkingMemory, pinMemory, type AgentMemoryOptions } from "./agent-memory.js";
import { AgentReads, verificationReader, type VerificationContext } from "./agent-history.js";
import { isDeepStrictEqual } from "node:util";
import { z } from "zod";
import type { TaskPacket } from "../protocol/index.js";
import type { WorkerClient, WorkerClientOptions } from "../worker-sdk/index.js";
import type { AxonPlugin, InboundEvent, TaskPlan, WorkPlugin, WorkPluginContext, WorkPluginEventProposal } from "./types.js";
import type { ReturnChannel, ReturnIntake } from "./return-channel.js";
import { defineReturnCommands, type ReturnCommandOptions } from "./return-commands.js";
import { durableAccess, followKey, observationSelection, pinAttention, type AgentPorts } from "./agent-access.js";
import { pinConversation, type AgentConversation } from "./agent-conversation.js";
import { predecessor, successorAdmission, type AgentSuccessor } from "./agent-successor.js";
import { createDurableInbox } from "./agent-inbox.js";
import type { AgentAttention, AgentDigestSelection, AgentDurableIntake, AgentInbox } from "./agent-attention.js";
import { plain, token } from "./return-keys.js";
import {
  createThreadIntake, deriveSuperAgentScopedKeys, PolicySnapshotSchema, readSuperAgentInboundEnvelope,
  type SuperAgentAssessor, type SuperAgentIntakeDisposition, type SuperAgentPolicyQuery,
  type SuperAgentPolicySnapshot, type SuperAgentPrincipal, type SuperAgentSourceInstance,
} from "./super-agent-intake.js";
import {
  agentJob, clarifiedWords, historyLimit, observationsSchema, planSchema, routeSchema, scopeFor, stateSchema,
  type AgentPlanner, type AgentPlanningInput, type AgentState, type Route,
} from "./agent-planning.js";
import { bindAllowance, type AgentAllowance } from "./agent-allowance.js";
import { executionResource, executionWorker, memoryLimits } from "./agent-execution.js";
import { pinSchedule, type AgentPlannerSchedule } from "./agent-schedule.js";
import { createAgentWorker, textArtifact } from "./super-agent-worker.js";

export interface AgentMessage {
  readonly id: string;
  readonly occurredAt: string;
  readonly principal: SuperAgentPrincipal;
  readonly conversationRef: string;
  readonly text: string;
  readonly kind: "request" | "observation" | "correction";
  /** Authenticated direct request only. Bind the observation at task admission. */
  readonly follow?: import("./agent-sources.js").AgentSubscription;
  /** Original source-local request ID, required for corrections. */
  readonly replyTo?: string;
  /** Authenticated transport metadata, identifying a delivered assistant reply. */
  readonly inReplyTo?: string;
}

/** Trusted transport actions only. A quoted choice can release the exact held text. */
export type AgentAction = Pick<AgentMessage, "id" | "principal" | "conversationRef" | "occurredAt"> & (
  | { readonly kind: "withdraw"; readonly replyTo: string; readonly inReplyTo?: never }
  | { readonly kind: "withdraw"; readonly inReplyTo: string; readonly replyTo?: never }
  | ({ readonly kind: "revise"; readonly text: string; readonly replyTo?: never } &
      (AgentDigestSelection | { readonly inReplyTo: string; readonly item?: never }))
  | import("./agent-turn.js").AmendmentAction
  | { readonly kind: "answer"; readonly inReplyTo: string; readonly replyTo?: never }
);

export interface AgentReceipt {
  /** The exact requested subscription and its task are both routed and still authorized. */
  readonly following?: true;
  /** Read-only evidence for an exact private correction. Pending has no version. */
  readonly amendment?: "pending" | "routed" | "accepted" | "verified";
  readonly inputVersion?: number;
  /** A withdrawal is durable even when the execution outcome is unknown. */
  readonly withdrawal?: "pending" | "stopped" | "unknown";
  /** Durable intake evidence. A conversational reply is distinct from a verified work result. */
  readonly stage?: "received" | "uncertain" | "routed" | "replied";
  readonly deliveryId?: string;
  readonly disposition: SuperAgentIntakeDisposition;
  readonly reason: string;
  readonly taskId?: string;
}

export type AgentReceive = (message: AgentMessage | AgentAction) => Promise<AgentReceipt>;

export interface AgentSource extends SuperAgentSourceInstance {
  readonly principalId: string;
  readonly revision: string;
  start(receive: AgentReceive, inbox?: AgentInbox): void | Promise<void>;
  stop?(): void | Promise<void>;
}

export interface AgentPlan {
  readonly goal: string;
  readonly steps: readonly string[];
}

export interface AgentJob extends AgentPlan, AgentPlanningInput {
  /** Only present for an authorized, version-pinned corrective pass. */
  readonly reworkInstructions?: string;
}

export interface AgentContinuation<State> {
  /** Change on incompatible checkpoint or resume semantics. */
  readonly revision: string;
  /** Pure synchronous validator. Throw on malformed or obsolete data. */
  parse(raw: unknown): State;
  /** For a human answer, job.input is the answer. For a subscribed fact,
   * job.input stays human and job.observations holds the new evidence. */
  resume(job: AgentJob, state: State, control: Pick<AgentExecution, "attemptId" | "signal">): string | Promise<string>;
}

export interface AgentExecution<State = never> {
  readonly progress?: AgentExecutionProgress;
  readonly attemptId: string;
  readonly signal: AbortSignal;
  /** End the invocation at a durable question. Let the signal unwind all
   * the way out of execute. Only offered on split, Router-owned continuations. */
  suspend?(prompt: string, state: State): never;
  /** End this invocation until the task's authorized subscription advances.
   * Requires a split multi-source host, memory and a matching continuation. */
  waitForObservation?(state: State): never;
  /** Wait for the next authorized correction on this execution. */
  ask(prompt: string, ...args: [State] extends [never] ? [] : [state: State]): Promise<string>;
}

export interface SuperAgentOptions<State = never> extends Pick<ReturnChannel, "authorize" | "deliver" | "receipt"> {
  readonly name: string;
  readonly source: AgentSource;
  /** Synchronous authoritative snapshot, also checked at Router handoff. */
  readPolicy(query: SuperAgentPolicyQuery): SuperAgentPolicySnapshot;
  readonly assessor?: SuperAgentAssessor;
  readonly durableIntake?: AgentDurableIntake;
  /** Derive same-owner private work from the Router. Requires durable intake. */
  readonly ownership?: "router";
  /** Read the authenticated conversation's current responsibilities and results. */
  readonly overview?: true;
  readonly conversation?: AgentConversation;
  /** Router-owned private conversations only. A classifier cannot authorize a stop. */
  readonly withdrawal?: { classifyReply(text: string, prompt: string): "answer" | "confirm" };
  /** Opt in to bounded working views and attempt-scoped original input reads. */
  readonly memory?: AgentMemoryOptions;
  readonly attention?: AgentAttention;
  /** Provide exactly one of the synchronous admission plan or the Worker planner. */
  plan?(request: { text: string; summary: string; scope: string; previous?: AgentPlanningInput["previous"];
    clarification?: AgentPlanningInput["clarification"] }): AgentPlan;
  readonly planner?: AgentPlanner;
  /** Worker planner deadline, 1–30000 ms, default 5000. */
  readonly plannerTimeoutMs?: number;
  /** Optional Router-side artifact check before independent verification. */
  preflight?(job: AgentJob, artifact: string, signal?: AbortSignal): boolean | Promise<boolean>;
  /** Requires explicit verifier registration. At most one repair, then review. */
  readonly followUpRejected?: WorkPlugin["followUpRejected"];
  readonly continuation?: AgentContinuation<State>;
  execute(job: AgentJob, execution: AgentExecution<State>): string | Promise<string>;
  verify(job: AgentJob, artifact: string, signal?: AbortSignal, operationId?: string): boolean | Promise<boolean>;
}

export interface SuperAgentCommands extends ReturnCommandOptions {
  /** The original domain owns verification and live pre-start authorization. */
  execute(packet: TaskPacket, signal: AbortSignal): string | Promise<string>;
}

export type AgentConnection = Pick<WorkerClientOptions, "workerId" | "routerUrl" | "authToken" | "tls" | "autoReconnect"> & { resources?: readonly string[] };
export interface SuperAgentHostOptions extends Omit<SuperAgentOptions,
    "planner" | "plannerTimeoutMs" | "execute" | "continuation" | "memory"> {
  /** Keep exact quotes across question delivery and Worker handoff.
   * Pure synchronous domain check. Reject ambiguous replies. */
  readonly recoverAnswers?: { accepts(text: string, prompt: string): boolean };
  /** Optional explicit revisions of this private reader's verified deliveries. */
  readonly successor?: AgentSuccessor;
  /** One explicit change alert per delivered item. Single private source only. */
  readonly alerts?: AgentAlerts;
  readonly progress?: AgentHostProgress;
  /** Optional immutable role profiles shared with the private Worker. */
  readonly allowance?: AgentAllowance;
  /** Match the private Worker's optional correction scheduling contract. */
  readonly plannerSchedule?: AgentPlannerSchedule;
  /** Without a synchronous plan, the Worker must provide a planner. */
  readonly execution: { readonly revision: string; readonly continuation?: string };
  readonly memory?: Omit<AgentMemoryOptions, "summarize">;
}

export interface SuperAgentHost {
  readonly plugin: AxonPlugin;
  readonly channels: readonly ReturnChannel[];
}

export interface SuperAgent extends SuperAgentHost {
  worker(connection: AgentConnection): WorkerClient;
}

// Only ReturnHost can enter this route. An ordinary HTTP event never matches.
export const agentAdapter = Symbol("super agent");
export type AgentChannel = ReturnChannel & { [agentAdapter]: AgentAdapter };
export interface AgentAdapter {
  day?: {
    authorize: AgentConversation["authorize"];
    room(ref: string): string | undefined;
    pending(entry: InboxEntry): boolean;
    canRead(context: Record<string, unknown>, taskId: string, completed: boolean): boolean;
  };
  alerts?: AgentAlerts;
  eventId(localEventId: string, localThreadId: string): string;
  observer?: ObservationPort;
  transfers?: ReturnType<typeof import("./agent-transfers.js").pinTransfers>;
  satisfiesObservation?: import("./agent-observation-snapshot.js").AgentObservationWait["satisfies"];
  observerGrant?(thread: string, scope: string, occurredAt: string): string | undefined;
  work: WorkPlugin;
  attention?: AgentAttention;
  boundedReceipts: boolean;
  memoryBytes?: number;
  routerOwned?: boolean;
  progress?: AgentHostProgress;
  member?(ref: string, occurredAt: string, now: string): boolean;
  withdrawal?: {
    conversation: AgentConversation;
    classifyReply(text: string, prompt: string): "answer" | "confirm";
  };
  sourceCurrent(): boolean;
  access(event: InboundEvent, ref: string, store: AgentPorts["store"], now: string, taskId?: string): boolean;
  start(intake: ReturnIntake, lookup: (ref: string, relation: string) =>
    { taskId: string; context: Record<string, unknown> } | undefined, ports: AgentPorts): Promise<void>;
  matchesRoot(event: InboundEvent, context: string, version: number, scope: string, goal: string): boolean;
  relation(event: InboundEvent): string;
  current(context: Record<string, unknown>, taskId: string, requireBinding?: boolean, allowCompleted?: boolean): boolean;
  /** Current policy only. The Router must separately establish historical ownership. */
  canRead(context: Record<string, unknown>, taskId: string, completed?: boolean): boolean;
  permitsResume(packet: TaskPacket, revision: string, conversationRef: string): boolean;
  plan(event: InboundEvent): TaskPlan;
  amend(ctx: WorkPluginContext, event: InboundEvent, answering: boolean): WorkPluginEventProposal;
}

function host(work: WorkPlugin, channel: ReturnChannel): SuperAgentHost {
  const plugin: AxonPlugin = { name: work.name, register: ctx => ctx.registerWorkPlugin(work) };
  return Object.freeze({ plugin: Object.freeze(plugin), channels: Object.freeze([channel]) });
}

export function rejectionPolicy(decide: NonNullable<WorkPlugin["followUpRejected"]>): NonNullable<WorkPlugin["followUpRejected"]> {
  return result => {
    if (result.verification.reasons.length !== 1) return null;
    const [reason] = result.verification.reasons;
    return reason === "independent_check_failed" || reason === "preflight_failed" ? decide(result) : null;
  };
}

/** Trusted Router callbacks only. No execution module is required here. */
export function defineSuperAgentHost(options: SuperAgentHostOptions | AgentSourceHostOptions): SuperAgentHost {
  const execution = z.object({ revision: token, continuation: token.optional() }).strict().parse(options.execution);
  if ("sources" in options) {
    if ("allowance" in options) throw Error("Role profiles require a single source");
    if ("plannerSchedule" in options) throw Error("Scheduled corrections require a single source");
    return sourceHost(options, (surface, key) => configure(surface, execution.continuation, execution.revision, key));
  }
  return configure(options, execution.continuation, execution.revision);
}

/** A single authenticated source and its private read-only execution domain. */
export function defineSuperAgent<State = never>(options: SuperAgentOptions<State>): SuperAgent;
export function defineSuperAgent(options: SuperAgentCommands): SuperAgent;
export function defineSuperAgent<State>(options: SuperAgentOptions<State> | SuperAgentCommands): SuperAgent {
  if ("commands" in options) {
    if (!options.work.recheckAttemptAuthorization || typeof options.execute !== "function") {
      throw new Error("Commands require an executor and a current domain pre-start check");
    }
    const pair = defineReturnCommands(options);
    const execute = options.execute.bind(options);
    const worker = (connection: AgentConnection) => createAgentWorker(connection, pair.work.name,
      "commands", (packet, control) => execute(packet, control.signal));
    return Object.freeze({ ...host(pair.work, pair.channel), worker });
  }
  if (!!options.plan === !!options.planner || (!options.planner && options.plannerTimeoutMs !== undefined)) {
    throw new Error("Provide either plan or planner");
  }
  const worker = executionWorker(options, undefined, !!options.followUpRejected);
  return Object.freeze({ ...configure(options, options.continuation?.revision), worker });
}

function configure(options: Omit<SuperAgentHostOptions, "execution">, continuation?: string, execution?: string, surface?: string): SuperAgentHost {
  const { name, source, assessor, ownership } = options;
  if (ownership !== undefined && (ownership !== "router" || !options.durableIntake ||
      (options.followUpRejected && !surface))) {
    throw new Error("Router ownership requires durable intake and a multi-source host for repair");
  }
  const local = ownership === "router";
  if (options.progress && (!local || !execution)) throw Error("Progress requires split, Router-owned private execution");
  const progress = options.progress && hostProgress(options.progress);
  let owner: AgentPorts | undefined;
  const { kind, instanceId, selfActorId, principalId, revision, eventSource = kind + ":" + instanceId } = source;
  const identity = Object.freeze({ kind, instanceId, selfActorId, eventSource });
  [name, principalId, revision, selfActorId].forEach(s => token.parse(s));
  const policyFor = options.readPolicy.bind(options);

  // The host grants real access. Only the association can come from the
  // paired Router. An explicit denial or conflict can never be filled in.
  function policy(query: SuperAgentPolicyQuery, allowCompleted = false): SuperAgentPolicySnapshot {
    if (!local) return policyFor(query);
    if (!owner?.active() || !query.conversationRef) throw new Error("No current private source");
    const snapshot = PolicySnapshotSchema.parse(policyFor(Object.freeze(query)));
    if (!query.taskId) return snapshot;
    const checked = owner.binding(query, allowCompleted);
    const supplied = snapshot.workBinding;
    if (!checked || (supplied !== undefined && !isDeepStrictEqual(checked, supplied))) {
      return { ...snapshot, workBinding: null };
    }
    return { ...snapshot, workBinding: checked };
  }
  const readPolicy = (query: SuperAgentPolicyQuery) => policy(query);
  const memory = options.memory && pinMemory(options.memory);
  const budget = memoryLimits(memory);
  if (options.conversation && (!options.durableIntake || assessor)) {
    throw new Error("Conversation requires durableIntake and supplies its own provider");
  }
  const roles = bindAllowance(options.allowance, name, { principalId });
  const conversation = options.conversation && pinConversation(options.conversation, !!roles);
  if (conversation?.amendmentIntent && (!local || !options.overview || roles || progress?.[readerProgress])) {
    throw Error("Amendment prompts require a private overview with editable requests");
  }
  if (roles && (!local || !execution || !memory || !conversation || conversation.reconcile ||
      options.plan || progress || continuation || surface || options.alerts || options.successor)) {
    throw Error("Role profiles require a split private conversation with a Worker planner and memory");
  }
  if (options.overview !== undefined && (options.overview !== true || !local || !conversation)) {
    throw Error("Overview requires a Router-owned private conversation");
  }
  if (options.successor && (!local || !execution || !conversation || !memory)) {
    throw Error("Successors require a split Router-owned conversation with memory");
  }
  const approve = options.successor?.approve.bind(options.successor);
  const authorize = options.authorize.bind(options);
  function prior(route: Route, count?: number) {
    if (!approve || !owner) throw Error("Successors disabled");
    return predecessor(owner, eventSource, route, count);
  }
  if (options.withdrawal && (!conversation || !local)) throw new Error("Withdrawal requires a Router-owned conversation");
  const classifyReply = options.withdrawal?.classifyReply.bind(options.withdrawal);
  if (options.recoverAnswers !== undefined && (!conversation || !local || !execution || !continuation ||
      surface || progress?.[readerProgress] || typeof options.recoverAnswers?.accepts !== "function")) {
    throw Error("Answer recovery requires a single private Router-owned conversation with a mutable split continuation");
  }
  const accepts = options.recoverAnswers?.accepts.bind(options.recoverAnswers);
  const attention = options.attention && pinAttention(options.attention);
  if (options.alerts !== undefined && (!local || !execution || !memory || !attention || surface)) {
    throw Error("Alerts require split Router ownership, memory and single-source attention");
  }
  const alerts = options.alerts !== undefined ? pinAlerts(options.alerts) : undefined;
  const plan = options.plan?.bind(options);
  const planner = !plan;
  const schedule = options.plannerSchedule === undefined ? undefined : pinSchedule(options.plannerSchedule);
  if (schedule && (!local || !execution || !planner || !memory || progress || surface)) {
    throw Error("Scheduled corrections require split Router-owned private planning with memory");
  }
  const preflight = options.preflight?.bind(roles ? undefined : options);
  const followUp = options.followUpRejected?.bind(options);
  const verify = options.verify.bind(roles ? undefined : options);
  const sourceStart = source.start;
  const start = sourceStart.bind(source);
  const resource = (scope: string) => execution && executionResource(name, scope, execution,
    planner, continuation, budget, !!followUp, progress?.revision, schedule, roles?.binding);
  // Pending private intake also belongs to this registration, even before
  // an assessor has selected a scope or a task exists.
  const contract = local || execution ? JSON.stringify([ownership, resource("*"), ...(classifyReply ? ["withdraw.v1"] : []), ...(surface ? [surface] : [])]) : undefined;
  const durable = options.durableIntake && durableAccess(options.durableIntake, identity, name,
    principalId, revision, readPolicy, conversation?.name, local, contract, !!surface);

  // Reconstruct the trusted query from the admitted route, never from a
  // planner proposal. A recovered pending event has to pass the same check.
  function current(route: Route, taskId?: string, allowCompleted = false, receiptOnly = false): boolean {
    if ((roles && route.scope !== roles.scope) || !!route.scheduledPlanner !== !!schedule || route.surface !== surface || route.name !== name ||
        route.revision !== revision || route.taskId !== taskId ||
        route.execution !== resource(route.scope) || route.ownership !== ownership || !!route.withdrawal !== !!classifyReply || (local && route.isBot) ||
        (route.predecessor && !approve) || !!route.durable !== !!durable || !!route.attention !== !!attention) return false;
    const { scope, threadKey, relationKey, localWorkKey, policyRevision } = route;
    const ref = local && owner?.store?.read(eventSource, localWorkKey)?.message.conversationRef;
    const query: SuperAgentPolicyQuery = {
      ...(ref && { conversationRef: ref }),
      stage: "pre_effect", sourceKind: kind, sourceInstanceId: instanceId, sourceLabel: eventSource,
      principalId, scope, threadKey, triggerKind: taskId ? "follow_up" : "direct_request",
      ...(taskId && { relationKey, taskId, localWorkKey, mandatePolicyRevision: policyRevision }),
    };
    const grant = PolicySnapshotSchema.parse(receiptOnly ? policyFor(Object.freeze(query)) : policy(query, allowCompleted));
    const b = grant.workBinding;
    return grant.sourceEnabled && !grant.revoked && grant.principalAuthorized &&
      (!route.predecessor || grant.assessmentEnabled !== false) &&
      (!route.isBot || grant.allowBotActors === true) && grant.revision === policyRevision &&
      grant.allowedScopes.includes(scope) && (!taskId || (receiptOnly && b === undefined) || (b?.taskId === taskId &&
        b.localWorkKey === localWorkKey && (b.status === "open" || (local && allowCompleted && b.status === "terminal")) &&
        b.ownedByPrincipal === true &&
        b.mandatePolicyRevision === policyRevision && b.mandateScope === scope));
  }

  function configured(state: AgentState) {
    return isDeepStrictEqual(state.memory, budget) && state.route.name === name && state.progressRevision === progress?.revision && state.continuationRevision === continuation &&
      !!state.planVersion === !!planner && !!state.repair === !!followUp &&
      (state.planVersion ?? 1) <= state.version;
  }

  function permitted(state: AgentState, taskId: string, requireBinding: boolean, allowCompleted = false) {
    return configured(state) && current(state.route) && ((state.version === 1 && !requireBinding && !memory && !local) ||
      current({ ...state.route, taskId }, taskId, allowCompleted));
  }

  const work: WorkPlugin = {
    name, requiresVerification: true, matches: () => false, deriveGroupKey: () => undefined,
    createInitialPlan() { throw new Error("Private agent source required"); },
    ...(followUp && { followUpRejected: rejectionPolicy(followUp) }),
    recheckAttemptAuthorization(ctx) {
      const state = stateSchema.parse(ctx.context.agent);
      return state.version === ctx.inputVersion && ctx.goal === state.plan.goal &&
        isDeepStrictEqual(ctx.authScope, scopeFor(state.route.scope)) &&
        permitted(state, ctx.taskId, !!ctx.context.reworkPlan)
        ? { decision: "allow" } : { decision: "deny" };
    },
    async verifyResult(ctx, result, version, signal) {
      const rejected = (reason: string) =>
        ({ status: "rejected" as const, summary: "Report not verified", reasons: [reason] });
      const state = stateSchema.parse(ctx.context.agent);
      const repair = !!ctx.context.reworkPlan;
      const authorized = () => !signal?.aborted && permitted(state, ctx.taskId, repair);
      let job: AgentJob;
      try {
        if (result.inputVersion !== version || result.unresolved.length || result.evidence.length ||
            result.capabilityGrantUses || ctx.goal !== state.plan.goal ||
            !isDeepStrictEqual(result.artifacts, [textArtifact(ctx.taskId, version, result.conclusion, repair)])) {
          return rejected("invalid_report");
        }
        job = agentJob(ctx.taskId, version, ctx.context, state, result.metadata?.agentPlan);
      } catch { return rejected("invalid_report"); }
      if (!authorized()) return rejected("not_authorized");
      // Verification receives its own current evidence, never a Worker brief.
      const reader = (ctx as VerificationContext)[verificationReader];
      const reads = memory && reader && new AgentReads(new AgentWorkingMemory({ ...memory, summarize: undefined }),
        version, reader, signal);
      const unavailable = () => ({ status: "needs_review" as const, summary: "Original input unavailable",
        reasons: ["original_input_unavailable"] });
      if (memory && !reads) return unavailable();
      try {
        if (reads) job = reads.view(job);
        if (preflight) {
          const complete = await preflight(job, result.conclusion, signal);
          if (reads?.failed) return unavailable();
          if (!authorized()) return rejected("not_authorized");
          if (complete !== true) return rejected(complete === false ? "preflight_failed" : "invalid_check");
        }
        let ok: boolean;
        if (roles) {
          const { memory: _memory, ...view } = job;
          try {
            ok = await roles.invoke("verifier", { key: ctx.taskId, inputVersion: version, scope: job.scope,
              input: [view, result.conclusion] }, signal, id => verify(job, result.conclusion, signal, id));
          } catch {
            return reads?.failed ? unavailable() : rejected("verification_unavailable");
          }
        } else ok = await verify(job, result.conclusion, signal);
        if (reads?.failed) return unavailable();
        if (!authorized()) return rejected("not_authorized");
        return ok === true ? { status: "verified", summary: "Verified report", reasons: [] } :
          rejected(ok === false ? "independent_check_failed" : "invalid_check");
      } catch (error) {
        if (reads?.failed) return unavailable();
        throw error;
      } finally { reads?.close(); }
    },
  };

  function canRead(context: Record<string, unknown>, taskId: string, completed = false) {
    const state = stateSchema.parse(context.agent);
    return configured(state) && current(state.route) && current({ ...state.route, taskId }, taskId, completed, true);
  }

  const adapter: AgentAdapter = {
    canRead,
    day: options.overview && durable && conversation ? {
      authorize: conversation.authorize,
      room(ref) {
        const time = owner?.now();
        if (!time || !owner?.active() || principalId === selfActorId || !durable.member(ref, time, time)) return;
        const { threadKey } = deriveSuperAgentScopedKeys({ source: identity, localThreadId: ref, localEventId: "overview" });
        const grant = PolicySnapshotSchema.parse(readPolicy({ stage: "pre_effect", triggerKind: "direct_request",
          sourceKind: kind, sourceInstanceId: instanceId, sourceLabel: eventSource, principalId, conversationRef: ref, threadKey }));
        if (grant.sourceEnabled && !grant.revoked && grant.principalAuthorized && grant.allowedScopes.length) return grant.revision;
      },
      pending(entry) {
        const p = entry.proposal;
        if (entry.contract !== contract || entry.name !== name || entry.revision !== revision || entry.successor ||
            !isDeepStrictEqual(entry.identity, identity) || entry.message.id !== entry.id ||
            entry.conversation !== conversation.name || p?.decision !== "accept" || entry.message.inReplyTo) return false;
        const grant = durable.check(entry.message, owner!.now(), "pre_effect", p.scope);
        return grant?.revision === entry.policyRevision && grant.allowedScopes.includes(p.scope);
      },
      canRead,
    } : undefined,
    alerts,
    eventId: (localEventId, localThreadId) =>
      deriveSuperAgentScopedKeys({ source: identity, localEventId, localThreadId }).eventId,
    observerGrant(thread, scope, occurredAt) {
      if (!surface || !owner?.active() || !durable?.member(thread, occurredAt, owner.now())) return;
      const { threadKey } = deriveSuperAgentScopedKeys({ source: identity, localThreadId: thread, localEventId: "observation" });
      const p = PolicySnapshotSchema.parse(readPolicy({ stage: "pre_effect", triggerKind: "observation",
        sourceKind: kind, sourceInstanceId: instanceId, sourceLabel: eventSource, principalId,
        conversationRef: thread, threadKey, scope }));
      if (p.sourceEnabled && !p.revoked && p.principalAuthorized && p.allowedScopes.includes(scope)) {
        return JSON.stringify([identity, principalId, revision, p.revision]);
      }
    },
    member: durable?.member,
    ...(classifyReply && durable && conversation && { withdrawal: { conversation, classifyReply } }),
    work: Object.freeze(work), progress, attention, routerOwned: local, memoryBytes: memory?.maxBytes, boundedReceipts: !!attention || !!durable,
    sourceCurrent: () => source.kind === kind && source.instanceId === instanceId &&
      source.selfActorId === selfActorId && source.principalId === principalId && source.revision === revision &&
      (source.eventSource ?? source.kind + ":" + source.instanceId) === eventSource && source.start === sourceStart,
    access(event, ref, store, now, taskId) {
      const route = routeSchema.parse(event.payload.route);
      if (!!route.durable !== !!durable || !!route.attention !== !!attention) return false;
      if (!durable) {
        if (!attention || event.kind === "super_agent.correction") return true;
        const keys = deriveSuperAgentScopedKeys({ source: identity, localThreadId: ref, localEventId: route.localWorkKey });
        return route.threadKey === keys.threadKey && route.relationKey === keys.relationKey;
      }
      if (event.kind === "super_agent.correction" || (surface && event.kind === "super_agent.observation")) {
        return durable.member(ref, event.occurredAt, now);
      }
      return durable.permits(event, ref, store, now, route, taskId) && current(route) &&
        (!!taskId || !route.predecessor || !!prior(route));
    },
    matchesRoot(event, context, version, scope, goal) {
      const state = stateSchema.parse(JSON.parse(context).agent);
      return configured(state) && state.version === version && state.request === event.rawText &&
        state.plan.goal === goal && isDeepStrictEqual(state.route, event.payload.route) &&
        isDeepStrictEqual(JSON.parse(scope), scopeFor(state.route.scope)) &&
        (!state.previous || isDeepStrictEqual(state.previous, prior(state.route, state.previous.length)));
    },
    relation: event => routeSchema.parse(event.payload.route).relationKey,
    current: (context, taskId, requireBinding = false, allowCompleted = false) =>
      permitted(stateSchema.parse(context.agent), taskId, requireBinding || !!context.reworkPlan, allowCompleted),
    permitsResume(packet, revision, conversationRef) {
      if (!continuation || revision !== continuation) return false;
      const state = stateSchema.parse(packet.context.agent);
      const { route } = state;
      const keys = deriveSuperAgentScopedKeys({ source: identity, localThreadId: conversationRef, localEventId: route.localWorkKey });
      return configured(state) && state.continuationRevision === revision && route.threadKey === keys.threadKey &&
        route.relationKey === keys.relationKey && state.version === packet.inputVersion &&
        packet.goal === state.plan.goal && isDeepStrictEqual(packet.authScope, scopeFor(route.scope)) &&
        current(route) && current({ ...route, taskId: packet.taskId }, packet.taskId);
    },
    plan(event) {
      const route = routeSchema.parse(event.payload.route);
      if (event.kind !== "super_agent.request" || !current(route)) throw new Error("No current mandate");
      const text = event.rawText!;
      const inputs = route.predecessor ? { previous: prior(route) } : {};
      // Route and authorize without waiting for, or taking instructions from, a Worker.
      const proposal = plan ? planSchema.parse(plan({ text, summary: route.summary, scope: route.scope, ...inputs,
        ...clarifiedWords(text, route.clarificationOffset) })) :
        { goal: "Read-only report", steps: ["Plan and execute within the assigned scope"] };
      return {
        title: proposal.goal, goal: proposal.goal, phase: "execute", authScope: scopeFor(route.scope),
        requiredResources: [resource(route.scope) ?? name], requiredCapabilities: { supportsAppendInput: true, supportsQuery: true,
          ...((continuation || progress) && { supportsResume: true }) },
        deliverableSpec: { outputFormat: "text", instructions: proposal.steps.join("\n") },
        ...(followUp && { verificationFollowUp: true, reworkPolicy: { affinity: "none", maxReworks: 1 } }),
        context: { agent: { route, ...inputs, plan: proposal, request: text, input: text, version: 1, ...(budget && { memory: budget }),
          ...(planner && { planVersion: 1 }), ...(followUp && { repair: true }),
          ...(progress && { progressRevision: progress.revision }),
          ...(continuation && { continuationRevision: continuation }) } },
      };
    },
    amend(ctx, event, answering) {
      const state = stateSchema.parse(ctx.context.agent);
      const route = routeSchema.parse(event.payload.route);
      const root = state.route;
      const observed = !!surface && event.kind === "super_agent.observation";
      if (!configured(state) || ctx.context.reworkPlan || state.version !== ctx.inputVersion ||
          (observed ? answering : event.kind !== "super_agent.correction") ||
          route.threadKey !== root.threadKey || route.relationKey !== root.relationKey ||
          route.scope !== root.scope || route.policyRevision !== root.policyRevision ||
          route.localWorkKey !== root.localWorkKey || !current(root) || !current(route, ctx.taskId)) {
        throw new Error("No current binding");
      }
      const change = observed ? { observations: observationsSchema.parse([...(state.observations ?? []), {
        inputVersion: ctx.inputVersion + 1, revision: event.payload.revision, value: event.rawText,
      }]) } : { input: event.rawText };
      return { action: "update_input", substantive: true, summary: event.rawText,
        contextPatch: { agent: { ...state, version: ctx.inputVersion + 1, ...change,
          ...(planner && !answering && { planVersion: ctx.inputVersion + 1 }) } } };
    },
    async start(intake, lookup, ports) {
      if (local && owner?.active()) throw new Error("Already bound to another Router");
      if (local) owner = ports;
      type Choice = Extract<import("./agent-turn.js").AmendmentSelection, { mode: "claimed" }>;
      // A choice is live only during this submit. Keep follow metadata out of
      // the route passed to planners, Workers and subsequent corrections.
      const submit = async (choice: Choice | undefined, follow: AgentMessage["follow"], input: InboundEvent, ref: string) => {
        const release = choice && ports.choiceEvents?.arm(choice.message, choice.live);
        if (choice && !release) throw Error("Amendment unavailable");
        try {
          if (follow) input.payload.follow = followKey(follow);
          return await intake.submit(input, ref);
        } finally { release?.(); }
      };
      const makeGate = (assessor?: SuperAgentAssessor, beforeSubmit?: () => boolean,
          link: Pick<Route, "answer" | "clarificationOffset" | "predecessor"> = {}, choice?: Choice) =>
        createThreadIntake({ readPolicy, assessor }, async (event, _signal, trigger) => {
          const env = readSuperAgentInboundEnvelope(event)!;
          const target = trigger.attributedWork;
          // Store stable decision fields only. Mandate issue time changes on replay.
          const scope = env.mandate?.scope ?? env.admittedScope!;
          const route: Route = {
            ...(schedule && { scheduledPlanner: true }),
            name, revision, scope, ...(surface && { surface }), ...(local && { ownership }), ...(classifyReply && { withdrawal: true }), ...(execution && { execution: resource(scope) }),
            policyRevision: env.mandate?.policyRevision ?? env.admittedPolicyRevision!,
            threadKey: env.threadKey, relationKey: env.relationKey, summary: env.summary,
            localWorkKey: target?.localWorkKey ?? trigger.localEventId, isBot: trigger.principal.isBot === true,
            ...(durable && { durable: true }), ...(attention && { attention: true }),
            ...(target && { taskId: target.taskId }), ...link,
          };
          // Recheck the shared source ID after asynchronous assessment. Only
          // a consumed choice may submit its originally held words as input.
          if (choice && (event.kind !== "super_agent.correction" || route.answer !== undefined ||
              choice.message.id !== trigger.localEventId || choice.message.text !== event.rawText ||
              choice.message.occurredAt !== event.occurredAt || choice.message.conversationRef !== trigger.thread.localThreadId ||
              choice.binding.taskId !== target?.taskId || choice.binding.root !== target?.localWorkKey ||
              !await choice.reauthorize())) throw Error("Stale amendment");
          const reservation = ports.store?.read(eventSource, trigger.localEventId);
          if (!!reservation?.amendmentChoice !== !!choice || reservation?.amendmentPrompt !== undefined ||
              ports.alertAction?.(trigger.localEventId)) throw new Error();
          const control = ports.store?.controls?.read(eventSource, trigger.localEventId);
          if (control && (!control.confirmed || !control.consumed || control.taskId !== target?.taskId ||
              control.input.kind !== "request" || control.input.inReplyTo !== route.answer ||
              control.input.text !== event.rawText || control.input.occurredAt !== event.occurredAt)) throw new Error();
          if (!current(route, target?.taskId) || (beforeSubmit && !beforeSubmit())) throw new Error();
          const follow = target ? undefined : reservation?.follow ?? reservation?.message.follow;
          const receipt = await submit(choice, follow, { ...event, subscriptionKey: env.relationKey,
            payload: { route } }, trigger.thread.localThreadId);
          if (receipt.routingStatus !== "ROUTED" || (target && target.taskId !== receipt.taskId)) throw new Error();
          return { ...receipt, eventId: event.eventId };
        }, local);

      const gate = makeGate(assessor);
      const handle = async (message: AgentMessage, intakeGate = gate): Promise<AgentReceipt> => {
        const { id, principal, occurredAt, kind, conversationRef, text, replyTo } = message;
        if (principal?.actorId !== principalId || principal.verified !== true || principalId === selfActorId ||
            !token.safeParse(conversationRef).success || !token.safeParse(id).success ||
            typeof text !== "string" || !text.trim() || !["request", "observation", "correction"].includes(kind) ||
            (kind === "correction" ? !token.safeParse(replyTo).success : replyTo !== undefined)) {
          return { disposition: "denied", reason: "invalid_source_message" };
        }
        const thread = { localThreadId: conversationRef };
        let overflow = false;
        let attributedWork;
        if (replyTo) {
          let found;
          try {
            const { relationKey } = deriveSuperAgentScopedKeys({ source: identity, localThreadId: conversationRef,
              localEventId: id, localWorkKey: replyTo });
            found = lookup(conversationRef, relationKey);
          } catch { return { disposition: "withheld", reason: "no_current_work" }; }
          const state = stateSchema.safeParse(found?.context.agent);
          if (!found || !state.success || state.data.route.localWorkKey !== replyTo) {
            return { disposition: "withheld", reason: "no_current_work" };
          }
          if (found.context.reworkPlan) return { disposition: "withheld", reason: "repair_in_progress" };
          if (!memory && state.data.version > historyLimit) return { disposition: "withheld", reason: "input_history_overflow" };
          // Commit the first excess version to supersede old work. Neither the
          // Worker nor the verifier may use a truncated history to finish it.
          overflow = !memory && state.data.version === historyLimit;
          attributedWork = { taskId: found.taskId, localWorkKey: replyTo,
            mandateScope: state.data.route.scope, mandatePolicyRevision: state.data.route.policyRevision };
        }
        const result = await intakeGate.handle({ source: identity, thread, principal, localEventId: id,
          occurredAt, text, kind: kind === "observation" ? kind : replyTo ? "follow_up" : "direct_request",
          ...(attributedWork && { attributedWork, correction: true }) });
        const { disposition, reason, taskId } = result;
        if (overflow && taskId && disposition === "accepted_follow_up") {
          return { disposition, taskId, reason: "input_history_overflow" };
        }
        return { disposition, reason, ...(taskId && ["accepted", "accepted_follow_up", "duplicate"].includes(disposition) && { taskId }) };
      };

      if (durable && !ports.store) throw new Error("Durable intake requires the Router inbox");
      const inbox = durable && createDurableInbox({
        options: durable.options, source: eventSource, identity, name, principalId, revision, assessor, contract, attention: !!attention,
        store: ports.store!, now: ports.now,
        conversation, roles, progress: ports.progress, describe: ports.describe, day: ports.day, foreground: ports.foreground,
        successor: approve && successorAdmission(ports.previous, authorize, approve),
        check: (message, stage, scope) => ports.active() ? durable.check(message, ports.now(), stage, scope) : undefined,
        inspect: message => ports.inspect(message, deriveSuperAgentScopedKeys({ source: identity,
          localThreadId: message.conversationRef, localEventId: message.id })),
        handle: (message, wrapped, guard, offset, predecessor) =>
          handle(message, makeGate(wrapped, guard, predecessor ? { predecessor } : offset ? { clarificationOffset: offset } : {})),
      });
      const answers = accepts && ports.answers?.(
        (message, prompt) => !!durable?.check(message, ports.now(), "pre_effect") &&
          (!classifyReply || classifyReply(message.text, prompt) === "answer") && accepts(message.text, prompt) === true,
        (message, root, live) => handle({ ...message, kind: "correction", replyTo: root },
          makeGate(undefined, live, { answer: message.inReplyTo })));
      if (accepts && !answers) throw Error("Missing private answer inbox");
      const ordinary = async (message: AgentMessage, checked = false, follow?: AgentMessage["follow"]): Promise<AgentReceipt> => {
        if (!ports.active()) return { disposition: "withheld", reason: "source_inactive" };
        if (local && (message?.principal?.isBot || message?.kind === "observation")) {
          return { disposition: "denied", reason: "private_requests_only" };
        }
        if (message?.inReplyTo !== undefined && (!conversation || message.kind !== "request")) {
          return { disposition: "denied", reason: "invalid_reply_link" };
        }
        if (inbox && message?.kind === "request") {
          if (message.inReplyTo && conversation && durable) {
            try {
              plain(message);
              const input = structuredClone(message);
              const { conversationRef, inReplyTo } = input;
              if (!inReplyTo || !durable.check(input, ports.now())) throw new Error();
              if (answers && !ports.store!.controls?.read(eventSource, input.id)) {
                const receipt = await answers(input, false);
                if (receipt) return receipt;
              }
              const task = ports.progress(conversationRef)?.find(t => t.question?.deliveryId === inReplyTo);
              if (task) {
                if (classifyReply && !checked) throw new Error();
                if (ports.store!.read(eventSource, input.id)) throw new Error();
                const live = () => ports.active() && !!durable.check(input, ports.now(), "pre_effect") &&
                  !!ports.progress(conversationRef)?.some(t => t.taskId === task.taskId &&
                    t.question?.deliveryId === inReplyTo);
                return handle({ ...input, kind: "correction", replyTo: task.localWorkKey },
                  makeGate(undefined, live, { answer: inReplyTo }));
              }
            } catch { return { disposition: "withheld", reason: "invalid_reply_link" }; }
          }
          return inbox.receive(message, follow);
        }
        // Removing an opt-in cannot turn a journalled input into a new
        // assessment, or allow a correction to reuse its source ID.
        if (message?.kind === "request" || message?.kind === "correction") {
          try {
            if (!token.safeParse(message.id).success || ports.store?.read(eventSource, message.id) ||
                (durable && !durable.member(message.conversationRef, message.occurredAt, ports.now()))) {
              return { disposition: "withheld", reason: "intake_unavailable" };
            }
          } catch { return { disposition: "unavailable", reason: "intake_unavailable" }; }
        }
        return handle(message);
      };
      const routeInput = async (input: AgentMessage | AgentAction, lookup: boolean,
          follow?: AgentMessage["follow"]): Promise<AgentReceipt> => {
        const denied: AgentReceipt = { disposition: "withheld", reason: "invalid_private_action" };
        try {
          if (!ports.active()) return { disposition: "withheld", reason: "source_inactive" };
          if (lookup) {
            plain(input);
            input = structuredClone(input);
          }
          if ("follow" in input && (!surface || input.kind !== "request" || input.inReplyTo !== undefined ||
              !input.follow)) return denied;
          const validId = token.safeParse(input.id).success;
          if (validId && ports.alertAction?.(input.id)) return denied;
          if (input.kind === "amend") {
            const events = ports.choiceEvents;
            if (!validId || !local || !conversation?.amendmentIntent || !events || !inbox?.selectAmendment) return denied;
            const keys = (m: AgentMessage) => deriveSuperAgentScopedKeys({ source: identity,
              localEventId: m.id, localThreadId: m.conversationRef, localWorkKey: m.replyTo });
            const selected = await inbox.selectAmendment(input, lookup, m => events.reserve(m, keys(m)));
            if (!selected || !ports.active()) return denied;
            const { message, binding } = selected;
            const uncertain: AgentReceipt = { disposition: "unavailable", stage: "uncertain", reason: "submission_outcome_uncertain" };
            let result: AgentReceipt | undefined;
            try {
              // Only the transaction winner may enter the correction gate, even
              // if the process stops before it can observe a Router receipt.
              if (selected.mode === "claimed") {
                if (lookup || !selected.live()) return denied;
                result = await handle(message, makeGate(undefined, selected.live, {}, selected));
              }
              const proof = events.inspect(message, keys(message));
              if (!proof) return uncertain;
              if (proof.amendment === "pending") return proof;
              if (proof.stage !== "routed" || proof.taskId !== binding.taskId ||
                  proof.inputVersion !== binding.inputVersion + 1) return uncertain;
              return result?.disposition === "accepted_follow_up" && result.taskId === proof.taskId
                ? { ...proof, disposition: result.disposition, reason: result.reason } : proof;
            } catch { return uncertain; }
          }
          if (validId && ports.store?.read(eventSource, input.id)?.amendmentChoice) return denied;
          if (validId && ports.store?.read(eventSource, input.id)?.answer) {
            plain(input);
            if (!answers || input.kind !== "request") return denied;
            const message = structuredClone(input);
            if (!durable?.check(message, ports.now())) return denied;
            return await answers(message, true) ?? denied;
          }
          if (input.kind === "revise") return approve && inbox ? inbox.revise(input, lookup) : denied;
          const control = classifyReply || (progress?.[readerProgress] && input.kind === "correction");
          if (control || (validId && ports.store?.controls?.read(eventSource, input.id))) {
            if (!control || !ports.control) return denied;
            plain(input);
            input = structuredClone(input);
            const result = await ports.control(input, lookup ? undefined : held => ordinary(held, true));
            if (result) return result;
          }
          if (input.kind === "withdraw" || input.kind === "answer") return denied;
          if (!lookup) return ordinary(input, false, follow);
          if (input.kind === "correction" && local && inbox) {
            const hidden: AgentReceipt = { disposition: "denied", reason: "no_current_authority" };
            try {
              const keys = deriveSuperAgentScopedKeys({ source: identity, localEventId: input.id,
                localThreadId: input.conversationRef, localWorkKey: input.replyTo });
              return ports.inspect(input, keys) ?? hidden;
            } catch { return hidden; }
          }
          return inbox ? inbox.lookup(input) : { disposition: "withheld", reason: "no_durable_intake" };
        } catch { return denied; }
      };
      const receive = async (message: AgentMessage | AgentAction, link?: AgentMessage["follow"]): Promise<AgentReceipt> => {
        const run = () => routeInput(message, false, link);
        if (!conversation || !ports.foreground) return run();
        // Cover the whole private turn, including any asynchronous choice
        // before ordinary intake. Lookups and observer events take no slot.
        try {
          plain(message);
          const { principal, conversationRef } = message;
          if (message.kind !== "observation" && principal.verified === true && !principal.isBot &&
              principal.actorId === principalId && token.safeParse(conversationRef).success) {
            return ports.foreground(conversationRef, run);
          }
        } catch { return { disposition: "withheld", reason: "invalid_private_action" }; }
        return run();
      };
      if (!attention && !durable) return start(receive);
      const follow: NonNullable<AgentInbox["follow"]> = async (original, link) => {
        try {
          plain(original);
          plain(link);
          const input = structuredClone(original);
          const selected = Object.freeze(observationSelection.parse(link));
          if (!surface || !inbox || input.kind !== "request" || input.inReplyTo !== undefined ||
              "follow" in input || selected.source === eventSource) throw Error("Invalid follow request");
          return ports.track(receive(input, selected));
        } catch { return { disposition: "withheld", reason: "invalid_follow_request" }; }
      };
      const subscription = (drop: boolean): NonNullable<AgentInbox["subscribe"]> => (original, link) => {
        try {
          plain(original);
          plain(link);
          if (!surface || !ports.active()) return false;
          const input = structuredClone(original);
          const message = ports.store?.read(eventSource, token.parse(input.id))?.message;
          if (!message) return false;
          const { id, principal, conversationRef } = message;
          return isDeepStrictEqual(input, "kind" in input ? message : { id, principal, conversationRef }) &&
            !!durable?.check(message, ports.now(), "pre_effect") &&
            ports.subscription?.(message, structuredClone(link), drop) === true;
        } catch { return false; }
      };
      const recheckProgress: NonNullable<AgentInbox["recheckProgress"]> = request => {
        try {
          if (!ports.active()) return false;
          plain(request);
          const { ownerId, instanceId, ...ref } = structuredClone(request);
          const row = ports.store?.read(eventSource, token.parse(ref.id));
          if (row?.state !== "routed" || !row.taskId || row.successor || row.message.id !== ref.id ||
              typeof ownerId !== "string" || typeof instanceId !== "string" || ownerId === instanceId) return false;
          const { id, principal, conversationRef } = row.message;
          return isDeepStrictEqual(ref, { id, principal, conversationRef }) &&
            !!durable?.check(row.message, ports.now(), "pre_effect") && ports.active() &&
            ports.recheckProgress?.(row.taskId, ownerId, instanceId) === true;
        } catch { return false; }
      };
      const access: AgentInbox = {
        ...(progress?.recheck && { recheckProgress }),
        ...(ports.day && { overview: ports.day.overview, detail: ports.day.detail }),
        ...(alerts && { alerts: ports.alerts }),
        ...(surface && ports.transfers && { transfers: ports.transfers }),
        ...(surface && { follow, subscribe: subscription(false), unsubscribe: subscription(true) }),
        lookup: message => routeInput(message, true),
        report: ports.report,
        observe: message => {
          try {
            if (!local || !ports.active()) return null;
            plain(message);
            const input = structuredClone(message);
            return durable?.check(input, ports.now(), "pre_effect") ? ports.observe(input) : null;
          } catch { return null; }
        },
      };
      await start(message => ports.track(receive(message)), Object.freeze(access));
      // Recovery never serializes fresh requests behind an earlier assessment.
      if (inbox) void ports.track(inbox.recover());
    },
  };

  const channel: AgentChannel = {
    source: eventSource, principalId, revision, [agentAdapter]: Object.freeze(adapter),
    start() { throw new Error("Agent requires its paired Router"); }, stop: source.stop?.bind(source),
    authorize, deliver: options.deliver.bind(options), receipt: options.receipt?.bind(options),
  };
  return host(work, Object.freeze(channel));
}
