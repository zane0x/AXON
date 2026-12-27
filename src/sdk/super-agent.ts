import { AgentWorkingMemory, pinMemory, type AgentMemoryOptions } from "./agent-memory.js";
import { AgentReads, verificationReader, type VerificationContext } from "./agent-history.js";
import { isDeepStrictEqual } from "node:util";
import { z } from "zod";
import type { AuthScope, TaskPacket } from "../protocol/index.js";
import type { WorkerClient, WorkerClientOptions } from "../worker-sdk/index.js";
import type { AxonPlugin, InboundEvent, TaskPlan, WorkPlugin, WorkPluginContext, WorkPluginEventProposal } from "./types.js";
import type { ReturnChannel, ReturnIntake } from "./return-channel.js";
import { defineReturnCommands, type ReturnCommandOptions } from "./return-commands.js";
import { durableAccess, pinAttention, type AgentPorts } from "./agent-access.js";
import { pinConversation, type AgentConversation } from "./agent-conversation.js";
import { createDurableInbox } from "./agent-inbox.js";
import type { AgentAttention, AgentDurableIntake, AgentInbox } from "./agent-attention.js";
import { plain, token } from "./return-keys.js";
import {
  createThreadIntake, deriveSuperAgentScopedKeys, PolicySnapshotSchema, readSuperAgentInboundEnvelope,
  type SuperAgentAssessor, type SuperAgentIntakeDisposition, type SuperAgentPolicyQuery,
  type SuperAgentPolicySnapshot, type SuperAgentPrincipal, type SuperAgentSourceInstance,
} from "./super-agent-intake.js";
import {
  checkedPlan, clarifiedWords, historyLimit, planningInput, planSchema, runPlanner,
  type AgentPlanner, type AgentPlanningInput, type CheckedPlan,
} from "./agent-planning.js";
import { createAgentWorker, textArtifact } from "./super-agent-worker.js";

export interface AgentMessage {
  readonly id: string;
  readonly occurredAt: string;
  readonly principal: SuperAgentPrincipal;
  readonly conversationRef: string;
  readonly text: string;
  readonly kind: "request" | "observation" | "correction";
  /** Original source-local request ID, required for corrections. */
  readonly replyTo?: string;
  /** Authenticated transport metadata, identifying a delivered assistant reply. */
  readonly inReplyTo?: string;
}

export interface AgentReceipt {
  /** Durable intake evidence. A conversational reply is distinct from a verified work result. */
  readonly stage?: "received" | "uncertain" | "routed" | "replied";
  readonly deliveryId?: string;
  readonly disposition: SuperAgentIntakeDisposition;
  readonly reason: string;
  readonly taskId?: string;
}

export type AgentReceive = (message: AgentMessage) => Promise<AgentReceipt>;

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
  /** Runs only after replacement and an authorized answer. job.input is the answer. */
  resume(job: AgentJob, state: State, control: Pick<AgentExecution, "attemptId" | "signal">): string | Promise<string>;
}

export interface AgentExecution<State = never> {
  readonly attemptId: string;
  readonly signal: AbortSignal;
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
  readonly conversation?: AgentConversation;
  /** Opt in to bounded working views and attempt-scoped original input reads. */
  readonly memory?: AgentMemoryOptions;
  readonly attention?: AgentAttention;
  /** Provide exactly one of the synchronous admission plan or the Worker planner. */
  plan?(request: { text: string; summary: string; scope: string; clarification?: AgentPlanningInput["clarification"] }): AgentPlan;
  readonly planner?: AgentPlanner;
  /** Worker planner deadline, 1–30000 ms, default 5000. */
  readonly plannerTimeoutMs?: number;
  /** Optional Router-side artifact check before independent verification. */
  preflight?(job: AgentJob, artifact: string, signal?: AbortSignal): boolean | Promise<boolean>;
  /** Requires explicit verifier registration. At most one repair, then review. */
  readonly followUpRejected?: WorkPlugin["followUpRejected"];
  readonly continuation?: AgentContinuation<State>;
  execute(job: AgentJob, execution: AgentExecution<State>): string | Promise<string>;
  verify(job: AgentJob, artifact: string, signal?: AbortSignal): boolean | Promise<boolean>;
}

export interface SuperAgentCommands extends ReturnCommandOptions {
  /** The original domain owns verification and live pre-start authorization. */
  execute(packet: TaskPacket, signal: AbortSignal): string | Promise<string>;
}

export type AgentConnection = Pick<WorkerClientOptions, "workerId" | "routerUrl" | "authToken" | "tls" | "autoReconnect"> & { resources?: readonly string[] };
export interface SuperAgent {
  readonly plugin: AxonPlugin;
  readonly channels: readonly ReturnChannel[];
  worker(connection: AgentConnection): WorkerClient;
}

// Only ReturnHost can enter this route. An ordinary HTTP event never matches.
export const agentAdapter = Symbol("super agent");
export type AgentChannel = ReturnChannel & { [agentAdapter]: AgentAdapter };
export interface AgentAdapter {
  work: WorkPlugin;
  attention?: AgentAttention;
  boundedReceipts: boolean;
  memoryBytes?: number;
  sourceCurrent(): boolean;
  access(event: InboundEvent, ref: string, store: AgentPorts["store"], now: string, taskId?: string): boolean;
  start(intake: ReturnIntake, lookup: (ref: string, relation: string) =>
    { taskId: string; context: Record<string, unknown> } | undefined, ports: AgentPorts): Promise<void>;
  matchesRoot(event: InboundEvent, context: string, version: number, scope: string, goal: string): boolean;
  relation(event: InboundEvent): string;
  current(context: Record<string, unknown>, taskId: string, requireBinding?: boolean): boolean;
  permitsResume(packet: TaskPacket, revision: string, conversationRef: string): boolean;
  plan(event: InboundEvent): TaskPlan;
  amend(ctx: WorkPluginContext, event: InboundEvent, answering: boolean): WorkPluginEventProposal;
}

const routeSchema = z.object({
  name: token, revision: token, scope: token, policyRevision: token, isBot: z.boolean(),
  threadKey: token, relationKey: token, summary: z.string(),
  localWorkKey: token, taskId: token.optional(),
  answer: token.optional(), clarificationOffset: z.number().int().positive().max(3998).optional(),
  durable: z.literal(true).optional(), attention: z.literal(true).optional(),
}).strict();
const stateSchema = z.object({
  memory: z.object({ maxBytes: z.number().int(), softFraction: z.number(), hardFraction: z.number() }).strict().optional(),
  continuationRevision: token.optional(), repair: z.literal(true).optional(),
  // Only a change of objective advances the asynchronous planning version.
  planVersion: z.number().int().positive().optional(),
  route: routeSchema, plan: planSchema, request: z.string(), input: z.string(), version: z.number().int().positive(),
}).strict();
type Route = z.infer<typeof routeSchema>;
const scopeFor = (scope: string): AuthScope =>
  ({ mode: "read_only", allowedResources: [scope], allowedActions: [], forbiddenActions: [] });

type AgentState = z.infer<typeof stateSchema>;

function agentJob(taskId: string, version: number, context: Record<string, unknown>, state: AgentState,
    proposed: unknown): AgentJob {
  const input = planningInput(taskId, version, context, state);
  const plan = state.planVersion || state.repair
    ? checkedPlan(proposed, state.planVersion ?? 1, context) : state.plan;
  if (!state.planVersion && !isDeepStrictEqual({ goal: plan.goal, steps: plan.steps }, state.plan)) {
    throw new Error("Admission plan changed");
  }
  return Object.freeze({ ...input, goal: plan.goal, steps: Object.freeze(plan.steps),
    ...(!!context.reworkPlan && { reworkInstructions: z.string().min(1).max(2000).parse(context.reworkInstructions) }) });
}

function compose(work: WorkPlugin, channel: ReturnChannel, worker: SuperAgent["worker"]): SuperAgent {
  const plugin: AxonPlugin = { name: work.name, register: ctx => ctx.registerWorkPlugin(work) };
  return Object.freeze({ plugin: Object.freeze(plugin), channels: Object.freeze([channel]), worker });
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
    return compose(pair.work, pair.channel, connection =>
      createAgentWorker(connection, pair.work.name, "commands", (packet, control) => execute(packet, control.signal)));
  }

  const { name, source, assessor } = options;
  const { kind, instanceId, selfActorId, principalId, revision, eventSource = kind + ":" + instanceId } = source;
  const identity = Object.freeze({ kind, instanceId, selfActorId, eventSource });
  [name, principalId, revision, selfActorId].forEach(s => token.parse(s));
  const readPolicy = options.readPolicy.bind(options);
  const memory = options.memory && pinMemory(options.memory);
  const budget = memory && { maxBytes: memory.maxBytes, softFraction: memory.softFraction, hardFraction: memory.hardFraction };
  if (options.conversation && (!options.durableIntake || assessor)) {
    throw new Error("Conversation requires durableIntake and supplies its own provider");
  }
  const conversation = options.conversation && pinConversation(options.conversation);
  const durable = options.durableIntake && durableAccess(options.durableIntake, identity, name,
    principalId, revision, readPolicy, conversation?.name);
  const attention = options.attention && pinAttention(options.attention);
  const plan = options.plan?.bind(options);
  const planner = options.planner?.bind(options);
  if (!!plan === !!planner || (!planner && options.plannerTimeoutMs !== undefined)) {
    throw new Error("Provide either plan or planner");
  }
  const timeout = z.number().int().min(1).max(30_000).parse(options.plannerTimeoutMs ?? 5000);
  const preflight = options.preflight?.bind(options);
  const followUp = options.followUpRejected?.bind(options);
  const verify = options.verify.bind(options);
  const execute = options.execute.bind(options);
  const sourceStart = source.start;
  const start = sourceStart.bind(source);
  const opt = options.continuation;
  const continuation = opt && {
    revision: token.parse(opt.revision), parse: opt.parse.bind(opt), resume: opt.resume.bind(opt),
  };

  // Reconstruct the trusted query from the admitted route, never from a
  // planner proposal. A recovered pending event has to pass the same check.
  function current(route: Route, taskId?: string): boolean {
    if (route.name !== name || route.revision !== revision || route.taskId !== taskId ||
        !!route.durable !== !!durable || !!route.attention !== !!attention) return false;
    const { scope, threadKey, relationKey, localWorkKey, policyRevision } = route;
    const policy = PolicySnapshotSchema.parse(readPolicy({
      stage: "pre_effect", sourceKind: kind, sourceInstanceId: instanceId, sourceLabel: eventSource,
      principalId, scope, threadKey, triggerKind: taskId ? "follow_up" : "direct_request",
      ...(taskId && { relationKey, taskId, localWorkKey, mandatePolicyRevision: policyRevision }),
    }));
    const b = policy.workBinding;
    return policy.sourceEnabled && !policy.revoked && policy.principalAuthorized &&
      (!route.isBot || policy.allowBotActors === true) && policy.revision === policyRevision &&
      policy.allowedScopes.includes(scope) && (!taskId || (b?.taskId === taskId &&
        b.localWorkKey === localWorkKey && b.status === "open" && b.ownedByPrincipal === true &&
        b.mandatePolicyRevision === policyRevision && b.mandateScope === scope));
  }

  function configured(state: AgentState) {
    return isDeepStrictEqual(state.memory, budget) && state.route.name === name && state.continuationRevision === continuation?.revision &&
      !!state.planVersion === !!planner && !!state.repair === !!followUp &&
      (state.planVersion ?? 1) <= state.version;
  }

  function permitted(state: AgentState, taskId: string, repair: boolean) {
    return configured(state) && current(state.route) && ((state.version === 1 && !repair && !memory) ||
      current({ ...state.route, taskId }, taskId));
  }

  const work: WorkPlugin = {
    name, requiresVerification: true, matches: () => false, deriveGroupKey: () => undefined,
    createInitialPlan() { throw new Error("Private agent source required"); },
    ...(followUp && { followUpRejected(result) {
      if (result.verification.reasons.length !== 1) return null;
      const [reason] = result.verification.reasons;
      return reason === "independent_check_failed" || reason === "preflight_failed" ? followUp(result) : null;
    } }),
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
        const ok = await verify(job, result.conclusion, signal);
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

  const adapter: AgentAdapter = {
    work: Object.freeze(work), attention, memoryBytes: memory?.maxBytes, boundedReceipts: !!attention || !!durable,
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
      if (event.kind === "super_agent.correction") return durable.member(ref, event.occurredAt, now);
      return durable.permits(event, ref, store, now, route, taskId) && current(route);
    },
    matchesRoot(event, context, version, scope, goal) {
      const state = stateSchema.parse(JSON.parse(context).agent);
      return configured(state) && state.version === version && state.request === event.rawText &&
        state.plan.goal === goal && isDeepStrictEqual(state.route, event.payload.route) &&
        isDeepStrictEqual(JSON.parse(scope), scopeFor(state.route.scope));
    },
    relation: event => routeSchema.parse(event.payload.route).relationKey,
    current: (context, taskId, requireBinding = false) =>
      permitted(stateSchema.parse(context.agent), taskId, requireBinding || !!context.reworkPlan),
    permitsResume(packet, revision, conversationRef) {
      if (!continuation || revision !== continuation.revision) return false;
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
      // Route and authorize without waiting for, or taking instructions from, a Worker.
      const proposal = plan ? planSchema.parse(plan({ text, summary: route.summary, scope: route.scope,
        ...clarifiedWords(text, route.clarificationOffset) })) :
        { goal: "Read-only report", steps: ["Plan and execute within the assigned scope"] };
      return {
        title: proposal.goal, goal: proposal.goal, phase: "execute", authScope: scopeFor(route.scope),
        requiredResources: [name], requiredCapabilities: { supportsAppendInput: true, supportsQuery: true,
          ...(continuation && { supportsResume: true }) },
        deliverableSpec: { outputFormat: "text", instructions: proposal.steps.join("\n") },
        ...(followUp && { verificationFollowUp: true, reworkPolicy: { affinity: "none", maxReworks: 1 } }),
        context: { agent: { route, plan: proposal, request: text, input: text, version: 1, ...(budget && { memory: budget }),
          ...(planner && { planVersion: 1 }), ...(followUp && { repair: true }),
          ...(continuation && { continuationRevision: continuation.revision }) } },
      };
    },
    amend(ctx, event, answering) {
      const state = stateSchema.parse(ctx.context.agent);
      const route = routeSchema.parse(event.payload.route);
      const root = state.route;
      if (!configured(state) || ctx.context.reworkPlan || event.kind !== "super_agent.correction" || state.version !== ctx.inputVersion ||
          route.threadKey !== root.threadKey || route.relationKey !== root.relationKey ||
          route.scope !== root.scope || route.policyRevision !== root.policyRevision ||
          route.localWorkKey !== root.localWorkKey || !current(root) || !current(route, ctx.taskId)) {
        throw new Error("No current binding");
      }
      return { action: "update_input", substantive: true, summary: event.rawText,
        contextPatch: { agent: { ...state, version: ctx.inputVersion + 1, input: event.rawText,
          ...(planner && !answering && { planVersion: ctx.inputVersion + 1 }) } } };
    },
    async start(intake, lookup, ports) {
      const makeGate = (assessor?: SuperAgentAssessor, beforeSubmit?: () => boolean,
          link: Pick<Route, "answer" | "clarificationOffset"> = {}) =>
        createThreadIntake({ readPolicy, assessor }, async (event, _signal, trigger) => {
          const env = readSuperAgentInboundEnvelope(event)!;
          const target = trigger.attributedWork;
          // Store stable decision fields only. Mandate issue time changes on replay.
          const route: Route = {
            name, revision, scope: env.mandate?.scope ?? env.admittedScope!,
            policyRevision: env.mandate?.policyRevision ?? env.admittedPolicyRevision!,
            threadKey: env.threadKey, relationKey: env.relationKey, summary: env.summary,
            localWorkKey: target?.localWorkKey ?? trigger.localEventId, isBot: trigger.principal.isBot === true,
            ...(durable && { durable: true }), ...(attention && { attention: true }),
            ...(target && { taskId: target.taskId }), ...link,
          };
          if (!current(route, target?.taskId) || (beforeSubmit && !beforeSubmit())) throw new Error();
          const receipt = await intake.submit({ ...event, subscriptionKey: env.relationKey,
            payload: { route } }, trigger.thread.localThreadId);
          if (receipt.routingStatus !== "ROUTED" || (target && target.taskId !== receipt.taskId)) throw new Error();
          return { ...receipt, eventId: event.eventId };
        });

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
        options: durable.options, source: eventSource, identity, name, principalId, revision, assessor, attention: !!attention,
        store: ports.store!, now: ports.now,
        conversation, progress: ports.progress, describe: ports.describe,
        check: (message, stage) => ports.active() ? durable.check(message, ports.now(), stage) : undefined,
        inspect: message => ports.inspect(message, deriveSuperAgentScopedKeys({ source: identity,
          localThreadId: message.conversationRef, localEventId: message.id })),
        handle: (message, wrapped, guard, offset) =>
          handle(message, makeGate(wrapped, guard, offset ? { clarificationOffset: offset } : {})),
      });
      const receive: AgentReceive = async message => {
        if (!ports.active()) return { disposition: "withheld", reason: "source_inactive" };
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
              const task = ports.progress(conversationRef)?.find(t => t.question?.deliveryId === inReplyTo);
              if (task) {
                if (ports.store!.read(eventSource, input.id)) throw new Error();
                const live = () => ports.active() && !!durable.check(input, ports.now(), "pre_effect") &&
                  !!ports.progress(conversationRef)?.some(t => t.taskId === task.taskId &&
                    t.question?.deliveryId === inReplyTo);
                return handle({ ...input, kind: "correction", replyTo: task.localWorkKey },
                  makeGate(undefined, live, { answer: inReplyTo }));
              }
            } catch { return { disposition: "withheld", reason: "invalid_reply_link" }; }
          }
          return inbox.receive(message);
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
      if (!attention && !durable) return start(receive);
      const access: AgentInbox = {
        lookup: async message => inbox ? inbox.lookup(message) : { disposition: "withheld", reason: "no_durable_intake" },
        report: ports.report,
      };
      await start(message => ports.track(receive(message)), Object.freeze(access));
      // Recovery never serializes fresh requests behind an earlier assessment.
      if (inbox) void ports.track(inbox.recover());
    },
  };

  const channel: AgentChannel = {
    source: eventSource, principalId, revision, [agentAdapter]: Object.freeze(adapter),
    start() { throw new Error("Agent requires its paired Router"); }, stop: source.stop?.bind(source),
    authorize: options.authorize.bind(options), deliver: options.deliver.bind(options), receipt: options.receipt?.bind(options),
  };
  function jobFor(packet: TaskPacket, plan?: CheckedPlan, reads?: AgentReads) {
    const state = stateSchema.parse(packet.context.agent);
    if (!configured(state)) throw new Error("Incompatible agent");
    const job = agentJob(packet.taskId, packet.inputVersion, packet.context, state, plan);
    return reads ? reads.view(job) : job;
  }

  return compose(work, Object.freeze(channel), connection =>
    createAgentWorker(connection, name, planner ? "planner" : "agent",
      (packet, control, plan, reads) => execute(jobFor(packet, plan, reads), control),
      continuation && { ...continuation, resume: (packet, state, control, plan, reads) =>
        continuation.resume(jobFor(packet, plan, reads), state, control) },
      async (packet, signal, saved, reads) => {
        const { context, taskId, inputVersion } = packet;
        const state = stateSchema.parse(context.agent);
        if (!configured(state) || packet.goal !== state.plan.goal ||
            !isDeepStrictEqual(packet.authScope, scopeFor(state.route.scope))) throw new Error("Invalid assignment");
        if (!planner && !followUp) return;
        if (saved || context.reworkInstructions !== undefined) {
          return checkedPlan(saved ? saved.plan : context.reworkPlan, state.planVersion ?? 1, context);
        }
        if (!planner) return { ...state.plan, inputVersion: 1 };
        if (state.planVersion !== inputVersion) throw new Error("Missing clarification plan");
        const input = planningInput(taskId, inputVersion, context, state);
        return runPlanner(planner, reads ? reads.view(input) : input, signal, timeout);
      }, memory));
}
