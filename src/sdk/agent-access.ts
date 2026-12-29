import { isDeepStrictEqual } from "node:util";
import { z } from "zod";
import type { AgentProgressItem, describeProgress } from "../core/router/agent-progress.js";
import type { AgentInboxStore } from "../core/store/agent-inbox.js";
import type { AgentAttention, AgentDurableIntake, AgentInbox, AgentReport } from "./agent-attention.js";
import type { AgentOverview, AgentOverviewRequest } from "./agent-day.js";
import type { AgentSubscription } from "./agent-sources.js";
import type { AgentPrevious } from "./agent-planning.js";
import type { ReturnTarget } from "./return-channel.js";
import type { AgentAction, AgentMessage, AgentReceipt } from "./super-agent.js";
import { deriveSuperAgentScopedKeys, PolicySnapshotSchema, PrincipalSchema, TriggerSchema,
  type SuperAgentExistingWorkRef, type SuperAgentPolicyQuery, type SuperAgentPolicySnapshot, type SuperAgentScopedKeys,
  type SuperAgentSourceInstance } from "./super-agent-intake.js";
import { deriveReturnEventId, returnKey, scopedKey, token } from "./return-keys.js";
import type { InboundEvent } from "./types.js";

export type ReportRef = Pick<AgentReport, "deliveryId" | "digestId">;

export interface PreviousReport {
  target: ReturnTarget;
  previous: readonly AgentPrevious[];
  policyRevision: string;
  scope: string;
  expiresAt: number;
  sentAt: string;
  fingerprint: string;
}

export interface AgentPorts {
  foreground?<T>(ref: string, run: () => T | Promise<T>): Promise<T>;
  answers?(
    accepts: (message: AgentMessage, prompt: string) => boolean,
    submit: (message: AgentMessage, root: string, live: () => boolean) => Promise<AgentReceipt>,
  ): (message: AgentMessage, lookup: boolean) => Promise<AgentReceipt | undefined>;
  recheckProgress?(taskId: string, ownerId: string, instanceId: string): boolean;
  day?: Required<Pick<AgentInbox, "overview" | "detail">> & {
    prepare(input: AgentOverviewRequest, deliveryId: string): Promise<() => AgentOverview>;
    visible(ref: string, items: AgentProgressItem[]): Promise<AgentProgressItem[]>;
  };
  alerts?: AgentInbox["alerts"];
  transfers?: AgentInbox["transfers"];
  alertAction?(id: string): boolean;
  /** Internal Router facilities. A durable reservation alone cannot authorize submission. */
  choiceEvents?: {
    reserve(message: AgentMessage, keys: SuperAgentScopedKeys): { eventId: string; dedupKey: string } | undefined;
    arm(message: AgentMessage, live: () => boolean): (() => void) | undefined;
    inspect(message: AgentMessage, keys: SuperAgentScopedKeys): AgentReceipt | undefined;
  };
  subscription?(message: AgentMessage, link: AgentSubscription, drop: boolean): boolean;
  publish?(event: InboundEvent): Promise<void>;
  observerSelected?(): Promise<void>;
  previous(ref: string, report: ReportRef, count?: number): PreviousReport | undefined;
  store?: AgentInboxStore;
  control?(input: AgentAction | AgentMessage, answer?: (held: AgentMessage) => Promise<AgentReceipt>):
    Promise<AgentReceipt | undefined>;
  now(): string;
  active(): boolean;
  binding(query: SuperAgentPolicyQuery, allowCompleted: boolean): SuperAgentExistingWorkRef | undefined;
  track<T>(work: Promise<T>): Promise<T>;
  inspect(message: AgentMessage, keys: SuperAgentScopedKeys): AgentReceipt | undefined;
  report: AgentInbox["report"];
  observe: AgentInbox["observe"];
  progress(conversationRef: string): AgentProgressItem[] | undefined;
  describe: typeof describeProgress;
}

export function pinAttention(input: AgentAttention): AgentAttention {
  return Object.freeze({
    language: z.enum(["en", "zh-CN"]).optional().parse(input.language),
    windowMs: z.number().int().min(0).max(60_000).parse(input.windowMs),
    maxChars: z.number().int().min(64).max(4000).parse(input.maxChars),
    decide: input.decide.bind(input), deliver: input.deliver.bind(input), receipt: input.receipt?.bind(input),
  });
}

export const observationSelection = z.object({ source: token, thread: token }).strict();

// Bind the Router event to the original choice without sending the observer's thread to a Worker.
export const followKey = (link: AgentSubscription) => returnKey(["axon.follow.v1", link.source, link.thread]);

const request = z.object({
  follow: observationSelection.optional(),
  id: token, conversationRef: token, principal: PrincipalSchema, kind: z.literal("request"), inReplyTo: token.optional(),
  occurredAt: z.string().datetime({ offset: true }), text: z.string().min(1).max(4000),
}).strict();

// This is a live gate, including when a previous assessment or a receipt
// exists. It cannot create an event, call a model or choose a destination.
export function durableAccess(options: AgentDurableIntake, identity: SuperAgentSourceInstance, name: string,
    principalId: string, revision: string, readPolicy: (q: SuperAgentPolicyQuery) => SuperAgentPolicySnapshot,
    conversation?: string, privateRoom = false, contract?: string, multiSource = false) {
  const ttlMs = z.number().int().min(1).max(Number.MAX_SAFE_INTEGER).parse(options.ttlMs);
  const isMember = options.isMember.bind(options);
  const source = identity.eventSource!;
  function member(conversationRef: string, occurredAt: string, now: string) {
    const age = Date.parse(now) - Date.parse(occurredAt);
    return age >= 0 && age < ttlMs && isMember(Object.freeze({ principalId, conversationRef })) === true;
  }
  function check(message: AgentMessage, now: string, stage: SuperAgentPolicyQuery["stage"] = "pre_gate", scope?: string) {
    const parsed = request.safeParse(message);
    if (!parsed.success || (parsed.data.inReplyTo && !conversation) ||
        (parsed.data.follow && (!multiSource || parsed.data.inReplyTo || parsed.data.follow.source === source))) return;
    const { id, principal, conversationRef, text, occurredAt } = parsed.data;
    if ((privateRoom && principal.isBot) || !principal.verified || principal.actorId !== principalId || principalId === identity.selfActorId ||
        !text.trim() || !TriggerSchema.safeParse({ source: identity, thread: { localThreadId: conversationRef },
          principal, localEventId: id, kind: "direct_request", occurredAt, text }).success ||
        !member(conversationRef, occurredAt, now)) return;
    const keys = deriveSuperAgentScopedKeys({ source: identity, localThreadId: conversationRef, localEventId: id });
    const policy = PolicySnapshotSchema.parse(readPolicy({ stage, sourceKind: identity.kind,
      sourceInstanceId: identity.instanceId, sourceLabel: source, principalId, triggerKind: "direct_request",
      threadKey: keys.threadKey, ...(scope && { scope }), ...(privateRoom && { conversationRef }) }));
    if (policy.sourceEnabled && policy.principalAuthorized && !policy.revoked && policy.allowedScopes.length &&
        (!principal.isBot || policy.allowBotActors)) return policy;
  }
  function permits(event: InboundEvent, conversationRef: string, store: AgentInboxStore | undefined, now: string,
      route: { localWorkKey: string; policyRevision: string; threadKey: string; relationKey: string; scope: string; isBot: boolean;
        attention?: boolean; clarificationOffset?: number; predecessor?: string },
      taskId?: string) {
    const entry = store?.read(source, route.localWorkKey);
    if (!entry || !["submitting", "routed"].includes(entry.state) ||
        entry.contract !== contract || entry.name !== name || entry.conversation !== conversation || entry.attention !== !!route.attention ||
        entry.revision !== revision || entry.policyRevision !== route.policyRevision ||
        !isDeepStrictEqual(entry.identity, identity) || !(entry.expiresAt > Date.parse(now)) ||
        (entry.state === "routed" && entry.taskId !== taskId)) return false;
    if (entry.successor?.binding !== route.predecessor || (entry.successor &&
        (entry.successor.scope !== route.scope || entry.message.inReplyTo || !isDeepStrictEqual(
          store?.successor?.(entry.successor.deliveryId), { source, id: entry.id, binding: route.predecessor })))) return false;
    const m = entry.message;
    const link = entry.follow ?? m.follow;
    if (entry.follow && (!multiSource || m.follow || m.inReplyTo || entry.successor ||
        !observationSelection.safeParse(entry.follow).success)) return false;
    if (event.payload.follow !== (link && followKey(link))) return false;
    if (m.inReplyTo) {
      const first = entry.clarificationId && store?.read(source, entry.clarificationId);
      if (!first || first.state !== "closed" || first.turn?.state !== "sent" ||
          first.turn.proposal.kind !== "clarify" || first.message.inReplyTo ||
          first.contract !== contract || first.conversation !== conversation || first.revision !== revision || first.name !== name ||
          first.policyRevision !== entry.policyRevision || first.message.conversationRef !== conversationRef ||
          !isDeepStrictEqual(first.identity, identity) || !(first.expiresAt > Date.parse(now)) ||
          check(first.message, now)?.revision !== entry.policyRevision ||
          route.clarificationOffset !== first.message.text.length || entry.combined !== first.message.text + "\n" + m.text) return false;
    } else if (entry.combined || entry.clarificationId || route.clarificationOffset) return false;
    const policy = check(m, now);
    if (!policy || policy.revision !== entry.policyRevision || !policy.allowedScopes.includes(route.scope) ||
        m.conversationRef !== conversationRef || m.id !== entry.id || !!m.principal.isBot !== route.isBot ||
        event.rawText !== (entry.combined ?? m.text) || event.occurredAt !== m.occurredAt || event.kind !== "super_agent.request") return false;
    const keys = deriveSuperAgentScopedKeys({ source: identity, localThreadId: conversationRef, localEventId: m.id });
    const origin = { source, principalId, revision, conversationRef };
    return keys.threadKey === route.threadKey && keys.relationKey === route.relationKey &&
      event.source === source && event.eventId === deriveReturnEventId(origin, keys.eventId) &&
      event.dedupKey === deriveReturnEventId(origin, keys.dedupKey) &&
      event.subscriptionKey === scopedKey(origin, keys.relationKey);
  }
  return { member, check, permits, options: Object.freeze({ ttlMs, isMember, reconcile: options.reconcile?.bind(options) }) };
}
