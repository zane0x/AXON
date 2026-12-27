import { isDeepStrictEqual } from "node:util";
import { z } from "zod";
import type { AgentInboxStore } from "../core/store/agent-inbox.js";
import type { AgentAttention, AgentDurableIntake, AgentInbox } from "./agent-attention.js";
import type { AgentMessage, AgentReceipt } from "./super-agent.js";
import { deriveSuperAgentScopedKeys, PolicySnapshotSchema, PrincipalSchema, TriggerSchema,
  type SuperAgentPolicyQuery, type SuperAgentPolicySnapshot, type SuperAgentScopedKeys,
  type SuperAgentSourceInstance } from "./super-agent-intake.js";
import { deriveReturnEventId, scopedKey, token } from "./return-keys.js";
import type { InboundEvent } from "./types.js";

export interface AgentPorts {
  store?: AgentInboxStore;
  now(): string;
  active(): boolean;
  track<T>(work: Promise<T>): Promise<T>;
  inspect(message: AgentMessage, keys: SuperAgentScopedKeys): AgentReceipt | undefined;
  report: AgentInbox["report"];
}

export function pinAttention(input: AgentAttention): AgentAttention {
  return Object.freeze({
    windowMs: z.number().int().min(0).max(60_000).parse(input.windowMs),
    maxChars: z.number().int().min(64).max(4000).parse(input.maxChars),
    decide: input.decide.bind(input), deliver: input.deliver.bind(input), receipt: input.receipt?.bind(input),
  });
}

const request = z.object({
  id: token, conversationRef: token, principal: PrincipalSchema, kind: z.literal("request"),
  occurredAt: z.string().datetime({ offset: true }), text: z.string().min(1).max(4000),
}).strict();

// This is a live gate, including when a previous assessment or a receipt
// exists. It cannot create an event, call a model or choose a destination.
export function durableAccess(options: AgentDurableIntake, identity: SuperAgentSourceInstance, name: string,
    principalId: string, revision: string, readPolicy: (q: SuperAgentPolicyQuery) => SuperAgentPolicySnapshot) {
  const ttlMs = z.number().int().min(1).max(Number.MAX_SAFE_INTEGER).parse(options.ttlMs);
  const isMember = options.isMember.bind(options);
  const source = identity.eventSource!;
  function member(conversationRef: string, occurredAt: string, now: string) {
    const age = Date.parse(now) - Date.parse(occurredAt);
    return age >= 0 && age < ttlMs && isMember(Object.freeze({ principalId, conversationRef })) === true;
  }
  function check(message: AgentMessage, now: string) {
    const parsed = request.safeParse(message);
    if (!parsed.success) return;
    const { id, principal, conversationRef, text, occurredAt } = parsed.data;
    if (!principal.verified || principal.actorId !== principalId || principalId === identity.selfActorId ||
        !text.trim() || !TriggerSchema.safeParse({ source: identity, thread: { localThreadId: conversationRef },
          principal, localEventId: id, kind: "direct_request", occurredAt, text }).success ||
        !member(conversationRef, occurredAt, now)) return;
    const keys = deriveSuperAgentScopedKeys({ source: identity, localThreadId: conversationRef, localEventId: id });
    const policy = PolicySnapshotSchema.parse(readPolicy({ stage: "pre_gate", sourceKind: identity.kind,
      sourceInstanceId: identity.instanceId, sourceLabel: source, principalId, triggerKind: "direct_request",
      threadKey: keys.threadKey }));
    if (policy.sourceEnabled && policy.principalAuthorized && !policy.revoked && policy.allowedScopes.length &&
        (!principal.isBot || policy.allowBotActors)) return policy;
  }
  function permits(event: InboundEvent, conversationRef: string, store: AgentInboxStore | undefined, now: string,
      route: { localWorkKey: string; policyRevision: string; threadKey: string; relationKey: string; scope: string; isBot: boolean; attention?: boolean },
      taskId?: string) {
    const entry = store?.read(source, route.localWorkKey);
    if (!entry || !["submitting", "routed"].includes(entry.state) ||
        entry.name !== name || entry.attention !== !!route.attention || entry.revision !== revision || entry.policyRevision !== route.policyRevision ||
        !isDeepStrictEqual(entry.identity, identity) || !(entry.expiresAt > Date.parse(now)) ||
        (entry.state === "routed" && entry.taskId !== taskId)) return false;
    const m = entry.message;
    const policy = check(m, now);
    if (!policy || policy.revision !== entry.policyRevision || !policy.allowedScopes.includes(route.scope) ||
        m.conversationRef !== conversationRef || m.id !== entry.id || !!m.principal.isBot !== route.isBot ||
        event.rawText !== m.text || event.occurredAt !== m.occurredAt || event.kind !== "super_agent.request") return false;
    const keys = deriveSuperAgentScopedKeys({ source: identity, localThreadId: conversationRef, localEventId: m.id });
    const origin = { source, principalId, revision, conversationRef };
    return keys.threadKey === route.threadKey && keys.relationKey === route.relationKey &&
      event.source === source && event.eventId === deriveReturnEventId(origin, keys.eventId) &&
      event.dedupKey === deriveReturnEventId(origin, keys.dedupKey) &&
      event.subscriptionKey === scopedKey(origin, keys.relationKey);
  }
  return { member, check, permits, options: Object.freeze({ ttlMs, isMember, reconcile: options.reconcile?.bind(options) }) };
}
