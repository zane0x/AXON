import { createHash } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import type { InboxEntry } from "../core/store/agent-inbox.js";
import type { AgentPorts, PreviousReport } from "./agent-access.js";
import type { DurableInboxConfig } from "./agent-inbox.js";
import type { AgentPrevious, Route } from "./agent-planning.js";
import type { ReturnChannel } from "./return-channel.js";
import type { AgentMessage } from "./super-agent.js";
import { runWithTimeout } from "./super-agent-intake.js";

export interface AgentSuccessor {
  /** Synchronous domain decision. Only literal true can carry these inputs forward. */
  approve(request: { readonly text: string; readonly scope: string; readonly previous: readonly AgentPrevious[] }): boolean;
}

// Bind the approved words as well as the sealed evidence. Only this opaque
// fingerprint enters the route. The quote and destination stay in the Router.
function binding(report: PreviousReport, message: AgentMessage) {
  const { id, conversationRef, principal, occurredAt, text } = message;
  return createHash("sha256").update(JSON.stringify([report.fingerprint, id, conversationRef,
    principal.actorId, occurredAt, text])).digest("hex");
}

export function predecessor(ports: AgentPorts, source: string, route: Route, count?: number) {
  const entry = ports.store?.read(source, route.localWorkKey);
  const link = entry?.successor;
  if (!entry || !link || !route.predecessor || route.predecessor !== link.binding ||
      !isDeepStrictEqual(ports.store?.successor?.(link.deliveryId),
        { source, id: entry.id, binding: link.binding })) throw Error("Missing predecessor");
  const report = ports.previous(entry.message.conversationRef, link.deliveryId, count);
  if (!report || report.scope !== route.scope || report.policyRevision !== route.policyRevision ||
      entry.expiresAt > report.expiresAt || binding(report, entry.message) !== link.binding) {
    throw Error("Predecessor unavailable");
  }
  return report.previous;
}

export function successorAdmission(load: AgentPorts["previous"], authorize: ReturnChannel["authorize"],
    approve: AgentSuccessor["approve"]) {
  return async (config: DurableInboxConfig, message: AgentMessage, deliveryId: string): Promise<InboxEntry | undefined> => {
    const { store, source, name, identity, revision, contract, attention, conversation, check, inspect, now } = config;
    const { id, occurredAt, text, conversationRef } = message;
    const claimed = store.successor?.bind(store);
    if (!conversation || !claimed) return;
    const read = () => {
      if (store.read(source, id) || store.controls?.read(source, id) || claimed(deliveryId) ||
          inspect(message)) return;
      const report = load(conversationRef, deliveryId);
      if (!report || !(Date.parse(occurredAt) >= Date.parse(report.sentAt))) return;
      const policy = check(message, "pre_effect", report.scope);
      if (policy?.revision !== report.policyRevision || policy.assessmentEnabled === false ||
          !policy.allowedScopes.includes(report.scope)) return;
      return report;
    };
    const first = read();
    if (!first || await runWithTimeout(5000, () => authorize(first.target), "authorize") !== true) return;

    // Serialize the final check, approval and reservation. Two concurrent
    // quotes may pass transport authorization but only one can win approval.
    return store.transaction(() => {
      const report = read();
      if (!report || !isDeepStrictEqual(first, report)) return;
      const { scope, previous, policyRevision } = report;
      const expiresAt = Math.min(report.expiresAt, Date.parse(occurredAt) + config.options.ttlMs);
      if (!(Date.parse(now()) < expiresAt) || approve(Object.freeze({ text, scope, previous })) !== true) return;
      const row = store.insert({ source, id, name, identity, message, revision, contract, attention,
        policyRevision, expiresAt, conversation: conversation.name, assessor: conversation.name,
        successor: { deliveryId, scope, binding: binding(report, message) } });
      return store.advance(row, { state: "decided", proposal: {
        decision: "accept", scope, strength: "explicit", summary: "Revise a verified report",
      } });
    });
  };
}
