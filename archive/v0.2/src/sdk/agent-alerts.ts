import { z } from "zod";
import type { ReturnTarget } from "./return-channel.js";
import { optionFields, token } from "./return-keys.js";
import type { SuperAgentPrincipal } from "./super-agent-intake.js";

/** Bounded JSON data only. Object key order does not affect equality. */
export type AgentAlertValue = string | number | boolean | null |
  readonly AgentAlertValue[] | { readonly [key: string]: AgentAlertValue };

export interface AgentAlertProposal {
  readonly key: string;
  readonly revision: number;
  readonly value: AgentAlertValue;
  readonly when: AgentAlertValue;
  readonly prompt: string;
  readonly notice: string;
}

export interface AgentAlertOffer {
  readonly offerId: string;
  readonly item: string;
  readonly prompt: string;
  readonly expiresAt: string;
}

export interface AgentAlertAction {
  readonly kind: "confirm" | "revoke";
  readonly offerId: string;
  readonly id: string;
  readonly principal: SuperAgentPrincipal;
  readonly conversationRef: string;
  readonly occurredAt: string;
}

export interface AgentAlertEvent {
  readonly feed: string;
  readonly key: string;
  readonly eventId: string;
  readonly occurredAt: string;
  readonly revision: number;
  readonly value: AgentAlertValue;
}

export interface AgentAlertGrant {
  readonly target: ReturnTarget;
  readonly scope: string;
  readonly feed: string;
  readonly key: string;
  readonly expiresAt: string;
  readonly confirmationId: string;
}

export interface AgentAlertChange extends AgentAlertGrant, AgentAlertEvent {}

export interface AgentAlerts {
  readonly revision: string;
  readonly feed: string;
  /** Also capped by the original private intake expiry. */
  readonly ttlMs: number;
  /** Trusted domain rule for this verified report. Omit to offer nothing. */
  offer(report: { readonly target: ReturnTarget; readonly scope: string; readonly conclusion: string }):
    AgentAlertProposal | false | undefined;
  /** Pure live consent and feed permission, including at disclosure. */
  current(grant: AgentAlertGrant): boolean;
  /** Check a matching observation independently against the approved source. */
  verify(change: AgentAlertChange, signal: AbortSignal): boolean | Promise<boolean>;
}

/** Keep these capabilities in the trusted adapter, separate from free text. */
export interface AgentAlertInbox {
  respond(action: AgentAlertAction): Promise<boolean>;
  publish(event: AgentAlertEvent): Promise<void>;
}

export function pinAlerts(options: AgentAlerts): AgentAlerts {
  if (!optionFields(options, ["revision", "feed", "ttlMs", "offer", "current", "verify"])) {
    throw Error("Expected explicit private alert settings");
  }
  return Object.freeze({
    revision: token.parse(options.revision), feed: token.parse(options.feed),
    ttlMs: z.number().int().safe().positive().parse(options.ttlMs),
    offer: options.offer.bind(options), current: options.current.bind(options), verify: options.verify.bind(options),
  });
}
