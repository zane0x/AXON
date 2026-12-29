import { z } from "zod";
import type { AgentLanguage } from "./agent-day.js";
import type { ReturnIdentity, ReturnReceipt } from "./return-channel.js";
import { plain, token } from "./return-keys.js";
import type { AgentMessage } from "./super-agent.js";

/** No address, task identifier, history, or Worker-supplied text. */
export interface AgentConversationView {
  readonly text: string;
  readonly openCandidateCount: number;
  readonly permittedScopes: readonly string[];
  readonly clarification?: { readonly request: string; readonly question: string };
  readonly selectionCount?: number;
}

const key = z.string().regex(/^[a-zA-Z][a-zA-Z0-9_.-]{0,63}$/);
const line = z.string().min(1).max(450).refine(s => !!s.trim() && !s.includes("\0"));
export const conversationProposal = z.union([
  z.object({ kind: z.literal("reply"), key }).strict(),
  z.object({ kind: z.literal("reply"), answer: line }).strict(),
  z.object({ kind: z.literal("clarify"), key }).strict(),
  z.object({ kind: z.literal("overview") }).strict(),
  z.object({ kind: z.literal("progress"), position: z.number().int().min(1).max(20).optional() }).strict(),
  z.object({ kind: z.literal("delegate"), scope: z.string().min(1).max(128), summary: z.string().trim().min(1).max(256) }).strict(),
]);

export type AgentConversationProposal = z.infer<typeof conversationProposal>;
export interface AgentConversationTarget extends ReturnIdentity {
  readonly conversationRef: string;
  readonly deliveryId: string;
  readonly kind: "reply" | "clarify" | "progress" | "choose" | "confirm";
  /** The exact confirmed question this answer-or-withdraw choice refers to. */
  readonly questionDeliveryId?: string;
}

export interface AgentConversationReply extends AgentConversationTarget {
  readonly text: string;
  /** Exact displayed labels for trusted confirmation buttons on an amendment menu only. */
  readonly amendmentChoices?: readonly string[];
}

export interface AgentConversation {
  readonly language?: AgentLanguage;
  /** Rotate when replacing the provider or changing the meaning of reply keys. */
  readonly name: string;
  readonly replies: Readonly<Record<string, string>>;
  readonly questions: Readonly<Record<string, string>>;
  propose(view: AgentConversationView, signal: AbortSignal, operationId?: string): AgentConversationProposal | Promise<AgentConversationProposal>;
  /** Trusted synchronous host intent for direct private requests. Never selects work.
   * Requires overview. An amendment only asks for clarification. */
  amendmentIntent?(message: AgentMessage): "ordinary" | "amend";
  /** Optional pure, independent check of general answers against trusted data.
   * Without this check only host-authored reply keys are accepted. */
  checkAnswer?(request: string, answer: string): boolean;
  /** Trusted read-only recovery of a previous proposal. Never call the provider anew. */
  reconcile?(message: AgentMessage, signal: AbortSignal): AgentConversationProposal | "unknown" |
    Promise<AgentConversationProposal | "unknown">;
  authorize(target: AgentConversationTarget): boolean | Promise<boolean>;
  deliver(reply: AgentConversationReply): ReturnReceipt | Promise<ReturnReceipt>;
  receipt?(target: AgentConversationTarget): ReturnReceipt | Promise<ReturnReceipt>;
}

// Only hashes of work projections enter the scoped journal. Rebuild live
// facts, including the exact outstanding question, before crossing transport.
export interface AgentTurn {
  proposal: Exclude<AgentConversationProposal, { kind: "delegate" }> | { kind: "amend" };
  sequence: number;
  hashes: readonly string[];
  fingerprint: string;
  state: "ready" | "unknown" | "sent";
  checks: number;
  updatedAt: string;
}

function catalog(input: Readonly<Record<string, string>>) {
  plain(input);
  return Object.freeze(z.record(key, line).parse(input));
}

export function pinConversation(input: AgentConversation, isolated = false): AgentConversation {
  if (input.amendmentIntent !== undefined && typeof input.amendmentIntent !== "function") {
    throw Error("Invalid amendment intent callback");
  }
  return Object.freeze({
    language: z.enum(["en", "zh-CN"]).optional().parse(input.language),
    name: token.parse(input.name), replies: catalog(input.replies), questions: catalog(input.questions),
    propose: input.propose.bind(isolated ? undefined : input),
    checkAnswer: input.checkAnswer?.bind(isolated ? undefined : input),
    amendmentIntent: input.amendmentIntent?.bind(input),
    reconcile: input.reconcile?.bind(input),
    authorize: input.authorize.bind(input), deliver: input.deliver.bind(input), receipt: input.receipt?.bind(input),
  });
}
