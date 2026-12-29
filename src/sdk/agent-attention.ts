import type { AgentAlertInbox, AgentAlertOffer } from "./agent-alerts.js";
import type { AgentDetailRequest, AgentLanguage, AgentOverview, AgentOverviewRequest, AgentWorkDetail } from "./agent-day.js";
import { optionFields } from "./return-keys.js";
import type { AgentConversation, AgentConversationReply } from "./agent-conversation.js";
import type { ReturnIdentity, ReturnReceipt, ReturnReply, ReturnTarget } from "./return-channel.js";
import type { AgentRequestRef, AgentSubscription } from "./agent-sources.js";
import type { AgentAction, AgentMessage, AgentReceipt } from "./super-agent.js";
import type { SuperAgentAssessmentProposal, SuperAgentPrincipal } from "./super-agent-intake.js";

export interface AgentDurableIntake {
  /** Validity of a signed-in source message, measured from occurredAt. */
  readonly ttlMs: number;
  /** Synchronous live check, also required to recover or read a receipt. */
  isMember(target: { readonly principalId: string; readonly conversationRef: string }): boolean;
  /** Read-only lookup of the exact prior assessment. Never start new work here. */
  reconcile?(message: AgentMessage, signal: AbortSignal): SuperAgentAssessmentProposal | "unknown" |
    Promise<SuperAgentAssessmentProposal | "unknown">;
}

export interface AgentDigest extends ReturnIdentity {
  readonly conversationRef: string;
  readonly deliveryId: string;
  readonly summary: string;
  /** Trusted button metadata on an ordinary verified digest. */
  readonly offers?: readonly AgentAlertOffer[];
  /** A short, independently verified notice. No selectable result items. */
  readonly reminder?: true;
  /** Original receipt handles. Use inbox.report with an authenticated principal. */
  readonly items: readonly ReturnTarget[];
}

/** Retain both receipt handles together in authenticated button metadata. */
export interface AgentDigestSelection {
  readonly inReplyTo: string;
  readonly item: string;
}

/** Build a button for one of the delivered items. The Router checks the
 * actual receipt and current authority when the source submits a revision. */
export function selectDigestItem(digest: AgentDigest, item: ReturnTarget): AgentDigestSelection {
  if (!digest.items.includes(item) || item.kind !== "result_ready") throw Error("Expected a digest result");
  return Object.freeze({ inReplyTo: digest.deliveryId, item: item.deliveryId });
}

export interface AgentAttention {
  readonly language?: AgentLanguage;
  readonly windowMs: number;
  readonly maxChars: number;
  /** Synchronous and repeatable. Questions and review requests bypass grouping. */
  decide(target: ReturnTarget): "silent" | "available" | "hold" | "interrupt";
  deliver(digest: AgentDigest): ReturnReceipt | Promise<ReturnReceipt>;
  /** Check the entire reserved group by deliveryId, without sending it again. */
  receipt?(digest: AgentDigest): ReturnReceipt | Promise<ReturnReceipt>;
}

export type AgentPrivateReply = AgentConversationReply | ReturnReply | AgentDigest;

export interface AgentPrivateDelivery extends Pick<AgentDurableIntake, "ttlMs" | "isMember"> {
  deliver(reply: AgentPrivateReply): ReturnReceipt | Promise<ReturnReceipt>;
  readonly conversation: Pick<AgentConversation, "name" | "replies" | "questions" | "propose" | "language" | "amendmentIntent">;
  readonly attention: Pick<AgentAttention, "windowMs" | "maxChars" | "decide" | "language">;
}

/** One private destination policy and transport for replies, questions and
 * digests. Supply readPolicy and domain verification separately on the host. */
export function privateAgentDelivery(options: AgentPrivateDelivery) {
  // Do not override a more specific policy or drop a receipt checker.
  if (!optionFields(options, ["ttlMs", "isMember", "deliver", "conversation", "attention"]) ||
      !optionFields(options.conversation, ["name", "replies", "questions", "propose",
        ...(Object.hasOwn(options.conversation, "amendmentIntent") ? ["amendmentIntent"] : []),
        ...(Object.hasOwn(options.conversation, "language") ? ["language"] : [])]) ||
      !optionFields(options.attention, ["windowMs", "maxChars", "decide",
        ...(Object.hasOwn(options.attention, "language") ? ["language"] : [])])) {
    throw Error("Use separate delivery contracts for additional policies or receipts");
  }
  const { ttlMs, conversation, attention } = options;
  const isMember = options.isMember.bind(options), deliver = options.deliver.bind(options);
  const authorize: AgentDurableIntake["isMember"] = ({ principalId, conversationRef }) =>
    isMember(Object.freeze({ principalId, conversationRef })) === true;
  return {
    durableIntake: { ttlMs, isMember: authorize }, authorize, deliver,
    conversation: { ...conversation, authorize, deliver },
    attention: { ...attention, deliver },
  };
}

export interface AgentReportRequest {
  readonly principal: SuperAgentPrincipal;
  readonly conversationRef: string;
  readonly taskId: string;
}

export interface AgentReport {
  readonly taskId: string;
  readonly inputVersion: number;
  readonly deliveryId: string;
  readonly digestId?: string;
  readonly state: "ready" | "unknown" | "sent" | "available";
  readonly conclusion: string;
}

/** Private capability valid only for the lifetime of the selected source. */
export interface AgentInbox {
  /** Private, authenticated consent for a selected observation continuation. */
  readonly transfers?: import("./agent-transfers.js").AgentTransferInbox;
  /** Trusted supervisor only. True means a fresh check was sent, never permission to run. */
  recheckProgress?(request: AgentRequestRef & { readonly ownerId: string; readonly instanceId: string }): boolean;
  /** Authenticated private reads only. No admission or notification effects. */
  overview?(request: AgentOverviewRequest): Promise<AgentOverview>;
  detail?(request: AgentDetailRequest): Promise<AgentWorkDetail | undefined>;
  readonly alerts?: AgentAlertInbox;
  /** Atomically admit a direct private request and its selected observer. Keep the original unchanged for lookup. */
  follow?(original: AgentMessage, link: AgentSubscription): Promise<AgentReceipt>;
  /** Trusted source controls. Only the original authenticated request can select work. */
  subscribe?(original: AgentMessage | AgentRequestRef, link: AgentSubscription): boolean;
  unsubscribe?(original: AgentMessage | AgentRequestRef, link: AgentSubscription): boolean;
  /** Read the authenticated original request's current progress without resubmitting it. */
  observe(message: AgentMessage): import("./progress-observer.js").ProgressDetail | null;
  lookup(message: AgentMessage | AgentAction): Promise<AgentReceipt>;
  report(request: AgentReportRequest): Promise<AgentReport | undefined>;
}
