import type { ReturnIdentity, ReturnReceipt, ReturnTarget } from "./return-channel.js";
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
  /** Original receipt handles. Use inbox.report with an authenticated principal. */
  readonly items: readonly ReturnTarget[];
}

export interface AgentAttention {
  readonly windowMs: number;
  readonly maxChars: number;
  /** Synchronous and repeatable. Questions and review requests bypass grouping. */
  decide(target: ReturnTarget): "silent" | "available" | "hold" | "interrupt";
  deliver(digest: AgentDigest): ReturnReceipt | Promise<ReturnReceipt>;
  /** Check the entire reserved group by deliveryId, without sending it again. */
  receipt?(digest: AgentDigest): ReturnReceipt | Promise<ReturnReceipt>;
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
  /** Trusted source controls. Only the original authenticated request can select work. */
  subscribe?(original: AgentMessage | AgentRequestRef, link: AgentSubscription): boolean;
  unsubscribe?(original: AgentMessage | AgentRequestRef, link: AgentSubscription): boolean;
  /** Read the authenticated original request's current progress without resubmitting it. */
  observe(message: AgentMessage): import("./progress-observer.js").ProgressDetail | null;
  lookup(message: AgentMessage | AgentAction): Promise<AgentReceipt>;
  report(request: AgentReportRequest): Promise<AgentReport | undefined>;
}
