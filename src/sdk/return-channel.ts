import type { InboundEvent, VerificationReview } from "./types.js";

export interface ReturnIdentity {
  readonly source: string;
  readonly principalId: string;
  readonly revision: string;
}

export interface ReturnTarget extends ReturnIdentity {
  /** An authorization-only check before any receipt exists. Never a transport call. */
  readonly purpose?: "overview";
  readonly conversationRef: string;
  readonly deliveryId: string;
  readonly taskId: string;
  readonly attemptId: string;
  readonly inputVersion: number;
  readonly kind: "needs_input" | "result_ready" | "review_required";
}

export type ReturnReply = ReturnTarget & { readonly summary: string } & (
  | { readonly kind: "result_ready"; readonly conclusion: string }
  | { readonly kind: "review_required"; readonly review: VerificationReview }
  | { readonly kind: "needs_input"; readonly requestId: string; readonly prompt: string;
      readonly questionKind: "clarification" | "permission" | "decision"; readonly options?: readonly string[] }
);

/** Only a definite not_sent permits another delivery. Lost acknowledgements are unknown. */
export type ReturnReceipt = "sent" | "not_sent" | "unknown";

export type ReturnEmit = (event: InboundEvent, conversationRef: string) => Promise<void>;

/** Historical routing evidence only. No destination, projected key or launch authority. */
export type ReturnRoutingReceipt =
  | { readonly routingStatus: "ROUTED"; readonly duplicate: boolean; readonly taskId: string }
  | { readonly routingStatus: "IGNORED"; readonly duplicate: boolean }
  | { readonly routingStatus: "UNKNOWN" };

/** Scoped to the configured channel's lifetime. Always supply the complete local event. */
export interface ReturnIntake {
  submit(event: InboundEvent, conversationRef: string): Promise<ReturnRoutingReceipt>;
  /** Read only. Never inserts, retries pending work or flushes notifications. */
  lookup(event: InboundEvent, conversationRef: string): Promise<ReturnRoutingReceipt>;
}

/** A trusted, explicitly selected host adapter. Keep addressing out of the event. */
export interface ReturnChannel extends ReturnIdentity {
  start(emit: ReturnEmit, intake?: ReturnIntake): void | Promise<void>;
  stop?(): void | Promise<void>;
  authorize(target: ReturnTarget): boolean | Promise<boolean>;
  deliver(reply: ReturnReply): ReturnReceipt | Promise<ReturnReceipt>;
  /** Read-only resolution of an uncertain delivery by its stable deliveryId. */
  receipt?(target: ReturnTarget): ReturnReceipt | Promise<ReturnReceipt>;
}
