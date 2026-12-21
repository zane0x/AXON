import type { ConversationBinding, ConversationJournal } from "./conversation.js";
import type { ScopedGoalInputPolicy, ScopedGoalInputResult } from "../core/router/conversation-input.js";
import type { ConversationInputCandidate, ConversationResolveResult, VerifiedConversationHandoff } from "../core/router/conversation-input-host.js";

/** The CLI supplies this limited handle only to the explicitly selected local adapter. */
export interface ScopedInputHostHandle {
  submit(input: VerifiedConversationHandoff, proposal?: unknown): ConversationResolveResult;
  receipt(binding: ConversationBinding, receiptId: string): ScopedGoalInputResult;
}
export interface ScopedInputAdapter {
  readonly journal: ConversationJournal;
  readonly authorize: ScopedGoalInputPolicy["authorize"];
  readonly readVisible: (binding: ConversationBinding) => readonly ConversationInputCandidate[] | null;
  readonly connect: (host: ScopedInputHostHandle, shutdown: AbortSignal) => void | Promise<void>;
}

/** Type helper only. Does not register an adapter or grant any authority by itself. */
export function defineScopedInputAdapter(adapter: ScopedInputAdapter): ScopedInputAdapter { return adapter; }
export type { ConversationInputCandidate, ConversationResolveResult, VerifiedConversationHandoff };
export type { ScopedGoalInputResult };
