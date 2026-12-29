import { createHash } from "node:crypto";
import type { ConversationBinding, ConversationJournal } from "./conversation.js";

export const conversationDigest = (parts: readonly string[]) =>
  createHash("sha256").update(JSON.stringify(parts)).digest("hex");

export function conversationScopeKey(binding: ConversationBinding): string {
  return conversationDigest(["axon.conversation.scope.v1", binding.actorId, binding.conversationId]);
}

/** Internal read projection matcher. The caller may pass only a freshly authorized candidate. */
export function matchesDeliveredOverview(journal: ConversationJournal, binding: ConversationBinding,
  replyId: string, position: number, visibleGoalId: string): boolean {
  if (!/^[a-f0-9]{64}(?![\s\S])/.test(replyId) || !Number.isSafeInteger(position) || position < 1 || position > 20) return false;
  const scope = conversationScopeKey(binding);
  return journal.selection(scope, replyId, Number.MAX_SAFE_INTEGER)[position - 1] === conversationDigest([scope,visibleGoalId]);
}
