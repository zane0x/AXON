import { matchesDeliveredOverview } from "../../sdk/conversation-reference.js";
import type { ConversationBinding, ConversationJournal } from "../../sdk/conversation.js";
import type { ScopedGoalInput, ScopedGoalInputResult } from "./conversation-input.js";

/** A trusted authorized view, not a model/transport response. Never include prompt or result bodies. */
export interface ConversationInputCandidate {
  readonly taskId: string;
  readonly title: string;
  readonly inputVersion: number;
  readonly attemptId: string;
  readonly workerId: string;
  readonly executionHandle: string;
  readonly child?: ScopedGoalInput["child"];
  readonly clarification?: { readonly kind:"clarification"; readonly requestId:string; readonly requestedAt:string;
    readonly requestMessageId:string };
}
export interface VerifiedConversationHandoff {
  readonly binding: ConversationBinding;
  readonly messageId:string;
  readonly expiresAt:string;
  /** Verified separate action intent, never granted by a planner's proposal. */
  readonly intent:"revision"|"clarification";
  /** User's exact submitted input; cannot be synthesized by the target resolver. */
  readonly content:string;
  /** Optional trusted reply metadata. Do not populate from text or an LLM. */
  readonly quotedOverviewId?:string;
  readonly quotedQuestion?: Omit<ConversationInputCandidate,"title"|"clarification"> &
    { readonly question: NonNullable<ConversationInputCandidate["clarification"]> };
}
export type ConversationResolveResult = ScopedGoalInputResult |
  {status:"not_found"|"ambiguous"|"read_only"|"unavailable"};

const titleKey = (value: string) => value.normalize("NFC").trim().toLowerCase();
const exact = (obj: object, fields: readonly string[]) => Object.keys(obj).length === fields.length &&
  fields.every(key => Object.hasOwn(obj,key));

/** Optional internal composition. No transcript, network, transport, task creation or auth changes. */
export function submitVerifiedConversationInput(
  input: VerifiedConversationHandoff,
  proposal: unknown,
  host: {
    journal: ConversationJournal;
    readVisible: (binding: ConversationBinding) => readonly ConversationInputCandidate[] | null;
    /** The guarded Router transaction must independently authorize this exact target and all CAS fields. */
    append: (command: ScopedGoalInput) => ScopedGoalInputResult;
  },
): ConversationResolveResult {
  if (!input?.binding || !["revision","clarification"].includes(input.intent) ||
      typeof input.content !== "string" || !input.content.trim() || input.content.length > 4000) return {status:"invalid"};
  if (/^(continue|approve|agree|resume|reopen|同意|批准|继续|恢复|重开)[。.!！]?$/i.test(input.content.trim())) {
    return {status:"read_only"};
  }
  let select: {title:string}|{previous:number}|undefined;
  if (proposal !== undefined) {
    if (!proposal || typeof proposal !== "object") return {status:"invalid"};
    const p = proposal as {title?:unknown;previous?:unknown};
    if (exact(p,["title"]) && typeof p.title === "string" && p.title.length <= 100 && !!titleKey(p.title)) {
      select = {title:titleKey(p.title)};
    } else if (exact(p,["previous"]) && typeof p.previous === "number" &&
        Number.isSafeInteger(p.previous) && p.previous >= 1 && p.previous <= 20) select={previous:p.previous};
    else return {status:"invalid"};
  }
  if (input.intent === "revision" && (!select || input.quotedQuestion)) return {status:"not_found"};
  if (input.intent === "clarification" && !input.quotedQuestion) return {status:"not_found"};
  let candidate: ConversationInputCandidate;
  try {
    const visible = host.readVisible(Object.freeze({...input.binding}));
    if (visible === null) return {status:"denied"};
    if (!Array.isArray(visible) || visible.length > 20 || new Set(visible.map(g=>g.taskId)).size !== visible.length) {
      return {status:"unavailable"};
    }
    // For clarification the quote is authoritative only as long as exact current visible fields match.
    // An additional model selector can disambiguate a title, but cannot redirect a verified quote.
    const matched = visible.filter(g => !select || ("title" in select ?
      typeof g.title === "string" && g.title.length <= 100 && titleKey(g.title) === select.title :
      typeof input.quotedOverviewId === "string" &&
        matchesDeliveredOverview(host.journal,input.binding,input.quotedOverviewId,select.previous,g.taskId)));
    const quote = input.quotedQuestion;
    const candidates = !quote ? matched : matched.filter(g => g.taskId === quote.taskId &&
      g.inputVersion === quote.inputVersion && g.attemptId === quote.attemptId && g.workerId === quote.workerId &&
      g.executionHandle === quote.executionHandle && g.child?.parentTaskId === quote.child?.parentTaskId &&
      g.child?.parentInputVersion === quote.child?.parentInputVersion && g.child?.childKey === quote.child?.childKey &&
      g.clarification?.kind === "clarification" &&
      quote.question?.kind === "clarification" && g.clarification.requestId === quote.question.requestId &&
      g.clarification.requestedAt === quote.question.requestedAt && g.clarification.requestMessageId === quote.question.requestMessageId);
    if (!candidates.length) return {status:"not_found"};
    if (candidates.length !== 1) return {status:"ambiguous"};
    candidate = candidates[0];
  } catch { return {status:"unavailable"}; }
  try {
    return host.append({
      actorId:input.binding.actorId,conversationId:input.binding.conversationId,messageId:input.messageId,
      expiresAt:input.expiresAt,content:input.content,taskId:candidate.taskId,expectedVersion:candidate.inputVersion,
      attemptId:candidate.attemptId,workerId:candidate.workerId,executionHandle:candidate.executionHandle,child:candidate.child,
      action:input.intent === "clarification" ? candidate.clarification! : {kind:"revision"},
    });
  } catch { return {status:"unavailable"}; }
}
