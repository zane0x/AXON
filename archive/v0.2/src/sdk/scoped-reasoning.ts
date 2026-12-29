import { conversationDigest as digest, conversationScopeKey } from "./conversation-reference.js";
import {
  conversationMaxGoals,
  type ConversationBinding,
  type ConversationBlocker,
  type ConversationGoal,
  type ConversationPhase,
  type ConversationScope,
} from "./conversation.js";

/** Explicitly permitted typed read capabilities for opt-in scoped reasoning. */
export type ScopedReasoningCapability =
  | "list_goals"
  | "selected_goals"
  | "goal_status"
  | "goal_blocker"
  | "goal_risk"
  | "goal_detail"
  | "goal_facts_batch";

export interface ScopedGoalListFilter {
  readonly phase?: ConversationPhase;
  readonly blocker?: ConversationBlocker;
  readonly onlyBlocked?: boolean;
  readonly onlyPending?: boolean;
}

export interface ScopedGoalDetailFact {
  readonly key: string;
  readonly value: string;
}

export type ScopedGoalDetail =
  | { readonly status: "denied" }
  | { readonly status: "not_found" }
  | {
      readonly status: "visible";
      readonly goalId: string;
      readonly complete?: boolean;
      readonly facts: readonly ScopedGoalDetailFact[];
    };

export interface ScopedReasoningOptions {
  readonly enabled: boolean;
  /** Explicitly permitted typed read capabilities (1..7 unique entries). Required when `enabled` is true. */
  readonly capabilities?: readonly ScopedReasoningCapability[];
  /** Optional scoped detail data source. Required when `"goal_detail"` or `"goal_facts_batch"` is in `capabilities`. */
  readonly readDetail?: (
    binding: ConversationBinding,
    goalId: string,
    signal: AbortSignal,
  ) => ScopedGoalDetail | Promise<ScopedGoalDetail>;
  /** Predeclared allowlist of safe detail fact keys (1..8 unique entries matching `DETAIL_FACT_KEY_RE`).
   * Required when `"goal_facts_batch"` is in `capabilities`. */
  readonly allowedFactKeys?: readonly string[];
  /** Maximum number of observed goals inspected per `"goal_facts_batch"` read (default 10, range 1..20). */
  readonly maxBatchGoals?: number;
  /** Maximum ordered goals retained from a confirmed multi-goal synthesis for opt-in `"selected_goals"`
   * follow-ups (default 10, range 2..20). */
  readonly maxSelectedGoals?: number;
  /** Opt in to confirmed display positions on selected_goals reads. Defaults to false. */
  readonly suggestionBindings?: boolean;
  /** Max reasoning read calls per turn (default 3, range 1..5). */
  readonly maxReads?: number;
  /** Opt-in: attach immutable per-turn `ScopedModelTurn.reasoningBudget` metadata describing remaining
   * read and proposal-round allowances while leaving enforcement exclusively in the host. Defaults to false. */
  readonly exposeBudget?: boolean;
}

/** Immutable, per-turn technical budget projection exposed to reasoning providers when
 * `reasoning.enabled === true` and `reasoning.exposeBudget === true`. Contains no task facts,
 * user identifiers, credentials, or mutable internal state; grants no authority, credits, or
 * access to data. Enforcement remains exclusively in the host. */
export interface ScopedReasoningBudget {
  /** Validated host limit on reasoning read calls per conversation turn (`1..5`, default `3`). */
  readonly maxReads: number;
  /** Reasoning read calls already completed in this turn (`0..maxReads`). Each logical read
   * (including a multi-goal `goal_facts_batch`) counts once. */
  readonly readsUsed: number;
  /** Remaining read allowance under `maxReads` (`maxReads - readsUsed`), independent of model turns. */
  readonly remainingReads: number;
  /** Validated host limit on total provider proposal callbacks in this turn (`1..6`, default `4`). */
  readonly maxModelTurns: number;
  /** Proposal callbacks already completed before the current callback (`0..maxModelTurns - 1`,
   * exclusive of the current callback). */
  readonly modelTurnsUsed: number;
  /** Proposal callbacks remaining **inclusive** of the current callback (`maxModelTurns - modelTurnsUsed`, `>= 1`). */
  readonly remainingModelTurns: number;
  /** Proposal callbacks available **after** the current callback completes (**exclusive** of the current
   * callback: `remainingModelTurns - 1`, `0` on the final usable model round). */
  readonly remainingModelTurnsAfterCurrent: number;
  /** Advisory flag: `true` iff another reasoning `read` fits under both `remainingReads > 0` and
   * `remainingModelTurnsAfterCurrent > 0` (reserving at least one later callback to synthesize/clarify)
   * and no legacy `tool` call has occurred in this turn. */
  readonly canRead: boolean;
}

/** Project the host's validated counters before entering the current proposal round. */
export function scopedReasoningBudget(maxReads: number, readsUsed: number, maxModelTurns: number,
    modelTurnsUsed: number, usedLegacyTool = false): ScopedReasoningBudget {
  const remainingReads = Math.max(0, maxReads - readsUsed);
  const remainingModelTurns = maxModelTurns - modelTurnsUsed;
  const remainingModelTurnsAfterCurrent = remainingModelTurns - 1;
  return Object.freeze({
    maxReads, readsUsed, remainingReads, maxModelTurns, modelTurnsUsed,
    remainingModelTurns, remainingModelTurnsAfterCurrent,
    canRead: !usedLegacyTool && remainingReads > 0 && remainingModelTurnsAfterCurrent > 0,
  });
}

export interface ScopedReasoningGoalSummary {
  readonly goalRef: string;
  readonly title: string;
  readonly phase: ConversationPhase;
  readonly blocker: ConversationBlocker;
}

export type ScopedReasoningBatchFactItem =
  | {
      readonly goalRef: string;
      readonly outcome: "found";
      readonly detailComplete: boolean;
      readonly facts: readonly ScopedGoalDetailFact[];
      readonly missingKeys: readonly string[];
    }
  | {
      readonly goalRef: string;
      readonly outcome: "not_found";
    };

export type ScopedReasoningObservation =
  | {
      readonly ref: string;
      readonly capability: "list_goals";
      readonly snapshotRef: string;
      readonly complete: boolean;
      readonly totalVisible: number;
      readonly filter?: ScopedGoalListFilter;
      readonly items: readonly ScopedReasoningGoalSummary[];
    }
  | {
      readonly ref: string;
      readonly capability: "selected_goals";
      readonly snapshotRef: string;
      readonly complete: boolean;
      readonly outcome: "found";
      readonly items: readonly ScopedReasoningGoalSummary[];
      /** Current refs in confirmed display order. A null position has no usable target. */
      readonly suggestionGoalRefs?: readonly (string | null)[];
    }
  | {
      readonly ref: string;
      readonly capability: "selected_goals";
      readonly snapshotRef: string;
      readonly complete: boolean;
      readonly outcome: "not_found";
    }
  | {
      readonly ref: string;
      readonly capability: "goal_status";
      readonly snapshotRef: string;
      readonly complete: boolean;
      readonly outcome: "found";
      readonly goal: {
        readonly goalRef: string;
        readonly title: string;
        readonly phase: ConversationPhase;
      };
    }
  | {
      readonly ref: string;
      readonly capability: "goal_blocker";
      readonly snapshotRef: string;
      readonly complete: boolean;
      readonly outcome: "found";
      readonly goal: {
        readonly goalRef: string;
        readonly title: string;
        readonly blocker: ConversationBlocker;
      };
    }
  | {
      readonly ref: string;
      readonly capability: "goal_risk";
      readonly snapshotRef: string;
      readonly complete: boolean;
      readonly outcome: "found";
      readonly goal: ScopedReasoningGoalSummary;
    }
  | {
      readonly ref: string;
      readonly capability: "goal_detail";
      readonly snapshotRef: string;
      readonly complete: boolean;
      readonly detailComplete: boolean;
      readonly outcome: "found";
      readonly goal: ScopedReasoningGoalSummary;
      readonly facts: readonly ScopedGoalDetailFact[];
    }
  | {
      readonly ref: string;
      readonly capability: "goal_facts_batch";
      readonly snapshotRef: string;
      readonly complete: boolean;
      readonly totalVisible: number;
      readonly requestedKeys: readonly string[];
      readonly requestedCount: number;
      readonly coveredCount: number;
      readonly batchComplete: boolean;
      readonly items: readonly ScopedReasoningBatchFactItem[];
    }
  | {
      readonly ref: string;
      readonly capability: "goal_status" | "goal_blocker" | "goal_risk" | "goal_detail";
      readonly snapshotRef: string;
      readonly complete: boolean;
      readonly outcome: "not_found" | "ambiguous";
    };

export type ScopedSynthesisClaimKind =
  | "can_progress"
  | "non_terminal"
  | "blocked"
  | "needs_input"
  | "needs_approval"
  | "in_progress"
  | "completed"
  | "failed"
  | "cancelled"
  | "detail_observed";

export type ScopedSynthesisCoverage = "full" | "filtered" | "partial";

export type ScopedGoalDetailDisclosure =
  | Extract<ScopedGoalDetail, { readonly status: "visible" }>
  | { readonly status: "not_found"; readonly goalId: string };

export interface ScopedSynthesisEvidenceRef {
  readonly goalRef: string;
  readonly observationRefs: readonly string[];
  readonly classification?: ScopedSynthesisClaimKind;
}

export interface ScopedSynthesisSuggestion {
  readonly goalRef?: string;
  readonly text: string;
}

export type ScopedSynthesisSuggestionNoticeCode = "provider_suggestion_unverified";

export interface ScopedSynthesisEvidence {
  readonly goalRef: string;
  readonly title: string;
  readonly phase?: ConversationPhase;
  readonly blocker?: ConversationBlocker;
  readonly observationRefs: readonly string[];
  readonly classification?: ScopedSynthesisClaimKind;
  readonly detailComplete?: boolean;
  readonly detailFacts?: readonly ScopedGoalDetailFact[];
}

export interface ScopedSynthesisTopicDependency {
  readonly policyGeneration: number;
  readonly topic: string;
  readonly sequence: number;
  readonly expiresAt: number;
}

export interface ScopedSelectedGoalsSourceProof {
  readonly sequence: number;
  readonly expiresAt: number;
  readonly groupHash: string;
  /** Present only when the read exposed a confirmed display mapping. */
  readonly suggestionHash?: string;
}

/** Immutable snapshot proof for opt-in, host-supplied read-only confirmed user preferences. */
export interface ScopedPreferenceSourceProof {
  readonly preferences: readonly string[];
  readonly revision: string;
  readonly expiresAt: number;
}

export interface ScopedSelectedGoalsLiveState {
  readonly nowMs: number;
  readonly retained: ScopedSelectedGoalsSourceProof | null;
}

export interface ScopedSelectedGoalsDisclosureCheck {
  readonly nowMs: number;
  readonly currentSelection: ScopedSelectedGoalsSourceProof | null;
}

export type ScopedSynthesisFactCoverageGoal =
  | {
      readonly goalRef: string;
      readonly outcome: "complete" | "partial_detail" | "not_found";
    }
  | {
      readonly goalRef: string;
      readonly outcome: "missing_keys";
      readonly missingKeys: readonly string[];
    };

export interface ScopedSynthesisFactCoverage {
  readonly keys: readonly string[];
  readonly inspectedGoals: number;
  readonly completeGoals: number;
  readonly totalVisible: number;
  readonly complete: boolean;
  readonly goals: readonly ScopedSynthesisFactCoverageGoal[];
}

export interface ScopedSynthesisView {
  readonly complete: boolean;
  readonly scopeComplete: boolean;
  readonly coverage: ScopedSynthesisCoverage;
  readonly snapshotHash: string;
  readonly detailHash?: string;
  readonly factCoverage?: ScopedSynthesisFactCoverage;
  readonly topicDependency?: ScopedSynthesisTopicDependency;
  readonly selectedGoalsDependency?: ScopedSelectedGoalsSourceProof;
  readonly preferenceDependency?: ScopedPreferenceSourceProof;
  readonly evidence: readonly ScopedSynthesisEvidence[];
  readonly suggestions: readonly ScopedSynthesisSuggestion[];
  readonly suggestionsNotice?: ScopedSynthesisSuggestionNoticeCode;
  readonly needsClarification: boolean;
}

export interface ScopedSynthesisDisclosureCheck {
  readonly synthesis: ScopedSynthesisView;
  /** Required when `proof.detailHash` / `proof.detailGoalRefs` is present: fresh authorized detail projections (including `not_found`) for each inspected goal. */
  readonly details?: readonly ScopedGoalDetailDisclosure[];
  /** Required for selected_goals proofs. Read fresh state with journal.readLiveSelectionState(binding, proof.selectedGoalsSource). */
  readonly selectionCheck?: ScopedSelectedGoalsDisclosureCheck;
}

export type ScopedReasoningTarget =
  | { readonly ref: string }
  | { readonly title: string }
  | { readonly selected: true };

export type ScopedReadProposal =
  | {
      readonly kind: "read";
      readonly capability: "list_goals";
      readonly filter?: ScopedGoalListFilter;
    }
  | {
      readonly kind: "read";
      readonly capability: "selected_goals";
    }
  | {
      readonly kind: "read";
      readonly capability: "goal_facts_batch";
      readonly goalRefs: readonly string[];
      readonly keys: readonly string[];
    }
  | {
      readonly kind: "read";
      readonly capability: Exclude<ScopedReasoningCapability, "list_goals" | "selected_goals" | "goal_facts_batch">;
      readonly target: ScopedReasoningTarget;
    };

export type ScopedSynthesizeProposal = {
  readonly kind: "synthesize";
  readonly evidence: readonly ScopedSynthesisEvidenceRef[];
  readonly suggestions?: readonly ScopedSynthesisSuggestion[];
  readonly needsClarification?: boolean;
};

export type ValidatedGoalDetailState =
  | {
      readonly status: "visible";
      readonly goalId: string;
      readonly complete: boolean;
      readonly facts: readonly ScopedGoalDetailFact[];
    }
  | {
      readonly status: "not_found";
      readonly goalId: string;
    };

export const reasoningCapabilitiesSet = new Set<ScopedReasoningCapability>([
  "list_goals",
  "selected_goals",
  "goal_status",
  "goal_blocker",
  "goal_risk",
  "goal_detail",
  "goal_facts_batch",
]);

const claimKindsSet = new Set<ScopedSynthesisClaimKind>([
  "can_progress",
  "non_terminal",
  "blocked",
  "needs_input",
  "needs_approval",
  "in_progress",
  "completed",
  "failed",
  "cancelled",
  "detail_observed",
]);

const coverageSet = new Set<ScopedSynthesisCoverage>(["full", "filtered", "partial"]);

const phaseSet = new Set<string>([
  "queued",
  "running",
  "waiting_input",
  "waiting_approval",
  "verifying",
  "completed",
  "failed",
  "cancelled",
]);

const blockerSet = new Set<string>([
  "none",
  "worker",
  "dependency",
  "input",
  "approval",
  "verification",
  "unknown",
]);

export const phaseTextMap: Record<ConversationPhase, string> = {
  queued: "Queued",
  running: "Running",
  waiting_input: "Waiting for input",
  waiting_approval: "Waiting for approval",
  verifying: "Execution finished; result awaiting verification",
  completed: "Goal completed",
  failed: "Failed",
  cancelled: "Cancelled",
};

export const blockerTextMap: Record<ConversationBlocker, string> = {
  none: "No blocker reported",
  worker: "Waiting for a worker",
  dependency: "Waiting for a dependency",
  input: "Input needed",
  approval: "Approval needed",
  verification: "Verification pending",
  unknown: "Blocker not available",
};

export const SUGGESTION_NOTICE_CODE: ScopedSynthesisSuggestionNoticeCode = "provider_suggestion_unverified";
export const GOAL_REF_RE = /^g_[a-f0-9]{16}(?![\s\S])/;
export const OBS_REF_RE = /^obs:[1-9][0-9]{0,2}(?![\s\S])/;
const HEX64_RE = /^[a-f0-9]{64}(?![\s\S])/;
const OPAQUE_TOPIC_ID_RE = /^[A-Za-z0-9][A-Za-z0-9_.:/-]{0,63}$/;
export const OPAQUE_PREFERENCE_ID_RE = /^[A-Za-z0-9][A-Za-z0-9_.:/-]{0,63}(?![\s\S])/;
export const OPAQUE_PREFERENCE_REVISION_RE = /^[A-Za-z0-9][A-Za-z0-9_.:/-]{0,127}(?![\s\S])/;
export const MAX_SCOPED_PREFERENCES = 10;
export const DETAIL_FACT_KEY_RE = /^[a-z][a-z0-9_]{0,31}(?![\s\S])/;
const MAX_DETAIL_FACTS = 8;
const MAX_DETAIL_VALUE_CHARS = 120;
const MAX_SUGGESTIONS = 5;
const MAX_SUGGESTION_BYTES = 240;
const MAX_EVIDENCE_OBS_REFS = 4;

const isId = (v: unknown): v is string =>
  typeof v === "string" && v.length > 0 && v.length <= 160 && !/[\p{C}\s]/u.test(v);

const isSafeTitle = (v: unknown): v is string =>
  typeof v === "string" && v.length > 0 && v.length <= 100 && v === v.trim() && !/[\p{C}\p{Zl}\p{Zp}]/u.test(v);

const isSafeSingleLineText = (v: unknown, maxChars: number): v is string =>
  typeof v === "string" &&
  v.length > 0 &&
  v.length <= maxChars &&
  v === v.trim() &&
  !/[\p{C}\p{Zl}\p{Zp}]/u.test(v);

const isPlainObject = (v: unknown): v is Record<string, unknown> => {
  if (!v || typeof v !== "object" || Array.isArray(v)) return false;
  const proto = Object.getPrototypeOf(v);
  return proto === Object.prototype || proto === null;
};

const exactKeys = (obj: object, keys: readonly string[]): boolean =>
  Object.keys(obj).length === keys.length && keys.every((k) => Object.hasOwn(obj, k));

const onlyAllowedKeys = (obj: object, allowed: ReadonlySet<string>): boolean =>
  Object.keys(obj).every((k) => allowed.has(k));

export function scopedScopeKey(bindingHash: string): string {
  return digest(["axon.scoped-conversation.scope.v1", bindingHash]);
}

function canonicalSnapshotHash(goals: readonly ConversationGoal[], complete: boolean): string {
  return digest([
    "axon.scoped-conversation.snapshot.v1",
    String(complete),
    ...[...goals]
      .sort((a, b) => (a.id < b.id ? -1 : a.id > b.id ? 1 : 0))
      .map((g) => JSON.stringify([g.id, g.title, g.phase, g.blocker])),
  ]);
}

export function scopedGoalRef(scopeKey: string, snapHash: string, goalId: string): string {
  return `g_${digest(["axon.scoped-reasoning.goal-ref.v1", scopeKey, snapHash, goalId]).slice(0, 16)}`;
}

export function scopedSnapshotRef(scopeKey: string, snapHash: string): string {
  return `snap_${digest(["axon.scoped-reasoning.snapshot-ref.v1", scopeKey, snapHash]).slice(0, 16)}`;
}

export function validSuggestionSlots(value: unknown, size: number): value is readonly (number | null)[] {
  if (!Array.isArray(value) || !value.length || value.length > MAX_SUGGESTIONS) return false;
  for (let i = 0; i < value.length; i++) {
    const slot = value[i];
    if (slot !== null && (!Number.isSafeInteger(slot) || slot < 0 || slot >= size)) return false;
  }
  return true;
}

/** Accept only unchanged suggestion objects from this reply, never copies, IDs or matching text. */
export function presentedSlots(view: ScopedSynthesisView, shown: readonly (ScopedSynthesisSuggestion | null)[]) {
  if (!Array.isArray(shown) || !shown.length || shown.length > MAX_SUGGESTIONS) return undefined;
  const seen = new Set<ScopedSynthesisSuggestion>();
  const slots: (number | null)[] = [];
  for (let i = 0, n = shown.length; i < n; i++) {
    const suggestion = shown[i];
    if (suggestion === null) { slots.push(null); continue; }
    if (!view.suggestions.includes(suggestion) || seen.has(suggestion)) return undefined;
    seen.add(suggestion);
    if (suggestion.goalRef === undefined) { slots.push(null); continue; }
    const index = view.evidence.findIndex(e => e.goalRef === suggestion.goalRef);
    if (index < 0) return undefined;
    slots.push(index);
  }
  return Object.freeze(slots);
}

export function selectedGoalsGroupHash(scopeKey: string, ids: readonly string[]): string {
  return digest(["axon.scoped-conversation.selected-goals-group.v1", scopeKey, ...ids]);
}

export function selectedSuggestionHash(groupHash: string, slots: readonly (number | null)[]): string {
  return digest(["axon.scoped-conversation.selected-suggestions.v1", groupHash, JSON.stringify(slots)]);
}

export function validSelectedGoalsSource(value: unknown): value is ScopedSelectedGoalsSourceProof {
  if (!isPlainObject(value)) return false;
  const hasMapping = Object.hasOwn(value, "suggestionHash");
  return exactKeys(value, ["sequence", "expiresAt", "groupHash", ...(hasMapping ? ["suggestionHash"] : [])]) &&
    typeof value.sequence === "number" && Number.isSafeInteger(value.sequence) && value.sequence > 0 &&
    typeof value.expiresAt === "number" && Number.isSafeInteger(value.expiresAt) && value.expiresAt > 0 &&
    typeof value.groupHash === "string" && HEX64_RE.test(value.groupHash) &&
    (!hasMapping || (typeof value.suggestionHash === "string" && HEX64_RE.test(value.suggestionHash)));
}

export function validatePreferenceSourceProof(
  value: unknown,
  requireSorted: boolean,
): ScopedPreferenceSourceProof | null {
  if (!isPlainObject(value) || !exactKeys(value, ["preferences", "revision", "expiresAt"])) return null;
  if (
    !Array.isArray(value.preferences) ||
    value.preferences.length < 1 ||
    value.preferences.length > MAX_SCOPED_PREFERENCES
  ) {
    return null;
  }
  const seen = new Set<string>();
  const copied: string[] = [];
  for (let i = 0; i < value.preferences.length; i++) {
    const entry = value.preferences[i];
    if (typeof entry !== "string" || !OPAQUE_PREFERENCE_ID_RE.test(entry) || seen.has(entry)) return null;
    if (requireSorted && i > 0 && !(value.preferences[i - 1] < entry)) return null;
    seen.add(entry);
    copied.push(entry);
  }
  if (typeof value.revision !== "string" || !OPAQUE_PREFERENCE_REVISION_RE.test(value.revision)) return null;
  if (typeof value.expiresAt !== "number" || !Number.isSafeInteger(value.expiresAt) || value.expiresAt < 1) {
    return null;
  }
  copied.sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
  return Object.freeze({
    preferences: Object.freeze(copied),
    revision: value.revision,
    expiresAt: value.expiresAt,
  });
}

/** Pure helper for trusted egress adapters to resolve an opaque `goalRef` back to the exact
 * currently authorized goal card in `scope`. Returns `undefined` for denied, invalid, stale,
 * or cross-binding references. */
export function resolveScopedGoalRef(
  binding: ConversationBinding,
  scope: ConversationScope,
  goalRef: string,
): ConversationGoal | undefined {
  if (!binding || !isId(binding.actorId) || !isId(binding.conversationId)) return undefined;
  if (typeof goalRef !== "string" || !GOAL_REF_RE.test(goalRef)) return undefined;
  if (!scope || scope.status !== "visible" || !Array.isArray(scope.goals) || scope.goals.length > conversationMaxGoals) {
    return undefined;
  }
  if (scope.complete !== undefined && typeof scope.complete !== "boolean") return undefined;
  const seen = new Set<string>();
  const normalized: ConversationGoal[] = [];
  for (const g of scope.goals) {
    if (
      !g ||
      !isId(g.id) ||
      seen.has(g.id) ||
      !isSafeTitle(g.title) ||
      !phaseSet.has(g.phase) ||
      !blockerSet.has(g.blocker)
    ) {
      return undefined;
    }
    seen.add(g.id);
    normalized.push(Object.freeze({ id: g.id, title: g.title, phase: g.phase, blocker: g.blocker }));
  }
  const bindingHash = conversationScopeKey(binding);
  const scopeKey = scopedScopeKey(bindingHash);
  const snapHash = canonicalSnapshotHash(normalized, scope.complete === true);
  return normalized.find((g) => scopedGoalRef(scopeKey, snapHash, g.id) === goalRef);
}

function validateDetailFactsArray(value: unknown): readonly ScopedGoalDetailFact[] | null {
  if (!Array.isArray(value) || value.length > MAX_DETAIL_FACTS) return null;
  const seenKeys = new Set<string>();
  const facts: ScopedGoalDetailFact[] = [];
  for (const entry of value) {
    if (!isPlainObject(entry) || !exactKeys(entry, ["key", "value"])) return null;
    if (typeof entry.key !== "string" || !DETAIL_FACT_KEY_RE.test(entry.key) || seenKeys.has(entry.key)) return null;
    if (!isSafeSingleLineText(entry.value, MAX_DETAIL_VALUE_CHARS)) return null;
    seenKeys.add(entry.key);
    facts.push(Object.freeze({ key: entry.key, value: entry.value }));
  }
  return Object.freeze(facts);
}

export function validateGoalDetail(
  value: unknown,
  expectedGoalId: string,
): ValidatedGoalDetailState | "not_found" | null {
  if (!isPlainObject(value) || !isId(expectedGoalId)) {
    throw new Error("Invalid goal detail");
  }
  if (value.status === "denied") {
    if (!exactKeys(value, ["status"])) throw new Error("Invalid goal detail");
    return null;
  }
  if (value.status === "not_found") {
    if (!exactKeys(value, ["status"])) throw new Error("Invalid goal detail");
    return "not_found";
  }
  if (value.status !== "visible") {
    throw new Error("Invalid goal detail");
  }
  const hasComplete = Object.hasOwn(value, "complete");
  if (!exactKeys(value, hasComplete ? ["status", "goalId", "complete", "facts"] : ["status", "goalId", "facts"])) {
    throw new Error("Invalid goal detail");
  }
  if (value.goalId !== expectedGoalId) {
    throw new Error("Invalid goal detail");
  }
  if (hasComplete && typeof value.complete !== "boolean") {
    throw new Error("Invalid goal detail");
  }
  const facts = validateDetailFactsArray(value.facts);
  if (facts === null) {
    throw new Error("Invalid goal detail");
  }
  return Object.freeze({
    status: "visible",
    goalId: expectedGoalId,
    complete: value.complete === true,
    facts,
  });
}

export function validateGoalDetailDisclosure(
  value: unknown,
  expectedGoalId: string,
): ValidatedGoalDetailState {
  if (!isPlainObject(value) || !isId(expectedGoalId)) {
    throw new Error("Invalid goal detail disclosure");
  }
  if (value.status === "not_found") {
    if (!exactKeys(value, ["status", "goalId"]) || value.goalId !== expectedGoalId) {
      throw new Error("Invalid goal detail disclosure");
    }
    return Object.freeze({ status: "not_found", goalId: expectedGoalId });
  }
  const validated = validateGoalDetail(value, expectedGoalId);
  if (validated === null || validated === "not_found") {
    throw new Error("Invalid goal detail disclosure");
  }
  return validated;
}

export function detailProjectionDigest(detail: ValidatedGoalDetailState): string {
  if (detail.status === "not_found") {
    return digest(["axon.scoped-reasoning.detail.v1", "not_found", detail.goalId]);
  }
  return digest([
    "axon.scoped-reasoning.detail.v1",
    "visible",
    detail.goalId,
    String(detail.complete),
    ...detail.facts.map((f) => JSON.stringify([f.key, f.value])),
  ]);
}

export function detailSetHash(
  scopeKey: string,
  snapHash: string,
  details: readonly ValidatedGoalDetailState[],
): string {
  const sorted = [...details].sort((a, b) => (a.goalId < b.goalId ? -1 : a.goalId > b.goalId ? 1 : 0));
  return digest([
    "axon.scoped-conversation.details.v1",
    scopeKey,
    snapHash,
    ...sorted.map((d) => detailProjectionDigest(d)),
  ]);
}

export function matchesSynthesisClassification(
  kind: ScopedSynthesisClaimKind,
  phase: ConversationPhase | undefined,
  blocker: ConversationBlocker | undefined,
  hasDetail: boolean,
): boolean {
  switch (kind) {
    case "blocked":
      return blocker !== undefined && blocker !== "none";
    case "needs_input":
      return phase === "waiting_input" || blocker === "input";
    case "needs_approval":
      return phase === "waiting_approval" || blocker === "approval";
    case "in_progress":
      return phase === "running" || phase === "verifying";
    case "completed":
      return phase === "completed";
    case "failed":
      return phase === "failed";
    case "cancelled":
      return phase === "cancelled";
    case "non_terminal":
      return phase !== undefined && phase !== "completed" && phase !== "failed" && phase !== "cancelled";
    case "can_progress":
      return (
        phase !== undefined &&
        blocker !== undefined &&
        (phase === "queued" || phase === "running" || phase === "verifying") &&
        blocker === "none"
      );
    case "detail_observed":
      return hasDetail === true;
  }
}

const listFilterKeys = new Set(["phase", "blocker", "onlyBlocked", "onlyPending"]);
const synthesizeKeys = new Set(["kind", "evidence", "suggestions", "needsClarification"]);
const evidenceRefKeys = new Set(["goalRef", "observationRefs", "classification"]);

export function parseReasoningProposal(
  p: Record<string, unknown>,
): ScopedReadProposal | ScopedSynthesizeProposal | undefined {
  if (p.kind === "read") {
    if (typeof p.capability !== "string" || !reasoningCapabilitiesSet.has(p.capability as ScopedReasoningCapability)) {
      return undefined;
    }
    const capability = p.capability as ScopedReasoningCapability;
    if (capability === "list_goals") {
      const hasFilter = Object.hasOwn(p, "filter");
      if (!exactKeys(p, hasFilter ? ["kind", "capability", "filter"] : ["kind", "capability"])) return undefined;
      if (!hasFilter) return { kind: "read", capability: "list_goals" };
      const f = p.filter;
      if (!isPlainObject(f) || !onlyAllowedKeys(f, listFilterKeys)) return undefined;
      const filter: {
        phase?: ConversationPhase;
        blocker?: ConversationBlocker;
        onlyBlocked?: boolean;
        onlyPending?: boolean;
      } = {};
      if (Object.hasOwn(f, "phase")) {
        if (typeof f.phase !== "string" || !phaseSet.has(f.phase)) return undefined;
        filter.phase = f.phase as ConversationPhase;
      }
      if (Object.hasOwn(f, "blocker")) {
        if (typeof f.blocker !== "string" || !blockerSet.has(f.blocker)) return undefined;
        filter.blocker = f.blocker as ConversationBlocker;
      }
      if (Object.hasOwn(f, "onlyBlocked")) {
        if (typeof f.onlyBlocked !== "boolean") return undefined;
        filter.onlyBlocked = f.onlyBlocked;
      }
      if (Object.hasOwn(f, "onlyPending")) {
        if (typeof f.onlyPending !== "boolean") return undefined;
        filter.onlyPending = f.onlyPending;
      }
      return { kind: "read", capability: "list_goals", filter: Object.freeze(filter) };
    }
    if (capability === "selected_goals") {
      if (!exactKeys(p, ["kind", "capability"])) return undefined;
      return Object.freeze({ kind: "read", capability: "selected_goals" });
    }
    if (capability === "goal_facts_batch") {
      if (!exactKeys(p, ["kind", "capability", "goalRefs", "keys"])) return undefined;
      if (!Array.isArray(p.goalRefs) || p.goalRefs.length < 1 || p.goalRefs.length > conversationMaxGoals) {
        return undefined;
      }
      const seenRefs = new Set<string>();
      const goalRefs: string[] = [];
      for (const ref of p.goalRefs) {
        if (typeof ref !== "string" || !GOAL_REF_RE.test(ref) || seenRefs.has(ref)) return undefined;
        seenRefs.add(ref);
        goalRefs.push(ref);
      }
      if (!Array.isArray(p.keys) || p.keys.length < 1 || p.keys.length > MAX_DETAIL_FACTS) {
        return undefined;
      }
      const seenKeys = new Set<string>();
      const keys: string[] = [];
      for (const k of p.keys) {
        if (typeof k !== "string" || !DETAIL_FACT_KEY_RE.test(k) || seenKeys.has(k)) return undefined;
        seenKeys.add(k);
        keys.push(k);
      }
      return Object.freeze({
        kind: "read",
        capability: "goal_facts_batch",
        goalRefs: Object.freeze(goalRefs),
        keys: Object.freeze(keys),
      });
    }
    if (!exactKeys(p, ["kind", "capability", "target"])) return undefined;
    const target = p.target;
    if (!isPlainObject(target)) return undefined;
    if (exactKeys(target, ["ref"]) && typeof target.ref === "string" && GOAL_REF_RE.test(target.ref)) {
      return { kind: "read", capability, target: { ref: target.ref } };
    }
    if (exactKeys(target, ["title"]) && isSafeTitle(target.title)) {
      return { kind: "read", capability, target: { title: target.title } };
    }
    if (exactKeys(target, ["selected"]) && target.selected === true) {
      return { kind: "read", capability, target: { selected: true } };
    }
    return undefined;
  }

  if (p.kind !== "synthesize") return undefined;
  if (!onlyAllowedKeys(p, synthesizeKeys) || !Object.hasOwn(p, "evidence")) return undefined;
  if (!Array.isArray(p.evidence) || p.evidence.length > conversationMaxGoals) return undefined;
  const seenGoalRefs = new Set<string>();
  const evidence: ScopedSynthesisEvidenceRef[] = [];
  for (const item of p.evidence) {
    if (!isPlainObject(item) || !onlyAllowedKeys(item, evidenceRefKeys)) return undefined;
    if (!Object.hasOwn(item, "goalRef") || !Object.hasOwn(item, "observationRefs")) return undefined;
    if (typeof item.goalRef !== "string" || !GOAL_REF_RE.test(item.goalRef) || seenGoalRefs.has(item.goalRef)) {
      return undefined;
    }
    if (
      !Array.isArray(item.observationRefs) ||
      item.observationRefs.length < 1 ||
      item.observationRefs.length > MAX_EVIDENCE_OBS_REFS
    ) {
      return undefined;
    }
    const seenObs = new Set<string>();
    const observationRefs: string[] = [];
    for (const obsRef of item.observationRefs) {
      if (typeof obsRef !== "string" || !OBS_REF_RE.test(obsRef) || seenObs.has(obsRef)) return undefined;
      seenObs.add(obsRef);
      observationRefs.push(obsRef);
    }
    let classification: ScopedSynthesisClaimKind | undefined;
    if (Object.hasOwn(item, "classification")) {
      if (typeof item.classification !== "string" || !claimKindsSet.has(item.classification as ScopedSynthesisClaimKind)) {
        return undefined;
      }
      classification = item.classification as ScopedSynthesisClaimKind;
    }
    seenGoalRefs.add(item.goalRef);
    evidence.push(
      Object.freeze({
        goalRef: item.goalRef,
        observationRefs: Object.freeze(observationRefs),
        ...(classification !== undefined ? { classification } : {}),
      }),
    );
  }

  let suggestions: ScopedSynthesisSuggestion[] | undefined;
  if (Object.hasOwn(p, "suggestions")) {
    if (!Array.isArray(p.suggestions) || p.suggestions.length > MAX_SUGGESTIONS) return undefined;
    suggestions = [];
    for (const entry of p.suggestions) {
      if (!isPlainObject(entry)) return undefined;
      const hasGoalRef = Object.hasOwn(entry, "goalRef");
      if (!exactKeys(entry, hasGoalRef ? ["goalRef", "text"] : ["text"])) return undefined;
      if (hasGoalRef && (typeof entry.goalRef !== "string" || !GOAL_REF_RE.test(entry.goalRef))) {
        return undefined;
      }
      if (typeof entry.text !== "string") return undefined;
      const trimmed = entry.text.trim();
      if (!trimmed || Buffer.byteLength(trimmed, "utf8") > MAX_SUGGESTION_BYTES || /[\p{C}\p{Zl}\p{Zp}]/u.test(trimmed)) {
        return undefined;
      }
      suggestions.push(
        Object.freeze({
          ...(hasGoalRef ? { goalRef: entry.goalRef as string } : {}),
          text: trimmed,
        }),
      );
    }
  }

  let needsClarification: boolean | undefined;
  if (Object.hasOwn(p, "needsClarification")) {
    if (typeof p.needsClarification !== "boolean") return undefined;
    needsClarification = p.needsClarification;
  }

  return Object.freeze({
    kind: "synthesize",
    evidence: Object.freeze(evidence),
    ...(suggestions !== undefined ? { suggestions: Object.freeze(suggestions) } : {}),
    ...(needsClarification !== undefined ? { needsClarification } : {}),
  });
}

export function validateSynthesisView(value: unknown): value is ScopedSynthesisView {
  if (!isPlainObject(value)) return false;
  const hasDetailHash = Object.hasOwn(value, "detailHash");
  const hasFactCoverage = Object.hasOwn(value, "factCoverage");
  const hasTopicDependency = Object.hasOwn(value, "topicDependency");
  const hasSelectedGoalsDependency = Object.hasOwn(value, "selectedGoalsDependency");
  const hasPreferenceDependency = Object.hasOwn(value, "preferenceDependency");
  const hasNotice = Object.hasOwn(value, "suggestionsNotice");
  const expectedKeys = [
    "complete",
    "scopeComplete",
    "coverage",
    "snapshotHash",
    "evidence",
    "suggestions",
    "needsClarification",
    ...(hasDetailHash ? ["detailHash"] : []),
    ...(hasFactCoverage ? ["factCoverage"] : []),
    ...(hasTopicDependency ? ["topicDependency"] : []),
    ...(hasSelectedGoalsDependency ? ["selectedGoalsDependency"] : []),
    ...(hasPreferenceDependency ? ["preferenceDependency"] : []),
    ...(hasNotice ? ["suggestionsNotice"] : []),
  ];
  if (!exactKeys(value, expectedKeys)) return false;
  if (typeof value.complete !== "boolean" || typeof value.scopeComplete !== "boolean") return false;
  if (typeof value.coverage !== "string" || !coverageSet.has(value.coverage as ScopedSynthesisCoverage)) return false;
  if (typeof value.needsClarification !== "boolean") return false;
  if (typeof value.snapshotHash !== "string" || !HEX64_RE.test(value.snapshotHash)) return false;
  if (hasDetailHash && (typeof value.detailHash !== "string" || !HEX64_RE.test(value.detailHash))) return false;
  let factCoverageComplete: boolean | undefined;
  if (hasFactCoverage) {
    const fc = value.factCoverage;
    if (!isPlainObject(fc) || !exactKeys(fc, ["keys", "inspectedGoals", "completeGoals", "totalVisible", "complete", "goals"])) {
      return false;
    }
    if (!Array.isArray(fc.keys) || fc.keys.length < 1 || fc.keys.length > MAX_DETAIL_FACTS) return false;
    const reqKeySet = new Set<string>();
    for (let i = 0; i < fc.keys.length; i++) {
      const k = fc.keys[i];
      if (typeof k !== "string" || !DETAIL_FACT_KEY_RE.test(k)) return false;
      if (i > 0 && !(fc.keys[i - 1] < k)) return false;
      reqKeySet.add(k);
    }
    if (
      typeof fc.totalVisible !== "number" ||
      !Number.isSafeInteger(fc.totalVisible) ||
      fc.totalVisible < 0 ||
      fc.totalVisible > conversationMaxGoals ||
      typeof fc.inspectedGoals !== "number" ||
      !Number.isSafeInteger(fc.inspectedGoals) ||
      fc.inspectedGoals < 0 ||
      fc.inspectedGoals > fc.totalVisible ||
      typeof fc.completeGoals !== "number" ||
      !Number.isSafeInteger(fc.completeGoals) ||
      fc.completeGoals < 0 ||
      fc.completeGoals > fc.inspectedGoals ||
      typeof fc.complete !== "boolean" ||
      !Array.isArray(fc.goals) ||
      fc.goals.length !== fc.inspectedGoals
    ) {
      return false;
    }
    let countedComplete = 0;
    for (let i = 0; i < fc.goals.length; i++) {
      const g = fc.goals[i];
      if (!isPlainObject(g) || typeof g.goalRef !== "string" || !GOAL_REF_RE.test(g.goalRef)) return false;
      if (i > 0 && !(fc.goals[i - 1].goalRef < g.goalRef)) return false;
      if (g.outcome === "missing_keys") {
        if (!exactKeys(g, ["goalRef", "outcome", "missingKeys"])) return false;
        if (!Array.isArray(g.missingKeys) || g.missingKeys.length < 1 || g.missingKeys.length > fc.keys.length) return false;
        for (let j = 0; j < g.missingKeys.length; j++) {
          const mk = g.missingKeys[j];
          if (typeof mk !== "string" || !reqKeySet.has(mk)) return false;
          if (j > 0 && !(g.missingKeys[j - 1] < mk)) return false;
        }
      } else if (g.outcome === "complete" || g.outcome === "partial_detail" || g.outcome === "not_found") {
        if (!exactKeys(g, ["goalRef", "outcome"])) return false;
        if (g.outcome === "complete") countedComplete++;
      } else {
        return false;
      }
    }
    if (countedComplete !== fc.completeGoals) return false;
    if (fc.inspectedGoals > 0 && !hasDetailHash) return false;
    if (
      fc.complete === true &&
      (value.scopeComplete !== true || fc.completeGoals !== fc.totalVisible || fc.inspectedGoals !== fc.totalVisible)
    ) {
      return false;
    }
    factCoverageComplete = fc.complete;
  }
  if (hasTopicDependency) {
    const td = value.topicDependency;
    if (!isPlainObject(td) || !exactKeys(td, ["policyGeneration", "topic", "sequence", "expiresAt"])) return false;
    if (
      typeof td.policyGeneration !== "number" ||
      !Number.isSafeInteger(td.policyGeneration) ||
      td.policyGeneration < 1 ||
      typeof td.topic !== "string" ||
      !OPAQUE_TOPIC_ID_RE.test(td.topic) ||
      typeof td.sequence !== "number" ||
      !Number.isSafeInteger(td.sequence) ||
      td.sequence < 1 ||
      typeof td.expiresAt !== "number" ||
      !Number.isSafeInteger(td.expiresAt) ||
      td.expiresAt < 1
    ) {
      return false;
    }
  }
  if (hasSelectedGoalsDependency && !validSelectedGoalsSource(value.selectedGoalsDependency)) return false;
  if (hasPreferenceDependency && validatePreferenceSourceProof(value.preferenceDependency, true) === null) {
    return false;
  }
  if (!Array.isArray(value.evidence) || value.evidence.length > conversationMaxGoals) return false;
  if (!Array.isArray(value.suggestions) || value.suggestions.length > MAX_SUGGESTIONS) return false;

  if (value.suggestions.length > 0) {
    if (!hasNotice || value.suggestionsNotice !== SUGGESTION_NOTICE_CODE) return false;
  } else if (hasNotice) {
    return false;
  }

  const seenRefs = new Set<string>();
  let anyPartialDetail = false;
  for (const e of value.evidence) {
    if (!isPlainObject(e)) return false;
    const hasPhase = Object.hasOwn(e, "phase");
    const hasBlocker = Object.hasOwn(e, "blocker");
    const hasClassification = Object.hasOwn(e, "classification");
    const hasDetailComplete = Object.hasOwn(e, "detailComplete");
    const hasDetailFacts = Object.hasOwn(e, "detailFacts");
    if (!hasPhase && !hasBlocker) return false;
    if (hasDetailComplete !== hasDetailFacts) return false;
    const keys = [
      "goalRef",
      "title",
      "observationRefs",
      ...(hasPhase ? ["phase"] : []),
      ...(hasBlocker ? ["blocker"] : []),
      ...(hasClassification ? ["classification"] : []),
      ...(hasDetailComplete ? ["detailComplete", "detailFacts"] : []),
    ];
    if (!exactKeys(e, keys)) return false;
    if (typeof e.goalRef !== "string" || !GOAL_REF_RE.test(e.goalRef) || seenRefs.has(e.goalRef)) return false;
    if (!isSafeTitle(e.title)) return false;
    if (hasPhase && (typeof e.phase !== "string" || !phaseSet.has(e.phase))) return false;
    if (hasBlocker && (typeof e.blocker !== "string" || !blockerSet.has(e.blocker))) return false;
    if (
      !Array.isArray(e.observationRefs) ||
      e.observationRefs.length < 1 ||
      e.observationRefs.length > MAX_EVIDENCE_OBS_REFS
    ) {
      return false;
    }
    const seenObs = new Set<string>();
    for (const obsRef of e.observationRefs) {
      if (typeof obsRef !== "string" || !OBS_REF_RE.test(obsRef) || seenObs.has(obsRef)) return false;
      seenObs.add(obsRef);
    }
    if (hasDetailComplete) {
      if (!hasDetailHash) return false;
      if (typeof e.detailComplete !== "boolean") return false;
      if (!e.detailComplete) anyPartialDetail = true;
      if (validateDetailFactsArray(e.detailFacts) === null) return false;
    }
    if (hasClassification) {
      if (typeof e.classification !== "string" || !claimKindsSet.has(e.classification as ScopedSynthesisClaimKind)) {
        return false;
      }
      if (
        !matchesSynthesisClassification(
          e.classification as ScopedSynthesisClaimKind,
          hasPhase ? (e.phase as ConversationPhase) : undefined,
          hasBlocker ? (e.blocker as ConversationBlocker) : undefined,
          hasDetailComplete,
        )
      ) {
        return false;
      }
    }
    seenRefs.add(e.goalRef);
  }

  for (const s of value.suggestions) {
    if (!isPlainObject(s)) return false;
    const hasGoalRef = Object.hasOwn(s, "goalRef");
    if (!exactKeys(s, hasGoalRef ? ["goalRef", "text"] : ["text"])) return false;
    if (hasGoalRef) {
      if (typeof s.goalRef !== "string" || !seenRefs.has(s.goalRef)) return false;
    }
    if (
      typeof s.text !== "string" ||
      s.text.length === 0 ||
      s.text !== s.text.trim() ||
      Buffer.byteLength(s.text, "utf8") > MAX_SUGGESTION_BYTES ||
      /[\p{C}\p{Zl}\p{Zp}]/u.test(s.text)
    ) {
      return false;
    }
  }

  if (value.coverage === "full") {
    if (!value.complete || !value.scopeComplete || anyPartialDetail || factCoverageComplete === false) return false;
  } else {
    if (value.complete) return false;
  }
  return true;
}

export function synthesisViewHash(bindingHash: string, view: ScopedSynthesisView): string {
  const hasSelectedGoals = view.selectedGoalsDependency !== undefined;
  const suggestionHash = view.selectedGoalsDependency?.suggestionHash;
  const hasPreferences = view.preferenceDependency !== undefined;
  const domain = hasPreferences
    ? hasSelectedGoals
      ? "axon.scoped-conversation.synthesis.v3.selected-goals-preferences"
      : "axon.scoped-conversation.synthesis.v3.preferences"
    : hasSelectedGoals
      ? "axon.scoped-conversation.synthesis.v2.selected-goals"
      : "axon.scoped-conversation.synthesis.v1";
  return digest([
    suggestionHash === undefined ? domain : "axon.scoped-conversation.synthesis.v4.selected-suggestions",
    bindingHash,
    view.snapshotHash,
    view.detailHash ?? "",
    view.factCoverage
      ? JSON.stringify([
          "fact_coverage",
          view.factCoverage.keys,
          view.factCoverage.inspectedGoals,
          view.factCoverage.completeGoals,
          view.factCoverage.totalVisible,
          view.factCoverage.complete,
          view.factCoverage.goals.map((g) => [g.goalRef, g.outcome, g.outcome === "missing_keys" ? g.missingKeys : null]),
        ])
      : "no_fact_coverage",
    view.topicDependency
      ? JSON.stringify([
          "topic",
          view.topicDependency.policyGeneration,
          view.topicDependency.topic,
          view.topicDependency.sequence,
          view.topicDependency.expiresAt,
        ])
      : "no_topic",
    ...(hasSelectedGoals
      ? [
          JSON.stringify([
            "selected_goals",
            view.selectedGoalsDependency!.sequence,
            view.selectedGoalsDependency!.expiresAt,
            view.selectedGoalsDependency!.groupHash,
            ...(suggestionHash === undefined ? [] : [suggestionHash]),
          ]),
        ]
      : []),
    ...(hasPreferences
      ? [
          JSON.stringify([
            "preferences",
            view.preferenceDependency!.preferences,
            view.preferenceDependency!.revision,
            view.preferenceDependency!.expiresAt,
          ]),
        ]
      : []),
    String(view.complete),
    String(view.scopeComplete),
    view.coverage,
    String(view.needsClarification),
    view.suggestionsNotice ?? "",
    ...view.evidence.map((e) =>
      JSON.stringify([
        e.goalRef,
        e.title,
        e.phase ?? null,
        e.blocker ?? null,
        e.observationRefs,
        e.classification ?? null,
        e.detailComplete ?? null,
        e.detailFacts ? e.detailFacts.map((f) => [f.key, f.value]) : null,
      ]),
    ),
    ...view.suggestions.map((s) => JSON.stringify([s.goalRef ?? null, s.text])),
  ]);
}

export function renderSynthesisText(view: ScopedSynthesisView): string {
  const lines: string[] = [];
  if (view.coverage === "filtered") {
    lines.push("Filtered result: based on a filtered view; overall coverage is not confirmed full.");
  } else if (view.coverage === "partial" || !view.complete) {
    const reasons: string[] = [];
    if (!view.scopeComplete) reasons.push("goal snapshot is partial");
    if (view.factCoverage && !view.factCoverage.complete) {
      const missingCount = view.factCoverage.goals.filter((g) => g.outcome === "missing_keys").length;
      const missingNote = missingCount > 0 ? `; ${missingCount} missing requested keys` : "";
      reasons.push(
        `requested fact coverage is partial (${view.factCoverage.completeGoals}/${view.factCoverage.totalVisible} visible goals complete for ${view.factCoverage.keys.join(", ")}${missingNote})`,
      );
    }
    if (view.evidence.some((e) => e.detailComplete === false) || (view.scopeComplete && view.detailHash !== undefined && !view.factCoverage)) {
      reasons.push("detail or read coverage may be partial");
    }
    lines.push(
      reasons.length > 0
        ? `Partial result: coverage is incomplete (${reasons.join("; ")}).`
        : "Partial result: coverage is incomplete.",
    );
  }
  if (view.evidence.length === 0) {
    if (view.factCoverage) {
      lines.push(
        `No goal evidence cited (provider cited no goals; observed fact coverage: ${view.factCoverage.complete ? "complete" : "partial"}, ${view.factCoverage.completeGoals}/${view.factCoverage.totalVisible} visible goals complete for ${view.factCoverage.keys.join(", ")}).`,
      );
    } else {
      lines.push("No goal evidence cited.");
    }
  } else {
    for (const e of view.evidence) {
      const fields: string[] = [];
      if (e.phase !== undefined) fields.push(phaseTextMap[e.phase]);
      if (e.blocker !== undefined) fields.push(blockerTextMap[e.blocker]);
      const cls = e.classification ? ` [${e.classification}]` : "";
      const refs = ` (refs: ${e.observationRefs.join(", ")})`;
      let detail = "";
      if (e.detailFacts !== undefined) {
        const partial = e.detailComplete === false ? " (partial)" : "";
        detail =
          e.detailFacts.length > 0
            ? `; details${partial}: ${e.detailFacts.map((f) => `${f.key}=${JSON.stringify(f.value)}`).join(", ")}`
            : `; details${partial}: none`;
      }
      lines.push(
        `Evidence [${e.goalRef}] ${JSON.stringify(e.title)}: ${fields.join("; ")}${cls}${refs}${detail}.`,
      );
    }
  }
  if (view.suggestions.length > 0) {
    lines.push("Provider suggestions (unverified model commentary; no action taken or authorized):");
    for (const s of view.suggestions) {
      lines.push(`- ${s.goalRef ? `[${s.goalRef}] ` : ""}${s.text}`);
    }
  }
  if (view.needsClarification) {
    lines.push("Clarification requested before drawing a stronger conclusion.");
  }
  lines.push("This run did not change any goal.");
  return lines.join("\n");
}
