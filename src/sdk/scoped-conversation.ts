import { conversationDigest as digest, conversationScopeKey } from "./conversation-reference.js";
import { conversationMaxGoals, type ConversationBinding, type ConversationGoal,
  type ConversationJournal, type ConversationScope } from "./conversation.js";
import {
  DETAIL_FACT_KEY_RE,
  GOAL_REF_RE,
  MAX_SCOPED_PREFERENCES,
  OPAQUE_PREFERENCE_ID_RE,
  OPAQUE_PREFERENCE_REVISION_RE,
  SUGGESTION_NOTICE_CODE,
  detailProjectionDigest,
  detailSetHash,
  matchesSynthesisClassification,
  parseReasoningProposal,
  presentedSlots,
  validSuggestionSlots,
  validSelectedGoalsSource,
  reasoningCapabilitiesSet,
  renderSynthesisText,
  resolveScopedGoalRef,
  scopedGoalRef,
  scopedScopeKey,
  scopedSnapshotRef,
  selectedGoalsGroupHash,
  selectedSuggestionHash,
  synthesisViewHash,
  validateGoalDetail,
  validateGoalDetailDisclosure,
  validatePreferenceSourceProof,
  validateSynthesisView,
  type ScopedGoalDetail,
  type ScopedGoalDetailDisclosure,
  type ScopedGoalDetailFact,
  type ScopedGoalListFilter,
  type ScopedPreferenceSourceProof,
  type ScopedReadProposal,
  type ScopedReasoningBatchFactItem,
  type ScopedReasoningBudget,
  type ScopedReasoningCapability,
  type ScopedReasoningGoalSummary,
  type ScopedReasoningObservation,
  type ScopedReasoningOptions,
  type ScopedReasoningTarget,
  type ScopedSelectedGoalsDisclosureCheck,
  type ScopedSelectedGoalsLiveState,
  type ScopedSelectedGoalsSourceProof,
  type ScopedSynthesisClaimKind,
  type ScopedSynthesisCoverage,
  type ScopedSynthesisDisclosureCheck,
  type ScopedSynthesisEvidence,
  type ScopedSynthesisEvidenceRef,
  type ScopedSynthesisFactCoverage,
  type ScopedSynthesisFactCoverageGoal,
  type ScopedSynthesisSuggestion,
  type ScopedSynthesisSuggestionNoticeCode,
  type ScopedSynthesisTopicDependency,
  type ScopedSynthesisView,
  type ScopedSynthesizeProposal,
  type ValidatedGoalDetailState,
} from "./scoped-reasoning.js";

export {
  resolveScopedGoalRef,
  selectedGoalsGroupHash,
  selectedSuggestionHash,
  type ScopedGoalDetail,
  type ScopedGoalDetailDisclosure,
  type ScopedGoalDetailFact,
  type ScopedGoalListFilter,
  type ScopedPreferenceSourceProof,
  type ScopedReadProposal,
  type ScopedReasoningBatchFactItem,
  type ScopedReasoningBudget,
  type ScopedReasoningCapability,
  type ScopedReasoningGoalSummary,
  type ScopedReasoningObservation,
  type ScopedReasoningOptions,
  type ScopedReasoningTarget,
  type ScopedSelectedGoalsDisclosureCheck,
  type ScopedSelectedGoalsLiveState,
  type ScopedSelectedGoalsSourceProof,
  type ScopedSynthesisClaimKind,
  type ScopedSynthesisCoverage,
  type ScopedSynthesisDisclosureCheck,
  type ScopedSynthesisEvidence,
  type ScopedSynthesisEvidenceRef,
  type ScopedSynthesisFactCoverage,
  type ScopedSynthesisFactCoverageGoal,
  type ScopedSynthesisSuggestion,
  type ScopedSynthesisSuggestionNoticeCode,
  type ScopedSynthesisTopicDependency,
  type ScopedSynthesisView,
  type ScopedSynthesizeProposal,
};

export interface ScopedTopicRetentionOptions {
  readonly enabled: boolean;
  /** Host-approved opaque topic IDs (max 100 entries). Required when `enabled` is true. */
  readonly allowedTopics?: readonly string[];
  /** Live binding-specific membership + topic permission check evaluated at the actual approval
   * boundary before every provider exposure, after transport readiness, and before retention after
   * confirmed delivery. Required when `enabled` is true. */
  readonly authorizeTopic?: (
    binding: ConversationBinding,
    topicId: string,
    signal: AbortSignal,
  ) => boolean | Promise<boolean>;
  /** Monotonic policy generation fence (positive integer, default 1). Bump when re-enabling
   * after opt-out to prevent silent revival of earlier retained topics. */
  readonly policyGeneration?: number;
  /** Max follow-up claims elapsed before an unrefreshed topic expires (default 6, max 20). */
  readonly maxTurns?: number;
  /** Claim-anchored topic TTL in ms (default 1_800_000, range 1_000..86_400_000). */
  readonly ttlMs?: number;
}
/** Host-supplied read-only result for confirmed user preferences scoped to an exact actor and destination. */
export type ScopedPreferenceReadResult =
  | { readonly status: "absent" }
  | { readonly status: "denied" }
  | {
      readonly status: "authorized";
      readonly preferences: readonly string[];
      readonly revision: string;
      readonly expiresAt: number;
    };
export type ScopedPreferenceHandoffDecision = "allow" | "denied" | "stale";
export interface ScopedPreferenceProviderHandoff {
  readonly binding: ConversationBinding;
  readonly preferences: ScopedPreferenceSourceProof;
  readonly nowMs: number;
  readonly topic?: ScopedTopicSourceProof & { readonly policyGeneration: number };
  readonly snapshotHash?: string;
  readonly detailHash?: string;
  readonly selectedGoalsSource?: ScopedSelectedGoalsSourceProof;
}
export interface ScopedPreferenceOptions {
  readonly enabled: boolean;
  /** Host-approved catalog of opaque preference identifiers (1..100 unique entries). Required when `enabled` is true. */
  readonly allowedPreferences?: readonly string[];
  /** Max confirmed preference identifiers exposed per turn (default 5, range 1..10). */
  readonly maxPreferences?: number;
  /** Independent live actor + destination permission check for preference access. Required when `enabled` is true. */
  readonly authorizePreferences?: (
    binding: ConversationBinding,
    signal: AbortSignal,
  ) => boolean | Promise<boolean>;
  /** Independent read-only source returning `{ status: "absent" }`, `{ status: "denied" }`,
   * or `{ status: "authorized", preferences, revision, expiresAt }`. Required when `enabled` is true. */
  readonly readPreferences?: (
    binding: ConversationBinding,
    signal: AbortSignal,
  ) => ScopedPreferenceReadResult | Promise<ScopedPreferenceReadResult>;
  /** Synchronous trusted host-side guard invoked immediately before every preference-bearing
   * `propose` call with the exact current binding and applicable live dependencies (never exposed
   * to the model). Must jointly verify live membership, preference validity, and any active
   * topic/snapshot dependencies and return literal `"allow"`, `"denied"`, or `"stale"`.
   * Async/thenable returns, other values, or thrown errors fail closed with `authorization_error`.
   * Hosts that cannot jointly validate live dependencies at handoff must decline or leave
   * preferences disabled. Required when `enabled` is true. */
  readonly authorizeProviderHandoff?: (
    handoff: ScopedPreferenceProviderHandoff,
  ) => ScopedPreferenceHandoffDecision;
}
export type ScopedPreferenceStatus = "applied" | "absent" | "unauthorized";
export interface ScopedPreferenceDisclosureCheck {
  readonly authorized: boolean;
  readonly nowMs: number;
  readonly currentPreferences: ScopedPreferenceSourceProof | null;
  readonly expectedPreference: ScopedPreferenceSourceProof;
}
export interface ScopedConversationTopicSnapshot {
  readonly topic: string;
  readonly sequence: number;
  readonly turnsElapsed: number;
  readonly policyGeneration: number;
  readonly expiresAt: number;
}
/** Kept separate from the quote-only ReadOnlyConversationHost's namespace. */
export type ScopedConversationClaim = {
  readonly status: "claimed";
  readonly sequence: number;
  readonly selection: readonly string[];
  readonly selectedGoals?: readonly string[];
  /** Evidence indices in confirmed display order. Never pass these directly to the provider. */
  readonly suggestionSlots?: readonly (number | null)[];
  readonly selectionClarificationRequired?: boolean;
  readonly selectionSource?: ScopedSelectedGoalsSourceProof;
  readonly topic?: ScopedConversationTopicSnapshot;
} | Exclude<ReturnType<ConversationJournal["claim"]>, {status:"claimed"}>;

export interface ScopedConversationJournal extends Pick<ConversationJournal, "remember"> {
  /** Atomically claim the message and snapshot its latest prior confirmed selection
   * (and fenced opaque topic when `options?.trackTopic === true`). An explicit empty selection
   * must not fall back to older context. When `options?.requireResolvedSelection === true`,
   * any unresolved intervening claim suppresses the prior selection and sets
   * `selectionClarificationRequired: true`. */
  claimWithSelection(
    scope: string,
    key: string,
    fingerprint: string,
    options?: {
      readonly trackTopic?: boolean;
      readonly requireResolvedSelection?: boolean;
      readonly allowMultiGoalSelection?: boolean;
      readonly suggestionBindings?: boolean;
    },
  ): ScopedConversationClaim;
  /** Optional (required when `requireResolvedSelection: true`): mark a claimed turn definitively
   * resolved without altering the confirmed goal selection. */
  resolveClaim?(scope: string, sequence: number): void;
  /** Required when `topicRetention.enabled === true`: validate that a previously captured topic
   * snapshot still matches the exact confirmed topic state under the persisted monotonic clock. */
  isTopicSnapshotLive?(
    scope: string,
    captured: ScopedConversationTopicSnapshot,
    beforeSequence: number,
  ): boolean;
  /** Required when `"selected_goals"` reasoning capability is enabled: record an ordered
   * multi-goal comparison set separately while keeping legacy `conversation_replies.ids` at `'[]'`. */
  rememberSelectedGoals?(scope: string, sequence: number, ids: readonly string[],
    presentation?: { readonly slots?: readonly (number | null)[]; readonly source?: ScopedSelectedGoalsSourceProof }): void;
  /** Required when `"selected_goals"` reasoning capability is enabled: validate that a previously
   * captured multi-goal selection source still matches the exact latest live confirmed reply under
   * the persisted monotonic clock. */
  isSelectionSnapshotLive?(
    scope: string,
    captured: ScopedSelectedGoalsSourceProof,
    beforeSequence: number,
  ): boolean;
  /** Optional: CAS-advance or explicitly clear (`null`) the single per-scope topic fence/tombstone. */
  rememberTopic?(
    scope: string,
    sequence: number,
    topic: string | null,
    ttlMs: number,
    policyGeneration?: number,
  ): void;
  /** Required when `preferences.enabled === true`: read and persist the monotonic journal clock
   * high-water mark so wall-clock rollbacks cannot revive expired preference snapshots. */
  readMonotonicNow?(): number;
}

export type ScopedReadTool = "status" | "blocker" | "risk";
export type ScopedToolOutcome = "found" | "not_found" | "ambiguous";
export interface ScopedModelTurn {
  readonly text: string;
  readonly hasSelection: boolean;
  readonly allowedTools: readonly ScopedReadTool[];
  /** Outcome categories only. The model never receives goal IDs, task facts, or raw tool payloads. */
  readonly outcomes: readonly ScopedToolOutcome[];
  /** Present only when `topicRetention.enabled === true` and an unexpired, in-budget confirmed topic exists. */
  readonly topic?: string;
  /** Present only when `reasoning.enabled === true`: explicitly permitted typed read capabilities for this host. */
  readonly capabilities?: readonly ScopedReasoningCapability[];
  /** Present only when `reasoning.enabled === true`: minimal opaque-ref observations collected in this turn. */
  readonly observations?: readonly ScopedReasoningObservation[];
  /** Present only when `reasoning.enabled === true` and `"goal_facts_batch"` is enabled. */
  readonly allowedFactKeys?: readonly string[];
  /** Present only when `reasoning.enabled === true` and `"goal_facts_batch"` is enabled. */
  readonly maxBatchGoals?: number;
  /** Present only when `reasoning.enabled === true` and `reasoning.exposeBudget === true`:
   * immutable per-turn technical read and proposal-round budget projection. Advisory only;
   * enforcement remains exclusively in the host. */
  readonly reasoningBudget?: ScopedReasoningBudget;
  /** Present only when `reasoning.enabled === true` and `"selected_goals"` is enabled:
   * true iff a confirmed multi-goal comparison set (`2..maxSelectedGoals`) is available for
   * a reauthorized `"selected_goals"` read in this turn. Never sets `hasSelection: true` and
   * exposes no goal IDs, titles, or facts before an authorized read. */
  readonly hasSelectedGoals?: boolean;
  /** Present only when `reasoning.enabled === true` and `"selected_goals"` is enabled:
   * number of goals in the retained comparison set (`0` when none, `2..maxSelectedGoals` when retained). */
  readonly selectedGoalCount?: number;
  /** Present only when `reasoning.enabled === true` and `"selected_goals"` is enabled:
   * validated host limit on retained comparison set size (`2..20`). */
  readonly maxSelectedGoals?: number;
  /** Present and `true` only when `requireResolvedSelection: true` and an unresolved intervening
   * turn suppressed an older confirmed goal selection. */
  readonly selectionClarificationRequired?: boolean;
  /** Present only when `preferences.enabled === true`, independently authorized for this actor and
   * destination, and an unexpired confirmed preference snapshot exists. Opaque catalog identifiers
   * only; never grants authority or represents task state. */
  readonly preferences?: readonly string[];
}
export type ScopedModelProposal =
  { readonly kind: "direct"; readonly text: string; readonly topic?: string | null } |
  { readonly kind: "tool"; readonly name: ScopedReadTool; readonly target: { readonly title: string } | { readonly selected: true } } |
  ScopedReadProposal |
  ScopedSynthesizeProposal |
  { readonly kind: "finish" } | { readonly kind: "read_only" } | { readonly kind: "clarify" };

export type ScopedConversationReplyCode = "direct" | "facts" | "synthesis" | "read_only" | "clarify";
/** SDK-owned identifier for the required no-lookup disclosure on direct provider explanations. */
export type ScopedDirectNoticeCode = "general_explanation_no_lookup";
/** Immutable, proof-bound structured direct explanation view for opt-in localized rendering. */
export interface ScopedDirectView {
  readonly notice: ScopedDirectNoticeCode;
  readonly body: string;
}
/** Safe, authorized projection for a matched goal (intentionally omits raw goal IDs). */
export interface ScopedSelectedGoalFacts {
  readonly title: string;
  readonly phase: ConversationGoal["phase"];
  readonly blocker: ConversationGoal["blocker"];
}
export type ScopedFactObservation =
  | {
      readonly tool: ScopedReadTool;
      readonly outcome: "found";
      readonly complete: boolean;
      readonly goal: ScopedSelectedGoalFacts;
    }
  | {
      readonly tool: ScopedReadTool;
      readonly outcome: "not_found" | "ambiguous";
      readonly complete: boolean;
    };
/** Immutable, snapshot-bound structured facts for opt-in localized rendering. */
export interface ScopedFactView {
  readonly complete: boolean;
  readonly snapshotHash: string;
  readonly observations: readonly ScopedFactObservation[];
}
export interface ScopedConversationReply {
  readonly id: string;
  readonly code: ScopedConversationReplyCode;
  readonly text: string;
  /** Present only when `exposeFacts: true` and `code === "facts"`. */
  readonly facts?: ScopedFactView;
  /** Present only when `exposeDirect: true` and `code === "direct"`. */
  readonly direct?: ScopedDirectView;
  /** Present only when `reasoning.enabled === true` and `code === "synthesis"`. */
  readonly synthesis?: ScopedSynthesisView;
  /** Present only when confirmed preferences were exposed during this turn. */
  readonly preferenceDependency?: ScopedPreferenceSourceProof;
}
export interface ScopedTopicSourceProof {
  readonly topic: string;
  readonly sequence: number;
  readonly expiresAt: number;
}
export interface ScopedTopicCurrentState {
  readonly topic: string;
  readonly sequence: number;
  readonly policyGeneration: number;
  readonly expiresAt: number;
}
export interface ScopedTopicLiveState {
  readonly nowMs: number;
  readonly retained: ScopedTopicCurrentState | null;
}
export interface ScopedTopicDisclosureCheck {
  readonly authorizedTopics: readonly string[] | ReadonlySet<string>;
  readonly policyGeneration: number;
  readonly nowMs: number;
  readonly currentTopic?: ScopedTopicCurrentState | null;
}
export type ScopedDisclosure =
  | {
      readonly kind: "membership";
      readonly bindingHash: string;
      readonly directHash?: string;
      readonly preferenceSource?: ScopedPreferenceSourceProof;
      readonly preferenceHash?: string;
    }
  | {
      readonly kind: "membership_topic";
      readonly bindingHash: string;
      readonly topics: readonly string[];
      readonly policyGeneration: number;
      readonly source?: ScopedTopicSourceProof;
      readonly directHash?: string;
      readonly preferenceSource?: ScopedPreferenceSourceProof;
      readonly preferenceHash?: string;
    }
  | {
      readonly kind: "snapshot";
      readonly bindingHash: string;
      readonly snapshotHash: string;
      readonly preferenceSource?: ScopedPreferenceSourceProof;
      readonly preferenceHash?: string;
    }
  | {
      readonly kind: "snapshot_facts";
      readonly bindingHash: string;
      readonly snapshotHash: string;
      readonly factsHash: string;
      readonly preferenceSource?: ScopedPreferenceSourceProof;
      readonly preferenceHash?: string;
    }
  | {
      readonly kind: "snapshot_synthesis";
      readonly bindingHash: string;
      readonly snapshotHash: string;
      readonly synthesisHash: string;
      readonly detailGoalRefs?: readonly string[];
      readonly detailHash?: string;
      readonly topicPolicyGeneration?: number;
      readonly topicSource?: ScopedTopicSourceProof;
      readonly selectedGoalsSource?: ScopedSelectedGoalsSourceProof;
      readonly preferenceSource?: ScopedPreferenceSourceProof;
      readonly preferenceHash?: string;
    };
export type ScopedConversationResult =
  { status: "delivered"; replyId: string; code: ScopedConversationReplyCode; preferenceStatus?: ScopedPreferenceStatus } |
  { status: "unauthenticated" | "invalid" | "duplicate" | "conflict" | "budget" | "denied" |
    "authorization_error" | "model_error" | "tool_error" | "stale" | "timeout" | "unavailable" | "uncertain" };

const suggestionReceipt = Symbol("scoped suggestion delivery");
/** Opaque acknowledgment valid only as the result of the send that created it. */
export interface ScopedSuggestionReceipt {
  readonly [suggestionReceipt]: true;
}
type DeliveryResult = boolean | ScopedSuggestionReceipt;

export interface ScopedConversationTransport {
  ready?(binding: ConversationBinding, signal: AbortSignal): boolean | Promise<boolean>;
  /** Return true only after definitive delivery. For delayed/asynchronous egress, atomically
   * recheck membership and disclosure against the current scope using matchesScopedDisclosure,
   * or decline. Do not retain/retry a stale or uncertain payload. */
  send(binding: ConversationBinding, reply: ScopedConversationReply, signal: AbortSignal,
    disclosure: ScopedDisclosure): boolean | Promise<boolean>;
  /** Optional alternative to send for eligible suggestions. The same egress checks apply.
   * Return deliveredWithSuggestions(shown) to confirm both delivery and
   * actual presentation in one decision. Use the exact suggestions from this reply in
   * display order, with null for an unverified position. A plain true confirms delivery only. */
  sendWithSuggestions?(binding: ConversationBinding, reply: ScopedConversationReply, signal: AbortSignal,
    disclosure: ScopedDisclosure,
    deliveredWithSuggestions: (shown: readonly (ScopedSynthesisSuggestion | null)[]) => ScopedSuggestionReceipt,
  ): DeliveryResult | Promise<DeliveryResult>;
}
export interface ScopedConversationOptions {
  readonly journal: ScopedConversationJournal;
  /** Check live authenticated actor/conversation membership independently of task data. */
  readonly authorize: (binding: ConversationBinding, signal: AbortSignal) => boolean | Promise<boolean>;
  /** Host-projected, currently authorized bounded goal cards only; no raw task/evidence/transcript. */
  readonly readScope: (binding: ConversationBinding, signal: AbortSignal) => ConversationScope | Promise<ConversationScope>;
  /** Trusted provider integration: direct prose only for general non-task, non-action questions.
   * Untrusted proposal shape is validated; provider must not claim or promise writes. */
  readonly propose: (turn: ScopedModelTurn, signal: AbortSignal) => unknown;
  readonly allowedTools: readonly ScopedReadTool[];
  /** Opt-in: attach immutable, snapshot-bound `reply.facts` on `code === "facts"` replies. Defaults to false. */
  readonly exposeFacts?: boolean;
  /** Opt-in: attach immutable, proof-bound `reply.direct` (`notice` + validated `body`) on `code === "direct"` replies for localized rendering. Defaults to false. */
  readonly exposeDirect?: boolean;
  /** Opt-in: suppress implicit reuse of an older confirmed goal selection when an unresolved
   * intervening turn exists after that selection, requiring explicit title or clarification.
   * Requires `journal.resolveClaim`. Defaults to false. */
  readonly requireResolvedSelection?: boolean;
  /** Opt-in bounded topic continuity across confirmed non-goal direct replies. Disabled by default. */
  readonly topicRetention?: ScopedTopicRetentionOptions;
  /** Opt-in read-only, host-supplied confirmed user preferences. Disabled by default. */
  readonly preferences?: ScopedPreferenceOptions;
  /** Opt-in evidence-based reasoning over authorized goal sets with bounded typed read capabilities. Disabled by default. */
  readonly reasoning?: ScopedReasoningOptions;
  readonly timeoutMs?: number;
  readonly maxInFlight?: number;
  readonly maxModelTurns?: number;
}

const tools = new Set<ScopedReadTool>(["status", "blocker", "risk"]);
const phases = new Set(["queued","running","waiting_input","waiting_approval","verifying","completed","failed","cancelled"]);
const blockers = new Set(["none","worker","dependency","input","approval","verification","unknown"]);
const id = (v: unknown): v is string => typeof v === "string" && v.length > 0 && v.length <= 160 && !/[\p{C}\s]/u.test(v);
const safeTitle = (v: unknown): v is string => typeof v === "string" && v.length > 0 && v.length <= 100 &&
  v === v.trim() && !/[\p{C}\p{Zl}\p{Zp}]/u.test(v);
const exact = (obj: object, keys: string[]) => Object.keys(obj).length === keys.length && keys.every(k => Object.hasOwn(obj,k));
const bounded = (value: number, max: number) => {
  if (!Number.isSafeInteger(value) || value < 1 || value > max) throw new RangeError("Invalid scoped conversation limit");
  return value;
};
type Snapshot = {status:"visible"; goals: readonly ConversationGoal[]; complete: boolean};
function snapshot(scope: ConversationScope): Snapshot | null {
  if (scope?.status === "denied") return null;
  if (scope?.status !== "visible" || !Array.isArray(scope.goals) || scope.goals.length > conversationMaxGoals ||
      (scope.complete !== undefined && typeof scope.complete !== "boolean")) throw Error("Invalid scope");
  const seen = new Set<string>();
  const goals = scope.goals.map(g => {
    if (!g || !id(g.id) || seen.has(g.id) || !safeTitle(g.title) || !phases.has(g.phase) || !blockers.has(g.blocker)) throw Error("Invalid goal card");
    seen.add(g.id);
    return Object.freeze({id:g.id,title:g.title,phase:g.phase,blocker:g.blocker});
  });
  return Object.freeze({status:"visible",goals:Object.freeze(goals),complete:scope.complete===true});
}
function snapshotHash(s: Snapshot): string {
  return digest(["axon.scoped-conversation.snapshot.v1", String(s.complete), ...[...s.goals]
    .sort((a,b)=>a.id<b.id?-1:a.id>b.id?1:0).map(g=>JSON.stringify([g.id,g.title,g.phase,g.blocker]))]);
}
const HEX64 = /^[a-f0-9]{64}(?![\s\S])/;
const isPlainObject = (v: unknown): v is Record<string, unknown> => {
  if (!v || typeof v !== "object" || Array.isArray(v)) return false;
  const proto = Object.getPrototypeOf(v);
  return proto === Object.prototype || proto === null;
};
const opaqueTopicId = (v: unknown): v is string =>
  typeof v === "string" && /^[A-Za-z0-9][A-Za-z0-9_.:/-]{0,63}$/.test(v);
function validateFactView(value: unknown): value is ScopedFactView {
  if (!isPlainObject(value) || !exact(value, ["complete", "snapshotHash", "observations"])) return false;
  if (typeof value.complete !== "boolean" || typeof value.snapshotHash !== "string" || !HEX64.test(value.snapshotHash)) return false;
  if (!Array.isArray(value.observations) || value.observations.length < 1 || value.observations.length > 3) return false;
  for (const obs of value.observations) {
    if (!isPlainObject(obs)) return false;
    if (typeof obs.tool !== "string" || !tools.has(obs.tool as ScopedReadTool)) return false;
    if (typeof obs.complete !== "boolean" || obs.complete !== value.complete) return false;
    if (obs.outcome === "found") {
      if (!exact(obs, ["tool", "outcome", "complete", "goal"])) return false;
      const g = obs.goal;
      if (!isPlainObject(g) || !exact(g, ["title", "phase", "blocker"])) return false;
      if (!safeTitle(g.title) || typeof g.phase !== "string" || !phases.has(g.phase) ||
          typeof g.blocker !== "string" || !blockers.has(g.blocker)) return false;
    } else if (obs.outcome === "not_found" || obs.outcome === "ambiguous") {
      if (!exact(obs, ["tool", "outcome", "complete"])) return false;
    } else {
      return false;
    }
  }
  return true;
}
function factViewHash(
  bindingHash: string,
  view: ScopedFactView,
  preferenceSource?: ScopedPreferenceSourceProof,
): string {
  return digest([
    preferenceSource ? "axon.scoped-conversation.facts.v2.preferences" : "axon.scoped-conversation.facts.v1",
    bindingHash,
    view.snapshotHash,
    String(view.complete),
    ...(preferenceSource
      ? [JSON.stringify([preferenceSource.preferences, preferenceSource.revision, preferenceSource.expiresAt])]
      : []),
    ...view.observations.map((obs) =>
      obs.outcome === "found"
        ? JSON.stringify([obs.tool, obs.outcome, obs.complete, obs.goal.title, obs.goal.phase, obs.goal.blocker])
        : JSON.stringify([obs.tool, obs.outcome, obs.complete]),
    ),
  ]);
}
const DIRECT_NOTICE_CODE: ScopedDirectNoticeCode = "general_explanation_no_lookup";
const directNoticeText = "General provider explanation (this run performed no task lookup or action):";
function validateDirectView(value: unknown): value is ScopedDirectView {
  if (!isPlainObject(value) || !exact(value, ["notice", "body"])) return false;
  if (value.notice !== DIRECT_NOTICE_CODE) return false;
  if (typeof value.body !== "string" || value.body.length === 0 || value.body !== value.body.trim()) return false;
  if (Buffer.byteLength(value.body, "utf8") > 2048) return false;
  return !/[\p{C}]/u.test(value.body.replace(/\n/g, ""));
}
function directViewHash(
  bindingHash: string,
  view: ScopedDirectView,
  preferenceSource?: ScopedPreferenceSourceProof,
): string {
  return digest([
    preferenceSource ? "axon.scoped-conversation.direct.v2.preferences" : "axon.scoped-conversation.direct.v1",
    bindingHash,
    view.notice,
    view.body,
    ...(preferenceSource
      ? [JSON.stringify([preferenceSource.preferences, preferenceSource.revision, preferenceSource.expiresAt])]
      : []),
  ]);
}
function preferenceDisclosureHash(
  proofKind: ScopedDisclosure["kind"],
  bindingHash: string,
  ps: ScopedPreferenceSourceProof,
  anchors: readonly string[],
): string {
  return digest([
    "axon.scoped-conversation.preference-proof.v1",
    proofKind,
    bindingHash,
    JSON.stringify([ps.preferences, ps.revision, ps.expiresAt]),
    ...anchors,
  ]);
}
function matchesPreferenceProof(a: ScopedPreferenceSourceProof, b: ScopedPreferenceSourceProof): boolean {
  return (
    a.revision === b.revision &&
    a.expiresAt === b.expiresAt &&
    a.preferences.length === b.preferences.length &&
    a.preferences.every((p, idx) => p === b.preferences[idx])
  );
}
function validatePreferenceDisclosure(
  proof: Record<string, unknown>,
  proofKind: ScopedDisclosure["kind"],
  bindingHash: string,
  anchors: readonly string[],
  hasPreferenceSource: boolean,
  hasPreferenceHash: boolean,
  preferenceCheck?: ScopedPreferenceDisclosureCheck,
): { ok: true; pref: ScopedPreferenceSourceProof | undefined } | { ok: false } {
  if (hasPreferenceSource !== hasPreferenceHash) return { ok: false };
  if (!hasPreferenceSource) {
    return preferenceCheck === undefined ? { ok: true, pref: undefined } : { ok: false };
  }
  if (typeof proof.preferenceHash !== "string" || !HEX64.test(proof.preferenceHash)) return { ok: false };
  const ps = validatePreferenceSourceProof(proof.preferenceSource, true);
  if (!ps) return { ok: false };
  if (
    !isPlainObject(preferenceCheck) ||
    !exact(preferenceCheck, ["authorized", "nowMs", "currentPreferences", "expectedPreference"])
  ) {
    return { ok: false };
  }
  if (preferenceCheck.authorized !== true) return { ok: false };
  if (
    typeof preferenceCheck.nowMs !== "number" ||
    !Number.isFinite(preferenceCheck.nowMs) ||
    preferenceCheck.nowMs < 0 ||
    preferenceCheck.nowMs >= ps.expiresAt
  ) {
    return { ok: false };
  }
  if (preferenceCheck.currentPreferences === null) return { ok: false };
  const cp = validatePreferenceSourceProof(preferenceCheck.currentPreferences, false);
  if (!cp || !matchesPreferenceProof(cp, ps)) return { ok: false };
  const ep = validatePreferenceSourceProof(preferenceCheck.expectedPreference, true);
  if (!ep || !matchesPreferenceProof(ep, ps)) return { ok: false };
  if (preferenceDisclosureHash(proofKind, bindingHash, ps, anchors) !== proof.preferenceHash) {
    return { ok: false };
  }
  return { ok: true, pref: ps };
}
/** Pure validator for the trusted adapter's atomic delivery check. For direct replies supply
 * live membership only; for `membership_topic` replies pass `topicCheck` as the 6th argument
 * (fail-closed if omitted or if `facts` is supplied); when `directHash` is present on a
 * `membership` or `membership_topic` proof, pass the exact `reply.direct` view as the 7th
 * argument (fail-closed if omitted, tampered, or supplied on a proof without `directHash`);
 * for task replies supply the current authorized bounded snapshot; for `snapshot_facts` proofs
 * also pass the exact `reply.facts` view as the 5th argument; for `snapshot_synthesis` proofs
 * pass `synthesisCheck` (`{ synthesis, details?, selectionCheck? }`) as the 8th argument
 * (fail-closed if omitted, tampered, stale, or cross-supplied on another proof kind); when
 * `preferenceSource` / `preferenceHash` are present on any proof kind, pass `preferenceCheck`
 * (`{ authorized, nowMs, currentPreferences, expectedPreference }`) as the 9th argument with
 * `expectedPreference: reply.preferenceDependency` (fail-closed if omitted, unauthorized,
 * expired, changed, mismatched, downgraded, or cross-supplied on a proof without preference
 * metadata). Any new/removed/changed visible card, completeness change, tampered/reordered/
 * stripped observation, tampered/stripped direct notice/body, tampered/stale detail projection,
 * revoked/expired/replaced topic, or revoked/expired/changed preference invalidates the proof. */
export function matchesScopedDisclosure(proof: ScopedDisclosure, binding: ConversationBinding,
  authorized: boolean, scope?: ConversationScope, facts?: ScopedFactView,
  topicCheck?: ScopedTopicDisclosureCheck, direct?: ScopedDirectView,
  synthesisCheck?: ScopedSynthesisDisclosureCheck,
  preferenceCheck?: ScopedPreferenceDisclosureCheck): boolean {
  try {
    if (authorized !== true || !isPlainObject(proof) || !id(binding.actorId) || !id(binding.conversationId) ||
        proof.bindingHash !== conversationScopeKey(binding)) return false;
    const hasPreferenceSource = Object.hasOwn(proof, "preferenceSource");
    const hasPreferenceHash = Object.hasOwn(proof, "preferenceHash");
    if (hasPreferenceSource !== hasPreferenceHash) return false;
    if (proof.kind === "membership") {
      if (facts !== undefined || synthesisCheck !== undefined) return false;
      const hasDirect = Object.hasOwn(proof, "directHash");
      const expectedKeys = [
        "kind",
        "bindingHash",
        ...(hasDirect ? ["directHash"] : []),
        ...(hasPreferenceSource ? ["preferenceSource", "preferenceHash"] : []),
      ];
      if (!exact(proof, expectedKeys)) return false;
      let directAnchor = "";
      if (hasDirect) {
        if (typeof proof.directHash !== "string" || !HEX64.test(proof.directHash)) return false;
        directAnchor = proof.directHash;
      } else if (direct !== undefined) {
        return false;
      }
      const prefCheck = validatePreferenceDisclosure(
        proof,
        "membership",
        proof.bindingHash,
        [directAnchor],
        hasPreferenceSource,
        hasPreferenceHash,
        preferenceCheck,
      );
      if (!prefCheck.ok) return false;
      if (hasDirect) {
        return (
          direct !== undefined &&
          validateDirectView(direct) &&
          directViewHash(proof.bindingHash, direct, prefCheck.pref) === proof.directHash
        );
      }
      return true;
    }
    if (proof.kind === "membership_topic") {
      if (facts !== undefined || synthesisCheck !== undefined) return false;
      const hasSource = Object.hasOwn(proof, "source");
      const hasDirect = Object.hasOwn(proof, "directHash");
      const expectedKeys = [
        "kind",
        "bindingHash",
        "topics",
        "policyGeneration",
        ...(hasSource ? ["source"] : []),
        ...(hasDirect ? ["directHash"] : []),
        ...(hasPreferenceSource ? ["preferenceSource", "preferenceHash"] : []),
      ];
      if (!exact(proof, expectedKeys)) return false;
      let directAnchor = "";
      if (hasDirect) {
        if (typeof proof.directHash !== "string" || !HEX64.test(proof.directHash)) return false;
        directAnchor = proof.directHash;
      } else if (direct !== undefined) {
        return false;
      }
      if (!Array.isArray(proof.topics) || proof.topics.length < 1 || proof.topics.length > 2) return false;
      if (!proof.topics.every(opaqueTopicId)) return false;
      if (proof.topics.length === 2 && !(proof.topics[0] < proof.topics[1])) return false;
      if (typeof proof.policyGeneration !== "number" || !Number.isSafeInteger(proof.policyGeneration) ||
          proof.policyGeneration < 1) return false;
      let source: ScopedTopicSourceProof | undefined;
      if (hasSource) {
        const s = proof.source;
        if (!isPlainObject(s) || !exact(s, ["topic", "sequence", "expiresAt"])) return false;
        if (!opaqueTopicId(s.topic) || !proof.topics.includes(s.topic)) return false;
        if (typeof s.sequence !== "number" || !Number.isSafeInteger(s.sequence) || s.sequence < 1) return false;
        if (typeof s.expiresAt !== "number" || !Number.isSafeInteger(s.expiresAt) || s.expiresAt < 1) return false;
        source = s as unknown as ScopedTopicSourceProof;
      }
      const prefCheck = validatePreferenceDisclosure(
        proof,
        "membership_topic",
        proof.bindingHash,
        [
          String(proof.policyGeneration),
          JSON.stringify(proof.topics),
          source ? JSON.stringify([source.topic, source.sequence, source.expiresAt]) : "",
          directAnchor,
        ],
        hasPreferenceSource,
        hasPreferenceHash,
        preferenceCheck,
      );
      if (!prefCheck.ok) return false;
      if (hasDirect) {
        if (
          direct === undefined ||
          !validateDirectView(direct) ||
          directViewHash(proof.bindingHash, direct, prefCheck.pref) !== proof.directHash
        ) {
          return false;
        }
      }
      if (!isPlainObject(topicCheck)) return false;
      const auth = topicCheck.authorizedTopics;
      const hasTopic = (t: string): boolean => {
        if (auth instanceof Set) return auth.has(t);
        if (Array.isArray(auth)) return auth.includes(t);
        return false;
      };
      if (!(auth instanceof Set) && !Array.isArray(auth)) return false;
      if (!proof.topics.every(hasTopic)) return false;
      if (typeof topicCheck.policyGeneration !== "number" || !Number.isSafeInteger(topicCheck.policyGeneration) ||
          topicCheck.policyGeneration < 1 || topicCheck.policyGeneration !== proof.policyGeneration) {
        return false;
      }
      if (typeof topicCheck.nowMs !== "number" || !Number.isFinite(topicCheck.nowMs) || topicCheck.nowMs < 0) {
        return false;
      }
      if (source !== undefined) {
        const ct = topicCheck.currentTopic;
        if (!isPlainObject(ct) || !exact(ct, ["topic", "sequence", "policyGeneration", "expiresAt"])) {
          return false;
        }
        if (
          ct.topic !== source.topic ||
          ct.sequence !== source.sequence ||
          ct.policyGeneration !== proof.policyGeneration ||
          ct.expiresAt !== source.expiresAt ||
          topicCheck.nowMs >= source.expiresAt
        ) {
          return false;
        }
      }
      return true;
    }
    if (proof.kind === "snapshot") {
      const expectedKeys = [
        "kind",
        "bindingHash",
        "snapshotHash",
        ...(hasPreferenceSource ? ["preferenceSource", "preferenceHash"] : []),
      ];
      if (!exact(proof, expectedKeys) || facts !== undefined || direct !== undefined ||
          synthesisCheck !== undefined || !scope) return false;
      if (typeof proof.snapshotHash !== "string" || !HEX64.test(proof.snapshotHash)) return false;
      const prefCheck = validatePreferenceDisclosure(
        proof,
        "snapshot",
        proof.bindingHash,
        [proof.snapshotHash],
        hasPreferenceSource,
        hasPreferenceHash,
        preferenceCheck,
      );
      if (!prefCheck.ok) return false;
      const current = snapshot(scope);
      return current !== null && proof.snapshotHash === snapshotHash(current);
    }
    if (proof.kind === "snapshot_facts") {
      const expectedKeys = [
        "kind",
        "bindingHash",
        "snapshotHash",
        "factsHash",
        ...(hasPreferenceSource ? ["preferenceSource", "preferenceHash"] : []),
      ];
      if (!exact(proof, expectedKeys) || direct !== undefined ||
          synthesisCheck !== undefined) return false;
      if (typeof proof.snapshotHash !== "string" || !HEX64.test(proof.snapshotHash) ||
          typeof proof.factsHash !== "string" || !HEX64.test(proof.factsHash) || !scope || facts === undefined) return false;
      const prefCheck = validatePreferenceDisclosure(
        proof,
        "snapshot_facts",
        proof.bindingHash,
        [proof.snapshotHash, proof.factsHash],
        hasPreferenceSource,
        hasPreferenceHash,
        preferenceCheck,
      );
      if (!prefCheck.ok) return false;
      const current = snapshot(scope);
      if (current === null || proof.snapshotHash !== snapshotHash(current)) return false;
      if (!validateFactView(facts)) return false;
      if (facts.snapshotHash !== proof.snapshotHash || facts.complete !== current.complete) return false;
      for (const obs of facts.observations) {
        if (obs.outcome === "found") {
          const exists = current.goals.some(
            (g) => g.title === obs.goal.title && g.phase === obs.goal.phase && g.blocker === obs.goal.blocker,
          );
          if (!exists) return false;
        }
      }
      return factViewHash(proof.bindingHash, facts, prefCheck.pref) === proof.factsHash;
    }
    if (proof.kind !== "snapshot_synthesis") return false;
    if (facts !== undefined || direct !== undefined || !scope || !isPlainObject(synthesisCheck)) return false;
    const hasDetailRefs = Object.hasOwn(proof, "detailGoalRefs");
    const hasDetailHash = Object.hasOwn(proof, "detailHash");
    if (hasDetailRefs !== hasDetailHash) return false;
    const hasTopicGen = Object.hasOwn(proof, "topicPolicyGeneration");
    const hasTopicSource = Object.hasOwn(proof, "topicSource");
    if (hasTopicGen !== hasTopicSource) return false;
    const hasSelectedGoalsSource = Object.hasOwn(proof, "selectedGoalsSource");
    const expectedProofKeys = [
      "kind",
      "bindingHash",
      "snapshotHash",
      "synthesisHash",
      ...(hasDetailHash ? ["detailGoalRefs", "detailHash"] : []),
      ...(hasTopicSource ? ["topicPolicyGeneration", "topicSource"] : []),
      ...(hasSelectedGoalsSource ? ["selectedGoalsSource"] : []),
      ...(hasPreferenceSource ? ["preferenceSource", "preferenceHash"] : []),
    ];
    if (!exact(proof, expectedProofKeys)) return false;
    if (typeof proof.snapshotHash !== "string" || !HEX64.test(proof.snapshotHash) ||
        typeof proof.synthesisHash !== "string" || !HEX64.test(proof.synthesisHash)) return false;
    if (hasDetailHash && (typeof proof.detailHash !== "string" || !HEX64.test(proof.detailHash))) return false;
    const prefCheck = validatePreferenceDisclosure(
      proof,
      "snapshot_synthesis",
      proof.bindingHash,
      [proof.snapshotHash, proof.synthesisHash, hasDetailHash ? (proof.detailHash as string) : ""],
      hasPreferenceSource,
      hasPreferenceHash,
      preferenceCheck,
    );
    if (!prefCheck.ok) return false;
    const current = snapshot(scope);
    if (current === null || proof.snapshotHash !== snapshotHash(current)) return false;
    if (hasTopicSource) {
      if (typeof proof.topicPolicyGeneration !== "number" || !Number.isSafeInteger(proof.topicPolicyGeneration) ||
          proof.topicPolicyGeneration < 1) return false;
      const s = proof.topicSource;
      if (!isPlainObject(s) || !exact(s, ["topic", "sequence", "expiresAt"])) return false;
      if (!opaqueTopicId(s.topic) ||
          typeof s.sequence !== "number" || !Number.isSafeInteger(s.sequence) || s.sequence < 1 ||
          typeof s.expiresAt !== "number" || !Number.isSafeInteger(s.expiresAt) || s.expiresAt < 1) return false;
      if (!isPlainObject(topicCheck)) return false;
      const auth = topicCheck.authorizedTopics;
      const hasTopic = auth instanceof Set ? auth.has(s.topic) : Array.isArray(auth) ? auth.includes(s.topic) : false;
      if (!hasTopic) return false;
      if (typeof topicCheck.policyGeneration !== "number" || !Number.isSafeInteger(topicCheck.policyGeneration) ||
          topicCheck.policyGeneration !== proof.topicPolicyGeneration) return false;
      if (typeof topicCheck.nowMs !== "number" || !Number.isFinite(topicCheck.nowMs) ||
          topicCheck.nowMs < 0 || topicCheck.nowMs >= s.expiresAt) return false;
      const ct = topicCheck.currentTopic;
      if (!isPlainObject(ct) || !exact(ct, ["topic", "sequence", "policyGeneration", "expiresAt"])) return false;
      if (
        ct.topic !== s.topic ||
        ct.sequence !== s.sequence ||
        ct.policyGeneration !== proof.topicPolicyGeneration ||
        ct.expiresAt !== s.expiresAt
      ) {
        return false;
      }
    }
    const hasDetails = Object.hasOwn(synthesisCheck, "details");
    const hasSelectionCheck = Object.hasOwn(synthesisCheck, "selectionCheck");
    const expectedCheckKeys = [
      "synthesis",
      ...(hasDetails ? ["details"] : []),
      ...(hasSelectionCheck ? ["selectionCheck"] : []),
    ];
    if (!exact(synthesisCheck, expectedCheckKeys)) return false;
    if (hasSelectedGoalsSource) {
      const s = proof.selectedGoalsSource;
      if (!validSelectedGoalsSource(s)) return false;
      if (!hasSelectionCheck || !isPlainObject(synthesisCheck.selectionCheck)) return false;
      if (!exact(synthesisCheck.selectionCheck, ["nowMs", "currentSelection"])) return false;
      const sc = synthesisCheck.selectionCheck;
      if (typeof sc.nowMs !== "number" || !Number.isFinite(sc.nowMs) || sc.nowMs < 0 || sc.nowMs >= s.expiresAt) {
        return false;
      }
      const cs = sc.currentSelection;
      if (!validSelectedGoalsSource(cs) || cs.sequence !== s.sequence || cs.expiresAt !== s.expiresAt ||
          cs.groupHash !== s.groupHash || cs.suggestionHash !== s.suggestionHash) {
        return false;
      }
    } else if (hasSelectionCheck) {
      return false;
    }
    const synthesis = synthesisCheck.synthesis;
    if (!validateSynthesisView(synthesis)) return false;
    if (hasSelectedGoalsSource) {
      const s = proof.selectedGoalsSource as ScopedSelectedGoalsSourceProof;
      if (
        !synthesis.selectedGoalsDependency ||
        synthesis.selectedGoalsDependency.sequence !== s.sequence ||
        synthesis.selectedGoalsDependency.expiresAt !== s.expiresAt ||
        synthesis.selectedGoalsDependency.groupHash !== s.groupHash ||
        synthesis.selectedGoalsDependency.suggestionHash !== s.suggestionHash
      ) {
        return false;
      }
    } else if (synthesis.selectedGoalsDependency !== undefined) {
      return false;
    }
    if (hasPreferenceSource) {
      const ps = proof.preferenceSource as ScopedPreferenceSourceProof;
      const pd = synthesis.preferenceDependency;
      if (
        !pd ||
        pd.revision !== ps.revision ||
        pd.expiresAt !== ps.expiresAt ||
        pd.preferences.length !== ps.preferences.length ||
        !pd.preferences.every((p, idx) => p === ps.preferences[idx])
      ) {
        return false;
      }
    } else if (synthesis.preferenceDependency !== undefined) {
      return false;
    }
    if (hasTopicSource) {
      const s = proof.topicSource as ScopedTopicSourceProof;
      if (
        !synthesis.topicDependency ||
        synthesis.topicDependency.policyGeneration !== proof.topicPolicyGeneration ||
        synthesis.topicDependency.topic !== s.topic ||
        synthesis.topicDependency.sequence !== s.sequence ||
        synthesis.topicDependency.expiresAt !== s.expiresAt
      ) {
        return false;
      }
    } else if (synthesis.topicDependency !== undefined) {
      return false;
    }
    if (synthesis.snapshotHash !== proof.snapshotHash || synthesis.scopeComplete !== current.complete) return false;
    const scopeKey = scopedScopeKey(proof.bindingHash);
    const goalByRef = new Map<string, ConversationGoal>();
    const refByGoalId = new Map<string, string>();
    for (const g of current.goals) {
      const ref = scopedGoalRef(scopeKey, proof.snapshotHash, g.id);
      goalByRef.set(ref, g);
      refByGoalId.set(g.id, ref);
    }
    for (const e of synthesis.evidence) {
      const g = goalByRef.get(e.goalRef);
      if (
        !g ||
        g.title !== e.title ||
        (e.phase !== undefined && g.phase !== e.phase) ||
        (e.blocker !== undefined && g.blocker !== e.blocker)
      ) {
        return false;
      }
    }
    if (synthesis.coverage === "full" && (synthesis.evidence.length !== current.goals.length || !current.complete)) {
      return false;
    }
    if (synthesis.factCoverage !== undefined) {
      if (synthesis.factCoverage.totalVisible !== current.goals.length) return false;
      if (synthesis.factCoverage.complete === true) {
        if (
          !current.complete ||
          synthesis.factCoverage.inspectedGoals !== current.goals.length ||
          synthesis.factCoverage.completeGoals !== current.goals.length
        ) {
          return false;
        }
        if (current.goals.length > 0 && !hasDetailHash) return false;
      } else if (synthesis.coverage === "full" || synthesis.complete === true) {
        return false;
      }
    }
    if (hasDetailHash) {
      if (typeof proof.detailHash !== "string" || !HEX64.test(proof.detailHash)) return false;
      if (synthesis.detailHash !== proof.detailHash) return false;
      if (!Array.isArray(proof.detailGoalRefs) || proof.detailGoalRefs.length < 1 ||
          proof.detailGoalRefs.length > conversationMaxGoals) return false;
      const requiredRefs = new Set<string>();
      for (let i = 0; i < proof.detailGoalRefs.length; i++) {
        const ref = proof.detailGoalRefs[i];
        if (typeof ref !== "string" || !GOAL_REF_RE.test(ref) || !goalByRef.has(ref)) return false;
        if (i > 0 && !(proof.detailGoalRefs[i - 1] < ref)) return false;
        requiredRefs.add(ref);
      }
      if (!hasDetails || !Array.isArray(synthesisCheck.details) ||
          synthesisCheck.details.length !== proof.detailGoalRefs.length) return false;
      const validatedDetails: ValidatedGoalDetailState[] = [];
      const validatedByRef = new Map<string, ValidatedGoalDetailState>();
      for (const rawDetail of synthesisCheck.details) {
        if (!isPlainObject(rawDetail) ||
            (rawDetail.status !== "visible" && rawDetail.status !== "not_found") ||
            typeof rawDetail.goalId !== "string") {
          return false;
        }
        const ref = refByGoalId.get(rawDetail.goalId);
        if (!ref || !requiredRefs.has(ref) || validatedByRef.has(ref)) return false;
        const validated = validateGoalDetailDisclosure(rawDetail, rawDetail.goalId);
        validatedDetails.push(validated);
        validatedByRef.set(ref, validated);
      }
      if (validatedByRef.size !== requiredRefs.size) return false;
      if (detailSetHash(scopeKey, proof.snapshotHash, validatedDetails) !== proof.detailHash) return false;
      const visibleCompleteCount = validatedDetails.filter((d) => d.status === "visible" && d.complete).length;
      const allDetailsVisibleAndComplete = visibleCompleteCount === validatedDetails.length;
      if (synthesis.factCoverage !== undefined) {
        if (
          synthesis.factCoverage.inspectedGoals > validatedDetails.length ||
          synthesis.factCoverage.completeGoals > visibleCompleteCount
        ) {
          return false;
        }
        const fcKeys = synthesis.factCoverage.keys;
        let recomputedComplete = 0;
        for (const fg of synthesis.factCoverage.goals) {
          if (!goalByRef.has(fg.goalRef)) return false;
          const validated = validatedByRef.get(fg.goalRef);
          if (!validated) return false;
          if (validated.status === "not_found") {
            if (fg.outcome !== "not_found") return false;
          } else if (!validated.complete) {
            if (fg.outcome !== "partial_detail") return false;
          } else {
            const actualMissing = fcKeys.filter((k) => !validated.facts.some((f) => f.key === k));
            if (actualMissing.length > 0) {
              if (
                fg.outcome !== "missing_keys" ||
                fg.missingKeys.length !== actualMissing.length ||
                !fg.missingKeys.every((k, idx) => k === actualMissing[idx])
              ) {
                return false;
              }
            } else {
              if (fg.outcome !== "complete") return false;
              recomputedComplete++;
            }
          }
        }
        if (recomputedComplete !== synthesis.factCoverage.completeGoals) return false;
        if (
          synthesis.factCoverage.complete === true &&
          (validatedDetails.length !== current.goals.length ||
            !allDetailsVisibleAndComplete ||
            recomputedComplete !== current.goals.length)
        ) {
          return false;
        }
      }
      if (synthesis.coverage === "full" && (!allDetailsVisibleAndComplete || !synthesis.complete)) return false;
      if (!allDetailsVisibleAndComplete && (synthesis.coverage !== "partial" || synthesis.complete !== false)) return false;
      for (const e of synthesis.evidence) {
        const hasDetailFields = Object.hasOwn(e, "detailComplete") || Object.hasOwn(e, "detailFacts");
        if (hasDetailFields) {
          const validated = validatedByRef.get(e.goalRef);
          if (!validated || validated.status !== "visible" || e.detailComplete !== validated.complete || !e.detailFacts) {
            return false;
          }
          if (synthesis.factCoverage === undefined) {
            if (
              e.detailFacts.length !== validated.facts.length ||
              !e.detailFacts.every((f, idx) => f.key === validated.facts[idx].key && f.value === validated.facts[idx].value)
            ) {
              return false;
            }
          } else {
            let cursor = 0;
            for (const f of e.detailFacts) {
              let matched = false;
              while (cursor < validated.facts.length) {
                const vf = validated.facts[cursor++];
                if (vf.key === f.key && vf.value === f.value) {
                  matched = true;
                  break;
                }
              }
              if (!matched) return false;
            }
          }
        }
      }
    } else {
      if (synthesis.detailHash !== undefined || hasDetails) return false;
      if (synthesis.coverage === "full" && synthesis.complete !== current.complete) return false;
      if (synthesis.evidence.some((e) => Object.hasOwn(e, "detailComplete") || Object.hasOwn(e, "detailFacts"))) {
        return false;
      }
    }
    return synthesisViewHash(proof.bindingHash, synthesis) === proof.synthesisHash;
  } catch { return false; }
}

function parse(value: unknown, allowTopic: boolean, allowReasoning: boolean): ScopedModelProposal | undefined {
  if (!value || typeof value !== "object") return;
  const p = value as {kind?: unknown;text?: unknown;topic?: unknown;name?: ScopedReadTool;target?: {title?: unknown;selected?: unknown}};
  if ((p.kind==="finish" || p.kind==="read_only" || p.kind==="clarify") && exact(p,["kind"])) return {kind:p.kind};
  if (p.kind==="direct" && typeof p.text==="string" && p.text.trim() &&
      Buffer.byteLength(p.text,"utf8")<=2048 && !/[\p{C}]/u.test(p.text.replace(/\n/g,""))) {
    if (exact(p,["kind","text"])) return {kind:"direct",text:p.text.trim()};
    if (allowTopic && exact(p,["kind","text","topic"]) && (p.topic===null || opaqueTopicId(p.topic))) {
      return {kind:"direct",text:p.text.trim(),topic:p.topic};
    }
    return;
  }
  if (allowReasoning && (p.kind==="read" || p.kind==="synthesize")) {
    return parseReasoningProposal(p as Record<string, unknown>);
  }
  if (p.kind!=="tool" || !p.name || !tools.has(p.name) || !exact(p,["kind","name","target"]) ||
      !p.target || typeof p.target!=="object") return;
  if (exact(p.target,["title"]) && safeTitle(p.target.title)) return {kind:"tool",name:p.name,target:{title:p.target.title}};
  if (exact(p.target,["selected"]) && p.target.selected===true) return {kind:"tool",name:p.name,target:{selected:true}};
}
const phaseText: Record<ConversationGoal["phase"], string> = {
  queued:"Queued",running:"Running",waiting_input:"Waiting for input",waiting_approval:"Waiting for approval",
  verifying:"Execution finished; result awaiting verification",completed:"Goal completed",failed:"Failed",cancelled:"Cancelled",
};
const blockerText: Record<ConversationGoal["blocker"], string> = {
  none:"No blocker reported",worker:"Waiting for a worker",dependency:"Waiting for a dependency",input:"Input needed",
  approval:"Approval needed",verification:"Verification pending",unknown:"Blocker not available",
};
const normalize = (s: string) => s.normalize("NFC").toLowerCase();
type Fact = { outcome: ScopedToolOutcome; goal?: ConversationGoal; name: ScopedReadTool };
function render(f: Fact, complete: boolean): string {
  if (!f.goal) return f.outcome==="ambiguous" ? "More than one visible goal matches. Please clarify the exact goal." :
    "I couldn't identify a visible goal. Please specify its title.";
  const {goal:g,name} = f;
  return "Visible goal " + JSON.stringify(g.title) + ": " +
    (name==="status" ? phaseText[g.phase] : name==="blocker" ? blockerText[g.blocker] :
      phaseText[g.phase] + "; " + blockerText[g.blocker] + " (reported state, not a risk prediction)") +
    (complete ? "." : ". Available snapshot is partial.");
}
const readOnlyText = "This conversation is read-only. This run did not change, continue, approve or dispatch any goal.";
const clarifyText = "Please clarify the goal or question. No work was changed.";

class TurnFailure extends Error {
  constructor(readonly status: Exclude<ScopedConversationResult["status"],"delivered">) {super(status);}
}

/** Opt-in bounded provider-neutral read-only conversational runtime. No mutation or external tool dispatch. */
export class ScopedConversationHost {
  private readonly timeout: number;
  private readonly limit: number;
  private readonly rounds: number;
  private readonly allowed: readonly ScopedReadTool[];
  private readonly exposeFacts: boolean;
  private readonly exposeDirect: boolean;
  private readonly reasoningEnabled: boolean;
  private readonly reasoningCapabilities: readonly ScopedReasoningCapability[];
  private readonly reasoningCapabilitySet: ReadonlySet<ScopedReasoningCapability>;
  private readonly reasoningAllowedFactKeys: readonly string[];
  private readonly reasoningAllowedFactKeySet: ReadonlySet<string>;
  private readonly reasoningMaxBatchGoals: number;
  private readonly reasoningMaxReads: number;
  private readonly reasoningExposeBudget: boolean;
  private readonly reasoningSelectedGoalsEnabled: boolean;
  private readonly suggestionBindings: boolean;
  private readonly reasoningMaxSelectedGoals: number;
  private readonly requireResolvedSelection: boolean;
  private readonly topicEnabled: boolean;
  private readonly explicitTopicOptOut: boolean;
  private readonly allowedTopics: ReadonlySet<string>;
  private readonly topicPolicyGeneration: number;
  private readonly topicMaxTurns: number;
  private readonly topicTtlMs: number;
  private readonly preferencesEnabled: boolean;
  private readonly allowedPreferences: ReadonlySet<string>;
  private readonly preferenceMaxCount: number;
  private active = 0;
  private callbacks = 0;
  constructor(private readonly options: ScopedConversationOptions) {
    this.timeout = bounded(options.timeoutMs ?? 5000,30_000);
    this.limit = bounded(options.maxInFlight ?? 8,32);
    const ro = options.reasoning;
    if (ro !== undefined) {
      if (!ro || typeof ro !== "object" || typeof ro.enabled !== "boolean") {
        throw new RangeError("Invalid reasoning option");
      }
      this.reasoningEnabled = ro.enabled;
      this.reasoningMaxReads = bounded(ro.maxReads ?? 3, 5);
      this.reasoningMaxBatchGoals = bounded(ro.maxBatchGoals ?? 10, conversationMaxGoals);
      if (ro.maxSelectedGoals !== undefined) {
        if (
          !Number.isSafeInteger(ro.maxSelectedGoals) ||
          ro.maxSelectedGoals < 2 ||
          ro.maxSelectedGoals > conversationMaxGoals
        ) {
          throw new RangeError("Invalid scoped conversation limit");
        }
      }
      this.reasoningMaxSelectedGoals = ro.maxSelectedGoals ?? 10;
      if (ro.exposeBudget !== undefined && typeof ro.exposeBudget !== "boolean") {
        throw new RangeError("Invalid reasoning exposeBudget option");
      }
      this.reasoningExposeBudget = this.reasoningEnabled && ro.exposeBudget === true;
      if (ro.allowedFactKeys !== undefined) {
        if (
          !Array.isArray(ro.allowedFactKeys) ||
          ro.allowedFactKeys.length === 0 ||
          ro.allowedFactKeys.length > 8 ||
          !ro.allowedFactKeys.every((k) => typeof k === "string" && DETAIL_FACT_KEY_RE.test(k)) ||
          new Set(ro.allowedFactKeys).size !== ro.allowedFactKeys.length
        ) {
          throw new RangeError("Invalid reasoning allowedFactKeys allowlist");
        }
      }
      if (this.reasoningEnabled) {
        if (
          !Array.isArray(ro.capabilities) ||
          ro.capabilities.length === 0 ||
          ro.capabilities.length > reasoningCapabilitiesSet.size ||
          !ro.capabilities.every((c) => typeof c === "string" && reasoningCapabilitiesSet.has(c as ScopedReasoningCapability)) ||
          new Set(ro.capabilities).size !== ro.capabilities.length
        ) {
          throw new RangeError("Invalid reasoning capabilities allowlist");
        }
        if (
          (ro.capabilities.includes("goal_detail") || ro.capabilities.includes("goal_facts_batch")) &&
          typeof ro.readDetail !== "function"
        ) {
          throw new RangeError("readDetail callback is required when goal_detail or goal_facts_batch capability is enabled");
        }
        if (ro.capabilities.includes("goal_facts_batch") && !Array.isArray(ro.allowedFactKeys)) {
          throw new RangeError("allowedFactKeys is required when goal_facts_batch capability is enabled");
        }
        this.reasoningCapabilities = Object.freeze([...ro.capabilities]);
        this.reasoningCapabilitySet = new Set(this.reasoningCapabilities);
        this.reasoningAllowedFactKeys = ro.capabilities.includes("goal_facts_batch")
          ? Object.freeze([...ro.allowedFactKeys!].sort((a, b) => (a < b ? -1 : a > b ? 1 : 0)))
          : Object.freeze([]);
        this.reasoningAllowedFactKeySet = new Set(this.reasoningAllowedFactKeys);
        this.reasoningSelectedGoalsEnabled = this.reasoningCapabilitySet.has("selected_goals");
      } else {
        this.reasoningCapabilities = Object.freeze([]);
        this.reasoningCapabilitySet = new Set();
        this.reasoningAllowedFactKeys = Object.freeze([]);
        this.reasoningAllowedFactKeySet = new Set();
        this.reasoningSelectedGoalsEnabled = false;
      }
    } else {
      this.reasoningEnabled = false;
      this.reasoningCapabilities = Object.freeze([]);
      this.reasoningCapabilitySet = new Set();
      this.reasoningAllowedFactKeys = Object.freeze([]);
      this.reasoningAllowedFactKeySet = new Set();
      this.reasoningMaxBatchGoals = 10;
      this.reasoningMaxReads = 3;
      this.reasoningExposeBudget = false;
      this.reasoningSelectedGoalsEnabled = false;
      this.reasoningMaxSelectedGoals = 10;
    }
    this.rounds = bounded(options.maxModelTurns ?? 4, this.reasoningEnabled ? 6 : 4);
    if (options.exposeFacts !== undefined && typeof options.exposeFacts !== "boolean") {
      throw new RangeError("Invalid exposeFacts option");
    }
    this.exposeFacts = options.exposeFacts === true;
    if (options.exposeDirect !== undefined && typeof options.exposeDirect !== "boolean") {
      throw new RangeError("Invalid exposeDirect option");
    }
    this.exposeDirect = options.exposeDirect === true;
    if (options.requireResolvedSelection !== undefined && typeof options.requireResolvedSelection !== "boolean") {
      throw new RangeError("Invalid requireResolvedSelection option");
    }
    if (ro?.suggestionBindings !== undefined && typeof ro.suggestionBindings !== "boolean") {
      throw new RangeError("Invalid reasoning suggestionBindings option");
    }
    this.suggestionBindings = ro?.suggestionBindings === true;
    if (this.suggestionBindings && !this.reasoningSelectedGoalsEnabled) {
      throw new RangeError("suggestionBindings requires enabled selected_goals reasoning");
    }
    if (this.reasoningSelectedGoalsEnabled && options.requireResolvedSelection === false) {
      throw new RangeError("requireResolvedSelection cannot be false when selected_goals capability is enabled");
    }
    this.requireResolvedSelection = options.requireResolvedSelection === true || this.reasoningSelectedGoalsEnabled;
    if (this.requireResolvedSelection && typeof options.journal.resolveClaim !== "function") {
      throw new RangeError("Journal must implement resolveClaim when requireResolvedSelection or selected_goals is enabled");
    }
    if (this.reasoningSelectedGoalsEnabled && typeof options.journal.rememberSelectedGoals !== "function") {
      throw new RangeError("Journal must implement rememberSelectedGoals when selected_goals capability is enabled");
    }
    if (this.reasoningSelectedGoalsEnabled && typeof options.journal.isSelectionSnapshotLive !== "function") {
      throw new RangeError("Journal must implement isSelectionSnapshotLive when selected_goals capability is enabled");
    }
    if (!Array.isArray(options.allowedTools) || options.allowedTools.length>tools.size ||
        new Set(options.allowedTools).size!==options.allowedTools.length || !options.allowedTools.every(t=>tools.has(t))) {
      throw new RangeError("Invalid read-only tool allowlist");
    }
    this.allowed = Object.freeze([...options.allowedTools]);
    const tr = options.topicRetention;
    if (tr !== undefined) {
      if (!tr || typeof tr !== "object" || typeof tr.enabled !== "boolean") {
        throw new RangeError("Invalid topicRetention option");
      }
      this.topicEnabled = tr.enabled;
      this.explicitTopicOptOut = !tr.enabled;
      this.topicPolicyGeneration = bounded(tr.policyGeneration ?? 1, Number.MAX_SAFE_INTEGER);
      this.topicMaxTurns = bounded(tr.maxTurns ?? 6, 20);
      const ttl = tr.ttlMs ?? 1_800_000;
      if (!Number.isSafeInteger(ttl) || ttl < 1_000 || ttl > 86_400_000) {
        throw new RangeError("Invalid topicRetention ttlMs");
      }
      this.topicTtlMs = ttl;
      if (this.topicEnabled) {
        if (
          !Array.isArray(tr.allowedTopics) ||
          tr.allowedTopics.length === 0 ||
          tr.allowedTopics.length > 100 ||
          !tr.allowedTopics.every(opaqueTopicId) ||
          new Set(tr.allowedTopics).size !== tr.allowedTopics.length
        ) {
          throw new RangeError("Invalid topicRetention allowedTopics catalog");
        }
        if (typeof tr.authorizeTopic !== "function") {
          throw new RangeError("authorizeTopic callback is required when topicRetention is enabled");
        }
        if (typeof options.journal.rememberTopic !== "function") {
          throw new RangeError("Journal must implement rememberTopic when topicRetention is enabled");
        }
        if (typeof options.journal.isTopicSnapshotLive !== "function") {
          throw new RangeError("Journal must implement isTopicSnapshotLive when topicRetention is enabled");
        }
        this.allowedTopics = new Set(tr.allowedTopics);
      } else {
        this.allowedTopics = new Set();
      }
    } else {
      this.topicEnabled = false;
      this.explicitTopicOptOut = false;
      this.allowedTopics = new Set();
      this.topicPolicyGeneration = 1;
      this.topicMaxTurns = 6;
      this.topicTtlMs = 1_800_000;
    }
    const po = options.preferences;
    if (po !== undefined) {
      if (!po || typeof po !== "object" || typeof po.enabled !== "boolean") {
        throw new RangeError("Invalid preferences option");
      }
      this.preferencesEnabled = po.enabled;
      this.preferenceMaxCount = bounded(po.maxPreferences ?? 5, MAX_SCOPED_PREFERENCES);
      if (po.allowedPreferences !== undefined) {
        if (
          !Array.isArray(po.allowedPreferences) ||
          po.allowedPreferences.length === 0 ||
          po.allowedPreferences.length > 100 ||
          !po.allowedPreferences.every((p) => typeof p === "string" && OPAQUE_PREFERENCE_ID_RE.test(p)) ||
          new Set(po.allowedPreferences).size !== po.allowedPreferences.length
        ) {
          throw new RangeError("Invalid preferences allowedPreferences catalog");
        }
      }
      if (this.preferencesEnabled) {
        if (!Array.isArray(po.allowedPreferences)) {
          throw new RangeError("allowedPreferences catalog is required when preferences is enabled");
        }
        if (typeof po.authorizePreferences !== "function") {
          throw new RangeError("authorizePreferences callback is required when preferences is enabled");
        }
        if (typeof po.readPreferences !== "function") {
          throw new RangeError("readPreferences callback is required when preferences is enabled");
        }
        if (typeof po.authorizeProviderHandoff !== "function") {
          throw new RangeError("authorizeProviderHandoff callback is required when preferences is enabled");
        }
        if (typeof options.journal.readMonotonicNow !== "function") {
          throw new RangeError("Journal must implement readMonotonicNow when preferences is enabled");
        }
        this.allowedPreferences = new Set(po.allowedPreferences);
      } else {
        this.allowedPreferences = new Set();
      }
    } else {
      this.preferencesEnabled = false;
      this.allowedPreferences = new Set();
      this.preferenceMaxCount = 5;
    }
  }

  async handle(input: {readonly binding?: ConversationBinding; readonly messageId:string; readonly text:string},
    transport: ScopedConversationTransport): Promise<ScopedConversationResult> {
    if (!input.binding || !id(input.binding.actorId) || !id(input.binding.conversationId)) return {status:"unauthenticated"};
    if (!id(input.messageId) || typeof input.text!=="string" || Buffer.byteLength(input.text,"utf8")>4000) return {status:"invalid"};
    const text = input.text.replace(/\r\n?/g,"\n").trim().normalize("NFC");
    if (!text || Buffer.byteLength(text,"utf8")>4000) return {status:"invalid"};
    if (this.active>=this.limit || this.callbacks>=this.limit) return {status:"budget"};
    const binding = Object.freeze({actorId:input.binding.actorId,conversationId:input.binding.conversationId});
    const bindingHash = conversationScopeKey(binding);
    const scope = digest(["axon.scoped-conversation.scope.v1",bindingHash]);
    const key = digest(["axon.scoped-conversation.reply.v1",scope,input.messageId]);
    const abort = new AbortController();
    const end = performance.now()+this.timeout;
    const call = async <T>(kind: TurnFailure["status"], fn:()=>T|Promise<T>):Promise<T> => {
      if (this.callbacks>=this.limit) throw new TurnFailure("budget");
      const left=end-performance.now();
      if (left<=0) throw new TurnFailure("timeout");
      this.callbacks++;
      const work=Promise.resolve().then(fn).finally(()=>{this.callbacks--;});
      let timer: ReturnType<typeof setTimeout> | undefined;
      try {
        const value=await Promise.race([work,new Promise<never>((_,reject)=>{
          timer=setTimeout(()=>{abort.abort();reject(new TurnFailure("timeout"));},left);
        })]);
        if (performance.now()>=end) throw new TurnFailure("timeout");
        return value;
      } catch(error) {
        if (abort.signal.aborted || performance.now()>=end) throw new TurnFailure("timeout");
        // Do not surface provider/tool diagnostic text.
        throw new TurnFailure(kind);
      } finally {clearTimeout(timer);}
    };
    const authorize=async()=>{
      if (await call("authorization_error",()=>this.options.authorize(binding,abort.signal))!==true) throw new TurnFailure("denied");
    };
    // Await the host callback before validating its untrusted structured projection.
    const readFresh=async()=>{
      const current=await call("tool_error",async()=>snapshot(await this.options.readScope(binding,abort.signal)));
      if (!current) throw new TurnFailure("denied");
      return current;
    };
    const readDetailFresh=async(goalId:string):Promise<ValidatedGoalDetailState | "not_found" | null>=>{
      return await call("tool_error",async()=>validateGoalDetail(await this.options.reasoning!.readDetail!(binding,goalId,abort.signal),goalId));
    };
    this.active++;
    try {
      await authorize();
      const claimOptions =
        this.topicEnabled || this.requireResolvedSelection || this.reasoningSelectedGoalsEnabled
          ? {
              ...(this.topicEnabled ? { trackTopic: true } : {}),
              ...(this.requireResolvedSelection ? { requireResolvedSelection: true } : {}),
              ...(this.reasoningSelectedGoalsEnabled ? { allowMultiGoalSelection: true } : {}),
              ...(this.suggestionBindings ? { suggestionBindings: true } : {}),
            }
          : undefined;
      const claim=this.options.journal.claimWithSelection(scope,key,digest([text]),claimOptions);
      if (claim.status!=="claimed") return {status:claim.status};
      if (!Array.isArray(claim.selection)) {
        throw new TurnFailure("unavailable");
      }
      const selected=Object.freeze([...claim.selection]);
      if (
        !selected.every(v=>typeof v==="string" && /^[a-f0-9]{64}$/.test(v)) ||
        new Set(selected).size !== selected.length
      ) {
        throw new TurnFailure("unavailable");
      }
      if (selected.length>1) {
        throw new TurnFailure("unavailable");
      }
      if (claim.selectionClarificationRequired!==undefined && typeof claim.selectionClarificationRequired!=="boolean") {
        throw new TurnFailure("unavailable");
      }
      if (this.requireResolvedSelection && claim.selectionClarificationRequired===true && selected.length>0) {
        throw new TurnFailure("unavailable");
      }
      const selectionClarificationRequired=this.requireResolvedSelection && claim.selectionClarificationRequired===true;
      const previous=selected.length===1 ? selected[0] : undefined;
      const rawSelectedGoals=claim.selectedGoals;
      const rawSelectionSource=claim.selectionSource;
      const rawSlots = claim.suggestionSlots;
      if (rawSlots !== undefined && (!this.suggestionBindings || !Array.isArray(rawSelectedGoals) ||
          !validSuggestionSlots(rawSlots, rawSelectedGoals.length))) {
        throw new TurnFailure("unavailable");
      }
      const slots = rawSlots === undefined ? undefined : Object.freeze(rawSlots.slice());
      let previousGroup: readonly string[] | undefined;
      let capturedSelectionSource: ScopedSelectedGoalsSourceProof | undefined;
      if (this.reasoningSelectedGoalsEnabled) {
        if (rawSelectedGoals!==undefined) {
          if (!Array.isArray(rawSelectedGoals)) {
            throw new TurnFailure("unavailable");
          }
          const copiedSelectedGoals=Object.freeze([...rawSelectedGoals]);
          if (
            copiedSelectedGoals.length<2 ||
            copiedSelectedGoals.length>conversationMaxGoals ||
            !copiedSelectedGoals.every(v=>typeof v==="string" && /^[a-f0-9]{64}$/.test(v)) ||
            new Set(copiedSelectedGoals).size!==copiedSelectedGoals.length ||
            selected.length!==0 ||
            selectionClarificationRequired ||
            !isPlainObject(rawSelectionSource) ||
            !exact(rawSelectionSource,["sequence","expiresAt","groupHash"]) ||
            typeof rawSelectionSource.sequence!=="number" ||
            !Number.isSafeInteger(rawSelectionSource.sequence) ||
            rawSelectionSource.sequence<1 ||
            rawSelectionSource.sequence>=claim.sequence ||
            typeof rawSelectionSource.expiresAt!=="number" ||
            !Number.isSafeInteger(rawSelectionSource.expiresAt) ||
            rawSelectionSource.expiresAt<1 ||
            typeof rawSelectionSource.groupHash!=="string" ||
            rawSelectionSource.groupHash!==selectedGoalsGroupHash(scope,copiedSelectedGoals)
          ) {
            throw new TurnFailure("unavailable");
          }
          if (copiedSelectedGoals.length<=this.reasoningMaxSelectedGoals) {
            previousGroup=copiedSelectedGoals;
            capturedSelectionSource=Object.freeze({
              sequence:rawSelectionSource.sequence,
              expiresAt:rawSelectionSource.expiresAt,
              groupHash:rawSelectionSource.groupHash,
            });
          }
        } else if (rawSelectionSource!==undefined) {
          throw new TurnFailure("unavailable");
        }
      } else if (rawSelectedGoals!==undefined || rawSelectionSource!==undefined) {
        throw new TurnFailure("unavailable");
      }
      let usedSelectedGoalsSource: ScopedSelectedGoalsSourceProof | undefined;
      const isCapturedSelectionLive=(): boolean =>
        capturedSelectionSource!==undefined &&
        this.options.journal.isSelectionSnapshotLive!(scope,usedSelectedGoalsSource ?? capturedSelectionSource,claim.sequence)===true;
      const rawTopic = claim.topic;
      const staleGenerationTopicPresent = Boolean(
        this.topicEnabled &&
        rawTopic &&
        typeof rawTopic.policyGeneration === "number" &&
        Number.isSafeInteger(rawTopic.policyGeneration) &&
        rawTopic.policyGeneration < this.topicPolicyGeneration,
      );
      const capturedTopic: ScopedConversationTopicSnapshot | undefined =
        this.topicEnabled &&
        rawTopic &&
        rawTopic.policyGeneration === this.topicPolicyGeneration &&
        typeof rawTopic.sequence === "number" &&
        Number.isSafeInteger(rawTopic.sequence) &&
        rawTopic.sequence >= 1 &&
        rawTopic.sequence < claim.sequence &&
        typeof rawTopic.turnsElapsed === "number" &&
        Number.isSafeInteger(rawTopic.turnsElapsed) &&
        rawTopic.turnsElapsed >= 1 &&
        rawTopic.turnsElapsed <= this.topicMaxTurns &&
        typeof rawTopic.expiresAt === "number" &&
        Number.isSafeInteger(rawTopic.expiresAt) &&
        rawTopic.expiresAt >= 1 &&
        this.allowedTopics.has(rawTopic.topic)
          ? rawTopic
          : undefined;
      const isCapturedTopicLive = (): boolean =>
        capturedTopic !== undefined &&
        this.options.journal.isTopicSnapshotLive!(scope, capturedTopic, claim.sequence) === true;
      const checkTopic = async (topicId: string): Promise<boolean> => {
        if (!this.topicEnabled || !this.allowedTopics.has(topicId)) return false;
        return (await call("authorization_error", () => this.options.topicRetention!.authorizeTopic!(binding, topicId, abort.signal))) === true;
      };
      const readJournalMonotonicNow = (): number => {
        let nowMs: number;
        try {
          nowMs = this.options.journal.readMonotonicNow!();
        } catch {
          throw new TurnFailure("unavailable");
        }
        if (typeof nowMs !== "number" || !Number.isFinite(nowMs) || nowMs < 0) {
          throw new TurnFailure("unavailable");
        }
        return nowMs;
      };
      const checkPreferenceAuth = async (): Promise<boolean> => {
        if (!this.preferencesEnabled) return false;
        return (await call("authorization_error", () => this.options.preferences!.authorizePreferences!(binding, abort.signal))) === true;
      };
      const validatePreferenceRead = (raw: unknown): ScopedPreferenceReadResult => {
        if (!isPlainObject(raw)) throw new Error("Invalid preference read result");
        if (raw.status === "absent") {
          if (!exact(raw, ["status"])) throw new Error("Invalid preference read result");
          return Object.freeze({ status: "absent" as const });
        }
        if (raw.status === "denied") {
          if (!exact(raw, ["status"])) throw new Error("Invalid preference read result");
          return Object.freeze({ status: "denied" as const });
        }
        if (raw.status !== "authorized" || !exact(raw, ["status", "preferences", "revision", "expiresAt"])) {
          throw new Error("Invalid preference read result");
        }
        if (
          !Array.isArray(raw.preferences) ||
          raw.preferences.length < 1 ||
          raw.preferences.length > this.preferenceMaxCount
        ) {
          throw new Error("Invalid preference read result");
        }
        const seenPrefs = new Set<string>();
        const copiedPrefs: string[] = [];
        for (const entry of raw.preferences) {
          if (typeof entry !== "string" || !this.allowedPreferences.has(entry) || seenPrefs.has(entry)) {
            throw new Error("Invalid preference read result");
          }
          seenPrefs.add(entry);
          copiedPrefs.push(entry);
        }
        if (typeof raw.revision !== "string" || !OPAQUE_PREFERENCE_REVISION_RE.test(raw.revision)) {
          throw new Error("Invalid preference read result");
        }
        if (typeof raw.expiresAt !== "number" || !Number.isSafeInteger(raw.expiresAt) || raw.expiresAt < 1) {
          throw new Error("Invalid preference read result");
        }
        copiedPrefs.sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
        return Object.freeze({
          status: "authorized" as const,
          preferences: Object.freeze(copiedPrefs),
          revision: raw.revision,
          expiresAt: raw.expiresAt,
        });
      };
      const readPreferencesFresh = async (): Promise<ScopedPreferenceReadResult> =>
        call("tool_error", async () => validatePreferenceRead(await this.options.preferences!.readPreferences!(binding, abort.signal)));
      let usedPreferences: ScopedPreferenceSourceProof | undefined;
      let preferenceStatus: ScopedPreferenceStatus | undefined;
      const verifyPreferenceExact = async (): Promise<void> => {
        if (usedPreferences === undefined) return;
        if (!(await checkPreferenceAuth())) throw new TurnFailure("denied");
        const fresh = await readPreferencesFresh();
        if (fresh.status === "denied") throw new TurnFailure("denied");
        if (fresh.status === "absent") throw new TurnFailure("stale");
        if (
          fresh.revision !== usedPreferences.revision ||
          fresh.expiresAt !== usedPreferences.expiresAt ||
          fresh.preferences.length !== usedPreferences.preferences.length ||
          !fresh.preferences.every((p, idx) => p === usedPreferences!.preferences[idx])
        ) {
          throw new TurnFailure("stale");
        }
        if (readJournalMonotonicNow() >= usedPreferences.expiresAt) throw new TurnFailure("stale");
      };
      let usedTopicSnapshot: ScopedConversationTopicSnapshot | undefined;
      let pendingTopicUpdate: string | null | undefined;
      let directBody: string | undefined;
      const facts: Fact[]=[];
      const reasoningObservations: ScopedReasoningObservation[]=[];
      const observedGoalRefs=new Set<string>();
      const obsGoalRefs=new Map<string, Set<string>>();
      const obsPhaseGoals=new Map<string, Set<string>>();
      const obsBlockerGoals=new Map<string, Set<string>>();
      const obsDetailGoals=new Map<string, Set<string>>();
      const obsDetailFullGoals=new Map<string, Set<string>>();
      const obsDetailProjectedKeys=new Map<string, Map<string, Set<string>>>();
      const batchInspectedKeysByGoalId=new Map<string, Set<string>>();
      const allBatchRequestedKeys=new Set<string>();
      const inspectedDetails=new Map<string, ValidatedGoalDetailState>();
      const goalByRef=new Map<string, ConversationGoal>();
      const refByGoalId=new Map<string, string>();
      let initial: Snapshot | undefined;
      let initialHash: string | undefined;
      let initialSnapRef: string | undefined;
      let synthesisView: ScopedSynthesisView | undefined;
      let synthesisGoalIds: string[]=[];
      let sawEmptyCollection=false;
      let sawFilteredList=false;
      let sawUnfilteredList=false;
      let sawBatchFactRead=false;
      let sawMissingOrAmbiguous=false;
      let answer: {code:ScopedConversationReplyCode;text:string}|undefined;
      const ensureInitial=async()=>{
        if (initial) return initial;
        initial=await readFresh();
        initialHash=snapshotHash(initial);
        initialSnapRef=scopedSnapshotRef(scope,initialHash);
        for (const g of initial.goals) {
          const ref=scopedGoalRef(scope,initialHash,g.id);
          goalByRef.set(ref,g);
          refByGoalId.set(g.id,ref);
        }
        return initial;
      };
      // Narrow shared guard before every batch and refresh detail callback:
      // verify live membership, await fresh scoped snapshot matching initialHash,
      // then recheck live membership after the awaited scope read before calling readDetail.
      const readAuthorizedDetail=async(goalId:string):Promise<ValidatedGoalDetailState | "not_found">=>{
        await authorize();
        const freshScope=await readFresh();
        if (snapshotHash(freshScope)!==initialHash) throw new TurnFailure("stale");
        if (usedSelectedGoalsSource!==undefined && !isCapturedSelectionLive()) throw new TurnFailure("stale");
        await authorize();
        const detail=await readDetailFresh(goalId);
        if (detail===null) throw new TurnFailure("denied");
        return detail;
      };
      // Recheck live membership, live retained topic (if exposed), live selected-goals source (if read),
      // exact snapshot, and all inspected detail states (including negative not_found entries) before
      // every observation-bearing proposal and again at egress readiness.
      const verifyReasoningFreshness=async()=>{
        await authorize();
        if (usedTopicSnapshot!==undefined) {
          if (!isCapturedTopicLive()) throw new TurnFailure("stale");
          if (!(await checkTopic(usedTopicSnapshot.topic))) throw new TurnFailure("denied");
        }
        if (usedPreferences!==undefined) {
          await verifyPreferenceExact();
        }
        if (usedSelectedGoalsSource!==undefined && !isCapturedSelectionLive()) {
          throw new TurnFailure("stale");
        }
        if (inspectedDetails.size>0) {
          const sortedIds=[...inspectedDetails.keys()].sort((a,b)=>a<b?-1:a>b?1:0);
          for (const goalId of sortedIds) {
            const freshDetail=await readAuthorizedDetail(goalId);
            const normalizedDetail: ValidatedGoalDetailState=freshDetail==="not_found"
              ? Object.freeze({status:"not_found" as const,goalId})
              : freshDetail;
            if (detailProjectionDigest(normalizedDetail)!==detailProjectionDigest(inspectedDetails.get(goalId)!)) {
              throw new TurnFailure("stale");
            }
          }
          if (usedPreferences!==undefined) {
            const rechecked=await readFresh();
            if (snapshotHash(rechecked)!==initialHash) throw new TurnFailure("stale");
          }
        } else {
          const fresh=await readFresh();
          if (snapshotHash(fresh)!==initialHash) throw new TurnFailure("stale");
        }
        if (usedPreferences===undefined) {
          // Preserve exact alpha.56 callback order when no preference snapshot is active.
          if (usedTopicSnapshot!==undefined) {
            if (!isCapturedTopicLive()) throw new TurnFailure("stale");
            if (!(await checkTopic(usedTopicSnapshot.topic))) throw new TurnFailure("denied");
          }
          if (usedSelectedGoalsSource!==undefined && !isCapturedSelectionLive()) {
            throw new TurnFailure("stale");
          }
          if (inspectedDetails.size>0 || usedTopicSnapshot!==undefined) {
            const rechecked=await readFresh();
            if (snapshotHash(rechecked)!==initialHash) throw new TurnFailure("stale");
          }
          await authorize();
          if (usedTopicSnapshot!==undefined && !isCapturedTopicLive()) {
            throw new TurnFailure("stale");
          }
          if (usedSelectedGoalsSource!==undefined && !isCapturedSelectionLive()) {
            throw new TurnFailure("stale");
          }
          return;
        }
        await authorize();
        if (usedTopicSnapshot!==undefined) {
          if (!isCapturedTopicLive()) throw new TurnFailure("stale");
          if (!(await checkTopic(usedTopicSnapshot.topic))) throw new TurnFailure("denied");
        }
        await verifyPreferenceExact();
        if (usedTopicSnapshot!==undefined && !isCapturedTopicLive()) {
          throw new TurnFailure("stale");
        }
        if (usedSelectedGoalsSource!==undefined && !isCapturedSelectionLive()) {
          throw new TurnFailure("stale");
        }
        if (readJournalMonotonicNow()>=usedPreferences.expiresAt) {
          throw new TurnFailure("stale");
        }
      };
      // Narrow deterministic refusal for common assent. The provider must classify other action requests.
      if (/^(continue|approve|agree|同意|批准|继续)[。.!！]?$/i.test(text)) answer={code:"read_only",text:readOnlyText};
      for (let step=0; !answer && step<this.rounds;step++) {
        // Never hand previously read observations to the provider after revocation, topic change,
        // or snapshot/detail drift during async callbacks.
        if (reasoningObservations.length > 0) {
          await verifyReasoningFreshness();
        } else if (usedPreferences !== undefined) {
          await authorize();
          await verifyPreferenceExact();
        }
        // Never carry retained topic context into subsequent task-tool rounds, and recheck
        // live topic permission, live membership, preference exactness, and recorded liveness
        // right before provider exposure with no trailing awaited call after preference verification.
        let exposedTopic: string | undefined;
        if (step === 0 && facts.length === 0 && reasoningObservations.length === 0) {
          if (!this.preferencesEnabled) {
            // Preserve exact alpha.56 single-checkTopic retained-topic path when preferences are off.
            if (capturedTopic !== undefined && isCapturedTopicLive()) {
              const allowedNow = await checkTopic(capturedTopic.topic);
              if (allowedNow) {
                await authorize();
                if (isCapturedTopicLive()) {
                  exposedTopic = capturedTopic.topic;
                  usedTopicSnapshot = capturedTopic;
                }
              }
            }
          } else {
            let candidateTopic: ScopedConversationTopicSnapshot | undefined;
            if (capturedTopic !== undefined && isCapturedTopicLive() && (await checkTopic(capturedTopic.topic))) {
              candidateTopic = capturedTopic;
            }
            const prefAllowed = await checkPreferenceAuth();
            if (!prefAllowed) {
              preferenceStatus = "unauthorized";
            } else {
              const prefRead = await readPreferencesFresh();
              if (prefRead.status === "denied") throw new TurnFailure("denied");
              if (prefRead.status === "absent") {
                preferenceStatus = "absent";
              } else {
                if (readJournalMonotonicNow() >= prefRead.expiresAt) throw new TurnFailure("stale");
                usedPreferences = Object.freeze({
                  preferences: prefRead.preferences,
                  revision: prefRead.revision,
                  expiresAt: prefRead.expiresAt,
                });
                preferenceStatus = "applied";
              }
            }
            // Always recheck ordinary live membership after enabled initial preference callbacks
            // (including absent/unauthorized, where authorizeProviderHandoff is not called).
            await authorize();
            let ranSecondTopicCheck = false;
            if (candidateTopic !== undefined) {
              if (!isCapturedTopicLive()) {
                candidateTopic = undefined;
              } else {
                ranSecondTopicCheck = true;
                if (!(await checkTopic(candidateTopic.topic))) {
                  candidateTopic = undefined;
                }
              }
            }
            if (usedPreferences !== undefined) {
              await verifyPreferenceExact();
            } else if (ranSecondTopicCheck) {
              // When no preference snapshot was applied, retain base-style final membership check
              // after the awaited topic callback (whether the topic stayed valid or not).
              await authorize();
            }
            if (candidateTopic !== undefined && isCapturedTopicLive()) {
              exposedTopic = candidateTopic.topic;
              usedTopicSnapshot = candidateTopic;
            }
            if (usedPreferences !== undefined && readJournalMonotonicNow() >= usedPreferences.expiresAt) {
              throw new TurnFailure("stale");
            }
          }
        }
        if (step === 0 && facts.length === 0 && reasoningObservations.length === 0 && capturedSelectionSource !== undefined && !isCapturedSelectionLive()) {
          capturedSelectionSource = undefined;
          previousGroup = undefined;
        }
        const selectedGroupLiveNow =
          previousGroup !== undefined && (usedSelectedGoalsSource !== undefined || isCapturedSelectionLive());
        let reasoningBudget: ScopedReasoningBudget | undefined;
        if (this.reasoningExposeBudget) {
          const readsUsed = reasoningObservations.length;
          const remainingReads = Math.max(0, this.reasoningMaxReads - readsUsed);
          const remainingModelTurns = this.rounds - step;
          const remainingModelTurnsAfterCurrent = remainingModelTurns - 1;
          reasoningBudget = Object.freeze({
            maxReads: this.reasoningMaxReads,
            readsUsed,
            remainingReads,
            maxModelTurns: this.rounds,
            modelTurnsUsed: step,
            remainingModelTurns,
            remainingModelTurnsAfterCurrent,
            canRead: facts.length === 0 && remainingReads > 0 && remainingModelTurnsAfterCurrent > 0,
          });
        }
        const turn=Object.freeze({
          text,
          hasSelection:previous!==undefined,
          allowedTools:this.allowed,
          outcomes:Object.freeze(facts.map(f=>f.outcome)),
          ...(exposedTopic!==undefined ? {topic:exposedTopic} : {}),
          ...(usedPreferences!==undefined ? {preferences:usedPreferences.preferences} : {}),
          ...(this.reasoningEnabled ? {
            capabilities:this.reasoningCapabilities,
            observations:Object.freeze([...reasoningObservations]),
            ...(this.reasoningCapabilitySet.has("goal_facts_batch") ? {
              allowedFactKeys:this.reasoningAllowedFactKeys,
              maxBatchGoals:this.reasoningMaxBatchGoals,
            } : {}),
            ...(this.reasoningSelectedGoalsEnabled ? {
              hasSelectedGoals:selectedGroupLiveNow,
              selectedGoalCount:selectedGroupLiveNow ? previousGroup!.length : 0,
              maxSelectedGoals:this.reasoningMaxSelectedGoals,
            } : {}),
            ...(reasoningBudget !== undefined ? { reasoningBudget } : {}),
          } : {}),
          ...(selectionClarificationRequired ? {selectionClarificationRequired:true} : {}),
        });
        let handoffFailure: TurnFailure["status"] | undefined;
        const plan=await call("model_error",async()=>{
          if (usedPreferences!==undefined) {
            let nowMs: number;
            try {
              nowMs=readJournalMonotonicNow();
            } catch {
              handoffFailure="unavailable";
              return undefined;
            }
            if (
              nowMs>=usedPreferences.expiresAt ||
              (usedTopicSnapshot!==undefined && !isCapturedTopicLive()) ||
              (usedSelectedGoalsSource!==undefined && !isCapturedSelectionLive())
            ) {
              handoffFailure="stale";
              return undefined;
            }
            const detailHash=inspectedDetails.size>0 && initialHash!==undefined
              ? detailSetHash(scope,initialHash,[...inspectedDetails.values()])
              : undefined;
            const handoff: ScopedPreferenceProviderHandoff=Object.freeze({
              binding,
              preferences:usedPreferences,
              nowMs,
              ...(usedTopicSnapshot!==undefined
                ? {
                    topic:Object.freeze({
                      policyGeneration:this.topicPolicyGeneration,
                      topic:usedTopicSnapshot.topic,
                      sequence:usedTopicSnapshot.sequence,
                      expiresAt:usedTopicSnapshot.expiresAt,
                    }),
                  }
                : {}),
              ...(initialHash!==undefined ? {snapshotHash:initialHash} : {}),
              ...(detailHash!==undefined ? {detailHash} : {}),
              ...(usedSelectedGoalsSource!==undefined ? {selectedGoalsSource:usedSelectedGoalsSource} : {}),
            });
            let decision: unknown;
            try {
              decision=this.options.preferences!.authorizeProviderHandoff!(handoff);
            } catch {
              handoffFailure="authorization_error";
              return undefined;
            }
            if (decision!=="allow") {
              if (decision instanceof Promise) {
                // Contain rejections from accidentally async callbacks without awaiting
                // or invoking arbitrary non-Promise thenables.
                void decision.catch(() => undefined);
              }
              handoffFailure=decision==="denied"
                ? "denied"
                : decision==="stale"
                  ? "stale"
                  : "authorization_error";
              return undefined;
            }
          }
          return parse(await this.options.propose(turn,abort.signal),this.topicEnabled,this.reasoningEnabled);
        });
        if (handoffFailure!==undefined) throw new TurnFailure(handoffFailure);
        if (!plan) throw new TurnFailure("model_error");
        if (plan.kind==="read_only") { answer={code:"read_only",text:readOnlyText}; break; }
        if (plan.kind==="clarify") {
          if (this.topicEnabled) pendingTopicUpdate=null;
          answer={code:"clarify",text:clarifyText};
          break;
        }
        if (plan.kind==="direct") {
          if (facts.length || reasoningObservations.length) throw new TurnFailure("model_error");
          if (this.topicEnabled && plan.topic!==undefined) {
            if (plan.topic!==null) {
              if (!this.allowedTopics.has(plan.topic)) throw new TurnFailure("model_error");
              if (!(await checkTopic(plan.topic))) throw new TurnFailure("denied");
            }
            pendingTopicUpdate=plan.topic;
          }
          directBody=plan.text;
          answer={code:"direct",text:`${directNoticeText}\n${plan.text}`}; break;
        }
        if (plan.kind==="read") {
          if (!this.reasoningEnabled || facts.length || !this.reasoningCapabilitySet.has(plan.capability)) {
            throw new TurnFailure("model_error");
          }
          if (reasoningObservations.length>=this.reasoningMaxReads || step+1>=this.rounds) {
            throw new TurnFailure("budget");
          }
          await authorize();
          if (plan.capability==="selected_goals" && capturedSelectionSource!==undefined && !isCapturedSelectionLive()) {
            throw new TurnFailure("stale");
          }
          const current=await ensureInitial();
          const obsRef=`obs:${reasoningObservations.length+1}`;
          if (plan.capability==="list_goals") {
            const filter=plan.filter;
            const hasFilterFields=Boolean(filter && (
              filter.phase!==undefined ||
              filter.blocker!==undefined ||
              filter.onlyBlocked!==undefined ||
              filter.onlyPending!==undefined
            ));
            if (hasFilterFields) sawFilteredList=true;
            else sawUnfilteredList=true;
            const filtered=[...current.goals]
              .sort((a,b)=>a.id<b.id?-1:a.id>b.id?1:0)
              .filter(g=>{
                if (!filter) return true;
                if (filter.phase!==undefined && g.phase!==filter.phase) return false;
                if (filter.blocker!==undefined && g.blocker!==filter.blocker) return false;
                if (filter.onlyBlocked!==undefined && (g.blocker!=="none")!==filter.onlyBlocked) return false;
                if (filter.onlyPending!==undefined && (g.phase==="waiting_input" || g.phase==="waiting_approval")!==filter.onlyPending) return false;
                return true;
              });
            const refs=new Set<string>();
            const items: ScopedReasoningGoalSummary[]=filtered.map(g=>{
              const goalRef=refByGoalId.get(g.id)!;
              observedGoalRefs.add(goalRef);
              refs.add(goalRef);
              return Object.freeze({goalRef,title:g.title,phase:g.phase,blocker:g.blocker});
            });
            obsGoalRefs.set(obsRef,refs);
            obsPhaseGoals.set(obsRef,new Set(refs));
            obsBlockerGoals.set(obsRef,new Set(refs));
            if (items.length===0) sawEmptyCollection=true;
            reasoningObservations.push(Object.freeze({
              ref:obsRef,
              capability:"list_goals",
              snapshotRef:initialSnapRef!,
              complete:current.complete,
              totalVisible:current.goals.length,
              ...(filter ? {filter} : {}),
              items:Object.freeze(items),
            }));
            continue;
          }
          if (plan.capability==="selected_goals") {
            if (previousGroup===undefined) {
              sawMissingOrAmbiguous=true;
              obsGoalRefs.set(obsRef,new Set());
              reasoningObservations.push(Object.freeze({
                ref:obsRef,
                capability:"selected_goals",
                snapshotRef:initialSnapRef!,
                complete:current.complete,
                outcome:"not_found",
              }));
              continue;
            }
            if (!isCapturedSelectionLive()) {
              throw new TurnFailure("stale");
            }
            usedSelectedGoalsSource ??= capturedSelectionSource;
            const byHash=new Map(current.goals.map(g=>[digest([scope,g.id]),g]));
            const matched=previousGroup.map(h=>byHash.get(h));
            if (matched.some(g=>g===undefined)) {
              sawMissingOrAmbiguous=true;
              obsGoalRefs.set(obsRef,new Set());
              reasoningObservations.push(Object.freeze({
                ref:obsRef,
                capability:"selected_goals",
                snapshotRef:initialSnapRef!,
                complete:current.complete,
                outcome:"not_found",
              }));
              continue;
            }
            // A successful read exposes the mapping. Absent or suppressed positions
            // leave the evidence-only dependency and its legacy hash unchanged.
            if (slots && usedSelectedGoalsSource) {
              usedSelectedGoalsSource = Object.freeze({
                ...usedSelectedGoalsSource,
                suggestionHash: selectedSuggestionHash(usedSelectedGoalsSource.groupHash, slots),
              });
              if (!isCapturedSelectionLive()) throw new TurnFailure("stale");
            }
            sawFilteredList=true;
            const refs=new Set<string>();
            const items: ScopedReasoningGoalSummary[]=matched.map(g=>{
              const goal=g!;
              const goalRef=refByGoalId.get(goal.id)!;
              observedGoalRefs.add(goalRef);
              refs.add(goalRef);
              return Object.freeze({goalRef,title:goal.title,phase:goal.phase,blocker:goal.blocker});
            });
            obsGoalRefs.set(obsRef,refs);
            obsPhaseGoals.set(obsRef,new Set(refs));
            obsBlockerGoals.set(obsRef,new Set(refs));
            reasoningObservations.push(Object.freeze({
              ref:obsRef,
              capability:"selected_goals",
              snapshotRef:initialSnapRef!,
              complete:current.complete,
              outcome:"found",
              items:Object.freeze(items),
              ...(this.suggestionBindings && slots ? {
                suggestionGoalRefs: Object.freeze(slots.map(i => i === null ? null : items[i].goalRef)),
              } : {}),
            }));
            continue;
          }
          if (plan.capability==="goal_facts_batch") {
            if (!plan.keys.every(k=>this.reasoningAllowedFactKeySet.has(k))) {
              throw new TurnFailure("model_error");
            }
            if (plan.goalRefs.length>this.reasoningMaxBatchGoals) {
              throw new TurnFailure("budget");
            }
            const resolvedGoals: Array<{goalRef:string; goal:ConversationGoal}>=[];
            for (const ref of plan.goalRefs) {
              if (!observedGoalRefs.has(ref)) throw new TurnFailure("stale");
              const g=goalByRef.get(ref);
              if (!g) throw new TurnFailure("stale");
              resolvedGoals.push({goalRef:ref,goal:g});
            }
            const requestedKeys=Object.freeze([...plan.keys].sort((a,b)=>a<b?-1:a>b?1:0));
            const requestedKeySet=new Set(requestedKeys);
            sawBatchFactRead=true;
            for (const k of requestedKeys) allBatchRequestedKeys.add(k);
            const refs=new Set<string>();
            const detailRefs=new Set<string>();
            const projMap=new Map<string, Set<string>>();
            const items: ScopedReasoningBatchFactItem[]=[];
            for (const {goalRef,goal:g} of resolvedGoals) {
              const detail=await readAuthorizedDetail(g.id);
              let keySet=batchInspectedKeysByGoalId.get(g.id);
              if (!keySet) {
                keySet=new Set<string>();
                batchInspectedKeysByGoalId.set(g.id,keySet);
              }
              for (const k of requestedKeys) keySet.add(k);
              if (detail==="not_found" || detail.status==="not_found") {
                const notFoundState: ValidatedGoalDetailState=Object.freeze({status:"not_found" as const,goalId:g.id});
                const existing=inspectedDetails.get(g.id);
                if (existing && detailProjectionDigest(existing)!==detailProjectionDigest(notFoundState)) {
                  throw new TurnFailure("stale");
                }
                inspectedDetails.set(g.id,notFoundState);
                sawMissingOrAmbiguous=true;
                items.push(Object.freeze({goalRef,outcome:"not_found" as const}));
                continue;
              }
              const existing=inspectedDetails.get(g.id);
              if (existing && detailProjectionDigest(existing)!==detailProjectionDigest(detail)) {
                throw new TurnFailure("stale");
              }
              inspectedDetails.set(g.id,detail);
              const projectedFacts=Object.freeze(detail.facts.filter(f=>requestedKeySet.has(f.key)));
              const missingKeys=Object.freeze(requestedKeys.filter(k=>!projectedFacts.some(f=>f.key===k)));
              refs.add(goalRef);
              detailRefs.add(goalRef);
              projMap.set(goalRef,new Set(requestedKeys));
              items.push(Object.freeze({
                goalRef,
                outcome:"found" as const,
                detailComplete:detail.complete,
                facts:projectedFacts,
                missingKeys,
              }));
            }
            const coveredCount=items.filter(i=>i.outcome==="found" && i.detailComplete && i.missingKeys.length===0).length;
            const batchComplete=current.complete && coveredCount===current.goals.length;
            obsGoalRefs.set(obsRef,refs);
            obsDetailGoals.set(obsRef,detailRefs);
            obsDetailProjectedKeys.set(obsRef,projMap);
            reasoningObservations.push(Object.freeze({
              ref:obsRef,
              capability:"goal_facts_batch",
              snapshotRef:initialSnapRef!,
              complete:current.complete,
              totalVisible:current.goals.length,
              requestedKeys,
              requestedCount:items.length,
              coveredCount,
              batchComplete,
              items:Object.freeze(items),
            }));
            continue;
          }
          const target=plan.target;
          let matches: ConversationGoal[];
          if ("ref" in target) {
            if (!observedGoalRefs.has(target.ref)) throw new TurnFailure("stale");
            const g=goalByRef.get(target.ref);
            if (!g) throw new TurnFailure("stale");
            matches=[g];
          } else if ("title" in target) {
            matches=current.goals.filter(g=>normalize(g.title)===normalize(target.title));
          } else {
            matches=current.goals.filter(g=>previous!==undefined && digest([scope,g.id])===previous);
          }
          if (matches.length!==1) {
            sawMissingOrAmbiguous=true;
            obsGoalRefs.set(obsRef,new Set());
            reasoningObservations.push(Object.freeze({
              ref:obsRef,
              capability:plan.capability,
              snapshotRef:initialSnapRef!,
              complete:current.complete,
              outcome:matches.length>1 ? "ambiguous" : "not_found",
            }));
            continue;
          }
          const g=matches[0];
          const goalRef=refByGoalId.get(g.id)!;
          if (plan.capability==="goal_detail") {
            if (usedSelectedGoalsSource!==undefined && !isCapturedSelectionLive()) throw new TurnFailure("stale");
            const detail=await readDetailFresh(g.id);
            if (detail===null) throw new TurnFailure("denied");
            if (detail==="not_found" || detail.status==="not_found") {
              if ("ref" in target) throw new TurnFailure("stale");
              const notFoundState: ValidatedGoalDetailState=Object.freeze({status:"not_found" as const,goalId:g.id});
              const existing=inspectedDetails.get(g.id);
              if (existing && detailProjectionDigest(existing)!==detailProjectionDigest(notFoundState)) {
                throw new TurnFailure("stale");
              }
              inspectedDetails.set(g.id,notFoundState);
              sawMissingOrAmbiguous=true;
              obsGoalRefs.set(obsRef,new Set());
              reasoningObservations.push(Object.freeze({
                ref:obsRef,
                capability:"goal_detail",
                snapshotRef:initialSnapRef!,
                complete:current.complete,
                outcome:"not_found",
              }));
              continue;
            }
            const existing=inspectedDetails.get(g.id);
            if (existing && detailProjectionDigest(existing)!==detailProjectionDigest(detail)) {
              throw new TurnFailure("stale");
            }
            inspectedDetails.set(g.id,detail);
            observedGoalRefs.add(goalRef);
            obsGoalRefs.set(obsRef,new Set([goalRef]));
            obsPhaseGoals.set(obsRef,new Set([goalRef]));
            obsBlockerGoals.set(obsRef,new Set([goalRef]));
            obsDetailGoals.set(obsRef,new Set([goalRef]));
            obsDetailFullGoals.set(obsRef,new Set([goalRef]));
            reasoningObservations.push(Object.freeze({
              ref:obsRef,
              capability:"goal_detail",
              snapshotRef:initialSnapRef!,
              complete:current.complete,
              detailComplete:detail.complete,
              outcome:"found",
              goal:Object.freeze({goalRef,title:g.title,phase:g.phase,blocker:g.blocker}),
              facts:detail.facts,
            }));
            continue;
          }
          observedGoalRefs.add(goalRef);
          obsGoalRefs.set(obsRef,new Set([goalRef]));
          if (plan.capability==="goal_status") {
            obsPhaseGoals.set(obsRef,new Set([goalRef]));
            reasoningObservations.push(Object.freeze({
              ref:obsRef,
              capability:"goal_status",
              snapshotRef:initialSnapRef!,
              complete:current.complete,
              outcome:"found",
              goal:Object.freeze({goalRef,title:g.title,phase:g.phase}),
            }));
          } else if (plan.capability==="goal_blocker") {
            obsBlockerGoals.set(obsRef,new Set([goalRef]));
            reasoningObservations.push(Object.freeze({
              ref:obsRef,
              capability:"goal_blocker",
              snapshotRef:initialSnapRef!,
              complete:current.complete,
              outcome:"found",
              goal:Object.freeze({goalRef,title:g.title,blocker:g.blocker}),
            }));
          } else {
            obsPhaseGoals.set(obsRef,new Set([goalRef]));
            obsBlockerGoals.set(obsRef,new Set([goalRef]));
            reasoningObservations.push(Object.freeze({
              ref:obsRef,
              capability:"goal_risk",
              snapshotRef:initialSnapRef!,
              complete:current.complete,
              outcome:"found",
              goal:Object.freeze({goalRef,title:g.title,phase:g.phase,blocker:g.blocker}),
            }));
          }
          continue;
        }
        if (plan.kind==="synthesize") {
          if (!this.reasoningEnabled || facts.length || !reasoningObservations.length || !initial) {
            throw new TurnFailure("model_error");
          }
          if (
            plan.evidence.length===0 &&
            !sawEmptyCollection &&
            !sawBatchFactRead &&
            plan.needsClarification!==true &&
            !reasoningObservations.every(o=>o.capability!=="list_goals" && o.capability!=="goal_facts_batch" && o.outcome!=="found")
          ) {
            throw new TurnFailure("model_error");
          }
          const evidenceItems: ScopedSynthesisEvidence[]=[];
          const evidenceRefSet=new Set<string>();
          const ids: string[]=[];
          for (const refEntry of plan.evidence) {
            if (!observedGoalRefs.has(refEntry.goalRef)) throw new TurnFailure("stale");
            const g=goalByRef.get(refEntry.goalRef);
            if (!g) throw new TurnFailure("stale");
            for (const obsRef of refEntry.observationRefs) {
              const allowedRefs=obsGoalRefs.get(obsRef);
              if (!allowedRefs) throw new TurnFailure("stale");
              if (!allowedRefs.has(refEntry.goalRef)) throw new TurnFailure("model_error");
            }
            const hasPhaseObs=refEntry.observationRefs.some(r=>obsPhaseGoals.get(r)?.has(refEntry.goalRef)===true);
            const hasBlockerObs=refEntry.observationRefs.some(r=>obsBlockerGoals.get(r)?.has(refEntry.goalRef)===true);
            const hasDetailObs=refEntry.observationRefs.some(r=>obsDetailGoals.get(r)?.has(refEntry.goalRef)===true);
            if (!hasPhaseObs && !hasBlockerObs) throw new TurnFailure("model_error");
            if (refEntry.classification!==undefined &&
                !matchesSynthesisClassification(
                  refEntry.classification,
                  hasPhaseObs ? g.phase : undefined,
                  hasBlockerObs ? g.blocker : undefined,
                  hasDetailObs,
                )) {
              throw new TurnFailure("model_error");
            }
            const rawDetail=hasDetailObs ? inspectedDetails.get(g.id) : undefined;
            const visibleDetail=rawDetail && rawDetail.status==="visible" ? rawDetail : undefined;
            let detailFacts: readonly ScopedGoalDetailFact[] | undefined;
            if (visibleDetail!==undefined) {
              const hasFullDetailObs=refEntry.observationRefs.some(r=>obsDetailFullGoals.get(r)?.has(refEntry.goalRef)===true);
              if (hasFullDetailObs) {
                detailFacts=visibleDetail.facts;
              } else {
                const allowedProjectedKeys=new Set<string>();
                for (const r of refEntry.observationRefs) {
                  const ks=obsDetailProjectedKeys.get(r)?.get(refEntry.goalRef);
                  if (ks) for (const k of ks) allowedProjectedKeys.add(k);
                }
                detailFacts=Object.freeze(visibleDetail.facts.filter(f=>allowedProjectedKeys.has(f.key)));
              }
            }
            evidenceRefSet.add(refEntry.goalRef);
            ids.push(g.id);
            evidenceItems.push(Object.freeze({
              goalRef:refEntry.goalRef,
              title:g.title,
              ...(hasPhaseObs ? {phase:g.phase} : {}),
              ...(hasBlockerObs ? {blocker:g.blocker} : {}),
              observationRefs:Object.freeze([...refEntry.observationRefs]),
              ...(refEntry.classification!==undefined ? {classification:refEntry.classification} : {}),
              ...(visibleDetail!==undefined ? {detailComplete:visibleDetail.complete,detailFacts:detailFacts!} : {}),
            }));
          }
          const suggestions: ScopedSynthesisSuggestion[]=[];
          for (const s of plan.suggestions ?? []) {
            if (s.goalRef!==undefined) {
              if (!observedGoalRefs.has(s.goalRef)) throw new TurnFailure("stale");
              if (!evidenceRefSet.has(s.goalRef)) throw new TurnFailure("model_error");
            }
            suggestions.push(Object.freeze(s.goalRef!==undefined ? {goalRef:s.goalRef,text:s.text} : {text:s.text}));
          }
          const inspectedList=[...inspectedDetails.values()];
          const detailHash=inspectedList.length>0 ? detailSetHash(scope,initialHash!,inspectedList) : undefined;
          const allDetailsVisibleAndComplete=inspectedList.every(d=>d.status==="visible" && d.complete);
          let factCoverage: ScopedSynthesisFactCoverage | undefined;
          if (sawBatchFactRead && allBatchRequestedKeys.size>0) {
            const keys=Object.freeze([...allBatchRequestedKeys].sort((a,b)=>a<b?-1:a>b?1:0));
            const coverageGoals: ScopedSynthesisFactCoverageGoal[]=[];
            let completeGoals=0;
            for (const g of initial.goals) {
              const seenKeys=batchInspectedKeysByGoalId.get(g.id);
              if (!seenKeys || !keys.every(k=>seenKeys.has(k))) continue;
              const goalRef=refByGoalId.get(g.id)!;
              const d=inspectedDetails.get(g.id);
              if (!d || d.status==="not_found") {
                coverageGoals.push(Object.freeze({goalRef,outcome:"not_found" as const}));
              } else if (!d.complete) {
                coverageGoals.push(Object.freeze({goalRef,outcome:"partial_detail" as const}));
              } else {
                const missingKeys=Object.freeze(keys.filter(k=>!d.facts.some(f=>f.key===k)));
                if (missingKeys.length>0) {
                  coverageGoals.push(Object.freeze({goalRef,outcome:"missing_keys" as const,missingKeys}));
                } else {
                  coverageGoals.push(Object.freeze({goalRef,outcome:"complete" as const}));
                  completeGoals++;
                }
              }
            }
            coverageGoals.sort((a,b)=>a.goalRef<b.goalRef?-1:a.goalRef>b.goalRef?1:0);
            factCoverage=Object.freeze({
              keys,
              inspectedGoals:coverageGoals.length,
              completeGoals,
              totalVisible:initial.goals.length,
              complete:initial.complete && completeGoals===initial.goals.length,
              goals:Object.freeze(coverageGoals),
            });
          }
          const coverage: ScopedSynthesisCoverage=
            (!initial.complete || !allDetailsVisibleAndComplete || (factCoverage!==undefined && !factCoverage.complete) || sawMissingOrAmbiguous || evidenceItems.length!==initial.goals.length)
              ? "partial"
              : (sawFilteredList && !sawUnfilteredList)
                ? "filtered"
                : "full";
          const complete=coverage==="full" && initial.complete && allDetailsVisibleAndComplete && (factCoverage===undefined || factCoverage.complete);
          synthesisGoalIds=ids;
          synthesisView=Object.freeze({
            complete,
            scopeComplete:initial.complete,
            coverage,
            snapshotHash:initialHash!,
            ...(detailHash!==undefined ? {detailHash} : {}),
            ...(factCoverage!==undefined ? {factCoverage} : {}),
            ...(usedTopicSnapshot!==undefined
              ? {
                  topicDependency:Object.freeze({
                    policyGeneration:this.topicPolicyGeneration,
                    topic:usedTopicSnapshot.topic,
                    sequence:usedTopicSnapshot.sequence,
                    expiresAt:usedTopicSnapshot.expiresAt,
                  }),
                }
              : {}),
            ...(usedSelectedGoalsSource!==undefined
              ? {
                  selectedGoalsDependency:usedSelectedGoalsSource,
                }
              : {}),
            ...(usedPreferences!==undefined
              ? {
                  preferenceDependency:usedPreferences,
                }
              : {}),
            evidence:Object.freeze(evidenceItems),
            suggestions:Object.freeze(suggestions),
            ...(suggestions.length>0 ? {suggestionsNotice:SUGGESTION_NOTICE_CODE} : {}),
            needsClarification:plan.needsClarification===true,
          });
          answer={code:"synthesis",text:renderSynthesisText(synthesisView)};
          break;
        }
        if (plan.kind==="finish") {
          if (!facts.length || !initial || reasoningObservations.length) throw new TurnFailure("model_error");
          answer={code:"facts",text:facts.map(f=>render(f,initial!.complete)).join("\n")+"\nThis run did not change any goal."};
          break;
        }
        if (reasoningObservations.length || !this.allowed.includes(plan.name)) throw new TurnFailure("model_error");
        // Leave a model turn for explicit finish. Never execute a tool past the configured budget.
        if (step+1>=this.rounds) throw new TurnFailure("budget");
        await authorize();
        await ensureInitial();
        const target=plan.target;
        const matches=initial!.goals.filter(g=>"title" in target ? normalize(g.title)===normalize(target.title) :
          previous!==undefined && digest([scope,g.id])===previous);
        facts.push({outcome:matches.length===1?"found":matches.length?"ambiguous":"not_found",goal:matches.length===1?matches[0]:undefined,name:plan.name});
      }
      if (!answer) throw new TurnFailure("budget");
      if (transport.ready && await call("unavailable",()=>transport.ready!(binding,abort.signal))!==true) return {status:"unavailable"};
      await authorize();
      let proof: ScopedDisclosure={kind:"membership",bindingHash};
      let factView: ScopedFactView | undefined;
      let directView: ScopedDirectView | undefined;
      const preferenceFieldsFor = (
        proofKind: ScopedDisclosure["kind"],
        anchors: readonly string[],
      ) =>
        usedPreferences !== undefined
          ? {
              preferenceSource: usedPreferences,
              preferenceHash: preferenceDisclosureHash(proofKind, bindingHash, usedPreferences, anchors),
            }
          : {};
      if (initial) {
        const hash=initialHash ?? snapshotHash(initial);
        if (reasoningObservations.length>0 || inspectedDetails.size>0) {
          await verifyReasoningFreshness();
        } else {
          if (usedPreferences!==undefined) {
            await verifyPreferenceExact();
          }
          const fresh=await readFresh();
          if (snapshotHash(fresh)!==hash) return {status:"stale"};
          if (usedPreferences!==undefined) {
            await authorize();
            await verifyPreferenceExact();
          }
        }
        proof=Object.freeze({
          kind:"snapshot",
          bindingHash,
          snapshotHash:hash,
          ...preferenceFieldsFor("snapshot", [hash]),
        });
        if (this.exposeFacts && answer.code==="facts") {
          const observations: ScopedFactObservation[]=facts.map(f=>f.outcome==="found" && f.goal ?
            Object.freeze({
              tool:f.name,
              outcome:"found" as const,
              complete:initial!.complete,
              goal:Object.freeze({title:f.goal.title,phase:f.goal.phase,blocker:f.goal.blocker}),
            }) :
            Object.freeze({
              tool:f.name,
              outcome:f.outcome==="ambiguous" ? "ambiguous" as const : "not_found" as const,
              complete:initial!.complete,
            }));
          factView=Object.freeze({
            complete:initial.complete,
            snapshotHash:hash,
            observations:Object.freeze(observations),
          });
          const fHash=factViewHash(bindingHash,factView,usedPreferences);
          proof=Object.freeze({
            kind:"snapshot_facts",
            bindingHash,
            snapshotHash:hash,
            factsHash:fHash,
            ...preferenceFieldsFor("snapshot_facts", [hash, fHash]),
          });
        } else if (answer.code==="synthesis" && synthesisView) {
          const synHash=synthesisViewHash(bindingHash,synthesisView);
          const topicFields=usedTopicSnapshot!==undefined
            ? {
                topicPolicyGeneration:this.topicPolicyGeneration,
                topicSource:Object.freeze({
                  topic:usedTopicSnapshot.topic,
                  sequence:usedTopicSnapshot.sequence,
                  expiresAt:usedTopicSnapshot.expiresAt,
                }),
              }
            : {};
          const selectedGoalsFields=usedSelectedGoalsSource!==undefined
            ? { selectedGoalsSource:usedSelectedGoalsSource }
            : {};
          if (inspectedDetails.size>0) {
            const detailGoalRefs=Object.freeze(
              [...inspectedDetails.keys()].map(gid=>refByGoalId.get(gid)!).sort((a,b)=>a<b?-1:a>b?1:0),
            );
            const dHash=detailSetHash(scope,hash,[...inspectedDetails.values()]);
            proof=Object.freeze({
              kind:"snapshot_synthesis",
              bindingHash,
              snapshotHash:hash,
              synthesisHash:synHash,
              detailGoalRefs,
              detailHash:dHash,
              ...topicFields,
              ...selectedGoalsFields,
              ...preferenceFieldsFor("snapshot_synthesis", [hash, synHash, dHash]),
            });
          } else {
            proof=Object.freeze({
              kind:"snapshot_synthesis",
              bindingHash,
              snapshotHash:hash,
              synthesisHash:synHash,
              ...topicFields,
              ...selectedGoalsFields,
              ...preferenceFieldsFor("snapshot_synthesis", [hash, synHash, ""]),
            });
          }
        }
      } else if (answer.code==="direct") {
        let directHash: string | undefined;
        if (this.exposeDirect) {
          if (directBody===undefined) throw new TurnFailure("unavailable");
          directView=Object.freeze({notice:DIRECT_NOTICE_CODE,body:directBody});
          directHash=directViewHash(bindingHash,directView,usedPreferences);
        }
        if (this.topicEnabled) {
          if (usedTopicSnapshot!==undefined && !isCapturedTopicLive()) return {status:"stale"};
          const requiredTopics=[...new Set([
            ...(usedTopicSnapshot!==undefined ? [usedTopicSnapshot.topic] : []),
            ...(typeof pendingTopicUpdate==="string" ? [pendingTopicUpdate] : []),
          ])].sort((a,b)=>a<b?-1:a>b?1:0);
          if (requiredTopics.length>0) {
            for (const topicId of requiredTopics) {
              if (!(await checkTopic(topicId))) return {status:"denied"};
            }
            await authorize();
            if (usedTopicSnapshot!==undefined && !isCapturedTopicLive()) return {status:"stale"};
            if (usedPreferences!==undefined) {
              await verifyPreferenceExact();
              if (usedTopicSnapshot!==undefined && !isCapturedTopicLive()) return {status:"stale"};
            }
            const topicSourceProof=usedTopicSnapshot!==undefined
              ? Object.freeze({
                  topic:usedTopicSnapshot.topic,
                  sequence:usedTopicSnapshot.sequence,
                  expiresAt:usedTopicSnapshot.expiresAt,
                })
              : undefined;
            proof=Object.freeze({
              kind:"membership_topic",
              bindingHash,
              topics:Object.freeze(requiredTopics),
              policyGeneration:this.topicPolicyGeneration,
              ...(topicSourceProof!==undefined ? {source:topicSourceProof} : {}),
              ...(directHash!==undefined ? {directHash} : {}),
              ...preferenceFieldsFor("membership_topic", [
                String(this.topicPolicyGeneration),
                JSON.stringify(requiredTopics),
                topicSourceProof ? JSON.stringify([topicSourceProof.topic, topicSourceProof.sequence, topicSourceProof.expiresAt]) : "",
                directHash ?? "",
              ]),
            });
          }
        }
        if (proof.kind==="membership") {
          if (usedPreferences!==undefined) {
            await verifyPreferenceExact();
          }
          if (directHash!==undefined || usedPreferences!==undefined) {
            proof=Object.freeze({
              kind:"membership",
              bindingHash,
              ...(directHash!==undefined ? {directHash} : {}),
              ...preferenceFieldsFor("membership", [directHash ?? ""]),
            });
          }
        }
      } else if (usedPreferences!==undefined) {
        await verifyPreferenceExact();
        proof=Object.freeze({
          kind:"membership",
          bindingHash,
          ...preferenceFieldsFor("membership", [""]),
        });
      }
      // Preserve exact alpha.56 trailing membership check when no preference snapshot is active.
      if (initial && usedPreferences===undefined) await authorize();
      if (usedSelectedGoalsSource!==undefined && !isCapturedSelectionLive()) return {status:"stale"};
      if (usedPreferences!==undefined && readJournalMonotonicNow()>=usedPreferences.expiresAt) return {status:"stale"};
      const reply=Object.freeze({
        id:key,
        ...answer,
        ...(factView ? {facts:factView} : {}),
        ...(directView ? {direct:directView} : {}),
        ...(synthesisView ? {synthesis:synthesisView} : {}),
        ...(usedPreferences!==undefined ? {preferenceDependency:usedPreferences} : {}),
      });
      const isMultiGroup = answer.code === "synthesis" && this.reasoningSelectedGoalsEnabled &&
        synthesisView?.needsClarification === false && synthesisGoalIds.length >= 2 &&
        synthesisGoalIds.length <= this.reasoningMaxSelectedGoals;
      let confirmedSlots: readonly (number | null)[] | undefined;
      try {
        const view = synthesisView;
        const disclosure = Object.freeze(proof);
        if (this.suggestionBindings && isMultiGroup && view && view.suggestions.length > 0 && transport.sendWithSuggestions) {
          // Only a returned receipt can commit slots. A factory call before or after
          // resolving a boolean ACK has no effect, even in an earlier promise reaction.
          const receipts = new WeakMap<ScopedSuggestionReceipt, typeof confirmedSlots>();
          const deliveredWithSuggestions = (shown: readonly (ScopedSynthesisSuggestion | null)[]) => {
            const receipt = Object.freeze({ [suggestionReceipt]: true as const });
            receipts.set(receipt, presentedSlots(view, shown));
            return receipt;
          };
          const result = await call("uncertain", () =>
            transport.sendWithSuggestions!(binding, reply, abort.signal, disclosure, deliveredWithSuggestions));
          if (result !== true) {
            if (!result || !receipts.has(result)) return {status:"uncertain"};
            confirmedSlots = receipts.get(result);
          }
        } else if (await call("uncertain", () => transport.send(binding, reply, abort.signal, disclosure)) !== true) {
          return {status:"uncertain"};
        }
      } catch {return {status:"uncertain"};}
      if (answer.code==="facts" || answer.code==="synthesis" || answer.code==="clarify") {
        const goals=answer.code==="synthesis" ? synthesisGoalIds : [...new Set(facts.map(f=>f.goal?.id))];
        const canSelect=answer.code==="facts" || (answer.code==="synthesis" && synthesisView?.needsClarification!==true);
        // Only a confirmed, unambiguous single-goal reply selects for { selected: true }.
        // When "selected_goals" is enabled, a confirmed multi-goal synthesis (2..maxSelectedGoals,
        // needsClarification !== true) stores its ordered hashes separately in
        // `conversation_selected_groups` while keeping legacy `conversation_replies.ids` at `'[]'`.
        // Oversized sets, needsClarification, empty replies, and any confirmed clarification clear.
        // General explanations and plain refusals preserve the previous selection/group.
        if (isMultiGroup) {
          try {
            const hashes = synthesisGoalIds.map(gid => digest([scope, gid]));
            if (confirmedSlots || usedSelectedGoalsSource?.suggestionHash !== undefined) {
              this.options.journal.rememberSelectedGoals!(scope, claim.sequence, hashes,
                { slots: confirmedSlots, source: usedSelectedGoalsSource });
            } else this.options.journal.rememberSelectedGoals!(scope, claim.sequence, hashes);
          } catch {/* delivery already definitive */}
        } else {
          const confirmed=canSelect && goals.length===1 && goals[0]!==undefined
            ? [digest([scope,goals[0]])]
            : [];
          try { this.options.journal.remember(scope,claim.sequence,confirmed); } catch {/* delivery already definitive */}
        }
      } else if (typeof this.options.journal.resolveClaim==="function") {
        // Mark confirmed direct/read_only replies resolved without touching confirmed selections.
        try { this.options.journal.resolveClaim(scope,claim.sequence); } catch {/* delivery already definitive */}
      }
      if (this.topicEnabled && pendingTopicUpdate!==undefined) {
        // Promote or clear non-goal topic only after definitive delivery and live membership + topic recheck.
        if (pendingTopicUpdate===null) {
          try { this.options.journal.rememberTopic!(scope,claim.sequence,null,this.topicTtlMs,this.topicPolicyGeneration); } catch {/* delivery already definitive */}
        } else {
          let stillAuthorized=false;
          let stillAllowed=false;
          try {
            stillAuthorized=(await call("authorization_error",()=>this.options.authorize(binding,abort.signal)))===true;
            if (stillAuthorized) stillAllowed=await checkTopic(pendingTopicUpdate);
            if (stillAllowed) stillAuthorized=(await call("authorization_error",()=>this.options.authorize(binding,abort.signal)))===true;
          } catch {
            stillAuthorized=false;
            stillAllowed=false;
          }
          if (stillAuthorized && stillAllowed) {
            try { this.options.journal.rememberTopic!(scope,claim.sequence,pendingTopicUpdate,this.topicTtlMs,this.topicPolicyGeneration); } catch {/* delivery already definitive */}
          }
        }
      } else if (
        (this.explicitTopicOptOut || staleGenerationTopicPresent) &&
        typeof this.options.journal.rememberTopic==="function"
      ) {
        // Write a clear tombstone on explicit opt-out or when superseding a stale generation so
        // re-enabling or delayed older acks cannot silently revive old topics.
        try { this.options.journal.rememberTopic(scope,claim.sequence,null,this.topicTtlMs,this.topicPolicyGeneration); } catch {/* delivery already definitive */}
      }
      return {
        status:"delivered",
        replyId:key,
        code:answer.code,
        ...(preferenceStatus!==undefined ? {preferenceStatus} : {}),
      };
    } catch(error) {
      return {status:error instanceof TurnFailure?error.status:"unavailable"};
    } finally {this.active--;abort.abort();}
  }
}
