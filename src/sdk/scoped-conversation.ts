import { conversationDigest as digest, conversationScopeKey } from "./conversation-reference.js";
import { conversationMaxGoals, type ConversationBinding, type ConversationGoal,
  type ConversationJournal, type ConversationScope } from "./conversation.js";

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
  readonly topic?: ScopedConversationTopicSnapshot;
} | Exclude<ReturnType<ConversationJournal["claim"]>, {status:"claimed"}>;

export interface ScopedConversationJournal extends Pick<ConversationJournal, "remember"> {
  /** Atomically claim the message and snapshot its latest prior confirmed selection
   * (and fenced opaque topic when `options?.trackTopic === true`). An explicit empty selection
   * must not fall back to older context. */
  claimWithSelection(
    scope: string,
    key: string,
    fingerprint: string,
    options?: { readonly trackTopic?: boolean },
  ): ScopedConversationClaim;
  /** Required when `topicRetention.enabled === true`: validate that a previously captured topic
   * snapshot still matches the exact confirmed topic state under the persisted monotonic clock. */
  isTopicSnapshotLive?(
    scope: string,
    captured: ScopedConversationTopicSnapshot,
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
}
export type ScopedModelProposal =
  { readonly kind: "direct"; readonly text: string; readonly topic?: string | null } |
  { readonly kind: "tool"; readonly name: ScopedReadTool; readonly target: { readonly title: string } | { readonly selected: true } } |
  { readonly kind: "finish" } | { readonly kind: "read_only" } | { readonly kind: "clarify" };

export type ScopedConversationReplyCode = "direct" | "facts" | "read_only" | "clarify";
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
  | { readonly kind: "membership"; readonly bindingHash: string; readonly directHash?: string }
  | {
      readonly kind: "membership_topic";
      readonly bindingHash: string;
      readonly topics: readonly string[];
      readonly policyGeneration: number;
      readonly source?: ScopedTopicSourceProof;
      readonly directHash?: string;
    }
  | { readonly kind: "snapshot"; readonly bindingHash: string; readonly snapshotHash: string }
  | { readonly kind: "snapshot_facts"; readonly bindingHash: string; readonly snapshotHash: string; readonly factsHash: string };
export type ScopedConversationResult =
  { status: "delivered"; replyId: string; code: ScopedConversationReplyCode } |
  { status: "unauthenticated" | "invalid" | "duplicate" | "conflict" | "budget" | "denied" |
    "authorization_error" | "model_error" | "tool_error" | "stale" | "timeout" | "unavailable" | "uncertain" };

export interface ScopedConversationTransport {
  ready?(binding: ConversationBinding, signal: AbortSignal): boolean | Promise<boolean>;
  /** Return true only after definitive delivery. For delayed/asynchronous egress, atomically
   * recheck membership and disclosure against the current scope using matchesScopedDisclosure,
   * or decline. Do not retain/retry a stale or uncertain payload. */
  send(binding: ConversationBinding, reply: ScopedConversationReply, signal: AbortSignal,
    disclosure: ScopedDisclosure): boolean | Promise<boolean>;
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
  /** Opt-in bounded topic continuity across confirmed non-goal direct replies. Disabled by default. */
  readonly topicRetention?: ScopedTopicRetentionOptions;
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
function factViewHash(bindingHash: string, view: ScopedFactView): string {
  return digest([
    "axon.scoped-conversation.facts.v1",
    bindingHash,
    view.snapshotHash,
    String(view.complete),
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
function directViewHash(bindingHash: string, view: ScopedDirectView): string {
  return digest(["axon.scoped-conversation.direct.v1", bindingHash, view.notice, view.body]);
}
/** Pure validator for the trusted adapter's atomic delivery check. For direct replies supply
 * live membership only; for `membership_topic` replies pass `topicCheck` as the 6th argument
 * (fail-closed if omitted or if `facts` is supplied); when `directHash` is present on a
 * `membership` or `membership_topic` proof, pass the exact `reply.direct` view as the 7th
 * argument (fail-closed if omitted, tampered, or supplied on a proof without `directHash`);
 * for task replies supply the current authorized bounded snapshot; for `snapshot_facts` proofs
 * also pass the exact `reply.facts` view as the 5th argument. Any new/removed/changed visible
 * card, completeness change, tampered/reordered/stripped observation, tampered/stripped direct
 * notice/body, or revoked/expired/replaced topic invalidates the proof. */
export function matchesScopedDisclosure(proof: ScopedDisclosure, binding: ConversationBinding,
  authorized: boolean, scope?: ConversationScope, facts?: ScopedFactView,
  topicCheck?: ScopedTopicDisclosureCheck, direct?: ScopedDirectView): boolean {
  try {
    if (authorized !== true || !isPlainObject(proof) || !id(binding.actorId) || !id(binding.conversationId) ||
        proof.bindingHash !== conversationScopeKey(binding)) return false;
    if (proof.kind === "membership") {
      if (facts !== undefined) return false;
      const hasDirect = Object.hasOwn(proof, "directHash");
      if (hasDirect) {
        if (!exact(proof, ["kind", "bindingHash", "directHash"])) return false;
        if (typeof proof.directHash !== "string" || !HEX64.test(proof.directHash)) return false;
        return direct !== undefined && validateDirectView(direct) && directViewHash(proof.bindingHash, direct) === proof.directHash;
      }
      return exact(proof, ["kind", "bindingHash"]) && direct === undefined;
    }
    if (proof.kind === "membership_topic") {
      if (facts !== undefined) return false;
      const hasSource = Object.hasOwn(proof, "source");
      const hasDirect = Object.hasOwn(proof, "directHash");
      const expectedKeys = [
        "kind",
        "bindingHash",
        "topics",
        "policyGeneration",
        ...(hasSource ? ["source"] : []),
        ...(hasDirect ? ["directHash"] : []),
      ];
      if (!exact(proof, expectedKeys)) return false;
      if (hasDirect) {
        if (typeof proof.directHash !== "string" || !HEX64.test(proof.directHash)) return false;
        if (direct === undefined || !validateDirectView(direct) || directViewHash(proof.bindingHash, direct) !== proof.directHash) {
          return false;
        }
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
      if (!exact(proof, ["kind", "bindingHash", "snapshotHash"]) || facts !== undefined || direct !== undefined || !scope) return false;
      if (typeof proof.snapshotHash !== "string" || !HEX64.test(proof.snapshotHash)) return false;
      const current = snapshot(scope);
      return current !== null && proof.snapshotHash === snapshotHash(current);
    }
    if (proof.kind !== "snapshot_facts" || !exact(proof, ["kind", "bindingHash", "snapshotHash", "factsHash"]) || direct !== undefined) return false;
    if (typeof proof.snapshotHash !== "string" || !HEX64.test(proof.snapshotHash) ||
        typeof proof.factsHash !== "string" || !HEX64.test(proof.factsHash) || !scope || facts === undefined) return false;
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
    return factViewHash(proof.bindingHash, facts) === proof.factsHash;
  } catch { return false; }
}

function parse(value: unknown, allowTopic: boolean): ScopedModelProposal | undefined {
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
  private readonly topicEnabled: boolean;
  private readonly explicitTopicOptOut: boolean;
  private readonly allowedTopics: ReadonlySet<string>;
  private readonly topicPolicyGeneration: number;
  private readonly topicMaxTurns: number;
  private readonly topicTtlMs: number;
  private active = 0;
  private callbacks = 0;
  constructor(private readonly options: ScopedConversationOptions) {
    this.timeout = bounded(options.timeoutMs ?? 5000,30_000);
    this.limit = bounded(options.maxInFlight ?? 8,32);
    this.rounds = bounded(options.maxModelTurns ?? 4,4);
    if (options.exposeFacts !== undefined && typeof options.exposeFacts !== "boolean") {
      throw new RangeError("Invalid exposeFacts option");
    }
    this.exposeFacts = options.exposeFacts === true;
    if (options.exposeDirect !== undefined && typeof options.exposeDirect !== "boolean") {
      throw new RangeError("Invalid exposeDirect option");
    }
    this.exposeDirect = options.exposeDirect === true;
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
    this.active++;
    try {
      await authorize();
      const claim=this.options.journal.claimWithSelection(scope,key,digest([text]),this.topicEnabled?{trackTopic:true}:undefined);
      if (claim.status!=="claimed") return {status:claim.status};
      const selected=claim.selection;
      if (!Array.isArray(selected) || selected.length>1 || !selected.every(v=>typeof v==="string" && /^[a-f0-9]{64}$/.test(v))) {
        throw new TurnFailure("unavailable");
      }
      const previous=selected[0];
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
      let usedTopicSnapshot: ScopedConversationTopicSnapshot | undefined;
      let pendingTopicUpdate: string | null | undefined;
      let directBody: string | undefined;
      const facts: Fact[]=[];
      let initial: Snapshot | undefined;
      let answer: {code:ScopedConversationReplyCode;text:string}|undefined;
      // Narrow deterministic refusal for common assent. The provider must classify other action requests.
      if (/^(continue|approve|agree|同意|批准|继续)[。.!！]?$/i.test(text)) answer={code:"read_only",text:readOnlyText};
      for (let step=0; !answer && step<this.rounds;step++) {
        // Never carry retained topic context into subsequent task-tool rounds, and recheck
        // live topic permission, live membership, and exact recorded liveness right before provider exposure.
        let exposedTopic: string | undefined;
        if (step === 0 && facts.length === 0 && capturedTopic !== undefined && isCapturedTopicLive()) {
          const allowedNow = await checkTopic(capturedTopic.topic);
          if (allowedNow) {
            await authorize();
            if (isCapturedTopicLive()) {
              exposedTopic = capturedTopic.topic;
              usedTopicSnapshot = capturedTopic;
            }
          }
        }
        const turn=Object.freeze({
          text,
          hasSelection:previous!==undefined,
          allowedTools:this.allowed,
          outcomes:Object.freeze(facts.map(f=>f.outcome)),
          ...(exposedTopic!==undefined ? {topic:exposedTopic} : {}),
        });
        const plan=await call("model_error",async()=>parse(await this.options.propose(turn,abort.signal),this.topicEnabled));
        if (!plan) throw new TurnFailure("model_error");
        if (plan.kind==="read_only") { answer={code:"read_only",text:readOnlyText}; break; }
        if (plan.kind==="clarify") {
          if (this.topicEnabled) pendingTopicUpdate=null;
          answer={code:"clarify",text:clarifyText};
          break;
        }
        if (plan.kind==="direct") {
          if (facts.length) throw new TurnFailure("model_error");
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
        if (plan.kind==="finish") {
          if (!facts.length || !initial) throw new TurnFailure("model_error");
          answer={code:"facts",text:facts.map(f=>render(f,initial!.complete)).join("\n")+"\nThis run did not change any goal."};
          break;
        }
        if (!this.allowed.includes(plan.name)) throw new TurnFailure("model_error");
        // Leave a model turn for explicit finish. Never execute a tool past the configured budget.
        if (step+1>=this.rounds) throw new TurnFailure("budget");
        await authorize();
        initial??=await readFresh();
        const target=plan.target;
        const matches=initial.goals.filter(g=>"title" in target ? normalize(g.title)===normalize(target.title) :
          previous!==undefined && digest([scope,g.id])===previous);
        facts.push({outcome:matches.length===1?"found":matches.length?"ambiguous":"not_found",goal:matches.length===1?matches[0]:undefined,name:plan.name});
      }
      if (!answer) throw new TurnFailure("budget");
      if (transport.ready && await call("unavailable",()=>transport.ready!(binding,abort.signal))!==true) return {status:"unavailable"};
      await authorize();
      let proof: ScopedDisclosure={kind:"membership",bindingHash};
      let factView: ScopedFactView | undefined;
      let directView: ScopedDirectView | undefined;
      if (initial) {
        const fresh=await readFresh();
        const hash=snapshotHash(initial);
        if (snapshotHash(fresh)!==hash) return {status:"stale"};
        proof={kind:"snapshot",bindingHash,snapshotHash:hash};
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
          proof={kind:"snapshot_facts",bindingHash,snapshotHash:hash,factsHash:factViewHash(bindingHash,factView)};
        }
      } else if (answer.code==="direct") {
        let directHash: string | undefined;
        if (this.exposeDirect) {
          if (directBody===undefined) throw new TurnFailure("unavailable");
          directView=Object.freeze({notice:DIRECT_NOTICE_CODE,body:directBody});
          directHash=directViewHash(bindingHash,directView);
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
            proof=Object.freeze({
              kind:"membership_topic",
              bindingHash,
              topics:Object.freeze(requiredTopics),
              policyGeneration:this.topicPolicyGeneration,
              ...(usedTopicSnapshot!==undefined
                ? {
                    source:Object.freeze({
                      topic:usedTopicSnapshot.topic,
                      sequence:usedTopicSnapshot.sequence,
                      expiresAt:usedTopicSnapshot.expiresAt,
                    }),
                  }
                : {}),
              ...(directHash!==undefined ? {directHash} : {}),
            });
          }
        }
        if (proof.kind==="membership" && directHash!==undefined) {
          proof=Object.freeze({kind:"membership",bindingHash,directHash});
        }
      }
      // Membership must also be current after reading the second snapshot.
      if (initial) await authorize();
      const reply=Object.freeze({
        id:key,
        ...answer,
        ...(factView ? {facts:factView} : {}),
        ...(directView ? {direct:directView} : {}),
      });
      try {
        if (await call("uncertain",()=>transport.send(binding,reply,abort.signal,Object.freeze(proof)))!==true) return {status:"uncertain"};
      } catch {return {status:"uncertain"};}
      if (answer.code==="facts" || answer.code==="clarify") {
        const goals=[...new Set(facts.map(f=>f.goal?.id))];
        const confirmed=answer.code==="facts" && goals.length===1 && goals[0]!==undefined ? [digest([scope,goals[0]])] : [];
        // Only a confirmed single-goal reply selects; any confirmed clarification clears.
        // General explanations and plain refusals preserve the previous selection.
        try { this.options.journal.remember(scope,claim.sequence,confirmed); } catch {/* delivery already definitive */}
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
      return {status:"delivered",replyId:key,code:answer.code};
    } catch(error) {
      return {status:error instanceof TurnFailure?error.status:"unavailable"};
    } finally {this.active--;abort.abort();}
  }
}
