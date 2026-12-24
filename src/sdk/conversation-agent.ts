import { conversationDigest as digest } from "./conversation-reference.js";
import type { ConversationBinding } from "./conversation.js";

export const conversationAgentMaxGoals = 20;
const conversationAgentMaxTools = 32;
const conversationAgentMaxInputLength = 2000;
const conversationAgentMaxToolNameLength = 64;
const conversationAgentMaxToolDescriptionLength = 256;
const conversationAgentMaxSnapshotVersionLength = 128;

const FORBIDDEN_KEYS = new Set(["__proto__", "constructor", "prototype"]);
const TOOL_NAME_RE = /^[a-zA-Z][a-zA-Z0-9_.:-]{0,63}$/;
const HEX64_RE = /^[a-f0-9]{64}(?![\s\S])/;

const isSafeId = (value: unknown): value is string =>
  typeof value === "string" && value.length > 0 && value.length <= 160 && !/[\p{C}\s]/u.test(value);

const isBoundedInt = (value: number, min: number, max: number, name: string): number => {
  if (!Number.isSafeInteger(value) || value < min || value > max) {
    throw new RangeError(`Invalid conversation agent ${name}`);
  }
  return value;
};

export interface ConversationAgentInput {
  /** Set only after the trusted transport verifies actor and conversation membership. */
  readonly binding?: ConversationBinding;
  /** Optional verified transport reply/quote ID scoped to the same actor and conversation. */
  readonly inReplyTo?: string;
  readonly messageId: string;
  readonly text: string;
}

/** Opaque handle representing a previously confirmed visible goal without leaking raw IDs or titles. */
export interface ConversationAgentFocusRef {
  readonly ref: string;
  readonly position: number;
}

export interface ConversationAgentContextView {
  readonly recentGoals: readonly ConversationAgentFocusRef[];
  readonly hasAmbiguousFocus: boolean;
  readonly hasPriorFocus: boolean;
}

export interface ConversationReadToolDescriptor {
  readonly name: string;
  readonly description: string;
}

/** Tool outputs are explicitly tagged as untrusted data before being returned to the model provider. */
export interface ConversationUntrustedToolObservation {
  readonly role: "tool_observation";
  readonly untrustedData: true;
  readonly callId: string;
  readonly toolName: string;
  readonly payload: unknown;
}

export interface ConversationModelToolCall {
  readonly id: string;
  readonly name: string;
  readonly args: Record<string, unknown>;
}

export interface ConversationModelRequest {
  readonly text: string;
  readonly context: ConversationAgentContextView;
  readonly allowedTools: readonly ConversationReadToolDescriptor[];
  readonly observations: readonly ConversationUntrustedToolObservation[];
  readonly turn: number;
  readonly maxTurns: number;
}

export type ConversationModelResponse =
  | { readonly kind: "reply"; readonly text: string }
  | { readonly kind: "clarify"; readonly text?: string }
  | { readonly kind: "read_only" }
  | { readonly kind: "tool_calls"; readonly calls: readonly ConversationModelToolCall[] };

export type ConversationModelProvider = (
  request: ConversationModelRequest,
  signal: AbortSignal,
) => ConversationModelResponse | Promise<ConversationModelResponse>;

export type ActiveGoalResolution =
  | { readonly status: "resolved"; readonly goalId: string; readonly ref: string }
  | { readonly status: "none" | "ambiguous" };

export interface ConversationReadToolContext {
  readonly binding: ConversationBinding;
  readonly signal: AbortSignal;
  /**
   * Resolve an opaque context reference (`ref_1`, `ref_2`, ...) against the caller's
   * freshly authorized visible goal IDs. Returns `undefined` when missing or revoked.
   */
  resolveGoalRef(ref: string, visibleGoalIds: readonly string[]): string | undefined;
  /**
   * Resolve the single previously confirmed focus goal against freshly authorized
   * visible goal IDs. Returns `"ambiguous"` when multiple goals share focus.
   */
  resolveActiveGoal(visibleGoalIds: readonly string[]): ActiveGoalResolution;
}

export interface ConversationReadToolResult {
  readonly data: unknown;
  /** Authoritative goal IDs touched by this read tool result for disclosure & follow-up tracking. */
  readonly goalIds?: readonly string[];
  /** Optional version/revision identifier of the read snapshot for stale-disclosure rechecks. */
  readonly snapshotVersion?: string;
}

export interface ConversationReadTool {
  readonly name: string;
  readonly description: string;
  readonly validateArgs?: (args: Record<string, unknown>) => boolean;
  readonly execute: (
    args: Record<string, unknown>,
    ctx: ConversationReadToolContext,
  ) => ConversationReadToolResult | Promise<ConversationReadToolResult>;
}

export interface ConversationDisclosureCheck {
  readonly disclosedGoalIds: readonly string[];
  readonly usedTools: readonly string[];
  readonly snapshotVersions: Readonly<Record<string, string>>;
}

export type ConversationDisclosureDecision =
  | { readonly status: "allowed" }
  | { readonly status: "denied" }
  | { readonly status: "stale" };

export type ConversationAgentReplyCode =
  | "reply"
  | "clarify"
  | "read_only"
  | "denied"
  | "stale"
  | "model_error"
  | "tool_error"
  | "timeout"
  | "unavailable";

export type ConversationAgentFailureCategory =
  | "none"
  | "auth"
  | "model"
  | "tool"
  | "stale"
  | "timeout"
  | "budget"
  | "transport";

export interface ConversationAgentReply {
  readonly id: string;
  readonly code: ConversationAgentReplyCode;
  readonly text: string;
  readonly readOnly: true;
}

export interface ConversationAgentDisclosure {
  readonly goalIds: readonly string[];
  readonly usedTools: readonly string[];
  readonly snapshotVersions: Readonly<Record<string, string>>;
  readonly readOnly: true;
}

export interface ConversationAgentTransport {
  /** Acquire the actual egress opportunity before live disclosure recheck. */
  ready?(binding: ConversationBinding, signal: AbortSignal): boolean | Promise<boolean>;
  /**
   * Called once per claim. Return literal `true` ONLY upon confirmed delivery;
   * false/throw/timeout is treated as uncertain and never advances follow-up context.
   */
  send(
    binding: ConversationBinding,
    reply: ConversationAgentReply,
    signal: AbortSignal,
    disclosure: ConversationAgentDisclosure,
  ): boolean | Promise<boolean>;
}

export interface ConversationAgentJournal {
  /** Atomically claim a message for `(scope, key)`. Never reissue a live claim after failure. */
  claim(
    scope: string,
    key: string,
    fingerprint: string,
  ): { status: "claimed"; sequence: number } | { status: "duplicate" | "conflict" | "budget" };
  /**
   * Return confirmed opaque goal digests scoped to this exact actor/conversation before `sequence`.
   * When `replyId` is provided, returns only the focus anchored to that confirmed reply.
   */
  recentFocus(scope: string, before: number, replyId?: string): readonly string[];
  /** Persist confirmed opaque goal digests ONLY after confirmed reply delivery. */
  rememberFocus(scope: string, sequence: number, goalDigests: readonly string[]): void;
}

export interface ConversationAgentOptions {
  readonly journal: ConversationAgentJournal;
  /** Synchronous or async live authority check executed on every turn before model/tools. Return literal `true` to allow. */
  readonly authorizeAccess: (binding: ConversationBinding, signal: AbortSignal) => boolean | Promise<boolean>;
  /** Live disclosure & freshness recheck executed immediately before `transport.send`. */
  readonly authorizeDisclosure: (
    binding: ConversationBinding,
    check: ConversationDisclosureCheck,
    signal: AbortSignal,
  ) => ConversationDisclosureDecision | Promise<ConversationDisclosureDecision>;
  readonly provider: ConversationModelProvider;
  readonly tools?: readonly ConversationReadTool[];
  readonly timeoutMs?: number;
  readonly maxInFlight?: number;
  readonly maxModelTurns?: number;
  readonly maxToolCallsPerTurn?: number;
  readonly maxTotalToolCalls?: number;
  readonly maxToolArgsBytes?: number;
  readonly maxToolOutputBytes?: number;
  readonly maxReplyLength?: number;
  readonly nowMs?: () => number;
}

export type ConversationAgentResult =
  | {
      readonly status: "delivered";
      readonly replyId: string;
      readonly code: ConversationAgentReplyCode;
      readonly failureCategory: ConversationAgentFailureCategory;
      readonly modelTurns: number;
      readonly toolCalls: number;
    }
  | {
      readonly status:
        | "unauthenticated"
        | "invalid"
        | "duplicate"
        | "conflict"
        | "budget"
        | "unavailable"
        | "timeout"
        | "uncertain";
      readonly failureCategory: ConversationAgentFailureCategory;
    };

export function conversationAgentScopeKey(binding: ConversationBinding): string {
  return digest(["axon.conversation.agent.scope.v1", binding.actorId, binding.conversationId]);
}

function sanitizeJsonValue(value: unknown, maxBytes: number): { ok: true; value: unknown } | { ok: false } {
  const seen = new WeakSet<object>();

  const clone = (node: unknown): unknown => {
    if (node === null || typeof node === "boolean" || typeof node === "string") {
      return node;
    }
    if (typeof node === "number") {
      if (!Number.isFinite(node)) throw new Error("non-finite number");
      return Object.is(node, -0) ? 0 : node;
    }
    if (Array.isArray(node)) {
      if (seen.has(node)) throw new Error("circular");
      seen.add(node);
      try {
        return node.map((item) => {
          if (item === undefined) throw new Error("undefined array element");
          return clone(item);
        });
      } finally {
        seen.delete(node);
      }
    }
    if (typeof node === "object") {
      const proto = Object.getPrototypeOf(node);
      if (proto !== Object.prototype && proto !== null) {
        throw new Error("non-plain object");
      }
      if (seen.has(node as object)) throw new Error("circular");
      seen.add(node as object);
      try {
        const out: Record<string, unknown> = {};
        for (const key of Object.keys(node as Record<string, unknown>)) {
          if (FORBIDDEN_KEYS.has(key)) throw new Error("forbidden key");
          const v = (node as Record<string, unknown>)[key];
          if (v !== undefined) {
            out[key] = clone(v);
          }
        }
        return Object.freeze(out);
      } finally {
        seen.delete(node as object);
      }
    }
    throw new Error("unsupported type");
  };

  try {
    const normalized = clone(value);
    const serialized = JSON.stringify(normalized);
    if (serialized === undefined || Buffer.byteLength(serialized, "utf8") > maxBytes) {
      return { ok: false };
    }
    return { ok: true, value: normalized };
  } catch {
    return { ok: false };
  }
}

function isPlainRecord(value: unknown): value is Record<string, unknown> {
  if (!value || typeof value !== "object" || Array.isArray(value)) return false;
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

const EXACT_WRITE_INTENT_RE = /^(continue|approve|agree|同意|批准|继续)[。.!！]?$/i;
const IMPERATIVE_WRITE_RE =
  /^(?:please\s+)?(?:change|update|modify|edit|delete|remove|cancel|apply|deploy|approve|merge|restart|rollback|execute|write|grant|revoke)\b(?!.*\b(?:what|why|how|when|where|which|explain|describe|define|mean)\b)/i;
const ZH_IMPERATIVE_WRITE_RE = /^(?:请|帮我)?(?:修改|更新|删除|取消|应用|部署|批准|合入|重启|回滚|执行|写入|授权|撤销)/;

function isWriteIntent(text: string): boolean {
  if (EXACT_WRITE_INTENT_RE.test(text)) return true;
  if (text.endsWith("?") || text.endsWith("？")) return false;
  return IMPERATIVE_WRITE_RE.test(text) || ZH_IMPERATIVE_WRITE_RE.test(text);
}

const READ_ONLY_REFUSAL_TEXT =
  "This conversation is read-only and cannot modify goals, approve work, or execute actions.";
const DEFAULT_CLARIFY_TEXT =
  "Please clarify which visible goal you are referring to before I look up details.";
const DENIED_TEXT = "This conversation does not have access to the requested goal information.";
const STALE_TEXT = "The goal information changed or became stale before delivery; please ask again.";
const MODEL_ERROR_TEXT = "The assistant could not generate a valid response right now.";
const TOOL_ERROR_TEXT = "A read-only lookup failed or was rejected.";
const TIMEOUT_TEXT = "The request timed out before a response could be completed.";
const UNAVAILABLE_TEXT = "Conversation assistance is temporarily unavailable.";

/**
 * Opt-in, provider-neutral, read-only conversational agent runtime.
 * Supports direct replies without task reads, bounded allowlisted read-only tool
 * loops with untrusted-data framing, opaque-digest follow-up context, live
 * access/disclosure authorization, stale checks, deduplication, and uncertain sends.
 */
export class ReadOnlyConversationAgent {
  private readonly timeoutMs: number;
  private readonly maxInFlight: number;
  private readonly maxModelTurns: number;
  private readonly maxToolCallsPerTurn: number;
  private readonly maxTotalToolCalls: number;
  private readonly maxToolArgsBytes: number;
  private readonly maxToolOutputBytes: number;
  private readonly maxReplyLength: number;
  private readonly nowMs: () => number;
  private readonly toolMap: Map<string, ConversationReadTool>;
  private readonly toolDescriptors: readonly ConversationReadToolDescriptor[];
  private active = 0;
  private callbacks = 0; // hung provider/tool/host callbacks remain charged after timeout

  constructor(private readonly options: ConversationAgentOptions) {
    this.timeoutMs = isBoundedInt(options.timeoutMs ?? 5000, 1, 30_000, "timeout");
    this.maxInFlight = isBoundedInt(options.maxInFlight ?? 8, 1, 32, "concurrency");
    this.maxModelTurns = isBoundedInt(options.maxModelTurns ?? 4, 1, 8, "maxModelTurns");
    this.maxToolCallsPerTurn = isBoundedInt(options.maxToolCallsPerTurn ?? 4, 1, 8, "maxToolCallsPerTurn");
    this.maxTotalToolCalls = isBoundedInt(options.maxTotalToolCalls ?? 8, 1, 16, "maxTotalToolCalls");
    this.maxToolArgsBytes = isBoundedInt(options.maxToolArgsBytes ?? 4096, 64, 16_384, "maxToolArgsBytes");
    this.maxToolOutputBytes = isBoundedInt(options.maxToolOutputBytes ?? 16_384, 64, 65_536, "maxToolOutputBytes");
    this.maxReplyLength = isBoundedInt(options.maxReplyLength ?? 4000, 64, 8000, "maxReplyLength");
    this.nowMs = options.nowMs ?? (() => performance.now());

    const tools = options.tools ?? [];
    if (tools.length > conversationAgentMaxTools) {
      throw new RangeError("Too many conversation agent tools");
    }
    this.toolMap = new Map();
    const descriptors: ConversationReadToolDescriptor[] = [];
    for (const tool of tools) {
      if (
        !tool ||
        typeof tool.name !== "string" ||
        tool.name.length > conversationAgentMaxToolNameLength ||
        !TOOL_NAME_RE.test(tool.name) ||
        this.toolMap.has(tool.name)
      ) {
        throw new RangeError("Invalid or duplicate conversation agent tool name");
      }
      if (
        typeof tool.description !== "string" ||
        tool.description.trim().length === 0 ||
        tool.description.length > conversationAgentMaxToolDescriptionLength
      ) {
        throw new RangeError("Invalid conversation agent tool description");
      }
      if (typeof tool.execute !== "function") {
        throw new RangeError("Invalid conversation agent tool executor");
      }
      if (tool.validateArgs !== undefined && typeof tool.validateArgs !== "function") {
        throw new RangeError("Invalid conversation agent tool validateArgs");
      }
      this.toolMap.set(tool.name, tool);
      descriptors.push(Object.freeze({ name: tool.name, description: tool.description.trim() }));
    }
    this.toolDescriptors = Object.freeze(descriptors);
  }

  async handle(
    input: ConversationAgentInput,
    transport: ConversationAgentTransport,
  ): Promise<ConversationAgentResult> {
    if (!input.binding || !isSafeId(input.binding.actorId) || !isSafeId(input.binding.conversationId)) {
      return { status: "unauthenticated", failureCategory: "auth" };
    }
    if (
      !isSafeId(input.messageId) ||
      typeof input.text !== "string" ||
      input.text.length > conversationAgentMaxInputLength ||
      (input.inReplyTo !== undefined && !HEX64_RE.test(input.inReplyTo))
    ) {
      return { status: "invalid", failureCategory: "none" };
    }
    const text = input.text.replace(/\r\n?/g, "\n").trim().normalize("NFC");
    if (!text) {
      return { status: "invalid", failureCategory: "none" };
    }
    if (this.active >= this.maxInFlight || this.callbacks >= this.maxInFlight) {
      return { status: "budget", failureCategory: "budget" };
    }

    const binding: ConversationBinding = Object.freeze({
      actorId: input.binding.actorId,
      conversationId: input.binding.conversationId,
    });
    const scopeKey = conversationAgentScopeKey(binding);
    const replyKey = digest(["axon.conversation.agent.reply.v1", scopeKey, input.messageId]);
    const fingerprint = digest([text, input.inReplyTo ?? ""]);

    let claim: ReturnType<ConversationAgentJournal["claim"]>;
    try {
      claim = this.options.journal.claim(scopeKey, replyKey, fingerprint);
    } catch {
      return { status: "unavailable", failureCategory: "transport" };
    }
    if (claim.status !== "claimed") {
      return {
        status: claim.status,
        failureCategory: claim.status === "budget" ? "budget" : "none",
      };
    }

    const sequence = claim.sequence;
    const timeoutErr = new Error("conversation_agent_timeout");
    const budgetErr = new Error("conversation_agent_budget");
    const abort = new AbortController();
    const deadlineMs = this.nowMs() + this.timeoutMs;

    const call = async <T>(fn: () => T | Promise<T>): Promise<T> => {
      if (this.callbacks >= this.maxInFlight) throw budgetErr;
      const remaining = deadlineMs - this.nowMs();
      if (remaining <= 0) {
        abort.abort();
        throw timeoutErr;
      }
      this.callbacks++;
      const work = Promise.resolve()
        .then(fn)
        .finally(() => {
          this.callbacks--;
        });
      let timer: ReturnType<typeof setTimeout> | undefined;
      try {
        const result = await Promise.race([
          work,
          new Promise<never>((_, reject) => {
            timer = setTimeout(() => {
              abort.abort();
              reject(timeoutErr);
            }, remaining);
          }),
        ]);
        if (this.nowMs() >= deadlineMs) {
          abort.abort();
          throw timeoutErr;
        }
        return result;
      } finally {
        clearTimeout(timer);
      }
    };

    const deliver = async (
      code: ConversationAgentReplyCode,
      replyText: string,
      failureCategory: ConversationAgentFailureCategory,
      modelTurns: number,
      toolCalls: number,
      disclosure: {
        goalIds: readonly string[];
        usedTools: readonly string[];
        snapshotVersions: Readonly<Record<string, string>>;
      },
      focusGoalIdsToRemember: readonly string[],
    ): Promise<ConversationAgentResult> => {
      const reply: ConversationAgentReply = Object.freeze({
        id: replyKey,
        code,
        text: replyText,
        readOnly: true,
      });
      const safeDisclosure: ConversationAgentDisclosure = Object.freeze({
        goalIds: Object.freeze([...disclosure.goalIds]),
        usedTools: Object.freeze([...disclosure.usedTools]),
        snapshotVersions: Object.freeze({ ...disclosure.snapshotVersions }),
        readOnly: true,
      });
      // Once transport.send starts, any false/throw/timeout is treated as uncertain; never replay or advance focus.
      if (this.callbacks >= this.maxInFlight) {
        return { status: "budget", failureCategory: "budget" };
      }
      if (deadlineMs - this.nowMs() <= 0) {
        abort.abort();
        return { status: "timeout", failureCategory: "timeout" };
      }
      try {
        const sent = await call(() => transport.send(binding, reply, abort.signal, safeDisclosure));
        if (sent !== true) {
          return { status: "uncertain", failureCategory: "transport" };
        }
      } catch {
        return { status: "uncertain", failureCategory: "transport" };
      }
      if (code === "reply" && focusGoalIdsToRemember.length > 0) {
        try {
          const digests = focusGoalIdsToRemember.map((goalId) => digest([scopeKey, goalId]));
          this.options.journal.rememberFocus(scopeKey, sequence, digests);
        } catch {
          // Delivered reply must not be replayed if local focus persistence fails.
        }
      }
      return {
        status: "delivered",
        replyId: replyKey,
        code,
        failureCategory,
        modelTurns,
        toolCalls,
      };
    };

    const emptyDisclosure = { goalIds: [], usedTools: [], snapshotVersions: {} };

    const checkDisclosureAndDeliver = async (
      code: ConversationAgentReplyCode,
      replyText: string,
      failureCategory: ConversationAgentFailureCategory,
      modelTurns: number,
      toolCalls: number,
      disclosure: {
        goalIds: readonly string[];
        usedTools: readonly string[];
        snapshotVersions: Readonly<Record<string, string>>;
      },
      focusGoalIdsToRemember: readonly string[],
    ): Promise<ConversationAgentResult> => {
      let decision: ConversationDisclosureDecision;
      try {
        const raw = await call(() =>
          this.options.authorizeDisclosure(
            binding,
            Object.freeze({
              disclosedGoalIds: Object.freeze([...disclosure.goalIds]),
              usedTools: Object.freeze([...disclosure.usedTools]),
              snapshotVersions: Object.freeze({ ...disclosure.snapshotVersions }),
            }),
            abort.signal,
          ),
        );
        if (raw && typeof raw === "object" && (raw.status === "allowed" || raw.status === "denied" || raw.status === "stale")) {
          decision = raw;
        } else {
          return { status: "unavailable", failureCategory: "auth" };
        }
      } catch (err) {
        if (err === timeoutErr) return { status: "timeout", failureCategory: "timeout" };
        if (err === budgetErr) return { status: "budget", failureCategory: "budget" };
        return { status: "unavailable", failureCategory: "auth" };
      }

      if (decision.status === "denied") {
        return deliver("denied", DENIED_TEXT, "auth", modelTurns, toolCalls, emptyDisclosure, []);
      }
      if (decision.status === "stale") {
        return deliver("stale", STALE_TEXT, "stale", modelTurns, toolCalls, emptyDisclosure, []);
      }
      return deliver(code, replyText, failureCategory, modelTurns, toolCalls, disclosure, focusGoalIdsToRemember);
    };

    const ensureReady = async (): Promise<"ok" | "timeout" | "budget" | "unavailable"> => {
      if (!transport.ready) return "ok";
      try {
        const isReady = (await call(() => transport.ready!(binding, abort.signal))) === true;
        return isReady ? "ok" : "unavailable";
      } catch (err) {
        if (err === timeoutErr) return "timeout";
        if (err === budgetErr) return "budget";
        return "unavailable";
      }
    };

    let modelTurns = 0;
    let totalToolCalls = 0;
    let readyConfirmed = false;
    this.active++;
    try {
      // 1. Live access check before any model or tool call. History is never authorization.
      let accessAllowed = false;
      try {
        accessAllowed = (await call(() => this.options.authorizeAccess(binding, abort.signal))) === true;
      } catch (err) {
        if (err === timeoutErr) return { status: "timeout", failureCategory: "timeout" };
        if (err === budgetErr) return { status: "budget", failureCategory: "budget" };
        return { status: "unavailable", failureCategory: "auth" };
      }

      if (!accessAllowed) {
        const readiness = await ensureReady();
        if (readiness === "timeout") return { status: "timeout", failureCategory: "timeout" };
        if (readiness === "budget") return { status: "budget", failureCategory: "budget" };
        if (readiness !== "ok") return { status: "unavailable", failureCategory: "transport" };
        readyConfirmed = true;
        return await deliver("denied", DENIED_TEXT, "auth", 0, 0, emptyDisclosure, []);
      }

      // 2. Deterministic refusal for unambiguous write/approval requests (0 model/tool calls).
      if (isWriteIntent(text)) {
        const readiness = await ensureReady();
        if (readiness === "timeout") return { status: "timeout", failureCategory: "timeout" };
        if (readiness === "budget") return { status: "budget", failureCategory: "budget" };
        if (readiness !== "ok") return { status: "unavailable", failureCategory: "transport" };
        readyConfirmed = true;
        return await checkDisclosureAndDeliver("read_only", READ_ONLY_REFUSAL_TEXT, "none", 0, 0, emptyDisclosure, []);
      }

      // 3. Load bounded opaque-digest focus strictly scoped to this verified actor & conversation.
      let priorDigests: readonly string[] = [];
      try {
        const raw = this.options.journal.recentFocus(scopeKey, sequence, input.inReplyTo);
        priorDigests = raw
          .filter((entry) => typeof entry === "string" && HEX64_RE.test(entry))
          .slice(0, conversationAgentMaxGoals);
      } catch {
        priorDigests = [];
      }

      const refToDigest = new Map<string, string>();
      const recentGoals: ConversationAgentFocusRef[] = priorDigests.map((goalDigest, idx) => {
        const ref = `ref_${idx + 1}`;
        refToDigest.set(ref, goalDigest);
        return Object.freeze({ ref, position: idx + 1 });
      });

      const contextView: ConversationAgentContextView = Object.freeze({
        recentGoals: Object.freeze(recentGoals),
        hasAmbiguousFocus: priorDigests.length > 1,
        hasPriorFocus: priorDigests.length > 0,
      });

      const resolveGoalRef = (ref: string, visibleGoalIds: readonly string[]): string | undefined => {
        const targetDigest = refToDigest.get(ref);
        if (!targetDigest || !Array.isArray(visibleGoalIds)) return undefined;
        for (const candidate of visibleGoalIds) {
          if (isSafeId(candidate) && digest([scopeKey, candidate]) === targetDigest) {
            return candidate;
          }
        }
        return undefined;
      };

      const resolveActiveGoal = (visibleGoalIds: readonly string[]): ActiveGoalResolution => {
        if (priorDigests.length === 0) return { status: "none" };
        if (priorDigests.length > 1) return { status: "ambiguous" };
        const matched = resolveGoalRef("ref_1", visibleGoalIds);
        if (!matched) return { status: "none" };
        return { status: "resolved", goalId: matched, ref: "ref_1" };
      };

      const toolCtx: ConversationReadToolContext = Object.freeze({
        binding,
        signal: abort.signal,
        resolveGoalRef,
        resolveActiveGoal,
      });

      // 4. Bounded model/tool loop. Direct answers perform zero tool or task lookups.
      const observations: ConversationUntrustedToolObservation[] = [];
      const accumulatedGoalIds = new Set<string>();
      const usedTools = new Set<string>();
      const snapshotVersions: Record<string, string> = {};
      let latestFocusGoalIds: readonly string[] = [];

      let finalCode: ConversationAgentReplyCode | undefined;
      let finalText = "";
      let finalFailure: ConversationAgentFailureCategory = "none";
      let shouldRememberFocus = false;

      for (let turn = 1; turn <= this.maxModelTurns; turn++) {
        modelTurns = turn;
        const request: ConversationModelRequest = Object.freeze({
          text,
          context: contextView,
          allowedTools: this.toolDescriptors,
          observations: Object.freeze([...observations]),
          turn,
          maxTurns: this.maxModelTurns,
        });

        let response: unknown;
        try {
          response = await call(() => this.options.provider(request, abort.signal));
        } catch (err) {
          if (err === timeoutErr) {
            finalCode = "timeout";
            finalText = TIMEOUT_TEXT;
            finalFailure = "timeout";
            break;
          }
          if (err === budgetErr) {
            return { status: "budget", failureCategory: "budget" };
          }
          finalCode = "model_error";
          finalText = MODEL_ERROR_TEXT;
          finalFailure = "model";
          break;
        }

        if (!isPlainRecord(response) || typeof response.kind !== "string") {
          finalCode = "model_error";
          finalText = MODEL_ERROR_TEXT;
          finalFailure = "model";
          break;
        }

        if (response.kind === "read_only") {
          finalCode = "read_only";
          finalText = READ_ONLY_REFUSAL_TEXT;
          finalFailure = "none";
          break;
        }

        if (response.kind === "clarify") {
          const clarifyText =
            typeof response.text === "string" && response.text.trim().length > 0
              ? response.text.trim().slice(0, this.maxReplyLength)
              : DEFAULT_CLARIFY_TEXT;
          finalCode = "clarify";
          finalText = clarifyText;
          finalFailure = "none";
          break;
        }

        if (response.kind === "reply") {
          if (
            typeof response.text !== "string" ||
            response.text.trim().length === 0 ||
            response.text.length > this.maxReplyLength
          ) {
            finalCode = "model_error";
            finalText = MODEL_ERROR_TEXT;
            finalFailure = "model";
            break;
          }
          finalCode = "reply";
          finalText = response.text.trim();
          finalFailure = "none";
          shouldRememberFocus = latestFocusGoalIds.length > 0;
          break;
        }

        if (response.kind === "tool_calls") {
          if (turn >= this.maxModelTurns) {
            finalCode = "unavailable";
            finalText = UNAVAILABLE_TEXT;
            finalFailure = "budget";
            break;
          }
          const calls = response.calls;
          if (!Array.isArray(calls) || calls.length === 0 || calls.length > this.maxToolCallsPerTurn) {
            finalCode = "tool_error";
            finalText = TOOL_ERROR_TEXT;
            finalFailure = "tool";
            break;
          }
          if (totalToolCalls + calls.length > this.maxTotalToolCalls) {
            finalCode = "unavailable";
            finalText = UNAVAILABLE_TEXT;
            finalFailure = "budget";
            break;
          }

          let toolFailed = false;
          for (const rawCall of calls) {
            if (
              !isPlainRecord(rawCall) ||
              !isSafeId(rawCall.id) ||
              typeof rawCall.name !== "string" ||
              !isPlainRecord(rawCall.args)
            ) {
              finalCode = "tool_error";
              finalText = TOOL_ERROR_TEXT;
              finalFailure = "tool";
              toolFailed = true;
              break;
            }
            const tool = this.toolMap.get(rawCall.name);
            if (!tool) {
              finalCode = "tool_error";
              finalText = TOOL_ERROR_TEXT;
              finalFailure = "tool";
              toolFailed = true;
              break;
            }
            const safeArgs = sanitizeJsonValue(rawCall.args, this.maxToolArgsBytes);
            if (!safeArgs.ok || !isPlainRecord(safeArgs.value)) {
              finalCode = "tool_error";
              finalText = TOOL_ERROR_TEXT;
              finalFailure = "tool";
              toolFailed = true;
              break;
            }
            if (tool.validateArgs) {
              let valid = false;
              try {
                valid = tool.validateArgs(safeArgs.value) === true;
              } catch {
                valid = false;
              }
              if (!valid) {
                finalCode = "tool_error";
                finalText = TOOL_ERROR_TEXT;
                finalFailure = "tool";
                toolFailed = true;
                break;
              }
            }

            totalToolCalls++;
            usedTools.add(tool.name);
            let rawToolResult: unknown;
            try {
              rawToolResult = await call(() => tool.execute(safeArgs.value as Record<string, unknown>, toolCtx));
            } catch (err) {
              if (err === timeoutErr) {
                finalCode = "timeout";
                finalText = TIMEOUT_TEXT;
                finalFailure = "timeout";
                toolFailed = true;
                break;
              }
              if (err === budgetErr) {
                return { status: "budget", failureCategory: "budget" };
              }
              finalCode = "tool_error";
              finalText = TOOL_ERROR_TEXT;
              finalFailure = "tool";
              toolFailed = true;
              break;
            }

            if (!isPlainRecord(rawToolResult) || !("data" in rawToolResult)) {
              finalCode = "tool_error";
              finalText = TOOL_ERROR_TEXT;
              finalFailure = "tool";
              toolFailed = true;
              break;
            }
            const safeOutput = sanitizeJsonValue(rawToolResult.data, this.maxToolOutputBytes);
            if (!safeOutput.ok) {
              finalCode = "tool_error";
              finalText = TOOL_ERROR_TEXT;
              finalFailure = "tool";
              toolFailed = true;
              break;
            }

            if (rawToolResult.snapshotVersion !== undefined) {
              if (
                typeof rawToolResult.snapshotVersion !== "string" ||
                rawToolResult.snapshotVersion.length === 0 ||
                rawToolResult.snapshotVersion.length > conversationAgentMaxSnapshotVersionLength
              ) {
                finalCode = "tool_error";
                finalText = TOOL_ERROR_TEXT;
                finalFailure = "tool";
                toolFailed = true;
                break;
              }
              snapshotVersions[tool.name] = rawToolResult.snapshotVersion;
            }

            if (rawToolResult.goalIds !== undefined) {
              if (
                !Array.isArray(rawToolResult.goalIds) ||
                rawToolResult.goalIds.length > conversationAgentMaxGoals ||
                !rawToolResult.goalIds.every(isSafeId)
              ) {
                finalCode = "tool_error";
                finalText = TOOL_ERROR_TEXT;
                finalFailure = "tool";
                toolFailed = true;
                break;
              }
              const uniqueTurnGoals = [...new Set(rawToolResult.goalIds)];
              if (uniqueTurnGoals.length > 0) {
                latestFocusGoalIds = uniqueTurnGoals;
                for (const g of uniqueTurnGoals) {
                  accumulatedGoalIds.add(g);
                }
              }
            }

            observations.push(
              Object.freeze({
                role: "tool_observation",
                untrustedData: true,
                callId: rawCall.id,
                toolName: tool.name,
                payload: safeOutput.value,
              }),
            );
          }

          if (toolFailed) break;
          continue;
        }

        finalCode = "model_error";
        finalText = MODEL_ERROR_TEXT;
        finalFailure = "model";
        break;
      }

      if (!finalCode) {
        finalCode = "unavailable";
        finalText = UNAVAILABLE_TEXT;
        finalFailure = "budget";
      }
      if (finalCode === "timeout") {
        return { status: "timeout", failureCategory: "timeout" };
      }

      // 5. Wait for transport readiness before rechecking disclosure and sending.
      const readiness = await ensureReady();
      if (readiness === "timeout") return { status: "timeout", failureCategory: "timeout" };
      if (readiness === "budget") return { status: "budget", failureCategory: "budget" };
      if (readiness !== "ok") return { status: "unavailable", failureCategory: "transport" };
      readyConfirmed = true;

      // On error/refusal paths, never disclose draft text or advance focus.
      if (finalCode !== "reply" && finalCode !== "clarify") {
        return await deliver(finalCode, finalText, finalFailure, modelTurns, totalToolCalls, emptyDisclosure, []);
      }

      const disclosurePayload = {
        goalIds: [...accumulatedGoalIds].slice(0, conversationAgentMaxGoals),
        usedTools: [...usedTools],
        snapshotVersions,
      };
      return await checkDisclosureAndDeliver(
        finalCode,
        finalText,
        finalFailure,
        modelTurns,
        totalToolCalls,
        disclosurePayload,
        shouldRememberFocus ? latestFocusGoalIds : [],
      );
    } catch (err) {
      if (err === budgetErr) return { status: "budget", failureCategory: "budget" };
      if (err === timeoutErr) {
        if (!readyConfirmed) return { status: "timeout", failureCategory: "timeout" };
        return await deliver("timeout", TIMEOUT_TEXT, "timeout", modelTurns, totalToolCalls, emptyDisclosure, []);
      }
      if (!readyConfirmed) return { status: "unavailable", failureCategory: "transport" };
      return await deliver("unavailable", UNAVAILABLE_TEXT, "transport", modelTurns, totalToolCalls, emptyDisclosure, []);
    } finally {
      this.active--;
      abort.abort();
    }
  }
}
