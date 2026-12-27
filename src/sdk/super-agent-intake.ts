import { createHash } from "node:crypto";
import { z } from "zod";
import type { InboundEvent } from "./types.js";

const ID_MAX_LEN = 160;
const TEXT_MAX_LEN = 4_000;
const SUMMARY_MAX_LEN = 500;
const EXCERPT_MAX_LEN = 500;
const MAX_EXCERPTS = 8;
const MAX_ATTRIBUTES = 16;
const ATTR_KEY_MAX_LEN = 64;
const ATTR_STR_MAX_LEN = 256;
const MAX_CORRELATED_THREADS = 8;
const MAX_THREAD_CANDIDATES = 32;
const MAX_SCOPES = 32;
const DEFAULT_TIMEOUT_MS = 5_000;
const MAX_TIMEOUT_MS = 30_000;
const SOURCE_LABEL_RE = /^[a-zA-Z0-9][a-zA-Z0-9_.:-]{0,127}(?![\s\S])/;
const CONTROL_CHAR_RE = /[\p{C}]/u;

const FORBIDDEN_CONTEXT_KEYS = new Set([
  "eventId",
  "dedupKey",
  "groupKey",
  "subscriptionKey",
  "taskId",
  "replyChannel",
  "destination",
  "channelRef",
  "conversationRef",
  "mandate",
  "authScope",
  "capabilities",
  "principalId",
  "actorId",
  "superAgentIntake",
]);

function hasNoControlChars(value: string): boolean {
  return !CONTROL_CHAR_RE.test(value);
}

function boundedIdSchema(maxLen = ID_MAX_LEN) {
  return z
    .string()
    .min(1)
    .max(maxLen)
    .refine((v) => v.trim().length > 0 && hasNoControlChars(v), "invalid identifier");
}

function boundedTextSchema(maxLen: number) {
  return z
    .string()
    .max(maxLen)
    .refine((v) => !v.includes("\0"), "control NUL not allowed");
}

const SourceInstanceSchema = z
  .object({
    kind: boundedIdSchema(64),
    instanceId: boundedIdSchema(96),
    selfActorId: boundedIdSchema(ID_MAX_LEN),
    eventSource: z.string().regex(SOURCE_LABEL_RE).optional(),
  })
  .strict();

const PrincipalSchema = z
  .object({
    actorId: boundedIdSchema(ID_MAX_LEN),
    verified: z.boolean(),
    isBot: z.boolean().optional(),
  })
  .strict();

const ThreadRefSchema = z
  .object({
    localThreadId: boundedIdSchema(ID_MAX_LEN),
    correlatedThreadIds: z.array(boundedIdSchema(ID_MAX_LEN)).max(MAX_CORRELATED_THREADS).optional(),
  })
  .strict();

const ExistingWorkRefSchema = z
  .object({
    taskId: boundedIdSchema(ID_MAX_LEN).optional(),
    localWorkKey: boundedIdSchema(ID_MAX_LEN).optional(),
    status: z.enum(["open", "terminal", "revoked"]).optional(),
    mandateScope: boundedIdSchema(128).optional(),
    mandatePolicyRevision: boundedIdSchema(ID_MAX_LEN).optional(),
    ownedByPrincipal: z.boolean().optional(),
  })
  .strict();

const BoundedContextSchema = z
  .object({
    excerpts: z.array(boundedTextSchema(EXCERPT_MAX_LEN)).max(MAX_EXCERPTS).optional(),
    attributes: z
      .record(z.union([boundedTextSchema(ATTR_STR_MAX_LEN), z.number().finite(), z.boolean()]))
      .superRefine((attrs, ctx) => {
        const keys = Object.keys(attrs);
        if (keys.length > MAX_ATTRIBUTES) {
          ctx.addIssue({
            code: z.ZodIssueCode.custom,
            message: `context.attributes exceeds maximum of ${MAX_ATTRIBUTES} entries`,
          });
        }
        for (const key of keys) {
          if (key.length === 0 || key.length > ATTR_KEY_MAX_LEN || !hasNoControlChars(key)) {
            ctx.addIssue({
              code: z.ZodIssueCode.custom,
              message: "invalid context.attributes key",
              path: [key],
            });
          }
          if (FORBIDDEN_CONTEXT_KEYS.has(key)) {
            ctx.addIssue({
              code: z.ZodIssueCode.custom,
              message: `forbidden routing or authority key '${key}' in context.attributes`,
              path: [key],
            });
          }
        }
      })
      .optional(),
  })
  .strict();

const TriggerSchema = z
  .object({
    source: SourceInstanceSchema,
    localEventId: boundedIdSchema(ID_MAX_LEN),
    thread: ThreadRefSchema,
    principal: PrincipalSchema,
    kind: z.enum(["direct_request", "follow_up", "observation"]),
    occurredAt: z
      .string()
      .min(1)
      .max(64)
      .refine((v) => hasNoControlChars(v) && Number.isFinite(Date.parse(v)), "invalid occurredAt timestamp"),
    text: boundedTextSchema(TEXT_MAX_LEN).optional(),
    correction: z.boolean().optional(),
    attributedWork: ExistingWorkRefSchema.optional(),
    threadCandidates: z.array(ExistingWorkRefSchema).max(MAX_THREAD_CANDIDATES).optional(),
    ruleId: boundedIdSchema(128).optional(),
    context: BoundedContextSchema.optional(),
  })
  .strict();

const ProactiveRulePolicySchema = z
  .object({
    ruleId: boundedIdSchema(128),
    mode: z.enum(["observe", "opt_in_action"]),
    allowedScopes: z.array(boundedIdSchema(128)).max(MAX_SCOPES).optional(),
    maxStrength: z.enum(["inferred", "explicit"]).optional(),
  })
  .strict();

const PolicySnapshotSchema = z
  .object({
    revision: boundedIdSchema(ID_MAX_LEN),
    sourceEnabled: z.boolean(),
    principalAuthorized: z.boolean(),
    allowBotActors: z.boolean().optional(),
    revoked: z.boolean().optional(),
    allowedScopes: z.array(boundedIdSchema(128)).max(MAX_SCOPES),
    proactiveRules: z.record(ProactiveRulePolicySchema).optional(),
    assessmentEnabled: z.boolean().optional(),
    workBinding: ExistingWorkRefSchema.nullable().optional(),
  })
  .strict();

const AssessmentProposalSchema = z.discriminatedUnion("decision", [
  z
    .object({
      decision: z.literal("accept"),
      scope: boundedIdSchema(128),
      summary: z
        .string()
        .min(1)
        .max(SUMMARY_MAX_LEN)
        .refine((v) => v.trim().length > 0 && !v.includes("\0"), "invalid summary"),
      strength: z.enum(["explicit", "inferred"]).optional(),
    })
    .strict(),
  z
    .object({
      decision: z.literal("ignore"),
      reason: z
        .string()
        .min(1)
        .max(SUMMARY_MAX_LEN)
        .refine((v) => v.trim().length > 0 && !v.includes("\0"), "invalid reason"),
    })
    .strict(),
  z
    .object({
      decision: z.literal("clarify"),
      reason: z
        .string()
        .min(1)
        .max(SUMMARY_MAX_LEN)
        .refine((v) => v.trim().length > 0 && !v.includes("\0"), "invalid reason"),
    })
    .strict(),
  z
    .object({
      decision: z.literal("unavailable"),
      reason: z
        .string()
        .min(1)
        .max(SUMMARY_MAX_LEN)
        .refine((v) => v.trim().length > 0 && !v.includes("\0"), "invalid reason"),
    })
    .strict(),
]);

const MandateSchema = z
  .object({
    mandateId: boundedIdSchema(128),
    policyRevision: boundedIdSchema(ID_MAX_LEN),
    scope: boundedIdSchema(128),
    strength: z.enum(["explicit", "inferred"]),
    sourceKind: boundedIdSchema(64),
    sourceInstanceId: boundedIdSchema(96),
    principalId: boundedIdSchema(ID_MAX_LEN),
    triggerKind: z.enum(["direct_request", "follow_up", "observation"]),
    ruleId: boundedIdSchema(128).optional(),
    issuedAt: z
      .string()
      .min(1)
      .max(64)
      .refine((v) => hasNoControlChars(v) && Number.isFinite(Date.parse(v)), "invalid issuedAt"),
  })
  .strict();

const InboundEnvelopeSchema = z
  .object({
    version: z.literal(1),
    action: z.enum(["start_work", "follow_up", "correction"]),
    substantive: z.boolean(),
    threadKey: boundedIdSchema(128),
    relationKey: boundedIdSchema(128),
    sourceKind: boundedIdSchema(64),
    sourceInstanceId: boundedIdSchema(96),
    summary: z.string().min(1).max(SUMMARY_MAX_LEN),
    mandate: MandateSchema.optional(),
    admittedScope: boundedIdSchema(128).optional(),
    admittedPolicyRevision: boundedIdSchema(ID_MAX_LEN).optional(),
    context: BoundedContextSchema.optional(),
  })
  .strict();

export interface SuperAgentSourceInstance {
  readonly kind: string;
  readonly instanceId: string;
  readonly selfActorId: string;
  readonly eventSource?: string;
}

export type SuperAgentTriggerKind = "direct_request" | "follow_up" | "observation";

export interface SuperAgentPrincipal {
  readonly actorId: string;
  readonly verified: boolean;
  readonly isBot?: boolean;
}

export interface SuperAgentThreadRef {
  readonly localThreadId: string;
  readonly correlatedThreadIds?: readonly string[];
}

export interface SuperAgentExistingWorkRef {
  readonly taskId?: string;
  readonly localWorkKey?: string;
  readonly status?: "open" | "terminal" | "revoked";
  readonly mandateScope?: string;
  readonly mandatePolicyRevision?: string;
  readonly ownedByPrincipal?: boolean;
}

export interface SuperAgentBoundedContext {
  readonly excerpts?: readonly string[];
  readonly attributes?: Readonly<Record<string, string | number | boolean>>;
}

export interface SuperAgentTrigger {
  readonly source: SuperAgentSourceInstance;
  readonly localEventId: string;
  readonly thread: SuperAgentThreadRef;
  readonly principal: SuperAgentPrincipal;
  readonly kind: SuperAgentTriggerKind;
  readonly occurredAt: string;
  readonly text?: string;
  readonly correction?: boolean;
  readonly attributedWork?: SuperAgentExistingWorkRef;
  readonly threadCandidates?: readonly SuperAgentExistingWorkRef[];
  readonly ruleId?: string;
  readonly context?: SuperAgentBoundedContext;
}

export interface SuperAgentScopedKeys {
  readonly eventId: string;
  readonly dedupKey: string;
  readonly threadKey: string;
  readonly relationKey: string;
  readonly sourceLabel: string;
}

export type SuperAgentProactiveMode = "observe" | "opt_in_action";

export interface SuperAgentProactiveRulePolicy {
  readonly ruleId: string;
  readonly mode: SuperAgentProactiveMode;
  readonly allowedScopes?: readonly string[];
  readonly maxStrength?: "inferred" | "explicit";
}

export interface SuperAgentPolicySnapshot {
  readonly revision: string;
  readonly sourceEnabled: boolean;
  readonly principalAuthorized: boolean;
  readonly allowBotActors?: boolean;
  readonly revoked?: boolean;
  readonly allowedScopes: readonly string[];
  readonly proactiveRules?: Readonly<Record<string, SuperAgentProactiveRulePolicy>>;
  readonly assessmentEnabled?: boolean;
  readonly workBinding?: SuperAgentExistingWorkRef | null;
}

export interface SuperAgentPolicyQuery {
  readonly stage: "pre_gate" | "pre_effect";
  readonly sourceKind: string;
  readonly sourceInstanceId: string;
  readonly sourceLabel: string;
  readonly principalId: string;
  readonly triggerKind: SuperAgentTriggerKind;
  readonly threadKey: string;
  readonly relationKey?: string;
  readonly taskId?: string;
  readonly localWorkKey?: string;
  readonly ruleId?: string;
  readonly scope?: string;
  readonly mandatePolicyRevision?: string;
}

export interface SuperAgentWorkBindingQuery {
  readonly stage: "pre_gate" | "pre_effect";
  readonly sourceKind: string;
  readonly sourceInstanceId: string;
  readonly sourceLabel: string;
  readonly principalId: string;
  readonly threadKey: string;
  readonly relationKey: string;
  readonly taskId?: string;
  readonly localWorkKey?: string;
}

export interface SuperAgentMandate {
  readonly mandateId: string;
  readonly policyRevision: string;
  readonly scope: string;
  readonly strength: "explicit" | "inferred";
  readonly sourceKind: string;
  readonly sourceInstanceId: string;
  readonly principalId: string;
  readonly triggerKind: SuperAgentTriggerKind;
  readonly ruleId?: string;
  readonly issuedAt: string;
}

export interface SuperAgentAssessmentView {
  readonly eventId: string;
  readonly threadKey: string;
  readonly sourceKind: string;
  readonly sourceInstanceId: string;
  readonly triggerKind: SuperAgentTriggerKind;
  readonly occurredAt: string;
  readonly text?: string;
  readonly context?: SuperAgentBoundedContext;
  readonly policyRevision: string;
  readonly permittedScopes: readonly string[];
  readonly maxStrength: "explicit" | "inferred";
  readonly ruleId?: string;
  readonly openCandidateCount: number;
  readonly ambiguous: boolean;
}

export type SuperAgentAssessmentProposal =
  | {
      readonly decision: "accept";
      readonly scope: string;
      readonly summary: string;
      readonly strength?: "explicit" | "inferred";
    }
  | { readonly decision: "ignore"; readonly reason: string }
  | { readonly decision: "clarify"; readonly reason: string }
  | { readonly decision: "unavailable"; readonly reason: string };

export interface SuperAgentAssessor {
  readonly name: string;
  assess(
    view: SuperAgentAssessmentView,
    signal: AbortSignal,
  ): SuperAgentAssessmentProposal | Promise<SuperAgentAssessmentProposal>;
}

export interface SuperAgentEventSubmissionResult {
  readonly duplicate: boolean;
  readonly routingStatus: "PENDING" | "ROUTED" | "IGNORED";
  readonly eventId: string;
  readonly taskId: string | null;
  readonly coalesced?: boolean;
  readonly routedBySubscription?: boolean;
}

export interface SuperAgentIntakeOptions {
  readPolicy(
    query: SuperAgentPolicyQuery,
    signal: AbortSignal,
  ): SuperAgentPolicySnapshot | Promise<SuperAgentPolicySnapshot>;
  resolveWorkBinding?(
    query: SuperAgentWorkBindingQuery,
    signal: AbortSignal,
  ): SuperAgentExistingWorkRef | null | Promise<SuperAgentExistingWorkRef | null>;
  submitEvent(
    event: InboundEvent,
    signal: AbortSignal,
  ): SuperAgentEventSubmissionResult | void | Promise<SuperAgentEventSubmissionResult | void>;
  assessor?: SuperAgentAssessor;
  assessmentTimeoutMs?: number;
  policyTimeoutMs?: number;
  now?: () => Date;
}

export type SuperAgentIntakeDisposition =
  | "accepted"
  | "accepted_follow_up"
  | "duplicate"
  | "observed"
  | "ambiguous"
  | "withheld"
  | "denied"
  | "unavailable";

export interface SuperAgentIntakeOutcome {
  readonly disposition: SuperAgentIntakeDisposition;
  readonly reason: string;
  readonly explanation: string;
  readonly eventId?: string;
  readonly dedupKey?: string;
  readonly threadKey?: string;
  readonly relationKey?: string;
  readonly taskId?: string | null;
  readonly policyRevision?: string;
  readonly mandate?: SuperAgentMandate;
  readonly assessorCalled: boolean;
  readonly routerResult?: SuperAgentEventSubmissionResult;
}

export interface SuperAgentInboundEnvelope {
  readonly version: 1;
  readonly action: "start_work" | "follow_up" | "correction";
  readonly substantive: boolean;
  readonly threadKey: string;
  readonly relationKey: string;
  readonly sourceKind: string;
  readonly sourceInstanceId: string;
  readonly summary: string;
  readonly mandate?: SuperAgentMandate;
  readonly admittedScope?: string;
  readonly admittedPolicyRevision?: string;
  readonly context?: SuperAgentBoundedContext;
}

export interface SuperAgentIntake {
  handle(trigger: SuperAgentTrigger): Promise<SuperAgentIntakeOutcome>;
}

type ValidatedTrigger = z.infer<typeof TriggerSchema>;
type ValidatedWorkRef = z.infer<typeof ExistingWorkRefSchema>;
type PositiveWorkBinding = ValidatedWorkRef & {
  status: "open";
  ownedByPrincipal: true;
  mandateScope: string;
  mandatePolicyRevision: string;
};

interface InFlightEntry {
  promise: Promise<SuperAgentIntakeOutcome>;
  principalId: string;
  fingerprint: string;
}

function sha256Parts(parts: readonly string[]): string {
  return createHash("sha256").update(JSON.stringify(parts)).digest("hex");
}

function deepFreezeClone<T>(value: T): T {
  const cloned = structuredClone(value);
  const freeze = (node: unknown): void => {
    if (node === null || typeof node !== "object") return;
    Object.freeze(node);
    for (const key of Object.keys(node as Record<string, unknown>)) {
      freeze((node as Record<string, unknown>)[key]);
    }
  };
  freeze(cloned);
  return cloned;
}

function resolveSourceLabel(source: SuperAgentSourceInstance): string {
  if (source.eventSource !== undefined) return source.eventSource;
  const derived = `${source.kind}:${source.instanceId}`;
  if (!SOURCE_LABEL_RE.test(derived)) {
    throw new Error("derived source label is invalid; supply an explicit source.eventSource");
  }
  return derived;
}

function deriveRelationKey(
  source: SuperAgentSourceInstance,
  localThreadId: string,
  localWorkOrEventId: string,
): string {
  return `sai_work:${sha256Parts([
    "axon.super_agent.relation.v1",
    source.kind,
    source.instanceId,
    localThreadId,
    localWorkOrEventId,
  ])}`;
}

function sanitizeTimeoutMs(value: number | undefined, name: string): number {
  if (value === undefined) return DEFAULT_TIMEOUT_MS;
  if (!Number.isSafeInteger(value) || value < 1 || value > MAX_TIMEOUT_MS) {
    throw new Error(`${name} must be an integer from 1 through ${MAX_TIMEOUT_MS}`);
  }
  return value;
}

function uniqueStrings(values: readonly string[]): string[] {
  const out: string[] = [];
  const seen = new Set<string>();
  for (const v of values) {
    if (!seen.has(v)) {
      seen.add(v);
      out.push(v);
    }
  }
  return out;
}

function ownProactiveRule(
  policy: SuperAgentPolicySnapshot,
  ruleId: string | undefined,
): SuperAgentProactiveRulePolicy | undefined {
  if (!ruleId || !policy.proactiveRules) return undefined;
  if (!Object.prototype.hasOwnProperty.call(policy.proactiveRules, ruleId)) return undefined;
  const rule = policy.proactiveRules[ruleId];
  return rule && rule.ruleId === ruleId ? rule : undefined;
}

function sanitizeSummary(raw: string | undefined, fallback: string): string {
  const candidate = (raw ?? "").trim() || fallback;
  return candidate.replaceAll("\0", "").slice(0, SUMMARY_MAX_LEN);
}

class TimeoutError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "TimeoutError";
  }
}

async function runWithTimeout<T>(
  timeoutMs: number,
  fn: (signal: AbortSignal) => T | Promise<T>,
  label: string,
): Promise<T> {
  const controller = new AbortController();
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([
      Promise.resolve().then(() => fn(controller.signal)),
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => {
          controller.abort();
          reject(new TimeoutError(`${label} timed out after ${timeoutMs}ms`));
        }, timeoutMs);
      }),
    ]);
  } finally {
    if (timer !== undefined) clearTimeout(timer);
  }
}

function canonicalJson(value: unknown): string {
  if (value === null || typeof value !== "object") {
    return JSON.stringify(value);
  }
  if (Array.isArray(value)) {
    return `[${value.map((item) => (item === undefined ? "null" : canonicalJson(item))).join(",")}]`;
  }
  const record = value as Record<string, unknown>;
  const keys = Object.keys(record)
    .filter((k) => record[k] !== undefined)
    .sort();
  return `{${keys.map((k) => `${JSON.stringify(k)}:${canonicalJson(record[k])}`).join(",")}}`;
}

function bindingIdentityMatches(
  expected: ValidatedWorkRef | undefined,
  actual: ValidatedWorkRef,
): boolean {
  if (expected?.taskId && actual.taskId && expected.taskId !== actual.taskId) return false;
  if (expected?.localWorkKey && actual.localWorkKey && expected.localWorkKey !== actual.localWorkKey) {
    return false;
  }
  return true;
}

function bindingsExactlyMatch(a: ValidatedWorkRef, b: ValidatedWorkRef): boolean {
  return (
    a.taskId === b.taskId &&
    a.localWorkKey === b.localWorkKey &&
    a.status === b.status &&
    a.ownedByPrincipal === b.ownedByPrincipal &&
    a.mandateScope === b.mandateScope &&
    a.mandatePolicyRevision === b.mandatePolicyRevision
  );
}

function computeInFlightFingerprint(
  trigger: ValidatedTrigger,
  keys: SuperAgentScopedKeys,
  relationKey: string,
  policyRevision: string,
  binding?: ValidatedWorkRef,
): string {
  return sha256Parts([
    "axon.super_agent.inflight.v2",
    keys.eventId,
    keys.dedupKey,
    keys.threadKey,
    relationKey,
    keys.sourceLabel,
    canonicalJson(trigger),
    policyRevision,
    canonicalJson(binding ?? null),
  ]);
}

/**
 * Derive stable, collision-resistant, domain-separated keys for a source-scoped trigger.
 * Existing low-level Router keys keep their global semantics; these keys isolate sources
 * without requiring applications to invent ad-hoc global strings.
 */
export function deriveSuperAgentScopedKeys(input: {
  source: SuperAgentSourceInstance;
  localEventId: string;
  localThreadId: string;
  localWorkKey?: string;
}): SuperAgentScopedKeys {
  const source = SourceInstanceSchema.parse(input.source);
  const localEventId = boundedIdSchema(ID_MAX_LEN).parse(input.localEventId);
  const localThreadId = boundedIdSchema(ID_MAX_LEN).parse(input.localThreadId);
  const localWorkKey =
    input.localWorkKey === undefined ? undefined : boundedIdSchema(ID_MAX_LEN).parse(input.localWorkKey);
  const sourceLabel = resolveSourceLabel(source);
  return Object.freeze({
    eventId: `sai_evt:${sha256Parts([
      "axon.super_agent.event.v1",
      source.kind,
      source.instanceId,
      localEventId,
    ])}`,
    dedupKey: `sai_dedup:${sha256Parts([
      "axon.super_agent.dedup.v1",
      source.kind,
      source.instanceId,
      localEventId,
    ])}`,
    threadKey: `sai_thr:${sha256Parts([
      "axon.super_agent.thread.v1",
      source.kind,
      source.instanceId,
      localThreadId,
    ])}`,
    relationKey: deriveRelationKey(source, localThreadId, localWorkKey ?? localEventId),
    sourceLabel,
  });
}

/**
 * Pure read-only parser allowing a WorkPlugin to inspect a validated Super Agent intake
 * envelope on an InboundEvent without hand-parsing payload fields.
 * In `WorkPlugin.matches`, require `env?.action === "start_work" && env.mandate !== undefined`
 * so follow-ups and corrections for terminal tasks never fall through into new task creation.
 */
export function readSuperAgentInboundEnvelope(event: InboundEvent): SuperAgentInboundEnvelope | null {
  if (!event || typeof event !== "object" || !event.payload || typeof event.payload !== "object") {
    return null;
  }
  const raw = (event.payload as Record<string, unknown>).superAgentIntake;
  const parsed = InboundEnvelopeSchema.safeParse(raw);
  if (!parsed.success) return null;
  return deepFreezeClone(parsed.data);
}

/**
 * Creates an optional, vendor-neutral Super Agent intake that separates Source / Trigger /
 * Thread / Policy / Eval (deterministic gate + bounded replaceable assessor) / Mandate while
 * delegating task persistence, routing, assignment, and deduplication to AXON's Router.
 */
export function createSuperAgentIntake(options: SuperAgentIntakeOptions): SuperAgentIntake {
  if (!options || typeof options.readPolicy !== "function" || typeof options.submitEvent !== "function") {
    throw new Error("createSuperAgentIntake requires readPolicy and submitEvent functions");
  }
  if (options.resolveWorkBinding !== undefined && typeof options.resolveWorkBinding !== "function") {
    throw new Error("resolveWorkBinding must be a function when provided");
  }
  const assessmentTimeoutMs = sanitizeTimeoutMs(options.assessmentTimeoutMs, "assessmentTimeoutMs");
  const policyTimeoutMs = sanitizeTimeoutMs(options.policyTimeoutMs, "policyTimeoutMs");
  const nowFn = options.now ?? (() => new Date());
  const assessor = options.assessor;
  if (
    assessor !== undefined &&
    (typeof assessor.name !== "string" || !assessor.name.trim() || typeof assessor.assess !== "function")
  ) {
    throw new Error("assessor must provide a non-empty name and an assess function");
  }

  const inFlight = new Map<string, InFlightEntry>();

  const makeOutcome = (outcome: SuperAgentIntakeOutcome): SuperAgentIntakeOutcome =>
    deepFreezeClone(outcome);

  const readValidatedPolicy = async (
    query: SuperAgentPolicyQuery,
  ): Promise<{ ok: true; policy: SuperAgentPolicySnapshot } | { ok: false; reason: string; explanation: string }> => {
    try {
      const raw = await runWithTimeout(
        policyTimeoutMs,
        (signal) => options.readPolicy(deepFreezeClone(query), signal),
        "policy read",
      );
      const parsed = PolicySnapshotSchema.safeParse(raw);
      if (!parsed.success) {
        return {
          ok: false,
          reason: "policy_unavailable",
          explanation: "Host policy returned an invalid snapshot; failed closed.",
        };
      }
      return { ok: true, policy: parsed.data };
    } catch (err) {
      return {
        ok: false,
        reason: err instanceof TimeoutError ? "policy_timeout" : "policy_unavailable",
        explanation:
          err instanceof TimeoutError
            ? "Host policy lookup timed out; failed closed."
            : "Host policy lookup failed; failed closed.",
      };
    }
  };

  const resolveLiveWorkBinding = async (
    stage: "pre_gate" | "pre_effect",
    trigger: ValidatedTrigger,
    keys: SuperAgentScopedKeys,
    relationKey: string,
  ): Promise<
    | { ok: true; binding: ValidatedWorkRef | undefined }
    | { ok: false; disposition: "withheld" | "unavailable"; reason: string; explanation: string }
  > => {
    const claimed = trigger.attributedWork;
    if (!options.resolveWorkBinding) {
      return { ok: true, binding: claimed };
    }
    try {
      const raw = await runWithTimeout(
        policyTimeoutMs,
        (signal) =>
          options.resolveWorkBinding!(
            deepFreezeClone({
              stage,
              sourceKind: trigger.source.kind,
              sourceInstanceId: trigger.source.instanceId,
              sourceLabel: keys.sourceLabel,
              principalId: trigger.principal.actorId,
              threadKey: keys.threadKey,
              relationKey,
              ...(claimed?.taskId ? { taskId: claimed.taskId } : {}),
              ...(claimed?.localWorkKey ? { localWorkKey: claimed.localWorkKey } : {}),
            }),
            signal,
          ),
        "work binding resolve",
      );
      if (raw === null || raw === undefined) {
        return {
          ok: false,
          disposition: "withheld",
          reason: "incomplete_work_binding",
          explanation: "Host resolver did not return a live work binding; follow-up withheld.",
        };
      }
      const parsed = ExistingWorkRefSchema.safeParse(raw);
      if (!parsed.success) {
        return {
          ok: false,
          disposition: "unavailable",
          reason: "work_binding_unavailable",
          explanation: "Host resolver returned an invalid work binding; failed closed.",
        };
      }
      const resolved = parsed.data;
      if (claimed?.taskId && resolved.taskId && claimed.taskId !== resolved.taskId) {
        return {
          ok: false,
          disposition: "withheld",
          reason: "work_binding_mismatch",
          explanation: "Resolved taskId does not match the attributed follow-up target.",
        };
      }
      if (
        claimed?.localWorkKey &&
        resolved.localWorkKey &&
        claimed.localWorkKey !== resolved.localWorkKey
      ) {
        return {
          ok: false,
          disposition: "withheld",
          reason: "work_binding_mismatch",
          explanation: "Resolved localWorkKey does not match the attributed follow-up target.",
        };
      }
      return { ok: true, binding: resolved };
    } catch (err) {
      return {
        ok: false,
        disposition: "unavailable",
        reason: err instanceof TimeoutError ? "work_binding_timeout" : "work_binding_unavailable",
        explanation:
          err instanceof TimeoutError
            ? "Host work binding lookup timed out; failed closed."
            : "Host work binding lookup failed; failed closed.",
      };
    }
  };

  const checkActorAndPolicyGate = (
    trigger: ValidatedTrigger,
    policy: SuperAgentPolicySnapshot,
    stage: "pre_gate" | "pre_effect",
  ): { ok: true } | { ok: false; disposition: "denied"; reason: string; explanation: string } => {
    if (policy.revoked === true) {
      return {
        ok: false,
        disposition: "denied",
        reason: stage === "pre_effect" ? "policy_revoked_during_assessment" : "policy_revoked",
        explanation:
          stage === "pre_effect"
            ? "Policy was revoked before effect; work was not submitted."
            : "Policy authorization is revoked.",
      };
    }
    if (!policy.sourceEnabled) {
      return {
        ok: false,
        disposition: "denied",
        reason: stage === "pre_effect" ? "source_disabled_during_assessment" : "source_disabled",
        explanation:
          stage === "pre_effect"
            ? "Source instance was disabled before effect; work was not submitted."
            : "Source instance is currently disabled by policy.",
      };
    }
    if (trigger.principal.isBot === true && policy.allowBotActors !== true) {
      return {
        ok: false,
        disposition: "denied",
        reason: stage === "pre_effect" ? "bot_actor_revoked" : "untrusted_bot",
        explanation:
          stage === "pre_effect"
            ? "Bot actor eligibility was withdrawn before effect; work was not submitted."
            : "Bot-originated triggers are denied unless explicitly enabled by policy.",
      };
    }
    if (trigger.kind !== "observation" && !policy.principalAuthorized) {
      return {
        ok: false,
        disposition: "denied",
        reason:
          stage === "pre_effect"
            ? "authorization_revoked_during_assessment"
            : "unauthorized_principal",
        explanation:
          stage === "pre_effect"
            ? "Principal authorization was revoked before effect; work was not submitted."
            : "Principal is not authorized for this source.",
      };
    }
    return { ok: true };
  };

  const evaluateProactivePolicy = (
    policy: SuperAgentPolicySnapshot,
    ruleId: string | undefined,
    stage: "pre_gate" | "pre_effect",
    chosenScope?: string,
    chosenStrength?: "explicit" | "inferred",
  ):
    | { ok: true; allowedScopes: string[]; maxStrength: "explicit" | "inferred" }
    | { ok: false; disposition: "observed" | "withheld"; reason: string; explanation: string } => {
    const rule = ownProactiveRule(policy, ruleId);
    if (!rule) {
      return stage === "pre_effect"
        ? {
            ok: false,
            disposition: "withheld",
            reason: "proactive_rule_revoked_during_assessment",
            explanation: "Proactive rule is no longer present under current policy; work was not submitted.",
          }
        : {
            ok: false,
            disposition: "observed",
            reason: "unsolicited_observation",
            explanation: "No proactive policy rule covers this observation; recorded without starting work.",
          };
    }
    if (rule.mode !== "opt_in_action") {
      return stage === "pre_effect"
        ? {
            ok: false,
            disposition: "withheld",
            reason: "proactive_rule_revoked_during_assessment",
            explanation: "Proactive rule is no longer opted in for action; work was not submitted.",
          }
        : {
            ok: false,
            disposition: "observed",
            reason: "proactive_observe_only",
            explanation: "Proactive rule is in observe mode; no action or assessment was executed.",
          };
    }
    const allowedSet = new Set(policy.allowedScopes);
    const allowedScopes = uniqueStrings(
      rule.allowedScopes ? rule.allowedScopes.filter((s) => allowedSet.has(s)) : policy.allowedScopes,
    );
    if (allowedScopes.length === 0) {
      return {
        ok: false,
        disposition: "withheld",
        reason: stage === "pre_effect" ? "scope_revoked_during_assessment" : "no_permitted_scope",
        explanation:
          stage === "pre_effect"
            ? "Proactive rule no longer permits any scope under current policy."
            : "Proactive rule has no permitted scope under current policy.",
      };
    }
    const maxStrength = rule.maxStrength ?? "inferred";
    if (stage === "pre_effect") {
      if (chosenScope !== undefined && !allowedScopes.includes(chosenScope)) {
        return {
          ok: false,
          disposition: "withheld",
          reason: "scope_revoked_during_assessment",
          explanation: "Selected scope is no longer permitted by the proactive rule.",
        };
      }
      if (maxStrength === "inferred" && chosenStrength === "explicit") {
        return {
          ok: false,
          disposition: "withheld",
          reason: "proactive_strength_revoked_during_assessment",
          explanation: "Proactive rule strength bound tightened before effect; work was not submitted.",
        };
      }
    }
    return { ok: true, allowedScopes, maxStrength };
  };

  const checkExplicitNegativeWorkRef = (
    ref: ValidatedWorkRef,
  ): { ok: true } | { ok: false; disposition: "denied" | "withheld"; reason: string; explanation: string } => {
    if (ref.status === "terminal") {
      return {
        ok: false,
        disposition: "withheld",
        reason: "target_terminal",
        explanation: "Referenced work is already terminal; no new work or follow-up was submitted.",
      };
    }
    if (ref.status === "revoked") {
      return {
        ok: false,
        disposition: "denied",
        reason: "mandate_revoked",
        explanation: "Referenced work mandate has been revoked.",
      };
    }
    if (ref.ownedByPrincipal === false) {
      return {
        ok: false,
        disposition: "denied",
        reason: "unowned_follow_up",
        explanation: "Principal is not authorized to follow up on the referenced work.",
      };
    }
    return { ok: true };
  };

  const verifyPositiveFollowUpBinding = (
    binding: ValidatedWorkRef,
    policy: SuperAgentPolicySnapshot,
    stage: "pre_gate" | "pre_effect",
  ):
    | { ok: true; binding: PositiveWorkBinding }
    | { ok: false; disposition: "denied" | "withheld"; reason: string; explanation: string } => {
    const negative = checkExplicitNegativeWorkRef(binding);
    if (!negative.ok) {
      return negative;
    }
    // Absence is never positive authorization: require explicit live status, ownership,
    // admitted scope, and admitted policy revision alongside a target identifier.
    if (
      (!binding.taskId && !binding.localWorkKey) ||
      binding.status !== "open" ||
      binding.ownedByPrincipal !== true ||
      !binding.mandateScope ||
      !binding.mandatePolicyRevision
    ) {
      return {
        ok: false,
        disposition: "withheld",
        reason: "incomplete_work_binding",
        explanation:
          "Follow-up binding lacks positive open status, ownership, admitted scope, or policy revision.",
      };
    }
    if (binding.mandatePolicyRevision !== policy.revision) {
      return {
        ok: false,
        disposition: "withheld",
        reason: "stale_work_binding",
        explanation: "Follow-up binding policy revision does not match the current policy revision.",
      };
    }
    if (!policy.allowedScopes.includes(binding.mandateScope)) {
      return {
        ok: false,
        disposition: "denied",
        reason: stage === "pre_effect" ? "scope_revoked" : "scope_not_authorized",
        explanation:
          "Current policy does not authorize the work item's admitted scope; permission for chat or a different scope is insufficient.",
      };
    }
    return {
      ok: true,
      binding: binding as PositiveWorkBinding,
    };
  };

  const submitDetachedEvent = async (
    event: InboundEvent,
    baseMeta: {
      eventId: string;
      dedupKey: string;
      threadKey: string;
      relationKey: string;
      policyRevision: string;
      mandate?: SuperAgentMandate;
      assessorCalled: boolean;
    },
    acceptedDisposition: "accepted" | "accepted_follow_up",
    acceptedReason: string,
    acceptedExplanation: string,
    ignoredReason: string,
    ignoredExplanation: string,
  ): Promise<SuperAgentIntakeOutcome> => {
    try {
      const submission = await options.submitEvent(deepFreezeClone(event), new AbortController().signal);
      if (submission === undefined) {
        return makeOutcome({
          disposition: acceptedDisposition,
          reason: acceptedReason,
          explanation: `${acceptedExplanation} Submit callback resolved without a Router receipt; durability and downstream execution are not independently verified by this intake.`,
          eventId: baseMeta.eventId,
          dedupKey: baseMeta.dedupKey,
          threadKey: baseMeta.threadKey,
          relationKey: baseMeta.relationKey,
          policyRevision: baseMeta.policyRevision,
          ...(baseMeta.mandate ? { mandate: baseMeta.mandate } : {}),
          assessorCalled: baseMeta.assessorCalled,
        });
      }
      const routerResult: SuperAgentEventSubmissionResult = {
        duplicate: submission.duplicate,
        routingStatus: submission.routingStatus,
        eventId: submission.eventId,
        taskId: submission.taskId,
        ...(submission.coalesced !== undefined ? { coalesced: submission.coalesced } : {}),
        ...(submission.routedBySubscription !== undefined
          ? { routedBySubscription: submission.routedBySubscription }
          : {}),
      };
      if (submission.duplicate) {
        return makeOutcome({
          disposition: "duplicate",
          reason: "duplicate_event",
          explanation:
            "Event was already accepted or processed by AXON for this authorized caller; no duplicate work started.",
          eventId: baseMeta.eventId,
          dedupKey: baseMeta.dedupKey,
          threadKey: baseMeta.threadKey,
          relationKey: baseMeta.relationKey,
          taskId: submission.taskId,
          policyRevision: baseMeta.policyRevision,
          ...(baseMeta.mandate ? { mandate: baseMeta.mandate } : {}),
          assessorCalled: baseMeta.assessorCalled,
          routerResult,
        });
      }
      if (submission.routingStatus === "IGNORED") {
        return makeOutcome({
          disposition: "withheld",
          reason: ignoredReason,
          explanation: ignoredExplanation,
          eventId: baseMeta.eventId,
          dedupKey: baseMeta.dedupKey,
          threadKey: baseMeta.threadKey,
          relationKey: baseMeta.relationKey,
          taskId: submission.taskId,
          policyRevision: baseMeta.policyRevision,
          ...(baseMeta.mandate ? { mandate: baseMeta.mandate } : {}),
          assessorCalled: baseMeta.assessorCalled,
          routerResult,
        });
      }
      return makeOutcome({
        disposition: acceptedDisposition,
        reason: acceptedReason,
        explanation: acceptedExplanation,
        eventId: baseMeta.eventId,
        dedupKey: baseMeta.dedupKey,
        threadKey: baseMeta.threadKey,
        relationKey: baseMeta.relationKey,
        taskId: submission.taskId,
        policyRevision: baseMeta.policyRevision,
        ...(baseMeta.mandate ? { mandate: baseMeta.mandate } : {}),
        assessorCalled: baseMeta.assessorCalled,
        routerResult,
      });
    } catch {
      return makeOutcome({
        disposition: "unavailable",
        reason: "submission_outcome_uncertain",
        explanation:
          "AXON event submission threw before returning a receipt; delivery outcome is uncertain and non-delivery is not proven. Replay with the same scoped eventId/dedupKey to reconcile safely.",
        eventId: baseMeta.eventId,
        dedupKey: baseMeta.dedupKey,
        threadKey: baseMeta.threadKey,
        relationKey: baseMeta.relationKey,
        policyRevision: baseMeta.policyRevision,
        assessorCalled: baseMeta.assessorCalled,
      });
    }
  };

  const runWithInFlightGuard = async (
    keys: SuperAgentScopedKeys,
    trigger: ValidatedTrigger,
    relationKey: string,
    policyRevision: string,
    binding: ValidatedWorkRef | undefined,
    work: () => Promise<SuperAgentIntakeOutcome>,
  ): Promise<SuperAgentIntakeOutcome> => {
    const fingerprint = computeInFlightFingerprint(
      trigger,
      keys,
      relationKey,
      policyRevision,
      binding,
    );
    const existing = inFlight.get(keys.eventId);
    if (existing) {
      if (existing.principalId !== trigger.principal.actorId || existing.fingerprint !== fingerprint) {
        return makeOutcome({
          disposition: "withheld",
          reason: "conflicting_in_flight_event",
          explanation:
            "A different principal or payload is already in flight under the same scoped event identity.",
          eventId: keys.eventId,
          dedupKey: keys.dedupKey,
          threadKey: keys.threadKey,
          relationKey,
          policyRevision,
          assessorCalled: false,
        });
      }
      const res = await existing.promise;
      if (
        res.disposition === "accepted" ||
        res.disposition === "accepted_follow_up" ||
        res.disposition === "duplicate"
      ) {
        if (res.policyRevision !== policyRevision) {
          return makeOutcome({
            disposition: "withheld",
            reason: "conflicting_in_flight_event",
            explanation:
              "In-flight event resolved under a different policy revision; caller outcome was not reused.",
            eventId: keys.eventId,
            dedupKey: keys.dedupKey,
            threadKey: keys.threadKey,
            relationKey,
            policyRevision,
            assessorCalled: false,
          });
        }
        return makeOutcome({
          disposition: "duplicate",
          reason: "duplicate_in_flight",
          explanation:
            "Identical authorized trigger with the same scoped event identity is already in flight.",
          eventId: keys.eventId,
          dedupKey: keys.dedupKey,
          threadKey: keys.threadKey,
          relationKey,
          taskId: res.taskId ?? null,
          policyRevision: res.policyRevision,
          assessorCalled: false,
        });
      }
      return makeOutcome({
        disposition: res.disposition,
        reason: res.reason,
        explanation: res.explanation,
        eventId: keys.eventId,
        dedupKey: keys.dedupKey,
        threadKey: keys.threadKey,
        relationKey,
        policyRevision: res.policyRevision,
        assessorCalled: false,
      });
    }

    const promise = work();
    inFlight.set(keys.eventId, { promise, principalId: trigger.principal.actorId, fingerprint });
    try {
      return await promise;
    } finally {
      if (inFlight.get(keys.eventId)?.promise === promise) {
        inFlight.delete(keys.eventId);
      }
    }
  };

  return Object.freeze({
    async handle(rawTrigger: SuperAgentTrigger): Promise<SuperAgentIntakeOutcome> {
      const parsed = TriggerSchema.safeParse(rawTrigger);
      if (!parsed.success) {
        return makeOutcome({
          disposition: "denied",
          reason: "invalid_trigger",
          explanation: parsed.error.issues[0]?.message ?? "Trigger failed strict schema validation.",
          assessorCalled: false,
        });
      }
      const trigger = parsed.data;
      let keys: SuperAgentScopedKeys;
      try {
        keys = deriveSuperAgentScopedKeys({
          source: trigger.source,
          localEventId: trigger.localEventId,
          localThreadId: trigger.thread.localThreadId,
          localWorkKey: trigger.attributedWork?.localWorkKey,
        });
      } catch (err) {
        return makeOutcome({
          disposition: "denied",
          reason: "invalid_source_label",
          explanation: err instanceof Error ? err.message : "Invalid source label.",
          assessorCalled: false,
        });
      }

      const baseIds = {
        eventId: keys.eventId,
        dedupKey: keys.dedupKey,
        threadKey: keys.threadKey,
        relationKey: keys.relationKey,
      };

      // 1. Pre-policy deterministic safety checks (ALWAYS before dedup or assessment).
      if (!trigger.principal.verified) {
        return makeOutcome({
          disposition: "denied",
          reason: "untrusted_principal",
          explanation: "Trigger principal was not verified by the source adapter.",
          ...baseIds,
          assessorCalled: false,
        });
      }
      if (trigger.principal.actorId === trigger.source.selfActorId) {
        return makeOutcome({
          disposition: "denied",
          reason: "self_generated",
          explanation: "Self-generated events from the source's own actor identity are ignored.",
          ...baseIds,
          assessorCalled: false,
        });
      }

      const policyQueryBase = {
        sourceKind: trigger.source.kind,
        sourceInstanceId: trigger.source.instanceId,
        sourceLabel: keys.sourceLabel,
        principalId: trigger.principal.actorId,
        triggerKind: trigger.kind,
        threadKey: keys.threadKey,
        ...(trigger.ruleId ? { ruleId: trigger.ruleId } : {}),
      };

      // 2. For attributed follow-ups, obtain a live binding before pre_gate policy check when
      //    resolveWorkBinding is supplied, and pass exact work identity to readPolicy in all modes.
      const isAttributedFollowUp =
        trigger.kind === "follow_up" &&
        (trigger.attributedWork !== undefined || options.resolveWorkBinding !== undefined);
      let resolvedBefore: ValidatedWorkRef | undefined;
      let targetRelationKey = keys.relationKey;
      if (isAttributedFollowUp && options.resolveWorkBinding) {
        const res = await resolveLiveWorkBinding("pre_gate", trigger, keys, keys.relationKey);
        if (!res.ok) {
          return makeOutcome({
            disposition: res.disposition,
            reason: res.reason,
            explanation: res.explanation,
            ...baseIds,
            assessorCalled: false,
          });
        }
        resolvedBefore = res.binding;
        if (resolvedBefore?.localWorkKey) {
          targetRelationKey = deriveRelationKey(
            trigger.source,
            trigger.thread.localThreadId,
            resolvedBefore.localWorkKey,
          );
        }
      }

      const preGateWorkRef = resolvedBefore ?? trigger.attributedWork;
      const preGate = await readValidatedPolicy({
        stage: "pre_gate",
        ...policyQueryBase,
        ...(isAttributedFollowUp ? { relationKey: targetRelationKey } : {}),
        ...(preGateWorkRef?.taskId ? { taskId: preGateWorkRef.taskId } : {}),
        ...(preGateWorkRef?.localWorkKey ? { localWorkKey: preGateWorkRef.localWorkKey } : {}),
        ...(preGateWorkRef?.mandateScope ? { scope: preGateWorkRef.mandateScope } : {}),
        ...(preGateWorkRef?.mandatePolicyRevision
          ? { mandatePolicyRevision: preGateWorkRef.mandatePolicyRevision }
          : {}),
      });
      if (!preGate.ok) {
        return makeOutcome({
          disposition: "unavailable",
          reason: preGate.reason,
          explanation: preGate.explanation,
          eventId: keys.eventId,
          dedupKey: keys.dedupKey,
          threadKey: keys.threadKey,
          relationKey: targetRelationKey,
          assessorCalled: false,
        });
      }
      const policyBefore = preGate.policy;
      const actorGate = checkActorAndPolicyGate(trigger, policyBefore, "pre_gate");
      if (!actorGate.ok) {
        return makeOutcome({
          disposition: actorGate.disposition,
          reason: actorGate.reason,
          explanation: actorGate.explanation,
          eventId: keys.eventId,
          dedupKey: keys.dedupKey,
          threadKey: keys.threadKey,
          relationKey: targetRelationKey,
          policyRevision: policyBefore.revision,
          assessorCalled: false,
        });
      }

      // 3. Follow-up handling: coherent live binding + scope + revision checks at BOTH boundaries.
      if (trigger.kind === "follow_up") {
        if (isAttributedFollowUp) {
          let liveBefore: ValidatedWorkRef;
          if (options.resolveWorkBinding) {
            liveBefore = resolvedBefore!;
            if (policyBefore.workBinding !== undefined) {
              if (policyBefore.workBinding === null) {
                return makeOutcome({
                  disposition: "withheld",
                  reason: "incomplete_work_binding",
                  explanation: "Host policy did not return a live work binding; follow-up withheld.",
                  eventId: keys.eventId,
                  dedupKey: keys.dedupKey,
                  threadKey: keys.threadKey,
                  relationKey: targetRelationKey,
                  policyRevision: policyBefore.revision,
                  assessorCalled: false,
                });
              }
              if (!bindingsExactlyMatch(liveBefore, policyBefore.workBinding)) {
                return makeOutcome({
                  disposition: "withheld",
                  reason: "work_binding_mismatch",
                  explanation:
                    "Host policy workBinding disagrees with resolveWorkBinding at pre_gate; follow-up withheld.",
                  eventId: keys.eventId,
                  dedupKey: keys.dedupKey,
                  threadKey: keys.threadKey,
                  relationKey: targetRelationKey,
                  policyRevision: policyBefore.revision,
                  assessorCalled: false,
                });
              }
            }
          } else {
            // Atomic single-call host boundary: static trigger.attributedWork alone is never live proof.
            if (policyBefore.workBinding === undefined) {
              const claimedNegative = trigger.attributedWork
                ? checkExplicitNegativeWorkRef(trigger.attributedWork)
                : { ok: true as const };
              if (!claimedNegative.ok) {
                return makeOutcome({
                  disposition: claimedNegative.disposition,
                  reason: claimedNegative.reason,
                  explanation: claimedNegative.explanation,
                  eventId: keys.eventId,
                  dedupKey: keys.dedupKey,
                  threadKey: keys.threadKey,
                  relationKey: targetRelationKey,
                  policyRevision: policyBefore.revision,
                  ...(trigger.attributedWork?.taskId ? { taskId: trigger.attributedWork.taskId } : {}),
                  assessorCalled: false,
                });
              }
              return makeOutcome({
                disposition: "withheld",
                reason: "live_work_binding_required",
                explanation:
                  "Static attributedWork metadata cannot establish a live work binding; supply resolveWorkBinding or return workBinding from readPolicy.",
                eventId: keys.eventId,
                dedupKey: keys.dedupKey,
                threadKey: keys.threadKey,
                relationKey: targetRelationKey,
                policyRevision: policyBefore.revision,
                ...(trigger.attributedWork?.taskId ? { taskId: trigger.attributedWork.taskId } : {}),
                assessorCalled: false,
              });
            }
            if (policyBefore.workBinding === null) {
              return makeOutcome({
                disposition: "withheld",
                reason: "incomplete_work_binding",
                explanation: "Host policy did not return a live work binding; follow-up withheld.",
                eventId: keys.eventId,
                dedupKey: keys.dedupKey,
                threadKey: keys.threadKey,
                relationKey: targetRelationKey,
                policyRevision: policyBefore.revision,
                assessorCalled: false,
              });
            }
            if (!bindingIdentityMatches(trigger.attributedWork, policyBefore.workBinding)) {
              return makeOutcome({
                disposition: "withheld",
                reason: "work_binding_mismatch",
                explanation: "Policy workBinding identity does not match the attributed follow-up target.",
                eventId: keys.eventId,
                dedupKey: keys.dedupKey,
                threadKey: keys.threadKey,
                relationKey: targetRelationKey,
                policyRevision: policyBefore.revision,
                assessorCalled: false,
              });
            }
            liveBefore = policyBefore.workBinding;
            if (liveBefore.localWorkKey) {
              targetRelationKey = deriveRelationKey(
                trigger.source,
                trigger.thread.localThreadId,
                liveBefore.localWorkKey,
              );
            }
          }

          const checkBefore = verifyPositiveFollowUpBinding(liveBefore, policyBefore, "pre_gate");
          if (!checkBefore.ok) {
            return makeOutcome({
              disposition: checkBefore.disposition,
              reason: checkBefore.reason,
              explanation: checkBefore.explanation,
              eventId: keys.eventId,
              dedupKey: keys.dedupKey,
              threadKey: keys.threadKey,
              relationKey: targetRelationKey,
              policyRevision: policyBefore.revision,
              ...(liveBefore.taskId ? { taskId: liveBefore.taskId } : {}),
              assessorCalled: false,
            });
          }
          const bindingBefore = checkBefore.binding;

          return runWithInFlightGuard(
            keys,
            trigger,
            targetRelationKey,
            policyBefore.revision,
            bindingBefore,
            async () => {
              // At pre_effect, ALWAYS read policy FIRST with exact work identity. When
              // resolveWorkBinding is supplied, resolve the live binding AFTER awaiting
              // readPolicy so any mutation during that callback is caught before submission.
              const preEffect = await readValidatedPolicy({
                stage: "pre_effect",
                ...policyQueryBase,
                relationKey: targetRelationKey,
                ...(bindingBefore.taskId ? { taskId: bindingBefore.taskId } : {}),
                ...(bindingBefore.localWorkKey ? { localWorkKey: bindingBefore.localWorkKey } : {}),
                scope: bindingBefore.mandateScope,
                mandatePolicyRevision: bindingBefore.mandatePolicyRevision,
              });
              if (!preEffect.ok) {
                return makeOutcome({
                  disposition: "unavailable",
                  reason: preEffect.reason,
                  explanation: preEffect.explanation,
                  eventId: keys.eventId,
                  dedupKey: keys.dedupKey,
                  threadKey: keys.threadKey,
                  relationKey: targetRelationKey,
                  policyRevision: policyBefore.revision,
                  assessorCalled: false,
                });
              }
              const policyAfter = preEffect.policy;
              const actorAfter = checkActorAndPolicyGate(trigger, policyAfter, "pre_effect");
              if (!actorAfter.ok) {
                return makeOutcome({
                  disposition: actorAfter.disposition,
                  reason: actorAfter.reason,
                  explanation: actorAfter.explanation,
                  eventId: keys.eventId,
                  dedupKey: keys.dedupKey,
                  threadKey: keys.threadKey,
                  relationKey: targetRelationKey,
                  policyRevision: policyAfter.revision,
                  assessorCalled: false,
                });
              }
              if (policyAfter.revision !== policyBefore.revision) {
                return makeOutcome({
                  disposition: "withheld",
                  reason: "policy_changed",
                  explanation: "Policy revision changed before submitting the follow-up; withheld for re-evaluation.",
                  eventId: keys.eventId,
                  dedupKey: keys.dedupKey,
                  threadKey: keys.threadKey,
                  relationKey: targetRelationKey,
                  policyRevision: policyAfter.revision,
                  assessorCalled: false,
                });
              }

              let bindingAfterRaw: ValidatedWorkRef;
              if (options.resolveWorkBinding) {
                const liveAfter = await resolveLiveWorkBinding(
                  "pre_effect",
                  trigger,
                  keys,
                  targetRelationKey,
                );
                if (!liveAfter.ok) {
                  return makeOutcome({
                    disposition: liveAfter.disposition,
                    reason: liveAfter.reason,
                    explanation: liveAfter.explanation,
                    eventId: keys.eventId,
                    dedupKey: keys.dedupKey,
                    threadKey: keys.threadKey,
                    relationKey: targetRelationKey,
                    policyRevision: policyAfter.revision,
                    assessorCalled: false,
                  });
                }
                bindingAfterRaw = liveAfter.binding!;
                if (policyAfter.workBinding !== undefined) {
                  if (policyAfter.workBinding === null) {
                    return makeOutcome({
                      disposition: "withheld",
                      reason: "incomplete_work_binding",
                      explanation: "Host policy did not return a live work binding at pre_effect; follow-up withheld.",
                      eventId: keys.eventId,
                      dedupKey: keys.dedupKey,
                      threadKey: keys.threadKey,
                      relationKey: targetRelationKey,
                      policyRevision: policyAfter.revision,
                      assessorCalled: false,
                    });
                  }
                  if (!bindingsExactlyMatch(bindingAfterRaw, policyAfter.workBinding)) {
                    return makeOutcome({
                      disposition: "withheld",
                      reason: "work_binding_mismatch",
                      explanation:
                        "Host policy workBinding disagrees with resolveWorkBinding at pre_effect; follow-up withheld.",
                      eventId: keys.eventId,
                      dedupKey: keys.dedupKey,
                      threadKey: keys.threadKey,
                      relationKey: targetRelationKey,
                      policyRevision: policyAfter.revision,
                      assessorCalled: false,
                    });
                  }
                }
              } else {
                if (policyAfter.workBinding === undefined) {
                  return makeOutcome({
                    disposition: "withheld",
                    reason: "live_work_binding_required",
                    explanation:
                      "Host policy omitted workBinding at pre_effect; follow-up withheld without a fresh live binding.",
                    eventId: keys.eventId,
                    dedupKey: keys.dedupKey,
                    threadKey: keys.threadKey,
                    relationKey: targetRelationKey,
                    policyRevision: policyAfter.revision,
                    assessorCalled: false,
                  });
                }
                if (policyAfter.workBinding === null) {
                  return makeOutcome({
                    disposition: "withheld",
                    reason: "incomplete_work_binding",
                    explanation: "Host policy did not return a live work binding at pre_effect; follow-up withheld.",
                    eventId: keys.eventId,
                    dedupKey: keys.dedupKey,
                    threadKey: keys.threadKey,
                    relationKey: targetRelationKey,
                    policyRevision: policyAfter.revision,
                    assessorCalled: false,
                  });
                }
                if (!bindingIdentityMatches(trigger.attributedWork, policyAfter.workBinding)) {
                  return makeOutcome({
                    disposition: "withheld",
                    reason: "work_binding_mismatch",
                    explanation: "Policy workBinding identity does not match the attributed follow-up target.",
                    eventId: keys.eventId,
                    dedupKey: keys.dedupKey,
                    threadKey: keys.threadKey,
                    relationKey: targetRelationKey,
                    policyRevision: policyAfter.revision,
                    assessorCalled: false,
                  });
                }
                bindingAfterRaw = policyAfter.workBinding;
              }

              const checkAfter = verifyPositiveFollowUpBinding(bindingAfterRaw, policyAfter, "pre_effect");
              if (!checkAfter.ok) {
                return makeOutcome({
                  disposition: checkAfter.disposition,
                  reason: checkAfter.reason,
                  explanation: checkAfter.explanation,
                  eventId: keys.eventId,
                  dedupKey: keys.dedupKey,
                  threadKey: keys.threadKey,
                  relationKey: targetRelationKey,
                  policyRevision: policyAfter.revision,
                  assessorCalled: false,
                });
              }
              const bindingAfter = checkAfter.binding;
              if (
                bindingAfter.taskId !== bindingBefore.taskId ||
                bindingAfter.localWorkKey !== bindingBefore.localWorkKey ||
                bindingAfter.mandateScope !== bindingBefore.mandateScope ||
                bindingAfter.mandatePolicyRevision !== bindingBefore.mandatePolicyRevision
              ) {
                return makeOutcome({
                  disposition: "withheld",
                  reason: "work_binding_changed",
                  explanation: "Live work binding changed before effect; follow-up withheld.",
                  eventId: keys.eventId,
                  dedupKey: keys.dedupKey,
                  threadKey: keys.threadKey,
                  relationKey: targetRelationKey,
                  policyRevision: policyAfter.revision,
                  assessorCalled: false,
                });
              }

              const subscriptionKey = bindingAfter.taskId ?? targetRelationKey;
              const isCorrection = trigger.correction === true;
              const summary = sanitizeSummary(trigger.text, isCorrection ? "correction" : "follow_up");
              const envelope: SuperAgentInboundEnvelope = {
                version: 1,
                action: isCorrection ? "correction" : "follow_up",
                substantive: isCorrection,
                threadKey: keys.threadKey,
                relationKey: targetRelationKey,
                sourceKind: trigger.source.kind,
                sourceInstanceId: trigger.source.instanceId,
                summary,
                admittedScope: bindingAfter.mandateScope,
                admittedPolicyRevision: bindingAfter.mandatePolicyRevision,
                ...(trigger.context ? { context: trigger.context } : {}),
              };
              const event: InboundEvent = {
                eventId: keys.eventId,
                source: keys.sourceLabel,
                kind: isCorrection ? "super_agent.correction" : "super_agent.follow_up",
                occurredAt: trigger.occurredAt,
                dedupKey: keys.dedupKey,
                subscriptionKey,
                ...(trigger.text !== undefined ? { rawText: trigger.text } : {}),
                payload: { superAgentIntake: envelope },
              };
              return submitDetachedEvent(
                event,
                {
                  eventId: keys.eventId,
                  dedupKey: keys.dedupKey,
                  threadKey: keys.threadKey,
                  relationKey: targetRelationKey,
                  policyRevision: policyAfter.revision,
                  assessorCalled: false,
                },
                "accepted_follow_up",
                isCorrection ? "attributed_correction" : "attributed_follow_up",
                isCorrection
                  ? "Correction routed directly to the attributed task without invoking assessment."
                  : "Follow-up routed directly to the attributed task without invoking assessment.",
                "stale_or_ignored_follow_up",
                "Follow-up was ignored by AXON (for example, target task is already terminal or missing).",
              );
            },
          );
        }

        // Unattributed follow-up: never guess or treat ambient thread as standing authority.
        const candidates = trigger.threadCandidates ?? [];
        const openCandidates = candidates.filter(
          (c) => (c.status ?? "open") === "open" && c.ownedByPrincipal !== false,
        );
        const unownedCandidates = candidates.filter((c) => c.ownedByPrincipal === false);
        const revokedCandidates = candidates.filter((c) => c.status === "revoked");
        const terminalCandidates = candidates.filter((c) => c.status === "terminal");

        if (openCandidates.length > 1 && assessor && policyBefore.assessmentEnabled !== false) {
          return runWithInFlightGuard(keys, trigger, keys.relationKey, policyBefore.revision, undefined, async () => {
            const view: SuperAgentAssessmentView = {
              eventId: keys.eventId,
              threadKey: keys.threadKey,
              sourceKind: trigger.source.kind,
              sourceInstanceId: trigger.source.instanceId,
              triggerKind: "follow_up",
              occurredAt: trigger.occurredAt,
              ...(trigger.text !== undefined ? { text: trigger.text } : {}),
              ...(trigger.context ? { context: trigger.context } : {}),
              policyRevision: policyBefore.revision,
              permittedScopes: [],
              maxStrength: "inferred",
              openCandidateCount: openCandidates.length,
              ambiguous: true,
            };
            try {
              const rawProposal = await runWithTimeout(
                assessmentTimeoutMs,
                (signal) => assessor.assess(deepFreezeClone(view), signal),
                `assessor '${assessor.name}'`,
              );
              const parsed = AssessmentProposalSchema.safeParse(rawProposal);
              if (!parsed.success) {
                return makeOutcome({
                  disposition: "withheld",
                  reason: "invalid_assessment_proposal",
                  explanation: "Assessor returned an invalid proposal or disallowed authority/routing fields.",
                  ...baseIds,
                  policyRevision: policyBefore.revision,
                  assessorCalled: true,
                });
              }
              if (parsed.data.decision === "accept") {
                return makeOutcome({
                  disposition: "withheld",
                  reason: "invalid_assessment_proposal",
                  explanation: "Assessor cannot bind or start work for an unattributed follow-up.",
                  ...baseIds,
                  policyRevision: policyBefore.revision,
                  assessorCalled: true,
                });
              }
              if (parsed.data.decision === "ignore") {
                return makeOutcome({
                  disposition: "withheld",
                  reason: "assessor_ignored",
                  explanation: parsed.data.reason,
                  ...baseIds,
                  policyRevision: policyBefore.revision,
                  assessorCalled: true,
                });
              }
              if (parsed.data.decision === "unavailable") {
                return makeOutcome({
                  disposition: "unavailable",
                  reason: "assessor_unavailable",
                  explanation: parsed.data.reason,
                  ...baseIds,
                  policyRevision: policyBefore.revision,
                  assessorCalled: true,
                });
              }
              return makeOutcome({
                disposition: "ambiguous",
                reason: "ambiguous_thread_target",
                explanation: parsed.data.reason,
                ...baseIds,
                policyRevision: policyBefore.revision,
                assessorCalled: true,
              });
            } catch (err) {
              return makeOutcome({
                disposition: "unavailable",
                reason: err instanceof TimeoutError ? "assessment_timeout" : "assessment_failed",
                explanation:
                  err instanceof TimeoutError
                    ? "Assessment timed out; no task binding was guessed."
                    : "Assessment failed; no task binding was guessed.",
                ...baseIds,
                policyRevision: policyBefore.revision,
                assessorCalled: true,
              });
            }
          });
        }

        if (openCandidates.length >= 1) {
          return makeOutcome({
            disposition: "ambiguous",
            reason: "ambiguous_thread_target",
            explanation:
              "Follow-up lacks explicit work attribution; ambient thread context is not treated as standing authority.",
            ...baseIds,
            policyRevision: policyBefore.revision,
            assessorCalled: false,
          });
        }
        if (unownedCandidates.length > 0) {
          return makeOutcome({
            disposition: "denied",
            reason: "unowned_follow_up",
            explanation: "Follow-up matches only work not owned by this principal.",
            ...baseIds,
            policyRevision: policyBefore.revision,
            assessorCalled: false,
          });
        }
        if (revokedCandidates.length > 0) {
          return makeOutcome({
            disposition: "denied",
            reason: "mandate_revoked",
            explanation: "Follow-up matches only revoked work.",
            ...baseIds,
            policyRevision: policyBefore.revision,
            assessorCalled: false,
          });
        }
        if (terminalCandidates.length > 0) {
          return makeOutcome({
            disposition: "withheld",
            reason: "target_terminal",
            explanation: "Follow-up matches only terminal work; no new task was created.",
            ...baseIds,
            policyRevision: policyBefore.revision,
            assessorCalled: false,
          });
        }
        return makeOutcome({
          disposition: "ambiguous",
          reason: "ambiguous_thread_target",
          explanation: "Follow-up has no explicit target work attribution; withheld without creating a new task.",
          ...baseIds,
          policyRevision: policyBefore.revision,
          assessorCalled: false,
        });
      }

      // 4. Gate direct requests vs proactive observations.
      let permittedScopes: string[];
      let maxStrength: "explicit" | "inferred";
      if (trigger.kind === "observation") {
        const proactive = evaluateProactivePolicy(policyBefore, trigger.ruleId, "pre_gate");
        if (!proactive.ok) {
          return makeOutcome({
            disposition: proactive.disposition,
            reason: proactive.reason,
            explanation: proactive.explanation,
            ...baseIds,
            policyRevision: policyBefore.revision,
            assessorCalled: false,
          });
        }
        permittedScopes = proactive.allowedScopes;
        maxStrength = proactive.maxStrength;
      } else {
        permittedScopes = uniqueStrings(policyBefore.allowedScopes);
        if (permittedScopes.length === 0) {
          return makeOutcome({
            disposition: "denied",
            reason: "no_permitted_scope",
            explanation: "Policy grants no permitted scopes for this request.",
            ...baseIds,
            policyRevision: policyBefore.revision,
            assessorCalled: false,
          });
        }
        maxStrength = "explicit";
      }

      // 5. Enter in-flight dedup ONLY after this caller passed its own trust & policy gates.
      return runWithInFlightGuard(keys, trigger, keys.relationKey, policyBefore.revision, undefined, async () => {
        let assessorCalled = false;
        let chosenScope: string;
        let chosenStrength: "explicit" | "inferred";
        let chosenSummary: string;

        if (assessor && policyBefore.assessmentEnabled !== false) {
          assessorCalled = true;
          const openCandidateCount = (trigger.threadCandidates ?? []).filter(
            (c) => (c.status ?? "open") === "open",
          ).length;
          const view: SuperAgentAssessmentView = {
            eventId: keys.eventId,
            threadKey: keys.threadKey,
            sourceKind: trigger.source.kind,
            sourceInstanceId: trigger.source.instanceId,
            triggerKind: trigger.kind,
            occurredAt: trigger.occurredAt,
            ...(trigger.text !== undefined ? { text: trigger.text } : {}),
            ...(trigger.context ? { context: trigger.context } : {}),
            policyRevision: policyBefore.revision,
            permittedScopes,
            maxStrength,
            ...(trigger.ruleId ? { ruleId: trigger.ruleId } : {}),
            openCandidateCount,
            ambiguous: false,
          };
          let proposal: SuperAgentAssessmentProposal;
          try {
            const raw = await runWithTimeout(
              assessmentTimeoutMs,
              (signal) => assessor.assess(deepFreezeClone(view), signal),
              `assessor '${assessor.name}'`,
            );
            const parsed = AssessmentProposalSchema.safeParse(raw);
            if (!parsed.success) {
              return makeOutcome({
                disposition: "withheld",
                reason: "invalid_assessment_proposal",
                explanation:
                  "Assessor returned an invalid proposal or attempted to supply forbidden authority/routing fields.",
                ...baseIds,
                policyRevision: policyBefore.revision,
                assessorCalled,
              });
            }
            proposal = parsed.data;
          } catch (err) {
            return makeOutcome({
              disposition: "unavailable",
              reason: err instanceof TimeoutError ? "assessment_timeout" : "assessment_failed",
              explanation:
                err instanceof TimeoutError
                  ? "Assessment timed out; no work was admitted."
                  : "Assessment failed; no work was admitted.",
              ...baseIds,
              policyRevision: policyBefore.revision,
              assessorCalled,
            });
          }

          if (proposal.decision === "ignore") {
            return makeOutcome({
              disposition: "withheld",
              reason: "assessor_ignored",
              explanation: proposal.reason,
              ...baseIds,
              policyRevision: policyBefore.revision,
              assessorCalled,
            });
          }
          if (proposal.decision === "clarify") {
            return makeOutcome({
              disposition: "ambiguous",
              reason: "assessor_clarify",
              explanation: proposal.reason,
              ...baseIds,
              policyRevision: policyBefore.revision,
              assessorCalled,
            });
          }
          if (proposal.decision === "unavailable") {
            return makeOutcome({
              disposition: "unavailable",
              reason: "assessor_unavailable",
              explanation: proposal.reason,
              ...baseIds,
              policyRevision: policyBefore.revision,
              assessorCalled,
            });
          }
          if (!permittedScopes.includes(proposal.scope)) {
            return makeOutcome({
              disposition: "withheld",
              reason: "proposal_scope_not_permitted",
              explanation: "Assessor proposed a scope outside the permitted policy scopes.",
              ...baseIds,
              policyRevision: policyBefore.revision,
              assessorCalled,
            });
          }
          const proposedStrength = proposal.strength ?? maxStrength;
          if (maxStrength === "inferred" && proposedStrength === "explicit") {
            return makeOutcome({
              disposition: "withheld",
              reason: "proposal_strength_exceeds_policy",
              explanation: "Assessor attempted to elevate an inferred observation mandate to explicit.",
              ...baseIds,
              policyRevision: policyBefore.revision,
              assessorCalled,
            });
          }
          chosenScope = proposal.scope;
          chosenStrength = proposedStrength;
          chosenSummary = sanitizeSummary(proposal.summary, "super-agent request");
        } else {
          if (permittedScopes.length !== 1) {
            return makeOutcome({
              disposition: "ambiguous",
              reason: "scope_requires_assessment",
              explanation:
                "Multiple permitted scopes exist and no assessor is enabled to select a single scope.",
              ...baseIds,
              policyRevision: policyBefore.revision,
              assessorCalled: false,
            });
          }
          chosenScope = permittedScopes[0];
          chosenStrength = maxStrength;
          chosenSummary = sanitizeSummary(trigger.text, trigger.ruleId ?? "super-agent request");
        }

        // 6. Mandatory post-wait policy revalidation before issuing mandate or submitting work.
        const preEffect = await readValidatedPolicy({
          stage: "pre_effect",
          ...policyQueryBase,
          scope: chosenScope,
        });
        if (!preEffect.ok) {
          return makeOutcome({
            disposition: "unavailable",
            reason: preEffect.reason,
            explanation: preEffect.explanation,
            ...baseIds,
            policyRevision: policyBefore.revision,
            assessorCalled,
          });
        }
        const policyAfter = preEffect.policy;
        const actorAfter = checkActorAndPolicyGate(trigger, policyAfter, "pre_effect");
        if (!actorAfter.ok) {
          return makeOutcome({
            disposition: actorAfter.disposition,
            reason: actorAfter.reason,
            explanation: actorAfter.explanation,
            ...baseIds,
            policyRevision: policyAfter.revision,
            assessorCalled,
          });
        }
        if (policyAfter.revision !== policyBefore.revision) {
          return makeOutcome({
            disposition: "withheld",
            reason: "policy_changed_during_assessment",
            explanation: "Policy revision changed during assessment; result withheld for fresh evaluation.",
            ...baseIds,
            policyRevision: policyAfter.revision,
            assessorCalled,
          });
        }
        if (!policyAfter.allowedScopes.includes(chosenScope)) {
          return makeOutcome({
            disposition: "withheld",
            reason: "scope_revoked_during_assessment",
            explanation: "Selected scope is no longer allowed by current policy.",
            ...baseIds,
            policyRevision: policyAfter.revision,
            assessorCalled,
          });
        }
        if (trigger.kind === "observation") {
          const proactiveAfter = evaluateProactivePolicy(
            policyAfter,
            trigger.ruleId,
            "pre_effect",
            chosenScope,
            chosenStrength,
          );
          if (!proactiveAfter.ok) {
            return makeOutcome({
              disposition: proactiveAfter.disposition,
              reason: proactiveAfter.reason,
              explanation: proactiveAfter.explanation,
              ...baseIds,
              policyRevision: policyAfter.revision,
              assessorCalled,
            });
          }
        }

        // 7. Mint immutable deterministic Mandate and submit detached event to AXON Router.
        const issuedAt = nowFn().toISOString();
        const mandate: SuperAgentMandate = Object.freeze({
          mandateId: `mnd_${sha256Parts([
            "axon.super_agent.mandate.v1",
            keys.eventId,
            policyAfter.revision,
            chosenScope,
            chosenStrength,
            trigger.principal.actorId,
          ]).slice(0, 32)}`,
          policyRevision: policyAfter.revision,
          scope: chosenScope,
          strength: chosenStrength,
          sourceKind: trigger.source.kind,
          sourceInstanceId: trigger.source.instanceId,
          principalId: trigger.principal.actorId,
          triggerKind: trigger.kind,
          ...(trigger.ruleId ? { ruleId: trigger.ruleId } : {}),
          issuedAt,
        });

        const envelope: SuperAgentInboundEnvelope = {
          version: 1,
          action: "start_work",
          substantive: true,
          threadKey: keys.threadKey,
          relationKey: keys.relationKey,
          sourceKind: trigger.source.kind,
          sourceInstanceId: trigger.source.instanceId,
          summary: chosenSummary,
          mandate,
          ...(trigger.context ? { context: trigger.context } : {}),
        };
        const event: InboundEvent = {
          eventId: keys.eventId,
          source: keys.sourceLabel,
          kind: trigger.kind === "observation" ? "super_agent.observation" : "super_agent.request",
          occurredAt: trigger.occurredAt,
          dedupKey: keys.dedupKey,
          subscriptionKey: keys.relationKey,
          ...(trigger.text !== undefined ? { rawText: trigger.text } : {}),
          payload: { superAgentIntake: envelope },
        };

        return submitDetachedEvent(
          event,
          {
            eventId: keys.eventId,
            dedupKey: keys.dedupKey,
            threadKey: keys.threadKey,
            relationKey: keys.relationKey,
            policyRevision: policyAfter.revision,
            mandate,
            assessorCalled,
          },
          "accepted",
          trigger.kind === "observation" ? "proactive_opt_in_accepted" : "direct_request_accepted",
          trigger.kind === "observation"
            ? "Opt-in proactive observation passed policy gate, assessment, and revalidation."
            : "Authorized direct request passed policy gate, assessment, and revalidation.",
          "router_ignored",
          "AXON Router ignored the submitted event; no task was created.",
        );
      });
    },
  });
}
