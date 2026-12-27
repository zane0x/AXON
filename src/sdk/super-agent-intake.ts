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
}

export interface SuperAgentPolicyQuery {
  readonly stage: "pre_gate" | "pre_effect";
  readonly sourceKind: string;
  readonly sourceInstanceId: string;
  readonly sourceLabel: string;
  readonly principalId: string;
  readonly triggerKind: SuperAgentTriggerKind;
  readonly threadKey: string;
  readonly ruleId?: string;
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
  readonly context?: SuperAgentBoundedContext;
}

export interface SuperAgentIntake {
  handle(trigger: SuperAgentTrigger): Promise<SuperAgentIntakeOutcome>;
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
  const assessmentTimeoutMs = sanitizeTimeoutMs(options.assessmentTimeoutMs, "assessmentTimeoutMs");
  const policyTimeoutMs = sanitizeTimeoutMs(options.policyTimeoutMs, "policyTimeoutMs");
  const nowFn = options.now ?? (() => new Date());
  const assessor = options.assessor;
  if (assessor !== undefined && (typeof assessor.name !== "string" || !assessor.name.trim() || typeof assessor.assess !== "function")) {
    throw new Error("assessor must provide a non-empty name and an assess function");
  }

  const inFlight = new Map<string, Promise<SuperAgentIntakeOutcome>>();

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
          explanation: acceptedExplanation,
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
          explanation: "Event was already accepted or processed by AXON; no duplicate work started.",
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
        reason: "submission_failed",
        explanation: "AXON event submission failed; no acceptance recorded.",
        eventId: baseMeta.eventId,
        dedupKey: baseMeta.dedupKey,
        threadKey: baseMeta.threadKey,
        relationKey: baseMeta.relationKey,
        policyRevision: baseMeta.policyRevision,
        assessorCalled: baseMeta.assessorCalled,
      });
    }
  };

  const evaluateTrigger = async (
    trigger: z.infer<typeof TriggerSchema>,
    keys: SuperAgentScopedKeys,
  ): Promise<SuperAgentIntakeOutcome> => {
    const baseIds = {
      eventId: keys.eventId,
      dedupKey: keys.dedupKey,
      threadKey: keys.threadKey,
      relationKey: keys.relationKey,
    };

    // 1. Pre-policy deterministic safety checks (zero assessor calls).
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

    // 2. Pre-gate policy read.
    const policyQueryBase = {
      sourceKind: trigger.source.kind,
      sourceInstanceId: trigger.source.instanceId,
      sourceLabel: keys.sourceLabel,
      principalId: trigger.principal.actorId,
      triggerKind: trigger.kind,
      threadKey: keys.threadKey,
      ...(trigger.ruleId ? { ruleId: trigger.ruleId } : {}),
    };
    const preGate = await readValidatedPolicy({ stage: "pre_gate", ...policyQueryBase });
    if (!preGate.ok) {
      return makeOutcome({
        disposition: "unavailable",
        reason: preGate.reason,
        explanation: preGate.explanation,
        ...baseIds,
        assessorCalled: false,
      });
    }
    const policyBefore = preGate.policy;
    if (!policyBefore.sourceEnabled) {
      return makeOutcome({
        disposition: "denied",
        reason: "source_disabled",
        explanation: "Source instance is currently disabled by policy.",
        ...baseIds,
        policyRevision: policyBefore.revision,
        assessorCalled: false,
      });
    }
    if (policyBefore.revoked === true) {
      return makeOutcome({
        disposition: "denied",
        reason: "policy_revoked",
        explanation: "Policy authorization is revoked.",
        ...baseIds,
        policyRevision: policyBefore.revision,
        assessorCalled: false,
      });
    }
    if (trigger.principal.isBot === true && policyBefore.allowBotActors !== true) {
      return makeOutcome({
        disposition: "denied",
        reason: "untrusted_bot",
        explanation: "Bot-originated triggers are denied unless explicitly enabled by policy.",
        ...baseIds,
        policyRevision: policyBefore.revision,
        assessorCalled: false,
      });
    }

    // 3. Fast attributed follow-ups & explicit ambiguity/terminal/revoked/unowned handling.
    if (trigger.kind === "follow_up") {
      if (!policyBefore.principalAuthorized) {
        return makeOutcome({
          disposition: "denied",
          reason: "unauthorized_principal",
          explanation: "Principal is not authorized to send follow-ups on this source.",
          ...baseIds,
          policyRevision: policyBefore.revision,
          assessorCalled: false,
        });
      }

      const attr = trigger.attributedWork;
      if (attr) {
        if (attr.status === "terminal") {
          return makeOutcome({
            disposition: "withheld",
            reason: "target_terminal",
            explanation: "Referenced work is already terminal; no new work or follow-up was submitted.",
            ...baseIds,
            taskId: attr.taskId ?? null,
            policyRevision: policyBefore.revision,
            assessorCalled: false,
          });
        }
        if (attr.status === "revoked") {
          return makeOutcome({
            disposition: "denied",
            reason: "mandate_revoked",
            explanation: "Referenced work mandate has been revoked.",
            ...baseIds,
            taskId: attr.taskId ?? null,
            policyRevision: policyBefore.revision,
            assessorCalled: false,
          });
        }
        if (attr.ownedByPrincipal === false) {
          return makeOutcome({
            disposition: "denied",
            reason: "unowned_follow_up",
            explanation: "Principal is not authorized to follow up on the referenced work.",
            ...baseIds,
            taskId: attr.taskId ?? null,
            policyRevision: policyBefore.revision,
            assessorCalled: false,
          });
        }
        if (attr.taskId || attr.localWorkKey) {
          const targetRelationKey = attr.localWorkKey
            ? deriveRelationKey(trigger.source, trigger.thread.localThreadId, attr.localWorkKey)
            : keys.relationKey;
          const subscriptionKey = attr.taskId ?? targetRelationKey;
          const preEffect = await readValidatedPolicy({ stage: "pre_effect", ...policyQueryBase });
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
          if (policyAfter.revoked === true) {
            return makeOutcome({
              disposition: "denied",
              reason: "policy_revoked",
              explanation: "Policy authorization was revoked before submitting the follow-up.",
              eventId: keys.eventId,
              dedupKey: keys.dedupKey,
              threadKey: keys.threadKey,
              relationKey: targetRelationKey,
              policyRevision: policyAfter.revision,
              assessorCalled: false,
            });
          }
          if (!policyAfter.sourceEnabled) {
            return makeOutcome({
              disposition: "denied",
              reason: "source_disabled",
              explanation: "Source instance was disabled before submitting the follow-up.",
              eventId: keys.eventId,
              dedupKey: keys.dedupKey,
              threadKey: keys.threadKey,
              relationKey: targetRelationKey,
              policyRevision: policyAfter.revision,
              assessorCalled: false,
            });
          }
          if (!policyAfter.principalAuthorized) {
            return makeOutcome({
              disposition: "denied",
              reason: "authorization_revoked",
              explanation: "Principal authorization was revoked before submitting the follow-up.",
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
        }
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
      const rule = ownProactiveRule(policyBefore, trigger.ruleId);
      if (!rule) {
        return makeOutcome({
          disposition: "observed",
          reason: "unsolicited_observation",
          explanation: "No proactive policy rule covers this observation; recorded without starting work.",
          ...baseIds,
          policyRevision: policyBefore.revision,
          assessorCalled: false,
        });
      }
      if (rule.mode !== "opt_in_action") {
        return makeOutcome({
          disposition: "observed",
          reason: "proactive_observe_only",
          explanation: "Proactive rule is in observe mode; no action or assessment was executed.",
          ...baseIds,
          policyRevision: policyBefore.revision,
          assessorCalled: false,
        });
      }
      const allowedSet = new Set(policyBefore.allowedScopes);
      permittedScopes = uniqueStrings(
        rule.allowedScopes ? rule.allowedScopes.filter((s) => allowedSet.has(s)) : policyBefore.allowedScopes,
      );
      if (permittedScopes.length === 0) {
        return makeOutcome({
          disposition: "withheld",
          reason: "no_permitted_scope",
          explanation: "Proactive rule has no permitted scope under current policy.",
          ...baseIds,
          policyRevision: policyBefore.revision,
          assessorCalled: false,
        });
      }
      maxStrength = rule.maxStrength ?? "inferred";
    } else {
      if (!policyBefore.principalAuthorized) {
        return makeOutcome({
          disposition: "denied",
          reason: "unauthorized_principal",
          explanation: "Principal is not authorized to originate work on this source.",
          ...baseIds,
          policyRevision: policyBefore.revision,
          assessorCalled: false,
        });
      }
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

    // 5. Optional bounded, replaceable assessment (never allowed to alter actor/thread/authority/binding/destination).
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
    const preEffect = await readValidatedPolicy({ stage: "pre_effect", ...policyQueryBase });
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
    if (policyAfter.revoked === true) {
      return makeOutcome({
        disposition: "denied",
        reason: "policy_revoked_during_assessment",
        explanation: "Policy was revoked before effect; work was not submitted.",
        ...baseIds,
        policyRevision: policyAfter.revision,
        assessorCalled,
      });
    }
    if (!policyAfter.sourceEnabled) {
      return makeOutcome({
        disposition: "denied",
        reason: "source_disabled_during_assessment",
        explanation: "Source instance was disabled before effect; work was not submitted.",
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
    if (trigger.kind === "direct_request" && !policyAfter.principalAuthorized) {
      return makeOutcome({
        disposition: "denied",
        reason: "authorization_revoked_during_assessment",
        explanation: "Principal authorization was revoked during assessment; work was not submitted.",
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
      const ruleAfter = ownProactiveRule(policyAfter, trigger.ruleId);
      if (!ruleAfter || ruleAfter.mode !== "opt_in_action") {
        return makeOutcome({
          disposition: "withheld",
          reason: "proactive_rule_revoked_during_assessment",
          explanation: "Proactive rule is no longer opted in for action; work was not submitted.",
          ...baseIds,
          policyRevision: policyAfter.revision,
          assessorCalled,
        });
      }
      if (ruleAfter.allowedScopes && !ruleAfter.allowedScopes.includes(chosenScope)) {
        return makeOutcome({
          disposition: "withheld",
          reason: "scope_revoked_during_assessment",
          explanation: "Selected scope is no longer permitted by the proactive rule.",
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

      const existing = inFlight.get(keys.eventId);
      if (existing) {
        const res = await existing;
        return makeOutcome({
          disposition: "duplicate",
          reason: "duplicate_in_flight",
          explanation: "Concurrent trigger with the same scoped event identity is already in flight.",
          eventId: keys.eventId,
          dedupKey: keys.dedupKey,
          threadKey: keys.threadKey,
          relationKey: keys.relationKey,
          taskId: res.taskId ?? null,
          policyRevision: res.policyRevision,
          assessorCalled: false,
        });
      }

      const promise = evaluateTrigger(trigger, keys);
      inFlight.set(keys.eventId, promise);
      try {
        return await promise;
      } finally {
        if (inFlight.get(keys.eventId) === promise) {
          inFlight.delete(keys.eventId);
        }
      }
    },
  });
}
