import crypto from "node:crypto";
import { z } from "zod";

export const EVENT_TRIAGE_DEFAULT_MAX_LEASE_TTL_MS = 24 * 60 * 60 * 1000;
export const EVENT_TRIAGE_HARD_MAX_LEASE_TTL_MS = 7 * 24 * 60 * 60 * 1000;
export const EVENT_TRIAGE_MAX_PAYLOAD_BYTES = 64 * 1024;
export const EVENT_TRIAGE_MAX_REQUEST_ENVELOPE_BYTES = 128 * 1024;
export const EVENT_TRIAGE_MAX_RECEIPTS_PER_SCOPE = 100_000;
export const EVENT_TRIAGE_MAX_EVIDENCE_PER_CYCLE = 10_000;
export const EVENT_TRIAGE_MAX_INSPECT_EVIDENCE = 200;

const NO_CONTROL_CHARS = /^[^\u0000-\u001f\u007f]+$/;
const SCOPE_OR_HOLDER_ID = /^[A-Za-z0-9][A-Za-z0-9_.:/-]{0,127}$/;
const OPERATION_ID = /^[A-Za-z0-9][A-Za-z0-9_.:/-]{0,159}$/;
const ATTR_KEY = /^[^\u0000-\u001f\u007f]{1,64}$/;

const IsoDateTimeSchema = z
  .string()
  .datetime({ offset: true })
  .refine((value) => Number.isFinite(Date.parse(value)), "invalid ISO timestamp")
  .transform((value) => new Date(value).toISOString());

export const TriageScopeIdSchema = z.string().regex(SCOPE_OR_HOLDER_ID, "invalid scopeId");
export const TriageHolderIdSchema = z.string().regex(SCOPE_OR_HOLDER_ID, "invalid holderId");
export const TriageOperationIdSchema = z.string().regex(OPERATION_ID, "invalid operationId");
export const TriageFingerprintSchema = z
  .string()
  .trim()
  .min(1)
  .max(256)
  .regex(NO_CONTROL_CHARS, "fingerprint must not contain control characters");
export const TriageEventIdSchema = z
  .string()
  .trim()
  .min(1)
  .max(256)
  .regex(NO_CONTROL_CHARS, "eventId must not contain control characters");
export const TriageDedupKeySchema = z
  .string()
  .trim()
  .min(1)
  .max(256)
  .regex(NO_CONTROL_CHARS, "dedupKey must not contain control characters");
export const TriageTaskIdSchema = z
  .string()
  .trim()
  .min(1)
  .max(160)
  .regex(NO_CONTROL_CHARS, "taskId must not contain control characters");

const TriageRevisionAttributeValueSchema = z.union([
  z.string().max(256),
  z.number().finite(),
  z.boolean(),
  z.null(),
]);

const FORBIDDEN_TRIAGE_KEYS = new Set(["__proto__", "constructor", "prototype"]);

export const TriageRevisionMetadataSchema = z
  .object({
    revisionId: z
      .string()
      .trim()
      .min(1)
      .max(128)
      .regex(NO_CONTROL_CHARS, "revisionId must not contain control characters"),
    sourceRevision: z
      .string()
      .trim()
      .min(1)
      .max(128)
      .regex(NO_CONTROL_CHARS, "sourceRevision must not contain control characters")
      .optional(),
    observedAt: IsoDateTimeSchema.optional(),
    attributes: z
      .record(
        z.string().regex(ATTR_KEY).refine((k) => !FORBIDDEN_TRIAGE_KEYS.has(k), "forbidden attribute key"),
        TriageRevisionAttributeValueSchema,
      )
      .refine((obj) => Object.keys(obj).length <= 16, "at most 16 revision attributes allowed")
      .optional(),
  })
  .strict()
  .superRefine((rev, ctx) => {
    try {
      canonicalTriageJson(rev, EVENT_TRIAGE_MAX_PAYLOAD_BYTES);
    } catch (err) {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        message: err instanceof Error ? err.message : "invalid revision metadata",
      });
    }
  });
export type TriageRevisionMetadata = z.infer<typeof TriageRevisionMetadataSchema>;

/**
 * Deterministic canonical JSON serialization for hashing and equality checks.
 * Throws when encountering non-JSON values or cycles.
 */
export function canonicalTriageJson(value: unknown, maxBytes = EVENT_TRIAGE_MAX_PAYLOAD_BYTES): string {
  const seen = new WeakSet<object>();

  const normalize = (node: unknown): unknown => {
    if (node === null || typeof node === "boolean" || typeof node === "string") {
      return node;
    }
    if (typeof node === "number") {
      if (!Number.isFinite(node)) {
        throw new Error("non-finite number is not allowed in triage payload");
      }
      return Object.is(node, -0) ? 0 : node;
    }
    if (Array.isArray(node)) {
      if (seen.has(node)) throw new Error("circular reference in triage payload");
      seen.add(node);
      try {
        return node.map((item) => {
          if (item === undefined) throw new Error("undefined array element in triage payload");
          return normalize(item);
        });
      } finally {
        seen.delete(node);
      }
    }
    if (typeof node === "object") {
      const proto = Object.getPrototypeOf(node);
      if (proto !== Object.prototype && proto !== null) {
        throw new Error("non-plain object is not allowed in triage payload");
      }
      if (seen.has(node as object)) throw new Error("circular reference in triage payload");
      seen.add(node as object);
      try {
        const sorted: Record<string, unknown> = {};
        for (const key of Object.keys(node as Record<string, unknown>).sort()) {
          if (key === "__proto__" || key === "constructor" || key === "prototype") {
            throw new Error(`forbidden key '${key}' in triage payload`);
          }
          const v = (node as Record<string, unknown>)[key];
          if (v !== undefined) {
            sorted[key] = normalize(v);
          }
        }
        return sorted;
      } finally {
        seen.delete(node as object);
      }
    }
    throw new Error(`unsupported value type '${typeof node}' in triage payload`);
  };

  const json = JSON.stringify(normalize(value));
  if (Buffer.byteLength(json, "utf8") > maxBytes) {
    throw new Error(`triage canonical payload exceeds ${maxBytes} bytes`);
  }
  return json;
}

export function sha256Hex(input: string): string {
  return crypto.createHash("sha256").update(input, "utf8").digest("hex");
}

export function canonicalTriageHash(value: unknown, maxBytes = EVENT_TRIAGE_MAX_PAYLOAD_BYTES): string {
  return sha256Hex(canonicalTriageJson(value, maxBytes));
}

const BoundedPayloadSchema = z
  .record(z.unknown())
  .default({})
  .superRefine((obj, ctx) => {
    try {
      canonicalTriageJson(obj, EVENT_TRIAGE_MAX_PAYLOAD_BYTES);
    } catch (err) {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        message: err instanceof Error ? err.message : "invalid payload",
      });
    }
  });

export const TriageEventInputSchema = z
  .object({
    eventId: TriageEventIdSchema,
    source: z.string().trim().min(1).max(128).regex(NO_CONTROL_CHARS),
    kind: z.string().trim().min(1).max(128).regex(NO_CONTROL_CHARS),
    occurredAt: IsoDateTimeSchema,
    dedupKey: TriageDedupKeySchema.optional(),
    summary: z.string().max(1000).optional(),
    payload: BoundedPayloadSchema,
    rawText: z.string().max(8000).optional(),
  })
  .strict();
export type TriageEventInput = z.infer<typeof TriageEventInputSchema>;

export const TriagePreviewEventInputSchema = z
  .object({
    eventId: TriageEventIdSchema.optional(),
    source: z.string().trim().min(1).max(128).regex(NO_CONTROL_CHARS),
    kind: z.string().trim().min(1).max(128).regex(NO_CONTROL_CHARS),
    occurredAt: IsoDateTimeSchema.optional(),
    dedupKey: TriageDedupKeySchema.optional(),
    summary: z.string().max(1000).optional(),
    payload: BoundedPayloadSchema,
    rawText: z.string().max(8000).optional(),
  })
  .strict();
export type TriagePreviewEventInput = z.infer<typeof TriagePreviewEventInputSchema>;

export const TriageLeaseFenceSchema = z
  .object({
    holderId: TriageHolderIdSchema,
    fencingToken: z.number().int().positive().max(Number.MAX_SAFE_INTEGER),
  })
  .strict();
export type TriageLeaseFence = z.infer<typeof TriageLeaseFenceSchema>;

export const TriageAcquireLeaseSpecSchema = z
  .object({
    holderId: TriageHolderIdSchema,
    ttlMs: z.number().int().positive().max(EVENT_TRIAGE_HARD_MAX_LEASE_TTL_MS),
  })
  .strict();
export type TriageAcquireLeaseSpec = z.infer<typeof TriageAcquireLeaseSpecSchema>;

export const EventTriagePreviewRequestSchema = z
  .object({
    scopeId: TriageScopeIdSchema,
    fingerprint: TriageFingerprintSchema,
    event: TriagePreviewEventInputSchema,
    revision: TriageRevisionMetadataSchema.optional(),
    expectedTaskId: TriageTaskIdSchema.optional(),
    leaseFence: TriageLeaseFenceSchema.optional(),
  })
  .strict();
export type EventTriagePreviewRequest = z.input<typeof EventTriagePreviewRequestSchema>;

export const EventTriageRouteRequestSchema = z
  .object({
    scopeId: TriageScopeIdSchema,
    fingerprint: TriageFingerprintSchema,
    event: TriageEventInputSchema,
    revision: TriageRevisionMetadataSchema.optional(),
    expectedTaskId: TriageTaskIdSchema.optional(),
    leaseFence: TriageLeaseFenceSchema.optional(),
    acquireLease: TriageAcquireLeaseSpecSchema.optional(),
  })
  .strict();
export type EventTriageRouteRequest = z.input<typeof EventTriageRouteRequestSchema>;

export const EventTriageInspectRequestSchema = z
  .object({
    scopeId: TriageScopeIdSchema,
    fingerprint: TriageFingerprintSchema,
    includeEvidence: z.boolean().optional(),
    evidenceLimit: z.number().int().min(1).max(EVENT_TRIAGE_MAX_INSPECT_EVIDENCE).optional(),
  })
  .strict();
export type EventTriageInspectRequest = z.input<typeof EventTriageInspectRequestSchema>;

export const EventTriageReceiptQuerySchema = z
  .object({
    scopeId: TriageScopeIdSchema,
    eventId: TriageEventIdSchema.optional(),
    dedupKey: TriageDedupKeySchema.optional(),
  })
  .strict()
  .refine((v) => (v.eventId !== undefined) !== (v.dedupKey !== undefined), {
    message: "supply exactly one of eventId or dedupKey",
  });
export type EventTriageReceiptQuery = z.input<typeof EventTriageReceiptQuerySchema>;

export const TriageLeaseAcquireRequestSchema = z
  .object({
    scopeId: TriageScopeIdSchema,
    fingerprint: TriageFingerprintSchema,
    taskId: TriageTaskIdSchema.optional(),
    holderId: TriageHolderIdSchema,
    ttlMs: z.number().int().positive().max(EVENT_TRIAGE_HARD_MAX_LEASE_TTL_MS),
  })
  .strict();
export type TriageLeaseAcquireRequest = z.input<typeof TriageLeaseAcquireRequestSchema>;

export const TriageLeaseRenewRequestSchema = z
  .object({
    scopeId: TriageScopeIdSchema,
    fingerprint: TriageFingerprintSchema,
    taskId: TriageTaskIdSchema.optional(),
    holderId: TriageHolderIdSchema,
    fencingToken: z.number().int().positive().max(Number.MAX_SAFE_INTEGER),
    ttlMs: z.number().int().positive().max(EVENT_TRIAGE_HARD_MAX_LEASE_TTL_MS),
  })
  .strict();
export type TriageLeaseRenewRequest = z.input<typeof TriageLeaseRenewRequestSchema>;

export const TriageLeaseReleaseRequestSchema = z
  .object({
    scopeId: TriageScopeIdSchema,
    fingerprint: TriageFingerprintSchema,
    taskId: TriageTaskIdSchema.optional(),
    holderId: TriageHolderIdSchema,
    fencingToken: z.number().int().positive().max(Number.MAX_SAFE_INTEGER),
  })
  .strict();
export type TriageLeaseReleaseRequest = z.input<typeof TriageLeaseReleaseRequestSchema>;

export const TriageOperationStateSchema = z.enum([
  "in_flight",
  "completed",
  "failed",
  "cancelled",
  "not_started",
  "unknown",
]);
export type TriageOperationObservedState = z.infer<typeof TriageOperationStateSchema>;

export const TriageOperationRecordRequestSchema = z
  .object({
    scopeId: TriageScopeIdSchema,
    fingerprint: TriageFingerprintSchema,
    taskId: TriageTaskIdSchema.optional(),
    holderId: TriageHolderIdSchema,
    fencingToken: z.number().int().positive().max(Number.MAX_SAFE_INTEGER),
    operationId: TriageOperationIdSchema,
    state: z.enum(["in_flight", "completed", "failed", "cancelled", "not_started"]),
    attemptId: TriageTaskIdSchema.optional(),
    detail: z.string().max(1000).optional(),
  })
  .strict();
export type TriageOperationRecordRequest = z.input<typeof TriageOperationRecordRequestSchema>;

export const TriageOperationQueryRequestSchema = z
  .object({
    scopeId: TriageScopeIdSchema,
    fingerprint: TriageFingerprintSchema,
    taskId: TriageTaskIdSchema.optional(),
    operationId: TriageOperationIdSchema.optional(),
  })
  .strict();
export type TriageOperationQueryRequest = z.input<typeof TriageOperationQueryRequestSchema>;

export const TriageLeaseTakeoverRequestSchema = z
  .object({
    scopeId: TriageScopeIdSchema,
    fingerprint: TriageFingerprintSchema,
    taskId: TriageTaskIdSchema.optional(),
    newHolderId: TriageHolderIdSchema,
    expectedFencingToken: z.number().int().positive().max(Number.MAX_SAFE_INTEGER),
    expectedOperationId: TriageOperationIdSchema.optional(),
    ttlMs: z.number().int().positive().max(EVENT_TRIAGE_HARD_MAX_LEASE_TTL_MS),
    reconnect: z.boolean().optional(),
  })
  .strict();
export type TriageLeaseTakeoverRequest = z.input<typeof TriageLeaseTakeoverRequestSchema>;

export type EventTriageAuthAction =
  | "preview"
  | "inspect"
  | "read_receipt"
  | "create_goal"
  | "adopt"
  | "acquire_lease"
  | "renew_lease"
  | "release_lease"
  | "record_operation"
  | "query_operation"
  | "takeover_lease";

export interface EventTriageAuthorityContext {
  readonly scopeId: string;
  readonly fingerprint: string;
  readonly action: EventTriageAuthAction;
  readonly taskId?: string;
  readonly cycleId?: string;
  readonly cycleNumber?: number;
  readonly holderId?: string;
  readonly fencingToken?: number;
  readonly operationId?: string;
  readonly eventId?: string;
  readonly dedupKey?: string;
}

export interface TriageOperationInspectContext {
  readonly scopeId: string;
  readonly fingerprint: string;
  readonly taskId: string;
  readonly cycleId: string;
  readonly cycleNumber: number;
  readonly holderId: string;
  readonly fencingToken: number;
  readonly operationId: string;
  readonly attemptId: string | null;
  readonly goalClosed: boolean;
  readonly leaseExpired: boolean;
}

export interface TriageOperationInspectOutcome {
  readonly state: TriageOperationObservedState;
  readonly detail?: string;
}

export interface EventTriagePolicy {
  /**
   * Synchronous, fail-closed host authority check evaluated on every call
   * (and re-evaluated inside commit transactions). Return literal `true` to allow.
   */
  authorize(ctx: EventTriageAuthorityContext): boolean;
  /**
   * Optional read-only operation probe invoked outside SQLite write transactions
   * when querying an in-flight operation not backed by an AXON attemptId.
   * Must never trigger side effects or execute/retry work.
   */
  inspectOperation?(
    ctx: TriageOperationInspectContext,
  ): TriageOperationInspectOutcome | Promise<TriageOperationInspectOutcome>;
  /** Maximum allowed lease TTL in ms (clamped to hard ceiling of 7 days). */
  readonly maxLeaseTtlMs?: number;
  /** Maximum durable receipts retained per scope before returning `capacity`. */
  readonly maxReceiptsPerScope?: number;
  /** Maximum evidence records retained per cycle before returning `capacity`. */
  readonly maxEvidencePerCycle?: number;
}

// ── Persisted Record Shapes ──────────────────────────────────────────────────

export interface EventTriageKeyCounters {
  scopeId: string;
  fingerprint: string;
  lastCycle: number;
  lastFencingToken: number;
  updatedAt: string;
}

export interface EventTriageCycleRecord {
  cycleId: string;
  scopeId: string;
  fingerprint: string;
  taskId: string;
  cycleNumber: number;
  active: boolean;
  initialRevisionJson: string | null;
  latestRevisionJson: string | null;
  evidenceCount: number;
  createdAt: string;
  updatedAt: string;
  closedAt: string | null;
  closedStatus: string | null;
}

export interface EventTriageEvidenceRecord {
  evidenceId: string;
  cycleId: string;
  scopeId: string;
  fingerprint: string;
  taskId: string;
  eventId: string;
  dedupKey: string | null;
  source: string;
  kind: string;
  occurredAt: string;
  summary: string | null;
  revisionJson: string | null;
  payloadSha256: string;
  fencingToken: number | null;
  holderId: string | null;
  recordedAt: string;
}

export interface EventTriageReceiptRecord {
  scopeId: string;
  eventId: string;
  dedupKey: string | null;
  fingerprint: string;
  requestSha256: string;
  outcome: "created" | "adopted";
  cycleId: string;
  cycleNumber: number;
  taskId: string;
  evidenceId: string;
  inputVersion: number;
  fencingToken: number | null;
  recordedAt: string;
}

export type EventTriageLeaseState = "active" | "released" | "closed";

export interface EventTriageLeaseRecord {
  cycleId: string;
  scopeId: string;
  fingerprint: string;
  taskId: string;
  fencingToken: number;
  holderId: string;
  state: EventTriageLeaseState;
  acquiredAt: string;
  renewedAt: string;
  expiresAt: string;
  expiresAtMs: number;
  inFlightOpId: string | null;
  inFlightOpState: TriageOperationObservedState | null;
  inFlightAttemptId: string | null;
  inFlightOpDetail: string | null;
  lastQueriedOpId: string | null;
  lastQueriedOutcome: TriageOperationObservedState | null;
  lastQueriedAt: string | null;
  updatedAt: string;
}

export interface EventTriageStore {
  writeTransaction<T>(fn: () => T): T;
  clock(nowMs: number, observe: boolean): number;
  getKeyCounters(scopeId: string, fingerprint: string): EventTriageKeyCounters | undefined;
  advanceCycle(scopeId: string, fingerprint: string, nowIso: string): number;
  advanceFencingToken(scopeId: string, fingerprint: string, nowIso: string): number;
  getActiveCycle(scopeId: string, fingerprint: string): EventTriageCycleRecord | undefined;
  getLatestCycle(scopeId: string, fingerprint: string): EventTriageCycleRecord | undefined;
  getCycleByTaskId(taskId: string): EventTriageCycleRecord | undefined;
  insertCycle(record: EventTriageCycleRecord): void;
  updateCycleEvidence(cycleId: string, latestRevisionJson: string | null, evidenceCount: number, updatedAt: string): void;
  insertEvidence(record: EventTriageEvidenceRecord): void;
  listEvidenceByCycle(cycleId: string, limit: number): EventTriageEvidenceRecord[];
  countReceiptsByScope(scopeId: string): number;
  getReceiptByEventId(scopeId: string, eventId: string): EventTriageReceiptRecord | undefined;
  getReceiptByDedupKey(scopeId: string, dedupKey: string): EventTriageReceiptRecord | undefined;
  insertReceipt(record: EventTriageReceiptRecord): void;
  getLeaseByCycleId(cycleId: string): EventTriageLeaseRecord | undefined;
  getLeaseByTaskId(taskId: string): EventTriageLeaseRecord | undefined;
  upsertLease(record: EventTriageLeaseRecord): void;
  updateLease(
    cycleId: string,
    patch: Partial<
      Pick<
        EventTriageLeaseRecord,
        | "fencingToken"
        | "holderId"
        | "state"
        | "acquiredAt"
        | "renewedAt"
        | "expiresAt"
        | "expiresAtMs"
        | "inFlightOpId"
        | "inFlightOpState"
        | "inFlightAttemptId"
        | "inFlightOpDetail"
        | "lastQueriedOpId"
        | "lastQueriedOutcome"
        | "lastQueriedAt"
        | "updatedAt"
      >
    >,
  ): void;
}

// ── Public Projection & Result Types ─────────────────────────────────────────

export interface TriageLeaseView {
  readonly cycleId: string;
  readonly taskId: string;
  readonly holderId: string;
  readonly fencingToken: number;
  readonly state: EventTriageLeaseState;
  readonly expired: boolean;
  readonly acquiredAt: string;
  readonly renewedAt: string;
  readonly expiresAt: string;
  readonly inFlightOperation: {
    readonly operationId: string;
    readonly state: TriageOperationObservedState;
    readonly attemptId: string | null;
    readonly detail: string | null;
    readonly lastQueriedOutcome: TriageOperationObservedState | null;
    readonly lastQueriedAt: string | null;
  } | null;
}

export interface TriageEvidenceView {
  readonly evidenceId: string;
  readonly eventId: string;
  readonly dedupKey: string | null;
  readonly source: string;
  readonly kind: string;
  readonly occurredAt: string;
  readonly summary: string | null;
  readonly revision: TriageRevisionMetadata | null;
  readonly payloadSha256: string;
  readonly fencingToken: number | null;
  readonly holderId: string | null;
  readonly recordedAt: string;
}

export interface TriageGoalSummary {
  readonly taskId: string;
  readonly cycleId: string;
  readonly cycleNumber: number;
  readonly active: boolean;
  readonly taskStatus: string;
  readonly phase: string;
  readonly inputVersion: number;
  readonly evidenceCount: number;
  readonly initialRevision: TriageRevisionMetadata | null;
  readonly latestRevision: TriageRevisionMetadata | null;
  readonly createdAt: string;
  readonly updatedAt: string;
  readonly closedAt: string | null;
  readonly closedStatus: string | null;
}

export interface TriageReceiptView {
  readonly scopeId: string;
  readonly eventId: string;
  readonly dedupKey: string | null;
  readonly fingerprint: string;
  readonly outcome: "created" | "adopted";
  readonly cycleId: string;
  readonly cycleNumber: number;
  readonly taskId: string;
  readonly evidenceId: string;
  readonly inputVersion: number;
  readonly fencingToken: number | null;
  readonly recordedAt: string;
}

export type EventTriagePreviewDecision =
  | "adopt_existing"
  | "start_new_cycle"
  | "duplicate_event"
  | "conflict"
  | "no_matching_plugin";

export type EventTriagePreviewResult =
  | {
      readonly status: "preview";
      readonly mode: "preview";
      readonly readOnly: true;
      readonly decision: EventTriagePreviewDecision;
      readonly scopeId: string;
      readonly fingerprint: string;
      readonly wouldCreateGoal: boolean;
      readonly wouldIncrementInputVersion: false;
      readonly nextCycleNumber?: number;
      readonly activeGoal?: TriageGoalSummary;
      readonly lease?: TriageLeaseView;
      readonly previousClosedCycle?: TriageGoalSummary;
      readonly existingReceipt?: TriageReceiptView;
      readonly reason?: string;
    }
  | {
      readonly status: "disabled" | "invalid" | "denied";
      readonly reason?: string;
    };

export type EventTriageRouteResult =
  | {
      readonly status: "routed";
      readonly mode: "live";
      readonly outcome: "created" | "adopted";
      readonly duplicate: boolean;
      readonly scopeId: string;
      readonly fingerprint: string;
      readonly taskId: string;
      readonly cycleId: string;
      readonly cycleNumber: number;
      readonly evidenceId: string;
      readonly inputVersion: number;
      readonly latestRevision?: TriageRevisionMetadata | null;
      readonly lease?: TriageLeaseView;
    }
  | {
      readonly status:
        | "disabled"
        | "invalid"
        | "denied"
        | "conflict"
        | "no_matching_plugin"
        | "stale_fence"
        | "lease_expired"
        | "goal_closed"
        | "capacity";
      readonly reason?: string;
    };

export type EventTriageInspectResult =
  | {
      readonly status: "ok";
      readonly scopeId: string;
      readonly fingerprint: string;
      readonly lastCycle: number;
      readonly lastFencingToken: number;
      readonly activeGoal: TriageGoalSummary | null;
      readonly latestClosedCycle: TriageGoalSummary | null;
      readonly lease: TriageLeaseView | null;
      readonly evidence: readonly TriageEvidenceView[];
    }
  | {
      readonly status: "disabled" | "invalid" | "denied" | "not_found";
      readonly reason?: string;
    };

export type EventTriageReceiptResult =
  | {
      readonly status: "found";
      readonly receipt: TriageReceiptView;
    }
  | {
      readonly status: "disabled" | "invalid" | "denied" | "not_found";
      readonly reason?: string;
    };

export type TriageLeaseResult =
  | {
      readonly status: "acquired" | "renewed" | "released";
      readonly lease: TriageLeaseView;
    }
  | {
      readonly status:
        | "held"
        | "expired_requires_takeover"
        | "lease_not_expired"
        | "lease_expired"
        | "stale_fence"
        | "goal_closed"
        | "query_required"
        | "operation_in_flight"
        | "operation_unknown"
        | "operation_active"
        | "no_lease"
        | "not_found"
        | "denied"
        | "disabled"
        | "invalid";
      readonly reason?: string;
      readonly lease?: TriageLeaseView;
    };

export type TriageOperationRecordResult =
  | {
      readonly status: "recorded";
      readonly lease: TriageLeaseView;
    }
  | {
      readonly status:
        | "disabled"
        | "invalid"
        | "denied"
        | "not_found"
        | "goal_closed"
        | "no_lease"
        | "stale_fence"
        | "lease_expired"
        | "operation_active"
        | "conflict";
      readonly reason?: string;
      readonly lease?: TriageLeaseView;
    };

export type TriageOperationQueryResult =
  | {
      readonly status: "ok";
      readonly scopeId: string;
      readonly fingerprint: string;
      readonly taskId: string;
      readonly cycleId: string;
      readonly cycleNumber: number;
      readonly goalClosed: boolean;
      readonly leaseExpired: boolean;
      readonly holderId: string;
      readonly fencingToken: number;
      readonly operationId: string | null;
      readonly operationState: "none" | TriageOperationObservedState;
      readonly attemptId: string | null;
      readonly takeoverEligible: boolean;
      readonly detail?: string;
    }
  | {
      readonly status: "disabled" | "invalid" | "denied" | "not_found" | "no_lease" | "conflict";
      readonly reason?: string;
    };

export function isDefinitiveSettledOperationState(
  state: TriageOperationObservedState | null | undefined,
): boolean {
  return (
    state === "completed" ||
    state === "failed" ||
    state === "cancelled" ||
    state === "not_started"
  );
}
