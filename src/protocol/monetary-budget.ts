import crypto from "node:crypto";
import { z } from "zod";
import { AuthScopeSchema, type AuthScope, type DeliverableSpec } from "./common.js";

const FORBIDDEN_KEYS = new Set(["__proto__", "constructor", "prototype"]);
export const MONETARY_MAX_RECEIPT_DATA_BYTES = 32 * 1024;
export const MONETARY_MAX_STRATEGIES = 16;

export const MonetaryIdentifierSchema = z
  .string()
  .regex(/^[A-Za-z0-9][A-Za-z0-9_.:/@-]{0,127}(?![\s\S])/, "invalid monetary identifier");
export const MonetaryCostUnitSchema = z
  .string()
  .regex(/^[A-Z][A-Z0-9_.:-]{1,31}(?![\s\S])/, "invalid monetary cost unit");
export const MonetaryIsoTimestampSchema = z
  .string()
  .datetime({ offset: true })
  .refine((value) => Number.isFinite(Date.parse(value)), "invalid RFC 3339 monetary timestamp")
  .transform((value) => new Date(value).toISOString());

export const MonetaryMinorAmountSchema = z.number().int().min(0).safe();
export const MonetaryPositiveAmountSchema = z.number().int().positive().safe();
export const MonetaryStrategyKeySchema = z
  .string()
  .regex(/^[a-z][a-z0-9_-]{0,63}(?![\s\S])/, "invalid strategy id")
  .refine((key) => !FORBIDDEN_KEYS.has(key), "forbidden strategy key");

/**
 * Deterministic canonical JSON serialization for hashing and equality checks.
 * Rejects non-finite numbers, circular references, forbidden keys, and oversized payloads.
 */
export function canonicalMonetaryJson(
  value: unknown,
  maxBytes = MONETARY_MAX_RECEIPT_DATA_BYTES,
): string {
  const seen = new WeakSet<object>();

  const normalize = (node: unknown): unknown => {
    if (node === null || typeof node === "boolean" || typeof node === "string") {
      return node;
    }
    if (typeof node === "number") {
      if (!Number.isFinite(node)) {
        throw new Error("non-finite number is not allowed in monetary payload");
      }
      return Object.is(node, -0) ? 0 : node;
    }
    if (Array.isArray(node)) {
      if (seen.has(node)) throw new Error("circular reference in monetary payload");
      seen.add(node);
      try {
        return node.map((item) => {
          if (item === undefined) {
            throw new Error("undefined array element in monetary payload");
          }
          return normalize(item);
        });
      } finally {
        seen.delete(node);
      }
    }
    if (typeof node === "object") {
      const proto = Object.getPrototypeOf(node);
      if (proto !== Object.prototype && proto !== null) {
        throw new Error("non-plain object is not allowed in monetary payload");
      }
      if (seen.has(node)) throw new Error("circular reference in monetary payload");
      seen.add(node);
      try {
        const out: Record<string, unknown> = {};
        const keys = Object.keys(node as Record<string, unknown>).sort();
        for (const key of keys) {
          if (FORBIDDEN_KEYS.has(key)) {
            throw new Error(`forbidden key '${key}' in monetary payload`);
          }
          const entry = (node as Record<string, unknown>)[key];
          if (entry === undefined) continue;
          out[key] = normalize(entry);
        }
        return out;
      } finally {
        seen.delete(node);
      }
    }
    throw new Error(`unsupported value type '${typeof node}' in monetary payload`);
  };

  const json = JSON.stringify(normalize(value));
  if (Buffer.byteLength(json, "utf8") > maxBytes) {
    throw new Error(`monetary payload exceeds ${maxBytes} bytes`);
  }
  return json;
}

export function monetarySha256(value: unknown, maxBytes = MONETARY_MAX_RECEIPT_DATA_BYTES): string {
  return crypto.createHash("sha256").update(canonicalMonetaryJson(value, maxBytes)).digest("hex");
}

export function monetaryGoalDigest(
  title: string,
  goal: string,
  deliverableSpec: DeliverableSpec,
): string {
  return monetarySha256({ title, goal, deliverableSpec }, 256 * 1024);
}

export function monetaryScopeDigest(scope: AuthScope): string {
  const parsed = AuthScopeSchema.parse(scope);
  return monetarySha256(
    {
      mode: parsed.mode,
      allowedResources: [...new Set(parsed.allowedResources)].sort(),
      allowedActions: [...new Set(parsed.allowedActions)].sort(),
      forbiddenActions: [...new Set(parsed.forbiddenActions)].sort(),
      ...(parsed.notes !== undefined ? { notes: parsed.notes } : {}),
    },
    128 * 1024,
  );
}

export const MonetaryMaxSpendSpecSchema = z
  .object({
    costUnit: MonetaryCostUnitSchema,
    maxAmount: MonetaryPositiveAmountSchema,
  })
  .strict();
export type MonetaryMaxSpendSpec = z.infer<typeof MonetaryMaxSpendSpecSchema>;

export const MonetaryStrategyMaxSpendSchema = z
  .record(MonetaryStrategyKeySchema, MonetaryPositiveAmountSchema)
  .refine(
    (obj) => Object.keys(obj).length <= MONETARY_MAX_STRATEGIES,
    `at most ${MONETARY_MAX_STRATEGIES} strategy spend limits allowed`,
  );
export type MonetaryStrategyMaxSpend = z.infer<typeof MonetaryStrategyMaxSpendSchema>;

export const TaskMonetaryBudgetConfigSchema = z
  .object({
    authorizationId: MonetaryIdentifierSchema,
    principalId: MonetaryIdentifierSchema,
    costUnit: MonetaryCostUnitSchema,
    capAmount: MonetaryMinorAmountSchema,
    expiresAt: MonetaryIsoTimestampSchema,
    meteringAdapter: MonetaryIdentifierSchema,
    meteringPrincipalId: MonetaryIdentifierSchema,
    defaultAttemptMaxSpend: MonetaryPositiveAmountSchema.optional(),
    continuationCallMaxSpend: MonetaryPositiveAmountSchema.optional(),
    strategyMaxSpend: MonetaryStrategyMaxSpendSchema.optional(),
  })
  .strict();
export type TaskMonetaryBudgetConfig = z.infer<typeof TaskMonetaryBudgetConfigSchema>;

export const MonetaryOperationKindSchema = z.enum([
  "worker_attempt",
  "continuation_call",
  "goal_arbitration",
  "goal_parent_decision",
  "goal_parent_native_review",
  "goal_root_native_decision",
  "external_operation",
]);
export type MonetaryOperationKind = z.infer<typeof MonetaryOperationKindSchema>;

export const TaskPacketMonetaryReservationSchema = z
  .object({
    reservationId: MonetaryIdentifierSchema,
    rootTaskId: MonetaryIdentifierSchema,
    taskId: MonetaryIdentifierSchema,
    operationId: MonetaryIdentifierSchema,
    inputVersion: z.number().int().positive().safe(),
    authorizationId: MonetaryIdentifierSchema,
    authorizationVersion: z.number().int().positive().safe(),
    costUnit: MonetaryCostUnitSchema,
    maxAmount: MonetaryPositiveAmountSchema,
    expiresAt: MonetaryIsoTimestampSchema,
  })
  .strict();
export type TaskPacketMonetaryReservation = z.infer<typeof TaskPacketMonetaryReservationSchema>;

export const MonetaryAuthorizationReviseRequestSchema = z
  .object({
    idempotencyKey: MonetaryIdentifierSchema,
    expectedVersion: z.number().int().positive().safe(),
    authorizationId: MonetaryIdentifierSchema,
    principalId: MonetaryIdentifierSchema,
    costUnit: MonetaryCostUnitSchema,
    capAmount: MonetaryMinorAmountSchema,
    expiresAt: MonetaryIsoTimestampSchema,
    meteringAdapter: MonetaryIdentifierSchema,
    meteringPrincipalId: MonetaryIdentifierSchema,
    defaultAttemptMaxSpend: MonetaryPositiveAmountSchema.optional(),
    continuationCallMaxSpend: MonetaryPositiveAmountSchema.optional(),
    strategyMaxSpend: MonetaryStrategyMaxSpendSchema.optional(),
    reason: z.string().trim().min(1).max(512),
  })
  .strict();
export type MonetaryAuthorizationReviseRequest = z.infer<
  typeof MonetaryAuthorizationReviseRequestSchema
>;

export const MonetaryAuthorizationRevokeRequestSchema = z
  .object({
    idempotencyKey: MonetaryIdentifierSchema,
    expectedVersion: z.number().int().positive().safe(),
    reason: z.string().trim().min(1).max(512),
    decisionRef: MonetaryIdentifierSchema,
  })
  .strict();
export type MonetaryAuthorizationRevokeRequest = z.infer<
  typeof MonetaryAuthorizationRevokeRequestSchema
>;

export const MonetaryReserveRequestSchema = z
  .object({
    operationId: MonetaryIdentifierSchema,
    taskId: MonetaryIdentifierSchema,
    expectedAuthorizationVersion: z.number().int().positive().safe().optional(),
    authorizationId: MonetaryIdentifierSchema.optional(),
    costUnit: MonetaryCostUnitSchema,
    maxAmount: MonetaryPositiveAmountSchema,
    providerEnforceableCap: z.literal(true),
    inputVersion: z.number().int().positive().safe().optional(),
  })
  .strict();
export type MonetaryReserveRequest = z.infer<typeof MonetaryReserveRequestSchema>;

export const MonetarySettlementRequestSchema = z
  .object({
    reservationId: MonetaryIdentifierSchema,
    operationId: MonetaryIdentifierSchema.optional(),
    providerReceiptId: MonetaryIdentifierSchema,
    costUnit: MonetaryCostUnitSchema,
    reportedAmount: MonetaryMinorAmountSchema.optional(),
    receiptData: z
      .record(z.unknown())
      .superRefine((obj, ctx) => {
        try {
          canonicalMonetaryJson(obj, MONETARY_MAX_RECEIPT_DATA_BYTES);
        } catch (err) {
          ctx.addIssue({
            code: z.ZodIssueCode.custom,
            message: err instanceof Error ? err.message : "invalid receiptData",
          });
        }
      })
      .optional(),
  })
  .strict();
export type MonetarySettlementRequest = z.infer<typeof MonetarySettlementRequestSchema>;

export const MonetaryUsageVerificationResultSchema = z.discriminatedUnion("status", [
  z
    .object({
      status: z.literal("verified"),
      actualAmount: MonetaryMinorAmountSchema,
      costUnit: MonetaryCostUnitSchema,
      providerReceiptId: MonetaryIdentifierSchema,
      meteredAt: MonetaryIsoTimestampSchema,
    })
    .strict(),
  z
    .object({
      status: z.literal("indeterminate"),
      reason: z.string().trim().min(1).max(512).optional(),
    })
    .strict(),
  z
    .object({
      status: z.literal("rejected"),
      reason: z.string().trim().min(1).max(512),
    })
    .strict(),
]);
export type MonetaryUsageVerificationResult = z.infer<
  typeof MonetaryUsageVerificationResultSchema
>;
