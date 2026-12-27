import { z } from "zod";
import {
  ActiveExecutionSummarySchema,
  AttemptResultPayloadSchema,
  RouterTerminalAttemptSchema,
  WorkerCapabilitiesSchema,
  WorkerTrackedAttemptRefSchema,
} from "./common.js";
import { RouterToWorkerMessageSchema } from "./messages.js";

export const WorkerSyncRequestSchema = z.object({
  capabilities: WorkerCapabilitiesSchema.optional(),
  activeExecutions: z.array(ActiveExecutionSummarySchema).default([]),
  trackedAttempts: z.array(WorkerTrackedAttemptRefSchema).max(1000).default([]),
});
export type WorkerSyncRequest = z.infer<typeof WorkerSyncRequestSchema>;

export const WorkerSyncResponseSchema = z.object({
  workerId: z.string().min(1),
  serverInstanceId: z.string().min(1),
  pendingMessages: z.array(RouterToWorkerMessageSchema),
  reconcileAttemptIds: z.array(z.string()),
  terminalAttempts: z.array(RouterTerminalAttemptSchema).optional(),
});
export type WorkerSyncResponse = z.infer<typeof WorkerSyncResponseSchema>;

// The Worker requests one revision within its pinned assignment. No task
// information or routing metadata is included in the domain-facing original.
export const WorkerOriginalSchema = z.object({
  workerId: z.string().min(1), taskId: z.string().min(1), attemptId: z.string().min(1),
  inputVersion: z.number().int().positive(), requestId: z.string().uuid(),
  original: z.object({
    inputVersion: z.number().int().positive(), input: z.string().min(1).max(4000),
    kind: z.enum(["request", "correction", "answer", "observation"]),
  }).strict().refine(row => row.kind !== "observation" ||
    (row.inputVersion > 1 && row.input.length <= 1024 && !!row.input.trim() && !row.input.includes("\0"))),
}).strict();
export type WorkerOriginal = z.infer<typeof WorkerOriginalSchema>;

export const WorkerAttemptAdviceNotesSchema = z.array(z.string().min(1).max(2_048)).max(16);
export const WorkerAttemptAdviceResponseSchema = z.object({
  workerId: z.string().min(1),
  taskId: z.string().min(1),
  attemptId: z.string().min(1),
  inputVersion: z.number().int().positive(),
  dispatchedInputVersion: z.number().int().positive(),
  status: z.enum(["available", "not_configured", "unavailable"]),
  notes: WorkerAttemptAdviceNotesSchema,
});
export type WorkerAttemptAdviceResponse = z.infer<typeof WorkerAttemptAdviceResponseSchema>;

export const WorkerAttemptAuthorizationDenyReasonSchema = z.enum([
  "withdrawn",
  "expired",
  "revision_drift",
  "scope_mismatch",
  "unauthorized",
]);
export type WorkerAttemptAuthorizationDenyReason = z.infer<
  typeof WorkerAttemptAuthorizationDenyReasonSchema
>;

export const WorkPluginAttemptAuthorizationResultSchema = z.discriminatedUnion("decision", [
  z.object({ decision: z.literal("allow") }).strict(),
  z.object({
    decision: z.literal("deny"),
    reason: WorkerAttemptAuthorizationDenyReasonSchema.optional(),
  }).strict(),
  z.object({ decision: z.literal("unavailable") }).strict(),
]);
export type WorkPluginAttemptAuthorizationResult = z.infer<
  typeof WorkPluginAttemptAuthorizationResultSchema
>;

export const WorkerAttemptAuthorizationRequestIdSchema = z
  .string()
  .regex(/^[A-Za-z0-9_.:-]{8,128}$/);

export const WorkerAttemptAuthorizationResponseSchema = z.object({
  workerId: z.string().min(1),
  taskId: z.string().min(1),
  attemptId: z.string().min(1),
  inputVersion: z.number().int().positive(),
  dispatchedInputVersion: z.number().int().positive(),
  phase: z.string().min(1),
  authScopeSha256: z.string().regex(/^[a-f0-9]{64}$/),
  requestId: WorkerAttemptAuthorizationRequestIdSchema,
  status: z.enum(["allowed", "denied", "not_configured", "unavailable"]),
  reason: WorkerAttemptAuthorizationDenyReasonSchema.optional(),
  checkedAt: z.string().datetime({ offset: true }),
}).strict().superRefine((val, ctx) => {
  if (val.reason !== undefined && val.status !== "denied") {
    ctx.addIssue({
      code: z.ZodIssueCode.custom,
      message: "reason is only allowed when status is denied",
      path: ["reason"],
    });
  }
});
export type WorkerAttemptAuthorizationResponse = z.infer<
  typeof WorkerAttemptAuthorizationResponseSchema
>;

export const IngestEventRequestSchema = z.object({
  eventId: z.string().min(1).optional(),
  source: z.string().min(1),
  kind: z.string().min(1),
  occurredAt: z.string().min(1).optional(),
  dedupKey: z.string().min(1).optional(),
  groupKey: z.string().min(1).optional(),
  subscriptionKey: z.string().min(1).optional(),
  payload: z.record(z.unknown()).default({}),
  rawText: z.string().optional(),
});
export type IngestEventRequest = z.infer<typeof IngestEventRequestSchema>;

export const AppendTaskInputRequestSchema = z.object({
  content: z.string().min(1),
  substantive: z.boolean().default(true),
  replyToRequestId: z.string().optional(),
});
export type AppendTaskInputRequest = z.infer<
  typeof AppendTaskInputRequestSchema
>;

export const CancelTaskRequestSchema = z.object({
  reason: z.string().min(1).default("cancelled by operator"),
});
export type CancelTaskRequest = z.infer<typeof CancelTaskRequestSchema>;

export const ReconcileAttemptRequestSchema = z.object({
  attemptId: z.string().min(1),
  expectedInputVersion: z.number().int().positive().optional(),
  outcome: z.enum(["running", "completed", "failed", "cancelled"]),
  executionHandle: z.string().optional(),
  detail: z.string().optional(),
  result: AttemptResultPayloadSchema.optional(),
});
export type ReconcileAttemptRequest = z.infer<
  typeof ReconcileAttemptRequestSchema
>;

export const VerifyDeliveredResultRequestSchema = z.object({
  requestId: z.string().min(1).max(128),
  expectedInputVersion: z.number().int().positive(),
  reason: z.string().trim().min(1).max(1_000),
}).strict();
export type VerifyDeliveredResultRequest = z.infer<typeof VerifyDeliveredResultRequestSchema>;

export const AdoptDeliveredResultRequestSchema = z.object({
  requestId: z.string().min(1).max(128),
  expectedInputVersion: z.number().int().positive(),
  verifiedSha256: z.string().regex(/^[a-f0-9]{64}$/),
  verifiedResultSha256: z.string().regex(/^[a-f0-9]{64}$/).optional(),
  reason: z.string().trim().min(1).max(1_000),
}).strict();
export type AdoptDeliveredResultRequest = z.infer<typeof AdoptDeliveredResultRequestSchema>;

export const ReverifyAttemptRequestSchema = z.object({
  attemptId: z.string().min(1),
  expectedInputVersion: z.number().int().positive(),
});
export type ReverifyAttemptRequest = z.infer<
  typeof ReverifyAttemptRequestSchema
>;

export const ApproveTaskRequestSchema = z.object({
  approvalKey: z.string().min(1).default("default"),
  approvedBy: z.string().min(1).default("operator"),
  note: z.string().optional(),
  grantActions: z.array(z.string().min(1)).optional(),
});
export type ApproveTaskRequest = z.infer<typeof ApproveTaskRequestSchema>;

export const RevokePermissionRequestSchema = z.object({
  actions: z.array(z.string().min(1)).default([]),
  approvalKeys: z.array(z.string().min(1)).optional(),
  reason: z.string().min(1).default("permission revoked by operator"),
});
export type RevokePermissionRequest = z.infer<
  typeof RevokePermissionRequestSchema
>;

/** Separately authorized, idempotent recovery of one explicit no-start rejection. */
export const RecoverDispatchRejectionRequestSchema = z.object({
  idempotencyKey: z.string().min(1).max(128).regex(/^[a-zA-Z0-9_.:-]+$/),
  expectedInputVersion: z.number().int().positive().max(Number.MAX_SAFE_INTEGER),
  expectedRejectedAttemptId: z.string().min(1).max(160),
  expectedDispatchGeneration: z.number().int().min(0).max(Number.MAX_SAFE_INTEGER - 1),
  reason: z.string().trim().min(1).max(1000),
}).strict();
export type RecoverDispatchRejectionRequest = z.infer<typeof RecoverDispatchRejectionRequestSchema>;
export interface RecoverDispatchRejectionReceipt {
  readonly taskId: string;
  readonly recoveredAttemptId: string;
  readonly inputVersion: number;
  readonly dispatchGeneration: number;
  /** Reopened atomically; not assurance that an execution was dispatched. */
  readonly status: "reopened";
}

export const RetryTaskRequestSchema = z.object({
  reason: z.string().min(1).default("operator requested dispatch retry"),
});
export type RetryTaskRequest = z.infer<typeof RetryTaskRequestSchema>;

export const RebindTaskRequestSchema = z.object({
  idempotencyKey: z.string().trim().min(1).max(128),
  expectedInputVersion: z.number().int().positive(),
  expectedPriorAttemptId: z.string().min(1),
  mode: z.enum(["release_worker_pin", "reconfirm_same_worker"]).default("release_worker_pin"),
  reason: z.string().trim().min(1).max(1_000),
}).strict();
export type RebindTaskRequest = z.infer<typeof RebindTaskRequestSchema>;

/**
 * Explicit, idempotent operator grant of starts to an existing child plan.
 * `childPlanVersion` is the plan generation (the parent input version the
 * plan was admitted for). `maxStarts` is the exact new total budget, not a
 * delta. Omitted `maxConcurrent`/`startBefore` retain the plan's current
 * values; a supplied value must retain (never widen) an existing one.
 */
export const GrantChildPlanStartsRequestSchema = z.object({
  idempotencyKey: z.string().trim().min(1).max(128),
  expectedInputVersion: z.number().int().positive(),
  childPlanVersion: z.number().int().positive(),
  expectedPlanSha256: z.string().regex(/^[a-f0-9]{64}$/),
  expectedStartsUsed: z.number().int().min(0).max(Number.MAX_SAFE_INTEGER),
  maxStarts: z.number().int().min(0).max(Number.MAX_SAFE_INTEGER),
  maxConcurrent: z.number().int().min(1).max(Number.MAX_SAFE_INTEGER).optional(),
  startBefore: z.string().datetime({ offset: true })
    .refine((value) => Number.isFinite(Date.parse(value)), "invalid absolute start cutoff")
    .transform((value) => new Date(value).toISOString()).optional(),
  reason: z.string().trim().min(1).max(1_000).optional(),
}).strict();
export type GrantChildPlanStartsRequest = z.infer<typeof GrantChildPlanStartsRequestSchema>;
