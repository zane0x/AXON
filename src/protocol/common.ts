import crypto from "node:crypto";
import { z } from "zod";
import { CapabilityGrantSchema, CapabilityGrantUseSchema } from "./capability-grants.js";
import { TaskPacketMonetaryReservationSchema } from "./monetary-budget.js";

/**
 * Honest granularity that a worker runtime can report when receiving appended input.
 * - `received`: adapter received the message over the wire
 * - `submitted`: adapter forwarded the input to the underlying runtime
 * - `processed`: underlying runtime confirmed it incorporated the input
 */
export const InputAckStageSchema = z.enum([
  "received",
  "submitted",
  "processed",
]);
export type InputAckStage = z.infer<typeof InputAckStageSchema>;

/**
 * Capability declaration sent by a worker upon registration.
 * Capabilities describe what the worker *can* do, never what it is *authorized* to do.
 */
export const WorkerCapabilitiesSchema = z.object({
  runtime: z.string().min(1),
  resources: z.array(z.string().min(1)).default([]),
  supportsAppendInput: z.boolean(),
  supportsQuery: z.boolean(),
  supportsCancel: z.boolean(),
  supportsResume: z.boolean(),
  /** Accept a reserved observation continuation on the registered socket. */
  supportsObservationWait: z.literal(true).optional(),
  agentObservationSnapshot: z.string().regex(/^[0-9a-f]{64}$/).optional(),
  /** Can retire a question and reprocess a corrected objective on the same attempt. */
  supportsQuestionCorrection: z.literal(true).optional(),
  /** Process incarnation of an opt-in, read-only scan Worker. */
  agentInstanceId: z.string().regex(/^[A-Za-z0-9_.:-]{1,128}$/).optional(),
  inputAckGranularity: InputAckStageSchema,
  maxConcurrency: z.number().int().positive().default(1),
  supportsCapabilityGrants: z.literal(true).optional(),
  /** Adapter opts into child exclusive resource assignment and reliable terminal reporting. */
  supportsChildWriteLeases: z.literal(true).optional(),
  /** Opt-in to protected native assignment/handle/query lifecycle. */
  supportsProtectedNativeResultRecovery: z.literal(true).optional(),
  /** Adapter opts into enforceable per-operation monetary spend caps and queryable terminal reporting. */
  supportsMonetaryCaps: z.literal(true).optional(),
});
export type WorkerCapabilities = z.infer<typeof WorkerCapabilitiesSchema>;

/** Labels only, never a provider catalogue, token or error. TTL is relative to receipt. */
export const DynamicResourceLabelsSchema = z.array(z.string().trim().min(1).max(128)).max(128);
export const DynamicResourceTtlSchema = z.number().int().min(1).max(300_000);

/**
 * Explicit authorization boundary attached to a TaskPacket.
 */
export const AuthScopeSchema = z.object({
  mode: z.string().min(1),
  allowedResources: z.array(z.string()).default([]),
  allowedActions: z.array(z.string()).default([]),
  forbiddenActions: z.array(z.string()).default([]),
  notes: z.string().optional(),
});
export type AuthScope = z.infer<typeof AuthScopeSchema>;

/** Deterministic canonical digest of an AuthScope shared by Router and WorkerClient. */
export function authScopeSha256(scope: AuthScope): string {
  const parsed = AuthScopeSchema.parse(scope);
  const canonical = {
    mode: parsed.mode,
    allowedResources: [...new Set(parsed.allowedResources)].sort(),
    allowedActions: [...new Set(parsed.allowedActions)].sort(),
    forbiddenActions: [...new Set(parsed.forbiddenActions)].sort(),
    ...(parsed.notes !== undefined ? { notes: parsed.notes } : {}),
  };
  return crypto.createHash("sha256").update(JSON.stringify(canonical)).digest("hex");
}

/**
 * Reference to a persisted or external artifact (v1 passes references + metadata).
 */
export const ArtifactRefSchema = z.object({
  id: z.string().min(1),
  kind: z.string().min(1),
  uri: z.string().min(1),
  summary: z.string().optional(),
  sha256: z.string().optional(),
});
export type ArtifactRef = z.infer<typeof ArtifactRefSchema>;

/**
 * Verifiable evidence item produced by a worker.
 */
export const EvidenceRefSchema = z.object({
  id: z.string().min(1),
  kind: z.string().min(1),
  source: z.string().min(1),
  excerpt: z.string().min(1),
  artifactRefId: z.string().optional(),
});
export type EvidenceRef = z.infer<typeof EvidenceRefSchema>;

/**
 * Expected deliverable and verification requirements for an attempt.
 */
export const DeliverableSpecSchema = z.object({
  requiredEvidenceKinds: z.array(z.string()).optional(),
  outputFormat: z.string().optional(),
  instructions: z.string().optional(),
});
export type DeliverableSpec = z.infer<typeof DeliverableSpecSchema>;

export const PriorAttemptBindingSchema = z.object({
  attemptId: z.string().min(1),
  workerId: z.string().min(1),
  inputVersion: z.number().int().positive(),
}).strict();
export type PriorAttemptBinding = z.infer<typeof PriorAttemptBindingSchema>;

/**
 * Task Packet dispatched from Router to Worker for a single Attempt.
 */
export const TaskPacketSchema = z.object({
  taskId: z.string().min(1),
  attemptId: z.string().min(1),
  inputVersion: z.number().int().positive(),
  phase: z.string().min(1),
  goal: z.string().min(1),
  context: z.record(z.unknown()),
  authScope: AuthScopeSchema,
  deliverableSpec: DeliverableSpecSchema,
  requiredDynamicResources: DynamicResourceLabelsSchema.optional(),
  priorAttempt: PriorAttemptBindingSchema.optional(),
  childWriteLease: z.object({
    resources: z.array(z.string().min(1).max(128)).min(1).max(16),
    startBefore: z.string().datetime({offset:true}),
    operationId: z.string().min(1),
  }).strict().optional(),
  capabilityGrants: z.array(CapabilityGrantSchema).min(1).max(16).optional(),
  nativeResultRecovery: z.literal(true).optional(),
  // Digest of immutable protected-tree authority at dispatch; never an authority claim from the Worker.
  nativeResultProtectionSha256: z.string().regex(/^[a-f0-9]{64}$/).optional(),
  nativeResultReviewer: z.object({principalId:z.string().min(1).max(128),revision:z.string().min(1).max(128)}).strict().optional(),
  monetaryReservation: TaskPacketMonetaryReservationSchema.optional(),
});
export type TaskPacket = z.infer<typeof TaskPacketSchema>;

/**
 * Result payload delivered by a worker for an Attempt, bound to inputVersion.
 */
export const AttemptResultPayloadSchema = z.object({
  inputVersion: z.number().int().positive(),
  conclusion: z.string().min(1),
  evidence: z.array(EvidenceRefSchema).default([]),
  artifacts: z.array(ArtifactRefSchema).default([]),
  unresolved: z.array(z.string()).default([]),
  metadata: z.record(z.unknown()).optional(),
  capabilityGrantUses: z.array(CapabilityGrantUseSchema).min(1).max(16).optional(),
});
export type AttemptResultPayload = z.infer<typeof AttemptResultPayloadSchema>;

/**
 * Runtime execution state reported during worker registration or query responses.
 */
export const ExecutionStateSchema = z.enum([
  "running",
  "waiting",
  "completed",
  "failed",
  "cancelled",
  "unknown",
]);
export type ExecutionState = z.infer<typeof ExecutionStateSchema>;

/**
 * Summary of an execution currently known to the worker adapter at reconnect/register time.
 */
export const ActiveExecutionSummarySchema = z.object({
  attemptId: z.string().min(1),
  executionHandle: z.string().optional(),
  state: ExecutionStateSchema,
  inputVersion: z.number().int().positive().optional(),
  lastCheckpointId: z.string().optional(),
});
export type ActiveExecutionSummary = z.infer<typeof ActiveExecutionSummarySchema>;

export const WorkerTrackedAttemptRefSchema = z.object({
  taskId: z.string().min(1),
  attemptId: z.string().min(1),
}).strict();
export type WorkerTrackedAttemptRef = z.infer<typeof WorkerTrackedAttemptRefSchema>;

export const TerminalAttemptStatusSchema = z.enum([
  "COMPLETED",
  "FAILED",
  "CANCELLED",
]);
export type TerminalAttemptStatus = z.infer<typeof TerminalAttemptStatusSchema>;

export const RouterTerminalAttemptSchema = z.object({
  taskId: z.string().min(1),
  attemptId: z.string().min(1),
  workerId: z.string().min(1),
  status: TerminalAttemptStatusSchema,
}).strict();
export type RouterTerminalAttempt = z.infer<typeof RouterTerminalAttemptSchema>;
