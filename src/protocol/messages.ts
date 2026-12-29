import { z } from "zod";
import {
  ActiveExecutionSummarySchema,
  AttemptResultPayloadSchema,
  EvidenceRefSchema,
  DynamicResourceLabelsSchema,
  DynamicResourceTtlSchema,
  ExecutionStateSchema,
  RouterTerminalAttemptSchema,
  TaskPacketSchema,
  WorkerCapabilitiesSchema,
  WorkerTrackedAttemptRefSchema,
} from "./common.js";

const EnvelopeBase = {
  messageId: z.string().min(1),
  timestamp: z.string().min(1),
};

// ── Worker -> Router Messages ────────────────────────────────────────────────

export const WorkerRegisterMessageSchema = z.object({
  ...EnvelopeBase,
  type: z.literal("worker.register"),
  workerId: z.string().min(1),
  capabilities: WorkerCapabilitiesSchema,
  activeExecutions: z.array(ActiveExecutionSummarySchema).default([]),
  trackedAttempts: z.array(WorkerTrackedAttemptRefSchema).max(1000).default([]),
});

export const WorkerDynamicResourcesMessageSchema = z.object({
  ...EnvelopeBase,
  type: z.literal("worker.dynamic_resources"),
  version: z.number().int().positive().max(Number.MAX_SAFE_INTEGER),
  ttlMs: DynamicResourceTtlSchema,
  resources: DynamicResourceLabelsSchema,
});
export type WorkerDynamicResourcesMessage = z.infer<typeof WorkerDynamicResourcesMessageSchema>;

export const AttemptAcceptMessageSchema = z.object({
  ...EnvelopeBase,
  type: z.literal("attempt.accept"),
  taskId: z.string().min(1),
  attemptId: z.string().min(1),
  inReplyTo: z.string().min(1),
  accepted: z.boolean(),
  executionHandle: z.string().optional(),
  reason: z.string().optional(),
  rejectionCode: z.literal("dynamic_resources_unavailable").optional(),
  /** Explicit assurance from the trusted Worker: no execution or external submission occurred. */
  preExecutionRejected: z.literal(true).optional(),
});

export const AttemptStatusKindSchema = z.enum([
  "started",
  "heartbeat",
  "progress",
  "waiting",
  "failed",
  "aborted",
  "unresolved_result",
]);
export type AttemptStatusKind = z.infer<typeof AttemptStatusKindSchema>;

/** An untrusted reference recorded at handoff failure; it is not proof of delivery by itself. */
export const DeliveredResultReceiptSchema = z.object({
  receiptId: z.string().min(1).max(512),
  externalJobId: z.string().min(1).max(512),
  inputVersion: z.number().int().positive(),
  sha256: z.string().regex(/^[a-f0-9]{64}$/),
  nativeReason: z.enum(["missing_evidence", "invalid_format", "ambiguous", "identity_conflict"]).optional(),
  nativeOperation: z.string().regex(/^[A-Za-z0-9][A-Za-z0-9_.:-]{0,159}$/).optional(),
}).strict();
export type DeliveredResultReceipt = z.infer<typeof DeliveredResultReceiptSchema>;

const planLine = z.string().trim().min(1).max(500);
export const AgentCheckpointPlanSchema = z.object({
  goal: planLine, steps: z.array(planLine).min(1).max(12), inputVersion: z.number().int().positive(),
}).strict();

const progressToken = z.string().regex(/^[A-Za-z0-9_.:-]{1,128}$/);
const progressId = z.string().regex(/^agent-progress:[a-f0-9]{64}$/);
export const AgentProgressMarkerSchema = z.object({
  revision: progressToken, dataVersion: progressToken, instanceId: progressToken,
  units: z.number().int().positive().max(Number.MAX_SAFE_INTEGER),
  json: z.string().min(1).max(8192).refine(s => new TextEncoder().encode(s).length <= 8192),
  plan: AgentCheckpointPlanSchema.optional(),
  binding: z.string().regex(/^[a-f0-9]{64}$/),
}).strict();
export type AgentProgressMarker = z.infer<typeof AgentProgressMarkerSchema>;

// Data only. The Router binds it to the original request and confirmed receipt.
const AgentCheckpointSchema = z.object({
  suspended: z.literal(true).optional(),
  revision: z.string().min(1).max(1024),
  json: z.string().min(1).max(8192),
  plan: AgentCheckpointPlanSchema.optional(),
}).strict();
export type AgentCheckpoint = z.infer<typeof AgentCheckpointSchema>;
const observationId = z.string().regex(/^agent-observation:[a-f0-9]{64}$/);
const observationCheckpoint = AgentCheckpointSchema.extend({
  suspended: z.literal(true),
  json: z.string().min(1).max(8192).refine(s => new TextEncoder().encode(s).length <= 8192),
});

export const AttemptStatusMessageSchema = z.object({
  ...EnvelopeBase,
  type: z.literal("attempt.status"),
  taskId: z.string().min(1),
  attemptId: z.string().min(1),
  kind: AttemptStatusKindSchema,
  summary: z.string().optional(),
  checkpointId: z.string().optional(),
  agentProgress: AgentProgressMarkerSchema.optional(),
  agentObservationWait: z.object({
    inputVersion: z.number().int().positive().safe(), checkpoint: observationCheckpoint,
  }).strict().optional(),
  evidence: z.array(EvidenceRefSchema).optional(),
  error: z.string().optional(),
  executionHandle: z.string().optional(),
  decodeFailureReceipt: DeliveredResultReceiptSchema.optional(),
});

export const AttemptRequestInputMessageSchema = z.object({
  ...EnvelopeBase,
  type: z.literal("attempt.request_input"),
  taskId: z.string().min(1),
  attemptId: z.string().min(1),
  requestId: z.string().min(1),
  kind: z.enum(["clarification", "permission", "decision"]),
  prompt: z.string().min(1),
  options: z.array(z.string()).optional(),
  agentCheckpoint: AgentCheckpointSchema.optional(),
});

export const AttemptResultMessageSchema = z.object({
  ...EnvelopeBase,
  type: z.literal("attempt.result"),
  taskId: z.string().min(1),
  attemptId: z.string().min(1),
  inputVersion: z.number().int().positive(),
  conclusion: z.string().min(1),
  evidence: z.array(EvidenceRefSchema).default([]),
  artifacts: AttemptResultPayloadSchema.shape.artifacts,
  unresolved: z.array(z.string()).default([]),
  metadata: z.record(z.unknown()).optional(),
  capabilityGrantUses: AttemptResultPayloadSchema.shape.capabilityGrantUses,
});

export const AttemptCancelAckMessageSchema = z.object({
  ...EnvelopeBase,
  type: z.literal("attempt.cancel_ack"),
  taskId: z.string().min(1),
  attemptId: z.string().min(1),
  inReplyTo: z.string().min(1),
  status: z.enum([
    "cancel_requested",
    "cancel_confirmed",
    "unsupported",
    "not_found",
  ]),
  detail: z.string().optional(),
});

export const AttemptQueryResponseMessageSchema = z.object({
  ...EnvelopeBase,
  type: z.literal("attempt.query_response"),
  queryId: z.string().min(1),
  inReplyTo: z.string().min(1),
  attemptId: z.string().min(1),
  found: z.boolean(),
  querySupported: z.boolean(),
  executionHandle: z.string().optional(),
  state: ExecutionStateSchema.optional(),
  inputVersion: z.number().int().positive().optional(),
  lastCheckpointId: z.string().optional(),
  agentResume: z.object({ instanceId: progressToken, ownerId: progressToken, checkpointId: progressId }).strict().optional(),
  result: AttemptResultPayloadSchema.optional(),
  /**
   * Persistent identity of the terminal result carried in `result`: the
   * messageId of the original attempt.result still held in the Worker
   * outbox. Query recovery must reference it instead of minting a second
   * independently processable result; ACKing this response confirms that
   * original message as well.
   */
  resultMessageId: z.string().min(1).optional(),
  decodeFailureReceipt: DeliveredResultReceiptSchema.optional(),
});

export const WorkerMessageAckStageSchema = z.enum([
  "received",
  "submitted",
  "processed",
  "rejected",
  "unsupported",
]);
export type WorkerMessageAckStage = z.infer<typeof WorkerMessageAckStageSchema>;

export const WorkerMessageAckSchema = z.object({
  ...EnvelopeBase,
  type: z.literal("message.ack"),
  targetMessageId: z.string().min(1),
  stage: WorkerMessageAckStageSchema,
  detail: z.string().optional(),
  attemptId: z.string().optional(),
  inputVersion: z.number().int().positive().optional(),
});

const WorkerToRouterMessageUnion = z.discriminatedUnion("type", [
  WorkerRegisterMessageSchema,
  WorkerDynamicResourcesMessageSchema,
  AttemptAcceptMessageSchema,
  AttemptStatusMessageSchema,
  AttemptRequestInputMessageSchema,
  AttemptResultMessageSchema,
  AttemptCancelAckMessageSchema,
  AttemptQueryResponseMessageSchema,
  WorkerMessageAckSchema,
]);
export const WorkerToRouterMessageSchema = z.preprocess((raw,ctx)=>{
  if (raw && typeof raw==="object" && "type" in raw &&
      (raw.type==="attempt.status" || raw.type==="attempt.query_response") &&
      !validNativeResultEnvelope(raw as z.infer<typeof AttemptStatusMessageSchema>|z.infer<typeof AttemptQueryResponseMessageSchema>))
    ctx.addIssue({code:z.ZodIssueCode.custom,message:"invalid native result envelope"});
  return raw;
}, WorkerToRouterMessageUnion).refine(msg => {
  if (msg.type === "attempt.status" && msg.agentObservationWait) return msg.kind === "progress" &&
    msg.executionHandle === msg.attemptId && observationId.safeParse(msg.checkpointId).success &&
    !msg.agentProgress && msg.summary === undefined && !msg.evidence && msg.error === undefined && !msg.decodeFailureReceipt;
  if (msg.type === "attempt.status" && msg.agentProgress) return msg.kind === "progress" &&
    msg.executionHandle === msg.attemptId && msg.checkpointId === "agent-progress:" + msg.agentProgress.binding &&
    msg.summary === undefined && !msg.evidence && msg.error === undefined && !msg.decodeFailureReceipt;
  if (msg.type === "attempt.query_response" && msg.agentResume) return msg.found && msg.querySupported &&
    msg.state === "running" && msg.executionHandle === msg.attemptId && !!msg.inputVersion &&
    msg.agentResume.instanceId !== msg.agentResume.ownerId && msg.lastCheckpointId === msg.agentResume.checkpointId &&
    !msg.result && !msg.resultMessageId && !msg.decodeFailureReceipt;
  return true;
}, "Invalid progress envelope");

/** Native receipt messages are mutually exclusive with free-form output.
 * Keep this predicate at the Router boundary too, for trusted direct callers. */
export function validNativeResultEnvelope(msg: z.infer<typeof AttemptStatusMessageSchema> | z.infer<typeof AttemptQueryResponseMessageSchema> | {type:string}): boolean {
  if(msg.type!=="attempt.status" && msg.type!=="attempt.query_response")return true;
  const m=msg as z.infer<typeof AttemptStatusMessageSchema> | z.infer<typeof AttemptQueryResponseMessageSchema>;
  const r=m.decodeFailureReceipt;
  const native=!!r?.nativeReason || !!r?.nativeOperation || (m.type==="attempt.status" && m.kind==="unresolved_result");
  if(!native)return true;
  if(!r?.nativeReason || !r.nativeOperation || !DeliveredResultReceiptSchema.safeParse(r).success ||
      !m.executionHandle || m.executionHandle!==r.externalJobId)return false;
  const allowed = new Set(["type","messageId","timestamp","attemptId","executionHandle","decodeFailureReceipt",
    ...(m.type==="attempt.status"?["taskId","kind"]:["queryId","inReplyTo","found","querySupported","state","inputVersion"])]);
  if(Object.entries(m).some(([key,value])=>value!==undefined&&!allowed.has(key)))return false;
  if(m.type==="attempt.status")return m.kind==="unresolved_result" && m.summary===undefined && m.error===undefined &&
    m.evidence===undefined && m.checkpointId===undefined;
  return m.found && m.querySupported && m.state==="completed" && m.inputVersion===r.inputVersion &&
    m.result===undefined && m.resultMessageId===undefined && m.lastCheckpointId===undefined;
}

export type WorkerRegisterMessage = z.infer<typeof WorkerRegisterMessageSchema>;
export type AttemptAcceptMessage = z.infer<typeof AttemptAcceptMessageSchema>;
export type AttemptStatusMessage = z.infer<typeof AttemptStatusMessageSchema>;
export type AttemptRequestInputMessage = z.infer<
  typeof AttemptRequestInputMessageSchema
>;
export type AttemptResultMessage = z.infer<typeof AttemptResultMessageSchema>;
export type AttemptCancelAckMessage = z.infer<
  typeof AttemptCancelAckMessageSchema
>;
export type AttemptQueryResponseMessage = z.infer<
  typeof AttemptQueryResponseMessageSchema
>;
export type WorkerMessageAck = z.infer<typeof WorkerMessageAckSchema>;
export type WorkerToRouterMessage = z.infer<typeof WorkerToRouterMessageSchema>;

// ── Router -> Worker Messages ────────────────────────────────────────────────

export const WorkerRegisteredMessageSchema = z.object({
  ...EnvelopeBase,
  type: z.literal("worker.registered"),
  workerId: z.string().min(1),
  serverInstanceId: z.string().min(1),
  heartbeatIntervalMs: z.number().int().positive(),
  reconcileAttemptIds: z.array(z.string()),
  terminalAttempts: z.array(RouterTerminalAttemptSchema).optional(),
});

export const AttemptAssignMessageSchema = z.object({
  ...EnvelopeBase,
  type: z.literal("attempt.assign"),
  packet: TaskPacketSchema,
});

export const AttemptAppendInputMessageSchema = z.object({
  ...EnvelopeBase,
  type: z.literal("attempt.append_input"),
  taskId: z.string().min(1),
  attemptId: z.string().min(1),
  inputVersion: z.number().int().positive(),
  content: z.string().min(1),
  substantive: z.boolean(),
  inReplyToRequestId: z.string().optional(),
  /** The request ID fences the old wait. The content is a replacement objective. */
  agentQuestionCorrection: z.literal(true).optional(),
  observationRevision: z.number().int().positive().safe().optional(),
  agentObservationResume: z.object({
    packet: TaskPacketSchema, saved: TaskPacketSchema, checkpoint: observationCheckpoint, checkpointId: observationId,
    transfer: z.object({
      fromWorkerId: z.string().min(1).max(128), toWorkerId: z.string().min(1).max(128),
      selectedVersion: z.number().int().positive().safe(), snapshot: z.string().regex(/^[0-9a-f]{64}$/),
    }).strict().optional(),
  }).strict().optional(),
});

export const AttemptCancelMessageSchema = z.object({
  ...EnvelopeBase,
  type: z.literal("attempt.cancel"),
  taskId: z.string().min(1),
  attemptId: z.string().min(1),
  reason: z.string().min(1),
});

export const AttemptQueryMessageSchema = z.object({
  ...EnvelopeBase,
  type: z.literal("attempt.query"),
  queryId: z.string().min(1),
  agentProgress: z.object({ packet: TaskPacketSchema, marker: AgentProgressMarkerSchema, ownerId: progressToken }).strict().optional(),
  agentWait: z.object({
    packet: TaskPacketSchema,
    requestId: z.string().min(1),
    prompt: z.string().min(1),
    checkpoint: AgentCheckpointSchema,
  }).strict().optional(),
  taskId: z.string().min(1),
  attemptId: z.string().min(1),
  executionHandle: z.string().optional(),
});

export const RouterMessageAckStageSchema = z.enum([
  "received",
  "processed",
  "duplicate",
  "rejected",
]);
export type RouterMessageAckStage = z.infer<typeof RouterMessageAckStageSchema>;

export const RouterMessageAckSchema = z.object({
  ...EnvelopeBase,
  type: z.literal("message.ack"),
  targetMessageId: z.string().min(1),
  stage: RouterMessageAckStageSchema,
  detail: z.string().optional(),
  terminalAttempt: RouterTerminalAttemptSchema.optional(),
});

export const RouterToWorkerMessageSchema = z.discriminatedUnion("type", [
  WorkerRegisteredMessageSchema,
  AttemptAssignMessageSchema,
  AttemptAppendInputMessageSchema,
  AttemptCancelMessageSchema,
  AttemptQueryMessageSchema,
  RouterMessageAckSchema,
]).refine(msg => msg.type !== "attempt.query" || !msg.agentProgress ||
  (!msg.agentWait && msg.executionHandle === msg.attemptId && msg.agentProgress.packet.taskId === msg.taskId &&
   msg.agentProgress.packet.attemptId === msg.attemptId), "Invalid progress query")
  .refine(msg => msg.type !== "attempt.append_input" || !msg.agentQuestionCorrection ||
    (msg.substantive && msg.inputVersion > 1 && !!msg.inReplyToRequestId && msg.taskId.startsWith("tsk_ret_") &&
     msg.observationRevision === undefined && !msg.agentObservationResume), "Invalid question correction")
  .refine(msg => msg.type !== "attempt.append_input" || msg.observationRevision === undefined ||
    (msg.substantive && msg.inputVersion > 1 && msg.inReplyToRequestId === undefined &&
     msg.content.length <= 1024 && !!msg.content.trim() && !msg.content.includes("\0")), "Invalid observation")
  .refine(msg => {
    if (msg.type !== "attempt.append_input" || !msg.agentObservationResume) return true;
    const { packet, saved, transfer } = msg.agentObservationResume;
    return !!msg.observationRevision && saved.inputVersion < msg.inputVersion && packet.inputVersion === msg.inputVersion &&
      packet.taskId === msg.taskId && packet.attemptId === msg.attemptId && saved.taskId === msg.taskId &&
      (transfer ? saved.attemptId !== msg.attemptId && transfer.fromWorkerId !== transfer.toWorkerId &&
        transfer.selectedVersion >= saved.inputVersion && transfer.selectedVersion < msg.inputVersion :
        saved.attemptId === msg.attemptId);
  }, "Invalid observation resume");

export type WorkerRegisteredMessage = z.infer<
  typeof WorkerRegisteredMessageSchema
>;
export type AttemptAssignMessage = z.infer<typeof AttemptAssignMessageSchema>;
export type AttemptAppendInputMessage = z.infer<
  typeof AttemptAppendInputMessageSchema
>;
export type AttemptCancelMessage = z.infer<typeof AttemptCancelMessageSchema>;
export type AttemptQueryMessage = z.infer<typeof AttemptQueryMessageSchema>;
export type RouterMessageAck = z.infer<typeof RouterMessageAckSchema>;
export type RouterToWorkerMessage = z.infer<typeof RouterToWorkerMessageSchema>;
