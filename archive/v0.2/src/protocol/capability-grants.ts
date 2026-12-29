import { z } from "zod";

// Exact opaque identifiers, never wildcard permissions or executable instructions.
const identifier = z.string().min(1).max(160).regex(/^[A-Za-z0-9][A-Za-z0-9_.:/@-]*(?![\s\S])/);
const label = z.string().min(1).max(256).regex(/^[^\s*?\[\]{}\p{C}]+(?![\s\S])/u);
export const CapabilityPairSchema = z.object({ action:label, resource:label }).strict();
const distinct = <T>(items:T[]) => new Set(items.map(x=>JSON.stringify(x))).size===items.length;
export const CapabilityGrantRequestSchema = z.object({
  grantId:identifier, inputVersion:z.number().int().positive().safe(), phase:identifier,
  sourceAttemptId:identifier,
  // A grant can nominate one future attempt ID, otherwise Router allocates it.
  attemptId:identifier.optional(),
  permissions:z.array(CapabilityPairSchema).min(1).max(32).refine(distinct),
  revision:label.optional(),
  expiresAt:z.string().datetime({offset:true}),
  reason:z.string().trim().min(1).max(512),
  decisionRef:label,
  requiredEvidenceKinds:z.array(label).min(1).max(16).refine(distinct),
}).strict();
export type CapabilityGrantRequest = z.infer<typeof CapabilityGrantRequestSchema>;
export const CapabilityGrantSchema = z.object({
  taskId:identifier, actorId:identifier, request:CapabilityGrantRequestSchema,
  verifier:z.object({principalId:identifier,revision:identifier}).strict(),
  issuedAt:z.string().datetime(), sourceDigest:z.string().regex(/^[a-f0-9]{64}$/),
  scopeDigest:z.string().regex(/^[a-f0-9]{64}$/),
  approvalKeys:z.array(z.string().min(1).max(256)).max(64).refine(distinct),
}).strict();
export type CapabilityGrant = z.infer<typeof CapabilityGrantSchema>;
export const CapabilityGrantRevokeSchema = z.object({
  reason:z.string().trim().min(1).max(512), decisionRef:label,
}).strict();
export type CapabilityGrantRevoke = z.infer<typeof CapabilityGrantRevokeSchema>;
export const CapabilityGrantCheckSchema = z.object({
  attemptId:identifier, workerId:identifier, inputVersion:z.number().int().positive().safe(),
  executionHandle:z.string().min(1).max(1024), permission:CapabilityPairSchema, revision:label.optional(),
}).strict();
export type CapabilityGrantCheck = z.infer<typeof CapabilityGrantCheckSchema>;
export const CapabilityGrantUseSchema = z.object({
  grantId:identifier, revision:label.optional(), evidenceIds:z.array(identifier).min(1).max(128).refine(distinct),
}).strict();
export type CapabilityGrantUse = z.infer<typeof CapabilityGrantUseSchema>;
