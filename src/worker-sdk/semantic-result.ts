import { z } from "zod";
import {
  ArtifactRefSchema,
  type AttemptResultPayload,
  AttemptResultPayloadSchema,
  EvidenceRefSchema,
} from "../protocol/index.js";

/**
 * Protocol / lifecycle fields owned exclusively by Worker SDK and Router.
 * Executors must never supply these fields when submitting semantic results.
 */
export const FORBIDDEN_SEMANTIC_RESULT_FIELDS: ReadonlySet<string> = new Set([
  "taskId",
  "attemptId",
  "inputVersion",
  "messageId",
  "resultMessageId",
  "timestamp",
  "type",
  "executionHandle",
  "status",
  "state",
  "taskStatus",
  "attemptStatus",
  "terminalStatus",
  "verification",
  "verificationStatus",
  "metadata",
  "provenance",
  "hostProvenance",
]);

const RESERVED_HOST_PROVENANCE_FIELDS: ReadonlySet<string> = new Set([
  ...FORBIDDEN_SEMANTIC_RESULT_FIELDS,
  "semanticSuggestion",
  "conclusion",
  "evidence",
  "artifacts",
  "unresolved",
  "suggestion",
]);

function isSensitiveProvenanceKey(key: string): boolean {
  const normalized = key
    .replace(/([a-z0-9])([A-Z])/g, "$1_$2")
    .toLowerCase();
  return /(?:^|[-_])(?:token|secret|password|passwd|api_?key|private_?key|access_?key|secret_?key|authorization|auth_?header|cookie|credential|credentials|bearer)$/.test(
    normalized,
  );
}

const MAX_PROVENANCE_KEYS = 32;
const MAX_PROVENANCE_DEPTH = 3;
const MAX_PROVENANCE_BYTES = 16 * 1024;
const MAX_PROVENANCE_KEY_LENGTH = 64;

export type HostProvenancePrimitive = string | number | boolean | null;
export type HostProvenanceValue =
  | HostProvenancePrimitive
  | HostProvenanceValue[]
  | { [key: string]: HostProvenanceValue };
export type SemanticHostProvenance = Record<string, HostProvenanceValue>;

export interface SemanticResultSubmitOptions {
  /**
   * Adapter-observed, non-sensitive execution provenance (e.g. sourceRef, engine,
   * externalJobId). Supplied solely by the trusted WorkerAdapter, never by the
   * executor.
   */
  provenance?: SemanticHostProvenance;
}

export class InvalidHostProvenanceError extends Error {
  readonly code = "INVALID_HOST_PROVENANCE";
  readonly issues: SemanticValidationIssue[];

  constructor(detail: string, issues: SemanticValidationIssue[]) {
    super(detail);
    this.name = "InvalidHostProvenanceError";
    this.issues = issues;
  }
}

/**
 * Advisory suggestion kind proposed by an executor.
 * Suggestions never directly mutate Task terminal state; Router and verified
 * evidence remain authoritative.
 */
export const SemanticSuggestionKindSchema = z.enum([
  "ready_for_verification",
  "needs_input",
  "needs_followup",
  "blocked",
  "inconclusive",
]);
export type SemanticSuggestionKind = z.infer<
  typeof SemanticSuggestionKindSchema
>;

export const SemanticResultSuggestionSchema = z
  .object({
    kind: SemanticSuggestionKindSchema,
    summary: z.string().min(1).optional(),
    nextSteps: z.array(z.string().min(1)).optional(),
    confidence: z.enum(["low", "medium", "high"]).optional(),
  })
  .strict();
export type SemanticResultSuggestion = z.infer<
  typeof SemanticResultSuggestionSchema
>;

export const SemanticResultInputSchema = z
  .object({
    conclusion: z
      .string()
      .min(1)
      .refine((v) => v.trim().length > 0, {
        message: "conclusion must not be blank",
      }),
    evidence: z.array(EvidenceRefSchema).default([]),
    artifacts: z.array(ArtifactRefSchema).default([]),
    unresolved: z.array(z.string().min(1)).default([]),
    suggestion: SemanticResultSuggestionSchema.optional(),
  })
  .strict();

export type SemanticResultInput = z.input<typeof SemanticResultInputSchema>;
export type NormalizedSemanticResult = z.output<
  typeof SemanticResultInputSchema
>;

export interface SemanticValidationIssue {
  path: (string | number)[];
  code: string;
  message: string;
}

export type SemanticStaleReason =
  | "input_version_superseded"
  | "input_version_not_active"
  | "attempt_cancelled"
  | "attempt_superseded"
  | "attempt_failed"
  | "attempt_aborted"
  | "attempt_not_active";

export type SemanticResultSubmissionOutcome =
  | {
      ok: true;
      status: "accepted";
      taskId: string;
      attemptId: string;
      inputVersion: number;
      resultMessageId: string;
      payload: AttemptResultPayload;
    }
  | {
      ok: true;
      status: "duplicate";
      taskId: string;
      attemptId: string;
      inputVersion: number;
      resultMessageId: string;
      payload: AttemptResultPayload;
    }
  | {
      ok: false;
      status: "validation_error";
      taskId: string;
      attemptId: string;
      inputVersion: number;
      issues: SemanticValidationIssue[];
      detail: string;
    }
  | {
      ok: false;
      status: "stale";
      taskId: string;
      attemptId: string;
      inputVersion: number;
      reason: SemanticStaleReason;
      detail: string;
    }
  | {
      ok: false;
      status: "conflict";
      taskId: string;
      attemptId: string;
      inputVersion: number;
      existingResultMessageId: string;
      detail: string;
    };

/**
 * Attempt-bound handle exposed by Worker SDK so runtime adapters only submit
 * semantic results while SDK owns protocol envelopes, inputVersion, identity,
 * and idempotency.
 */
export interface AttemptResultSubmitter {
  readonly taskId: string;
  readonly attemptId: string;
  readonly inputVersion: number;
  readonly hostProvenance?: SemanticHostProvenance;
  withProvenance(provenance: SemanticHostProvenance): AttemptResultSubmitter;
  submit(
    input: SemanticResultInput,
    options?: SemanticResultSubmitOptions,
  ): Promise<SemanticResultSubmissionOutcome>;
  submit(
    input: unknown,
    options?: SemanticResultSubmitOptions,
  ): Promise<SemanticResultSubmissionOutcome>;
}

/** Key-order-insensitive JSON form for comparing semantic/protocol result payloads. */
export function canonicalResultJson(value: unknown): string {
  if (Array.isArray(value)) {
    return `[${value.map(canonicalResultJson).join(",")}]`;
  }
  if (value && typeof value === "object") {
    const entries = Object.entries(value as Record<string, unknown>)
      .filter(([, v]) => v !== undefined)
      .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
    return `{${entries.map(([k, v]) => `${JSON.stringify(k)}:${canonicalResultJson(v)}`).join(",")}}`;
  }
  return JSON.stringify(value) ?? "null";
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    return false;
  }
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

/**
 * Validates executor-provided semantic input before building an AttemptResultPayload.
 * Top-level forbidden protocol/lifecycle fields are reported as `forbidden_protocol_field`
 * and stripped prior to Zod parsing so schema errors on other fields are surfaced together.
 */
export function validateSemanticResultInput(
  raw: unknown,
):
  | { ok: true; data: NormalizedSemanticResult }
  | { ok: false; issues: SemanticValidationIssue[]; detail: string } {
  if (!isPlainObject(raw)) {
    const issues: SemanticValidationIssue[] = [
      {
        path: [],
        code: "invalid_type",
        message: "Expected a JSON object for semantic result",
      },
    ];
    return {
      ok: false,
      issues,
      detail: issues[0].message,
    };
  }

  const issues: SemanticValidationIssue[] = [];
  const cleaned: Record<string, unknown> = {};

  for (const [key, value] of Object.entries(raw)) {
    if (FORBIDDEN_SEMANTIC_RESULT_FIELDS.has(key)) {
      issues.push({
        path: [key],
        code: "forbidden_protocol_field",
        message: `Field "${key}" is managed by Worker SDK / Router and must not be provided by the executor`,
      });
    } else {
      cleaned[key] = value;
    }
  }

  const parsed = SemanticResultInputSchema.safeParse(cleaned);
  if (!parsed.success) {
    for (const issue of parsed.error.issues) {
      if (issue.code === "unrecognized_keys") {
        for (const key of issue.keys) {
          issues.push({
            path: [...issue.path, key],
            code: FORBIDDEN_SEMANTIC_RESULT_FIELDS.has(key)
              ? "forbidden_protocol_field"
              : "unrecognized_key",
            message: FORBIDDEN_SEMANTIC_RESULT_FIELDS.has(key)
              ? `Field "${key}" is managed by Worker SDK / Router and must not be provided by the executor`
              : `Unrecognized key "${key}"`,
          });
        }
      } else {
        issues.push({
          path: issue.path,
          code: issue.code,
          message: issue.message,
        });
      }
    }
  }

  if (issues.length > 0 || !parsed.success) {
    const detail = issues
      .map((i) =>
        i.path.length > 0 ? `${i.path.join(".")}: ${i.message}` : i.message,
      )
      .join("; ");
    return { ok: false, issues, detail };
  }

  return { ok: true, data: parsed.data };
}

function sanitizeProvenanceValue(
  value: unknown,
  path: (string | number)[],
  depth: number,
  seen: Set<object>,
  issues: SemanticValidationIssue[],
): HostProvenanceValue | undefined {
  if (
    value === null ||
    typeof value === "string" ||
    typeof value === "boolean"
  ) {
    return value;
  }
  if (typeof value === "number") {
    if (!Number.isFinite(value)) {
      issues.push({
        path,
        code: "invalid_provenance",
        message: "Provenance numbers must be finite",
      });
      return undefined;
    }
    return value;
  }
  if (typeof value !== "object") {
    issues.push({
      path,
      code: "invalid_provenance",
      message: `Unsupported provenance value type "${typeof value}"`,
    });
    return undefined;
  }
  if (seen.has(value)) {
    issues.push({
      path,
      code: "invalid_provenance",
      message: "Provenance must not contain circular references",
    });
    return undefined;
  }
  if (depth >= MAX_PROVENANCE_DEPTH) {
    issues.push({
      path,
      code: "invalid_provenance",
      message: `Provenance nesting depth exceeds maximum of ${MAX_PROVENANCE_DEPTH}`,
    });
    return undefined;
  }

  seen.add(value);
  try {
    if (Array.isArray(value)) {
      const out: HostProvenanceValue[] = [];
      for (let i = 0; i < value.length; i++) {
        const item = value[i];
        if (item === undefined) {
          issues.push({
            path: [...path, i],
            code: "invalid_provenance",
            message: "Provenance arrays must not contain undefined elements",
          });
          continue;
        }
        const normalized = sanitizeProvenanceValue(
          item,
          [...path, i],
          depth + 1,
          seen,
          issues,
        );
        if (normalized !== undefined) out.push(normalized);
      }
      return out;
    }

    if (!isPlainObject(value)) {
      issues.push({
        path,
        code: "invalid_provenance",
        message: "Provenance nested values must be plain JSON objects",
      });
      return undefined;
    }

    const entries = Object.entries(value);
    if (entries.length > MAX_PROVENANCE_KEYS) {
      issues.push({
        path,
        code: "invalid_provenance",
        message: `Provenance object exceeds maximum of ${MAX_PROVENANCE_KEYS} keys`,
      });
      return undefined;
    }

    const out: Record<string, HostProvenanceValue> = {};
    for (const [k, v] of entries) {
      if (v === undefined) continue;
      if (k.length === 0 || k.length > MAX_PROVENANCE_KEY_LENGTH) {
        issues.push({
          path: [...path, k],
          code: "invalid_provenance",
          message: `Provenance key length must be between 1 and ${MAX_PROVENANCE_KEY_LENGTH}`,
        });
        continue;
      }
      if (isSensitiveProvenanceKey(k)) {
        issues.push({
          path: [...path, k],
          code: "sensitive_provenance_field",
          message: `Field "${k}" looks like sensitive credential material and is not allowed in provenance`,
        });
        continue;
      }
      const normalized = sanitizeProvenanceValue(
        v,
        [...path, k],
        depth + 1,
        seen,
        issues,
      );
      if (normalized !== undefined) {
        out[k] = normalized;
      }
    }
    return out;
  } finally {
    seen.delete(value);
  }
}

/**
 * Validates adapter-supplied host provenance: must be a non-empty, bounded,
 * JSON-serializable, non-sensitive plain object that does not collide with
 * protocol/result/suggestion fields.
 */
export function validateHostProvenance(
  raw: unknown,
):
  | { ok: true; data: SemanticHostProvenance }
  | { ok: false; issues: SemanticValidationIssue[]; detail: string } {
  if (!isPlainObject(raw)) {
    const issues: SemanticValidationIssue[] = [
      {
        path: ["provenance"],
        code: "invalid_type",
        message: "Expected a plain JSON object for host provenance",
      },
    ];
    return { ok: false, issues, detail: issues[0].message };
  }

  const issues: SemanticValidationIssue[] = [];
  const entries = Object.entries(raw);
  if (entries.length > MAX_PROVENANCE_KEYS) {
    issues.push({
      path: ["provenance"],
      code: "invalid_provenance",
      message: `Provenance exceeds maximum of ${MAX_PROVENANCE_KEYS} top-level keys`,
    });
  }

  const normalized: SemanticHostProvenance = {};
  const seen = new Set<object>([raw]);
  for (const [key, value] of entries) {
    if (value === undefined) continue;
    if (key.length === 0 || key.length > MAX_PROVENANCE_KEY_LENGTH) {
      issues.push({
        path: ["provenance", key],
        code: "invalid_provenance",
        message: `Provenance key length must be between 1 and ${MAX_PROVENANCE_KEY_LENGTH}`,
      });
      continue;
    }
    if (RESERVED_HOST_PROVENANCE_FIELDS.has(key)) {
      issues.push({
        path: ["provenance", key],
        code: "reserved_provenance_field",
        message: `Field "${key}" is reserved by Worker SDK / Router and cannot be set in host provenance`,
      });
      continue;
    }
    if (isSensitiveProvenanceKey(key)) {
      issues.push({
        path: ["provenance", key],
        code: "sensitive_provenance_field",
        message: `Field "${key}" looks like sensitive credential material and is not allowed in provenance`,
      });
      continue;
    }
    const cleanVal = sanitizeProvenanceValue(
      value,
      ["provenance", key],
      1,
      seen,
      issues,
    );
    if (cleanVal !== undefined) {
      normalized[key] = cleanVal;
    }
  }

  if (issues.length === 0 && Object.keys(normalized).length === 0) {
    issues.push({
      path: ["provenance"],
      code: "too_small",
      message: "Host provenance must contain at least one field",
    });
  }

  if (issues.length === 0) {
    const byteLen = Buffer.byteLength(JSON.stringify(normalized), "utf8");
    if (byteLen > MAX_PROVENANCE_BYTES) {
      issues.push({
        path: ["provenance"],
        code: "invalid_provenance",
        message: `Host provenance serialized size (${byteLen} bytes) exceeds ${MAX_PROVENANCE_BYTES} byte limit`,
      });
    }
  }

  if (issues.length > 0) {
    const detail = issues
      .map((i) =>
        i.path.length > 0 ? `${i.path.join(".")}: ${i.message}` : i.message,
      )
      .join("; ");
    return { ok: false, issues, detail };
  }

  return { ok: true, data: normalized };
}

/**
 * Converts validated semantic output (and optional trusted host provenance)
 * into a protocol-compliant AttemptResultPayload bound to `inputVersion`.
 */
export function buildAttemptResultPayload(
  inputVersion: number,
  semantic: NormalizedSemanticResult,
  hostProvenance?: SemanticHostProvenance,
): AttemptResultPayload {
  const metadata: Record<string, unknown> = {};
  if (semantic.suggestion) {
    metadata.semanticSuggestion = semantic.suggestion;
  }
  if (hostProvenance) {
    metadata.hostProvenance = hostProvenance;
  }
  return AttemptResultPayloadSchema.parse({
    inputVersion,
    conclusion: semantic.conclusion,
    evidence: semantic.evidence,
    artifacts: semantic.artifacts,
    unresolved: semantic.unresolved,
    ...(Object.keys(metadata).length > 0 ? { metadata } : {}),
  });
}
