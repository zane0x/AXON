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
]);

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
  submit(input: SemanticResultInput): Promise<SemanticResultSubmissionOutcome>;
  submit(input: unknown): Promise<SemanticResultSubmissionOutcome>;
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

/**
 * Converts validated semantic output into a protocol-compliant AttemptResultPayload
 * bound to the SDK-managed `inputVersion`.
 */
export function buildAttemptResultPayload(
  inputVersion: number,
  semantic: NormalizedSemanticResult,
): AttemptResultPayload {
  return AttemptResultPayloadSchema.parse({
    inputVersion,
    conclusion: semantic.conclusion,
    evidence: semantic.evidence,
    artifacts: semantic.artifacts,
    unresolved: semantic.unresolved,
    ...(semantic.suggestion
      ? { metadata: { semanticSuggestion: semantic.suggestion } }
      : {}),
  });
}
