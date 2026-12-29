import { createHash } from "node:crypto";
import type { WorkerExecutionCallbacks } from "./types.js";
import {
  canonicalResultJson, validateSemanticResultInput,
  type SemanticResultSubmissionOutcome,
} from "./semantic-result.js";
import type { DeliveredResultReceipt } from "../protocol/index.js";

const maxBytes = 1024 * 1024;
const opaque = /^[A-Za-z0-9][A-Za-z0-9_.:-]{0,159}$/;
export type NativeOutputReason = NonNullable<DeliveredResultReceipt["nativeReason"]>;

/** Implemented by the trusted runtime adapter, not by executor output.
 * Candidate extraction is deliberately adapter-specific; the SDK never
 * dereferences file names, parses shell output heuristically, or picks a winner. */
export interface NativeOutputAdapter {
  extractCandidates(original: Uint8Array): readonly unknown[];
  /** Persist immutable original evidence before returning the opaque receipt.
   * The independently configured Router recovery plugin must be able to retrieve
   * these exact bytes using the bound receipt, with no caller-selected paths. */
  retainOriginal(binding: Readonly<{
    taskId: string; attemptId: string; inputVersion: number; externalJobId: string;
    operation: string; sha256: string; reason: NativeOutputReason;
  }>, original: Uint8Array): Promise<string>;
}

export type NativeOutputOutcome =
  | { kind: "semantic"; submission: SemanticResultSubmissionOutcome }
  | { kind: "execution_failed" }
  | { kind: "unsupported" }
  | { kind: "unresolved"; receipt: DeliveredResultReceipt; delivery:"queued"|"recorded"|"unavailable" };

/** Use only once the trusted adapter has observed the actual execution end.
 * The exit outcome, externalJobId and operation come from that adapter, never
 * from candidate data. The original bytes may encode text, file identifiers
 * or a structured delivery; bytes are retained only by the trusted provider. */
export async function submitNativeOutput(
  callbacks: WorkerExecutionCallbacks, adapter: NativeOutputAdapter,
  execution: Readonly<{ outcome: "completed" | "failed"; externalJobId: string; operation: string }>,
  original: Uint8Array,
): Promise<NativeOutputOutcome> {
  if (!callbacks.nativeResultRecoveryEnabled || !callbacks.assertNativeOutputBinding || !callbacks.reportUnresolvedResult) return {kind:"unsupported"};
  if (!(original instanceof Uint8Array) || original.byteLength > maxBytes ||
      !opaque.test(execution.operation) || !execution.externalJobId || execution.externalJobId.length > 512 ||
      !["completed", "failed"].includes(execution.outcome)) throw new Error("invalid native delivery boundary");
  callbacks.assertNativeOutputBinding(execution.externalJobId);
  const bytes = Uint8Array.from(original);
  if (execution.outcome === "failed") {
    await callbacks.reportFailed("Trusted adapter reported execution failure");
    return { kind: "execution_failed" };
  }
  const sha256 = createHash("sha256").update(bytes).digest("hex");
  let reason: NativeOutputReason = bytes.length ? "invalid_format" : "missing_evidence";
  let candidates: readonly unknown[] = [];
  if (bytes.length) {
    try {
      const extracted = adapter.extractCandidates(Uint8Array.from(bytes));
      if (Array.isArray(extracted) && extracted.length <= 16) candidates = extracted;
    } catch { /* preserve original, require review */ }
  }
  const valid = new Map<string, unknown>();
  let invalid = false;
  for (const candidate of candidates) {
    try {
      if (Buffer.byteLength(JSON.stringify(candidate) ?? "") > 256 * 1024) { invalid = true; continue; }
      const result = validateSemanticResultInput(candidate);
      if (!result.ok) {
        invalid = true;
        if (result.issues.some(i => i.code === "forbidden_protocol_field")) reason = "identity_conflict";
      } else valid.set(canonicalResultJson(result.data), result.data);
    } catch { invalid = true; }
  }
  if (!invalid && valid.size === 1) {
    return { kind: "semantic", submission: await callbacks.resultSubmitter.submit(valid.values().next().value,
      { provenance: { nativeOutputSha256: sha256, nativeOperation: execution.operation } }) };
  }
  if (reason !== "identity_conflict" && valid.size > 1) reason = "ambiguous";
  const { taskId, attemptId, inputVersion } = callbacks.resultSubmitter;
  const receiptId = await adapter.retainOriginal(Object.freeze({
    taskId, attemptId, inputVersion, externalJobId: execution.externalJobId,
    operation: execution.operation, sha256, reason,
  }), Uint8Array.from(bytes));
  if (!opaque.test(receiptId)) throw new Error("invalid opaque evidence receipt");
  const receipt = { receiptId, externalJobId: execution.externalJobId, inputVersion, sha256, nativeReason: reason, nativeOperation: execution.operation };
  const delivery=await callbacks.reportUnresolvedResult(receipt);
  return { kind: "unresolved", receipt, delivery };
}
