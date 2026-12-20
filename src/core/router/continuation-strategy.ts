import crypto from "node:crypto";
import { z } from "zod";
import type { ContinuationExecutorInput, ContinuationProposal, ContinuationStrategyPolicy } from "../../sdk/index.js";
import type { ContinuationProgressRecord } from "../store/types.js";

export const StrategyIdSchema = z.string().regex(/^[a-z][a-z0-9_-]{0,63}$/);
export const ContinuationStrategySchema = z.object({
  initial: StrategyIdSchema,
  allowed: z.array(StrategyIdSchema).min(1).max(16),
  maxStalledReworks: z.number().int().min(0).max(Number.MAX_SAFE_INTEGER),
  maxLocalReworks: z.number().int().min(1).max(Number.MAX_SAFE_INTEGER).optional(),
}).strict().refine(
  ({ initial, allowed }) => allowed.includes(initial) && new Set(allowed).size === allowed.length,
  "allowed strategies must be unique and include the initial strategy",
);

const stableKey = z.string().regex(/^[a-zA-Z0-9][a-zA-Z0-9_.:/-]{0,95}$/);
const evidenceSchema = z.object({
  evidenceKeys: z.array(stableKey).max(64).optional(),
  findingKeys: z.array(stableKey).max(64).optional(),
}).strict();
const maxSeenKeys = 4096;
const digest = (value: unknown) => crypto.createHash("sha256").update(JSON.stringify(value)).digest("hex");

function verifiedKeys(value: unknown) {
  const parsed = evidenceSchema.safeParse(value === undefined ? {} : value);
  if (!parsed.success) return null;
  return {
    evidence: [...new Set(parsed.data.evidenceKeys ?? [])].map((key) => digest(["evidence", key])),
    findings: [...new Set(parsed.data.findingKeys ?? [])].map((key) => digest(["finding", key])),
  };
}

/** Ignore reorderings, repeated summaries, and disappearance of known keys. */
export function hasNewVerifiedProgress(previous: unknown, current: unknown): boolean {
  const before = verifiedKeys(previous);
  const after = verifiedKeys(current);
  if (!after) return false;
  const known = new Set([...(before?.evidence ?? []), ...(before?.findings ?? [])]);
  return [...after.evidence, ...after.findings].some((key) => !known.has(key));
}

type StrategyObservation =
  | { blocked: string; view?: never; state?: never; novel?: never }
  | {
      blocked?: never;
      view: NonNullable<ContinuationExecutorInput["strategy"]>;
      state: ContinuationProgressRecord;
      novel: boolean;
    };

/**
 * Only stable IDs supplied by the authoritative verifier are progress.
 * IDs which merely disappear and reappear never grant another retry window.
 */
export function observeStrategy(
  policy: ContinuationStrategyPolicy,
  previous: ContinuationProgressRecord | undefined,
  verificationKeys: unknown,
): StrategyObservation {
  const verified = verifiedKeys(verificationKeys);
  if (!verified) return { blocked: "invalid_continuation_progress" };
  const { evidence, findings } = verified;
  const keys = [...evidence, ...findings].sort();
  const seen = new Set(previous?.seenKeys ?? []);
  const novelEvidenceCount = evidence.filter((key) => !seen.has(key)).length;
  const novelFindingCount = findings.filter((key) => !seen.has(key)).length;
  const novel = novelEvidenceCount + novelFindingCount > 0;
  const progressFingerprint = digest(keys);
  const waiting = previous?.waiting ?? false;
  if (!novel && waiting) return { blocked: "continuation_waiting_for_progress" };
  const stalledReworks = novel ? 0 : previous?.stalledReworks ?? 0;
  if (!novel && stalledReworks >= policy.maxStalledReworks) return { blocked: "continuation_no_progress" };
  for (const key of keys) seen.add(key);
  if (seen.size > maxSeenKeys) return { blocked: "continuation_progress_history_full" };

  const selected = previous?.selected ?? policy.initial;
  const tried = novel ? [] : previous?.tried ?? [];
  const { maxLocalReworks } = policy;
  const localReworks = maxLocalReworks === undefined ? undefined :
    Object.fromEntries(policy.allowed.map((id) => [id, novel ? 0 : previous?.localReworks?.[id] ?? 0]));
  const available = policy.allowed.filter((id) =>
    (id === selected || !tried.includes(id)) &&
    (maxLocalReworks === undefined || (localReworks?.[id] ?? 0) < maxLocalReworks));
  if (available.length === 0) return { blocked: "continuation_no_alternative" };
  return {
    novel,
    state: {
      selected, tried, seenKeys: [...seen], progressFingerprint, stalledReworks, waiting: false,
      ...(localReworks === undefined ? {} : { localReworks }),
    },
    view: Object.freeze({
      selected, tried: Object.freeze([...tried]), available: Object.freeze(available), progressFingerprint,
      novelEvidenceCount, novelFindingCount, stalledReworks,
      ...(localReworks === undefined ? {} : { maxLocalReworks, localReworks: Object.freeze({ ...localReworks }) }),
    }),
  };
}

/** Advance state only after the Router has accepted the action and its authority checks. */
export function applyStrategy(
  observation: Extract<StrategyObservation, { state: ContinuationProgressRecord }>,
  proposal: ContinuationProposal,
): ContinuationProgressRecord | null {
  const state = observation.state;
  if (proposal.action === "noop") return { ...state, waiting: true };
  const selected = proposal.strategyId ?? state.selected;
  if (!observation.view.available.includes(selected)) return null;
  return {
    ...state,
    selected,
    tried: [...new Set([...state.tried, selected])],
    stalledReworks: state.stalledReworks + (observation.novel ? 0 : 1),
    ...(state.localReworks === undefined ? {} : {
      localReworks: { ...state.localReworks, [selected]: (state.localReworks[selected] ?? 0) + 1 },
    }),
  };
}
