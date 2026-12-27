import { isDeepStrictEqual as same } from "node:util";
import { z } from "zod";
import type { AgentProgressMarker } from "../protocol/index.js";
import { proposal, readerFactSchema, snapshot, type AgentReadFact, type AgentReaderProposal } from "./agent-reader-contract.js";
import type { AgentProgressPoint } from "./agent-scan.js";

// This symbol stays inside the SDK. The wire still carries a single scan
// point and its usual binding to the accepted packet and checked plan.
export const readerProgress = Symbol("immutable reader");
export function readerRevision(value: unknown) {
  return typeof value === "string" && /^reader\.v1\.[0-9a-f]{64}$/.test(value);
}
type Decision = Extract<AgentReaderProposal, { kind: "read" | "finish" }>;
export type Next = "ready" | "proposing" | Decision;
const step = z.object({
  attemptId: z.string().min(1), facts: z.array(readerFactSchema).max(5),
  reads: z.number().int().min(0).max(5),
  next: z.union([z.literal("ready"), z.literal("proposing"), proposal.refine(
    (p): p is Extract<typeof p, Decision> => p.kind === "read" || p.kind === "finish")]),
  report: z.string().regex(/^[a-f0-9]{64}$/).optional(),
}).strict();

export function readerPoint(attemptId: string, facts: readonly AgentReadFact[], reads: number, next: Next,
    report?: string): AgentProgressPoint {
  // Each read consumes a proposal, a reservation and an accepted fact.
  // A repeated reservation increments only the physical read counter.
  const units = 2 * facts.length + reads + Number(next !== "ready") +
    Number(typeof next === "object" && next.kind === "finish") + Number(!!report);
  return { units, state: { attemptId, facts, reads, next, ...(report && { report }) } };
}

export function parseStep(point: AgentProgressPoint) {
  const raw = snapshot(point.state, 8192);
  const parsed = step.parse(raw);
  const { attemptId, facts, reads, next, report } = parsed;
  if (!same(raw, parsed) || !same(readerPoint(attemptId, facts, reads, next, report), point) ||
      (!facts.length && (next === "ready" || (next === "proposing" && reads > 0))) ||
      (report && (typeof next === "string" || next.kind !== "finish"))) throw Error("Invalid reader progress");
  return raw as typeof parsed;
}

export function resumable({ next, reads, report }: ReturnType<typeof parseStep>, maxReads: number) {
  return !report && next !== "proposing" && (next === "ready" || next.kind !== "read" || reads < maxReads);
}

// In addition to validating each point independently, pin every transition
// to the exact durable prefix. A new owner can only repeat the pending read,
// finish an already checked decision, or begin a new turn from ready.
export function follows(previous: AgentProgressMarker | undefined, marker: AgentProgressMarker, owner: string) {
  const read = (m: AgentProgressMarker) => parseStep({ units: m.units, state: JSON.parse(m.json) });
  const { next, reads, facts, report } = read(marker);
  if (!previous) return next === "proposing" && !reads && !facts.length;
  const prior = read(previous);
  const before = prior.next;
  if (prior.report || marker.units !== previous.units + 1) return false;
  if (next === "ready") {
    const fact = facts.at(-1);
    return typeof before !== "string" && before.kind === "read" && previous.instanceId === owner &&
      prior.reads === reads && same(prior.facts, facts.slice(0, -1)) &&
      before.tool === fact?.tool && same(before.args, fact.args);
  }
  if (!same(prior.facts, facts)) return false;
  if (next === "proposing") return before === "ready" && prior.reads === reads;
  if (report) return same(before, next) && prior.reads === reads;
  return (before === "proposing" && previous.instanceId === owner ||
    (previous.instanceId !== owner && next.kind === "read" && same(before, next))) &&
    reads === prior.reads + Number(next.kind === "read");
}
