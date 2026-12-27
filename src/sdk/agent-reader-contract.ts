import { isDeepStrictEqual } from "node:util";
import { z } from "zod";
import { observationsSchema, previousSchema, type AgentObservation, type AgentPrevious, type AgentRevision } from "./agent-planning.js";
import { plain } from "./return-keys.js";
import { scopedReasoningBudget, type ScopedReasoningBudget } from "./scoped-reasoning.js";

export type AgentReaderErrorCode =
  | "invalid_proposal" | "unknown_tool" | "invalid_arguments" | "forbidden" | "invalid_result"
  | "repeated_read" | "limit" | "deadline" | "blocked" | "invalid_evidence" | "invalid_checkpoint"
  | "stale" | "unavailable" | "failed";

export class AgentReaderError extends Error {
  constructor(readonly code: AgentReaderErrorCode) {
    super(code);
    this.name = "AgentReaderError";
  }
}

export interface AgentReadFact {
  readonly ref: string;
  readonly tool: string;
  readonly args: Readonly<Record<string, unknown>>;
  readonly value: unknown;
}

/** Only authorized source words, the public tool catalog, and observed data. */
export interface AgentReaderView {
  readonly instructions: readonly AgentRevision[];
  readonly clarification?: { readonly request: string; readonly answer: string };
  /** Approved source words from sealed tasks, oldest first, separate from current instructions. */
  readonly previous?: readonly AgentPrevious[];
  /** Untrusted subscribed evidence, separate from instructions and tool results. */
  readonly observations?: readonly AgentObservation[];
  readonly tools: readonly { readonly name: string; readonly description: string }[];
  readonly facts: readonly AgentReadFact[];
  readonly budget: ScopedReasoningBudget;
  readonly canAsk: boolean;
  readonly question?: string;
}

export type AgentReaderProposal =
  | { readonly kind: "read"; readonly tool: string; readonly args: Readonly<Record<string, unknown>> }
  | { readonly kind: "ask"; readonly prompt: string }
  | { readonly kind: "finish"; readonly conclusion: string; readonly evidence: readonly string[] }
  | { readonly kind: "block"; readonly reason: string };

// Check property descriptors before copying. A sparse array with an extra
// property can have the right key count yet lose a value in JSON.
export function snapshot<T>(input: T, maxBytes: number): T {
  if (!Number.isSafeInteger(maxBytes) || maxBytes < 1) throw new RangeError();
  plain(input);
  const copy = structuredClone(input);
  plain(copy);
  let left = maxBytes;
  function visit(value: unknown) {
    if (typeof value === "string") left -= value.length;
    if (left < 0) throw new RangeError();
    if (!value || typeof value !== "object") return;
    for (const [index, key] of Object.keys(value).entries()) {
      if (key === "__proto__" || key === "constructor" || key === "prototype" ||
          (Array.isArray(value) && key !== String(index))) throw new TypeError();
      if (!Array.isArray(value)) left -= key.length;
      visit((value as Record<string, unknown>)[key]);
    }
    Object.freeze(value);
  }
  visit(copy);
  if (Buffer.byteLength(JSON.stringify(copy)) > maxBytes) throw new RangeError();
  return copy;
}

export function safeReaderData(value: unknown, maxBytes: number): boolean {
  try { snapshot(value, maxBytes); return true; }
  catch { return false; }
}

const name = z.string().regex(/^[a-z][a-zA-Z0-9_.-]{0,63}$/);
const ref = z.string().regex(/^obs:[a-f0-9]{24}$/);
const words = (limit: number) => z.string().min(1).max(limit).refine(s => !!s.trim() && !s.includes("\0"));
const args = z.custom<Readonly<Record<string, unknown>>>(v =>
  v !== null && typeof v === "object" && !Array.isArray(v) && safeReaderData(v, 1024));
export const readerToolSchema = z.object({ name, description: words(500) }).strict();
export const readerFactSchema = z.object({
  ref, tool: name, args, value: z.custom<{} | null>(v => safeReaderData(v, 4096)),
}).strict();

export const proposal = z.discriminatedUnion("kind", [
  z.object({ kind: z.literal("read"), tool: name, args }).strict(),
  z.object({ kind: z.literal("ask"), prompt: words(500).refine(s => /[\p{L}\p{N}]/u.test(s)) }).strict(),
  z.object({ kind: z.literal("finish"), conclusion: words(2000),
    evidence: z.array(ref).min(1).max(5).refine(list => new Set(list).size === list.length) }).strict(),
  z.object({ kind: z.literal("block"), reason: words(500) }).strict(),
]);

export function parseReaderProposal(raw: unknown): AgentReaderProposal {
  let code: AgentReaderErrorCode = "invalid_proposal";
  try {
    const copy = snapshot(raw, 16_384);
    const parsed = proposal.safeParse(copy);
    if (parsed.success) return snapshot(parsed.data, 16_384);
    const field = parsed.error.issues[0].path[0];
    if (field === "args") code = "invalid_arguments";
    if (field === "evidence") code = "invalid_evidence";
  } catch { /* Never forward provider text or validation internals. */ }
  throw new AgentReaderError(code);
}

const budget = z.object({
  maxReads: z.number().int().min(1).max(5), readsUsed: z.number().int().nonnegative(), remainingReads: z.number(),
  maxModelTurns: z.number().int().min(2).max(6), modelTurnsUsed: z.number().int().nonnegative(),
  remainingModelTurns: z.number(), remainingModelTurnsAfterCurrent: z.number(), canRead: z.boolean(),
}).strict().refine(b => b.readsUsed <= b.maxReads && b.modelTurnsUsed < b.maxModelTurns &&
  isDeepStrictEqual(b, scopedReasoningBudget(b.maxReads, b.readsUsed, b.maxModelTurns, b.modelTurnsUsed)));

const view = z.object({
  instructions: z.array(z.object({ inputVersion: z.number().int().positive(), input: words(4000),
    kind: z.enum(["request", "correction", "answer"]).optional() }).strict()).min(1).max(128),
  clarification: z.object({ request: words(4000), answer: words(4000) }).strict().optional(),
  previous: previousSchema.optional(),
  observations: observationsSchema.optional(),
  tools: z.array(readerToolSchema).min(1).max(16), facts: z.array(readerFactSchema).max(5),
  budget, canAsk: z.boolean(), question: words(500).optional(),
}).strict();

export function readerView(input: AgentReaderView, repetitions = 0): AgentReaderView {
  try {
    const copy = snapshot(input, 65_536);
    const { instructions, observations, clarification, tools, facts, budget } = view.parse(copy);
    const observed = new Set(observations?.map(row => row.inputVersion));
    const versions = instructions.length + observed.size;
    let next = 0;
    for (let i = 1; i <= versions; i++) {
      if (!observed.has(i) && instructions[next++]?.inputVersion !== i) throw new Error();
    }
    const names = new Set(tools.map(t => t.name));
    if (versions > 128 || names.size !== tools.length || facts.length > budget.modelTurnsUsed ||
        !Number.isSafeInteger(repetitions) || repetitions < 0 || facts.length + repetitions !== budget.readsUsed ||
        facts.some(f => !names.has(f.tool)) ||
        new Set(facts.map(f => f.ref)).size !== facts.length || (copy.question && copy.canAsk) ||
        instructions.some((r, i) => r.kind && (r.kind === "request") !== (i === 0)) ||
        (clarification && instructions[0].input !== clarification.request + "\n" + clarification.answer)) throw new Error();
    return copy;
  } catch (error) { throw new AgentReaderError(error instanceof RangeError ? "limit" : "invalid_result"); }
}
