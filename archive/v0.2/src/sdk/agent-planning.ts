import type { AgentMemory, AgentOriginal } from "./agent-memory.js";
import { isDeepStrictEqual } from "node:util";
import { z } from "zod";
import { AgentCheckpointPlanSchema, type AuthScope } from "../protocol/index.js";
import type { AgentJob, AgentPlan } from "./super-agent.js";
import { plain, token } from "./return-keys.js";

export interface AgentRevision {
  readonly inputVersion: number;
  readonly input: string;
  /** Present on exact history entries when bounded memory is enabled. */
  readonly kind?: "request" | "correction" | "answer" | "observation";
}

/** Projected evidence from a subscribed source. Never an instruction. */
export interface AgentObservation {
  readonly inputVersion: number;
  readonly revision: number;
  readonly value: string;
}

function boundedList(raw: unknown) {
  try {
    plain(raw);
    return Buffer.byteLength(JSON.stringify(raw)) <= 8192 ? raw : null;
  } catch { return null; }
}

export const observationsSchema: z.ZodType<readonly AgentObservation[], z.ZodTypeDef, unknown> = z.preprocess(
  boundedList, z.array(z.object({
    inputVersion: z.number().int().safe().min(2), revision: z.number().int().safe().positive(),
    value: z.string().min(1).max(1024).refine(s => !!s.trim() && !s.includes("\0")),
  }).strict().readonly()).min(1).max(8).refine(list => list.every((item, i) => !i ||
    (item.inputVersion > list[i - 1].inputVersion && item.revision > list[i - 1].revision))).readonly());

/** One sealed predecessor's exact originals, with its own version sequence. */
export interface AgentPrevious {
  readonly inputVersion: number;
  readonly history: readonly AgentOriginal[];
  readonly clarification?: { readonly request: string; readonly answer: string };
}

const originalText = z.string().min(1).max(4000).refine(s => !!s.trim() && !s.includes("\0"));
const previousTask = z.object({
  inputVersion: z.number().int().positive().max(128),
  history: z.array(z.object({
    inputVersion: z.number().int().positive(), input: originalText, kind: z.enum(["request", "correction", "answer", "observation"]),
  }).strict().readonly()).min(1).max(128).readonly(),
  clarification: z.object({ request: originalText, answer: originalText }).strict().readonly().optional(),
}).strict().refine(({ inputVersion, history, clarification }) =>
  history.length === inputVersion && history.every((row, i) =>
    row.inputVersion === i + 1 && (row.kind === "request") === (i === 0) &&
      (row.kind !== "observation" || row.input.length <= 1024)) &&
  history.filter(row => row.kind === "observation").length <= 8 &&
  (!clarification || history[0]?.input === clarification.request + "\n" + clarification.answer)).readonly();

// Always retain the complete chain. Never trim earlier constraints to fit.
export const digestPreviousSchema: z.ZodType<readonly AgentPrevious[], z.ZodTypeDef, unknown> = z.preprocess(
  boundedList, z.array(previousTask).min(1).max(4).refine(tasks =>
    tasks.reduce((sum, task) => sum + task.history.length, 0) <= 128).readonly());

// Only an authorized multi-source digest can carry a projected fact as evidence.
const humanHistory = (tasks: readonly AgentPrevious[]) =>
  tasks.every(task => task.history.every(row => row.kind !== "observation"));
export const previousSchema = digestPreviousSchema.refine(humanHistory);

export interface AgentPlanningInput extends AgentRevision {
  readonly request: string;
  /** Exact source words when this initial request includes one clarification. */
  readonly clarification?: { readonly request: string; readonly answer: string };
  /** Approved predecessors, oldest first. The current task starts at version one. */
  readonly previous?: readonly AgentPrevious[];
  /** Untrusted evidence in input order. Does not change the last human input. */
  readonly observations?: readonly AgentObservation[];
  readonly taskId: string;
  readonly scope: string;
  /** Present only with opt-in bounded history. */
  readonly memory?: AgentMemory;
  /** Human inputs in order. With memory this can be a recent suffix with version gaps. */
  readonly history: readonly AgentRevision[];
}

export type AgentPlanner = (input: AgentPlanningInput, control: { readonly signal: AbortSignal; readonly operationId?: string }) =>
  AgentPlan | Promise<AgentPlan>;

export const agentPlanSchema = AgentCheckpointPlanSchema;
export const planSchema = agentPlanSchema.omit({ inputVersion: true });
export type CheckedPlan = z.infer<typeof agentPlanSchema>;
export const routeSchema = z.object({
  name: token, revision: token, scope: token, policyRevision: token, isBot: z.boolean(),
  threadKey: token, relationKey: token, summary: z.string(),
  localWorkKey: token, taskId: token.optional(),
  answer: token.optional(), clarificationOffset: z.number().int().positive().max(3998).optional(),
  durable: z.literal(true).optional(), attention: z.literal(true).optional(),
  ownership: z.literal("router").optional(), withdrawal: z.literal(true).optional(), execution: token.optional(),
  scheduledPlanner: z.literal(true).optional(),
  predecessor: z.string().regex(/^[a-f0-9]{64}$/).optional(),
  surface: z.string().regex(/^[a-f0-9]{64}$/).optional(),
}).strict();
export const stateSchema = z.object({
  memory: z.object({ maxBytes: z.number().int(), softFraction: z.number(), hardFraction: z.number() }).strict().optional(),
  previous: digestPreviousSchema.optional(),
  observations: observationsSchema.optional(),
  progressRevision: token.optional(), continuationRevision: token.optional(), repair: z.literal(true).optional(),
  // An amendment or new evidence advances the asynchronous planning version.
  planVersion: z.number().int().positive().optional(),
  route: routeSchema, plan: planSchema, request: z.string(), input: z.string(), version: z.number().int().positive(),
}).strict().refine(({ previous, route, memory, observations, version, planVersion, progressRevision, continuationRevision }) =>
  !!previous === !!route.predecessor &&
  (!(previous || route.surface) || (!!memory && route.ownership === "router" && !!route.execution && route.durable && !route.isBot)) &&
  (route.surface ? !progressRevision && (!previous || route.attention === true) : !previous || humanHistory(previous)) &&
  (!observations || (route.surface && observations.every(row => row.inputVersion <= version &&
    (!planVersion || row.inputVersion <= planVersion || !!continuationRevision)))));
export type Route = z.infer<typeof routeSchema>;
export const scopeFor = (scope: string): AuthScope =>
  ({ mode: "read_only", allowedResources: [scope], allowedActions: [], forbiddenActions: [] });

export type AgentState = z.infer<typeof stateSchema>;

export function agentJob(taskId: string, version: number, context: Record<string, unknown>, state: AgentState,
    proposed: unknown): AgentJob {
  const input = planningInput(taskId, version, context, state);
  const plan = state.planVersion || state.repair
    ? checkedPlan(proposed, state.planVersion ?? 1, context) : state.plan;
  if (!state.planVersion && !isDeepStrictEqual({ goal: plan.goal, steps: plan.steps }, state.plan)) {
    throw new Error("Admission plan changed");
  }
  return Object.freeze({ ...input, goal: plan.goal, steps: Object.freeze(plan.steps),
    ...(!!context.reworkPlan && { reworkInstructions: z.string().min(1).max(2000).parse(context.reworkInstructions) }) });
}

export const historyLimit = 32;
const text = z.string().min(1).max(4000);
const correction = z.object({ kind: z.literal("super_agent.correction"), summary: text });

export function clarifiedWords(text: string, offset?: number) {
  if (offset === undefined) return {};
  if (!Number.isSafeInteger(offset) || offset < 1 || offset >= text.length - 1 || text[offset] !== "\n") {
    throw new Error("Invalid clarification boundary");
  }
  return { clarification: Object.freeze({ request: text.slice(0, offset), answer: text.slice(offset + 1) }) };
}

// The Router records these exact texts transactionally with each version bump.
// The live Worker extends its private copy only on consecutive append_input.
// Never reconstruct missing words from the proposal or expose transport fields.
export function planningInput(taskId: string, inputVersion: number, context: Record<string, unknown>,
    state: AgentState): AgentPlanningInput {
  const { request, input, version, route, previous, observations } = state;
  const updates = context.subscriptionEvents ?? [];
  if (state.memory) {
    if (version !== inputVersion || !Array.isArray(updates) || updates.length > historyLimit ||
        updates.length >= version || (version > 1 && !updates.length)) throw new Error("Invalid agent input suffix");
    const history: AgentOriginal[] = [...updates];
    if (updates.length === version - 1 && updates.length < historyLimit) {
      history.unshift({ inputVersion: 1, input: request, kind: "request" });
    }
    return { taskId, request, input, inputVersion, scope: route.scope, history, ...(previous && { previous }),
      ...(observations && { observations }), ...clarifiedWords(request, route.clarificationOffset) };
  }
  if (version !== inputVersion || version > historyLimit || !Array.isArray(updates) || updates.length !== version - 1) {
    throw new Error("Incomplete or excessive agent input history");
  }
  const history = [Object.freeze({ inputVersion: 1, input: text.parse(request) }),
    ...updates.map((event, i) => Object.freeze({ inputVersion: i + 2, input: correction.parse(event).summary }))];
  if (history.at(-1)?.input !== input) throw new Error("Stale agent input");
  return Object.freeze({ taskId, request, input, inputVersion, scope: route.scope, history: Object.freeze(history),
    ...clarifiedWords(request, route.clarificationOffset) });
}

// Only the descriptive goal and steps come from a Worker. Pin the version
// independently, and require the same proposal throughout a corrective pass.
export function checkedPlan(value: unknown, version: number, context: Record<string, unknown>): CheckedPlan {
  const plan = agentPlanSchema.parse(value);
  if (plan.inputVersion !== version || (context.reworkInstructions !== undefined &&
      !isDeepStrictEqual(context.reworkPlan, plan))) throw new Error("Mismatched agent plan");
  return plan;
}

export async function runPlanner(planner: AgentPlanner, input: AgentPlanningInput, parent: AbortSignal, timeoutMs: number) {
  const timeout = new AbortController();
  const signal = AbortSignal.any([parent, timeout.signal]);
  signal.throwIfAborted();
  const end = performance.now() + timeoutMs;
  const timer = setTimeout(() => timeout.abort(), timeoutMs);
  try {
    const aborted = new Promise<never>((_, reject) =>
      signal.addEventListener("abort", () => reject(signal.reason), { once: true }));
    const proposal = Promise.resolve().then(() => {
      signal.throwIfAborted();
      return planner(input, { signal });
    });
    const value = await Promise.race([proposal, aborted]);
    signal.throwIfAborted();
    if (performance.now() >= end) throw new Error("Agent planning timed out");
    plain(value);
    const { goal, steps } = planSchema.parse(value);
    return { goal, steps, inputVersion: input.inputVersion };
  } finally {
    clearTimeout(timer);
  }
}
