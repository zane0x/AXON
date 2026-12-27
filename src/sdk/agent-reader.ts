import type { RoleGate } from "./agent-allowance.js";
import { createHash } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import { isPromise } from "node:util/types";
import { z } from "zod";
import {
  AgentReaderError, parseReaderProposal, readerFactSchema, readerToolSchema, readerView, safeReaderData, snapshot,
  type AgentReaderView, type AgentReaderProposal, type AgentReadFact, type AgentReaderErrorCode as Reason,
} from "./agent-reader-contract.js";
import { parseStep, readerPoint, readerProgress, resumable, type Next } from "./agent-reader-progress.js";
import type { AgentHostProgress } from "./agent-scan.js";
import { observationsSchema, previousSchema, type AgentRevision } from "./agent-planning.js";
import { scopedReasoningBudget } from "./scoped-reasoning.js";
import type { AgentContinuation, AgentExecution, AgentJob } from "./super-agent.js";
import { optionFields, token } from "./return-keys.js";

type Facts = readonly AgentReadFact[];
function stop(code: Reason): never { throw new AgentReaderError(code); }
function checked<T>(code: Reason, read: () => T): T {
  try { return read(); } catch { return stop(code); }
}

// Parsers may reject a field but may not silently strip, coerce or introduce
// one. Keep aliases retained by the parser separate from the accepted data.
function exact<T>(raw: unknown, parse: (raw: unknown) => T, code: Reason, bytes: number): T {
  return checked(code, () => {
    const data = snapshot(raw, bytes);
    const parsed = parse(structuredClone(data));
    if (!safeReaderData(parsed, bytes) || !isDeepStrictEqual(data, parsed)) stop(code);
    return data as T;
  });
}

// Box plain callback results before crossing an await. A data object with a
// "then" accessor must reach the descriptor checks without invoking it.
function boxed(raw: unknown) {
  return isPromise(raw) ? raw.then(value => ({ value })) : { value: raw };
}

export interface AgentReadToolOptions<A extends object, R> {
  readonly name: string;
  readonly description: string;
  parseArgs(raw: unknown): A;
  parseResult(raw: unknown): R;
  /** Recheck resource membership and required discoveries in prior facts. */
  allow(job: AgentJob, args: A, prior: Facts): boolean;
  read(job: AgentJob, args: A, signal: AbortSignal): unknown | Promise<unknown>;
  /** Validate the exact public result against the authoritative domain. */
  accept(job: AgentJob, args: A, value: R, prior: Facts): boolean;
}

const prepare = Symbol("prepare read");
export interface AgentReadTool {
  readonly name: string;
  readonly description: string;
  [prepare](job: AgentJob, args: unknown, prior: Facts): {
    read(signal: AbortSignal): unknown | Promise<unknown>;
    check(value: unknown): unknown;
  };
}

/** Bind the typed argument/result pair before combining heterogeneous tools. */
export function defineAgentReadTool<A extends object, R>(options: AgentReadToolOptions<A, R>): AgentReadTool {
  const { name, description } = readerToolSchema.parse({ name: options.name, description: options.description });
  const parseArgs = options.parseArgs.bind(options), parseResult = options.parseResult.bind(options);
  const allow = options.allow.bind(options), read = options.read.bind(options), accept = options.accept.bind(options);
  return Object.freeze({
    name, description,
    [prepare](job: AgentJob, raw: unknown, prior: Facts) {
      const args = exact(raw, parseArgs, "invalid_arguments", 1024);
      if (checked("forbidden", () => allow(job, args, prior)) !== true) stop("forbidden");
      return {
        read: (signal: AbortSignal) => read(job, args, signal),
        check(raw: unknown) {
          const value = exact(raw, parseResult, "invalid_result", 4096);
          if (checked("invalid_result", () => accept(job, args, value, prior)) !== true) stop("invalid_result");
          return value;
        },
      };
    },
  });
}

export interface AgentReaderOptions {
  /** Only for deterministic local proposals and explicitly repeatable immutable reads. */
  readonly repeatableLocal?: true;
  /** Also set execution.continuation to this revision on the private host. */
  readonly revision: string;
  readonly tools: readonly AgentReadTool[];
  /** Synchronous, live domain permission for this assignment and input. */
  authorize(job: AgentJob): boolean;
  /** An immutable domain snapshot, independent of proposed actions. */
  dataVersion(job: AgentJob): string;
  propose(this: void, view: AgentReaderView, operationId?: string): unknown | Promise<unknown>;
  /** Construct the candidate artifact for the independent host verifier. */
  render(job: AgentJob, conclusion: string, evidence: Facts): string;
  readonly maxReads?: number;
  readonly maxModelTurns?: number;
  /** Active time per invocation, excluding the wait for an answer. */
  readonly timeoutMs?: number;
}

const checkpoint = z.object({
  version: z.number().int().positive().max(127),
  question: z.string().min(1).max(500).refine(s => !!s.trim()),
  facts: z.array(readerFactSchema).max(5),
  snapshotId: z.string().regex(/^[0-9a-f]{64}$/),
  binding: z.string().regex(/^[0-9a-f]{64}$/),
}).strict();
type Saved = z.infer<typeof checkpoint>;
const digest = (value: unknown) => createHash("sha256").update(JSON.stringify(value)).digest("hex");

// Account for callbacks that ignore cancellation even after the deadline.
// These hooks are never accessible to the provider.
export const trackReader = Symbol("track reader");
type Control = Pick<AgentExecution<Saved>, "signal" | "attemptId" | "suspend" | "progress"> & {
  [trackReader]?<T>(call: () => T | Promise<T>): Promise<T>;
  reportRead?(units: number): Promise<void>;
};

export interface AgentReader {
  execute(job: AgentJob, control: AgentExecution<Saved>): Promise<string>;
  readonly continuation: AgentContinuation<Saved>;
}

export interface AgentSnapshotReaderOptions extends Pick<AgentReaderOptions, "revision" | "authorize" | "propose"> {
  /** The whole value must be safe for every authorized job to read. */
  readonly tool: Pick<AgentReadToolOptions<Record<string, never>, unknown>, "name" | "description" | "parseResult"> & {
    readonly value: unknown;
  };
}

/** One immutable, no-argument public read. All proposals, checkpoints and
 * citations still pass through the regular reader. The host verifies the text. */
export function defineAgentSnapshotReader(options: AgentSnapshotReaderOptions): AgentReader {
  if (!optionFields(options, ["revision", "authorize", "propose", "tool"]) ||
      !optionFields(options.tool, ["name", "description", "parseResult", "value"])) {
    throw Error("Use defineAgentReader for custom read policies or tools");
  }
  const { revision, tool, propose } = options;
  if (typeof propose !== "function") throw TypeError("A proposal provider is required");
  const parseResult = tool.parseResult.bind(tool);
  const value = exact(tool.value, parseResult, "invalid_result", 4096);
  const version = digest(value);
  const empty = z.object({}).strict();
  const read = defineAgentReadTool({
    name: tool.name, description: tool.description, parseArgs: empty.parse, parseResult,
    allow: (_job, _args, prior) => prior.length === 0,
    read: () => value,
    accept: (_job, _args, actual) => isDeepStrictEqual(actual, value),
  });
  return defineAgentReader({
    revision, propose, authorize: options.authorize.bind(options), tools: [read],
    maxReads: 1, maxModelTurns: 3, dataVersion: () => version,
    // A finish requires a nonempty list of distinct, observed references.
    // With a single permitted read this necessarily cites the snapshot.
    render: (_job, conclusion) => conclusion,
  });
}

type Domain = Omit<AgentReaderOptions, "render" | "propose" | "timeoutMs">;
function readerDomain(options: Domain) {
  const revision = token.parse(options.revision);
  const maxReads = z.number().int().min(1).max(5).parse(options.maxReads ?? 4);
  const maxModelTurns = z.number().int().min(2).max(6).parse(options.maxModelTurns ?? 6);
  const authorize = options.authorize.bind(options);
  const dataVersion = options.dataVersion.bind(options);
  const catalog = new Map<string, AgentReadTool>();
  for (const tool of options.tools) {
    if (catalog.has(tool.name) || !Object.isFrozen(tool) || typeof tool[prepare] !== "function") {
      throw TypeError("Expected distinct, defined read tools");
    }
    catalog.set(tool.name, tool);
  }
  if (!catalog.size || catalog.size > 16) throw RangeError("Expected 1–16 read tools");
  const tools = Array.from(catalog.values(), ({ name, description }) => ({ name, description }));
  const contract = options.repeatableLocal === true
    ? "reader.v1." + digest([revision, tools, maxReads, maxModelTurns]) : undefined;
  return { revision, maxReads, maxModelTurns, authorize, dataVersion, catalog, tools, contract };
}

function immutableIdentity(job: AgentJob, attempt: string, contract: string, version: string) {
  if (job.inputVersion !== 1 || job.input !== job.request || job.previous || job.observations ||
      job.reworkInstructions !== undefined || job.history.length !== 1 || job.history[0].input !== job.request ||
      job.history[0].inputVersion !== 1) stop("unavailable");
  return digest([contract, job.taskId, attempt, job.scope, job.goal, job.steps, version, job.clarification, job.history]);
}

function reference(identity: string, instructions: readonly AgentRevision[], index: number, tool: string,
    args: unknown, value: unknown) {
  return "obs:" + digest([identity, instructions, index, tool, args, value]).slice(0, 24);
}

function cited(facts: Facts, refs: readonly string[]) {
  let last = -1;
  return Object.freeze(refs.map(ref => {
    const index = facts.findIndex(f => f.ref === ref);
    if (index <= last) stop("invalid_evidence");
    last = index;
    return facts[index];
  }));
}

function prepareRead(catalog: Map<string, AgentReadTool>, job: AgentJob, prior: Facts, tool: string, args: unknown) {
  const definition = catalog.get(tool);
  if (!definition) stop("unknown_tool");
  if (prior.some(f => f.tool === tool && isDeepStrictEqual(f.args, args))) stop("repeated_read");
  return definition[prepare](job, args, prior);
}

/** Shared by the split host and Worker. Validation invokes only synchronous
 * domain checks, never the provider, read implementation or renderer. */
export function defineAgentReaderProgress(options: Domain & { readonly repeatableLocal: true }):
    Pick<AgentHostProgress, "revision" | "dataVersion" | "validate"> {
  const { contract, catalog, authorize, dataVersion, maxReads, maxModelTurns } = readerDomain(options);
  if (!contract) throw TypeError("Explicitly repeatable local reads required");
  const progress: Omit<AgentHostProgress, "isFenced"> = {
    revision: contract, [readerProgress]: maxReads,
    dataVersion: job => digest(token.parse(dataVersion(job))),
    validate(job, point) {
      try {
        const { attemptId, facts, reads, next } = parseStep(point);
        const reading = typeof next === "object" && next.kind === "read";
        if (reads > maxReads || reads < facts.length + Number(reading) ||
            facts.length + Number(reading) >= maxModelTurns || authorize(job) !== true) return false;
        const version = token.parse(dataVersion(job));
        const key = immutableIdentity(job, attemptId, contract, version);
        for (const [index, { tool, args, value, ref }] of facts.entries()) {
          if (ref !== reference(key, job.history, index, tool, args, value)) return false;
          prepareRead(catalog, job, Object.freeze(facts.slice(0, index)), tool, args).check(value);
        }
        if (typeof next === "object") {
          if (next.kind === "read") prepareRead(catalog, job, facts, next.tool, next.args);
          else cited(facts, next.evidence);
        }
        return authorize(job) === true && dataVersion(job) === version;
      } catch { return false; }
    },
  };
  return Object.freeze(progress);
}

/** Execution-only adapter for defineSuperAgentWorker. The Router owns input,
 * admission, question delivery, verification and the final return channel. */
// Only the SDK reader can bind a metered proposal loop. Do not put the
// allowance, an invocation capability or host metadata on executor controls.
export const roleReaders = new WeakMap<object,
  (job: AgentJob, control: Omit<Control, "suspend">, roles: RoleGate) => Promise<string>>();

export function defineAgentReader(options: AgentReaderOptions): AgentReader {
  const { revision, maxReads, maxModelTurns, authorize, dataVersion, catalog, tools, contract } = readerDomain(options);
  const timeoutMs = z.number().int().min(1).max(30_000).parse(options.timeoutMs ?? 5000);
  // Never expose the options (including capabilities) through the provider's receiver.
  const { propose } = options;
  const render = options.render.bind(options);

  function parse(raw: unknown): Saved {
    const saved = exact(raw, value => checkpoint.parse(value), "invalid_checkpoint", 8192);
    if (saved.facts.length > maxReads || saved.facts.length + 1 >= maxModelTurns) stop("invalid_checkpoint");
    return saved;
  }

  async function run(job: AgentJob, control: Control, saved?: Saved, roles?: RoleGate): Promise<string> {
    const progress = control.progress;
    if (job.reworkInstructions !== undefined || !!progress !== !!contract) stop("unavailable");
    if (progress && (saved || progress[readerProgress]?.revision !== contract)) stop("unavailable");
    const end = performance.now() + timeoutMs;
    const timer = new AbortController();
    const alarm = setTimeout(() => timer.abort(), timeoutMs);
    const signal = AbortSignal.any([control.signal, timer.signal]);
    const aborted = new Promise<never>((_, reject) =>
      signal.addEventListener("abort", () => reject(new AgentReaderError(control.signal.aborted ? "stale" : "deadline")),
        { once: true }));
    void aborted.catch(() => {});
    let pinned: string | undefined;
    let domainJob = job;
    const current = () => {
      if (control.signal.aborted) stop("stale");
      if (signal.aborted || performance.now() >= end) stop("deadline");
      if (checked("forbidden", () => authorize(domainJob)) !== true) stop("forbidden");
      const version = checked("stale", () => token.parse(dataVersion(domainJob)));
      if (pinned !== undefined && pinned !== version) stop("stale");
      return version;
    };
    async function call<T>(action: () => T | Promise<T>, error: Reason = "failed"): Promise<T> {
      current();
      let value: T;
      try {
        const pending = control[trackReader] ? control[trackReader](action) : action();
        value = await Promise.race([pending, aborted]);
      } catch { current(); return stop(error); }
      current();
      return value;
    }
    try {
      if (job.previous !== undefined) {
        const previous = checked("unavailable", () => previousSchema.parse(job.previous));
        domainJob = Object.freeze({ ...job, previous });
      }
      if (job.observations !== undefined) {
        const observations = checked("unavailable", () => observationsSchema.parse(job.observations));
        if (!job.memory || job.previous || observations.some(row => row.inputVersion > job.inputVersion)) stop("unavailable");
        domainJob = Object.freeze({ ...job, observations });
      }
      pinned = current();
      const { inputVersion, memory, history, clarification, previous, observations } = domainJob;
      if (!Number.isSafeInteger(inputVersion) || inputVersion < 1 || inputVersion > 128) stop("limit");
      const missing = memory?.omittedThrough ?? 0;
      const observed = new Map(observations?.map(row => [row.inputVersion, row.value]));
      if (!Number.isSafeInteger(missing) || missing < 0 || missing >= inputVersion) stop("unavailable");
      const instructions: AgentRevision[] = [];
      let next = 0;
      for (let i = 1; i <= inputVersion; i++) {
        if (observed.has(i) && i > missing) continue;
        const row = i <= missing ? await call(() => memory!.recall(i), "unavailable") : history[next++];
        if (!row) stop("unavailable");
        if (row.inputVersion !== i || (i === 1 && row.input !== job.request)) stop("stale");
        if (observed.has(i)) {
          if (row.kind !== "observation" || row.input !== observed.get(i)) stop("stale");
          continue;
        }
        if (row.kind === "observation") stop("stale");
        instructions.push({ inputVersion: i, input: row.input, ...(row.kind && { kind: row.kind }) });
      }
      if (next !== history.length) stop("unavailable");
      if (instructions.at(-1)?.input !== job.input) stop("stale");

      // Policy over an earlier restriction must see the same original words
      // as the provider even if the Worker's working view omitted them.
      domainJob = Object.freeze({ ...domainJob, history: checked("limit", () => snapshot(instructions, 65_536)) });
      // Only a successful read or a single question continues the loop, so
      // recovery never needs counters supplied by the provider.
      const version = saved?.version ?? inputVersion;
      const snapshotId = digest(pinned);
      if (progress && progress[readerProgress]?.dataVersion !== snapshotId) stop("stale");
      if (saved && saved.snapshotId !== snapshotId) stop("stale");
      if (saved && (inputVersion !== version + 1 || observed.has(inputVersion) ||
          (instructions.at(-1)?.kind && instructions.at(-1)?.kind !== "answer"))) stop("invalid_checkpoint");
      const identity = contract ? immutableIdentity(domainJob, control.attemptId, contract, pinned) :
        digest(["axon.reader.v1", revision, tools, maxReads, maxModelTurns,
          job.taskId, control.attemptId, job.scope, job.goal, job.steps, pinned,
          clarification, instructions.filter(row => row.inputVersion <= version),
          ...(previous ? [previous] : []), ...(observations ? ["observations", observations] : [])]);
      const binding = (question: string, facts: Facts) => digest([identity, question, facts]);
      if (saved && saved.binding !== binding(saved.question, saved.facts)) stop("invalid_checkpoint");

      const resume = progress?.restored && parseStep(progress.restored);
      if (resume && (resume.attemptId !== control.attemptId || !resumable(resume, maxReads))) stop("invalid_checkpoint");
      const facts: AgentReadFact[] = [...(resume?.facts ?? saved?.facts ?? [])];
      let reads = resume?.reads ?? facts.length;
      // Only ready, an exact pending read or a checked finish is restorable.
      // Reserve before a callback. A lost acknowledgement never permits one.
      async function record(next: Next, report?: string) {
        if (!progress) return;
        const value = readerPoint(control.attemptId, facts, reads, next, report);
        if (!safeReaderData(value.state, 8192)) stop("limit");
        await call(() => progress.commit(value), "unavailable");
        await refresh();
      }
      function validateFacts() {
        current();
        for (const [index, fact] of facts.entries()) {
          const tool = catalog.get(fact.tool);
          if (!tool) stop("unknown_tool");
          tool[prepare](domainJob, fact.args, Object.freeze(facts.slice(0, index))).check(fact.value);
        }
        current();
      }
      // With bounded memory this is also a live Router check of the exact
      // accepted version, attempt, membership and authorization.
      async function refresh() {
        if (memory) {
          const row = await call(() => memory.recall(inputVersion), "unavailable");
          if (row.inputVersion !== inputVersion || (row.kind === "observation") !== observed.has(inputVersion) ||
              row.input !== (observed.get(inputVersion) ?? job.input)) stop("stale");
        }
        validateFacts();
      }

      for (let turn = facts.length + Number(!!saved); turn < maxModelTurns; turn++) {
        await refresh();
        const budget = scopedReasoningBudget(maxReads, reads, maxModelTurns, turn);
        const canAsk = !progress && !!control.suspend && !saved && version < 128 &&
          budget.remainingModelTurnsAfterCurrent >= (facts.length ? 1 : 2);
        const pending = resume && turn === resume.facts.length && typeof resume.next === "object" && resume.next;
        let action: AgentReaderProposal;
        if (pending) action = pending;
        else {
          const view = readerView({ instructions, ...(clarification && { clarification }), ...(previous && { previous }),
            ...(observations && { observations }), tools, facts, budget, canAsk, ...(saved && { question: saved.question }) },
            reads - facts.length);
          if (progress) await record("proposing");
          const proposal = await call(() => roles
            ? roles.invoke("reader", { key: job.taskId, inputVersion, scope: job.scope, turn,
                input: [revision, pinned, view] }, signal, id => boxed(propose(view, id)))
            : boxed(propose(view)));
          action = parseReaderProposal(proposal.value);
        }
        await refresh();
        switch (action.kind) {
          case "block": return stop("blocked");
          case "ask": {
            if (!canAsk || !control.suspend) stop("limit");
            const point = parse({ version, snapshotId, facts, question: action.prompt, binding: binding(action.prompt, facts) });
            current();
            return control.suspend(action.prompt, point);
          }
          case "finish": {
            const evidence = cited(facts, action.evidence);
            if (progress && !pending) await record(action);
            const text = checked("invalid_evidence", () => render(domainJob, action.conclusion, evidence));
            if (typeof text !== "string" || !text.trim() || !safeReaderData(text, 8192)) stop("invalid_evidence");
            validateFacts();
            // Seal the exact report before submission. An uncertain outcome
            // belongs to normal result reconciliation, never another render.
            if (progress) await record(action, createHash("sha256").update(text).digest("hex"));
            return text;
          }
          case "read": {
            if (!budget.canRead) stop("limit");
            const { tool, args } = action;
            const prior = Object.freeze([...facts]);
            let operation = prepareRead(catalog, domainJob, prior, tool, args);
            reads++;
            if (progress) {
              await record(action);
              operation = prepareRead(catalog, domainJob, prior, tool, args);
            }
            const result = await call(() => boxed(operation.read(signal)));
            const raw = checked("invalid_result", () => snapshot(result.value, 4096));
            await refresh();
            const value = prepareRead(catalog, domainJob, prior, tool, args).check(raw);
            const ref = reference(identity, instructions, facts.length, tool, args, value);
            facts.push(Object.freeze({ ref, tool, args, value }));
            if (progress) await record("ready");
            else if (control.reportRead) await call(() => control.reportRead!(facts.length), "unavailable");
          }
        }
      }
      return stop("limit");
    } finally {
      clearTimeout(alarm);
    }
  }
  const execute = (job: AgentJob, control: AgentExecution<Saved>) => run(job, control);
  roleReaders.set(execute, (job, control, roles) => run(job, control, undefined, roles));
  return Object.freeze({
    execute,
    continuation: Object.freeze<AgentContinuation<Saved>>({
      revision, parse,
      resume: async (job, state, control) => run(job, control, parse(state)),
    }),
  });
}
