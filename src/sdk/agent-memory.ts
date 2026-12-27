import { createHash } from "node:crypto";
import { historyLimit, observationsSchema, type AgentObservation, type AgentPlanningInput, type AgentRevision } from "./agent-planning.js";

export interface AgentOriginal extends AgentRevision {
  readonly kind: NonNullable<AgentRevision["kind"]>;
}

/** Advisory text. The inclusive revision range identifies the originals to check. */
export interface AgentBrief {
  readonly text: string;
  readonly fromVersion: number;
  readonly throughVersion: number;
}

export interface AgentMemory {
  readonly brief?: AgentBrief;
  /** Last revision outside the exact history tail, or zero for full history. */
  readonly omittedThrough: number;
  recall(inputVersion: number): Promise<AgentOriginal>;
}

export interface AgentSummaryInput {
  /** Consecutive human originals. Observations are never summarized as instructions. */
  readonly history: readonly AgentOriginal[];
  readonly brief?: AgentBrief;
}

export interface AgentMemoryOptions {
  /** UTF-8 JSON capacity for each complete planning or execution input. Default 16384. */
  readonly maxBytes?: number;
  /** Start preparing a brief at this fraction of capacity. Default 0.6. */
  readonly softFraction?: number;
  /** Maximum usable fraction of capacity. Default 0.95. */
  readonly hardFraction?: number;
  summarize?(input: AgentSummaryInput, signal: AbortSignal): string | Promise<string>;
}

export interface PinnedMemory extends AgentMemoryOptions {
  readonly maxBytes: number;
  readonly softFraction: number;
  readonly hardFraction: number;
}

export function pinMemory(options: AgentMemoryOptions): PinnedMemory {
  const { maxBytes = 16_384, softFraction = 0.6, hardFraction = 0.95, summarize } = options;
  if (!Number.isSafeInteger(maxBytes) || maxBytes < 1024 || maxBytes > 1_048_576 ||
      !(Number.isFinite(softFraction) && Number.isFinite(hardFraction) &&
        0 < softFraction && softFraction < hardFraction && hardFraction <= 1) ||
      (summarize !== undefined && typeof summarize !== "function")) throw new RangeError("Invalid agent memory options");
  return Object.freeze({ maxBytes, softFraction, hardFraction, summarize: summarize?.bind(options) });
}

const bytes = (value: unknown) => Buffer.byteLength(JSON.stringify(value));
const digest = (value: unknown) => createHash("sha256").update(JSON.stringify(value)).digest("hex");

function original(value: AgentOriginal, inputVersion: number, observations?: readonly AgentObservation[]): AgentOriginal {
  const { input, kind } = value;
  const fact = observations?.find(row => row.inputVersion === inputVersion);
  if (value.inputVersion !== inputVersion || typeof input !== "string" || !input.trim() || input.length > 4000 ||
      (fact ? kind !== "observation" || input !== fact.value :
        inputVersion === 1 ? kind !== "request" : kind !== "correction" && kind !== "answer")) {
    throw new Error("Invalid agent revision");
  }
  return Object.freeze({ inputVersion, input, kind });
}

// One instance per live attempt. Keep fingerprints of the bounded source tail,
// never a second archive or an authorization decision.
export class AgentWorkingMemory {
  private owner?: string;
  private observed?: string;
  private latest = 0;
  private first = 0;
  private fingerprints = new Map<number, string>();
  private brief?: AgentBrief;
  private pending?: { throughVersion: number; controller: AbortController };
  private attempted = 0;
  private closed = false;
  private readonly hard: number;

  constructor(private readonly options: PinnedMemory) {
    this.hard = Math.floor(options.maxBytes * options.hardFraction);
  }

  close() {
    this.closed = true;
    this.pending?.controller.abort();
    this.brief = undefined;
    this.fingerprints.clear();
  }

  private reader(version: number, recall: AgentMemory["recall"], observations?: readonly AgentObservation[],
      signal?: AbortSignal): AgentMemory["recall"] {
    const current = () => !this.closed && !signal?.aborted && this.latest === version;
    return async index => {
      if (!current() || !Number.isSafeInteger(index) || index < 1 || index > version) throw new Error("Invalid recall");
      // Always go through the authenticated reader, even for a visible row.
      const row = original(await recall(index), index, observations);
      const expected = this.fingerprints.get(index);
      if (!current() || (expected && expected !== digest(row))) throw new Error("Stale recall");
      return row;
    };
  }

  view<T extends AgentPlanningInput>(input: T, history: readonly AgentOriginal[],
      recall: AgentMemory["recall"], signal?: AbortSignal): T & { memory: AgentMemory } {
    const { inputVersion: version, taskId, scope, request, clarification } = input;
    const observations = input.observations && observationsSchema.parse(input.observations);
    const priorFacts = observations?.filter(row => row.inputVersion <= this.latest);
    const first = version - history.length + 1;
    const owner = digest([taskId, scope, request, clarification, input.previous]);
    if (this.closed || signal?.aborted || (this.owner && owner !== this.owner) || version < this.latest ||
        !Number.isSafeInteger(version) || !history.length || history.length > historyLimit || first < 1 ||
        (observations?.at(-1)?.inputVersion ?? 0) > version ||
        (priorFacts?.length ? digest(priorFacts) : undefined) !== this.observed ||
        (first === 1 && history[0].input !== request)) {
      throw new Error("Invalid agent memory binding");
    }
    const rows = Array.from(history, (row, i) => original(row, first + i, observations));
    const latestHuman = rows.findLast(row => row.kind !== "observation");
    if ((latestHuman && latestHuman.input !== input.input) ||
        (version === (observations?.length ?? 0) + 1 && input.input !== request)) {
      throw new Error("Invalid agent memory binding");
    }
    const fingerprints = new Map(rows.map(row => [row.inputVersion, digest(row)]));
    fingerprints.set(1, digest({ inputVersion: 1, input: request, kind: "request" }));
    for (const [index, previous] of this.fingerprints) {
      if (index >= first && fingerprints.get(index) !== previous) throw new Error("Conflicting agent history");
    }
    if (this.pending && this.pending.throughVersion < first - 1) this.pending.controller.abort();
    if (this.brief && this.brief.throughVersion < first - 1) this.brief = undefined;
    this.owner = owner;
    this.observed = observations && digest(observations);
    this.latest = version;
    this.first = first;
    this.fingerprints = fingerprints;

    const read = this.reader(version, recall, observations, signal);
    // Size the public view after separating facts. Keep the contiguous raw
    // suffix for recall and omittedThrough, never charge for the facts twice.
    const build = (tail: readonly AgentOriginal[], brief?: AgentBrief) => Object.freeze({
      ...input, ...(observations && { observations }),
      history: Object.freeze(observations ? tail.filter(row => row.kind !== "observation") : tail),
      memory: Object.freeze({ omittedThrough: tail[0].inputVersion - 1, ...(brief && { brief }), recall: read }),
    });
    let brief = this.brief;
    let tail = rows.slice(brief ? brief.throughVersion + 1 - first : 0);
    let result = build(tail, brief);
    const prepare = bytes(result) >= this.options.maxBytes * this.options.softFraction || tail.length === historyLimit;

    // Count the complete callback argument, including plan steps, escaped text,
    // clarification and rework fields. Keep the root and latest verbatim.
    while (bytes(result) > this.hard) {
      if (tail.length > 1) tail = tail.slice(1);
      else if (brief) { brief = undefined; tail = rows; }
      else throw new RangeError("Mandatory agent input exceeds memory budget");
      result = build(tail, brief);
    }
    if (prepare) this.prepare(rows);
    return result;
  }

  private prepare(rows: readonly AgentOriginal[]) {
    const { summarize } = this.options;
    if (!summarize || this.pending || this.attempted === this.latest) return;
    const brief = this.brief;
    const start = brief ? brief.throughVersion + 1 - this.first : 0;
    const history = rows.slice(start, start + Math.floor((rows.length - start) / 2));
    const boundary = history.findIndex(row => row.kind === "observation");
    if (boundary >= 0) history.length = boundary;
    const input: AgentSummaryInput = { history, ...(brief && { brief }) };
    while (history.length && bytes(input) > this.hard) history.pop();
    if (!history.length) return;
    Object.freeze(history);
    Object.freeze(input);
    const fromVersion = brief?.fromVersion ?? history[0].inputVersion;
    const throughVersion = history.at(-1)!.inputVersion;
    const controller = new AbortController();
    this.pending = { throughVersion, controller };
    this.attempted = this.latest;
    const deadline = performance.now() + 5000;
    const timer = setTimeout(() => controller.abort(), 5000);
    timer.unref();
    const release = () => {
      clearTimeout(timer);
      if (this.pending?.controller === controller) this.pending = undefined;
    };
    const aborted = new Promise<void>(resolve => controller.signal.addEventListener("abort", () => {
      release();
      resolve();
    }, { once: true }));
    setImmediate(async () => {
      try {
        if (controller.signal.aborted || performance.now() >= deadline) return;
        const text = await Promise.race([summarize(input, controller.signal), aborted]);
        if (controller.signal.aborted || performance.now() >= deadline ||
            throughVersion < this.first - 1 || typeof text !== "string" ||
            text.length > this.hard || !text.trim() || text.includes("\0")) return;
        const next = { text, fromVersion, throughVersion };
        if (bytes(next) <= this.hard / 4) this.brief = Object.freeze(next);
      } catch { /* The bounded exact tail remains usable without a brief. */ }
      finally { release(); }
    });
  }
}
