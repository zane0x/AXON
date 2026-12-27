import { historyLimit, type AgentPlanningInput } from "./agent-planning.js";
import type { AgentMemory, AgentOriginal, AgentWorkingMemory } from "./agent-memory.js";
import type { WorkPluginContext } from "./types.js";

// A capability attached only by the Router to the actual verification call.
// It never enters a packet, a checkpoint, a proposal or a stored task.
export const verificationReader = Symbol("agent originals");
export type VerificationContext = WorkPluginContext & { [verificationReader]?: AgentMemory["recall"] };

// Keep the same suffix on the Router, Worker and a replacement. This is the
// cache from which the exact, independently measured public view is made.
export function appendRecent(previous: readonly AgentOriginal[], next: AgentOriginal, maxBytes: number) {
  const tail = [...previous, next].slice(-historyLimit);
  let size = 2;
  let start = tail.length;
  while (start > 0) {
    size += Buffer.byteLength(JSON.stringify(tail[start - 1])) + 1;
    if (start < tail.length && size > maxBytes) break;
    start--;
  }
  return tail.slice(start);
}

export class AgentReads {
  private open = true;
  private pending = 0;
  private denied = false;

  constructor(private readonly working: AgentWorkingMemory, private readonly version: number,
      private readonly read: AgentMemory["recall"], private readonly signal?: AbortSignal) {}

  get failed() { return this.denied || this.pending !== 0; }
  close() { this.open = false; }

  // A delayed start needs a fresh, scoped Router read even if the full
  // input is in the local suffix. Do this before constructing a model view.
  async confirmObjective(input: string) {
    const row = await this.guard(this.read)(this.version);
    if (row.input !== input || row.kind !== (this.version === 1 ? "request" : "correction")) {
      this.denied = true;
      throw Error("Unconfirmed planning input");
    }
  }

  // A swallowed failed read, or an outstanding one at submission, cannot
  // become a successful report. Do not expose a mutable task selector.
  private guard = (reader: AgentMemory["recall"]) => async (...args: [number]): Promise<AgentOriginal> => {
    this.pending++;
    try {
      const [revision] = args;
      if (!this.open || this.signal?.aborted || args.length !== 1 ||
          !Number.isSafeInteger(revision) || revision < 1 || revision > this.version) throw new Error();
      const original = await reader(revision);
      if (!this.open || this.signal?.aborted || original.inputVersion !== revision) throw new Error();
      return Object.freeze(original);
    } catch {
      this.denied = true;
      throw new Error("Original input unavailable");
    } finally { this.pending--; }
  };

  view<T extends AgentPlanningInput>(input: T): T {
    if (!this.open || input.inputVersion !== this.version) throw new Error("Stale view");
    try {
      const projected = this.working.view(input, input.history as readonly AgentOriginal[], this.read, this.signal);
      const memory = Object.freeze({ ...projected.memory, recall: this.guard(projected.memory.recall) });
      return Object.freeze({ ...projected, memory });
    } catch (error) { this.denied = true; throw error; }
  }
}
