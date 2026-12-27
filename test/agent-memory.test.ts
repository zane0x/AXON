import { setImmediate as tick } from "node:timers/promises";
import { describe, expect, it, vi } from "vitest";
import { AgentWorkingMemory, pinMemory, type AgentOriginal, type AgentSummaryInput } from "../src/sdk/agent-memory.js";

const size = (value: unknown) => Buffer.byteLength(JSON.stringify(value));
const originals = Array.from({ length: 50 }, (_, index): AgentOriginal => {
  const inputVersion = index + 1;
  return { inputVersion, kind: index === 0 ? "request" : index === 18 ? "answer" : "correction",
    input: index === 0 ? "Count five books" :
      (index === 1 || index === 18 || index === 36 ? "Exclude" : "Label") + " " + inputVersion + " 📚\"\n".repeat(12) };
});

function input(version: number, count = 32) {
  return { taskId: "books", scope: "catalog", inputVersion: version,
    request: originals[0].input, input: originals[version - 1].input,
    history: originals.slice(Math.max(0, version - count), version) };
}
const read = async (index: number) => originals[index - 1];
const budget = { maxBytes: 2048, softFraction: 0.4, hardFraction: 0.8 };

describe("Agent working memory", () => {
  it("keeps short histories intact without invoking a summarizer", async () => {
    const summarize = vi.fn(() => "unused");
    const memory = new AgentWorkingMemory(pinMemory({ summarize }));
    for (const version of [1, 2, 3]) {
      const job = input(version);
      const view = memory.view(job, job.history, read);
      expect(view.history).toEqual(job.history);
      expect(view.memory.omittedThrough).toBe(0);
    }
    await tick();
    expect(summarize).not.toHaveBeenCalled();
    memory.close();
  });

  it("counts UTF-8 and JSON escaping across the whole job and preserves the exact newest words", async () => {
    const memory = new AgentWorkingMemory(pinMemory(budget));
    const plan = input(37);
    const job = { ...plan, goal: "📚".repeat(40), steps: ["Read", "Count".repeat(25)],
      reworkInstructions: "Re-check quoted \"filters\".\n".repeat(4) };
    const recall = vi.fn(read);
    const planning = memory.view(plan, plan.history, recall);
    const execution = memory.view(job, job.history, recall);
    expect(execution.history.length).toBeLessThan(planning.history.length);
    for (const view of [planning, execution]) {
      expect(size(view)).toBeLessThanOrEqual(budget.maxBytes * budget.hardFraction);
      expect(view.request).toBe(originals[0].input);
      expect(view.input).toBe(originals[36].input);
      expect(view.history).toEqual(originals.slice(view.memory.omittedThrough, 37));
      expect(view.history.at(-1)).toEqual(originals[36]);
      expect(Object.isFrozen(view.memory)).toBe(true);
      expect(Object.isFrozen(view.history)).toBe(true);
    }
    for (const version of [2, 19, 37]) {
      expect(await execution.memory.recall(version)).toEqual(originals[version - 1]);
    }
    expect(recall.mock.calls).toEqual([[2], [19], [37]]);
    expect(() => memory.view({ ...job, goal: "📚".repeat(500) }, job.history, read)).toThrow(RangeError);
    memory.close();
  });

  it("starts below capacity, never waits on a summary, and rolls forward only contiguous ranges", async () => {
    let finish!: (text: string) => void;
    const pending = new Promise<string>(done => { finish = done; });
    const summarize = vi.fn((_input: AgentSummaryInput) => pending);
    const memory = new AgentWorkingMemory(pinMemory({ ...budget, summarize }));
    try {
      const start = input(6);
      const initial = memory.view(start, start.history, read);
      expect(size(initial)).toBeGreaterThan(budget.maxBytes * budget.softFraction);
      expect(size(initial)).toBeLessThan(budget.maxBytes * budget.hardFraction);
      expect(summarize).not.toHaveBeenCalled();
      await tick();
      const [first] = summarize.mock.calls[0];
      expect(first).toEqual({ history: originals.slice(0, 3) });
      expect(Object.isFrozen(first.history[0])).toBe(true);

      const later = input(15);
      const waiting = memory.view(later, later.history, read);
      expect(waiting.memory.brief).toBeUndefined();
      expect(waiting.memory.omittedThrough).toBeGreaterThan(0);
      expect(size(waiting)).toBeLessThanOrEqual(budget.maxBytes * budget.hardFraction);
      finish("One exclusion so far");
      await tick();
      const rolled = memory.view(later, later.history, read);
      expect(rolled.memory.brief).toEqual({ text: "One exclusion so far", fromVersion: 1, throughVersion: 3 });
      expect(rolled.memory.omittedThrough).toBeGreaterThanOrEqual(3);
      await tick();
      const [next] = summarize.mock.calls[1];
      expect(next.brief).toEqual(rolled.memory.brief);
      expect(next.history).toEqual(originals.slice(3, 9));
      expect(size(next)).toBeLessThanOrEqual(budget.maxBytes * budget.hardFraction);
      expect(memory.view(later, later.history, read).memory.brief).toMatchObject({ fromVersion: 1, throughVersion: 9 });
    } finally { finish("done"); memory.close(); }
  });

  it("abandons a hung callback at its deadline and ignores its late response", async () => {
    vi.useFakeTimers();
    let finish!: (text: string) => void;
    const held = new Promise<string>(done => { finish = done; });
    const summarize = vi.fn((_input: AgentSummaryInput, _signal: AbortSignal) => Promise.resolve("current"))
      .mockReturnValueOnce(held);
    const memory = new AgentWorkingMemory(pinMemory({ ...budget, summarize }));
    try {
      const first = input(6), next = input(7);
      memory.view(first, first.history, read);
      await vi.advanceTimersByTimeAsync(5001);
      expect(summarize.mock.calls[0][1].aborted).toBe(true);
      expect(memory.view(next, next.history, read).memory.brief).toBeUndefined();
      await vi.advanceTimersByTimeAsync(1);
      expect(summarize).toHaveBeenCalledTimes(2);
      finish("late");
      await vi.advanceTimersByTimeAsync(1);
      expect(memory.view(next, next.history, read).memory.brief?.text).toBe("current");
    } finally { finish("done"); memory.close(); vi.useRealTimers(); }
  });

  it("never stitches a brief across a gap when the source clips its cache by bytes", async () => {
    let finish!: (text: string) => void;
    const held = new Promise<string>(done => { finish = done; });
    const summarize = vi.fn((_input: AgentSummaryInput, _signal: AbortSignal) => Promise.resolve("recent"))
      .mockReturnValueOnce(held);
    const memory = new AgentWorkingMemory(pinMemory({ ...budget, summarize }));
    try {
      const first = input(6), clipped = input(37, 10);
      memory.view(first, first.history, read);
      await tick();
      memory.view(clipped, clipped.history, read);
      expect(summarize.mock.calls[0][1].aborted).toBe(true);
      finish("obsolete");
      await tick();
      expect(summarize.mock.calls[1][0]).toEqual({ history: originals.slice(27, 32) });
      const current = memory.view(clipped, clipped.history, read);
      expect(current.memory.brief).toEqual({ text: "recent", fromVersion: 28, throughVersion: 32 });
      expect(await current.memory.recall(2)).toEqual(originals[1]);
    } finally { finish("done"); memory.close(); }
  });

  it("keeps a deterministic exact tail on summary failure, unavailable prefixes and restart", async () => {
    const summarize = vi.fn(() => { throw new Error("unavailable"); });
    const memory = new AgentWorkingMemory(pinMemory({ ...budget, summarize }));
    const later = input(37, 10);
    const before = memory.view(later, later.history, read);
    await tick();
    const after = memory.view(later, later.history, read);
    expect(JSON.stringify(after)).toBe(JSON.stringify(before));
    expect(after.memory.brief).toBeUndefined();
    expect(summarize).toHaveBeenCalledOnce();
    const last = input(38, 1);
    expect(memory.view(last, last.history, read).memory.omittedThrough).toBe(37);
    const restarted = new AgentWorkingMemory(pinMemory(budget));
    expect(JSON.stringify(restarted.view(later, later.history, read))).toBe(JSON.stringify(before));
    memory.close();
    restarted.close();
  });

  it("rejects stale, conflicting, cross-task or fabricated originals and checks revocation after a read", async () => {
    const memory = new AgentWorkingMemory(pinMemory(budget));
    const first = input(37), next = input(38);
    const readOriginal = vi.fn(read);
    const controller = new AbortController();
    const { memory: reader } = memory.view(first, first.history, readOriginal, controller.signal);
    for (const v of [0, 1.5, 38]) await expect(reader.recall(v)).rejects.toThrow();
    expect(readOriginal).not.toHaveBeenCalled();
    readOriginal.mockResolvedValueOnce(originals[1]);
    await expect(reader.recall(19)).rejects.toThrow();
    readOriginal.mockResolvedValueOnce({ ...originals[0], input: "Replaced root" });
    await expect(reader.recall(1)).rejects.toThrow();
    const inflight = reader.recall(2);
    controller.abort();
    await expect(inflight).rejects.toThrow();
    expect(() => memory.view({ ...first, taskId: "other" }, first.history, read)).toThrow();
    expect(() => memory.view(first, [{ ...first.history[0], input: "changed" }, ...first.history.slice(1)], read)).toThrow();
    const prior = memory.view(first, first.history, read);
    const latest = memory.view(next, next.history, read);
    await expect(prior.memory.recall(1)).rejects.toThrow();
    expect(() => memory.view(first, first.history, read)).toThrow();
    memory.close();
    await expect(latest.memory.recall(1)).rejects.toThrow();
  });

  it("validates the configured budget before any work", () => {
    expect(pinMemory({})).toMatchObject({ maxBytes: 16384, softFraction: 0.6, hardFraction: 0.95 });
    for (const bad of [{ maxBytes: 1023 }, { maxBytes: Infinity }, { softFraction: 0 },
      { softFraction: 0.9, hardFraction: 0.8 }, { hardFraction: 1.1 }]) {
      expect(() => pinMemory(bad)).toThrow(RangeError);
    }
  });
});
