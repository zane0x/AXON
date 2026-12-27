import { describe, expect, it, vi } from "vitest";
import { AgentReads } from "../src/sdk/agent-history.js";
import { AgentWorkingMemory, pinMemory } from "../src/sdk/agent-memory.js";
import { agentJob, planningInput, previousSchema, stateSchema } from "../src/sdk/agent-planning.js";
import { defineAgentReader, defineAgentReadTool } from "../src/sdk/agent-reader.js";
import type { AgentReaderView } from "../src/sdk/agent-reader-contract.js";

const request = "Same constraints, only the count";
const plan = { goal: "Count functions", steps: ["Apply constraints"] };
const clarification = { request: "  List functions\nexcluding tmp_", answer: "From src/  " };
const root = { inputVersion: 1, kind: "request", input: clarification.request + "\n" + clarification.answer };
const previous = [{ inputVersion: 3, history: [root,
  { inputVersion: 2, kind: "answer", input: "Exclude test_ too" },
  { inputVersion: 3, kind: "correction", input: "Only exports" },
], clarification }];
const route = { name: "catalog", revision: "1", scope: "src", policyRevision: "p", isBot: false,
  threadKey: "thread", relationKey: "relation", localWorkKey: "local", summary: "private summary",
  ownership: "router", durable: true, execution: "exec:catalog", predecessor: "a".repeat(64) };
const state = { route, plan, previous, input: request, request, version: 1, planVersion: 1,
  memory: { maxBytes: 16384, softFraction: .6, hardFraction: .95 } };
const job = () => agentJob("private-task", 1, {}, stateSchema.parse(state), { ...plan, inputVersion: 1 });

describe("approved predecessor originals", () => {
  it("requires complete, consecutive originals and the exact clarification boundary", () => {
    const one = { inputVersion: 1, history: [root], clarification };
    const invalid = [
      { ...one, taskId: "private" }, { ...one, inputVersion: 2 }, { ...one, history: [] },
      { ...one, history: [{ ...root, kind: "answer" }] }, { ...one, history: [{ ...root, brief: "short" }] },
      { ...one, clarification: { ...clarification, answer: clarification.answer.trim() } },
      { inputVersion: 2, history: [root, { ...root, inputVersion: 2 }] },
      { inputVersion: 2, history: [root, { inputVersion: 3, input: "Gap", kind: "answer" }] },
    ];
    for (const entry of invalid) expect(previousSchema.safeParse([entry]).success).toBe(false);
    const raw = structuredClone(previous);
    const chain = previousSchema.parse(raw);
    raw[0].history[0].input = "Changed";
    expect(chain).toEqual(previous);
    for (const value of [chain, chain[0], chain[0].history, chain[0].history[0], chain[0].clarification]) {
      expect(Object.isFrozen(value)).toBe(true);
    }
  });

  it("rejects overflow instead of silently shortening the chain", () => {
    const task = (n: number, input = "x") => ({ inputVersion: n, history: Array.from({ length: n }, (_, i) =>
      ({ inputVersion: i + 1, input, kind: i === 0 ? "request" : "answer" })) });
    expect(previousSchema.parse([task(125), task(1), task(1), task(1)])).toHaveLength(4);
    for (const list of [[], Array(5).fill(task(1)), [task(128), task(1)]]) {
      expect(previousSchema.safeParse(list).success).toBe(false);
    }
    const pair = [task(1, "木".repeat(2500)), task(1)];
    pair[1].history[0].input += "x".repeat(8192 - Buffer.byteLength(JSON.stringify(pair)));
    expect(previousSchema.parse(pair)).toEqual(pair);
    pair[1].history[0].input += "x";
    expect(previousSchema.safeParse(pair).success).toBe(false);
  });

  it("requires a pinned predecessor on a durable private split assignment with memory", () => {
    const variants = [{ previous: undefined }, { memory: undefined }, ...[
      { predecessor: undefined }, { predecessor: "b".repeat(63) }, { execution: undefined },
      { ownership: undefined }, { durable: undefined }, { isBot: true },
    ].map(change => ({ route: { ...route, ...change } }))];
    for (const change of variants) expect(stateSchema.safeParse({ ...state, ...change }).success).toBe(false);
    const unrelated = stateSchema.parse({ ...state, previous: undefined, route: { ...route, predecessor: undefined } });
    expect(planningInput("fresh", 1, {}, unrelated)).not.toHaveProperty("previous");
  });

  it("keeps history local to this task and charges all predecessors to the mandatory memory budget", async () => {
    const current = { inputVersion: 1, kind: "request" as const, input: request };
    const views = (maxBytes: number) => new AgentReads(new AgentWorkingMemory(pinMemory({ maxBytes })), 1, async () => current);
    const reads = views(16384);
    for (const input of [planningInput("private-task", 1, {}, stateSchema.parse(state)), job()]) {
      const view = reads.view(input);
      expect(view).toMatchObject({ request, history: [current], inputVersion: 1, previous });
      expect(view).not.toHaveProperty("clarification");
      expect(Reflect.set(view.previous![0].history[0], "input", "Changed")).toBe(false);
      expect(await view.memory!.recall(1)).toEqual(current);
      expect(JSON.stringify(view)).not.toContain(route.summary);
    }
    expect(() => reads.view({ ...job(), previous: undefined })).toThrow("memory binding");
    const oversized = previousSchema.parse([{ inputVersion: 1, history: [{ ...root, input: "木".repeat(500) }] }]);
    expect(() => views(1024).view({ ...job(), previous: oversized })).toThrow("memory budget");
  });

  it("separates prior words from provider instructions and binds them across a question", async () => {
    const propose = vi.fn((view: AgentReaderView) => view.question ?
      { kind: "block", reason: "done" } : { kind: "ask", prompt: "Which module?" });
    const reader = defineAgentReader({ revision: "r1", tools: [defineAgentReadTool({
      name: "count", description: "Count exports", parseArgs: () => ({}), parseResult: Number,
      allow: () => true, read: () => 1, accept: () => true,
    })], authorize: job => Object.isFrozen(job.previous?.[0].history[0]), dataVersion: () => "v1",
    propose, render: () => "" });
    const suspend = vi.fn((_prompt: string, _state: unknown): never => { throw Error("paused"); });
    const control = { attemptId: "private-attempt", signal: new AbortController().signal, suspend, ask: async () => "" };
    const initial = job();
    await expect(reader.execute(initial, control)).rejects.toThrow("paused");
    const [[first]] = propose.mock.calls;
    expect(first.instructions).toEqual(initial.history);
    expect(first.previous).toEqual(previous);
    expect(first.previous).not.toBe(initial.previous);
    expect(Reflect.set(first.previous![0].clarification!, "answer", "Changed")).toBe(false);
    expect(JSON.stringify(first)).not.toContain("private");
    const saved = reader.continuation.parse(suspend.mock.calls[0][1]);
    const answer = { inputVersion: 2, kind: "answer" as const, input: "utils" };
    const resumed = { ...initial, ...answer, history: [...initial.history, answer] };
    const changed = structuredClone(previous);
    changed[0].history[1].input = "Changed";
    for (const prior of [undefined, previousSchema.parse(changed)]) {
      await expect(reader.continuation.resume({ ...resumed, previous: prior }, saved, control))
        .rejects.toMatchObject({ code: "invalid_checkpoint" });
    }
    expect(propose).toHaveBeenCalledOnce();
    await expect(reader.continuation.resume(resumed, saved, control)).rejects.toMatchObject({ code: "blocked" });
    expect(propose.mock.calls[1][0]).toMatchObject({ instructions: resumed.history, previous });
  });
});
