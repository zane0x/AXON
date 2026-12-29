import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { isDeepStrictEqual as same } from "node:util";
import { defineAgentReader, defineAgentReadTool, defineSuperAgentWorker } from "axon/sdk";

const { MODULE_WORKER, AXON_TOKEN: authToken } = process.env;
if (!MODULE_WORKER || !authToken || process.env.MODULE_READER) throw Error("Worker-only library module");
const snapshot = readFileSync("module.json", "utf8");
/** @typedef {{name:string, functions:string[]}} Module */
/** @type {Module} */
const catalog = JSON.parse(snapshot);
const total = "Same filters, only the total.", pick = "Same filters, pick one.";

const reader = defineAgentReader({
  revision: "catalog1", authorize: job => job.scope === "public",
  dataVersion: () => createHash("sha256").update(snapshot).digest("hex"),
  tools: [defineAgentReadTool({
    name: "catalog", description: "List public function names and their module.",
    parseArgs(raw) { if (!same(raw, {})) throw Error("No arguments"); return {}; },
    parseResult(raw) { if (!same(raw, catalog)) throw Error("Invalid catalog"); return catalog; },
    allow: (job, _args, prior) => job.scope === "public" && prior.length === 0,
    read: () => structuredClone(catalog),
    accept: (job, _args, value) => job.scope === "public" && same(value, catalog),
  })],
  propose({ instructions, previous, facts, canAsk }) {
    // This deterministic provider gets the original words from AXON.
    const current = instructions[0].input;
    if (!facts.length) return { kind: "read", tool: "catalog", args: {} };
    const { name, functions } = /** @type {Module} */ (facts[0].value);
    const evidence = [facts[0].ref];
    if (current === "Which module?" && !previous) return { kind: "finish", conclusion: name, evidence };
    const source = previous?.[0].history ?? instructions;
    if (!source[1] && canAsk) return { kind: "ask", prompt: "Which other prefix should I exclude?" };
    const first = /excluding ([a-z]+)\*/.exec(source[0].input)?.[1];
    if (!first || source[1]?.kind !== "answer") return { kind: "block", reason: "Missing filters" };
    const names = functions.filter(fn => ![first, source[1].input].some(prefix => fn.startsWith(prefix)));
    if (current === pick && canAsk) return { kind: "ask", prompt: "First or last?" };
    const conclusion = current === total ? String(names.length) :
      current === pick ? names.at(instructions[1].input === "first" ? 0 : -1) : names.join(", ");
    return { kind: "finish", conclusion, evidence };
  },
  render(_job, conclusion, evidence) {
    if (evidence.length !== 1 || evidence[0].tool !== "catalog") throw Error("Missing evidence");
    return conclusion;
  },
});

const createWorker = defineSuperAgentWorker({
  name: "functions", scope: "public", revision: "v1", memory: {}, ...reader,
  planner({ request, previous, history }) {
    const goal = request === total ? "Count filtered functions" : request === pick ? "Pick one function" :
      request === "Which module?" ? "Identify the module" : "List filtered functions";
    process.send?.({ event: "plan", value: goal, prior: previous?.length ?? 0, current: history.length });
    return { goal, steps: ["Inspect the public catalog", goal] };
  },
});

const worker = createWorker({ workerId: "catalog", routerUrl: process.argv[2], authToken, autoReconnect: false });
await worker.connect();
process.send?.({ event: "connected" });
