import assert from "node:assert/strict";
import { once } from "node:events";
import { defineAgentReader, defineAgentReadTool, defineSuperAgentWorker } from "axon/sdk";
import { allowance, invoked, plannerSchedule, slow } from "./roles-meter.mjs";

const authToken = process.env.AXON_TOKEN;
if (!authToken || process.env.HOURS_READER) throw Error("Separate Worker required");
const catalog = new Map([["Saturday", "Main Library"], ["Main Library", "17:00"]]);
const lookup = defineAgentReadTool({
  name: "lookup", description: "Find Saturday's branch, then its closing time",
  parseArgs(raw) {
    if (!raw || typeof raw !== "object" || !("key" in raw) || typeof raw.key !== "string") throw Error();
    return { key: raw.key };
  },
  parseResult(raw) { if (typeof raw !== "string") throw Error(); return raw; },
  allow: (_job, { key }, prior) => key === (prior.at(-1)?.value ?? "Saturday") && catalog.has(key),
  read(_job, { key }) { process.send?.({ event: "read" }); return catalog.get(key); },
  accept: (_job, { key }, value) => value === catalog.get(key),
});
const reader = defineAgentReader({
  revision: "hours1", tools: [lookup], maxModelTurns: 3, maxReads: 2, dataVersion: () => "weekend",
  authorize(job) {
    assert.doesNotMatch(JSON.stringify(job), /private-reader|private-room|conversationRef/);
    return job.scope === "hours" && job.input === "Saturday closing time?";
  },
  propose({ facts, budget }, id) {
    const finish = invoked("reader", id, this, arguments);
    assert.equal(budget.modelTurnsUsed, facts.length);
    finish();
    if (budget.canRead) return { kind: "read", tool: "lookup", args: { key: facts.at(-1)?.value ?? "Saturday" } };
    const time = process.env.MODE === "wrong" ? "18:00" : facts[1].value;
    return { kind: "finish", conclusion: "Library closes at " + time, evidence: facts.map(f => f.ref) };
  },
  render: (_job, text) => text,
});
const create = defineSuperAgentWorker({
  name: "hours", scope: "hours", revision: "v1", memory: {}, allowance, plannerSchedule, execute: reader.execute,
  async planner(job, { signal, operationId }) {
    const finish = invoked("planner", operationId, this, arguments);
    if (slow && job.inputVersion === 1) {
      const release = once(process, "message");
      await once(signal, "abort");
      process.send?.({ event: "ignored" });
      await release;
    }
    finish();
    return { goal: job.input, steps: ["Find the branch", "Check its closing time"] };
  },
});
await create({ workerId: "hours", routerUrl: process.argv[2], authToken, autoReconnect: false }).connect();
process.send?.({ event: "connected" });
