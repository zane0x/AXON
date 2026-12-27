import { once } from "node:events";
import { AgentReaderError, defineAgentReader, defineAgentReadTool, defineSuperAgentWorker } from "axon/sdk";

const authToken = process.env.AXON_TOKEN;
if (!authToken || process.env.DESK_READER) throw Error("Expected isolated Worker");
const hours = new Map([["Library", 9], ["Pool", 10], ["Gym", 7], ["Annex", 8]]);
const opening = defineAgentReadTool({
  name: "opening", description: "Read the opening hour of one facility",
  parseArgs(raw) {
    if (!raw || typeof raw !== "object" || !("site" in raw) || typeof raw.site !== "string" ||
        !hours.has(raw.site)) throw Error("Expected a facility");
    return { site: raw.site };
  },
  parseResult(raw) {
    if (typeof raw !== "number") throw Error("Expected an hour");
    return raw;
  },
  allow: ({ request }, { site }) => request === site + " hours" ||
    (request === "Compare opening times" && ["Library", "Pool"].includes(site)),
  async read(_job, { site }, signal) {
    process.send?.({ event: "read" });
    if (site === "Gym") throw Error("Synthetic private read error");
    if (site === "Annex") {
      const release = once(process, "message", { signal });
      process.send?.({ event: "waiting" });
      await release;
    }
    return hours.get(site);
  },
  accept: (_job, { site }, hour) => hour === hours.get(site),
});

const reader = defineAgentReader({
  revision: "hours1", tools: [opening], maxModelTurns: 2, maxReads: 2, timeoutMs: 30_000,
  authorize: job => job.scope === "hours", dataVersion: () => "weekend1",
  propose({ instructions, facts }) {
    process.send?.({ event: "proposal" });
    const request = instructions[0].input;
    // A second read leaves no turn for a conclusion. The reader enforces the limit.
    if (!facts.length || request === "Compare opening times") {
      const site = request === "Compare opening times" ? (facts.length ? "Pool" : "Library") : request.split(" ")[0];
      return { kind: "read", tool: "opening", args: { site } };
    }
    const conclusion = request === "Pool hours" ? "Unverified opening time" : "Open at " + facts[0].value;
    return { kind: "finish", conclusion, evidence: [facts[0].ref] };
  },
  render: (_job, text) => text,
});

const createWorker = defineSuperAgentWorker({
  name: "hours", revision: "v1", scope: "hours", memory: {}, ...reader,
  async execute(job, control) {
    process.send?.({ event: "execute" });
    try { return await reader.execute(job, control); }
    catch (error) {
      // Test the synthetic fixture privately. The Router never infers a cause from these strings.
      if (job.request === "Compare opening times" && error instanceof AgentReaderError && error.code === "limit")
        process.send?.({ event: "limit" });
      throw error;
    }
  },
});
const worker = createWorker({ workerId: "hours", routerUrl: process.argv[2], authToken, autoReconnect: false });
await worker.connect();
process.send?.({ event: "connected" });
