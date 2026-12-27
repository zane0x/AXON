import { readFile } from "node:fs/promises";
import { defineSuperAgentWorker } from "axon/sdk";

const { HOURS_WORKER, AXON_TOKEN: authToken } = process.env;
if (!HOURS_WORKER || !authToken || process.env.HOURS_READER) throw Error("Worker-only hours module");

const createWorker = defineSuperAgentWorker({
  name: "hours", scope: "public", revision: "v1", memory: {},
  planner({ previous }) {
    process.send?.({ event: "plan", previous });
    return { goal: "Library hours", steps: [previous ? "Read closing time" : "Read opening time"] };
  },
  async execute({ request, previous, scope }, { signal }) {
    const words = previous?.[0].history[0].input ?? request;
    const name = /^When does (\w+) open\?$/.exec(words)?.[1];
    if (!name || scope !== "public" || (previous && request !== "Now check this branch's closing time.")) {
      throw Error("Unsupported hours request");
    }
    process.send?.({ event: "read", previous });
    /** @type {{name:string, opens:string, closes:string}[]} */
    const hours = JSON.parse(await readFile("hours.json", { encoding: "utf8", signal }));
    const entry = hours.find(row => row.name === name);
    if (!entry) throw Error("Unknown branch");
    const field = previous ? "closes" : "opens";
    return name + " " + field + " at " + entry[field] + ".";
  },
});

const worker = createWorker({ workerId: "library", routerUrl: process.argv[2], authToken, autoReconnect: false });
await worker.connect();
process.send?.({ event: "connected" });
