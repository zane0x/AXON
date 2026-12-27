import { once } from "node:events";
import { readFile } from "node:fs/promises";
import { defineSuperAgentWorker } from "axon/sdk";

const { CHECKLIST_WORKER, AXON_TOKEN: authToken } = process.env;
if (!CHECKLIST_WORKER || !authToken || process.env.CHECKLIST_READER) throw Error("Worker-only checklist module");

/** @param {unknown} name */
function parse(name) {
  if (typeof name !== "string" || !["atlas", "birch", "cloud", "dune", "ember"].includes(name)) throw Error("Unknown module");
  return name;
}

/** @param {AbortSignal} signal @param {string} [countFor] @returns {Promise<Record<string, string[][]>>} */
async function readCatalog(signal, countFor) {
  const data = await readFile("catalog.json", { encoding: "utf8", signal });
  // The test fixture can pause four independent reads before returning.
  if (countFor && process.env.HOLD_COUNTS) {
    process.send?.({ event: "busy", text: countFor });
    await once(process, "message", { signal });
  }
  return JSON.parse(data);
}

/** @param {import("axon/sdk").AgentJob} job @param {string} name @param {AbortSignal} signal */
async function checkRelease(job, name, signal) {
  const release = job.observations?.at(-1);
  if (release?.value !== name + ".2" || job.input !== job.request || job.goal !== job.request ||
      job.request !== "Check " + name + " for rainMap after release") throw Error("Wrong release");
  const fact = await job.memory?.recall(release.inputVersion);
  if (fact?.kind !== "observation" || fact.input !== release.value) throw Error("Missing checklist");
  const catalog = await readCatalog(signal);
  return release.value + (catalog[name][1].includes("rainMap") ? " exports rainMap" : " lacks rainMap");
}

const createWorker = defineSuperAgentWorker({
  name: "catalog", scope: "public", revision: "v1", memory: {},
  planner({ request }) {
    process.send?.({ event: "plan", text: request });
    return { goal: request, steps: ["Inspect the selected release"] };
  },
  async execute(job, control) {
    const { request } = job;
    if (request === "How many modules?") return Object.keys(await readCatalog(control.signal)).length + " modules";
    const name = parse(request.split(" ")[1]);
    if (request.startsWith("Check ")) {
      if (job.observations?.length) return checkRelease(job, name, control.signal);
      if (!control.waitForObservation) throw Error("Observation handoff unavailable");
      process.send?.({ event: "park", text: name, attemptId: control.attemptId });
      return control.waitForObservation(name);
    }
    const catalog = await readCatalog(control.signal, name);
    return name + " stable exports · " + catalog[name][0].length;
  },
  continuation: {
    revision: "v1", parse,
    resume(job, name, { signal, attemptId }) {
      process.send?.({ event: "resume", text: name, attemptId });
      return checkRelease(job, name, signal);
    },
  },
});
const worker = createWorker({ workerId: "catalog", routerUrl: process.argv[2], authToken, autoReconnect: false });
await worker.connect();
process.send?.({ event: "connected" });
