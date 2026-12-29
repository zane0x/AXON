import { once } from "node:events";
import { readFile } from "node:fs/promises";
import { isDeepStrictEqual as same } from "node:util";
import { defineSuperAgentWorker } from "axon/sdk";

const { RELEASE_WORKER, AXON_TOKEN: authToken } = process.env;
if (!RELEASE_WORKER || !authToken || process.env.RELEASE_READER) throw Error("Worker-only releases module");
const files = new Map([["atlas.1", "atlas.1.json"], ["atlas.2", "atlas.2.json"]]);

const createWorker = defineSuperAgentWorker({
  name: "catalog", scope: "public", revision: "v1", memory: {},
  planner(job) {
    // Only the human chooses the export. A projected fact can select a release.
    const release = job.request.includes("atlas.1") ? "atlas.1" : job.observations?.at(-1)?.value;
    if (release && !files.has(release)) throw Error("Unknown release");
    const goal = release ? "Check rainMap in " + release : "Wait for the checklist";
    process.send?.({ event: "plan", value: goal, version: job.inputVersion });
    return { goal, steps: [goal] };
  },
  async execute(job, { signal }) {
    if (job.scope !== "public" || job.input !== job.request ||
        !same(job.history, [{ inputVersion: 1, input: job.request, kind: "request" }])) throw Error("Changed instructions");
    const fact = job.observations?.at(-1);
    const version = job.request.includes("atlas.1") ? "atlas.1" : fact?.value;
    if (!version) {
      process.send?.({ event: "waiting" });
      if (!signal.aborted) await once(signal, "abort");
      signal.throwIfAborted();
      throw Error("Missing checklist");
    }
    const file = files.get(version);
    if (!file) throw Error("Unknown release");
    if (fact && !same(await job.memory?.recall(fact.inputVersion),
      { inputVersion: fact.inputVersion, input: fact.value, kind: "observation" })) throw Error("Unconfirmed checklist");
    const release = JSON.parse(await readFile(file, { encoding: "utf8", signal }));
    if (release.name !== "atlas" || release.version !== version) throw Error("Release mismatch");
    process.send?.({ event: "read", value: version, facts: job.observations });
    // The demo can replay the feed while this check is still running.
    if (fact && process.env.HOLD_RESULT) await once(process, "message", { signal });
    return version + (release.exports.includes("rainMap") ? " exports rainMap." : " does not export rainMap.");
  },
});

const worker = createWorker({ workerId: "catalog", routerUrl: process.argv[2], authToken, autoReconnect: false });
await worker.connect();
process.send?.({ event: "connected" });
