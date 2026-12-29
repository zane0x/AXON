import { once } from "node:events";
import { readFile } from "node:fs/promises";
import { defineSuperAgentWorker } from "axon/sdk";

const { AXON_TOKEN: authToken, DESK_INSTANCE: instanceId } = process.env;
if (!authToken || !instanceId || process.env.DESK_READER) throw Error("Expected an isolated catalog Worker");

/** @param {string} name @param {AbortSignal} signal */
function read(name, signal) {
  process.send?.({ event: "read", text: name });
  return readFile(name + ".txt", { encoding: "utf8", signal });
}

/** @param {unknown} raw */
function parse(raw) {
  if (raw !== "Find a book") throw Error("Unknown question");
  return raw;
}

const createWorker = defineSuperAgentWorker({
  name: "library", scope: "catalog", revision: "v1", memory: {},
  progress: {
    revision: "p1", instanceId, dataVersion: () => "shelves-v1",
    validate(job, { units, state }) {
      return ["Review returns", "Scan shelves"].includes(job.request) && job.inputVersion === 1 &&
        job.goal === job.request && (units === 1 ? state === "Rivers" : units === 2 && state === "Rivers, Sky");
    },
  },
  async execute({ request }, { progress, signal, suspend }) {
    process.send?.({ event: "execute", text: request });
    if (request === "Find a book" && suspend) return suspend("Which shelf, A or B?", request);
    if (request === "Library hours") return read("hours", signal);
    if (request === "Check locker") return read("locker", signal);
    if (!progress || !["Review returns", "Scan shelves"].includes(request)) throw Error("Unknown catalog job");
    const titles = [];
    for (const shelf of ["A", "B"]) {
      titles.push(await read(shelf, signal));
      await progress.commit({ units: titles.length, state: titles.join(", ") });
      // The local harness can replace this process or inspect the committed work.
      const next = once(process, "message", { signal });
      process.send?.({ event: "unit", text: request, units: titles.length });
      await next;
    }
    return titles.join(", ");
  },
  continuation: {
    revision: "c1", parse,
    resume(job, request, { signal }) {
      if (job.request !== request || job.inputVersion !== 2 || !["A", "B"].includes(job.input)) throw Error("Invalid shelf");
      return read(job.input, signal);
    },
  },
});

const worker = createWorker({ workerId: "catalog", routerUrl: process.argv[2], authToken, autoReconnect: false });
await worker.connect();
process.send?.({ event: "connected" });
