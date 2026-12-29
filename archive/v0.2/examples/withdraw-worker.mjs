import { defineSuperAgentWorker } from "axon/sdk";

const { TITLE_WORKER, AXON_TOKEN: authToken } = process.env;
if (!TITLE_WORKER || !authToken || process.env.TITLE_READER) throw Error("Worker-only title module");

const catalog = new Map([
  ["Shelf A", ["Rivers", "Sky"]],
  ["Shelf B", ["Clay", "Stone", "Pearl"]],
  ["Shelf C", ["Oak"]],
]);

if (process.env.TITLE_CHECKS === "yes") {
  for (const name of ["Planning", "Running", "Held"]) catalog.set(name, ["Rivers", "Sky"]);
}

/** @param {unknown} shelf */
function parse(shelf) {
  if (typeof shelf !== "string" || !catalog.has(shelf)) throw Error("Invalid shelf");
  return shelf;
}

/** @param {string} shelf @param {string} title */
function report(shelf, title) {
  process.send?.({ stage: "title", shelf, title });
  const books = catalog.get(shelf);
  if (!books) throw Error("Unknown shelf");
  return title + " — " + books.length + (books.length === 1 ? " book" : " books");
}

const createWorker = defineSuperAgentWorker({
  name: "reports", scope: "shelves", revision: "v1", memory: { maxBytes: 4096 },
  async planner(job, { signal }) {
    if (!catalog.has(job.request) || (await job.memory?.recall(1))?.input !== job.request) throw Error("Unknown request");
    process.send?.({ stage: "plan", shelf: job.request });
    if (job.request === "Planning") {
      // A cooperative planner stops without ever entering the executor.
      if (!signal.aborted) await new Promise(resolve => signal.addEventListener("abort", resolve, { once: true }));
      process.send?.({ stage: "plan aborted" });
      signal.throwIfAborted();
    }
    return { goal: job.request, steps: ["Ask for the title", "Count books"] };
  },
  async execute({ request }, { ask, signal }) {
    process.send?.({ stage: "start", shelf: request });
    if (request === "Running") {
      // Intentionally ignore abort until the driver explicitly releases us.
      signal.addEventListener("abort", () => process.send?.({ stage: "execution signalled" }), { once: true });
      await new Promise(resolve => process.once("message", resolve));
      process.send?.({ stage: "late return" });
      return "Late report";
    }
    if (request === "Held") return String(catalog.get(request)?.length);
    const title = await ask("What title for " + request + "?", request);
    return report(request, title);
  },
  continuation: {
    revision: "c1", parse,
    async resume(job, shelf) {
      process.send?.({ stage: "resume", shelf });
      const title = await job.memory?.recall(job.inputVersion);
      if (job.request !== shelf || title?.kind !== "answer") throw Error("Missing title");
      return report(shelf, title.input);
    },
  },
});

const worker = createWorker({ workerId: "reports", routerUrl: process.argv[2], authToken, autoReconnect: false });
await worker.connect();
process.send?.({ stage: "connected" });
