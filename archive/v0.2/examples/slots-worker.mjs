import { defineSuperAgentWorker } from "axon/sdk";

const { LIBRARY_WORKER, AXON_TOKEN: authToken } = process.env;
if (!LIBRARY_WORKER || !authToken || process.env.LIBRARY_READER) throw Error("Worker-only library module");
const shelves = new Map([
  ["Shelf A", ["Rivers", "Sky"]], ["Shelf B", ["Ice"]], ["Shelf C", ["Hill", "Lake", "Snow"]],
  ["Shelf D", ["Ocean", "Bay"]], ["Shelf E", ["Clay", "Stone", "Pearl"]], ["Shelf F", ["Wind", "Sun"]],
  ["Shelf G", ["Oak"]], ["Shelf H", ["Cloud", "Storm"]],
]);

/** @param {unknown} shelf */
function parse(shelf) {
  if (typeof shelf !== "string" || !shelves.has(shelf)) throw Error("Invalid shelf");
  return shelf;
}

/** @param {string} shelf @param {string} title */
function report(shelf, title) {
  return shelf + " — " + title + " (" + shelves.get(shelf)?.length + ")";
}

const createWorker = defineSuperAgentWorker({
  name: "library", scope: "library", revision: "v1",
  planner({ request }) {
    process.send?.({ event: "plan", value: request });
    return { goal: request, steps: request === "Hours?" ? ["Read hours"] : ["Ask for a title", "Count books"] };
  },
  async execute({ request }, control) {
    process.send?.({ event: "start", value: request });
    if (request === "Hours?") return "Open 9–5";
    const shelf = parse(request), prompt = "Title for " + shelf + "?";
    if (/^Shelf [A-D]$/.test(shelf)) {
      // No more work until resume. Let suspend unwind the whole callback.
      if (!control.suspend) throw Error("Handoff unavailable");
      return control.suspend(prompt, shelf);
    }
    // The ordinary wait keeps the live callback and its slot.
    return report(shelf, await control.ask(prompt, shelf));
  },
  continuation: {
    revision: "c1", parse,
    resume(job, shelf) {
      if (job.request !== shelf || job.inputVersion !== 2) throw Error("Invalid answer");
      process.send?.({ event: "resume", value: shelf });
      return report(shelf, job.input);
    },
  },
});

const worker = createWorker({ workerId: "library", routerUrl: process.argv[2], authToken, autoReconnect: false });
await worker.connect();
process.send?.({ event: "connected", value: "library" });
