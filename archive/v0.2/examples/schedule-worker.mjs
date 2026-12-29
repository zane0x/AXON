import { once } from "node:events";
import { setTimeout as delay } from "node:timers/promises";
import { defineSuperAgentWorker } from "axon/sdk";

const authToken = process.env.AXON_TOKEN;
if (!authToken || process.env.API_READER) throw Error("Separate Worker required");
const inventory = ["cat", "draft", "find", "legacy"];

const createWorker = defineSuperAgentWorker({
  name: "inventory", scope: "api", revision: "v1", memory: {},
  plannerSchedule: { quietMs: 220, maxWaitMs: 600 },
  async planner(job, { signal }) {
    const room = job.request.split(" ").at(-1), version = job.inputVersion;
    process.send?.({ event: "invoke", room, version });
    const onAbort = () => process.send?.({ event: "abort", room, version });
    signal.addEventListener("abort", onAbort, { once: true });
    try {
      // One provider keeps working after cancellation. Only its return frees the slot.
      if (room === "late" && version === 1) await once(process, "message");
      else if (room === "burst") await delay(420);
      const steps = job.history.map(row => row.input);
      return { goal: "Inventory v" + version, steps };
    } finally {
      signal.removeEventListener("abort", onAbort);
      process.send?.({ event: "settled", room, version, aborted: signal.aborted });
    }
  },
  async execute(job, { signal }) {
    const room = job.request.split(" ").at(-1), version = job.inputVersion;
    if (job.goal !== "Inventory v" + version) throw Error("Stale plan");
    process.send?.({ event: "execute", room, version });
    if ((room === "burst" || room === "withdrawn" || room === "stream") && job.input !== "Return count only") {
      // Keep a read in progress until the next correction or withdrawal.
      await once(signal, "abort");
      signal.throwIfAborted();
    }
    const kept = inventory.filter(name => !job.steps.includes("Exclude " + name));
    return job.steps.includes("Return count only") ? String(kept.length) : kept.join(", ");
  },
});
const worker = createWorker({ workerId: "api", routerUrl: process.argv[2], authToken, autoReconnect: false });
await worker.connect();
process.send?.({ event: "connected" });
