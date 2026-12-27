import { once } from "node:events";
import { readFile } from "node:fs/promises";
import { defineSuperAgentWorker } from "axon/sdk";
import { marker, matches, plan, progress, scope, size, validate } from "./progress-catalog.mjs";

const { WORKER_INSTANCE: instanceId, AXON_TOKEN: authToken } = process.env;
if (!instanceId || !authToken || process.env.CATALOG_REFERENCE) throw Error("Expected an isolated catalog Worker");

const createWorker = defineSuperAgentWorker({
  name: "catalog", scope, revision: "v1", progress: { ...progress, instanceId },
  planner({ taskId, request }) {
    process.send?.({ event: "plan", taskId });
    return request === "Library hours" ? { goal: request, steps: ["Read opening hours"] } : plan;
  },
  async execute(job, { progress, attemptId, signal }) {
    if (job.request === "Library hours") return readFile("hours.txt", { encoding: "utf8", signal });
    if (!progress || !matches(job)) throw Error("Invalid catalog assignment");
    const { restored } = progress;
    if (restored && !validate(job, restored)) throw Error("Invalid catalog prefix");
    const titles = restored ? [...restored.state.titles] : [];
    process.send?.({ event: "start", taskId: job.taskId, attemptId, instanceId, offset: titles.length });
    while (titles.length < size) {
      signal.throwIfAborted();
      const unit = titles.length + 1;
      process.send?.({ event: "read", unit });
      titles.push(await readFile(unit + ".txt", { encoding: "utf8", signal }));
      await progress.commit(marker(job, titles));
      // Stop at five for replacement, then at six and seven for private observations.
      const next = [5, 6, 7].includes(unit) && once(process, "message", { signal });
      process.send?.({ event: "commit", unit });
      if (next) await next;
    }
    return titles.join(", ");
  },
});

const worker = createWorker({ workerId: "catalog", routerUrl: process.argv[2], authToken, autoReconnect: false });
process.on("message", async command => {
  if (command !== "reconnect") return;
  await worker.disconnect();
  await worker.connect();
  process.send?.({ event: "reconnected" });
});
await worker.connect();
process.send?.({ event: "connected" });
