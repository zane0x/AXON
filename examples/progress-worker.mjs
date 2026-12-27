import { once } from "node:events";
import { readFile } from "node:fs/promises";
import { defineSuperAgentWorker } from "axon/sdk";
import { marker, matches, plan, progress, scope, size, validate } from "./progress-catalog.mjs";

const { WORKER_INSTANCE: instanceId, AXON_TOKEN: authToken } = process.env;
if (!instanceId || !authToken || process.env.CATALOG_REFERENCE) throw Error("Worker-only catalog module");

const createWorker = defineSuperAgentWorker({
  name: "catalog", scope, revision: "v1", progress: { ...progress, instanceId },
  planner({ taskId }) {
    process.send?.({ event: "plan", taskId });
    return plan;
  },
  async execute(job, control) {
    const { progress, signal, attemptId } = control;
    if (!progress || !matches(job)) throw Error("Invalid catalog assignment");
    const { restored } = progress;
    if (restored && !validate(job, restored)) throw Error("Invalid catalog prefix");
    const titles = restored ? [...restored.state.titles] : [];
    process.send?.({ event: "start", taskId: job.taskId, attemptId, offset: titles.length });
    while (titles.length < size) {
      signal.throwIfAborted();
      const unit = titles.length + 1;
      process.send?.({ event: "read", unit });
      titles.push(await readFile(unit + ".txt", { encoding: "utf8", signal }));
      await progress.commit(marker(job, titles));
      process.send?.({ event: "commit", unit });
      // The demo supervisor can now interrupt this process before the next read.
      if (unit === Number(process.env.PAUSE_AFTER)) {
        signal.throwIfAborted();
        await once(signal, "abort");
        signal.throwIfAborted();
      }
    }
    return titles.join(", ");
  },
});

const worker = createWorker({ workerId: "catalog", routerUrl: process.argv[2], authToken, autoReconnect: false });
await worker.connect();
process.send?.({ event: "connected" });
