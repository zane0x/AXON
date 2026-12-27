import { defineSuperAgentWorker } from "axon/sdk";

const authToken = process.env.AXON_TOKEN;
if (!authToken || process.env.HOURS_READER) throw Error("Expected isolated Worker");

/** @param {unknown} raw */
function parse(raw) {
  if (typeof raw !== "string" || !raw.startsWith("Opening hours for ")) throw Error("Bad checkpoint");
  return raw;
}

const createWorker = defineSuperAgentWorker({
  name: "hours", scope: "hours", revision: "v1", memory: {},
  execute({ request }, { suspend, attemptId }) {
    if (!suspend) throw Error("Suspension required");
    process.send?.({ event: "execute", text: request, attemptId });
    return suspend("Saturday or Sunday?", request);
  },
  continuation: {
    revision: "day", parse,
    resume(job, request, { attemptId }) {
      if (job.request !== request || job.inputVersion !== 2) throw Error("Invalid answer");
      process.send?.({ event: "resume", text: job.input, attemptId });
      if (job.input === "Sunday") return "Open 10–4";
      if (job.input === "Saturday") return "Open 9–5";
      throw Error("Invalid day");
    },
  },
});

const worker = createWorker({ workerId: "hours", routerUrl: process.argv[2], authToken, autoReconnect: false });
await worker.connect();
process.send?.({ event: "connected" });
