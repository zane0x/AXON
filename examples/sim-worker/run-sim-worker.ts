import { WorkerClient } from "../../src/worker-sdk/index.js";
import { SimulatedWorkerAdapter } from "./simulated-worker.js";

function parseArgs(argv: string[]): Record<string, string | string[] | boolean> {
  const out: Record<string, string | string[] | boolean> = {};
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (!a.startsWith("--")) continue;
    const key = a.slice(2);
    const next = argv[i + 1];
    if (!next || next.startsWith("--")) {
      out[key] = true;
    } else {
      i++;
      if (key === "resource") {
        const arr = Array.isArray(out[key]) ? (out[key] as string[]) : [];
        arr.push(next);
        out[key] = arr;
      } else {
        out[key] = next;
      }
    }
  }
  return out;
}

export async function runSimulatedWorkerCli(argv: string[]): Promise<void> {
  const args = parseArgs(argv);
  const routerUrl =
    (typeof args.url === "string" && args.url) ||
    process.env.AXON_ROUTER_URL ||
    "http://127.0.0.1:8787";
  const workerId =
    (typeof args["worker-id"] === "string" && args["worker-id"]) ||
    process.env.AXON_WORKER_ID ||
    "sim-worker-1";
  const authToken =
    (typeof args.token === "string" && args.token) ||
    process.env.AXON_TOKEN ||
    "dev-shared-token";
  const resources = Array.isArray(args.resource) ? args.resource : [];
  const ackStage =
    args["ack-stage"] === "received" ||
    args["ack-stage"] === "submitted" ||
    args["ack-stage"] === "processed"
      ? args["ack-stage"]
      : "processed";

  const adapter = new SimulatedWorkerAdapter({
    mode: "auto",
    autoCompleteDelayMs: Number(args["delay-ms"] ?? 50),
    capabilities: {
      runtime: "simulated-cli-worker",
      resources,
      supportsAppendInput: !args["no-append"],
      supportsQuery: !args["no-query"],
      supportsCancel: !args["no-cancel"],
      supportsResume: !args["no-resume"],
      inputAckGranularity: ackStage,
    },
  });

  const client = new WorkerClient({
    workerId,
    routerUrl,
    authToken,
    adapter,
  });

  await client.connect();
  console.log(
    JSON.stringify({
      event: "worker_connected",
      workerId,
      routerUrl,
      capabilities: adapter.capabilities,
    }),
  );

  const shutdown = async () => {
    await client.stop();
    process.exit(0);
  };
  process.on("SIGINT", () => void shutdown());
  process.on("SIGTERM", () => void shutdown());
}

// Run directly when executed as standalone script
const isMain =
  process.argv[1] &&
  import.meta.url.endsWith(process.argv[1].replace(/\\/g, "/"));
if (isMain) {
  runSimulatedWorkerCli(process.argv.slice(2)).catch((err) => {
    console.error(err);
    process.exit(1);
  });
}
