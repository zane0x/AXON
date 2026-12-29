import { WorkerClient } from "../../src/worker-sdk/index.js";

const [routerUrl, mode] = process.argv.slice(2);
const client = new WorkerClient({
  workerId: "idle-worker",
  routerUrl,
  authToken: "test-secret-token",
  ...(mode === "disabled" ? { autoReconnect: false } : {}),
  ...(mode === "stop-pending" ? { reconnectDelayMs: 1000 } : {}),
  adapter: {
    capabilities: {
      runtime: "idle-test",
      resources: [],
      supportsAppendInput: false,
      supportsQuery: false,
      supportsCancel: false,
      supportsResume: false,
      inputAckGranularity: "received",
      maxConcurrency: 1,
    },
    async startAttempt() {
      throw new Error("The idle fixture must not receive work");
    },
  },
});

await client.connect();
console.log("ready");

if (mode === "stop-connected") {
  await client.stop();
  console.log("stopped");
} else if (mode === "stop-pending") {
  // Watch for disconnection without keeping the child alive ourselves.
  const check = setInterval(() => {
    if (!client.isConnected()) {
      clearInterval(check);
      void client.stop().then(() => console.log("stopped"));
    }
  }, 5);
  check.unref();
}
