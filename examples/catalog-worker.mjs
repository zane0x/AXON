import agent from "./super-agent.mjs";

const [workerId, routerUrl] = process.argv.slice(2);
const worker = agent.worker({ workerId, routerUrl, authToken: process.env.AXON_TOKEN, autoReconnect: false });
await worker.connect();
process.send?.({ stage: "connected" });
