import { readFileSync } from "node:fs";
import { defineAgentSnapshotReader, defineSuperAgentWorker } from "axon/sdk";
import { domainFor } from "./assistant-domains.mjs";
import { propose } from "./assistant-provider.mjs";

const { AXON_TOKEN: authToken, ASSISTANT_DOMAIN } = process.env;
if (!authToken || process.env.ASSISTANT_READER) throw Error("Expected an isolated Worker");
const { name, revision, description, schema } = domainFor(ASSISTANT_DOMAIN);
const createWorker = defineSuperAgentWorker({
  name, revision, scope: name, memory: {},
  planner: () => ({ goal: description, steps: [description, "Apply the requested filters"] }),
  ...defineAgentSnapshotReader({
    revision, propose, authorize: job => job.scope === name,
    tool: { name, description, value: JSON.parse(readFileSync("public.json", "utf8")), parseResult: schema.parse },
  }),
});

const worker = createWorker({ workerId: "reader", routerUrl: process.argv[2], authToken, autoReconnect: false });
await worker.connect();
process.send?.({ event: "connected" });
