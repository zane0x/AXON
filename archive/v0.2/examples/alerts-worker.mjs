import { readFile } from "node:fs/promises";
import { defineSuperAgentWorker } from "axon/sdk";

const { AXON_TOKEN: authToken } = process.env;
if (!authToken || process.env.LIBRARY_READER) throw Error("Expected an isolated Worker");

const createWorker = defineSuperAgentWorker({
  name: "books", scope: "public", revision: "v1", memory: {},
  async execute(job, { signal }) {
    const title = /^Is ([A-Za-z]+) available\?$/.exec(job.request)?.[1];
    if (!title || job.scope !== "public") throw Error("Expected a public book");
    process.send?.({ event: "read", title });
    const book = JSON.parse(await readFile(title + ".json", { encoding: "utf8", signal }));
    return title + (book.value.available ? " is available." : " is on loan.");
  },
});

const worker = createWorker({ workerId: "catalog", routerUrl: process.argv[2], authToken, autoReconnect: false });
await worker.connect();
process.send?.({ event: "connected" });
