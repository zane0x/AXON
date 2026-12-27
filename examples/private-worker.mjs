import { readFile } from "node:fs/promises";
import { defineSuperAgentWorker } from "axon/sdk";

const { CATALOG_SCOPE: scope, AXON_TOKEN: authToken } = process.env;
if (!scope || !authToken || process.env.CATALOG_READER) throw Error("Worker-only catalog module");
const [workerId, routerUrl, revision = "v1"] = process.argv.slice(2);

/** @param {unknown} data @returns {string[]} */
function titles(data) {
  if (!Array.isArray(data) || !data.length || !data.every(t => typeof t === "string" && t.trim())) {
    throw Error("Invalid catalog snapshot");
  }
  return data;
}

/** @param {string[]} rows @param {string} number */
function select(rows, number) {
  const book = rows[Number(number) - 1];
  if (!book || !/^[1-9]\d*$/.test(number)) throw Error("Unknown book number");
  return book;
}

const createWorker = defineSuperAgentWorker({
  name: "catalog", scope, revision, memory: { maxBytes: 4096 },
  async planner(job) {
    process.send?.({ stage: "plan" });
    if ((await job.memory?.recall(1))?.input !== "Find a book") throw Error("Unknown request");
    return { goal: "Find a book", steps: ["Read the local catalog", "Ask for a book number"] };
  },
  async execute(job, { ask, signal }) {
    if (job.scope !== scope) throw Error("Wrong catalog");
    const rows = titles((await readFile("catalog.txt", { encoding: "utf8", signal })).trim().split(/\r?\n/));
    process.send?.({ stage: "read", count: rows.length });
    const number = await ask("Which book number (1–" + rows.length + ")?", rows);
    return select(rows, number);
  },
  continuation: {
    revision: "c1", parse: titles,
    async resume(job, rows) {
      process.send?.({ stage: "resume" });
      const answer = await job.memory?.recall(job.inputVersion);
      if (answer?.kind !== "answer") throw Error("Missing answer");
      return select(rows, answer.input);
    },
  },
});

const worker = createWorker({ workerId, routerUrl, authToken, autoReconnect: false });
await worker.connect();
process.send?.({ stage: "connected" });
