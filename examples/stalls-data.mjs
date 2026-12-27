import { createHash } from "node:crypto";
import { once } from "node:events";
import { readFile } from "node:fs/promises";
import { defineAgentReadTool } from "axon/sdk";

export const request = "Total the shortages at all four stalls.";
export const plan = { goal: "Count shortages", steps: ["Read stalls in order", "Sum the four counts"] };
export const scope = "exhibition";

// The mount provides ordered hashes. Checking a saved fact never opens its file.
/** @param {string} value */
const hash = value => createHash("sha256").update(value).digest("hex");
const hashes = (process.env.STALL_HASHES ?? "").split(",");
if (hashes.length !== 4 || hashes.some(h => !/^[0-9a-f]{64}$/.test(h))) throw Error("Missing stall manifest");

const shortage = defineAgentReadTool({
  name: "shortage", description: "Supply the next stall number, from 1 through 4.",
  parseArgs(raw) {
    if (!raw || typeof raw !== "object" || !("stall" in raw) || typeof raw.stall !== "number" ||
        !Number.isInteger(raw.stall) || raw.stall < 1 || raw.stall > 4) throw Error("Unknown stall");
    return { stall: raw.stall };
  },
  parseResult(value) {
    if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0) throw Error("Invalid count");
    return value;
  },
  allow: (_job, { stall }, prior) => stall === prior.length + 1,
  async read(_job, { stall }, signal) {
    if (!process.env.WORKER_INSTANCE) throw Error("Only the Worker can read stalls");
    const text = await readFile(stall + ".txt", { encoding: "utf8", signal });
    // Interrupt the first Worker before the third callback returns its value.
    process.send?.({ event: "read", stall });
    if (stall === 3 && process.env.PAUSE_THIRD) await once(process, "message", { signal });
    return Number(text);
  },
  accept: (_job, { stall }, value) => hash(String(value)) === hashes[stall - 1],
});

export const domain = {
  revision: "stalls1", tools: [shortage], maxReads: 5, maxModelTurns: 5,
  repeatableLocal: /** @type {const} */ (true),
  dataVersion: () => hash(hashes.join(",")),
  /** @param {import("axon/sdk").AgentJob} job */
  authorize: job => job.scope === scope && job.inputVersion === 1 && job.request === request &&
    job.input === request && job.goal === plan.goal && JSON.stringify(job.steps) === JSON.stringify(plan.steps),
};
