import { createHash } from "node:crypto";
import { EventEmitter, once } from "node:events";
import { defineSuperAgent } from "axon/sdk";

const books = new Map([["A", "Rivers"], ["B", "Clay"], ["C", "Sky"], ["D", "Lakes"], ["E", "Stone"]]);
const reader = "reader";
let revoked = "", summaries = 0;
export const demo = new EventEmitter();
export const maxBytes = process.env.AXON_DEMO_BYTES === "4096" ? 4096 : 16384;

/** @typedef {import("axon/sdk").AgentPlanningInput} Input */
/** @typedef {{message: Omit<import("axon/sdk").AgentMessage, "principal">} | {revoke: string}} Command */
/** @param {unknown} value */
const bytes = value => Buffer.byteLength(JSON.stringify(value), "utf8");

// These fixture references identify the three shelf decisions. Read their
// actual words independently in the planner and executor, never from a brief.
/** @param {Input} job @param {string} stage */
async function originals(job, stage) {
  if (!job.memory) throw Error("Missing memory");
  const versions = job.request === "Find a book" ? [1, 2] : [1, 2, 19, 37, 38];
  const records = [];
  for (const version of versions) {
    const record = await job.memory.recall(version);
    if (record.inputVersion !== version || record.kind !== (version === 1 ? "request" : "correction")) {
      throw Error("Unexpected reference");
    }
    records.push(record);
  }
  demo.emit("read", { taskId: job.taskId, stage, records });
  return records.slice(1, job.request === "Find a book" ? 2 : -1).map(r => r.input);
}

/** @param {Input} job */
const ready = job => job.inputVersion === (job.request === "Find a book" ? 2 : 38);

export default defineSuperAgent({
  name: "catalog-reader",
  source: {
    kind: "catalog", instanceId: "books", selfActorId: "assistant", principalId: reader, revision: "v1",
    start(receive) {
      // The demo parent is the authenticated local transport and policy owner.
      process.on("message", async (/** @type {Command} */ command) => {
        if ("revoke" in command) {
          revoked = command.revoke;
          process.send?.({ receipt: { revoked } });
        } else {
          const receipt = await receive({ ...command.message, principal: { actorId: reader, verified: true } });
          process.send?.({ receipt });
        }
      });
    },
  },
  readPolicy(q) {
    const allowed = q.principalId === reader && q.sourceInstanceId === "books" && q.taskId !== revoked;
    return { revision: "p1", sourceEnabled: true, principalAuthorized: allowed, allowedScopes: ["books"],
      workBinding: q.taskId && allowed ? { taskId: q.taskId, localWorkKey: q.localWorkKey,
        ownedByPrincipal: true, status: "open", mandateScope: "books", mandatePolicyRevision: "p1" } : null };
  },
  memory: {
    maxBytes, softFraction: 0.6, hardFraction: 0.95,
    async summarize(input) {
      demo.emit("size", "summarizer", bytes(input));
      if (++summaries === 1) {
        demo.emit("summary", "held");
        await once(demo, "release");
        demo.emit("summary", "late");
        return "No shelves excluded."; // Deliberately unreliable.
      }
      demo.emit("summary", "failed");
      throw Error("Summary unavailable");
    },
  },
  async planner(job) {
    demo.emit("size", "planner", bytes(job));
    const filters = ready(job) ? await originals(job, "plan") : [];
    return { goal: job.request, steps: [...filters, "Read the catalog"] };
  },
  async execute(job, { attemptId, signal }) {
    if (job.scope !== "books") throw Error("Catalog access required");
    demo.emit("size", "executor", bytes(job));
    demo.emit("running", { job, attemptId });
    if (!ready(job)) {
      await once(signal, "abort");
      demo.emit("late", job.taskId);
      return "5"; // A superseded calculation finishing late.
    }
    const filters = await originals(job, "execute");
    if (job.request === "Find a book") return books.get(filters[0].slice(-1)) ?? "";
    const rows = new Map(books);
    for (const instruction of filters) {
      const shelf = /^Exclude shelf ([A-E])$/.exec(instruction)?.[1];
      if (!shelf || !job.steps.includes(instruction) || !rows.delete(shelf)) throw Error("Check exclusion");
    }
    return String(rows.size);
  },
  async verify(job, text) {
    if (!ready(job) || !job.memory || job.scope !== "books") return false;
    // The fresh Router streams every original through an independent check.
    // Only a checksum of the transcript goes to the demonstration driver.
    const proof = createHash("sha256"), excluded = new Set();
    for (let v = 1; v <= job.inputVersion; v++) {
      const { inputVersion, kind, input } = await job.memory.recall(v);
      if (inputVersion !== v || kind !== (v === 1 ? "request" : "correction") ||
          (v === 1 && input !== job.request) || (v === job.inputVersion && input !== job.input)) return false;
      proof.update(JSON.stringify([v, kind, input]));
      if (v > 1 && job.request !== "Find a book" && !input.startsWith("Label ")) {
        if (!/^Exclude shelf [A-E]$/.test(input)) return false;
        excluded.add(input.at(-1));
      }
    }
    process.send?.({ audit: { taskId: job.taskId, proof: proof.digest("hex"), bytes: bytes(job) } });
    if (job.request === "Find a book") return job.input === "Shelf C" && text === books.get("C");
    return text === String([...books.keys()].filter(shelf => !excluded.has(shelf)).length);
  },
  authorize: target => target.principalId === reader && ["desk", "shelf"].includes(target.conversationRef),
  deliver(reply) {
    if (!process.send) return "unknown";
    return new Promise(resolve => process.send?.({ reply }, error => resolve(error ? "unknown" : "sent")));
  },
});
