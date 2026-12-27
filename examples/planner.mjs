import { EventEmitter, once } from "node:events";
import { setImmediate } from "node:timers/promises";
import { isDeepStrictEqual } from "node:util";
import { defineSuperAgent } from "axon/sdk";

const books = [["A", "Rivers"], ["B", "Clay"], ["C", "Sky"]];
const list = "list the books", exclude = "exclude shelf B in every later format", countOnly = "give me only the count";
const recount = "Apply the shelf filter before counting.";
export const demo = new EventEmitter();

export default defineSuperAgent({
  name: "catalog-reader",
  source: {
    kind: "catalog", instanceId: "books", principalId: "reader", selfActorId: "assistant", revision: "v1",
    start(receive) {
      // Only the local demo's parent can submit messages on this pipe.
      process.on("message", async (/** @type {Omit<import("axon/sdk").AgentMessage, "principal">} */ message) => {
        const result = await receive({ ...message, principal: { actorId: "reader", verified: true } });
        process.send?.({ id: message.id, result });
      });
    },
  },
  readPolicy(q) {
    const allowed = q.principalId === "reader" && q.sourceInstanceId === "books";
    return {
      revision: "p1", sourceEnabled: true, principalAuthorized: allowed, allowedScopes: ["books"],
      workBinding: q.taskId && allowed ? { taskId: q.taskId, localWorkKey: q.localWorkKey,
        ownedByPrincipal: true, status: "open", mandateScope: "books", mandatePolicyRevision: "p1" } : null,
    };
  },
  plannerTimeoutMs: 2000,
  async planner(job, { signal }) {
    await setImmediate(undefined, { signal });
    demo.emit("plan", job);
    const steps = [];
    if (job.request === "list shelf A") steps.push("only shelf A");
    if (job.history.some(h => h.input === exclude)) steps.push("exclude shelf B");
    const count = job.input === countOnly;
    return { goal: count ? "Count books" : "List books", steps: [...steps, count ? "count" : "list titles"] };
  },
  async execute(job, { signal, attemptId }) {
    if (job.scope !== "books") throw Error("Unexpected scope");
    demo.emit("execute", { job, signal, attemptId });
    // Simulate slow reads that finish even after cancellation.
    if (job.request === list && !job.reworkInstructions) await once(demo, "release");
    const rows = books.filter(([shelf]) => (!job.steps.includes("only shelf A") || shelf === "A") &&
      (!job.steps.includes("exclude shelf B") || shelf !== "B"));
    if (job.goal === "List books") {
      const titles = rows.map(([, title]) => title).join(", ");
      if (signal.aborted) demo.emit("late", titles);
      return titles;
    }
    // Deliberate defect on the first count. It uses the unfiltered catalog.
    return String(job.reworkInstructions === recount ? rows.length : books.length);
  },
  preflight(job, text) {
    process.send?.({ stage: "preflight", job, text });
    return job.input === countOnly ? /^\d+$/.test(text) : text.trim().length > 0;
  },
  verify(job, text) {
    process.send?.({ stage: "verify", job, text });
    // Reconstruct the answer from the accepted words and the Router's own catalog.
    const shelfA = job.request === "list shelf A";
    const words = shelfA ? [job.request] : [list, exclude, countOnly].slice(0, job.inputVersion);
    if (job.scope !== "books" || job.request !== words[0] || job.input !== words.at(-1) ||
        job.inputVersion !== words.length || !isDeepStrictEqual(job.history,
          words.map((input, i) => ({ input, inputVersion: i + 1 })))) return false;
    if (job.input === countOnly && (job.goal !== "Count books" ||
        !isDeepStrictEqual(job.steps, ["exclude shelf B", "count"]))) return false;
    const titles = [];
    for (const [shelf, title] of books) {
      if ((shelfA && shelf !== "A") || (words.includes(exclude) && shelf === "B")) continue;
      titles.push(title);
    }
    return text === (job.input === countOnly ? String(titles.length) : titles.join(", "));
  },
  followUpRejected({ inputVersion, remaining }) {
    if (inputVersion !== 3) return null;
    return remaining ? { action: "rework", instructions: recount } :
      { action: "review", summary: "Count still unverified.", prompt: "Check the shelf exclusions or stop." };
  },
  authorize: target => target.principalId === "reader" && ["desk", "shelf"].includes(target.conversationRef),
  deliver(reply) {
    if (!process.send) return "unknown";
    return new Promise(resolve => process.send?.({ reply }, error => resolve(error ? "unknown" : "sent")));
  },
});
