import { EventEmitter } from "node:events";
import { defineSuperAgent } from "axon/sdk";

const principal = { actorId: "reader", verified: true };
const rooms = new Set(["A", "B"]);
const books = [["Nature", "East", "Rivers"], ["Art", "East", "Clay"],
  ["Nature", "East", "Sky"], ["Nature", "West", "Lakes"]];
export const demo = new EventEmitter();

/** @param {{ principalId: string, conversationRef: string }} target */
const member = target => target.principalId === principal.actorId && rooms.has(target.conversationRef);

// The transport loses one acknowledgement. Its parent retains the delivery ID.
/** @param {{ kind: string }} reply @returns {Promise<import("axon/sdk").ReturnReceipt>} */
async function deliver(reply) {
  if (!process.send) return "unknown";
  return new Promise(resolve => process.send?.({ reply }, error =>
    resolve(error || reply.kind === "clarify" ? "unknown" : "sent")));
}
/** @param {{ deliveryId: string }} target @returns {import("axon/sdk").ReturnReceipt} */
function receipt({ deliveryId }) {
  process.send?.({ probe: deliveryId });
  return deliveryId === process.env.CATALOG_RECEIPT ? "sent" : "unknown";
}

/** @typedef {Omit<import("axon/sdk").AgentMessage, "principal">} Input */
/** @typedef {{seq:number} & ({op:"submit"|"lookup", message:Input} |
 * {op:"report", taskId:string} | {op:"revoke"})} Command */

export default defineSuperAgent({
  name: "library",
  source: {
    kind: "library", instanceId: "catalog", selfActorId: "assistant", principalId: principal.actorId, revision: "v1",
    start(receive, inbox) {
      if (!inbox) throw Error("Durable inbox required");
      // This private IPC pipe has one authenticated sender. Every turn uses receive.
      process.on("message", async (/** @type {Command} */ command) => {
        let result;
        switch (command.op) {
          case "submit": result = await receive({ ...command.message, principal }); break;
          case "lookup": result = await inbox.lookup({ ...command.message, principal }); break;
          case "report": result = await inbox.report({ principal, conversationRef: "A", taskId: command.taskId }); break;
          case "revoke": rooms.delete("A"); break;
        }
        process.send?.({ seq: command.seq, result });
      });
    },
  },
  durableIntake: { ttlMs: 600000, isMember: member },
  readPolicy(q) {
    const allowed = q.principalId === principal.actorId && q.sourceInstanceId === "catalog";
    return { revision: "p1", sourceEnabled: true, principalAuthorized: allowed, allowedScopes: ["books"],
      workBinding: q.taskId && allowed ? { taskId: q.taskId, localWorkKey: q.localWorkKey,
        ownedByPrincipal: true, status: "open", mandateScope: "books", mandatePolicyRevision: "p1" } : null };
  },
  conversation: {
    name: "reader", authorize: member, deliver, receipt,
    replies: { hello: "Hello! I can list or count library books." },
    questions: { topic: "Which topic?" },
    propose(view, signal) {
      signal.throwIfAborted();
      process.send?.({ view });
      if (view.selectionCount) return { kind: "progress", position: Number(view.text) };
      if (view.text === "What is blocked?") return { kind: "progress" };
      if (view.text === "Find books") return { kind: "clarify", key: "topic" };
      if (view.clarification?.request === "Find books" && view.text === "Nature") {
        return { kind: "delegate", scope: "books", summary: "Nature books" };
      }
      if (view.text === "Count books") return { kind: "delegate", scope: "books", summary: "Count books" };
      return { kind: "reply", key: "hello" };
    },
  },
  plan: ({ summary }) => ({ goal: summary, steps: ["Ask which shelf", "Search the catalog"] }),
  async execute(job, { ask }) {
    if (job.scope !== "books") throw Error("Catalog access required");
    demo.emit("start", job);
    const count = job.request === "Count books";
    const topic = job.clarification?.answer;
    const shelf = await ask(count ? "Which shelf should I count?" : "Which shelf for nature books?");
    const rows = books.filter(([subject, location]) => location === shelf && (count || subject === topic));
    return count ? String(rows.length) : rows.map(([, , title]) => title).join(", ");
  },
  verify(job, text) {
    if (job.scope !== "books" || job.inputVersion !== 2) return false;
    const shelf = books.filter(row => row[1] === job.input);
    if (job.request === "Count books") return text === String(shelf.length);
    return job.clarification?.request === "Find books" && job.clarification.answer === "Nature" &&
      text === shelf.filter(row => row[0] === "Nature").map(row => row[2]).join(", ");
  },
  authorize: member, deliver, receipt,
});
