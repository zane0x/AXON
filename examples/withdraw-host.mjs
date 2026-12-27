import { defineSuperAgentHost } from "axon/sdk";

const reader = process.env.TITLE_READER;
if (!reader || process.env.TITLE_WORKER) throw Error("Router-only title module");
const counts = new Map([["Shelf A", 2], ["Shelf B", 3], ["Shelf C", 1]]);

// The separate lifecycle checks use three more synthetic requests.
const checks = process.env.TITLE_CHECKS === "yes";
if (checks) for (const name of ["Planning", "Running", "Held"]) counts.set(name, 2);

/** @param {{ principalId: string, conversationRef?: string }} target */
const member = target => target.principalId === reader && target.conversationRef === "desk";

/** @param {import("axon/sdk").AgentConversationReply | import("axon/sdk").ReturnReply} reply
 * @returns {Promise<import("axon/sdk").ReturnReceipt>} */
async function deliver(reply) {
  if (!process.send) return "unknown";
  const { kind, deliveryId, conversationRef } = reply;
  const text = "text" in reply ? reply.text : reply.kind === "needs_input" ? reply.prompt :
    reply.kind === "result_ready" ? reply.conclusion : reply.review.prompt;
  // Display confirmation buttons in a thread on this exact delivered question.
  const questionDeliveryId = "questionDeliveryId" in reply ? reply.questionDeliveryId : undefined;
  return new Promise(resolve => process.send?.({ reply: { kind, deliveryId, conversationRef, text, questionDeliveryId } },
    error => resolve(error ? "unknown" : "sent")));
}

/** @template T @typedef {T extends object ? Omit<T, "principal"> : never} Unsigned */
/** @typedef {Unsigned<import("axon/sdk").AgentMessage | import("axon/sdk").AgentAction>} Input */
export default defineSuperAgentHost({
  name: "reports", execution: { revision: "v1", continuation: "c1" },
  ownership: "router", memory: { maxBytes: 4096 },
  source: {
    kind: "library", instanceId: "reports", revision: "v1", principalId: reader, selfActorId: "assistant",
    start(receive, inbox) {
      if (!inbox) throw Error("Durable intake required");
      // This private IPC pipe represents an authenticated reader. Only button
      // events carry action kinds. Never derive those from the message text.
      process.on("message", async (/** @type {{message: Input, lookup: boolean}} */ { message, lookup }) => {
        const input = { ...message, principal: { actorId: reader, verified: true } };
        const { disposition, withdrawal, deliveryId } = await (lookup ? inbox.lookup(input) : receive(input));
        process.send?.({ id: input.id, disposition, withdrawal, deliveryId });
      });
    },
  },
  durableIntake: { ttlMs: 600000, isMember: member },
  readPolicy(target) {
    const allowed = member(target);
    return { revision: "p1", sourceEnabled: true, principalAuthorized: allowed, allowedScopes: allowed ? ["shelves"] : [] };
  },
  // Any string could be a report title. Ask the reader each time.
  withdrawal: { classifyReply: () => "confirm" },
  conversation: {
    name: "librarian", authorize: member, deliver,
    replies: { help: "Choose a shelf or check progress." }, questions: {},
    propose({ text, selectionCount }) {
      if (selectionCount) return { kind: "progress", position: Number(text) };
      if (text === "Progress?") return { kind: "progress" };
      if (counts.has(text)) return { kind: "delegate", scope: "shelves", summary: text };
      return { kind: "reply", key: "help" };
    },
  },
  attention: checks ? {
    windowMs: 0, maxChars: 128,
    decide() { process.send?.({ stage: "held" }); return "hold"; },
    deliver() { process.send?.({ stage: "unexpected digest" }); return "sent"; },
  } : undefined,
  async verify(job, text) {
    if (checks) {
      process.send?.({ stage: "verify", shelf: job.request });
      return job.request === "Held" && text === String(counts.get(job.request)) &&
        (await job.memory?.recall(1))?.input === job.request;
    }
    if (!job.memory || job.inputVersion !== 2) return false;
    const request = await job.memory.recall(1), title = await job.memory.recall(2);
    const count = counts.get(request.input);
    return request.kind === "request" && count !== undefined && title.kind === "answer" &&
      text === title.input + " — " + count + (count === 1 ? " book" : " books");
  },
  authorize: member, deliver,
});
