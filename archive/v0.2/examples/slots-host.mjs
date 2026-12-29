import { defineSuperAgentHost } from "axon/sdk";

const reader = process.env.LIBRARY_READER;
if (!reader || process.env.LIBRARY_WORKER) throw Error("Router-only library module");
const counts = new Map([["Shelf A", 2], ["Shelf B", 1], ["Shelf C", 3], ["Shelf D", 2],
  ["Shelf E", 3], ["Shelf F", 2], ["Shelf G", 1], ["Shelf H", 2]]);

/** @param {{principalId: string, conversationRef?: string}} target */
const member = target => target.principalId === reader && target.conversationRef === "desk";

/** @param {import("axon/sdk").AgentConversationReply | import("axon/sdk").ReturnReply} reply
 * @returns {Promise<import("axon/sdk").ReturnReceipt>} */
async function deliver(reply) {
  if (!process.send) return "unknown";
  const value = "text" in reply ? reply.text : reply.kind === "needs_input" ? reply.prompt :
    reply.kind === "result_ready" ? reply.conclusion : reply.review.prompt;
  return new Promise(resolve => process.send?.({ event: reply.kind, value, deliveryId: reply.deliveryId },
    error => resolve(error ? "unknown" : "sent")));
}

/** @typedef {Pick<import("axon/sdk").AgentMessage, "id" | "occurredAt" | "text" | "inReplyTo">} Input */
export default defineSuperAgentHost({
  name: "library", execution: { revision: "v1", continuation: "c1" }, ownership: "router",
  source: {
    kind: "library", instanceId: "desk", revision: "v1", principalId: reader, selfActorId: "assistant",
    start(receive) {
      // The private IPC source authenticates one reader and supplies quoted delivery references.
      process.on("message", async (/** @type {Input} */ message) => {
        const { disposition } = await receive({ ...message, kind: "request", conversationRef: "desk",
          principal: { actorId: reader, verified: true } });
        process.send?.({ event: "receipt", id: message.id, value: disposition });
      });
    },
  },
  durableIntake: { ttlMs: 600000, isMember: member },
  readPolicy: target => ({ revision: "p1", sourceEnabled: true, principalAuthorized: member(target), allowedScopes: ["library"] }),
  conversation: {
    name: "librarian", authorize: member, deliver,
    replies: { help: "Choose a shelf or ask for hours." }, questions: {},
    propose({ text, selectionCount }) {
      if (selectionCount) return { kind: "progress", position: Number(text) };
      if (text === "Progress?") return { kind: "progress" };
      if (counts.has(text) || text === "Hours?") return { kind: "delegate", scope: "library", summary: text };
      return { kind: "reply", key: "help" };
    },
  },
  verify({ request, input, inputVersion }, text) {
    process.send?.({ event: "verify", value: request });
    if (request === "Hours?") return inputVersion === 1 && text === "Open 9–5";
    return inputVersion === 2 && counts.has(request) && text === request + " — " + input + " (" + counts.get(request) + ")";
  },
  authorize: member, deliver,
});
