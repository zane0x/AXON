import { defineSuperAgentHost } from "axon/sdk";

const reader = process.env.CATALOG_READER;
if (!reader || process.env.CATALOG_SCOPE) throw Error("Router-only catalog module");

// Local grants and independent reference data. AXON owns all task associations.
const grants = new Map([["desk", "east"], ["shelf", "west"]]);
if (process.env.REVOKE_WEST === "yes") grants.delete("shelf");
const reference = new Map([["east", ["Rivers", "Sky"]], ["west", ["Clay", "Stone", "Pearl"]]]);

/** @param {{ principalId: string, conversationRef: string }} target */
const member = target => target.principalId === reader && grants.has(target.conversationRef);

/** @param {import("axon/sdk").AgentConversationReply | import("axon/sdk").ReturnReply} reply
 * @returns {Promise<import("axon/sdk").ReturnReceipt>} */
async function deliver(reply) {
  if (!process.send) return "unknown";
  const { kind, conversationRef, deliveryId } = reply;
  const text = "text" in reply ? reply.text : reply.kind === "needs_input" ? reply.prompt :
    reply.kind === "result_ready" ? reply.conclusion : reply.review.prompt;
  return new Promise(resolve => process.send?.({ reply: { kind, conversationRef, deliveryId, text } },
    error => resolve(error ? "unknown" : "sent")));
}

/** @typedef {Omit<import("axon/sdk").AgentMessage, "principal">} Input */
export default defineSuperAgentHost({
  name: "catalog", execution: { revision: "v1", continuation: "c1" },
  ownership: "router", memory: { maxBytes: 4096 },
  source: {
    kind: "library", instanceId: "books", revision: "v1", principalId: reader, selfActorId: "assistant",
    start(receive) {
      // Only the authenticated parent can submit messages over this IPC pipe.
      process.on("message", async (/** @type {Input} */ message) => {
        const { disposition } = await receive({ ...message, principal: { actorId: reader, verified: true } });
        process.send?.({ id: message.id, disposition });
      });
    },
  },
  durableIntake: { ttlMs: 600000, isMember: member },
  readPolicy({ principalId, conversationRef }) {
    const scope = conversationRef && grants.get(conversationRef);
    return { revision: "p1", sourceEnabled: true, principalAuthorized: principalId === reader && !!scope,
      allowedScopes: scope ? [scope] : [] };
  },
  conversation: {
    name: "librarian", authorize: member, deliver,
    replies: { help: "Ask for a book or check progress." }, questions: {},
    propose({ text, permittedScopes }) {
      if (text === "Progress?") return { kind: "progress" };
      if (text === "Find a book" && permittedScopes.length === 1) {
        return { kind: "delegate", scope: permittedScopes[0], summary: "Find a book" };
      }
      return { kind: "reply", key: "help" };
    },
  },
  async verify(job, text) {
    if (!job.memory || job.inputVersion !== 2) return false;
    const request = await job.memory.recall(1), answer = await job.memory.recall(2);
    return request.kind === "request" && request.input === "Find a book" && answer.kind === "answer" &&
      answer.input === job.input && /^[1-9]\d*$/.test(answer.input) &&
      text === reference.get(job.scope)?.[Number(answer.input) - 1];
  },
  authorize: member, deliver,
});
