import { defineSuperAgentHost } from "axon/sdk";
import { matches, progress, request, scope } from "./progress-catalog.mjs";

const reference = process.env.CATALOG_REFERENCE;
if (!reference || process.env.WORKER_INSTANCE) throw Error("Router-only catalog module");
// Only the supervising parent can attest to an actual process exit.
const exited = new Set(process.env.FENCED_INSTANCES?.split(",").filter(Boolean));

/** @param {{principalId: string, conversationRef?: string}} target */
const member = target => target.principalId === "reader" && target.conversationRef === "desk";

/** @param {import("axon/sdk").AgentConversationReply | import("axon/sdk").ReturnReply} reply
 * @returns {Promise<import("axon/sdk").ReturnReceipt>} */
async function deliver(reply) {
  if (!process.send) return "unknown";
  const result = reply.kind === "result_ready" ? reply.conclusion : undefined;
  return new Promise(resolve => process.send?.({ event: "delivery", kind: reply.kind, result },
    error => resolve(error ? "unknown" : "sent")));
}

/** @typedef {{id: string, kind: "request", text: string} | {id: string, kind: "withdraw", replyTo: string}} Input */
export default defineSuperAgentHost({
  name: "catalog", execution: { revision: "v1" }, ownership: "router",
  progress: { ...progress, isFenced: instance => exited.has(instance) },
  source: {
    kind: "library", instanceId: "books", revision: "v1", principalId: "reader", selfActorId: "assistant",
    start(receive) {
      // A private authenticated IPC source. Nothing is submitted automatically on restart.
      process.on("message", async (/** @type {Input} */ input) => {
        const { disposition } = await receive({ ...input, principal: { actorId: "reader", verified: true },
          conversationRef: "desk", occurredAt: new Date().toISOString() });
        process.send?.({ event: "receipt", id: input.id, disposition });
      });
    },
  },
  durableIntake: { ttlMs: 600000, isMember: member },
  readPolicy(target) {
    return { revision: "p1", sourceEnabled: true, principalAuthorized: member(target), allowedScopes: [scope] };
  },
  withdrawal: { classifyReply: () => "confirm" },
  conversation: {
    name: "librarian", authorize: member, deliver,
    replies: { help: "Ask for the catalog." }, questions: {},
    propose: ({ text }) => text === request ? { kind: "delegate", scope, summary: request } : { kind: "reply", key: "help" },
  },
  verify(job, text) {
    process.send?.({ event: "verify", taskId: job.taskId });
    return matches(job) && text === reference;
  },
  authorize: member, deliver,
});
