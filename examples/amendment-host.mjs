// The driver is a synthetic private transport. A real adapter must authenticate
// the click and bind its label and delivery ID to a button it actually showed.
import { defineSuperAgentHost } from "axon/sdk";

const identity = { principal: { actorId: "reader", verified: true }, conversationRef: "desk" };
/** @param {{principalId: string, conversationRef?: string}} target */
const member = target => target.principalId === "reader" && target.conversationRef === "desk";

/** @typedef {{id:string, occurredAt:string} & (
 * {kind:"request", text:string} |
 * {kind:"amend", confirmed:true, inReplyTo:string, label:string}
 * )} Input */
/** @typedef {{input:Input, lookup?:boolean}} Command */
export default defineSuperAgentHost({
  name: "catalog", ownership: "router", execution: { revision: "v1" }, overview: true, memory: {},
  source: {
    kind: "library", instanceId: "desk", revision: "s1", principalId: "reader", selfActorId: "assistant",
    start(receive, inbox) {
      if (!inbox) throw Error("Durable inbox required");
      process.on("message", async (/** @type {Command} */ { input, lookup }) => {
        const action = { ...input, ...identity };
        const receipt = await (lookup ? inbox.lookup(action) : receive(action));
        process.send?.({ event: "response", receipt });
      });
    },
  },
  durableIntake: { ttlMs: 600_000, isMember: member },
  readPolicy: q => ({ revision: "p1", sourceEnabled: true, principalAuthorized: member(q), allowedScopes: ["library"] }),
  conversation: {
    name: "books", replies: {}, questions: {},
    // The fixture marks the user's edit request by its transport ID.
    amendmentIntent: m => m.id === "edit" ? "amend" : "ordinary",
    propose: () => ({ kind: "delegate", scope: "library", summary: "Books" }),
    authorize: member,
    deliver(reply) {
      const { deliveryId, text, amendmentChoices } = reply;
      if (!member(reply) || !amendmentChoices) return "not_sent";
      process.send?.({ event: "menu", deliveryId, text, amendmentChoices });
      return "sent";
    },
  },
  authorize: member,
  verify: (job, result) => result === "Read " + job.input,
  deliver(reply) {
    if (!member(reply)) return "not_sent";
    process.send?.({ event: reply.kind, taskId: reply.taskId, inputVersion: reply.inputVersion });
    return "sent";
  },
});
