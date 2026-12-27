// Loopback only. A real adapter authenticates each sender and the quoted button.
import { selectDigestItem } from "axon/sdk";
import { domainFor } from "./assistant-domains.mjs";

const { name, revision } = domainFor(process.env.ASSISTANT_DOMAIN);
const reader = process.env.ASSISTANT_READER;
if (!reader || !process.send) throw Error("Missing private transport");
const desk = "desk";
let active = true, busy = true;

/** @type {import("axon/sdk").AgentDurableIntake["isMember"]} */
export const isMember = t => active && t.principalId === reader && t.conversationRef === desk;
/** @type {import("axon/sdk").SuperAgentHostOptions["readPolicy"]} */
export const readPolicy = q => ({ revision: "access-v1", sourceEnabled: active, allowedScopes: [name],
  principalAuthorized: q.principalId === reader && q.sourceInstanceId === name && q.conversationRef === desk });
/** @type {import("axon/sdk").AgentAttention["decide"]} */
export const decide = () => busy ? "hold" : "interrupt";

/** @type {import("axon/sdk").AgentPrivateDelivery["deliver"]} */
export function deliver(reply) {
  if (!isMember(reply)) return "not_sent";
  const payload = "items" in reply
    ? { event: "digest", text: reply.summary, buttons: reply.items.map(item => selectDigestItem(reply, item)) }
    : { event: reply.kind, id: reply.deliveryId, text: "text" in reply ? reply.text :
        reply.kind === "needs_input" ? reply.prompt : reply.summary };
  return new Promise(resolve => process.send?.(payload, error => resolve(error ? "unknown" : "sent")));
}

/** @template T @typedef {T extends object ? Omit<T, "principal" | "conversationRef"> : never} Local */
/** @typedef {Local<import("axon/sdk").AgentMessage | import("axon/sdk").AgentAction>} Input */
/** @typedef {{active:boolean} | {busy:boolean} | {report:string} | {overview:true} |
 * {message:Input, lookup?:boolean, guest?:boolean}} Command */
/** @type {import("axon/sdk").AgentSource} */
export const source = {
  kind: "desk", instanceId: name, revision, selfActorId: "assistant", principalId: reader,
  start(receive, inbox) {
    if (!inbox) throw Error("Private inbox required");
    process.on("message", async (/** @type {Command} */ command) => {
      if ("active" in command) { active = command.active; return; }
      if ("busy" in command) { busy = command.busy; return; }
      const actorId = "guest" in command && command.guest ? "guest" : reader;
      const identity = { principal: { actorId, verified: true }, conversationRef: desk };
      if ("overview" in command) {
        process.send?.({ event: "overview", view: await inbox.overview?.(identity) });
        return;
      }
      if ("report" in command) {
        const report = await inbox.report({ ...identity, taskId: command.report });
        process.send?.({ event: "report", report });
        return;
      }
      const message = { ...command.message, ...identity };
      const receipt = await (command.lookup ? inbox.lookup(message) : receive(message));
      process.send?.({ event: "receipt", receipt });
    });
  },
};
