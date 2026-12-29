import { defineSuperAgentHost, privateAgentDelivery } from "axon/sdk";

const reader = process.env.DESK_READER;
if (!reader || process.env.DESK_INSTANCE) throw Error("Expected private desk transport");
const scopes = new Set(["catalog", "archive", "courier"]);
let busy = true;

/** @param {{principalId:string, conversationRef?:string}} target */
const member = target => target.principalId === reader && target.conversationRef === "desk";

/** @typedef {Omit<import("axon/sdk").AgentMessage, "principal"|"conversationRef">} Input */
/** @typedef {{message:Input}|{guest?:boolean, ref?:string}|{revoke:string}|{busy:boolean}} Command */
export default defineSuperAgentHost({
  name: "library", execution: { revision: "v1", continuation: "c1" }, ownership: "router", memory: {}, overview: true,
  source: {
    kind: "library", instanceId: "desk", revision: "v1", selfActorId: "assistant", principalId: reader,
    start(receive, inbox) {
      if (!inbox?.overview || !inbox.detail) throw Error("Private overview required");
      const { overview, detail } = inbox;
      // Private IPC supplies the authenticated identity. Detail uses only the opaque reference.
      process.on("message", async (/** @type {Command} */ command) => {
        if ("revoke" in command) { scopes.delete(command.revoke); return; }
        if ("busy" in command) { busy = command.busy; return; }
        const actorId = "guest" in command && command.guest ? "guest" : reader;
        const identity = { principal: { actorId, verified: true }, conversationRef: "desk" };
        const result = "message" in command ? { receipt: await receive({ ...command.message, ...identity }) }
          : command.ref ? { detail: await detail({ ...identity, ref: command.ref }) }
          : { page: await overview(identity) };
        process.send?.({ event: "response", ...result });
      });
    },
  },
  readPolicy: q => ({ revision: "policy1", sourceEnabled: true, principalAuthorized: member(q), allowedScopes: [...scopes] }),
  ...privateAgentDelivery({
    ttlMs: 600000, isMember: member,
    conversation: {
      name: "desk", replies: { help: "Ask about your library work." }, questions: {},
      propose({ text }) {
        process.send?.({ event: "proposal", text });
        if (text === "What needs me?") return { kind: "overview" };
        const scope = text === "Courier pickup" ? "courier" : text === "Staff archive" ? "archive" : "catalog";
        if (scope === "catalog" && !["Find a book", "Check locker", "Library hours", "Review returns", "Scan shelves"].includes(text))
          return { kind: "reply", key: "help" };
        return { kind: "delegate", scope, summary: text };
      },
    },
    attention: { windowMs: 0, maxChars: 450, decide: () => busy ? "hold" : "interrupt" },
    deliver(reply) {
      if (!member(reply)) return "not_sent";
      const event = "items" in reply ? "digest" : reply.kind;
      const text = "text" in reply ? reply.text : "kind" in reply && reply.kind === "needs_input" ? reply.prompt : reply.summary;
      return new Promise(resolve => process.send?.({ event, text, id: reply.deliveryId },
        error => resolve(error ? "unknown" : "sent")));
    },
  }),
  plan: ({ text }) => ({ goal: text, steps: ["Read the authorized source"] }),
  progress: {
    revision: "p1", dataVersion: () => "shelves-v1",
    isFenced: () => false, // No trusted process-exit attestation in this deployment.
    validate(job, { units, state }) {
      return job.scope === "catalog" && job.inputVersion === 1 && job.goal === job.request &&
        ["Review returns", "Scan shelves"].includes(job.request) &&
        state === ["Rivers", "Sky"].slice(0, units).join(", ") && units <= 2;
    },
  },
  verify({ request, input, scope }, text) {
    process.send?.({ event: "verify", text: request });
    if (scope !== "catalog") return false;
    if (request === "Find a book") return (input === "A" && text === "Rivers") || (input === "B" && text === "Sky");
    if (request === "Check locker") return text === "Locker 8";
    if (request === "Library hours") return text === "Open 9–5";
    return request === "Scan shelves" && text === "Rivers, Sky";
  },
});
