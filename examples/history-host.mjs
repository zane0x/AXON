import { defineSuperAgentHost, privateAgentDelivery } from "axon/sdk";

const reader = process.env.DESK_READER;
if (!reader) throw Error("Expected a private reader");
let revoked = false;
/** @param {{principalId:string, conversationRef?:string}} target */
const member = target => target.principalId === reader && !!target.conversationRef &&
  ["desk", "annex", "empty"].includes(target.conversationRef) && !(revoked && target.conversationRef === "desk");

/** @typedef {Omit<import("axon/sdk").AgentMessage, "principal" | "conversationRef">} Input */
/** @typedef {{room:string, guest?:boolean, ref?:string, revoke?:boolean, message?:Input, lookup?:boolean}} Command */
export default defineSuperAgentHost({
  name: "hours", execution: { revision: "v1", continuation: "hours1" },
  ownership: "router", overview: true, memory: {},
  source: {
    kind: "hours", instanceId: "counter", revision: "s1", principalId: reader, selfActorId: "assistant",
    start(receive, inbox) {
      if (!inbox?.overview || !inbox.detail) throw Error("Private overview required");
      const { overview, detail, lookup, report, observe } = inbox;
      // Only the private test transport supplies identities, original events and read handles.
      process.on("message", async (/** @type {Command} */ command) => {
        if (command.revoke) revoked = true;
        const principal = { actorId: command.guest ? "guest" : reader, verified: true };
        const identity = { principal, conversationRef: command.room };
        if (command.message) {
          const original = { ...command.message, ...identity };
          const { taskId, disposition, stage } = await (command.lookup ? lookup : receive)(original);
          const result = command.lookup && taskId ? await report({ ...identity, taskId }) : undefined;
          process.send?.({ event: "response", disposition, stage, status: observe(original)?.task.status,
            admitted: !!taskId, delivery: result?.state });
        } else if (command.ref) {
          process.send?.({ event: "response", detail: await detail({ ...identity, ref: command.ref }) });
        } else {
          process.send?.({ event: "response", page: await overview(identity) });
        }
      });
    },
  },
  readPolicy: q => ({ revision: "p1", sourceEnabled: true, principalAuthorized: member(q), allowedScopes: ["hours"] }),
  ...privateAgentDelivery({
    ttlMs: 600_000, isMember: member,
    conversation: {
      name: "desk", questions: {}, replies: {},
      propose({ text }) {
        process.send?.({ event: "intake" });
        return { kind: "delegate", scope: "hours", summary: text };
      },
    },
    attention: { windowMs: 0, maxChars: 450, decide: () => "interrupt" },
    deliver(reply) {
      if (!member(reply)) return "not_sent";
      const event = "items" in reply ? "digest" : reply.kind;
      return new Promise(resolve => process.send?.({ event }, error => resolve(error ? "unknown" : "sent")));
    },
  }),
  plan({ text }) {
    process.send?.({ event: "plan" });
    return { goal: text, steps: ["Check opening times"] };
  },
  verify({ request }, candidate) {
    process.send?.({ event: "verify" });
    return (request === "Library hours" && candidate === "Open at 9") ||
      (request === "Annex hours" && candidate === "Open at 8");
  },
});
