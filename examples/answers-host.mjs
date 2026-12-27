import { EventEmitter, once } from "node:events";
import { defineSuperAgentHost, privateAgentDelivery } from "axon/sdk";

const reader = process.env.HOURS_READER;
if (!reader) throw Error("Expected private transport");
// run-quoted.mjs supplies a synthetic transport with a real delivery barrier.
const deferred = process.env.HOURS_DEFER === "yes";
const acknowledgements = new EventEmitter();
const restricted = process.env.HOURS_RESTRICT === "yes";
/** @param {{principalId: string, conversationRef?: string}} target */
const member = target => target.principalId === reader && !!target.conversationRef &&
  !(restricted && target.conversationRef === "revoked");

/** @typedef {Omit<import("axon/sdk").AgentMessage, "principal" | "conversationRef">} Message */
/** @typedef {{room:string, message?:Message, lookup?:boolean, withdraw?:string,
 * deliveryId?:string, outcome?:"sent" | "unknown"}} Command */
export default defineSuperAgentHost({
  name: "hours", execution: { revision: "v1", continuation: "day" },
  ownership: "router", memory: {}, overview: true,
  source: {
    kind: "hours", instanceId: "desk", principalId: reader, selfActorId: "assistant", revision: "s1",
    start(receive, inbox) {
      if (!inbox?.overview || !inbox.detail) throw Error("Private overview required");
      const { lookup, overview, detail } = inbox;
      // IPC supplies the authenticated reader, room and quoted delivery ID.
      process.on("message", async (/** @type {Command} */ command) => {
        if (deferred && command.deliveryId) {
          acknowledgements.emit(command.deliveryId, command.outcome);
          return;
        }
        const identity = { principal: { actorId: reader, verified: true }, conversationRef: command.room };
        if (command.message) {
          const receipt = await (command.lookup ? lookup : receive)({ ...command.message, ...identity });
          process.send?.({ event: "response", receipt });
        } else if (command.withdraw) {
          const receipt = await receive({ ...identity, kind: "withdraw", replyTo: command.withdraw,
            id: "withdraw-" + command.withdraw, occurredAt: new Date().toISOString() });
          process.send?.({ event: "response", receipt });
        } else {
          const page = await overview(identity);
          const item = page.state === "ready" && page.items[0];
          process.send?.({ event: "response", detail: item ? await detail({ ...identity, ref: item.ref }) : undefined });
        }
      });
    },
  },
  readPolicy: q => ({ revision: "p1", sourceEnabled: true, principalAuthorized: member(q), allowedScopes: ["hours"] }),
  recoverAnswers: {
    accepts: (text, prompt) => prompt === "Saturday or Sunday?" && ["Saturday", "Sunday"].includes(text),
  },
  withdrawal: { classifyReply: text => ["Saturday", "Sunday"].includes(text) ? "answer" : "confirm" },
  ...privateAgentDelivery({
    ttlMs: restricted ? 900_000 : 3_600_000, isMember: member,
    conversation: {
      name: "desk", questions: {}, replies: { hello: "Hello from the library!" },
      propose({ text }) {
        process.send?.({ event: "proposal", text });
        return text === "Hello" ? { kind: "reply", key: "hello" } : { kind: "delegate", scope: "hours", summary: text };
      },
    },
    attention: { windowMs: 0, maxChars: 450, decide: () => "interrupt" },
    deliver(reply) {
      if (!member(reply)) return "not_sent";
      if (deferred && "kind" in reply && reply.kind === "needs_input") {
        const { deliveryId, conversationRef, attemptId, inputVersion, prompt } = reply;
        const acknowledgement = once(acknowledgements, deliveryId);
        process.send?.({ event: "needs_input", id: deliveryId, room: conversationRef, text: prompt, attemptId, inputVersion });
        return acknowledgement.then(([outcome]) => outcome === "sent" ? "sent" : "unknown");
      }
      const event = "items" in reply ? "digest" : reply.kind;
      const text = "text" in reply ? reply.text : "prompt" in reply ? reply.prompt : reply.summary;
      return new Promise(resolve => process.send?.({ event, room: reply.conversationRef, id: reply.deliveryId, text },
        error => resolve(error ? "unknown" : "sent")));
    },
  }),
  // Only the transport knows which delivery it displayed before the crash.
  receipt: deferred && process.env.HOURS_SENT ? target => {
    process.send?.({ event: "probe", id: target.deliveryId, room: target.conversationRef });
    return target.kind === "needs_input" && target.deliveryId === process.env.HOURS_SENT ? "sent" : "unknown";
  } : undefined,
  plan: ({ text }) => ({ goal: text, steps: ["Check the requested weekend day"] }),
  verify(job, report) {
    process.send?.({ event: "verify", text: job.request });
    return job.inputVersion === 2 && ((job.input === "Saturday" && report === "Open 9–5") ||
      (job.input === "Sunday" && report === "Open 10–4"));
  },
});
