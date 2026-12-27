import { defineSuperAgentHost, privateAgentDelivery } from "axon/sdk";
import { matches, progress, request, scope } from "./progress-catalog.mjs";

const reference = process.env.CATALOG_REFERENCE;
if (!reference || process.env.WORKER_INSTANCE) throw Error("Expected the private catalog host");
let exited = process.env.EXITED_INSTANCE, busy = true;
const identity = { principal: { actorId: "reader", verified: true }, conversationRef: "desk" };
/** @param {{principalId:string, conversationRef?:string}} target */
const member = target => target.principalId === "reader" && target.conversationRef === "desk";

/** @typedef {{id:string, text:string}} Input */
/** @typedef {{message:Input}|{ref:string}|{overview:true}|{busy:boolean}|
 * {exited:string}|{signal:{id:string, ownerId:string, instanceId:string}}} Command */
export default defineSuperAgentHost({
  name: "catalog", execution: { revision: "v1" }, ownership: "router", overview: true,
  progress: {
    ...progress, recheck: true,
    isFenced(ownerId) {
      const fenced = ownerId === exited;
      process.send?.({ event: "check", ownerId, fenced });
      return fenced;
    },
  },
  source: {
    kind: "library", instanceId: "books", revision: "v1", principalId: "reader", selfActorId: "assistant",
    start(receive, inbox) {
      if (!inbox?.overview || !inbox.detail || !inbox.recheckProgress) throw Error("Missing private host controls");
      const { overview, detail, recheckProgress } = inbox;
      // Only our supervising parent has this IPC channel. Reader text enters through receive alone.
      process.on("message", async (/** @type {Command} */ command) => {
        if ("exited" in command) { exited = command.exited; return; }
        if ("busy" in command) { busy = command.busy; return; }
        if ("signal" in command) {
          // Simulate simultaneous notices. Neither supplies evidence to isFenced.
          const target = { ...command.signal, ...identity };
          const queued = [recheckProgress(target), recheckProgress(target)];
          process.send?.({ event: "response", queued });
          return;
        }
        const result = "message" in command
          ? { receipt: await receive({ ...command.message, ...identity, kind: "request", occurredAt: new Date().toISOString() }) }
          : "ref" in command ? { detail: await detail({ ...identity, ref: command.ref }) }
          : { page: await overview(identity) };
        process.send?.({ event: "response", ...result });
      });
    },
  },
  readPolicy: q => ({ revision: "p1", sourceEnabled: true, principalAuthorized: member(q), allowedScopes: [scope] }),
  ...privateAgentDelivery({
    ttlMs: 600000, isMember: member,
    conversation: {
      name: "librarian", replies: { help: "Ask for the catalog or opening hours." }, questions: {},
      propose: ({ text }) => [request, "Library hours"].includes(text)
        ? { kind: "delegate", scope, summary: text } : { kind: "reply", key: "help" },
    },
    attention: { windowMs: 0, maxChars: 450, decide: () => busy ? "hold" : "interrupt" },
    deliver(reply) {
      if (!member(reply) || !("items" in reply)) return "not_sent";
      const ids = reply.items.map(item => item.taskId);
      return new Promise(resolve => process.send?.({ event: "delivery", ids, summary: reply.summary },
        error => resolve(error ? "unknown" : "sent")));
    },
  }),
  verify(job, text) {
    process.send?.({ event: "verify", taskId: job.taskId });
    if (job.request === "Library hours") return job.scope === scope && text === "Open 9–5";
    return matches(job) && text === reference;
  },
});
