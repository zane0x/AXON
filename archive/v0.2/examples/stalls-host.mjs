import { defineAgentReaderProgress, defineSuperAgentHost } from "axon/sdk";
import { domain, request, scope } from "./stalls-data.mjs";

const { STALL_COUNTS, REQUEST_AT } = process.env;
if (!STALL_COUNTS || !REQUEST_AT || process.env.WORKER_INSTANCE) throw Error("Expected the stall host");
const identity = { principal: { actorId: "reader", verified: true }, conversationRef: "desk" };
const original = { ...identity, id: "inventory", text: request, kind: /** @type {const} */ ("request"), occurredAt: REQUEST_AT };
/** @param {{principalId:string, conversationRef?:string}} target */
const member = target => target.principalId === "reader" && target.conversationRef === "desk";
/** @type {string | undefined} */
let exited;

/** @typedef {"submit"|"observe"|{exited:string}|{taskId:string}|{ownerId:string,instanceId:string}} Command */
export default defineSuperAgentHost({
  name: "stalls", execution: { revision: "v1", continuation: domain.revision }, ownership: "router",
  progress: {
    ...defineAgentReaderProgress(domain), recheck: true,
    isFenced(id) {
      process.send?.({ event: "proof", ownerId: id, fenced: exited === id });
      return exited === id;
    },
  },
  source: {
    kind: "fair", instanceId: "stalls", revision: "v1", principalId: "reader", selfActorId: "assistant",
    start(receive, inbox) {
      if (!inbox?.recheckProgress) throw Error("Expected supervised progress");
      const { recheckProgress } = inbox;
      // The supervising parent controls this private IPC channel. Never parse a wakeup from chat.
      process.on("message", async (/** @type {Command} */ command) => {
        if (command === "submit") process.send?.({ event: "receipt", ...await receive(original) });
        else if (command === "observe") {
          const sample = inbox.observe(original);
          process.send?.({ event: "state", ...sample?.task, units: sample?.units });
        }
        else if ("exited" in command) { exited = command.exited; process.send?.({ event: "recorded" }); }
        else if ("taskId" in command) process.send?.({ event: "report", ...await inbox.report({ ...identity, ...command }) });
        else {
          const signal = { ...identity, id: original.id, ...command };
          process.send?.({ event: "wake", sent: [recheckProgress(signal), recheckProgress(signal)] });
        }
      });
    },
  },
  durableIntake: { ttlMs: 600000, isMember: member },
  readPolicy: q => ({ revision: "p1", principalAuthorized: member(q), sourceEnabled: true, allowedScopes: [scope] }),
  conversation: {
    name: "fair", questions: {}, replies: {}, authorize: member, deliver: () => "not_sent",
    propose: () => ({ kind: "delegate", scope, summary: request }),
  },
  withdrawal: { classifyReply: () => "confirm" },
  verify(job, text) {
    // Independently total the organizer's reference counts, never the Worker's facts.
    const total = STALL_COUNTS.split(",").reduce((sum, n) => sum + Number(n), 0);
    process.send?.({ event: "verify", taskId: job.taskId, text });
    return domain.authorize(job) && text === String(total);
  },
  authorize: member,
  async deliver(reply) {
    if (!process.send || !member(reply) || reply.kind !== "result_ready") return "not_sent";
    const { taskId, attemptId, conclusion } = reply;
    return new Promise(resolve => process.send?.({ event: "delivery", taskId, attemptId, conclusion },
      error => resolve(error ? "unknown" : "sent")));
  },
});
