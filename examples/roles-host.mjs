import { defineSuperAgentHost, privateAgentDelivery } from "axon/sdk";
import { allowance, invoked, plannerSchedule } from "./roles-meter.mjs";

const reader = process.env.HOURS_READER;
if (!reader) throw Error("Private Host required");
/** @param {{principalId:string, conversationRef?:string}} target */
const member = target => target.principalId === reader && ["private-room", "overflow"].includes(target.conversationRef ?? "");
/** @typedef {Omit<import("axon/sdk").AgentMessage,"principal"|"conversationRef">} Input */
export default defineSuperAgentHost({
  name: "hours", execution: { revision: "v1" }, ownership: "router", overview: true, memory: {},
  allowance, plannerSchedule,
  source: {
    kind: "hours", instanceId: "desk", revision: "s1", principalId: reader, selfActorId: "assistant",
    start(receive, inbox) {
      if (!inbox?.overview || !inbox.detail) throw Error("Private overview required");
      const { lookup, overview, detail } = inbox;
      if (process.env.MODE === "revoked") allowance.revoke();
      process.on("message", async (/** @type {{message?:Input, lookup?:boolean, reconcile?:boolean}} */ cmd) => {
        // Test-only supervisor controls. Neither operation is an assistant action.
        if (cmd.reconcile && process.env.RECEIPT) allowance.reconcile(process.env.RECEIPT);
        const identity = { principal: { actorId: reader, verified: true },
          conversationRef: cmd.message?.id === "other" ? "overflow" : "private-room" };
        const receipt = cmd.message && await (cmd.lookup ? lookup : receive)({ ...cmd.message, ...identity });
        const page = await overview(identity);
        const item = page.state === "ready" && page.items[0];
        const work = item ? await detail({ ...identity, ref: item.ref }) : undefined;
        process.send?.({ event: "status", receipt, work, budget: allowance.summary(), rows: allowance.reservations() });
      });
    },
  },
  readPolicy: q => ({ revision: "p1", sourceEnabled: true, principalAuthorized: member(q), allowedScopes: ["hours"] }),
  ...privateAgentDelivery({
    ttlMs: 600_000, isMember: member,
    conversation: {
      name: "desk", replies: {}, questions: {},
      propose(view, _signal, id) {
        const finish = invoked("assessment", id, this, arguments);
        finish();
        return { kind: "delegate", scope: "hours", summary: view.text };
      },
    },
    attention: { windowMs: 0, maxChars: 450, decide: () => "interrupt" },
    deliver(reply) {
      if (!member(reply)) return "not_sent";
      return new Promise(resolve => process.send?.({ event: "items" in reply ? "digest" : reply.kind },
        err => resolve(err ? "unknown" : "sent")));
    },
  }),
  async verify(job, candidate, _signal, id) {
    const finish = invoked("verifier", id, this, arguments);
    const original = await job.memory?.recall(job.inputVersion);
    finish();
    return original?.input === "Saturday closing time?" && candidate === "Library closes at 17:00";
  },
});
