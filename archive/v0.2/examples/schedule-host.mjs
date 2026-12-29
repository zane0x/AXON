import { defineSuperAgentHost, privateAgentDelivery } from "axon/sdk";

const reader = process.env.API_READER;
if (!reader) throw Error("Private host required");
// Reference answers for these synthetic API inventories, checked independently.
const expected = new Map([
  ["single", "cat, draft, find, legacy"], ["burst", "2"], ["stream", "1"],
  ["late", "cat, find, legacy"], ["recovered", "cat, draft, find"],
]);
/** @param {{ principalId:string, conversationRef?:string }} target */
const member = target => target.principalId === reader && !!target.conversationRef &&
  (expected.has(target.conversationRef) || target.conversationRef === "withdrawn");

/** @typedef {Omit<import("axon/sdk").AgentMessage, "principal" | "conversationRef"> |
 * { kind:"withdraw", id:string, occurredAt:string, replyTo:string }} Input */
export default defineSuperAgentHost({
  name: "inventory", execution: { revision: "v1" }, ownership: "router", memory: {}, overview: true,
  plannerSchedule: { quietMs: 220, maxWaitMs: 600 },
  source: {
    kind: "api", instanceId: "desk", revision: "s1", principalId: reader, selfActorId: "assistant",
    start(receive, inbox) {
      if (!inbox?.overview || !inbox.detail) throw Error("Private overview required");
      const { overview, detail, lookup } = inbox;
      // The authenticated test pipe supplies exact events. Receipt keys stay here.
      process.on("message", async (/** @type {{room:string, message?:Input, check?:boolean}} */ { room, message, check }) => {
        const identity = { principal: { actorId: reader, verified: true }, conversationRef: room };
        if (message) {
          const { disposition, withdrawal } = await (check ? lookup : receive)({ ...message, ...identity });
          process.send?.({ event: "receipt", room, disposition, withdrawal });
          return;
        }
        const page = await overview(identity);
        const ref = page.state === "ready" && page.items.length === 1 && page.items[0].ref;
        const item = ref ? await detail({ ...identity, ref }) : undefined;
        const version = (/** @type {string} */ kind) => item?.timeline.findLast(e => e.kind === kind)?.version;
        process.send?.({ event: "status", room, processed: version("accepted"),
          verified: version("verified"), delivery: item?.delivery, text: item?.conclusion });
      });
    },
  },
  withdrawal: { classifyReply: () => "confirm" },
  readPolicy: q => ({ revision: "p1", sourceEnabled: true, principalAuthorized: member(q), allowedScopes: ["api"] }),
  ...privateAgentDelivery({
    ttlMs: 600_000, isMember: member,
    conversation: {
      name: "desk", replies: {}, questions: {},
      propose({ text }) {
        process.send?.({ event: "assess", room: text.split(" ").at(-1) });
        return { kind: "delegate", scope: "api", summary: text };
      },
    },
    attention: { windowMs: 0, maxChars: 400, decide: () => "interrupt" },
    deliver(reply) {
      if (!member(reply)) return "not_sent";
      return new Promise(resolve => process.send?.({ event: "items" in reply ? "digest" : reply.kind,
        room: reply.conversationRef }, error => resolve(error ? "unknown" : "sent")));
    },
  }),
  async verify(job, candidate) {
    const room = job.request.split(" ").at(-1);
    if (!job.memory || !room || !expected.has(room)) return false;
    const inputs = [];
    for (let version = 1; version <= job.inputVersion; version++) {
      const row = await job.memory.recall(version);
      if (row.kind !== (version === 1 ? "request" : "correction") || row.input !== job.steps[version - 1]) return false;
      inputs.push(row.input);
    }
    process.send?.({ event: "verify", room, version: job.inputVersion, inputs });
    return candidate === expected.get(room);
  },
});
