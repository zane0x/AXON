import { EventEmitter, once } from "node:events";
import { defineSuperAgent, deriveSuperAgentScopedKeys } from "axon/sdk";

const identity = { kind: "library", instanceId: "catalog", selfActorId: "assistant" };
const principal = { actorId: "reader", verified: true };
const titles = Array.from({ length: 80 }, (_, i) => "📘 Book " + String(i + 1).padStart(2, "0"));
const reports = new Map([
  ["List books", titles.join("\n")], ["Count books", String(titles.length)],
  ["Closing time", "The library closes at 18:00."],
]);
let busy = true, revoked = false;
export const demo = new EventEmitter();

/** @param {{ principalId: string, conversationRef: string }} target */
const member = target => target.principalId === principal.actorId && ["A", "B"].includes(target.conversationRef);

/** @typedef {Omit<import("axon/sdk").AgentMessage, "principal">} Input */
/** @typedef {{seq:number} & ({op:"submit"|"lookup", message:Input} |
 * {op:"report", taskId:string, conversationRef:string} | {op:"free"|"revoke"} |
 * {op:"proof", deliveryId:string, received:boolean})} Command */

export default defineSuperAgent({
  name: "library",
  source: {
    ...identity, revision: "v1", principalId: principal.actorId,
    start(receive, inbox) {
      if (!inbox) throw Error("Durable inbox required");
      // The parent process plays a single authenticated reader and the local transport.
      process.on("message", async (/** @type {Command} */ command) => {
        let result;
        switch (command.op) {
          case "submit": result = await receive({ ...command.message, principal }); break;
          case "lookup": result = await inbox.lookup({ ...command.message, principal }); break;
          case "report": result = await inbox.report({ principal, conversationRef: command.conversationRef,
            taskId: command.taskId }); break;
          case "free": busy = false; break;
          case "revoke": revoked = true; break;
          case "proof": demo.emit(command.deliveryId, command.received); return;
        }
        process.send?.({ seq: command.seq, result });
      });
    },
  },
  readPolicy(q) {
    const allowed = q.principalId === principal.actorId && q.sourceInstanceId === identity.instanceId;
    return { revision: "p1", sourceEnabled: true, principalAuthorized: allowed, allowedScopes: ["books"], revoked,
      workBinding: q.taskId && allowed ? { taskId: q.taskId, localWorkKey: q.localWorkKey,
        ownedByPrincipal: true, status: "open", mandateScope: "books", mandatePolicyRevision: "p1" } : null };
  },
  assessor: {
    name: "catalog-selector",
    async assess(view, signal) {
      /** @type {import("axon/sdk").SuperAgentAssessmentProposal} */
      const proposal = { decision: "accept", scope: "books", summary: view.text ?? "Catalog" };
      process.send?.({ assessment: { view, proposal } });
      // The local assessor has a decision, but the Router dies before receiving it.
      if (view.text === "List books") await once(process, "disconnect", { signal });
      return proposal;
    },
  },
  durableIntake: {
    ttlMs: 600000, isMember: member,
    reconcile(message) {
      const prior = JSON.parse(process.env.CATALOG_ASSESSMENT ?? "null");
      const keys = deriveSuperAgentScopedKeys({ source: identity, localEventId: message.id,
        localThreadId: message.conversationRef });
      if (prior?.view.eventId !== keys.eventId || prior.view.threadKey !== keys.threadKey ||
          prior.view.text !== message.text || prior.view.occurredAt !== message.occurredAt) return "unknown";
      process.send?.({ recovered: keys.eventId });
      return prior.proposal;
    },
  },
  plan: ({ text }) => ({ goal: text, steps: ["Read the catalog"] }),
  async execute(job, { ask, signal }) {
    const release = once(demo, "finish", { signal });
    demo.emit("running", job.taskId);
    const question = job.request === "Find a title" ? ask("Which book number?") : undefined;
    const [, number] = await Promise.all([release, question]);
    return number ? titles[Number(number) - 1] : reports.get(job.input) ?? "";
  },
  verify(job, text) {
    const expected = job.request === "Find a title" ? titles[Number(job.input) - 1] : reports.get(job.request);
    return job.scope === "books" && text === expected;
  },
  authorize: member,
  deliver(reply) {
    if (!process.send) return "unknown";
    return new Promise(resolve => process.send?.({ reply }, error => resolve(error ? "unknown" : "sent")));
  },
  attention: {
    windowMs: 500, maxChars: 450,
    decide: target => busy && target.conversationRef === "A" ? "hold" : "interrupt",
    deliver(digest) {
      if (!process.send) return "unknown";
      return new Promise(resolve => process.send?.({ digest }, error =>
        resolve(error || digest.conversationRef === "A" ? "unknown" : "sent")));
    },
    async receipt({ deliveryId }) {
      const proof = once(demo, deliveryId, { signal: AbortSignal.timeout(2000) });
      process.send?.({ probe: deliveryId });
      const [seen] = await proof;
      return seen === true ? "sent" : "unknown";
    },
  },
});
