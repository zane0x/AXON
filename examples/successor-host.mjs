import { readFileSync } from "node:fs";
import { defineSuperAgentHost } from "axon/sdk";

const reader = process.env.MODULE_READER;
if (!reader || process.env.MODULE_WORKER) throw Error("Router-only library module");
const total = "Same filters, only the total.", pick = "Same filters, pick one.";
const prefix = /^List functions excluding ([a-z]+)\*\.$/;

/** @param {{principalId:string, conversationRef?:string}} target */
const member = target => target.principalId === reader && target.conversationRef === "desk";

/** @param {import("axon/sdk").AgentJob} job @param {string} text */
function verify(job, text) {
  /** @type {{name:string, functions:string[]}} */
  const module = JSON.parse(readFileSync("module.json", "utf8"));
  if (job.scope !== "public") return false;
  if (job.request === "Which module?") return !job.previous && text === module.name;
  const history = job.previous?.[0].history ?? job.history;
  const first = prefix.exec(history[0].input)?.[1], second = history[1];
  if (!first || second?.kind !== "answer" || !/^[a-z]+$/.test(second.input)) return false;
  const names = module.functions.filter(name => !name.startsWith(first) && !name.startsWith(second.input));
  if (!job.previous) return job.inputVersion === 2 && text === names.join(", ");
  if (job.request === total) return job.inputVersion === 1 && text === String(names.length);
  return job.request === pick && ["first", "last"].includes(job.input) && text === names.at(job.input === "first" ? 0 : -1);
}

/** @template T @typedef {T extends object ? Omit<T, "principal" | "conversationRef"> : never} Local */
/** @typedef {Local<import("axon/sdk").AgentMessage | import("axon/sdk").AgentAction>} Input */
export default defineSuperAgentHost({
  name: "functions", execution: { revision: "v1", continuation: "catalog1" }, ownership: "router", memory: {},
  source: {
    kind: "library", instanceId: "functions", revision: "v1", principalId: reader, selfActorId: "assistant",
    start(receive, inbox) {
      if (!inbox) throw Error("Missing private inbox");
      // This private IPC source authenticates one reader. Only a button click
      // supplies a revise or withdraw action, never a proposed interpretation.
      const principal = { actorId: reader, verified: true }, conversationRef = "desk";
      process.on("message", async (/** @type {{message:Input,lookup:boolean}|{report:string}} */ command) => {
        if ("report" in command) {
          const report = await inbox.report({ principal, conversationRef, taskId: command.report });
          process.send?.({ event: "report", report });
          return;
        }
        const input = { ...command.message, principal, conversationRef };
        const receipt = await (command.lookup ? inbox.lookup(input) : receive(input));
        process.send?.({ event: "receipt", receipt });
      });
    },
  },
  durableIntake: { ttlMs: 600000, isMember: member },
  readPolicy: target => ({ revision: "p1", sourceEnabled: true, principalAuthorized: member(target), allowedScopes: ["public"] }),
  withdrawal: { classifyReply: () => "answer" },
  successor: {
    approve({ text, scope, previous }) {
      const source = previous[0];
      if (scope !== "public" || source?.inputVersion !== 2 || !prefix.test(source.history[0].input) ||
          source.history[1]?.kind !== "answer") return false;
      return (text === total && previous.length === 1) ||
        (text === pick && previous.length === 2 && previous[1].history[0].input === total);
    },
  },
  conversation: {
    name: "library", authorize: member, replies: { help: "Ask for a module or function list." }, questions: {},
    propose({ text }) {
      process.send?.({ event: "proposal", value: text });
      if (prefix.test(text) || text === "Which module?") return { kind: "delegate", scope: "public", summary: text };
      return { kind: "reply", key: "help" };
    },
    deliver: () => "unknown",
  },
  verify, authorize: member,
  async deliver(reply) {
    if (!process.send) return "unknown";
    const { kind, taskId, inputVersion, deliveryId } = reply;
    const value = kind === "needs_input" ? reply.prompt : kind === "result_ready" ? reply.conclusion : reply.review.prompt;
    return new Promise(resolve => process.send?.({ event: kind, taskId, inputVersion, deliveryId, value },
      error => resolve(error ? "unknown" : "sent")));
  },
});
