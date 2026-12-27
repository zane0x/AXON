import { readFileSync } from "node:fs";
import { defineSuperAgentHost, selectDigestItem } from "axon/sdk";

const reader = process.env.HOURS_READER;
if (!reader || process.env.HOURS_WORKER) throw Error("Router-only hours module");
const closing = "Now check this branch's closing time.";
const opening = /^When does (North|East|West|South|Central) open\?$/;
let busy = false;

/** @returns {"unknown"} */
function unexpected() {
  process.send?.({ event: "unexpected" });
  return "unknown";
}

/** @param {{principalId:string, conversationRef?:string}} target */
const member = target => target.principalId === reader && ["desk", "offline", "quiet"].includes(target.conversationRef ?? "");

/** @typedef {{busy:boolean} | {report:string, conversationRef:string} |
 * {id:string, occurredAt:string, conversationRef:string, text:string, lookup?:boolean, lose?:boolean,
 * button?:import("axon/sdk").AgentDigestSelection | {inReplyTo:string}}} Command */

export default defineSuperAgentHost({
  name: "hours", execution: { revision: "v1" }, ownership: "router", memory: {},
  source: {
    kind: "library", instanceId: "hours", revision: "v1", principalId: reader, selfActorId: "assistant",
    start(receive, inbox) {
      if (!inbox) throw Error("Missing private inbox");
      const principal = { actorId: reader, verified: true };
      process.on("message", async (/** @type {Command} */ command) => {
        if ("busy" in command) { busy = command.busy; return; }
        if ("report" in command) {
          const report = await inbox.report({ principal, conversationRef: command.conversationRef, taskId: command.report });
          process.send?.({ event: "report", report });
          return;
        }
        // Only the authenticated transport supplies the stored button. Text cannot select a report.
        const { button, lookup, lose, ...fields } = command;
        /** @type {import("axon/sdk").AgentMessage | import("axon/sdk").AgentAction} */
        const input = button ? { ...fields, principal, kind: "revise", ...button } : { ...fields, principal, kind: "request" };
        const receipt = await (lookup ? inbox.lookup(input) : receive(input));
        if (!lose) process.send?.({ event: "receipt", receipt });
      });
    },
  },
  durableIntake: { ttlMs: 600000, isMember: member },
  readPolicy: target => ({ revision: "p1", sourceEnabled: true, principalAuthorized: member(target), allowedScopes: ["public"] }),
  conversation: {
    name: "library", authorize: member, replies: { help: "Ask for a branch's opening time." }, questions: {},
    propose({ text }) {
      process.send?.({ event: "proposal" });
      return opening.test(text) ? { kind: "delegate", scope: "public", summary: text } : { kind: "reply", key: "help" };
    },
    deliver: unexpected,
  },
  successor: {
    approve({ text, scope, previous }) {
      process.send?.({ event: "approval", previous });
      return scope === "public" && text === closing && previous.length === 1 && previous[0].inputVersion === 1 &&
        opening.test(previous[0].history[0].input);
    },
  },
  verify(job, text) {
    process.send?.({ event: "verify", text });
    /** @type {{name:string, opens:string, closes:string}[]} */
    const hours = JSON.parse(readFileSync("hours.json", "utf8"));
    const original = job.previous?.[0].history[0].input ?? job.request;
    const branch = hours.find(b => original === "When does " + b.name + " open?");
    if (!branch || job.scope !== "public" || job.inputVersion !== 1) return false;
    if (!job.previous) return text === branch.name + " opens at " + branch.opens + ".";
    return job.previous.length === 1 && job.request === closing && text === branch.name + " closes at " + branch.closes + ".";
  },
  authorize: member, deliver: unexpected,
  attention: {
    windowMs: 0, maxChars: 450,
    decide: ({ conversationRef }) => busy || conversationRef === "quiet" ? "hold" : "interrupt",
    deliver(digest) {
      if (!process.send) return "unknown";
      // Keep this pair on each private button, in the same order as the rows.
      const buttons = digest.items.map(item => selectDigestItem(digest, item));
      return new Promise(resolve => process.send?.({ event: "digest", text: digest.summary, buttons },
        error => resolve(error || digest.conversationRef === "offline" ? "unknown" : "sent")));
    },
    receipt: () => "unknown",
  },
});
