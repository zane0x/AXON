import { readFileSync } from "node:fs";
import { defineSuperAgentHost } from "axon/sdk";

const reader = process.env.NOTES_READER;
if (!reader || process.env.NOTES_WORKER) throw Error("Router-only notes module");
const request = "Find the latest eligible note. Exclude drafts.";
let active = true;
/** @param {{principalId:string, conversationRef?:string}} target */
const member = target => active && target.principalId === reader && target.conversationRef === "desk";

// Check the actual mounted catalog independently. Do not trust the proposed
// conclusion, the order of citations or the Worker's claim of eligibility.
/** @param {import("axon/sdk").AgentJob} job @param {string} text */
function verify(job, text) {
  /** @type {import("./reader-data.mjs").Catalog} */
  const { entries, pages } = JSON.parse(readFileSync("catalog.json", "utf8"));
  if (!active || job.scope !== "public" || job.request !== request) return false;
  const inputs = job.history.map(h => h.input);
  const area = new Set(entries.map(row => row.area)).size === 1 ? entries[0].area : inputs[1];
  let latest = -1, expected;
  for (const row of entries) {
    if (row.draft || row.area !== area || (inputs.includes("Field notes only.") && !row.field)) continue;
    const path = [row.id];
    let page = pages[row.id];
    while (page?.next && !path.includes(page.next)) {
      path.push(page.next);
      page = pages[page.next];
    }
    if (page?.eligible && row.day > latest) {
      latest = row.day;
      expected = pages[row.id].text + " [list, " + path.join(", ") + "]";
    }
  }
  return text === expected;
}

/** @typedef {Pick<import("axon/sdk").AgentMessage, "id"|"kind"|"text"|"inReplyTo"|"replyTo">} Input */
export default defineSuperAgentHost({
  name: "notes", execution: { revision: "v1", continuation: "notes1" }, ownership: "router", memory: {},
  source: {
    kind: "library", instanceId: "notes", revision: "v1", principalId: reader, selfActorId: "assistant",
    start(receive) {
      // This IPC source authenticates a single reader and carries private reply metadata.
      process.on("message", async (/** @type {Input|"revoke"} */ input) => {
        if (input === "revoke") { active = false; process.send?.({ event: "revoked" }); return; }
        const { disposition, taskId } = await receive({ ...input, conversationRef: "desk", occurredAt: new Date().toISOString(),
          principal: { actorId: reader, verified: true } });
        process.send?.({ event: "receipt", value: disposition, taskId });
      });
    },
  },
  durableIntake: { ttlMs: 600000, isMember: member },
  readPolicy: target => ({ revision: "p1", sourceEnabled: true, principalAuthorized: member(target), allowedScopes: ["public"] }),
  conversation: {
    name: "library", authorize: member, replies: { help: "Request a note." }, questions: {},
    propose: ({ text }) => text === request ? { kind: "delegate", scope: "public", summary: request } : { kind: "reply", key: "help" },
    deliver: () => "unknown",
  },
  plan: () => ({ goal: "Latest eligible note", steps: ["Check public evidence"] }),
  verify(job, text) {
    const valid = verify(job, text);
    process.send?.({ event: "verify", valid, value: text, version: job.inputVersion });
    return valid;
  },
  authorize: member,
  async deliver(reply) {
    if (!process.send) return "unknown";
    const value = reply.kind === "needs_input" ? reply.prompt : reply.kind === "result_ready" ? reply.conclusion : reply.review.prompt;
    return new Promise(resolve => process.send?.({ event: reply.kind, value, deliveryId: reply.deliveryId },
      error => resolve(error ? "unknown" : "sent")));
  },
});
