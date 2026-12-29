import { readFileSync } from "node:fs";
import { isDeepStrictEqual as same } from "node:util";
import { defineSuperAgentHost } from "axon/sdk";

const reader = process.env.RELEASE_READER ?? "";
if (!reader || process.env.RELEASE_WORKER) throw Error("Router-only releases module");
const request = "When the release checklist arrives, does that version of atlas export rainMap?";
const direct = "Does atlas.1 export rainMap?";
const threads = new Set(["checklist", "trial", "retired"]);
const versions = new Set(["atlas.1", "atlas.2"]);
const room = "7";

/** @typedef {Pick<import("axon/sdk").AgentMessage, "id"|"kind"|"replyTo"|"text"|"occurredAt">} Input */
/** @typedef {{via:string, op:"request"|"observe", original:Input}
 * | {via:string, op:"link"|"drop", original:{id:string}, thread:string}
 * | {via:string, op:"report", taskId:string} | {via:string, op:"revoke"}} Command */

/** @param {"chat"|"feed"} name @returns {import("axon/sdk").AgentSurface} */
function surface(name) {
  let revoked = false;
  /** @param {{principalId:string, conversationRef?:string}} target */
  const member = ({ principalId, conversationRef }) => principalId === reader &&
    (conversationRef === room || (name === "feed" && !!conversationRef && threads.has(conversationRef) && !revoked));
  return {
    source: {
      kind: "library", instanceId: name, eventSource: name, revision: "v1", principalId: reader, selfActorId: "assistant",
      start(receive, inbox) {
        if (!inbox) throw Error("Private inbox required");
        // The trusted IPC endpoints authenticate the same reader independently.
        const principal = { actorId: reader, verified: true };
        process.on("message", async (/** @type {Command} */ command) => {
          if (command.via !== name) return;
          if (command.op === "revoke") { revoked = true; return process.send?.({ event: "revoked" }); }
          if (command.op === "report") {
            const report = await inbox.report({ principal, conversationRef: room, taskId: command.taskId });
            return process.send?.({ event: "report", report });
          }
          if (command.op === "request") {
            const { disposition } = await receive({ ...command.original, principal, conversationRef: room });
            return process.send?.({ event: "receipt", value: disposition });
          }
          if (command.op === "observe") {
            return process.send?.({ event: "observed", version: inbox.observe({ ...command.original, principal, conversationRef: room })?.task.inputVersion });
          }
          // A trusted user action selects the feed thread. No subject or actor matching.
          if (command.op !== "link" && command.op !== "drop") return;
          const link = { source: "feed", thread: command.thread };
          const ref = { id: command.original.id, principal, conversationRef: room };
          const ok = command.op === "link" ? inbox.subscribe?.(ref, link) : inbox.unsubscribe?.(ref, link);
          process.send?.({ event: "link", ok });
        });
      },
    },
    durableIntake: { ttlMs: 600000, isMember: member },
    readPolicy: target => ({ revision: "p1", sourceEnabled: true, principalAuthorized: member(target), allowedScopes: ["public"] }),
    conversation: {
      name: "releases", authorize: member, replies: { help: "Ask about a release." }, questions: {},
      propose({ text }) {
        process.send?.({ event: "proposal", value: name });
        return text === (name === "chat" ? request : direct) ? { kind: "delegate", scope: "public", summary: text } :
          { kind: "reply", key: "help" };
      },
      deliver: () => "unknown",
    },
    authorize: member,
    async deliver(reply) {
      if (!process.send) return "unknown";
      const { taskId, deliveryId, inputVersion: version, kind } = reply;
      const value = kind === "result_ready" ? reply.conclusion : undefined;
      return new Promise(resolve => process.send?.({ event: "delivery", via: name, taskId, deliveryId, version, kind, value },
        error => resolve(error ? "unknown" : "sent")));
    },
  };
}

let detach = () => {};
/** @type {import("axon/sdk").SourceAdapter} */
const feed = {
  name: "feed",
  start(emit) {
    /** @param {{via:string, fact:import("axon/sdk").InboundEvent}} command */
    async function publish(command) {
      if (command.via !== "events") return;
      await emit(command.fact);
      process.send?.({ event: "emitted" });
    }
    process.on("message", publish);
    detach = () => process.off("message", publish);
  },
  stop() { detach(); },
};

export default defineSuperAgentHost({
  name: "catalog", execution: { revision: "v1" }, ownership: "router", memory: {},
  sources: [surface("chat"), surface("feed")],
  observations: [{
    source: feed, revision: "v1",
    authorize: target => target.source === "chat" && target.principalId === reader && target.conversationRef === room &&
      target.scope === "public" && target.observer === "feed" && threads.has(target.thread),
    project({ kind, payload: { revision, version } }) {
      if (kind !== "release" || typeof revision !== "number" || !Number.isSafeInteger(revision) || revision < 1 ||
          typeof version !== "string" || !versions.has(version)) return null;
      return { revision, value: version };
    },
  }],
  verify(job, text) {
    const fact = job.observations?.at(-1);
    const version = job.request === direct ? "atlas.1" : fact?.value;
    if (!version || !versions.has(version) || job.scope !== "public" || job.input !== job.request ||
        (job.request === direct ? !!fact : job.request !== request || fact?.inputVersion !== job.inputVersion) ||
        !same(job.history, [{ inputVersion: 1, kind: "request", input: job.request }])) return false;
    const release = JSON.parse(readFileSync(version + ".json", "utf8"));
    process.send?.({ event: "verify", value: version });
    return release.name === "atlas" && release.version === version && text === version +
      (release.exports.includes("rainMap") ? " exports rainMap." : " does not export rainMap.");
  },
});
