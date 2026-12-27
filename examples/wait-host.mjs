import { readFileSync } from "node:fs";
import { defineSuperAgentHost } from "axon/sdk";

const reader = process.env.CHECKLIST_READER ?? "";
if (!reader || process.env.CHECKLIST_WORKER) throw Error("Router-only checklist module");
const threads = new Set(["atlas", "birch", "cloud", "dune", "ember"]);
const room = "desk";

/** @typedef {{op:"request"|"observe"|"drop"|"revoke"|"overview", message:Pick<import("axon/sdk").AgentMessage,
 * "id"|"text"|"occurredAt">, thread?:string}} Command */
/** @param {"chat"|"feed"} name @returns {import("axon/sdk").AgentSurface} */
function surface(name) {
  /** @param {{principalId:string, conversationRef?:string}} target */
  const member = ({ principalId, conversationRef }) => principalId === reader && !!conversationRef &&
    (name === "chat" ? conversationRef === room : threads.has(conversationRef));
  return {
    overview: true,
    source: {
      kind: "library", instanceId: name, eventSource: name, revision: "v1", principalId: reader, selfActorId: "assistant",
      start(receive, inbox) {
        if (name !== "chat") return;
        if (!inbox) throw Error("Private inbox required");
        // Only authenticated owner commands arrive on this endpoint.
        const principal = { actorId: reader, verified: true }, conversationRef = room;
        process.on("message", async (/** @type {Command} */ command) => {
          if (!command.message) return;
          const { op, message, thread } = command;
          if (op === "overview") {
            const view = await inbox.overview?.({ principal, conversationRef });
            return process.send?.({ event: "overview", view });
          }
          if (op === "revoke" && thread) {
            return process.send?.({ event: "revoked", ok: threads.delete(thread) });
          }
          const original = { ...message, kind: /** @type {const} */ ("request"), principal, conversationRef };
          if (op === "observe") {
            const state = inbox.observe(original);
            return process.send?.({ event: "observed", waitingFor: state?.waitingFor, pendingInput: state?.pendingInput,
              status: state?.task.status, acceptedInputVersion: state?.attempt?.acceptedInputVersion,
              version: state?.task.inputVersion, attemptId: state?.task.activeAttemptId });
          }
          const ref = { id: message.id, principal, conversationRef };
          const link = thread && { source: "feed", thread };
          if (op === "drop" && link) {
            return process.send?.({ event: "dropped", ok: inbox.unsubscribe?.(ref, link) });
          }
          const { disposition } = await receive(original);
          const ok = disposition === "accepted" && (!link || inbox.subscribe?.(ref, link));
          process.send?.({ event: "receipt", ok });
        });
      },
    },
    durableIntake: { ttlMs: 600000, isMember: member },
    readPolicy: target => ({ revision: "p1", sourceEnabled: true, principalAuthorized: member(target), allowedScopes: ["public"] }),
    conversation: {
      name: "guide", authorize: member, replies: { help: "Ask about a module." }, questions: {},
      propose: ({ text }) => ({ kind: "delegate", scope: "public", summary: text }),
      deliver: () => "unknown",
    },
    authorize: member,
    async deliver(reply) {
      if (!process.send) return "unknown";
      const text = reply.kind === "result_ready" ? reply.conclusion : undefined;
      return new Promise(resolve => process.send?.({ event: "delivery", kind: reply.kind, text,
        source: reply.source, attemptId: reply.attemptId, version: reply.inputVersion },
        error => resolve(error ? "unknown" : "sent")));
    },
  };
}

let detach = () => {};
/** @type {import("axon/sdk").SourceAdapter} */
const feed = {
  name: "feed",
  start(emit) {
    /** @param {{fact?:import("axon/sdk").InboundEvent}} input */
    async function publish({ fact }) {
      if (!fact) return;
      await emit(fact);
      process.send?.({ event: "emitted" });
    }
    process.on("message", publish);
    detach = () => process.off("message", publish);
  },
  stop() { detach(); },
};

export default defineSuperAgentHost({
  name: "catalog", execution: { revision: "v1", continuation: "v1" }, ownership: "router", memory: {},
  sources: [surface("chat"), surface("feed")],
  observations: [{
    source: feed, revision: "v1",
    authorize: link => link.source === "chat" && link.principalId === reader && link.conversationRef === room &&
      link.scope === "public" && link.observer === "feed" && threads.has(link.thread),
    project({ kind, subscriptionKey, payload: { version, revision } }) {
      if (kind !== "release" || typeof revision !== "number" || !Number.isSafeInteger(revision) || revision < 1 ||
          version !== subscriptionKey + ".2") return null;
      if (process.env.CHECKLIST_TRACE) process.send?.({ event: "project" });
      return { revision, value: version };
    },
  }],
  verify(job, text) {
    /** @type {Record<string, string[][]>} */
    const catalog = JSON.parse(readFileSync("catalog.json", "utf8"));
    const name = job.request.split(" ")[1];
    const release = job.observations?.at(-1);
    process.send?.({ event: "verify", text });
    if (job.scope !== "public" || job.request !== job.input) return false;
    if (job.request === "How many modules?") return !release && text === Object.keys(catalog).length + " modules";
    if (!Object.hasOwn(catalog, name)) return false;
    if (job.request === "Count " + name + " stable exports") return !release && text === name + " stable exports · " + catalog[name][0].length;
    return job.request === "Check " + name + " for rainMap after release" && release?.value === name + ".2" &&
      release.inputVersion === job.inputVersion && text === release.value + (catalog[name][1].includes("rainMap") ? " exports rainMap" : " lacks rainMap");
  },
});
