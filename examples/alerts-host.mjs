import { EventEmitter, once } from "node:events";
import { readFileSync } from "node:fs";
import { isDeepStrictEqual as same } from "node:util";
import { defineSuperAgentHost, privateAgentDelivery } from "axon/sdk";

const reader = process.env.LIBRARY_READER, desk = "desk", week = 7 * 24 * 60 * 60 * 1000;
if (!reader || !process.send) throw Error("Expected private library transport");
const books = ["Rivers", "Stars", "Maps", "Archive"];
const onLoan = { branch: "East", available: false }, available = { branch: "East", available: true };
const transport = new EventEmitter();
let busy = false;

/** @param {{principalId:string,conversationRef?:string}} target */
const member = target => target.principalId === reader && target.conversationRef === desk;
/** @param {string} title */
const lookup = title => JSON.parse(readFileSync(title + ".json", "utf8"));

const delivery = privateAgentDelivery({
  ttlMs: week, isMember: member,
  conversation: {
    name: "library-v1", replies: { help: "Ask about a public book." }, questions: {},
    propose({ text }) {
      process.send?.({ event: "proposal" });
      if (!books.some(title => text === "Is " + title + " available?")) return { kind: "reply", key: "help" };
      return { kind: "delegate", scope: "public", summary: text };
    },
  },
  attention: {
    windowMs: 0, maxChars: 400,
    decide() {
      if (busy) process.send?.({ event: "hold" });
      return busy ? "hold" : "interrupt";
    },
  },
  deliver(reply) {
    if (!member(reply)) return "not_sent";
    if (!("items" in reply)) { process.send?.({ event: "unexpected" }); return "unknown"; }
    const packet = { event: reply.reminder ? "notice" : "digest", text: reply.summary, id: reply.deliveryId,
      reader: reply.principalId, room: reply.conversationRef, items: reply.items, offers: reply.offers };
    // The private transport receives the notice, but its acknowledgement is lost.
    return new Promise(resolve => process.send?.(packet, error => resolve(error || reply.reminder ? "unknown" : "sent")));
  },
});

/** @typedef {{seq:number,guest?:boolean,bot?:boolean} & ({events:import("axon/sdk").AgentAlertEvent[]} |
 * {action:Omit<import("axon/sdk").AgentAlertAction,"principal"|"conversationRef">} |
 * {request:Omit<import("axon/sdk").AgentMessage,"principal"|"conversationRef">})} Command */
export default defineSuperAgentHost({
  name: "books", execution: { revision: "v1" }, ownership: "router", memory: {}, ...delivery,
  source: {
    kind: "library", instanceId: "loans", revision: "v1", principalId: reader, selfActorId: "assistant",
    start(receive, inbox) {
      const alerts = inbox?.alerts;
      if (!alerts) throw Error("Missing authorized feed");
      // The loopback transport distinguishes trusted library facts from signed-in reader actions.
      process.on("message", async (/** @type {Command | {busy:boolean} | {release:true} | {proof:string}} */ m) => {
        if ("busy" in m) { busy = m.busy; return; }
        if ("release" in m) { transport.emit("release"); return; }
        if ("proof" in m) { transport.emit("proof", m.proof); return; }
        const principal = { actorId: m.guest ? "guest" : reader, verified: true, isBot: !!m.bot };
        const identity = { principal, conversationRef: desk };
        let result;
        if ("events" in m) {
          for (const fact of m.events) await alerts.publish(fact);
        } else if ("action" in m) result = await alerts.respond({ ...m.action, ...identity });
        else result = await receive({ ...m.request, ...identity });
        process.send?.({ event: "done", seq: m.seq, result });
      });
    },
  },
  readPolicy: q => ({ revision: "p1", sourceEnabled: true, principalAuthorized: member(q), allowedScopes: ["public"] }),
  plan({ text }) {
    process.send?.({ event: "plan" });
    return { goal: text, steps: ["Check the public catalog"] };
  },
  verify(job, text) {
    process.send?.({ event: "verify" });
    const title = books.find(book => job.request === "Is " + book + " available?");
    if (!title || job.scope !== "public") return false;
    const book = lookup(title);
    return book.revision === 1 && same(book.value, onLoan) && text === title + " is on loan.";
  },
  alerts: {
    revision: "alerts-v1", feed: "library", ttlMs: week,
    offer({ target, scope, conclusion }) {
      process.send?.({ event: "offer" });
      const key = books.find(book => conclusion === book + " is on loan.");
      if (!key || key === "Archive" || scope !== "public" || !member(target)) return;
      return { key, revision: 1, value: onLoan, when: available,
        prompt: "Notify you once this week when " + key + " is available?", notice: key + " is available." };
    },
    current({ target, key, feed, scope, confirmationId }) {
      const granted = member(target) && scope === "public" && feed === "library" && books.includes(key) &&
        key !== "Archive" && confirmationId !== process.env.LAPSED_CONFIRMATION;
      if (process.env.LAPSED_CONFIRMATION) process.send?.({ event: "grant", title: key, granted });
      return granted;
    },
    async verify({ key, revision, value }, signal) {
      // Read the library's copy, independently of the observation and Worker.
      const record = lookup(key);
      const paused = key === "Maps" && once(transport, "release", { signal });
      process.send?.({ event: "check", title: key });
      if (paused) await paused;
      return record.revision === revision && same(record.value, value) && same(value, available);
    },
  },
  attention: {
    ...delivery.attention,
    async receipt({ deliveryId }) {
      const proof = once(transport, "proof", { signal: AbortSignal.timeout(4000) });
      process.send?.({ event: "probe", id: deliveryId });
      const [id] = await proof;
      if (id !== deliveryId) return "unknown";
      setImmediate(() => process.send?.({ event: "matched", id }));
      return "sent";
    },
  },
});
