import { defineSuperAgent } from "axon/sdk";

// Synthetic transport. Only the parent of this local CLI process can send
// messages on this IPC pipe. A real adapter authenticates its own sender.
const reader = "reader";
const canRead = ref => ref === "desk" || ref === "shelf";
const source = {
  kind: "catalog", instanceId: "books", selfActorId: "assistant",
  principalId: reader, revision: "v1",
  start(receive) {
    process.on("message", async ({ seq, message }) => {
      const result = canRead(message.conversationRef)
        ? await receive({ ...message, principal: { actorId: reader, verified: true } })
        : { disposition: "denied" };
      process.send({ seq, result });
    });
  },
};

const books = [["blue", "Rivers"], ["red", "Clay"], ["blue", "Sky"]];
if (process.env.EXTRA_BOOK === "yes") books.push(["blue", "Lakes"]);

export default defineSuperAgent({
  name: "catalog-reader", source,
  readPolicy(q) {
    const allowed = q.principalId === reader && q.sourceInstanceId === "books";
    return {
      revision: "p1", sourceEnabled: true, principalAuthorized: allowed, allowedScopes: ["books"],
      workBinding: q.taskId && allowed ? { taskId: q.taskId, localWorkKey: q.localWorkKey,
        ownedByPrincipal: true, status: "open", mandateScope: "books", mandatePolicyRevision: "p1" } : null,
    };
  },
  plan({ text, scope }) {
    const steps = text === "list" ? ["ask color"] : [];
    return { goal: "List titles in " + scope, steps: [...steps, "filter by color", "sort titles"] };
  },
  async execute({ input, steps }, { ask }) {
    let color = input, titles = [];
    for (const step of steps) {
      if (step === "ask color" && color === "list") color = await ask("Which color?");
      if (step === "filter by color") titles = books.filter(([tag]) => tag === color).map(([, title]) => title);
      if (step === "sort titles") titles.sort();
    }
    return titles.join(", ") || "None";
  },
  verify({ input, scope }, report) {
    // Independently reconstruct the exact ordered answer in the Router.
    const expected = [];
    for (const [tag, title] of books) if (tag === input) expected.push(title);
    return scope === "books" && input !== "list" && report === (expected.sort().join(", ") || "None");
  },
  authorize: target => target.principalId === reader && canRead(target.conversationRef),
  deliver(reply) {
    return new Promise(resolve => process.send({ reply }, error => resolve(error ? "unknown" : "sent")));
  },
});
