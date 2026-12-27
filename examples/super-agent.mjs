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

const report = (rows, color) => rows.filter(([tag]) => tag === color)
  .map(([, title]) => title).sort().join(", ") || "None";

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
  async execute({ input, steps, taskId }, { ask }) {
    const rows = books.map(row => [...row]);
    process.send?.({ stage: "read", taskId });
    const color = input === "list" && steps.includes("ask color") ? await ask("Which color?", { rows }) : input;
    return report(rows, color);
  },
  continuation: {
    revision: "catalog-v1",
    parse(data) {
      if (!Array.isArray(data?.rows) || !data.rows.every(row =>
        Array.isArray(row) && row.length === 2 && row.every(cell => typeof cell === "string"))) {
        throw new Error("Invalid catalog snapshot");
      }
      return data;
    },
    resume({ input, taskId }, { rows }) {
      process.send?.({ stage: "resume", taskId });
      return report(rows, input);
    },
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
