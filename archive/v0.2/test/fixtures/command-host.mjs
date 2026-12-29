import fs from "node:fs";
import { definePlugin, defineReturnCommands } from "axon/sdk";
import { catalog, reader, request } from "./return-commands.mjs";

const mode = process.env.COMMAND_MODE;
const record = data => fs.appendFileSync("commands.log", JSON.stringify({ mode, ...data }) + "\n");
const channel = (source, start) => ({
  source, principalId: source + "-host", revision: "r1", start,
  authorize: target => target.conversationRef === "opaque-seven",
  deliver(reply) { record({ delivered: reply.taskId, kind: reply.kind }); return "sent"; },
});

const eight = { ...request, eventId: "local-8", dedupKey: "request-8", rawText: "red only",
  subscriptionKey: "thread-eight", groupKey: "collection-eight", payload: { color: "red" } };
export const commands = [
  { event: request, conversationRef: "opaque-seven" }, { event: eight, conversationRef: "opaque-eight" },
];

const pair = reader(channel("catalog", async (_emit, { submit, lookup }) => {
  const ref = commands[0].conversationRef;
  const changed = { ...request, payload: { color: "red" } };
  const before = await lookup(request, ref);
  const batch = await Promise.all([
    submit(request, ref), submit(request, ref), submit(changed, ref),
    submit(eight, commands[1].conversationRef), submit(request, "opaque-eight"),
    submit({ ...request, eventId: "local-8" }, ref), submit({ ...eight, dedupKey: request.dedupKey }, ref),
  ]);
  record({ before, batch, after: await lookup(request, ref), conflict: await lookup(changed, ref) });
}), commands, (_, id) => mode !== "revoked" && (mode !== "occupied" || id === "another-task"));

// Independent low-level channel exercising both outcomes without the helper.
const other = channel("other", async (emit, { submit, lookup }) => {
  const one = { ...request, source: "other", kind: "inventory" };
  const observation = { ...one, eventId: "note", dedupKey: "note-key", kind: "observation" };
  const send = e => submit(e, "other-ref");
  const results = [];
  for (const e of [one, one, observation, observation]) results.push(await send(e));
  const conflicts = await Promise.all([
    send({ ...one, eventId: "another" }), send({ ...one, dedupKey: observation.dedupKey }),
    send({ ...one, payload: {} }), lookup(one, "other-ref-2"),
  ]);
  const legacy = await emit(one, "other-ref");
  record({ results, conflicts, legacyVoid: legacy === undefined });
});

// Leave one exact event pending, then restart with different host decisions.
// During startup the only operation requested by the adapter is a read.
const pending = { ...request, source: "pending" };
const domain = catalog([pending]);
const recovery = defineReturnCommands({
  commands: [{ event: pending, conversationRef: "opaque-pending" }],
  work: { ...domain, name: "pending-count", createInitialPlan(event) {
    record({ planned: event.eventId });
    if (mode === "first") throw new Error("catalog offline");
    return domain.createInitialPlan(event);
  } },
  channel: channel("pending", async (_, intake) => {
    const run = mode === "first" ? intake.submit : intake.lookup;
    record({ pending: await run(pending, "opaque-pending") });
  }),
  authorize(_, id) {
    if (mode === "read-failed") throw new Error("temporary");
    if (mode === "occupied") return id === "another-task";
    return mode !== "revoked";
  },
});

export const channels = [pair.channel, other, recovery.channel];
export default definePlugin({
  name: "synthetic-catalog",
  register(ctx) {
    ctx.registerWorkPlugin(pair.work);
    ctx.registerWorkPlugin(recovery.work);
    ctx.registerWorkPlugin({ ...domain, name: "inventory", matches: e => e.kind === "inventory" });
    ctx.registerNotifier({ name: "shared", async notify(body) { record({ shared: body.taskId }); } });
  },
});
