import { isDeepStrictEqual } from "node:util";
import { defineReturnCommands } from "axon/sdk";

const items = ["blue", "blue", "red"];
const readOnly = { mode: "read_only", allowedResources: [], allowedActions: [], forbiddenActions: [] };

// The catalog already knows local commands. It never sees a return address.
export function catalog(events) {
  return {
    name: "count-items",
    matches: event => events.some(approved => isDeepStrictEqual(event, approved)),
    deriveGroupKey: () => undefined,
    createInitialPlan: event => ({
      title: "Catalog count", goal: "Count " + event.payload.color + " items", phase: "count",
      authScope: readOnly, deliverableSpec: { outputFormat: "text" }, context: { command: event },
    }),
    verifyResult({ context }, result) {
      const count = items.filter(color => color === context.command.payload.color).length;
      return { status: result.conclusion === String(count) ? "verified" : "rejected",
        summary: "Checked catalog count", reasons: [] };
    },
  };
}

export const request = {
  eventId: "local-7", source: "catalog", kind: "count", occurredAt: "2026-01-01T00:00:00Z",
  dedupKey: "request-7", payload: { color: "blue" },
};

// Register pair.work with ctx.registerWorkPlugin and select pair.channel
// in the host's return channel list. The host supplies its own current grant.
export function reader(channel, commands, authorize) {
  const work = catalog(commands.map(c => c.event));
  return defineReturnCommands({ work, channel, commands, authorize });
}

// Called by the host after its own authenticated task read. A match alone
// cannot authorize binding. Check permission and occupancy again at the write.
export function confirmsTask(command, receipt, task) {
  return receipt.routingStatus === "ROUTED" && receipt.taskId === task.taskId &&
    task.pluginName === "count-items" && task.inputVersion === 1 && task.phase === "count" &&
    task.goal === "Count " + command.event.payload.color + " items" &&
    isDeepStrictEqual(JSON.parse(task.authScopeJson), readOnly) &&
    isDeepStrictEqual(JSON.parse(task.contextJson), { command: command.event });
}
