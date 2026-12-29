import { setTimeout as sleep } from "node:timers/promises";
import { definePlugin } from "axon/sdk";

export default definePlugin({
  name: "catalog-results",
  register(ctx) {
    ctx.registerWorkPlugin({
      name: "lookup", matches: e => e.kind === "catalog.lookup", deriveGroupKey: () => undefined,
      createInitialPlan: event => ({
        title: "Lookup", goal: event.payload.item, phase: "catalog", context: {},
        authScope: { mode: "read_only", allowedResources: [], allowedActions: [], forbiddenActions: [] },
        deliverableSpec: { outputFormat: "text" },
      }),
      verifyResult({ goal }, result) {
        const valid = result.conclusion === goal && result.evidence.some(e => e.id === goal);
        return { status: valid ? "verified" : "rejected", summary: goal, reasons: [] };
      },
    });
    ctx.registerNotifier({
      name: "catalog",
      async notify(payload) {
        console.log(JSON.stringify({ received: payload.idempotencyKey, item: payload.summary }));
        if (payload.summary.startsWith("delayed")) await sleep(110);
      },
    });
  },
});
