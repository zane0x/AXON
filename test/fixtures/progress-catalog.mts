import { createActionableNotificationPolicy, definePlugin } from "axon/sdk";

export default definePlugin({
  name: "catalog-progress",
  register(ctx) {
    ctx.registerNotificationPolicy?.(createActionableNotificationPolicy({ graceMs: 0, stallGraceMs: 0 }));
    ctx.registerWorkPlugin({
      name: "catalog", matches: event => event.kind === "catalog.check",
      deriveGroupKey: () => undefined,
      createInitialPlan: () => ({
        title: "Check inventory", goal: "Check available titles", phase: "inspect",
        authScope: { mode: "read_only", allowedResources: [], allowedActions: [], forbiddenActions: [] },
        context: {}, deliverableSpec: { outputFormat: "text" },
      }),
      verifyResult: () => ({ status: "needs_review", summary: "Not verified", reasons: [] }),
    });
  },
});
