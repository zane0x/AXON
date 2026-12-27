// A finite, synthetic inbox. A live source would authenticate, check listening
// scope and filter its own messages before converting each observation.
import { definePlugin } from "axon/sdk";

const inbox = [
  { id: "17", kind: "request", text: "List the books in aisle four" },
  { id: "18", kind: "reply", text: "Include the publication year" },
];

export default definePlugin({
  name: "catalog",
  register(ctx) {
    ctx.registerSource({
      name: "books",
      async start(emit) {
        for (const item of inbox) {
          await emit({
            source: this.name, eventId: `books:inbox:${item.id}`, kind: item.kind,
            occurredAt: "2026-01-01T00:00:00Z", subscriptionKey: "books:thread:4",
            payload: { text: item.text },
          });
          // A persistent adapter could checkpoint item.id here.
        }
      },
    });

    ctx.registerWorkPlugin({
      name: "catalog-search",
      matches: event => event.source === "books" && event.kind === "request",
      deriveGroupKey: () => undefined,
      createInitialPlan: event => ({
        title: "Catalog search", goal: event.payload.text, phase: "lookup",
        authScope: { mode: "read_only", allowedResources: [], allowedActions: [], forbiddenActions: [] },
        context: {}, deliverableSpec: { outputFormat: "list" },
      }),
      onEvent: (_ctx, event) => event.source === "books" && event.kind === "reply"
        ? { action: "update_input", substantive: true, summary: event.payload.text }
        : { action: "ignore" },
      verifyResult: () => ({ status: "needs_review", summary: "Check the list", reasons: [] }),
    });
  },
});
