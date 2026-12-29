import fs from "node:fs";
import { createActionableNotificationPolicy, definePlugin } from "axon/sdk";

const first = process.env.REVIEW_MODE === "first";
const record = item => fs.appendFileSync("review.log", JSON.stringify(item) + "\n");
const catalog = [{ available: true }, { available: false }, { available: true }];

export default definePlugin({
  name: "catalog-check",
  register(ctx) {
    ctx.registerNotificationPolicy(createActionableNotificationPolicy());
    ctx.registerWorkPlugin({
      name: "count", matches: e => e.kind === "catalog.count", deriveGroupKey: () => undefined,
      createInitialPlan: e => ({
        title: "Count available titles", goal: e.payload.list, phase: "count", context: {},
        authScope: { mode: "read_only", allowedResources: [], allowedActions: [], forbiddenActions: [] },
        deliverableSpec: { outputFormat: "text" }, reworkPolicy: { affinity: "none", maxReworks: 1 },
        ...(e.payload.list === "legacy" ? {} : { verificationFollowUp: true }),
      }),
      verifyResult({ goal }, result) {
        const count = catalog.filter(item => item.available).length;
        const ok = result.conclusion === String(count);
        return ok
          ? { status: "verified", summary: goal + " has " + count + " available titles.", reasons: [] }
          : { status: "rejected", summary: "Count mismatch", reasons: ["catalog_count"] };
      },
      followUpRejected({ goal, remaining, verification }) {
        if (!verification.reasons.includes("catalog_count")) return null;
        return remaining
          ? { action: "rework", instructions: "Count only entries marked available." }
          : { action: "review", summary: "The count for " + goal + " still disagrees after one correction.",
              prompt: "Please check the list and decide whether to revise the selection or stop." };
      },
    });
    for (const sink of ["primary", "backup"]) {
      ctx.registerNotifier({ name: sink, async notify(body) {
        if (first && sink === "backup" && body.kind === "review_required") {
          record({ unavailable: body.taskId });
          throw new Error("offline");
        }
        record({ sink, body });
      } });
    }
  },
});

const lists = ["private-first", "private-fixed", "private-wrong"];
export const channels = [{
  source: "library", principalId: "library-host", revision: "r1",
  async start(emit) {
    if (first) for (const list of lists) {
      await emit({ eventId: list, source: "library", kind: "catalog.count",
        occurredAt: "2026-01-01T00:00:00Z", payload: { list } }, "opaque-" + list);
    }
  },
  authorize(target) { return lists.some(list => target.conversationRef === "opaque-" + list); },
  deliver(body) {
    record({ sink: "exclusive", body });
    return body.kind === "review_required" ? "unknown" : "sent";
  },
  receipt(target) {
    record({ lookup: target.deliveryId, first });
    return first ? "unknown" : "sent";
  },
}];
