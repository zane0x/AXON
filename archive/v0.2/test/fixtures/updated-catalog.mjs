import fs from "node:fs";
import { createActionableNotificationPolicy, definePlugin } from "axon/sdk";

const first = process.env.REVIEW_MODE === "first";
const record = item => fs.appendFileSync("review.log", JSON.stringify(item) + "\n");
const catalog = ["red", "blue", "blue", "green"];
const groups = new Map([["count only blue items", "blue"], ["count only red items", "red"]]);

export default definePlugin({
  name: "updated-catalog",
  register(ctx) {
    ctx.registerNotificationPolicy(createActionableNotificationPolicy());
    ctx.registerWorkPlugin({
      name: "count", matches: e => e.kind === "count", deriveGroupKey: () => undefined,
      createInitialPlan: e => ({
        title: e.payload.thread, goal: "count all items", phase: "count", context: { shelf: "west" },
        authScope: { mode: "read_only", allowedResources: [], allowedActions: [], forbiddenActions: [] },
        deliverableSpec: { outputFormat: "text" }, reworkPolicy: { affinity: "none", maxReworks: 1 },
        ...(e.payload.thread.endsWith("legacy") ? {} : { verificationFollowUp: true }),
      }),
      onEvent: (_, e) => ({ action: "update_input", substantive: true, summary: e.payload.text }),
      verifyResult({ context, inputVersion, title, taskId }, result) {
        const group = groups.get(context.subscriptionEvents?.at(-1)?.summary);
        const count = catalog.filter(item => item === group).length;
        record({ checked: taskId, inputVersion, group, count });
        if (!group || context.shelf !== "west" || result.inputVersion !== inputVersion) {
          return { status: "needs_review", summary: "Unknown scope", reasons: [] };
        }
        return result.conclusion === String(count)
          ? { status: "verified", summary: group + " count is " + count, reasons: [] }
          : { status: "rejected", summary: "Wrong count", reasons: [group, title] };
      },
      followUpRejected({ inputVersion, verification, remaining }) {
        const [group, title] = verification.reasons;
        if (![2, 3].includes(inputVersion) || !["blue", "red"].includes(group) ||
            title.endsWith("denied") || (!first && title === "shared-expired")) return null;
        return remaining
          ? { action: "rework", instructions: "Recount the requested group." }
          : { action: "review", summary: "Check the " + group + " count.", prompt: "Confirm the group or stop." };
      },
    });
    for (const sink of ["primary", "backup", ...(first ? [] : ["new"])]) {
      ctx.registerNotifier({ name: sink, async notify(body) {
        if (first && sink === "backup" && body.kind === "review_required") throw new Error("offline");
        record({ sink, body });
      } });
    }
  },
});

// A synthetic local thread source, independent of the worker connection.
let timer;
export const channels = [{
  source: "library", principalId: "library-host", revision: "r1",
  start(emit) {
    if (!first) return;
    timer = setInterval(async () => {
      if (!fs.existsSync("thread.json")) return;
      const event = JSON.parse(fs.readFileSync("thread.json", "utf8"));
      fs.unlinkSync("thread.json");
      await emit(event, "opaque-" + event.payload.thread);
    }, 10);
  },
  stop() { clearInterval(timer); },
  authorize(target) {
    if (target.kind === "review_required") record({ scope: target.taskId, version: target.inputVersion });
    return target.conversationRef.startsWith("opaque-private-") &&
      !(target.conversationRef.endsWith("expired") && target.kind === "review_required");
  },
  deliver(body) {
    record({ sink: "exclusive", body });
    return body.kind === "review_required" ? "unknown" : "sent";
  },
  receipt(target) {
    if (!first) record({ lookup: target.deliveryId, version: target.inputVersion });
    return first ? "unknown" : "sent";
  },
}];
