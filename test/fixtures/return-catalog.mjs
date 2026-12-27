import fs from "node:fs";
import { isDeepStrictEqual } from "node:util";
import { definePlugin, deriveReturnEventId } from "axon/sdk";

const mode = process.env.CATALOG_MODE;
const record = item => fs.appendFileSync("catalog.log", JSON.stringify(item) + "\n");

// Preauthorized independently of the incoming commands. The negative controls
// change just the approved ID for films and just the payload for books.
const approved = ["books", "films"].map(source => {
  const issuer = { source, principalId: "operator-" + source };
  return {
    eventId: deriveReturnEventId(issuer, mode === "wrong-approval" && source === "films" ? "8" : "7"),
    dedupKey: deriveReturnEventId(issuer, "request-7"),
    source, occurredAt: "2026-01-01T00:00:00Z", kind: "catalog.request",
    payload: { text: source, redirect: "ignore" },
  };
});

export default definePlugin({
  name: "catalog",
  register(ctx) {
    for (const sink of ["one", "two"]) {
      ctx.registerNotifier({ name: sink, async notify(body) { record({ sink, body }); } });
    }
    ctx.registerWorkPlugin({
      name: "lookup",
      matches({ eventId, dedupKey, source, occurredAt, kind, payload }) {
        if (kind === "catalog.public") return source === "books" && eventId === "7";
        const command = { eventId, dedupKey, source, occurredAt, kind, payload };
        return approved.some(expected => isDeepStrictEqual(command, expected));
      },
      deriveGroupKey: () => "thread-7",
      createInitialPlan: event => ({
        title: "Lookup", goal: event.payload.text, phase: "lookup",
        authScope: { mode: "read_only", allowedResources: [], allowedActions: [], forbiddenActions: [] },
        context: { event }, deliverableSpec: { outputFormat: "list" },
      }),
      onEvent: (_ctx, event) => ({ action: "update_input", substantive: true, summary: event.payload.text }),
      verifyResult: (_ctx, result) => ({
        status: result.evidence.length ? "verified" : "needs_review", summary: "Checked catalog", reasons: [],
      }),
    });
  },
});

function receiver(source) {
  const ref = "opaque-" + source;
  let timer;
  return {
    source, principalId: mode === "replaced" ? "replacement" : "operator-" + source,
    revision: mode === "revised" ? "rev-2" : "rev-1",
    async start(emit) {
      if (!["first", "replay", "wrong-approval", "retry-ignored"].includes(mode)) return;
      const send = (eventId, kind, text) => emit({
        eventId, dedupKey: "request-" + eventId, source, kind, occurredAt: "2026-01-01T00:00:00Z",
        subscriptionKey: "thread-7", payload: { text, redirect: "ignore" },
      }, ref);
      await send("7", "catalog.request", mode === "wrong-approval" && source === "books" ? "changed" : source);
      if (mode === "wrong-approval" || mode === "retry-ignored") return;
      if (source === "books") {
        const amend = () => send("2", "correction", "Include years");
        if (mode === "replay") await amend();
        else timer = setInterval(async () => {
          if (!fs.existsSync("amend-books")) return;
          clearInterval(timer);
          await amend();
        }, 10);
      }
    },
    stop() { clearInterval(timer); },
    authorize(target) {
      return target.conversationRef === ref &&
        !(mode === "first" && source === "books" && target.kind === "result_ready");
    },
    deliver(body) {
      record({ receiver: source, body });
      if (mode === "interrupt") process.kill(process.pid, "SIGKILL");
      return "sent";
    },
    receipt(target) {
      record({ lookup: target.deliveryId });
      return mode === "resolve" ? "sent" : "unknown";
    },
  };
}

export const channels = [receiver("books"), receiver("films")];
