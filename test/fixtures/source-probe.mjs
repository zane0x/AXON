import { appendFileSync, existsSync } from "node:fs";
import { definePlugin } from "axon/sdk";
import catalog from "./catalog-source.mjs";

const mode = process.env.PROBE_MODE;
const mark = entry => appendFileSync("source-trace", entry + "\n");
const secret = "synthetic-private-value";
let timer, send, release;

export default definePlugin({
  name: "probe",
  register(ctx) {
    mark("register");
    ctx.registerSource({
      name: "first", start() { mark("first"); }, stop() { mark("first-stop"); },
    });
    catalog.register({
      ...ctx,
      registerSource(source) {
        ctx.registerSource({
          name: source.name,
          async start(emit) {
            mark("start");
            send = emit;
            if (mode === "blocked") return new Promise(resolve => { release = resolve; });
            if (mode === "failed") throw new Error(secret);
            await source.start(async event => {
              if (mode === "drain" && event.kind === "reply") {
                timer = setInterval(() => {
                  if (!existsSync("reply-now")) return;
                  clearInterval(timer);
                  void emit(event).then(() => mark("drained"), () => mark("lost"));
                }, 10);
                return;
              }
              await emit(event);
              mark("ack");
            });
            try { await emit({ source: this.name, payload: { secret } }); mark("invalid-accepted"); }
            catch { mark("invalid-rejected"); }
          },
          async stop() {
            mark("stop");
            clearInterval(timer);
            try {
              await send({ source: this.name, eventId: "late", occurredAt: "2026-01-01T00:00:00Z",
                kind: "request", payload: { text: secret } });
              mark("late-accepted");
            } catch { mark("late-rejected"); }
            if (release) setTimeout(release, 40);
            if (mode === "failed") throw new Error(secret);
          },
        });
        if (mode === "duplicate") ctx.registerSource(source);
      },
      registerWorkPlugin(work) {
        ctx.registerWorkPlugin({
          ...work,
          createInitialPlan(event) {
            mark("plan");
            if (mode === "pending") throw new Error(secret);
            return work.createInitialPlan(event);
          },
          async onEvent(task, event) {
            if (mode === "drain") {
              mark("in-flight");
              await new Promise(resolve => { release = resolve; });
            }
            return work.onEvent(task, event);
          },
        });
      },
    });
  },
});
