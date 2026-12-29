import { cli, settings } from "axon";
import { thread, tools } from "./github.mjs";
import { watch, snapshotWorker } from "./monitor.mjs";

const pi = settings();
// Pi handles provider selection and inference. Keep GitHub credentials in the host.
if (process.env.LLM_API_KEY && (!pi.model || pi.model.startsWith("openai/"))) {
  pi.env.OPENAI_API_KEY ??= process.env.LLM_API_KEY;
  pi.model ??= "openai/gpt-4.1-mini";
}
const seconds = Number(process.env.AXON_POLL_SECONDS ?? 0);
await cli(thread, tools, pi, {
  triggers: seconds === 0 ? [] : [watch(seconds)],
  workers: [snapshotWorker(pi)],
});
