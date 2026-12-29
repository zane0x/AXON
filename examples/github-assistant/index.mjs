import { cli, settings } from "axon";
import { thread, tools } from "./github.mjs";

const pi = settings();
// Pi handles provider selection and inference. Keep GitHub credentials in the host.
if (process.env.LLM_API_KEY && (!pi.model || pi.model.startsWith("openai/"))) {
  pi.env.OPENAI_API_KEY ??= process.env.LLM_API_KEY;
  pi.model ??= "openai/gpt-4.1-mini";
}
await cli(thread, tools, pi);
