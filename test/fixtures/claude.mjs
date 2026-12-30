// Offline stand-in for Claude's stream-json protocol. Only the loopback MCP call is real.
import { appendFileSync, readFileSync, statSync } from "node:fs";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";

const args = process.argv.slice(2);
const flag = name => args.includes(name) ? args[args.indexOf(name) + 1] : undefined;
const prompt = readFileSync(0, "utf8");
const path = flag("--mcp-config");
const servers = path && JSON.parse(readFileSync(path, "utf8")).mcpServers;
const url = servers?.axon.url;
const key = url?.split("/").at(-1);
const resume = flag("--resume");
const session_id = resume || flag("--session-id") || "first-session";
const emit = event => console.log(JSON.stringify({ session_id, ...event }));
appendFileSync("calls", JSON.stringify({
  args, prompt, marker: process.env.MARKER, github: !!process.env.GITHUB_TOKEN,
  mode: path && (statSync(path).mode & 0o777), names: servers && Object.keys(servers),
  transport: servers?.axon.type, leaked: key && args.some(arg => arg.includes(key)),
}) + "\n");

if (prompt === "missing" && resume) {
  emit({ type: "result", subtype: "error_during_execution", is_error: true, num_turns: 0,
    startup_failure_reason: "resume_target_not_found", errors: ["No conversation found"] });
  process.exit(1);
}
const status = prompt === "disconnected" ? "failed" : "connected";
emit({ type: "system", subtype: "init", mcp_servers: url ? [{ name: "axon", status }] : [] });
const delay = () => new Promise(resolve => setTimeout(resolve, 30000));
if (prompt.includes("make proposal")) {
  const client = new Client({ name: "test", version: "1" });
  await client.connect(new StreamableHTTPClientTransport(new URL(url)));
  await client.listTools();
  await client.callTool({ name: "remember", arguments: { markdown: "English" } });
  await delay(); // No tool result on stdout. The host must interrupt on the actual MCP proposal.
}
if (prompt === "external") {
  emit({ type: "assistant", message: { content: [{ type: "tool_use", name: "mcp__axon__remember", id: "call" }] } });
  const content = JSON.stringify({ status: "pending_gate", gateId: "g", summary: "Confirm" });
  emit({ type: "user", message: { content: [{ type: "tool_result", tool_use_id: "call", content }] } });
  await delay();
}
if (prompt === "sleep") await delay();
const diagnostic = [url, key, process.env.ANTHROPIC_API_KEY].join(" ");
if (prompt === "exit") { console.error("provider error " + diagnostic); process.exit(1); }
if (prompt === "broken") { console.log("invalid " + diagnostic); process.exit(0); }
if (prompt === "failed") {
  emit({ type: "result", is_error: true, errors: ["turn failed " + diagnostic] });
  process.exit(1);
}
emit({ type: "assistant", message: { content: [{ type: "text", text: "progress" }] } });
emit({ type: "result", subtype: "success", is_error: false, result: url ? "reply " + diagnostic : "自然语言回复" });
