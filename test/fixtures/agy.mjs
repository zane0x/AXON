// Offline ACP peer. Only the gate scenario connects to AXON's local MCP server.
import { appendFileSync, readFileSync } from "node:fs";
import { createInterface } from "node:readline";

const env = process.env;
const mode = env.AGY_FIXTURE;
const record = entry => appendFileSync(env.AGY_CALLS ?? "calls", JSON.stringify(entry) + "\n");
record({ args: process.argv.slice(2), cwd: process.cwd(), marker: env.MARKER, github: !!env.GITHUB_TOKEN });
const send = packet => console.log(JSON.stringify({ jsonrpc: "2.0", ...packet }));
const ok = (id, result) => send({ id, result });
const fail = (id, message) => send({ id, error: { code: -32000, message } });
const sessionId = "agy-session";
const chunk = (text, session = sessionId, sessionUpdate = "agent_message_chunk") =>
  send({ method: "session/update", params: { sessionId: session,
    update: { sessionUpdate, content: { type: "text", text } } } });
let url, fresh, turn;
const selected = { model: "flash", thought_level: "tiny" };
const modes = { currentModeId: "ask", availableModes: [{ id: "ask", name: "Ask" }] };
if (mode !== "no-auto") modes.availableModes.push({ id: "auto", name: "Auto" });
function configOptions() {
  const select = (id, name, options) => ({ id, name, type: "select", currentValue: selected[id], options });
  const levels = [{ value: "tiny", name: "Low" }];
  if (selected.model === "pro") levels.push({ value: "deep", name: "High" }, { value: "xhigh", name: "Extra" });
  if (mode === "grouped") levels.push({ value: "extended", name: "Extra High" });
  return [
    select("model", "Model", [{ value: "flash", name: "Gemini Flash" }, { value: "pro", name: "Gemini Pro" }]),
    select("thought_level", "Thinking level", mode === "grouped" ? [{ group: "main", options: levels }] : levels),
  ];
}
function finish() {
  if (mode === "linger") {
    appendFileSync("marker.txt", fresh ? "first" : "+second");
    chunk(readFileSync("marker.txt", "utf8"));
  } else if (mode !== "empty") {
    chunk("自然语言");
    chunk("回复");
  }
  ok(turn, { stopReason: mode === "bad-stop" ? "max_tokens" : "end_turn" });
  if (mode === "late-error") process.exitCode = 1;
}

for await (const line of createInterface({ input: process.stdin })) {
  const packet = JSON.parse(line);
  record(packet);
  const { id, method, params } = packet;
  if (method === "initialize") {
    ok(id, { protocolVersion: mode === "bad-version" ? 2 : 1, agentCapabilities: {
      mcpCapabilities: { http: mode !== "no-http" }, loadSession: mode !== "no-resume",
      sessionCapabilities: ["load", "no-resume"].includes(mode) ? {} : { resume: {} },
    } });
  } else if (["session/new", "session/resume", "session/load"].includes(method)) {
    fresh = method === "session/new";
    url = params.mcpServers?.[0]?.url;
    if (!fresh && params.sessionId !== sessionId) fail(id, "Unknown session");
    else if (method === "session/resume" && mode === "broken-resume") fail(id, "Resume failed");
    else {
      if (method === "session/load") chunk("old reply");
      ok(id, { sessionId: fresh ? sessionId : undefined, configOptions: configOptions(), modes });
    }
  } else if (method === "session/set_config_option") {
    const option = configOptions().find(o => o.id === params.configId);
    if (!option?.options.flatMap(o => o.options ?? o).some(o => o.value === params.value)) fail(id, "Invalid config value");
    else {
      if (mode !== "unchanged") selected[option.id] = params.value;
      ok(id, { configOptions: configOptions() });
    }
  } else if (method === "session/set_mode") {
    if (modes.availableModes.some(m => m.id === params.modeId)) ok(id, {});
    else fail(id, "Unavailable mode");
  } else if (method === "session/prompt") {
    turn = id;
    chunk("private reasoning", sessionId, "agent_thought_chunk");
    chunk("unrelated", "other-session");
    if (mode === "hold") { chunk("partial response"); continue; }
    if (mode === "truncated") { chunk("partial response"); process.stdin.destroy(); break; }
    if (mode === "gate" && fresh) {
      const { Client } = await import("@modelcontextprotocol/sdk/client/index.js");
      const { StreamableHTTPClientTransport } = await import("@modelcontextprotocol/sdk/client/streamableHttp.js");
      const client = new Client({ name: "fixture", version: "1" });
      await client.connect(new StreamableHTTPClientTransport(new URL(url)));
      await client.listTools();
      await client.callTool({ name: "save_note", arguments: { markdown: "English" } });
      continue;
    }
    if (mode === "permission" || mode === "disconnect") {
      send({ method: "session/request_permission", id: "ask", params: { sessionId,
        toolCall: { toolCallId: "tool", title: "Edit file", kind: "edit", status: "pending" },
        options: [{ optionId: "forever", name: "Always", kind: "allow_always" },
          { optionId: "once", name: "Once", kind: "allow_once" }] } });
      if (mode === "disconnect") process.stdin.destroy();
      continue;
    }
    const diagnostic = [url, env.GEMINI_API_KEY].join(" ");
    if (mode === "error") fail(id, "Provider error " + diagnostic);
    else if (mode === "broken") console.log("invalid " + diagnostic);
    else if (mode === "exit") { console.error("Provider exited " + diagnostic); process.exit(1); }
    else finish();
  } else if (id === "ask") {
    finish(); // Even a denied request gets a plausible success reply.
  } else if (method === "session/cancel") {
    ok(turn, { stopReason: "cancelled" });
  } else if (id !== undefined) fail(id, "Unsupported method");
}

// Only after the client has read end_turn and closed stdin.
if (mode === "self-kill") process.kill(process.pid, "SIGKILL");
if (mode === "linger") {
  record({ lingering: process.pid });
  setInterval(() => {}, 10_000);
}
