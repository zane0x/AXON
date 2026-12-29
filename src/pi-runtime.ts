import { randomUUID } from "node:crypto";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { existsSync, mkdtempSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { homedir } from "node:os";
import { join, resolve } from "node:path";
import { invoke } from "./process.js";
import type { Turn } from "./mcp-server.js";
import type { RuntimeAdapter } from "./types.js";

export interface PiOptions {
  binary?: string;
  args?: string[];
  env?: Record<string, string>;
  model?: string;
}

// Plain built-in names in --tools do not restrict MCP. Enumerate only this turn's endpoint.
async function names(endpoint: string, signal?: AbortSignal) {
  const client = new Client({ name: "axon-pi", version: "0.3.0-alpha.4" });
  try {
    await client.connect(new StreamableHTTPClientTransport(new URL(endpoint)), { signal });
    const { tools } = await client.listTools({}, { signal });
    const names = tools.map(({ name }) => "mcp__axon__" + name.replace(/[^a-zA-Z0-9_]/g, "_"));
    if (new Set(names).size !== names.length) throw new Error("Ambiguous Pi MCP tool names");
    return names;
  } finally { await client.close(); }
}

export class PiRuntime implements RuntimeAdapter {
  readonly id = "pi";
  readonly capabilities = { mcp: true, resume: true, sandboxReadOnly: true };

  constructor(private options: PiOptions = {}) {}

  async runTurn(input: Turn) {
    const cwd = resolve(input.cwd ?? process.cwd());
    const env: NodeJS.ProcessEnv = { ...process.env, ...this.options.env };
    for (const key of ["GH_TOKEN", "GITHUB_TOKEN", "GH_ENTERPRISE_TOKEN", "GITHUB_ENTERPRISE_TOKEN", "AXON_PI_ENV"]) {
      delete env[key];
    }
    const dir = mkdtempSync(join(cwd, "pi-"));
    try {
      const home = env.PI_CODING_AGENT_DIR ?? join(homedir(), ".pi", "agent");
      for (const file of ["auth.json", "models.json"]) {
        const path = resolve(home, file);
        if (existsSync(path)) symlinkSync(path, join(dir, file));
      }
      const args = [...this.options.args ?? []];
      if (args.some(arg => /^(--(extension|tools|agent-dir|approve|session-dir)|-e|-t|-a)(=|$)/.test(arg))) {
        throw new Error("Pi tool and sandbox flags are reserved for AXON");
      }
      args.push("--print", "--mode", "json", "--no-approve", "--no-extensions", "--no-skills",
        "--no-prompt-templates", "--no-context-files", "--no-builtin-tools",
        "--agent-dir", dir, "--session-dir", resolve(cwd, "pi-sessions"));
      const allow = input.mcpEndpoint ? await names(input.mcpEndpoint, input.signal) : [];
      if (allow.length) {
        const axon = { url: input.mcpEndpoint, exposure: "direct", timeout: 600 };
        writeFileSync(join(dir, "mcp.json"), JSON.stringify({ mcpServers: { axon } }), { mode: 0o600 });
        args.push("--extension", "builtin:mcp", "--tools", allow.join(","));
      } else {
        args.push("--no-tools", "--no-mcp");
      }
      const model = this.options.model;
      if (model) args.push("--model", model);
      if (input.systemPrompt) args.push("--system-prompt", input.systemPrompt);
      for (const skill of input.skills ?? []) args.push("--skill", skill);
      if (input.role === "worker" && input.sessionId) args.push("--session-id", input.sessionId);
      else if (input.role !== "manager") args.push("--no-session");
      else if (input.sessionId) args.push("--session", input.sessionId);
      else if (!args.some(arg => arg === "--session-id" || arg.startsWith("--session-id="))) {
        args.push("--session-id", randomUUID());
      }
      return await invoke(this.options.binary ?? "pi", args, cwd, env, input);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  }
}
