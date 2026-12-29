import { existsSync, mkdtempSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { homedir } from "node:os";
import { join, resolve } from "node:path";
import { invoke } from "./process.js";
import type { RuntimeAdapter, Turn } from "./types.js";

export class PiRuntime implements RuntimeAdapter {
  readonly id = "pi";
  readonly capabilities = { mcp: true, resume: true, sandboxReadOnly: true };

  constructor(private cwd: string, private model?: string, private bin = "pi") {}

  async runTurn(turn: Turn) {
    const dir = mkdtempSync(resolve(this.cwd, "pi-"));
    try {
      const home = process.env.PI_CODING_AGENT_DIR ?? join(homedir(), ".pi", "agent");
      for (const file of ["auth.json", "models.json"]) {
        const path = resolve(home, file);
        if (existsSync(path)) symlinkSync(path, join(dir, file));
      }
      const axon = {
        url: turn.mcp.url, headers: { Authorization: "Bearer ${AXON_MCP_TOKEN}" },
        exposure: "direct", timeout: 600,
      };
      writeFileSync(join(dir, "mcp.json"), JSON.stringify({ mcpServers: { axon } }));
      const args = [
        "--print", "--mode", "json", "--no-approve", "--no-extensions", "--extension", "builtin:mcp",
        "--no-skills",
        "--no-prompt-templates", "--no-context-files", "--no-builtin-tools", "--tools", "mcp__axon__*",
        "--agent-dir", dir, "--session-dir", resolve(this.cwd, "pi-sessions"),
      ];
      if (this.model) args.push("--model", this.model);
      if (turn.role !== "manager") args.push("--no-session");
      if (turn.sessionId) args.push("--session", turn.sessionId);
      const result = await invoke(this.bin, args, this.cwd, turn, (event, reply) => {
        if (event.type === "session") reply.sessionId = String(event.id);
        if (event.type !== "message_end") return;
        const msg = event.message as {
          role: string; errorMessage?: string; content: { type: string; text: string }[];
        };
        if (msg.role !== "assistant") return;
        if (msg.errorMessage) throw new Error(msg.errorMessage);
        reply.text = msg.content.filter(part => part.type === "text").map(part => part.text).join("");
      });
      // Pi may continue with no tools after an MCP startup failure.
      if (turn.mcp.discovered === false) throw new Error("Pi did not discover AXON tools");
      return result;
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  }
}
