import { invoke } from "./process.js";
import type { RuntimeAdapter, Turn } from "./types.js";

export class CodexRuntime implements RuntimeAdapter {
  readonly id = "codex";
  readonly capabilities = { mcp: true, resume: true, sandboxReadOnly: true };

  constructor(private cwd: string, private model?: string, private bin = "codex") {}

  runTurn(turn: Turn) {
    const args = [
      "exec", "--json", "--sandbox", "read-only", "--skip-git-repo-check", "--ignore-user-config",
      "-c", 'approval_policy="never"', "-c", 'web_search="disabled"',
      "-c", "features.shell_tool=false", "-c", "features.apps=false", "-c", "features.plugins=false",
      "-c", "features.hooks=false", "-c", "features.multi_agent=false",
      "-c", `mcp_servers.axon.url=${JSON.stringify(turn.mcp.url)}`,
      "-c", 'mcp_servers.axon.bearer_token_env_var="AXON_MCP_TOKEN"',
      "-c", "mcp_servers.axon.required=true", "-c", "mcp_servers.axon.tool_timeout_sec=600",
    ];
    if (this.model) args.push("--model", this.model);
    if (turn.role !== "manager") args.push("--ephemeral");
    if (turn.sessionId) args.push("resume", turn.sessionId);
    args.push("-");
    return invoke(this.bin, args, this.cwd, turn, (event, reply) => {
      if (event.type === "thread.started") reply.sessionId = String(event.thread_id);
      if (event.type === "turn.failed") throw new Error(JSON.stringify(event.error));
      if (event.type !== "item.completed") return;
      const item = event.item as { type: string; text: string };
      if (item.type === "agent_message") reply.text = item.text;
    });
  }
}
