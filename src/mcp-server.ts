import { randomBytes } from "node:crypto";
import { once } from "node:events";
import { createServer } from "node:http";
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { StreamableHTTPServerTransport } from "@modelcontextprotocol/sdk/server/streamableHttp.js";
import { z } from "zod";
import type { Gates } from "./gates.js";
import type { Role, ToolContext, Turn } from "./types.js";

export type Scope = ToolContext & {
  role: Role;
  delegate?: (task: string) => Promise<unknown>;
  evidence: { name: string; args: unknown; result: unknown }[];
  pending: boolean;
};

function content(value: unknown) {
  const text = typeof value === "string" ? value : JSON.stringify(value ?? null);
  return { content: [{ type: "text" as const, text }] };
}

function serverFor(gates: Gates, scope: Scope) {
  const server = new McpServer({ name: "axon", version: "0.3.0-alpha.1" });
  const { threadId, signal, role, delegate } = scope;
  if (role === "manager" && delegate) {
    server.registerTool("delegate", {
      description: "Assign a bounded task to one worker. Returns its evidence and independent verification.",
      inputSchema: z.strictObject({ task: z.string().trim().min(1) }),
    }, async ({ task }) => {
      signal.throwIfAborted();
      return content(await delegate(task));
    });
  }

  for (const tool of gates.tools.values()) {
    if (tool.access === "forbidden" || (role === "verifier" && tool.access !== "read")) continue;
    const write = tool.access === "write";
    server.registerTool(tool.name, {
      description: write ? "Propose for human approval only. " + tool.description : tool.description,
      inputSchema: tool.parameters,
      annotations: { readOnlyHint: !write },
    }, async args => {
      signal.throwIfAborted();
      if (write && tool.access === "write" && role !== "verifier") {
        scope.pending = true;
        return content(gates.propose(threadId, tool, args));
      }
      if (tool.access !== "read") throw new Error("Access denied");
      const result = await tool.execute(args, { threadId, signal });
      if (result != null && result !== "") scope.evidence.push({ name: tool.name, args, result });
      return content(result);
    });
  }
  return server;
}

// A fresh loopback endpoint and bearer capability bind each turn to one role and thread.
export async function withMcp<T>(gates: Gates, scope: Scope, run: (mcp: Turn["mcp"]) => Promise<T>) {
  const token = randomBytes(32).toString("hex");
  let discovered = false;
  const http = createServer(async (req, res) => {
    if (req.url !== "/mcp" || req.headers.authorization !== "Bearer " + token || req.headers.origin) {
      res.writeHead(403).end();
      return;
    }
    if (req.method !== "POST") {
      res.writeHead(405).end();
      return;
    }
    try {
      const server = serverFor(gates, scope);
      const transport = new StreamableHTTPServerTransport({
        sessionIdGenerator: undefined, enableJsonResponse: true,
      });
      res.on("close", () => { void server.close(); });
      await server.connect(transport);
      const dispatch = transport.onmessage!;
      transport.onmessage = (message, extra) => {
        if ("method" in message && ["tools/list", "tools/call"].includes(message.method)) discovered = true;
        dispatch(message, extra);
      };
      await transport.handleRequest(req, res);
    } catch {
      if (!res.headersSent) res.writeHead(500);
      res.end();
    }
  });
  http.listen(0, "127.0.0.1");
  await once(http, "listening");
  try {
    const addr = http.address();
    if (!addr || typeof addr === "string") throw new Error("MCP port unavailable");
    return await run({ url: `http://127.0.0.1:${addr.port}/mcp`, token, get discovered() { return discovered; } });
  } finally {
    http.close();
    http.closeAllConnections();
  }
}
