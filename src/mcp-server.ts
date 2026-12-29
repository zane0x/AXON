import { randomBytes } from "node:crypto";
import { once } from "node:events";
import { createServer } from "node:http";
import { Server } from "@modelcontextprotocol/sdk/server/index.js";
import { StreamableHTTPServerTransport } from "@modelcontextprotocol/sdk/server/streamableHttp.js";
import { CallToolRequestSchema, ListToolsRequestSchema } from "@modelcontextprotocol/sdk/types.js";
import { z } from "zod";
import type { Gates, Proposal, Context } from "./gates.js";
import type { RuntimeAdapter } from "./types.js";

export type Turn = Parameters<RuntimeAdapter["runTurn"]>[0];
export type Reply = Awaited<ReturnType<RuntimeAdapter["runTurn"]>>;
export type Scope = {
  ctx: Context;
  role: Turn["role"];
  signal: AbortSignal;
  delegate?: (task: string) => Promise<unknown>;
  evidence: { name: string; args: unknown; result: unknown }[];
  pending?: Proposal;
  discoveries?: number;
};

function content(value: unknown) {
  const text = typeof value === "string" ? value : JSON.stringify(value ?? null);
  return { content: [{ type: "text" as const, text }] };
}

const assignment = z.strictObject({ task: z.string().trim().min(1) });

function serverFor(gates: Gates, scope: Scope) {
  const server = new Server({ name: "axon", version: "0.3.0-alpha.2" }, { capabilities: { tools: {} } });
  const { ctx, signal, role, delegate } = scope;
  const allowed = [...gates.tools.values()].filter(t =>
    t.access === "read" || (role !== "verifier" && t.access === "write"));
  server.setRequestHandler(ListToolsRequestSchema, async () => {
    scope.discoveries = (scope.discoveries ?? 0) + 1;
    const tools = allowed.map(tool => ({
      name: tool.name,
      description: tool.access === "write" ? "Request human approval. " + tool.description : tool.description,
      inputSchema: tool.parameters,
      annotations: { readOnlyHint: tool.access === "read" },
    }));
    if (role === "manager" && delegate) tools.push({
      name: "delegate", description: "Assign a task to one worker for independent verification.",
      inputSchema: z.toJSONSchema(assignment), annotations: { readOnlyHint: false },
    });
    return { tools };
  });

  server.setRequestHandler(CallToolRequestSchema, async ({ params }) => {
    try {
      signal.throwIfAborted();
      if (scope.pending) throw new Error("Turn has ended for human confirmation");
      const args = params.arguments ?? {};
      if (params.name === "delegate" && role === "manager" && delegate) {
        return content(await delegate(assignment.parse(args).task));
      }
      const tool = allowed.find(t => t.name === params.name);
      if (!tool) throw new Error("Access denied");
      if (tool.access === "write" && role !== "verifier") {
        scope.pending = gates.propose(ctx, tool, args);
        return { ...content(scope.pending), structuredContent: scope.pending };
      }
      if (tool.access !== "read") throw new Error("Access denied");
      gates.validate(tool, args);
      const result = await tool.execute(args, ctx);
      if (result != null && result !== "") scope.evidence.push({ name: tool.name, args, result });
      return content(result);
    } catch (error) {
      return { ...content(String(error)), isError: true };
    }
  });
  return server;
}

// The opaque endpoint is scoped to one role, thread and turn. Never log it.
export async function withMcp<T>(gates: Gates, scope: Scope, run: (endpoint: string) => Promise<T>) {
  const path = "/mcp/" + randomBytes(32).toString("hex");
  const http = createServer(async (req, res) => {
    if (req.url !== path || req.headers.origin) {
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
    return await run(`http://127.0.0.1:${addr.port}${path}`);
  } finally {
    http.close();
    http.closeAllConnections();
  }
}
