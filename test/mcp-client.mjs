import assert from "node:assert/strict";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";

export const caps = { mcp: true, resume: true, sandboxReadOnly: true };
export const done = (reply, sessionId = "session") => ({ reply, sessionId, status: "completed" });

export async function mcp(turn, fn) {
  const client = new Client({ name: "integration", version: "1" });
  await client.connect(new StreamableHTTPClientTransport(new URL(turn.mcpEndpoint)));
  try {
    const tools = (await client.listTools()).tools.map(t => t.name);
    return await fn(async (name, args = {}, deny = false) => {
      const response = await client.callTool({ name, arguments: args });
      if (deny) return assert.equal(response.isError, true);
      assert.ok(!response.isError, response.content[0].text);
      return response.content[0].text;
    }, tools);
  } finally { await client.close(); }
}

// Exercise worker approval and recovery without granting access to manager memory.
export function noteTool(notes = []) {
  return { name: "save_note", description: "Save a note", roles: ["worker"], access: "write",
    parameters: { type: "object", properties: { markdown: { type: "string" } }, required: ["markdown"] },
    async execute({ markdown }) { notes.push(markdown); return { saved: true }; } };
}
