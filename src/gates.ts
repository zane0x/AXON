import { createHash, randomUUID } from "node:crypto";
import { AjvJsonSchemaValidator } from "@modelcontextprotocol/sdk/validation/ajv";
import type { Store, Gate } from "./store.js";
import type { ToolPlugin } from "./types.js";

export type Proposal = { status: "pending_gate"; gateId: string; summary: string };
export type Context = Parameters<ToolPlugin["execute"]>[1];

// Parse only an entire human reply. The channel still binds the decision to an owned gate.
export function parseGateDecision(text: string, pendingCount: number): { approve: boolean; index: number } | undefined {
  if (!Number.isSafeInteger(pendingCount) || pendingCount < 1) return;
  const answer = text.trim().replace(/[。.！!？?]+$/u, "").trimEnd();
  const match = /^(?:(确认|好|好的|行|可以|允许|同意|批准|通过|ok|yes|y|approve)|拒绝|取消|不行|不要|不同意|算了|no|n|reject|cancel)(?:[ \t]+([1-9]\d*))?$/i.exec(answer);
  if (!match || (pendingCount > 1 && !match[2])) return;
  const n = Number(match[2] ?? 1);
  if (n <= pendingCount) return { approve: !!match[1], index: n - 1 };
}

export class Gates {
  readonly hasNoticeTool: boolean;
  readonly tools = new Map<string, ToolPlugin>();
  onDecision?: (gate: Gate, state: string, result: unknown) => void;
  private validator = new AjvJsonSchemaValidator();

  constructor(
    private store: Store,
    plugins: ToolPlugin[],
    private notify: (gate: Gate) => unknown,
    private report: (error: unknown) => void = console.error,
  ) {
    this.hasNoticeTool = plugins.some(tool => tool.name === "notify_user");
    for (const tool of plugins) {
      if (this.tools.has(tool.name) || ["delegate", "request_attention"].includes(tool.name)) {
        throw new Error("Reserved or duplicate tool");
      }
      if (tool.access === "forbidden") continue;
      if (tool.parameters.type !== "object") throw new Error("Tool parameters must be an object JSON Schema");
      this.validator.getValidator(tool.parameters);
      this.tools.set(tool.name, tool);
    }
  }

  validate(tool: ToolPlugin, args: Record<string, unknown>) {
    const result = this.validator.getValidator(tool.parameters)(args);
    if (!result.valid) throw new Error(result.errorMessage);
  }

  // The host authorized this exact personal action. Persist the claim before invoking the tool.
  async authorized(seq: number, ctx: Context, tool: ToolPlugin, input: Record<string, unknown>) {
    if (tool.access !== "write" || this.tools.get(tool.name) !== tool) throw new Error("Access denied");
    this.validate(tool, input);
    const { threadId, userId } = ctx;
    const args = JSON.stringify(input);
    const id = "personal-" + createHash("sha256").update(JSON.stringify([seq, tool.name, args])).digest("hex");
    const db = this.store.db;
    const previous = db.prepare("SELECT state,result FROM pending_gates WHERE id=? AND threadId=? AND userId=?")
      .get(id, threadId, userId) as { state: string; result: string } | undefined;
    if (previous?.state === "executed") return JSON.parse(previous.result).result;
    if (previous || this.store.pending(threadId).some(g => g.userId === userId && g.name === tool.name && g.args === args)) {
      throw new Error("Action already pending or uncertain");
    }
    db.prepare(`INSERT INTO pending_gates (id,threadId,userId,name,args,summary,state)
      VALUES (?,?,?,?,?,?,'running')`).run(id, threadId, userId, tool.name, args,
      tool.summarizeAction?.(input) ?? tool.description);
    const finish = db.prepare("UPDATE pending_gates SET state=?,result=? WHERE id=? AND state='running'");
    try {
      const result = await tool.execute(input, ctx);
      finish.run("executed", JSON.stringify({ result }), id);
      return result;
    } catch (error) {
      finish.run("uncertain", JSON.stringify({ result: String(error) }), id);
      throw error;
    }
  }

  propose(ctx: Context, tool: ToolPlugin, input: Record<string, unknown>, onGate?: (gate: Proposal) => void): Proposal {
    if (tool.access !== "write" || this.tools.get(tool.name) !== tool) throw new Error("Access denied");
    this.validate(tool, input);
    const { threadId, userId } = ctx;
    const args = JSON.stringify(input);
    const summary = tool.summarizeAction?.(input) ?? tool.description;
    const gate = this.store.db.transaction(() => {
      this.store.goal(threadId);
      this.store.db.prepare(`INSERT OR IGNORE INTO pending_gates
        (id,threadId,userId,name,args,summary,state) VALUES (?,?,?,?,?,?,'pending')`)
        .run(randomUUID(), threadId, userId, tool.name, args, summary);
      const row = this.store.db.prepare(`SELECT * FROM pending_gates
        WHERE threadId=? AND userId=? AND name=? AND args=? AND state='pending'`)
        .get(threadId, userId, tool.name, args) as Gate;
      onGate?.({ status: "pending_gate", gateId: row.id, summary: row.summary });
      return row;
    })();
    // Only enqueue delivery here. Even an offline channel must never hold an MCP request open.
    void Promise.resolve().then(() => this.notify(gate)).catch(this.report);
    return { status: "pending_gate", gateId: gate.id, summary: gate.summary };
  }

  // Only the human channel has this capability. An MCP client cannot approve its own call.
  async decide(thread: string, id: string, approve: boolean, userId = "local") {
    const gate = this.store.pending(thread).find(g => g.id === id && g.userId === userId);
    if (!gate) throw new Error("Unknown or already handled gate");
    if (!approve) return this.complete(gate, "rejected");
    const tool = this.tools.get(gate.name);
    if (tool?.access !== "write") throw new Error("Tool unavailable or access changed");
    const args = JSON.parse(gate.args);
    this.validate(tool, args);
    if ((tool.summarizeAction?.(args) ?? tool.description) !== gate.summary) {
      throw new Error("Action changed. Reject and request again.");
    }
    const claimed = this.store.db.prepare(`UPDATE pending_gates SET state='running'
      WHERE threadId=? AND userId=? AND id=? AND state='pending'`).run(thread, userId, id);
    if (!claimed.changes) throw new Error("Gate already claimed");
    let result;
    try {
      result = await tool.execute(args, { threadId: thread, userId, goalId: thread });
    } catch (error) {
      return this.complete(gate, "uncertain", String(error));
    }
    this.complete(gate, "executed", result);
  }

  recover() {
    const interrupted = this.store.db.prepare("SELECT * FROM pending_gates WHERE state='running'").all() as Gate[];
    for (const gate of interrupted) this.complete(gate, "uncertain", "Check external state before retrying.");
  }

  private complete(gate: Gate, state: string, result?: unknown) {
    const { id, name, threadId, userId } = gate;
    const text = JSON.stringify({ gateId: id, name, state, result });
    this.store.db.transaction(() => {
      const changed = this.store.db.prepare(`UPDATE pending_gates SET state=?, result=?
        WHERE id=? AND state=?`).run(state, text, id, state === "rejected" ? "pending" : "running");
      if (!changed.changes) throw new Error("Gate already handled");
      this.onDecision?.(gate, state, result);
      this.store.enqueue("gate", { threadId, userId, dedupKey: id, text }, "L2_INTERRUPT");
    })();
  }
}
