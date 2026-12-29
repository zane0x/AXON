import { randomUUID } from "node:crypto";
import type { Store, Gate } from "./store.js";
import type { ToolPlugin } from "./types.js";

export class Gates {
  readonly tools = new Map<string, ToolPlugin>();

  constructor(private store: Store, plugins: ToolPlugin[], private notify: (gate: Gate) => void) {
    for (const tool of plugins) {
      if (this.tools.has(tool.name) || tool.name === "delegate") throw new Error("Reserved or duplicate tool");
      this.tools.set(tool.name, tool);
    }
  }

  propose(thread: string, tool: ToolPlugin, input: Record<string, unknown>) {
    const args = JSON.stringify(input);
    const summary = tool.summarizeAction?.(input) ?? tool.description;
    this.store.goal(thread);
    this.store.db.prepare(`INSERT OR IGNORE INTO pending_gates
      (id,threadId,name,args,summary,state) VALUES (?,?,?,?,?,'pending')`)
      .run(randomUUID(), thread, tool.name, args, summary);
    const gate = this.store.pending(thread).find(g => g.name === tool.name && g.args === args)!;
    this.notify(gate);
    return { state: "pending", id: gate.id, instruction: "Wait for human confirmation. No write performed." };
  }

  // Called only by the trusted human channel. Never register this as an MCP tool.
  async decide(thread: string, id: string, approve: boolean, signal: AbortSignal) {
    const gate = this.store.pending(thread).find(g => g.id === id);
    if (!gate) throw new Error("Unknown or already handled gate");
    if (!approve) return this.complete(gate, "rejected");
    const tool = this.tools.get(gate.name);
    if (tool?.access !== "write") throw new Error("Tool unavailable or access changed");
    const args = tool.parameters.parse(JSON.parse(gate.args));
    if (JSON.stringify(args) !== gate.args || (tool.summarizeAction?.(args) ?? tool.description) !== gate.summary) {
      throw new Error("Tool arguments or action changed. Reject and request again.");
    }
    signal.throwIfAborted();
    const claimed = this.store.db.prepare(`UPDATE pending_gates SET state='running'
      WHERE threadId=? AND id=? AND state='pending'`).run(thread, id);
    if (!claimed.changes) throw new Error("Gate already claimed");
    let result;
    try {
      result = await tool.execute(args, { threadId: thread, signal });
    } catch (error) {
      return this.complete(gate, "uncertain", String(error));
    }
    this.complete(gate, "executed", result);
  }

  // A process may have died between an external write and its receipt. Never replay it.
  recover() {
    const interrupted = this.store.db.prepare("SELECT * FROM pending_gates WHERE state='running'").all() as Gate[];
    for (const gate of interrupted) this.complete(gate, "uncertain", "Check external state before retrying.");
  }

  private complete(gate: Gate, state: string, result?: unknown) {
    const { id, name, threadId } = gate;
    const text = JSON.stringify({ id, name, state, result });
    this.store.db.transaction(() => {
      const changed = this.store.db.prepare(`UPDATE pending_gates SET state=?, result=?
        WHERE id=? AND state=?`).run(state, text, id, state === "rejected" ? "pending" : "running");
      if (!changed.changes) throw new Error("Gate already handled");
      this.store.enqueue("gate", { threadId, dedupKey: id, text }, "L2_INTERRUPT");
    })();
  }
}
