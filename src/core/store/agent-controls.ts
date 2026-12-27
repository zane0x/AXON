import type Database from "better-sqlite3";
import type { AgentAction, AgentMessage, AgentReceipt } from "../../sdk/super-agent.js";

export interface WithdrawalProof {
  taskId: string;
  inputVersion: number;
  attemptId?: string;
  workerId?: string;
  cancelId?: string;
  held?: boolean;
}

export interface AgentControl extends WithdrawalProof {
  input: AgentMessage | AgentAction;
  root: string;
  revision: string;
  policyRevision: string;
  choiceId?: string;
  confirmed?: boolean;
  consumed?: boolean;
  outcome?: AgentReceipt;
}

// Control inputs share the source's ID namespace. A unique task fence
// survives changes of adapter and cannot be undone by a late Worker event.
export class SqliteAgentControls {
  constructor(private readonly db: Database.Database) {
    db.exec(`
      CREATE TABLE IF NOT EXISTS agent_controls (
        source TEXT NOT NULL, local_id TEXT NOT NULL, choice_id TEXT UNIQUE,
        current_question TEXT UNIQUE, withdrawn_task TEXT UNIQUE, body TEXT NOT NULL, PRIMARY KEY(source, local_id)
      );
    `);
  }

  read(source: string, id: string): AgentControl | undefined {
    const body = this.db.prepare("SELECT body FROM agent_controls WHERE source = ? AND local_id = ?")
      .pluck().get(source, id);
    if (typeof body === "string") return JSON.parse(body);
  }

  choice(source: string, deliveryId: string): AgentControl | undefined {
    const body = this.db.prepare("SELECT body FROM agent_controls WHERE source = ? AND choice_id = ?")
      .pluck().get(source, deliveryId);
    if (typeof body === "string") return JSON.parse(body);
  }

  withdrawn(taskId: string): AgentControl | undefined {
    const body = this.db.prepare("SELECT body FROM agent_controls WHERE withdrawn_task = ?")
      .pluck().get(taskId);
    if (typeof body === "string") return JSON.parse(body);
  }

  insert(source: string, row: AgentControl) {
    // Only the newest offer for a particular confirmed question is live.
    const question = row.choiceId && row.input.inReplyTo;
    if (question) this.db.prepare(`UPDATE agent_controls SET current_question = NULL,
      body = json_set(body, '$.consumed', json('true')) WHERE current_question = ?`).run(question);
    this.db.prepare(`INSERT INTO agent_controls (source,local_id,choice_id,current_question,withdrawn_task,body)
      VALUES (?, ?, ?, ?, ?, ?)`).run(source, row.input.id, row.choiceId ?? null, question ?? null,
      row.input.kind === "withdraw" || row.input.kind === "correction" ? row.taskId : null, JSON.stringify(row));
  }

  advance(source: string, row: AgentControl, patch: Pick<AgentControl, "confirmed" | "consumed" | "outcome">) {
    const updated = this.db.prepare(`UPDATE agent_controls SET body = ?
      WHERE source = ? AND local_id = ? AND body = ?`).run(
      JSON.stringify({ ...row, ...patch }), source, row.input.id, JSON.stringify(row));
    if (updated.changes !== 1) throw new Error("Stale private action");
  }
}
