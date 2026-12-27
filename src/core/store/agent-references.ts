import type Database from "better-sqlite3";
import { ConversationJournalStore } from "../../sdk/conversation-journal.js";
import { conversationDigest } from "../../sdk/conversation-reference.js";
import type { AgentReferences } from "./agent-inbox.js";

interface Binding {
  source: string;
  id: string;
  sequence: number;
  fingerprint: string;
  expiresAt: number;
  confirmed: string | null;
  consumer: string | null;
  resolved: number;
}

// The journal owns the ordered, expiring references. This index binds a
// delivery to its immutable inbox input and, for a question, its one answer.
export class SqliteAgentReferences implements AgentReferences {
  private readonly journal: ConversationJournalStore;

  constructor(private readonly db: Database.Database, now: () => number) {
    this.journal = new ConversationJournalStore(db, { now });
    db.exec(`
      CREATE TABLE IF NOT EXISTS agent_references (
        delivery_id TEXT PRIMARY KEY, sequence INTEGER UNIQUE NOT NULL,
        source TEXT NOT NULL, local_id TEXT NOT NULL, confirmed TEXT, consumer TEXT,
        UNIQUE (source, local_id), UNIQUE (source, consumer),
        FOREIGN KEY (source, local_id) REFERENCES agent_inbox(source, local_id),
        FOREIGN KEY (source, consumer) REFERENCES agent_inbox(source, local_id)
      );
    `);
  }

  private binding(scope: string, deliveryId: string) {
    return this.db.prepare(`SELECT a.source, a.local_id AS id, a.sequence, a.confirmed, a.consumer,
        c.fingerprint, c.expires_at AS expiresAt, (c.resolved = 1 AND r.reply_key IS NOT NULL) AS resolved
      FROM agent_references a JOIN conversation_claims c
        ON c.message_key = a.delivery_id AND c.sequence = a.sequence
      LEFT JOIN conversation_replies r ON r.reply_key = c.message_key AND r.scope = c.scope
        AND r.sequence = c.sequence AND r.expires_at = c.expires_at
      WHERE a.delivery_id = ? AND c.scope = ?`).get(deliveryId, scope) as Binding | undefined;
  }

  claim(scope: string, deliveryId: string, source: string, id: string, fingerprint: string) {
    const sequence = this.db.transaction(() => {
      const prior = this.binding(scope, deliveryId);
      if (prior) {
        if (prior.expiresAt > this.journal.readMonotonicNow() && prior.fingerprint === fingerprint &&
            prior.source === source && prior.id === id) return prior.sequence;
        return;
      }
      const claim = this.journal.claim(scope, deliveryId, fingerprint);
      if (claim.status !== "claimed") return;
      this.db.prepare(`INSERT INTO agent_references(delivery_id, sequence, source, local_id)
        VALUES (?, ?, ?, ?)`).run(deliveryId, claim.sequence, source, id);
      return claim.sequence;
    }).immediate();
    if (!sequence) throw new Error("Conversation reference unavailable");
    return sequence;
  }

  confirm(scope: string, deliveryId: string, sequence: number, hashes: readonly string[]) {
    if (!hashes.length) throw new Error("Missing conversation reference");
    const confirmed = this.db.transaction(() => {
      const row = this.binding(scope, deliveryId);
      if (!row || row.sequence !== sequence || row.expiresAt <= this.journal.readMonotonicNow()) return false;
      const saved = conversationDigest([scope, deliveryId, row.fingerprint, ...hashes]);
      if (!row.confirmed) {
        if (row.resolved) return false;
        this.journal.remember(scope, sequence, [...hashes]);
        this.db.prepare("UPDATE agent_references SET confirmed = ? WHERE delivery_id = ?")
          .run(saved, deliveryId);
      }
      if ((row.confirmed && row.confirmed !== saved) || !this.proof(scope, deliveryId)) {
        throw new Error("Inconsistent conversation reference");
      }
      return true;
    }).immediate();
    if (!confirmed) throw new Error("Missing or expired conversation claim");
  }

  private proof(scope: string, deliveryId: string) {
    const row = this.binding(scope, deliveryId);
    if (!row?.confirmed || row.resolved !== 1) return;
    const hashes = this.journal.selection(scope, deliveryId, row.sequence + 1);
    if (!hashes.length || row.confirmed !== conversationDigest([scope, deliveryId, row.fingerprint, ...hashes])) return;
    return { ...row, hashes };
  }

  resolve(scope: string, deliveryId: string) {
    return this.db.transaction(() => {
      this.journal.readMonotonicNow();
      const row = this.proof(scope, deliveryId);
      if (row) return { source: row.source, id: row.id, hashes: row.hashes };
    }).immediate();
  }

  consume(scope: string, deliveryId: string, source: string, id: string) {
    return this.db.transaction(() => {
      this.journal.readMonotonicNow();
      const row = this.proof(scope, deliveryId);
      if (!row || row.source !== source || row.id === id) return false;
      if (row.consumer !== null) return row.consumer === id;
      return this.db.prepare(`UPDATE OR IGNORE agent_references SET consumer = ?
        WHERE delivery_id = ? AND source = ? AND consumer IS NULL AND
          EXISTS (SELECT 1 FROM agent_inbox WHERE source = ? AND local_id = ?)`)
        .run(id, deliveryId, source, source, id).changes === 1;
    }).immediate();
  }

  consumedBy(scope: string, deliveryId: string) {
    return this.db.transaction(() => {
      const row = this.proof(scope, deliveryId);
      if (row?.consumer) return { source: row.source, id: row.consumer };
    })();
  }
}
