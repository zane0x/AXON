import { createRequire } from "node:module";
import type Database from "better-sqlite3";
import { conversationMaxGoals, type ConversationJournal } from "./conversation.js";
import type { ScopedConversationClaim } from "./scoped-conversation.js";

const token = (value: string) => typeof value === "string" && /^[a-f0-9]{64}(?![\s\S])/.test(value);
const number = (n: number, min: number, max: number) => {
  if (!Number.isSafeInteger(n) || n < min || n > max) throw new RangeError("Invalid conversation journal limit");
  return n;
};

/** Separate SDK journal. Stores opaque hashes and short-lived ordered references, not messages or replies. */
export class SqliteConversationJournal implements ConversationJournal {
  private readonly db: Database.Database;
  private readonly ttl: number;
  private readonly capacity: number;
  private readonly perScope: number;

  constructor(file: string, options: { ttlMs?: number; capacity?: number; perScope?: number } = {}) {
    this.ttl = number(options.ttlMs ?? 86_400_000, 30_000, 604_800_000);
    this.capacity = number(options.capacity ?? 5000, 1, 100_000);
    this.perScope = number(options.perScope ?? Math.min(this.capacity, 100), 1, this.capacity);
    const Sqlite = createRequire(import.meta.url)("better-sqlite3") as typeof Database;
    this.db = new Sqlite(file, { timeout: 0 });
    try {
      this.db.pragma("journal_mode = WAL");
      this.db.exec(`
        CREATE TABLE IF NOT EXISTS conversation_claims (
          sequence INTEGER PRIMARY KEY AUTOINCREMENT, scope TEXT NOT NULL,
          message_key TEXT NOT NULL UNIQUE, fingerprint TEXT NOT NULL, expires_at INTEGER NOT NULL
        );
        CREATE INDEX IF NOT EXISTS conversation_claim_expiry ON conversation_claims(expires_at);
        CREATE INDEX IF NOT EXISTS conversation_claim_scope ON conversation_claims(scope);
        CREATE TABLE IF NOT EXISTS conversation_replies (
          reply_key TEXT PRIMARY KEY, scope TEXT NOT NULL, sequence INTEGER NOT NULL,
          expires_at INTEGER NOT NULL, ids TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS conversation_reply_expiry ON conversation_replies(expires_at);
        CREATE INDEX IF NOT EXISTS conversation_reply_scope_sequence ON conversation_replies(scope, sequence);
      `);
    } catch (error) { this.db.close(); throw error; }
  }

  claim(scope: string, key: string, fingerprint: string): ReturnType<ConversationJournal["claim"]> {
    if (![scope, key, fingerprint].every(token)) throw new Error("Invalid conversation journal identity");
    const claim = this.db.transaction((): ReturnType<ConversationJournal["claim"]> => {
      const now = Date.now();
      this.db.prepare("DELETE FROM conversation_claims WHERE expires_at <= ?").run(now);
      this.db.prepare("DELETE FROM conversation_replies WHERE expires_at <= ?").run(now);
      const existing = this.db.prepare("SELECT fingerprint FROM conversation_claims WHERE message_key = ?").get(key) as
        { fingerprint: string } | undefined;
      if (existing) return { status: existing.fingerprint === fingerprint ? "duplicate" : "conflict" };
      const total = this.db.prepare("SELECT count(*) as n FROM conversation_claims").get() as { n: number };
      const scoped = this.db.prepare("SELECT count(*) as n FROM conversation_claims WHERE scope = ?").get(scope) as { n: number };
      if (total.n >= this.capacity || scoped.n >= this.perScope) return { status: "budget" };
      const row = this.db.prepare("INSERT INTO conversation_claims(scope,message_key,fingerprint,expires_at) VALUES(?,?,?,?)")
        .run(scope, key, fingerprint, now + this.ttl);
      return { status: "claimed", sequence: number(Number(row.lastInsertRowid), 1, Number.MAX_SAFE_INTEGER) };
    });
    return claim.immediate();
  }

  selection(scope: string, replyId: string, before: number): readonly string[] {
    const row = this.db.prepare("SELECT ids FROM conversation_replies WHERE reply_key = ? AND scope = ? AND sequence < ? AND expires_at > ?")
      .get(replyId, scope, before, Date.now()) as { ids: string } | undefined;
    return row ? JSON.parse(row.ids) as string[] : [];
  }

  /** Claim and snapshot prior confirmed selection under one SQLite write transaction.
   * The legacy quote-only path still uses claim() independently. */
  claimWithSelection(scope: string, key: string, fingerprint: string): ScopedConversationClaim {
    const tx = this.db.transaction((): ScopedConversationClaim => {
      // better-sqlite3 nests claim() using a savepoint under this immediate transaction.
      const claim = this.claim(scope, key, fingerprint);
      if (claim.status !== "claimed") return claim;
      return Object.freeze({...claim, selection:Object.freeze([...this.latestSelection(scope,claim.sequence)])});
    });
    return tx.immediate();
  }

  /** Latest confirmed selection by claim order; separate caller namespaces prevent API cross-talk. */
  private latestSelection(scope: string, before: number): readonly string[] {
    if (!token(scope) || !Number.isSafeInteger(before) || before < 1) throw new Error("Invalid conversation selection");
    const row = this.db.prepare("SELECT ids FROM conversation_replies WHERE scope = ? AND sequence < ? AND expires_at > ? ORDER BY sequence DESC LIMIT 1")
      .get(scope, before, Date.now()) as { ids: string } | undefined;
    return row ? JSON.parse(row.ids) as string[] : [];
  }

  remember(scope: string, sequence: number, ids: readonly string[]): void {
    if (!token(scope) || ids.length > conversationMaxGoals || !ids.every(token)) throw new Error("Invalid conversation selection");
    this.db.prepare(`
      INSERT OR IGNORE INTO conversation_replies(reply_key,scope,sequence,expires_at,ids)
        SELECT message_key,scope,sequence,expires_at,? FROM conversation_claims WHERE scope = ? AND sequence = ? AND expires_at > ?
    `).run(JSON.stringify(ids), scope, sequence, Date.now());
  }

  close(): void { this.db.close(); }
}
