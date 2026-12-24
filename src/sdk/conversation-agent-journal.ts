import { createRequire } from "node:module";
import type Database from "better-sqlite3";
import {
  conversationAgentMaxGoals,
  type ConversationAgentJournal,
} from "./conversation-agent.js";

const HEX64_RE = /^[a-f0-9]{64}(?![\s\S])/;
const isHex64 = (value: unknown): value is string =>
  typeof value === "string" && HEX64_RE.test(value);

const boundedInt = (value: number, min: number, max: number): number => {
  if (!Number.isSafeInteger(value) || value < min || value > max) {
    throw new RangeError("Invalid conversation agent journal limit");
  }
  return value;
};

/**
 * Separate SDK SQLite journal for ReadOnlyConversationAgent.
 * Stores ONLY opaque SHA-256 digests and bounded integer timestamps/sequences —
 * never secrets, raw messages, replies, titles, goal IDs, or transcripts.
 */
export class SqliteConversationAgentJournal implements ConversationAgentJournal {
  private readonly db: Database.Database;
  private readonly ttlMs: number;
  private readonly capacity: number;
  private readonly perScope: number;
  private readonly nowMs: () => number;

  constructor(
    file: string,
    options: { ttlMs?: number; capacity?: number; perScope?: number; nowMs?: () => number } = {},
  ) {
    this.ttlMs = boundedInt(options.ttlMs ?? 86_400_000, 30_000, 604_800_000);
    this.capacity = boundedInt(options.capacity ?? 5000, 1, 100_000);
    this.perScope = boundedInt(options.perScope ?? Math.min(this.capacity, 100), 1, this.capacity);
    this.nowMs = options.nowMs ?? (() => Date.now());
    const Sqlite = createRequire(import.meta.url)("better-sqlite3") as typeof Database;
    this.db = new Sqlite(file, { timeout: 0 });
    try {
      this.db.pragma("journal_mode = WAL");
      this.db.exec(`
        CREATE TABLE IF NOT EXISTS conversation_agent_claims (
          sequence INTEGER PRIMARY KEY AUTOINCREMENT,
          scope TEXT NOT NULL,
          message_key TEXT NOT NULL UNIQUE,
          fingerprint TEXT NOT NULL,
          expires_at INTEGER NOT NULL
        );
        CREATE INDEX IF NOT EXISTS conversation_agent_claim_expiry
          ON conversation_agent_claims(expires_at);
        CREATE INDEX IF NOT EXISTS conversation_agent_claim_scope
          ON conversation_agent_claims(scope);
        CREATE TABLE IF NOT EXISTS conversation_agent_focus (
          reply_key TEXT PRIMARY KEY,
          scope TEXT NOT NULL,
          sequence INTEGER NOT NULL,
          expires_at INTEGER NOT NULL,
          goal_digests TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS conversation_agent_focus_scope_seq
          ON conversation_agent_focus(scope, sequence DESC);
        CREATE INDEX IF NOT EXISTS conversation_agent_focus_expiry
          ON conversation_agent_focus(expires_at);
      `);
    } catch (error) {
      this.db.close();
      throw error;
    }
  }

  claim(scope: string, key: string, fingerprint: string): ReturnType<ConversationAgentJournal["claim"]> {
    if (![scope, key, fingerprint].every(isHex64)) {
      throw new Error("Invalid conversation agent journal identity");
    }
    const tx = this.db.transaction((): ReturnType<ConversationAgentJournal["claim"]> => {
      const now = this.nowMs();
      this.db.prepare("DELETE FROM conversation_agent_claims WHERE expires_at <= ?").run(now);
      this.db.prepare("DELETE FROM conversation_agent_focus WHERE expires_at <= ?").run(now);
      const existing = this.db
        .prepare("SELECT fingerprint FROM conversation_agent_claims WHERE message_key = ?")
        .get(key) as { fingerprint: string } | undefined;
      if (existing) {
        return { status: existing.fingerprint === fingerprint ? "duplicate" : "conflict" };
      }
      const total = this.db
        .prepare("SELECT count(*) as n FROM conversation_agent_claims")
        .get() as { n: number };
      const scoped = this.db
        .prepare("SELECT count(*) as n FROM conversation_agent_claims WHERE scope = ?")
        .get(scope) as { n: number };
      if (total.n >= this.capacity || scoped.n >= this.perScope) {
        return { status: "budget" };
      }
      const row = this.db
        .prepare(
          "INSERT INTO conversation_agent_claims(scope, message_key, fingerprint, expires_at) VALUES(?, ?, ?, ?)",
        )
        .run(scope, key, fingerprint, now + this.ttlMs);
      return {
        status: "claimed",
        sequence: boundedInt(Number(row.lastInsertRowid), 1, Number.MAX_SAFE_INTEGER),
      };
    });
    return tx.immediate();
  }

  recentFocus(scope: string, before: number, replyId?: string): readonly string[] {
    if (!isHex64(scope) || !Number.isSafeInteger(before) || before < 1) return [];
    const now = this.nowMs();
    if (replyId !== undefined) {
      if (!isHex64(replyId)) return [];
      const row = this.db
        .prepare(
          `SELECT goal_digests FROM conversation_agent_focus
           WHERE reply_key = ? AND scope = ? AND sequence < ? AND expires_at > ?`,
        )
        .get(replyId, scope, before, now) as { goal_digests: string } | undefined;
      return parseDigestList(row?.goal_digests);
    }
    const row = this.db
      .prepare(
        `SELECT goal_digests FROM conversation_agent_focus
         WHERE scope = ? AND sequence < ? AND expires_at > ?
         ORDER BY sequence DESC LIMIT 1`,
      )
      .get(scope, before, now) as { goal_digests: string } | undefined;
    return parseDigestList(row?.goal_digests);
  }

  rememberFocus(scope: string, sequence: number, goalDigests: readonly string[]): void {
    if (
      !isHex64(scope) ||
      !Number.isSafeInteger(sequence) ||
      sequence < 1 ||
      !Array.isArray(goalDigests) ||
      goalDigests.length === 0 ||
      goalDigests.length > conversationAgentMaxGoals ||
      !goalDigests.every(isHex64)
    ) {
      throw new Error("Invalid conversation agent focus digests");
    }
    const unique = [...new Set(goalDigests)];
    this.db
      .prepare(
        `INSERT OR IGNORE INTO conversation_agent_focus(reply_key, scope, sequence, expires_at, goal_digests)
         SELECT message_key, scope, sequence, expires_at, ?
         FROM conversation_agent_claims
         WHERE scope = ? AND sequence = ? AND expires_at > ?`,
      )
      .run(JSON.stringify(unique), scope, sequence, this.nowMs());
  }

  close(): void {
    this.db.close();
  }
}

function parseDigestList(raw: string | undefined): readonly string[] {
  if (!raw) return [];
  try {
    const parsed = JSON.parse(raw) as unknown;
    if (!Array.isArray(parsed) || parsed.length > conversationAgentMaxGoals) return [];
    return parsed.filter(isHex64);
  } catch {
    return [];
  }
}
