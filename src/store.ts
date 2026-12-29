import Database from "better-sqlite3";
import { mkdirSync } from "node:fs";
import { join } from "node:path";
import type { NoticeLevel } from "./types.js";

export type Source = "user" | "trigger" | "gate" | "out";
type Message = { threadId: string; dedupKey: string; text: string; userId?: string; timestamp?: number };
export type Row = Message & { userId: string; level: NoticeLevel; seq: number; source: Source; created: number };
export type Gate = {
  id: string; threadId: string; userId: string; name: string; args: string; summary: string; state: string;
};

// One running harness per data directory. No in-memory queue is authoritative.
export class Store {
  readonly db: Database.Database;

  constructor(readonly dir: string) {
    mkdirSync(dir, { recursive: true, mode: 0o700 });
    this.db = new Database(join(dir, "axon.db"));
    this.db.pragma("locking_mode = EXCLUSIVE");
    this.db.pragma("recursive_triggers = ON");
    this.db.pragma("journal_mode = WAL");
    this.db.pragma("synchronous = FULL");
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS goals(threadId TEXT PRIMARY KEY, created INTEGER NOT NULL);
      CREATE TABLE IF NOT EXISTS sessions(
        threadId TEXT REFERENCES goals, runtime TEXT, sessionId TEXT NOT NULL,
        PRIMARY KEY(threadId, runtime));
      CREATE TABLE IF NOT EXISTS subscriptions(
        threadId TEXT REFERENCES goals, name TEXT, enabled INTEGER NOT NULL,
        PRIMARY KEY(threadId,name));
      CREATE TABLE IF NOT EXISTS pending_gates(
        id TEXT PRIMARY KEY, threadId TEXT NOT NULL REFERENCES goals, name TEXT NOT NULL,
        args TEXT NOT NULL, summary TEXT NOT NULL, state TEXT NOT NULL, result TEXT);

      CREATE TABLE IF NOT EXISTS events_dedup(
        seq INTEGER PRIMARY KEY, threadId TEXT NOT NULL REFERENCES goals, source TEXT NOT NULL,
        dedupKey TEXT NOT NULL, text TEXT NOT NULL, level TEXT NOT NULL, created INTEGER NOT NULL,
        state TEXT NOT NULL DEFAULT 'queued', UNIQUE(threadId,source,dedupKey));
      CREATE INDEX IF NOT EXISTS queue ON events_dedup(threadId,state,seq);
    `);
    // Upgrade alpha.1 directories without discarding sessions, receipts or pending work.
    this.db.transaction(() => {
      for (const table of ["pending_gates", "events_dedup"]) {
        const hasUser = this.db.prepare("SELECT 1 FROM pragma_table_info(?) WHERE name='userId'").get(table);
        if (!hasUser) {
          this.db.exec(`ALTER TABLE ${table} ADD COLUMN userId TEXT NOT NULL DEFAULT 'local'`);
          if (table === "pending_gates") this.db.exec("DROP INDEX IF EXISTS one_pending");
        }
      }
    })();
    this.db.exec(`
      CREATE UNIQUE INDEX IF NOT EXISTS one_pending
        ON pending_gates(threadId,userId,name,args) WHERE state='pending';
      CREATE TRIGGER IF NOT EXISTS keep_author BEFORE UPDATE OF userId ON events_dedup
        WHEN OLD.source='user' BEGIN SELECT RAISE(ABORT,'immutable verbatim log'); END;
      CREATE TRIGGER IF NOT EXISTS keep_original BEFORE UPDATE OF
        seq,threadId,source,dedupKey,text,level,created ON events_dedup WHEN OLD.source='user'
        BEGIN SELECT RAISE(ABORT,'immutable verbatim log'); END;
      CREATE TRIGGER IF NOT EXISTS keep_history BEFORE DELETE ON events_dedup WHEN OLD.source='user'
        BEGIN SELECT RAISE(ABORT,'immutable verbatim log'); END;
    `);
  }

  goal(thread: string) {
    this.db.prepare("INSERT OR IGNORE INTO goals VALUES (?,?)").run(thread, Date.now());
  }

  subscribe(thread: string, name: string, enabled: boolean) {
    this.goal(thread);
    this.db.prepare("INSERT OR REPLACE INTO subscriptions VALUES (?,?,?)")
      .run(thread, name, Number(enabled));
  }

  subscribed(thread: string, name: string) {
    return !!this.db.prepare("SELECT 1 FROM subscriptions WHERE threadId=? AND name=? AND enabled")
      .get(thread, name);
  }

  session(thread: string, runtime: string) {
    return this.db.prepare("SELECT sessionId FROM sessions WHERE threadId=? AND runtime=?")
      .pluck().get(thread, runtime) as string | undefined;
  }

  enqueue(source: Source, msg: Message, level: NoticeLevel) {
    if (!msg.dedupKey.trim() || !msg.threadId.trim()) throw new Error("Missing event identity");
    this.goal(msg.threadId);
    return !!this.db.prepare(`INSERT INTO events_dedup(threadId,source,dedupKey,text,level,created,userId)
      VALUES (?,?,?,?,?,?,?) ON CONFLICT(threadId,source,dedupKey) DO NOTHING`)
      .run(msg.threadId, source, msg.dedupKey, msg.text, level, msg.timestamp ?? Date.now(), msg.userId ?? "local").changes;
  }

  failed(seq: number) {
    this.db.prepare("UPDATE events_dedup SET state='failed' WHERE seq=?").run(seq);
  }

  retry() {
    this.db.prepare("UPDATE events_dedup SET state='queued' WHERE state='failed'").run();
  }

  threads() {
    return this.db.prepare("SELECT DISTINCT threadId FROM events_dedup WHERE state='queued'")
      .pluck().all() as string[];
  }

  next(thread: string) {
    return this.db.prepare(`SELECT * FROM events_dedup WHERE threadId=? AND state='queued'
      ORDER BY CASE WHEN source='user' THEN 0 WHEN source='out' THEN 1
      WHEN level='L2_INTERRUPT' THEN 2 ELSE 3 END, seq LIMIT 1`).get(thread) as Row | undefined;
  }

  digest(row: Row) {
    return this.db.prepare(`SELECT * FROM events_dedup WHERE threadId=? AND state='queued'
      AND source='trigger' AND level='L1_DIGEST' AND created<? ORDER BY seq`)
      .all(row.threadId, row.created + 2000) as Row[];
  }

  finish(rows: Row[], text?: string, runtime?: string, sessionId?: string) {
    const row = rows[0];
    this.db.transaction(() => {
      const done = this.db.prepare("UPDATE events_dedup SET state='done' WHERE seq=?");
      for (const event of rows) done.run(event.seq);
      if (sessionId && runtime) {
        this.db.prepare("INSERT OR REPLACE INTO sessions VALUES (?,?,?)")
          .run(row.threadId, runtime, sessionId);
      }
      if (text && row.level !== "L0_SILENT") {
        this.enqueue("out", { threadId: row.threadId, dedupKey: String(row.seq), text }, row.level);
      }
    })();
  }

  verbatim(thread: string, query = "", limit = 20, before = Number.MAX_SAFE_INTEGER) {
    return this.db.prepare(`SELECT seq,created,text FROM events_dedup WHERE threadId=?
      AND source='user' AND instr(text,?) AND seq<? ORDER BY seq DESC LIMIT ?`)
      .all(thread, query, before, limit) as Pick<Row, "seq" | "created" | "text">[];
  }

  pending(thread: string) {
    return this.db.prepare("SELECT * FROM pending_gates WHERE threadId=? AND state='pending' ORDER BY rowid")
      .all(thread) as Gate[];
  }

  close() { this.db.close(); }
}
