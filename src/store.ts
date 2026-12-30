import Database from "better-sqlite3";
import { mkdirSync } from "node:fs";
import { join } from "node:path";
import type { NoticeLevel, TriggerEvent } from "./types.js";

export type Source = "user" | "trigger" | "gate" | "worker" | "out" | "notice";
type Subscription = { threadId: string; userId: string; enabled: number; level: NoticeLevel; instructionSeq?: number };
type Message = { threadId: string; dedupKey: string; text: string; userId?: string; timestamp?: number; instructionSeq?: number };
export type Row = Message & { userId: string; level: NoticeLevel; seq: number; source: Source; created: number; receivedVia?: string };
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
      for (const table of ["pending_gates", "events_dedup", "subscriptions"]) {
        const hasUser = this.db.prepare("SELECT 1 FROM pragma_table_info(?) WHERE name='userId'").get(table);
        if (!hasUser) {
          this.db.exec(`ALTER TABLE ${table} ADD COLUMN userId TEXT NOT NULL DEFAULT 'local'`);
          if (table === "pending_gates") this.db.exec("DROP INDEX IF EXISTS one_pending");
        }
      }
      if (!this.db.prepare("SELECT 1 FROM pragma_table_info('subscriptions') WHERE name='level'").get()) {
        this.db.exec("ALTER TABLE subscriptions ADD COLUMN level TEXT NOT NULL DEFAULT 'L1_DIGEST'");
      }
      if (!this.db.prepare("SELECT 1 FROM pragma_table_info('events_dedup') WHERE name='receivedVia'").get()) {
        this.db.exec("ALTER TABLE events_dedup ADD COLUMN receivedVia TEXT");
      }
      for (const table of ["subscriptions", "events_dedup"]) {
        if (!this.db.prepare("SELECT 1 FROM pragma_table_info(?) WHERE name='instructionSeq'").get(table)) {
          this.db.exec(`ALTER TABLE ${table} ADD COLUMN instructionSeq INTEGER REFERENCES events_dedup(seq)`);
        }
      }
    })();
    this.db.exec(`
      CREATE UNIQUE INDEX IF NOT EXISTS one_pending
        ON pending_gates(threadId,userId,name,args) WHERE state='pending';
      CREATE TRIGGER IF NOT EXISTS keep_author BEFORE UPDATE OF userId ON events_dedup
        WHEN OLD.source='user' BEGIN SELECT RAISE(ABORT,'immutable verbatim log'); END;
      CREATE TRIGGER IF NOT EXISTS keep_channel BEFORE UPDATE OF receivedVia ON events_dedup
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

  subscribe(thread: string, name: string, enabled: boolean, level: NoticeLevel = "L1_DIGEST",
    userId = "local", instructionSeq?: number) {
    if (!thread.trim() || !name.trim() || !userId.trim()) throw new Error("Missing subscription identity");
    if (instructionSeq !== undefined && !this.db.prepare(`SELECT 1 FROM events_dedup
      WHERE source='user' AND threadId=? AND userId=? AND seq=?`).get(thread, userId, instructionSeq)) {
      throw new Error("Subscription requires its owner's original instruction");
    }
    this.goal(thread);
    this.db.prepare(`INSERT OR REPLACE INTO subscriptions(threadId,name,enabled,level,userId,instructionSeq)
      VALUES (?,?,?,?,?,?)`).run(thread, name, Number(enabled), level, userId, instructionSeq ?? null);
  }

  // The trusted host can bind a subscription to a specific instruction. Never use a trigger's text as authority.
  instruction(row: Row) {
    if (row.source !== "user" && row.source !== "trigger") return;
    return this.db.prepare(`SELECT original.text FROM events_dedup e JOIN events_dedup original
      ON original.seq=CASE WHEN e.source='user' THEN e.seq ELSE e.instructionSeq END
      AND original.source='user' AND original.threadId=e.threadId AND original.userId=e.userId
      WHERE e.seq=? AND e.threadId=? AND e.userId=? AND e.source=?
      AND (e.source='user' OR EXISTS (SELECT 1 FROM subscriptions s WHERE s.threadId=e.threadId
        AND s.userId=e.userId AND s.instructionSeq=e.instructionSeq AND s.name=json_extract(e.dedupKey,'$[0]')
        AND s.enabled AND s.level!='L0_SILENT'))`).pluck().get(row.seq, row.threadId, row.userId, row.source) as string | undefined;
  }

  // In M3 a goal's ID is its thread ID. Hints narrow a route and never invent a goal.
  route(plugin: string, event: TriggerEvent, level?: NoticeLevel) {
    if (!plugin.trim() || !event.source.trim() || !event.dedupKey.trim()) throw new Error("Missing trigger dedupKey or source");
    const { threadId, goalHint } = event;
    if (threadId !== undefined && goalHint !== undefined && threadId !== goalHint) return [];
    const target = threadId ?? goalHint;
    const routes = this.db.prepare("SELECT * FROM subscriptions WHERE name=?").all(plugin) as Subscription[];
    if (!routes.length && (threadId || (goalHint && this.db.prepare("SELECT 1 FROM goals WHERE threadId=?").get(goalHint)))) {
      routes.push({ threadId: target!, userId: "local", level: "L1_DIGEST", enabled: 1 });
    }
    const dedupKey = JSON.stringify([plugin, event.source, event.dedupKey]);
    const text = JSON.stringify(event);
    return this.db.transaction(() => {
      const accepted: string[] = [];
      for (const route of routes) {
        if (!route.enabled || (target !== undefined && route.threadId !== target)) continue;
        const msg = { threadId: route.threadId, userId: route.userId, text, dedupKey, instructionSeq: route.instructionSeq };
        if (this.enqueue("trigger", msg, level ?? route.level)) accepted.push(route.threadId);
      }
      return accepted;
    })();
  }

  subscribed(thread: string, name: string) {
    return !!this.db.prepare("SELECT 1 FROM subscriptions WHERE threadId=? AND name=? AND enabled")
      .get(thread, name);
  }

  session(thread: string, runtime: string) {
    return this.db.prepare("SELECT sessionId FROM sessions WHERE threadId=? AND runtime=?")
      .pluck().get(thread, runtime) as string | undefined;
  }

  enqueue(source: Source, msg: Message, level: NoticeLevel, receivedVia?: string) {
    if (!msg.dedupKey.trim() || !msg.threadId.trim()) throw new Error("Missing event identity");
    this.goal(msg.threadId);
    return !!this.db.prepare(`INSERT INTO events_dedup(threadId,source,dedupKey,text,level,created,userId,instructionSeq,receivedVia)
      VALUES (?,?,?,?,?,?,?,?,?) ON CONFLICT(threadId,source,dedupKey) DO NOTHING`)
      .run(msg.threadId, source, msg.dedupKey, msg.text, level, msg.timestamp ?? Date.now(), msg.userId ?? "local",
        source === "trigger" ? msg.instructionSeq ?? null : null, source === "user" ? receivedVia ?? null : null).changes;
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
      AND source='trigger' AND userId=? AND instructionSeq IS ? AND level='L1_DIGEST' AND created<? ORDER BY seq`)
      .all(row.threadId, row.userId, row.instructionSeq ?? null, row.created + 2000) as Row[];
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
