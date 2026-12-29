import type Database from "better-sqlite3";
import { SqliteObservationTransfers } from "./agent-transfers.js";

export interface ObservationLink {
  taskId: string;
  observer: string;
  thread: string;
  openedAt: string;
  binding: string;
  active: number;
}

// Pointers into the existing message journal. A reservation can be
// superseded until the Router commits the Worker's acceptance.
export interface ObservationWait {
  messageId: string;
  binding: string;
  checkpointId: string;
  version: number;
  offer: string | null;
  released: number;
}

// One private task and one source-local thread. The row survives removal
// so an old subscribe call or a replay cannot silently retarget the feed.
export class SqliteObservationLinks {
  readonly transfers: SqliteObservationTransfers;
  constructor(private readonly db: Database.Database) {
    db.exec(`CREATE TABLE IF NOT EXISTS agent_observation_links (
      task_id TEXT PRIMARY KEY REFERENCES tasks(task_id), observer TEXT NOT NULL, thread TEXT NOT NULL,
      opened_at TEXT NOT NULL, binding TEXT NOT NULL, active INTEGER NOT NULL DEFAULT 1,
      UNIQUE(observer, thread)
    )`);
    db.exec(`CREATE TABLE IF NOT EXISTS agent_observation_waits (
      attempt TEXT PRIMARY KEY REFERENCES attempts(attempt_id) ON DELETE CASCADE,
      message_id TEXT NOT NULL UNIQUE, binding TEXT NOT NULL, checkpoint_id TEXT NOT NULL,
      version INTEGER NOT NULL, offer TEXT, released INTEGER NOT NULL DEFAULT 0
    )`);
    this.transfers = new SqliteObservationTransfers(db);
    // One early projection per original assignment. The event journal owns
    // the data, dedup keys and atomic PENDING -> ROUTED transition.
    db.exec(`CREATE TABLE IF NOT EXISTS agent_observation_handoffs (
      attempt TEXT PRIMARY KEY REFERENCES attempts(attempt_id) ON DELETE CASCADE,
      event_id TEXT NOT NULL UNIQUE REFERENCES events(event_id),
      fingerprint TEXT NOT NULL, confirmation TEXT
    )`);
  }

  hold(attempt: string, eventId: string, fingerprint: string) {
    this.db.prepare(`INSERT INTO agent_observation_handoffs(attempt, event_id, fingerprint)
      VALUES (?, ?, ?)`).run(attempt, eventId, fingerprint);
  }

  handoff(attempt: string) {
    return this.db.prepare(`SELECT event_id AS eventId, fingerprint, confirmation
      FROM agent_observation_handoffs WHERE attempt = ?`).get(attempt) as
      { eventId: string; fingerprint: string; confirmation: string | null } | undefined;
  }

  confirm(attempt: string, messageId: string) {
    this.db.prepare("UPDATE agent_observation_handoffs SET confirmation = ? WHERE attempt = ?")
      .run(messageId, attempt);
  }

  pending(observer: string) {
    return this.db.prepare(`SELECT h.attempt FROM agent_observation_handoffs h
      JOIN events e ON e.event_id = h.event_id JOIN attempts a ON a.attempt_id = h.attempt
      JOIN agent_observation_links l ON l.task_id = a.task_id
      WHERE l.observer = ? AND l.active = 1 AND h.confirmation IS NOT NULL
        AND e.routing_status = 'RETURN_PENDING' AND a.status = 'RUNNING'`).pluck().all(observer) as string[];
  }

  wait(attempt: string) {
    return this.db.prepare(`SELECT message_id AS messageId, binding, checkpoint_id AS checkpointId,
      version, offer, released FROM agent_observation_waits WHERE attempt = ?`)
      .get(attempt) as ObservationWait | undefined;
  }

  park(attempt: string, row: Omit<ObservationWait, "offer" | "released">) {
    this.db.prepare(`INSERT INTO agent_observation_waits(attempt, message_id, binding, checkpoint_id, version)
      VALUES (?, ?, ?, ?, ?)`).run(attempt, row.messageId, row.binding, row.checkpointId, row.version);
  }

  advance(attempt: string, prior: ObservationWait, offer: string | null, release = false) {
    if (this.transfers.wait(attempt)) return this.transfers.advance(attempt, prior, offer, release);
    const result = this.db.prepare(`UPDATE agent_observation_waits SET offer = ?, released = ?
      WHERE attempt = ? AND message_id = ? AND offer IS ? AND released = 0`)
      .run(offer, Number(release), attempt, prior.messageId, prior.offer);
    if (!result.changes) throw Error("Observation wait changed");
  }

  byTask(taskId: string) {
    return this.db.prepare(`SELECT task_id AS taskId, observer, thread, opened_at AS openedAt, binding, active
      FROM agent_observation_links WHERE task_id = ?`).get(taskId) as ObservationLink | undefined;
  }

  resolve(observer: string, thread: string) {
    const taskId = this.db.prepare(`SELECT task_id FROM agent_observation_links
      WHERE observer = ? AND thread = ? AND active = 1`).pluck().get(observer, thread) as string | undefined;
    return taskId && this.byTask(taskId);
  }

  add(row: ObservationLink) {
    return this.db.prepare(`INSERT INTO agent_observation_links(task_id, observer, thread, opened_at, binding)
      VALUES (?, ?, ?, ?, ?) ON CONFLICT DO NOTHING`).run(row.taskId, row.observer, row.thread,
        row.openedAt, row.binding).changes === 1;
  }

  drop(taskId: string, binding: string) {
    return this.db.prepare(`UPDATE agent_observation_links SET active = 0
      WHERE task_id = ? AND binding = ?`).run(taskId, binding).changes === 1;
  }
}
