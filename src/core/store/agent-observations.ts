import type Database from "better-sqlite3";

export interface ObservationLink {
  taskId: string;
  observer: string;
  thread: string;
  openedAt: string;
  binding: string;
  active: number;
}

// One private task and one source-local thread. The row survives removal
// so an old subscribe call or a replay cannot silently retarget the feed.
export class SqliteObservationLinks {
  constructor(private readonly db: Database.Database) {
    db.exec(`CREATE TABLE IF NOT EXISTS agent_observation_links (
      task_id TEXT PRIMARY KEY REFERENCES tasks(task_id), observer TEXT NOT NULL, thread TEXT NOT NULL,
      opened_at TEXT NOT NULL, binding TEXT NOT NULL, active INTEGER NOT NULL DEFAULT 1,
      UNIQUE(observer, thread)
    )`);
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
