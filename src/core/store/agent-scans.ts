import type Database from "better-sqlite3";

export interface ScanHead {
  acceptId: string;
  ownerId: string;
  markerId: string | null;
  takeoverId: string | null;
}

// Only pointers into the protocol journal and the trusted registration's
// process identity. Advance the owner even if it dies before its first unit.
export class SqliteAgentScans {
  constructor(private readonly db: Database.Database) {
    db.exec(`CREATE TABLE IF NOT EXISTS agent_scans (
      attempt TEXT PRIMARY KEY, accept_id TEXT NOT NULL, owner TEXT NOT NULL,
      marker TEXT, takeover TEXT
    )`);
  }

  get(attempt: string) {
    return this.db.prepare(`SELECT accept_id AS acceptId, owner AS ownerId,
      marker AS markerId, takeover AS takeoverId FROM agent_scans WHERE attempt = ?`)
      .get(attempt) as ScanHead | undefined;
  }

  accept(attempt: string, message: string, owner: string) {
    this.db.prepare("INSERT OR IGNORE INTO agent_scans(attempt,accept_id,owner) VALUES (?,?,?)")
      .run(attempt, message, owner);
  }

  advance(attempt: string, prior: ScanHead, message: string, takeover?: string) {
    const changed = this.db.prepare(`UPDATE agent_scans SET marker = ?, owner = ?, takeover = ?
      WHERE attempt = ? AND accept_id = ? AND marker IS ? AND owner = ? AND takeover IS ?`)
      .run(takeover ? prior.markerId : message, takeover ?? prior.ownerId, takeover ? message : null,
        attempt, prior.acceptId, prior.markerId, prior.ownerId, prior.takeoverId);
    return changed.changes === 1;
  }
}
