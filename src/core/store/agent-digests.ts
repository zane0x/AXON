import { SqliteAgentAlerts, type AlertDraft } from "./agent-alerts.js";
import { isDeepStrictEqual } from "node:util";
import type Database from "better-sqlite3";
import type { AgentDigest } from "../../sdk/agent-attention.js";
import type { PendingReturn } from "./return-channels.js";

export interface StoredReport {
  row: PendingReturn;
  state: "ready" | "unknown" | "sent" | "available" | "silent";
  digestId?: string;
  summary?: string;
  checks: number;
  updatedAt: string;
}

type DigestChange = StoredReport["state"] | { outcome: "not_sent"; stale: ReadonlySet<string> };

export interface AgentDigestStore {
  readonly alerts?: SqliteAgentAlerts;
  report(taskId: string): StoredReport | undefined;
  sentMembers(digestId: string): StoredReport[];
  reserveProbe(row: PendingReturn, now: string): boolean;
  change(members: StoredReport[], state: DigestChange, now: string, digest?: AgentDigest, drafts?: AlertDraft[]): StoredReport[];
}

// An unknown effect is never retried by age. Only space out read-only
// receipt queries, persisting the budget and clock across restarts.
const probeDelays = [0, 5_000, 30_000];
export function probeDue(checks: number, updatedAt: string, now: string) {
  return Number.isInteger(checks) && checks >= 0 && checks < probeDelays.length &&
    Date.parse(now) - Date.parse(updatedAt) >= probeDelays[checks];
}

type ReportRow = Omit<PendingReturn, "state"> & {
  disposition: StoredReport["state"];
  digestId: string | null;
  summary: string | null;
  checks: number;
  updatedAt: string;
};

// Membership and uncertain transport calls belong to the existing private
// receipts. No second queue, copied result artifacts or public notifications.
export class SqliteAgentDigests implements AgentDigestStore {
  readonly alerts: SqliteAgentAlerts;
  constructor(private readonly db: Database.Database) {
    db.transaction(() => {
      if (!db.prepare("SELECT 1 FROM pragma_table_info('return_receipts') WHERE name = 'digest_id'").get()) {
        db.exec(`
          ALTER TABLE return_receipts ADD COLUMN digest_id TEXT;
          ALTER TABLE return_receipts ADD COLUMN digest_summary TEXT;
          ALTER TABLE return_receipts ADD COLUMN digest_checks INTEGER NOT NULL DEFAULT 0;
          CREATE INDEX IF NOT EXISTS idx_returns_origin ON return_receipts(origin_event_id);
        `);
      }
      db.exec("CREATE INDEX IF NOT EXISTS idx_return_digest ON return_receipts(digest_id) WHERE digest_id IS NOT NULL");
    })();
    this.alerts = new SqliteAgentAlerts(db);
  }

  private readonly reports = `SELECT o.source, o.principal_id AS principalId, o.revision,
        o.conversation_ref AS conversationRef, n.notification_id AS deliveryId, n.task_id AS taskId,
        n.attempt_id AS attemptId, n.kind, n.idempotency_key AS key, n.created_at AS createdAt,
        r.input_version AS inputVersion, r.phase, r.question, r.generation, r.state AS disposition,
        r.digest_id AS digestId, r.digest_summary AS summary, r.digest_checks AS checks, n.updated_at AS updatedAt
      FROM return_origins o JOIN return_receipts r ON r.origin_event_id = o.event_id
      JOIN notifications n ON n.notification_id = r.notification_id AND n.task_id = o.task_id
      WHERE o.agent_plugin IS NOT NULL AND n.kind = 'result_ready' AND
        ((n.status = 'return_pending' AND r.state IN ('ready','unknown')) OR
         (n.status = 'sent' AND r.state = 'sent') OR
         (n.status = 'suppressed' AND r.state IN ('silent','available')))`;

  report(taskId: string): StoredReport | undefined {
    const record = this.db.prepare(this.reports + ` AND o.task_id = ?
      ORDER BY n.created_at DESC, n.rowid DESC LIMIT 1`).get(taskId) as ReportRow | undefined;
    return record && this.decode(record);
  }

  // Match the order used by pending() at delivery. Never reconstruct a
  // selection by searching the preview or by consulting current task titles.
  sentMembers(digestId: string): StoredReport[] {
    const rows = this.db.prepare(this.reports + ` AND r.digest_id = ? AND r.state = 'sent'
      AND r.generation >= 2 ORDER BY n.created_at, n.rowid`).all(digestId) as ReportRow[];
    return rows.map(row => this.decode(row));
  }

  private decode(record: ReportRow): StoredReport {
    const { disposition, digestId, summary, checks, updatedAt, ...row } = record;
    return { row: { ...row, state: disposition === "unknown" ? "unknown" : "ready" },
      state: disposition, checks, updatedAt, ...(digestId && summary ? { digestId, summary } : {}) };
  }

  // A question or review keeps its individual receipt even in digest mode.
  reserveProbe(row: PendingReturn, now: string) {
    return this.db.transaction(() => {
      const entry = this.db.prepare(`SELECT digest_checks AS checks, n.updated_at AS updatedAt
        FROM return_receipts JOIN notifications n USING(notification_id)
        WHERE notification_id = ? AND generation = ? AND state = 'unknown' AND digest_id IS NULL
          AND n.status = 'return_pending'`).get(row.deliveryId, row.generation) as
        { checks: number; updatedAt: string } | undefined;
      if (!entry || !probeDue(entry.checks, entry.updatedAt, now)) return false;
      this.db.prepare(`UPDATE return_receipts SET generation = generation + 1, digest_checks = digest_checks + 1
        WHERE notification_id = ?`).run(row.deliveryId);
      this.db.prepare("UPDATE notifications SET updated_at = ? WHERE notification_id = ?").run(now, row.deliveryId);
      return true;
    }).immediate();
  }

  // Each reservation, receipt probe and settlement advances every generation
  // together. A stale member rolls back the whole group before transport.
  change(members: StoredReport[], change: DigestChange, now: string, digest?: AgentDigest, drafts?: AlertDraft[]) {
    const update = this.db.prepare(`UPDATE return_receipts SET state = ?, generation = generation + 1,
      digest_id = ?, digest_summary = ?, digest_checks = ? WHERE notification_id = ?`);
    const notice = this.db.prepare("UPDATE notifications SET status = ?, updated_at = ? WHERE notification_id = ?");
    return this.db.transaction(() => {
      if ((change === "ready" || typeof change === "object") && members[0]?.digestId) this.alerts.notSent(members[0].digestId);
      if (drafts && digest) for (const draft of drafts) this.alerts.offer(draft, digest.deliveryId, now);
      return members.map(member => {
        const { row } = member;
        if (!isDeepStrictEqual(this.report(row.taskId), member)) throw new Error("Stale digest receipt");
        // A definitive non-delivery releases the original reservation and
        // retires its stale members in this same generation-checked transaction.
        const state = typeof change === "string" ? change : change.stale.has(row.deliveryId) ? "silent" : "ready";
        const status = state === "sent" ? "sent" : state === "silent" || state === "available" ? "suppressed" : "return_pending";
        const checks = member.state === "unknown" && state === "unknown" ? member.checks + 1 :
          state === "sent" ? member.checks : 0;
        update.run(state, digest?.deliveryId ?? null, digest?.summary ?? null, checks, row.deliveryId);
        notice.run(status, now, row.deliveryId);
        return this.report(row.taskId)!;
      });
    }).immediate();
  }
}
