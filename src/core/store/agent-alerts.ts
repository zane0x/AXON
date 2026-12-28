import { isDeepStrictEqual as same } from "node:util";
import type Database from "better-sqlite3";
import { z } from "zod";
import type { AgentAlertAction, AgentAlertEvent, AgentAlertOffer, AgentAlertProposal, AgentAlertValue } from "../../sdk/agent-alerts.js";
import { safeReaderData } from "../../sdk/agent-reader-contract.js";
import type { ReturnTarget } from "../../sdk/return-channel.js";
import { token } from "../../sdk/return-keys.js";

export const alertStamp = z.string().datetime({ offset: true }).refine(s => Number.isFinite(Date.parse(s)));
export const alertRevision = z.number().int().safe().positive();
export const alertValue = z.custom<AgentAlertValue>(v => safeReaderData(v, 1024));
export const alertObservation = z.object({
  feed: token, key: token, eventId: token, occurredAt: alertStamp, revision: alertRevision, value: alertValue,
}).strict();

export interface AlertRule {
  target: ReturnTarget;
  scope: string;
  binding: string;
  policy: string;
  ttlMs: number;
  feed: string;
  proposal: AgentAlertProposal;
  expiresAt: string;
  nonce: string;
}

export interface AlertDraft {
  offer: AgentAlertOffer;
  rule: AlertRule;
}

export interface AlertRow extends AlertDraft {
  digestId: string;
  state: "offered" | "active" | "admitted" | "checking" | "ready" | "unknown" | "sent" | "closed";
  generation: number;
  revision: number;
  value: AgentAlertValue;
  confirmation?: AgentAlertAction;
  confirmedAt?: string;
  observedAt?: string;
  change?: AgentAlertEvent;
  admittedAt?: string;
  queuedAt?: string;
  checkedAt?: string; // Previous builds queued an already checked candidate.
  noticeId?: string;
  reservation?: number;
  checks: number;
  updatedAt: string;
}

export function validAdmittedObservation(row: AlertRow): boolean {
  if (row.queuedAt !== undefined || row.checkedAt !== undefined || row.noticeId !== undefined ||
      row.reservation !== undefined || row.checks !== 0) return false;
  if (!row.confirmation || !row.confirmedAt || !row.change || !row.observedAt ||
      !row.rule?.target || !row.rule?.proposal) return false;
  if (!alertObservation.safeParse(row.change).success) return false;
  if (!alertRevision.safeParse(row.rule.proposal.revision).success) return false;
  if (!alertStamp.safeParse(row.observedAt).success || !alertStamp.safeParse(row.confirmedAt).success ||
      !alertStamp.safeParse(row.rule.expiresAt).success) return false;
  if (row.change.revision !== row.revision || row.change.revision <= row.rule.proposal.revision) return false;
  if (row.change.feed !== row.rule.feed || row.change.key !== row.rule.proposal.key) return false;
  if (!same(row.value, row.rule.proposal.when) || !same(row.change.value, row.rule.proposal.when)) return false;
  if (row.change.occurredAt !== row.observedAt) return false;
  const obsMs = Date.parse(row.change.occurredAt);
  const confMs = Date.parse(row.confirmedAt);
  const expMs = Date.parse(row.rule.expiresAt);
  return obsMs >= confMs && obsMs < expMs;
}

// One rule per original receipt. Only confirmed change candidates and
// ambiguous sends take part in a flush. Never scan dormant assignments.
export class SqliteAgentAlerts {
  constructor(private readonly db: Database.Database) {
    db.transaction(() => {
      db.exec(`
      CREATE TABLE IF NOT EXISTS agent_alerts (
        offer_id TEXT PRIMARY KEY, item TEXT NOT NULL UNIQUE REFERENCES return_receipts(notification_id) ON DELETE CASCADE,
        digest_id TEXT NOT NULL, source TEXT NOT NULL, feed TEXT NOT NULL, subject TEXT NOT NULL,
        state TEXT NOT NULL, generation INTEGER NOT NULL, body TEXT NOT NULL
      );
      CREATE INDEX IF NOT EXISTS agent_alert_group ON agent_alerts(digest_id);
      CREATE INDEX IF NOT EXISTS agent_alert_feed ON agent_alerts(source,feed,subject) WHERE state NOT IN ('closed','sent');
      DROP INDEX IF EXISTS agent_alert_pending;
      CREATE INDEX agent_alert_pending ON agent_alerts(source) WHERE state IN ('admitted','ready','unknown');
      CREATE TABLE IF NOT EXISTS agent_alert_seen (
        source TEXT NOT NULL, feed TEXT NOT NULL, event TEXT NOT NULL, proof TEXT, PRIMARY KEY(source,feed,event)
      ) WITHOUT ROWID;
    `);
      // Migrate alpha.61 pre-verification admissions recorded as 'checking' with
      // no queue/check/notice/reservation metadata. Leave anything ambiguous fail-closed.
      const legacy = db.prepare("SELECT offer_id, state, generation, body FROM agent_alerts WHERE state = 'checking'")
        .all() as { offer_id: string; state: string; generation: number; body: string }[];
      const seenStmt = db.prepare("SELECT 1 FROM agent_alert_seen WHERE source = ? AND feed = ? AND event = ?");
      const migrateStmt = db.prepare(`UPDATE agent_alerts SET state = 'admitted', generation = ?, body = ?
        WHERE offer_id = ? AND generation = ? AND state = 'checking'`);
      for (const record of legacy) {
        try {
          const row: AlertRow = JSON.parse(record.body);
          if (row.offer?.offerId !== record.offer_id || row.state !== "checking" || row.generation !== record.generation) continue;
          if (!validAdmittedObservation(row)) continue;
          if (!seenStmt.get(row.rule.target.source, row.rule.feed, row.change!.eventId)) continue;
          const next: AlertRow = { ...row, state: "admitted", admittedAt: row.observedAt, generation: row.generation + 1 };
          migrateStmt.run(next.generation, JSON.stringify(next), row.offer.offerId, row.generation);
        } catch { /* Leave unreadable or ambiguous rows fail-closed. */ }
      }
    })();
  }

  // Run in the same transaction as the digest transport reservation.
  offer(draft: AlertDraft, digestId: string, now: string) {
    const { offer, rule } = draft;
    const { revision, value, key } = rule.proposal;
    const row: AlertRow = { ...draft, digestId, state: "offered", generation: 0, revision, value, checks: 0, updatedAt: now };
    this.db.prepare(`INSERT INTO agent_alerts (offer_id,item,digest_id,source,feed,subject,state,generation,body)
      VALUES (?,?,?,?,?,?,'offered',0,?)`).run(offer.offerId, offer.item, digestId, rule.target.source, rule.feed, key, JSON.stringify(row));
  }

  notSent(digestId: string) {
    // Even an expired offer must release its item if the original digest
    // provably never arrived. It could never have been confirmed.
    this.db.prepare("DELETE FROM agent_alerts WHERE digest_id = ?").run(digestId);
  }

  private rows(where: string, ...params: string[]): AlertRow[] {
    const data = this.db.prepare("SELECT offer_id, state, generation, body FROM agent_alerts WHERE " + where + " ORDER BY rowid")
      .all(...params) as { offer_id: string; state: string; generation: number; body: string }[];
    return data.flatMap(record => {
      try {
        const row: AlertRow = JSON.parse(record.body);
        if (row.offer.offerId === record.offer_id && row.rule.target && row.state === record.state &&
            row.generation === record.generation) return [row];
      } catch { /* Corrupt rules cannot authorize a delivery or block other results. */ }
      return [];
    });
  }

  offers(digest: string) {
    return this.rows("digest_id = ?", digest).map(row => Object.freeze(row.offer));
  }

  read(id: string): AlertRow | undefined {
    return this.rows("offer_id = ?", id)[0];
  }

  pending(source: string) {
    return this.rows("source = ? AND state IN ('admitted','ready','unknown')", source);
  }

  linked(source: string, feed: string, key: string) {
    return this.rows("source = ? AND feed = ? AND subject = ? AND state NOT IN ('closed','sent')", source, feed, key);
  }

  // The empty feed is reserved for authenticated source actions.
  claim(source: string, feed: string, id: string, proof?: string) {
    return this.db.prepare("INSERT OR IGNORE INTO agent_alert_seen VALUES (?,?,?,?)").run(source, feed, id, proof ?? null).changes === 1;
  }

  seen(source: string, feed: string, id: string) {
    return !!this.db.prepare("SELECT 1 FROM agent_alert_seen WHERE source = ? AND feed = ? AND event = ?").get(source, feed, id);
  }

  action(source: string, id: string) {
    return this.db.prepare("SELECT proof FROM agent_alert_seen WHERE source = ? AND feed = '' AND event = ?")
      .pluck().get(source, id) as string | undefined;
  }

  hasActions(source: string) {
    return !!this.db.prepare("SELECT 1 FROM agent_alert_seen WHERE source = ? AND feed = '' LIMIT 1").get(source);
  }

  transaction<T>(work: () => T) { return this.db.transaction(work).immediate(); }

  update(row: AlertRow, patch: Partial<AlertRow>): AlertRow {
    const next = { ...row, ...patch, generation: row.generation + 1 };
    const result = this.db.prepare(`UPDATE agent_alerts SET state = ?, generation = ?, body = ?
      WHERE offer_id = ? AND generation = ? AND state = ?`).run(next.state, next.generation, JSON.stringify(next),
        row.offer.offerId, row.generation, row.state);
    if (!result.changes) throw Error("Stale alert");
    return next;
  }
}
