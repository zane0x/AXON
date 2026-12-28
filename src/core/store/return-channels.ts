import { SqliteObservationLinks } from "./agent-observations.js";
import type { AgentOriginal } from "../../sdk/agent-memory.js";
import { SqliteAgentInbox, type AgentInboxStore } from "./agent-inbox.js";
import { SqliteAgentDigests, type AgentDigestStore } from "./agent-digests.js";
import type Database from "better-sqlite3";
import type { ReturnReceipt, ReturnTarget } from "../../sdk/return-channel.js";

export type ReturnOrigin = Pick<ReturnTarget, "source" | "principalId" | "revision" | "conversationRef"> & {
  commandPlugin?: string;
  agentPlugin?: string;
};

export interface PendingReturn extends ReturnTarget {
  createdAt?: string;
  phase: string;
  question: string | null;
  key: string;
  generation: number;
  state: "ready" | "unknown";
}

export interface QuestionReservation {
  taskId: string;
  attemptId: string;
  inputVersion: number;
  phase: string;
  eventId: string;
  key: string;
  question: string;
  generation: number;
  state: "unknown" | "sent";
}

export interface ReturnStore {
  readonly links?: SqliteObservationLinks;
  readonly inbox?: AgentInboxStore;
  readonly digests?: AgentDigestStore;
  record(eventId: string, origin: ReturnOrigin): void;
  bind(eventId: string, taskId: string): void;
  origin(eventId: string): (ReturnOrigin & { rootTaskId?: string }) | undefined;
  destination(taskId: string): ReturnOrigin | undefined;
  rootEventId(taskId: string): string | undefined;
  sentReportTask?(deliveryId: string): string | undefined;
  sentQuestionTask?(deliveryId: string): string | undefined;
  questionReservation?(deliveryId: string): QuestionReservation | undefined;
  pending(): PendingReturn[];
  indexInput?(taskId: string, version: number, eventId: string, kind: AgentOriginal["kind"], fingerprint: string): void;
  inputAt?(taskId: string, version: number): { eventId: string; kind: AgentOriginal["kind"]; fingerprint: string } | undefined;
  uncontested?(taskId: string, subscriptionKey: string, privateStop?: string): boolean;
  activeAgentTaskIds?(origin: ReturnOrigin): string[];
  sentQuestion?(taskId: string, attemptId: string, version: number, phase: string):
    { eventId: string; question: string; key: string } | undefined;
  pendingQuestion?(taskId: string, attemptId: string, version: number, phase: string):
    { deliveryId: string; eventId: string; question: string; key: string; state: "ready" | "unknown"; generation: number } | undefined;
  reserve(row: PendingReturn): boolean;
  resolve(row: PendingReturn, outcome: ReturnReceipt | "expired", now: string): boolean | void;
}

const identity = "source, principal_id AS principalId, revision, conversation_ref AS conversationRef";

export class SqliteReturns implements ReturnStore {
  readonly links: SqliteObservationLinks;
  readonly inbox: AgentInboxStore;
  readonly digests: AgentDigestStore;
  constructor(private readonly db: Database.Database) {
    // Isolate at insertion, including notices from other producers and subsequent
    // boots without an adapter. Shared polling only ever selects status 'pending'.
    // Replace the earlier two-kind trigger atomically on existing databases.
    db.transaction(() => db.exec(`
      CREATE INDEX IF NOT EXISTS idx_subscriptions_task ON subscriptions(task_id);
      CREATE INDEX IF NOT EXISTS idx_messages_agent_assignment ON messages(task_id, msg_type, direction, attempt_id);
      CREATE TABLE IF NOT EXISTS return_origins (
        event_id TEXT PRIMARY KEY REFERENCES events(event_id),
        source TEXT NOT NULL, principal_id TEXT NOT NULL,
        revision TEXT NOT NULL, conversation_ref TEXT NOT NULL,
        task_id TEXT UNIQUE REFERENCES tasks(task_id)
      );
      CREATE TABLE IF NOT EXISTS agent_input_versions (
        task_id TEXT NOT NULL REFERENCES tasks(task_id), version INTEGER NOT NULL,
        event_id TEXT NOT NULL UNIQUE REFERENCES return_origins(event_id),
        kind TEXT NOT NULL, fingerprint TEXT NOT NULL, PRIMARY KEY (task_id, version)
      );
      CREATE TABLE IF NOT EXISTS return_receipts (
        notification_id TEXT PRIMARY KEY REFERENCES notifications(notification_id) ON DELETE CASCADE,
        origin_event_id TEXT NOT NULL REFERENCES return_origins(event_id),
        input_version INTEGER NOT NULL, phase TEXT NOT NULL, question TEXT,
        state TEXT NOT NULL DEFAULT 'ready', generation INTEGER NOT NULL DEFAULT 0
      );
      CREATE INDEX IF NOT EXISTS idx_returns_pending ON notifications(created_at) WHERE status = 'return_pending';
      DROP TRIGGER IF EXISTS isolate_return_notice;
      CREATE TRIGGER isolate_return_notice AFTER INSERT ON notifications
      WHEN NEW.task_id GLOB 'tsk_ret_*' AND NEW.status = 'pending'
      BEGIN
        INSERT INTO return_receipts(notification_id, origin_event_id, input_version, phase, question)
          SELECT NEW.notification_id, o.event_id, t.input_version, t.phase, t.pending_input_request_json
          FROM return_origins o JOIN tasks t ON t.task_id = o.task_id
          WHERE o.task_id = NEW.task_id AND NEW.kind IN ('needs_input', 'result_ready', 'review_required') AND NEW.attempt_id IS NOT NULL;
        UPDATE notifications SET status = CASE
          WHEN EXISTS (SELECT 1 FROM return_receipts WHERE notification_id = NEW.notification_id)
            THEN 'return_pending' ELSE 'suppressed' END
          WHERE notification_id = NEW.notification_id;
      END;
    `))();
    // A pending command must never restart as an ordinary projected event
    // if the host omitted the adapter or selected another planner.
    if (!db.prepare("SELECT 1 FROM pragma_table_info('return_origins') WHERE name = 'command_plugin'").get()) {
      db.exec("ALTER TABLE return_origins ADD COLUMN command_plugin TEXT");
    }
    if (!db.prepare("SELECT 1 FROM pragma_table_info('return_origins') WHERE name = 'agent_plugin'").get()) {
      db.exec("ALTER TABLE return_origins ADD COLUMN agent_plugin TEXT");
    }
    this.links = new SqliteObservationLinks(db);
    this.inbox = new SqliteAgentInbox(db);
    this.digests = new SqliteAgentDigests(db);
  }

  record(eventId: string, origin: ReturnOrigin): void {
    this.db.prepare(`INSERT INTO return_origins(event_id, source, principal_id, revision, conversation_ref, command_plugin, agent_plugin)
      VALUES (?, ?, ?, ?, ?, ?, ?)`).run(eventId, origin.source, origin.principalId, origin.revision, origin.conversationRef,
        origin.commandPlugin ?? null, origin.agentPlugin ?? null);
    this.db.prepare("UPDATE events SET routing_status = 'RETURN_PENDING' WHERE event_id = ?").run(eventId);
  }

  bind(eventId: string, taskId: string): void {
    if (this.db.prepare("UPDATE return_origins SET task_id = ? WHERE event_id = ? AND task_id IS NULL")
      .run(taskId, eventId).changes !== 1) throw new Error("Missing or already bound origin");
  }

  origin(eventId: string) {
    const row = this.db.prepare(`SELECT ${identity}, command_plugin, agent_plugin, task_id FROM return_origins WHERE event_id = ?`)
      .get(eventId) as (ReturnOrigin & { command_plugin: string | null; agent_plugin: string | null; task_id: string | null }) | undefined;
    if (!row) return;
    const { command_plugin, agent_plugin, task_id, ...origin } = row;
    return { ...origin, ...(agent_plugin !== null && { agentPlugin: agent_plugin }), ...(command_plugin !== null && { commandPlugin: command_plugin }),
      ...(task_id !== null && { rootTaskId: task_id }) };
  }

  rootEventId(taskId: string) {
    const row = this.db.prepare("SELECT event_id FROM return_origins WHERE task_id = ?")
      .get(taskId) as { event_id: string } | undefined;
    return row?.event_id;
  }

  destination(taskId: string): ReturnOrigin | undefined {
    const row = this.db.prepare(`SELECT ${identity}, agent_plugin FROM return_origins WHERE task_id = ?`)
      .get(taskId) as (ReturnOrigin & { agent_plugin: string | null }) | undefined;
    if (!row) return;
    const { agent_plugin, ...origin } = row;
    return agent_plugin === null ? origin : { ...origin, agentPlugin: agent_plugin };
  }

  sentQuestion(taskId: string, attemptId: string, version: number, phase: string) {
    const rows = this.db.prepare(`SELECT r.origin_event_id AS eventId, r.question, n.idempotency_key AS key
      FROM notifications n JOIN return_receipts r ON r.notification_id = n.notification_id
      JOIN return_origins o ON o.event_id = r.origin_event_id AND o.task_id = n.task_id
      WHERE n.task_id = ? AND n.attempt_id = ? AND r.input_version = ? AND r.phase = ?
        AND n.kind = 'needs_input' AND r.question IS NOT NULL AND n.status = 'sent' AND r.state = 'sent' LIMIT 2`)
      .all(taskId, attemptId, version, phase) as { eventId: string; question: string; key: string }[];
    return rows.length === 1 ? rows[0] : undefined;
  }

  pendingQuestion(taskId: string, attemptId: string, version: number, phase: string) {
    const rows = this.db.prepare(`SELECT n.notification_id AS deliveryId, r.origin_event_id AS eventId,
        r.question, n.idempotency_key AS key, r.state, r.generation
      FROM notifications n JOIN return_receipts r ON r.notification_id = n.notification_id
      JOIN return_origins o ON o.event_id = r.origin_event_id AND o.task_id = n.task_id
      WHERE n.task_id = ? AND n.attempt_id = ? AND r.input_version = ? AND r.phase = ?
        AND n.kind = 'needs_input' AND r.question IS NOT NULL
        AND n.status = 'return_pending' AND r.state IN ('ready','unknown') LIMIT 2`)
      .all(taskId, attemptId, version, phase) as {
        deliveryId: string; eventId: string; question: string; key: string; state: "ready" | "unknown"; generation: number;
      }[];
    return rows.length === 1 ? rows[0] : undefined;
  }

  indexInput(taskId: string, version: number, eventId: string, kind: AgentOriginal["kind"], fingerprint: string) {
    this.db.prepare("INSERT INTO agent_input_versions(task_id, version, event_id, kind, fingerprint) VALUES (?, ?, ?, ?, ?)")
      .run(taskId, version, eventId, kind, fingerprint);
  }

  inputAt(taskId: string, version: number) {
    return this.db.prepare("SELECT event_id AS eventId, kind, fingerprint FROM agent_input_versions WHERE task_id = ? AND version = ?")
      .get(taskId, version) as { eventId: string; kind: AgentOriginal["kind"]; fingerprint: string } | undefined;
  }

  // Reject ambiguous routing even if the usual newest match is correct.
  // Cancellation and an assignment to another worker both end local proof.
  uncontested(taskId: string, subscriptionKey: string, privateStop?: string) {
    const exact = this.db.prepare(`SELECT task_id FROM subscriptions
      WHERE match_type = ? AND match_key = ? AND active = 1 LIMIT 2`);
    for (const [type, key] of [["task_id", taskId], ["event_key", subscriptionKey]]) {
      const rows = exact.all(type, key) as { task_id: string }[];
      if (rows.length !== 1 || rows[0].task_id !== taskId) return false;
    }
    return !this.db.prepare(`SELECT 1 FROM messages WHERE task_id = ? AND direction = 'outbound'
        AND msg_type = 'attempt.cancel' AND message_id IS NOT ? LIMIT 1`).get(taskId, privateStop ?? null) &&
      !this.db.prepare(`SELECT 1 FROM attempts a WHERE a.task_id = ? AND NOT EXISTS (
        SELECT 1 FROM messages m WHERE m.task_id = a.task_id AND m.attempt_id = a.attempt_id
          AND m.direction = 'outbound' AND m.msg_type = 'attempt.assign'
        GROUP BY m.attempt_id HAVING COUNT(*) = 1 AND MAX(m.worker_id) = a.worker_id)`).get(taskId);
  }

  activeAgentTaskIds(origin: ReturnOrigin) {
    return this.db.prepare(`SELECT t.task_id FROM return_origins o JOIN tasks t ON t.task_id = o.task_id
      WHERE o.source = ? AND o.principal_id = ? AND o.revision = ? AND o.conversation_ref = ?
        AND o.agent_plugin = ? AND t.status NOT IN ('COMPLETED','FAILED','CANCELLED')
      ORDER BY t.created_at, t.task_id`).pluck().all(origin.source, origin.principalId, origin.revision,
        origin.conversationRef, origin.agentPlugin) as string[];
  }

  // A bounded receipt probe increments both counters. Final confirmation
  // adds one more generation. A new delivery after not_sent always has a
  // different reservation, even though the notification ID is unchanged.
  questionReservation(deliveryId: string) {
    return this.db.prepare(`SELECT n.task_id AS taskId, n.attempt_id AS attemptId, r.input_version AS inputVersion,
        r.phase, r.origin_event_id AS eventId, n.idempotency_key AS key, r.question, r.state,
        r.generation - r.digest_checks - (r.state = 'sent') AS generation
      FROM notifications n JOIN return_receipts r USING(notification_id)
      JOIN return_origins o ON o.event_id = r.origin_event_id AND o.task_id = n.task_id
      WHERE n.notification_id = ? AND n.kind = 'needs_input' AND r.question IS NOT NULL
        AND ((n.status = 'return_pending' AND r.state = 'unknown') OR (n.status = 'sent' AND r.state = 'sent'))`)
      .get(deliveryId) as QuestionReservation | undefined;
  }

  sentQuestionTask(deliveryId: string) {
    return this.db.prepare(`SELECT n.task_id FROM notifications n JOIN return_receipts r USING(notification_id)
      WHERE n.notification_id = ? AND n.kind = 'needs_input' AND n.status = 'sent'
        AND r.state = 'sent' AND r.generation >= 2 AND r.question IS NOT NULL`)
      .pluck().get(deliveryId) as string | undefined;
  }

  sentReportTask(deliveryId: string) {
    return this.db.prepare(`SELECT n.task_id FROM notifications n JOIN return_receipts r USING(notification_id)
      WHERE n.notification_id = ? AND n.kind = 'result_ready' AND n.status = 'sent'
        AND r.state = 'sent' AND r.generation >= 2 AND r.digest_id IS NULL AND r.digest_summary IS NULL`)
      .pluck().get(deliveryId) as string | undefined;
  }

  pending(): PendingReturn[] {
    return this.db.prepare(`SELECT ${identity}, n.notification_id AS deliveryId, n.task_id AS taskId,
        n.attempt_id AS attemptId, n.kind, n.idempotency_key AS key, r.input_version AS inputVersion,
        n.created_at AS createdAt, r.phase, r.question, r.state, r.generation
      FROM notifications n JOIN return_receipts r ON r.notification_id = n.notification_id
      JOIN return_origins o ON o.event_id = r.origin_event_id AND o.task_id = n.task_id
      WHERE n.status = 'return_pending' AND r.state IN ('ready','unknown')
      ORDER BY n.created_at, n.rowid`).all() as PendingReturn[];
  }

  // Commit uncertainty BEFORE crossing the transport boundary. Never time out a
  // reservation into a retry. A stale callback cannot settle a newer generation.
  reserve(row: PendingReturn): boolean {
    return this.db.prepare(`UPDATE return_receipts SET state = 'unknown', generation = generation + 1, digest_checks = 0
      WHERE notification_id = ? AND generation = ? AND state = 'ready'
      AND EXISTS (SELECT 1 FROM notifications WHERE notification_id = ? AND status = 'return_pending')`)
      .run(row.deliveryId, row.generation, row.deliveryId).changes === 1;
  }

  resolve(row: PendingReturn, outcome: ReturnReceipt | "expired", now: string) {
    if (outcome === "unknown") return;
    // Expiring a stale question cannot determine an earlier call's outcome.
    const state = outcome === "not_sent" ? "ready" :
      outcome === "expired" && row.state === "unknown" ? "unknown" : outcome;
    return this.db.transaction(() => {
      const changed = this.db.prepare(`UPDATE return_receipts SET state = ?, generation = generation + 1
        WHERE notification_id = ? AND generation = ? AND state = ?`)
        .run(state, row.deliveryId, row.generation, row.state);
      if (changed.changes && outcome === "not_sent" && row.kind === "needs_input") {
        const held = this.inbox.answer?.(row.attemptId, row.inputVersion);
        if (held?.answer?.reservation && held.message.inReplyTo === row.deliveryId) {
          this.inbox.advance(held, { state: "closed" });
        }
      }
      if (changed.changes && outcome !== "not_sent") {
        return this.db.prepare(`UPDATE notifications SET status = ?, updated_at = ?
          WHERE notification_id = ? AND status = 'return_pending'`)
          .run(outcome === "sent" ? "sent" : "suppressed", now, row.deliveryId).changes === 1;
      }
      return false;
    })();
  }
}
