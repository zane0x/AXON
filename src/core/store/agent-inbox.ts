import { SqliteAgentScans } from "./agent-scans.js";
import { SqliteAgentControls } from "./agent-controls.js";
import type Database from "better-sqlite3";
import type { AgentTurn } from "../../sdk/agent-conversation.js";
import { SqliteAgentReferences } from "./agent-references.js";
import type { AgentMessage, AgentReceipt } from "../../sdk/super-agent.js";
import type { SuperAgentAssessmentProposal, SuperAgentSourceInstance } from "../../sdk/super-agent-intake.js";

export type AnswerBinding = {
  root: string;
  taskId: string;
  attemptId: string;
  workerId: string;
  inputVersion: number;
  requestId: string;
} & ({ sentAt: string; reservation?: never } | {
  reservation: { generation: number; startedAt: string };
  sentAt?: never;
});

interface InboxInput {
  source: string;
  id: string;
  identity: SuperAgentSourceInstance;
  message: AgentMessage;
  name: string;
  attention: boolean;
  contract?: string;
  revision: string;
  policyRevision: string;
  expiresAt: number;
  assessor?: string;
  conversation?: string;
  combined?: string;
  clarificationId?: string;
  answer?: AnswerBinding;
  successor?: { deliveryId: string; digestId?: string; binding: string; scope: string };
}

interface InboxProgress {
  state: "received" | "assessing" | "decided" | "submitting" | "routed" | "closed";
  probes?: number;
  supersededBy?: { eventId: string; fingerprint: string };
  turn?: AgentTurn;
  proposal?: SuperAgentAssessmentProposal;
  taskId?: string;
  outcome?: Pick<AgentReceipt, "disposition" | "reason">;
}

export type InboxEntry = InboxInput & InboxProgress & { generation: number };

export interface AgentReferences {
  claim(scope: string, deliveryId: string, source: string, id: string, fingerprint: string): number;
  confirm(scope: string, deliveryId: string, sequence: number, hashes: readonly string[]): void;
  resolve(scope: string, deliveryId: string): { source: string; id: string; hashes: readonly string[] } | undefined;
  consume(scope: string, deliveryId: string, source: string, id: string): boolean;
  consumedBy(scope: string, deliveryId: string): { source: string; id: string } | undefined;
}

export interface DeferredCorrection {
  attemptId: string;
  inputVersion: number;
  taskId: string;
  source: string;
  eventId: string;
  fingerprint: string;
}

export interface AgentInboxStore {
  readonly scans?: SqliteAgentScans;
  readonly controls?: SqliteAgentControls;
  transaction<T>(fn: () => T): T;
  references(now: () => number): AgentReferences;
  read(source: string, id: string): InboxEntry | undefined;
  answer?(attemptId: string, version: number): InboxEntry | undefined;
  deferredCorrection?(attemptId: string, version: number): DeferredCorrection | undefined;
  setDeferredCorrection?(record: DeferredCorrection): void;
  clearDeferredCorrection?(attemptId: string, version: number): void;
  listDeferredCorrections?(): DeferredCorrection[];
  successor?(deliveryId: string): { source: string; id: string; binding: string } | undefined;
  pending(source: string): string[];
  work?(source: string, revision: string, principal: string, room: string, now: number): string[];
  insert(input: InboxInput): InboxEntry;
  advance(entry: InboxEntry, progress: InboxProgress): InboxEntry;
}

// The local ID is source-wide, including across adapter revisions. Keep the
// authenticated input immutable and commit each transition before its effect.
export class SqliteAgentInbox implements AgentInboxStore {
  readonly scans: SqliteAgentScans;
  readonly controls: SqliteAgentControls;
  constructor(private readonly db: Database.Database) {
    this.scans = new SqliteAgentScans(db);
    this.controls = new SqliteAgentControls(db);
    db.exec(`
      CREATE TABLE IF NOT EXISTS agent_inbox (
        source TEXT NOT NULL, local_id TEXT NOT NULL, input_json TEXT NOT NULL,
        state TEXT NOT NULL, generation INTEGER NOT NULL, progress_json TEXT NOT NULL,
        PRIMARY KEY (source, local_id)
      );
      CREATE TABLE IF NOT EXISTS agent_successors (
        delivery_id TEXT PRIMARY KEY, source TEXT NOT NULL, local_id TEXT NOT NULL, binding TEXT NOT NULL,
        UNIQUE (source, local_id), FOREIGN KEY (source, local_id) REFERENCES agent_inbox(source, local_id)
      );
      CREATE INDEX IF NOT EXISTS agent_inbox_pending ON agent_inbox(source)
        WHERE state NOT IN ('routed', 'closed');
      -- Retain the immutable source ID after a definite non-send, but
      -- allow a fresh answer to a later delivery of that same question.
      CREATE UNIQUE INDEX IF NOT EXISTS agent_inbox_active_answer ON agent_inbox(
        json_extract(input_json,'$.answer.attemptId'), json_extract(input_json,'$.answer.inputVersion'))
        WHERE state = 'received' AND json_type(input_json,'$.answer') = 'object';
      DROP INDEX IF EXISTS agent_inbox_answer;
      CREATE TABLE IF NOT EXISTS agent_deferred_corrections (
        attempt_id TEXT NOT NULL,
        input_version INTEGER NOT NULL,
        task_id TEXT NOT NULL,
        source TEXT NOT NULL,
        event_id TEXT NOT NULL UNIQUE,
        fingerprint TEXT NOT NULL,
        PRIMARY KEY (attempt_id, input_version)
      );
    `);
  }

  transaction<T>(fn: () => T): T {
    return this.db.transaction(fn).immediate();
  }

  references(now: () => number): AgentReferences {
    return this.transaction(() => new SqliteAgentReferences(this.db, now));
  }

  read(source: string, id: string): InboxEntry | undefined {
    const row = this.db.prepare(`SELECT input_json, state, generation, progress_json FROM agent_inbox
      WHERE source = ? AND local_id = ?`).get(source, id) as
      { input_json: string; state: InboxEntry["state"]; generation: number; progress_json: string } | undefined;
    if (!row) return;
    return { ...JSON.parse(row.input_json), ...JSON.parse(row.progress_json), source, id,
      state: row.state, generation: row.generation };
  }

  successor(deliveryId: string) {
    return this.db.prepare("SELECT source, local_id AS id, binding FROM agent_successors WHERE delivery_id = ?")
      .get(deliveryId) as { source: string; id: string; binding: string } | undefined;
  }

  answer(attemptId: string, version: number) {
    const row = this.db.prepare(`SELECT source, local_id AS id FROM agent_inbox
      WHERE state = 'received' AND json_type(input_json,'$.answer') = 'object'
        AND json_extract(input_json,'$.answer.attemptId') = ?
        AND json_extract(input_json,'$.answer.inputVersion') = ?`).get(attemptId, version) as
      { source: string; id: string } | undefined;
    return row && this.read(row.source, row.id);
  }

  deferredCorrection(attemptId: string, version: number): DeferredCorrection | undefined {
    return this.db.prepare(`SELECT attempt_id AS attemptId, input_version AS inputVersion,
        task_id AS taskId, source, event_id AS eventId, fingerprint
      FROM agent_deferred_corrections WHERE attempt_id = ? AND input_version = ?`).get(attemptId, version) as
      DeferredCorrection | undefined;
  }

  setDeferredCorrection(record: DeferredCorrection): void {
    this.db.prepare(`INSERT OR REPLACE INTO agent_deferred_corrections
      (attempt_id, input_version, task_id, source, event_id, fingerprint)
      VALUES (?, ?, ?, ?, ?, ?)`).run(record.attemptId, record.inputVersion, record.taskId,
        record.source, record.eventId, record.fingerprint);
  }

  clearDeferredCorrection(attemptId: string, version: number): void {
    this.db.prepare("DELETE FROM agent_deferred_corrections WHERE attempt_id = ? AND input_version = ?")
      .run(attemptId, version);
  }

  listDeferredCorrections(): DeferredCorrection[] {
    return this.db.prepare(`SELECT attempt_id AS attemptId, input_version AS inputVersion,
        task_id AS taskId, source, event_id AS eventId, fingerprint
      FROM agent_deferred_corrections ORDER BY rowid`).all() as DeferredCorrection[];
  }

  pending(source: string): string[] {
    return this.db.prepare(`SELECT local_id FROM agent_inbox
      WHERE source = ? AND state NOT IN ('routed', 'closed') AND json_type(input_json,'$.answer') IS NULL
      ORDER BY rowid`).pluck().all(source) as string[];
  }

  // Filter by authenticated scope before loading any task or message.
  work(source: string, revision: string, principal: string, room: string, now: number) {
    return this.db.prepare(`SELECT local_id FROM agent_inbox WHERE source = ? AND state IN ('routed','submitting')
      AND json_extract(input_json,'$.revision') = ? AND json_extract(input_json,'$.message.principal.actorId') = ?
      AND json_extract(input_json,'$.message.conversationRef') = ? AND json_extract(input_json,'$.expiresAt') > ?
      ORDER BY rowid DESC`).pluck().all(source, revision, principal, room, now) as string[];
  }

  insert(input: InboxInput): InboxEntry {
    const { source, id, ...body } = input;
    if (this.controls.read(source, id)) throw new Error("Reserved source action");
    this.db.prepare(`INSERT INTO agent_inbox (source, local_id, input_json, state, generation, progress_json)
      VALUES (?, ?, ?, 'received', 0, '{}')`).run(source, id, JSON.stringify(body));
    // The admission transaction reserves the delivery permanently, even if
    // the new work subsequently stops. Never edit the original receipt.
    if (input.successor) {
      this.db.prepare("INSERT INTO agent_successors (delivery_id, source, local_id, binding) VALUES (?, ?, ?, ?)")
        .run(input.successor.deliveryId, source, id, input.successor.binding);
    }
    return { ...input, state: "received", generation: 0 };
  }

  advance(entry: InboxEntry, progress: InboxProgress): InboxEntry {
    const { state, ...data } = progress;
    const changed = this.db.prepare(`UPDATE agent_inbox SET state = ?, progress_json = ?, generation = generation + 1
      WHERE source = ? AND local_id = ? AND state = ? AND generation = ?`)
      .run(state, JSON.stringify(data), entry.source, entry.id, entry.state, entry.generation);
    if (changed.changes !== 1) throw new Error("Stale intake transition");
    return { ...entry, ...progress, generation: entry.generation + 1 };
  }
}
