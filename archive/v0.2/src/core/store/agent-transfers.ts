import { createHash } from "node:crypto";
import type Database from "better-sqlite3";
import { z } from "zod";
import type { AttemptRecord } from "./types.js";
import type { ObservationWait } from "./agent-observations.js";

const digest = z.string().regex(/^[0-9a-f]{64}$/);
const key = z.string().min(1).max(512);
const version = z.number().int().positive().max(Number.MAX_SAFE_INTEGER);
export const transferHash = (bytes: string) => createHash("sha256").update(bytes).digest("hex");
const material = z.object({ snapshot: digest, capabilities: digest }).strict();
const anchor = z.object({
  taskId: key, attemptId: key, workerId: key, packet: digest,
  messageId: key, checkpointId: key, version, binding: digest, material,
}).strict();
const selection = z.object({
  source: key, id: key, occurredAt: z.string().datetime({ offset: true }),
  successor: key, target: key, material, inputVersion: version,
  // Commitments to the authenticated room, grant and exact input at selection.
  authority: digest, input: digest,
}).strict();
export type TransferAnchor = z.infer<typeof anchor>;
export type TransferSelection = z.infer<typeof selection>;

// Reconfirmation never allocates an attempt or changes the selected pair.
// The Router separately proves the human input, grant and live authority.
function follows(previous: TransferSelection, next: TransferSelection) {
  return next.source === previous.source && next.successor === previous.successor &&
    next.target === previous.target && next.material.snapshot === previous.material.snapshot &&
    next.material.capabilities === previous.material.capabilities && next.id !== previous.id &&
    next.inputVersion > previous.inputVersion && next.input !== previous.input &&
    next.authority !== previous.authority && Date.parse(next.occurredAt) >= Date.parse(previous.occurredAt);
}

type ConfirmationRow = { successor: string; input_version: number; source: string; action: string;
  decision: string; previous: string; proof: string };
const confirmationProof = (previous: string, decision: string) =>
  transferHash(JSON.stringify(["axon.observation.reconfirmation.v1", previous, decision]));

// The authenticated registration at park time is the only source of the
// old Worker's declaration. Never reconstruct it from a later registration.
export function transferMaterial(raw: string) {
  try {
    const c = JSON.parse(raw);
    if (c.runtime !== "axon.super-agent" || c.supportsObservationWait !== true ||
        c.supportsResume !== true || c.inputAckGranularity !== "processed") return;
    return material.parse({ snapshot: c.agentObservationSnapshot, capabilities: transferHash(raw) });
  } catch { return; }
}

export function transferAnchor(att: Pick<AttemptRecord, "attemptId" | "taskId" | "workerId" | "packetJson">,
    wait: Pick<ObservationWait, "messageId" | "checkpointId" | "binding" | "version">,
    declared: TransferAnchor["material"]): TransferAnchor {
  return anchor.parse({ taskId: att.taskId, attemptId: att.attemptId, workerId: att.workerId,
    packet: transferHash(att.packetJson), messageId: wait.messageId, checkpointId: wait.checkpointId,
    version: wait.version, binding: transferHash(wait.binding), material: declared });
}

type Row = { origin: string; stamp: string; successor: string | null; task: string | null;
  source: string | null; action: string | null; choice: string | null; proof: string };

// This row is an append-only decision attached to a processed wait.
// Only routing code inside the ownership transaction may call select().
export class SqliteObservationTransfers {
  constructor(private readonly db: Database.Database) {
    db.exec(`CREATE TABLE IF NOT EXISTS agent_observation_transfers (
      origin TEXT PRIMARY KEY REFERENCES agent_observation_waits(attempt) ON DELETE CASCADE,
      stamp TEXT NOT NULL, successor TEXT UNIQUE, task TEXT UNIQUE, source TEXT, action TEXT,
      choice TEXT, proof TEXT NOT NULL, UNIQUE(source, action)
    ) WITHOUT ROWID;
    CREATE TABLE IF NOT EXISTS agent_observation_transfer_offers (
      successor TEXT PRIMARY KEY REFERENCES agent_observation_transfers(successor) ON DELETE CASCADE,
      offer TEXT, released INTEGER NOT NULL DEFAULT 0
    ) WITHOUT ROWID;
    CREATE TABLE IF NOT EXISTS agent_observation_transfer_confirmations (
      successor TEXT NOT NULL REFERENCES agent_observation_transfers(successor) ON DELETE CASCADE,
      input_version INTEGER NOT NULL, source TEXT NOT NULL, action TEXT NOT NULL,
      decision TEXT NOT NULL, previous TEXT NOT NULL, proof TEXT NOT NULL,
      PRIMARY KEY(successor, input_version), UNIQUE(source, action), UNIQUE(previous)
    ) WITHOUT ROWID`);
  }

  stage(value: TransferAnchor) {
    const checked = anchor.parse(value), stamp = JSON.stringify(checked);
    this.db.prepare("INSERT INTO agent_observation_transfers(origin, stamp, proof) VALUES (?, ?, ?)")
      .run(checked.attemptId, stamp, transferHash(stamp));
  }

  private read(row?: Row) {
    if (!row) return;
    const original = anchor.parse(JSON.parse(row.stamp));
    const choice = row.choice === null ? undefined : selection.parse(JSON.parse(row.choice));
    const proof = transferHash(row.choice === null ? row.stamp : JSON.stringify([row.stamp, row.choice]));
    if (proof !== row.proof || row.origin !== original.attemptId || row.successor !== (choice?.successor ?? null) ||
        row.task !== (choice ? original.taskId : null) || row.action !== (choice?.id ?? null) ||
        row.source !== (choice?.source ?? null)) throw Error("Invalid observation ownership record");
    return { original, choice };
  }

  from(attempt: string) {
    return this.read(this.db.prepare("SELECT * FROM agent_observation_transfers WHERE origin = ?")
      .get(attempt) as Row | undefined);
  }

  forTask(taskId: string) {
    return this.read(this.db.prepare("SELECT * FROM agent_observation_transfers WHERE task = ?")
      .get(taskId) as Row | undefined);
  }

  to(attempt: string) {
    return this.read(this.db.prepare("SELECT * FROM agent_observation_transfers WHERE successor = ?")
      .get(attempt) as Row | undefined);
  }

  // Keep from(), to() and forTask() as immutable evidence of the original
  // selection. A caller must explicitly opt into the checked decision chain.
  private readDecisions(attempt: string) {
    const row = this.db.prepare("SELECT * FROM agent_observation_transfers WHERE successor = ?")
      .get(attempt) as Row | undefined;
    const record = this.read(row);
    if (!row || !record?.choice) return;
    const initial = record.choice, history: TransferSelection[] = [initial];
    let current = initial, proof = row.proof;
    const rows = this.db.prepare(`SELECT * FROM agent_observation_transfer_confirmations
      WHERE successor = ? ORDER BY input_version`).all(attempt) as ConfirmationRow[];
    for (const item of rows) {
      const next = selection.parse(JSON.parse(item.decision));
      if (item.successor !== attempt || item.input_version !== next.inputVersion ||
          item.source !== next.source || item.action !== next.id || next.id === initial.id ||
          item.previous !== proof || item.proof !== confirmationProof(proof, item.decision) ||
          !follows(current, next)) throw Error("Invalid observation confirmation record");
      history.push(next);
      current = next;
      proof = item.proof;
    }
    return { original: record.original, initial, current, history, proof };
  }

  decisions(attempt: string) {
    return this.db.transaction(() => this.readDecisions(attempt))();
  }

  // Called only inside the Router's authorization and action-claim transaction.
  // Compare the exact prior decision and both reservations before appending.
  // Never update the initial choice, its packet, the inbound receipt or an offer.
  reconfirm(value: TransferAnchor, previous: TransferSelection, next: TransferSelection) {
    return this.db.transaction(() => {
      const original = anchor.parse(value), before = selection.parse(previous), after = selection.parse(next);
      if (!follows(before, after)) return false;
      const chain = this.readDecisions(before.successor);
      if (!chain || JSON.stringify(chain.original) !== JSON.stringify(original) ||
          JSON.stringify(chain.current) !== JSON.stringify(before)) return false;
      const wait = this.wait(before.successor);
      if (!wait || wait.offer !== null || wait.released !== 0 || wait.messageId !== original.messageId ||
          wait.checkpointId !== original.checkpointId || wait.version !== original.version ||
          transferHash(wait.binding) !== original.binding) return false;
      const decision = JSON.stringify(after), proof = confirmationProof(chain.proof, decision);
      return this.db.prepare(`INSERT OR IGNORE INTO agent_observation_transfer_confirmations
        (successor, input_version, source, action, decision, previous, proof)
        SELECT ?, ?, ?, ?, ?, ?, ?
        WHERE NOT EXISTS (SELECT 1 FROM agent_observation_transfers WHERE source = ? AND action = ?)
        AND EXISTS (SELECT 1 FROM agent_observation_transfers t
          JOIN agent_observation_transfer_offers s ON s.successor = t.successor
          JOIN agent_observation_waits w ON w.attempt = t.origin
          WHERE t.origin = ? AND t.task = ? AND t.successor = ?
            AND s.offer IS NULL AND s.released = 0 AND w.offer IS NULL AND w.released = 0
            AND w.message_id = ? AND w.checkpoint_id = ? AND w.version = ? AND w.binding = ?)`)
        .run(after.successor, after.inputVersion, after.source, after.id, decision, chain.proof, proof,
          after.source, after.id, original.attemptId, original.taskId, before.successor,
          original.messageId, original.checkpointId, original.version, wait.binding).changes === 1;
    }).immediate();
  }

  // The predecessor's wait remains untouched, including its real inbound
  // message ID. Only the successor's outbound reservation is mutable here.
  wait(attempt: string) {
    return this.db.prepare(`SELECT w.message_id AS messageId, w.binding, w.checkpoint_id AS checkpointId,
      w.version, s.offer, s.released FROM agent_observation_transfer_offers s
      JOIN agent_observation_transfers t ON t.successor = s.successor
      JOIN agent_observation_waits w ON w.attempt = t.origin
      WHERE s.successor = ?`).get(attempt) as ObservationWait | undefined;
  }

  advance(attempt: string, prior: ObservationWait, offer: string | null, release: boolean) {
    // Once an offer exists, only its exact acceptance can advance it.
    if (prior.released !== 0 || !offer || (release ? prior.offer !== offer : prior.offer !== null)) {
      throw Error("Invalid successor reservation");
    }
    const result = this.db.prepare(`UPDATE agent_observation_transfer_offers SET offer = ?, released = ?
      WHERE successor = ? AND offer IS ? AND released = 0 AND EXISTS (
        SELECT 1 FROM agent_observation_transfers t JOIN agent_observation_waits w ON w.attempt = t.origin
        WHERE t.successor = ? AND w.message_id = ? AND w.binding = ? AND w.checkpoint_id = ?
          AND w.version = ? AND w.offer IS NULL AND w.released = 0)`)
      .run(offer, Number(release), attempt, prior.offer, attempt, prior.messageId, prior.binding,
        prior.checkpointId, prior.version);
    if (result.changes !== 1) throw Error("Observation successor changed");
  }

  select(value: TransferAnchor, next: TransferSelection) {
    return this.db.transaction(() => {
      if (!this.reserve(value, next)) return false;
      this.db.prepare("INSERT INTO agent_observation_transfer_offers(successor) VALUES (?)").run(next.successor);
      return true;
    }).immediate();
  }

  private reserve(value: TransferAnchor, next: TransferSelection) {
    const before = anchor.parse(value), after = selection.parse(next);
    if (before.attemptId === after.successor || before.workerId === after.target ||
        before.material.snapshot !== after.material.snapshot || after.inputVersion < before.version) return false;
    const wait = this.db.prepare("SELECT binding FROM agent_observation_waits WHERE attempt = ?")
      .get(before.attemptId) as { binding: string } | undefined;
    if (!wait || transferHash(wait.binding) !== before.binding) return false;
    const stamp = JSON.stringify(before), choice = JSON.stringify(after);
    const proof = transferHash(JSON.stringify([stamp, choice]));
    // No offer, no release, no previous choice. An action cannot be replayed
    // against a different task. A successor cannot itself become a donor.
    return this.db.prepare(`UPDATE OR IGNORE agent_observation_transfers
      SET successor = ?, task = ?, source = ?, action = ?, choice = ?, proof = ?
      WHERE origin = ? AND stamp = ? AND proof = ? AND successor IS NULL
      AND NOT EXISTS (SELECT 1 FROM agent_observation_transfers WHERE successor = ? OR origin = ?)
      AND NOT EXISTS (SELECT 1 FROM agent_observation_transfer_confirmations WHERE source = ? AND action = ?)
      AND EXISTS (SELECT 1 FROM agent_observation_waits WHERE attempt = ? AND message_id = ?
        AND binding = ? AND checkpoint_id = ? AND version = ? AND offer IS NULL AND released = 0)`)
      .run(after.successor, before.taskId, after.source, after.id, choice, proof,
        before.attemptId, stamp, transferHash(stamp), before.attemptId, after.successor,
        after.source, after.id, before.attemptId,
        before.messageId, wait.binding, before.checkpointId, before.version).changes === 1;
  }
}
