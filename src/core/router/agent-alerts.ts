import { createHash, randomUUID } from "node:crypto";
import { isDeepStrictEqual as same } from "node:util";
import { z } from "zod";
import type { AgentAlertAction, AgentAlertEvent, AgentAlertGrant, AgentAlerts, AgentAlertValue } from "../../sdk/agent-alerts.js";
import type { AgentAttention, AgentDigest } from "../../sdk/agent-attention.js";
import { safeReaderData, snapshot } from "../../sdk/agent-reader-contract.js";
import type { ReturnChannel, ReturnTarget } from "../../sdk/return-channel.js";
import { token } from "../../sdk/return-keys.js";
import { PrincipalSchema, runWithTimeout } from "../../sdk/super-agent-intake.js";
import type { AlertDraft, AlertRow, AlertRule, SqliteAgentAlerts } from "../store/agent-alerts.js";
import { probeDue } from "../store/agent-digests.js";
import { readReceipt } from "./agent-digests.js";

const stamp = z.string().datetime({ offset: true }).refine(s => Number.isFinite(Date.parse(s)));
const revision = z.number().int().safe().positive();
const value = z.custom<AgentAlertValue>(v => safeReaderData(v, 1024));
const line = z.string().min(1).max(450).refine(s => !!s.trim() && !/\p{Cc}/u.test(s));
const proposal = z.object({ key: token, revision, value, when: value, prompt: line, notice: line }).strict();
const action = z.object({ kind: z.enum(["confirm", "revoke"]), id: token, offerId: token,
  principal: PrincipalSchema, conversationRef: token, occurredAt: stamp }).strict();
const observation = z.object({ feed: token, key: token, eventId: token, occurredAt: stamp, revision, value }).strict();
const hash = (data: unknown) => createHash("sha256").update(JSON.stringify(data)).digest("hex");
const button = (rule: AlertRule) => Object.freeze({ offerId: "offer:" + hash(rule), item: rule.target.deliveryId,
  prompt: rule.proposal.prompt, expiresAt: rule.expiresAt });
const noticeId = (row: AlertRow, checkedAt: string) =>
  "reminder:" + hash([row.offer.offerId, row.confirmation, row.confirmedAt, row.change, checkedAt]);

export interface AlertEvidence {
  scope: string;
  binding: string;
  expiresAt: number;
  updatedAt: string;
  conclusion: string;
}

interface Access {
  active(target?: ReturnTarget): boolean;
  occupied(id: string, ref: string): boolean;
  evidence(target: ReturnTarget, digestId?: string): AlertEvidence | undefined;
  authorize: ReturnChannel["authorize"];
  flush(): Promise<void>;
  now(): string;
}

export class PrivateAlerts {
  private readonly admitting = new Set<string>();
  constructor(private readonly db: SqliteAgentAlerts, private readonly source: string,
      private readonly policy: AgentAlerts, private readonly attention: AgentAttention, private readonly access: Access) {}

  // Called only when the ordinary verified result is about to be delivered.
  // A malformed or declined suggestion cannot block that delivery.
  draft(target: ReturnTarget): AlertDraft | undefined {
    try {
      const original = this.access.evidence(target);
      if (!original) return;
      const { scope, conclusion, binding } = original;
      const proposed = this.policy.offer(Object.freeze({ target, scope, conclusion }));
      if (!proposed) return;
      const p = proposal.parse(snapshot(proposed, 8192));
      if (same(p.value, p.when) || Array.from(p.notice).length > this.attention.maxChars) return;
      const end = Math.min(original.expiresAt, Date.parse(this.access.now()) + this.policy.ttlMs);
      const rule = { target, binding, scope, policy: this.policy.revision, feed: this.policy.feed, proposal: p,
        ttlMs: this.policy.ttlMs, expiresAt: new Date(end).toISOString(), nonce: randomUUID() };
      return { rule, offer: button(rule) };
    } catch { return; }
  }

  // Rebuild authority from the confirmed original, never from the event.
  private grant(row: AlertRow, confirmation = row.confirmation): AgentAlertGrant | undefined {
    try {
      const { target, policy, feed, proposal: p, binding, scope, expiresAt } = row.rule;
      if (!confirmation || !this.access.active(target) || policy !== this.policy.revision || feed !== this.policy.feed ||
          row.rule.ttlMs !== this.policy.ttlMs || Array.from(p.notice).length > this.attention.maxChars ||
          target.source !== this.source || !same(button(row.rule), row.offer) ||
          !(Date.parse(this.access.now()) < Date.parse(expiresAt))) return;
      if (confirmation.kind !== "confirm" || confirmation.offerId !== row.offer.offerId ||
          confirmation.principal.actorId !== target.principalId || confirmation.conversationRef !== target.conversationRef ||
          !confirmation.principal.verified || confirmation.principal.isBot) return;
      if (row.confirmation && this.db.action(this.source, confirmation.id) !== hash(confirmation)) return;
      const original = this.access.evidence(target, row.digestId);
      if (!original || original.binding !== binding || original.scope !== scope ||
          !(Date.parse(confirmation.occurredAt) >= Date.parse(original.updatedAt))) return;
      const grant = Object.freeze({ target: Object.freeze(target), confirmationId: confirmation.id,
        key: p.key, feed, scope, expiresAt });
      if (this.policy.current(grant) === true) return grant;
    } catch { return; }
  }

  async respond(input: AgentAlertAction): Promise<boolean> {
    try {
      const a = action.parse(snapshot(input, 8192));
      const { id, principal, conversationRef, offerId } = a;
      if (!this.access.active() || !principal.verified || principal.isBot ||
          Date.parse(a.occurredAt) > Date.parse(this.access.now())) return false;
      const row = this.db.read(offerId);
      if (!row || row.state === "closed" || row.offer.offerId !== offerId || this.access.occupied(id, conversationRef)) return false;
      const { target } = row.rule;
      if (!this.access.active(target) || target.source !== this.source || target.principalId !== principal.actorId ||
          target.conversationRef !== conversationRef) return false;
      if (a.kind === "revoke") {
        if (row.state === "sent" || !row.confirmation || Date.parse(a.occurredAt) < Date.parse(row.confirmation.occurredAt)) return false;
        return this.db.transaction(() => {
          if (!this.db.claim(this.source, "", id, hash(a))) return false;
          this.db.update(row, { state: "closed" });
          return true;
        });
      }
      if (row.confirmation) return same(row.confirmation, a) && !!this.grant(row);
      if (row.state !== "offered" || this.db.action(this.source, id) ||
          !this.grant(row, a) || await this.access.authorize(target) !== true) return false;
      return this.db.transaction(() => {
        if (this.access.occupied(id, conversationRef) || !this.grant(row, a) || !this.db.claim(this.source, "", id, hash(a))) return false;
        this.db.update(row, { state: "active", confirmation: a, confirmedAt: this.access.now() });
        return true;
      });
    } catch { return false; }
  }

  private observe(event: AgentAlertEvent) {
    const rows = this.db.linked(this.source, event.feed, event.key);
    if (!rows.length || !this.db.claim(this.source, event.feed, event.eventId)) return [];
    const candidates: AlertRow[] = [];
    for (const row of rows) {
      if (row.rule.target.source !== this.source || row.rule.feed !== event.feed || row.rule.proposal.key !== event.key) continue;
      if (row.rule.policy !== this.policy.revision || row.rule.ttlMs !== this.policy.ttlMs ||
          Date.parse(this.access.now()) >= Date.parse(row.rule.expiresAt)) {
        this.db.update(row, { state: "closed" });
        continue;
      }
      if (!row.confirmedAt || event.revision <= row.revision ||
          Date.parse(event.occurredAt) < Date.parse(row.observedAt ?? row.confirmedAt)) continue;
      // Even equal events advance the watermark. No model, domain or policy
      // call for a repeat. A newer change cancels an outstanding candidate.
      const data = { revision: event.revision, value: event.value, observedAt: event.occurredAt };
      if (same(event.value, row.value)) {
        // Keep the attention window and one trigger. Only an unexposed
        // candidate may follow the feed to a newer, identical fact.
        const queuedAt = row.queuedAt ?? row.checkedAt;
        if (row.change && !row.reservation && (row.state === "ready" || row.state === "checking") && queuedAt &&
            row.noticeId === noticeId(row, queuedAt)) {
          this.db.update(row, { ...data, change: event, noticeId: noticeId({ ...row, change: event }, queuedAt) });
        } else if (row.change && row.state === "admitted" && !queuedAt && !row.noticeId && !row.reservation) {
          // Initial authorization may still be awaiting a host response or recovery.
          candidates.push(this.db.update(row, { ...data, change: event }));
        } else this.db.update(row, data);
      } else if (row.state !== "active") {
        this.db.update(row, { ...data, state: "closed" });
      } else if (same(event.value, row.rule.proposal.when)) {
        candidates.push(this.db.update(row, { ...data, state: "admitted", change: event, admittedAt: this.access.now() }));
      } else this.db.update(row, data);
    }
    return candidates;
  }

  async publish(input: AgentAlertEvent) {
    try {
      const event = observation.parse(snapshot(input, 8192));
      if (!this.access.active() || event.feed !== this.policy.feed ||
          Date.parse(event.occurredAt) > Date.parse(this.access.now())) return;
      const candidates = this.db.transaction(() => this.observe(event));
      if (!candidates.length) return;
      const ready = await Promise.all(candidates.map(row => this.admit(row)));
      if (ready.some(Boolean)) await this.access.flush();
    } catch { /* Invalid or unlinked observations never fall through to ordinary intake. */ }
  }

  // Record the candidate before awaiting initial authorization so process
  // replacement can recover it with fresh grants, distinct from fail-closed
  // interruption during independent verification.
  private async admit(row: AlertRow): Promise<AlertRow | undefined> {
    const id = row.offer.offerId;
    if (this.admitting.has(id) || !this.access.active()) return;
    this.admitting.add(id);
    try {
      const valid = (r: AlertRow) => r.state === "admitted" && !r.queuedAt && !r.checkedAt && !r.noticeId && !r.reservation &&
        !!r.change && same(r.value, r.rule.proposal.when) && same(r.change.value, r.rule.proposal.when) &&
        r.change.revision === r.revision && (!r.admittedAt || Number.isFinite(Date.parse(r.admittedAt)));
      let eligible = false;
      try {
        eligible = valid(row) && !!this.grant(row) && await this.access.authorize(row.rule.target) === true &&
          ["hold", "interrupt"].includes(this.attention.decide(row.rule.target));
      } catch { /* Keep a failed admission silent. */ }
      // Never close a durable admitted candidate during Router shutdown, while still
      // closing candidates invalidated by source identity rotation or grant loss.
      if (!this.access.active()) return;
      const latest = this.db.read(id);
      if (!latest || latest.state !== "admitted") return;
      if (!valid(latest) || !same(latest.change!.value, row.change?.value)) {
        this.db.update(latest, { state: "closed" });
        return;
      }
      const ready = eligible && !!this.grant(latest) &&
        ["hold", "interrupt"].includes(this.attention.decide(latest.rule.target));
      const queuedAt = latest.admittedAt ?? this.access.now();
      const next = this.db.update(latest, ready
        ? { state: "ready", queuedAt, noticeId: noticeId(latest, queuedAt) }
        : { state: "closed" });
      return ready ? next : undefined;
    } finally {
      this.admitting.delete(id);
    }
  }

  pending() { return this.db.pending(this.source); }

  // The existing digest flush owns timing and serializes the destination.
  // Verification never spends the notice. Reserve before transport and only
  // a definitive not_sent can release the same reservation for another try.
  async send(pending: AlertRow) {
    if (pending.state === "admitted") {
      const promoted = await this.admit(pending);
      if (!promoted) return;
      pending = promoted;
    }
    const id = pending.offer.offerId;
    const read = (expected = pending.state) => {
      const row = this.db.read(id);
      if (!row || row.state !== expected || row.reservation !== pending.reservation) return;
      if (!this.access.active()) return;
      const queuedAt = row.queuedAt ?? row.checkedAt;
      if (!row.change || !queuedAt || row.noticeId !== noticeId(row, queuedAt) ||
          !same(row.value, row.rule.proposal.when) || !this.grant(row)) {
        this.db.update(row, { state: "closed" });
        return;
      }
      return row;
    };
    const probe = pending.state === "unknown", now = this.access.now();
    if (probe && (!this.attention.receipt || !probeDue(pending.checks, pending.updatedAt, now))) return;
    const row = read();
    if (!row) return;
    const { target, proposal: { notice } } = row.rule;
    const decide = () => {
      const choice = this.attention.decide(target);
      if (choice === "silent" || choice === "available") {
        const latest = read();
        if (latest) this.db.update(latest, { state: "closed" });
      }
      return choice === "interrupt";
    };
    if (!decide() || (!probe && Date.parse(now) - Date.parse(row.queuedAt ?? row.checkedAt!) < this.attention.windowMs)) return;
    const authorized = await this.access.authorize(target);
    const interrupt = authorized === true && decide();
    let current = read();
    if (!current) return;
    if (authorized !== true) { this.db.update(current, { state: "closed" }); return; }
    if (!interrupt) return;
    if (!probe) {
      const grant = this.grant(current);
      if (!grant) return;
      // Reserve before the asynchronous read. Interrupted checks never
      // authorize disclosure. A receipt lookup never runs the verifier.
      const checking = this.db.update(current, { state: "checking" });
      let passed = false;
      try {
        passed = await runWithTimeout(5000, signal =>
          this.policy.verify(snapshot({ ...grant, ...checking.change! }, 32768), signal), "alert verification") === true;
      } catch { /* An ambiguous read cannot prove the change. */ }
      if (passed) {
        try { passed = await this.access.authorize(target) === true; }
        catch { passed = false; }
      }
      current = read("checking");
      if (!current) return;
      if (!passed) { this.db.update(current, { state: "closed" }); return; }
      const choice = this.attention.decide(target);
      // A successful read of the older revision cannot verify the new
      // candidate. Keep it for the next normal flush, without a send.
      if (choice !== "interrupt" || current.noticeId !== checking.noticeId) {
        this.db.update(current, { state: choice === "hold" || choice === "interrupt" ? "ready" : "closed" });
        return;
      }
    }
    const { source, principalId, revision, conversationRef } = target;
    const digest: AgentDigest = Object.freeze({ source, principalId, revision, conversationRef, deliveryId: current.noticeId!,
      summary: notice, items: Object.freeze([]), reminder: true });
    const reserved = this.db.update(current, { state: "unknown", checks: probe ? current.checks + 1 : 0,
      reservation: current.generation + 1, updatedAt: this.access.now() });
    const outcome = probe ? await readReceipt(() => this.attention.receipt!(digest))
      : await this.attention.deliver(digest);
    if (outcome !== "sent" && outcome !== "not_sent") return;
    const latest = this.db.read(id);
    if (latest?.state === "unknown" && latest.reservation === reserved.reservation) {
      this.db.update(latest, { state: outcome === "sent" ? "sent" : "ready" });
    }
  }
}
