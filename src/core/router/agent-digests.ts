import type { PrivateAlerts } from "./agent-alerts.js";
import type { AlertRow } from "../store/agent-alerts.js";
import type { AgentAlertOffer } from "../../sdk/agent-alerts.js";
import { createHash } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import type { AgentAttention, AgentDigest } from "../../sdk/agent-attention.js";
import type { ReturnIdentity, ReturnReceipt, ReturnTarget } from "../../sdk/return-channel.js";
import { probeDue, type AgentDigestStore, type StoredReport } from "../store/agent-digests.js";
import type { PendingReturn } from "../store/return-channels.js";
import { returnTarget } from "./agent-reports.js";

interface Verified {
  target: ReturnTarget;
  title: string;
  conclusion: string;
}

function preview(text: string, size: number) {
  const points = Array.from(text.replace(/[\s\p{Cc}\u202a-\u202e\u2066-\u2069]+/gu, " ").trim());
  return points.length <= size ? points.join("") : points.slice(0, size - 1).join("") + "…";
}

function summarize(results: Verified[], limit: number, language?: AgentAttention["language"]) {
  const total = results.length;
  const heading = language === "zh-CN" ? total + " 项结果已核验" : total + (total === 1 ? " verified result" : " verified results");
  const count = Math.min(total, 6, Math.max(1, Math.floor((limit - heading.length - 12) / 30)));
  const more = count < total ? "\n+" + (total - count) + (language === "zh-CN" ? " 项" : " more") : "";
  const width = Math.min(140, Math.floor((limit - heading.length - more.length) / count) - 7);
  return heading + results.slice(0, count).map(({ title, conclusion }, index) => {
    const label = preview(title, Math.floor(width / 3));
    return "\n" + (index + 1) + ". " + label + " — " + preview(conclusion, width - Array.from(label).length);
  }).join("") + more;
}

// A late answer to a timed-out read cannot settle a newer reservation.
export async function readReceipt(receipt: () => ReturnReceipt | Promise<ReturnReceipt>): Promise<ReturnReceipt> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([receipt(), new Promise<ReturnReceipt>(resolve => {
      timer = setTimeout(() => resolve("unknown"), 5_000);
    })]);
  } finally { clearTimeout(timer); }
}

function digestKey(items: readonly ReturnTarget[], summary: string, offers?: readonly AgentAlertOffer[]) {
  return "digest:" + createHash("sha256").update(JSON.stringify([items, summary, ...(offers?.length ? [offers] : [])])).digest("hex");
}

function decision(policy: AgentAttention, target: ReturnTarget) {
  try { return policy.decide(Object.freeze(target)); } catch { return "hold"; }
}

function roomKey({ source, principalId, revision }: ReturnIdentity, conversationRef: string) {
  return JSON.stringify([source, principalId, revision, conversationRef]);
}

export class AgentDigests {
  private readonly busy = new Set<string>();
  private readonly foreground = new Map<string, number>();
  constructor(private readonly store: AgentDigestStore, private readonly now: () => string,
      private readonly current: (row: PendingReturn, purpose: "publish" | "receipt") => Verified | false | undefined,
      private readonly authorize: (target: ReturnTarget) => Promise<boolean>) {}

  // Foreground turns may overlap. Only the last one to settle frees the room.
  // Never await a turn from a flush, since the adapter can itself flush.
  async prioritize<T>(owner: ReturnIdentity, ref: string, run: () => T | Promise<T>): Promise<T> {
    const key = roomKey(owner, ref);
    this.foreground.set(key, (this.foreground.get(key) ?? 0) + 1);
    try { return await run(); }
    finally {
      const left = this.foreground.get(key)! - 1;
      if (left) this.foreground.set(key, left);
      else this.foreground.delete(key);
    }
  }

  // Rebuild the confirmed envelope from its ordered receipt handles. Only
  // the selected report will be opened and authorized as a predecessor.
  selected(digestId: string, deliveryId: string) {
    const members = this.store.sentMembers(digestId);
    const selected = members.find(m => m.row.deliveryId === deliveryId);
    if (!selected?.summary || members.some(m => m.digestId !== digestId || m.summary !== selected.summary ||
        m.updatedAt !== selected.updatedAt || m.checks !== selected.checks) ||
        digestKey(members.map(m => returnTarget(m.row)), selected.summary, this.store.alerts?.offers(digestId)) !== digestId) return;
    return selected;
  }

  async flush(rows: PendingReturn[], policy: AgentAttention, alerts?: PrivateAlerts) {
    const groups = new Map<string, PendingReturn[]>();
    for (const row of rows) {
      if (row.kind !== "result_ready") continue;
      const key = roomKey(row, row.conversationRef);
      if (!groups.has(key)) groups.set(key, []);
      groups.get(key)!.push(row);
    }
    const notices = new Map<string, AlertRow[]>();
    for (const row of alerts?.pending() ?? []) {
      const key = roomKey(row.rule.target, row.rule.target.conversationRef);
      if (!groups.has(key)) groups.set(key, []);
      if (!notices.has(key)) notices.set(key, []);
      notices.get(key)!.push(row);
    }
    const work: Promise<void>[] = [];
    for (const [key, members] of groups) {
      const occupied = () => this.foreground.has(key);
      if (this.busy.has(key) || occupied()) continue;
      this.busy.add(key);
      // Reserve the conversation before invoking any adapter. A callback
      // can itself flush without waiting on its own in-flight operation.
      work.push(Promise.resolve().then(async () => {
        if (members.length && !occupied()) await this.process(members, policy, alerts);
        for (const notice of notices.get(key) ?? []) {
          if (occupied()) break;
          try { await alerts!.send(notice, occupied); } catch { /* A reserved effect stays unknown. */ }
        }
      })
        .finally(() => this.busy.delete(key)));
    }
    await Promise.allSettled(work);
  }

  // A failed read may recover. Only a definite negative verdict retires a
  // ready member. Never split or alter an outstanding receipt here.
  private candidate(member: StoredReport) {
    const result = this.current(member.row, member.state === "unknown" ? "receipt" : "publish");
    if (result === false && member.state === "ready") this.store.change([member], "silent", this.now());
    return result || undefined;
  }

  private async process(rows: PendingReturn[], policy: AgentAttention, alerts?: PrivateAlerts) {
    const ready: StoredReport[] = [];
    const uncertain = new Map<string, StoredReport[]>();
    const now = this.now();
    for (const row of rows) {
      const member = this.store.report(row.taskId);
      if (!member || !isDeepStrictEqual(row, member.row)) continue;
      if (member.state === "unknown") {
        const { digestId, checks, updatedAt } = member;
        if (!digestId || !policy.receipt || !probeDue(checks, updatedAt, now)) continue;
        if (!uncertain.has(digestId)) uncertain.set(digestId, []);
        uncertain.get(digestId)!.push(member);
      } else if (member.state === "ready") {
        const result = this.candidate(member);
        if (!result) continue;
        const choice = decision(policy, result.target);
        if (choice === "silent" || choice === "available") this.store.change([member], choice, now);
        else if (choice === "interrupt") ready.push(member);
      }
    }
    const work = Array.from(uncertain.values(), batch => this.send(batch, policy, alerts));
    const due = (m: StoredReport) => Date.parse(now) - Date.parse(m.row.createdAt!) >= policy.windowMs;
    if (ready.some(due)) work.push(this.send(ready, policy, alerts));
    await Promise.allSettled(work);
  }

  private async send(batch: StoredReport[], policy: AgentAttention, alerts?: PrivateAlerts) {
    const probe = batch[0].state === "unknown";
    // Only a full, already reserved envelope can be reconciled. A change in
    // the underlying material must never turn a probe into a new delivery.
    const grants = await Promise.all(batch.map(async member => {
      try {
        const candidate = this.candidate(member);
        if (!candidate || (probe && decision(policy, candidate.target) !== "interrupt")) return;
        return await this.authorize(Object.freeze(candidate.target)) === true ? candidate : undefined;
      } catch { return undefined; }
    }));
    // Re-read all permissions, artifacts and decisions after the last await.
    // A denied member cannot contribute even a title to a new summary.
    const members: StoredReport[] = [], results: Verified[] = [];
    for (const [i, member] of batch.entries()) {
      const result = grants[i] && this.candidate(member);
      if (!result || !isDeepStrictEqual(result, grants[i]) || decision(policy, result.target) !== "interrupt") continue;
      members.push(member);
      results.push(result);
    }
    if (!members.length || (probe && members.length !== batch.length)) return;
    const { source, principalId, revision, conversationRef } = members[0].row;
    const items = Object.freeze(results.map(r => Object.freeze(r.target)));
    const summary = probe ? members[0].summary! : summarize(results, policy.maxChars, policy.language);
    // Include every original handle and the exact preview in the delivery
    // identity. A partial or changed group cannot query or settle a receipt.
    const drafts = !probe && alerts ? items.flatMap(item => alerts.draft(item) ?? []) : undefined;
    const offers = probe ? this.store.alerts?.offers(members[0].digestId!) : drafts?.map(d => d.offer);
    if (drafts && members.some((m, i) => !isDeepStrictEqual(this.candidate(m), results[i]) ||
        decision(policy, items[i]) !== "interrupt")) return;
    const deliveryId = digestKey(items, summary, offers);
    if (probe && members.some(m => m.digestId !== deliveryId || m.summary !== summary)) return;
    const digest: AgentDigest = Object.freeze({ source, principalId, revision, conversationRef, deliveryId, items, summary,
      ...(offers?.length && { offers: Object.freeze(offers) }) });
    // An inbound request can start during transport authorization. Leave the
    // entire batch untouched until the next flush, including its receipt budget.
    if (this.foreground.has(roomKey(digest, conversationRef))) return;
    const reserved = this.store.change(members, "unknown", this.now(), digest, drafts);
    const outcome = probe ? await readReceipt(() => policy.receipt!(digest)) : await policy.deliver(digest);
    if (outcome === "sent") this.store.change(reserved, "sent", this.now(), digest);
    if (outcome === "not_sent") {
      // Re-evaluate each member now, before returning any of them to the
      // queue. A reboot before the next tick must preserve a negative verdict.
      const stale = new Set(reserved.filter(({ row }) => this.current(row, "publish") === false)
        .map(({ row }) => row.deliveryId));
      this.store.change(reserved, { outcome, stale }, this.now());
    }
  }
}
