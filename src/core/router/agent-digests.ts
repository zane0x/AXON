import type { PrivateAlerts } from "./agent-alerts.js";
import type { AlertRow } from "../store/agent-alerts.js";
import type { AgentAlertOffer } from "../../sdk/agent-alerts.js";
import { createHash } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import type { AgentAttention, AgentDigest } from "../../sdk/agent-attention.js";
import type { ReturnReceipt, ReturnTarget } from "../../sdk/return-channel.js";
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

export class AgentDigests {
  private readonly busy = new Set<string>();
  constructor(private readonly store: AgentDigestStore, private readonly now: () => string,
      private readonly current: (row: PendingReturn) => Verified | undefined,
      private readonly authorize: (target: ReturnTarget) => Promise<boolean>) {}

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
      const key = JSON.stringify([row.source, row.principalId, row.revision, row.conversationRef]);
      if (!groups.has(key)) groups.set(key, []);
      groups.get(key)!.push(row);
    }
    const notices = new Map<string, AlertRow[]>();
    for (const row of alerts?.pending() ?? []) {
      const { source, principalId, revision, conversationRef } = row.rule.target;
      const key = JSON.stringify([source, principalId, revision, conversationRef]);
      if (!groups.has(key)) groups.set(key, []);
      if (!notices.has(key)) notices.set(key, []);
      notices.get(key)!.push(row);
    }
    const work: Promise<void>[] = [];
    for (const [key, members] of groups) {
      if (this.busy.has(key)) continue;
      this.busy.add(key);
      // Reserve the conversation before invoking any adapter. A callback
      // can itself flush without waiting on its own in-flight operation.
      work.push(Promise.resolve().then(async () => {
        if (members.length) await this.process(members, policy, alerts);
        for (const notice of notices.get(key) ?? []) {
          try { await alerts!.send(notice); } catch { /* A reserved effect stays unknown. */ }
        }
      })
        .finally(() => this.busy.delete(key)));
    }
    await Promise.allSettled(work);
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
        const result = this.current(row);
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
    const grants = await Promise.all(batch.map(async ({ row }) => {
      try {
        const candidate = this.current(row);
        if (!candidate || (probe && decision(policy, candidate.target) !== "interrupt")) return;
        return await this.authorize(Object.freeze(candidate.target)) === true ? candidate : undefined;
      } catch { return undefined; }
    }));
    // Re-read all permissions, artifacts and decisions after the last await.
    // A denied member cannot contribute even a title to a new summary.
    const members: StoredReport[] = [], results: Verified[] = [];
    for (const [i, member] of batch.entries()) {
      const result = grants[i] && this.current(member.row);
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
    if (drafts && members.some((m, i) => !isDeepStrictEqual(this.current(m.row), results[i]) ||
        decision(policy, items[i]) !== "interrupt")) return;
    const deliveryId = digestKey(items, summary, offers);
    if (probe && members.some(m => m.digestId !== deliveryId || m.summary !== summary)) return;
    const digest: AgentDigest = Object.freeze({ source, principalId, revision, conversationRef, deliveryId, items, summary,
      ...(offers?.length && { offers: Object.freeze(offers) }) });
    const reserved = this.store.change(members, "unknown", this.now(), digest, drafts);
    const outcome = probe ? await readReceipt(() => policy.receipt!(digest)) : await policy.deliver(digest);
    if (outcome === "sent") this.store.change(reserved, "sent", this.now(), digest);
    if (outcome === "not_sent") this.store.change(reserved, "ready", this.now());
  }
}
