import { createHmac, randomBytes, randomUUID } from "node:crypto";
import { isDeepStrictEqual as same } from "node:util";
import { z } from "zod";
import type { AgentPorts } from "../../sdk/agent-access.js";
import type { AgentOverview, AgentOverviewItem, AgentWorkDetail } from "../../sdk/agent-day.js";
import { stateSchema, type AgentState } from "../../sdk/agent-planning.js";
import { compare, type ProgressCheckpoint } from "../../sdk/progress-observer.js";
import type { ReturnChannel, ReturnTarget } from "../../sdk/return-channel.js";
import { deriveReturnEventId, plain, token } from "../../sdk/return-keys.js";
import type { AgentAdapter } from "../../sdk/super-agent.js";
import { PrincipalSchema, runWithTimeout } from "../../sdk/super-agent-intake.js";
import type { ReturnOrigin } from "../store/return-channels.js";
import type { Store, TaskRecord } from "../store/types.js";
import { dayFacts } from "./agent-day-facts.js";
import { ownsHistory } from "./agent-ownership.js";
import { progressLabel, questionFor } from "./agent-progress.js";
import { sameOrigin } from "./return-intake.js";

const address = z.object({ principal: PrincipalSchema, conversationRef: token }).strict();
const handle = z.string().regex(/^\d{1,16}\.[A-Za-z0-9_-]{43}$/);
const page = address.extend({ limit: z.number().int().min(1).max(10).default(8), cursor: handle.optional() });
const detail = address.extend({ ref: handle });
const groups = ["you", "blocked", "work", "results"];
const unavailable = (): AgentOverview => ({ state: "unavailable" });

// Share a single authorization window across the conversation and all rows.
function readBudget() {
  const deadline = performance.now() + 5000;
  return () => {
    const ms = deadline - performance.now();
    if (ms <= 0) throw Error("Overview timed out");
    return Math.ceil(ms);
  };
}

export interface DayHealth {
  intervalMs: number;
  heartbeatMaxAgeMs: number;
  noWorker(task: TaskRecord): boolean;
}

interface Access extends Pick<AgentPorts, "now" | "active" | "track" | "observe"> {
  admitted(id: string): boolean;
  linked(origin: ReturnOrigin, id: string, state: AgentState): boolean;
  report(ref: string, id: string): { target: ReturnTarget; conclusion: string; updatedAt: string;
    state: "ready" | "available" | "unknown" | "sent"; decision?: string } | undefined;
}

type Row = { id: string; target?: ReturnTarget; detail: Omit<AgentWorkDetail, "ref"> };

// Only opaque comparisons and a bounded cache of independent observations
// survive between calls. No read grants survive a call or Router replacement.
export function privateDay(store: Store, channel: ReturnChannel, agent: AgentAdapter, health: DayHealth,
    access: Access): NonNullable<AgentPorts["day"]> {
  const { source, principalId, revision } = channel;
  const owner = { source, principalId, revision, agentPlugin: agent.work.name };
  const policy = agent.day!, inbox = store.returns!.inbox!;
  const secret = randomBytes(32), samples = new Map<string, ProgressCheckpoint>();
  const now = () => Date.parse(access.now());
  const sign = (value: unknown) => createHmac("sha256", secret).update(JSON.stringify(value)).digest("base64url");

  function read(origin: ReturnOrigin, id: string, version: string, baseline?: Map<string, ProgressCheckpoint>): Row | undefined {
    const { conversationRef } = origin;
    const entry = inbox.read(source, id);
    if (!entry || entry.policyRevision !== version || entry.message.conversationRef !== conversationRef ||
        !(entry.expiresAt > now())) return;
    if (entry.state === "submitting" && policy.pending(entry) && entry.proposal?.decision === "accept") {
      // An uncertain submission is never retried or inferred to have failed.
      const eventId = deriveReturnEventId(channel, agent.eventId(id, conversationRef));
      const event = store.getEventById(eventId);
      const bound = store.returns!.origin(eventId);
      if (event && (event.taskId || event.source !== source || event.kind !== "super_agent.request" ||
          !sameOrigin(origin, bound) || bound?.rootTaskId || bound?.agentPlugin !== owner.agentPlugin ||
          bound.commandPlugin || event.rawText !== entry.message.text ||
          event.occurredAt !== entry.message.occurredAt)) return;
      return { id, detail: { group: "blocked", title: progressLabel({ title: entry.proposal.summary }),
        reason: event?.routingStatus === "IGNORED" ? "not_admitted" : "admission_pending",
        timeline: [{ kind: "requested", at: entry.message.occurredAt }] } };
    }
    const taskId = entry.taskId;
    if (entry.state !== "routed" || !taskId || !sameOrigin(origin, store.returns!.destination(taskId)) ||
        !access.admitted(taskId) || !ownsHistory(store, taskId, owner)) return;
    const task = store.getTask(taskId)!;
    const context = JSON.parse(task.contextJson), state = stateSchema.parse(context.agent);
    const terminal = task.status === "COMPLETED" || task.status === "FAILED" || task.status === "VERIFYING";
    if (state.route.localWorkKey !== id || !policy.canRead(context, taskId, terminal)) return;

    const result = task.status === "COMPLETED" ? access.report(conversationRef, taskId) : undefined;
    if (task.status === "COMPLETED" && !result) return;
    const question = task.status === "WAITING_INPUT" && !inbox.controls?.withdrawn(taskId)
      ? questionFor(store, origin, task) : undefined;
    const attempt = store.listAttemptsByTask(taskId).at(-1);
    // With no delivery yet, ask the private transport about this prospective
    // destination. This handle is never sent, stored or used as a receipt.
    const target: ReturnTarget = result?.target ?? Object.freeze({ source, principalId, revision, conversationRef,
      taskId, attemptId: attempt?.attemptId ?? "unassigned", inputVersion: task.inputVersion,
      ...(!question && { purpose: "overview" as const }),
      kind: question ? "needs_input" : "result_ready",
      deliveryId: question?.deliveryId ?? "overview:" + sign([taskId, task.inputVersion]) });
    const evidence: Parameters<typeof dayFacts>[2] = {};
    if (result) {
      const ready = result.decision === "hold" ? "held" : result.decision === "available" ? "available" : "ready";
      evidence.report = { conclusion: result.conclusion, updatedAt: result.updatedAt,
        delivery: result.state === "ready" ? ready : result.state };
    }
    if (question) {
      const notice = store.listNotificationsByTask(taskId).find(n => n.notificationId === question.deliveryId);
      evidence.question = { prompt: question.prompt, sentAt: notice?.updatedAt };
    }
    if (task.status === "OPEN") evidence.noWorker = health.noWorker(task);
    if (state.route.surface && task.status === "RUNNING") {
      const link = store.returns!.links?.byTask(taskId);
      if (link?.active === 0) evidence.link = "inactive";
      else if (link && access.linked(origin, taskId, state)) evidence.link = "active";
    }
    if (baseline && task.status === "RUNNING" && attempt) {
      if (store.getWorker(attempt.workerId)?.online === false) evidence.progress = "disconnected";
      else {
        const d = access.observe(entry.message);
        const sample = d && compare(d, now(), { ...health, taskId, scope: d.scope }, baseline.get(taskId));
        samples.delete(taskId);
        if (sample?.state) {
          samples.set(taskId, sample.state);
          if (samples.size > 128) samples.delete(samples.keys().next().value!);
          evidence.units = sample.state.units;
          if (sample.progress === "advanced") evidence.progress = "advancing";
          if (sample.progress === "unchanged") evidence.progress = sample.nextStep === "inspect_work" ? "stalled" : "unchanged";
        }
      }
    }
    const facts = dayFacts(store, task, evidence, agent.satisfiesObservation);
    if (!facts) return;
    const title = progressLabel({ title: state.planVersion ? state.route.summary : state.plan.goal });
    return { id, target, detail: { ...facts, title } };
  }

  async function prepare(input: z.infer<typeof page> | z.infer<typeof detail>, deliveryId = "overview:" + randomUUID()) {
    const { conversationRef, principal } = input;
    const ref = "ref" in input ? input.ref : undefined;
    const cursor = "cursor" in input ? input.cursor : undefined;
    const origin = { ...owner, conversationRef };
    const live = () => access.active() && principal.verified && !principal.isBot && principal.actorId === principalId
      ? policy.room(conversationRef) : undefined;
    const version = live();
    if (!version || !inbox.work) throw Error();
    const validUntil = ref || cursor ? Number((ref ?? cursor)!.split(".")[0]) : now() + 300_000;
    const key = (kind: string, value: unknown) => validUntil + "." + sign([origin, version, validUntil, kind, value]);
    if (validUntil <= now()) throw Error();
    // Authorize the exact conversation reply first. Its asynchronous
    // authorization may itself change the permissions for individual items.
    const request = Object.freeze({ source, principalId, revision, conversationRef, kind: "progress" as const, deliveryId });
    const remaining = readBudget();
    if (await runWithTimeout(remaining(), () => policy.authorize(request), "read overview") !== true || live() !== version) throw Error();

    const baseline = new Map(samples);
    const ids = inbox.work(source, revision, principalId, conversationRef, now());
    const itemRef = (id: string) => key("detail", id);
    const allowed = new Map<string, ReturnTarget | undefined>();
    for (const id of ids) {
      if (ref && itemRef(id) !== ref) continue;
      const row = read(origin, id, version);
      if (!row) continue;
      const { target } = row;
      if (target && await runWithTimeout(remaining(), () => channel.authorize(target), "private read") !== true) continue;
      allowed.set(id, target);
    }

    // Rebuild all displayed facts synchronously after the last await. A
    // conversation repeats this exact check just before crossing transport.
    return () => store.transaction(() => {
      if (live() !== version || now() >= validUntil) throw Error();
      const rows: Row[] = [];
      for (const [id, target] of allowed) {
        const row = read(origin, id, version, baseline);
        if (row && same(row.target, target)) rows.push(row);
      }
      if (live() !== version || now() >= validUntil) throw Error();
      rows.sort((a, b) => groups.indexOf(a.detail.group) - groups.indexOf(b.detail.group));
      const selected = rows[0];
      if (ref) return { detail: selected && { ...selected.detail, ref } };
      const signature = sign(rows.map(r => [r.id, r.detail.group]));
      const after = (id: string) => key("page", [signature, id]);
      const start = cursor ? rows.findIndex(r => after(r.id) === cursor) + 1 : 0;
      if (cursor && !start) throw Error();
      const slice = rows.slice(start, start + ("limit" in input ? input.limit : 8));
      const items: AgentOverviewItem[] = slice.map(({ id, detail: { group, title, reason, delivery, units } }) =>
        ({ ref: itemRef(id), group, title, reason, ...(delivery && { delivery }), ...(units !== undefined && { units }) }));
      const next = start + slice.length < rows.length ? after(slice.at(-1)!.id) : undefined;
      const view: AgentOverview = { state: next ? "partial" : items.length ? "ready" : "empty", items, ...(next && { next }) };
      return { view };
    });
  }

  return {
    overview: input => access.track((async () => {
      try { plain(input); return (await prepare(page.parse(input)))().view ?? unavailable(); }
      catch { return unavailable(); }
    })()),
    detail: input => access.track((async () => {
      try { plain(input); return (await prepare(detail.parse(input)))().detail; }
      catch { return; }
    })()),
    async visible(conversationRef, items) {
      const origin = { ...owner, conversationRef };
      const version = policy.room(conversationRef);
      if (!version) return [];
      const remaining = readBudget(), permitted = new Map<string, ReturnTarget>();
      for (const item of items) {
        const target = read(origin, item.localWorkKey, version)?.target;
        if (target?.taskId === item.taskId &&
            await runWithTimeout(remaining(), () => channel.authorize(target), "progress") === true) {
          permitted.set(item.taskId, target);
        }
      }
      if (!access.active() || policy.room(conversationRef) !== version) return [];
      return items.filter(item => permitted.has(item.taskId) &&
        same(permitted.get(item.taskId), read(origin, item.localWorkKey, version)?.target));
    },
    async prepare(input, deliveryId) {
      const read = await prepare(page.parse(input), deliveryId);
      return () => read().view ?? unavailable();
    },
  };
}
