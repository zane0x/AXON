import { isDeepStrictEqual } from "node:util";
import type { AgentPorts } from "../../sdk/agent-access.js";
import { deriveReturnEventId, returnKey } from "../../sdk/return-keys.js";
import { deriveSuperAgentScopedKeys, type SuperAgentScopedKeys } from "../../sdk/super-agent-intake.js";
import type { AgentAction, AgentAdapter, AgentMessage, AgentReceipt } from "../../sdk/super-agent.js";
import type { InboundEvent } from "../../sdk/types.js";
import type { AnswerBinding, DeferredCorrection, InboxEntry } from "../store/agent-inbox.js";
import type { PendingReturn, ReturnOrigin } from "../store/return-channels.js";
import type { EventRecord, PendingInputRequest, Store, TaskRecord } from "../store/types.js";
import { confirmedWait, durableAgent, reservedPrompt, suspendedId } from "./agent-wait.js";
import type { ReturnHost } from "./return-channels.js";
import { sameOrigin } from "./return-intake.js";
import { currentReply } from "./return-reply.js";

type Callbacks = Parameters<NonNullable<AgentPorts["answers"]>>;
type Withdrawal = Extract<AgentAction, { kind: "withdraw" }>;
const fingerprint = (row: EventRecord) => returnKey(["axon.answer.correction.v1", row.eventId, row.source, row.kind,
  row.occurredAt, row.payloadJson, JSON.stringify([row.dedupKey, row.subscriptionKey, row.groupKey, row.rawText])]);
const received = (): AgentReceipt => ({ disposition: "unavailable", stage: "received", reason: "answer_received" });
const withheld = (): AgentReceipt => ({ disposition: "withheld", reason: "invalid_reply_link" });

// The private inbox holds the words. Only the ordinary correction event and
// its version history can prove adoption, even after a crash during submit.
export function answerMailbox(store: Store, host: ReturnHost, channel: Pick<ReturnOrigin, "source" | "principalId" | "revision">,
    agent: AgentAdapter, now: () => string, accepts: Callbacks[0], submit: Callbacks[1],
    inspect: (message: AgentMessage, keys: SuperAgentScopedKeys, answer: AnswerBinding) => AgentReceipt | undefined) {
  const returns = store.returns!, inbox = returns.inbox!;
  if (!inbox.answer || !inbox.deferredCorrection || !inbox.setDeferredCorrection ||
      !inbox.clearDeferredCorrection || !inbox.listDeferredCorrections ||
      !returns.sentQuestionTask || !returns.pendingQuestion) throw Error("Missing answer receipts");
  const { source, revision, principalId } = channel;
  type Reservation = NonNullable<AnswerBinding["reservation"]>;
  // An unknown journal row on its own cannot admit a new quote. Only the
  // actual deliver call can open this window. No reader text is kept here.
  const sending = new Map<string, { taskId: string; reservation: Reservation }>();

  function keys(message: AgentMessage, entry: InboxEntry) {
    return deriveSuperAgentScopedKeys({ source: entry.identity, localEventId: message.id, localThreadId: message.conversationRef });
  }

  function authorized(message: AgentMessage | Withdrawal, taskId: string) {
    const { conversationRef, occurredAt, principal } = message;
    const owner = returns.destination(taskId);
    return principal.actorId === principalId && principal.verified && !principal.isBot &&
      agent.member?.(conversationRef, occurredAt, now()) && owner?.agentPlugin === agent.work.name &&
      sameOrigin({ source, revision, principalId, conversationRef }, owner) && host.permitsAgent(taskId);
  }

  function question(message: AgentMessage | Withdrawal, taskId: string, reservation?: Reservation, receiving = false) {
    const { inReplyTo: deliveryId, conversationRef } = message;
    const task = store.getTask(taskId);
    if (!deliveryId || !task?.activeAttemptId || !authorized(message, taskId)) throw Error();
    const { activeAttemptId: attemptId, inputVersion, phase } = task;
    const attempt = store.getAttempt(attemptId);
    if (!attempt) throw Error();
    const reserved = reservation && returns.questionReservation?.(deliveryId);
    if (reservation && (!reserved || reserved.generation !== reservation.generation ||
        reserved.state !== (receiving ? "unknown" : "sent"))) throw Error();
    if (!receiving && returns.sentQuestionTask!(deliveryId) !== taskId) throw Error();
    const proof = receiving ? reserved : returns.sentQuestion!(taskId, attemptId, inputVersion, phase);
    const confirmed = !receiving && confirmedWait(store, host, task, attempt);
    const wait = receiving && reserved ? reservedPrompt(store, host, task, attempt, reserved)
      : confirmed && confirmed.checkpoint.suspended && confirmed;
    if (!proof || !wait || !suspendedId(wait.requestId)) throw Error();
    const target = { source, revision, principalId, conversationRef, taskId, attemptId, inputVersion,
      deliveryId, kind: "needs_input" as const };
    const reply = currentReply(store, { ...target, phase, key: proof.key, question: proof.question },
      target, undefined, receiving ? "pending" : "sent", !receiving);
    const notice = store.getNotificationByIdempotencyKey(proof.key)!;
    const since = reservation?.startedAt ?? notice.updatedAt;
    const root = JSON.parse(task.contextJson).agent.route.localWorkKey;
    const entry = inbox.read(source, root);
    if (typeof reply !== "object" || reply.kind !== "needs_input" || reply.requestId !== wait.requestId ||
        !(Date.parse(message.occurredAt) >= Date.parse(since) && Date.parse(since) >= Date.parse(notice.createdAt)) ||
        proof.eventId !== returns.rootEventId(taskId) || entry?.state !== "routed" || entry.taskId !== taskId ||
        (message.kind !== "withdraw" && !accepts(message, wait.prompt))) throw Error();
    const binding: AnswerBinding = {
      taskId, attemptId, inputVersion, workerId: attempt.workerId, requestId: wait.requestId, root,
      ...(reservation ? { reservation } : { sentAt: notice.updatedAt }),
    };
    return { entry, ready: !receiving && task.status === "WAITING_INPUT", binding };
  }

  function live(row: InboxEntry) {
    const { answer, message } = row;
    if (!answer || message.kind !== "request" || row.state !== "received" || row.id !== message.id || row.source !== source ||
        row.revision !== revision || !(row.expiresAt > Date.parse(now()))) return false;
    const { binding, ready, entry } = question(message, answer.taskId, answer.reservation);
    return ready && isDeepStrictEqual(binding, answer) && entry.policyRevision === row.policyRevision &&
      entry.name === row.name && entry.contract === row.contract && entry.conversation === row.conversation &&
      isDeepStrictEqual(entry.identity, row.identity) &&
      isDeepStrictEqual(inbox.answer!(answer.attemptId, answer.inputVersion), row);
  }

  function receipt(row: InboxEntry): AgentReceipt {
    const { message, answer } = row;
    if (!answer || row.supersededBy || row.source !== source || row.revision !== revision || !(row.expiresAt > Date.parse(now())) ||
        !authorized(message, answer.taskId) || !agent.canRead(JSON.parse(store.getTask(answer.taskId)!.contextJson), answer.taskId, true))
      return withheld();
    const proof = inspect(message, keys(message, row), answer);
    if (row.state === "closed") return proof?.stage === "routed" ? proof : withheld();
    if (row.state !== "received" || proof?.stage === "routed") return withheld();
    return proof ?? received();
  }

  async function apply(row: InboxEntry) {
    if (!live(row)) return withheld();
    const result = await submit(row.message, row.answer!.root, () => live(row));
    const proof = receipt(inbox.read(source, row.id)!);
    return result.disposition === "accepted_follow_up" && result.taskId && proof.taskId === result.taskId
      ? { ...result, stage: "routed" as const } : proof;
  }

  return {
    beginDelivery(row: PendingReturn) {
      const reservation = { generation: row.generation + 1, startedAt: now() };
      sending.set(row.deliveryId, { taskId: row.taskId, reservation });
      return () => sending.delete(row.deliveryId);
    },
    // The normal amendment checks have already authorized this explicit
    // correction. Keep its event pointer independently of any held quote,
    // never a second copy of its text.
    deferCorrection(task: TaskRecord, event: EventRecord): "deferred" | "ignored" | false {
      if (!inbox.deferredCorrection || !inbox.setDeferredCorrection || !inbox.clearDeferredCorrection) return false;
      if (!task.activeAttemptId || !task.pendingInputRequestJson || event.kind !== "super_agent.correction") return false;
      const attempt = store.getAttempt(task.activeAttemptId);
      if (!attempt || !durableAgent(store, task, attempt)) return false;
      let pending: PendingInputRequest;
      let route: { answer?: string; taskId?: string; localWorkKey?: string };
      let root: string;
      try {
        pending = JSON.parse(task.pendingInputRequestJson);
        route = JSON.parse(event.payloadJson).route;
        root = JSON.parse(task.contextJson).agent.route.localWorkKey;
      } catch { return false; }
      if (pending.attemptId !== task.activeAttemptId || pending.kind !== "clarification" || !suspendedId(pending.requestId) ||
          route?.answer || route?.taskId !== task.taskId || route?.localWorkKey !== root) return false;
      const rootEntry = inbox.read(source, root);
      if (rootEntry?.state !== "routed" || rootEntry.taskId !== task.taskId || !(rootEntry.expiresAt > Date.parse(now()))) {
        return false;
      }
      const fp = fingerprint(event);
      const existing = inbox.deferredCorrection(task.activeAttemptId, task.inputVersion);
      const confirmed = task.status === "WAITING_INPUT" && !!confirmedWait(store, host, task, attempt);
      if (existing) {
        if (existing.eventId === event.eventId) {
          if (confirmed) return false;
          return existing.fingerprint === fp ? "deferred" : false;
        }
        const previous = store.getEventById(existing.eventId);
        if (previous?.routingStatus !== "PENDING" || fingerprint(previous) !== existing.fingerprint ||
            !sameOrigin(returns.origin(previous.eventId), returns.destination(task.taskId)) ||
            JSON.parse(previous.payloadJson).route.taskId !== task.taskId) throw Error("Missing pending correction");
        // A delayed or equally dated amendment cannot displace the current deferred correction,
        // even after the question wait is confirmed.
        if (!(Date.parse(event.occurredAt) > Date.parse(previous.occurredAt))) {
          store.updateEventRouting(event.eventId, "IGNORED", null);
          return "ignored";
        }
        if (confirmed) {
          // Strictly newer correction on a confirmed wait: route immediately;
          // router-service.ts atomically ignores `previous` and clears the deferred pointer.
          return false;
        }
        store.updateEventRouting(previous.eventId, "IGNORED", null);
      } else if (confirmed) {
        return false;
      }
      if (!["WAITING_INPUT", "NEEDS_RECONCILE"].includes(task.status)) return false;
      const held = inbox.answer!(task.activeAttemptId, task.inputVersion);
      if (held) {
        if (held.source !== source || held.answer?.root !== root ||
            !(Date.parse(event.occurredAt) >= Date.parse(held.message.occurredAt))) return false;
        if (held.answer.reservation) {
          if (!held.message.inReplyTo) return false;
          const delivery = returns.questionReservation?.(held.message.inReplyTo);
          if (delivery?.state !== "unknown" || delivery.generation !== held.answer.reservation.generation ||
              delivery.taskId !== task.taskId || delivery.attemptId !== task.activeAttemptId ||
              delivery.inputVersion !== task.inputVersion || delivery.phase !== task.phase ||
              delivery.question !== task.pendingInputRequestJson) return false;
        } else {
          const sentQ = task.status === "NEEDS_RECONCILE"
            ? returns.sentQuestion?.(task.taskId, task.activeAttemptId, task.inputVersion, task.phase) : undefined;
          if (!sentQ || sentQ.question !== task.pendingInputRequestJson || sentQ.eventId !== returns.rootEventId(task.taskId)) {
            return false;
          }
        }
      } else {
        const pendingQ = returns.pendingQuestion?.(task.taskId, task.activeAttemptId, task.inputVersion, task.phase);
        const sentQ = task.status === "NEEDS_RECONCILE"
          ? returns.sentQuestion?.(task.taskId, task.activeAttemptId, task.inputVersion, task.phase) : undefined;
        const q = pendingQ ?? sentQ;
        if (!q || q.question !== task.pendingInputRequestJson || q.eventId !== returns.rootEventId(task.taskId)) {
          return false;
        }
      }
      inbox.setDeferredCorrection({
        attemptId: task.activeAttemptId,
        inputVersion: task.inputVersion,
        taskId: task.taskId,
        source,
        eventId: event.eventId,
        fingerprint: fp,
      });
      if (held) {
        inbox.advance(held, { state: "received", supersededBy: { eventId: event.eventId, fingerprint: fp } });
      }
      return "deferred";
    },
    validDeferred(task: TaskRecord, deferred: DeferredCorrection) {
      if (deferred.source !== source || deferred.taskId !== task.taskId ||
          ["COMPLETED", "FAILED", "CANCELLED"].includes(task.status) || inbox.controls?.withdrawn(task.taskId)) {
        return false;
      }
      const event = store.getEventById(deferred.eventId);
      if (!event || event.routingStatus !== "PENDING" || fingerprint(event) !== deferred.fingerprint ||
          !sameOrigin(returns.origin(event.eventId), returns.destination(task.taskId))) return false;
      try {
        const root = JSON.parse(task.contextJson).agent.route.localWorkKey;
        const entry = inbox.read(source, root);
        return entry?.state === "routed" && entry.taskId === task.taskId && entry.expiresAt > Date.parse(now());
      } catch { return false; }
    },
    withdrawalRoot(input: Withdrawal) {
      const id = input.inReplyTo && returns.sentQuestionTask!(input.inReplyTo);
      return id ? question(input, id).binding.root : undefined;
    },
    async receive(message: AgentMessage, lookup: boolean): Promise<AgentReceipt | undefined> {
      try {
        if (lookup) {
          const prior = inbox.read(source, message.id);
          return prior?.answer && isDeepStrictEqual(prior.message, message) ? receipt(prior) : withheld();
        }
        const active = message.inReplyTo ? sending.get(message.inReplyTo) : undefined;
        const taskId = active?.taskId ?? (message.inReplyTo && returns.sentQuestionTask!(message.inReplyTo));
        if (!taskId) return; // May be a conversational clarification.
        const task = store.getTask(taskId);
        if (task?.pendingInputRequestJson && !suspendedId(JSON.parse(task.pendingInputRequestJson).requestId)) return;
        const ready = store.transaction(() => {
          const { entry, binding, ready } = question(message, taskId, active?.reservation, !!active);
          if (inbox.deferredCorrection?.(binding.attemptId, binding.inputVersion)) throw Error();
          if (inspect(message, keys(message, entry), binding)) throw Error();
          const { identity, name, attention, contract, policyRevision, conversation, expiresAt } = entry;
          inbox.insert({ source, id: message.id, identity, name, attention, contract, revision,
            policyRevision, conversation, expiresAt, message, answer: binding });
          return ready;
        });
        return ready ? await apply(inbox.read(source, message.id)!) : received();
      } catch { return withheld(); }
    },
    async resume(row: InboxEntry, route: (event: EventRecord) => Promise<unknown>) {
      try {
        if (!row.supersededBy) return await apply(row);
        const event = store.getEventById(row.supersededBy.eventId);
        if (event?.routingStatus === "PENDING" && fingerprint(event) === row.supersededBy.fingerprint && live(row)) {
          await route(event);
        }
      } catch { /* No proof of routing. Keep the immutable receipt. */ }
    },
    async resumeDeferred(deferred: DeferredCorrection, route: (event: EventRecord) => Promise<unknown>) {
      try {
        const current = inbox.deferredCorrection?.(deferred.attemptId, deferred.inputVersion);
        if (!current || current.source !== source || !isDeepStrictEqual(current, deferred)) return;
        const event = store.getEventById(deferred.eventId);
        if (!event || event.routingStatus !== "PENDING" || fingerprint(event) !== deferred.fingerprint) return;
        const retire = () => store.transaction(() => {
          const latestEvent = store.getEventById(deferred.eventId);
          if (latestEvent?.routingStatus === "PENDING") store.updateEventRouting(deferred.eventId, "IGNORED", null);
          const latest = inbox.deferredCorrection?.(deferred.attemptId, deferred.inputVersion);
          if (latest && isDeepStrictEqual(latest, deferred)) {
            inbox.clearDeferredCorrection?.(deferred.attemptId, deferred.inputVersion);
          }
        });
        const task = store.getTask(deferred.taskId);
        if (!task) return;
        if (["COMPLETED", "FAILED", "CANCELLED"].includes(task.status) || inbox.controls?.withdrawn(task.taskId) ||
            task.activeAttemptId !== deferred.attemptId || task.inputVersion !== deferred.inputVersion ||
            !task.pendingInputRequestJson) {
          retire();
          return;
        }
        // Keep the correction pending while the task waits for Worker reconnection.
        if (task.status !== "WAITING_INPUT") return;
        const attempt = store.getAttempt(task.activeAttemptId);
        if (!attempt || !confirmedWait(store, host, task, attempt)?.checkpoint.suspended) return;
        const context = JSON.parse(task.contextJson);
        const root = context.agent.route.localWorkKey;
        const entry = inbox.read(source, root);
        if (entry?.state !== "routed" || entry.taskId !== task.taskId) return;
        if (!(entry.expiresAt > Date.parse(now()))) { retire(); return; }
        const routePayload = JSON.parse(event.payloadJson)?.route;
        const origin = returns.origin(event.eventId);
        const owner = returns.destination(task.taskId);
        if (!routePayload || routePayload.answer || routePayload.taskId !== task.taskId ||
            routePayload.localWorkKey !== root || !origin || !owner ||
            !sameOrigin({ source, revision, principalId, conversationRef: owner.conversationRef }, owner) ||
            !sameOrigin(origin, owner) || origin.agentPlugin !== agent.work.name ||
            !agent.member?.(origin.conversationRef, event.occurredAt, now()) ||
            !host.permitsAgent(task.taskId) || !agent.current(context, task.taskId)) return;
        await route(event);
      } catch { /* Keep the exact pending correction for the next authorized reconciliation. */ }
    },
    matches(row: InboxEntry, event: InboundEvent) {
      const { message } = row;
      const ids = keys(message, row);
      return !row.supersededBy && event.eventId === deriveReturnEventId(channel, ids.eventId) && event.dedupKey === deriveReturnEventId(channel, ids.dedupKey) &&
        message.inReplyTo === (event.payload.route as { answer?: string }).answer && event.rawText === message.text &&
        event.occurredAt === message.occurredAt && live(row);
    },
  };
}
