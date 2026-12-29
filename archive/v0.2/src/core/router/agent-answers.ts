import { isDeepStrictEqual } from "node:util";
import type { AgentPorts } from "../../sdk/agent-access.js";
import { deriveReturnEventId, returnKey } from "../../sdk/return-keys.js";
import { deriveSuperAgentScopedKeys, type SuperAgentScopedKeys } from "../../sdk/super-agent-intake.js";
import type { AgentAction, AgentAdapter, AgentMessage, AgentReceipt } from "../../sdk/super-agent.js";
import type { InboundEvent } from "../../sdk/types.js";
import type { AnswerBinding, InboxEntry } from "../store/agent-inbox.js";
import type { PendingReturn, ReturnOrigin } from "../store/return-channels.js";
import type { EventRecord, Store, TaskRecord } from "../store/types.js";
import { confirmedWait, reservedPrompt, suspendedId } from "./agent-wait.js";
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
  if (!inbox.answer || !returns.sentQuestionTask) throw Error("Missing answer receipts");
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
    busy(task: TaskRecord) {
      return !!task.activeAttemptId && !!task.pendingInputRequestJson &&
        (inbox.answer?.(task.activeAttemptId, task.inputVersion)?.state === "received" ||
          [...sending].some(([, call]) => call.taskId === task.taskId));
    },
    beginDelivery(row: PendingReturn) {
      const reservation = { generation: row.generation + 1, startedAt: now() };
      sending.set(row.deliveryId, { taskId: row.taskId, reservation });
      return () => sending.delete(row.deliveryId);
    },
    // The normal amendment checks have already authorized this explicit
    // correction. Keep its event pointer, never a second copy of its text.
    deferCorrection(task: TaskRecord, event: EventRecord) {
      if (!task.activeAttemptId || !task.pendingInputRequestJson || event.kind !== "super_agent.correction") return false;
      const held = inbox.answer!(task.activeAttemptId, task.inputVersion);
      if (!held?.answer?.reservation || !held.message.inReplyTo || held.source !== source) return false;
      const delivery = returns.questionReservation?.(held.message.inReplyTo);
      if (delivery?.state !== "unknown" || delivery.generation !== held.answer.reservation.generation) return false;
      const { route } = JSON.parse(event.payloadJson);
      if (route.answer || route.taskId !== task.taskId || route.localWorkKey !== held.answer.root ||
          delivery.taskId !== task.taskId || delivery.attemptId !== task.activeAttemptId ||
          delivery.inputVersion !== task.inputVersion || delivery.question !== task.pendingInputRequestJson ||
          !(Date.parse(event.occurredAt) >= Date.parse(held.message.occurredAt))) return false;
      if (held.supersededBy?.eventId === event.eventId) return held.supersededBy.fingerprint === fingerprint(event);
      const active = sending.get(held.message.inReplyTo);
      if (task.status !== "WAITING_INPUT" || active?.taskId !== task.taskId ||
          !isDeepStrictEqual(active.reservation, held.answer.reservation)) return false;
      if (held.supersededBy) {
        const previous = store.getEventById(held.supersededBy.eventId);
        if (previous?.routingStatus !== "PENDING" || fingerprint(previous) !== held.supersededBy.fingerprint ||
            !sameOrigin(returns.origin(previous.eventId), returns.destination(task.taskId)) ||
            JSON.parse(previous.payloadJson).route.taskId !== task.taskId) throw Error("Missing pending correction");
        // A delayed or equally dated amendment cannot displace the known one.
        if (!(Date.parse(event.occurredAt) > Date.parse(previous.occurredAt))) {
          store.updateEventRouting(event.eventId, "IGNORED", null);
          return true;
        }
        store.updateEventRouting(previous.eventId, "IGNORED", null);
      }
      inbox.advance(held, { state: "received", supersededBy: { eventId: event.eventId, fingerprint: fingerprint(event) } });
      return true;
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
    matches(row: InboxEntry, event: InboundEvent) {
      const { message } = row;
      const ids = keys(message, row);
      return !row.supersededBy && event.eventId === deriveReturnEventId(channel, ids.eventId) && event.dedupKey === deriveReturnEventId(channel, ids.dedupKey) &&
        message.inReplyTo === (event.payload.route as { answer?: string }).answer && event.rawText === message.text &&
        event.occurredAt === message.occurredAt && live(row);
    },
  };
}
