import { isDeepStrictEqual } from "node:util";
import type { AgentPorts } from "../../sdk/agent-access.js";
import { deriveReturnEventId } from "../../sdk/return-keys.js";
import { deriveSuperAgentScopedKeys, type SuperAgentScopedKeys } from "../../sdk/super-agent-intake.js";
import type { AgentAction, AgentAdapter, AgentMessage, AgentReceipt } from "../../sdk/super-agent.js";
import type { InboundEvent } from "../../sdk/types.js";
import type { AnswerBinding, InboxEntry } from "../store/agent-inbox.js";
import type { ReturnOrigin } from "../store/return-channels.js";
import type { Store } from "../store/types.js";
import { confirmedWait, suspendedId } from "./agent-wait.js";
import type { ReturnHost } from "./return-channels.js";
import { sameOrigin } from "./return-intake.js";
import { currentReply } from "./return-reply.js";

type Callbacks = Parameters<NonNullable<AgentPorts["answers"]>>;
type Withdrawal = Extract<AgentAction, { kind: "withdraw" }>;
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

  // Resolve a sent receipt, never a display label or the most recent task.
  // This is not a request to display or deliver a question while disconnected.
  function question(message: AgentMessage | Withdrawal, taskId: string) {
    const { inReplyTo: deliveryId, conversationRef } = message;
    const task = store.getTask(taskId);
    if (!deliveryId || !task?.activeAttemptId || !authorized(message, taskId) ||
        returns.sentQuestionTask!(deliveryId) !== taskId) throw Error();
    const { activeAttemptId: attemptId, inputVersion, phase } = task;
    const attempt = store.getAttempt(attemptId);
    const wait = attempt && confirmedWait(store, host, task, attempt);
    if (!attempt || !wait?.checkpoint.suspended || !suspendedId(wait.requestId)) throw Error();
    const sent = returns.sentQuestion!(taskId, attemptId, inputVersion, phase)!;
    const target = { source, revision, principalId, conversationRef, taskId, attemptId, inputVersion,
      deliveryId, kind: "needs_input" as const };
    const reply = currentReply(store, { ...target, phase, key: sent.key, question: sent.question },
      target, undefined, "sent", true);
    const sentAt = store.getNotificationByIdempotencyKey(sent.key)!.updatedAt;
    const root = JSON.parse(task.contextJson).agent.route.localWorkKey;
    const entry = inbox.read(source, root);
    if (typeof reply !== "object" || reply.kind !== "needs_input" || reply.requestId !== wait.requestId ||
        !(Date.parse(message.occurredAt) >= Date.parse(sentAt)) || sent.eventId !== returns.rootEventId(taskId) ||
        entry?.state !== "routed" || entry.taskId !== taskId ||
        (message.kind !== "withdraw" && !accepts(message, wait.prompt))) throw Error();
    return { entry, ready: task.status === "WAITING_INPUT", binding: {
      taskId, attemptId, inputVersion, workerId: attempt.workerId, requestId: wait.requestId, root, sentAt,
    } };
  }

  function live(row: InboxEntry) {
    const { answer, message } = row;
    if (!answer || message.kind !== "request" || row.state !== "received" || row.id !== message.id || row.source !== source ||
        row.revision !== revision || !(row.expiresAt > Date.parse(now()))) return false;
    const { binding, ready, entry } = question(message, answer.taskId);
    return ready && isDeepStrictEqual(binding, answer) && entry.policyRevision === row.policyRevision &&
      entry.name === row.name && entry.contract === row.contract && entry.conversation === row.conversation &&
      isDeepStrictEqual(entry.identity, row.identity) &&
      isDeepStrictEqual(inbox.answer!(answer.attemptId, answer.inputVersion), row);
  }

  function receipt(row: InboxEntry): AgentReceipt {
    const { message, answer } = row;
    if (!answer || row.source !== source || row.revision !== revision || !(row.expiresAt > Date.parse(now())) ||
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
        const taskId = message.inReplyTo && returns.sentQuestionTask!(message.inReplyTo);
        if (!taskId) return; // May be a conversational clarification.
        const task = store.getTask(taskId);
        if (task?.pendingInputRequestJson && !suspendedId(JSON.parse(task.pendingInputRequestJson).requestId)) return;
        const ready = store.transaction(() => {
          const { entry, binding, ready } = question(message, taskId);
          if (inspect(message, keys(message, entry), binding)) throw Error();
          const { identity, name, attention, contract, policyRevision, conversation, expiresAt } = entry;
          inbox.insert({ source, id: message.id, identity, name, attention, contract, revision,
            policyRevision, conversation, expiresAt, message, answer: binding });
          return ready;
        });
        return ready ? await apply(inbox.read(source, message.id)!) : received();
      } catch { return withheld(); }
    },
    async resume(row: InboxEntry) {
      try { await apply(row); } catch { /* No proof of routing. Keep the immutable receipt. */ }
    },
    matches(row: InboxEntry, event: InboundEvent) {
      const { message } = row;
      const ids = keys(message, row);
      return event.eventId === deriveReturnEventId(channel, ids.eventId) && event.dedupKey === deriveReturnEventId(channel, ids.dedupKey) &&
        message.inReplyTo === (event.payload.route as { answer?: string }).answer && event.rawText === message.text &&
        event.occurredAt === message.occurredAt && live(row);
    },
  };
}
