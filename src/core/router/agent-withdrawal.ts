import { randomUUID } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import { z } from "zod";
import { deriveReturnEventId, token } from "../../sdk/return-keys.js";
import type { AgentAction, AgentAdapter, AgentMessage, AgentReceipt } from "../../sdk/super-agent.js";
import { deriveSuperAgentScopedKeys, PrincipalSchema } from "../../sdk/super-agent-intake.js";
import type { AgentControl } from "../store/agent-controls.js";
import type { ReturnOrigin } from "../store/return-channels.js";
import type { Store } from "../store/types.js";
import { progressLabel, type AgentProgressItem } from "./agent-progress.js";
import { sameOrigin } from "./return-intake.js";
import { withdrawalEvidence } from "./withdrawal-evidence.js";
import { awaitingFence } from "./agent-scan.js";
import { ownsHistory } from "./agent-ownership.js";
import { readerProgress } from "../../sdk/agent-reader-progress.js";

const identity = z.object({
  id: token, principal: PrincipalSchema, conversationRef: token, occurredAt: z.string().datetime({ offset: true }),
}).strict();
const quote = identity.extend({ kind: z.literal("request"), inReplyTo: token, text: z.string().min(1).max(4000).refine(s => !!s.trim()) });
const edit = identity.extend({ kind: z.literal("correction"), replyTo: token,
  text: z.string().min(1).max(4000).refine(s => !!s.trim()) });
const action = z.union([
  identity.extend({ kind: z.literal("withdraw"), replyTo: token }),
  identity.extend({ kind: z.enum(["withdraw", "answer"]), inReplyTo: token }),
]);
const denied = (): AgentReceipt => ({ disposition: "withheld", reason: "invalid_private_action" });
const uncertain = (): AgentReceipt => ({ disposition: "unavailable", stage: "uncertain", reason: "private_action_uncertain" });

export type CancelPrivate = (taskId: string) => { cancelId?: string; send(): void };

interface Hooks {
  now(): string;
  active(): boolean;
  admitted(id: string): boolean;
  progress(ref: string): AgentProgressItem[] | undefined;
  suspendedRoot?(input: Extract<AgentAction, { kind: "withdraw" }>): string | undefined;
  cancel: CancelPrivate;
}

// This capability belongs only to the paired private channel. Never resolve a
// model proposal, task number, unconfirmed receipt or "last active" task.
export function privateActions(store: Store, channel: Pick<ReturnOrigin, "source" | "principalId" | "revision">,
    agent: AgentAdapter, hooks: Hooks) {
  const returns = store.returns!, inbox = returns.inbox!, journal = inbox.controls;
  const opt = agent.withdrawal!;
  if (!journal) throw new Error("Withdrawal requires durable private receipts");
  const { source, principalId, revision } = channel;

  function valid(input: AgentMessage | AgentAction) {
    const { principal, occurredAt, conversationRef } = input;
    return hooks.active() && principal.verified === true && !principal.isBot && principal.actorId === principalId &&
      agent.member?.(conversationRef, occurredAt, hooks.now()) === true;
  }

  function bound(row: AgentControl, receipt = false) {
    const { input, taskId, inputVersion, root } = row;
    const entry = inbox.read(source, root), task = store.getTask(taskId);
    const ref = input.conversationRef;
    if (!valid(input) || !entry || entry.state !== "routed" || entry.taskId !== taskId ||
        entry.message.conversationRef !== ref || entry.policyRevision !== row.policyRevision ||
        row.revision !== revision || Date.parse(input.occurredAt) < Date.parse(entry.message.occurredAt) ||
        !task || (task.inputVersion !== inputVersion &&
          !(receipt && input.kind === "answer" && row.outcome?.disposition === "accepted_follow_up" &&
            task.inputVersion === inputVersion + 1)) || !hooks.admitted(taskId) ||
        !sameOrigin({ ...channel, conversationRef: ref }, returns.destination(taskId))) return false;
    const context = JSON.parse(task.contextJson);
    const correction = input.kind === "correction" && !!agent.progress?.[readerProgress];
    if ((!context.agent.route.withdrawal && !correction) || context.agent.route.localWorkKey !== root) return false;
    if (receipt) return agent.canRead(context, taskId);
    if ((input.kind === "withdraw" || correction) && input.replyTo === root && task.status === "UNKNOWN" &&
        task.activeAttemptId && (agent.progress?.[readerProgress] ||
          (agent.progress?.recheck && store.getAttempt(task.activeAttemptId)?.error === awaitingFence))) {
      return !journal!.withdrawn(taskId) && agent.canRead(context, taskId) &&
        ownsHistory(store, taskId, { ...channel, agentPlugin: agent.work.name });
    }
    return !journal!.withdrawn(taskId) && agent.current(context, taskId, true, row.held);
  }

  function replay(row: AgentControl, input: AgentMessage | AgentAction): AgentReceipt {
    if (!isDeepStrictEqual(row.input, input) || !bound(row, true)) return denied();
    if (input.kind === "withdraw" || input.kind === "correction") {
      if (!isDeepStrictEqual(row, journal!.withdrawn(row.taskId))) return denied();
      return { disposition: "duplicate", reason: stopReason(row),
        withdrawal: withdrawalEvidence(store, row) };
    }
    if (row.choiceId) {
      if (!row.confirmed) return uncertain();
      return { disposition: "duplicate", reason: "choice_already_offered", stage: "replied", deliveryId: row.choiceId };
    }
    return row.outcome ? { ...row.outcome, disposition: "duplicate" } : uncertain();
  }

  function stopReason(row: AgentControl) {
    return row.input.kind === "correction" ? "immutable_reader_stopped" : row.held ? "report_withdrawn" : "withdrawn";
  }

  function question(ref: string, id: string) {
    const items = hooks.progress(ref)?.filter(item => item.question?.deliveryId === id);
    if (items?.length === 1) return items[0];
  }

  function target(input: AgentMessage | AgentAction, root: string): AgentControl {
    const entry = inbox.read(source, root);
    const task = entry?.taskId && store.getTask(entry.taskId);
    if (!entry || !task || inbox.read(source, input.id)) throw new Error();
    const keys = deriveSuperAgentScopedKeys({ source: entry.identity, localThreadId: input.conversationRef, localEventId: input.id });
    for (const key of [keys.eventId, keys.dedupKey]) {
      const id = deriveReturnEventId(channel, key);
      if (store.getEventById(id) || store.getEventByDedupKey(id)) throw new Error();
    }
    const { taskId, inputVersion, activeAttemptId } = task;
    const row: AgentControl = { input, root, taskId, inputVersion, revision, policyRevision: entry.policyRevision };
    if (task.status === "COMPLETED") {
      // Only an original request can retract a verified but unexposed report.
      const report = returns.digests?.report(taskId);
      if (!input.replyTo || !report || !["ready", "available"].includes(report.state)) throw new Error();
      row.held = true;
      row.attemptId = report.row.attemptId;
    } else if (activeAttemptId) row.attemptId = activeAttemptId;
    if (row.attemptId) row.workerId = store.getAttempt(row.attemptId)?.workerId;
    if (!bound(row)) throw new Error();
    return row;
  }

  async function offer(input: AgentMessage, item: AgentProgressItem,
      answer: (message: AgentMessage) => Promise<AgentReceipt>): Promise<AgentReceipt | undefined> {
    const { conversationRef, inReplyTo: questionDeliveryId, text } = input;
    const row = target(input, item.localWorkKey);
    const decision = opt.classifyReply(text, item.question!.prompt);
    if (decision === "answer") return answer(input);
    if (decision !== "confirm") return denied();
    const deliveryId = "choice:" + randomUUID();
    const recipient = Object.freeze({ source, principalId, revision, conversationRef, deliveryId,
      questionDeliveryId, kind: "confirm" as const });
    const live = () => bound(row) && isDeepStrictEqual(item, question(conversationRef, questionDeliveryId!));
    store.transaction(() => {
      if (!live()) throw new Error();
      row.choiceId = deliveryId;
      journal!.insert(source, row);
    });
    // Reserve first. A crash or ambiguous send can never release a choice.
    try {
      if (await opt.conversation.authorize(recipient) !== true || !live() ||
          journal!.choice(source, deliveryId)?.consumed) return denied();
      const sent = await opt.conversation.deliver(Object.freeze({ ...recipient,
        text: "For “" + progressLabel(item) + "”, use your reply as the answer or withdraw this request?" }));
      if (sent !== "sent" || !live()) return uncertain();
      journal!.advance(source, row, { confirmed: true });
      return { disposition: "observed", reason: "confirm_answer_or_withdraw", stage: "replied", deliveryId };
    } catch { return uncertain(); }
  }

  return async (input: AgentMessage | AgentAction, answer?: (held: AgentMessage) => Promise<AgentReceipt>):
      Promise<AgentReceipt | undefined> => {
    try {
      const prior = journal.read(source, token.parse(input.id));
      if (prior) return store.transaction(() => replay(prior, input));
      // An immutable reader cannot amend its pinned intent. Fence the old
      // answer using the same durable stop and authenticated source ID.
      const correction = input.kind === "correction" && !!agent.progress?.[readerProgress];
      if (input.kind !== "withdraw" && input.kind !== "answer" && !correction) {
        if (!answer || input.kind !== "request" || !input.inReplyTo) return;
        if (!quote.safeParse(input).success || !valid(input) || journal.choice(source, input.inReplyTo)) return denied();
        const item = question(input.conversationRef, input.inReplyTo);
        if (!item) return;
        return await offer(input, item, answer);
      }
      if (!answer || !(correction ? edit : action).safeParse(input).success || !valid(input)) return denied();
      const { row, send, held } = store.transaction(() => {
        const choice = input.inReplyTo ? journal.choice(source, input.inReplyTo) : undefined;
        if (choice && (!choice.confirmed || choice.consumed || !bound(choice) ||
            choice.input.conversationRef !== input.conversationRef || choice.input.kind !== "request" ||
            Date.parse(choice.input.occurredAt) > Date.parse(input.occurredAt))) throw new Error();
        const quoted = choice ? choice.input.inReplyTo : input.inReplyTo;
        const item = quoted && question(input.conversationRef, quoted);
        const root = input.replyTo ?? (item && item.localWorkKey) ??
          (input.kind === "withdraw" && !choice ? hooks.suspendedRoot?.(input) : undefined);
        if (!root || (choice && (choice.root !== root || !item || item.taskId !== choice.taskId ||
            item.attemptId !== choice.attemptId))) throw new Error();
        const row = target(input, root);
        if (choice) journal.advance(source, choice, { consumed: true });
        if (input.kind === "answer") {
          if (!choice || choice.input.kind !== "request") throw new Error();
          journal.insert(source, row);
          return { row, held: choice.input };
        }
        const stop = row.held ? undefined : hooks.cancel(row.taskId);
        if (stop?.cancelId) row.cancelId = stop.cancelId;
        if (row.held) {
          const report = returns.digests!.report(row.taskId)!;
          if (report.state === "ready") returns.digests!.change([report], "silent", hooks.now());
        }
        journal.insert(source, row);
        return { row, send: stop?.send };
      });
      if (held) {
        const outcome = await answer(held);
        journal.advance(source, row, { outcome });
        return outcome;
      }
      // The transaction committed the fence and the Router outbox together.
      // No transport call or callback result establishes a stopped execution.
      try { send?.(); } catch { /* The durable outbox can still reconcile. */ }
      return { disposition: "accepted", reason: stopReason(row),
        withdrawal: withdrawalEvidence(store, row) };
    } catch { return denied(); }
  };
}
