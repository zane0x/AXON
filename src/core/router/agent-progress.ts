import { parked, waitingFor } from "./agent-observation-wait.js";
import { inspectTaskAttention } from "../../sdk/task-attention.js";
import type { ReturnOrigin } from "../store/return-channels.js";
import type { Store, TaskRecord } from "../store/types.js";
import { privateTask, sameOrigin, token } from "./return-intake.js";
import { currentReply } from "./return-reply.js";

/** Router-only identity for fresh comparisons. Never pass this object to an assessor. */
export interface AgentProgressItem {
  taskId: string;
  localWorkKey: string;
  title: string;
  phase: string;
  status: string;
  inputVersion: number;
  attemptId?: string;
  parkedObservation?: true;
  question?: { deliveryId: string; prompt: string; requestId: string };
}

// Pending input alone is not a visible reference. Require the original
// exchange, the exact confirmed receipt and a still-live clarification.
export function questionFor(store: Store, origin: ReturnOrigin, task: TaskRecord) {
  const { taskId, activeAttemptId: attemptId, inputVersion, phase } = task;
  if (!attemptId || !task.pendingInputRequestJson) return;
  if (store.returns?.inbox?.answer?.(attemptId, inputVersion)?.state === "received") return;
  const attempts = store.listAttemptsByTask(taskId);
  const latest = attempts.at(-1);
  if (latest?.attemptId !== attemptId || latest.resultJson || latest.verificationJson) return;
  const attention = inspectTaskAttention({ task, attempts, messages: store.listMessagesByTask(taskId),
    notifications: store.listNotificationsByTask(taskId) });
  if (attention.state !== "question" || attention.question !== "clarification") return;
  const sent = store.returns?.sentQuestion?.(taskId, attemptId, inputVersion, phase);
  if (!sent || sent.eventId !== store.returns?.rootEventId(taskId) || sent.question !== task.pendingInputRequestJson) return;
  const deliveryId = store.getNotificationByIdempotencyKey(sent.key)?.notificationId;
  if (!deliveryId) return;
  const target = { ...origin, kind: "needs_input" as const, taskId, attemptId, inputVersion, deliveryId };
  const reply = currentReply(store, { ...target, phase, key: sent.key, question: sent.question }, target, undefined, "sent");
  if (typeof reply === "object" && reply.kind === "needs_input" && reply.questionKind === "clarification") {
    return { deliveryId, prompt: reply.prompt, requestId: reply.requestId };
  }
}

export function agentProgress(store: Store, origin: ReturnOrigin,
    allowed: (taskId: string) => boolean, check?: Parameters<typeof waitingFor>[3]): AgentProgressItem[] | undefined {
  const returns = store.returns;
  if (!returns || !origin.agentPlugin) return;
  try {
    return store.transaction(() => {
      const active: TaskRecord[] = [];
      const ids = returns.activeAgentTaskIds?.(origin);
      if (!ids) return;
      for (const id of ids) {
        const task = store.getTask(id);
        if (!task) return;
        if (!privateTask(task.taskId) || task.pluginName !== origin.agentPlugin ||
            ["COMPLETED", "CANCELLED", "FAILED"].includes(task.status)) continue;
        const owner = returns.destination(task.taskId);
        if (owner?.agentPlugin !== origin.agentPlugin || !sameOrigin(origin, owner) || allowed(task.taskId) !== true) continue;
        if (!token.safeParse(task.phase).success || task.title !== task.goal || !task.title.trim()) return;
        active.push(task);
        if (active.length > 20) return;
      }
      return active.map(task => {
        const { taskId, phase, status, inputVersion, activeAttemptId } = task;
        const { route, planVersion } = JSON.parse(task.contextJson).agent;
        const localWorkKey = token.parse(route.localWorkKey);
        // Async planners share an admission placeholder. allowed() has checked
        // this route against the original request and the live owner binding.
        const title = planVersion === undefined ? task.title : route.summary;
        const attempt = activeAttemptId && store.getAttempt(activeAttemptId);
        if (activeAttemptId && (!attempt || attempt.taskId !== taskId || attempt.phase !== phase)) {
          throw new Error("Unbound active attempt");
        }
        let question;
        try { question = questionFor(store, origin, task); } catch { /* Keep the task visible without a link. */ }
        const waiting = attempt && waitingFor(store, task, attempt, check);
        return { taskId, localWorkKey, title, phase, status: waiting ? "WAITING_" + waiting.toUpperCase() : status, inputVersion,
          ...(check && waiting && attempt && parked(store, attempt)?.offer === null &&
            { parkedObservation: true as const }),
          ...(activeAttemptId && { attemptId: activeAttemptId }), ...(question && { question }) };
      });
    });
  } catch { return; }
}

export function progressLabel(item: Pick<AgentProgressItem, "title">) {
  // Keep labels on a single line without transport markup or bidi controls.
  const [line] = item.title.split(/[\r\n\v\f\u0085\u2028\u2029]/u, 1);
  const chars = Array.from(line.replace(/[\s\p{Cc}\p{Cf}*_`~\\<>[\]&#|@]+/gu, " ").trim() || "Task");
  return chars.length > 64 ? chars.slice(0, 63).join("") + "…" : chars.join("");
}

export function describeProgress(items: readonly AgentProgressItem[], language?: "en" | "zh-CN"): { kind: "progress" | "choose"; text: string } {
  const zh = language === "zh-CN";
  if (!items.length) return { kind: "progress", text: zh ? "本次对话中没有进行中的任务。" : "No active tasks in this conversation." };
  if (items.length > 1) {
    const choices = items.map((item, index) => (index + 1) + ". " + progressLabel(item));
    return { kind: "choose", text: [zh ? "要查看哪项任务？请回复编号。" : "Which task do you mean? Reply with its number.", ...choices].join("\n") };
  }
  const [item] = items;
  if (zh) {
    const labels: Record<string, string> = { WAITING_OBSERVATION: "等待外部信息", WAITING_CAPACITY: "等待空闲执行资源",
      WAITING_RECONFIRMATION: "更正后请重新确认转交", WAITING_INPUT: item.question ? "等你回答" : "等待中", NEEDS_RECONCILE: "待确认", OPEN: "待执行",
      DISPATCHING: "正在分派", RUNNING: "执行中", VERIFYING: "核验中" };
    return { kind: "progress", text: progressLabel(item) + " · " + (labels[item.status] ?? "状态待确认") +
      (item.question ? "\n" + item.question.prompt : "") };
  }
  const state = item.status === "WAITING_OBSERVATION" ? "waiting for a subscribed observation" :
    item.status === "WAITING_RECONFIRMATION" ? "confirm the corrected request for the selected Worker" :
    item.status === "WAITING_CAPACITY" ? "waiting for execution capacity" :
    item.status === "WAITING_INPUT" ? item.question ? "waiting for input" : "waiting" :
    item.status === "NEEDS_RECONCILE" ? "awaiting confirmation" : item.status.toLowerCase();
  return { kind: "progress", text: progressLabel(item) + " · " + item.phase + " phase · " + state +
    (item.question ? "\n" + item.question.prompt : "") };
}
