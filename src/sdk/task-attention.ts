import { createHash } from "node:crypto";

type QuestionKind = "clarification" | "decision" | "permission";

/** Attention for one authorized task snapshot. No result grants permission to act. */
export type TaskAttention =
  | { state: "clear" | "inactive"; question: "none" }
  | { state: "question"; question: QuestionKind }
  | { state: "stop_pending"; question: QuestionKind | "none" | "unknown" }
  | { state: "unknown"; question: "unknown" };

type Row = Record<string, unknown>;
const unknown = (): TaskAttention => ({ state: "unknown", question: "unknown" });
const text = (value: unknown): value is string => typeof value === "string" && value.trim().length > 0;
const version = (value: unknown): value is number =>
  typeof value === "number" && Number.isSafeInteger(value) && value > 0;

// Read only own data properties. Do not invoke getters, iterators or toJSON on caller data.
function row(value: unknown): Row {
  if (!value || typeof value !== "object" || Array.isArray(value)) throw new TypeError();
  const result: Row = Object.create(null);
  for (const key of Object.keys(value)) result[key] = Object.getOwnPropertyDescriptor(value, key)?.value;
  return result;
}

function* rows(value: unknown): Generator<Row> {
  if (!Array.isArray(value)) throw new TypeError();
  const length = Object.getOwnPropertyDescriptor(value, "length")?.value;
  if (!Number.isSafeInteger(length) || length < 0) throw new TypeError();
  for (let i = 0; i < length; i++) yield row(Object.getOwnPropertyDescriptor(value, i)?.value);
}

function decode(raw: unknown): Row {
  if (typeof raw !== "string") throw new TypeError();
  return row(JSON.parse(raw));
}

// Router timestamps share a clock. The timestamp in an inbound Worker envelope does not.
function time(value: unknown): number {
  if (typeof value !== "string") throw new TypeError();
  const ms = Date.parse(value);
  if (!Number.isFinite(ms) || new Date(ms).toISOString() !== value) throw new TypeError();
  return ms;
}

function sameOptions(a: unknown, b: unknown): boolean {
  if (a === undefined) return b === undefined;
  return Array.isArray(a) && Array.isArray(b) && a.length === b.length &&
    a.every((option, i) => typeof option === "string" && option === b[i]);
}

function matchesOwner(value: Row, attempt: Row): boolean {
  return value.taskId === attempt.taskId && value.attemptId === attempt.attemptId;
}

function pendingRequest(raw: unknown, attempt: Row) {
  if (raw === null) return null;
  const { attemptId, requestId, requestMessageId, kind, prompt, options, requestedAt } = decode(raw);
  if (attemptId !== attempt.attemptId || !text(requestMessageId) || !text(requestId) || !text(prompt) ||
      (kind !== "clarification" && kind !== "decision" && kind !== "permission")) throw new TypeError();
  return { requestId, requestMessageId, kind, prompt, options, requestedAt: time(requestedAt) } as const;
}

// Legacy Routers could rebind even an answered request to a retry. A scoped v2
// key identifies Routers that keep the original pointer. The pending record and
// processed inbound messages must already match before consulting this key.
function hasV2Binding(notifications: unknown, attempt: Row, pending: NonNullable<ReturnType<typeof pendingRequest>>): boolean {
  const tuple = JSON.stringify([attempt.taskId, attempt.attemptId, pending.requestId]);
  const key = "needs_input_v2:" + createHash("sha256").update(tuple).digest("hex");
  let found = false;
  for (const notice of rows(notifications)) {
    if (matchesOwner(notice, attempt) && notice.idempotencyKey === "needs_input:" + pending.requestId) return false;
    if (notice.idempotencyKey !== key) continue;
    if (found || !matchesOwner(notice, attempt) || notice.kind !== "needs_input" ||
        time(notice.createdAt) !== pending.requestedAt) return false;
    const payload = decode(notice.payloadJson);
    const details = row(payload.details);
    if (!matchesOwner(payload, attempt) || payload.kind !== notice.kind || payload.idempotencyKey !== key ||
        details.requestId !== pending.requestId || !sameOptions(details.options, pending.options)) return false;
    found = true;
  }
  return found;
}

function questionFor(task: Row, attempt: Row, snapshot: Row): TaskAttention["question"] {
  const packet = decode(attempt.packetJson);
  const current = task.inputVersion;
  if (!version(current) || attempt.dispatchedInputVersion !== current || attempt.acceptedInputVersion !== current ||
      !matchesOwner(packet, attempt) || packet.phase !== task.phase ||
      !version(packet.inputVersion) || packet.inputVersion > current) return "unknown";

  const pending = pendingRequest(task.pendingInputRequestJson, attempt);
  const ids = new Set<string>();
  const revisions = new Map<number, number>();
  const firstRequest = new Map<string, number>();
  let stopAt = Infinity;
  let matched = false;
  let tied = false;
  for (const message of rows(snapshot.messages)) {
    if (!text(message.messageId) || ids.has(message.messageId)) return "unknown";
    ids.add(message.messageId);
    if (message.attemptId !== attempt.attemptId || message.deliveryState === "rejected") continue;
    const cancellation = message.msgType === "attempt.cancel" || message.msgType === "attempt.cancel_ack";
    if (!cancellation && message.msgType !== "attempt.request_input" && message.msgType !== "attempt.append_input") continue;
    if (!matchesOwner(message, attempt) || message.workerId !== attempt.workerId) return "unknown";
    const payload = decode(message.payloadJson);
    if (payload.type !== message.msgType || payload.messageId !== message.messageId ||
        !matchesOwner(payload, attempt) || !text(payload.timestamp)) return "unknown";
    const created = time(message.createdAt);

    if (cancellation) {
      // Older Routers can overwrite both statuses while the stop remains unresolved.
      if (attempt.status !== "CANCEL_REQUESTED") return "unknown";
      if (message.msgType === "attempt.cancel" && message.direction === "outbound") {
        stopAt = Math.min(stopAt, created);
      }
      continue;
    }

    if (message.msgType === "attempt.append_input") {
      if (message.direction !== "outbound" || typeof payload.substantive !== "boolean" ||
          !version(payload.inputVersion)) return "unknown";
      if (pending && created >= pending.requestedAt &&
          (!payload.inReplyToRequestId || payload.inReplyToRequestId === pending.requestId)) return "unknown";
      if (!payload.substantive) continue;
      const accepted = time(message.updatedAt);
      if ((message.deliveryState !== "processed" && message.deliveryState !== "submitted") ||
          accepted < created || payload.inputVersion <= packet.inputVersion || payload.inputVersion > current ||
          revisions.has(payload.inputVersion)) return "unknown";
      revisions.set(payload.inputVersion, accepted);
      continue;
    }

    if (message.direction !== "inbound" || message.deliveryState !== "processed" || !text(payload.requestId)) return "unknown";
    if (!pending) continue;
    // A logical replay may have another wire ID. Only the original proves the binding.
    const first = firstRequest.get(payload.requestId);
    firstRequest.set(payload.requestId, first === undefined ? created : Math.min(first, created));
    if (payload.requestId !== pending.requestId) continue;
    if (payload.kind !== pending.kind || payload.prompt !== pending.prompt ||
        !sameOptions(payload.options, pending.options)) return "unknown";
    if (created === pending.requestedAt) {
      if (message.messageId === pending.requestMessageId) matched = true;
      else tied = true;
    }
  }

  // The assignment packet keeps the initial version. A request carries no version,
  // so every subsequent substantive revision must have been accepted before it.
  if (revisions.size !== current - packet.inputVersion) return "unknown";
  if (!pending) return "none";
  if (!matched || pending.requestedAt > stopAt) return "unknown";
  for (const accepted of revisions.values()) if (accepted >= pending.requestedAt) return "unknown";
  for (const [id, first] of firstRequest) {
    // A late envelope recorded during a stop can be a no-op, not a replacement.
    if (first > pending.requestedAt && first < stopAt) return "unknown";
    if (id === pending.requestId && first !== pending.requestedAt) return "unknown";
  }
  // Neither array order nor a Worker clock can break a tie on the Router clock.
  if (tied && !hasV2Binding(snapshot.notifications, attempt, pending)) return "unknown";
  return pending.kind;
}

/** Project GET /api/v1/tasks/:taskId without performing I/O or interpreting notification text. */
export function inspectTaskAttention(detail: unknown): TaskAttention {
  try {
    const snapshot = row(detail);
    const task = row(snapshot.task);
    if (!text(task.taskId)) return unknown();
    if (task.status === "COMPLETED" || task.status === "FAILED" || task.status === "CANCELLED") {
      return task.activeAttemptId === null ? { state: "inactive", question: "none" } : unknown();
    }
    if (!text(task.activeAttemptId) || !text(task.phase)) return unknown();
    let active: Row | undefined;
    for (const attempt of rows(snapshot.attempts)) {
      if (attempt.attemptId !== task.activeAttemptId) continue;
      if (active) return unknown();
      active = attempt;
    }
    if (!active || active.taskId !== task.taskId || active.phase !== task.phase || !text(active.workerId)) return unknown();
    const stopping = active.status === "CANCEL_REQUESTED";
    if (stopping) {
      if (!text(task.status) || !["DISPATCHING", "RUNNING", "WAITING_INPUT", "UNKNOWN", "NEEDS_RECONCILE"].includes(task.status)) {
        return unknown();
      }
      if (task.pendingInputRequestJson === null) return { state: "stop_pending", question: "none" };
    } else if (active.status !== task.status || (task.status !== "RUNNING" && task.status !== "WAITING_INPUT")) {
      return unknown();
    }
    let question: TaskAttention["question"];
    try {
      question = questionFor(task, active, snapshot);
    } catch {
      question = "unknown";
    }
    if (stopping) return { state: "stop_pending", question };
    if (question === "unknown") return unknown();
    if (question === "none") return task.status === "RUNNING" ? { state: "clear", question } : unknown();
    return { state: "question", question };
  } catch {
    return unknown();
  }
}
