import type { ReturnOrigin } from "../store/return-channels.js";
import type { EventRecord, Store } from "../store/types.js";
import type { InboundEvent } from "../../sdk/index.js";

export { reservedKey, token, scopedKey } from "../../sdk/return-keys.js";
export const privateTask = (id: string) => id.startsWith("tsk_ret_");

export function sameOrigin(a?: ReturnOrigin, b?: ReturnOrigin): boolean {
  return a && b ? a.source === b.source && a.principalId === b.principalId &&
    a.revision === b.revision && a.conversationRef === b.conversationRef : a === b;
}

// A missing or malformed payload cannot stand in for an empty command.
export function storedReturnEvent(row: EventRecord): InboundEvent {
  return { eventId: row.eventId, source: row.source, kind: row.kind, occurredAt: row.occurredAt,
    dedupKey: row.dedupKey ?? undefined, groupKey: row.groupKey ?? undefined,
    subscriptionKey: row.subscriptionKey ?? undefined, rawText: row.rawText ?? undefined,
    payload: JSON.parse(row.payloadJson) };
}

// Caller owns the transaction and checks both event and dedup keys first.
export function recordPendingEvent(store: Store, event: InboundEvent, now: string, origin?: ReturnOrigin) {
  store.insertEvent({
    eventId: event.eventId,
    source: event.source,
    kind: event.kind,
    occurredAt: event.occurredAt,
    dedupKey: event.dedupKey ?? null,
    groupKey: event.groupKey ?? null,
    subscriptionKey: event.subscriptionKey ?? null,
    payloadJson: JSON.stringify(event.payload),
    rawText: event.rawText ?? null,
    taskId: null,
    routingStatus: "PENDING",
    createdAt: now,
  });
  if (origin) store.returns!.record(event.eventId, origin);
}
