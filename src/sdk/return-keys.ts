import { createHash } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import { z } from "zod";
import { IngestEventRequestSchema } from "../protocol/http.js";
import type { InboundEvent } from "./types.js";
import type { ReturnIdentity } from "./return-channel.js";

const prefix = "axon.return.v1/";
export const reservedKey = (key?: string) => key?.startsWith(prefix);
export const token = z.string().min(1).max(1024)
  .refine(s => s.trim() === s && !/[\x00-\x1f\x7f\ud800-\udfff]/u.test(s));

export function returnKey(parts: readonly string[]): string {
  return prefix + createHash("sha256").update(JSON.stringify(parts)).digest("hex");
}

/**
 * Project an approved local eventId or dedupKey to the value a WorkPlugin sees.
 * This comparison key carries no authority. Authenticate the command and its
 * platform scope independently, and always pass the original local IDs to emit.
 */
export function deriveReturnEventId(
  identity: Pick<ReturnIdentity, "source" | "principalId">,
  localId: string,
): string {
  return returnKey([token.parse(identity.source), token.parse(identity.principalId), token.parse(localId)]);
}

type Scope = ReturnIdentity & { readonly conversationRef: string };
const schema = IngestEventRequestSchema.extend({
  eventId: token, kind: token, occurredAt: z.string().datetime({ offset: true }),
  dedupKey: token.optional(), groupKey: token.optional(), subscriptionKey: token.optional(),
  payload: z.record(z.unknown()),
}).strict();

export function scopedKey(origin: Scope, key: string): string {
  return returnKey([origin.source, origin.principalId, origin.revision, origin.conversationRef, key]);
}

// Receipt comparisons must survive a JSON round trip without dropping a
// field, running an accessor, collapsing a sparse array or coercing a value.
export function plain(value: unknown, depth = 0, budget = { left: 65_536 }): void {
  if (--budget.left < 0 || depth > 128) throw new Error();
  if (value === null || typeof value === "boolean" || (typeof value === "string" && !/[\ud800-\udfff]/u.test(value)) ||
      (typeof value === "number" && Number.isFinite(value) && !Object.is(value, -0))) return;
  if (typeof value !== "object") throw new Error();
  const array = Array.isArray(value);
  if (Object.getPrototypeOf(value) !== (array ? Array.prototype : Object.prototype)) throw new Error();
  const keys = Reflect.ownKeys(value);
  if (array && keys.length !== value.length + 1) throw new Error();
  for (const key of keys) {
    if (array && key === "length") continue;
    const d = Object.getOwnPropertyDescriptor(value, key)!;
    if (typeof key !== "string" || !d.enumerable || !("value" in d)) throw new Error();
    plain(d.value, depth + 1, budget);
  }
}

export function prepareReturnEvent(input: InboundEvent, origin: Scope, exact = false): InboundEvent {
  // The adapter has authenticated the sender. Detach its event and keep the
  // conversation reference entirely outside the WorkPlugin/Worker contract.
  if (exact) plain(input);
  const raw = schema.parse(input);
  if (raw.source !== origin.source || raw.kind === "axon.child_review") throw new Error();
  const json = JSON.stringify(raw, (_key, value) => {
    if (typeof value === "number" && !Number.isFinite(value) ||
        typeof value === "function" || typeof value === "symbol") throw new Error();
    return value;
  });
  if (Buffer.byteLength(json) > 65_536) throw new Error();
  const event = schema.parse(JSON.parse(json));
  if (exact && (!isDeepStrictEqual(input, event) ||
      [event.eventId, event.dedupKey, event.subscriptionKey, event.groupKey].some(reservedKey))) throw new Error();
  // Source message IDs are stable across a channel replacement. Replaying an
  // existing ID with different addressing must never mint a second task.
  const { source, principalId } = origin;
  event.eventId = deriveReturnEventId({ source, principalId }, event.eventId);
  if (event.dedupKey) event.dedupKey = deriveReturnEventId({ source, principalId }, event.dedupKey);
  if (event.groupKey) event.groupKey = scopedKey(origin, event.groupKey);
  if (event.subscriptionKey) event.subscriptionKey = scopedKey(origin, event.subscriptionKey);
  return event;
}

/** Stored records materialize absent optional fields as undefined. */
export function sameEvent(a: InboundEvent, b: InboundEvent): boolean {
  return a.eventId === b.eventId && a.source === b.source && a.kind === b.kind &&
    a.occurredAt === b.occurredAt && a.dedupKey === b.dedupKey && a.groupKey === b.groupKey &&
    a.subscriptionKey === b.subscriptionKey && a.rawText === b.rawText && isDeepStrictEqual(a.payload, b.payload);
}

// Narrow presets must not drop a live policy on a reused options object.
// Require exactly the named data properties, including for untyped callers.
export function optionFields(input: object, fields: readonly string[]): boolean {
  return !!input && Object.getPrototypeOf(input) === Object.prototype &&
    Reflect.ownKeys(input).length === fields.length && fields.every(key => {
      const d = Object.getOwnPropertyDescriptor(input, key);
      return d?.enumerable === true && "value" in d;
    });
}
