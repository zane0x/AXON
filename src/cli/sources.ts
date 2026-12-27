import { types } from "node:util";
import { z } from "zod";
import type { PluginRegistry } from "../core/index.js";
import { IngestEventRequestSchema } from "../protocol/index.js";
import { privateObservation, type ObservationAdapter } from "../sdk/agent-sources.js";
import type { InboundEvent, SourceAdapter } from "../sdk/index.js";

const maxBytes = 64 * 1024;
const identity = z.string().min(1).refine(s => s.trim() === s && !/[\x00-\x1f\x7f\ud800-\udfff]/u.test(s));
const eventSchema = IngestEventRequestSchema.extend({
  eventId: identity, kind: identity, occurredAt: z.string().datetime({ offset: true }),
  dedupKey: identity.optional(), groupKey: identity.optional(), subscriptionKey: identity.optional(),
  payload: z.record(z.unknown()),
}).strict();

// Capture once before yielding. JSON.stringify alone runs getters and toJSON,
// silently drops fields and can turn non-finite numbers into null.
function snapshot(input: unknown, name: string): InboundEvent {
  let remaining = maxBytes;
  function copy(value: unknown, depth: number): unknown {
    if (--remaining < 0 || depth > 32) throw new Error();
    if (typeof value === "string") {
      if ((remaining -= value.length) < 0) throw new Error();
      return value;
    }
    if (value === null || typeof value === "boolean" || Number.isFinite(value)) return value;
    if (typeof value !== "object" || types.isProxy(value)) throw new Error();
    const array = Array.isArray(value);
    const proto = Object.getPrototypeOf(value);
    if (array ? proto !== Array.prototype : proto !== Object.prototype && proto !== null) throw new Error();
    const keys = Reflect.ownKeys(value);
    if (array && keys.length !== value.length + 1) throw new Error();
    const out: unknown[] | Record<string, unknown> = array ? [] : {};
    for (const key of keys) {
      if (array && key === "length") continue;
      if (typeof key !== "string" || key === "__proto__") throw new Error();
      const desc = Object.getOwnPropertyDescriptor(value, key)!;
      if (!desc.enumerable || !("value" in desc)) throw new Error();
      if (depth === 0 && desc.value === undefined && ["dedupKey", "groupKey", "subscriptionKey", "rawText"].includes(key)) continue;
      if (Array.isArray(out)) {
        if (String(out.length) !== key) throw new Error();
        out.push(copy(desc.value, depth + 1));
      } else {
        if ((remaining -= key.length) < 0) throw new Error();
        out[key] = copy(desc.value, depth + 1);
      }
    }
    return out;
  }
  const event = eventSchema.parse(copy(input, 0));
  if (event.source !== name || Buffer.byteLength(JSON.stringify(event)) > maxBytes) throw new Error();
  return event;
}

type Selected = {
  name: string;
  start: NonNullable<SourceAdapter["start"]>;
  stop: SourceAdapter["stop"];
  current: () => boolean;
  observe?: ObservationAdapter[typeof privateObservation];
};

export function selectSources(args: string[], registry: PluginRegistry): Selected[] {
  const selected = new Map<string, Selected>();
  for (const [i, arg] of args.entries()) {
    if (arg !== "--source" && !arg.startsWith("--source=")) continue;
    const name = args[i + 1];
    if (arg !== "--source" || !name || !/^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}(?![\s\S])/.test(name)) {
      throw new Error("--source requires one explicit source name");
    }
    if (selected.has(name)) throw new Error("Duplicate --source selection");
    const source = registry.getUniqueSource(name);
    if (!source) throw new Error("Unknown --source selection");
    const current = () => registry.getUniqueSource(name) === source && source.name === name;
    try {
      const { start, stop } = source;
      if (!current() || typeof start !== "function" || (stop !== undefined && typeof stop !== "function")) throw new Error();
      const observe = (source as Partial<ObservationAdapter>)[privateObservation]?.bind(source);
      const run: Selected["start"] = observe
        ? emit => (start as ObservationAdapter["start"]).call(source, emit, current)
        : start.bind(source);
      selected.set(name, { name, observe, start: run, stop: stop?.bind(source), current });
    } catch {
      throw new Error("Selected --source is not runnable");
    }
  }
  return [...selected.values()];
}

type Intake = (event: InboundEvent) => Promise<unknown>;

export class SourceHost {
  private readonly started: Selected[] = [];
  private readonly pending = new Map<string, Promise<unknown>>();
  private closing?: Promise<void>;

  async start(sources: Selected[], ingest: Intake): Promise<void> {
    for (const source of sources) {
      if (this.closing) return;
      if (!source.current()) throw new Error("Source registration changed");
      this.started.push(source); // Even a failed start may have acquired resources.
      await source.start(input => {
        const delivery = this.emit(source, input, ingest);
        // Report even a dropped promise without logging plugin errors or the event.
        void delivery.catch(() => console.error("Source emission failed"));
        return delivery;
      });
    }
  }

  private async emit(source: Selected, input: InboundEvent, ingest: Intake): Promise<void> {
    if (this.closing) throw new Error("Source stopped");
    if (this.pending.has(source.name)) throw new Error("Source busy");
    let event: InboundEvent;
    try {
      event = snapshot(input, source.name);
    } catch {
      throw new Error("Invalid source event");
    }
    // Reserve the slot before invoking adapter or routing code. Recheck the
    // registered identity at handoff, after the caller has relinquished control.
    const delivery = Promise.resolve().then(() => {
      if (!source.current()) throw new Error("Source registration changed");
      // Private observers never fall through to general event ingestion.
      return source.observe ? source.observe(event) : ingest(event);
    });
    this.pending.set(source.name, delivery);
    try {
      await delivery;
    } catch {
      throw new Error("Source intake failed");
    } finally {
      this.pending.delete(source.name);
    }
  }

  stop(): Promise<void> {
    // Close admission synchronously, before calling even the first stop hook.
    return this.closing ??= Promise.resolve().then(async () => {
      const drain = Promise.allSettled(this.pending.values());
      let failed = false;
      for (const source of this.started.reverse()) {
        try { await source.stop?.(); } catch { failed = true; }
      }
      if ((await drain).some(result => result.status === "rejected") || failed) throw new Error("Source shutdown failed");
    });
  }
}
