import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { selectSources, SourceHost } from "../src/cli/sources.js";
import { PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import type { InboundEvent, SourceAdapter } from "../src/sdk/index.js";

const event = (): InboundEvent => ({
  eventId: "books:1", source: "books", kind: "catalog", occurredAt: "2026-01-01T12:34:00Z",
  payload: { items: [{ title: "synthetic" }] },
});
const flags = ["--source", "books"];
const install = (registry: PluginRegistry, ...sources: SourceAdapter[]) =>
  registry.use({ name: "library", register(ctx) { sources.forEach(source => ctx.registerSource(source)); } });

async function fixture(ingest: (value: InboundEvent) => Promise<unknown>) {
  const registry = new PluginRegistry();
  let emit!: (value: InboundEvent) => Promise<void>;
  const source = { name: "books", start(callback: typeof emit) { emit = callback; } };
  await install(registry, source);
  const host = new SourceHost();
  await host.start(selectSources(flags, registry), ingest);
  return { host, emit, source, registry };
}

describe("opt-in CLI source host", () => {
  beforeEach(() => { vi.spyOn(console, "error").mockImplementation(() => {}); });
  afterEach(() => { vi.restoreAllMocks(); });

  it("preflights the whole selection without starting anything or changing passive lookup", async () => {
    const registry = new PluginRegistry();
    const start = vi.fn();
    const live = { name: "books", start };
    await install(registry, live, { name: "parse", parse: event });
    expect(selectSources([], registry)).toEqual([]);
    for (const args of [["--source"], ["--source=books"], ["--source", "  "], ["--source", "--token"],
      [...flags, ...flags], [...flags, "--source", "missing"], [...flags, "--source", "parse"]]) {
      expect(() => selectSources(args, registry)).toThrow(/source/);
    }
    const replacement = { name: "books", start };
    await install(registry, replacement);
    expect(registry.getSource("books")).toBe(replacement);
    expect(() => selectSources(flags, registry)).toThrow(/Ambiguous/);
    expect(start).not.toHaveBeenCalled();
  });

  it("retains duplicate names within a staged registration but discards a failed stage", async () => {
    const registry = new PluginRegistry();
    const options = { goalPrincipal: { principalId: "library", revision: "1" } };
    const source = { name: "books", start() {} };
    await expect(registry.use({ name: "failed", register(ctx) {
      ctx.registerSource(source);
      throw new Error("rollback");
    } }, options)).rejects.toThrow("rollback");
    expect(registry.getSource("books")).toBeUndefined();
    await registry.use({ name: "staged", register(ctx) {
      ctx.registerSource(source);
      ctx.registerSource(source);
    } }, options);
    expect(() => selectSources(flags, registry)).toThrow(/Ambiguous/);
  });

  it("rejects invalid identities, non-JSON, active objects and oversized input before intake", async () => {
    const ingest = vi.fn(async () => {});
    const { emit, source, registry } = await fixture(ingest);
    const cyclic: Record<string, unknown> = {};
    cyclic.self = cyclic;
    const read = vi.fn(() => "books:1");
    for (const patch of [{ source: "other" }, { eventId: undefined }, { eventId: 3 }, { eventId: " " },
      { eventId: "books:1\0tail" }, { eventId: "\ud800" }, { dedupKey: "" }, { groupKey: " " },
      { subscriptionKey: 1 }, { kind: "\n" }, { occurredAt: "bad" }, { occurredAt: undefined }, { rawText: {} },
      { payload: undefined }, { payload: [] }, { payload: cyclic }, { payload: { value: Infinity } },
      { payload: { nested: [1n] } }, { payload: { toJSON: read } }, { payload: { huge: "字".repeat(22000) } },
      { payload: { deep: Array.from({length: 34}).reduce(value => [value], {} as unknown) } },
      { unexpected: "ignored?" }]) {
      await expect(emit({ ...event(), ...patch } as InboundEvent)).rejects.toThrow("Invalid source event");
    }
    await expect(emit(Object.defineProperty(event(), "eventId", { get: read }))).rejects.toThrow();
    expect(read).not.toHaveBeenCalled();
    source.name = "other";
    await expect(emit(event())).rejects.toThrow();
    source.name = "books";
    await install(registry, source);
    await expect(emit(event())).rejects.toThrow();
    expect(ingest).not.toHaveBeenCalled();
  });

  it("snapshots before yielding, bounds each source and redacts intake errors", async () => {
    let release!: () => void;
    const blocked = new Promise<void>(resolve => { release = resolve; });
    const ingest = vi.fn(async (_value: InboundEvent) => { await blocked; });
    const { emit, host } = await fixture(ingest);
    const original = event();
    const ack = emit(original);
    original.eventId = "changed";
    (original.payload.items as { title: string }[])[0].title = "changed";
    await expect(emit(event())).rejects.toThrow("busy");
    expect(ingest).toHaveBeenCalledExactlyOnceWith(event());
    release();
    await expect(ack).resolves.toBeUndefined();
    ingest.mockRejectedValueOnce(new Error("private fixture"));
    await expect(emit(event())).rejects.toThrow(/^Source intake failed$/);
    await emit(event());
    await host.stop();
    await expect(emit(event())).rejects.toThrow("stopped");
    expect(ingest).toHaveBeenCalledTimes(3);
    expect(JSON.stringify(vi.mocked(console.error).mock.calls)).not.toContain("private");
  });

  it("rechecks registration at handoff if the adapter changes identity after emit", async () => {
    const ingest = vi.fn(async () => {});
    const { emit, source } = await fixture(ingest);
    const ack = emit(event());
    source.name = "renamed";
    await expect(ack).rejects.toThrow();
    expect(ingest).not.toHaveBeenCalled();
  });

  it("uses the Router's durable ignored and duplicate outcomes without creating work", async () => {
    const store = new SqliteStore(":memory:");
    try {
      const router = new RouterService({ store, plugins: new PluginRegistry(), allowedWorkers: [] });
      const { emit, host } = await fixture(input => router.ingestEvent(input));
      const first = { ...event(), dedupKey: "books:delivery:1" };
      await emit(first);
      await emit({ ...first, kind: "changed" });
      await emit({ ...first, eventId: "books:2" });
      await host.stop();
      expect(store.getEventById(first.eventId)).toMatchObject({ kind: "catalog", routingStatus: "IGNORED" });
      expect(store.getEventById("books:2")).toBeUndefined();
      expect(store.listTasks()).toEqual([]);
    } finally { store.close(); }
  });

  it("drains independent slots once even if one stop fails", async () => {
    const registry = new PluginRegistry();
    const stops: string[] = [];
    const emitters: Array<(input: InboundEvent) => Promise<void>> = [];
    await install(registry, ...["books", "maps"].map<SourceAdapter>(name => ({
      name,
      start(emit) { emitters.push(emit); },
      stop() {
        stops.push(name);
        if (name === "maps") throw new Error("private");
      },
    })));
    let release!: () => void;
    const blocked = new Promise<void>(resolve => { release = resolve; });
    const host = new SourceHost();
    const ingest = vi.fn((e: InboundEvent) => e.source === "books" ? blocked : Promise.resolve());
    await host.start(selectSources([...flags, "--source", "maps"], registry), ingest);
    const first = emitters[0](event());
    await emitters[1]({ ...event(), source: "maps", eventId: "maps:1" });
    const draining = host.stop();
    expect(host.stop()).toBe(draining);
    await expect(emitters[0](event())).rejects.toThrow("stopped");
    expect(ingest).toHaveBeenCalledTimes(2);
    release();
    await first;
    await expect(draining).rejects.toThrow(/^Source shutdown failed$/);
    expect(stops).toEqual(["maps", "books"]);
  });
});
