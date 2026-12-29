import { describe, expect, it, vi } from "vitest";
import { PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import { defineReturnCommands, deriveReturnEventId } from "../src/sdk/index.js";
import type { InboundEvent, ReturnChannel, ReturnCommand, ReturnCommandOptions, ReturnEmit, ReturnIntake, WorkPlugin } from "../src/sdk/index.js";
import { createTempDbPath } from "./helpers.js";

const ref = "opaque-shelf";
const command = (): InboundEvent => ({
  source: "catalog", eventId: "7", dedupKey: "retry", kind: "count", occurredAt: "2026-01-01T00:00:00Z",
  payload: { group: "blue", nested: [1, { key: true }] }, rawText: "count blue",
});
const registration = (): ReturnCommand => ({ event: command(), conversationRef: ref });
const unknown = { routingStatus: "UNKNOWN" };

async function setup(options: {
  lowLevel?: boolean; path?: string; revision?: string; registered?: ReturnCommand; extra?: ReturnCommand;
  authorize?: (command: ReturnCommand, taskId?: string) => boolean; work?: Partial<WorkPlugin>;
  readOnlyPlan?: ReturnCommandOptions["readOnlyPlan"];
  beforeStart?: (store: SqliteStore) => void;
} = {}) {
  const store = new SqliteStore(options.path ?? ":memory:");
  let emit!: ReturnEmit, intake!: ReturnIntake;
  const channel: ReturnChannel = {
    source: "catalog", principalId: "books", revision: options.revision ?? "r1",
    start(send, actions) { emit = send; intake = actions!; },
    authorize: () => true, deliver: () => "sent",
  };
  const domain: WorkPlugin = {
    name: "catalog-reader", matches: e => e.kind === "count", deriveGroupKey: () => undefined,
    createInitialPlan: event => ({
      title: "Count", phase: "count", goal: "Count blue items", context: { event },
      authScope: { mode: "read_only", allowedResources: [], allowedActions: [], forbiddenActions: [] },
      deliverableSpec: { outputFormat: "text" },
    }),
    verifyResult: () => ({ status: "rejected", summary: "Unverified", reasons: [] }), ...options.work,
  };
  const plan = vi.spyOn(domain, "createInitialPlan");
  const matches = vi.spyOn(domain, "matches");
  const registered = options.registered ?? registration();
  const pair = options.lowLevel ? { work: domain, channel } : defineReturnCommands({
    work: domain, channel, commands: options.extra ? [registered, options.extra] : [registered],
    authorize: options.authorize ?? (() => true), readOnlyPlan: options.readOnlyPlan,
  });
  const plugins = new PluginRegistry();
  await plugins.use({ name: "catalog", register(ctx) { ctx.registerWorkPlugin(pair.work); } });
  const router = new RouterService({ store, plugins, allowedWorkers: [], returnChannels: [pair.channel] });
  await router.startupRecovery();
  options.beforeStart?.(store);
  await router.startReturnChannels();
  return { store, router, domain, channel, plan, matches, registered, emit, ...intake,
    async close() { await router.stopReturnChannels(); store.close(); } };
}

describe("scoped routing evidence", () => {
  it("returns only the durable result of an exact submission, including a legacy admission", async () => {
    const h = await setup({ lowLevel: true });
    try {
      const input = command();
      expect(await h.lookup(input, ref)).toEqual(unknown);
      expect(h.store.listPendingEvents()).toEqual([]);
      expect(await h.emit(input, ref)).toBeUndefined();
      const [{ taskId }] = h.store.listTasks();
      const expected = { routingStatus: "ROUTED", taskId, duplicate: true };
      expect(await h.lookup(input, ref)).toEqual(expected);
      expect(await h.submit({ ...input, payload: { nested: input.payload.nested, group: "blue" } }, ref)).toEqual(expected);
      const publicId = deriveReturnEventId(h.channel, input.eventId);
      expect(await h.lookup({ ...input, eventId: publicId }, ref)).toEqual(unknown);
      expect(await h.lookup(input, "other")).toEqual(unknown);
      vi.spyOn(h.store.returns, "destination").mockReturnValueOnce(undefined);
      expect(await h.lookup(input, ref)).toEqual(unknown);
      vi.spyOn(h.store, "getEventById").mockImplementationOnce(() => { throw new Error("temporary"); });
      expect(await h.submit(input, ref)).toEqual(unknown);
      expect(await h.lookup(input, ref)).toEqual(expected);
      expect(h.plan).toHaveBeenCalledTimes(1);
    } finally { await h.close(); }
  });

  it("checks every immutable field before routing or disclosing a task, even in concurrent calls", async () => {
    const h = await setup({ lowLevel: true });
    try {
      const input = command();
      const changes: Partial<InboundEvent>[] = [
        { source: "other" }, { eventId: "another" }, { dedupKey: "different" }, { kind: "list" },
        { occurredAt: "2026-01-01T01:00:00Z" }, { rawText: "different" }, { groupKey: "thread" },
        { subscriptionKey: "thread" }, { payload: { ...input.payload, nested: [1, { key: 1 }] } },
        { payload: { ...input.payload, extra: undefined } }, { payload: { ...input.payload, group: new Date() } },
      ];
      const submitting = h.submit(input, ref);
      const conflicts = changes.map(change => h.submit({ ...input, ...change }, ref));
      const repeated = h.submit(command(), ref);
      input.payload.group = "red";
      const receipt = await submitting;
      expect(receipt.routingStatus).toBe("ROUTED");
      expect(await repeated).toEqual({ ...receipt, duplicate: true });
      expect(await Promise.all(conflicts)).toEqual(changes.map(() => unknown));
      expect(h.store.listTasks()).toHaveLength(1);
      expect(h.plan).toHaveBeenCalledTimes(1);
    } finally { await h.close(); }
  });

  it("revokes captured access on failed startup", async () => {
    const store = new SqliteStore(":memory:");
    let intake!: ReturnIntake;
    const channel: ReturnChannel = {
      source: "catalog", principalId: "books", revision: "r1", authorize: () => true, deliver: () => "sent",
      start(_, api) { intake = api!; throw new Error(ref); },
    };
    const router = new RouterService({ store, plugins: new PluginRegistry(), allowedWorkers: [], returnChannels: [channel] });
    try {
      await expect(router.startReturnChannels()).rejects.toThrow("Return channel startup failed");
      expect(await intake.submit(command(), ref)).toEqual(unknown);
      expect(store.getEventById(deriveReturnEventId(channel, "7"))).toBeUndefined();
    } finally { await router.stopReturnChannels(); store.close(); }
  });

  it("withholds pending, malformed or unauthenticated evidence without retry on lookup", async () => {
    const h = await setup({ lowLevel: true });
    try {
      h.plan.mockImplementationOnce(() => { throw new Error(ref); });
      expect(await h.submit(command(), ref)).toEqual(unknown);
      expect(await h.lookup(command(), ref)).toEqual(unknown);
      expect(await h.submit({ ...command(), rawText: "other" }, ref)).toEqual(unknown);
      expect(h.plan).toHaveBeenCalledTimes(1);
      expect(h.store.listTasks()).toEqual([]);
      const receipt = await h.submit(command(), ref);
      expect(receipt.routingStatus).toBe("ROUTED");
      await h.router.stopReturnChannels();
      expect(await h.lookup(command(), ref)).toEqual(unknown);
      expect(await h.submit(command(), ref)).toEqual(unknown);
    } finally { await h.close(); }
  });

  it("withholds a receipt when stopped in flight, then recovers it without another plan", async () => {
    const tmp = createTempDbPath();
    let h = await setup({ path: tmp.dbPath });
    try {
      const binding = vi.spyOn(h.store.returns, "bind");
      const pending = h.submit(command(), ref);
      await Promise.resolve();
      expect(binding).toHaveBeenCalledOnce();
      const stopped = h.router.stopReturnChannels();
      expect(await pending).toEqual(unknown);
      await stopped;
      const [{ taskId }] = h.store.listTasks();
      await h.close();
      h = await setup({ path: tmp.dbPath });
      expect(await h.lookup(command(), ref)).toEqual({ routingStatus: "ROUTED", duplicate: true, taskId });
      expect(h.plan).not.toHaveBeenCalled();
    } finally { await h.close(); tmp.cleanup(); }
  });
});

describe("registered local commands", () => {
  it("only invokes the opted-in domain with fresh local copies and never projects a recipient", async () => {
    const h = await setup({ work: {
      matches(e) { expect(e).toEqual(command()); e.payload.group = "other"; return true; },
      deriveGroupKey(e) { expect(e).toEqual(command()); e.kind = "wrong"; return undefined; },
    } });
    try {
      expect((await h.router.ingestEvent(command())).routingStatus).toBe("IGNORED");
      expect(await h.submit(command(), "other")).toEqual(unknown);
      expect(await h.submit({ ...command(), groupKey: "unapproved" }, ref)).toEqual(unknown);
      expect(h.matches).not.toHaveBeenCalled();
      expect(await h.emit(command(), ref)).toBeUndefined();
      const [{ taskId, contextJson }] = h.store.listTasks();
      expect(JSON.parse(contextJson)).toEqual({ event: command() });
      expect(await h.lookup(command(), ref)).toEqual({ routingStatus: "ROUTED", duplicate: true, taskId });
      expect(h.matches).toHaveBeenCalledOnce();
      expect(h.plan).toHaveBeenCalledWith(command());
      expect(contextJson).not.toContain(ref);
    } finally { await h.close(); }
  });

  it.each(["false", "truthy", "throw", "stop", "changed", "planner", "after-match", "after-group", "after-plan"])(
    "requires a current positive grant through admission for %s", async mode => {
      let allowed = true;
      const h = await setup({
        authorize: () => {
          if (mode === "throw") throw new Error(ref);
          if (mode === "truthy") return 1 as unknown as boolean;
          return mode !== "false" && allowed;
        },
        work: {
          matches: () => { if (mode === "after-match") allowed = false; return true; },
          deriveGroupKey: () => { if (mode === "after-group") allowed = false; return undefined; },
        },
      });
      try {
        const pending = h.submit(command(), ref);
        if (mode === "stop") void h.router.stopReturnChannels();
        if (mode === "changed") h.registered.event.payload.group = "red";
        if (mode === "planner") h.domain.matches = () => true;
        if (mode === "after-plan") h.plan.mockImplementationOnce(() => {
          allowed = false;
          return { title: "Count", phase: "count", goal: "Count", context: {}, deliverableSpec: {},
            authScope: { mode: "read_only", allowedResources: [], allowedActions: [], forbiddenActions: [] } };
        });
        expect(await pending).toEqual(unknown);
        expect(h.plan).toHaveBeenCalledTimes(mode === "after-plan" ? 1 : 0);
        expect(h.store.listTasks()).toEqual([]);
      } finally { await h.close(); }
    });

  it.each(["plain", "revision", "contents", "ref", "other-plugin", "revoked", "current"])(
    "restarts a pending command only under the exact live origin and planner (%s)", async mode => {
      const tmp = createTempDbPath();
      let h = await setup({ path: tmp.dbPath });
      try {
        h.plan.mockImplementationOnce(() => { throw new Error(ref); });
        expect(await h.submit(command(), ref)).toEqual(unknown);
        expect(h.store.listPendingEvents()).toHaveLength(1);
        await h.close();
        h = await setup({ path: tmp.dbPath, lowLevel: mode === "plain",
          beforeStart: store => expect(store.listTasks()).toEqual([]),
          revision: mode === "revision" ? "r2" : "r1",
          registered: { event: mode === "contents" ? { ...command(), rawText: "revised" } : command(),
            conversationRef: mode === "ref" ? "other" : ref },
          authorize: () => mode !== "revoked",
          work: mode === "other-plugin" ? { name: "other-reader" } : {},
        });
        const expected = mode === "current" ? 1 : 0;
        expect(h.matches).toHaveBeenCalledTimes(expected);
        expect(h.plan).toHaveBeenCalledTimes(expected);
        expect(h.store.listTasks()).toHaveLength(expected);
        if (!expected) {
          expect(await h.submit(command(), ref)).toEqual(unknown);
          expect(h.store.listPendingEvents()).toHaveLength(1);
        }
      } finally { await h.close(); tmp.cleanup(); }
    });

  it.each(["groupKey", "subscriptionKey"])("does not turn a shared %s into a root receipt", async key => {
    const a = { ...command(), [key]: "shelf" };
    const b = { ...a, eventId: "8", dedupKey: "retry-8" };
    const h = await setup({ registered: { event: a, conversationRef: ref }, extra: { event: b, conversationRef: ref } });
    try {
      expect((await h.submit(a, ref)).routingStatus).toBe("ROUTED");
      expect(await h.submit(b, ref)).toEqual(unknown);
      expect(await h.lookup(b, ref)).toEqual(unknown);
      expect(h.plan).toHaveBeenCalledTimes(1);
      expect(h.store.listTasks()).toHaveLength(1);
    } finally { await h.close(); }
  });

  it.each(["write", "unverified", "disabled"])("rejects a %s plan even with an active host grant", async mode => {
    const h = await setup({ work: { createInitialPlan: () => ({
      title: "Count", phase: "count", goal: "Count", deliverableSpec: {},
      requiresVerification: mode !== "unverified", context: mode === "disabled" ? { __requiresVerification: false } : {},
      authScope: { mode: mode === "write" ? "write" : "read_only", allowedResources: [], allowedActions: [], forbiddenActions: [] },
    }) } });
    try {
      expect(await h.submit(command(), ref)).toEqual(unknown);
      expect(h.store.listTasks()).toEqual([]);
    } finally { await h.close(); }
  });

  it.each(["absent", "mismatched", "write", "denied", "async", "changed"])(
    "requires a pinned read-only scope and a synchronous attestation (%s)", async reason => {
      const scope = { mode: "catalog_summary", allowedResources: ["catalog"],
        allowedActions: reason === "write" ? ["write"] : ["read", "draft"], forbiddenActions: [] };
      const h = await setup({
        readOnlyPlan: reason === "absent" ? undefined : { scope, authorize() {
          if (reason === "async") return Promise.resolve(true) as unknown as boolean;
          return reason !== "denied";
        } },
        work: { createInitialPlan: () => ({ title: "List", phase: "draft", goal: "List", deliverableSpec: {},
          authScope: reason === "mismatched" ? { ...scope, allowedResources: ["other"] } : scope, context: {} }) },
      });
      try {
        if (reason === "changed") scope.allowedActions.push("new");
        expect(await h.submit(command(), ref)).toEqual(unknown);
        expect(h.store.listTasks()).toHaveLength(0);
      } finally { await h.close(); }
    });

  it("rejects ambiguous registrations before enabling any channel", async () => {
    const h = await setup({ lowLevel: true });
    try {
      for (const update of [{}, { eventId: "8" }, { eventId: "retry", dedupKey: "eight" },
        { eventId: "7", dedupKey: "key2" }]) {
        expect(() => defineReturnCommands({ work: h.domain, channel: h.channel, authorize: () => true,
          commands: [registration(), { event: { ...command(), ...update }, conversationRef: "other" }],
        })).toThrow("Invalid or ambiguous");
      }
    } finally { await h.close(); }
  });
});
