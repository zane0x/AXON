import { describe, expect, it, vi } from "vitest";
import { PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import { defineSuperAgent, type AgentInbox, type AgentMessage, type AgentReceive,
  type SuperAgentAssessmentProposal, type SuperAgentOptions } from "../src/sdk/index.js";
import { createTempDbPath, waitUntil } from "./helpers.js";

const request: AgentMessage = {
  id: "book-1", conversationRef: "room-A", principal: { actorId: "reader", verified: true },
  kind: "request", occurredAt: "2026-01-01T00:00:00Z", text: "Find the blue books",
};
const grant = { revision: "v1", sourceEnabled: true, principalAuthorized: true, allowedScopes: ["catalog"] };
const accept = { decision: "accept", scope: "catalog", summary: "List books" } as const;
const intake = { ttlMs: 60_000, isMember: () => true };
const start = Date.parse(request.occurredAt);

function deferred() {
  let resolve!: (value: SuperAgentAssessmentProposal) => void;
  const promise = new Promise<SuperAgentAssessmentProposal>(done => { resolve = done; });
  return { promise, resolve };
}

async function open(overrides: Partial<SuperAgentOptions>, path = ":memory:", revision = "r1",
    now = () => new Date(start)) {
  let receive!: AgentReceive, inbox!: AgentInbox;
  const plan = vi.fn(() => ({ goal: "List books", steps: ["Read catalog"] }));
  const agent = defineSuperAgent({
    name: "books", source: { kind: "catalog", instanceId: "demo", principalId: "reader",
      selfActorId: "assistant", revision, start(fn, capability) { receive = fn; inbox = capability!; } },
    durableIntake: intake, readPolicy: () => grant, plan, execute: job => job.input, verify: () => true,
    authorize: () => true, deliver: () => "sent", ...overrides,
  });
  const store = new SqliteStore(path);
  const plugins = new PluginRegistry();
  await plugins.use(agent.plugin);
  const router = new RouterService({ store, plugins, allowedWorkers: [], returnChannels: agent.channels, now });
  await router.startupRecovery();
  await router.startReturnChannels();
  return { store, receive, inbox, plan, async close() { await router.stopReturnChannels(); store.close(); } };
}

describe("Durable Super Agent inbox", () => {
  it("records an exact input before assessment and lets another message through while held", async () => {
    const hold = deferred();
    const assess = vi.fn().mockReturnValueOnce(hold.promise).mockReturnValue(accept);
    const h = await open({ assessor: { name: "selector", assess } });
    try {
      expect((await h.receive({ ...request, kind: "observation" })).disposition).toBe("observed");
      for (const message of [
        { ...request, principal: { actorId: "reader", verified: false } },
        { ...request, occurredAt: "2026-01-01T00:00:01Z" }, { ...request, text: " " },
      ]) expect((await h.receive(message)).taskId).toBeUndefined();
      expect(assess).not.toHaveBeenCalled();
      const input = structuredClone(request);
      const first = h.receive(input);
      Object.assign(input, { text: "changed" });
      await waitUntil(() => assess.mock.calls.length > 0);
      expect(assess.mock.calls[0][0].text).toBe(request.text);
      expect(await h.inbox.lookup(request)).toMatchObject({ stage: "received" });
      expect(h.store.listTasks()).toHaveLength(0);
      expect(h.store.listPendingEvents()).toHaveLength(0);
      expect((await h.receive(input)).taskId).toBeUndefined();
      expect((await h.receive({ ...request, id: "book-2" })).stage).toBe("routed");
      hold.resolve(accept);
      const { taskId } = await first;
      expect(taskId).toBeTruthy();
      expect(await h.receive(request)).toMatchObject({ disposition: "duplicate", taskId, stage: "routed" });
      for (const message of [input, { ...request, conversationRef: "room-B" },
        { ...request, occurredAt: "2025-12-31T23:59:59Z" }]) {
        expect((await h.receive(message)).taskId).toBeUndefined();
        expect((await h.inbox.lookup(message)).taskId).toBeUndefined();
      }
      expect(assess).toHaveBeenCalledTimes(2);
      expect(h.store.listTasks()).toHaveLength(2);
    } finally { hold.resolve(accept); await h.close(); }
    expect((await h.inbox.lookup(request)).taskId).toBeUndefined();
  });

  it("retains uncertainty, then recovers the prior decision without a redelivery or a model", async () => {
    const tmp = createTempDbPath();
    const assess = vi.fn(() => { throw new Error("lost reply"); });
    const reconcile = vi.fn().mockReturnValueOnce("unknown").mockReturnValue(accept);
    try {
      const first = await open({ assessor: { name: "selector", assess } }, tmp.dbPath);
      try {
        expect(await first.receive(request)).toMatchObject({ stage: "uncertain" });
        expect((await first.receive(request)).stage).toBe("uncertain");
        expect(first.store.listTasks()).toHaveLength(0);
      } finally { await first.close(); }
      const policy = { durableIntake: { ...intake, reconcile } };
      const second = await open(policy, tmp.dbPath);
      try {
        await waitUntil(async () => (await second.inbox.lookup(request)).stage === "uncertain");
        expect(reconcile).toHaveBeenCalledOnce();
        expect(reconcile.mock.calls[0][0]).toEqual(request);
        expect(second.plan).not.toHaveBeenCalled();
      } finally { await second.close(); }
      const third = await open(policy, tmp.dbPath);
      try {
        await waitUntil(async () => (await third.inbox.lookup(request)).stage === "routed");
        const [task] = third.store.listTasks();
        expect(await third.receive(request)).toMatchObject({ disposition: "duplicate", taskId: task.taskId });
        expect(third.plan).toHaveBeenCalledOnce();
        expect(reconcile).toHaveBeenCalledTimes(2);
        expect(assess).toHaveBeenCalledOnce();
      } finally { await third.close(); }
    } finally { tmp.cleanup(); }
  });

  it("spends at most three read-only probes across replays and restarts", async () => {
    const tmp = createTempDbPath();
    let authorized = true;
    const assess = vi.fn(() => { throw new Error("lost reply"); });
    const reconcile = vi.fn(() => "unknown" as const);
    const options = { assessor: { name: "selector", assess }, durableIntake: { ...intake, reconcile },
      readPolicy: () => ({ ...grant, principalAuthorized: authorized }) };
    try {
      const first = await open(options, tmp.dbPath);
      try {
        authorized = false;
        await first.receive(request);
        expect(assess).not.toHaveBeenCalled();
        authorized = true;
        expect((await first.receive(request)).stage).toBe("uncertain");
        authorized = false;
        await first.receive(request);
        expect(reconcile).not.toHaveBeenCalled();
        authorized = true;
        expect((await first.receive(request)).stage).toBe("uncertain");
        expect(reconcile).toHaveBeenCalledOnce();
      } finally { await first.close(); }
      for (let i = 0; i < 2; i++) {
        const current = await open(options, tmp.dbPath);
        try {
          await waitUntil(async () => (await current.inbox.lookup(request)).stage === "uncertain");
          for (let j = 0; j < 5; j++) expect((await current.receive(request)).stage).toBe("uncertain");
          expect(reconcile).toHaveBeenCalledTimes(3);
          expect(assess).toHaveBeenCalledOnce();
          expect(current.plan).not.toHaveBeenCalled();
        } finally { await current.close(); }
      }
    } finally { tmp.cleanup(); }
  });

  it("rechecks membership after waiting, fences stale source and policy, and keeps the original expiry", async () => {
    const tmp = createTempDbPath();
    let member = true, revision = "v1", time = start;
    const assess = vi.fn(() => { member = false; return accept; });
    const reconcile = vi.fn(() => accept);
    const options = { durableIntake: { ...intake, reconcile, isMember: () => member },
      assessor: { name: "selector", assess }, readPolicy: () => ({ ...grant, revision }) };
    try {
      const first = await open(options, tmp.dbPath);
      try {
        expect((await first.receive(request)).taskId).toBeUndefined();
        expect(first.plan).not.toHaveBeenCalled();
      } finally { await first.close(); }
      member = true;
      for (const [sourceRevision, policyRevision] of [["r2", "v1"], ["r1", "v2"]]) {
        revision = policyRevision;
        const changed = await open(options, tmp.dbPath, sourceRevision);
        try {
          expect((await changed.receive(request)).taskId).toBeUndefined();
          expect((await changed.inbox.lookup(request)).taskId).toBeUndefined();
          expect(reconcile).not.toHaveBeenCalled();
          expect(changed.plan).not.toHaveBeenCalled();
        } finally { await changed.close(); }
      }
      revision = "v1";
      const current = await open({ ...options, durableIntake: { ...options.durableIntake, ttlMs: 120_000 } },
        tmp.dbPath, "r1", () => new Date(time));
      try {
        await waitUntil(async () => !!(await current.inbox.lookup(request)).taskId);
        member = false;
        expect((await current.inbox.lookup(request)).taskId).toBeUndefined();
        member = true;
        revision = "v2";
        expect((await current.receive(request)).taskId).toBeUndefined();
        revision = "v1";
        time += intake.ttlMs;
        expect((await current.inbox.lookup(request)).taskId).toBeUndefined();
        expect((await current.receive(request)).taskId).toBeUndefined();
        expect(assess).toHaveBeenCalledOnce();
        expect(reconcile).toHaveBeenCalledOnce();
      } finally { await current.close(); }
    } finally { tmp.cleanup(); }
  });

  it("keeps a timed-out read uncertain and ignores late proposals", async () => {
    const held = deferred();
    const reconcile = vi.fn((_message: AgentMessage, _signal: AbortSignal) => held.promise);
    const assess = vi.fn(() => { throw new Error("lost reply"); });
    const h = await open({ durableIntake: { ...intake, reconcile }, assessor: { name: "selector", assess } });
    try {
      expect((await h.receive(request)).stage).toBe("uncertain");
      vi.useFakeTimers();
      const replay = h.receive(request);
      await vi.advanceTimersByTimeAsync(5_001);
      expect((await replay).stage).toBe("uncertain");
      expect(reconcile.mock.calls[0][1].aborted).toBe(true);
      held.resolve(accept);
      await vi.advanceTimersByTimeAsync(1);
      expect((await h.inbox.lookup(request)).stage).toBe("uncertain");
      expect(assess).toHaveBeenCalledOnce();
      expect(h.plan).not.toHaveBeenCalled();
    } finally { vi.useRealTimers(); held.resolve(accept); await h.close(); }
  });

  it("rechecks a saved proposal after a transient pre-effect denial without another assessment", async () => {
    const tmp = createTempDbPath();
    const assess = vi.fn(() => accept);
    try {
      const first = await open({ assessor: { name: "selector", assess },
        readPolicy: q => ({ ...grant, revoked: q.stage === "pre_effect" }) }, tmp.dbPath);
      try {
        expect((await first.receive(request)).taskId).toBeUndefined();
        expect(first.plan).not.toHaveBeenCalled();
      } finally { await first.close(); }
      const reconcile = vi.fn(() => "unknown" as const);
      const second = await open({ durableIntake: { ...intake, reconcile } }, tmp.dbPath);
      try {
        await waitUntil(async () => !!(await second.inbox.lookup(request)).taskId);
        expect(assess).toHaveBeenCalledOnce();
        expect(reconcile).not.toHaveBeenCalled();
        expect(second.plan).toHaveBeenCalledOnce();
      } finally { await second.close(); }
    } finally { tmp.cleanup(); }
  });

  it("does not assess a known event again after a lost submission receipt", async () => {
    const tmp = createTempDbPath();
    const assess = vi.fn(() => accept);
    const options = { assessor: { name: "selector", assess } };
    try {
      const first = await open({ ...options, plan() { throw new Error("offline"); } }, tmp.dbPath);
      try {
        expect((await first.receive(request)).stage).toBe("uncertain");
        expect(first.store.listPendingEvents()).toHaveLength(1);
      } finally { await first.close(); }
      const denied = await open({ ...options, durableIntake: { ...intake, isMember: () => false } }, tmp.dbPath);
      try {
        expect((await denied.inbox.lookup(request)).taskId).toBeUndefined();
        expect(denied.plan).not.toHaveBeenCalled();
      } finally { await denied.close(); }
      const second = await open(options, tmp.dbPath);
      try {
        const proof = await second.inbox.lookup(request);
        expect(proof.taskId).toBeTruthy();
        expect(await second.receive(request)).toMatchObject({ disposition: "duplicate", taskId: proof.taskId });
        expect(second.plan).toHaveBeenCalledOnce();
        expect(assess).toHaveBeenCalledOnce();
      } finally { await second.close(); }
    } finally { tmp.cleanup(); }
  });

  it("checks for an older route before assessing an ID with no inbox entry", async () => {
    const tmp = createTempDbPath();
    try {
      const first = await open({ durableIntake: undefined }, tmp.dbPath);
      try { expect((await first.receive(request)).taskId).toBeTruthy(); }
      finally { await first.close(); }
      const assess = vi.fn(() => accept);
      const second = await open({ assessor: { name: "selector", assess } }, tmp.dbPath);
      try {
        expect((await second.receive(request)).taskId).toBeUndefined();
        expect((await second.receive({ ...request, text: "changed" })).taskId).toBeUndefined();
        expect(assess).not.toHaveBeenCalled();
        expect(second.store.listTasks()).toHaveLength(1);
      } finally { await second.close(); }
    } finally { tmp.cleanup(); }
  });

  it("retains a negative decision without repeating it", async () => {
    const assess = vi.fn(() => ({ decision: "ignore" as const, reason: "No action" }));
    const h = await open({ assessor: { name: "selector", assess } });
    try {
      const original = await h.receive(request);
      expect(original.disposition).toBe("withheld");
      expect(await h.receive(request)).toEqual(original);
      expect(assess).toHaveBeenCalledOnce();
      expect(h.plan).not.toHaveBeenCalled();
    } finally { await h.close(); }
  });
});
