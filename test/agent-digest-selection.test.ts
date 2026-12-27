import { isDeepStrictEqual } from "node:util";
import { expect, it, onTestFinished, vi } from "vitest";
import { HttpWsServer, PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import { defineSuperAgentHost, defineSuperAgentWorker, selectDigestItem, type AgentDigest, type AgentInbox,
  type AgentJob, type AgentPlanningInput, type AgentReceive, type AgentSuccessor } from "../src/sdk/index.js";
import { createTempDbPath, waitUntil } from "./helpers.js";

const principal = { actorId: "reader", verified: true }, conversationRef = "desk";
const scope = "exports", title = "Module exports";
const followUp = "Only give me the total for that whole module now";
const publicNames = Array.from({ length: 19 }, (_, i) => "entry" + i);
const modules = [
  { name: "ledger", request: "  List ledger exports excluding internal_  ", edit: "Also exclude legacy_",
    declarations: ["open", "internal_scan", "save", "legacy_copy", "close"], list: "open, save, close", total: "3" },
  { name: "index", request: "List index exports", edit: " Exclude draft_ ",
    declarations: ["draft_rebuild", ...publicNames], list: publicNames.join(", "), total: "19" },
].map(m => ({ ...m, history: [
  { inputVersion: 1, kind: "request", input: m.request }, { inputVersion: 2, kind: "correction", input: m.edit },
] }));

it("selects identical titles by confirmed digest and item, retaining only the selected module's corrections", async () => {
  const tmp = createTempDbPath(), digests: AgentDigest[] = [];
  let close: (() => Promise<void>) | undefined, ms = Date.parse("2026-01-01T00:00:00Z");
  onTestFinished(async () => { await close?.(); tmp.cleanup(); });
  const fields = (id: string) => ({ id, principal, conversationRef, occurredAt: new Date(ms += 10).toISOString() });
  const propose = vi.fn(() => ({ kind: "delegate" as const, scope, summary: title }));
  const approve = vi.fn<AgentSuccessor["approve"]>(action => action.text === followUp && action.scope === scope &&
    modules.some(m => isDeepStrictEqual(action.previous, [{ inputVersion: 2, history: m.history }])));
  const planner = vi.fn((_input: AgentPlanningInput) => ({ goal: title, steps: ["Filter declarations"] }));
  const execute = vi.fn((job: AgentJob) => {
    const words = job.previous?.[0].history ?? job.history;
    const declarations = modules.find(m => words[0].input.includes(m.name))!.declarations;
    const excluded = words.flatMap(row => row.input.match(/[a-z]+_/g) ?? []);
    const names = declarations.filter(name => !excluded.some(prefix => name.startsWith(prefix)));
    return job.previous ? String(names.length) : names.join(", ");
  });
  // The host checks exact admitted inputs and an independent expected answer,
  // without calling the Worker's filter or counting its earlier report.
  const verify = vi.fn((job: AgentJob, text: string) => modules.some(m =>
    job.previous ? isDeepStrictEqual(job.previous, [{ inputVersion: 2, history: m.history }]) &&
      job.request === followUp && text === m.total : isDeepStrictEqual(job.history, m.history) && text === m.list));
  const direct = vi.fn(() => "sent" as const);
  async function boot() {
    await close?.();
    let receive!: AgentReceive, inbox!: AgentInbox;
    const host = defineSuperAgentHost({
      name: "modules", ownership: "router", memory: {}, execution: { revision: "v1" }, successor: { approve },
      source: { kind: "library", instanceId: "shop", principalId: principal.actorId, selfActorId: "bot",
        revision: "s1", start(fn, access) { receive = fn; inbox = access!; } },
      durableIntake: { ttlMs: 60_000, isMember: () => true },
      readPolicy: () => ({ revision: "p1", sourceEnabled: true, principalAuthorized: true, allowedScopes: [scope] }),
      conversation: { name: "desk", questions: {}, replies: {}, propose, authorize: () => true, deliver: direct },
      attention: { windowMs: 1000, maxChars: 450, decide: () => "interrupt",
        deliver(digest) { digests.push(digest); return "sent"; } },
      verify, authorize: () => true, deliver: direct,
    });
    const store = new SqliteStore(tmp.dbPath), plugins = new PluginRegistry();
    await plugins.use(host.plugin);
    const workerId = "reader", authToken = "fixture";
    const router = new RouterService({ store, plugins, allowedWorkers: [workerId], returnChannels: host.channels,
      now: () => new Date(ms) });
    const server = new HttpWsServer({ router, host: "127.0.0.1", port: 0, authToken });
    const { url } = await server.start();
    const worker = defineSuperAgentWorker({ name: "modules", scope, revision: "v1", memory: {}, planner, execute })(
      { workerId, routerUrl: url, authToken, autoReconnect: false });
    close = async () => { await worker.stop(); await server.stop(); store.close(); };
    const flush = async (ids: string[]) => {
      await waitUntil(() => ids.every(id => store.getTask(id)?.status === "COMPLETED"));
      ms += 1000;
      await router.flushPendingNotifications();
      await waitUntil(() => !store.returns!.pending().length);
    };
    const report = (taskId: string) => inbox.report({ taskId, principal, conversationRef });
    const sealed = (id: string) => ({ task: store.getTask(id), attempts: store.listAttemptsByTask(id),
      artifacts: store.listArtifactsByTask(id), notices: store.listNotificationsByTask(id),
      receipt: store.returns!.digests!.report(id) });
    return { worker, receive, inbox, flush, report, sealed, store };
  }

  let s = await boot();
  const roots: string[] = [];
  for (const m of modules) {
    const { taskId } = await s.receive({ ...fields(m.name), kind: "request", text: m.request });
    expect(taskId).toBeTruthy();
    expect(await s.receive({ ...fields("edit-" + m.name), kind: "correction", replyTo: m.name, text: m.edit }))
      .toMatchObject({ disposition: "accepted_follow_up", taskId });
    roots.push(taskId!);
  }
  await s.worker.connect();
  await s.flush(roots);
  expect(digests).toHaveLength(1);
  const [digest] = digests;
  expect(digest.items).toHaveLength(2);
  const originals = roots.map(s.sealed);
  expect(execute.mock.calls.map(([job]) => job.goal)).toEqual([title, title]);
  const buttons = digest.items.map(item => {
    const button = selectDigestItem(digest, item);
    expect(button).toEqual({ inReplyTo: digest.deliveryId, item: item.deliveryId });
    return structuredClone(button);
  });
  for (const [i, m] of modules.entries()) {
    const report = await s.report(roots[i]);
    expect(report).toMatchObject({ conclusion: m.list, inputVersion: 2, state: "sent", digestId: digest.deliveryId });
    const selected = buttons.find(button => button.item === report!.deliveryId)!;
    const action = { ...fields("total-" + m.name), kind: "revise" as const, ...selected, text: followUp };
    const accepted = await s.receive(action);
    expect(accepted, accepted.reason).toMatchObject({ disposition: "accepted", stage: "routed" });
    const id = accepted.taskId!;
    expect(roots).not.toContain(id);
    await s.flush([id]);
    expect(digests[i + 1].items).toMatchObject([{ taskId: id, inputVersion: 1 }]);
    expect(await s.report(id)).toMatchObject({ conclusion: m.total, state: "sent", digestId: digests[i + 1].deliveryId });
    const previous = [{ inputVersion: 2, history: m.history }];
    expect(approve.mock.calls[i]).toEqual([{ text: followUp, scope, previous }]);
    for (const calls of [planner.mock.calls, execute.mock.calls, verify.mock.calls]) {
      const job = calls.find(([job]) => job.taskId === id)![0];
      expect(job.previous).toEqual(previous);
      expect(job.history).toEqual([{ inputVersion: 1, kind: "request", input: followUp }]);
      expect(job).toMatchObject({ scope, request: followUp, input: followUp, inputVersion: 1 });
      const visible = JSON.stringify(job);
      for (const hidden of [digest.deliveryId, ...roots, ...buttons.map(b => b.item),
        modules[1 - i].request, modules[1 - i].edit, ...modules.map(m => m.list)]) {
        expect(visible).not.toContain(hidden);
      }
    }
    expect(verify).toHaveBeenCalledWith(expect.objectContaining({ taskId: id }), m.total, expect.anything());
    if (!i) { s = await boot(); await s.worker.connect(); }
    for (const replay of [await s.inbox.lookup(action), await s.receive(action)]) {
      expect(replay).toMatchObject({ disposition: "duplicate", taskId: id });
    }
    await s.flush([id]);
    expect(roots.map(s.sealed)).toEqual(originals);
    expect(s.store.listTasks()).toHaveLength(3 + i);
    expect(approve).toHaveBeenCalledTimes(1 + i);
    expect(propose).toHaveBeenCalledTimes(2);
    for (const fn of [planner, execute, verify]) expect(fn).toHaveBeenCalledTimes(3 + i);
    expect(digests).toHaveLength(2 + i);
    expect(direct).not.toHaveBeenCalled();
  }
});
