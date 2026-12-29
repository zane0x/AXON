import { expect, it, onTestFinished, vi } from "vitest";
import { HttpWsServer, PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import { defineAgentReader, defineAgentReaderProgress, defineAgentReadTool, defineSuperAgentHost, defineSuperAgentWorker,
  type AgentInbox, type AgentJob, type AgentReceive, type ReturnReply } from "../src/sdk/index.js";
import type { WorkerClientTransportHooks } from "../src/worker-sdk/index.js";
import { createTempDbPath, waitUntil } from "./helpers.js";

const origin = { principal: { actorId: "reader", verified: true }, conversationRef: "desk" };
const signal = { ...origin, id: "root", ownerId: "first", instanceId: "second" };
const edit = { ...origin, id: "edit", kind: "correction" as const, replyTo: "root", text: "Omit stall four" };
const incompatible = ["third proposal", "data", "executor", "tool description", "reader revision", "read limit",
  "proposal limit", "host evidence", "worker evidence", "pending arguments", "no reads left"] as const;
const stops = ["live edit", "late edit", "edit without withdrawal", "withdrawn", "membership"] as const;
const boundaries = ["last fact", "last proposal", "finish decision", "sealed report"] as const;
type Scenario = typeof incompatible[number] | typeof stops[number] | typeof boundaries[number] |
  "late denial" | "late membership" | "one read left" | "resume" | "memory" | "changed report";

async function interrupted(scenario: Scenario) {
  const final = boundaries.some(b => b === scenario);
  const memory = scenario === "memory" ? {} : undefined;
  const tmp = createTempDbPath(), workerId = "stalls", authToken = "fixture";
  const reads: number[] = [], turns: number[][] = [], replies: ReturnReply[] = [];
  const planner = vi.fn(() => ({ goal: "Shortages", steps: ["Check each stall"] }));
  const verify = vi.fn((job: AgentJob, text: string) => job.inputVersion === 1 && text === "10");
  const render = vi.fn((_job: AgentJob, text: string) => text);
  let close: (() => Promise<void>) | undefined;
  onTestFinished(async () => { await close?.(); tmp.cleanup(); });

  async function boot(instanceId: string) {
    await close?.();
    const first = instanceId === signal.ownerId;
    let receive!: AgentReceive, inbox!: AgentInbox, proof = !first && scenario === "last fact", member = true, allowed = true;
    let drop: string | undefined;
    let interrupt: (() => void) | undefined, response: string | undefined, rejected = false;
    const hold = () => new Promise<never>((_, reject) => { interrupt = () => reject(Error("Interrupted")); });
    // Keep the host and replacement policies independent, including the
    // decisions over already accepted facts and the pending read arguments.
    const domain = (worker: boolean) => {
      const changed = worker && !first;
      const reduced = scenario === "one read left" || (!changed && scenario === "read limit");
      return {
        repeatableLocal: true as const, revision: changed && scenario === "reader revision" ? "r2" : "r1",
        maxReads: scenario === "no reads left" ? 3 : reduced ? 4 : 5,
        maxModelTurns: changed && scenario === "proposal limit" ? 6 : 5,
        authorize: (job: AgentJob) => allowed && job.scope === "fair" && job.goal === "Shortages",
        dataVersion: () => changed && scenario === "data" ? "v2" : "v1",
        tools: [defineAgentReadTool({
          name: "stall", description: changed && scenario === "tool description" ? "Get prices" : "Get shortages",
          parseArgs(raw) {
            if (!raw || typeof raw !== "object" || !("n" in raw) || typeof raw.n !== "number") throw Error();
            return { n: raw.n };
          },
          parseResult(raw) { if (typeof raw !== "number") throw Error(); return raw; },
          allow: (_, { n }, prior) => n === prior.length + 1 && n <= 4 &&
            !(changed && scenario === "pending arguments" && n === 3),
          read(_, { n }) {
            reads.push(n);
            return first && !final && n === 3 ? hold() : n;
          },
          accept: (_, { n }, value) => value === n && !(n === 2 && (changed && scenario === "worker evidence" ||
            !worker && proof && scenario === "host evidence")),
        })],
      };
    };
    const host = defineSuperAgentHost({
      name: "inventory", ownership: "router", execution: { revision: "v1", continuation: "r1" }, memory,
      progress: { ...defineAgentReaderProgress(domain(false)), recheck: true, isFenced: id => proof && id === signal.ownerId },
      source: { kind: "desk", instanceId: "fair", principalId: "reader", selfActorId: "bot", revision: "s1",
        start(fn, access) { receive = fn; inbox = access!; } },
      durableIntake: { ttlMs: 600_000, isMember: () => member },
      readPolicy: () => ({ revision: "p1", sourceEnabled: true, principalAuthorized: true, allowedScopes: ["fair"] }),
      conversation: { name: "desk", replies: {}, questions: {}, authorize: () => true, deliver: () => "sent",
        propose: () => ({ kind: "delegate", scope: "fair", summary: "Total" }) },
      ...(scenario !== "edit without withdrawal" && { withdrawal: { classifyReply: () => "confirm" as const } }),
      verify, authorize: () => true, deliver(reply) { replies.push(reply); return "sent"; },
    });
    const store = new SqliteStore(tmp.dbPath), plugins = new PluginRegistry();
    await plugins.use(host.plugin);
    const router = new RouterService({ store, plugins, allowedWorkers: [workerId], returnChannels: host.channels });
    const server = new HttpWsServer({ router, host: "127.0.0.1", port: 0, authToken });
    const { url } = await server.start();
    const local = domain(true);
    // Change a live grant after Worker preparation, before the Router's CAS.
    const hooks: WorkerClientTransportHooks = {
      onBeforeSend(msg) {
        if (scenario === "changed report" && msg.type === "attempt.result") response = msg.messageId;
        if (first && final && msg.type === "attempt.status" && msg.agentProgress) {
          const { facts, next, report } = JSON.parse(msg.agentProgress.json);
          if (facts.length === 4 && ((scenario === "last fact" && next === "ready") ||
              (scenario === "finish decision" && next.kind === "finish" && !report) ||
              (scenario === "sealed report" && report))) drop = msg.messageId;
        }
        if (msg.type !== "attempt.query_response" || !proof) return;
        response = msg.messageId;
        if (!msg.agentResume) return;
        if (scenario === "late membership") member = false;
        if (scenario === "late denial") allowed = false;
      },
      onBeforeReceive(msg) {
        // Interrupt after the real SQLite commit and before the callback sees its ACK.
        if (msg.type === "message.ack" && msg.targetMessageId === drop && msg.stage === "processed") {
          interrupt = () => {};
          return false;
        }
        if (msg.type === "message.ack" && msg.targetMessageId === response) rejected = msg.stage === "rejected";
      },
    };
    const connection = { routerUrl: url, workerId, authToken, autoReconnect: false, hooks };
    const reader = defineAgentReader({ ...local,
      propose({ facts, budget }) {
        turns.push([budget.modelTurnsUsed, budget.readsUsed]);
        if (first && scenario === "third proposal" && facts.length === 2) return hold();
        if (first && scenario === "last proposal" && facts.length === 4) return hold();
        if (facts.length < 4) return { kind: "read", tool: "stall", args: { n: facts.length + 1 } };
        return { kind: "finish", evidence: facts.map(f => f.ref), conclusion: "10" };
      },
      render,
    });
    const worker = defineSuperAgentWorker({
      name: "inventory", scope: "fair", revision: !first && scenario === "executor" ? "v2" : "v1", planner, memory,
      progress: { ...defineAgentReaderProgress(local), instanceId },
      ...reader,
      async execute(job, control) {
        const text = await reader.execute(job, control);
        return scenario === "changed report" ? "12" : text;
      },
    })(connection);
    close = async () => { await worker.stop(); interrupt?.(); await server.stop(); store.close(); close = undefined; };
    await worker.connect();
    return { store, receive, held: () => !!interrupt, rejected: () => rejected,
      wake() { proof = true; return inbox.recheckProgress!(signal); },
      revoke() { member = false; } };
  }

  const first = await boot(signal.ownerId);
  const { taskId } = await first.receive({ ...origin, id: signal.id, occurredAt: new Date().toISOString(),
    kind: "request", text: "Total all four stalls" });
  expect(taskId).toBeDefined();
  const id = taskId!;
  await waitUntil(first.held);
  const attemptId = first.store.getTask(id)!.activeAttemptId!;
  expect(first.store.getAttempt(attemptId)?.lastCheckpointId).toMatch(/^agent-progress:/);
  if (scenario === "live edit") {
    expect(await first.receive({ ...edit, occurredAt: new Date().toISOString() })).toMatchObject({ reason: "immutable_reader_stopped" });
  }

  const next = await boot(signal.instanceId);
  const attempt = () => next.store.getAttempt(attemptId)!;
  if (scenario !== "live edit" && scenario !== "last fact") await waitUntil(() => attempt().status === "UNKNOWN");
  const expectedReads = final ? [1, 2, 3, 4] : scenario === "third proposal" ? [1, 2] : [1, 2, 3];
  expect(reads).toEqual(expectedReads);
  const expectedTurns = turns.length;
  if (!final) expect(turns).toEqual([[0, 0], [1, 1], [2, 2]]);
  const unchanged = () => {
    expect(next.store.returns!.inbox!.scans!.get(attemptId)?.ownerId).toBe(signal.ownerId);
    expect(next.store.listAttemptsByTask(id)).toHaveLength(1);
    expect(planner).toHaveBeenCalledOnce();
    expect(turns).toHaveLength(expectedTurns);
    expect(reads).toEqual(expectedReads);
    expect(verify).not.toHaveBeenCalled();
    expect(replies).toEqual([]);
  };
  return { ...next, replies, turns, reads, verify, render, planner, attempt, unchanged };
}

it.each(boundaries)("respects the final boundary at %s", async scenario => {
  const h = await interrupted(scenario);
  if (scenario === "last proposal" || scenario === "sealed report") {
    expect(h.wake()).toBe(false);
    h.unchanged();
  } else {
    if (scenario === "finish decision") expect(h.wake()).toBe(true);
    await waitUntil(() => h.replies.length === 1);
    expect(h.verify).toHaveBeenCalledOnce();
    expect(h.replies[0]).toMatchObject({ attemptId: h.attempt().attemptId, conclusion: "10" });
  }
  expect(h.render).toHaveBeenCalledTimes(scenario === "last proposal" ? 0 : 1);
  expect(h.planner).toHaveBeenCalledOnce();
  expect(h.turns).toEqual([[0, 0], [1, 1], [2, 2], [3, 3], [4, 4]]);
  expect(h.reads).toEqual([1, 2, 3, 4]);
});

it.each(incompatible)("rejects takeover after %s", async scenario => {
  const h = await interrupted(scenario);
  const sent = h.wake();
  if (scenario === "third proposal" || scenario === "no reads left" || scenario === "host evidence") expect(sent).toBe(false);
  if (sent) await waitUntil(h.rejected);
  expect(h.attempt().status).toBe("UNKNOWN");
  h.unchanged();
});

it.each(["late denial", "late membership"] as const)("checks a prepared reader again on %s", async scenario => {
  const h = await interrupted(scenario);
  expect(h.wake()).toBe(true);
  await waitUntil(h.rejected);
  h.unchanged();
});

it.each(stops)("keeps old answers stopped on %s", async scenario => {
  const h = await interrupted(scenario);
  if (scenario === "withdrawn") {
    expect(await h.receive({ ...origin, id: "stop", kind: "withdraw", replyTo: "root", occurredAt: new Date().toISOString() }))
      .toMatchObject({ reason: "withdrawn" });
  }
  if (scenario === "late edit" || scenario === "edit without withdrawal") {
    const correction = { ...edit, occurredAt: new Date().toISOString() };
    expect(await h.receive(correction)).toMatchObject({ disposition: "accepted", reason: "immutable_reader_stopped" });
    expect(await h.receive(correction)).toMatchObject({ disposition: "duplicate", reason: "immutable_reader_stopped" });
    expect((await h.receive({ ...correction, text: "Actually, include it" })).disposition).toBe("withheld");
  }
  if (scenario === "membership") h.revoke();
  expect(h.wake()).toBe(false);
  h.unchanged();
});

it("rejects a changed sealed report before verification", async () => {
  const h = await interrupted("changed report");
  expect(h.wake()).toBe(true);
  await waitUntil(h.rejected);
  expect(h.render).toHaveBeenCalledOnce();
  expect(h.verify).not.toHaveBeenCalled();
  expect(h.replies).toEqual([]);
});

it.each(["resume", "memory", "one read left"] as const)("counts physical reads across replacement on %s", async scenario => {
  const h = await interrupted(scenario);
  if (scenario === "resume") {
    for (const change of [{ conversationRef: "elsewhere" }, { principal: { actorId: "reader", verified: false } }]) {
      const result = await h.receive({ ...edit, ...change, occurredAt: new Date().toISOString() });
      expect(["withheld", "denied"]).toContain(result.disposition);
    }
  }
  expect(h.wake()).toBe(true);
  expect(h.wake()).toBe(false);
  if (scenario === "one read left") {
    await waitUntil(() => h.attempt().status === "FAILED");
    expect(h.attempt().error).toContain("limit");
    expect(h.turns).toEqual([[0, 0], [1, 1], [2, 2], [3, 4]]);
    expect(h.reads).toEqual([1, 2, 3, 3]);
    expect(h.verify).not.toHaveBeenCalled();
    expect(h.replies).toEqual([]);
  } else {
    await waitUntil(() => h.replies.length === 1);
    expect(h.turns).toEqual([[0, 0], [1, 1], [2, 2], [3, 4], [4, 5]]);
    expect(h.reads).toEqual([1, 2, 3, 3, 4]);
    expect(h.planner).toHaveBeenCalledOnce();
    expect(h.verify).toHaveBeenCalledOnce();
    expect(h.replies).toMatchObject([{ kind: "result_ready", attemptId: h.attempt().attemptId, conclusion: "10" }]);
  }
});
