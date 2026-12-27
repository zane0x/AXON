import { expect, it, vi } from "vitest";
import { HttpWsServer, PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import { defineAgentReader, defineAgentReadTool, defineSuperAgentHost, defineSuperAgentWorker,
  type AgentInbox, type AgentReceive } from "../src/sdk/index.js";
import { waitUntil } from "./helpers.js";

it.each(["provider", "tool"] as const)("withdraws during a slow %s without attesting an early stop", async phase => {
  let receive!: AgentReceive, inbox!: AgentInbox, started = false;
  let release!: () => void;
  const held = new Promise<void>(resolve => { release = resolve; });
  const verify = vi.fn(() => true);
  const host = defineSuperAgentHost({
    name: "notes", ownership: "router", memory: {}, execution: { revision: "v1", continuation: "notes1" },
    source: { kind: "desk", instanceId: "notes", principalId: "reader", selfActorId: "bot", revision: "s1",
      start(fn, access) { receive = fn; inbox = access!; } },
    durableIntake: { ttlMs: 600_000, isMember: () => true },
    readPolicy: () => ({ revision: "p1", sourceEnabled: true, principalAuthorized: true, allowedScopes: ["public"] }),
    conversation: { name: "library", replies: {}, questions: {}, authorize: () => true, deliver: () => "sent",
      propose: () => ({ kind: "delegate", scope: "public", summary: "Read titles" }) },
    withdrawal: { classifyReply: () => "confirm" },
    plan: () => ({ goal: "Read titles", steps: ["List titles"] }), verify,
    authorize: () => true, deliver: () => "sent",
  });
  const plugins = new PluginRegistry(), store = new SqliteStore(":memory:");
  await plugins.use(host.plugin);
  const workerId = "notes", authToken = "fixture";
  let ms = Date.now();
  const router = new RouterService({ store, plugins, allowedWorkers: [workerId],
    returnChannels: host.channels, now: () => new Date(ms) });
  const server = new HttpWsServer({ router, host: "127.0.0.1", port: 0, authToken });
  const { url } = await server.start();
  const read = vi.fn(async () => { started = true; await held; return "Sky"; });
  const propose = vi.fn(async () => {
    if (phase === "provider") { started = true; await held; }
    return { kind: "read", tool: "titles", args: {} };
  });
  const worker = defineSuperAgentWorker({
    name: "notes", scope: "public", revision: "v1", memory: {},
    ...defineAgentReader({ revision: "notes1", dataVersion: () => "d1", authorize: job => job.scope === "public",
      propose, render: (_, text) => text, tools: [defineAgentReadTool({
        name: "titles", description: "Public titles", parseArgs: () => ({}), parseResult: () => "Sky",
        allow: () => true, read, accept: () => true,
      })] }),
  })({ workerId, routerUrl: url, authToken, autoReconnect: false });
  try {
    await worker.connect();
    const source = { conversationRef: "desk", occurredAt: new Date(ms).toISOString(),
      principal: { actorId: "reader", verified: true } };
    const id = (await receive({ ...source, kind: "request", id: "job", text: "List titles" })).taskId!;
    await waitUntil(() => started);
    const stop = { ...source, kind: "withdraw" as const, id: "stop", replyTo: "job" };
    expect((await receive(stop)).withdrawal).toBe("pending");
    const messages = () => store.listMessagesByTask(id);
    await waitUntil(() => messages().some(m => m.msgType === "attempt.cancel_ack"));
    expect((await inbox.lookup(stop)).withdrawal).toBe("pending");
    release();
    await new Promise(resolve => setImmediate(resolve));
    ms += 6000;
    await router.tickSupervisor();
    await waitUntil(async () => (await inbox.lookup(stop)).withdrawal === "stopped");
    expect(propose).toHaveBeenCalledOnce();
    expect(read).toHaveBeenCalledTimes(phase === "tool" ? 1 : 0);
    expect(verify).not.toHaveBeenCalled();
    expect(messages().some(m => m.msgType === "attempt.result" ||
      (m.msgType === "attempt.status" && JSON.parse(m.payloadJson).kind === "progress"))).toBe(false);
  } finally {
    release();
    await worker.stop();
    await server.stop();
    store.close();
  }
});
