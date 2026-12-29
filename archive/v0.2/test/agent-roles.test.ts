import { expect, it, onTestFinished, vi } from "vitest";
import { HttpWsServer, PluginRegistry, RouterService, SqliteStore } from "../src/core/index.js";
import { defineSuperAgentHost, defineSuperAgentWorker, openAgentAllowance, type AgentAllowanceOptions,
  type AgentMessage, type AgentReceive, type AgentRoleCall } from "../src/sdk/index.js";
import { createTempDbPath, waitUntil } from "./helpers.js";

function profile() {
  const tmp = createTempDbPath();
  const lookup = vi.fn(({ operationId }: AgentRoleCall) => ({ operationId, status: "verified" as const,
    costUnit: "UNIT", final: true, actualAmount: 1, providerReceiptId: operationId, meteredAt: new Date().toISOString() }));
  const spec: AgentAllowanceOptions = {
    database: tmp.dbPath, authorizationId: "hours", agent: "catalog", scope: "books",
    capAmount: 1, costUnit: "UNIT", expiresAt: new Date(Date.now() + 60_000).toISOString(),
    profiles: { assessment: "local", planner: { provider: "planner", revision: "1" }, reader: "local", verifier: "local" },
    authorize: () => true, meter: { id: "prices", revision: "m1", lookup,
      quote: () => ({ costUnit: "UNIT", maxAmount: 1 }) },
  };
  const host = openAgentAllowance({ ...spec, principalId: "private-reader" });
  const worker = openAgentAllowance(spec);
  onTestFinished(() => { worker.close(); host.close(); tmp.cleanup(); });
  return { spec, host, worker, lookup };
}

it("keeps the private channel out of callbacks, including local answers after exhaustion", async () => {
  const { host, worker, lookup } = profile();
  const tmp = createTempDbPath(), store = new SqliteStore(tmp.dbPath), plugins = new PluginRegistry();
  const replies: string[] = [], calls: string[] = [];
  function check(role: string, receiver: unknown, args: IArguments) {
    expect(receiver).toBeUndefined();
    expect(JSON.stringify(args)).not.toMatch(/private-room|private-reader|conversationRef|principalId|allowance/);
    calls.push(role);
  }
  let receive!: AgentReceive;
  const registration = defineSuperAgentHost({
    name: "catalog", execution: { revision: "1" }, ownership: "router", memory: {}, allowance: host,
    source: { kind: "room", instanceId: "test", revision: "1", principalId: "private-reader", selfActorId: "bot",
      start(fn) { receive = fn; } },
    durableIntake: { ttlMs: 60_000, isMember: () => true },
    readPolicy: () => ({ revision: "1", sourceEnabled: true, principalAuthorized: true, allowedScopes: ["books", "other"] }),
    conversation: { name: "desk", replies: { hello: "Welcome" }, questions: {},
      propose(view, _signal, id) {
        check("assessment", this, arguments);
        expect(id).toBeUndefined();
        expect(view.permittedScopes).toEqual(["books"]);
        return view.text === "Hello" ? { kind: "reply", key: "hello" } :
          { kind: "delegate", scope: "books", summary: view.text };
      },
      authorize: () => true, deliver(reply) { replies.push(reply.text); return "sent"; } },
    verify(_job, text, _signal, id) {
      check("verify", this, arguments);
      return !id && text === "2 books";
    },
    authorize: () => true, deliver(reply) { replies.push(reply.kind === "result_ready" ? reply.conclusion : reply.kind); return "sent"; },
  });
  await plugins.use(registration.plugin);
  const workerId = "local", authToken = "fixture";
  const router = new RouterService({ store, plugins, allowedWorkers: [workerId], returnChannels: registration.channels });
  const server = new HttpWsServer({ router, host: "127.0.0.1", port: 0, authToken });
  const { url } = await server.start();
  const client = defineSuperAgentWorker({
    name: "catalog", scope: "books", revision: "1", memory: {}, allowance: worker,
    planner(job, { operationId }) {
      check("planner", this, arguments);
      expect(operationId).toBe(host.reservations()[0].operationId);
      expect(host.summary().outstandingAmount).toBe(1);
      return { goal: job.input, steps: ["Count"] };
    },
    execute() { check("execute", this, arguments); return "2 books"; },
  })({ workerId, authToken, routerUrl: url, autoReconnect: false });
  onTestFinished(async () => { await client.stop(); await server.stop(); store.close(); tmp.cleanup(); });
  await client.connect();
  const request = (id: string): AgentMessage => ({
    id, principal: { actorId: "private-reader", verified: true }, conversationRef: "private-room",
    kind: "request", text: id, occurredAt: new Date().toISOString(),
  });
  await receive(request("Count"));
  await waitUntil(() => replies.length === 1);
  expect(host.summary().availableAmount).toBe(0);
  const hello = request("Hello");
  await receive(hello);
  await receive(hello);
  expect(replies).toEqual(["2 books", "Welcome"]);
  expect(calls).toEqual(["assessment", "planner", "execute", "verify", "assessment"]);
  expect(lookup).toHaveBeenCalledTimes(1);
});

it("pins the ledger instance and refuses to substitute a custom executor for metered decisions", () => {
  const a = profile(), b = profile();
  const options = { name: "catalog", revision: "1", scope: "books", memory: {},
    planner: () => ({ goal: "Count", steps: ["Read"] }), execute: () => "2 books" };
  const label = (allowance?: typeof a.worker) => defineSuperAgentWorker({ ...options, allowance })({
    workerId: "local", routerUrl: "http://127.0.0.1", authToken: "fixture",
  })["adapter"].capabilities.resources;
  expect(label(a.worker)).not.toEqual(label());
  expect(label(a.worker)).not.toEqual(label(b.worker));
  const paid = openAgentAllowance({ ...a.spec, principalId: "private-reader", authorizationId: "new",
    profiles: { ...a.spec.profiles, reader: { provider: "reader", revision: "1" } } });
  try {
    expect(() => defineSuperAgentWorker({ ...options, allowance: paid })).toThrow(/defineAgentReader/);
  } finally { paid.close(); }
});
