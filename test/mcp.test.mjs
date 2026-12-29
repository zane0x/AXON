import test from "node:test";
import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, rmSync } from "node:fs";
import { z } from "zod";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { Store, Harness } from "axon";

const runtime = { id: "test", capabilities: { mcp: true, resume: true, sandboxReadOnly: true } };
const signal = new AbortController().signal;
const original = "  Original! 不要改写  \n第二行 😀  ";
function fixture(t) {
  mkdirSync(".axon", { recursive: true });
  const dir = mkdtempSync(".axon/mcp-");
  const store = new Store(dir);
  store.enqueue("user", { threadId: "A", text: original, dedupKey: "1" }, "L2_INTERRUPT");
  const batch = [store.next("A")];
  t.after(() => {
    if (store.db.open) store.close();
    rmSync(dir, { recursive: true });
  });
  return { store, batch, dir };
}

async function connect({ mcp }, fn) {
  const client = new Client({ name: "axon-test", version: "1" });
  const transport = new StreamableHTTPClientTransport(new URL(mcp.url), {
    requestInit: { headers: { Authorization: "Bearer " + mcp.token } },
  });
  await client.connect(transport);
  try {
    const { tools } = await client.listTools();
    assert.equal(mcp.discovered, true);
    return await fn(tools.map(t => t.name), (name, args = {}) =>
      client.callTool({ name, arguments: args }));
  } finally {
    await client.close();
  }
}

const read = {
  name: "sample", access: "read", description: "Sample read",
  parameters: z.strictObject({}), async execute() { return { count: 42 }; },
};
test("real MCP transport isolates manager, worker, verifier and passes original and evidence", async t => {
  const { store, batch } = fixture(t);
  const seen = [];
  const forbidden = { ...read, name: "drop", access: "forbidden", execute: assert.fail };
  const harness = new Harness(store, {
    ...runtime,
    async runTurn(turn) {
      seen.push(turn.role);
      const denied = await fetch(turn.mcp.url, { method: "POST" });
      assert.equal(denied.status, 403);
      return connect(turn, async (tools, call) => {
        assert.ok(!tools.includes("drop"));
        assert.ok(!tools.includes("approve"));
        assert.equal((await call("drop")).isError, true);
        assert.equal(tools.includes("delegate"), turn.role === "manager");
        assert.equal(tools.includes("remember"), turn.role !== "verifier");
        if (turn.role === "manager") {
          const res = await call("delegate", { task: "count" });
          assert.ok(!res.isError, JSON.stringify(res));
          const data = JSON.parse(res.content[0].text);
          assert.equal(data.verification, "verified");
          assert.equal(data.evidence[0].result.count, 42);
          return { text: "natural reply" };
        }
        if (turn.role === "worker") {
          assert.ok(turn.prompt.endsWith(original));
          assert.ok(!(await call("sample")).isError);
          return { text: "forty-two" };
        }
        assert.equal((await call("remember", { markdown: "bad" })).isError, true);
        assert.match(turn.prompt, /forty-two/);
        return { text: "verified" };
      });
    },
  }, [read, forbidden], assert.fail);
  assert.equal((await harness.handle(batch, signal)).text, "natural reply");
  assert.deepEqual(seen, ["manager", "worker", "verifier"]);
});

test("verified work requires a real read before spending verifier tokens", async t => {
  const { store, batch } = fixture(t);
  const harness = new Harness(store, {
    ...runtime, async runTurn(turn) {
      assert.notEqual(turn.role, "verifier");
      if (turn.role === "worker") return { text: "uncorroborated" };
      return connect(turn, async (_, call) => {
        const result = await call("delegate", { task: "investigate" });
        assert.equal(JSON.parse(result.content[0].text).verification, "skipped");
        return { text: "inconclusive" };
      });
    },
  }, [], assert.fail);
  await harness.handle(batch, signal);
});

test("MCP proposes only, deduplicates, validates and persists. Only human decisions can write", async t => {
  const { store, batch, dir } = fixture(t);
  const shown = [];
  const harness = new Harness(store, {
    ...runtime, runTurn: turn => connect(turn, async (_, call) => {
      assert.ok((await call("remember", { markdown: 1 })).isError);
      for (const markdown of ["short replies", "short replies", "erase"]) {
        const result = await call("remember", { markdown });
        assert.equal(JSON.parse(result.content[0].text).state, "pending");
      }
      return { text: "waiting" };
    }),
  }, [], gate => shown.push(gate));
  await harness.handle(batch, signal);
  assert.equal(harness.memory.read("A", "MEMORY.md"), "");
  assert.equal(shown[0].id, shown[1].id);
  assert.equal(store.pending("A").length, 2);
  store.close();
  const reopened = new Store(dir);
  const { gates, memory } = new Harness(reopened, runtime, [], assert.fail);
  const [yes, no] = reopened.pending("A");
  await assert.rejects(gates.decide("B", yes.id, true, signal));
  const results = await Promise.allSettled([1, 2].map(() => gates.decide("A", yes.id, true, signal)));
  assert.equal(results.filter(r => r.status === "fulfilled").length, 1);
  await gates.decide("A", no.id, false, signal);
  assert.equal(memory.read("A", "MEMORY.md"), "short replies\n");
  assert.equal(memory.read("B", "MEMORY.md"), "");
  assert.equal(reopened.pending("A").length, 0);
  assert.equal(reopened.db.prepare("SELECT COUNT(*) FROM events_dedup WHERE source='gate'").pluck().get(), 2);
  reopened.close();
});

test("an interrupted write is never automatically replayed and changed policy fails closed", async t => {
  const { store } = fixture(t);
  const plugin = { ...read, access: "write", execute: assert.fail };
  const { gates } = new Harness(store, runtime, [plugin], () => {});
  const { id } = gates.propose("A", plugin, {});
  plugin.access = "forbidden";
  await assert.rejects(gates.decide("A", id, true, signal), /access changed/);
  store.db.prepare("UPDATE pending_gates SET state='running' WHERE id=?").run(id);
  gates.recover();
  gates.recover();
  assert.equal(store.db.prepare("SELECT state FROM pending_gates").pluck().get(), "uncertain");
  assert.equal(store.db.prepare("SELECT COUNT(*) FROM events_dedup WHERE source='gate'").pluck().get(), 1);
  await assert.rejects(gates.decide("A", id, true, signal));
});

test("refuse runtimes lacking native read-only controls", t => {
  const { store } = fixture(t);
  const dangerous = { ...runtime, capabilities: { ...runtime.capabilities, sandboxReadOnly: false } };
  assert.throws(() => new Harness(store, dangerous, [], assert.fail), /read-only/);
  assert.throws(() => new Harness(store, runtime, [], assert.fail, runtime, dangerous), /read-only/);
});

test("an approved brief is injected in a new runtime even without session resumption", async t => {
  const { store, batch, dir } = fixture(t);
  const first = new Harness(store, runtime, [], () => {});
  const tool = first.gates.tools.get("update_brief");
  const { id } = first.gates.propose("A", tool, { markdown: "# Goal\nCheck the latest update" });
  assert.equal(first.memory.read("A", "brief.md"), "");
  await first.gates.decide("A", id, true, signal);
  store.close();
  const reopened = new Store(dir);
  const next = new Harness(reopened, {
    ...runtime, id: "other", capabilities: { ...runtime.capabilities, resume: false },
    async runTurn({ prompt, sessionId }) {
      assert.equal(sessionId, undefined);
      assert.ok(prompt.includes("# Goal\nCheck the latest update"));
      return { text: "ready" };
    },
  }, [], assert.fail);
  await next.handle(batch, signal);
  reopened.close();
});
