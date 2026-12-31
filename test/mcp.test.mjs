import test from "node:test";
import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, rmSync } from "node:fs";

import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { Store, Harness, EventHub } from "axon";

const runtime = { id: "test", capabilities: { mcp: true, resume: true, sandboxReadOnly: true } };
function done(reply) { return { reply, sessionId: "s", status: "completed" }; }
const actor = { threadId: "A", userId: "local" };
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

async function connect({ mcpEndpoint }, fn) {
  const client = new Client({ name: "axon-test", version: "1" });
  const transport = new StreamableHTTPClientTransport(new URL(mcpEndpoint));
  await client.connect(transport);
  try {
    const { tools } = await client.listTools();
    return await fn(tools.map(t => t.name), (name, args = {}) =>
      client.callTool({ name, arguments: args }));
  } finally {
    await client.close();
  }
}

const read = {
  name: "sample", access: "read", description: "Sample read",
  parameters: { type: "object", additionalProperties: false }, async execute() { return { count: 42 }; },
};
test("real MCP transport isolates manager, worker, verifier and passes original and evidence", async t => {
  const { store, batch } = fixture(t);
  const seen = [];
  const forbidden = { ...read, name: "drop", access: "forbidden", execute: assert.fail };
  const harness = new Harness(store, {
    ...runtime,
    async runTurn(turn) {
      seen.push(turn.role);
      assert.equal(turn.readOnly, turn.role !== "worker");
      const denied = await fetch(new URL("/mcp", turn.mcpEndpoint), { method: "POST" });
      assert.equal(denied.status, 403);
      return connect(turn, async (tools, call) => {
        assert.ok(!tools.includes("drop"));
        assert.ok(!tools.includes("approve"));
        assert.equal((await call("drop")).isError, true);
        assert.equal(tools.includes("delegate"), turn.role === "manager");
        for (const name of ["remember", "update_brief"]) {
          assert.equal(tools.includes(name), turn.role === "manager");
          if (turn.role !== "manager") assert.ok((await call(name, { markdown: "denied" })).isError);
        }
        if (turn.role === "manager") {
          const res = await call("delegate", { task: "count" });
          assert.ok(!res.isError, JSON.stringify(res));
          const data = JSON.parse(res.content[0].text);
          assert.equal(data.verification, "verified");
          assert.equal(data.evidence[0].result.count, 42);
          return done("natural reply");
        }
        if (turn.role === "worker") {
          assert.ok(turn.prompt.endsWith(original));
          assert.ok(!(await call("sample")).isError);
          return done("forty-two");
        }
        assert.equal((await call("remember", { markdown: "bad" })).isError, true);
        assert.match(turn.prompt, /forty-two/);
        return done("verified");
      });
    },
  }, [read, forbidden], assert.fail);
  assert.equal((await harness.handle(batch, signal)).reply, "natural reply");
  assert.deepEqual(seen, ["manager", "worker", "verifier"]);
});

test("verified work requires a real read before spending verifier tokens", async t => {
  const { store, batch } = fixture(t);
  const harness = new Harness(store, {
    ...runtime, async runTurn(turn) {
      assert.notEqual(turn.role, "verifier");
      if (turn.role === "worker") return done("uncorroborated");
      return connect(turn, async (_, call) => {
        const result = await call("delegate", { task: "investigate" });
        assert.equal(JSON.parse(result.content[0].text).verification, "skipped");
        return done("inconclusive");
      });
    },
  }, [], assert.fail);
  await harness.handle(batch, signal);
});

test("MCP returns an exact pending receipt while notification is blocked, then resumes after restart", async t => {
  const { store, dir } = fixture(t);
  const shown = [];
  const harness = new Harness(store, {
    ...runtime, runTurn: turn => connect(turn, async (_, call) => {
      assert.ok((await call("remember", { markdown: 1 })).isError);
      const start = performance.now();
      const result = await call("remember", { markdown: "short replies" });
      assert.ok(performance.now() - start < 1000);
      assert.deepEqual(JSON.parse(result.content[0].text), {
        status: "pending_gate", gateId: shown[0].id, summary: shown[0].summary,
      });
      assert.deepEqual(result.structuredContent, JSON.parse(result.content[0].text));
      assert.ok((await call("remember", { markdown: "late" })).isError);
      return done("do not send any further text");
    }),
  }, [], gate => { shown.push(gate); return new Promise(() => {}); });
  const channel = { id: "im", async start() {}, async stop() {}, send: assert.fail };
  const first = new EventHub(store, channel, runtime.id, harness.handle, assert.fail);
  await first.start();
  await first.drain();
  await first.stop();
  assert.equal(harness.memory.read("A", "MEMORY.md"), "");
  const [yes] = store.pending("A");
  assert.equal(yes.id, shown[0].id);
  assert.equal(store.session("A", "test"), "s");
  store.close();

  const reopened = new Store(dir);
  const receipts = [];
  const next = new Harness(reopened, {
    ...runtime, async runTurn({ sessionId, prompt }) {
      assert.equal(sessionId, "s");
      assert.match(prompt, /"state":"executed"/);
      return done("saved");
    },
  }, [], assert.fail);
  const { gates, memory } = next;
  await assert.rejects(gates.decide("B", yes.id, true));
  await assert.rejects(gates.decide("A", yes.id, true, "other"));
  const results = await Promise.allSettled([1, 2].map(() => gates.decide("A", yes.id, true)));
  assert.equal(results.filter(r => r.status === "fulfilled").length, 1);
  assert.equal(memory.read("A", "MEMORY.md"), "short replies\n");
  assert.equal(memory.read("B", "MEMORY.md"), "");
  assert.equal(reopened.pending("A").length, 0);
  const second = new EventHub(reopened, { ...channel, async send(_, body) {
    receipts.push(body); return {};
  } }, runtime.id, next.handle, assert.fail);
  await second.start();
  await second.drain();
  await second.stop();
  assert.deepEqual(receipts, ["saved"]);
  reopened.close();
});

test("duplicate proposals collapse and rejection never executes", t => {
  const { store } = fixture(t);
  const plugin = { ...read, access: "write", execute: assert.fail };
  const { gates } = new Harness(store, runtime, [plugin], () => {});
  const a = gates.propose(actor, plugin, {});
  const b = gates.propose(actor, plugin, {});
  assert.equal(a.gateId, b.gateId);
  assert.equal(store.pending("A").length, 1);
  return gates.decide("A", a.gateId, false);
});

test("an interrupted write is never automatically replayed and changed policy fails closed", async t => {
  const { store } = fixture(t);
  const plugin = { ...read, access: "write", execute: assert.fail };
  const { gates } = new Harness(store, runtime, [plugin], () => {});
  const { gateId: id } = gates.propose(actor, plugin, {});
  plugin.access = "forbidden";
  await assert.rejects(gates.decide("A", id, true), /access changed/);
  store.db.prepare("UPDATE pending_gates SET state='running' WHERE id=?").run(id);
  gates.recover();
  gates.recover();
  assert.equal(store.db.prepare("SELECT state FROM pending_gates").pluck().get(), "uncertain");
  assert.equal(store.db.prepare("SELECT COUNT(*) FROM events_dedup WHERE source='gate'").pluck().get(), 1);
  await assert.rejects(gates.decide("A", id, true));
});

test("refuse runtimes lacking native read-only controls", t => {
  const { store } = fixture(t);
  const dangerous = { ...runtime, capabilities: { ...runtime.capabilities, sandboxReadOnly: false } };
  assert.throws(() => new Harness(store, dangerous, [], assert.fail), /read-only/);
  assert.throws(() => new Harness(store, runtime, [], assert.fail, runtime, dangerous), /read-only/);
});

test("native read-only support is independent of MCP and session resumption", async t => {
  const { store, batch } = fixture(t);
  const standalone = {
    id: "standalone",
    capabilities: { mcp: false, resume: false, sandboxReadOnly: true },
    async runTurn(input) {
      assert.equal(input.readOnly, true);
      assert.equal(Object.hasOwn(input, "mcpEndpoint"), false);
      assert.equal(Object.hasOwn(input, "sessionId"), false);
      return done("answer");
    },
  };
  const harness = new Harness(store, standalone, [], assert.fail);
  assert.deepEqual(await harness.handle(batch, signal), done("answer"));
});

test("an approved brief is injected in a new runtime even without session resumption", async t => {
  const { store, batch, dir } = fixture(t);
  const first = new Harness(store, runtime, [], () => {});
  const tool = first.gates.tools.get("update_brief");
  const { gateId: id } = first.gates.propose(actor, tool, { markdown: "# Goal\nCheck the latest update" });
  assert.equal(first.memory.read("A", "brief.md"), "");
  await first.gates.decide("A", id, true);
  store.close();
  const reopened = new Store(dir);
  const next = new Harness(reopened, {
    ...runtime, id: "other", capabilities: { ...runtime.capabilities, resume: false },
    async runTurn({ prompt, sessionId }) {
      assert.equal(sessionId, undefined);
      assert.ok(prompt.includes("# Goal\nCheck the latest update"));
      return done("ready");
    },
  }, [], assert.fail);
  await next.handle(batch, signal);
  reopened.close();
});

test("a worker without MCP gets no local path and an unreadable artifact is never verified", async t => {
  const { store, batch } = fixture(t);
  const artifacts = [{ label: "change", uri: "file:///work/report.md" }];
  const worker = {
    id: "external", capabilities: { mcp: false, resume: false, sandboxReadOnly: false },
    async runTurn(input) {
      assert.equal(input.role, "worker");
      assert.equal(Object.hasOwn(input, "cwd"), false);
      assert.equal(Object.hasOwn(input, "mcpEndpoint"), false);
      assert.equal(Object.hasOwn(input, "sessionId"), false);
      assert.ok(input.prompt.endsWith(original));
      return { ...done("report"), artifacts };
    },
  };
  const harness = new Harness(store, {
    ...runtime, runTurn: turn => connect(turn, async (_, call) => {
      const res = await call("delegate", { task: "review" });
      const receipt = JSON.parse(res.content[0].text);
      assert.ok(receipt.jobId);
      assert.equal(receipt.status, "running");
      assert.equal(receipt.runtimeId, "external");
      return done("ok");
    }),
  }, [], assert.fail, worker);
  await harness.handle(batch, signal);
  await harness.dispatcher.stop();
  const job = store.db.prepare("SELECT state,outcome FROM worker_jobs").get();
  assert.equal(job.state, "unverified");
  assert.deepEqual(JSON.parse(job.outcome), {
    worker: "report", status: "completed", artifacts, verification: "skipped",
  });
});

test("GitHub comment uses the frozen receipt and can be rejected after restart without a POST", async t => {
  const { store, batch, dir } = fixture(t);
  const { tools } = await import("../examples/github-assistant/github.mjs");
  const comment = tools.find(tool => tool.name === "github_comment");
  const execute = t.mock.method(comment, "execute", assert.fail);
  const args = { number: 221, body: "offline proposal" };
  let gateId;
  const harness = new Harness(store, {
    ...runtime, runTurn: turn => connect(turn, async (_, call) => {
      const result = await call("github_comment", args);
      gateId = result.structuredContent.gateId;
      assert.deepEqual(result.structuredContent, {
        status: "pending_gate", gateId, summary: comment.summarizeAction(args),
      });
      assert.deepEqual(JSON.parse(result.content[0].text), result.structuredContent);
      return done("");
    }),
  }, tools, () => {});
  assert.equal((await harness.handle(batch, signal)).status, "waiting_gate");
  assert.equal(store.pending("A")[0].id, gateId);
  store.close();

  const reopened = new Store(dir);
  try {
    const next = new Harness(reopened, runtime, tools, assert.fail);
    await next.gates.decide("A", gateId, false);
    assert.equal(reopened.pending("A").length, 0);
    assert.equal(execute.mock.callCount(), 0);
  } finally { reopened.close(); }
});
