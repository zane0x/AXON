import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { EventHub, Harness, Store } from "axon";

const owner = { userId: "alice", threadId: "dm/alice", channelId: "trusted-im" };
const requested = { markdown: "Full URLs please." };

async function fixture(t) {
  const directory = mkdtempSync(join(tmpdir(), "axon-personal-"));
  const store = new Store(directory);
  const pending = [], receipts = [], errors = [], writes = [];
  const subscription = {
    name: "follow", description: "Subscribe this person", access: "write",
    parameters: { type: "object", additionalProperties: false, properties: { enabled: { type: "boolean" } }, required: ["enabled"] },
    async execute({ enabled }, ctx) {
      writes.push(ctx);
      store.subscribe(ctx.threadId, "public", enabled, "L1_DIGEST", ctx.userId);
      return { enabled };
    },
  };
  const shared = { ...subscription, name: "publish", async execute() { throw Error("unapproved write"); } };
  let calls, seq = 0;
  const runtime = {
    id: "manager", capabilities: { mcp: true, resume: false, sandboxReadOnly: true },
    async runTurn(turn) {
      const conn = new Client({ name: "assistant", version: "1" });
      await conn.connect(new StreamableHTTPClientTransport(new URL(turn.mcpEndpoint)));
      try {
        for (const [name, args] of calls) {
          receipts.push(await conn.callTool({ name, arguments: args }));
        }
      } finally { await conn.close(); }
      return { status: "completed", sessionId: "m", reply: "finished" };
    },
  };
  const channel = { id: owner.channelId, async start(emit) { this.emit = emit; }, async stop() {}, async send() { return {}; } };
  const harness = new Harness(store, runtime, [subscription, shared], gate => {
    pending.push(gate);
    return new Promise(() => {});
  });
  const hub = new EventHub(store, channel, "manager", harness.handle, e => errors.push(e));
  t.after(async () => {
    await hub.stop(); store.close(); rmSync(directory, { recursive: true, force: true });
    assert.deepEqual(errors, []);
  });
  await hub.start();
  return { harness, subscription, store, writes, pending, receipts, channel,
    async send(input, props = {}) {
      calls = input;
      await channel.emit({ ...owner, id: String(++seq), text: "authorized by user", timestamp: Date.now(), ...props });
      await hub.drain();
      return receipts.at(-1);
    },
  };
}

test("grants are source, owner, operation and tool specific. A repeated approved call has one durable receipt", async t => {
  const f = await fixture(t);
  f.harness.personal.allow({ ...owner, memory: ["remember"], subscriptionTools: [f.subscription] });
  const actions = [["follow", { enabled: true }], ["remember", requested]];
  await f.send([...actions, ...actions]);
  assert.equal(f.pending.length, 0);
  assert.equal(f.writes.length, 1);
  assert.equal(f.store.subscribed(owner.threadId, "public"), true);
  assert.equal(f.harness.memory.read(owner.threadId, "MEMORY.md"), requested.markdown + "\n");
  assert.equal(f.store.db.prepare("SELECT count(*) FROM pending_gates WHERE state='executed'").pluck().get(), 2);
  assert.throws(() => f.store.db.exec("UPDATE events_dedup SET receivedVia='changed' WHERE source='user'"), /immutable/);
  assert.ok(f.receipts.every(reply => !reply.isError && !reply.structuredContent?.gateId));
  for (const [name, args] of [["publish", { enabled: true }], ["update_brief", requested]]) {
    assert.equal((await f.send([[name, args]])).structuredContent.status, "pending_gate");
    assert.equal(f.pending.at(-1).name, name);
  }
});

test("missing grants, an untrusted channel, a different thread or owner and a denied action all require confirmation", async t => {
  const f = await fixture(t);
  const action = [["remember", requested]];
  assert.equal((await f.send(action)).structuredContent.status, "pending_gate");
  f.harness.personal.allow({ ...owner, memory: ["remember"], authorize: msg => msg.text !== "deny" });
  for (const props of [{ channelId: "other" }, { threadId: "team" }, { userId: "bob" }, { text: "deny" }]) {
    assert.equal((await f.send(action, props)).structuredContent.status, "pending_gate");
  }
  f.channel.id = "untrusted";
  assert.equal((await f.send(action)).structuredContent.status, "pending_gate");
  assert.equal(f.harness.memory.read(owner.threadId, "MEMORY.md"), "");
  assert.equal(f.harness.memory.read("team", "MEMORY.md"), "");
});

test("model-supplied identity and authorization fields cannot turn a write into a personal action", async t => {
  const f = await fixture(t);
  f.harness.personal.allow({ ...owner, subscriptionTools: [f.subscription] });
  const result = await f.send([["follow", { enabled: true, ...owner, approved: true }]]);
  assert.ok(result.isError);
  assert.equal(f.writes.length, 0);
  assert.equal(f.store.subscribed(owner.threadId, "public"), false);
});

test("a queued user record without authenticated channel provenance stays gated even with a matching dedup key", async t => {
  const f = await fixture(t);
  f.harness.personal.allow({ ...owner, memory: ["remember"] });
  await f.send([["remember", requested]], { userId: "other" });
  f.store.enqueue("user", { ...owner, text: "remember", dedupKey: JSON.stringify([owner.channelId, "old"]) }, "L2_INTERRUPT");
  const row = f.store.next(owner.threadId);
  assert.equal(row.receivedVia, null);
  const result = await f.harness.handle([row], new AbortController().signal);
  assert.equal(result.status, "waiting_gate");
  assert.equal(f.pending.at(-1).userId, owner.userId);
  assert.equal(f.harness.memory.read(owner.threadId, "MEMORY.md"), "");
});
