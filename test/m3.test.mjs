import { spawnSync } from "node:child_process";
import test from "node:test";
import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync, symlinkSync } from "node:fs";
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { setTimeout as delay } from "node:timers/promises";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { Store, Harness, EventHub, startPanel } from "axon";

const caps = { mcp: true, resume: true, sandboxReadOnly: true };
const external = { id: "external", capabilities: { mcp: false, resume: true, sandboxReadOnly: false } };
const done = (reply, sessionId = "session") => ({ reply, sessionId, status: "completed" });
const message = (text, id = text) => ({
  text, id, threadId: "A", userId: "alice", channelId: "cli", timestamp: Date.now(),
});
const batched = { source: "git", title: "update", summary: "sample", dedupKey: "k", payload: {} };
const evidence = {
  name: "read_fact", description: "Read a fact", access: "read",
  parameters: { type: "object" }, async execute() { return { number: 42 }; },
};

async function mcp(turn, fn) {
  const client = new Client({ name: "integration", version: "1" });
  await client.connect(new StreamableHTTPClientTransport(new URL(turn.mcpEndpoint)));
  try {
    const tools = (await client.listTools()).tools.map(t => t.name);
    return await fn(async (name, args = {}, deny = false) => {
      const response = await client.callTool({ name, arguments: args });
      if (deny) return assert.equal(response.isError, true);
      assert.ok(!response.isError, response.content[0].text);
      return response.content[0].text;
    }, tools);
  } finally { await client.close(); }
}

function fixture(t) {
  mkdirSync(".axon", { recursive: true });
  const dir = mkdtempSync(resolve(".axon", "m3-"));
  const output = [], errors = [];
  const channel = {
    id: "cli", async start(send) { this.sendUser = send; }, async stop() {},
    async send(thread, text, level) { output.push({ thread, text, level }); return {}; },
  };
  const store = new Store(dir);
  const rig = { dir, store, channel, output, errors };
  rig.start = async (runTurn, worker, options, triggers) => {
    if (!rig.store.db.open) rig.store = new Store(dir);
    rig.harness = new Harness(rig.store, { id: "builtin", capabilities: caps, runTurn }, [evidence], () => {});
    if (worker) rig.harness.dispatcher.register(worker, options);
    rig.hub = new EventHub(rig.store, channel, "builtin", rig.harness.handle, error => errors.push(error));
    await rig.hub.start(triggers);
  };
  rig.stop = async () => {
    await rig.hub?.stop();
    if (rig.store.db.open) rig.store.close();
  };
  rig.jobs = () => rig.store.db.prepare("SELECT * FROM worker_jobs ORDER BY seq").all();
  t.after(async () => {
    if (rig.store.db.open) await rig.stop();
    rmSync(dir, { recursive: true, force: true });
    assert.deepEqual(errors, []);
  });
  return rig;
}

test("subscriptions select exact goals, persist owner, ignore stale destinations and dedup per recipient", async t => {
  const rig = fixture(t);
  const plugin = { id: "feed", async start(emit) { this.emit = emit; }, async stop() {} };
  rig.store.subscribe("A", "feed", true, "L2_INTERRUPT", "alice");
  rig.store.subscribe("B", "feed", true, "L0_SILENT");
  rig.store.subscribe("C", "feed", false);
  rig.store.subscribe("D", "unrelated", true);
  await rig.stop();
  await rig.start(async () => done("!".repeat(550)), null, null, [plugin]);
  await plugin.emit(batched);
  await plugin.emit(batched);
  await plugin.emit({ ...batched, dedupKey: "direct", goalHint: "A" });
  await plugin.emit({ ...batched, dedupKey: "conflict", threadId: "A", goalHint: "B" });
  await plugin.emit({ ...batched, dedupKey: "off", threadId: "C" });
  await plugin.emit({ ...batched, dedupKey: "other", goalHint: "D" });
  await rig.hub.trigger({ ...batched, source: "orphan" });
  await rig.hub.trigger({ ...batched, source: "orphan", goalHint: "unknown" });
  await rig.hub.drain();
  assert.deepEqual(rig.output.map(x => [x.thread, x.text.length, x.level]),
    [["A", 450, "L2_INTERRUPT"], ["A", 450, "L2_INTERRUPT"]]);
  const rows = rig.store.db.prepare("SELECT threadId,userId FROM events_dedup WHERE source='trigger' ORDER BY seq").raw().all();
  assert.deepEqual(rows, [["A", "alice"], ["B", "local"], ["A", "alice"]]);
  assert.equal(rig.store.db.prepare("SELECT COUNT(*) FROM goals").pluck().get(), 4);
});

test("routine monitoring stays quiet, explicit attention delivers one digest for a batch", async t => {
  const rig = fixture(t);
  for (const id of ["quiet", "action"]) rig.store.subscribe(id, "git", true);
  await rig.start(turn => mcp(turn, async (call, tools) => {
    assert.ok(!tools.includes("delegate"));
    assert.match(turn.prompt, /second update/);
    if (turn.prompt.includes("please decide")) await call("request_attention");
    return done("review needed");
  }));
  await rig.hub.trigger(batched);
  await rig.hub.trigger({ ...batched, title: "second update", dedupKey: "next" });
  await rig.hub.trigger({ ...batched, title: "please decide", dedupKey: "urgent", goalHint: "action" });
  await rig.hub.drain();
  assert.deepEqual(rig.output, [{ thread: "action", text: "review needed", level: "L1_DIGEST" }]);
});

test("async direct worker returns a receipt before completion, cannot redelegate and must expose real evidence", async t => {
  const rig = fixture(t);
  const started = Promise.withResolvers(), finish = Promise.withResolvers();
  const roles = [];
  const original = "  保留  原文\nDon't post. 😀  ";
  await rig.start(turn => mcp(turn, async (call, names) => {
    roles.push(turn.role);
    if (turn.role === "manager" && names.includes("delegate")) {
      const result = JSON.parse(await call("delegate", { task: "inspect" }));
      assert.equal(result.status, "running");
      assert.ok(result.jobId);
      return done("dispatched");
    }
    if (turn.role !== "manager") {
      const [{ id, runtimeId }] = rig.jobs();
      assert.ok(turn.prompt.includes(JSON.stringify({ jobId: id, runtimeId })));
    }
    await call("delegate", { task: "forbidden" }, true);
    if (turn.role === "worker") {
      assert.ok(turn.prompt.endsWith(original));
      await call("read_fact");
      started.resolve();
      await finish.promise;
      return done("wrong claim");
    }
    if (turn.role === "verifier") {
      assert.equal(turn.readOnly, true);
      assert.ok(!names.includes("remember"));
      assert.match(turn.prompt, /"number":42/);
      return done("Rejected. The actual value is 42.");
    }
    assert.match(turn.prompt, /"status":"reviewed"/);
    assert.match(turn.prompt, /Rejected/);
    return done("needs work");
  }));
  await rig.channel.sendUser(message(original));
  await started.promise;
  while (!rig.output.length && !rig.errors.length) await delay(5);
  assert.equal(rig.output[0].text, "dispatched");
  assert.equal(rig.jobs()[0].state, "running");
  finish.resolve();
  await rig.hub.drain();
  assert.deepEqual(roles, ["manager", "worker", "verifier", "manager"]);
  assert.equal(rig.jobs()[0].state, "reviewed");
  assert.equal(rig.output.at(-1).text, "needs work");
});

function manager(verify, task = "investigate") {
  return turn => {
    if (turn.role === "verifier") return verify(turn);
    if (turn.prompt.includes("Worker delivery")) return done("received");
    return mcp(turn, async call => {
      const result = JSON.parse(await call("delegate", { runtimeId: "external", task }));
      return done(result.jobId);
    });
  };
}

function artifact(dir, text = "real evidence") {
  const path = resolve(dir, "proof.txt");
  writeFileSync(path, text);
  return { label: "output", uri: pathToFileURL(path).href };
}

test("MCP-free worker resumes after correction, late results cannot win, ownership cannot change", async t => {
  const rig = fixture(t);
  const first = Promise.withResolvers(), second = Promise.withResolvers();
  const started = Promise.withResolvers(), cancelled = [];
  const root = resolve(rig.dir, "exports");
  mkdirSync(root);
  const proof = artifact(root);
  const turns = [];
  let verified = 0;
  const worker = {
    ...external, async cancel(id) { cancelled.push(id); first.resolve(done("obsolete")); },
    async runTurn(turn) {
      assert.ok(!("mcpEndpoint" in turn));
      turns.push(turn);
      started.resolve();
      if (turns.length === 1) return first.promise;
      second.resolve();
      return { ...done("new claim", turn.sessionId), artifacts: [proof] };
    },
  };
  const original = "  original\nconstraint: no comment  ", correction = "  change to #221  ";
  await rig.start(turn => {
    if (turn.role === "verifier") {
      assert.ok(turn.readOnly);
      assert.ok(!("mcpEndpoint" in turn));
      assert.match(turn.prompt, /real evidence/);
      assert.doesNotMatch(turn.prompt, /obsolete/);
      verified++;
      return done("supported");
    }
    if (turn.prompt.includes("Worker delivery")) return done("review reported");
    return mcp(turn, async call => {
      const id = rig.jobs()[0]?.id;
      const input = { runtimeId: "external", task: "work", jobId: id };
      if (turn.prompt.endsWith("wrong owner")) {
        await call("delegate", input, true);
      } else {
        const reply = JSON.parse(await call("delegate", input));
        if (id) assert.equal(reply.jobId, id);
      }
      return done("ok");
    });
  }, worker, { artifactRoot: root, check: { command: process.execPath, args: ["-e",
    "process.exit(require('fs').readFileSync(0,'utf8').includes('real evidence') ? 0 : 1)"] } });
  await rig.channel.sendUser(message(original));
  await started.promise;
  await rig.channel.sendUser({ ...message("wrong owner"), userId: "bob" });
  await rig.channel.sendUser(message(correction));
  await second.promise;
  await rig.hub.drain();
  assert.equal(turns.length, 2);
  assert.ok(turns[1].prompt.includes(original) && turns[1].prompt.endsWith(correction));
  assert.ok(!turns[1].prompt.includes("wrong owner"));
  assert.ok(turns[0].sessionId);
  assert.equal(turns[0].sessionId, turns[1].sessionId);
  assert.deepEqual(cancelled, [turns[0].sessionId]);
  assert.equal(verified, 1);
  assert.equal(rig.jobs().length, 1);
  assert.equal(JSON.parse(rig.jobs()[0].outcome).exitCode, 0);
});

test("a non-zero check, missing artifact or symlink prevents verifier inference", async t => {
  const rig = fixture(t);
  const root = resolve(rig.dir, "exports");
  mkdirSync(root);
  const valid = artifact(root);
  const outside = artifact(rig.dir, "private");
  const link = resolve(root, "link.txt");
  symlinkSync(resolve(rig.dir, "proof.txt"), link);
  const outputs = [valid, outside, { label: "indirect", uri: pathToFileURL(link).href }, undefined];
  let calls = 0;
  await rig.start(manager(() => { calls++; return done("should not run"); }), {
    ...external, async runTurn() {
      const item = outputs.shift();
      return { ...done("trust me"), artifacts: item && [item] };
    },
  }, { artifactRoot: root, check: { command: process.execPath, args: ["-e", "process.exit(7)"] } });
  for (let i = 0; i < 4; i++) {
    await rig.channel.sendUser(message("test " + i));
    await rig.hub.drain();
  }
  assert.equal(calls, 0);
  assert.equal(rig.jobs().length, 4);
  assert.equal(JSON.parse(rig.jobs()[0].outcome).exitCode, 7);
  for (const job of rig.jobs()) {
    assert.equal(job.state, "unverified");
    assert.equal(JSON.parse(job.outcome).verification, "skipped");
    assert.ok(!job.outcome.includes("private"));
  }
});

test("a valid GitHub snapshot alone cannot turn an echoed delegation into a reviewed answer", async t => {
  const rig = fixture(t);
  const url = "https://github.com/zane0x/AXON/pull/68";
  const proof = artifact(rig.dir, JSON.stringify([{
    position: 1, number: 68, kind: "PR", title: "fix", state: "closed",
    updated_at: "2026-01-03T12:00:00Z", html_url: url, merged: true,
  }]));
  const replies = ['mcp__axon__delegate{"task":"report status"}', "closed merged " + url + "1", "closed merged " + url];
  let reviews = 0;
  await rig.start(manager(turn => {
    assert.ok(turn.readOnly);
    reviews++;
    return done("evidence checked");
  }), {
    ...external,
    async runTurn() { return { ...done(replies.shift()), artifacts: [proof] }; },
  }, {
    artifactRoot: rig.dir,
    check: { command: process.execPath, args: [resolve("examples/github-assistant/check-snapshot.mjs")] },
  });
  for (let i = 0; i < 3; i++) {
    await rig.channel.sendUser(message("report status", String(i)));
    await rig.hub.drain();
  }
  assert.deepEqual(rig.jobs().map(job => job.state), ["unverified", "unverified", "reviewed"]);
  assert.deepEqual(rig.jobs().map(job => JSON.parse(job.outcome).exitCode), [1, 1, 0]);
  assert.equal(reviews, 1);
});

test("restart resumes a stable worker session, then resumes verification without rerunning work", async t => {
  const rig = fixture(t);
  const started = Promise.withResolvers(), review = Promise.withResolvers();
  const sessions = [];
  const proof = artifact(rig.dir);
  const options = { artifactRoot: rig.dir };
  const worker = { ...external, async runTurn(turn) {
    sessions.push(turn.sessionId);
    if (sessions.length === 1) {
      started.resolve();
      await delay(10000, null, { signal: turn.signal });
    }
    return { ...done("answer", turn.sessionId), artifacts: [proof] };
  } };
  const first = manager(assert.fail);
  await rig.start(first, worker, options);
  await rig.channel.sendUser(message("assignment"));
  await started.promise;
  await rig.stop();
  await rig.start(manager(async turn => {
    review.resolve();
    await delay(10000, null, { signal: turn.signal });
  }), worker, options);
  await review.promise;
  assert.equal(rig.jobs()[0].state, "verifying");
  await rig.stop();
  await rig.start(manager(turn => {
    assert.ok(turn.readOnly && turn.prompt.includes("real evidence"));
    return done("checked");
  }), worker, options);
  await rig.hub.drain();
  assert.equal(rig.jobs().length, 1);
  assert.equal(sessions.length, 2);
  assert.ok(sessions[0] && sessions[0] === sessions[1]);
  assert.equal(rig.jobs()[0].state, "reviewed");
  assert.equal(rig.output.filter(o => o.text === "received").length, 1);
});

test("worker writes remain pending across restart, receipt resumes exactly once after approval", async t => {
  const rig = fixture(t);
  const sessions = [];
  const run = turn => mcp(turn, async (call, names) => {
    if (names.includes("delegate")) {
      await call("delegate", { task: "save preference and check" });
      return done("dispatched");
    }
    if (turn.role === "manager") return done("result");
    if (turn.role === "verifier") return done("review");
    sessions.push(turn.sessionId);
    if (!turn.prompt.includes("Action already executed")) {
      const receipt = JSON.parse(await call("remember", { markdown: "short answers" }));
      assert.equal(receipt.status, "pending_gate");
      return done("", turn.sessionId);
    }
    await call("read_fact");
    return done("checked", turn.sessionId);
  });
  await rig.start(run);
  await rig.channel.sendUser(message("remember short answers and check"));
  await rig.hub.drain();
  assert.equal(rig.jobs()[0].state, "waiting_gate");
  const id = rig.store.pending("A")[0].id;
  await rig.stop();
  await rig.start(run);
  await rig.harness.gates.decide("A", id, true, "alice");
  rig.hub.wake("A");
  await rig.hub.drain();
  assert.equal(rig.jobs()[0].state, "reviewed");
  assert.equal(rig.harness.memory.read("A", "MEMORY.md"), "short answers\n");
  assert.equal(sessions.length, 2);
  assert.equal(sessions[0], sessions[1]);
});

test("panel is loopback GET-only, escapes data and omits gate inputs", async t => {
  const rig = fixture(t);
  const started = Promise.withResolvers();
  await rig.start(manager(assert.fail), { ...external, async runTurn({ signal }) {
    started.resolve();
    await delay(10000, null, { signal });
  } });
  await rig.channel.sendUser(message("go"));
  await started.promise;
  const tool = rig.harness.gates.tools.get("remember");
  const receipt = rig.harness.gates.propose({ threadId: "<script>", userId: "user" }, tool, { markdown: "secret" });
  const panel = await startPanel(rig.store);
  try {
    assert.equal(new URL(panel.url).hostname, "127.0.0.1");
    const res = await fetch(panel.url);
    assert.equal(res.status, 200);
    assert.equal(res.headers.get("cache-control"), "no-store");
    const body = await res.text();
    assert.ok(body.includes(receipt.gateId) && body.includes(rig.jobs()[0].id));
    assert.ok(body.includes("&lt;script&gt;") && !body.includes("secret") && !body.includes("<script>"));
    assert.equal((await fetch(panel.url, { method: "POST" })).status, 405);
    assert.equal((await fetch(panel.url + "approve")).status, 404);
    assert.equal((await fetch(panel.url, { headers: { origin: "https://invalid.example" } })).status, 403);
    assert.equal(rig.store.pending("<script>").length, 1);
  } finally { await panel.close(); }
});

test("cancel-only worker is cancelled by its durable ID before restart dispatches a fresh turn", async t => {
  const rig = fixture(t);
  const started = Promise.withResolvers();
  const calls = [];
  const adapter = {
    id: "external", capabilities: { ...external.capabilities, resume: false },
    async runTurn(turn) {
      assert.ok(turn.prompt.includes("never write"));
      calls.push(["run", turn.sessionId]);
      if (calls.length === 1) {
        started.resolve();
        return new Promise(() => {}); // Disconnected remote transport ignores abort.
      }
      return done("unproven", turn.sessionId);
    },
    async cancel(id) { calls.push(["cancel", id]); },
  };
  const options = { constraints: "never write" };
  await rig.start(manager(assert.fail), adapter, options);
  await rig.channel.sendUser(message("inspect"));
  await started.promise;
  const [original] = rig.jobs();
  await rig.stop();
  await rig.start(manager(assert.fail), adapter, options);
  await rig.hub.drain();
  const [restarted] = rig.jobs();
  assert.equal(restarted.state, "unverified");
  assert.notEqual(original.sessionId, restarted.sessionId);
  assert.deepEqual(calls, [["run", original.sessionId], ["cancel", original.sessionId], ["run", restarted.sessionId]]);
});

test("restart never blindly repeats a worker with no resume, cancel or replay guarantee", async t => {
  const rig = fixture(t);
  let calls = 0;
  const started = Promise.withResolvers();
  const worker = {
    id: "external", capabilities: { ...external.capabilities, resume: false },
    async runTurn(turn) {
      calls++;
      started.resolve();
      await delay(10000, null, { signal: turn.signal });
    },
  };
  await rig.start(manager(assert.fail), worker);
  await rig.channel.sendUser(message("inspect"));
  await started.promise;
  await rig.stop();
  await rig.start(manager(assert.fail), worker);
  await rig.hub.drain();
  assert.equal(calls, 1);
  assert.equal(rig.jobs()[0].state, "interrupted");
  assert.equal(rig.output.at(-1).text, "received");
});

test("an alpha.2 subscription upgrades in place with safe digest defaults", async t => {
  const rig = fixture(t);
  rig.store.goal("A");
  rig.store.db.exec(`
    DROP TABLE subscriptions;
    CREATE TABLE subscriptions(threadId TEXT REFERENCES goals,name TEXT,enabled INTEGER NOT NULL,PRIMARY KEY(threadId,name));
    INSERT INTO subscriptions VALUES ('A','git',1);
  `);
  await rig.stop();
  rig.store = new Store(rig.dir);
  assert.deepEqual(rig.store.route("git", batched), ["A"]);
  assert.equal(rig.store.next("A").level, "L1_DIGEST");
  assert.equal(rig.store.next("A").userId, "local");
});

test("an abrupt process exit after admission retains the session and immutable request", async t => {
  const rig = fixture(t);
  await rig.stop();
  const child = spawnSync(process.execPath, ["--input-type=module", "-"], {
    encoding: "utf8", timeout: 10000, env: { ...process.env, TEST_HOME: rig.dir },
    input: `
      import { Store, Harness } from "axon";
      const store = new Store(process.env.TEST_HOME);
      const manager = { id: "builtin", capabilities: { mcp: true, resume: true, sandboxReadOnly: true } };
      const harness = new Harness(store, manager, [], () => {});
      harness.dispatcher.register({
        id: "external", capabilities: { mcp: false, resume: true, sandboxReadOnly: false },
        async runTurn(turn) {
          process.stdout.write(turn.sessionId, () => process.exit(23));
          return new Promise(() => {});
        },
      });
      store.enqueue("user", { threadId: "A", userId: "alice", text: "  Original request  ", dedupKey: "one" }, "L2_INTERRUPT");
      await harness.dispatcher.dispatch({ ...store.next("A"), text: "tampered" },
        { runtimeId: "external", task: "investigate" }, "", new AbortController().signal);
    `,
  });
  assert.equal(child.status, 23, child.stderr);
  let calls = 0;
  await rig.start(manager(assert.fail), { ...external, async runTurn(turn) {
    calls++;
    assert.equal(turn.sessionId, child.stdout);
    assert.ok(turn.prompt.endsWith("  Original request  ") && !turn.prompt.includes("tampered"));
    return done("unverified", turn.sessionId);
  } });
  await rig.hub.drain();
  assert.equal(calls, 1);
  assert.equal(rig.jobs().length, 1);
  assert.equal(rig.jobs()[0].state, "unverified");
});
