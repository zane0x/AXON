import assert from "node:assert/strict";
import test from "node:test";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { Store, Harness, EventHub } from "axon";

const owner = { userId: "alice", threadId: "pr/17" };
const original = "  每次 PR 有新评论就查风险。\n禁止发评论。  ";
const correction = "  更正：只查兼容性。  ";
const event = { source: "pr", dedupKey: "17/comment/31", title: "comment", summary: "new", payload: {} };
const done = (reply, sessionId = "manager") => ({ reply, sessionId, status: "completed" });

// A separate process owns the task IDs, completion state and exported text across AXON restarts.
async function service(t) {
  const child = spawn(process.execPath, ["--input-type=module", "-e", `
    import { createServer } from "node:http";
    const calls = [];
    let state = "running", id;
    createServer(async (req,res) => {
      let input = "";
      for await (const part of req) input += part;
      const data = JSON.parse(input);
      if (req.url === "/calls") return res.end(JSON.stringify(calls));
      calls.push([req.url, data]);
      if (req.url === "/start") {
        if ("cwd" in data || "mcpEndpoint" in data || data.sessionId !== id) return res.writeHead(400).end();
        id = id ? "revised-09" : "upstream-07";
        return res.end(JSON.stringify({ sessionId:id, status:"completed", reply:"accepted" }));
      }
      if (data.id !== id) return res.writeHead(404).end();
      if (req.url === "/status") return res.end(JSON.stringify({ state, summary:"in queue" }));
      if (req.url === "/finish") state = "completed";
      if (req.url === "/cancel") state = "failed";
      if (req.url === "/result") return res.end(JSON.stringify({
        sessionId:id, status:"completed", reply:"review this file",
        artifacts:[{label:"report",uri:"task://" + id + "/report"}]
      }));
      if (req.url === "/artifact") return res.end(JSON.stringify("Independent fact from " + id));
      res.end("true");
    }).listen(0, "127.0.0.1", function () { console.log(this.address().port); });
  `], { stdio: ["ignore", "pipe", "inherit"] });
  t.after(() => { child.kill(); });
  const [port] = await once(createInterface({ input: child.stdout }), "line");
  return async (action, body = {}) => {
    const response = await fetch("http://127.0.0.1:" + port + "/" + action, {
      method: "POST", body: JSON.stringify(body), signal: AbortSignal.timeout(3000),
    });
    assert.equal(response.status, 200, action);
    return response.json();
  };
}

async function fixture(t, collect = true) {
  const api = await service(t);
  const dir = mkdtempSync(join(tmpdir(), "axon-remote-"));
  const errors = [], shown = [], reviews = [], outputs = [];
  const channel = {
    id: "im", async start(emit) { this.user = emit; }, async stop() {},
    async send(_, text) { outputs.push(text); return {}; },
  };
  const worker = {
    id: "async", capabilities: { mcp: false, resume: true, sandboxReadOnly: false },
    runTurn: turn => api("start", turn),
    status: id => api("status", { id }),
    cancel: id => api("cancel", { id }),
  };
  let seq = 0;
  const rig = { channel, api, shown, reviews, outputs,
    async send(text, userId = owner.userId) {
      await channel.user({ ...owner, userId, id: String(++seq), text, timestamp: Date.now(), channelId: "im" });
      await rig.hub.drain();
    },
    job() { return rig.store.db.prepare("SELECT * FROM worker_jobs").get(); },
    async stop() { await rig.hub.stop(); rig.store.close(); },
    async start() {
      const store = rig.store = new Store(dir);
      const manager = {
        id: "manager", capabilities: { mcp: true, resume: true, sandboxReadOnly: true },
        async runTurn(turn) {
          if (turn.role === "verifier") {
            assert.ok(turn.readOnly);
            assert.equal(turn.mcpEndpoint, undefined);
            reviews.push(turn.prompt);
            return done("reviewed the report");
          }
          assert.equal(turn.role, "manager");
          const client = new Client({ name: "remote-test", version: "1" });
          await client.connect(new StreamableHTTPClientTransport(new URL(turn.mcpEndpoint)));
          try {
            const tools = (await client.listTools()).tools.map(x => x.name);
            if (!tools.includes("delegate")) return done("receipt");
            const jobId = rig.job()?.id;
            const cancel = turn.prompt.endsWith("cancel");
            const check = turn.prompt.endsWith("status");
            const result = await client.callTool({
              name: cancel ? "cancel_worker" : check ? "worker_status" : "delegate",
              arguments: cancel || check ? { jobId } : { runtimeId: "async", jobId, task: "investigate" },
            });
            if (result.isError) return done("denied");
            return done(result.content[0].text);
          } finally { await client.close(); }
        },
      };
      rig.harness = new Harness(store, manager, [], gate => { shown.push(gate); return new Promise(() => {}); });
      rig.harness.dispatcher.register(worker, collect ? {
        collect: id => api("result", { id }),
        readArtifact: ({ uri }, ctx) => {
          assert.equal(ctx.userId, owner.userId);
          assert.equal(ctx.threadId, owner.threadId);
          assert.equal(uri, "task://" + ctx.sessionId + "/report");
          return api("artifact", { id: ctx.sessionId });
        },
        check: { command: process.execPath, args: ["-e",
          "process.exit(require('fs').readFileSync(0,'utf8').includes('Independent fact') ? 0 : 1)"] },
      } : {});
      rig.hub = new EventHub(store, channel, manager.id, rig.harness.handle, e => errors.push(e));
      await rig.hub.start();
      await rig.hub.drain();
    },
  };
  t.after(async () => {
    if (rig.store.db.open) await rig.stop();
    rmSync(dir, { recursive: true, force: true });
    assert.deepEqual(errors, []);
  });
  await rig.start();
  return rig;
}

test("personal comment subscription, remote correction, restart, progress and independent artifact collection", async t => {
  const rig = await fixture(t);
  const { store } = rig;
  store.enqueue("user", { ...owner, text: original, dedupKey: "authorize" }, "L2_INTERRUPT");
  const row = store.next(owner.threadId);
  store.finish([row]);
  assert.throws(() => store.subscribe(owner.threadId, "pr", true, "L1_DIGEST", "bob", row.seq), /owner/);
  store.subscribe(owner.threadId, "pr", true, "L1_DIGEST", owner.userId, row.seq);
  await rig.hub.trigger(event);
  await rig.hub.trigger(event);
  await rig.hub.drain();
  assert.equal(rig.job().sessionId, "upstream-07");
  assert.equal(rig.job().state, "remote");
  assert.equal(rig.reviews.length, 0);
  assert.deepEqual(rig.outputs, []);
  await rig.send("status", "bob");
  assert.equal(rig.outputs.at(-1), "denied");
  await rig.send(correction);
  assert.equal(rig.job().sessionId, "revised-09");
  const calls = await rig.api("calls");
  const starts = calls.filter(([p]) => p === "/start").map(([, request]) => request);
  assert.equal(starts.length, 2);
  assert.equal(starts[1].sessionId, "upstream-07");
  assert.ok(starts.every(s => s.prompt.includes(original) && !("cwd" in s) && !("mcpEndpoint" in s)));
  assert.ok(starts[1].prompt.endsWith(correction));
  await rig.stop();
  await rig.start();
  await rig.send("status");
  const progress = JSON.parse(rig.outputs.at(-1));
  assert.equal(progress.remoteState, "running");
  assert.equal(progress.summary, "in queue");
  assert.equal(rig.reviews.length, 0);
  await rig.api("finish", { id: "revised-09" });
  await rig.send("status");
  assert.equal(rig.reviews.length, 1);
  assert.ok(rig.reviews[0].includes(original) && rig.reviews[0].includes(correction));
  assert.ok(rig.reviews[0].includes("Independent fact from revised-09"));
  assert.equal(rig.job().state, "reviewed");
  assert.equal(JSON.parse(rig.job().outcome).exitCode, 0);
  assert.equal((await rig.api("calls")).filter(([p]) => p === "/start").length, 2);
});

test("remote cancellation requires a fresh gate bound to owner and revision, including after restart", async t => {
  const rig = await fixture(t);
  await rig.send(original);
  await rig.send("cancel", "mallory");
  assert.equal(rig.shown.length, 0);
  await rig.send("cancel");
  assert.equal(rig.shown.length, 1);
  const stale = rig.shown[0].id;
  await rig.send(correction);
  await rig.harness.gates.decide(owner.threadId, stale, true, owner.userId);
  assert.equal((await rig.api("calls")).filter(([p]) => p === "/cancel").length, 0);
  await rig.send("cancel");
  const gateId = rig.shown.at(-1).id;
  await rig.stop();
  await rig.start();
  await assert.rejects(rig.harness.gates.decide(owner.threadId, gateId, true, "mallory"), /Unknown/);
  await rig.harness.gates.decide(owner.threadId, gateId, true, owner.userId);
  await assert.rejects(rig.harness.gates.decide(owner.threadId, gateId, true, owner.userId), /Unknown/);
  assert.equal(rig.job().state, "cancelled");
  assert.deepEqual((await rig.api("calls")).filter(([p]) => p === "/cancel"), [["/cancel", { id: "revised-09" }]]);
});

test("a remote completed status and an acceptance receipt alone never pass verification", async t => {
  const rig = await fixture(t, false);
  await rig.send(original);
  await rig.api("finish", { id: "upstream-07" });
  await rig.send("status");
  assert.equal(rig.job().state, "unverified");
  assert.equal(rig.reviews.length, 0);
  const row = rig.store.db.prepare("SELECT text FROM events_dedup WHERE source='worker'").pluck().get();
  assert.equal(JSON.parse(row).status, "unverified");
  assert.ok(!row.includes("accepted"));
});

test("a queued comment cannot inherit authority from another subscription or a revoked grant", t => {
  const dir = mkdtempSync(join(tmpdir(), "axon-subscription-"));
  const store = new Store(dir);
  t.after(() => { store.close(); rmSync(dir, { recursive: true, force: true }); });
  store.enqueue("user", { ...owner, text: original, dedupKey: "authorize" }, "L2_INTERRUPT");
  const row = store.next(owner.threadId);
  store.finish([row]);
  store.subscribe(owner.threadId, "pr", true, "L1_DIGEST", owner.userId);
  store.route("pr", { ...event, payload: { instructionSeq: row.seq } });
  const earlier = store.next(owner.threadId);
  store.subscribe(owner.threadId, "pr", true, "L1_DIGEST", owner.userId, row.seq);
  assert.equal(store.instruction(earlier), undefined);
  store.route("pr", { ...event, dedupKey: "new" });
  assert.equal(store.digest(earlier).length, 1);
  store.finish([earlier]);
  const authorized = store.next(owner.threadId);
  assert.equal(store.instruction(authorized), original);
  store.subscribe(owner.threadId, "pr", false);
  assert.equal(store.instruction(authorized), undefined);
});
