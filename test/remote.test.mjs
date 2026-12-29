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

async function fixture(t, collect = true, mode = "direct") {
  const api = await service(t);
  const dir = mkdtempSync(join(tmpdir(), "axon-remote-"));
  const errors = [], shown = [], reviews = [], outputs = [];
  const channel = {
    id: "im", async start(emit) { this.user = emit; }, async stop() {},
    async send(_, text) { outputs.push(text); return {}; },
  };
  const sendTool = {
    name: "submit", access: "write", description: "Send this exact message",
    parameters: { type: "object" },
    execute: args => mode === "no-receipt" ? Promise.resolve({ accepted: true }) : api("start", args),
  };
  const worker = {
    id: "async", capabilities: { mcp: false, resume: true, sandboxReadOnly: false },
    async runTurn(turn) {
      if (mode === "bad-session") return done("accepted", shown.at(-1).id);
      if (mode !== "host" && mode !== "no-receipt") return api("start", turn);
      const { gateId } = rig.harness.gates.propose(owner, sendTool, { prompt: turn.prompt, sessionId: turn.sessionId });
      return { status: "waiting_gate", sessionId: gateId, reply: "awaiting approval" };
    },
    status: id => api("status", { id }),
    cancel: id => api("cancel", { id }),
  };
  let seq = 0;
  const rig = { channel, api, shown, reviews, outputs,
    async decide(id, approve) {
      await rig.harness.gates.decide(owner.threadId, id, approve, owner.userId);
      rig.hub.wake(owner.threadId);
      await rig.hub.drain();
    },
    async send(text, userId = owner.userId) {
      await channel.user({ ...owner, userId, id: String(++seq), text, timestamp: Date.now(), channelId: "im" });
      await rig.hub.drain();
    },
    job() { return rig.store.db.prepare("SELECT * FROM worker_jobs").get(); },
    async stop() { await rig.hub.stop(); rig.store.close(); },
    async start(options = {}) {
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
            assert.ok(!tools.includes("dispatch_worker"));
            if (!tools.includes("delegate")) return done("receipt");
            const jobId = rig.job()?.id;
            const cancel = turn.prompt.endsWith("cancel");
            const check = turn.prompt.endsWith("status");
            const result = await client.callTool({
              name: cancel ? "cancel_worker" : check ? "worker_status" : "delegate",
              arguments: cancel || check ? { jobId } : { runtimeId: "async", jobId, task: "investigate" },
            });
            if (result.isError) return done("denied");
            if (mode === "native" && !check && !cancel) {
              assert.equal(result.structuredContent?.status, "pending_gate");
              assert.deepEqual(result.structuredContent, JSON.parse(result.content[0].text));
            }
            return done(result.content[0].text);
          } finally { await client.close(); }
        },
      };
      rig.harness = new Harness(store, manager, [sendTool], gate => { shown.push(gate); return new Promise(() => {}); });
      rig.harness.dispatcher.register(worker, collect ? {
        requireApproval: mode === "native" || mode === "bad-session",
        ...options,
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
      rig.harness.gates.recover();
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

test("outbound approval sends only the exact preview, stages edits and collects on a trusted callback", async t => {
  const rig = await fixture(t, true, "native");
  const memory = rig.harness.memory.tools().find(tool => tool.name === "remember");
  await memory.execute({ markdown: "LOCAL ONLY" }, owner);
  await rig.send(original);
  const first = rig.shown[0];
  const preview = JSON.parse(first.args);
  assert.equal(first.name, "dispatch_worker");
  assert.equal(first.userId, owner.userId);
  assert.equal(preview.prompt, original);
  assert.equal(first.id, rig.job().gateId);
  assert.equal(preview.jobId, rig.job().id);
  assert.equal(rig.job().state, "waiting_gate");
  assert.equal(rig.outputs.length, 0);
  assert.deepEqual(await rig.api("calls"), []);
  await rig.stop();
  await rig.start();
  await assert.rejects(rig.harness.gates.decide(owner.threadId, first.id, true, "other"), /Unknown/);
  await assert.rejects(rig.harness.gates.decide("other", first.id, true, owner.userId), /Unknown/);
  await rig.harness.gates.decide(owner.threadId, first.id, true, owner.userId);
  await rig.stop(); // Simulate loss of the channel wake after the decision commits.
  await rig.start();
  assert.equal(rig.job().sessionId, "upstream-07");
  await assert.rejects(rig.decide(first.id, true), /already/);
  await rig.send("DO NOT SEND THIS EDIT");
  const veto = rig.shown.at(-1);
  assert.equal(rig.job().state, "waiting_gate");
  await rig.decide(veto.id, false);
  assert.equal(rig.job().sessionId, "upstream-07");
  assert.equal(rig.job().state, "remote");
  const before = await rig.api("calls");
  await rig.send(correction);
  const edit = rig.shown.at(-1);
  const revised = JSON.parse(edit.args);
  assert.ok(revised.prompt.startsWith(original) && revised.prompt.endsWith(correction));
  assert.ok(!revised.prompt.includes("DO NOT SEND") && !revised.prompt.includes("LOCAL ONLY"));
  assert.equal(revised.sessionId, "upstream-07");
  assert.deepEqual(await rig.api("calls"), before);
  await rig.decide(edit.id, true);
  assert.equal(rig.job().sessionId, "revised-09");
  const calls = await rig.api("calls");
  const sent = calls.filter(([action]) => action === "/start").map(([, turn]) => turn);
  assert.deepEqual(sent.map(turn => turn.prompt), [preview.prompt, revised.prompt]);
  assert.ok(calls.filter(([action]) => action === "/status").every(([, body]) =>
    ["upstream-07", "revised-09"].includes(body.id)));
  await rig.api("finish", { id: "revised-09" });
  await rig.harness.dispatcher.status(owner, preview.jobId);
  await rig.hub.drain();
  assert.equal(rig.job().state, "reviewed");
  assert.equal(rig.reviews.length, 1);
  assert.ok(rig.reviews[0].includes("Independent fact from revised-09"));
});

test("rejection and interrupted authorization never submit, poll or leak an unapproved turn", async t => {
  const rig = await fixture(t, true, "native");
  await rig.send("  不发送\n" + "😀".repeat(470));
  assert.equal(JSON.parse(rig.shown[0].args).prompt, "  不发送\n" + "😀".repeat(470));
  await rig.decide(rig.shown[0].id, false);
  assert.equal(rig.job().state, "rejected");
  await rig.send(original);
  assert.equal(JSON.parse(rig.shown.at(-1).args).prompt, original);
  rig.store.db.exec("UPDATE pending_gates SET state='running' WHERE state='pending'");
  await rig.stop();
  await rig.start();
  assert.equal(rig.job().state, "uncertain");
  assert.deepEqual(await rig.api("calls"), []);
  assert.equal(rig.reviews.length, 0);
});

test("a host waiting_gate receipt is bound to its gate and never used as a remote ID", async t => {
  const rig = await fixture(t, true, "host");
  await rig.send(original);
  const first = rig.shown[0];
  assert.equal(rig.job().state, "waiting_gate");
  assert.equal(rig.job().gateId, first.id);
  assert.equal(JSON.parse(first.args).prompt, original);
  await rig.stop();
  await rig.start();
  await rig.decide(first.id, false);
  assert.equal(rig.job().state, "rejected");
  assert.deepEqual(await rig.api("calls"), []);
  await rig.send(correction);
  const last = rig.shown.at(-1);
  await rig.decide(last.id, true);
  assert.equal(rig.job().state, "remote");
  assert.equal(rig.job().sessionId, "upstream-07");
  await rig.send("reject this edit");
  assert.equal(JSON.parse(rig.shown.at(-1).args).sessionId, "upstream-07");
  await rig.decide(rig.shown.at(-1).id, false);
  assert.equal(rig.job().state, "remote");
  assert.equal(rig.job().sessionId, "upstream-07");
  assert.equal(rig.job().original, correction);
  await rig.api("finish", { id: "upstream-07" });
  await rig.harness.dispatcher.status(owner, rig.job().id);
  await rig.hub.drain();
  const calls = await rig.api("calls");
  assert.equal(calls.filter(([a]) => a === "/start").length, 1);
  assert.equal(calls.filter(([a]) => a === "/status").length, 1);
  assert.equal(rig.job().state, "reviewed");
});

test("a host approval with no actual remote session stays uncertain", async t => {
  const rig = await fixture(t, true, "no-receipt");
  await rig.send(original);
  await rig.decide(rig.shown[0].id, true);
  assert.equal(rig.job().state, "uncertain");
  assert.deepEqual(await rig.api("calls"), []);
});

test("a completed turn cannot pass off an approval ID as a remote task", async t => {
  const rig = await fixture(t, true, "bad-session");
  await rig.send(original);
  await rig.decide(rig.shown[0].id, true);
  assert.equal(rig.job().state, "uncertain");
  assert.equal(rig.job().sessionId, "");
  assert.deepEqual(await rig.api("calls"), []);
  assert.equal(rig.reviews.length, 0);
});

test("restart repairs a legacy remote job whose session was a rejected local gate", async t => {
  const rig = await fixture(t, true, "host");
  await rig.send(original);
  const gateId = rig.shown[0].id;
  const result = { status: "waiting_gate", sessionId: gateId, reply: "pending" };
  rig.store.db.prepare("UPDATE worker_jobs SET state='remote',gateId=NULL,sessionId=?,delivery=?")
    .run(gateId, JSON.stringify({ result, evidence: [] }));
  await rig.harness.gates.decide(owner.threadId, gateId, false, owner.userId);
  rig.store.db.exec("ALTER TABLE worker_jobs DROP COLUMN outbound");
  await rig.stop();
  await rig.start();
  assert.equal(rig.job().state, "rejected");
  assert.equal(rig.job().sessionId, "");
  assert.deepEqual(await rig.api("calls"), []);
});

test("a changed worker policy invalidates approval even when the gate survived restart", async t => {
  const rig = await fixture(t, true, "native");
  await rig.stop();
  await rig.start({ constraints: "Read only" });
  await rig.send(original);
  const gate = rig.shown[0];
  assert.equal(JSON.parse(gate.args).prompt, "Read only\n" + original);
  await rig.stop();
  await rig.start({ constraints: "Changed" });
  await rig.decide(gate.id, true);
  assert.equal(rig.job().state, "uncertain");
  assert.deepEqual(await rig.api("calls"), []);
});
