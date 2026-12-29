import assert from "node:assert/strict";
import { fork } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import agent, { demo } from "./digest.mjs";

const dir = mkdtempSync(join(tmpdir(), "axon-digest-"));
const authToken = randomUUID(), workerId = "library-worker";
const signal = AbortSignal.timeout(15000);
const messages = [], running = [];
demo.on("running", id => running.push(id));
let router, worker, seq = 0;

async function boot(prior = null) {
  router = fork(new URL("../dist/cli/index.js", import.meta.url), [
    "router", "start", "--db", join(dir, "library.db"), "--port", "0", "--allow-worker", workerId,
    "--super-agent", fileURLToPath(new URL("./digest.mjs", import.meta.url)),
  ], { stdio: ["ignore", "pipe", "inherit", "ipc"],
    env: { ...process.env, AXON_TOKEN: authToken, CATALOG_ASSESSMENT: JSON.stringify(prior) } });
  router.on("message", m => messages.push(m));
  const [line] = await once(createInterface({ input: router.stdout }), "line", { signal });
  const { event, url } = JSON.parse(line);
  assert.equal(event, "router_started");
  return url;
}
async function stop(reason) {
  if (!router || router.exitCode !== null || router.signalCode) return;
  const closed = once(router, "exit");
  router.kill(reason);
  await closed;
}
async function until(check) {
  let match;
  while (!(match = await check())) await delay(15, undefined, { signal });
  return match;
}
async function call(op, fields = {}) {
  const id = ++seq;
  router.send({ seq: id, op, ...fields });
  return (await until(() => messages.find(m => m.seq === id))).result;
}
const request = (id, conversationRef, text) =>
  ({ id, conversationRef, text, kind: "request", occurredAt: new Date().toISOString() });
const submit = message => call("submit", { message });
const lookup = message => call("lookup", { message });
const report = ({ conversationRef, taskId }) => call("report", { conversationRef, taskId });
const digestFor = ref => until(() => messages.find(m => m.digest?.conversationRef === ref)?.digest);

try {
  await boot();
  assert.equal((await submit({ ...request("note", "A", "Catalog updated"), kind: "observation" })).disposition, "observed");
  const list = request("one", "A", "List books"), hours = request("two", "B", "Closing time");
  const interrupted = ++seq;
  router.send({ seq: interrupted, op: "submit", message: list });
  const { assessment } = await until(() => messages.find(m => m.assessment));
  const pending = await lookup(list);
  assert.equal(pending.stage, "received");
  assert.equal(pending.taskId, undefined);
  const b = await submit(hours);
  assert.equal(b.stage, "routed");
  await stop("SIGKILL");
  assert.ok(!messages.some(m => m.seq === interrupted));
  console.log("A received. B routed while A awaited assessment.");

  const routerUrl = await boot(assessment);
  const first = await until(async () => {
    const result = await lookup(list);
    return result.stage === "routed" && result.taskId;
  });
  assert.equal((await lookup(hours)).taskId, b.taskId);
  assert.deepEqual(messages.filter(m => m.recovered).map(m => m.recovered), [assessment.view.eventId]);
  console.log("Router restarted. A routed from the saved assessment.");

  const count = request("three", "A", "Count books"), title = request("four", "A", "Find a title");
  const [second, third] = await Promise.all([submit(count), submit(title)]);
  const aTasks = [first, second.taskId, third.taskId];
  worker = agent.worker({ workerId, routerUrl, authToken, autoReconnect: false });
  await worker.connect();
  await until(() => running.length === 4);
  assert.deepEqual([...running].sort(), [...aTasks, b.taskId].sort());
  const replay = await submit(list);
  assert.equal(replay.disposition, "duplicate");
  assert.equal(replay.taskId, first);
  assert.equal((await submit({ ...list, text: "Count books" })).taskId, undefined);
  console.log("Four jobs running. Identical replay reused the original task.");

  const { reply } = await until(() => messages.find(m => m.reply));
  assert.equal(reply.kind, "needs_input");
  assert.equal(reply.taskId, third.taskId);
  assert.equal(reply.conversationRef, "A");
  console.log("A > " + reply.prompt);
  const answer = { ...request("five", "A", "17"), kind: "correction", replyTo: title.id };
  assert.equal((await submit(answer)).taskId, third.taskId);
  console.log("A < " + answer.text);
  demo.emit("finish");

  const other = await digestFor("B");
  assert.deepEqual(other.items.map(i => i.taskId), [b.taskId]);
  for (const taskId of aTasks) await until(async () => (await report({ conversationRef: "A", taskId }))?.state === "ready");
  assert.ok(!messages.some(m => m.digest?.conversationRef === "A"));
  console.log("B > " + other.summary);
  console.log("A is busy. Three verified reports held.");
  await call("free");
  const combined = await digestFor("A");
  assert.deepEqual(combined.items.map(i => i.taskId).sort(), aTasks.sort());
  console.log("A > " + combined.summary);

  // Consult the transport transcript without delivering a second time.
  const { probe } = await until(() => messages.find(m => m.probe));
  assert.equal((await report(combined.items[0])).state, "unknown");
  router.send({ seq: ++seq, op: "proof", deliveryId: probe, received: messages.some(m => m.digest?.deliveryId === probe) });
  await until(async () => (await report(combined.items[0]))?.state === "sent");
  assert.deepEqual(messages.filter(m => m.probe).map(m => m.probe), [combined.deliveryId]);
  console.log("Lost receipt confirmed by lookup. No digest resent.");
  for (const digest of [other, combined]) {
    assert.ok(Array.from(digest.summary).length <= 450);
    for (const item of digest.items) {
      assert.equal(item.conversationRef, digest.conversationRef);
      const full = await report(item);
      assert.equal(full.state, "sent");
      assert.equal(full.deliveryId, item.deliveryId);
      assert.equal(full.digestId, digest.deliveryId);
      const { artifacts } = await fetch(routerUrl + "/api/v1/tasks/" + item.taskId, {
        headers: { authorization: "Bearer " + authToken }, signal,
      }).then(r => r.json());
      assert.equal(full.conclusion, decodeURIComponent(artifacts[0].uri.split(",")[1]));
      if (item.taskId === first) assert.equal(Array.from(full.conclusion).length, 799);
    }
  }
  assert.equal(await report({ conversationRef: "B", taskId: first }), undefined);
  console.log("Four full reports retrieved. All 799 catalog characters preserved.");
  assert.equal((await submit(list)).taskId, first);
  await call("revoke");
  assert.equal((await lookup(list)).taskId, undefined);
  assert.equal(await report({ conversationRef: "A", taskId: first }), undefined);
  assert.deepEqual(messages.filter(m => m.assessment).map(m => m.assessment.view.text).sort(),
    [list, hours, count, title].map(m => m.text).sort());
  assert.equal(messages.filter(m => m.digest).length, 2);
  assert.equal(messages.filter(m => m.reply).length, 1);
  assert.equal(running.length, 4);
  console.log("Access revoked. Receipt and report withheld.");
} finally {
  await worker?.stop();
  await stop("SIGTERM");
  rmSync(dir, { recursive: true, force: true });
}
