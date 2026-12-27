import assert from "node:assert/strict";
import { fork } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { EventEmitter, once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import agent, { demo, maxBytes } from "./memory.mjs";

// The parent runs the Worker and simulates a trusted local source. Only the
// CLI Router owns SQLite and verifies reports. No administrator queries.
const dir = mkdtempSync(join(tmpdir(), "axon-memory-"));
const authToken = randomUUID(), workerId = "books-worker";
const signal = AbortSignal.timeout(15000);
const transport = new EventEmitter();
const peaks = {}, reads = [], audits = [], replies = [], late = [], summaries = [];
demo.on("size", (stage, n) => { peaks[stage] = Math.max(peaks[stage] ?? 0, n); });
demo.on("read", read => reads.push(read));
demo.on("summary", state => summaries.push(state));
demo.on("late", taskId => late.push(taskId));
let router, worker;

async function boot() {
  router = fork(new URL("../dist/cli/index.js", import.meta.url), [
    "router", "start", "--db", join(dir, "library.db"), "--port", "0", "--allow-worker", workerId,
    "--super-agent", fileURLToPath(new URL("./memory.mjs", import.meta.url)),
  ], { env: { ...process.env, AXON_TOKEN: authToken }, stdio: ["ignore", "pipe", "inherit", "ipc"] });
  router.on("message", m => {
    if (m.receipt) transport.emit("receipt", m.receipt);
    if (m.audit) {
      audits.push(m.audit);
      demo.emit("size", "verifier", m.audit.bytes);
    }
    if (m.reply) {
      replies.push(m.reply);
      transport.emit("reply", m.reply);
    }
  });
  const [line] = await once(createInterface({ input: router.stdout }), "line", { signal });
  const { event, url: routerUrl } = JSON.parse(line);
  assert.equal(event, "router_started");
  if (worker) worker.setRouterUrl(routerUrl);
  else worker = agent.worker({ workerId, routerUrl, authToken, autoReconnect: false });
  await worker.connect();
}
async function stopRouter() {
  if (!router || router.exitCode !== null || router.signalCode) return;
  const closed = once(router, "exit");
  router.kill("SIGTERM");
  await closed;
}
async function send(command) {
  const receipt = once(transport, "receipt", { signal });
  router.send(command);
  return (await receipt)[0];
}

// Confirm each revision has actually reached execution before amending it.
async function enter(ref, version, text) {
  const started = once(demo, "running", { signal });
  const result = await send({ message: { id: ref + version, conversationRef: ref, text,
    occurredAt: new Date().toISOString(), kind: version === 1 ? "request" : "correction",
    ...(version > 1 && { replyTo: ref + "1" }) } });
  assert.equal(result.disposition, version === 1 ? "accepted" : "accepted_follow_up");
  const [run] = await started;
  assert.equal(run.job.taskId, result.taskId);
  assert.equal(run.job.inputVersion, version);
  assert.equal(run.job.input, text);
  return run;
}
function checkReads(taskId, words, versions) {
  const original = v => ({ inputVersion: v, kind: v === 1 ? "request" : "correction", input: words[v - 1] });
  const stages = reads.filter(read => read.taskId === taskId);
  assert.deepEqual(stages.map(read => read.stage), ["plan", "execute"]);
  for (const { records } of stages) assert.deepEqual(records, versions.map(original));
  const hash = createHash("sha256");
  for (let v = 1; v <= words.length; v++) hash.update(JSON.stringify([v, original(v).kind, words[v - 1]]));
  assert.equal(audits.find(a => a.taskId === taskId).proof, hash.digest("hex"));
}

try {
  await boot();
  const exclusions = new Map([[2, "A"], [19, "C"], [37, "E"]]);
  const words = ["Count the five books. Keep every shelf exclusion when the label changes."];
  const first = await enter("desk", 1, words[0]);
  const { taskId } = first.job;
  let isolated = false;
  for (let v = 2; v <= 37; v++) {
    // Long Unicode labels push the serialized view past the soft and hard limits.
    const text = exclusions.has(v) ? "Exclude shelf " + exclusions.get(v) :
      "Label edition " + v + " " + "📚".repeat(210) + ". Keep every exclusion.";
    words.push(text);
    const { job, attemptId } = await enter("desk", v, text);
    assert.equal(attemptId, first.attemptId);
    assert.equal(job.taskId, taskId);
    if (!isolated && job.memory.omittedThrough >= 2) {
      isolated = true;
      assert.deepEqual(summaries, ["held"]);
      const other = ["Find a book", "Shelf C"];
      const reply = once(transport, "reply", { signal });
      await enter("shelf", 1, other[0]);
      const lookup = await enter("shelf", 2, other[1]);
      const [sky] = await reply;
      assert.equal(sky.conversationRef, "shelf");
      assert.equal(sky.conclusion, "Sky");
      checkReads(lookup.job.taskId, other, [1, 2]);
      console.log("While summarization waited, a separate task recalled its own v2 and returned Sky.");
      demo.emit("release");
    }
    if (v === 26) {
      assert.equal((await job.memory.recall(2)).input, words[1]);
      await send({ revoke: taskId });
      await assert.rejects(() => job.memory.recall(2));
      await send({ revoke: "" });
      console.log("Revocation blocked a second read of v2.");
    }
    if (v === 37) assert.equal((await job.memory.recall(19)).input, words[18]);
  }
  assert.ok(summaries.includes("late") && summaries.includes("failed"));
  assert.equal(replies.length, 1);
  console.log("A delayed brief and later summary failures did not stop the 37 revisions.");

  await worker.disconnect();
  await stopRouter();
  await boot();
  const delivered = once(transport, "reply", { signal });
  words.push("Label final. Keep every exclusion.");
  const final = await enter("desk", 38, words[37]);
  assert.equal(final.attemptId, first.attemptId);
  assert.ok(final.job.memory.omittedThrough >= 19);
  assert.equal(final.job.history[0].inputVersion, final.job.memory.omittedThrough + 1);
  const [answer] = await delivered;
  checkReads(taskId, words, [1, 2, 19, 37, 38]);
  assert.equal(late.filter(id => id === taskId).length, 37);
  assert.equal(audits.length, 2);
  assert.equal(replies.length, 2);
  assert.equal(answer.kind, "result_ready");
  assert.equal(answer.taskId, taskId);
  assert.equal(answer.conversationRef, "desk");
  assert.equal(answer.inputVersion, 38);
  assert.equal(answer.conclusion, "2");
  console.log("After restart the planner and executor recalled exclusions v2, v19 and v37.");
  console.log("The fresh Router checked all 38 originals. All 37 stale results were discarded.");
  for (const stage of ["planner", "executor", "verifier", "summarizer"]) {
    assert.ok(peaks[stage] > 0 && peaks[stage] <= Math.floor(0.95 * maxBytes));
    console.log(stage + " peak UTF-8 JSON bytes " + peaks[stage] + " / " + maxBytes);
  }
  console.log("desk > " + answer.conclusion);
} finally {
  await worker?.stop();
  await stopRouter();
  rmSync(dir, { recursive: true, force: true });
}
