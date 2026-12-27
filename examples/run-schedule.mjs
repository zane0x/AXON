// Installed consumer. All evidence comes from the public SDK, CLI and local callbacks.
import assert from "node:assert/strict";
import { fork, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";

const cwd = mkdtempSync(join(tmpdir(), "axon-schedule-"));
const cli = resolve(process.argv[2] ?? "node_modules/.bin/axon");
const AXON_TOKEN = randomUUID(), signal = AbortSignal.timeout(30_000);
/** @typedef {{event:string, room?:string, version?:number, disposition?:string, withdrawal?:string,
 * aborted?:boolean, processed?:number, verified?:number, delivery?:string, text?:string, inputs?:string[]}} Event */
/** @type {Event[]} */
const events = [];
/** @param {Event} entry */
const record = entry => events.push(entry);
/** @param {string} event @param {string} [room] */
const seen = (event, room) => events.filter(e => e.event === event && e.room === room);
/** @param {string} [room] */
function simultaneous(room) {
  let current = 0, peak = 0;
  for (const event of events) {
    if (room && event.room !== room) continue;
    if (event.event === "invoke") peak = Math.max(peak, ++current);
    if (event.event === "settled") current--;
  }
  assert.equal(current, 0);
  return peak;
}
/** @param {string} event @param {string} [room] @param {number} [index] */
async function wait(event, room, index = 0) {
  while (!seen(event, room)[index]) await delay(2, undefined, { signal });
  return seen(event, room)[index];
}
/** @type {import("node:child_process").ChildProcess | undefined} */
let router;
/** @type {import("node:child_process").ChildProcess | undefined} */
let worker;
async function stop() {
  for (const child of [worker, router]) {
    if (!child || child.exitCode !== null || child.signalCode) continue;
    const closed = once(child, "exit");
    child.kill("SIGKILL");
    await closed;
  }
}
async function boot() {
  router = spawn(cli, ["router", "start", "--db", "work.db", "--port", "0", "--allow-worker", "api",
    "--super-agent", fileURLToPath(new URL("./schedule-host.mjs", import.meta.url))], {
    cwd, stdio: ["ignore", "pipe", "inherit", "ipc"], env: { AXON_TOKEN, API_READER: "pat", PATH: process.env.PATH },
  });
  router.on("message", record);
  assert.ok(router.stdout);
  const [line] = await once(createInterface({ input: router.stdout }), "line", { signal });
  const { event, url } = JSON.parse(line);
  assert.equal(event, "router_started");
  return String(url);
}
/** @param {string} url */
async function connect(url) {
  const index = seen("connected").length;
  worker = fork(new URL("./schedule-worker.mjs", import.meta.url), [url], {
    cwd, execArgv: [], env: { AXON_TOKEN }, stdio: ["ignore", "ignore", "inherit", "ipc"],
  });
  worker.on("message", record);
  await wait("connected", undefined, index);
}

/** @param {string} room @param {object} [message] @param {boolean} [check] */
async function send(room, message, check = false) {
  const event = message ? "receipt" : "status", next = seen(event, room).length;
  assert.ok(router?.connected);
  router.send({ room, message, check });
  return wait(event, room, next);
}
/** @param {string} room @param {string[]} edits */
function scenario(room, edits = []) {
  const inputs = ["List APIs in " + room, ...edits], id = randomUUID();
  /** @type {number[]} */
  const processed = [];
  /** @param {number} version @param {boolean} [online] */
  async function post(version, online = true) {
    const fields = version === 1 ? { kind: "request", id } : { kind: "correction", id: randomUUID(), replyTo: id };
    const receipt = await send(room, { ...fields, text: inputs[version - 1], occurredAt: new Date().toISOString() });
    assert.equal(receipt.disposition, version === 1 ? "accepted" : "accepted_follow_up");
    if (!online) return;
    // Inspect each version before sending the next. An admission alone says
    // nothing about the matching processed Worker acknowledgement.
    while ((await send(room)).processed !== version) signal.throwIfAborted();
    processed.push(version);
  }
  async function withdraw() {
    const action = { id: randomUUID(), kind: "withdraw", replyTo: id, occurredAt: new Date().toISOString() };
    assert.equal((await send(room, action)).disposition, "accepted");
    while ((await send(room, action, true)).withdrawal !== "stopped") signal.throwIfAborted();
  }
  /** @param {number[]} plans @param {number[]} [runs] */
  async function check(plans, runs = plans) {
    const stopped = room === "withdrawn";
    let status;
    if (!stopped) {
      await wait("digest", room);
      do { status = await send(room); } while (status.delivery !== "sent");
      assert.equal(status.verified, inputs.length);
      assert.equal(status.processed, inputs.length);
      assert.deepEqual(seen("verify", room).map(e => e.inputs), [inputs]);
    }
    const admitted = seen("receipt", room).filter(e => e.disposition === "accepted_follow_up" ||
      (e.disposition === "accepted" && !e.withdrawal)).length;
    const proposed = seen("invoke", room).map(e => e.version), settled = seen("settled", room);
    const executed = seen("execute", room).map(e => e.version);
    assert.equal(admitted, inputs.length);
    assert.deepEqual(proposed, plans);
    assert.deepEqual(settled.map(e => e.version), plans);
    assert.deepEqual(executed, runs);
    assert.equal(seen("assess", room).length, 1);
    assert.equal(seen("digest", room).length, stopped ? 0 : 1);
    const peak = simultaneous(room);
    assert.equal(peak, 1);
    console.log(room, JSON.stringify({ admitted, processed: processed.length ? processed : [status?.processed],
      invoked: proposed.length, peak, settled: settled.length, settledAfterAbort: settled.filter(e => e.aborted).length,
      invokedVersions: proposed, executed, verified: status?.verified, delivered: seen("digest", room).length,
      answer: status?.text, stopped }));
  }
  return { post, withdraw, check };
}

try {
  const recovered = scenario("recovered", ["Exclude legacy"]);
  await boot();
  await recovered.post(1, false);
  await recovered.post(2, false);
  await stop();
  await connect(await boot());
  await recovered.check([2]); // Only v2 was ever assigned.

  const burst = scenario("burst", ["Exclude draft", "Sort ascending", "Exclude legacy", "Use exact names", "Return count only"]);
  await burst.post(1);
  await wait("execute", "burst");
  for (let version = 2; version <= 6; version++) await burst.post(version);
  assert.equal(seen("invoke", "burst").length, 1);
  await burst.check([1, 6]);

  const late = scenario("late", ["Exclude draft"]), single = scenario("single");
  await late.post(1);
  await wait("invoke", "late");
  await late.post(2);
  await wait("abort", "late");
  await single.post(1);
  await single.check([1]);
  await delay(260); // Past the quiet window, with v1 still unsettled.
  assert.equal(seen("invoke", "late").length, 1);
  assert.equal(seen("settled", "late").length, 0);
  worker?.send("release");
  await late.check([1, 2], [2]);
  assert.equal(seen("settled", "late")[0].aborted, true);

  const withdrawn = scenario("withdrawn", ["Exclude draft"]);
  await withdrawn.post(1);
  await wait("execute", "withdrawn");
  await withdrawn.post(2);
  await withdrawn.withdraw();

  const stream = scenario("stream", ["Exclude draft", "Sort ascending", "Exclude legacy", "Use exact names",
    "Keep public only", "Exclude find", "Return count only"]);
  await stream.post(1);
  await wait("execute", "stream");
  // Five gaps of 100 ms and one of 160 ms. None supplies 220 ms of quiet.
  const start = performance.now();
  for (let v = 2; v <= 8; v++) {
    const at = v === 8 ? 660 : (v - 2) * 100;
    await delay(Math.max(0, start + at - performance.now()));
    await stream.post(v);
  }
  await stream.check([1, 7, 8]);
  await withdrawn.check([1]);
  assert.equal(seen("verify", "withdrawn").length, 0);
  assert.equal(events.filter(e => e.event === "digest").length, 5);
  const peak = simultaneous();
  assert.equal(peak, 2);
  console.log("Peak simultaneous planning callbacks across assignments", peak);
} finally {
  await stop();
  rmSync(cwd, { recursive: true, force: true });
}
