import assert from "node:assert/strict";
import { fork } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdirSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";

const dir = mkdtempSync(join(tmpdir(), "axon-slots-"));
const AXON_TOKEN = randomUUID(), signal = AbortSignal.timeout(15000);
/** @typedef {{event:string, value:string, deliveryId?:string, id?:string}} Observation */
/** @type {Observation[]} */
const observations = [];
/** @param {Observation} message */
const record = message => observations.push(message);
/** @param {string} event */
const all = event => observations.filter(m => m.event === event);
/** @param {string} event */
async function wait(event, count = 1) {
  while (all(event).length < count) await delay(10, undefined, { signal });
  return all(event)[count - 1];
}

/** @type {import("node:child_process").ChildProcess | undefined} */
let router;
/** @type {import("node:child_process").ChildProcess | undefined} */
let worker;
async function boot() {
  router = fork(new URL("../dist/cli/index.js", import.meta.url), [
    "router", "start", "--db", "library.db", "--port", "0", "--allow-worker", "library",
    "--super-agent", fileURLToPath(new URL("./slots-host.mjs", import.meta.url)),
  ], { cwd: dir, execArgv: [], stdio: ["ignore", "pipe", "inherit", "ipc"], env: { AXON_TOKEN, LIBRARY_READER: "reader" } });
  router.on("message", record);
  assert.ok(router.stdout);
  const [line] = await once(createInterface({ input: router.stdout }), "line", { signal });
  const { event, url } = JSON.parse(line);
  assert.equal(event, "router_started");
  const next = all("connected").length + 1;
  worker = fork(new URL("./slots-worker.mjs", import.meta.url), [url], {
    cwd: join(dir, "worker"), execArgv: [], stdio: ["ignore", "ignore", "inherit", "ipc"],
    env: { AXON_TOKEN, LIBRARY_WORKER: "yes" },
  });
  worker.on("message", record);
  await wait("connected", next);
}
async function shutdown() {
  for (const child of [worker, router]) {
    if (!child || child.exitCode !== null || child.signalCode) continue;
    const closed = once(child, "exit");
    child.kill(child === worker ? "SIGKILL" : "SIGTERM");
    await closed;
  }
}

/** @param {string} id @param {string} text @param {string} expected @param {string} [inReplyTo] */
async function send(id, text, expected, inReplyTo) {
  const next = all("receipt").length + 1;
  assert.ok(router?.connected);
  router.send({ id, text, occurredAt: new Date().toISOString(), inReplyTo });
  const receipt = await wait("receipt", next);
  assert.equal(receipt.id, id);
  assert.equal(receipt.value, expected);
}
/** @param {string} letters */
async function ask(letters) {
  for (const letter of letters) {
    const next = all("needs_input").length + 1;
    await send(letter, "Shelf " + letter, "accepted");
    assert.equal((await wait("needs_input", next)).value, "Title for Shelf " + letter + "?");
  }
}
/** @param {string} letter */
async function answer(letter) {
  const question = all("needs_input").find(q => q.value === "Title for Shelf " + letter + "?");
  assert.ok(question?.deliveryId);
  await send("answer-" + letter, "List " + letter, "accepted_follow_up", question.deliveryId);
}

try {
  mkdirSync(join(dir, "worker"));
  await boot();
  await ask("ABCD");
  await send("hours", "Hours?", "accepted");
  assert.equal((await wait("result_ready")).value, "Open 9–5");
  assert.equal(all("resume").length, 0);
  console.log("Four suspended questions. Fifth job finished before any answer.");

  await ask("EFGH");
  await answer("A");
  await send("before", "Progress?", "ambiguous");
  assert.equal(all("resume").length, 0);
  await shutdown();
  await boot();

  // Check that an ordinary live wait was restored while A's answer was queued.
  await send("after", "Progress?", "ambiguous");
  const menu = await wait("choose", 2);
  const position = /^(\d+)\. Shelf H$/m.exec(menu.value);
  assert.ok(position && menu.deliveryId);
  await send("select", position[1], "observed", menu.deliveryId);
  assert.match((await wait("progress")).value, /waiting for input\nTitle for Shelf H\?/);
  assert.equal(all("resume").length, 0);
  console.log("Four ordinary waits. Shelf A's answer stayed queued across restart.");

  await answer("E");
  await wait("result_ready", 3);
  assert.deepEqual(all("resume").map(m => m.value), ["Shelf E", "Shelf A"]);
  for (const letter of "FGHBCD") {
    const next = all("result_ready").length + 1;
    await answer(letter);
    await wait("result_ready", next);
  }
  await shutdown();

  const shelves = [..."ABCDEFGH"].map(letter => "Shelf " + letter);
  for (const event of ["plan", "start", "verify"]) {
    assert.deepEqual(all(event).map(m => m.value).sort(), ["Hours?", ...shelves]);
  }
  assert.deepEqual(all("resume").map(m => m.value).sort(), shelves);
  assert.equal(all("needs_input").length, 8);
  const counts = [2, 1, 3, 2, 3, 2, 1, 2];
  const reports = shelves.map((s, i) => s + " — List " + s.at(-1) + " (" + counts[i] + ")");
  assert.deepEqual(all("result_ready").map(m => m.value).sort(), ["Open 9–5", ...reports]);
  console.log("8 questions, 8 resumes, 9 verified results. Each delivered once.");
} finally {
  await shutdown();
  rmSync(dir, { recursive: true, force: true });
}
