import assert from "node:assert/strict";
import { fork } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { observationSnapshotId } from "axon/sdk";
import { once } from "node:events";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";

const dir = mkdtempSync(join(tmpdir(), "axon-reconfirm-"));
const AXON_TOKEN = randomUUID(), signal = AbortSignal.timeout(15000);
/** @typedef {import("node:child_process").ChildProcess} Child */
/** @typedef {Parameters<import("axon/sdk").AgentTransferInbox["confirm"]>[0]} Click */
/** @type {Child | undefined} */
let router;
/** @type {Child | undefined} */
let worker;
let url = "", taskId = "";
/** @typedef {{event:string, value?:unknown}} FixtureEvent */
/** @type {FixtureEvent[]} */
const events = [];
/** @param {FixtureEvent} event */
const record = event => events.push(event);
/** @param {string} event */
const all = event => events.filter(m => m.event === event);
/** @param {string} event @param {number} count */
async function wait(event, count) {
  while (all(event).length < count) await delay(10, undefined, { signal });
  return all(event)[count - 1].value;
}
/** @param {Child | undefined} child */
async function stop(child) {
  if (!child || child.exitCode !== null || child.signalCode) return;
  const closed = once(child, "exit");
  child.kill("SIGKILL");
  await closed;
}
async function boot() {
  router = fork(new URL("../dist/cli/index.js", import.meta.url), [
    "router", "start", "--db", "ci.db", "--port", "0", "--allow-worker", "primary", "--allow-worker", "spare",
    "--source", "ci", "--super-agent", fileURLToPath(new URL("./reconfirm-host.mjs", import.meta.url)),
  ], { cwd: join(dir, "host"), execArgv: [], env: { AXON_TOKEN }, stdio: ["ignore", "pipe", "inherit", "ipc"] });
  router.on("message", record);
  assert.ok(router.stdout);
  const [line] = await once(createInterface({ input: router.stdout }), "line", { signal });
  const start = JSON.parse(line);
  assert.equal(start.event, "router_started");
  url = start.url;
}
/** @param {"primary"|"spare"} workerId */
async function connect(workerId) {
  const next = all("connected").length + 1;
  worker = fork(new URL("./reconfirm-worker.mjs", import.meta.url), [workerId, url], {
    cwd: join(dir, workerId), execArgv: [], env: { AXON_TOKEN }, stdio: ["ignore", "ignore", "inherit", "ipc"],
  });
  worker.on("message", record);
  const expected = observationSnapshotId("release", createHash("sha256").update("v2.4.1").digest("hex"));
  assert.equal(await wait("connected", next), expected);
}
async function restart() {
  await stop(worker);
  await stop(router);
  await boot();
  await connect("spare");
}
const principal = { actorId: "reader", verified: true }, conversationRef = "desk";
const original = { id: "ask", principal, conversationRef, kind: "request",
  follow: { source: "ci", thread: "release" },
  text: "Check the release after CI", occurredAt: new Date().toISOString() };
/** @typedef {{request:string, edit:import("axon/sdk").AgentReceipt, lookupEdit:import("axon/sdk").AgentReceipt,
 * menu:import("axon/sdk").AgentReceipt, amend:import("axon/sdk").AgentReceipt,
 * observe:NonNullable<ReturnType<import("axon/sdk").AgentInbox["observe"]>>,
 * fact:boolean, inspect:string, confirm:boolean,
 * lookup:ReturnType<import("axon/sdk").AgentTransferInbox["lookup"]>, report:import("axon/sdk").AgentReport}} Replies */
/** @template {keyof Replies} K @param {K} op @param {object} [args] @returns {Promise<Replies[K]>} */
async function call(op, args = {}) {
  assert.ok(router?.connected);
  const next = all("response").length + 1;
  router.send({ op, original, taskId, ...args });
  return /** @type {Promise<Replies[K]>} */ (wait("response", next));
}
// Simulate an explicit click on the inspected version. Persist that exact
// action across Router restarts so replay never obtains a refreshed permit.
/** @param {number} inputVersion @param {string} id @returns {Promise<Click>} */
async function click(inputVersion, id) {
  const version = await call("inspect", { version: inputVersion });
  assert.match(version, /^[a-f0-9]{64}$/);
  return { taskId, principal, conversationRef, inputVersion, fromWorkerId: "primary", toWorkerId: "spare",
    version, id, occurredAt: new Date().toISOString() };
}
try {
  for (const name of ["host", "primary", "spare"]) {
    mkdirSync(join(dir, name));
    writeFileSync(join(dir, name, "release.txt"), "v2.4.1", { mode: 0o444 });
  }
  await boot();
  taskId = await call("request");
  assert.ok(taskId);
  await connect("primary");
  await wait("parked", 1);
  while ((await call("observe"))?.waitingFor !== "observation") signal.throwIfAborted();
  await stop(worker);
  await call("fact", { revision: 7, text: "failed 11111111" });
  const correction = { id: "edit1", text: "Only report a passing build", occurredAt: new Date().toISOString() };
  assert.equal((await call("edit", correction)).taskId, taskId);
  const prior = await call("lookupEdit", correction);
  assert.equal(prior.taskId, taskId);
  assert.equal(prior.inputVersion, 3);
  assert.equal(prior.amendment, "routed");
  await connect("spare");
  const first = await click(3, "transfer");
  assert.equal(await call("confirm", { action: first }), true);
  const selected = (await call("observe")).task.activeAttemptId;
  // Choosing the request records the edit. It cannot consent to running the new words.
  await call("menu", { id: "edit2", text: "Only give me the version and short passing commit; no links" });
  const menu = /** @type {{id:string,labels:string[]}} */ (await wait("menu", 1));
  assert.deepEqual(menu.labels, ["Request A · v3"]);
  /** @type {import("axon/sdk").AmendmentAction} */
  const amendment = { id: "amend-click", kind: "amend", principal, conversationRef, confirmed: true,
    label: menu.labels[0], inReplyTo: menu.id, occurredAt: new Date().toISOString() };
  const edit = await call("amend", { amendment });
  assert.equal(edit.disposition, "accepted_follow_up");
  assert.equal(edit.taskId, taskId);
  assert.equal((await call("observe")).waitingFor, "reconfirmation");
  assert.equal(await call("lookup", { action: first }), "reconfirmation_required");
  console.log("v4 needs confirmation. No work released.");

  await restart();
  assert.deepEqual(await call("lookupEdit", correction), prior);
  assert.equal((await call("amend", { amendment })).disposition, "duplicate");
  assert.equal((await call("observe")).task.inputVersion, 4);
  assert.equal(await call("confirm", { action: first }), false);
  const action = await click(4, "approve-correction");
  assert.equal(await call("confirm", { action: { ...action, id: amendment.id } }), false);
  assert.equal(await call("confirm", { action }), true);
  assert.equal(await call("confirm", { action }), false);
  assert.equal(await call("lookup", { action: first }), "superseded");
  assert.equal((await call("observe")).waitingFor, "observation");

  await restart();
  assert.equal(await call("lookup", { action }), "selected");
  assert.equal(await call("confirm", { action }), false);
  assert.equal((await call("observe")).task.activeAttemptId, selected);
  assert.equal(all("resumed").length, 0);
  assert.equal(all("delivered").length, 0);
  console.log("Confirmed once. Waiting for a newer passing build.");
  const latest = { revision: 8, text: "pass 9ab317f2" };
  await call("fact", latest);
  assert.equal(await wait("delivered", 1), "v2.4.1 9ab317f");
  assert.equal((await call("report")).state, "sent");
  await restart();
  await call("fact", latest);
  assert.equal(await call("confirm", { action }), false);
  assert.equal(await call("lookup", { action }), "processed");
  assert.equal(await call("lookup", { action: first }), "superseded");
  const report = await call("report");
  assert.equal(report.taskId, taskId);
  assert.equal(report.inputVersion, 5);
  assert.equal(report.conclusion, "v2.4.1 9ab317f");
  assert.equal(all("parked").length, 1);
  assert.deepEqual(all("resumed").map(m => m.value), [5]);
  assert.deepEqual(all("verified").map(m => m.value), [true]);
  assert.equal(all("delivered").length, 1);
  console.log("v5 verified and delivered once. " + report.conclusion);
} finally {
  await stop(worker);
  await stop(router);
  rmSync(dir, { recursive: true, force: true });
}
