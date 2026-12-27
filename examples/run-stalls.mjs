// Installed, local-only supervisor. The log checks the demo and never supplies reader state.
import assert from "node:assert/strict";
import { fork } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";

const dir = mkdtempSync(join(tmpdir(), "axon-stalls-")), mount = join(dir, "files");
const counts = [1, 2, 3, 4], ownerId = randomUUID(), instanceId = randomUUID();
const env = { AXON_TOKEN: randomUUID(),
  STALL_HASHES: counts.map(n => createHash("sha256").update(String(n)).digest("hex")).join(",") };
const signal = AbortSignal.timeout(15000);
/** @typedef {import("node:child_process").ChildProcess} Child */
/** @typedef {{event:string, taskId?:string, attemptId?:string, activeAttemptId?:string, disposition?:string,
 * status?:string, state?:string, sent?:boolean[], refs?:string[], reads?:number, turns?:number, stall?:number, units?:number}} Event */
/** @type {Child | undefined} */
let router;
/** @type {Child | undefined} */
let worker;
/** @type {Event[]} */
const log = [];
/** @param {Event} item */
const record = item => log.push(item);
/** @param {string} event */
const seen = event => log.filter(m => m.event === event);
/** @param {string} event */
async function wait(event, count = 1) {
  while (seen(event).length < count) await delay(10, undefined, { signal });
  return seen(event)[count - 1];
}
/** @param {string | object} command @param {string} event */
function send(command, event) {
  assert.ok(router?.connected);
  const next = seen(event).length + 1;
  router.send(command);
  return wait(event, next);
}
/** @param {Child | undefined} child */
async function kill(child) {
  if (!child || child.exitCode !== null || child.signalCode) return false;
  const exit = once(child, "exit");
  child.kill("SIGKILL");
  const [code, stopped] = await exit;
  return code === null && stopped === "SIGKILL";
}

const REQUEST_AT = new Date().toISOString();
/** @param {string} instance */
async function boot(instance) {
  router = fork(new URL("../dist/cli/index.js", import.meta.url), [
    "router", "start", "--db", "fair.db", "--port", "0", "--allow-worker", "stalls",
    "--super-agent", fileURLToPath(new URL("./stalls-host.mjs", import.meta.url)),
  ], { cwd: dir, execArgv: [], stdio: ["ignore", "pipe", "inherit", "ipc"],
    env: { ...env, REQUEST_AT, STALL_COUNTS: counts.join(",") } });
  router.on("message", record);
  assert.ok(router.stdout);
  const [line] = await once(createInterface({ input: router.stdout }), "line", { signal });
  const { event, url } = JSON.parse(line);
  assert.equal(event, "router_started");
  const next = seen("connected").length + 1;
  worker = fork(new URL("./stalls-worker.mjs", import.meta.url), [url], {
    cwd: mount, execArgv: [], stdio: ["ignore", "ignore", "inherit", "ipc"],
    env: { ...env, WORKER_INSTANCE: instance, PAUSE_THIRD: instance === ownerId ? "yes" : "" },
  });
  worker.on("message", record);
  await wait("connected", next);
}

try {
  mkdirSync(mount);
  counts.forEach((n, i) => writeFileSync(join(mount, (i + 1) + ".txt"), String(n), { mode: 0o444 }));
  await boot(ownerId);
  const { disposition, taskId } = await send("submit", "receipt");
  assert.equal(disposition, "accepted");
  assert.ok(taskId);
  assert.equal((await wait("read", 3)).stall, 3);
  const { attemptId } = seen("start")[0];
  assert.ok(attemptId);
  assert.deepEqual(await Promise.all([kill(worker), kill(router)]), [true, true]);

  await boot(instanceId);
  assert.deepEqual(await wait("proof"), { event: "proof", ownerId, fenced: false });
  while ((await send("observe", "state")).status !== "UNKNOWN") signal.throwIfAborted();
  const wake = { ownerId, instanceId };
  assert.deepEqual((await send(wake, "wake")).sent, [false, false]);
  const checks = seen("proof").length;
  await send({ exited: ownerId }, "recorded");
  worker?.send("reconnect");
  await wait("reconnected");
  const state = await send("observe", "state");
  assert.equal(state.status, "UNKNOWN");
  assert.equal(state.units, 2);
  assert.equal(state.taskId, taskId);
  assert.equal(state.activeAttemptId, attemptId);
  assert.equal(seen("proof").length, checks);
  assert.equal(seen("start").length, 1);
  assert.equal(seen("read").length, 3);
  assert.equal(seen("proposal").length, 3);
  console.log("Two facts confirmed. The third read was interrupted. Reconnect alone did no work.");

  assert.deepEqual((await send(wake, "wake")).sent, [true, false]);
  await wait("delivery");
  while ((await send({ taskId }, "report")).state !== "sent") signal.throwIfAborted();
  assert.deepEqual(seen("start"), [ownerId, instanceId].map(instanceId => ({ event: "start", taskId, attemptId, instanceId })));
  assert.deepEqual(seen("plan"), [{ event: "plan", taskId }]);
  assert.deepEqual(seen("read").map(e => e.stall), [1, 2, 3, 3, 4]);
  const proposals = seen("proposal");
  assert.deepEqual(proposals.map(e => e.turns), [0, 1, 2, 3, 4]);
  assert.deepEqual(proposals.map(e => e.reads), [0, 1, 2, 4, 5]);
  const refs = proposals[4].refs;
  assert.ok(refs && refs.length === 4 && new Set(refs).size === 4);
  proposals.forEach((e, i) => assert.deepEqual(e.refs, refs.slice(0, i)));
  assert.deepEqual(seen("verify"), [{ event: "verify", taskId, text: "10" }]);
  assert.deepEqual(seen("delivery"), [{ event: "delivery", taskId, attemptId, conclusion: "10" }]);
  console.log("One takeover. Stalls read in order 1, 2, 3, 3, 4. One plan and five proposals.");
  console.log("Total shortage 10. Independently verified and delivered once.");
} finally {
  await Promise.all([kill(worker), kill(router)]);
  rmSync(dir, { recursive: true, force: true });
}
