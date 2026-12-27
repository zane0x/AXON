import assert from "node:assert/strict";
import { fork } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";

const dir = mkdtempSync(join(tmpdir(), "axon-wait-"));
const AXON_TOKEN = randomUUID(), signal = AbortSignal.timeout(15000);
let url = "";
/** @typedef {import("node:child_process").ChildProcess} Child */
/** @type {Child | undefined} */
let router;
/** @type {Child | undefined} */
let worker;
/** @typedef {{event:string, text?:string, kind?:string, ok?:boolean, version?:number,
 * waitingFor?:string, attemptId?:string, pendingInput?:boolean, view?:import("axon/sdk").AgentOverview}} Observation */
/** @type {Observation[]} */
const events = [];
/** @param {Observation} message */
const record = message => events.push(message);
/** @param {string} event */
const all = event => events.filter(m => m.event === event);
/** @param {string} event @param {number} count */
async function wait(event, count) {
  while (all(event).length < count) {
    if (signal.aborted) throw Error("Missing " + event + " after " + JSON.stringify(events.slice(-8)));
    await delay(10);
  }
  return all(event)[count - 1];
}

async function boot() {
  router = fork(new URL("../dist/cli/index.js", import.meta.url), [
    "router", "start", "--db", "releases.db", "--port", "0", "--allow-worker", "catalog", "--source", "feed",
    "--super-agent", fileURLToPath(new URL("./wait-host.mjs", import.meta.url)),
  ], { cwd: join(dir, "host"), execArgv: [], stdio: ["ignore", "pipe", "inherit", "ipc"],
    env: { AXON_TOKEN, CHECKLIST_READER: "reader" } });
  router.on("message", record);
  assert.ok(router.stdout);
  const [line] = await once(createInterface({ input: router.stdout }), "line", { signal });
  const start = JSON.parse(line);
  assert.equal(start.event, "router_started");
  url = start.url;
}
async function connect() {
  const next = all("connected").length + 1;
  worker = fork(new URL("./wait-worker.mjs", import.meta.url), [url], {
    cwd: join(dir, "worker"), execArgv: [], stdio: ["ignore", "ignore", "inherit", "ipc"],
    env: { AXON_TOKEN, CHECKLIST_WORKER: "yes", HOLD_COUNTS: "yes" },
  });
  worker.on("message", record);
  await wait("connected", next);
}
/** @param {Child | undefined} child */
async function stop(child) {
  if (!child || child.exitCode !== null || child.signalCode) return;
  const closed = once(child, "exit");
  child.kill(child === worker ? "SIGKILL" : "SIGTERM");
  await closed;
}

/** @param {object} command @param {string} response */
async function call(command, response) {
  const count = all(response).length + 1;
  assert.ok(router?.connected);
  router.send(command);
  return wait(response, count);
}
/** @param {string} id @param {string} text */
const request = (id, text) => ({ id, text, occurredAt: new Date().toISOString() });
/** @param {object} message @param {string} [thread] */
async function submit(message, thread) {
  assert.ok((await call({ op: "request", message, thread }, "receipt")).ok);
}
/** @param {string} name */
const checklist = name => ({ source: "feed", subscriptionKey: name, eventId: "release-" + name,
  kind: "release", occurredAt: new Date().toISOString(), payload: { revision: 2, version: name + ".2" } });
/** @param {{id:string}} message @param {"observation"|"capacity"} expected */
async function checkWait(message, expected) {
  // The test observes private progress. The Worker never polls the feed.
  let view;
  do {
    view = await call({ op: "observe", message }, "observed");
    if (signal.aborted) throw Error("Missing " + expected + " wait for " + message.id);
  } while (view.waitingFor !== expected);
  assert.equal(view.pendingInput, false);
  assert.equal(view.version, expected === "observation" ? 1 : 2);
  assert.ok(view.attemptId);
  assert.equal(view.attemptId, all("park").find(m => m.text === message.id)?.attemptId);
}

try {
  const catalog = { atlas: [["ice"], ["rainMap"]], birch: [["oak", "fir"], ["ash"]],
    cloud: [["fog"], ["fog", "rainMap"]], dune: [["wind"], ["sand"]], ember: [["coal"], ["fire"]] };
  for (const role of ["host", "worker"]) {
    mkdirSync(join(dir, role));
    writeFileSync(join(dir, role, "catalog.json"), JSON.stringify(catalog), { mode: 0o444 });
  }
  const names = ["atlas", "birch", "cloud", "dune"];
  const checks = names.map(name => request(name, "Check " + name + " for rainMap after release"));
  await boot();
  for (const message of checks) await submit(message, message.id);
  await connect();
  await wait("park", 4);
  for (const message of checks) await checkWait(message, "observation");
  const { view } = await call({ op: "overview", message: checks[0] }, "overview");
  assert.ok(view?.state === "ready");
  assert.equal(view.items.length, 4);
  assert.ok(view.items.every(item => item.group === "blocked" && item.reason === "observation"));
  if (process.argv.includes("--overview")) {
    const { describeAgentOverview } = await import("axon/sdk");
    console.log(describeAgentOverview(view));
  }
  assert.equal(all("delivery").length, 0);
  console.log("4 subscribed waits, no human questions.");

  await stop(worker);
  await stop(router);
  await boot();
  await connect();
  for (const message of checks) await checkWait(message, "observation");
  await submit(request("count", "How many modules?"));
  assert.equal((await wait("delivery", 1)).text, "5 modules");
  console.log("Fifth answer verified before any checklist.");

  for (const name of names) await submit(request("count-" + name, "Count " + name + " stable exports"));
  await wait("busy", 4);
  const facts = names.map(checklist);
  for (const fact of facts) await call({ fact }, "emitted");
  await call({ fact: facts[0] }, "emitted");
  for (const message of checks) await checkWait(message, "capacity");
  assert.equal(all("resume").length, 0);
  const denied = { message: checks[3], thread: "dune" };
  assert.ok((await call({ op: "revoke", ...denied }, "revoked")).ok);
  // Bind one more request before dispatch, while all slots are still occupied.
  const extra = request("ember", "Check ember for rainMap after release");
  await submit(extra, extra.id);
  worker?.send("release");
  await wait("delivery", 8);
  assert.deepEqual(all("resume").map(m => m.text).sort(), names.slice(0, 3));
  assert.ok((await call({ op: "drop", ...denied }, "dropped")).ok);
  console.log("4 checklists queued. 3 resumed after capacity returned. 1 revoked.");

  // Lose both processes with a fact accepted while the Worker is offline.
  await wait("park", 5);
  await checkWait(extra, "observation");
  await stop(worker);
  const pending = checklist(extra.id);
  await call({ fact: pending }, "emitted");
  await checkWait(extra, "capacity");
  await stop(router);
  await boot();
  await call({ fact: pending }, "emitted");
  await call({ fact: { ...checklist("dune"), eventId: "later-dune", payload: { revision: 3, version: "dune.2" } } }, "emitted");
  await connect();
  await wait("delivery", 9);
  await stop(worker);
  await stop(router);

  assert.equal(all("plan").length, 10);
  assert.equal(all("park").length, 5);
  assert.equal(all("resume").length, 4);
  for (const run of all("resume")) assert.equal(run.attemptId, all("park").find(m => m.text === run.text)?.attemptId);
  assert.ok(all("delivery").every(m => m.kind === "result_ready"));
  const expected = ["5 modules", "atlas stable exports · 1", "birch stable exports · 2",
    "cloud stable exports · 1", "dune stable exports · 1", "atlas.2 exports rainMap",
    "birch.2 lacks rainMap", "cloud.2 exports rainMap", "ember.2 lacks rainMap"].sort();
  for (const event of ["verify", "delivery"]) assert.deepEqual(all(event).map(m => m.text).sort(), expected);
  console.log("Pending checklist resumed once after restart.");
} finally {
  await stop(worker);
  await stop(router);
  rmSync(dir, { recursive: true, force: true });
}
