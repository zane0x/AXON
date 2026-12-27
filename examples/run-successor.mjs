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

const dir = mkdtempSync(join(tmpdir(), "axon-successor-"));
const AXON_TOKEN = randomUUID(), signal = AbortSignal.timeout(15000);
let routerUrl = "";
/** @type {import("node:child_process").ChildProcess | undefined} */
let router;
/** @type {import("node:child_process").ChildProcess | undefined} */
let worker;
/** @typedef {{event:string, value?:string, taskId?:string, inputVersion?:number, deliveryId?:string,
 * prior?:number, current?:number, receipt?:import("axon/sdk").AgentReceipt, report?:import("axon/sdk").AgentReport}} Observation */
/** @type {Observation[]} */
const observations = [];
/** @param {Observation} message */
const record = message => observations.push(message);
/** @param {string} event */
const all = event => observations.filter(m => m.event === event);
/** @param {string} event @param {number} count */
async function wait(event, count) {
  while (all(event).length < count) {
    if (signal.aborted) throw Error("Missing " + event + " after " + JSON.stringify(observations));
    await delay(10);
  }
  return all(event)[count - 1];
}

async function shutdown() {
  for (const child of [worker, router]) {
    if (!child || child.exitCode !== null || child.signalCode) continue;
    const closed = once(child, "exit");
    child.kill(child === worker ? "SIGKILL" : "SIGTERM");
    await closed;
  }
}
async function boot() {
  await shutdown();
  router = fork(new URL("../dist/cli/index.js", import.meta.url), [
    "router", "start", "--db", "library.db", "--port", "0", "--allow-worker", "catalog",
    "--super-agent", fileURLToPath(new URL("./successor-host.mjs", import.meta.url)),
  ], { cwd: join(dir, "host"), execArgv: [], stdio: ["ignore", "pipe", "inherit", "ipc"],
    env: { AXON_TOKEN, MODULE_READER: "reader" } });
  router.on("message", record);
  assert.ok(router.stdout);
  const [line] = await once(createInterface({ input: router.stdout }), "line", { signal });
  const { event, url } = JSON.parse(line);
  assert.equal(event, "router_started");
  routerUrl = url;
  const next = all("connected").length + 1;
  worker = fork(new URL("./successor-worker.mjs", import.meta.url), [url], {
    cwd: join(dir, "worker"), execArgv: [], stdio: ["ignore", "ignore", "inherit", "ipc"],
    env: { AXON_TOKEN, MODULE_WORKER: "yes" },
  });
  worker.on("message", record);
  await wait("connected", next);
}

/** @param {string} kind @param {string} id @param {object} fields */
const event = (kind, id, fields) => ({ kind, id, occurredAt: new Date().toISOString(), ...fields });
/** @param {object} message */
async function send(message, lookup = false) {
  const next = all("receipt").length + 1;
  assert.ok(router?.connected);
  router.send({ message, lookup });
  const { receipt } = await wait("receipt", next);
  assert.ok(receipt);
  return receipt;
}
/** @param {object} message */
async function blocked(message) {
  const receipt = await send(message);
  assert.ok(["denied", "withheld", "unavailable"].includes(receipt.disposition));
  assert.equal(receipt.taskId, undefined);
}
/** @param {string} kind @param {number} index @param {string} text */
async function reply(kind, index, text) {
  const item = await wait(kind, index);
  assert.equal(item.value, text);
  assert.ok(item.deliveryId && item.taskId);
  console.log("desk > " + item.value);
  return item;
}

// The supervisor compares the private receipt and the independently stored
// artifact. Neither the provider nor the application keeps a task table.
/** @param {Observation} item */
async function sealed(item) {
  const { taskId, deliveryId, inputVersion, value } = item;
  assert.ok(taskId && router?.connected);
  const next = all("report").length + 1;
  router.send({ report: taskId });
  const { report } = await wait("report", next);
  assert.deepEqual(report, { taskId, deliveryId, inputVersion, conclusion: value, state: "sent" });
  const response = await fetch(new URL("/api/v1/tasks/" + encodeURIComponent(taskId), routerUrl), {
    signal, redirect: "error", headers: { authorization: "Bearer " + AXON_TOKEN },
  });
  assert.ok(response.ok);
  const { task, attempts, artifacts } = await response.json();
  assert.equal(task.status, "COMPLETED");
  assert.equal(task.inputVersion, inputVersion);
  assert.equal(attempts.length, 1);
  assert.equal(JSON.parse(attempts[0].verificationJson).status, "verified");
  assert.equal(artifacts.length, 1);
  assert.equal(decodeURIComponent(artifacts[0].uri.split(",")[1]), value);
  return { report, artifacts, result: attempts[0].resultJson, verification: attempts[0].verificationJson };
}

try {
  const fixture = { name: "weather", functions: ["debugLog", "forecast", "testWind", "debugMap", "wind", "testRain"] };
  for (const role of ["host", "worker"]) {
    mkdirSync(join(dir, role));
    writeFileSync(join(dir, role, "module.json"), JSON.stringify(fixture), { mode: 0o444 });
  }
  await boot();
  const original = "List functions excluding debug*.";
  const first = await send(event("request", "list", { text: original }));
  const question = await reply("needs_input", 1, "Which other prefix should I exclude?");
  const answer = await send(event("request", "answer", { text: "test", inReplyTo: question.deliveryId }));
  assert.equal(answer.disposition, "accepted_follow_up");
  assert.equal(answer.taskId, first.taskId);
  const list = await reply("result_ready", 1, "forecast, wind");
  assert.equal(list.inputVersion, 2);
  const before = await sealed(list);

  await boot();
  const fields = { text: "Same filters, only the total.", inReplyTo: list.deliveryId };
  await blocked(event("request", "plain", fields));
  await blocked(event("observation", "passive", fields));
  await blocked(event("revise", "widen", { ...fields, text: "Include private functions too." }));
  const revision = event("revise", "total", fields);
  const accepted = await send(revision);
  assert.equal(accepted.disposition, "accepted");
  const count = await reply("result_ready", 2, "2");
  assert.equal(count.taskId, accepted.taskId);
  assert.notEqual(count.taskId, list.taskId);
  assert.equal(count.inputVersion, 1);
  const second = await sealed(count);

  await boot();
  for (const lookup of [true, false]) {
    const replay = await send(revision, lookup);
    assert.equal(replay.disposition, "duplicate");
    assert.equal(replay.taskId, count.taskId);
  }
  await blocked(event("revise", "late", fields));
  console.log("Replay returned the same task. Late revision blocked.");

  const pick = { text: "Same filters, pick one.", inReplyTo: count.deliveryId };
  assert.equal((await send(event("revise", "pick", pick))).disposition, "accepted");
  const pending = await reply("needs_input", 2, "First or last?");
  const stop = event("withdraw", "stop", { replyTo: "pick" });
  assert.equal((await send(stop)).disposition, "accepted");
  for (;;) {
    const receipt = await send(stop, true);
    assert.equal(receipt.disposition, "duplicate");
    if (receipt.withdrawal === "stopped") break;
    await delay(10, undefined, { signal });
  }
  await boot();
  assert.equal((await send(stop, true)).withdrawal, "stopped");
  await blocked(event("request", "late-answer", { text: "first", inReplyTo: pending.deliveryId }));
  await blocked(event("revise", "retry", pick));
  console.log("Stopped revision stayed closed.");

  await send(event("request", "module", { text: "Which module?" }));
  await reply("result_ready", 3, "weather");
  assert.deepEqual(await sealed(list), before);
  assert.deepEqual(await sealed(count), second);
  await shutdown();
  assert.deepEqual(all("proposal").map(m => m.value), [original, "Which module?"]);
  assert.deepEqual(all("plan").map(m => [m.value, m.prior, m.current]), [
    ["List filtered functions", 0, 1], ["Count filtered functions", 1, 1],
    ["Pick one function", 2, 1], ["Identify the module", 0, 1],
  ]);
  assert.equal(all("result_ready").length, 3);
  assert.equal(all("needs_input").length, 2);
  console.log("Original artifact and delivery unchanged.");
} finally {
  await shutdown();
  rmSync(dir, { recursive: true, force: true });
}
