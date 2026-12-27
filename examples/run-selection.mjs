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

const dir = mkdtempSync(join(tmpdir(), "axon-selection-"));
const AXON_TOKEN = randomUUID(), signal = AbortSignal.timeout(15000);
/** @type {import("node:child_process").ChildProcess | undefined} */
let router;
/** @type {import("node:child_process").ChildProcess | undefined} */
let worker;
/** @typedef {import("axon/sdk").AgentReport} Report */
/** @typedef {import("axon/sdk").AgentDigestSelection} Button */
/** @typedef {{event:string, text?:string, buttons?:Button[], previous?:import("axon/sdk").AgentPrevious[],
 * receipt?:import("axon/sdk").AgentReceipt, report?:Report}} Observation */
/** @type {Observation[]} */
const observations = [];
/** @param {Observation} message */
const record = message => observations.push(message);
/** @param {string} event */
const all = event => observations.filter(m => m.event === event);
/** @param {string} event @param {number} count */
async function wait(event, count) {
  while (all(event).length < count) await delay(10, undefined, { signal });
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
    "router", "start", "--db", "hours.db", "--port", "0", "--allow-worker", "library",
    "--super-agent", fileURLToPath(new URL("./selection-host.mjs", import.meta.url)),
  ], { cwd: join(dir, "host"), execArgv: [], stdio: ["ignore", "pipe", "inherit", "ipc"],
    env: { AXON_TOKEN, HOURS_READER: "reader" } });
  router.on("message", record);
  assert.ok(router.stdout);
  const [line] = await once(createInterface({ input: router.stdout }), "line", { signal });
  const { event, url } = JSON.parse(line);
  assert.equal(event, "router_started");
  const next = all("connected").length + 1;
  worker = fork(new URL("./selection-worker.mjs", import.meta.url), [url], {
    cwd: join(dir, "worker"), execArgv: [], stdio: ["ignore", "ignore", "inherit", "ipc"],
    env: { AXON_TOKEN, HOURS_WORKER: "yes" },
  });
  worker.on("message", record);
  await wait("connected", next);
}

/** @param {object} command */
async function send(command) {
  assert.ok(router?.connected);
  const next = all("receipt").length + 1;
  router.send(command);
  const { receipt } = await wait("receipt", next);
  assert.ok(receipt);
  return receipt;
}
/** @param {string} taskId @param {string} conversationRef @param {Report["state"]} [state] */
async function report(taskId, conversationRef, state) {
  assert.ok(router?.connected);
  for (;;) {
    const next = all("report").length + 1;
    router.send({ report: taskId, conversationRef });
    const result = (await wait("report", next)).report;
    if (result && (!state || result.state === state)) return result;
    signal.throwIfAborted();
  }
}
/** @param {string} name @param {string} conversationRef @param {Report["state"]} state */
async function opening(name, conversationRef, state) {
  const receipt = await send({ id: name, conversationRef, occurredAt: new Date().toISOString(), text: "When does " + name + " open?" });
  assert.ok(receipt.taskId && receipt.disposition === "accepted");
  return report(receipt.taskId, conversationRef, state);
}
/** @param {object} button @param {string} [conversationRef] */
const click = (button, conversationRef = "desk") => ({ id: randomUUID(), occurredAt: new Date().toISOString(),
  text: "Now check this branch's closing time.", conversationRef, button });

try {
  const hours = [
    { name: "North", opens: "09:00", closes: "18:00" }, { name: "East", opens: "08:30", closes: "17:00" },
    { name: "West", opens: "10:00", closes: "19:30" }, { name: "South", opens: "09:30", closes: "16:00" },
    { name: "Central", opens: "07:00", closes: "20:00" },
  ];
  for (const role of ["host", "worker"]) {
    mkdirSync(join(dir, role));
    writeFileSync(join(dir, role, "hours.json"), JSON.stringify(hours), { mode: 0o444 });
  }
  await boot();
  const north = await opening("North", "desk", "sent");
  router?.send({ busy: true });
  const first = await opening("East", "desk", "ready");
  const second = await opening("West", "desk", "ready");
  router?.send({ busy: false });
  const east = await report(first.taskId, "desk", "sent");
  const west = await report(second.taskId, "desk", "sent");
  const south = await opening("South", "offline", "unknown");
  const central = await opening("Central", "quiet", "ready");
  const originals = [north, east, west, south, central];
  assert.deepEqual(originals.map(r => r.conclusion), hours.map(b => b.name + " opens at " + b.opens + "."));
  const [solo, pair, uncertain] = all("digest");
  assert.deepEqual(all("digest").map(m => m.buttons?.length), [1, 2, 1]);
  assert.ok(solo.buttons && pair.buttons && uncertain.buttons);
  const [eastButton, westButton] = pair.buttons;
  assert.deepEqual([eastButton, westButton], [east, west].map(r => ({ inReplyTo: r.digestId, item: r.deliveryId })));
  assert.ok(pair.text?.includes(east.conclusion) && pair.text.includes(west.conclusion));
  assert.equal(east.digestId, west.digestId);
  assert.notEqual(north.digestId, west.digestId);
  console.log("Five opening reports verified. North sent alone, East and West together, South uncertain, Central held.");

  const bare = { inReplyTo: westButton.inReplyTo };
  for (const invalid of [
    click({ inReplyTo: solo.buttons[0].inReplyTo }), click(bare), { ...click(bare), text: "West" },
    click({ inReplyTo: westButton.item }),
    click({ inReplyTo: solo.buttons[0].inReplyTo, item: westButton.item }), click(westButton, "offline"),
    click(uncertain.buttons[0], "offline"), click({ ...bare, item: central.deliveryId }, "quiet"),
  ]) assert.deepEqual(await send(invalid), { disposition: "denied", reason: "no_current_authority" });
  assert.equal(all("approval").length, 0);

  // Lose the action receipt. The transport keeps the button and the original event, no task ID.
  const reviseWest = click(westButton);
  router?.send({ ...reviseWest, lose: true });
  const westReply = await wait("digest", 4);
  assert.ok(westReply.text?.endsWith("West closes at 19:30."));
  assert.equal(all("plan").length, 6);
  assert.equal(all("approval").length, 1);
  console.log("West closes at 19:30.");

  await boot();
  const recovered = await send({ ...reviseWest, lookup: true });
  assert.ok(recovered.taskId && recovered.disposition === "duplicate");
  assert.deepEqual(await send(reviseWest), recovered);
  assert.equal((await send(click(westButton))).disposition, "denied");
  const westResult = await report(recovered.taskId, "desk", "sent");
  assert.equal(westResult.conclusion, "West closes at 19:30.");
  const reviseEast = click(eastButton);
  const accepted = await send(reviseEast);
  assert.ok(accepted.taskId && accepted.disposition === "accepted");
  const eastResult = await report(accepted.taskId, "desk", "sent");
  assert.equal(eastResult.conclusion, "East closes at 17:00.");
  assert.equal((await send(reviseEast)).taskId, accepted.taskId);
  console.log("After restart, East closes at 17:00.");

  for (const row of originals) {
    const room = row === central ? "quiet" : row === south ? "offline" : "desk";
    assert.deepEqual(await report(row.taskId, room), row);
  }
  await shutdown();
  const results = [...originals, westResult, eastResult];
  assert.equal(new Set(results.map(r => r.taskId)).size, 7);
  assert.deepEqual(all("verify").map(m => m.text), results.map(r => r.conclusion));
  const prior = ["West", "East"].map(name => [{ inputVersion: 1,
    history: [{ inputVersion: 1, kind: "request", input: "When does " + name + " open?" }] }]);
  assert.deepEqual(all("approval").map(m => m.previous), prior);
  for (const event of ["plan", "read"]) {
    assert.deepEqual(all(event).map(m => m.previous), [...originals.map(() => undefined), ...prior]);
  }
  assert.equal(all("proposal").length, 5);
  assert.equal(all("unexpected").length, 0);
  assert.deepEqual(all("digest").map(m => m.buttons?.length), [1, 2, 1, 1, 1]);
  assert.deepEqual(all("digest").flatMap(m => m.buttons),
    results.filter(r => r !== central).map(r => ({ inReplyTo: r.digestId, item: r.deliveryId })));
  console.log("Five originals unchanged. Duplicate actions caused no extra work or delivery.");
} finally {
  await shutdown();
  rmSync(dir, { recursive: true, force: true });
}
