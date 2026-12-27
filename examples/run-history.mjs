// Installed loopback consumer. Only the CLI and public SDK cross the package boundary.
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
import { describeAgentOverview } from "axon/sdk";

const cwd = mkdtempSync(join(tmpdir(), "axon-history-"));
const cli = resolve(process.argv[2] ?? "node_modules/.bin/axon");
const AXON_TOKEN = randomUUID(), signal = AbortSignal.timeout(30_000);
/** @typedef {{event:string, disposition?:string, stage?:string, status?:string, delivery?:string, admitted?:boolean,
 * page?:import("axon/sdk").AgentOverview, detail?:import("axon/sdk").AgentWorkDetail}} Event */
/** @type {import("node:child_process").ChildProcess | undefined} */
let router;
/** @type {import("node:child_process").ChildProcess | undefined} */
let worker;
/** @type {Event[]} */
const log = [];
/** @param {Event} entry */
const record = entry => log.push(entry);
/** @param {string} name */
const seen = name => log.filter(e => e.event === name);
/** @param {string} name @param {number} count */
async function wait(name, count) {
  while (seen(name).length < count) await delay(10, undefined, { signal });
  return seen(name)[count - 1];
}
async function stop() {
  for (const child of [worker, router]) {
    if (!child || child.exitCode !== null || child.signalCode) continue;
    const exited = once(child, "exit");
    child.kill("SIGKILL");
    await exited;
  }
}
async function boot() {
  await stop();
  router = spawn(cli, ["router", "start", "--db", "history.db", "--port", "0", "--allow-worker", "hours",
    "--super-agent", fileURLToPath(new URL("./history-host.mjs", import.meta.url))], {
    cwd, stdio: ["ignore", "pipe", "inherit", "ipc"], env: { PATH: process.env.PATH, AXON_TOKEN, DESK_READER: "pat" },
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
  const count = seen("connected").length;
  worker = fork(new URL("./history-worker.mjs", import.meta.url), [url], {
    cwd, execArgv: [], stdio: ["ignore", "ignore", "inherit", "ipc"], env: { AXON_TOKEN },
  });
  worker.on("message", record);
  await wait("connected", count + 1);
}
/** @param {object} [command] */
async function send(command = {}) {
  assert.ok(router?.connected);
  const next = seen("response").length + 1;
  router.send({ room: "desk", ...command });
  return wait("response", next);
}
/** @param {string} text */
const request = text => ({ id: randomUUID(), kind: "request", text, occurredAt: new Date().toISOString() });
/** @param {string} [room] */
async function page(room = "desk") {
  const { page } = await send({ room });
  assert.ok(page && page.state === "ready");
  return page;
}
const activity = () => log.filter(e => e.event !== "response").map(e => e.event);
const titles = ["Compare opening times", "Library hours", "Pool hours", "Gym hours"];
const reasons = ["execution_failed", "verified", "verification_failed", "execution_failed"];
const messages = titles.map(request);

async function inspect() {
  const before = activity();
  const view = await page();
  assert.equal(view.items.length, 4);
  for (const [i, message] of messages.entries()) {
    const item = view.items.find(row => row.title === message.text);
    assert.equal(item?.reason, reasons[i]);
    assert.ok(item);
    const { detail } = await send({ ref: item.ref });
    assert.ok(detail && detail.reason === item.reason);
    const outcome = ["failed", "verified", "rejected", "failed"][i];
    assert.ok(detail.timeline.some(e => e.kind === "accepted" && e.version === 1));
    assert.ok(detail.timeline.some(e => e.kind === outcome));
    assert.equal(detail.conclusion, i === 1 ? "Open at 9" : undefined);
    assert.equal(detail.delivery, i === 1 ? "sent" : undefined);
    assert.doesNotMatch(JSON.stringify(detail), /Synthetic|Unverified opening|tsk_ret_|attemptId|workerId|error/i);
    const receipt = await send({ message, lookup: true });
    assert.equal(receipt.admitted, true);
    assert.equal(receipt.stage, "routed");
    assert.equal(receipt.disposition, "duplicate");
    assert.equal(receipt.status, undefined);
    assert.equal(receipt.delivery, i === 1 ? "sent" : undefined);
    const replay = await send({ message });
    assert.equal(replay.disposition, "duplicate");
    assert.equal(replay.stage, "routed");
    assert.equal((await send({ message, room: "empty", lookup: true })).admitted, false);
  }
  assert.deepEqual(activity(), before);
  return view;
}

try {
  const url = await boot();
  for (const message of messages) {
    assert.equal((await send({ message })).disposition, "accepted");
    const receipt = await send({ message, lookup: true });
    assert.equal(receipt.status, "OPEN");
    assert.equal(receipt.stage, "routed");
  }
  assert.equal((await page()).items.length, 4);
  await connect(url);
  for (;;) {
    const view = await page();
    if (view.items.filter(i => i.reason === "execution_failed").length === 2 &&
        view.items.some(i => i.reason === "verification_failed") && view.items.some(i => i.delivery === "sent")) break;
    await delay(15, undefined, { signal });
  }
  const first = await inspect();
  console.log(describeAgentOverview(first));
  const ref = first.items.find(i => i.reason === "execution_failed")?.ref;
  assert.ok(ref);
  await connect(await boot());
  assert.equal((await send({ ref })).detail, undefined);
  assert.deepEqual((await send({ room: "empty" })).page, { state: "empty", items: [] });
  const current = await inspect();
  assert.equal(describeAgentOverview(current), describeAgentOverview(first));
  assert.equal(seen("limit").length, 1);
  const counts = ["intake", "plan", "execute", "proposal", "read", "verify", "digest"];
  const measured = counts.map(name => seen(name).length);
  assert.deepEqual(measured, [4, 4, 4, 7, 4, 2, 1]);
  console.log("Before and after restart", JSON.stringify(Object.fromEntries(counts.map((k, i) => [k, measured[i]]))));

  const independent = request("Annex hours");
  assert.equal((await send({ room: "annex", message: independent })).disposition, "accepted");
  await wait("waiting", 1);
  const before = activity();
  await inspect();
  await inspect();
  assert.equal((await send({ room: "annex", message: independent, lookup: true })).status, "RUNNING");
  const selected = current.items.find(i => i.reason === "execution_failed")?.ref;
  assert.ok(selected);
  assert.equal((await send({ guest: true, ref: selected })).detail, undefined);
  assert.equal((await send({ room: "empty", ref: selected })).detail, undefined);
  assert.equal((await send({ revoke: true })).page?.state, "unavailable");
  assert.equal((await send({ ref: selected })).detail, undefined);
  for (const message of messages) assert.equal((await send({ message, lookup: true })).admitted, false);
  assert.deepEqual(activity(), before);
  assert.equal(seen("digest").length, 1);
  assert.equal(seen("review_required").length + seen("needs_input").length, 0);
  worker?.send("finish");
  while (!(await page("annex")).items.some(i => i.delivery === "sent")) await delay(15, undefined, { signal });
  assert.equal(seen("digest").length, 2);
  assert.equal(seen("execute").length, 5);
  assert.deepEqual(counts.map(name => seen(name).length), [5, 5, 5, 9, 5, 3, 2]);
  assert.deepEqual([...new Set(activity())].sort(), [...counts, "connected", "limit", "waiting"].sort());
  console.log("Repeated inspection added no work or deliveries. The independent room finished once.");
} finally {
  await stop();
  rmSync(cwd, { recursive: true, force: true });
}
