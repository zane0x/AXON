// Loopback harness. All status and detail reads go through the ordinary private source.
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

const dir = mkdtempSync(join(tmpdir(), "axon-day-"));
const AXON_TOKEN = randomUUID(), signal = AbortSignal.timeout(20_000);
/** @typedef {import("axon/sdk").AgentOverviewItem} Item */
/** @typedef {{event:string, text?:string, id?:string, units?:number, receipt?:import("axon/sdk").AgentReceipt,
 * page?:import("axon/sdk").AgentOverview, detail?:import("axon/sdk").AgentWorkDetail}} Observation */
/** @type {import("node:child_process").ChildProcess | undefined} */
let router;
/** @type {import("node:child_process").ChildProcess | undefined} */
let worker;
/** @type {Observation[]} */
const log = [];
/** @param {Observation} entry */
const record = entry => log.push(entry);
/** @param {string} event */
const seen = event => log.filter(m => m.event === event);
/** @param {string} event @param {number} [count] */
async function wait(event, count = 1) {
  while (seen(event).length < count) await delay(10, undefined, { signal });
  return seen(event)[count - 1];
}
async function stop() {
  for (const child of [worker, router]) {
    if (!child || child.exitCode !== null || child.signalCode) continue;
    const closed = once(child, "exit");
    child.kill("SIGKILL");
    await closed;
  }
}
async function boot() {
  await stop();
  router = fork(new URL("../dist/cli/index.js", import.meta.url), [
    "router", "start", "--db", "library.db", "--port", "0", "--allow-worker", "catalog",
    "--super-agent", fileURLToPath(new URL("./day-host.mjs", import.meta.url)),
  ], { cwd: dir, execArgv: [], stdio: ["ignore", "pipe", "inherit", "ipc"], env: { AXON_TOKEN, DESK_READER: "pat" } });
  router.on("message", record);
  assert.ok(router.stdout);
  const [line] = await once(createInterface({ input: router.stdout }), "line", { signal });
  const { event, url } = JSON.parse(line);
  assert.equal(event, "router_started");
  const next = seen("connected").length + 1;
  worker = fork(new URL("./day-worker.mjs", import.meta.url), [url], {
    cwd: join(dir, "catalog"), execArgv: [], stdio: ["ignore", "ignore", "inherit", "ipc"],
    env: { AXON_TOKEN, DESK_INSTANCE: randomUUID() },
  });
  worker.on("message", record);
  await wait("connected", next);
}

/** @param {object} command */
async function send(command) {
  assert.ok(router?.connected);
  const next = seen("response").length + 1;
  router.send(command);
  return wait("response", next);
}
/** @param {string} text @param {string} [inReplyTo] */
async function ask(text, inReplyTo) {
  const message = { text, kind: "request", id: randomUUID(), occurredAt: new Date().toISOString(), inReplyTo };
  const { receipt } = await send({ message });
  assert.ok(receipt);
  return receipt;
}
/** @param {(items:readonly Item[])=>boolean} [ready] */
async function page(ready = () => true) {
  for (;;) {
    const { page } = await send({});
    assert.ok(page && page.state === "ready");
    if (ready(page.items)) return page.items;
    await delay(10, undefined, { signal });
  }
}
/** @param {readonly Item[]} items @param {string} title */
function row(items, title) {
  const found = items.find(i => i.title === title);
  assert.ok(found);
  return found;
}
/** @param {Item} item */
async function detail(item) {
  const { detail } = await send({ ref: item.ref });
  assert.ok(detail);
  return detail;
}
const activity = () => ["proposal", "execute", "read", "verify", "needs_input", "digest", "progress"].map(k => seen(k).length);

try {
  mkdirSync(join(dir, "catalog"));
  for (const [file, text] of Object.entries({ A: "Rivers", B: "Sky", hours: "Open 9–5", locker: "Locker 99" })) {
    writeFileSync(join(dir, "catalog", file + ".txt"), text, { mode: 0o444 });
  }
  await boot();
  const book = await ask("Find a book");
  const question = await wait("needs_input");
  assert.ok(question.id && book.taskId);
  for (const text of ["Courier pickup", "Staff archive", "Check locker", "Library hours", "Review returns"]) {
    assert.equal((await ask(text)).disposition, "accepted");
  }
  await wait("unit");
  const before = await page(items => items.some(i => i.reason === "verification_failed") && items.some(i => i.delivery === "held"));
  const old = row(before, "Check locker");
  assert.equal(before.length, 6);

  await boot();
  assert.equal((await send({ ref: old.ref })).detail, undefined);
  const restored = await page(items => items[0]?.reason === "answer");
  const archive = row(restored, "Staff archive");
  router?.send({ revoke: "archive" });
  const desk = await page();
  assert.equal(desk.length, 5);
  assert.equal((await send({ ref: archive.ref })).detail, undefined);
  assert.deepEqual((await send({ guest: true })).page, { state: "unavailable" });
  assert.equal((await send({ guest: true, ref: desk[0].ref })).detail, undefined);
  assert.equal(desk[0].group, "you");
  assert.equal((await detail(desk[0])).question, question.text);
  assert.equal(row(desk, "Courier pickup").reason, "no_worker");
  assert.equal(row(desk, "Review returns").reason, "reconciling");
  const failed = await detail(row(desk, "Check locker"));
  assert.equal(failed.reason, "verification_failed");
  assert.ok(failed.timeline.some(t => t.kind === "rejected"));
  assert.doesNotMatch(JSON.stringify(failed), /Locker 99/);
  assert.equal(failed.conclusion, undefined);
  const hours = await detail(row(desk, "Library hours"));
  assert.equal(hours.delivery, "held");
  assert.equal(hours.conclusion, "Open 9–5");
  assert.ok(!hours.timeline.some(t => t.kind === "delivered"));

  await ask("Scan shelves");
  await wait("unit", 2);
  const snapshot = activity();
  assert.equal(row(await page(), "Scan shelves").units, 1);
  assert.equal(row(await page(), "Scan shelves").reason, "unchanged");
  assert.deepEqual(activity(), snapshot);
  worker?.send("next");
  await wait("unit", 3);
  const scan = row(await page(), "Scan shelves");
  assert.equal(scan.units, 2);
  assert.equal(scan.reason, "advancing");
  console.log("After restart, shelf reads stayed at 1 and then reached 2. Polling started no work or reminders.");

  await ask("What needs me?");
  const { text } = await wait("progress");
  assert.ok(text && text.includes("Find a book") && text.includes("Check locker"));
  assert.doesNotMatch(text, /Staff archive|Locker 99/);
  console.log("What needs me?\n" + text);
  assert.equal((await ask("A", question.id)).taskId, book.taskId);
  const answered = await page(items => row(items, "Find a book").delivery === "held");
  assert.ok(!answered.some(i => i.group === "you"));
  const chosen = await detail(row(answered, "Find a book"));
  assert.equal(chosen.conclusion, "Rivers");
  assert.equal(chosen.question, undefined);
  assert.ok(chosen.timeline.some(t => t.kind === "accepted" && t.version === 2));
  console.log("Shelf A answered. Rivers is verified and held. No decision remains.");

  worker?.send("finish");
  await page(items => row(items, "Scan shelves").delivery === "held");
  assert.equal(seen("digest").length, 0);
  router?.send({ busy: false });
  const sent = await page(items => items.filter(i => i.delivery === "sent").length === 3);
  const delivered = await detail(row(sent, "Find a book"));
  assert.ok(delivered.timeline.some(t => t.kind === "delivered"));
  assert.equal(seen("digest").length, 1);
  router?.send({ revoke: "catalog" });
  assert.deepEqual((await page()).map(i => i.title), ["Courier pickup"]);
  assert.equal((await send({ ref: failed.ref })).detail, undefined);
  assert.equal(seen("needs_input").length, 1);
  assert.deepEqual(seen("execute").map(m => m.text).sort(),
    ["Check locker", "Find a book", "Library hours", "Review returns", "Scan shelves"]);
  assert.equal(seen("verify").length, 4);
  console.log("Three reports reached the reader in one digest. Revocation hid the stopped check.");
} finally {
  await stop();
  rmSync(dir, { recursive: true, force: true });
}
