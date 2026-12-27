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

const dir = mkdtempSync(join(tmpdir(), "axon-alerts-"));
const AXON_TOKEN = randomUUID(), signal = AbortSignal.timeout(20_000);
/** @typedef {import("axon/sdk").AgentAlertEvent} Fact */
/** @typedef {import("axon/sdk").AgentAlertOffer} Offer */
/** @typedef {{event:string,seq?:number,title?:string,granted?:boolean,result?:boolean|import("axon/sdk").AgentReceipt,
 * text?:string,id?:string,room?:string,reader?:string,items?:import("axon/sdk").ReturnTarget[],offers?:Offer[]}} Observation */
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
    child.kill(child === worker ? "SIGKILL" : "SIGTERM");
    await closed;
  }
}
/** @param {string} [lapsed] */
async function boot(lapsed) {
  await stop();
  router = fork(new URL("../dist/cli/index.js", import.meta.url), [
    "router", "start", "--db", "desk.db", "--port", "0", "--allow-worker", "catalog",
    "--super-agent", fileURLToPath(new URL("./alerts-host.mjs", import.meta.url)),
  ], { cwd: join(dir, "host"), execArgv: [], stdio: ["ignore", "pipe", "inherit", "ipc"],
    env: { AXON_TOKEN, LIBRARY_READER: "pat", LAPSED_CONFIRMATION: lapsed } });
  router.on("message", record);
  assert.ok(router.stdout);
  const [line] = await once(createInterface({ input: router.stdout }), "line", { signal });
  const { event, url } = JSON.parse(line);
  assert.equal(event, "router_started");
  if (worker) return; // No replacement Worker is needed for an already verified report.
  worker = fork(new URL("./alerts-worker.mjs", import.meta.url), [url], {
    cwd: join(dir, "worker"), execArgv: [], stdio: ["ignore", "ignore", "inherit", "ipc"], env: { AXON_TOKEN },
  });
  worker.on("message", record);
  await wait("connected");
}

let sequence = 0;
/** @param {object} command */
async function send(command) {
  const seq = ++sequence;
  assert.ok(router?.connected);
  router.send({ ...command, seq });
  for (;;) {
    const reply = log.find(item => item.seq === seq);
    if (reply) return reply.result;
    await delay(10, undefined, { signal });
  }
}
const stamp = () => ({ id: randomUUID(), occurredAt: new Date().toISOString() });
/** @param {string} title */
async function ask(title) {
  const next = seen("digest").length + 1;
  const result = await send({ request: { ...stamp(), kind: "request", text: "Is " + title + " available?" } });
  assert.ok(result && typeof result !== "boolean" && result.taskId);
  const digest = await wait("digest", next);
  assert.ok(digest.text?.includes(title + " is on loan."));
  assert.equal(digest.items?.[0].taskId, result.taskId);
  const offer = digest.offers?.[0];
  if (offer) assert.equal(offer.item, digest.items?.[0].deliveryId);
  return offer;
}
/** @param {Offer} offer @param {"confirm"|"revoke"} [kind] */
const answer = (offer, kind = "confirm") => ({ ...stamp(), kind, offerId: offer.offerId });
/** @param {string} key @param {number} revision @param {boolean} available @returns {Fact} */
const fact = (key, revision, available) => ({ feed: "library", key, revision, eventId: randomUUID(),
  occurredAt: new Date().toISOString(), value: { available, branch: "East" } });
/** @param {Fact} change @param {string} [role] */
function update({ key, revision, value }, role = "host") {
  writeFileSync(join(dir, role, key + ".json"), JSON.stringify({ revision, value }));
}
/** @param {...Fact} events */
const publish = (...events) => send({ events });
const idle = { proposal: 4, plan: 4, read: 4, verify: 4, offer: 4, digest: 4, check: 0, notice: 0, unexpected: 0 };
const counts = () => Object.fromEntries(Object.keys(idle).map(kind => [kind, seen(kind).length]));

try {
  for (const role of ["host", "worker"]) {
    mkdirSync(join(dir, role));
    for (const title of ["Rivers", "Stars", "Maps", "Archive"]) update(fact(title, 1, false), role);
  }
  await boot();
  const rivers = await ask("Rivers"), stars = await ask("Stars"), maps = await ask("Maps");
  assert.ok(rivers && stars && maps);
  assert.equal(await ask("Archive"), undefined);
  console.log("Rivers is on loan. " + rivers.prompt);
  const early = fact("Rivers", 2, true);
  const passive = await send({ request: { ...stamp(), kind: "observation", text: "Yes", inReplyTo: rivers.offerId } });
  assert.ok(passive && typeof passive !== "boolean" && passive.disposition === "denied");
  await publish(early, fact("Archive", 2, true));
  assert.equal(await send({ action: answer(rivers), guest: true }), false);
  assert.equal(await send({ action: answer(rivers), bot: true }), false);
  assert.equal(await send({ action: { ...answer(rivers), offerId: randomUUID() } }), false);
  assert.deepEqual(counts(), idle);
  console.log("Archive offered no alert. Unconfirmed, guest, bot and guessed actions stayed silent.");

  const confirmed = answer(rivers), lapsing = answer(stars);
  for (const action of [confirmed, confirmed, lapsing, answer(maps)]) assert.equal(await send({ action }), true);
  await delay(600); // Include an idle supervisor tick.
  assert.deepEqual(counts(), idle);
  const equal = Array.from({ length: 100 }, (_, i) => fact("Rivers", i + 3, false));
  await publish(...equal);
  await publish(equal[99], early, fact("Rivers", 20, true), fact("Other", 200, true),
    { ...fact("Rivers", 200, true), feed: "other" });
  assert.deepEqual(counts(), idle);
  console.log("100 equal observations. No extra decisions, reads or notices.");

  const pending = fact("Maps", 2, true);
  update(pending);
  const checking = publish(pending);
  assert.equal((await wait("check")).title, "Maps");
  assert.equal(await send({ action: answer(maps, "revoke") }), true);
  router?.send({ release: true });
  await checking;
  assert.equal(seen("notice").length, 0);
  console.log("Revocation during the Maps check blocked delivery.");

  router?.send({ busy: true });
  const invalidated = fact("Stars", 2, true), change = fact("Rivers", 103, true);
  update(invalidated);
  update(change);
  await publish(invalidated, change, change);
  const latest = fact("Rivers", 104, true);
  update(latest);
  await publish(latest); // Same availability, newer authoritative revision.
  assert.deepEqual(seen("check").map(m => m.title), ["Maps"]);
  assert.ok(seen("hold").length > 0);
  assert.equal(seen("notice").length, 0);
  console.log("Two changes held until the reader is available for an alert.");

  await boot(lapsing.id);
  const notice = await wait("notice");
  assert.deepEqual([notice.reader, notice.room, notice.text, notice.items], ["pat", "desk", "Rivers is available.", []]);
  assert.ok(log.slice(0, log.indexOf(notice)).some(m => m.event === "grant" && m.title === "Rivers" && m.granted));
  const probe = await wait("probe");
  assert.ok(notice.id && probe.id === notice.id);
  router?.send({ proof: notice.id });
  assert.equal((await wait("matched")).id, notice.id);
  await publish(change, fact("Rivers", 105, false), fact("Rivers", 106, true));
  assert.ok(seen("grant").some(m => m.title === "Stars" && m.granted === false));
  console.log("After restart > Rivers is available. Lost receipt confirmed, no resend.");

  await boot();
  assert.equal(await send({ action: lapsing }), false);
  assert.equal(await send({ action: confirmed }), true);
  await publish(change, invalidated, pending, fact("Rivers", 107, false), fact("Rivers", 108, true));
  await delay(600);
  await stop();
  assert.deepEqual(counts(), { ...idle, check: 2, notice: 1 });
  assert.equal(seen("probe").length, 1);
  console.log("Lapsed confirmation, replay and later changes produced no additional notice.");
} finally {
  await stop();
  rmSync(dir, { recursive: true, force: true });
}
