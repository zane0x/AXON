import assert from "node:assert/strict";
import { fork } from "node:child_process";
import { randomUUID } from "node:crypto";
import { EventEmitter, once } from "node:events";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";

const dir = mkdtempSync(join(tmpdir(), "axon-early-"));
const signal = AbortSignal.timeout(15000);
const message = { id: "atlas", text: "Check atlas for rainMap after release", occurredAt: new Date().toISOString() };
/** @typedef {import("node:child_process").ChildProcess} Child */
/** @type {Child[]} */
const children = [];
/** @param {Child} child @param {NodeJS.Signals} [how] */
async function stop(child, how = "SIGKILL") {
  if (child.exitCode !== null || child.signalCode) return;
  const closed = once(child, "exit");
  child.kill(how);
  await closed;
}

/** @typedef {{event:string, text?:string, kind?:string, ok?:boolean, version?:number, status?:string, source?:string,
 * waitingFor?:string, attemptId?:string, acceptedInputVersion?:number}} Notice */
/** @param {string} mode */
async function prepare(mode) {
  const AXON_TOKEN = randomUUID();
  const hostDir = join(dir, mode), workerDir = join(dir, mode + "-worker");
  for (const cwd of [hostDir, workerDir]) {
    mkdirSync(cwd);
    writeFileSync(join(cwd, "catalog.json"), JSON.stringify({ atlas: [["ice"], ["rainMap"]] }), { mode: 0o444 });
  }
  const notices = new EventEmitter();
  /** @type {Notice[]} */
  const events = [];
  /** @param {Notice} msg */
  function record(msg) { events.push(msg); notices.emit(msg.event, msg); }
  /** @param {string} name */
  const all = name => events.filter(m => m.event === name);
  /** @param {string} name @param {number} [index] @returns {Promise<Notice>} */
  async function wait(name, index = 0) {
    try { return all(name)[index] ?? (await once(notices, name, { signal }))[0]; }
    catch { throw Error(mode + " missing " + name + " after " + events.map(e => e.event).join(", ")); }
  }

  async function boot() {
    const router = fork(new URL("../dist/cli/index.js", import.meta.url), [
      "router", "start", "--db", "releases.db", "--port", "0", "--allow-worker", "catalog", "--source", "feed",
      "--super-agent", fileURLToPath(new URL("./wait-host.mjs", import.meta.url)),
    ], { cwd: hostDir, execArgv: [], stdio: ["ignore", "pipe", "inherit", "ipc"],
      env: { AXON_TOKEN, CHECKLIST_READER: "reader", CHECKLIST_TRACE: "yes" } });
    children.push(router);
    router.on("message", record);
    assert.ok(router.stdout);
    const [line] = await once(createInterface({ input: router.stdout }), "line", { signal });
    const { event, url } = JSON.parse(line);
    assert.equal(event, "router_started");
    return { router, url };
  }
  let { router, url } = await boot();
  router.send({ op: "request", message, thread: "atlas" });
  assert.ok((await wait("receipt")).ok);
  const worker = fork(new URL("./early-worker.mjs", import.meta.url), [url, mode], {
    cwd: workerDir, execArgv: [], env: { AXON_TOKEN },
  });
  children.push(worker);
  worker.on("message", record);
  const { attemptId } = await wait("cleanup");
  assert.ok(attemptId);
  const early = mode === "early" || mode === "restart";
  if (!early) await wait("accepted");
  if (mode === "parked") {
    worker.send({ op: "finish" });
    await wait("parked");
  }

  /** @param {string} step */
  async function observe(step) {
    const index = all("observed").length;
    router.send({ op: "observe", message });
    const view = await wait("observed", index);
    console.log(mode, step, JSON.stringify(view));
    assert.equal(view.attemptId, attemptId);
    assert.equal(view.status, early ? "DISPATCHING" : "RUNNING");
    assert.equal(view.acceptedInputVersion, early ? 0 : 1);
    assert.equal(view.version, 1);
    assert.equal(view.waitingFor, mode === "parked" ? "observation" : undefined);
  }
  await observe("before");
  /** @param {import("axon/sdk").InboundEvent} fact */
  return async function publish(fact) {
    router.send({ fact });
    await wait("emitted");
    if (early) {
      await observe("after");
      for (const name of ["read", "verify", "delivery"]) assert.equal(all(name).length, 0, name);
      if (mode === "restart") {
        await stop(router);
        ({ router, url } = await boot());
        worker.send({ op: "reconnect", url });
      } else worker.send({ op: "release" });
      await wait("accepted");
    }
    if (mode !== "parked") worker.send({ op: "finish" });
    const reply = await wait("delivery");
    assert.equal(reply.source, "chat");
    assert.equal(reply.kind, "result_ready");
    assert.equal(reply.attemptId, attemptId);
    assert.equal(reply.version, 2);
    assert.equal(reply.text, "atlas.2 exports rainMap");
    await Promise.all([stop(router, "SIGTERM"), stop(worker)]);
    assert.equal(router.exitCode, 0);
    assert.deepEqual(all("read").map(m => m.attemptId), [attemptId]);
    assert.deepEqual(all("verify").map(m => m.text), [reply.text]);
    for (const name of ["cleanup", "emitted", "project", "delivery"]) assert.equal(all(name).length, 1, name);
    console.log(mode, "verified once", JSON.stringify(reply));
  };
}

try {
  // Open every subscription before choosing the identical occurrence time.
  const cases = await Promise.all(["early", "restart", "live", "parked"].map(prepare));
  const fact = { source: "feed", subscriptionKey: "atlas", eventId: "release-atlas", kind: "release",
    occurredAt: new Date().toISOString(), rawText: "UNTRUSTED", payload: { revision: 1, version: "atlas.2" } };
  console.log("One release per case at", fact.occurredAt);
  await Promise.all(cases.map(publish => publish(fact)));
} finally {
  await Promise.all(children.map(child => stop(child)));
  rmSync(dir, { recursive: true, force: true });
}
