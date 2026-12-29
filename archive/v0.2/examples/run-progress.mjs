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

/** @typedef {import("node:child_process").ChildProcess} Child */
/** @typedef {{event:string, taskId?:string, attemptId?:string, offset?:number, unit?:number,
 * id?:string, disposition?:string, kind?:string, result?:string}} Observation */

/** @param {Child | undefined} child */
async function kill(child) {
  if (!child || child.exitCode !== null || child.signalCode) return false;
  const exit = once(child, "exit");
  child.kill("SIGKILL");
  const [code, signal] = await exit;
  return code === null && signal === "SIGKILL";
}

/** @param {"resume" | "changed" | "withdrawn"} scenario */
async function run(scenario) {
  const dir = mkdtempSync(join(tmpdir(), "axon-progress-"));
  const titles = ["Rivers", "Sky", "Clay", "Stone", "Pearl", "Oak", "Ice", "Hill", "Cloud", "Wood", "Bay"];
  const AXON_TOKEN = randomUUID(), signal = AbortSignal.timeout(15000);
  /** @type {string[]} */
  const fenced = [];
  /** @type {Observation[]} */
  const observations = [];
  /** @param {Observation} message */
  const record = message => observations.push(message);
  /** @type {Child | undefined} */
  let router, worker;
  let instance = "", mount = "";

  function publish() {
    mount = join(dir, randomUUID());
    mkdirSync(mount);
    titles.forEach((title, i) => writeFileSync(join(mount, (i + 1) + ".txt"), title, { mode: 0o444 }));
  }
  /** @param {string} event */
  const all = event => observations.filter(m => m.event === event);
  /** @param {string} event */
  async function wait(event, count = 1) {
    while (all(event).length < count) await delay(10, undefined, { signal });
    return all(event)[count - 1];
  }
  async function boot(pauseAfter = 0) {
    const CATALOG_HASHES = titles.map(t => createHash("sha256").update(t).digest("hex")).join(",");
    router = fork(new URL("../dist/cli/index.js", import.meta.url), [
      "router", "start", "--db", "library.db", "--port", "0", "--allow-worker", "catalog",
      "--super-agent", fileURLToPath(new URL("./progress-host.mjs", import.meta.url)),
    ], { cwd: dir, execArgv: [], stdio: ["ignore", "pipe", "inherit", "ipc"],
      env: { AXON_TOKEN, CATALOG_HASHES, CATALOG_REFERENCE: titles.join(", "), FENCED_INSTANCES: fenced.join(",") } });
    router.on("message", record);
    assert.ok(router.stdout);
    const [line] = await once(createInterface({ input: router.stdout }), "line", { signal });
    const { event, url } = JSON.parse(line);
    assert.equal(event, "router_started");
    instance = randomUUID();
    worker = fork(new URL("./progress-worker.mjs", import.meta.url), [url], {
      cwd: mount, execArgv: [], stdio: ["ignore", "ignore", "inherit", "ipc"],
      env: { AXON_TOKEN, CATALOG_HASHES, WORKER_INSTANCE: instance, PAUSE_AFTER: String(pauseAfter) },
    });
    worker.on("message", record);
    await wait("connected", fenced.length + 1);
  }
  /** @param {string} id */
  async function submit(id, withdraw = false) {
    const next = all("receipt").length + 1;
    assert.ok(router?.connected);
    router.send(withdraw ? { id, kind: "withdraw", replyTo: "original" } :
      { id, kind: "request", text: "List all titles in shelf order" });
    const receipt = await wait("receipt", next);
    assert.equal(receipt.id, id);
    assert.equal(receipt.disposition, "accepted");
  }

  try {
    publish();
    const resume = scenario === "resume";
    const stops = resume ? [5, 8] : [1];
    await boot(stops[0]);
    await submit("original");
    for (const [index, unit] of stops.entries()) {
      assert.equal((await wait("commit", unit)).unit, unit);
      if (scenario === "withdrawn") await submit("stop", true);
      // Only confirmed process exits are fences. Socket loss proves nothing.
      assert.deepEqual(await Promise.all([kill(router), kill(worker)]), [true, true]);
      fenced.push(instance);
      if (resume) console.log("Confirmed " + unit + " files. Replacing Router and Worker.");
      if (scenario === "changed") {
        titles[5] = "Snow";
        publish();
      }
      await boot(stops[index + 1]);
    }
    // A fresh request in each negative control proves the replacement works.
    if (!resume) await submit("fresh");
    const delivery = await wait("delivery");
    assert.equal(delivery.kind, "result_ready");
    assert.equal(delivery.result, titles.join(", "));
    await wait("commit", resume ? 11 : 12);
    await Promise.all([kill(router), kill(worker)]);

    const starts = all("start");
    assert.deepEqual(starts.map(s => s.offset), resume ? [0, 5, 8] : [0, 0]);
    const tasks = new Set(starts.map(s => s.taskId)), attempts = new Set(starts.map(s => s.attemptId));
    assert.ok(!tasks.has(undefined) && !attempts.has(undefined));
    assert.equal(tasks.size, resume ? 1 : 2);
    assert.equal(attempts.size, tasks.size);
    assert.deepEqual(all("plan").map(e => e.taskId), [...tasks]);
    assert.deepEqual(all("verify").map(e => e.taskId), [starts.at(-1)?.taskId]);
    assert.equal(all("delivery").length, 1);
    const units = titles.map((_, i) => i + 1);
    for (const event of ["read", "commit"]) {
      assert.deepEqual(all(event).map(e => e.unit), resume ? units : [1, ...units]);
    }
    if (resume) {
      console.log(delivery.result);
      console.log("1 plan, 11 reads, 11 commits, 1 verification, 1 delivery.");
    } else console.log((scenario === "changed" ? "Changed catalog" : "Withdrawal") + " blocked the old scan.");
  } finally {
    await Promise.all([kill(router), kill(worker)]);
    rmSync(dir, { recursive: true, force: true });
  }
}

await run("resume");
await run("changed");
await run("withdrawn");
