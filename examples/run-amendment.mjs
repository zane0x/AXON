// Installed-package demo with a real CLI Router, a local SDK Worker and fake buttons.
import assert from "node:assert/strict";
import { fork } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { defineSuperAgentWorker } from "axon/sdk";

const cwd = mkdtempSync(join(tmpdir(), "axon-amendment-"));
const AXON_TOKEN = randomUUID(), signal = AbortSignal.timeout(20_000);
const changed = "Only blue books", first = "All atlases", second = "All books";
/** @type {string[]} */
const executions = [];
const createWorker = defineSuperAgentWorker({
  name: "catalog", scope: "library", revision: "v1", memory: {},
  planner: () => ({ goal: "Read", steps: ["Select books"] }),
  execute(job) {
    executions.push([job.request, job.input, job.inputVersion].join("/"));
    return "Read " + job.input;
  },
});

/** @type {import("node:child_process").ChildProcess | undefined} */
let router;
/** @type {ReturnType<typeof createWorker> | undefined} */
let worker;
async function stop() {
  await worker?.stop();
  worker = undefined;
  if (router && router.exitCode === null && !router.signalCode) {
    const done = once(router, "exit");
    router.kill("SIGKILL");
    await done;
  }
}

/** @typedef {{event:string, taskId?:string, inputVersion?:number,
 * receipt?:import("axon/sdk").AgentReceipt, deliveryId?:string, text?:string, amendmentChoices?:string[]}} Notice */
async function boot() {
  await stop();
  const child = router = fork(new URL("../dist/cli/index.js", import.meta.url), [
    "router", "start", "--db", "books.db", "--port", "0", "--allow-worker", "librarian",
    "--super-agent", fileURLToPath(new URL("./amendment-host.mjs", import.meta.url)),
  ], { cwd, execArgv: [], stdio: ["ignore", "pipe", "inherit", "ipc"], env: { AXON_TOKEN } });
  assert.ok(child.stdout);
  const [line] = await once(createInterface({ input: child.stdout }), "line", { signal });
  const { event, url } = JSON.parse(line);
  assert.equal(event, "router_started");
  /** @type {Notice[]} */
  const log = [];
  child.on("message", (/** @type {Notice} */ n) => log.push(n));
  /** @param {object} input @param {boolean} [lookup] */
  async function send(input, lookup = false) {
    const start = log.length;
    child.send({ input, lookup });
    for (;;) {
      const reply = log.slice(start).find(n => n.event === "response");
      if (reply?.receipt) return reply.receipt;
      await once(child, "message", { signal });
    }
  }
  async function finish() {
    worker = createWorker({ workerId: "librarian", routerUrl: url, authToken: AXON_TOKEN, autoReconnect: false });
    await worker.connect();
    const results = () => log.filter(n => n.event === "result_ready");
    while (results().length < 2) await once(child, "message", { signal });
    return results();
  }
  return { send, log, finish };
}

/** @param {string} id @param {string} text */
const request = (id, text) => ({ kind: "request", id, text, occurredAt: new Date().toISOString() });
try {
  const before = await boot();
  const a = await before.send(request("first", first));
  const b = await before.send(request("second", second));
  assert.ok(a.taskId && b.taskId && a.taskId !== b.taskId);
  const prompt = await before.send(request("edit", changed));
  const menu = before.log.find(n => n.event === "menu");
  assert.ok(menu?.deliveryId && menu.amendmentChoices?.length === 2 && prompt.deliveryId === menu.deliveryId);
  console.log(menu.text);
  // The simulated reader presses the button whose exact label was shown for B.
  const click = { kind: "amend", id: "click", confirmed: true, occurredAt: new Date().toISOString(),
    inReplyTo: menu.deliveryId, label: menu.amendmentChoices[1] };
  const accepted = await before.send(click);
  assert.equal(accepted.taskId, b.taskId);
  assert.equal(accepted.inputVersion, 2);
  assert.equal((await before.send(click)).disposition, "duplicate");

  const after = await boot();
  assert.equal((await after.send(click)).disposition, "duplicate");
  assert.equal((await after.send({ ...click, id: "another" })).taskId, undefined);
  const results = await after.finish();
  assert.deepEqual(executions.sort(), [first + "/" + first + "/1", second + "/" + changed + "/2"].sort());
  assert.ok(results.some(n => n.taskId === a.taskId && n.inputVersion === 1));
  assert.ok(results.some(n => n.taskId === b.taskId && n.inputVersion === 2));
  assert.equal((await after.send(click, true)).amendment, "verified");
  assert.equal((await after.send(click)).disposition, "duplicate");
  console.log("A stayed at v1. B reached v2 once. Duplicate clicks and Router restart checked.");
} finally {
  await stop();
  rmSync(cwd, { recursive: true, force: true });
}
