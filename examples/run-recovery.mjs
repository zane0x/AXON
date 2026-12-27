// Trusted loopback supervisor. Only confirmed process exits become fencing evidence.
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
/** @typedef {{event:string, taskId?:string, attemptId?:string, instanceId?:string, offset?:number, unit?:number,
 * ownerId?:string, fenced?:boolean, ids?:string[], summary?:string, queued?:boolean[], receipt?:import("axon/sdk").AgentReceipt,
 * page?:import("axon/sdk").AgentOverview, detail?:import("axon/sdk").AgentWorkDetail}} Observation */

/** @param {Child | undefined} child */
async function kill(child) {
  if (!child || child.exitCode !== null || child.signalCode) return false;
  const exit = once(child, "exit");
  child.kill("SIGKILL");
  const [code, signal] = await exit;
  return code === null && signal === "SIGKILL";
}

/** @param {boolean} delayed */
async function run(delayed) {
  const dir = mkdtempSync(join(tmpdir(), "axon-recovery-")), mount = join(dir, "books");
  const titles = ["Rivers", "Sky", "Clay", "Stone", "Pearl", "Oak", "Ice", "Hill"];
  const reference = titles.join(", ");
  const CATALOG_HASHES = titles.map(t => createHash("sha256").update(t).digest("hex")).join(",");
  const AXON_TOKEN = randomUUID(), signal = AbortSignal.timeout(15000);
  const ownerId = randomUUID(), instanceId = randomUUID();
  const original = { id: "original", text: "List all titles in shelf order" };
  /** @type {Child | undefined} */
  let router;
  /** @type {Child | undefined} */
  let worker;
  /** @type {Observation[]} */
  const log = [];
  /** @param {Observation} message */
  const record = message => log.push(message);
  /** @param {string} event */
  const seen = event => log.filter(m => m.event === event);
  /** @param {string} event */
  async function wait(event, count = 1) {
    while (seen(event).length < count) await delay(10, undefined, { signal });
    return seen(event)[count - 1];
  }
  /** @param {string} instance @param {string} [exited] */
  async function boot(instance, exited) {
    router = fork(new URL("../dist/cli/index.js", import.meta.url), [
      "router", "start", "--db", "library.db", "--port", "0", "--allow-worker", "catalog",
      "--super-agent", fileURLToPath(new URL("./recovery-host.mjs", import.meta.url)),
    ], { cwd: dir, execArgv: [], stdio: ["ignore", "pipe", "inherit", "ipc"],
      env: { AXON_TOKEN, CATALOG_HASHES, CATALOG_REFERENCE: reference, EXITED_INSTANCE: exited } });
    router.on("message", record);
    assert.ok(router.stdout);
    const [line] = await once(createInterface({ input: router.stdout }), "line", { signal });
    const { event, url } = JSON.parse(line);
    assert.equal(event, "router_started");
    const next = seen("connected").length + 1;
    worker = fork(new URL("./recovery-worker.mjs", import.meta.url), [url], {
      cwd: mount, execArgv: [], stdio: ["ignore", "ignore", "inherit", "ipc"],
      env: { AXON_TOKEN, CATALOG_HASHES, WORKER_INSTANCE: instance },
    });
    worker.on("message", record);
    await wait("connected", next);
  }
  /** @param {object} command */
  async function send(command) {
    const next = seen("response").length + 1;
    assert.ok(router?.connected);
    router.send(command);
    return wait("response", next);
  }
  /** @param {typeof original} message */
  async function submit(message) {
    const { receipt } = await send({ message });
    assert.equal(receipt?.disposition, "accepted");
    assert.ok(receipt?.taskId);
    return receipt.taskId;
  }
  /** @param {"held" | "sent"} [delivery] @param {string} [title] */
  async function inspect(delivery, title = original.text) {
    for (;;) {
      const { page } = await send({ overview: true });
      assert.ok(page && page.state !== "unavailable");
      const item = page.items.find(i => i.title === title);
      if (delivery && item?.delivery !== delivery) continue;
      assert.ok(item);
      const { detail } = await send({ ref: item.ref });
      assert.ok(detail);
      assert.equal(detail.delivery, item.delivery);
      assert.equal(detail.units, item.units);
      return { item, detail };
    }
  }

  try {
    mkdirSync(mount);
    titles.forEach((title, i) => writeFileSync(join(mount, (i + 1) + ".txt"), title, { mode: 0o444 }));
    writeFileSync(join(mount, "hours.txt"), "Open 9–5", { mode: 0o444 });
    await boot(ownerId);
    const taskId = await submit(original);
    assert.equal((await wait("commit", 5)).unit, 5);
    assert.deepEqual(await Promise.all([kill(router), kill(worker)]), [true, true]);
    await boot(instanceId, delayed ? undefined : ownerId);
    const first = await wait("check");
    assert.equal(first.ownerId, ownerId);
    assert.equal(first.fenced, !delayed);

    /** @type {string[]} */
    const unrelated = [];
    if (delayed) {
      const blocked = await inspect();
      assert.equal(blocked.item.group, "blocked");
      assert.equal(blocked.item.reason, "reconciling");
      assert.equal(blocked.detail.reason, "reconciling");
      assert.equal(blocked.detail.conclusion, undefined);

      const checks = seen("check").length;
      router?.send({ busy: false });
      const text = "Library hours";
      unrelated.push(await submit({ id: "hours", text }));
      assert.equal((await inspect("sent", text)).detail.conclusion, "Open 9–5");
      assert.ok(seen("delivery")[0].summary?.includes("Open 9–5"));
      router?.send({ busy: true });
      // Neither an ordinary reconnect nor a fresh private read can wake the scan.
      router?.send({ exited: ownerId });
      worker?.send("reconnect");
      await wait("reconnected");
      assert.equal((await inspect()).detail.reason, "reconciling");
      assert.equal(seen("read").length, 5);
      assert.equal(seen("check").length, checks);
      console.log("Unrelated request delivered. Reconnect alone left the scan unconfirmed.");
      const { queued } = await send({ signal: { id: original.id, ownerId, instanceId } });
      assert.deepEqual(queued, [true, false]);
    }

    await wait("commit", 6);
    const six = await inspect();
    assert.equal(six.item.units, 6);
    assert.equal(six.detail.reason, "unchanged");
    worker?.send("next");
    await wait("commit", 7);
    const seven = await inspect();
    assert.equal(seven.item.units, 7);
    assert.equal(seven.item.reason, "advancing");
    assert.equal(seven.detail.conclusion, undefined);
    worker?.send("finish");
    await wait("commit", 8);
    const held = await inspect("held");
    assert.equal(held.item.reason, "verified");
    assert.equal(held.detail.conclusion, reference);
    assert.ok(!held.detail.timeline.some(t => t.kind === "delivered"));
    assert.equal(seen("delivery").length, unrelated.length);
    router?.send({ busy: false });
    const sent = await inspect("sent");
    assert.equal(sent.detail.conclusion, reference);
    assert.ok(sent.detail.timeline.some(t => t.kind === "delivered"));

    const [start] = seen("start");
    assert.ok(start.attemptId);
    assert.deepEqual(seen("start"), [
      { event: "start", taskId, attemptId: start.attemptId, instanceId: ownerId, offset: 0 },
      { event: "start", taskId, attemptId: start.attemptId, instanceId, offset: 5 },
    ]);
    assert.ok(seen("check").some(c => c.ownerId === ownerId && c.fenced));
    for (const event of ["read", "commit"]) assert.deepEqual(seen(event).map(m => m.unit), [1, 2, 3, 4, 5, 6, 7, 8]);
    assert.deepEqual(seen("plan").map(m => m.taskId), [taskId, ...unrelated]);
    assert.deepEqual(seen("verify").map(m => m.taskId), [...unrelated, taskId]);
    assert.deepEqual(seen("delivery").map(m => m.ids), [...unrelated, taskId].map(id => [id]));
    assert.ok(seen("delivery").at(-1)?.summary?.includes(reference));
    console.log("Private progress advanced from 6 to 7. Verified result held, then delivered.");
    console.log((delayed ? "Delayed" : "Early") + " proof. 1 plan, 8 reads, 8 commits, 1 verification, 1 delivery.");
  } finally {
    await Promise.all([kill(router), kill(worker)]);
    rmSync(dir, { recursive: true, force: true });
  }
}

await run(false);
await run(true);
