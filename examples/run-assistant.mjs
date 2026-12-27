// Local test harness only. Each domain uses the same installed host, Worker and private transport.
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
import { domainFor } from "./assistant-domains.mjs";

const catalog = [
  { title: "Rivers", topic: "Nature", branch: "East", print: true },
  { title: "Sky", topic: "Nature", branch: "East", print: false },
  { title: "Clay", topic: "Art", branch: "East", print: true },
  { title: "Lakes", topic: "Nature", branch: "West", print: true },
];
const revisions = [
  { ref: "a14", project: "Atlas", release: "v2", reviewed: true },
  { ref: "b12", project: "Beacon", release: "v2", reviewed: true },
  { ref: "a15", project: "Atlas", release: "v2", reviewed: false },
  { ref: "a02", project: "Atlas", release: "v1", reviewed: true },
  { ref: "a16", project: "Atlas", release: "v2", reviewed: true },
];

/** @typedef {import("node:child_process").ChildProcess} Child */
/** @typedef {import("axon/sdk").AgentReport} Report */
/** @typedef {{event:string, text?:string, id?:string, buttons?:import("axon/sdk").AgentDigestSelection[],
 * receipt?:import("axon/sdk").AgentReceipt, report?:Report, view?:import("axon/sdk").AgentOverview}} Observation */
/** @param {string} name @param {object[]} rows @param {string} list @param {string} count */
async function run(name, rows, list, count) {
  const domain = domainFor(name), dir = mkdtempSync(join(tmpdir(), "axon-assistant-"));
  const env = { AXON_TOKEN: randomUUID(), ASSISTANT_DOMAIN: name };
  const signal = AbortSignal.timeout(20_000);
  /** @type {Child | undefined} */
  let router;
  /** @type {Child | undefined} */
  let worker;
  /** @type {Observation[]} */
  const events = [];
  /** @param {Observation} m */
  const record = m => events.push(m);
  /** @param {string} kind */
  const seen = kind => events.filter(e => e.event === kind);
  /** @param {string} kind @param {number} [n] */
  async function wait(kind, n = 1) {
    while (seen(kind).length < n) {
      if (signal.aborted) throw Error("Missing " + kind + " after " + JSON.stringify(events));
      await delay(10);
    }
    return seen(kind)[n - 1];
  }
  async function stop() {
    for (const child of [worker, router]) {
      if (!child || child.exitCode !== null || child.signalCode) continue;
      const done = once(child, "exit");
      child.kill(child === worker ? "SIGKILL" : "SIGTERM");
      await done;
    }
  }
  async function boot() {
    await stop();
    const next = seen("connected").length + 1;
    router = fork(new URL("../dist/cli/index.js", import.meta.url), [
      "router", "start", "--db", "desk.db", "--port", "0", "--allow-worker", "reader",
      "--super-agent", fileURLToPath(new URL("./assistant-host.mjs", import.meta.url)),
    ], { cwd: join(dir, "host"), execArgv: [], stdio: ["ignore", "pipe", "inherit", "ipc"],
      env: { ...env, ASSISTANT_READER: "pat" } });
    router.on("message", record);
    assert.ok(router.stdout);
    const [line] = await once(createInterface({ input: router.stdout }), "line", { signal });
    const start = JSON.parse(line);
    assert.equal(start.event, "router_started");
    worker = fork(new URL("./assistant-worker.mjs", import.meta.url), [start.url], {
      cwd: join(dir, "worker"), execArgv: [], stdio: ["ignore", "ignore", "inherit", "ipc"],
      env: { ...env, PAUSE_ANSWER: "yes" },
    });
    worker.on("message", record);
    await wait("connected", next);
  }
  /** @param {object} message @param {{guest?:boolean, lookup?:boolean}} [flags] */
  async function send(message, flags = {}) {
    assert.ok(router?.connected);
    const next = seen("receipt").length + 1;
    router.send({ message, ...flags });
    const { receipt } = await wait("receipt", next);
    assert.ok(receipt);
    return receipt;
  }
  /** @param {string} text @param {object} [fields] */
  const turn = (text, fields = {}) => ({ id: randomUUID(), occurredAt: new Date().toISOString(), kind: "request", text, ...fields });
  /** @param {string} taskId @param {Report["state"]} state */
  async function report(taskId, state) {
    assert.ok(router?.connected);
    for (;;) {
      const next = seen("report").length + 1;
      router.send({ report: taskId });
      const result = (await wait("report", next)).report;
      if (result?.state === state) return result;
      await delay(10, undefined, { signal });
    }
  }
  try {
    for (const role of ["host", "worker"]) {
      mkdirSync(join(dir, role));
      writeFileSync(join(dir, role, "public.json"), JSON.stringify(rows));
    }
    await boot();
    assert.equal((await send(turn(domain.overview), { guest: true })).disposition, "denied");
    await send(turn("Hello"));
    const greeting = await wait("reply");
    assert.match(greeting.text ?? "", /^Hello!/);
    console.log(name + " > " + greeting.text);
    await send(turn(domain.request));
    const topic = await wait("clarify");
    assert.equal(topic.text, domain.clarify);
    const choose = turn(domain.groups[0], { inReplyTo: topic.id });
    const first = await send(choose);
    assert.ok(first.taskId);
    const question = await wait("needs_input");
    assert.equal(question.text, domain.question);
    const other = await send(turn(domain.overview));
    assert.ok(other.taskId && other.taskId !== first.taskId);
    assert.equal((await report(other.taskId, "ready")).conclusion, String(rows.length));
    assert.equal(seen("digest").length, 0);
    console.log(domain.request + " " + domain.clarify + " " + domain.groups[0] + ". " + domain.question);
    console.log("While waiting, verified " + rows.length + " entries. Held until the reader is free.");
    await send(turn("What needs me?"));
    const overview = (await wait("progress")).text;
    assert.ok(overview?.includes("Your reply is needed") && overview.includes("held while busy"));
    if (process.argv.includes("--overview")) console.log(overview);

    await boot();
    assert.ok(router && worker);
    assert.equal((await report(other.taskId, "ready")).conclusion, String(rows.length));
    assert.equal((await send(turn(domain.places[0], { inReplyTo: question.id }))).taskId, first.taskId);
    await wait("restored");
    const edit = turn(domain.correction, { kind: "correction", replyTo: choose.id });
    assert.equal((await send(edit)).disposition, "accepted_follow_up");
    worker.send("release");
    const held = await report(first.taskId, "ready");
    assert.equal(held.conclusion, list);
    assert.equal(seen("digest").length, 0);
    router.send({ busy: false });
    const result = await report(first.taskId, "sent");
    assert.equal(result.inputVersion, 3);
    assert.equal(result.conclusion, list);
    assert.equal(seen("needs_input").length, 1);
    assert.equal((await send(turn("late", { inReplyTo: question.id }))).taskId, undefined);
    const digest = await wait("digest");
    const total = await report(other.taskId, "sent");
    assert.ok(digest.buttons && digest.text?.includes(list));
    assert.equal(total.digestId, result.digestId);
    assert.deepEqual(digest.buttons, [total, result].map(r => ({ inReplyTo: r.digestId, item: r.deliveryId })));
    console.log("After replacement > " + domain.places[0] + ". " + domain.correction + " " + list);

    const follow = turn("How many match?", { kind: "revise", ...digest.buttons[1] });
    const final = await send(follow);
    assert.ok(final.taskId && final.taskId !== first.taskId);
    assert.equal((await report(final.taskId, "sent")).conclusion, count);
    assert.ok((await wait("digest", 2)).text?.endsWith(count));
    assert.equal((await send(follow, { lookup: true })).taskId, final.taskId);
    assert.equal((await send(follow)).disposition, "duplicate");
    assert.deepEqual(await report(first.taskId, "sent"), result);
    console.log("How many match? " + count);

    // A plausible citation to a different Worker snapshot cannot prove this answer.
    await stop();
    writeFileSync(join(dir, "worker", "public.json"), JSON.stringify(rows.slice(1)));
    await boot();
    router.send({ busy: false });
    const forged = await send(turn(domain.overview));
    assert.ok(forged.taskId);
    for (;;) {
      const next = seen("overview").length + 1;
      router.send({ overview: true });
      const { view } = await wait("overview", next);
      assert.ok(view && view.state !== "unavailable");
      if (view.items.some(item => item.reason === "verification_failed")) break;
      await delay(10, undefined, { signal });
    }
    await send(turn("What needs me?"));
    const stopped = (await wait("progress", 2)).text;
    assert.ok(stopped?.includes("Verification failed. Work stopped"));
    if (process.argv.includes("--overview")) console.log(stopped);
    await stop();
    assert.equal(seen("digest").length, 2);
    assert.equal(seen("result_ready").length, 0);
    assert.equal(seen("reply").length, 1);
    assert.equal(seen("clarify").length, 1);
    console.log("Guest, stale reply and mismatched evidence blocked. Three reports in two digests.");
  } finally {
    await stop();
    rmSync(dir, { recursive: true, force: true });
  }
}

await run("catalog", catalog, "Rivers", "1");
await run("revisions", revisions, "a14, a16", "2");
