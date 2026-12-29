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
import { fixture } from "./reader-data.mjs";

/** @typedef {import("node:child_process").ChildProcess} Child */
/** @typedef {{event:string, value?:string, valid?:boolean, version?:number, deliveryId?:string, taskId?:string}} Observation */
/** @param {"delta"|"bay"|"spurious"|"proof"|"revoked"} mode */
async function run(mode) {
  const dir = mkdtempSync(join(tmpdir(), "axon-reader-"));
  const AXON_TOKEN = randomUUID(), signal = AbortSignal.timeout(12000);
  let routerUrl = "";
  /** @type {Child | undefined} */
  let router;
  /** @type {Child | undefined} */
  let worker;
  /** @type {Observation[]} */
  const observations = [];
  /** @param {Observation} item */
  const record = item => observations.push(item);
  /** @param {string} event */
  const all = event => observations.filter(item => item.event === event);
  const calls = () => all("read").map(item => item.value);
  /** @param {string} event */
  async function wait(event, count = 1) {
    while (all(event).length < count) {
      if (signal.aborted) throw Error("Missing " + event + " after " + JSON.stringify(observations));
      await delay(10);
    }
    return all(event)[count - 1];
  }

  async function boot() {
    router = fork(new URL("../dist/cli/index.js", import.meta.url), [
      "router", "start", "--db", "library.db", "--port", "0", "--allow-worker", "notes",
      "--super-agent", fileURLToPath(new URL("./reader-host.mjs", import.meta.url)),
    ], { cwd: join(dir, "host"), execArgv: [], stdio: ["ignore", "pipe", "inherit", "ipc"],
      env: { AXON_TOKEN, NOTES_READER: "reader" } });
    router.on("message", record);
    assert.ok(router.stdout);
    const [line] = await once(createInterface({ input: router.stdout }), "line", { signal });
    const { event, url } = JSON.parse(line);
    assert.equal(event, "router_started");
    routerUrl = url;
    const next = all("connected").length + 1;
    worker = fork(new URL("./reader-worker.mjs", import.meta.url), [url], {
      cwd: join(dir, "worker"), execArgv: [], stdio: ["ignore", "ignore", "inherit", "ipc"],
      env: { AXON_TOKEN, NOTES_WORKER: mode, SLOW_NOTE: mode === "delta" ? "desk" : "" },
    });
    worker.on("message", record);
    await wait("connected", next);
  }
  async function shutdown() {
    for (const child of [worker, router]) {
      if (!child || child.exitCode !== null || child.signalCode) continue;
      const closed = once(child, "exit");
      child.kill(child === worker ? "SIGKILL" : "SIGTERM");
      await closed;
    }
  }
  /** @param {string} id @param {string} text @param {{replyTo?:string,inReplyTo?:string}} [link] */
  async function send(id, text, link = {}) {
    const next = all("receipt").length + 1;
    assert.ok(router?.connected);
    router.send({ id, text, kind: link.replyTo ? "correction" : "request", ...link });
    assert.equal((await wait("receipt", next)).value, id === "find" ? "accepted" : "accepted_follow_up");
  }

  // Only the synthetic supervisor observes the authenticated Router history.
  async function checkProgress() {
    const taskId = all("receipt")[0].taskId;
    assert.ok(taskId && all("receipt").every(m => m.taskId === taskId));
    const url = new URL("/api/v1/tasks/" + encodeURIComponent(taskId), routerUrl);
    const expected = {
      delta: ["reader:v1:1", "reader:v3:1", "reader:v3:2", "reader:v3:3"],
      bay: ["reader:v1:1", "reader:v1:2", "reader:v1:3", "reader:v1:4"],
      spurious: [], revoked: ["reader:v1:1"],
    };
    for (;;) {
      const response = await fetch(url, { signal, redirect: "error", headers: { authorization: "Bearer " + AXON_TOKEN } });
      assert.ok(response.ok);
      const { task, attempts, messages } = await response.json();
      assert.equal(attempts.length, 1);
      const decision = attempts[0].verificationJson && JSON.parse(attempts[0].verificationJson);
      if (!decision && task.status !== "FAILED") { await delay(10, undefined, { signal }); continue; }
      if (mode === "spurious" || mode === "revoked") assert.equal(task.status, "FAILED");
      else assert.equal(decision.status, mode === "proof" ? "rejected" : "verified");
      if (mode === "proof") assert.deepEqual(decision.reasons, ["independent_check_failed"]);
      const checkpoints = [];
      for (const m of messages) {
        if (m.direction !== "inbound" || m.msgType !== "attempt.status" || m.deliveryState !== "processed") continue;
        const { kind, checkpointId } = JSON.parse(m.payloadJson);
        if (kind === "progress") checkpoints.push(checkpointId);
      }
      assert.deepEqual(checkpoints, expected[mode === "proof" ? "bay" : mode]);
      if (mode === "delta") console.log("4 completed reads. No progress credit for the cancelled read.");
      return;
    }
  }

  try {
    const delta = mode === "delta";
    const data = JSON.stringify(fixture(delta ? "delta" : "bay"));
    for (const role of ["host", "worker"]) {
      mkdirSync(join(dir, role));
      writeFileSync(join(dir, role, "catalog.json"), data, { mode: 0o444 });
    }
    await boot();
    await send("find", "Find the latest eligible note. Exclude drafts.");
    if (delta) {
      const question = await wait("needs_input");
      assert.equal(question.value, "Which area, North or South?");
      assert.ok(question.deliveryId);
      await shutdown();
      await boot();
      await send("area", "North", { inReplyTo: question.deliveryId });
      await wait("read", 2);
      assert.deepEqual(calls(), ["list", "desk"]);
      await send("narrow", "Field notes only.", { replyTo: "find" });
      await wait("aborted");
      console.log("Saved list restored. The correction cancelled the unfinished desk read.");
    }

    if (mode === "revoked") {
      await wait("read", 2);
      router?.send("revoke");
      await wait("revoked");
      worker?.send("release");
      assert.equal((await wait("blocked")).value, "forbidden");
      assert.deepEqual(calls(), ["list", "cove"]);
      console.log("Revocation blocked further reads.");
    } else if (mode === "spurious") {
      assert.equal((await wait("blocked")).value, "unknown_tool");
      assert.deepEqual(calls(), []);
      console.log("Unknown tool blocked before any read.");
    } else if (mode === "proof") {
      const rejected = await wait("verify");
      assert.equal(rejected.value, "Terns arriving [list, cove, survey]");
      assert.equal(rejected.valid, false);
      console.log("Verifier rejected the incomplete proof.");
    } else {
      const result = await wait("result_ready");
      assert.equal(result.value, delta ? "Herons nesting [list, marsh, seal]" : "Terns arriving [list, cove, survey, stamp]");
      assert.deepEqual(calls(), delta ? ["list", "desk", "list", "marsh", "seal"] : ["list", "cove", "survey", "stamp"]);
      assert.equal(all("verify")[0].valid, true);
      assert.equal(all("verify")[0].version, delta ? 3 : 1);
      console.log(mode + " tool calls " + calls().join(" → "));
      console.log("Verified " + result.value);
    }
    await checkProgress();
    await shutdown();
    assert.equal(all("needs_input").length, delta ? 1 : 0);
    assert.equal(all("verify").length, mode === "revoked" || mode === "spurious" ? 0 : 1);
    assert.equal(all("result_ready").length, delta || mode === "bay" ? 1 : 0);
  } finally {
    await shutdown();
    rmSync(dir, { recursive: true, force: true });
  }
}

await run("delta");
await run("bay");
await run("spurious");
await run("proof");
await run("revoked");
