// A private transport can show the question before its send promise resolves.
import assert from "node:assert/strict";
import { fork } from "node:child_process";
import { randomUUID } from "node:crypto";
import { EventEmitter, once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";

/** @typedef {{event:string, room?:string, text?:string, id?:string, attemptId?:string, inputVersion?:number,
 * receipt?:import("axon/sdk").AgentReceipt, detail?:import("axon/sdk").AgentWorkDetail}} Notice */
/** @param {"live" | "restart" | "unknown"} mode */
async function read(mode) {
  const cwd = mkdtempSync(join(tmpdir(), "axon-quoted-"));
  const AXON_TOKEN = randomUUID(), room = "central", signal = AbortSignal.timeout(15_000);
  const events = new EventEmitter();
  /** @type {Notice[]} */
  const log = [];
  /** @type {import("node:child_process").ChildProcess[]} */
  const children = [];
  /** @param {Notice} n */
  function record(n) { log.push(n); events.emit(n.event, n); }
  /** @param {string} event */
  const seen = event => log.filter(n => n.event === event);
  /** @param {string} event @returns {Promise<Notice>} */
  async function wait(event) { return seen(event)[0] ?? (await once(events, event, { signal }))[0]; }
  async function stop() {
    for (const child of children.reverse()) {
      if (child.signalCode || child.exitCode !== null) continue;
      const closed = once(child, "exit");
      child.kill("SIGKILL");
      await closed;
    }
    children.length = 0;
  }
  /** @param {string} [sent] */
  async function boot(sent) {
    const router = fork(new URL("../dist/cli/index.js", import.meta.url), [
      "router", "start", "--db", "hours.db", "--port", "0", "--allow-worker", "hours",
      "--super-agent", fileURLToPath(new URL("./answers-host.mjs", import.meta.url)),
    ], { cwd, execArgv: [], stdio: ["ignore", "pipe", "inherit", "ipc"],
      env: { AXON_TOKEN, HOURS_READER: "pat", HOURS_DEFER: "yes", HOURS_SENT: sent } });
    children.push(router);
    router.on("message", record);
    assert.ok(router.stdout);
    const [line] = await once(createInterface({ input: router.stdout }), "line", { signal });
    const { event, url } = JSON.parse(line);
    assert.equal(event, "router_started");
    function connect() {
      const worker = fork(new URL("./answers-worker.mjs", import.meta.url), [url], { cwd, execArgv: [], env: { AXON_TOKEN } });
      children.push(worker);
      worker.on("message", record);
    }
    /** @param {object} command @returns {Promise<Notice>} */
    async function send(command) {
      const next = once(events, "response", { signal });
      router.send({ room, ...command });
      return (await next)[0];
    }
    return { router, send, connect };
  }
  /** @param {string} text @param {string} [inReplyTo]
   * @returns {Omit<import("axon/sdk").AgentMessage, "principal" | "conversationRef">} */
  function request(text, inReplyTo) {
    return { id: randomUUID(), kind: "request", text, occurredAt: new Date().toISOString(), inReplyTo };
  }

  try {
    let host = await boot();
    const { receipt: root } = await host.send({ message: request("Opening hours for Central") });
    assert.ok(root?.taskId);
    host.connect();
    const question = await wait("needs_input");
    assert.ok(question.id && question.attemptId);
    assert.equal(question.room, room);
    assert.equal(question.text, "Saturday or Sunday?");
    assert.equal(question.inputVersion, 1);
    const message = request("Sunday", question.id);
    const { receipt } = await host.send({ message });
    const pending = { disposition: "unavailable", stage: "received", reason: "answer_received" };
    assert.deepEqual(receipt, pending);
    const { detail } = await host.send({});
    assert.equal(detail?.reason, "input_queued");
    assert.doesNotMatch(JSON.stringify(detail), /Sunday|Saturday/);
    assert.ok(!detail.timeline.some(e => e.kind === "input" || e.version === 2));
    for (const name of ["resume", "verify", "digest"]) assert.equal(seen(name).length, 0);
    console.log(mode, receipt.reason, detail.reason, "before send confirmation");

    if (mode === "restart") {
      // The synthetic transport retains only its actual delivery ID. No answer is resubmitted.
      await stop();
      host = await boot(question.id);
      assert.deepEqual((await host.send({ message, lookup: true })).receipt, pending);
      assert.equal(seen("resume").length, 0);
      host.connect();
    } else {
      if (mode === "unknown") {
        const conflict = await host.send({ message: request("Saturday", question.id) });
        assert.equal(conflict.receipt?.disposition, "withheld");
      }
      const outcome = mode === "live" ? "sent" : "unknown";
      host.router.send({ room, deliveryId: question.id, outcome });
      if (outcome === "unknown") {
        const held = await host.send({ message, lookup: true });
        assert.deepEqual(held.receipt, pending);
        const { detail: waiting } = await host.send({});
        assert.equal(waiting?.reason, "input_queued");
        assert.ok(!waiting.timeline.some(e => e.version === 2));
        assert.equal(seen("needs_input").length, 1);
        for (const name of ["resume", "verify", "digest", "probe"]) assert.equal(seen(name).length, 0);
        console.log("Unknown receipt · no second send, no continuation");
        return;
      }
    }

    const report = await wait("digest");
    assert.equal(report.room, room);
    assert.match(report.text ?? "", /Open 10–4/);
    const { receipt: adopted } = await host.send({ message, lookup: true });
    assert.equal(adopted?.stage, "routed");
    assert.equal(adopted.taskId, root.taskId);
    assert.equal(adopted.disposition, "duplicate");
    const { detail: final } = await host.send({});
    assert.equal(final?.conclusion, "Open 10–4");
    for (const kind of ["input", "accepted", "verified"]) {
      assert.equal(final.timeline.filter(e => e.kind === kind && e.version === 2).length, 1, kind);
    }
    for (const name of ["proposal", "execute", "needs_input", "resume", "verify", "digest"]) {
      assert.equal(seen(name).length, 1, name);
    }
    assert.deepEqual(seen("probe").map(n => n.id), mode === "restart" ? [question.id] : []);
    assert.equal(seen("execute")[0].attemptId, question.attemptId);
    assert.equal(seen("resume")[0].attemptId, question.attemptId);
    assert.equal(seen("resume")[0].text, "Sunday");
    console.log(question.attemptId, final.conclusion, "· one question, one v2 resume, one verified reply");
  } finally {
    await stop();
    rmSync(cwd, { recursive: true, force: true });
  }
}

await read("live");
await read("restart");
await read("unknown");
