import assert from "node:assert/strict";
import { EventEmitter, once } from "node:events";
import { readFile } from "node:fs/promises";
import { defineSuperAgentWorker } from "axon/sdk";

const controls = new EventEmitter();
const [, , routerUrl, mode] = process.argv;
const authToken = process.env.AXON_TOKEN;
assert.ok(authToken && !process.env.CHECKLIST_READER);

// Fixture only. Delay delivery of the real outbox frame, never manufacture a receipt.
let acceptId = "", parkId = "";
let blocked = mode === "early" || mode === "restart";
controls.once("release", () => { blocked = false; });
/** @type {import("axon/worker-sdk").WorkerClientTransportHooks} */
const hooks = {
  async onBeforeSend(msg) {
    if (msg.type === "attempt.accept" && msg.accepted) {
      acceptId ||= msg.messageId;
      assert.equal(msg.messageId, acceptId);
      if (blocked) return (await once(controls, "release"))[0];
    }
    if (msg.type === "attempt.status" && msg.agentObservationWait) parkId = msg.messageId;
  },
  onBeforeReceive(msg) {
    assert.doesNotMatch(JSON.stringify(msg), /UNTRUSTED/);
    if (msg.type !== "message.ack" || !["processed", "duplicate"].includes(msg.stage)) return;
    if (msg.targetMessageId === acceptId) process.send?.({ event: "accepted" });
    if (msg.targetMessageId === parkId) process.send?.({ event: "parked" });
  },
};

/** @param {import("axon/sdk").AgentJob} job @param {string} attemptId */
async function check(job, attemptId) {
  assert.equal(job.inputVersion, 2);
  assert.deepEqual(job.observations, [{ inputVersion: 2, revision: 1, value: "atlas.2" }]);
  const fact = await job.memory?.recall(2);
  assert.ok(fact?.kind === "observation" && fact.input === "atlas.2");
  const catalog = JSON.parse(await readFile("catalog.json", "utf8"));
  process.send?.({ event: "read", attemptId });
  return fact.input + (catalog.atlas[1].includes("rainMap") ? " exports rainMap" : " lacks rainMap");
}

/** @param {unknown} name */
function parse(name) { assert.equal(name, "atlas"); return name; }

const createWorker = defineSuperAgentWorker({
  name: "catalog", scope: "public", revision: "v1", memory: {},
  planner: ({ request }) => ({ goal: request, steps: ["Inspect the selected release"] }),
  async execute(job, control) {
    if (job.inputVersion === 2) return check(job, control.attemptId);
    assert.ok(control.waitForObservation);
    try {
      return control.waitForObservation("atlas");
    } finally {
      process.send?.({ event: "cleanup", attemptId: control.attemptId });
      await once(controls, "finish");
    }
  },
  continuation: {
    revision: "v1", parse,
    resume: (job, _name, { attemptId }) => check(job, attemptId),
  },
});
const connection = { workerId: "catalog", routerUrl, authToken, autoReconnect: false, hooks };
const worker = createWorker(connection);
process.on("message", async (/** @type {{op:string, url?:string}} */ command) => {
  if (!command.url) return controls.emit(command.op, true);
  // Lose the old socket's send. The same Worker flushes its own outbox on reconnect.
  controls.emit("release", false);
  await worker.disconnect();
  worker.setRouterUrl(command.url);
  await worker.connect();
});
await worker.connect();
