import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { defineSuperAgentWorker, observationSnapshotId } from "axon/sdk";

const [, , workerId, routerUrl] = process.argv;
const authToken = process.env.AXON_TOKEN;
assert.ok(authToken);
const read = () => readFileSync("release.txt");
const snapshot = { name: "release", sha256: createHash("sha256").update(read()).digest("hex"), read };
/** @type {import("axon/sdk").SuperAgentWorkerOptions<string>} */
const options = {
  name: "release-check", revision: "v1", scope: "builds", memory: {},
  observationSnapshot: snapshot,
  planner: job => ({ goal: job.input, steps: ["Check the build"] }),
  execute(job, control) {
    if (job.previous) {
      assert.equal(workerId, "spare");
      assert.equal(job.previous.length, 1);
      const prior = job.previous[0].history;
      assert.deepEqual(prior.map(row => row.kind), ["request", "observation", "correction", "correction", "observation"]);
      assert.equal(prior[0].input, "Check the release after CI");
      assert.equal(prior[4].input, "pass 9ab317f2");
      process.send?.({ event: "revised" });
      return prior[4].input.slice(5, 12);
    }
    assert.equal(workerId, "primary");
    assert.equal(job.inputVersion, 1);
    assert.ok(control.waitForObservation);
    process.send?.({ event: "parked" });
    return control.waitForObservation("release");
  },
  continuation: {
    revision: "v1",
    parse(value) { assert.equal(value, "release"); return value; },
    async resume(job) {
      process.send?.({ event: "resumed", value: job.inputVersion });
      assert.equal(workerId, "spare");
      if (job.request === "Check the second release after CI") {
        assert.equal(job.inputVersion, 2);
        assert.equal(job.input, job.request);
        const latest = job.observations?.at(-1);
        assert.ok(latest && latest.value === "pass 7f2ac873");
        return read().toString() + " " + latest.value.slice(5, 12);
      }
      assert.equal(job.inputVersion, 5);
      assert.equal(job.goal, job.input);
      const corrections = [];
      for (const v of [3, 4]) {
        const entry = await job.memory?.recall(v);
        assert.equal(entry?.kind, "correction");
        corrections.push(entry.input);
      }
      assert.deepEqual(corrections, ["Only report a passing build", "Only give me the version and short passing commit; no links"]);
      const latest = job.observations?.at(-1);
      assert.ok(latest && latest.inputVersion === 5 && latest.value.startsWith("pass "));
      return read().toString() + " " + latest.value.slice(5, 12);
    },
  },
};
const worker = defineSuperAgentWorker(options)({ workerId, routerUrl, authToken, autoReconnect: false });
await worker.connect();
process.send?.({ event: "connected", value: observationSnapshotId(snapshot.name, snapshot.sha256) });
