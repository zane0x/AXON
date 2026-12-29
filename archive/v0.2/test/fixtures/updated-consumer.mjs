import assert from "node:assert/strict";
import fs from "node:fs";

const completed = [];
const blue = "count only blue items", red = "count only red items";
const cases = [
  { name: "fixed", fix: true }, { name: "question", ask: true },
  { name: "twice", twice: true }, { name: "first", correct: true },
  { name: "expired" }, { name: "on-retry", reviseRetry: true },
  { name: "stale", stale: true }, { name: "missing", missing: true },
  { name: "gap", twice: true, missing: true }, { name: "negative", twice: true, stage: "rejected" },
  { name: "weak", twice: true, stage: "received" }, { name: "denied" }, { name: "legacy" },
];

export async function exerciseUpdates({ api, until, delivered, log, jobs, results, processed, changes, missing }) {
  for (const exclusive of [false, true]) for (const test of cases) {
    const thread = (exclusive ? "private-" : "shared-") + test.name;
    const send = async (version, text) => {
      const event = { source: exclusive ? "library" : "catalog", eventId: thread + "-" + version,
        occurredAt: "2026-01-01T00:00:00Z", subscriptionKey: thread,
        kind: text ? "amend" : "count", payload: { thread, text } };
      if (!exclusive) return api("events", event);
      fs.writeFileSync("thread.tmp", JSON.stringify(event));
      fs.renameSync("thread.tmp", "thread.json");
    };
    await send(1);
    const find = async () => (await api("tasks")).tasks.find(t => t.title === thread);
    await until(async () => (await find())?.status === "RUNNING");
    const { taskId: id, activeAttemptId: original } = await find();
    const detail = () => api("tasks/" + id);
    const initial = jobs.get(original);
    assert.equal(initial.packet.inputVersion, 1);
    assert.equal(initial.packet.goal, "count all items");
    if (test.ask) {
      await initial.callbacks.requestInput({ kind: "clarification", requestId: "group", prompt: "Which group?" });
      await until(() => delivered(id).length === (exclusive ? 1 : 2));
      assert.ok(delivered(id).every(m => m.body.kind === "needs_input"));
    }
    const notices = () => delivered(id).filter(m => m.body.kind !== "needs_input");
    if (test.missing) missing.add(original);
    initial.stages = { 2: test.stage };
    const amend = async (attemptId, version, text) => {
      await send(version, text);
      await until(() => changes.some(m => m.attemptId === attemptId && m.inputVersion === version));
      if (!(version === 2 && test.missing)) {
        const receipt = version === 2 && test.stage ? test.stage : "processed";
        await until(async () => (await detail()).messages.some(m => m.messageId === changes.at(-1).deliveryId &&
          m.deliveryState === receipt));
      }
      const { task, attempts } = await detail();
      assert.equal(task.activeAttemptId, attemptId);
      assert.equal(task.status, "RUNNING");
      assert.equal(task.inputVersion, version);
      assert.equal(attempts.at(-1).dispatchedInputVersion, version);
      assert.equal(attempts.at(-1).acceptedInputVersion, version === 2 && (test.missing || test.stage) ? 1 : version);
    };
    await amend(original, 2, blue);
    if (test.twice) await amend(original, 3, red);
    const texts = test.twice ? [blue, red] : [blue];
    assert.deepEqual(changes.filter(m => m.taskId === id).map(m => [m.attemptId, m.inputVersion, m.content]),
      texts.map((text, i) => [original, i + 2, text]));
    const report = async (attemptId, inputVersion, conclusion) => {
      await jobs.get(attemptId).callbacks.deliverResult({ inputVersion, conclusion,
        evidence: [{ id: "list", kind: "entry", source: "catalog", excerpt: "group" }],
        artifacts: [], unresolved: [], metadata: { verified: true } });
      await until(() => processed.has(results.get(attemptId)));
    };
    let version = test.twice ? 3 : 2;
    await report(original, test.stale ? 1 : version, test.correct ? "2" : "4");
    const withheld = test.stale || test.stage || test.missing || ["legacy", "denied"].includes(test.name);
    const repair = !test.correct && !withheld;
    if (repair) {
      assert.deepEqual(notices(), []);
      const { task, attempts, reworkBudget } = await detail();
      assert.equal(attempts.length, 2, JSON.stringify({ thread, status: task.status, version, reworkBudget }));
      const next = task.activeAttemptId;
      await until(async () => (await detail()).task.status === "RUNNING");
      const { packet } = jobs.get(next);
      assert.notEqual(next, original);
      assert.equal(packet.inputVersion, version);
      assert.equal(packet.goal, "count all items");
      assert.equal(packet.context.shelf, "west");
      assert.equal(packet.context.reworkInstructions, "Recount the requested group.");
      assert.deepEqual(packet.context.subscriptionEvents.map(e => e.summary), texts);
      assert.deepEqual(packet.context.reworkInputs, texts.map((content, i) =>
        ({ inputVersion: i + 2, content, substantive: true })));
      assert.doesNotMatch(JSON.stringify(packet), /opaque-|library-host/);
      if (test.reviseRetry) await amend(next, ++version, red);
      await report(next, version, test.fix ? "2" : "4");
    }
    const success = test.correct || test.fix;
    const review = repair && !success;
    const { attempts, task, reworkBudget } = await detail();
    assert.equal(attempts.length, repair ? 2 : 1);
    assert.equal(task.status, success ? "COMPLETED" : "VERIFYING");
    assert.equal(task.pendingInputRequestJson, null);
    assert.equal(reworkBudget.used, Number(repair));
    assert.equal(reworkBudget.remaining, 1 - Number(repair));
    const verified = test.stale ? [] : [test.twice ? 3 : 2];
    if (repair) verified.push(version);
    assert.deepEqual(log().filter(m => m.checked === id).map(m => [m.inputVersion, m.group, m.count]),
      verified.map(v => v === 2 ? [2, "blue", 2] : [3, "red", 1]));
    const expired = test.name === "expired";
    assert.deepEqual(notices().map(m => m.sink).sort(), withheld || (expired && exclusive) ? [] :
      exclusive ? ["exclusive"] : review ? ["primary"] : ["backup", "primary"]);
    for (const { body } of notices()) {
      assert.equal(body.attemptId, attempts.at(-1).attemptId);
      assert.equal(body.kind, review ? "review_required" : "result_ready");
      if (exclusive) {
        assert.equal(body.conversationRef, "opaque-" + thread);
        assert.equal(body.inputVersion, version);
      }
      if (review) {
        assert.equal(body.summary, version === 2 ? "Check the blue count." : "Check the red count.");
        assert.deepEqual(body.review, { reason: "rework_budget_exhausted", inputVersion: version,
          used: 1, remaining: 0, prompt: "Confirm the group or stop." });
      } else assert.equal(body.summary, "blue count is 2");
    }
    if (exclusive && review) assert.ok(log().some(m => m.scope === id && m.version === version));
    completed.push({ id, exclusive, review, version, expired, attempts: attempts.length, sent: delivered(id) });
  }
}

export async function recoveredUpdates({ api, until, delivered, log }) {
  for (const { id, exclusive, review, version, expired, attempts, sent } of completed) {
    const detail = () => api("tasks/" + id);
    if (review) await until(async () => (await detail()).notifications.some(n =>
      n.kind === "review_required" && n.status === (expired ? "suppressed" : "sent")));
    const after = await detail();
    assert.equal(after.attempts.length, attempts);
    assert.equal(after.reworkBudget.used, attempts - 1);
    assert.equal(after.notifications.filter(n => n.kind === "review_required").length, Number(review));
    if (review && !expired && !exclusive) {
      assert.deepEqual(delivered(id), [...sent, { sink: "backup", body: sent.at(-1).body }]);
    } else assert.deepEqual(delivered(id), sent);
    if (review && !expired && exclusive) {
      const lookup = sent.at(-1).body.deliveryId;
      assert.deepEqual(log().filter(m => m.lookup === lookup), [{ lookup, version }]);
    }
  }
}
