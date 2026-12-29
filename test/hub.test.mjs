import test from "node:test";
import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, rmSync } from "node:fs";
import { setTimeout as delay } from "node:timers/promises";
import { Store, EventHub } from "axon";

function fixture(t) {
  mkdirSync(".axon", { recursive: true });
  const dir = mkdtempSync(".axon/test-");
  const store = new Store(dir);
  t.after(() => {
    if (store.db.open) store.close();
    rmSync(dir, { recursive: true });
  });
  const output = [];
  const channel = {
    start(emit) { this.user = emit; },
    stop() {},
    async send(thread, text, level) { output.push({ thread, text, level }); },
  };
  return { store, dir, channel, output };
}
function message(text, level = "L1_DIGEST", threadId = "A") {
  return { threadId, text, level, dedupKey: text };
}

test("five tables, append-only paged originals, subscriptions and durable dedup", t => {
  const { store, dir } = fixture(t);
  const tables = store.db.prepare("SELECT name FROM sqlite_master WHERE type='table'").pluck().all();
  assert.deepEqual(tables.sort(), ["events_dedup", "goals", "pending_gates", "sessions", "subscriptions"]);
  const input = message(" 😀\n  发原文！  ");
  const add = () => store.enqueue("user", input, "L2_INTERRUPT");
  assert.ok(add());
  assert.ok(!add());
  store.enqueue("user", message("发原文2"), "L2_INTERRUPT");
  assert.deepEqual(store.verbatim("A", "发原文", 1, 2).map(r => r.text), [input.text]);
  assert.deepEqual(store.verbatim("B"), []);
  assert.throws(() => store.db.exec("UPDATE events_dedup SET text=''"), /immutable/);
  assert.throws(() => store.db.exec("DELETE FROM events_dedup"), /immutable/);
  store.subscribe("A", "watch", true);
  store.close();
  const reopened = new Store(dir);
  assert.equal(reopened.subscribed("A", "watch"), true);
  assert.ok(!reopened.enqueue("user", input, "L2_INTERRUPT"));
  reopened.close();
});

test("one two-second digest per thread, user bypasses delay, L0 stays silent", async t => {
  const { store, channel, output } = fixture(t);
  const batches = [];
  const hub = new EventHub(store, channel, "x", async batch => {
    batches.push(batch.map(m => m.text));
    return { text: batch[0].source === "user" ? "😀".repeat(451) : "digest" };
  });
  const trigger = { start(emit) { this.fire = emit; }, stop() { this.stopped = true; } };
  await hub.start([trigger]);
  const start = Date.now();
  trigger.fire(message("a"));
  trigger.fire(message("b"));
  trigger.fire(message("a"));
  trigger.fire(message("c", "L0_SILENT"));
  channel.user(message("user"));
  await delay(30);
  assert.deepEqual(batches, [["user"]]);
  await hub.drain();
  assert.ok(Date.now() - start >= 1999);
  assert.deepEqual(batches, [["user"], ["a", "b"]]);
  assert.equal(output[0].text, "😀".repeat(450));
  assert.equal(output[1].level, "L1_DIGEST");
  assert.equal(output.length, 2);
  await hub.stop();
  assert.ok(trigger.stopped);
});

test("user aborts a live background turn and interrupted work is redelivered", async t => {
  const { store, channel, output } = fixture(t);
  const seen = [];
  const hub = new EventHub(store, channel, "x", async ([row], signal) => {
    seen.push(row.text);
    if (seen.length === 1) await delay(10000, null, { signal });
    return { text: row.text, sessionId: "resumable" };
  });
  await hub.start();
  hub.trigger(message("alert", "L2_INTERRUPT"));
  await delay(5);
  hub.user(message("question"));
  await hub.drain();
  assert.deepEqual(seen, ["alert", "question", "alert"]);
  assert.deepEqual(output.map(o => o.text), ["question", "alert"]);
  assert.equal(store.session("A", "x"), "resumable");
  await hub.stop();
});

test("delivery survives shutdown between committed response and channel ACK", async t => {
  const { store, dir, channel, output } = fixture(t);
  const hub = new EventHub(store, { ...channel, async send() { throw Error("offline"); } },
    "x", async () => ({ text: "receipt", sessionId: "s" }), () => {});
  await hub.start();
  hub.user(message("one"));
  await delay(10);
  await hub.stop();
  store.close();
  const reopened = new Store(dir);
  assert.equal(reopened.session("A", "x"), "s");
  const recovered = new EventHub(reopened, channel, "x", assert.fail);
  await recovered.start();
  await recovered.drain();
  assert.equal(output[0].text, "receipt");
  await recovered.stop();
  reopened.close();
});

test("a failed turn cannot block later user input or start an automatic inference loop", async t => {
  const { store, channel, output } = fixture(t);
  const errors = [];
  const hub = new EventHub(store, channel, "x", async ([row]) => {
    if (row.text === "bad") throw Error("offline");
    return { text: row.text };
  }, error => errors.push(error));
  await hub.start();
  hub.user(message("bad"));
  hub.user(message("next"));
  await hub.drain();
  assert.equal(errors.length, 1);
  assert.deepEqual(output.map(o => o.text), ["next"]);
  await hub.stop();
});
