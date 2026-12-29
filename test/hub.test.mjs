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
    id: "im", async start(emit) { this.user = emit; },
    async stop() {},
    async send(thread, text, level) { output.push({ thread, text, level }); return {}; },
  };
  return { store, dir, channel, output };
}
function message(text) {
  return { id: text, threadId: "A", userId: "alex", channelId: "im", timestamp: Date.now(), text };
}
function event(title) {
  return { dedupKey: title, source: "github", threadId: "A", title, summary: title, payload: {} };
}
function done(reply, sessionId = "s") {
  return { reply, sessionId, status: "completed" };
}

test("five tables, append-only paged originals, subscriptions and durable dedup", t => {
  const { store, dir } = fixture(t);
  const tables = store.db.prepare("SELECT name FROM sqlite_master WHERE type='table'").pluck().all();
  assert.deepEqual(tables.sort(), ["events_dedup", "goals", "pending_gates", "sessions", "subscriptions"]);
  const input = { dedupKey: "one", ...message(" 😀\n  发原文！  ") };
  const add = () => store.enqueue("user", input, "L2_INTERRUPT");
  assert.ok(add());
  assert.ok(!add());
  store.enqueue("user", { ...message("发原文2"), dedupKey: "two" }, "L2_INTERRUPT");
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
    batches.push(batch.map(m => m.source === "user" ? m.text : JSON.parse(m.text).title));
    return done(batch[0].source === "user" ? "😀".repeat(451) : "digest");
  });
  const trigger = { id: "github", async start(emit) { this.fire = emit; }, async stop() { this.stopped = true; } };
  await hub.start([trigger]);
  const start = Date.now();
  await trigger.fire(event("a"));
  await trigger.fire(event("b"));
  await trigger.fire(event("a"));
  await hub.trigger(event("c"), "L0_SILENT");
  await channel.user(message("user"));
  await channel.user(message("user"));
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
    const text = row.source === "user" ? row.text : JSON.parse(row.text).title;
    seen.push(text);
    if (seen.length === 1) await delay(10000, null, { signal });
    return done(text, "resumable");
  });
  await hub.start();
  await hub.trigger(event("alert"), "L2_INTERRUPT");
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
    "x", async () => done("receipt"), () => {});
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
    return done(row.text);
  }, error => errors.push(error));
  await hub.start();
  hub.user(message("bad"));
  hub.user(message("next"));
  await hub.drain();
  assert.equal(errors.length, 1);
  assert.deepEqual(output.map(o => o.text), ["next"]);
  await hub.stop();
});

test("inbound IDs deduplicate within a channel and the original user reaches the inbox", async t => {
  const { store, channel } = fixture(t);
  const seen = [];
  const hub = new EventHub(store, channel, "x", async ([row]) => {
    seen.push([row.userId, row.text]);
    return done("ok");
  });
  await hub.start();
  const input = message("original");
  await channel.user(input);
  await channel.user({ ...input, text: "duplicate" });
  await channel.user({ ...input, channelId: "other", text: "independent" });
  await hub.drain();
  assert.deepEqual(seen, [["alex", "original"], ["alex", "independent"]]);
  await hub.stop();
});
