import Database from "better-sqlite3";
import { describe, expect, it } from "vitest";
import { SqliteAgentInbox } from "../src/core/store/agent-inbox.js";
import { ConversationJournalStore } from "../src/sdk/conversation-journal.js";
import { createTempDbPath } from "./helpers.js";

const scope = "a".repeat(64), other = "b".repeat(64), delivery = "c".repeat(64);
const fingerprint = "d".repeat(64), hashes = ["1".repeat(64), "2".repeat(64)];
const source = "catalog:demo", text = "Show the blue shelves";

function seed(inbox: SqliteAgentInbox, ...ids: string[]) {
  for (const id of ids) {
    inbox.insert({ source, id, identity: { kind: "catalog", instanceId: "demo", selfActorId: "assistant" },
      message: { kind: "request", id, text, occurredAt: "2026-01-01T00:00:00Z",
        principal: { actorId: "reader", verified: true }, conversationRef: "room-a" },
      name: "catalog", attention: false, revision: "r1", policyRevision: "p1", expiresAt: 1_900_000_000_000 });
  }
}

describe("Private agent conversation references", () => {
  it("creates the journal lazily on the inbox connection and publishes only confirmed scoped slots", () => {
    const db = new Database(":memory:");
    try {
      const inbox = new SqliteAgentInbox(db);
      seed(inbox, "original", "answer");
      expect(db.prepare("SELECT 1 FROM sqlite_master WHERE name = 'conversation_claims'").get()).toBeUndefined();
      const refs = inbox.references(() => 10);
      const sequence = refs.claim(scope, delivery, source, "original", fingerprint);
      expect(refs.claim(scope, delivery, source, "original", fingerprint)).toBe(sequence);
      expect(() => refs.claim(other, delivery, source, "original", fingerprint)).toThrow();
      expect(() => refs.claim(scope, delivery, source, "answer", fingerprint)).toThrow();
      expect(() => refs.claim(scope, delivery, source, "original", other)).toThrow();
      expect(() => refs.confirm(scope, delivery, sequence + 1, hashes)).toThrow();
      expect(() => refs.confirm(scope, delivery, sequence, [text])).toThrow();
      expect(refs.resolve(scope, delivery)).toBeUndefined();
      expect(refs.consume(scope, delivery, source, "answer")).toBe(false);

      refs.confirm(scope, delivery, sequence, hashes);
      refs.confirm(scope, delivery, sequence, hashes);
      expect(() => refs.confirm(scope, delivery, sequence, [...hashes].reverse())).toThrow();
      expect(refs.resolve(other, delivery)).toBeUndefined();
      expect(refs.resolve(scope, delivery)).toEqual({ source, id: "original", hashes });
      const records = [db.prepare("SELECT * FROM conversation_claims").all(),
        db.prepare("SELECT * FROM conversation_replies").all()];
      for (const raw of [source, "original", text]) expect(JSON.stringify(records)).not.toContain(raw);

      db.prepare("UPDATE conversation_replies SET ids = ?").run(JSON.stringify([other]));
      expect(refs.resolve(scope, delivery)).toBeUndefined();
      expect(refs.consume(scope, delivery, source, "answer")).toBe(false);
      new ConversationJournalStore(db).close();
      expect(db.open).toBe(true);
    } finally { db.close(); }
  });

  it("persists one winning answer per question and rejects rebinding that answer on restart", () => {
    const tmp = createTempDbPath();
    let db = new Database(tmp.dbPath);
    try {
      const inbox = new SqliteAgentInbox(db);
      seed(inbox, "original", "another", "answer", "different");
      const refs = inbox.references(() => 10);
      const second = "e".repeat(64);
      for (const [key, id] of [[delivery, "original"], [second, "another"]]) {
        refs.confirm(scope, key, refs.claim(scope, key, source, id, fingerprint), hashes);
      }
      expect(refs.consume(scope, delivery, source, "missing")).toBe(false);
      expect(refs.consume(other, delivery, source, "answer")).toBe(false);
      expect(refs.consume(scope, delivery, "other", "answer")).toBe(false);
      expect(refs.consume(scope, delivery, source, "answer")).toBe(true);
      db.close();
      db = new Database(tmp.dbPath);
      const restored = new SqliteAgentInbox(db).references(() => 11);
      db.pragma("query_only = ON");
      expect(restored.consumedBy(scope, delivery)).toEqual({ source, id: "answer" });
      expect(restored.consumedBy(other, delivery)).toBeUndefined();
      db.pragma("query_only = OFF");
      expect(restored.consume(scope, delivery, source, "answer")).toBe(true);
      expect(restored.consume(scope, delivery, source, "different")).toBe(false);
      expect(restored.consume(scope, second, source, "answer")).toBe(false);
      expect(restored.consume(scope, second, source, "different")).toBe(true);
    } finally { db.close(); tmp.cleanup(); }
  });

  it("joins the Router transaction and cannot revive expired references by rolling back the clock", () => {
    const db = new Database(":memory:");
    try {
      let time = 0;
      const inbox = new SqliteAgentInbox(db);
      seed(inbox, "original", "answer");
      const refs = inbox.references(() => time);
      const sequence = refs.claim(scope, delivery, source, "original", fingerprint);
      expect(() => inbox.transaction(() => {
        refs.confirm(scope, delivery, sequence, hashes);
        throw new Error("interrupted");
      })).toThrow("interrupted");
      expect(refs.resolve(scope, delivery)).toBeUndefined();
      refs.confirm(scope, delivery, sequence, hashes);
      expect(refs.consume(scope, delivery, source, "answer")).toBe(true);
      time = 86_400_000;
      expect(refs.resolve(scope, delivery)).toBeUndefined();
      time = 0;
      expect(refs.consumedBy(scope, delivery)).toBeUndefined();
      expect(refs.consume(scope, delivery, source, "answer")).toBe(false);
      expect(() => refs.claim(scope, delivery, source, "original", fingerprint)).toThrow();
    } finally { db.close(); }
  });
});
