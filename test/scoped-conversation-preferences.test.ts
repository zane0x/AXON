import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import ts from "typescript";
import { describe, expect, it } from "vitest";
import {
  ScopedConversationHost,
  SqliteConversationJournal,
  matchesScopedDisclosure,
  type ConversationBinding,
  type ConversationGoal,
  type ConversationScope,
  type ScopedConversationJournal,
  type ScopedConversationReply,
  type ScopedDisclosure,
  type ScopedGoalDetail,
  type ScopedModelTurn,
  type ScopedPreferenceDisclosureCheck,
  type ScopedPreferenceHandoffDecision,
  type ScopedPreferenceProviderHandoff,
  type ScopedPreferenceReadResult,
  type ScopedPreferenceSourceProof,
} from "../src/sdk/index.js";
import { synthesisViewHash } from "../src/sdk/scoped-reasoning.js";
import { conversationDigest, conversationScopeKey } from "../src/sdk/conversation-reference.js";

const BASE_TIME = 1_700_000_000_000;
const CATALOG = ["pref:summary_first", "pref:detailed", "pref:compact_table", "pref:plain_tone"] as const;

const ACTOR_A_ROOM_1: ConversationBinding = { actorId: "actor:a", conversationId: "room:1" };
const ACTOR_A_ROOM_2: ConversationBinding = { actorId: "actor:a", conversationId: "room:2" };
const ACTOR_B_ROOM_1: ConversationBinding = { actorId: "actor:b", conversationId: "room:1" };

const bindingKey = (b: ConversationBinding) => `${b.actorId}::${b.conversationId}`;

function createTempJournalDir(): { dbPath: string; cleanup: () => void } {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "axon-prefs-164-"));
  return {
    dbPath: path.join(dir, "conversation.db"),
    cleanup: () => fs.rmSync(dir, { recursive: true, force: true }),
  };
}

interface StoredPreference {
  preferences: string[];
  revision: string;
  expiresAt: number;
}

function createMemoryPreferenceSource() {
  const byActor = new Map<string, StoredPreference>();
  const roomGrants = new Set<string>();
  const calls = { authorize: 0, read: 0, handoff: 0 };

  return {
    calls,
    grant(binding: ConversationBinding) {
      roomGrants.add(bindingKey(binding));
    },
    revoke(binding: ConversationBinding) {
      roomGrants.delete(bindingKey(binding));
    },
    set(actorId: string, preferences: string[], revision: string, expiresAt: number) {
      byActor.set(actorId, { preferences: [...preferences], revision, expiresAt });
    },
    remove(actorId: string) {
      byActor.delete(actorId);
    },
    readRaw(binding: ConversationBinding): ScopedPreferenceSourceProof | null {
      if (!roomGrants.has(bindingKey(binding))) return null;
      const entry = byActor.get(binding.actorId);
      if (!entry) return null;
      return {
        preferences: [...entry.preferences].sort(),
        revision: entry.revision,
        expiresAt: entry.expiresAt,
      };
    },
    authorizePreferences(binding: ConversationBinding): boolean {
      calls.authorize++;
      return roomGrants.has(bindingKey(binding));
    },
    readPreferences(binding: ConversationBinding): ScopedPreferenceReadResult {
      calls.read++;
      if (!roomGrants.has(bindingKey(binding))) return { status: "denied" };
      const entry = byActor.get(binding.actorId);
      if (!entry) return { status: "absent" };
      return {
        status: "authorized",
        preferences: entry.preferences,
        revision: entry.revision,
        expiresAt: entry.expiresAt,
      };
    },
    authorizeProviderHandoff(
      handoff: ScopedPreferenceProviderHandoff,
      isMember = true,
    ): ScopedPreferenceHandoffDecision {
      calls.handoff++;
      if (!isMember || !roomGrants.has(bindingKey(handoff.binding))) return "denied";
      const current = byActor.get(handoff.binding.actorId);
      if (!current) return "stale";
      if (handoff.nowMs >= handoff.preferences.expiresAt) return "stale";
      const sorted = [...current.preferences].sort();
      if (
        current.revision !== handoff.preferences.revision ||
        current.expiresAt !== handoff.preferences.expiresAt ||
        sorted.length !== handoff.preferences.preferences.length ||
        !sorted.every((p, idx) => p === handoff.preferences.preferences[idx])
      ) {
        return "stale";
      }
      return "allow";
    },
    checkFor(
      binding: ConversationBinding,
      journal: SqliteConversationJournal,
      expectedPreference: ScopedPreferenceSourceProof,
    ): ScopedPreferenceDisclosureCheck {
      return {
        authorized: roomGrants.has(bindingKey(binding)),
        nowMs: journal.readMonotonicNow(),
        currentPreferences: this.readRaw(binding),
        expectedPreference,
      };
    },
  };
}

const GOALS: readonly ConversationGoal[] = [
  { id: "goal-1", title: "Compile", phase: "running", blocker: "none" },
  { id: "goal-2", title: "Verify", phase: "waiting_input", blocker: "input" },
];

const FULL_SCOPE: ConversationScope = { status: "visible", goals: GOALS, complete: true };

describe("ScopedConversationHost opt-in confirmed preferences (#164)", () => {
  it("stays default-off with zero calls, unchanged turn shapes, byte-exact legacy proofs, and validates options", async () => {
    const tmp = createTempJournalDir();
    const journal = new SqliteConversationJournal(tmp.dbPath, { now: () => BASE_TIME });
    try {
      const seenTurns: ScopedModelTurn[] = [];
      let capturedProof: ScopedDisclosure | undefined;
      let capturedReply: ScopedConversationReply | undefined;

      // Default omitted preferences
      const defaultHost = new ScopedConversationHost({
        journal,
        allowedTools: ["status"],
        authorize: () => true,
        readScope: () => FULL_SCOPE,
        propose: (turn) => {
          seenTurns.push(turn);
          return { kind: "direct", text: "Neutral explanation." };
        },
      });
      expect(
        (
          await defaultHost.handle(
            { binding: ACTOR_A_ROOM_1, messageId: "def-1", text: "Explain" },
            {
              send: (b, r, _s, d) => {
                capturedReply = r;
                capturedProof = d;
                return matchesScopedDisclosure(d, b, true);
              },
            },
          )
        ).status,
      ).toBe("delivered");
      expect(Object.hasOwn(seenTurns[0], "preferences")).toBe(false);
      expect(capturedProof).toEqual({
        kind: "membership",
        bindingHash: conversationScopeKey(ACTOR_A_ROOM_1),
      });
      expect(Object.hasOwn(capturedProof!, "preferenceSource")).toBe(false);
      expect(Object.keys(capturedReply!).sort()).toEqual(["code", "id", "text"]);

      // Explicit enabled: false performs zero preference auth/read calls and ignores missing readMonotonicNow
      const src = createMemoryPreferenceSource();
      src.grant(ACTOR_A_ROOM_1);
      src.set(ACTOR_A_ROOM_1.actorId, ["pref:summary_first"], "rev-1", BASE_TIME + 60_000);
      const customJournalNoClock: ScopedConversationJournal = {
        claimWithSelection: (s, k, f, o) => journal.claimWithSelection(s, k, f, o),
        remember: (s, seq, ids) => journal.remember(s, seq, ids),
      };
      const disabledHost = new ScopedConversationHost({
        journal: customJournalNoClock,
        allowedTools: ["status"],
        authorize: () => true,
        readScope: () => FULL_SCOPE,
        preferences: {
          enabled: false,
          allowedPreferences: [...CATALOG],
          authorizePreferences: (b) => src.authorizePreferences(b),
          readPreferences: (b) => src.readPreferences(b),
        },
        propose: (turn) => {
          seenTurns.push(turn);
          return { kind: "direct", text: "Still off." };
        },
      });
      expect(
        (
          await disabledHost.handle(
            { binding: ACTOR_A_ROOM_1, messageId: "off-1", text: "Explain" },
            { send: (b, _r, _s, d) => matchesScopedDisclosure(d, b, true) },
          )
        ).status,
      ).toBe("delivered");
      expect(src.calls).toEqual({ authorize: 0, read: 0, handoff: 0 });
      expect(Object.hasOwn(seenTurns[1], "preferences")).toBe(false);

      // Option validation (including when enabled: false)
      const makeHost = (preferences: unknown, j: ScopedConversationJournal = journal) =>
        new ScopedConversationHost({
          journal: j,
          allowedTools: ["status"],
          authorize: () => true,
          readScope: () => FULL_SCOPE,
          propose: () => ({ kind: "direct", text: "ok" }),
          preferences: preferences as never,
        });

      expect(() => makeHost(null)).toThrow(RangeError);
      expect(() => makeHost({ enabled: "yes" })).toThrow(RangeError);
      expect(() => makeHost({ enabled: false, maxPreferences: 0 })).toThrow(RangeError);
      expect(() => makeHost({ enabled: false, maxPreferences: 11 })).toThrow(RangeError);
      expect(() => makeHost({ enabled: false, allowedPreferences: [] })).toThrow(RangeError);
      expect(() => makeHost({ enabled: false, allowedPreferences: ["bad space"] })).toThrow(RangeError);
      expect(() => makeHost({ enabled: false, allowedPreferences: ["pref:a", "pref:a"] })).toThrow(RangeError);
      expect(() => makeHost({ enabled: true })).toThrow(RangeError);
      expect(() =>
        makeHost({
          enabled: true,
          allowedPreferences: [...CATALOG],
          readPreferences: () => ({ status: "absent" }),
        }),
      ).toThrow(RangeError);
      expect(() =>
        makeHost({
          enabled: true,
          allowedPreferences: [...CATALOG],
          authorizePreferences: () => true,
        }),
      ).toThrow(RangeError);
      expect(() =>
        makeHost({
          enabled: true,
          allowedPreferences: [...CATALOG],
          authorizePreferences: () => true,
          readPreferences: () => ({ status: "absent" }),
        }),
      ).toThrow(RangeError);
      expect(() =>
        makeHost(
          {
            enabled: true,
            allowedPreferences: [...CATALOG],
            authorizePreferences: () => true,
            readPreferences: () => ({ status: "absent" }),
            authorizeProviderHandoff: () => "allow",
          },
          customJournalNoClock,
        ),
      ).toThrow(RangeError);
    } finally {
      journal.close();
      tmp.cleanup();
    }
  });

  it("rejects provider proposals with extra preferences field and never lets model replies write preferences", async () => {
    const tmp = createTempJournalDir();
    const journal = new SqliteConversationJournal(tmp.dbPath, { now: () => BASE_TIME });
    try {
      const src = createMemoryPreferenceSource();
      src.grant(ACTOR_A_ROOM_1);

      const host = new ScopedConversationHost({
        journal,
        allowedTools: ["status"],
        authorize: () => true,
        readScope: () => FULL_SCOPE,
        preferences: {
          enabled: true,
          allowedPreferences: [...CATALOG],
          authorizePreferences: (b) => src.authorizePreferences(b),
          readPreferences: (b) => src.readPreferences(b),
          authorizeProviderHandoff: (h) => src.authorizeProviderHandoff(h),
        },
        propose: (turn) => {
          if (turn.text === "Try write") {
            return { kind: "direct", text: "Saving pref", preferences: ["pref:detailed"] };
          }
          return { kind: "direct", text: "Confirmed reply without write." };
        },
      });

      expect(
        (
          await host.handle(
            { binding: ACTOR_A_ROOM_1, messageId: "pw-1", text: "Try write" },
            { send: () => true },
          )
        ).status,
      ).toBe("model_error");

      expect(
        (
          await host.handle(
            { binding: ACTOR_A_ROOM_1, messageId: "pw-2", text: "Ordinary question" },
            { send: () => true },
          )
        ).status,
      ).toBe("delivered");

      expect(src.readRaw(ACTOR_A_ROOM_1)).toBeNull();
    } finally {
      journal.close();
      tmp.cleanup();
    }
  });

  it("shares confirmed preferences across independently authorized rooms, isolates actors, survives restart, and supports replacement & withdrawal", async () => {
    const tmp = createTempJournalDir();
    let clock = BASE_TIME;
    const src = createMemoryPreferenceSource();
    src.grant(ACTOR_A_ROOM_1);
    src.grant(ACTOR_A_ROOM_2);
    src.grant(ACTOR_B_ROOM_1);

    const makeHost = (journal: SqliteConversationJournal) => {
      const turns: Array<{ binding: ConversationBinding; turn: ScopedModelTurn }> = [];
      let currentBinding!: ConversationBinding;
      const host = new ScopedConversationHost({
        journal,
        allowedTools: ["status"],
        authorize: () => true,
        readScope: () => FULL_SCOPE,
        preferences: {
          enabled: true,
          allowedPreferences: [...CATALOG],
          authorizePreferences: (b) => src.authorizePreferences(b),
          readPreferences: (b) => src.readPreferences(b),
          authorizeProviderHandoff: (h) => src.authorizeProviderHandoff(h),
        },
        propose: (turn) => {
          turns.push({ binding: currentBinding, turn });
          return { kind: "direct", text: "Answer." };
        },
      });
      return {
        turns,
        async ask(binding: ConversationBinding, messageId: string, text = "Same neutral question") {
          currentBinding = binding;
          let seenProof: ScopedDisclosure | undefined;
          const res = await host.handle(
            { binding, messageId, text },
            {
              send: (b, r, _s, d) => {
                seenProof = d;
                return matchesScopedDisclosure(
                  d,
                  b,
                  true,
                  undefined,
                  undefined,
                  undefined,
                  undefined,
                  undefined,
                  r.preferenceDependency ? src.checkFor(b, journal, r.preferenceDependency) : undefined,
                );
              },
            },
          );
          return { res, proof: seenProof };
        },
      };
    };

    const j1 = new SqliteConversationJournal(tmp.dbPath, { now: () => clock });
    try {
      const h1 = makeHost(j1);
      // Baseline: absent in both rooms
      const base = await h1.ask(ACTOR_A_ROOM_1, "m-base");
      expect(base.res.status).toBe("delivered");
      expect(Object.hasOwn(h1.turns[0].turn, "preferences")).toBe(false);
      expect(Object.hasOwn(base.proof!, "preferenceSource")).toBe(false);

      // Host confirms unsorted preferences for actor:a
      src.set(ACTOR_A_ROOM_1.actorId, ["pref:summary_first", "pref:compact_table"], "rev-1", clock + 60_000);
      const r1 = await h1.ask(ACTOR_A_ROOM_1, "m-r1");
      expect(r1.res.status).toBe("delivered");
      // Sorted and frozen
      expect(h1.turns[1].turn.preferences).toEqual(["pref:compact_table", "pref:summary_first"]);
      expect(Object.isFrozen(h1.turns[1].turn.preferences)).toBe(true);
      expect(r1.proof?.preferenceSource).toEqual({
        preferences: ["pref:compact_table", "pref:summary_first"],
        revision: "rev-1",
        expiresAt: clock + 60_000,
      });
    } finally {
      j1.close();
    }

    // Reopen journal (restart)
    clock += 1_000;
    const j2 = new SqliteConversationJournal(tmp.dbPath, { now: () => clock });
    try {
      const h2 = makeHost(j2);
      // Room 2 for actor:a sees the same preference
      const r2 = await h2.ask(ACTOR_A_ROOM_2, "m-r2");
      expect(r2.res.status).toBe("delivered");
      expect(h2.turns[0].turn.preferences).toEqual(["pref:compact_table", "pref:summary_first"]);

      // Second actor is completely isolated
      const b1 = await h2.ask(ACTOR_B_ROOM_1, "m-b1");
      expect(b1.res.status).toBe("delivered");
      expect(Object.hasOwn(h2.turns[1].turn, "preferences")).toBe(false);
      expect(Object.hasOwn(b1.proof!, "preferenceSource")).toBe(false);

      // Revoke Room 2 only -> zero readPreferences calls for Room 2, Room 1 unaffected
      src.revoke(ACTOR_A_ROOM_2);
      const readsBeforeRevoke = src.calls.read;
      const r2Revoked = await h2.ask(ACTOR_A_ROOM_2, "m-r2-rev");
      expect(r2Revoked.res.status).toBe("delivered");
      expect(src.calls.read).toBe(readsBeforeRevoke);
      expect(Object.hasOwn(h2.turns[2].turn, "preferences")).toBe(false);
      expect(Object.hasOwn(r2Revoked.proof!, "preferenceSource")).toBe(false);

      const r1Still = await h2.ask(ACTOR_A_ROOM_1, "m-r1-still");
      expect(r1Still.res.status).toBe("delivered");
      expect(h2.turns[3].turn.preferences).toEqual(["pref:compact_table", "pref:summary_first"]);

      // Replacement rev-1 -> rev-2
      src.set(ACTOR_A_ROOM_1.actorId, ["pref:detailed"], "rev-2", clock + 60_000);
      const r1Replaced = await h2.ask(ACTOR_A_ROOM_1, "m-r1-rev2");
      expect(r1Replaced.res.status).toBe("delivered");
      expect(h2.turns[4].turn.preferences).toEqual(["pref:detailed"]);
      expect(r1Replaced.proof?.preferenceSource?.revision).toBe("rev-2");

      // Withdrawal / forgetting -> absent, byte-exact legacy proof restored
      src.remove(ACTOR_A_ROOM_1.actorId);
      const r1Gone = await h2.ask(ACTOR_A_ROOM_1, "m-r1-gone");
      expect(r1Gone.res.status).toBe("delivered");
      expect(Object.hasOwn(h2.turns[5].turn, "preferences")).toBe(false);
      expect(Object.hasOwn(r1Gone.proof!, "preferenceSource")).toBe(false);
    } finally {
      j2.close();
      tmp.cleanup();
    }
  });

  it("declines stale/revoked/withdrawn/expired results mid-turn on direct and multi-step reasoning turns", async () => {
    const tmp = createTempJournalDir();
    let clock = BASE_TIME;
    const journal = new SqliteConversationJournal(tmp.dbPath, { now: () => clock });
    try {
      const scenarios: Array<{
        name: string;
        mutate: (src: ReturnType<typeof createMemoryPreferenceSource>, expiresAt: number) => void;
        expected: string;
      }> = [
        {
          name: "replaced revision",
          mutate: (s, exp) => s.set(ACTOR_A_ROOM_1.actorId, ["pref:detailed"], "rev-2", exp),
          expected: "stale",
        },
        {
          name: "withdrawn",
          mutate: (s) => s.remove(ACTOR_A_ROOM_1.actorId),
          expected: "stale",
        },
        {
          name: "permission revoked",
          mutate: (s) => s.revoke(ACTOR_A_ROOM_1),
          expected: "denied",
        },
        {
          name: "expired during turn",
          mutate: (_s, exp) => {
            clock = exp;
          },
          expected: "stale",
        },
      ];

      for (const sc of scenarios) {
        const directStart = clock;
        const directExp = directStart + 60_000;
        const src = createMemoryPreferenceSource();
        src.grant(ACTOR_A_ROOM_1);
        src.set(ACTOR_A_ROOM_1.actorId, ["pref:summary_first"], "rev-1", directExp);
        let sendCalls = 0;

        const directHost = new ScopedConversationHost({
          journal,
          allowedTools: ["status"],
          authorize: () => true,
          readScope: () => FULL_SCOPE,
          preferences: {
            enabled: true,
            allowedPreferences: [...CATALOG],
            authorizePreferences: (b) => src.authorizePreferences(b),
            readPreferences: (b) => src.readPreferences(b),
            authorizeProviderHandoff: (h) => src.authorizeProviderHandoff(h),
          },
          propose: () => {
            sc.mutate(src, directExp);
            return { kind: "direct", text: "Based on old pref." };
          },
        });
        const directRes = await directHost.handle(
          { binding: ACTOR_A_ROOM_1, messageId: `d-${sc.name.replace(/\s+/g, "-")}`, text: "Q" },
          {
            send: () => {
              sendCalls++;
              return true;
            },
          },
        );
        expect(directRes.status).toBe(sc.expected);
        expect(sendCalls).toBe(0);

        // Multi-step reasoning turn stops BEFORE step 1 propose callback
        const rStart = clock + 1_000;
        clock = rStart;
        const rExp = rStart + 60_000;
        const rSrc = createMemoryPreferenceSource();
        rSrc.grant(ACTOR_A_ROOM_1);
        rSrc.set(ACTOR_A_ROOM_1.actorId, ["pref:summary_first"], "rev-1", rExp);
        let proposeCalls = 0;
        const reasoningHost = new ScopedConversationHost({
          journal,
          allowedTools: [],
          authorize: () => true,
          readScope: () => FULL_SCOPE,
          preferences: {
            enabled: true,
            allowedPreferences: [...CATALOG],
            authorizePreferences: (b) => rSrc.authorizePreferences(b),
            readPreferences: (b) => rSrc.readPreferences(b),
            authorizeProviderHandoff: (h) => rSrc.authorizeProviderHandoff(h),
          },
          reasoning: { enabled: true, capabilities: ["list_goals"] },
          propose: () => {
            proposeCalls++;
            sc.mutate(rSrc, rExp);
            return { kind: "read", capability: "list_goals" };
          },
        });
        const rRes = await reasoningHost.handle(
          { binding: ACTOR_A_ROOM_1, messageId: `r-${sc.name.replace(/\s+/g, "-")}`, text: "List" },
          { send: () => true },
        );
        expect(rRes.status).toBe(sc.expected);
        expect(proposeCalls).toBe(1);
      }

      // Egress race inside transport.send fails closed via matchesScopedDisclosure
      clock += 1_000;
      const raceExp = clock + 60_000;
      const raceSrc = createMemoryPreferenceSource();
      raceSrc.grant(ACTOR_A_ROOM_1);
      raceSrc.set(ACTOR_A_ROOM_1.actorId, ["pref:summary_first"], "rev-1", raceExp);
      const raceHost = new ScopedConversationHost({
        journal,
        allowedTools: ["status"],
        authorize: () => true,
        readScope: () => FULL_SCOPE,
        preferences: {
          enabled: true,
          allowedPreferences: [...CATALOG],
          authorizePreferences: (b) => raceSrc.authorizePreferences(b),
          readPreferences: (b) => raceSrc.readPreferences(b),
          authorizeProviderHandoff: (h) => raceSrc.authorizeProviderHandoff(h),
        },
        propose: () => ({ kind: "direct", text: "Answer." }),
      });
      const raceRes = await raceHost.handle(
        { binding: ACTOR_A_ROOM_1, messageId: "egress-race", text: "Q" },
        {
          send: (b, r, _s, d) => {
            raceSrc.set(ACTOR_A_ROOM_1.actorId, ["pref:detailed"], "rev-2", raceExp);
            return matchesScopedDisclosure(
              d,
              b,
              true,
              undefined,
              undefined,
              undefined,
              undefined,
              undefined,
              r.preferenceDependency ? raceSrc.checkFor(b, journal, r.preferenceDependency) : undefined,
            );
          },
        },
      );
      expect(raceRes.status).toBe("uncertain");
    } finally {
      journal.close();
      tmp.cleanup();
    }
  });

  it("persists monotonic clock high-water across restart so wall-clock rollbacks cannot revive expired preferences", async () => {
    const tmp = createTempJournalDir();
    const expiresAt = BASE_TIME + 30_000;
    const src = createMemoryPreferenceSource();
    src.grant(ACTOR_A_ROOM_1);
    src.set(ACTOR_A_ROOM_1.actorId, ["pref:summary_first"], "rev-1", expiresAt);

    // Advance journal past expiry
    const j1 = new SqliteConversationJournal(tmp.dbPath, { now: () => expiresAt + 5_000 });
    expect(j1.readMonotonicNow()).toBe(expiresAt + 5_000);
    const oldPref: ScopedPreferenceSourceProof = {
      preferences: ["pref:summary_first"],
      revision: "rev-1",
      expiresAt,
    };
    const oldBindingHash = conversationScopeKey(ACTOR_A_ROOM_1);
    const oldProof: ScopedDisclosure = {
      kind: "membership",
      bindingHash: oldBindingHash,
      preferenceSource: oldPref,
      preferenceHash: conversationDigest([
        "axon.scoped-conversation.preference-proof.v1",
        "membership",
        oldBindingHash,
        JSON.stringify([oldPref.preferences, oldPref.revision, oldPref.expiresAt]),
        "",
      ]),
    };
    j1.close();

    // Reopen with rolled-back wall clock before expiresAt
    const j2 = new SqliteConversationJournal(tmp.dbPath, { now: () => BASE_TIME });
    try {
      expect(j2.readMonotonicNow()).toBe(expiresAt + 5_000);
      let proposeCalls = 0;
      const host = new ScopedConversationHost({
        journal: j2,
        allowedTools: ["status"],
        authorize: () => true,
        readScope: () => FULL_SCOPE,
        preferences: {
          enabled: true,
          allowedPreferences: [...CATALOG],
          authorizePreferences: (b) => src.authorizePreferences(b),
          readPreferences: (b) => src.readPreferences(b),
          authorizeProviderHandoff: (h) => src.authorizeProviderHandoff(h),
        },
        propose: () => {
          proposeCalls++;
          return { kind: "direct", text: "Should never run." };
        },
      });
      const res = await host.handle(
        { binding: ACTOR_A_ROOM_1, messageId: "rollback-1", text: "Q" },
        { send: () => true },
      );
      expect(res.status).toBe("stale");
      expect(proposeCalls).toBe(0);

      expect(
        matchesScopedDisclosure(
          oldProof,
          ACTOR_A_ROOM_1,
          true,
          undefined,
          undefined,
          undefined,
          undefined,
          undefined,
          src.checkFor(ACTOR_A_ROOM_1, j2, oldPref),
        ),
      ).toBe(false);
    } finally {
      j2.close();
      tmp.cleanup();
    }
  });

  it("distinguishes absent context from denied, expired, malformed, and throwing preference sources and defensively copies arrays", async () => {
    const tmp = createTempJournalDir();
    const journal = new SqliteConversationJournal(tmp.dbPath, { now: () => BASE_TIME });
    try {
      const cases: Array<{ id: string; read: () => unknown; expected: string }> = [
        { id: "c-absent", read: () => ({ status: "absent" }), expected: "delivered" },
        { id: "c-denied", read: () => ({ status: "denied" }), expected: "denied" },
        {
          id: "c-expired",
          read: () => ({ status: "authorized", preferences: ["pref:summary_first"], revision: "r1", expiresAt: BASE_TIME }),
          expected: "stale",
        },
        {
          id: "c-empty",
          read: () => ({ status: "authorized", preferences: [], revision: "r1", expiresAt: BASE_TIME + 10_000 }),
          expected: "tool_error",
        },
        {
          id: "c-dup",
          read: () => ({
            status: "authorized",
            preferences: ["pref:summary_first", "pref:summary_first"],
            revision: "r1",
            expiresAt: BASE_TIME + 10_000,
          }),
          expected: "tool_error",
        },
        {
          id: "c-unlisted",
          read: () => ({ status: "authorized", preferences: ["pref:unknown"], revision: "r1", expiresAt: BASE_TIME + 10_000 }),
          expected: "tool_error",
        },
        {
          id: "c-bad-rev",
          read: () => ({ status: "authorized", preferences: ["pref:summary_first"], revision: "bad rev!", expiresAt: BASE_TIME + 10_000 }),
          expected: "tool_error",
        },
        {
          id: "c-extra-key",
          read: () => ({
            status: "authorized",
            preferences: ["pref:summary_first"],
            revision: "r1",
            expiresAt: BASE_TIME + 10_000,
            rawTranscript: "leak",
          }),
          expected: "tool_error",
        },
        {
          id: "c-over-max",
          read: () => ({
            status: "authorized",
            preferences: ["pref:summary_first", "pref:detailed", "pref:compact_table"],
            revision: "r1",
            expiresAt: BASE_TIME + 10_000,
          }),
          expected: "tool_error",
        },
        {
          id: "c-throw",
          read: () => {
            throw new Error("boom");
          },
          expected: "tool_error",
        },
      ];

      for (const c of cases) {
        const host = new ScopedConversationHost({
          journal,
          allowedTools: ["status"],
          authorize: () => true,
          readScope: () => FULL_SCOPE,
          preferences: {
            enabled: true,
            allowedPreferences: [...CATALOG],
            maxPreferences: 2,
            authorizePreferences: () => true,
            readPreferences: c.read as never,
            authorizeProviderHandoff: () => "allow",
          },
          propose: () => ({ kind: "direct", text: "ok" }),
        });
        const res = await host.handle(
          { binding: ACTOR_A_ROOM_1, messageId: c.id, text: "Q" },
          { send: () => true },
        );
        expect(res.status).toBe(c.expected);
      }

      // authorizePreferences throw -> authorization_error
      const throwingAuthHost = new ScopedConversationHost({
        journal,
        allowedTools: ["status"],
        authorize: () => true,
        readScope: () => FULL_SCOPE,
        preferences: {
          enabled: true,
          allowedPreferences: [...CATALOG],
          authorizePreferences: () => {
            throw new Error("auth down");
          },
          readPreferences: () => ({ status: "absent" }),
          authorizeProviderHandoff: () => "allow",
        },
        propose: () => ({ kind: "direct", text: "ok" }),
      });
      expect(
        (await throwingAuthHost.handle({ binding: ACTOR_A_ROOM_1, messageId: "auth-err", text: "Q" }, { send: () => true })).status,
      ).toBe("authorization_error");

      // External mutation of returned array does not corrupt frozen snapshot
      const mutablePrefs = ["pref:summary_first"];
      let seenTurnPrefs: readonly string[] | undefined;
      let proofSnapshot: ScopedDisclosure | undefined;
      const copyHost = new ScopedConversationHost({
        journal,
        allowedTools: ["status"],
        authorize: () => true,
        readScope: () => FULL_SCOPE,
        preferences: {
          enabled: true,
          allowedPreferences: [...CATALOG],
          authorizePreferences: () => true,
          readPreferences: () => ({
            status: "authorized",
            preferences: mutablePrefs,
            revision: "rev-mut",
            expiresAt: BASE_TIME + 60_000,
          }),
          authorizeProviderHandoff: () => "allow",
        },
        propose: (turn) => {
          seenTurnPrefs = turn.preferences;
          mutablePrefs[0] = "pref:detailed";
          return { kind: "direct", text: "ok" };
        },
      });
      // Since mutablePrefs mutated before egress recheck, host correctly detects stale drift!
      expect(
        (await copyHost.handle({ binding: ACTOR_A_ROOM_1, messageId: "mut-1", text: "Q" }, { send: (_b, _r, _s, d) => { proofSnapshot = d; return true; } })).status,
      ).toBe("stale");
      expect(seenTurnPrefs).toEqual(["pref:summary_first"]);
      expect(proofSnapshot).toBeUndefined();
    } finally {
      journal.close();
      tmp.cleanup();
    }
  });

  it("handles duplicate/conflict ingress, deterministic assent refusal, and never expands tool authority", async () => {
    const tmp = createTempJournalDir();
    const journal = new SqliteConversationJournal(tmp.dbPath, { now: () => BASE_TIME });
    try {
      const src = createMemoryPreferenceSource();
      src.grant(ACTOR_A_ROOM_1);
      src.set(ACTOR_A_ROOM_1.actorId, ["pref:summary_first"], "rev-1", BASE_TIME + 60_000);
      const host = new ScopedConversationHost({
        journal,
        allowedTools: [],
        authorize: () => true,
        readScope: () => FULL_SCOPE,
        preferences: {
          enabled: true,
          allowedPreferences: [...CATALOG],
          authorizePreferences: (b) => src.authorizePreferences(b),
          readPreferences: (b) => src.readPreferences(b),
          authorizeProviderHandoff: (h) => src.authorizeProviderHandoff(h),
        },
        propose: (turn) => {
          if (turn.text === "Try tool") return { kind: "tool", name: "status", target: { title: "Compile" } };
          return { kind: "direct", text: "ok" };
        },
      });

      const first = await host.handle({ binding: ACTOR_A_ROOM_1, messageId: "dup-1", text: "Hello" }, { send: () => true });
      expect(first.status).toBe("delivered");
      const readsAfterFirst = src.calls.read;

      expect((await host.handle({ binding: ACTOR_A_ROOM_1, messageId: "dup-1", text: "Hello" }, { send: () => true })).status).toBe("duplicate");
      expect((await host.handle({ binding: ACTOR_A_ROOM_1, messageId: "dup-1", text: "Other" }, { send: () => true })).status).toBe("conflict");
      expect((await host.handle({ binding: ACTOR_A_ROOM_1, messageId: "assent-1", text: "approve" }, { send: () => true })).status).toBe("delivered");
      expect(src.calls.read).toBe(readsAfterFirst);

      // Preference never enables disallowed tools
      expect((await host.handle({ binding: ACTOR_A_ROOM_1, messageId: "tool-1", text: "Try tool" }, { send: () => true })).status).toBe("model_error");
    } finally {
      journal.close();
      tmp.cleanup();
    }
  });

  it("coexists cleanly with topicRetention, exposeDirect, exposeFacts, goal selection, and reasoning + selected_goals + goal_detail", async () => {
    const tmp = createTempJournalDir();
    let clock = BASE_TIME;
    const journal = new SqliteConversationJournal(tmp.dbPath, { now: () => clock });
    try {
      const src = createMemoryPreferenceSource();
      src.grant(ACTOR_A_ROOM_1);
      src.set(ACTOR_A_ROOM_1.actorId, ["pref:summary_first"], "rev-1", clock + 600_000);
      const allowedTopics = ["topic:alpha", "topic:beta"];
      const details = new Map<string, ScopedGoalDetail>([
        ["goal-1", { status: "visible", goalId: "goal-1", complete: true, facts: [{ key: "stage", value: "build" }] }],
        ["goal-2", { status: "visible", goalId: "goal-2", complete: true, facts: [{ key: "stage", value: "wait" }] }],
      ]);
      const seenTurns: ScopedModelTurn[] = [];
      let lastProof: ScopedDisclosure | undefined;
      let lastReply: ScopedConversationReply | undefined;

      const host = new ScopedConversationHost({
        journal,
        allowedTools: ["status"],
        exposeDirect: true,
        exposeFacts: true,
        authorize: () => true,
        readScope: () => FULL_SCOPE,
        topicRetention: {
          enabled: true,
          allowedTopics,
          authorizeTopic: () => true,
          ttlMs: 10_000,
        },
        preferences: {
          enabled: true,
          allowedPreferences: [...CATALOG],
          authorizePreferences: (b) => src.authorizePreferences(b),
          readPreferences: (b) => src.readPreferences(b),
          authorizeProviderHandoff: (h) => src.authorizeProviderHandoff(h),
        },
        reasoning: {
          enabled: true,
          capabilities: ["list_goals", "selected_goals", "goal_detail"],
          readDetail: (_b, gid) => details.get(gid) ?? { status: "not_found" },
        },
        propose: (turn) => {
          seenTurns.push(turn);
          if (turn.text === "seed topic") return { kind: "direct", text: "Topic alpha.", topic: "topic:alpha" };
          if (turn.text === "switch topic") return { kind: "direct", text: "Topic beta.", topic: "topic:beta" };
          if (turn.text === "after expire") return { kind: "direct", text: "No topic." };
          if (turn.text === "classic fact") {
            return turn.outcomes.length
              ? { kind: "finish" }
              : { kind: "tool", name: "status", target: { title: "Compile" } };
          }
          if (turn.text === "compare pair") {
            if (!turn.observations?.length) return { kind: "read", capability: "list_goals" };
            const listObs = turn.observations[0];
            if (listObs.capability === "list_goals" && turn.observations.length === 1) {
              return { kind: "read", capability: "goal_detail", target: { ref: listObs.items[0].goalRef } };
            }
            const detailObs = turn.observations[1];
            return {
              kind: "synthesize",
              evidence: [
                { goalRef: listObs.items[0].goalRef, observationRefs: [listObs.ref, detailObs.ref] },
                { goalRef: listObs.items[1].goalRef, observationRefs: [listObs.ref] },
              ],
            };
          }
          if (turn.text === "follow up pair") {
            if (!turn.observations?.length) return { kind: "read", capability: "selected_goals" };
            const selObs = turn.observations[0];
            if (selObs.capability === "selected_goals" && selObs.outcome === "found") {
              return {
                kind: "synthesize",
                evidence: selObs.items.map((item) => ({ goalRef: item.goalRef, observationRefs: [selObs.ref] })),
              };
            }
            return { kind: "clarify" };
          }
          return { kind: "clarify" };
        },
      });

      const sendWithAllChecks = (b: ConversationBinding, r: ScopedConversationReply, _s: AbortSignal, d: ScopedDisclosure) => {
        lastReply = r;
        lastProof = d;
        const topicState = journal.readLiveTopicState(b);
        const selState = journal.readLiveSelectionState(b);
        const topicCheck =
          d.kind === "membership_topic" || (d.kind === "snapshot_synthesis" && d.topicSource)
            ? {
                authorizedTopics: allowedTopics,
                policyGeneration: 1,
                nowMs: topicState.nowMs,
                currentTopic: topicState.retained,
              }
            : undefined;
        const synCheck =
          d.kind === "snapshot_synthesis"
            ? {
                synthesis: r.synthesis!,
                ...(d.detailHash
                  ? {
                      details: [...details.values()].filter(
                        (v): v is Extract<ScopedGoalDetail, { status: "visible" }> =>
                          v.status === "visible" && d.detailGoalRefs!.length > 0,
                      ).slice(0, d.detailGoalRefs!.length),
                    }
                  : {}),
                ...(d.selectedGoalsSource
                  ? { selectionCheck: { nowMs: selState.nowMs, currentSelection: selState.retained } }
                  : {}),
              }
            : undefined;
        const prefCheck = r.preferenceDependency ? src.checkFor(b, journal, r.preferenceDependency) : undefined;
        return matchesScopedDisclosure(
          d,
          b,
          true,
          d.kind.startsWith("snapshot") ? FULL_SCOPE : undefined,
          r.facts,
          topicCheck,
          r.direct,
          synCheck,
          prefCheck,
        );
      };

      // 1. Seed topic alpha (coexists with preference + exposeDirect)
      expect((await host.handle({ binding: ACTOR_A_ROOM_1, messageId: "t-1", text: "seed topic" }, { send: sendWithAllChecks })).status).toBe("delivered");
      expect(lastProof?.kind).toBe("membership_topic");
      expect(lastProof?.preferenceSource?.revision).toBe("rev-1");

      // 2. Switch topic alpha -> beta; preference remains intact
      expect((await host.handle({ binding: ACTOR_A_ROOM_1, messageId: "t-2", text: "switch topic" }, { send: sendWithAllChecks })).status).toBe("delivered");
      expect(seenTurns[1].topic).toBe("topic:alpha");
      expect(seenTurns[1].preferences).toEqual(["pref:summary_first"]);

      // 3. Expire topic; preference remains intact
      clock += 11_000;
      expect((await host.handle({ binding: ACTOR_A_ROOM_1, messageId: "t-3", text: "after expire" }, { send: sendWithAllChecks })).status).toBe("delivered");
      expect(seenTurns[2].topic).toBeUndefined();
      expect(seenTurns[2].preferences).toEqual(["pref:summary_first"]);
      expect(lastProof?.kind).toBe("membership");
      expect(lastProof?.preferenceSource?.revision).toBe("rev-1");

      // 4. Classic fact + exposeFacts + preferenceSource
      expect((await host.handle({ binding: ACTOR_A_ROOM_1, messageId: "t-4", text: "classic fact" }, { send: sendWithAllChecks })).status).toBe("delivered");
      expect(lastProof?.kind).toBe("snapshot_facts");
      expect(lastProof?.preferenceSource?.revision).toBe("rev-1");

      // 5. Reasoning multi-goal synthesis + goal_detail + preferenceDependency
      expect((await host.handle({ binding: ACTOR_A_ROOM_1, messageId: "t-5", text: "compare pair" }, { send: sendWithAllChecks })).status).toBe("delivered");
      expect(lastProof?.kind).toBe("snapshot_synthesis");
      if (lastProof?.kind === "snapshot_synthesis") {
        expect(lastProof.preferenceSource?.revision).toBe("rev-1");
        expect(lastReply?.synthesis?.preferenceDependency).toEqual(lastProof.preferenceSource);
      }

      // 6. Follow-up selected_goals + preferenceDependency (v3.selected-goals-preferences)
      expect((await host.handle({ binding: ACTOR_A_ROOM_1, messageId: "t-6", text: "follow up pair" }, { send: sendWithAllChecks })).status).toBe("delivered");
      expect(lastProof?.kind).toBe("snapshot_synthesis");
      if (lastProof?.kind === "snapshot_synthesis") {
        expect(lastProof.selectedGoalsSource).toBeDefined();
        expect(lastProof.preferenceSource?.revision).toBe("rev-1");
        expect(lastReply?.synthesis?.preferenceDependency).toEqual(lastProof.preferenceSource);
      }

      // 7. Withdraw preference -> retained topic & selected_goals remain unaffected!
      expect((await host.handle({ binding: ACTOR_A_ROOM_1, messageId: "t-7", text: "seed topic" }, { send: sendWithAllChecks })).status).toBe("delivered");
      src.remove(ACTOR_A_ROOM_1.actorId);
      const afterRemove = await host.handle({ binding: ACTOR_A_ROOM_1, messageId: "t-8", text: "after expire" }, { send: sendWithAllChecks });
      expect(afterRemove.status).toBe("delivered");
      expect(seenTurns[seenTurns.length - 1].topic).toBe("topic:alpha");
      expect(Object.hasOwn(seenTurns[seenTurns.length - 1], "preferences")).toBe(false);
    } finally {
      journal.close();
      tmp.cleanup();
    }
  });

  it("enforces exhaustive 9-arg matchesScopedDisclosure tamper matrix and byte-exact v1/v2 legacy domains", () => {
    const bindingHash = conversationScopeKey(ACTOR_A_ROOM_1);
    const scopeKey = conversationDigest(["axon.scoped-conversation.scope.v1", bindingHash]);
    const snapHash = conversationDigest([
      "axon.scoped-conversation.snapshot.v1",
      "true",
      ...[...GOALS]
        .sort((a, b) => (a.id < b.id ? -1 : a.id > b.id ? 1 : 0))
        .map((g) => JSON.stringify([g.id, g.title, g.phase, g.blocker])),
    ]);
    const prefProof: ScopedPreferenceSourceProof = {
      preferences: ["pref:compact_table", "pref:summary_first"],
      revision: "rev-9",
      expiresAt: BASE_TIME + 60_000,
    };
    const prefProofHash = (kind: ScopedDisclosure["kind"], anchors: readonly string[], ps = prefProof) =>
      conversationDigest([
        "axon.scoped-conversation.preference-proof.v1",
        kind,
        bindingHash,
        JSON.stringify([ps.preferences, ps.revision, ps.expiresAt]),
        ...anchors,
      ]);
    const goodCheck: ScopedPreferenceDisclosureCheck = {
      authorized: true,
      nowMs: BASE_TIME + 1_000,
      currentPreferences: prefProof,
      expectedPreference: prefProof,
    };

    // Byte-exact v1 synthesis hash check (without selectedGoalsDependency or preferenceDependency)
    const v1View = {
      complete: false,
      scopeComplete: true,
      coverage: "partial" as const,
      snapshotHash: snapHash,
      evidence: [],
      suggestions: [],
      needsClarification: true,
    };
    const expectedV1 = conversationDigest([
      "axon.scoped-conversation.synthesis.v1",
      bindingHash,
      snapHash,
      "",
      "no_fact_coverage",
      "no_topic",
      "false",
      "true",
      "partial",
      "true",
      "",
    ]);
    expect(synthesisViewHash(bindingHash, v1View)).toBe(expectedV1);

    // Byte-exact v2.selected-goals hash check (without preferenceDependency)
    const selProof = { sequence: 3, expiresAt: BASE_TIME + 60_000, groupHash: "a".repeat(64) };
    const v2View = { ...v1View, selectedGoalsDependency: selProof };
    const expectedV2 = conversationDigest([
      "axon.scoped-conversation.synthesis.v2.selected-goals",
      bindingHash,
      snapHash,
      "",
      "no_fact_coverage",
      "no_topic",
      JSON.stringify(["selected_goals", selProof.sequence, selProof.expiresAt, selProof.groupHash]),
      "false",
      "true",
      "partial",
      "true",
      "",
    ]);
    expect(synthesisViewHash(bindingHash, v2View)).toBe(expectedV2);

    // v3.preferences and v3.selected-goals-preferences domains differ strictly from v1/v2
    const v3PrefView = { ...v1View, preferenceDependency: prefProof };
    const v3BothView = { ...v2View, preferenceDependency: prefProof };
    expect(synthesisViewHash(bindingHash, v3PrefView)).not.toBe(expectedV1);
    expect(synthesisViewHash(bindingHash, v3BothView)).not.toBe(expectedV2);
    expect(synthesisViewHash(bindingHash, v3BothView)).not.toBe(synthesisViewHash(bindingHash, v3PrefView));

    // Membership proof matrix
    const memLegacy: ScopedDisclosure = { kind: "membership", bindingHash };
    const memPref: ScopedDisclosure = {
      kind: "membership",
      bindingHash,
      preferenceSource: prefProof,
      preferenceHash: prefProofHash("membership", [""]),
    };
    expect(matchesScopedDisclosure(memLegacy, ACTOR_A_ROOM_1, true)).toBe(true);
    // Cross-supplying preferenceCheck on legacy/downgraded proof fails closed
    expect(matchesScopedDisclosure(memLegacy, ACTOR_A_ROOM_1, true, undefined, undefined, undefined, undefined, undefined, goodCheck)).toBe(false);
    // Missing preferenceHash or missing preferenceSource fails closed
    expect(matchesScopedDisclosure({ kind: "membership", bindingHash, preferenceSource: prefProof }, ACTOR_A_ROOM_1, true, undefined, undefined, undefined, undefined, undefined, goodCheck)).toBe(false);
    expect(matchesScopedDisclosure({ kind: "membership", bindingHash, preferenceHash: prefProofHash("membership", [""]) }, ACTOR_A_ROOM_1, true, undefined, undefined, undefined, undefined, undefined, goodCheck)).toBe(false);
    // Wrong preferenceHash fails closed
    expect(matchesScopedDisclosure({ ...memPref, preferenceHash: "0".repeat(64) }, ACTOR_A_ROOM_1, true, undefined, undefined, undefined, undefined, undefined, goodCheck)).toBe(false);
    // Valid 9-arg check passes (even if currentPreferences is unsorted)
    expect(
      matchesScopedDisclosure(memPref, ACTOR_A_ROOM_1, true, undefined, undefined, undefined, undefined, undefined, {
        ...goodCheck,
        currentPreferences: { ...prefProof, preferences: ["pref:summary_first", "pref:compact_table"] },
      }),
    ).toBe(true);
    // Missing, unauthorized, expired, null, changed revision/expiry/prefs, mismatched expectedPreference fail closed
    expect(matchesScopedDisclosure(memPref, ACTOR_A_ROOM_1, true)).toBe(false);
    expect(matchesScopedDisclosure(memPref, ACTOR_A_ROOM_1, true, undefined, undefined, undefined, undefined, undefined, { ...goodCheck, authorized: false })).toBe(false);
    expect(matchesScopedDisclosure(memPref, ACTOR_A_ROOM_1, true, undefined, undefined, undefined, undefined, undefined, { ...goodCheck, nowMs: prefProof.expiresAt })).toBe(false);
    expect(matchesScopedDisclosure(memPref, ACTOR_A_ROOM_1, true, undefined, undefined, undefined, undefined, undefined, { ...goodCheck, currentPreferences: null })).toBe(false);
    expect(
      matchesScopedDisclosure(memPref, ACTOR_A_ROOM_1, true, undefined, undefined, undefined, undefined, undefined, {
        ...goodCheck,
        currentPreferences: { ...prefProof, revision: "rev-10" },
      }),
    ).toBe(false);
    expect(
      matchesScopedDisclosure(memPref, ACTOR_A_ROOM_1, true, undefined, undefined, undefined, undefined, undefined, {
        ...goodCheck,
        currentPreferences: { ...prefProof, expiresAt: prefProof.expiresAt + 1 },
      }),
    ).toBe(false);
    expect(
      matchesScopedDisclosure(memPref, ACTOR_A_ROOM_1, true, undefined, undefined, undefined, undefined, undefined, {
        ...goodCheck,
        currentPreferences: { ...prefProof, preferences: ["pref:detailed"] },
      }),
    ).toBe(false);
    expect(
      matchesScopedDisclosure(memPref, ACTOR_A_ROOM_1, true, undefined, undefined, undefined, undefined, undefined, {
        ...goodCheck,
        expectedPreference: { ...prefProof, revision: "rev-10" },
      }),
    ).toBe(false);
    // Unsorted proof.preferenceSource rejected
    expect(
      matchesScopedDisclosure(
        {
          kind: "membership",
          bindingHash,
          preferenceSource: { ...prefProof, preferences: ["pref:summary_first", "pref:compact_table"] },
          preferenceHash: prefProofHash("membership", [""]),
        },
        ACTOR_A_ROOM_1,
        true,
        undefined,
        undefined,
        undefined,
        undefined,
        undefined,
        goodCheck,
      ),
    ).toBe(false);

    // membership + directHash (v1 legacy vs v2.preferences)
    const directView = { notice: "general_explanation_no_lookup" as const, body: "General explanation." };
    const directV1Hash = conversationDigest(["axon.scoped-conversation.direct.v1", bindingHash, directView.notice, directView.body]);
    const directV2Hash = conversationDigest([
      "axon.scoped-conversation.direct.v2.preferences",
      bindingHash,
      directView.notice,
      directView.body,
      JSON.stringify([prefProof.preferences, prefProof.revision, prefProof.expiresAt]),
    ]);
    expect(directV2Hash).not.toBe(directV1Hash);
    expect(matchesScopedDisclosure({ kind: "membership", bindingHash, directHash: directV1Hash }, ACTOR_A_ROOM_1, true, undefined, undefined, undefined, directView)).toBe(true);
    const memDirectPref: ScopedDisclosure = {
      kind: "membership",
      bindingHash,
      directHash: directV2Hash,
      preferenceSource: prefProof,
      preferenceHash: prefProofHash("membership", [directV2Hash]),
    };
    expect(matchesScopedDisclosure(memDirectPref, ACTOR_A_ROOM_1, true, undefined, undefined, undefined, directView, undefined, goodCheck)).toBe(true);
    expect(
      matchesScopedDisclosure(
        { ...memDirectPref, directHash: directV1Hash, preferenceHash: prefProofHash("membership", [directV1Hash]) },
        ACTOR_A_ROOM_1,
        true,
        undefined,
        undefined,
        undefined,
        directView,
        undefined,
        goodCheck,
      ),
    ).toBe(false);

    // snapshot proof with preferenceSource + preferenceHash (rejects spliced hash from membership)
    const snapPref: ScopedDisclosure = {
      kind: "snapshot",
      bindingHash,
      snapshotHash: snapHash,
      preferenceSource: prefProof,
      preferenceHash: prefProofHash("snapshot", [snapHash]),
    };
    expect(matchesScopedDisclosure(snapPref, ACTOR_A_ROOM_1, true, FULL_SCOPE, undefined, undefined, undefined, undefined, goodCheck)).toBe(true);
    expect(matchesScopedDisclosure(snapPref, ACTOR_A_ROOM_1, true, FULL_SCOPE)).toBe(false);
    expect(matchesScopedDisclosure({ ...snapPref, preferenceHash: prefProofHash("membership", [""]) }, ACTOR_A_ROOM_1, true, FULL_SCOPE, undefined, undefined, undefined, undefined, goodCheck)).toBe(false);

    // snapshot_facts proof (v1 legacy vs v2.preferences)
    const factView = {
      complete: true,
      snapshotHash: snapHash,
      observations: [
        {
          tool: "status" as const,
          outcome: "found" as const,
          complete: true,
          goal: { title: GOALS[0].title, phase: GOALS[0].phase, blocker: GOALS[0].blocker },
        },
      ],
    };
    const factsV1Hash = conversationDigest([
      "axon.scoped-conversation.facts.v1",
      bindingHash,
      snapHash,
      "true",
      JSON.stringify(["status", "found", true, GOALS[0].title, GOALS[0].phase, GOALS[0].blocker]),
    ]);
    const factsV2Hash = conversationDigest([
      "axon.scoped-conversation.facts.v2.preferences",
      bindingHash,
      snapHash,
      "true",
      JSON.stringify([prefProof.preferences, prefProof.revision, prefProof.expiresAt]),
      JSON.stringify(["status", "found", true, GOALS[0].title, GOALS[0].phase, GOALS[0].blocker]),
    ]);
    expect(factsV2Hash).not.toBe(factsV1Hash);
    expect(matchesScopedDisclosure({ kind: "snapshot_facts", bindingHash, snapshotHash: snapHash, factsHash: factsV1Hash }, ACTOR_A_ROOM_1, true, FULL_SCOPE, factView)).toBe(true);
    const snapFactsPref: ScopedDisclosure = {
      kind: "snapshot_facts",
      bindingHash,
      snapshotHash: snapHash,
      factsHash: factsV2Hash,
      preferenceSource: prefProof,
      preferenceHash: prefProofHash("snapshot_facts", [snapHash, factsV2Hash]),
    };
    expect(matchesScopedDisclosure(snapFactsPref, ACTOR_A_ROOM_1, true, FULL_SCOPE, factView, undefined, undefined, undefined, goodCheck)).toBe(true);
    expect(
      matchesScopedDisclosure(
        { ...snapFactsPref, factsHash: factsV1Hash, preferenceHash: prefProofHash("snapshot_facts", [snapHash, factsV1Hash]) },
        ACTOR_A_ROOM_1,
        true,
        FULL_SCOPE,
        factView,
        undefined,
        undefined,
        undefined,
        goodCheck,
      ),
    ).toBe(false);

    // snapshot_synthesis proof parity enforcement (stripped proof vs stripped view)
    const v3SynHash = synthesisViewHash(bindingHash, v3PrefView);
    const synPrefProof: ScopedDisclosure = {
      kind: "snapshot_synthesis",
      bindingHash,
      snapshotHash: snapHash,
      synthesisHash: v3SynHash,
      preferenceSource: prefProof,
      preferenceHash: prefProofHash("snapshot_synthesis", [snapHash, v3SynHash, ""]),
    };
    expect(matchesScopedDisclosure(synPrefProof, ACTOR_A_ROOM_1, true, FULL_SCOPE, undefined, undefined, undefined, { synthesis: v3PrefView }, goodCheck)).toBe(true);
    expect(matchesScopedDisclosure(synPrefProof, ACTOR_A_ROOM_1, true, FULL_SCOPE, undefined, undefined, undefined, { synthesis: v1View }, goodCheck)).toBe(false);
    expect(
      matchesScopedDisclosure(
        {
          kind: "snapshot_synthesis",
          bindingHash,
          snapshotHash: snapHash,
          synthesisHash: v3SynHash,
        },
        ACTOR_A_ROOM_1,
        true,
        FULL_SCOPE,
        undefined,
        undefined,
        undefined,
        { synthesis: v3PrefView },
      ),
    ).toBe(false);
    // Unused import guard for scopeKey
    expect(scopeKey).toMatch(/^[a-f0-9]{64}$/);
  });

  it("emits declarations compatible with legacy 4..8-arg and new 9-arg matchesScopedDisclosure callers", () => {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "axon-decl-164-"));
    try {
      const declDir = path.join(tmpDir, "decl");
      const srcEntry = path.resolve("src/sdk/index.ts");
      const srcRoot = path.resolve("src");
      const emitProgram = ts.createProgram([srcEntry], {
        target: ts.ScriptTarget.ES2023,
        module: ts.ModuleKind.NodeNext,
        moduleResolution: ts.ModuleResolutionKind.NodeNext,
        strict: true,
        esModuleInterop: true,
        skipLibCheck: true,
        declaration: true,
        emitDeclarationOnly: true,
        outDir: declDir,
        rootDir: srcRoot,
      });
      const formatDiags = (diags: readonly ts.Diagnostic[]) =>
        diags.map((d) => `TS${d.code}: ${ts.flattenDiagnosticMessageText(d.messageText, "\n")}`);
      expect(formatDiags([...ts.getPreEmitDiagnostics(emitProgram), ...emitProgram.emit().diagnostics])).toEqual([]);

      const consumerFile = path.join(tmpDir, "consumer.ts");
      fs.writeFileSync(
        consumerFile,
        [
          `import { matchesScopedDisclosure, type ConversationBinding, type ScopedDisclosure, type ScopedPreferenceDisclosureCheck, type ScopedPreferenceHandoffDecision, type ScopedPreferenceProviderHandoff, type ScopedPreferenceStatus, type ScopedConversationOptions } from "./decl/sdk/index.js";`,
          `export function checkLegacyAndNew(b: ConversationBinding, d: ScopedDisclosure, p: ScopedPreferenceDisclosureCheck, h: ScopedPreferenceProviderHandoff): ScopedPreferenceHandoffDecision {`,
          `  const a = matchesScopedDisclosure(d, b, true);`,
          `  const c = matchesScopedDisclosure(d, b, true, undefined, undefined, undefined, undefined, undefined, p);`,
          `  return a && c && h.binding.actorId ? "allow" : "denied";`,
          `}`,
          `export type PrefOptCheck = ScopedConversationOptions["preferences"];`,
          `export type PrefStatusCheck = ScopedPreferenceStatus;`,
        ].join("\n"),
        "utf8",
      );
      const consumerProgram = ts.createProgram([consumerFile], {
        target: ts.ScriptTarget.ES2023,
        module: ts.ModuleKind.NodeNext,
        moduleResolution: ts.ModuleResolutionKind.NodeNext,
        strict: true,
        noEmit: true,
        skipLibCheck: true,
      });
      expect(formatDiags(ts.getPreEmitDiagnostics(consumerProgram))).toEqual([]);
    } finally {
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it("blocks Dot's exact callback-order drift repros before provider callbacks and legacy facts egress, including topic coexistence", async () => {
    const tmp = createTempJournalDir();
    let clock = BASE_TIME;
    const journal = new SqliteConversationJournal(tmp.dbPath, { now: () => clock });
    try {
      // Repro 1: withdraw / replace during 2nd membership authorize() (after 1st readPreferences) -> callback 1 NEVER fires
      for (const action of ["withdraw", "replace"] as const) {
        clock += 1_000;
        const exp = clock + 60_000;
        const src = createMemoryPreferenceSource();
        src.grant(ACTOR_A_ROOM_1);
        src.set(ACTOR_A_ROOM_1.actorId, ["pref:summary_first"], "rev-1", exp);
        let authCalls = 0;
        let readCalls = 0;
        let proposeCalls = 0;
        let sendCalls = 0;
        const host = new ScopedConversationHost({
          journal,
          allowedTools: ["status"],
          authorize: () => {
            authCalls++;
            if (authCalls === 2 && readCalls >= 1) {
              if (action === "withdraw") src.remove(ACTOR_A_ROOM_1.actorId);
              else src.set(ACTOR_A_ROOM_1.actorId, ["pref:detailed"], "rev-2", exp);
            }
            return true;
          },
          readScope: () => FULL_SCOPE,
          preferences: {
            enabled: true,
            allowedPreferences: [...CATALOG],
            authorizePreferences: (b) => src.authorizePreferences(b),
            readPreferences: (b) => {
              readCalls++;
              return src.readPreferences(b);
            },
            authorizeProviderHandoff: (h) => src.authorizeProviderHandoff(h),
          },
          propose: () => {
            proposeCalls++;
            return { kind: "direct", text: "Should not run" };
          },
        });
        const res = await host.handle(
          { binding: ACTOR_A_ROOM_1, messageId: `repro1-${action}`, text: "Q" },
          { send: () => { sendCalls++; return true; } },
        );
        expect(res.status).toBe("stale");
        expect(proposeCalls).toBe(0);
        expect(sendCalls).toBe(0);
      }

      // Repro 2: withdraw / replace / revoke during final readScope() after list_goals -> callback 2 NEVER fires
      for (const action of ["withdraw", "replace", "revoke"] as const) {
        clock += 1_000;
        const exp = clock + 60_000;
        const src = createMemoryPreferenceSource();
        src.grant(ACTOR_A_ROOM_1);
        src.set(ACTOR_A_ROOM_1.actorId, ["pref:summary_first"], "rev-1", exp);
        let scopeCalls = 0;
        let proposeCalls = 0;
        let sendCalls = 0;
        const host = new ScopedConversationHost({
          journal,
          allowedTools: [],
          authorize: () => true,
          readScope: () => {
            scopeCalls++;
            if (scopeCalls === 2) {
              if (action === "withdraw") src.remove(ACTOR_A_ROOM_1.actorId);
              else if (action === "replace") src.set(ACTOR_A_ROOM_1.actorId, ["pref:detailed"], "rev-2", exp);
              else src.revoke(ACTOR_A_ROOM_1);
            }
            return FULL_SCOPE;
          },
          preferences: {
            enabled: true,
            allowedPreferences: [...CATALOG],
            authorizePreferences: (b) => src.authorizePreferences(b),
            readPreferences: (b) => src.readPreferences(b),
            authorizeProviderHandoff: (h) => src.authorizeProviderHandoff(h),
          },
          reasoning: { enabled: true, capabilities: ["list_goals", "selected_goals"] },
          propose: () => {
            proposeCalls++;
            return { kind: "read", capability: "list_goals" };
          },
        });
        const res = await host.handle(
          { binding: ACTOR_A_ROOM_1, messageId: `repro2-${action}`, text: "List" },
          { send: () => { sendCalls++; return true; } },
        );
        expect(res.status).toBe(action === "revoke" ? "denied" : "stale");
        expect(proposeCalls).toBe(1);
        expect(sendCalls).toBe(0);
      }

      // Legacy facts egress: change / revoke during final readScope() before send -> fails closed, 0 sends
      for (const action of ["replace", "revoke"] as const) {
        clock += 1_000;
        const exp = clock + 60_000;
        const src = createMemoryPreferenceSource();
        src.grant(ACTOR_A_ROOM_1);
        src.set(ACTOR_A_ROOM_1.actorId, ["pref:summary_first"], "rev-1", exp);
        let scopeCalls = 0;
        let sendCalls = 0;
        const host = new ScopedConversationHost({
          journal,
          allowedTools: ["status"],
          exposeFacts: true,
          authorize: () => true,
          readScope: () => {
            scopeCalls++;
            if (scopeCalls === 2) {
              if (action === "replace") src.set(ACTOR_A_ROOM_1.actorId, ["pref:detailed"], "rev-2", exp);
              else src.revoke(ACTOR_A_ROOM_1);
            }
            return FULL_SCOPE;
          },
          preferences: {
            enabled: true,
            allowedPreferences: [...CATALOG],
            authorizePreferences: (b) => src.authorizePreferences(b),
            readPreferences: (b) => src.readPreferences(b),
            authorizeProviderHandoff: (h) => src.authorizeProviderHandoff(h),
          },
          propose: (turn) =>
            turn.outcomes.length
              ? { kind: "finish" }
              : { kind: "tool", name: "status", target: { title: "Compile" } },
        });
        const res = await host.handle(
          { binding: ACTOR_A_ROOM_1, messageId: `legacy-egress-${action}`, text: "Status" },
          { send: () => { sendCalls++; return true; } },
        );
        expect(res.status).toBe(action === "revoke" ? "denied" : "stale");
        expect(sendCalls).toBe(0);
      }

      // Coexistence with retained topic: preference drifting during authorizeTopic() fails closed before callback 1
      clock += 1_000;
      const tExp = clock + 60_000;
      const tSrc = createMemoryPreferenceSource();
      tSrc.grant(ACTOR_A_ROOM_1);
      tSrc.set(ACTOR_A_ROOM_1.actorId, ["pref:summary_first"], "rev-1", tExp);
      let topicAuthCalls = 0;
      let mutateOnSecondTopicAuth = false;
      let tProposeCalls = 0;
      const topicHost = new ScopedConversationHost({
        journal,
        allowedTools: ["status"],
        authorize: () => true,
        readScope: () => FULL_SCOPE,
        topicRetention: {
          enabled: true,
          allowedTopics: ["topic:alpha"],
          authorizeTopic: () => {
            topicAuthCalls++;
            if (mutateOnSecondTopicAuth && topicAuthCalls === 2) {
              tSrc.set(ACTOR_A_ROOM_1.actorId, ["pref:detailed"], "rev-2", tExp);
            }
            return true;
          },
          ttlMs: 30_000,
        },
        preferences: {
          enabled: true,
          allowedPreferences: [...CATALOG],
          authorizePreferences: (b) => tSrc.authorizePreferences(b),
          readPreferences: (b) => tSrc.readPreferences(b),
          authorizeProviderHandoff: (h) => tSrc.authorizeProviderHandoff(h),
        },
        propose: (turn) => {
          tProposeCalls++;
          return { kind: "direct", text: turn.text, topic: "topic:alpha" };
        },
      });
      expect((await topicHost.handle({ binding: ACTOR_A_ROOM_1, messageId: "t-seed-co", text: "seed" }, { send: () => true })).status).toBe("delivered");
      topicAuthCalls = 0;
      mutateOnSecondTopicAuth = true;
      tProposeCalls = 0;
      const driftRes = await topicHost.handle(
        { binding: ACTOR_A_ROOM_1, messageId: "t-drift-co", text: "follow" },
        { send: () => true },
      );
      expect(driftRes.status).toBe("stale");
      expect(tProposeCalls).toBe(0);
    } finally {
      journal.close();
      tmp.cleanup();
    }
  });

  it("exposes explicit preferenceStatus distinguishing applied, absent, unauthorized, and disabled", async () => {
    const tmp = createTempJournalDir();
    const journal = new SqliteConversationJournal(tmp.dbPath, { now: () => BASE_TIME });
    try {
      const src = createMemoryPreferenceSource();
      const makeHost = (enabled: boolean) =>
        new ScopedConversationHost({
          journal,
          allowedTools: ["status"],
          authorize: () => true,
          readScope: () => FULL_SCOPE,
          ...(enabled
            ? {
                preferences: {
                  enabled: true,
                  allowedPreferences: [...CATALOG],
                  authorizePreferences: (b: ConversationBinding) => src.authorizePreferences(b),
                  readPreferences: (b: ConversationBinding) => src.readPreferences(b),
                  authorizeProviderHandoff: (h: ScopedPreferenceProviderHandoff) => src.authorizeProviderHandoff(h),
                },
              }
            : {}),
          propose: () => ({ kind: "direct", text: "ok" }),
        });

      const disabledRes = await makeHost(false).handle({ binding: ACTOR_A_ROOM_1, messageId: "ps-off", text: "Q" }, { send: () => true });
      expect(disabledRes.status).toBe("delivered");
      if (disabledRes.status === "delivered") expect(Object.hasOwn(disabledRes, "preferenceStatus")).toBe(false);

      const enabledHost = makeHost(true);
      const readsBeforeUnauth = src.calls.read;
      const handoffsBeforeUnauth = src.calls.handoff;
      const unauthRes = await enabledHost.handle({ binding: ACTOR_A_ROOM_1, messageId: "ps-unauth", text: "Q" }, { send: () => true });
      expect(unauthRes).toMatchObject({ status: "delivered", preferenceStatus: "unauthorized" });
      expect(src.calls.read).toBe(readsBeforeUnauth);
      expect(src.calls.handoff).toBe(handoffsBeforeUnauth);

      src.grant(ACTOR_A_ROOM_1);
      const handoffsBeforeAbsent = src.calls.handoff;
      const absentRes = await enabledHost.handle({ binding: ACTOR_A_ROOM_1, messageId: "ps-absent", text: "Q" }, { send: () => true });
      expect(absentRes).toMatchObject({ status: "delivered", preferenceStatus: "absent" });
      expect(src.calls.handoff).toBe(handoffsBeforeAbsent);

      src.set(ACTOR_A_ROOM_1.actorId, ["pref:summary_first"], "rev-1", BASE_TIME + 60_000);
      const appliedRes = await enabledHost.handle({ binding: ACTOR_A_ROOM_1, messageId: "ps-applied", text: "Q" }, { send: () => true });
      expect(appliedRes).toMatchObject({ status: "delivered", preferenceStatus: "applied" });
    } finally {
      journal.close();
      tmp.cleanup();
    }
  });

  it("enforces synchronous joint authorizeProviderHandoff against Dot's reverse-ordering repros (8094682142), topic drift, and fail-closed decisions", async () => {
    const tmp = createTempJournalDir();
    let clock = BASE_TIME;
    const journal = new SqliteConversationJournal(tmp.dbPath, { now: () => clock });
    try {
      // Dot's exact reverse-ordering repro: live room membership ends during awaited
      // authorizePreferences or readPreferences, immediately before Proposal 1 or Proposal 2.
      for (const phase of ["auth_before_p1", "read_before_p1", "auth_before_p2", "read_before_p2"] as const) {
        clock += 1_000;
        const exp = clock + 60_000;
        const src = createMemoryPreferenceSource();
        src.grant(ACTOR_A_ROOM_1);
        src.set(ACTOR_A_ROOM_1.actorId, ["pref:summary_first"], "rev-1", exp);
        let isMember = true;
        let prefAuthCalls = 0;
        let prefReadCalls = 0;
        let proposeCalls = 0;
        let sendCalls = 0;
        const observedHandoffs: ScopedPreferenceProviderHandoff[] = [];

        const host = new ScopedConversationHost({
          journal,
          allowedTools: [],
          authorize: () => isMember,
          readScope: () => FULL_SCOPE,
          preferences: {
            enabled: true,
            allowedPreferences: [...CATALOG],
            authorizePreferences: async (b) => {
              prefAuthCalls++;
              if (phase === "auth_before_p1" && prefAuthCalls === 2) isMember = false;
              if (phase === "auth_before_p2" && proposeCalls === 1 && prefAuthCalls >= 4) isMember = false;
              return src.authorizePreferences(b);
            },
            readPreferences: async (b) => {
              prefReadCalls++;
              if (phase === "read_before_p1" && prefReadCalls === 2) isMember = false;
              if (phase === "read_before_p2" && proposeCalls === 1 && prefReadCalls >= 4) isMember = false;
              return src.readPreferences(b);
            },
            authorizeProviderHandoff: (handoff) => {
              observedHandoffs.push(handoff);
              expect(Object.isFrozen(handoff)).toBe(true);
              return src.authorizeProviderHandoff(handoff, isMember);
            },
          },
          reasoning: { enabled: true, capabilities: ["list_goals", "selected_goals"] },
          propose: (turn) => {
            proposeCalls++;
            // Host-only handoff fields never leak onto ScopedModelTurn
            expect(Object.hasOwn(turn, "binding")).toBe(false);
            expect(Object.hasOwn(turn, "snapshotHash")).toBe(false);
            expect(Object.hasOwn(turn, "detailHash")).toBe(false);
            expect(Object.hasOwn(turn, "nowMs")).toBe(false);
            if (!turn.observations?.length) return { kind: "read", capability: "list_goals" };
            const listObs = turn.observations[0];
            if (listObs.capability === "list_goals") {
              return {
                kind: "synthesize",
                evidence: listObs.items.map((item) => ({ goalRef: item.goalRef, observationRefs: [listObs.ref] })),
              };
            }
            return { kind: "clarify" };
          },
        });

        const res = await host.handle(
          { binding: ACTOR_A_ROOM_1, messageId: `rev-${phase}`, text: "List" },
          { send: () => { sendCalls++; return true; } },
        );
        expect(res.status).toBe("denied");
        expect(sendCalls).toBe(0);
        if (phase.endsWith("p1")) {
          expect(proposeCalls).toBe(0);
        } else {
          expect(proposeCalls).toBe(1);
          expect(observedHandoffs.some((h) => h.snapshotHash !== undefined)).toBe(true);
        }
      }

      // Fail-closed handoff return values: "stale", "denied", async Promise, invalid value, throw
      const decisionCases: Array<{ id: string; guard: () => unknown; expected: string }> = [
        { id: "hf-stale", guard: () => "stale", expected: "stale" },
        { id: "hf-denied", guard: () => "denied", expected: "denied" },
        { id: "hf-promise", guard: () => Promise.resolve("allow"), expected: "authorization_error" },
        { id: "hf-invalid", guard: () => true, expected: "authorization_error" },
        { id: "hf-throw", guard: () => { throw new Error("handoff fail"); }, expected: "authorization_error" },
      ];
      for (const dc of decisionCases) {
        clock += 1_000;
        const exp = clock + 60_000;
        let proposeCalls = 0;
        const host = new ScopedConversationHost({
          journal,
          allowedTools: ["status"],
          authorize: () => true,
          readScope: () => FULL_SCOPE,
          preferences: {
            enabled: true,
            allowedPreferences: [...CATALOG],
            authorizePreferences: () => true,
            readPreferences: () => ({ status: "authorized", preferences: ["pref:summary_first"], revision: "r1", expiresAt: exp }),
            authorizeProviderHandoff: dc.guard as never,
          },
          propose: () => {
            proposeCalls++;
            return { kind: "direct", text: "Should never run" };
          },
        });
        const res = await host.handle({ binding: ACTOR_A_ROOM_1, messageId: dc.id, text: "Q" }, { send: () => true });
        expect(res.status).toBe(dc.expected);
        expect(proposeCalls).toBe(0);
      }

      // Topic revocation at synchronous handoff receives exact handoff.topic and blocks propose
      clock += 1_000;
      const tExp = clock + 60_000;
      const tSrc = createMemoryPreferenceSource();
      tSrc.grant(ACTOR_A_ROOM_1);
      tSrc.set(ACTOR_A_ROOM_1.actorId, ["pref:summary_first"], "rev-1", tExp);
      let topicAllowedAtHandoff = true;
      let capturedTopicHandoff: ScopedPreferenceProviderHandoff | undefined;
      let tProposeCalls = 0;
      const topicHost = new ScopedConversationHost({
        journal,
        allowedTools: ["status"],
        authorize: () => true,
        readScope: () => FULL_SCOPE,
        topicRetention: {
          enabled: true,
          allowedTopics: ["topic:alpha"],
          authorizeTopic: () => true,
          ttlMs: 30_000,
        },
        preferences: {
          enabled: true,
          allowedPreferences: [...CATALOG],
          authorizePreferences: (b) => tSrc.authorizePreferences(b),
          readPreferences: (b) => tSrc.readPreferences(b),
          authorizeProviderHandoff: (h) => {
            capturedTopicHandoff = h;
            if (h.topic && !topicAllowedAtHandoff) return "denied";
            return tSrc.authorizeProviderHandoff(h);
          },
        },
        propose: (turn) => {
          tProposeCalls++;
          return { kind: "direct", text: turn.text, topic: "topic:alpha" };
        },
      });
      expect((await topicHost.handle({ binding: ACTOR_A_ROOM_1, messageId: "hf-t-seed", text: "seed" }, { send: () => true })).status).toBe("delivered");
      topicAllowedAtHandoff = false;
      tProposeCalls = 0;
      const topicBlocked = await topicHost.handle({ binding: ACTOR_A_ROOM_1, messageId: "hf-t-block", text: "follow" }, { send: () => true });
      expect(topicBlocked.status).toBe("denied");
      expect(tProposeCalls).toBe(0);
      expect(capturedTopicHandoff?.topic?.topic).toBe("topic:alpha");
      expect(capturedTopicHandoff?.topic?.policyGeneration).toBe(1);
    } finally {
      journal.close();
      tmp.cleanup();
    }
  });

  it("rechecks ordinary membership after enabled absent/unauthorized preference callbacks, contains rejected native Promises without running thenables, and preserves alpha.56 default-off callback order", async () => {
    const tmp = createTempJournalDir();
    let clock = BASE_TIME;
    const journal = new SqliteConversationJournal(tmp.dbPath, { now: () => clock });
    const unhandled: unknown[] = [];
    const onUnhandled = (reason: unknown) => {
      unhandled.push(reason);
    };
    process.on("unhandledRejection", onUnhandled);
    try {
      // 1. Enabled initial turn with unauthorized or absent preference status rechecks ordinary membership
      for (const mode of ["unauthorized", "absent"] as const) {
        clock += 1_000;
        let isMember = true;
        let readCalls = 0;
        let handoffCalls = 0;
        let proposeCalls = 0;
        const host = new ScopedConversationHost({
          journal,
          allowedTools: ["status"],
          authorize: () => isMember,
          readScope: () => FULL_SCOPE,
          preferences: {
            enabled: true,
            allowedPreferences: [...CATALOG],
            authorizePreferences: async () => {
              if (mode === "unauthorized") {
                isMember = false;
                return false;
              }
              return true;
            },
            readPreferences: async () => {
              readCalls++;
              isMember = false;
              return { status: "absent" };
            },
            authorizeProviderHandoff: () => {
              handoffCalls++;
              return "allow";
            },
          },
          propose: () => {
            proposeCalls++;
            return { kind: "direct", text: "Should not run" };
          },
        });
        const res = await host.handle(
          { binding: ACTOR_A_ROOM_1, messageId: `post-cb-${mode}`, text: "Q" },
          { send: () => true },
        );
        expect(res.status).toBe("denied");
        expect(proposeCalls).toBe(0);
        expect(handoffCalls).toBe(0);
        expect(readCalls).toBe(mode === "unauthorized" ? 0 : 1);
      }

      // 2. Rejected native Promise from accidentally async authorizeProviderHandoff is contained;
      //    custom thenable is never invoked.
      let thenCalled = false;
      const asyncCases: Array<{ id: string; guard: () => unknown }> = [
        { id: "rej-promise", guard: () => Promise.reject(new Error("async boom")) },
        {
          id: "async-throw",
          guard: async () => {
            throw new Error("async throw boom");
          },
        },
        {
          id: "custom-thenable",
          guard: () => ({
            then() {
              thenCalled = true;
            },
          }),
        },
      ];
      for (const ac of asyncCases) {
        clock += 1_000;
        const exp = clock + 60_000;
        let proposeCalls = 0;
        const host = new ScopedConversationHost({
          journal,
          allowedTools: ["status"],
          authorize: () => true,
          readScope: () => FULL_SCOPE,
          preferences: {
            enabled: true,
            allowedPreferences: [...CATALOG],
            authorizePreferences: () => true,
            readPreferences: () => ({
              status: "authorized",
              preferences: ["pref:summary_first"],
              revision: "rev-rej",
              expiresAt: exp,
            }),
            authorizeProviderHandoff: ac.guard as never,
          },
          propose: () => {
            proposeCalls++;
            return { kind: "direct", text: "Should not run" };
          },
        });
        const res = await host.handle({ binding: ACTOR_A_ROOM_1, messageId: ac.id, text: "Q" }, { send: () => true });
        expect(res.status).toBe("authorization_error");
        expect(proposeCalls).toBe(0);
      }
      await new Promise((resolve) => setTimeout(resolve, 25));
      expect(unhandled).toEqual([]);
      expect(thenCalled).toBe(false);

      // 3. Default-off (omitted and enabled: false) preserve exact alpha.56 callback order & counts
      const captureLog = async (label: string, explicitOff: boolean): Promise<string[]> => {
        const subTmp = createTempJournalDir();
        const subJournal = new SqliteConversationJournal(subTmp.dbPath, { now: () => clock });
        try {
          const log: string[] = [];
          const details = new Map<string, ScopedGoalDetail>([
            ["goal-1", { status: "visible", goalId: "goal-1", complete: true, facts: [{ key: "stage", value: "ok" }] }],
          ]);
          const host = new ScopedConversationHost({
            journal: subJournal,
            allowedTools: [],
            authorize: () => {
              log.push("authorize");
              return true;
            },
            readScope: () => {
              log.push("readScope");
              return FULL_SCOPE;
            },
            topicRetention: {
              enabled: true,
              allowedTopics: ["topic:alpha"],
              authorizeTopic: () => {
                log.push("authorizeTopic");
                return true;
              },
              ttlMs: 30_000,
            },
            ...(explicitOff ? { preferences: { enabled: false, allowedPreferences: [...CATALOG] } } : {}),
            reasoning: {
              enabled: true,
              capabilities: ["list_goals", "goal_detail"],
              readDetail: (_b, gid) => {
                log.push("readDetail");
                return details.get(gid) ?? { status: "not_found" };
              },
            },
            propose: (turn) => {
              log.push(`propose:${turn.observations?.length ?? 0}`);
              if (turn.text === "seed") return { kind: "direct", text: "Seed.", topic: "topic:alpha" };
              if (!turn.observations?.length) return { kind: "read", capability: "list_goals" };
              if (turn.observations.length === 1 && turn.observations[0].capability === "list_goals") {
                return { kind: "read", capability: "goal_detail", target: { ref: turn.observations[0].items[0].goalRef } };
              }
              const listObs = turn.observations[0];
              const detObs = turn.observations[1];
              if (listObs.capability === "list_goals" && detObs.capability === "goal_detail") {
                return {
                  kind: "synthesize",
                  evidence: [{ goalRef: listObs.items[0].goalRef, observationRefs: [listObs.ref, detObs.ref] }],
                };
              }
              return { kind: "clarify" };
            },
          });
          expect((await host.handle({ binding: ACTOR_A_ROOM_1, messageId: `${label}-seed`, text: "seed" }, { send: () => true })).status).toBe("delivered");
          log.length = 0;
          expect((await host.handle({ binding: ACTOR_A_ROOM_1, messageId: `${label}-reason`, text: "reason" }, { send: () => true })).status).toBe("delivered");
          return log;
        } finally {
          subJournal.close();
          subTmp.cleanup();
        }
      };

      const omittedLog = await captureLog("omit", false);
      const explicitOffLog = await captureLog("off", true);
      expect(explicitOffLog).toEqual(omittedLog);
      // Step 0 retained topic invokes authorizeTopic exactly once, then authorize -> propose:0
      expect(omittedLog.slice(0, 4)).toEqual(["authorize", "authorizeTopic", "authorize", "propose:0"]);
      // In verifyReasoningFreshness (before propose:2), the 2nd authorizeTopic precedes final readScope & authorize
      const propose2Idx = omittedLog.indexOf("propose:2");
      expect(propose2Idx).toBeGreaterThan(0);
      expect(omittedLog.slice(propose2Idx - 3, propose2Idx)).toEqual(["authorizeTopic", "readScope", "authorize"]);

      // 4. Enabled-but-absent/unauthorized preference + retained topic runs final authorize() after 2nd checkTopic
      //    (whether 2nd checkTopic stays valid or denies) before proposing.
      for (const topicSecondAllowed of [true, false]) {
        clock += 1_000;
        const tLog: string[] = [];
        let topicCalls = 0;
        let isMember = true;
        let proposeCalls = 0;
        const tHost = new ScopedConversationHost({
          journal,
          allowedTools: ["status"],
          authorize: () => {
            tLog.push("authorize");
            return isMember;
          },
          readScope: () => FULL_SCOPE,
          topicRetention: {
            enabled: true,
            allowedTopics: ["topic:alpha"],
            authorizeTopic: () => {
              topicCalls++;
              tLog.push(`authorizeTopic:${topicCalls}`);
              if (topicCalls === 2) {
                return topicSecondAllowed;
              }
              return true;
            },
            ttlMs: 30_000,
          },
          preferences: {
            enabled: true,
            allowedPreferences: [...CATALOG],
            authorizePreferences: () => {
              tLog.push("authorizePreferences");
              return true;
            },
            readPreferences: () => {
              tLog.push("readPreferences");
              return { status: "absent" };
            },
            authorizeProviderHandoff: () => "allow",
          },
          propose: (turn) => {
            proposeCalls++;
            tLog.push(`propose:${turn.topic ?? "none"}`);
            return { kind: "direct", text: "ok", topic: "topic:alpha" };
          },
        });
        expect((await tHost.handle({ binding: ACTOR_A_ROOM_1, messageId: `at-seed-${topicSecondAllowed}`, text: "seed" }, { send: () => true })).status).toBe("delivered");
        topicCalls = 0;
        tLog.length = 0;
        proposeCalls = 0;
        expect((await tHost.handle({ binding: ACTOR_A_ROOM_1, messageId: `at-follow-${topicSecondAllowed}`, text: "follow" }, { send: () => true })).status).toBe("delivered");
        expect(proposeCalls).toBe(1);
        const expectedPropose = topicSecondAllowed ? "propose:topic:alpha" : "propose:none";
        const pIdx = tLog.indexOf(expectedPropose);
        expect(pIdx).toBeGreaterThan(0);
        expect(tLog.slice(pIdx - 2, pIdx + 1)).toEqual(["authorizeTopic:2", "authorize", expectedPropose]);

        // Revoking membership inside 2nd checkTopic blocks propose with denied
        clock += 1_000;
        topicCalls = 0;
        proposeCalls = 0;
        const revHost = new ScopedConversationHost({
          journal,
          allowedTools: ["status"],
          authorize: () => isMember,
          readScope: () => FULL_SCOPE,
          topicRetention: {
            enabled: true,
            allowedTopics: ["topic:alpha"],
            authorizeTopic: () => {
              topicCalls++;
              if (topicCalls === 2) {
                isMember = false;
                return topicSecondAllowed;
              }
              return true;
            },
            ttlMs: 30_000,
          },
          preferences: {
            enabled: true,
            allowedPreferences: [...CATALOG],
            authorizePreferences: () => true,
            readPreferences: () => ({ status: "absent" }),
            authorizeProviderHandoff: () => "allow",
          },
          propose: () => {
            proposeCalls++;
            return { kind: "direct", text: "Should not run" };
          },
        });
        const revRes = await revHost.handle(
          { binding: ACTOR_A_ROOM_1, messageId: `at-rev-${topicSecondAllowed}`, text: "follow" },
          { send: () => true },
        );
        expect(revRes.status).toBe("denied");
        expect(proposeCalls).toBe(0);
      }
    } finally {
      process.off("unhandledRejection", onUnhandled);
      journal.close();
      tmp.cleanup();
    }
  });
});
