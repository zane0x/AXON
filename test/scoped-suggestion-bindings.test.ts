import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { describe, expect, it, onTestFinished, vi } from "vitest";
import {
  matchesScopedDisclosure, ScopedConversationHost, SqliteConversationJournal,
  type ConversationBinding, type ConversationGoal, type ConversationScope, type ScopedConversationOptions,
  type ScopedConversationReply, type ScopedConversationTransport, type ScopedDisclosure, type ScopedModelTurn,
  type ScopedPreferenceDisclosureCheck, type ScopedReasoningOptions, type ScopedSynthesisSuggestion,
} from "../src/sdk/index.js";
import { createTempDbPath } from "./helpers.js";

const actor = { actorId: "synthetic-user", conversationId: "synthetic-room" };
const goal = (name: string): ConversationGoal =>
  ({ id: "private-id-" + name, title: "Card " + name, phase: "running", blocker: "none" });
const [a, b, c] = ["A", "B", "C"].map(goal);
type Provider = ScopedConversationOptions["propose"];
type Confirm = Parameters<NonNullable<ScopedConversationTransport["sendWithSuggestions"]>>[4];
type Display = (suggestions: readonly ScopedSynthesisSuggestion[], confirm: Confirm) => ReturnType<Confirm> | boolean;
const showAll: Display = (s, confirm) => confirm(s);
const direct = () => ({ kind: "direct", text: "General discussion" });

// Evidence and suggestion order are independent test inputs. Targets name positions
// in the observation, including repeated targets and general suggestions.
function comparison(order = [0, 1], targets: (number | null)[] = [1, 0], reuse = false): Provider {
  return turn => {
    const [obs] = turn.observations!;
    if (!obs) return { kind: "read", capability: reuse ? "selected_goals" : "list_goals" };
    if (obs.capability !== "list_goals" && obs.capability !== "selected_goals") throw Error("expected group");
    if (!("items" in obs)) return { kind: "clarify" };
    const ref = (i: number) => obs.items[i].goalRef;
    return { kind: "synthesize",
      evidence: order.map(i => ({ goalRef: ref(i), observationRefs: [obs.ref] })),
      suggestions: targets.map(i => ({ text: "Same private recommendation", ...(i === null ? {} : { goalRef: ref(i) }) })),
    };
  };
}
const follow = comparison([0, 1], [], true);

function fixture() {
  const tmp = createTempDbPath();
  const state = { now: 100_000, goals: [a, b], authorized: true, visible: true };
  const open = (ttlMs = 180_000) => new SqliteConversationJournal(tmp.dbPath, { now: () => state.now, ttlMs });
  let journal = open(), n = 0;
  const restart = (ttl?: number) => { journal.close(); journal = open(ttl); };
  let closed = false;
  const close = () => { if (!closed) journal.close(); closed = true; };
  onTestFinished(() => { close(); tmp.cleanup(); });
  const scope = (): ConversationScope => state.visible
    ? { status: "visible", goals: state.goals, complete: true } : { status: "denied" };
  const readScope = vi.fn(scope);
  const options = (): ScopedConversationOptions => ({
    journal, authorize: () => state.authorized, readScope, allowedTools: [], propose: direct,
    reasoning: { enabled: true, capabilities: ["list_goals", "selected_goals"], suggestionBindings: true, exposeBudget: true },
  });
  const check = (binding: ConversationBinding, reply: ScopedConversationReply, proof: ScopedDisclosure,
    preferenceCheck?: ScopedPreferenceDisclosureCheck) => {
    const live = proof.kind === "snapshot_synthesis" && proof.selectedGoalsSource
      ? journal.readLiveSelectionState(binding, proof.selectedGoalsSource) : undefined;
    return matchesScopedDisclosure(proof, binding, state.authorized, scope(), reply.facts, undefined, reply.direct,
      reply.synthesis ? { synthesis: reply.synthesis, ...(live ? {
        selectionCheck: { nowMs: live.nowMs, currentSelection: live.retained },
      } : {}) } : undefined, preferenceCheck);
  };
  async function ask(propose: Provider, config: {
    display?: Display; binding?: ConversationBinding; key?: string; options?: Partial<ScopedConversationOptions>;
    reasoning?: Partial<ScopedReasoningOptions>; transport?: Partial<ScopedConversationTransport>;
  } = {}) {
    const turns: ScopedModelTurn[] = [];
    const opts = options();
    const host = new ScopedConversationHost({ ...opts, reasoning: { ...opts.reasoning!, ...config.reasoning },
      ...config.options, propose(t, signal) { turns.push(t); return propose(t, signal); } });
    let offered = false;
    let reply: ScopedConversationReply | undefined;
    const result = await host.handle({ binding: config.binding ?? actor, messageId: config.key ?? "q" + ++n,
      text: "Which goal did your first suggestion concern?" }, {
      ready: config.transport?.ready,
      send(binding, r, signal, proof) {
        reply = r;
        if (config.transport?.send) return config.transport.send(binding, r, signal, proof);
        return check(binding, r, proof);
      },
      sendWithSuggestions: config.transport?.send && !config.transport.sendWithSuggestions ? undefined :
        (binding, r, signal, proof, confirm) => {
        reply = r;
        offered = true;
        if (config.transport?.sendWithSuggestions) return config.transport.sendWithSuggestions(binding, r, signal, proof, confirm);
        if (!check(binding, r, proof)) return false;
        return config.display ? config.display(r.synthesis!.suggestions, confirm) : true;
      },
    });
    return { turns, result, reply, offered };
  }
  return { state, ask, restart, close, open, options, readScope, check, path: tmp.dbPath, get journal() { return journal; } };
}

function group(turns: ScopedModelTurn[]) {
  const obs = turns[1].observations![0];
  if (obs.capability !== "selected_goals" || obs.outcome !== "found") throw Error("expected group");
  return obs;
}
function displayed(turns: ScopedModelTurn[]) {
  const { items, suggestionGoalRefs } = group(turns);
  return suggestionGoalRefs?.map(ref => ref === null ? null : items.find(i => i.goalRef === ref)?.title);
}

describe("confirmed presentation of scoped suggestions (#173)", () => {
  it("keeps the first provider turn identical and distinguishes both histories only after a live read", async () => {
    const histories = [];
    for (const targets of [[0, 1], [1, 0]]) {
      const f = fixture();
      const sent = await f.ask(comparison([0, 1], targets), { display: showAll });
      expect(sent.result.status).toBe("delivered");
      f.restart();
      f.readScope.mockClear();
      expect((await f.ask(direct)).result.status).toBe("delivered");
      expect((await f.ask(() => ({ kind: "read_only" }))).result.status).toBe("delivered");
      expect(f.readScope).not.toHaveBeenCalled();
      const { turns, result } = await f.ask(follow);
      expect(result.status).toBe("delivered");
      expect(group(turns).items.map(i => i.title)).toEqual(["Card A", "Card B"]);
      expect(displayed(turns)).toEqual(targets.map(i => [a, b][i].title));
      expect(Object.isFrozen(group(turns).suggestionGoalRefs)).toBe(true);
      expect(turns.map(t => t.reasoningBudget!.readsUsed)).toEqual([0, 1]);
      expect(JSON.stringify(turns[0])).not.toMatch(/suggestionGoalRefs|Card [AB]|private-|Same private/);
      expect(JSON.stringify(turns)).not.toMatch(/private-id|Same private/);
      histories.push(turns);
      f.restart();
      expect(readFileSync(f.path).toString("latin1")).not.toMatch(/Card [AB]|private-id|Same private|Which goal|synthetic-/);
    }
    expect(histories[0][0]).toEqual(histories[1][0]);
    expect(group(histories[0]).items).toEqual(group(histories[1]).items);
    expect(group(histories[0]).suggestionGoalRefs).not.toEqual(group(histories[1]).suggestionGoalRefs);
  });

  it("uses the actual display order, including omitted, unknown, repeated and unbound positions", async () => {
    const f = fixture();
    f.state.goals = [a, b, c];
    const sent = await f.ask(comparison([2, 0, 1], [2, 0, null, 0, 1]), {
      display(s, confirm) {
        const shown = [s[3], null, s[2], s[1], s[0]];
        const receipt = confirm(shown);
        shown.reverse();
        return receipt;
      },
    });
    expect(sent.offered).toBe(true);
    f.restart();
    f.state.goals = [b, { ...a, title: "Renamed", phase: "waiting_input", blocker: "input" }, goal("D"), c];
    const { turns } = await f.ask(follow);
    expect(group(turns).items.map(i => i.title)).toEqual(["Card C", "Renamed", "Card B"]);
    expect(group(turns).items[1].blocker).toBe("input");
    expect(displayed(turns)).toEqual(["Renamed", null, null, "Renamed", "Card C"]);
  });

  it("never guesses a position from a boolean ACK, ambiguous reports, copies or an older comparison", async () => {
    const f = fixture();
    const reports: (Display | undefined)[] = [
      undefined, (_, confirm) => confirm([]), (s, confirm) => confirm([s[0], s[0]]),
      (s, confirm) => { confirm(s); return true; }, (s, confirm) => confirm([{ ...s[0] }]),
      (s, confirm) => confirm([{ ...s[0], text: "changed" }]), (_, confirm) => confirm(Array(6).fill(null)),
    ];
    for (const display of reports) {
      await f.ask(comparison(), { display: showAll });
      expect((await f.ask(comparison(), { display })).result.status).toBe("delivered");
      f.restart();
      const read = await f.ask(follow);
      expect(read.result.status).toBe("delivered");
      expect(group(read.turns)).not.toHaveProperty("suggestionGoalRefs");
    }
    await f.ask(comparison(), { display: (s, confirm) => confirm([s[1]]) });
    expect(displayed((await f.ask(follow)).turns)).toEqual(["Card A"]);
  });
});

describe("suggestion delivery and authorization boundaries", () => {
  it("calls the legacy transport exactly once with four arguments if the optional method is absent", async () => {
    const f = fixture();
    const send = vi.fn(() => true);
    const sent = await f.ask(comparison(), { transport: { send } });
    expect(sent.result.status).toBe("delivered");
    expect(send).toHaveBeenCalledTimes(1);
    expect(send.mock.calls[0]).toHaveLength(4);
    expect(group((await f.ask(follow)).turns)).not.toHaveProperty("suggestionGoalRefs");
  });

  it.each(["receipt", "boolean", "discarded", "promise", "timer", "second receipt"])(
    "binds only the definitive send result across processes (%s)", async mode => {
      const f = fixture();
      let late: Promise<unknown> | undefined;
      const sent = await f.ask(comparison(), { transport: { sendWithSuggestions(b, r, _signal, proof, delivered) {
        if (!delivered || !f.check(b, r, proof)) return false;
        const shown = r.synthesis!.suggestions;
        if (mode === "receipt") return Promise.resolve(delivered(shown));
        if (mode === "discarded") delivered(shown);
        if (mode === "promise" || mode === "second receipt") {
          const ack = Promise.resolve(mode === "promise" ? true : delivered(shown));
          // This reaction runs before the host can observe the resolved result.
          late = ack.then(() => delivered([shown[1], shown[0]]));
          return ack;
        }
        if (mode === "timer") late = new Promise(resolve => setTimeout(() => resolve(delivered(shown)), 1));
        return true;
      } } });
      expect(sent.result.status).toBe("delivered");
      await late;
      f.close();
      const child = fileURLToPath(new URL("./fixtures/suggestion-follow-up.ts", import.meta.url));
      const turns: ScopedModelTurn[] = JSON.parse(execFileSync(process.execPath,
        ["--import", "tsx", child, f.path], { encoding: "utf8" }));
      expect(group(turns).items.map(g => g.title)).toEqual(["Current A", "Current B"]);
      if (mode === "receipt" || mode === "second receipt") expect(displayed(turns)).toEqual(["Current B", "Current A"]);
      else expect(group(turns)).not.toHaveProperty("suggestionGoalRefs");
    },
  );

  it("rejects copied or replayed receipts, even for identical replies", async () => {
    const f = fixture();
    let saved!: ReturnType<Confirm>;
    const sent = await f.ask(comparison(), { display(s, confirm) {
      saved = confirm(s);
      return saved;
    } });
    expect(sent.result.status).toBe("delivered");
    expect(Object.isFrozen(saved)).toBe(true);
    for (const invalid of [saved, { ...saved }]) {
      const replay = await f.ask(comparison(), { display: () => invalid });
      expect(replay.result.status).toBe("uncertain");
      expect((await f.ask(direct)).turns[0].hasSelectedGoals).toBe(false);
    }
  });

  it("is off by default and requires selected_goals, with no change to ordinary comparisons", async () => {
    const f = fixture();
    const opts = f.options();
    for (const patch of [{ enabled: false }, { capabilities: ["list_goals"] }, { suggestionBindings: "yes" }]) {
      expect(() => new ScopedConversationHost({ ...opts,
        reasoning: { ...opts.reasoning!, ...patch } as ScopedReasoningOptions,
      })).toThrow(RangeError);
    }
    for (const suggestionBindings of [undefined, false]) {
      const off = await f.ask(comparison(), { reasoning: { suggestionBindings }, display: showAll });
      expect(off.offered).toBe(false);
      expect(group((await f.ask(follow)).turns)).not.toHaveProperty("suggestionGoalRefs");
      await f.ask(comparison(), { display: showAll });
      const legacy = await f.ask(follow, { reasoning: { suggestionBindings } });
      expect(legacy.result.status).toBe("delivered");
      expect(group(legacy.turns)).not.toHaveProperty("suggestionGoalRefs");
    }
    for (const propose of [comparison([0], [0]), comparison([0, 1], []), direct]) {
      expect((await f.ask(propose)).offered).toBe(false);
    }
    await f.ask(comparison(), { display: showAll });
    const clarification = await f.ask(() => ({ kind: "clarify" }));
    expect(clarification.result.status).toBe("delivered");
    expect((await f.ask(direct)).turns[0].hasSelectedGoals).toBe(false);
  });

  it("does not accept a delayed presentation report after a synchronous ACK", async () => {
    const f = fixture();
    const sent = await f.ask(comparison(), { transport: { sendWithSuggestions(_b, r, _signal, _p, confirm) {
      queueMicrotask(() => confirm(r.synthesis!.suggestions));
      return true;
    } } });
    expect(sent.result.status).toBe("delivered");
    expect(group((await f.ask(follow)).turns)).not.toHaveProperty("suggestionGoalRefs");
  });

  it("does not fall back on refused, failed, unknown or timed-out delivery", async () => {
    const f = fixture();
    for (const mode of ["false", "throw", "unknown", "timeout"] as const) {
      await f.ask(comparison(), { display: showAll });
      let finish!: (ok: boolean) => void;
      const ack = new Promise<boolean>(resolve => { finish = resolve; });
      let reported = false;
      const attempt = await f.ask(comparison([1, 0], [0, 1]), {
        options: { timeoutMs: mode === "timeout" ? 300 : 5000 },
        transport: { sendWithSuggestions(_b, r, _s, _p, confirm) {
          confirm(r.synthesis!.suggestions);
          reported = true;
          if (mode === "throw") throw Error("unknown delivery");
          if (mode === "timeout") return ack;
          if (mode === "unknown") return undefined as unknown as boolean;
          return false;
        } },
      });
      expect(reported).toBe(true);
      expect(attempt.result.status).toBe("uncertain");
      finish(true);
      await ack;
      f.restart();
      const next = await f.ask(follow);
      expect(next.turns[0]).toMatchObject({ hasSelectedGoals: false, hasSelection: false });
      expect(next.turns[1].observations![0]).toMatchObject({ outcome: "not_found" });
    }
  });

  it.each(["comparison", "direct", "expired direct", "unconfirmed"])("drops late bindings after a newer %s", async mode => {
    const f = fixture();
    const other = f.open(30_000);
    onTestFinished(() => other.close());
    let newer;
    const delayed = await f.ask(comparison(), { transport: { async sendWithSuggestions(_b, r, _s, _p, confirm) {
      const receipt = confirm(r.synthesis!.suggestions);
      newer = await f.ask(mode.endsWith("direct") ? direct : comparison([0, 1], [0, 1]), {
        options: { journal: other }, display: showAll,
        transport: mode === "unconfirmed" ? { send: () => false } : undefined,
      });
      if (mode === "expired direct" || mode === "unconfirmed") f.state.now += 30_001;
      return receipt;
    } } });
    expect(delayed.result.status).toBe("delivered");
    expect(newer).toBeDefined();
    f.restart();
    const next = await f.ask(follow);
    if (mode === "comparison") expect(displayed(next.turns)).toEqual(["Card A", "Card B"]);
    else if (mode === "unconfirmed") expect(next.turns[0].hasSelectedGoals).toBe(false);
    else {
      expect(group(next.turns).items.map(i => i.title)).toEqual(["Card A", "Card B"]);
      expect(group(next.turns)).not.toHaveProperty("suggestionGoalRefs");
    }
  });

  it("ignores duplicate claims and isolates actors, rooms and revoked membership", async () => {
    const f = fixture();
    await f.ask(comparison(), { key: "seed", display: showAll });
    expect((await f.ask(comparison(), { key: "seed" })).result.status).toBe("duplicate");
    for (const binding of [{ ...actor, actorId: "someone" }, { ...actor, conversationId: "elsewhere" }]) {
      const absent = await f.ask(follow, { binding });
      expect(absent.turns[0].hasSelectedGoals).toBe(false);
      expect(absent.turns[1].observations![0]).toMatchObject({ outcome: "not_found" });
    }
    f.state.authorized = false;
    f.readScope.mockClear();
    expect((await f.ask(follow)).result.status).toBe("denied");
    expect(f.readScope).not.toHaveBeenCalled();
    f.state.authorized = true;
    expect(displayed((await f.ask(follow)).turns)).toEqual(["Card B", "Card A"]);
    await f.ask(comparison(), { display: showAll });
    f.state.goals = [a, { ...b, id: "other-id" }];
    const missing = await f.ask(follow);
    expect(missing.turns[1].observations![0]).toMatchObject({ outcome: "not_found" });
    expect(missing.turns[1].observations![0]).not.toHaveProperty("suggestionGoalRefs");
  });

  it("preserves the original expiry through restart and rejects a receipt after source expiry", async () => {
    const f = fixture();
    f.restart(30_000);
    await f.ask(comparison(), { display: showAll });
    f.state.now += 29_999;
    f.restart();
    expect((await f.ask(direct)).turns[0].hasSelectedGoals).toBe(true);
    f.state.now++;
    expect((await f.ask(direct)).turns[0].hasSelectedGoals).toBe(false);
    f.state.now -= 1;
    f.restart(30_000);
    expect((await f.ask(direct)).turns[0].hasSelectedGoals).toBe(false);
    await f.ask(comparison(), { display: showAll });
    f.restart();
    const late = await f.ask(comparison([0, 1], [0, 1], true), { transport: {
      sendWithSuggestions(_b, r, _s, _p, confirm) {
        const receipt = confirm(r.synthesis!.suggestions);
        f.state.now += 30_001;
        return receipt;
      },
    } });
    expect(late.result.status).toBe("delivered");
    expect((await f.ask(direct)).turns[0].hasSelectedGoals).toBe(false);
  });

  it.each(["membership", "scope", "expiry", "change"])("stops before send on %s drift", async mode => {
    const f = fixture();
    await f.ask(comparison(), { display: showAll });
    const denied = await f.ask(follow, { transport: { ready() {
      if (mode === "membership") f.state.authorized = false;
      if (mode === "scope") f.state.visible = false;
      if (mode === "expiry") f.state.now += 180_000;
      if (mode === "change") f.state.goals = [a, { ...b, phase: "waiting_input", blocker: "input" }];
      return true;
    } } });
    expect(denied.result.status).toBe(mode === "scope" || mode === "membership" ? "denied" : "stale");
    expect(denied.reply).toBeUndefined();
  });
});

describe("binding-aware selected_goals disclosure", () => {
  it("keeps evidence-only proofs identical with or without a stored presentation", async () => {
    const captures: ScopedDisclosure[] = [];
    for (const display of [undefined, showAll]) {
      const f = fixture();
      await f.ask(comparison(), { display });
      f.restart();
      const read = await f.ask(follow, { reasoning: { suggestionBindings: false }, transport: {
        send(b, r, _signal, proof) {
          if (proof.kind !== "snapshot_synthesis" || !r.synthesis) return false;
          captures.push(proof);
          const { nowMs, retained } = f.journal.readLiveSelectionState(b);
          return matchesScopedDisclosure(proof, b, true, f.readScope(), undefined, undefined, undefined,
            { synthesis: r.synthesis, selectionCheck: { nowMs, currentSelection: retained } });
        },
      } });
      expect(read.result.status).toBe("delivered");
      expect(group(read.turns)).not.toHaveProperty("suggestionGoalRefs");
      expect(read.reply?.synthesis?.selectedGoalsDependency).not.toHaveProperty("suggestionHash");
    }
    expect(captures[0]).toEqual(captures[1]);
  });

  it("rejects legacy state and stripped dependencies for an actually consumed mapping", async () => {
    const f = fixture();
    await f.ask(comparison(), { display: showAll });
    const outcomes: boolean[] = [];
    const read = await f.ask(follow, { transport: { send(b, r, _signal, proof) {
      if (proof.kind !== "snapshot_synthesis" || !proof.selectedGoalsSource?.suggestionHash || !r.synthesis) return false;
      const { nowMs, retained } = f.journal.readLiveSelectionState(b);
      if (!retained) return false;
      const selectionCheck = { nowMs, currentSelection: retained };
      outcomes.push(
        matchesScopedDisclosure(proof, b, true, f.readScope(), undefined, undefined, undefined,
          { synthesis: r.synthesis, selectionCheck }),
        matchesScopedDisclosure({ ...proof, selectedGoalsSource: retained }, b, true, f.readScope(),
          undefined, undefined, undefined, {
            synthesis: { ...r.synthesis, selectedGoalsDependency: retained }, selectionCheck,
          }),
      );
      return f.check(b, r, proof);
    } } });
    expect(read.result.status).toBe("delivered");
    expect(outcomes).toEqual([false, false]);
  });

  it("requires the current preference and selection checks together, including at provider handoff", async () => {
    const f = fixture();
    const preference = { preferences: ["pref:compact"], revision: "rev-1", expiresAt: 150_000 };
    let allowed = true;
    const options: Partial<ScopedConversationOptions> = {
      preferences: {
        enabled: true, allowedPreferences: preference.preferences, authorizePreferences: () => allowed,
        readPreferences: () => ({ status: "authorized", ...preference }),
        authorizeProviderHandoff: h => {
          if (h.selectedGoalsSource) {
            const live = f.journal.readLiveSelectionState(h.binding, h.selectedGoalsSource).retained;
            if (live?.groupHash !== h.selectedGoalsSource.groupHash ||
                live.suggestionHash !== h.selectedGoalsSource.suggestionHash) return "stale";
          }
          return allowed ? "allow" : "denied";
        },
      },
    };
    await f.ask(comparison(), { display: showAll });
    const checked: boolean[] = [];
    const result = await f.ask(follow, { options, transport: { send(b, r, _s, proof) {
      const pc = { authorized: true, currentPreferences: preference,
        expectedPreference: r.preferenceDependency!, nowMs: f.state.now };
      checked.push(f.check(b, r, proof), f.check(b, r, proof, { ...pc, authorized: false }),
        f.check(b, r, proof, { ...pc, currentPreferences: { ...preference, revision: "rev-2" } }));
      return f.check(b, r, proof, pc);
    } } });
    expect(result.result.status).toBe("delivered");
    expect(checked).toEqual([false, false, false]);
    expect(displayed(result.turns)).toEqual(["Card B", "Card A"]);
    await f.ask(comparison(), { display: showAll });
    const revoked = await f.ask(follow, { options, transport: { ready() { allowed = false; return true; } } });
    expect(revoked.result.status).toBe("denied");
    expect(revoked.reply).toBeUndefined();
  });

  it("rejects a different presentation with identical scope, sequence, evidence, facts and expiry", async () => {
    const f = fixture(), other = fixture(), unreported = fixture();
    await f.ask(comparison(), { display: showAll });
    await other.ask(comparison(), { display: (s, confirm) => confirm([...s].reverse()) });
    await unreported.ask(comparison());
    const source = f.journal.readLiveSelectionState(actor).retained!;
    const reverse = other.journal.readLiveSelectionState(actor).retained!;
    expect(source.sequence).toBe(reverse.sequence);
    expect(source.expiresAt).toBe(reverse.expiresAt);
    expect(source).toEqual(reverse);
    expect(source).not.toHaveProperty("suggestionHash");
    const results: boolean[] = [];
    const egress = await f.ask(follow, { transport: { async send(binding, reply, _signal, proof) {
      results.push(f.check(binding, reply, proof), other.check(binding, reply, proof),
        unreported.check(binding, reply, proof));
      await f.ask(comparison(), { display: (s, confirm) => confirm([...s].reverse()) });
      return f.check(binding, reply, proof);
    } } });
    expect(results).toEqual([true, false, false]);
    expect(egress.result.status).toBe("uncertain");
    expect(displayed((await f.ask(follow)).turns)).toEqual(["Card A", "Card B"]);
  });

  it("uses current evidence refs for another authorized read, under the existing budget", async () => {
    const f = fixture();
    const choose: Provider = t => {
      const [obs, status] = t.observations!;
      if (!obs) return { kind: "read", capability: "selected_goals" };
      if (obs.capability !== "selected_goals" || obs.outcome !== "found") return { kind: "clarify" };
      const goalRef = obs.suggestionGoalRefs?.[0];
      if (!goalRef) return { kind: "clarify" };
      if (!status) return { kind: "read", capability: "goal_status", target: { ref: goalRef } };
      return { kind: "synthesize", evidence: [{ goalRef, observationRefs: [obs.ref, status.ref] }] };
    };
    await f.ask(comparison(), { display: showAll });
    expect((await f.ask(choose)).result.status).toBe("model_error"); // no goal_status permission
    const capabilities = ["list_goals", "selected_goals", "goal_status"] as const;
    await f.ask(comparison(), { display: showAll });
    const limited = await f.ask(choose, { reasoning: { capabilities, maxReads: 1 } });
    expect(limited.result.status).toBe("budget");
    expect(limited.turns[1].reasoningBudget).toMatchObject({ remainingReads: 0, canRead: false });
    await f.ask(comparison(), { display: showAll });
    const selected = await f.ask(choose, { reasoning: { capabilities } });
    expect(selected.result.status).toBe("delivered");
    expect(selected.reply?.synthesis?.evidence.map(e => e.title)).toEqual(["Card B"]);
    expect((await f.ask(direct)).turns[0]).toMatchObject({ hasSelection: true, hasSelectedGoals: false });
    await f.ask(comparison(), { display: (s, confirm) => confirm([null, s[1]]) });
    expect((await f.ask(choose)).reply?.code).toBe("clarify");
    expect((await f.ask(direct)).turns[0]).toMatchObject({ hasSelection: false, hasSelectedGoals: false });
  });
});
