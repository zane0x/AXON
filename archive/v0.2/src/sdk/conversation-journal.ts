import { createRequire } from "node:module";
import type Database from "better-sqlite3";
import { conversationDigest, conversationScopeKey } from "./conversation-reference.js";
import { conversationMaxGoals, type ConversationBinding, type ConversationJournal } from "./conversation.js";
import type {
  ScopedConversationClaim,
  ScopedConversationTopicSnapshot,
  ScopedSelectedGoalsLiveState,
  ScopedSelectedGoalsSourceProof,
  ScopedTopicLiveState,
} from "./scoped-conversation.js";
import { selectedGoalsGroupHash, selectedSuggestionHash, validSuggestionSlots } from "./scoped-reasoning.js";

const token = (value: string) => typeof value === "string" && /^[a-f0-9]{64}(?![\s\S])/.test(value);
const bindingId = (value: unknown): value is string =>
  typeof value === "string" && value.length > 0 && value.length <= 160 && !/[\p{C}\s]/u.test(value);
const opaqueTopicId = (value: unknown): value is string =>
  typeof value === "string" && /^[A-Za-z0-9][A-Za-z0-9_.:/-]{0,63}$/.test(value);
const TOPIC_MAX_TTL_MS = 86_400_000;
const number = (n: number, min: number, max: number) => {
  if (!Number.isSafeInteger(n) || n < min || n > max) throw new RangeError("Invalid conversation journal limit");
  return n;
};

type JournalOptions = { ttlMs?: number; capacity?: number; perScope?: number; now?: () => number };

/** Internal storage shared by the standalone SDK and the Router's existing connection. */
export class ConversationJournalStore implements ConversationJournal {
  private readonly ownsConnection: boolean;
  private readonly db: Database.Database;
  private readonly ttl: number;
  private readonly capacity: number;
  private readonly perScope: number;
  private readonly now: () => number;

  constructor(file: string | Database.Database, options: JournalOptions = {}) {
    this.ttl = number(options.ttlMs ?? 86_400_000, 30_000, 604_800_000);
    this.capacity = number(options.capacity ?? 5000, 1, 100_000);
    this.perScope = number(options.perScope ?? Math.min(this.capacity, 100), 1, this.capacity);
    this.now = options.now ?? (() => Date.now());
    this.ownsConnection = typeof file === "string";
    if (typeof file === "string") {
      const Sqlite = createRequire(import.meta.url)("better-sqlite3") as typeof Database;
      this.db = new Sqlite(file, { timeout: 0 });
    } else this.db = file;
    try {
      if (this.ownsConnection) this.db.pragma("journal_mode = WAL");
      this.db.exec(`
        CREATE TABLE IF NOT EXISTS conversation_clock (
          singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
          highwater_ms INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS conversation_claims (
          sequence INTEGER PRIMARY KEY AUTOINCREMENT, scope TEXT NOT NULL,
          message_key TEXT NOT NULL UNIQUE, fingerprint TEXT NOT NULL, expires_at INTEGER NOT NULL,
          claimed_at INTEGER NOT NULL DEFAULT 0, claim_turn INTEGER NOT NULL DEFAULT 0,
          resolved INTEGER NOT NULL DEFAULT 0, selection_fenced INTEGER NOT NULL DEFAULT 0
        );
        CREATE INDEX IF NOT EXISTS conversation_claim_expiry ON conversation_claims(expires_at);
        CREATE INDEX IF NOT EXISTS conversation_claim_scope ON conversation_claims(scope);
        CREATE INDEX IF NOT EXISTS conversation_claim_scope_sequence ON conversation_claims(scope, sequence);
        CREATE TABLE IF NOT EXISTS conversation_replies (
          reply_key TEXT PRIMARY KEY, scope TEXT NOT NULL, sequence INTEGER NOT NULL,
          expires_at INTEGER NOT NULL, ids TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS conversation_reply_expiry ON conversation_replies(expires_at);
        CREATE INDEX IF NOT EXISTS conversation_reply_scope_sequence ON conversation_replies(scope, sequence);
        CREATE TABLE IF NOT EXISTS conversation_topic_state (
          scope TEXT PRIMARY KEY,
          claim_count INTEGER NOT NULL DEFAULT 0,
          sequence INTEGER NOT NULL DEFAULT 0,
          topic_turn INTEGER NOT NULL DEFAULT 0,
          policy_generation INTEGER NOT NULL DEFAULT 0,
          topic TEXT,
          expires_at INTEGER
        );
        CREATE INDEX IF NOT EXISTS conversation_topic_expiry ON conversation_topic_state(expires_at);
        CREATE TABLE IF NOT EXISTS conversation_selection_fence (
          scope TEXT PRIMARY KEY,
          superseded_before_sequence INTEGER NOT NULL DEFAULT 0,
          superseded_expires_at INTEGER NOT NULL DEFAULT 0,
          unresolved_sequence INTEGER NOT NULL DEFAULT 0,
          unresolved_expires_at INTEGER NOT NULL DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS conversation_selected_groups (
          scope TEXT NOT NULL,
          sequence INTEGER NOT NULL,
          expires_at INTEGER NOT NULL,
          ids TEXT NOT NULL,
          PRIMARY KEY (scope, sequence)
        );
        CREATE INDEX IF NOT EXISTS conversation_selected_groups_expiry
          ON conversation_selected_groups(expires_at);
      `);
      // Migrate pre-existing journal DBs created before claimed_at / claim_turn existed.
      const cols = this.db.prepare("PRAGMA table_info(conversation_claims)").all() as Array<{ name: string }>;
      const names = new Set(cols.map((c) => c.name));
      if (!names.has("claimed_at")) {
        this.db.exec("ALTER TABLE conversation_claims ADD COLUMN claimed_at INTEGER NOT NULL DEFAULT 0");
      }
      if (!names.has("claim_turn")) {
        this.db.exec("ALTER TABLE conversation_claims ADD COLUMN claim_turn INTEGER NOT NULL DEFAULT 0");
      }
      if (!names.has("resolved")) {
        this.db.exec("ALTER TABLE conversation_claims ADD COLUMN resolved INTEGER NOT NULL DEFAULT 0");
        this.db.exec(`
          UPDATE conversation_claims
          SET resolved = 1
          WHERE EXISTS (
            SELECT 1 FROM conversation_replies r
            WHERE r.scope = conversation_claims.scope AND r.sequence = conversation_claims.sequence
          )
        `);
      }
      if (!names.has("selection_fenced")) {
        this.db.exec("ALTER TABLE conversation_claims ADD COLUMN selection_fenced INTEGER NOT NULL DEFAULT 0");
      }
      if (!names.has("suggestion_slots")) {
        this.db.exec("ALTER TABLE conversation_claims ADD COLUMN suggestion_slots TEXT");
      }
      const topicCols = this.db.prepare("PRAGMA table_info(conversation_topic_state)").all() as Array<{ name: string }>;
      const topicNames = new Set(topicCols.map((c) => c.name));
      if (!topicNames.has("claim_count")) {
        this.db.exec("ALTER TABLE conversation_topic_state ADD COLUMN claim_count INTEGER NOT NULL DEFAULT 0");
      }
      if (!topicNames.has("topic_turn")) {
        this.db.exec("ALTER TABLE conversation_topic_state ADD COLUMN topic_turn INTEGER NOT NULL DEFAULT 0");
      }
      // Install additive supersession/scrub triggers AFTER migrations so older DBs without
      // `conversation_claims.resolved` migrate cleanly first. These run inside SQLite even
      // when an older released binary (alpha.45-alpha.53) writes replies or purges claims.
      this.db.exec(`
        -- '[]' reserves one pending presentation receipt. A newer claim, even from an
        -- older binary or with a shorter TTL, permanently cancels that reservation.
        CREATE TRIGGER IF NOT EXISTS conversation_supersede_presentation AFTER INSERT ON conversation_claims
        BEGIN
          UPDATE conversation_claims SET suggestion_slots = NULL
          WHERE scope = NEW.scope AND sequence < NEW.sequence AND suggestion_slots = '[]';
        END;
        CREATE TRIGGER IF NOT EXISTS conversation_drop_presentation AFTER DELETE ON conversation_selected_groups
        BEGIN
          UPDATE conversation_claims SET suggestion_slots = NULL
          WHERE scope = OLD.scope AND sequence = OLD.sequence;
        END;
        CREATE TRIGGER IF NOT EXISTS conversation_selected_groups_supersede_on_reply
        AFTER INSERT ON conversation_replies
        BEGIN
          DELETE FROM conversation_selected_groups
          WHERE scope = NEW.scope AND sequence < NEW.sequence;
          INSERT OR IGNORE INTO conversation_selection_fence(
            scope, superseded_before_sequence, superseded_expires_at, unresolved_sequence, unresolved_expires_at
          )
          SELECT NEW.scope, 0, 0, 0, 0
          WHERE EXISTS (
            SELECT 1 FROM conversation_claims c
            WHERE c.scope = NEW.scope
              AND c.sequence < NEW.sequence
              AND c.resolved = 0
              AND c.selection_fenced = 1
              AND c.expires_at > NEW.expires_at
          );
          UPDATE conversation_selection_fence
          SET superseded_before_sequence = CASE
                WHEN superseded_expires_at > NEW.expires_at THEN max(superseded_before_sequence, NEW.sequence)
                ELSE NEW.sequence
              END,
              superseded_expires_at = CASE
                WHEN superseded_expires_at > NEW.expires_at THEN max(
                  superseded_expires_at,
                  (SELECT max(c.expires_at) FROM conversation_claims c
                   WHERE c.scope = NEW.scope
                     AND c.sequence < NEW.sequence
                     AND c.resolved = 0
                     AND c.selection_fenced = 1
                     AND c.expires_at > NEW.expires_at)
                )
                ELSE (SELECT max(c.expires_at) FROM conversation_claims c
                      WHERE c.scope = NEW.scope
                        AND c.sequence < NEW.sequence
                        AND c.resolved = 0
                        AND c.selection_fenced = 1
                        AND c.expires_at > NEW.expires_at)
              END
          WHERE scope = NEW.scope
            AND EXISTS (
              SELECT 1 FROM conversation_claims c
              WHERE c.scope = NEW.scope
                AND c.sequence < NEW.sequence
                AND c.resolved = 0
                AND c.selection_fenced = 1
                AND c.expires_at > NEW.expires_at
            );
        END;
        CREATE TRIGGER IF NOT EXISTS conversation_selected_groups_fence_on_unresolved_delete
        AFTER DELETE ON conversation_claims
        WHEN OLD.resolved = 0
          AND NOT EXISTS (
            SELECT 1 FROM conversation_replies r
            WHERE r.scope = OLD.scope AND r.sequence = OLD.sequence
          )
        BEGIN
          UPDATE conversation_selected_groups
          SET ids = '[]'
          WHERE scope = OLD.scope AND sequence < OLD.sequence;
          INSERT OR IGNORE INTO conversation_selection_fence(
            scope, superseded_before_sequence, superseded_expires_at, unresolved_sequence, unresolved_expires_at
          )
          SELECT OLD.scope, 0, 0, 0, 0
          WHERE EXISTS (
            SELECT 1 FROM conversation_claims c
            WHERE c.scope = OLD.scope
              AND c.sequence < OLD.sequence
              AND c.resolved = 0
              AND c.selection_fenced = 1
              AND c.expires_at > OLD.expires_at
          );
          UPDATE conversation_selection_fence
          SET unresolved_sequence = CASE
                WHEN unresolved_expires_at > OLD.expires_at THEN max(unresolved_sequence, OLD.sequence)
                ELSE OLD.sequence
              END,
              unresolved_expires_at = CASE
                WHEN unresolved_expires_at > OLD.expires_at THEN max(
                  unresolved_expires_at,
                  (SELECT max(c.expires_at) FROM conversation_claims c
                   WHERE c.scope = OLD.scope
                     AND c.sequence < OLD.sequence
                     AND c.resolved = 0
                     AND c.selection_fenced = 1
                     AND c.expires_at > OLD.expires_at)
                )
                ELSE (SELECT max(c.expires_at) FROM conversation_claims c
                      WHERE c.scope = OLD.scope
                        AND c.sequence < OLD.sequence
                        AND c.resolved = 0
                        AND c.selection_fenced = 1
                        AND c.expires_at > OLD.expires_at)
              END
          WHERE scope = OLD.scope
            AND EXISTS (
              SELECT 1 FROM conversation_claims c
              WHERE c.scope = OLD.scope
                AND c.sequence < OLD.sequence
                AND c.resolved = 0
                AND c.selection_fenced = 1
                AND c.expires_at > OLD.expires_at
            );
        END;
      `);
    } catch (error) { this.close(); throw error; }
  }

  /** Monotonic persisted clock high-water: wall-clock rollbacks never make claims or topics younger. */
  private observedNow(persist: boolean): number {
    const raw = this.now();
    if (!Number.isFinite(raw)) throw new Error("Invalid clock reading");
    const wall = Math.trunc(raw);
    if (persist) {
      this.db
        .prepare(
          `INSERT INTO conversation_clock(singleton, highwater_ms) VALUES(1, ?)
           ON CONFLICT(singleton) DO UPDATE SET highwater_ms = max(highwater_ms, excluded.highwater_ms)`,
        )
        .run(wall);
    }
    const row = this.db
      .prepare("SELECT highwater_ms FROM conversation_clock WHERE singleton = 1")
      .get() as { highwater_ms: number } | undefined;
    return Math.max(wall, row?.highwater_ms ?? wall);
  }

  /** Purge expired claims/replies, scrub expired topic values immediately, persist bounded
   * opt-in selection fences before dropping shorter-TTL unresolved claims that precede still-live
   * older selections or live pending claims, and collect obsolete fence/topic rows once no longer needed. */
  private purgeExpired(now: number): void {
    const expiringUnresolved = this.db
      .prepare(
        `SELECT c.scope AS scope,
                max(c.sequence) AS unresolved_seq,
                max(max(
                  COALESCE((
                    SELECT max(r.expires_at)
                    FROM conversation_replies r
                    WHERE r.scope = c.scope
                      AND r.sequence < c.sequence
                      AND r.expires_at > @now
                      AND r.ids != '[]'
                      AND r.sequence >= COALESCE(
                        (SELECT f.superseded_before_sequence
                         FROM conversation_selection_fence f
                         WHERE f.scope = c.scope AND f.superseded_expires_at > @now),
                        0
                      )
                  ), 0),
                  COALESCE((
                    SELECT max(g.expires_at)
                    FROM conversation_selected_groups g
                    WHERE g.scope = c.scope
                      AND g.sequence < c.sequence
                      AND g.expires_at > @now
                      AND g.ids != '[]'
                      AND g.sequence >= COALESCE(
                        (SELECT f.superseded_before_sequence
                         FROM conversation_selection_fence f
                         WHERE f.scope = c.scope AND f.superseded_expires_at > @now),
                        0
                      )
                  ), 0)
                ), COALESCE((
                  SELECT max(o.expires_at)
                  FROM conversation_claims o
                  WHERE o.scope = c.scope
                    AND o.sequence < c.sequence
                    AND o.expires_at > @now
                    AND o.resolved = 0
                    AND o.sequence >= COALESCE(
                      (SELECT f.superseded_before_sequence
                       FROM conversation_selection_fence f
                       WHERE f.scope = c.scope AND f.superseded_expires_at > @now),
                      0
                    )
                ), 0)) AS max_older_exp
         FROM conversation_claims c
         WHERE c.expires_at <= @now AND c.resolved = 0
           AND (
             c.selection_fenced = 1
             OR EXISTS (
               SELECT 1 FROM conversation_claims fc
               WHERE fc.scope = c.scope
                 AND fc.expires_at > @now
                 AND fc.selection_fenced = 1
             )
           )
         GROUP BY c.scope
         HAVING max_older_exp > @now`,
      )
      .all({ now }) as Array<{ scope: string; unresolved_seq: number; max_older_exp: number }>;
    const upsertUnresolvedFence = this.db.prepare(
      `INSERT INTO conversation_selection_fence(
         scope, superseded_before_sequence, superseded_expires_at, unresolved_sequence, unresolved_expires_at
       ) VALUES(@scope, 0, 0, @seq, @exp)
       ON CONFLICT(scope) DO UPDATE SET
         unresolved_sequence = CASE WHEN unresolved_expires_at > @now THEN max(unresolved_sequence, excluded.unresolved_sequence) ELSE excluded.unresolved_sequence END,
         unresolved_expires_at = CASE WHEN unresolved_expires_at > @now THEN max(unresolved_expires_at, excluded.unresolved_expires_at) ELSE excluded.unresolved_expires_at END`,
    );
    for (const row of expiringUnresolved) {
      // Never silently drop a required fence when reopened with a smaller capacity:
      // every fence row is bounded by existing live claims/replies and GC'd once expired.
      upsertUnresolvedFence.run({
        scope: row.scope,
        seq: row.unresolved_seq,
        exp: row.max_older_exp,
        now,
      });
    }
    this.db.prepare("DELETE FROM conversation_claims WHERE expires_at <= ?").run(now);
    this.db.prepare("DELETE FROM conversation_replies WHERE expires_at <= ?").run(now);
    this.db.prepare("DELETE FROM conversation_selected_groups WHERE expires_at <= ?").run(now);
    this.db
      .prepare(
        `UPDATE conversation_selection_fence
         SET superseded_before_sequence = 0, superseded_expires_at = 0
         WHERE superseded_expires_at <= ?`,
      )
      .run(now);
    this.db
      .prepare(
        `UPDATE conversation_selection_fence
         SET unresolved_sequence = 0, unresolved_expires_at = 0
         WHERE unresolved_expires_at <= ?`,
      )
      .run(now);
    this.db
      .prepare(
        `DELETE FROM conversation_selection_fence
         WHERE superseded_expires_at <= ? AND unresolved_expires_at <= ?`,
      )
      .run(now, now);
    this.db
      .prepare(
        "UPDATE conversation_topic_state SET topic = NULL, expires_at = NULL WHERE topic IS NOT NULL AND (expires_at IS NULL OR expires_at <= ?)",
      )
      .run(now);
    this.db
      .prepare(
        `DELETE FROM conversation_topic_state
         WHERE topic IS NULL
           AND NOT EXISTS (
             SELECT 1 FROM conversation_claims c
             WHERE c.scope = conversation_topic_state.scope AND c.expires_at > ?
           )`,
      )
      .run(now);
  }

  private claimInternal(
    scope: string,
    key: string,
    fingerprint: string,
    now: number,
  ): ReturnType<ConversationJournal["claim"]> {
    if (![scope, key, fingerprint].every(token)) throw new Error("Invalid conversation journal identity");
    this.purgeExpired(now);
    const existing = this.db.prepare("SELECT fingerprint FROM conversation_claims WHERE message_key = ?").get(key) as
      { fingerprint: string } | undefined;
    if (existing) return { status: existing.fingerprint === fingerprint ? "duplicate" : "conflict" };
    const total = this.db.prepare("SELECT count(*) as n FROM conversation_claims").get() as { n: number };
    const scoped = this.db.prepare("SELECT count(*) as n FROM conversation_claims WHERE scope = ?").get(scope) as { n: number };
    if (total.n >= this.capacity || scoped.n >= this.perScope) return { status: "budget" };
    const row = this.db
      .prepare(
        "INSERT INTO conversation_claims(scope,message_key,fingerprint,expires_at,claimed_at,claim_turn,resolved) VALUES(?,?,?,?,?,0,0)",
      )
      .run(scope, key, fingerprint, now + this.ttl, now);
    return { status: "claimed", sequence: number(Number(row.lastInsertRowid), 1, Number.MAX_SAFE_INTEGER) };
  }

  claim(scope: string, key: string, fingerprint: string): ReturnType<ConversationJournal["claim"]> {
    if (![scope, key, fingerprint].every(token)) throw new Error("Invalid conversation journal identity");
    const claim = this.db.transaction((): ReturnType<ConversationJournal["claim"]> => {
      const now = this.observedNow(true);
      return this.claimInternal(scope, key, fingerprint, now);
    });
    return claim.immediate();
  }

  selection(scope: string, replyId: string, before: number): readonly string[] {
    const row = this.db.prepare("SELECT ids FROM conversation_replies WHERE reply_key = ? AND scope = ? AND sequence < ? AND expires_at > ?")
      .get(replyId, scope, before, this.observedNow(false)) as { ids: string } | undefined;
    return row ? JSON.parse(row.ids) as string[] : [];
  }

  private suggestionSlots(scope: string, sequence: number, size: number) {
    const row = this.db.prepare(
      "SELECT suggestion_slots FROM conversation_claims WHERE scope = ? AND sequence = ? AND resolved = 1",
    ).get(scope, sequence) as { suggestion_slots: string | null } | undefined;
    if (row?.suggestion_slots == null || row.suggestion_slots === "[]") return undefined;
    const slots: unknown = JSON.parse(row.suggestion_slots);
    if (!validSuggestionSlots(slots, size)) throw new Error("Invalid suggestion binding");
    return Object.freeze(slots);
  }

  /** Claim and snapshot prior confirmed selection (and fenced opaque topic only when opted in)
   * under one SQLite write transaction and a single persisted monotonic timestamp.
   * The legacy quote-only path still uses claim() independently. */
  claimWithSelection(
    scope: string,
    key: string,
    fingerprint: string,
    options?: {
      readonly trackTopic?: boolean;
      readonly requireResolvedSelection?: boolean;
      readonly allowMultiGoalSelection?: boolean;
      readonly suggestionBindings?: boolean;
    },
  ): ScopedConversationClaim {
    const tx = this.db.transaction((): ScopedConversationClaim => {
      const now = this.observedNow(true);
      const claim = this.claimInternal(scope, key, fingerprint, now);
      if (claim.status !== "claimed") return claim;
      const allowMulti = options?.allowMultiGoalSelection === true;
      if (allowMulti && options?.suggestionBindings === true) {
        this.db.prepare("UPDATE conversation_claims SET suggestion_slots = '[]' WHERE scope = ? AND sequence = ?")
          .run(scope, claim.sequence);
      }
      const enforceFence = options?.requireResolvedSelection === true || allowMulti;
      if (enforceFence) {
        // Mark this opted-in claim AND any earlier live unresolved claims in this scope
        // as selection_fenced = 1, even when no confirmed reply exists yet. If an intervening
        // default claim later expires still unresolved (even after this opted-in claim expires),
        // purgeExpired persists the bounded fence for delayed ACKs of older pending claims;
        // if it resolves cleanly via resolveClaim/remember, no false lasting fence remains.
        this.db
          .prepare(
            `UPDATE conversation_claims
             SET selection_fenced = 1
             WHERE scope = ? AND sequence <= ? AND resolved = 0 AND expires_at > ?`,
          )
          .run(scope, claim.sequence, now);
      }
      const latest = this.latestSelectionEntry(scope, claim.sequence, now, enforceFence);
      let groupIds: readonly string[] | undefined;
      let groupExpiresAt: number | undefined;
      let groupFencedUnresolved = false;
      if (latest && latest.ids.length === 0) {
        const groupRow = this.db
          .prepare(
            "SELECT ids, expires_at FROM conversation_selected_groups WHERE scope = ? AND sequence = ? AND expires_at > ?",
          )
          .get(scope, latest.sequence, now) as { ids: string; expires_at: number } | undefined;
        if (groupRow && groupRow.expires_at <= latest.expiresAt) {
          if (groupRow.ids === "[]") {
            groupFencedUnresolved = true;
          } else {
            const parsed = JSON.parse(groupRow.ids) as unknown;
            if (
              Array.isArray(parsed) &&
              parsed.length >= 2 &&
              parsed.length <= conversationMaxGoals &&
              parsed.every(token) &&
              new Set(parsed).size === parsed.length
            ) {
              groupIds = parsed;
              groupExpiresAt = groupRow.expires_at;
            }
          }
        }
      }
      // Keep legacy `selection` strictly 0..1 so older binaries never fail on selection.length > 1.
      let selection: readonly string[] =
        latest && latest.ids.length === 1 ? Object.freeze([...latest.ids]) : Object.freeze([]);
      let selectedGoals: readonly string[] | undefined =
        allowMulti && groupIds !== undefined ? Object.freeze([...groupIds]) : undefined;
      let selectionClarificationRequired = false;
      if ((enforceFence || groupIds !== undefined) && latest) {
        // Cover mixed-mode adoption (default long-TTL A -> default short-TTL confirmed B/clarify -> opt-in C).
        const maxOlderReply = this.db
          .prepare(
            "SELECT max(expires_at) as max_exp FROM conversation_replies WHERE scope = ? AND sequence < ? AND expires_at > ? AND ids != '[]'",
          )
          .get(scope, latest.sequence, now) as { max_exp: number | null } | undefined;
        const maxOlderGroup = this.db
          .prepare(
            "SELECT max(expires_at) as max_exp FROM conversation_selected_groups WHERE scope = ? AND sequence < ? AND expires_at > ? AND ids != '[]'",
          )
          .get(scope, latest.sequence, now) as { max_exp: number | null } | undefined;
        const maxOlderPending = this.db
          .prepare(
            "SELECT max(expires_at) as max_exp FROM conversation_claims WHERE scope = ? AND sequence < ? AND expires_at > ? AND resolved = 0",
          )
          .get(scope, latest.sequence, now) as { max_exp: number | null } | undefined;
        const maxOlderExp = Math.max(
          maxOlderReply?.max_exp ?? 0,
          maxOlderGroup?.max_exp ?? 0,
          maxOlderPending?.max_exp ?? 0,
        );
        if (maxOlderExp > latest.expiresAt) {
          this.db
            .prepare(
              `INSERT INTO conversation_selection_fence(
                 scope, superseded_before_sequence, superseded_expires_at, unresolved_sequence, unresolved_expires_at
               ) VALUES(@scope, @seq, @exp, 0, 0)
               ON CONFLICT(scope) DO UPDATE SET
                 superseded_before_sequence = CASE WHEN superseded_expires_at > @now THEN max(superseded_before_sequence, excluded.superseded_before_sequence) ELSE excluded.superseded_before_sequence END,
                 superseded_expires_at = CASE WHEN superseded_expires_at > @now THEN max(superseded_expires_at, excluded.superseded_expires_at) ELSE excluded.superseded_expires_at END`,
            )
            .run({ scope, seq: latest.sequence, exp: maxOlderExp, now });
        }
      }
      if (enforceFence && allowMulti && groupFencedUnresolved) {
        selection = Object.freeze([]);
        selectedGoals = undefined;
        selectionClarificationRequired = true;
      }
      if (enforceFence && latest && (selection.length > 0 || selectedGoals !== undefined)) {
        const unresolved = this.db
          .prepare(
            `SELECT 1 FROM conversation_claims
             WHERE scope = ? AND sequence > ? AND sequence < ? AND resolved = 0 AND expires_at > ?
             LIMIT 1`,
          )
          .get(scope, latest.sequence, claim.sequence, now);
        if (unresolved) {
          selection = Object.freeze([]);
          selectedGoals = undefined;
          selectionClarificationRequired = true;
        } else {
          const fencedUnresolved = this.db
            .prepare(
              `SELECT 1 FROM conversation_selection_fence
               WHERE scope = ? AND unresolved_sequence > ? AND unresolved_sequence < ? AND unresolved_expires_at > ?
               LIMIT 1`,
            )
            .get(scope, latest.sequence, claim.sequence, now);
          if (fencedUnresolved) {
            selection = Object.freeze([]);
            selectedGoals = undefined;
            selectionClarificationRequired = true;
          }
        }
      }
      const clarificationField = selectionClarificationRequired ? { selectionClarificationRequired: true } : {};
      const slots = options?.suggestionBindings && selectedGoals && latest
        ? this.suggestionSlots(scope, latest.sequence, selectedGoals.length) : undefined;
      const selectionSourceField =
        allowMulti && latest && selectedGoals !== undefined && groupExpiresAt !== undefined && !selectionClarificationRequired
          ? {
              selectedGoals,
              ...(slots ? { suggestionSlots: slots } : {}),
              selectionSource: Object.freeze({
                sequence: latest.sequence,
                expiresAt: groupExpiresAt,
                groupHash: selectedGoalsGroupHash(scope, selectedGoals),
              }),
            }
          : {};
      if (options?.trackTopic !== true) {
        return Object.freeze({ ...claim, selection, ...clarificationField, ...selectionSourceField });
      }
      const topicRow = this.db
        .prepare(
          "SELECT claim_count, sequence, topic_turn, policy_generation, topic, expires_at FROM conversation_topic_state WHERE scope = ?",
        )
        .get(scope) as
        | {
            claim_count: number;
            sequence: number;
            topic_turn: number;
            policy_generation: number;
            topic: string | null;
            expires_at: number | null;
          }
        | undefined;
      if (!topicRow) {
        const totalTopics = this.db
          .prepare("SELECT count(*) as n FROM conversation_topic_state")
          .get() as { n: number };
        if (totalTopics.n < this.capacity) {
          this.db
            .prepare(
              `INSERT INTO conversation_topic_state(scope, claim_count, sequence, topic_turn, policy_generation, topic, expires_at)
               VALUES(?, 1, 0, 0, 0, NULL, NULL)`,
            )
            .run(scope);
          this.db
            .prepare("UPDATE conversation_claims SET claim_turn = 1 WHERE scope = ? AND sequence = ?")
            .run(scope, claim.sequence);
        }
        return Object.freeze({ ...claim, selection, ...clarificationField, ...selectionSourceField });
      }
      const nextTurn = topicRow.claim_count + 1;
      this.db
        .prepare("UPDATE conversation_topic_state SET claim_count = ? WHERE scope = ?")
        .run(nextTurn, scope);
      this.db
        .prepare("UPDATE conversation_claims SET claim_turn = ? WHERE scope = ? AND sequence = ?")
        .run(nextTurn, scope, claim.sequence);
      if (
        topicRow.sequence > 0 &&
        topicRow.sequence < claim.sequence &&
        topicRow.topic !== null &&
        topicRow.expires_at !== null &&
        topicRow.expires_at > now
      ) {
        const turnsElapsed = nextTurn - topicRow.topic_turn;
        const topic = Object.freeze({
          topic: topicRow.topic,
          sequence: topicRow.sequence,
          turnsElapsed,
          policyGeneration: topicRow.policy_generation,
          expiresAt: topicRow.expires_at,
        });
        return Object.freeze({ ...claim, selection, ...clarificationField, ...selectionSourceField, topic });
      }
      return Object.freeze({ ...claim, selection, ...clarificationField, ...selectionSourceField });
    });
    return tx.immediate();
  }

  /** Validate that a previously captured topic snapshot still matches the exact confirmed topic
   * state under the persisted monotonic clock. Durably persists the clock high-water and scrubs
   * any expired reference so a later wall-clock rollback cannot resurrect an observed expiry. */
  isTopicSnapshotLive(
    scope: string,
    captured: ScopedConversationTopicSnapshot,
    beforeSequence: number,
  ): boolean {
    if (
      !token(scope) ||
      !Number.isSafeInteger(beforeSequence) ||
      beforeSequence < 1 ||
      !captured ||
      typeof captured !== "object" ||
      !opaqueTopicId(captured.topic) ||
      !Number.isSafeInteger(captured.sequence) ||
      captured.sequence < 1 ||
      captured.sequence >= beforeSequence ||
      !Number.isSafeInteger(captured.policyGeneration) ||
      captured.policyGeneration < 1 ||
      !Number.isSafeInteger(captured.expiresAt) ||
      captured.expiresAt < 1
    ) {
      return false;
    }
    const tx = this.db.transaction((): boolean => {
      const now = this.observedNow(true);
      this.purgeExpired(now);
      if (captured.expiresAt <= now) return false;
      const row = this.db
        .prepare(
          "SELECT sequence, policy_generation, topic, expires_at FROM conversation_topic_state WHERE scope = ?",
        )
        .get(scope) as
        | {
            sequence: number;
            policy_generation: number;
            topic: string | null;
            expires_at: number | null;
          }
        | undefined;
      return (
        row !== undefined &&
        row.sequence === captured.sequence &&
        row.policy_generation === captured.policyGeneration &&
        row.topic === captured.topic &&
        row.expires_at === captured.expiresAt &&
        row.expires_at > now
      );
    });
    return tx.immediate();
  }

  /** Read the current exact live retained topic state and persisted monotonic clock for trusted
   * egress adapters passing `topicCheck` to `matchesScopedDisclosure`. */
  readLiveTopicState(binding: ConversationBinding): ScopedTopicLiveState {
    if (!binding || !bindingId(binding.actorId) || !bindingId(binding.conversationId)) {
      throw new Error("Invalid conversation binding");
    }
    const scope = conversationDigest(["axon.scoped-conversation.scope.v1", conversationScopeKey(binding)]);
    const tx = this.db.transaction((): ScopedTopicLiveState => {
      const now = this.observedNow(true);
      this.purgeExpired(now);
      const row = this.db
        .prepare(
          "SELECT sequence, policy_generation, topic, expires_at FROM conversation_topic_state WHERE scope = ?",
        )
        .get(scope) as
        | {
            sequence: number;
            policy_generation: number;
            topic: string | null;
            expires_at: number | null;
          }
        | undefined;
      const retained =
        row &&
        row.sequence > 0 &&
        row.topic !== null &&
        row.expires_at !== null &&
        row.expires_at > now
          ? Object.freeze({
              topic: row.topic,
              sequence: row.sequence,
              policyGeneration: row.policy_generation,
              expiresAt: row.expires_at,
            })
          : null;
      return Object.freeze({ nowMs: now, retained });
    });
    return tx.immediate();
  }

  /** Validate that a previously captured multi-goal selection source still matches the exact latest
   * live confirmed reply under the persisted monotonic clock, with no superseding reply or unresolved
   * fence. Durably persists the clock high-water and purges expired rows so wall-clock rollbacks
   * cannot resurrect an observed expiry. */
  isSelectionSnapshotLive(
    scope: string,
    captured: ScopedSelectedGoalsSourceProof,
    beforeSequence: number,
  ): boolean {
    if (
      !token(scope) ||
      !Number.isSafeInteger(beforeSequence) ||
      beforeSequence < 1 ||
      !captured ||
      typeof captured !== "object" ||
      !Number.isSafeInteger(captured.sequence) ||
      captured.sequence < 1 ||
      captured.sequence >= beforeSequence ||
      !Number.isSafeInteger(captured.expiresAt) ||
      captured.expiresAt < 1 ||
      !token(captured.groupHash)
    ) {
      return false;
    }
    const tx = this.db.transaction((): boolean => {
      const now = this.observedNow(true);
      this.purgeExpired(now);
      if (captured.expiresAt <= now) return false;
      const fence = this.db
        .prepare(
          "SELECT superseded_before_sequence, superseded_expires_at, unresolved_sequence, unresolved_expires_at FROM conversation_selection_fence WHERE scope = ?",
        )
        .get(scope) as
        | {
            superseded_before_sequence: number;
            superseded_expires_at: number;
            unresolved_sequence: number;
            unresolved_expires_at: number;
          }
        | undefined;
      if (
        fence &&
        ((fence.superseded_expires_at > now && fence.superseded_before_sequence > captured.sequence) ||
          (fence.unresolved_expires_at > now && fence.unresolved_sequence > captured.sequence))
      ) {
        return false;
      }
      const unresolved = this.db
        .prepare(
          `SELECT 1 FROM conversation_claims
           WHERE scope = ? AND sequence > ? AND sequence < ? AND resolved = 0 AND expires_at > ?
           LIMIT 1`,
        )
        .get(scope, captured.sequence, beforeSequence, now);
      if (unresolved) return false;
      const latest = this.db
        .prepare(
          "SELECT sequence, ids, expires_at FROM conversation_replies WHERE scope = ? AND expires_at > ? ORDER BY sequence DESC LIMIT 1",
        )
        .get(scope, now) as { sequence: number; ids: string; expires_at: number } | undefined;
      if (
        !latest ||
        latest.sequence !== captured.sequence ||
        latest.expires_at < captured.expiresAt ||
        latest.ids !== "[]"
      ) {
        return false;
      }
      const groupRow = this.db
        .prepare(
          "SELECT ids, expires_at FROM conversation_selected_groups WHERE scope = ? AND sequence = ? AND expires_at > ?",
        )
        .get(scope, captured.sequence, now) as { ids: string; expires_at: number } | undefined;
      if (!groupRow || groupRow.expires_at !== captured.expiresAt || groupRow.expires_at <= now) return false;
      const parsed = JSON.parse(groupRow.ids) as unknown;
      if (
        !Array.isArray(parsed) ||
        parsed.length < 2 ||
        parsed.length > conversationMaxGoals ||
        !parsed.every(token) ||
        new Set(parsed).size !== parsed.length
      ) {
        return false;
      }
      const groupHash = selectedGoalsGroupHash(scope, parsed);
      if (groupHash !== captured.groupHash) return false;
      if (captured.suggestionHash === undefined) return true;
      const slots = this.suggestionSlots(scope, captured.sequence, parsed.length);
      return slots !== undefined && selectedSuggestionHash(groupHash, slots) === captured.suggestionHash;
    });
    return tx.immediate();
  }

  /** Read the current exact live retained multi-goal selection state and persisted monotonic clock
   * for trusted egress adapters passing `synthesisCheck.selectionCheck` to `matchesScopedDisclosure`.
   * The proof requests the extra check only. Never copy a supplied digest into the live result. */
  readLiveSelectionState(binding: ConversationBinding, source?: ScopedSelectedGoalsSourceProof): ScopedSelectedGoalsLiveState {
    if (!binding || !bindingId(binding.actorId) || !bindingId(binding.conversationId)) {
      throw new Error("Invalid conversation binding");
    }
    const scope = conversationDigest(["axon.scoped-conversation.scope.v1", conversationScopeKey(binding)]);
    const tx = this.db.transaction((): ScopedSelectedGoalsLiveState => {
      const now = this.observedNow(true);
      this.purgeExpired(now);
      const fence = this.db
        .prepare(
          "SELECT superseded_before_sequence, superseded_expires_at, unresolved_sequence, unresolved_expires_at FROM conversation_selection_fence WHERE scope = ?",
        )
        .get(scope) as
        | {
            superseded_before_sequence: number;
            superseded_expires_at: number;
            unresolved_sequence: number;
            unresolved_expires_at: number;
          }
        | undefined;
      const minSeq = fence && fence.superseded_expires_at > now ? fence.superseded_before_sequence : 0;
      const row = this.db
        .prepare(
          "SELECT sequence, ids, expires_at FROM conversation_replies WHERE scope = ? AND sequence >= ? AND expires_at > ? ORDER BY sequence DESC LIMIT 1",
        )
        .get(scope, minSeq, now) as { sequence: number; ids: string; expires_at: number } | undefined;
      if (
        !row ||
        row.ids !== "[]" ||
        (fence && fence.unresolved_expires_at > now && fence.unresolved_sequence > row.sequence)
      ) {
        return Object.freeze({ nowMs: now, retained: null });
      }
      const groupRow = this.db
        .prepare(
          "SELECT ids, expires_at FROM conversation_selected_groups WHERE scope = ? AND sequence = ? AND expires_at > ?",
        )
        .get(scope, row.sequence, now) as { ids: string; expires_at: number } | undefined;
      if (!groupRow || groupRow.expires_at > row.expires_at || groupRow.expires_at <= now) {
        return Object.freeze({ nowMs: now, retained: null });
      }
      const parsed = JSON.parse(groupRow.ids) as unknown;
      if (
        !Array.isArray(parsed) ||
        parsed.length < 2 ||
        parsed.length > conversationMaxGoals ||
        !parsed.every(token) ||
        new Set(parsed).size !== parsed.length
      ) {
        return Object.freeze({ nowMs: now, retained: null });
      }
      const groupHash = selectedGoalsGroupHash(scope, parsed);
      const slots = source?.suggestionHash !== undefined
        ? this.suggestionSlots(scope, row.sequence, parsed.length) : undefined;
      return Object.freeze({
        nowMs: now,
        retained: Object.freeze({
          sequence: row.sequence,
          expiresAt: groupRow.expires_at,
          groupHash,
          ...(slots ? { suggestionHash: selectedSuggestionHash(groupHash, slots) } : {}),
        }),
      });
    });
    return tx.immediate();
  }

  /** Latest confirmed selection by claim order; separate caller namespaces prevent API cross-talk. */
  private latestSelectionEntry(
    scope: string,
    before: number,
    now: number,
    enforceFence: boolean,
  ): { sequence: number; ids: readonly string[]; expiresAt: number } | undefined {
    if (!token(scope) || !Number.isSafeInteger(before) || before < 1) throw new Error("Invalid conversation selection");
    const minSeq = enforceFence
      ? ((
          this.db
            .prepare(
              "SELECT superseded_before_sequence FROM conversation_selection_fence WHERE scope = ? AND superseded_expires_at > ?",
            )
            .get(scope, now) as { superseded_before_sequence: number } | undefined
        )?.superseded_before_sequence ?? 0)
      : 0;
    const row = this.db
      .prepare(
        "SELECT sequence, ids, expires_at FROM conversation_replies WHERE scope = ? AND sequence < ? AND sequence >= ? AND expires_at > ? ORDER BY sequence DESC LIMIT 1",
      )
      .get(scope, before, minSeq, now) as { sequence: number; ids: string; expires_at: number } | undefined;
    return row ? { sequence: row.sequence, ids: JSON.parse(row.ids) as string[], expiresAt: row.expires_at } : undefined;
  }

  remember(scope: string, sequence: number, ids: readonly string[]): void {
    if (
      !token(scope) ||
      !Number.isSafeInteger(sequence) ||
      sequence < 1 ||
      ids.length > conversationMaxGoals ||
      !ids.every(token) ||
      new Set(ids).size !== ids.length
    ) {
      throw new Error("Invalid conversation selection");
    }
    const tx = this.db.transaction(() => {
      const now = this.observedNow(true);
      this.purgeExpired(now);
      const claimRow = this.db
        .prepare("SELECT expires_at, selection_fenced FROM conversation_claims WHERE scope = ? AND sequence = ? AND expires_at > ?")
        .get(scope, sequence, now) as { expires_at: number; selection_fenced: number } | undefined;
      if (!claimRow) return;
      this.db.prepare(`
        INSERT OR IGNORE INTO conversation_replies(reply_key,scope,sequence,expires_at,ids)
          SELECT message_key,scope,sequence,expires_at,? FROM conversation_claims WHERE scope = ? AND sequence = ? AND expires_at > ?
      `).run(JSON.stringify(ids), scope, sequence, now);
      this.db.prepare(
        "UPDATE conversation_claims SET resolved = 1 WHERE scope = ? AND sequence = ? AND expires_at > ?",
      ).run(scope, sequence, now);
      const syntheticReplyKey = conversationDigest(["axon.scoped-conversation.group-tombstone.v1", scope]);
      this.db
        .prepare("DELETE FROM conversation_replies WHERE reply_key = ? AND scope = ? AND sequence < ? AND expires_at <= ?")
        .run(syntheticReplyKey, scope, sequence, claimRow.expires_at);
      const shouldFence =
        claimRow.selection_fenced === 1 ||
        this.db
          .prepare(
            "SELECT 1 FROM conversation_claims WHERE scope = ? AND sequence < ? AND expires_at > ? AND selection_fenced = 1 LIMIT 1",
          )
          .get(scope, sequence, now) !== undefined;
      if (shouldFence) {
        const maxOlderReply = this.db
          .prepare(
            "SELECT max(expires_at) as max_exp FROM conversation_replies WHERE scope = ? AND sequence < ? AND expires_at > ? AND ids != '[]'",
          )
          .get(scope, sequence, now) as { max_exp: number | null } | undefined;
        const maxOlderGroup = this.db
          .prepare(
            "SELECT max(expires_at) as max_exp FROM conversation_selected_groups WHERE scope = ? AND sequence < ? AND expires_at > ? AND ids != '[]'",
          )
          .get(scope, sequence, now) as { max_exp: number | null } | undefined;
        const maxOlderPending = this.db
          .prepare(
            "SELECT max(expires_at) as max_exp FROM conversation_claims WHERE scope = ? AND sequence < ? AND expires_at > ? AND resolved = 0",
          )
          .get(scope, sequence, now) as { max_exp: number | null } | undefined;
        const maxOlderExp = Math.max(
          maxOlderReply?.max_exp ?? 0,
          maxOlderGroup?.max_exp ?? 0,
          maxOlderPending?.max_exp ?? 0,
        );
        if (maxOlderExp > claimRow.expires_at) {
          // Never silently drop a required fence when reopened with a smaller capacity:
          // every fence row is bounded by existing live claims/replies and GC'd once expired.
          this.db
            .prepare(
              `INSERT INTO conversation_selection_fence(
                 scope, superseded_before_sequence, superseded_expires_at, unresolved_sequence, unresolved_expires_at
               ) VALUES(@scope, @seq, @exp, 0, 0)
               ON CONFLICT(scope) DO UPDATE SET
                 superseded_before_sequence = CASE WHEN superseded_expires_at > @now THEN max(superseded_before_sequence, excluded.superseded_before_sequence) ELSE excluded.superseded_before_sequence END,
                 superseded_expires_at = CASE WHEN superseded_expires_at > @now THEN max(superseded_expires_at, excluded.superseded_expires_at) ELSE excluded.superseded_expires_at END`,
            )
            .run({ scope, seq: sequence, exp: maxOlderExp, now });
        }
      }
    });
    tx.immediate();
  }

  /** Atomically record a confirmed ordered multi-goal comparison set (`2..conversationMaxGoals`)
   * in the separate `conversation_selected_groups` table while writing `'[]'` to
   * `conversation_replies` so older binaries never see `selection.length > 1` or fall back to an
   * earlier single selection. */
  rememberSelectedGoals(scope: string, sequence: number, ids: readonly string[],
    presentation?: { readonly slots?: readonly (number | null)[]; readonly source?: ScopedSelectedGoalsSourceProof }): void {
    if (
      !token(scope) ||
      !Number.isSafeInteger(sequence) ||
      sequence < 1 ||
      !Array.isArray(ids) ||
      ids.length < 2 ||
      ids.length > conversationMaxGoals ||
      !ids.every(token) ||
      new Set(ids).size !== ids.length ||
      (presentation?.slots !== undefined && !validSuggestionSlots(presentation.slots, ids.length))
    ) {
      throw new Error("Invalid conversation selection");
    }
    const tx = this.db.transaction(() => {
      // Check any source inside the same write transaction, before sampling the
      // final clock and claimant. The source check can itself advance the clock.
      const source = presentation?.source;
      if (source && !this.isSelectionSnapshotLive(scope, source, sequence)) return;
      const now = this.observedNow(true);
      this.purgeExpired(now);
      const claimRow = this.db
        .prepare(`SELECT message_key, expires_at, suggestion_slots FROM conversation_claims
          WHERE scope = ? AND sequence = ? AND expires_at > ? AND resolved = 0`)
        .get(scope, sequence, now) as { message_key: string; expires_at: number; suggestion_slots: string | null } | undefined;
      if (!claimRow) return;
      if (source && source.expiresAt <= now) return;
      // A newer direct turn cancels only presentation. Apply normal reply and
      // unresolved-turn fences below to the evidence, exactly as for a boolean ACK.
      const slots = claimRow.suggestion_slots === "[]" ? presentation?.slots : undefined;
      const fence = this.db
        .prepare(
          "SELECT superseded_before_sequence, superseded_expires_at, unresolved_sequence, unresolved_expires_at FROM conversation_selection_fence WHERE scope = ?",
        )
        .get(scope) as
        | {
            superseded_before_sequence: number;
            superseded_expires_at: number;
            unresolved_sequence: number;
            unresolved_expires_at: number;
          }
        | undefined;
      const newerReply = this.db
        .prepare("SELECT 1 FROM conversation_replies WHERE scope = ? AND sequence > ? AND expires_at > ? LIMIT 1")
        .get(scope, sequence, now);
      if (
        newerReply !== undefined ||
        (fence &&
          ((fence.superseded_expires_at > now && fence.superseded_before_sequence > sequence) ||
            (fence.unresolved_expires_at > now && fence.unresolved_sequence > sequence)))
      ) {
        // Delayed ACK for an already-superseded or unresolved-fenced turn: mark resolved and drop group.
        this.db.prepare(
          "UPDATE conversation_claims SET resolved = 1 WHERE scope = ? AND sequence = ? AND expires_at > ?",
        ).run(scope, sequence, now);
        return;
      }
      const maxOlderReply = this.db
        .prepare(
          "SELECT max(expires_at) as max_exp FROM conversation_replies WHERE scope = ? AND sequence < ? AND expires_at > ? AND ids != '[]'",
        )
        .get(scope, sequence, now) as { max_exp: number | null } | undefined;
      const maxOlderGroup = this.db
        .prepare(
          "SELECT max(expires_at) as max_exp FROM conversation_selected_groups WHERE scope = ? AND sequence < ? AND expires_at > ? AND ids != '[]'",
        )
        .get(scope, sequence, now) as { max_exp: number | null } | undefined;
      const maxOlderPending = this.db
        .prepare(
          "SELECT max(expires_at) as max_exp FROM conversation_claims WHERE scope = ? AND sequence < ? AND expires_at > ? AND resolved = 0",
        )
        .get(scope, sequence, now) as { max_exp: number | null } | undefined;
      const groupExpiresAt = claimRow.expires_at;
      // Keep usable group TTL unextended, while extending only the single per-scope legacy `'[]'`
      // tombstone in `conversation_replies` up to already-live older replies/pending claims so older
      // default binaries (which ignore `conversation_selection_fence`) never resurrect stale single goals.
      const replyTombstoneExpiresAt = Math.max(
        groupExpiresAt,
        maxOlderReply?.max_exp ?? 0,
        maxOlderPending?.max_exp ?? 0,
      );
      const syntheticReplyKey = conversationDigest(["axon.scoped-conversation.group-tombstone.v1", scope]);
      this.db
        .prepare("DELETE FROM conversation_replies WHERE reply_key = ? AND scope = ? AND sequence < ?")
        .run(syntheticReplyKey, scope, sequence);
      const replyKey = replyTombstoneExpiresAt > groupExpiresAt ? syntheticReplyKey : claimRow.message_key;
      const maxOlderExp = Math.max(
        maxOlderReply?.max_exp ?? 0,
        maxOlderGroup?.max_exp ?? 0,
        maxOlderPending?.max_exp ?? 0,
      );
      this.db.prepare(
        "INSERT OR IGNORE INTO conversation_replies(reply_key,scope,sequence,expires_at,ids) VALUES(?,?,?,?,'[]')",
      ).run(replyKey, scope, sequence, replyTombstoneExpiresAt);
      this.db.prepare(
        "INSERT OR IGNORE INTO conversation_selected_groups(scope,sequence,expires_at,ids) VALUES(?,?,?,?)",
      ).run(scope, sequence, groupExpiresAt, JSON.stringify(ids));
      this.db.prepare(
        "UPDATE conversation_claims SET resolved = 1, suggestion_slots = ? WHERE scope = ? AND sequence = ? AND expires_at > ?",
      ).run(slots ? JSON.stringify(slots) : null, scope, sequence, now);
      if (maxOlderExp > groupExpiresAt) {
        this.db
          .prepare(
            `INSERT INTO conversation_selection_fence(
               scope, superseded_before_sequence, superseded_expires_at, unresolved_sequence, unresolved_expires_at
             ) VALUES(@scope, @seq, @exp, 0, 0)
             ON CONFLICT(scope) DO UPDATE SET
               superseded_before_sequence = CASE WHEN superseded_expires_at > @now THEN max(superseded_before_sequence, excluded.superseded_before_sequence) ELSE excluded.superseded_before_sequence END,
               superseded_expires_at = CASE WHEN superseded_expires_at > @now THEN max(superseded_expires_at, excluded.superseded_expires_at) ELSE excluded.superseded_expires_at END`,
          )
          .run({ scope, seq: sequence, exp: maxOlderExp, now });
      }
    });
    tx.immediate();
  }

  /** Mark a claimed turn definitively resolved (e.g. delivered direct explanation or read-only refusal)
   * without inserting a reply selection row, so delayed completions cannot overwrite newer selections. */
  resolveClaim(scope: string, sequence: number): void {
    if (!token(scope) || !Number.isSafeInteger(sequence) || sequence < 1) {
      throw new Error("Invalid conversation claim identity");
    }
    const tx = this.db.transaction(() => {
      const now = this.observedNow(true);
      this.purgeExpired(now);
      this.db.prepare(
        "UPDATE conversation_claims SET resolved = 1 WHERE scope = ? AND sequence = ? AND expires_at > ?",
      ).run(scope, sequence, now);
    });
    tx.immediate();
  }

  /** Atomically CAS-advance the single per-scope topic fence/tombstone.
   * Delayed older confirmations never overwrite or resurrect a newer topic or reset tombstone,
   * and stale policy generations cannot overwrite newer policy state.
   * Accepts topic TTL within the API maximum and clamps expiration to the live claim lifetime. */
  rememberTopic(
    scope: string,
    sequence: number,
    topic: string | null,
    ttlMs: number,
    policyGeneration = 1,
  ): void {
    if (!token(scope) || !Number.isSafeInteger(sequence) || sequence < 1) {
      throw new Error("Invalid conversation topic identity");
    }
    const boundedTtl = number(ttlMs, 1_000, TOPIC_MAX_TTL_MS);
    const generation = number(policyGeneration, 1, Number.MAX_SAFE_INTEGER);
    if (topic !== null && !opaqueTopicId(topic)) {
      throw new Error("Invalid opaque conversation topic reference");
    }
    const tx = this.db.transaction(() => {
      const now = this.observedNow(true);
      this.purgeExpired(now);
      const claimRow = this.db
        .prepare("SELECT claimed_at, claim_turn, expires_at FROM conversation_claims WHERE scope = ? AND sequence = ?")
        .get(scope, sequence) as { claimed_at: number; claim_turn: number; expires_at: number } | undefined;
      if (!claimRow || claimRow.expires_at <= now) return;

      let nextTopic: string | null = null;
      let nextExpiresAt: number | null = null;
      if (topic !== null) {
        const anchoredExpiry = Math.min(claimRow.expires_at, claimRow.claimed_at + boundedTtl);
        if (anchoredExpiry > now) {
          nextTopic = topic;
          nextExpiresAt = anchoredExpiry;
        }
      }

      const existing = this.db
        .prepare("SELECT sequence, policy_generation FROM conversation_topic_state WHERE scope = ?")
        .get(scope) as { sequence: number; policy_generation: number } | undefined;

      const turn = Math.max(claimRow.claim_turn, 1);

      if (!existing) {
        if (nextTopic === null) {
          const earlierLive = this.db
            .prepare("SELECT 1 FROM conversation_claims WHERE scope = ? AND sequence < ? AND expires_at > ? LIMIT 1")
            .get(scope, sequence, now);
          if (!earlierLive) return;
        }
        const totalTopics = this.db
          .prepare("SELECT count(*) as n FROM conversation_topic_state")
          .get() as { n: number };
        if (totalTopics.n >= this.capacity) return;
        this.db
          .prepare(
            `INSERT INTO conversation_topic_state(scope, claim_count, sequence, topic_turn, policy_generation, topic, expires_at)
             VALUES(?, ?, ?, ?, ?, ?, ?)`,
          )
          .run(scope, turn, sequence, turn, generation, nextTopic, nextExpiresAt);
        return;
      }

      // Fence stale policy generations across concurrent host configurations.
      if (generation < existing.policy_generation) return;

      if (sequence <= existing.sequence) {
        if (generation > existing.policy_generation) {
          this.db
            .prepare(
              `UPDATE conversation_topic_state
               SET policy_generation = ?, topic = NULL, expires_at = NULL
               WHERE scope = ? AND policy_generation < ?`,
            )
            .run(generation, scope, generation);
        }
        return;
      }

      this.db
        .prepare(
          `UPDATE conversation_topic_state
           SET claim_count = max(claim_count, ?),
               sequence = ?,
               topic_turn = ?,
               policy_generation = ?,
               topic = ?,
               expires_at = ?
           WHERE scope = ? AND sequence < ? AND policy_generation <= ?`,
        )
        .run(turn, sequence, turn, generation, nextTopic, nextExpiresAt, scope, sequence, generation);
    });
    tx.immediate();
  }

  /** Read and persist the monotonic journal clock high-water mark so wall-clock rollbacks
   * cannot make time-bounded external snapshots (such as opt-in preferences) appear younger. */
  readMonotonicNow(): number {
    const tx = this.db.transaction(() => this.observedNow(true));
    return tx.immediate();
  }

  close(): void { if (this.ownsConnection) this.db.close(); }
}

/** Separate SDK journal. Stores opaque hashes, bounded opt-in monotonic turn counters, and
 * host-approved opaque topic references — never raw messages, replies, transcripts, or task facts. */
export class SqliteConversationJournal extends ConversationJournalStore {
  constructor(file: string, options: JournalOptions = {}) { super(file, options); }
}
