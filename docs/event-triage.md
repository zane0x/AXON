# Scoped Event Triage: Atomic Matching, Evidence & Fenced Leases

Related to Issue #124. This contract adds Router-owned, host-authorized primitives for grouping repeated external events into at most one active Goal per `(scopeId, fingerprint)` without forcing plugins to maintain a competing SQLite database.

> **Status**: Foundational matching, unique active Goal enforcement, immutable evidence & revision metadata, durable receipt replay, persistent monotonic fenced leases with Router-owned `attemptId`-backed operation query-before-takeover, atomic Goal-closure synchronization, and strictly read-only preview are implemented. **Non-AXON external operation probes and automated external idempotent action hooks are intentionally deferred** (see [Deferred TODO](#5-deferred-todo-non-axon-operation-probes--idempotent-external-action-hooks)).

---

## 1. Root Cause & Why This Lives in Router

Before this contract:
- `RouterService.ingestEvent` used a global, unscoped `groupKey` (`findOpenTaskByGroupKey`) with no database uniqueness constraint and no per-scope authorization check.
- Grouping repeated occurrences into an existing Goal via `onEvent` (`update_input`) bumped `inputVersion`, which could mark in-flight Worker results `stale`.
- Plugins had no atomic way to coordinate Goal creation/closure, event receipts, and lease fencing with the Router's SQLite WAL state machine, and no contract to query in-flight operations before taking over a lease.

By moving these invariants into `SqliteStore` and `RouterService`, the Router remains the single source of truth for lifecycle state, uniqueness, fencing, and closure, while plugins only supply domain matching and initial plans.

---

## 2. Host Integration (`axon/sdk`)

Event triage is **disabled by default** (all methods return `{ status: "disabled" }`). It is an **internal Router-embedding contract** — it does not expose an unauthenticated HTTP mutation route or CLI write command.

The trusted embedding host configures `eventTriage` on `RouterServiceOptions` using `defineEventTriagePolicy` from `axon/sdk`:

```ts
import { RouterService, SqliteStore, PluginRegistry } from "./src/core/index.js";
import { defineEventTriagePolicy } from "axon/sdk";

const router = new RouterService({
  store: new SqliteStore("./axon.db"),
  plugins,
  allowedWorkers: ["worker-1"],
  eventTriage: defineEventTriagePolicy({
    authorize(ctx) {
      // Synchronous, fail-closed live authority check executed inside every
      // SQLite transaction (return literal true to allow).
      return hostAuth.isAllowed(ctx.scopeId, ctx.action, ctx);
    },
    maxLeaseTtlMs: 24 * 60 * 60 * 1000,
    maxReceiptsPerScope: 100_000,
    maxEvidencePerCycle: 10_000,
  }),
});
```

`defineEventTriagePolicy` is a type helper only; it grants no authority unless the trusted host passes it into `RouterService`.

### Public Methods on `RouterService`

| Method | Mode | Purpose |
| :--- | :--- | :--- |
| `previewEventTriage(req)` | Read-only | Classify what would happen (`start_new_cycle`, `adopt_existing`, `duplicate_event`, `conflict`, `no_matching_plugin`) with zero DB writes. |
| `routeEventTriage(req)` | Live write | Atomically create a new isolated cycle or adopt the event as immutable evidence on the active Goal without bumping `inputVersion`. |
| `inspectEventTriage(req)` | Read-only | Return safe projections for the active/latest closed cycle, lease, and bounded evidence list. |
| `readEventTriageReceipt(req)` | Read-only | Look up a durable receipt by `(scopeId, eventId)` or `(scopeId, dedupKey)`. |
| `acquireTriageLease(req)` | Live write | Acquire a lease with a monotonic `fencingToken` when unleased or released; refuses to silently steal expired leases (`expired_requires_takeover`). |
| `renewTriageLease(req)` | Live write | Extend lease expiry for the exact active `(holderId, fencingToken)`. |
| `releaseTriageLease(req)` | Live write | Release the lease for the exact `(holderId, fencingToken)` when no unsettled operation is tracked. |
| `recordTriageOperation(req)` | Live write | Record an `in_flight` operation bound to a required Router-owned AXON `attemptId`, or settle the exact current operation when authoritative attempt state matches. |
| `queryTriageOperation(req)` | Read + durable observation | Atomically evaluate the authoritative AXON `attempt` status for the lease's tracked operation inside SQLite and persist the query outcome for takeover gating (non-AXON external probes are deferred). |
| `takeoverTriageLease(req)` | Live write | Take over an expired, released, or explicit same-holder `reconnect` lease with a strictly higher `fencingToken`, enforcing query-before-takeover for tracked operations. |

---

## 3. Core Safety & Consistency Guarantees

### Preview vs Live Execution
- `previewEventTriage` runs inside a read-only snapshot, calls `clock(nowMs, false)` (never advances `event_triage_clock`), never calls `WorkPlugin.createInitialPlan` or `WorkPlugin.onEvent`, never enqueues triggers, and never invokes the scheduler.
- Holding `"preview"` authority never authorizes `"create_goal"`, `"adopt"`, or lease operations.

### Historical Records vs Live Authorization
- Durable receipts (`event_triage_receipts`), evidence (`event_triage_evidence`), and closed cycles (`event_triage_cycles`) are immutable historical facts, never standing authorization.
- Every call — including receipt replay on retry — re-evaluates the host's synchronous `authorize(ctx)` callback inside the SQLite transaction. Any return value other than literal `true` (or any thrown error) fails closed with `{ status: "denied" }`.
- Scoped triage Goals store `groupKey: null` and register **no** unscoped `subscriptions` rows. Legacy `POST /api/v1/events` ignores triage-managed tasks even if a caller supplies matching `groupKey` or `subscriptionKey` values.
- Ordinary `GET /api/v1/tasks/:taskId` responses do not expose triage cycle IDs, evidence records, receipts, or leases.

### Atomic Uniqueness, Evidence & Receipt Replay
- Enforced at the SQLite layer via `BEGIN IMMEDIATE` write transactions (`writeTransaction`) and a partial unique index:
  ```sql
  CREATE UNIQUE INDEX IF NOT EXISTS idx_event_triage_one_active
    ON event_triage_cycles(scope_id, fingerprint) WHERE active = 1;
  ```
- Adopting an incoming event appends an immutable `event_triage_evidence` row (including canonical payload SHA-256 and optional structured `TriageRevisionMetadata`), updates `latest_revision_json` and `evidence_count` on the cycle, and inserts a durable receipt — **without creating a duplicate Goal or incrementing `task.inputVersion`**. In-flight Worker results bound to `inputVersion` are therefore never invalidated as `stale` by repeated occurrences.
- Retrying the exact same canonical event (`eventId` or `dedupKey`) replays the original durable receipt with `duplicate: true`. Reusing the same `eventId` or `dedupKey` with a mutated fingerprint, payload, or revision metadata fails closed with `{ status: "conflict" }`.
- Note: Passing `acquireLease` on `routeEventTriage` only acquires a lease when creating a new cycle (`outcome: "created"`). When adopting into an existing active Goal (`outcome: "adopted"`), any existing lease is returned unchanged and never stolen.

### Monotonic Fenced Leases, Clock High-Water & Query-Before-Takeover
- Monotonic `cycle_number` and `fencing_token` counters persist in `event_triage_keys(scope_id, fingerprint)` and survive restarts and cycle closures.
- `event_triage_clock` persists the highest observed wall-clock timestamp so NTP or VM clock rollbacks cannot revive expired leases across restarts.
- `acquireTriageLease` never silently steals an expired lease; it returns `expired_requires_takeover`.
- When a lease tracks an `inFlightOpId`, `takeoverTriageLease` requires:
  1. `expectedFencingToken` matching the current lease token (otherwise `stale_fence`),
  2. `expectedOperationId === inFlightOpId`,
  3. a prior `queryTriageOperation` observation or definitive settlement (`query_required` otherwise), and
  4. a definitively settled state (`completed`, `failed`, `cancelled`, or `not_started`). Active operations return `operation_in_flight`; indeterminate or failed probes return `operation_unknown` and block takeover.
- `queryTriageOperation` evaluates AXON `attemptId`-linked operations atomically from authoritative `attempts` rows inside a single SQLite write transaction (no external probe callbacks; unlinked operation rows fail closed as `unknown` with `takeoverEligible: false`).
- Operation tracking requires a Router-owned `attemptId` belonging to the triage task (`recordTriageOperation` rejects requests without `attemptId` as `invalid`). `recordTriageOperation` forbids mutating `attemptId` under an existing `operationId`, forbids reopening a settled `operationId`, and rejects caller-reported settlements while the Router attempt is unsettled or that contradict the authoritative attempt state; `releaseTriageLease`, `takeoverTriageLease`, and replacing operations similarly fail closed whenever the linked Router attempt remains unsettled or missing.
- After takeover (including explicit same-holder `reconnect: true`), the new `fencingToken` is strictly higher and all writes carrying the previous token fail with `stale_fence`.

### Atomic Goal-Closure & Post-Closure Cycle Isolation
- `SqliteStore.updateTask` atomically deactivates `event_triage_cycles` (`active = 0`, `closed_at`, `closed_status`) and marks `event_triage_leases.state = 'closed'` in the same SQLite transaction whenever a triage task transitions to `COMPLETED`, `FAILED`, or `CANCELLED`.
- `SqliteStore.updateTask` rejects any non-terminal transition on a closed triage task, and `retryTask`, `recoverDispatchRejection`, `appendUserInput`, and `approveTask` fail with `RouterConflictError`.
- Late writes from a closed holder fail with `goal_closed`.
- A subsequent event for the same `(scopeId, fingerprint)` starts a brand-new isolated cycle (`cycleNumber = lastCycle + 1`, new `taskId`, `inputVersion: 1`, strictly higher `fencingToken`) requiring fresh host authorization and inheriting **no** approvals, grants, leases, or context from closed cycles.

---

## 4. Backward Compatibility & Explicit Limitations

- **Backward compatible**: Legacy `POST /api/v1/events`, `WorkPlugin`, `DecisionPolicy`, `WorkerClient`, and existing HTTP/WS APIs behave identically when `eventTriage` is omitted. Existing SQLite databases are migrated automatically via `CREATE TABLE IF NOT EXISTS`.
- **Single-database durability**: Uniqueness and fencing guarantees apply within a single SQLite WAL database shared by one or more `RouterService` connections (`BEGIN IMMEDIATE`). Multi-host/distributed deployments require a shared transactional store backend (not yet implemented).
- **Bounded retention without auto-eviction**: When `maxReceiptsPerScope` (default `100,000`) or `maxEvidencePerCycle` (default `10,000`) is reached, new writes fail closed with `{ status: "capacity" }` rather than forgetting replay/dedup history. Capacity checks run strictly **after** live host authorization succeeds, so denied callers always receive `{ status: "denied" }` and cannot observe scope or cycle saturation state; authorized exact-request retries continue to replay durable receipts (`duplicate: true`).
- **Payload & request validation bounds**: `event.payload` is bounded to 64 KiB canonical JSON (`EVENT_TRIAGE_MAX_PAYLOAD_BYTES`) independently from metadata fields (`summary`, `rawText`, `revision`). The request hash envelope incorporates `payloadSha256` with a separate 128 KiB ceiling (`EVENT_TRIAGE_MAX_REQUEST_ENVELOPE_BYTES`), and `revision.attributes` rejects forbidden prototype keys (`__proto__`, `constructor`, `prototype`). Both `previewEventTriage` and `routeEventTriage` return typed `{ status: "invalid", reason }` results rather than throwing on invalid or oversized inputs.
- **No HTTP mutation surface**: No public HTTP endpoint exposes `routeEventTriage` or lease mutations; the embedding host must authenticate callers separately and enforce `EventTriagePolicy.authorize`.
- **Trust boundary**: Router enforces fencing and query-before-takeover within its own control plane. External systems/brokers called by Workers or host adapters remain responsible for enforcing fencing tokens and authorization at the resource boundary.

---

## 5. Deferred TODO: Non-AXON Operation Probes & Idempotent External Action Hooks

Issue #124 also mentioned idempotent external action hooks keyed by `(scope, fingerprint, window, operation/attempt)` so retries, restarts, and late events trigger at most one configured external action. In addition, tracking/probing arbitrary non-AXON external operations on triage leases is deferred.

**Both capabilities are intentionally NOT implemented in this PR** and remain tracked as follow-up work under #124 for these security and correctness reasons:

1. **No unprotected lifetime identity for non-AXON operations**: An optional external probe (`inspectOperation`) keyed only by a caller-reusable `operationId` within a lease cannot prove that a delayed observation belongs to the currently tracked operation lifetime. Non-AXON operations also lack Router-owned authoritative lifecycle state. Tracking them safely requires an immutable, Router-generated operation lifetime/generation ID before any external probe callback is reintroduced.
2. **No implicit authorization from event ingress**: Receiving or adopting an event into a Goal must never implicitly grant permission to execute an external mutation (e.g., paging, posting, opening tickets, or modifying external systems). Action execution requires a separate, explicit, revocable authorization boundary (distinct from `WorkPlugin` / triage matching and shared Worker bearer tokens), analogous to [capability grants](./capability-grants.md).
3. **Non-atomicity with SQLite**: Router cannot execute an arbitrary network call inside a SQLite transaction. A crash between committing a hook claim and receiving the remote response leaves an indeterminate outcome that requires a durable pre-egress intent record, target-side idempotency keys, and an explicit read-only outcome-query/reconciliation protocol rather than automatic retries.
4. **Unverified plugin side effects**: Calling arbitrary plugin-supplied action callbacks directly from the Router dispatch path would widen the trusted computing base and risk duplicating unauthenticated side effects across replays or restarts.

A safe follow-up design should define:
- Immutable, Router-minted operation lifetime identities for any external (non-AXON) operation probe,
- An explicit external broker / distinct operator credential boundary with live revocation checks,
- Immutable action intent receipts keyed by `(scopeId, fingerprint, cycleId, windowKey, actionKey)` written before egress,
- Strict separation between intent reservation, external idempotency-key delivery, and read-only indeterminate-outcome reconciliation, and
- Explicit handling of late/closed-cycle events without inheriting prior-cycle authorization.
