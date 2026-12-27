# AXON Architecture (Agent eXecution & Orchestration Network)

AXON is an open-source, TypeScript (Node 22 ESM) **Super Personal Agent (SPA) Task Router & Control Plane**.

It separates **control-plane orchestration & durability** (AXON Router) from **autonomous execution** (external Workers such as Codex, FlowerAI, or custom runtimes), so long-running work survives disconnects, laptop sleep, Router restarts, and cross-device collaboration.

---

## 1. Package & Module Boundaries

AXON is organized as a single ESM package with **three explicit subpath exports**:

| Export | Source | Purpose |
| :--- | :--- | :--- |
| `axon/protocol` | [src/protocol/](../src/protocol/index.ts) | Pure cross-process wire schemas (Zod) & inferred TypeScript types (`TaskPacket`, `WorkerCapabilities`, `AuthScope`, `EvidenceRef`, `ArtifactRef`, `WorkerToRouterMessage`, `RouterToWorkerMessage`, HTTP sync/control payloads). No SQLite records or internal state-machine logic. |
| `axon/sdk` | [src/sdk/](../src/sdk/index.ts) | Router-process plugin interfaces only: `definePlugin`, `SourceAdapter`, `WorkPlugin`, `DecisionPolicy`, `Notifier`. `WorkerAdapter` does **not** live here. |
| `axon/worker-sdk` | [src/worker-sdk/](../src/worker-sdk/index.ts) | Worker-side runtime client (`WorkerClient`, `FileWorkerStateStore`) and `WorkerAdapter` contract (including `attachAttempt` for post-restart recovery). All workers connect outbound to Router over the single WS/HTTP protocol. |

Internal core modules live under `src/core/`:
- [src/core/store/sqlite-store.ts](../src/core/store/sqlite-store.ts): On-disk SQLite WAL persistence via `Store` interface (`events`, `tasks`, `attempts`, `subscriptions`, `messages`, `workers`, `artifacts`, `notifications`, `task_triggers`, `task_timers`, `task_decisions`).
- [src/core/router/router-service.ts](../src/core/router/router-service.ts): Single authoritative state machine, event dedup/grouping/subscription router, scheduler, reconciliation engine, and supervisor.
- [src/core/server/http-ws-server.ts](../src/core/server/http-ws-server.ts): Single-port HTTP(S) + WS(S) server sharing protocol semantics and delegating directly to `RouterService`.
- [src/core/plugins/registry.ts](../src/core/plugins/registry.ts): Dynamic plugin loader (`use()` and `loadFromPaths()`).

---

## 2. Control Plane vs Worker Boundary

```text
Inbound Sources (Alert / IM / iCafe / CLI)
        │
        ▼
  SourceAdapter ──► InboundEvent
                        │
                        ▼
             RouterService (SQLite WAL)
        ┌───────────────┴───────────────┐
        │ Dedup → Subscription → Group  │
        │ Task / Attempt State Machine  │
        │ Outbox Messages + Reconciler  │
        └───────────────┬───────────────┘
                        │  Single Outbound Dispatch Path
                        │  WS (real-time) + HTTP (/sync catch-up)
                        ▼
              WorkerClient (axon/worker-sdk)
                        │
                        ▼
        WorkerAdapter (Simulated / Codex / FlowerAI)
```

---

## 3. Core Reliability Invariants

1. **Task vs Attempt Separation**: A `Task` represents long-lived work across devices and sessions; an `Attempt` represents one execution try on a `Worker`. Retrying or switching workers creates a new `Attempt` under the same `Task`.
2. **Grouping vs Subscription Routing**:
   - `groupKey` coalesces new alerts of the same problem into an open `Task`.
   - `subscriptionKey` routes follow-up signals (CI updates, incident supplements, CR comments) to the subscribed `Task`.
3. **Atomic Intent Persistence**: Task/Attempt state transitions and outbound messages (`attempt.assign`, `attempt.append_input`, `attempt.cancel`, `attempt.query`) commit inside the same `SqliteStore.transaction()`.
4. **Disconnect & Restart Reconciliation (`NEEDS_RECONCILE` & `UNKNOWN`)**:
   - Worker disconnects, heartbeat timeouts, or Router restarts transition active Attempts to `NEEDS_RECONCILE` — never `FAILED` and never blindly re-dispatched.
   - On reconnect, Router reconciles active/in-flight Attempts via `attempt.query` before scheduling new work.
   - If a worker does not support `query` and execution state cannot be verified, the Attempt transitions to `UNKNOWN` (blocking auto-relaunch, while remaining recoverable later via `reconcileAttemptWithEvidence`).
5. **Connection Takeover Guard**: Closing an old stale WebSocket after a newer connection registered for the same `workerId` does not mark the worker offline or disrupt active Attempts.
6. **Version-Bound Results & Honest Capability Reporting**:
   - `inputVersion` increments only on substantive input. Results with `result.inputVersion < task.inputVersion` are retained for inspection and marked `stale` — never auto-accepted.
   - Workers that declare `supportsAppendInput: false` never appear as delivered; Router persists the input on the Task and explicitly reports `unsupported`.
   - Cancel transitions to `CANCEL_REQUESTED` first and only reaches `CANCELLED` upon `cancel_confirmed`.
   - Heartbeat updates `lastHeartbeatAt` only; meaningful checkpoints/evidence update `lastProgressAt`.
   - Worker result replay and query recovery share in-flight verification only when they carry the same result ID for the same Worker and Attempt. Durable state still determines whether a replay is processed, duplicate, or conflicting.
   - Each in-flight result identity permits up to eight waiting replays. Worker-ingress verification defaults to a 60-second deadline (`RouterServiceOptions.workerResultVerificationTimeoutMs`). The verifier receives an optional abort signal; late verdicts are never committed. Overload or deadline returns HTTP 503 or closes the Worker WebSocket without an acknowledgement, so the original outbox entry can be replayed.

---

## 4. Extending AXON for Private / Internal Environments

Keep the open-source `AXON` repository free of internal company endpoints or credentials:
- **Router-side extensions (`axon/sdk`)**: Implement `SourceAdapter` (e.g. internal alert/ticket webhooks), `WorkPlugin` (e.g. team SOP phases & verification rules), `DecisionPolicy` (optional Router-verified next-step orchestration), and `Notifier` (e.g. internal IM cards) in a private package and pass `--plugin <path>` to `axon router start`. Trusted Goal Owner roles require a separate [operator-controlled module identity configuration](./child-task-plans.md#trusted-goal-owner-modules-in-the-router-cli).
- **Worker-side adapters (`axon/worker-sdk`)**: Wrap internal runtimes (e.g. FlowerAI or local Codex) in a `WorkerAdapter` and run `WorkerClient` on the machine/network that has access to that runtime.

Router-side policies can also propose [recursive child task plans](./child-task-plans.md) (goal trees with planning nodes, cross-subtree dependencies, local approval gates, and verified fan-in).

See [Dynamic Worker resources](dynamic-worker-resources.md) for expiring availability labels and dispatch rules, and [Recursive child task plans](child-task-plans.md#stateful-rework-affinity-and-prior-attempt-binding) for stateful rework Worker pinning and explicit rebinding.

Embedding hosts may opt into [read-only conversations](./read-only-conversations.md) over their own authorized projections, without a Router endpoint or task dispatch capability. A separate [scoped conversational host](./scoped-conversations.md) supports general explanations without task lookup and bounded canonical read tools with confirmed single-goal context, retaining no raw transcript and adding no action path.

For host-authorized scoped event matching, unique active Goals, immutable evidence/revision tracking without bumping `inputVersion`, persistent monotonic fenced leases, and read-only preview (with external action hooks explicitly deferred), see [Scoped event triage](./event-triage.md).

For optional multi-source Super Agent intake that derives domain-separated scoped keys, separates deterministic policy gates from bounded replaceable assessment, and delegates durable execution to existing `WorkPlugin` and `WorkerClient` contracts, see [Portable Super Agent intake](./super-agent-intake.md).

### Running a source

Load only trusted in-process modules. Use `axon router start --plugin ./feed.mjs
--source books` to run a registered adapter. Repeat `--source` for distinct
names in startup order. Names are case-sensitive, start with an ASCII letter
or digit and may contain letters, digits, dots, underscores, colons and dashes
(128 characters maximum). All selections must resolve uniquely and implement
`start`. Registration alone leaves every source idle, including parse-only
adapters. The CLI never polls `parse` or adds an endpoint.

See [the packaged example](../examples/catalog-source.mjs) for a complete
two-message exchange. A live adapter owns platform authentication, listening
scope, sender checks, self-message filtering and the durable read cursor.
Check those before forwarding input, including replies. A source label is
not proof of identity. Only accept routing keys from a trusted mapping.
The Router still owns routing, assignment and permissions.

After recovery and server startup, the CLI calls `start(emit)` and awaits
initialization before reporting `router_started`. Set up a listener and return
once ready. Keep any long-running loop in the adapter and handle its failures.
The callback accepts one `InboundEvent` and returns `Promise<void>`. It captures
a detached snapshot before yielding. Use plain JSON objects, dense arrays and
finite numbers, at most 64 KiB of UTF-8 JSON and 32 levels below the event.
Accessors, conversion hooks, extra envelope fields and `__proto__` keys are rejected.
Supply an explicit stable `eventId`, the exact registered `source`, a `kind`, an
ISO timestamp with UTC or an offset in `occurredAt`, and an object `payload`.
Optional `rawText` is a string. IDs and keys must be nonempty, without surrounding
whitespace or control characters.

| Field | Router behavior |
| --- | --- |
| `eventId` | Identifies a single observation across retries and restarts. |
| `dedupKey` | Optional second identity for the same observation across deliveries. |
| `subscriptionKey` | Routes follow-ups to a subscribed task before ordinary matching. Use a new event ID per reply. |
| `groupKey` | Allows related events to coalesce with an open task after plugin matching. A WorkPlugin can also derive it. |

The existing intake shares global event IDs and deduplication keys with HTTP
and other sources. Namespace keys by source instance and scope. A collision
can acknowledge a different event. The Router reuses its first stored record
even if content differs, checking the event ID before the deduplication key.
No automatic subscription or key prefix is added by the source host.

Await each emission before sending the next. Each source has one in-flight
slot and no queue. A resolved promise means the Router finished intake,
including a duplicate or an ignored event. It grants no authority and gives
no assurance of task creation, Worker delivery or completion. Advance the
cursor only after resolution. On rejection, retain the cursor, fix invalid
input or back off and retry the same immutable observation. A failed call
may already have a durable pending record that recovery can route.

SIGINT, SIGTERM and failed startup close admission first. Implement optional
`stop()` to cancel listeners and release resources even after partial startup.
The CLI calls it in reverse startup order, including the failing adapter,
and drains accepted calls before closing the server and SQLite. Late calls
reject. Shutdown errors produce a nonzero exit. After five seconds the CLI
forces exit instead of closing the store beneath a stuck delivery. Plugins
must cooperate with the event loop and keep sensitive data out of their logs.

## Explicit capability grants (ADR: bounded, revocable overlays)

A later authorization is a separate immutable fact, not a rewrite of Task
scope or historical requirements. For an ordinary eligible root Task, a
trusted independent policy and distinct operator credential can issue a
phase/version/source-bound grant; Router reserves it for the exact next
Attempt, checks current authority before dispatch/acceptance, and records
revocation separately. The external resource broker must still enforce each
effect. See [the capability grant ADR and integration contract](./capability-grants.md).


### Protected native output review (#122)

[Native output recovery](./native-output-recovery.md) now admits eligible
protected task executions with host-trusted reviewer and continuation
registrations, including exact pinned same-worker rework. A delivered
opaque marker releases execution capacity but is not a terminal proof.
The separate operator's exact reviewed-result adoption commits the
original Attempt's result/verdict and normal protected review lifecycle
atomically, without a second execution, extra start/rework debit or
direct completion bypass. Provisional review stays within the existing
deferred/Goal Owner/continuation machinery. The assignment and complete
ancestor authority, lease, immutable marker, verifier-visible evidence
snapshot and normalized digest must all still match. Capability-grant
attempts retain their separately fenced result lifecycle.
