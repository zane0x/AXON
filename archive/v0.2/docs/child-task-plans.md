# Recursive child task plans (goal trees)

A Router-side DecisionPolicy can propose `dispatch_children` with
`expectedInputVersion` and a `children` array. Each child has a stable `key`,
`title`, `goal`, `phase`, `authScope`, and `deliverableSpec`. Set
`dependsOn` to sibling keys and optionally set `approvalPrompt` for an
individual child's human gate. Every child is a required deliverable.

Children form a recursive goal tree, for example Project -> Story -> Task ->
Attempt. A child with `kind: "planning"` is a pure planning node: Workers
never receive it, and it completes only after every child is satisfied. It
may carry an inline `children` subtree admitted atomically with the rest of
the tree, or omit `children` and propose the next level later from its own
DecisionPolicy triggers (`task_created`, approval, user directive, timer, or
external event). A `kind: "task"` child (the default) is an executable leaf;
it is satisfied only when the WorkPlugin independently verifies its current
result. One subtree finishing never completes an ancestor early.

`dependsOn` references may be a sibling key (`"t"`), a path from the
submitted plan root (`"/a/t"`, for cross-subtree dependencies such as Story
B's acceptance task waiting on Story A's test task), or an existing node in
the same tree by stable task ID (`"task:<taskId>"`, for plans proposed
later). Dependencies bind to the admitted node and ancestor generations:
unknown nodes, cross-project references, cycles (including depending on an
ancestor or your own descendant), out-of-scope nodes, and nested budgets
above an ancestor ceiling are rejected before anything is written, so a
rejected tree leaves no partial graph. Revising a planning node with
substantive input bumps its input version, inactivates its old subtree
generation, and dependencies bound to that generation stay visibly blocked
instead of being released by old or new results.

A child may carry schema-constrained, read-only `metadata` so the Worker
receives the scheduler's execution contract instead of guessing or
self-reporting a task type:

```json
{ "key": "b", "title": "Implement", "goal": "...", "phase": "delivery",
  "authScope": { "...": "..." }, "deliverableSpec": {},
  "metadata": { "taskKind": "implementation", "executionProfile": "scratch",
                "evidenceContract": "diff-and-tests.v1" } }
```

`taskKind` and `executionProfile` are required short lowercase identifiers
(`[a-z][a-z0-9_-]{0,31}`); `evidenceContract` is optional
(`[a-z][a-z0-9_.-]{0,63}`). Arbitrary objects, extra or reserved fields,
and oversized values reject the whole plan — there is no silent fallback to
another task type. Metadata is persisted with the child, is part of the
immutable plan (and its digest), and is delivered verbatim as
`TaskPacket.context.metadata` alongside `parentTaskId`,
`parentInputVersion`, and `childKey`, unchanged across reconnect, restart,
and redispatch; a `contextPatch` cannot rewrite it. It never modifies
authorization: `phase`, `authScope`, and `deliverableSpec` are still
Router-validated and a child still cannot exceed its parent's scope.
Omitting `metadata` keeps the previous behavior for older clients. Task
inspection and the DecisionPolicy child view expose it as `metadata`
(`null` when unset).

For example, propose A with an approval prompt, B without a dependency, and
C with `dependsOn: ["a"]`. B can run while A waits. Approving A lets it run;
it does not unblock C. C becomes eligible after the WorkPlugin verifies A's
current result. If verification returns `needs_review`, use the existing
attempt re-verification endpoint after the underlying check or evidence is
ready. The parent has no Worker attempt of its own while the plan is current;
the Router completes it only after all required results independently verify
and any parent completion gate is satisfied.

- The Router admits one immutable, acyclic plan per parent input version,
  with up to 32 children per level, depth at most 8, and at most 128 nodes
  per submitted tree. Identical proposals reuse the same slots
  and a conflicting proposal for the same input version is rejected. To
  supersede the graph, send substantive input to the parent; it may then accept a
  new plan with new child task IDs and approval keys.
- Each child keeps the parent's authorization mode and inherits its forbidden
  actions and Worker requirements. It can only request resources and actions
  within the parent scope, transitively up the tree. A child receives its own
  explicit goal and scope, not the parent's task context. Only planning
  children can propose another graph, and only within their inherited scope
  and budget ceilings; leaf children cannot.
- Read `GET /api/v1/tasks/:taskId` or use `axon task show` to inspect every
  layer: stable task ID, kind, slash path, parent ID and generation, input
  version, authorization scope, plan limits and subtree start/concurrency
  usage, dependency bindings with satisfied state, blockers (including
  `planning_awaiting_plan`), nested children, and actual Attempts.
  On the child, use its generated current `approvalKey` with the usual
  `axon task approve <childTaskId> --key <approvalKey>`. A parent approval or
  a key from a different generation does not approve a child.
- Cancelling or superseding the parent stops new child assignments, including
  undelivered ones. It does not promise to terminate external work that has
  already begun. Results and attempt history are retained; old results cannot
  complete a newer parent plan. Revise child instructions through the parent.
  A non-substantive reply to a current `clarification` request may be sent to
  the child with its exact `replyToRequestId` when the Worker supports appending
  input. This does not approve a gate, grant permissions, or change the plan.

## Observe child transitions from the parent policy

DecisionPolicy receives a `child_state_changed` trigger on meaningful request,
approval, and verification transitions, with previous and current child views.
`ctx.childPlan` shows the current input generation, child kind/path/satisfied state, dependencies,
blocking reasons, and verification/attempt identity. Heartbeats and replayed
requests are not new events. The Router commits the trigger with the state
change and processes any pending triggers on restart.

Child observations, including their follow-up timers, may propose only
`notify`, `schedule_timer`, or `noop`. The Router rechecks the child snapshot
and parent authority after the async policy returns; stale proposals are
discarded and recorded. A timer for an obsolete snapshot is cancelled rather
than firing a stale reminder. Without a DecisionPolicy, the original scheduling
and approval behavior remains unchanged.

## Concurrency and start budgets

A trusted WorkPlugin can put `childPlanLimits: { maxConcurrent: 1,
maxStarts: 3 }` on the parent's initial TaskPlan. These are ceilings for each
version of that parent's plan, shared across Workers. Limits cover the whole
subtree: a root `maxStarts`/`maxConcurrent`/`startBefore` caps every
descendant leaf start, and a planning node's own `childPlanLimits` can only
tighten the ceilings it inherited. A DecisionPolicy can
propose smaller values through its own `childPlanLimits` field; it cannot
raise a configured ceiling or grant more starts by resubmitting the graph.
Without a limit, the corresponding dimension is unchanged.

The Router reserves the right to start an attempt together with its durable
assignment, in the same SQLite transaction. Sending the same assignment
again does not count again. A new attempt (including rework) consumes another
start. Starts include active reservations and attempts that could already
have reached a Worker, even if their final outcome is unclear. A definitive
terminal state releases the concurrency slot; `UNKNOWN`, `NEEDS_RECONCILE`,
and pending cancellation continue to occupy it. The Router only resumes an
undelivered reservation directly when it was never handed off. A possible
handoff is reconciled rather than blindly repeated.

Each plan returned by task inspection shows its limits, reserved attempts
and handoff status, starts used and remaining, and applicable child blockers.
Exhausting the start budget leaves unfinished children visible and does not
complete their parent. An admitted result-based plan also records its source
Attempt, parent input version, and a hash of the result/verification snapshot.
The Router confirms that exact snapshot is still current when admitting the
plan, including when a newer Attempt replaces it without changing the input
version.

### Exclusive write resources and start receipts

For an optional leaf write-resource scheduling contract and immutable
ancestor-budget/start proof, see [exclusive child write-resource starts](child-write-leases.md).
The native scheduler reserves resources, budget and assignment together; a
possibly exposed execution retains its reservation until definitive settlement.

For an optional shared monetary spending cap with versioned, revocable
authorizations and trusted receipt-based settlement across children,
continuations, and external operations, see
[shared monetary cap and metered settlement](monetary-budget.md).

## Grant starts to an existing plan

A plan can be admitted before execution is authorized, for example with
`maxStarts: 0`. A trusted operator can later grant starts to that same plan
without replacing its children, dependencies, goals, or scopes:

```http
POST /api/v1/tasks/<parentTaskId>/child-plan/start-grants
Authorization: Bearer <router-token>
Content-Type: application/json

{
  "idempotencyKey": "authorize-project-2026-03-01",
  "expectedInputVersion": 1,
  "childPlanVersion": 1,
  "expectedPlanSha256": "<childPlans[].planSha256 from task inspection>",
  "expectedStartsUsed": 0,
  "maxStarts": 2,
  "maxConcurrent": 1,
  "startBefore": "2026-03-01T01:00:00.000Z",
  "reason": "Operator authorized execution"
}
```

`maxStarts` is the exact new total budget for the plan generation, not a
delta. It cannot lower the existing budget. `maxConcurrent` and
`startBefore` may be omitted to retain the current values; supplied values
can only retain or narrow them, never expand concurrency or extend the
window. A grant after `startBefore` is rejected rather than reviving the
window. The parent version, plan version, immutable plan digest, and
`expectedStartsUsed` are compare-and-swap checks: a stale or conflicting
grant fails without mutation.

The grant is stored durably and shown in `childPlans[].startGrants`.
Retrying the same idempotency key with the same request returns the original
grant (`200`, `idempotent: true`) without consuming another start; the same
key with a different request is a conflict. A new grant returns `201`.
Scheduling then proceeds under the granted limits, including after partial
execution and across Router restart. This is an operator control operation
behind the Router bearer credential; a DecisionPolicy or Worker proposal
cannot grant starts. The CLI equivalent is `axon task grant-starts`.

## Send review feedback to a native child

A WorkPlugin may set `childReviewSources` to opt in to specific source labels and use
`onEvent` to accept individual reviews with `{ action: "attach_evidence" }`. This
does not allow a context patch, a graph change, or an authorization change. Source
labels select plugin behavior; they are not credentials. The existing Router bearer
credential still controls HTTP access. Give it only to trusted callers.

Read `parent.reviewSnapshot` from `GET /api/v1/tasks/<child-id>` while that child
is awaiting independent verification. On the existing `POST /api/v1/events`
endpoint submit a unique `eventId`, a configured `source`, `kind: "axon.child_review"`,
`subscriptionKey: "<child-id>"`, and the snapshot (`attemptId`, `inputVersion`,
`snapshotSha256`) in `payload`. The payload can include review comments for the
plugin and policy. Raw comments are not automatically sent to a Worker.

`ROUTED` means the WorkPlugin accepted the review and queued a decision; it does
not mean that rework was approved or dispatched. The child's `decisions` show
the policy outcome and reasons, and its `attempts` show actual dispatch. The
child's policy sees an `external_event` and may propose `rework` with instructions
only when the current result, approval, scope, and remaining start budget allow
it. A temporary concurrency limit queues an approved revision. Rework advances
the input version on the same child, preserves its scope and dependencies, and
requires an independently verified new result before dependents can run. Parent
lifecycle observers remain read-only.

If a decision needs a person, the child review policy may return `notify` with a
`needs_input` summary, even if the plan has no starts left. The existing notifier
configuration, child and parent notification permissions, and the same current
review snapshot still apply. One logical request is queued per exact result
snapshot, including if the review is sent under a new event ID. See the child's
`notifications` for the durable status: `pending` means queued, `sent` means the
configured notifiers returned successfully, and `failed` indicates a suppressed
request if the result or authorization was no longer current before delivery.
Delivery retries reuse the same idempotency key; external notifiers should
deduplicate retries. A notice does not create an approval, run work, change the
child, or release a dependency.

## Limit the child start window

Set `childPlanLimits.startBefore` to an absolute RFC 3339 timestamp with a
timezone. The WorkPlugin sets the outer cutoff; a decision policy may set an
earlier one, never later. A plan persists the effective UTC timestamp for its
input version. At the timestamp itself and afterward, it cannot reserve or hand
off a new attempt, including queued rework. A reservation that was proven
unexposed is retired without charging a start. Already exposed or uncertain
work is still reconciled and can return results; expiry is not cancellation or
completion.

Inspect `childPlans[].limits.startBefore`, `childPlans[].startWindowClosed`
and the `start_window_closed` child blocker. An eligible current review can
still request a human decision. A start grant cannot extend or revive this
cutoff. Omitting the cutoff preserves existing behavior.

## Prefer ready children within one plan

An optional WorkPlugin method, `rankReadyChildren(ctx)`, can return
`{ order: ["critical-child"], reason: "Unblocks verification" }`. Keep it
synchronous, pure and fast. The snapshot includes the current parent plan
version, child statuses, verification and blockers, effective limits and
remaining starts, and the already-ready keys to choose from.

The preference replaces only ready positions for that same plan in the
existing queue. Unlisted children remain eligible. Invalid or duplicate keys
and callback errors use the original order. If a preferred child has been
selected at least twice more than another ready candidate, the Router gives
the less-served candidate a turn. If there is no matching Worker for a
candidate, later candidates still get checked. The callback does not change
dependencies, scope, approvals, verification, deadlines, budgets, Worker
matching, or previously assigned Attempts.

SQLite records why it selected a child in the same transaction as the
reservation. The child and parent task queries show `lastDispatchChoice` for
each child (the selected Attempt, preferred keys, decision mode and reason).
It records the selection, not acknowledgement or successful execution. A custom
Store without the selection audit capability keeps existing FIFO behavior.

## Read current advice before starting an attempt

A Router WorkPlugin can optionally implement `getAttemptAdvice(context, signal)`
to return a short list of plain-text notes. An adapter can call
`await callbacks.readAttemptAdvice?.()` in `startAttempt`, immediately before
starting its external work. No lookup happens unless the adapter asks. An
HTTP Worker can instead call
`GET /api/v1/workers/<workerId>/tasks/<taskId>/attempts/<attemptId>/advice?inputVersion=<version>`
using the same Router bearer as its existing Worker traffic.

The Router builds context from the actual assignment rather than a client's
lookup parameters. The GET binds the Worker, task, Attempt and current input
version, and rechecks that binding before replying. It accepts a handed-off
assignment before Worker acceptance, or a still-running attempt at the acknowledged
input version. A cancelled, historical or not-yet-reconciled assignment is not
eligible. The response includes both requested and dispatched versions. It is
not cacheable. Missing hooks return `not_configured`; bad data, timeouts or
plugin failures return `unavailable` without internal errors or advice. The
adapter helper returns null if it cannot retrieve a valid bound response.
The Router caps responses at 16 notes and 16 KiB of serialized note data.

The existing Router bearer is a shared trust boundary, not an identity
credential unique to each Worker; deploy only with trusted Workers and trusted
plugins. Return only non-secret advice appropriate for the assigned Worker.
Advice is never a permission grant, approval, verification evidence or a
task input update. The lookup does not schedule or consume a start.

For an opt-in read-only **host authorization recheck** before a Worker starts
its first external operation (no execution handle yet), see
[Pre-Start Host Authorization Recheck](pre-start-authorization.md).

### Results that arrive after failure

A confirmed `FAILED` Attempt stays failed. If its first result arrives late,
or failure is recorded while the plugin is verifying the result, Router
rejects the report and retains the inbound message for audit. It does not
record that message as the Attempt result, change the failure, or release
dependent children. The same applies to ordinary tasks. Replaying an already
recorded successful result does not change the outcome.

The explicit reconcile endpoint can recover an unresolved `UNKNOWN`,
`NEEDS_RECONCILE`, or `DISPATCHING` Attempt. Re-verification operates on a
result already accepted for a `VERIFYING` task (or returns a previously
verified result idempotently). Neither endpoint can turn a confirmed failure
into completion. An authorized retry is a new Attempt under the existing
limits; a late callback for the old Attempt cannot take its place.

### Optional recovery from an immutable delivered result

A deployment can opt in to two separate operator actions. Keep the feature off
unless an independent provider integration can confirm a successful delivery
and a decode-only handoff failure for the same external execution. For the CLI,
set both `AXON_RECOVERY_OPERATOR_ID` and `AXON_RECOVERY_OPERATOR_TOKEN` on the
Router, not on Workers. Use a distinct, randomly generated operator credential
of at least 32 bytes over a protected transport. Programmatic servers use
`HttpWsServerOptions.resultRecovery`. The shared Worker bearer is not accepted
on the recovery routes, and the dedicated recovery credential is not accepted
as the ordinary Router bearer. The configured ID is the audit principal for
that dedicated credential; the model supports one such principal per server.

1. The Worker must already have accepted the original Attempt and registered its
   external execution handle. If decoding a delivered result fails, it can pass
   `decodeFailureReceipt` with `attempt.status/failed` (or as the optional second
   argument to SDK `reportFailed`). If the Worker restarts before reporting it,
   a queryable adapter can return the same persisted marker in a found
   `queryAttempt` reply with `querySupported: true` and `state: "failed"`.
   The Router still requires the original accepted handle and version. Include
   `externalJobId`, an immutable
   `receiptId`, `inputVersion`, and the SHA-256 of the original bytes. Use
   identifiers, never credentials or signed URLs. The Router saves the original
   failure and exact assignment and child-plan binding. The marker is an
   untrusted reference, not proof.
2. An opt-in trusted WorkPlugin implements `readDeliveredResult(binding, signal)`.
   It must independently read the same immutable result and establish both
   successful external delivery and a decode-only failure for the binding.
   Return the attested binding, original bytes and result decoded from those
   bytes, or null when proof is unavailable. Never execute or retry the external
   job in this hook. Router compares the binding and the byte digest and calls
   the regular WorkPlugin verifier. A caller cannot submit a replacement result.
3. With the operator credential, POST `{ requestId, expectedInputVersion, reason }`
   to `/api/v1/recovery/tasks/<taskId>/attempts/<attemptId>/verify`. GET the base
   path for the audit record. A transient provider failure leaves the same
   request pending; retry it with the same ID, version and reason after recovery.
   A verified record does **not** complete the task or start other work.
4. To adopt, POST `{ requestId, expectedInputVersion, verifiedSha256, reason }`
   to the same base path plus `/adopt`, where `verifiedSha256` is the verified
   receipt digest. Router checks the current assignment, task and parent plan,
   deadline, dependencies, approvals and revocations again. It preserves the
   failed Attempt and original error, recording the adopted proof separately.
   Adoption is idempotent and does not dispatch directly; eligible dependent
   work may proceed on the next normal scheduling pass under its original budget.

The old result, reconcile, and reverify paths cannot adopt a failed Attempt.
No raw receipt bytes are persisted by this recovery flow.

## Stateful rework affinity and prior attempt binding

By default (`reworkPolicy` omitted or `{ affinity: "none" }`), rework uses standard capability-based scheduling across all eligible online Workers. A WorkPlugin may opt in per task (`TaskPlan.reworkPolicy = { affinity: "same_worker" }`) or per child (`ChildTaskSpec.reworkPolicy = { affinity: "same_worker" }`, inherited by descendants unless overridden; disallowed on `kind: "planning"` nodes) when the external runtime stores session state in Worker-local persistent storage.

- When `rework` triggers with `affinity: "same_worker"`, Router resolves the trusted completed prior `AttemptRecord` from SQLite (never from `TaskPacket.context`, `executionHandle`, or worker-reported `metadata`), records a durable Router-owned rework binding (`reworkBinding`), and pins the rework Attempt to that `workerId` with `TaskPacket.priorAttempt = { attemptId, workerId, inputVersion }`.
- If the pinned Worker is busy (`pinned_worker_busy`), offline (`pinned_worker_offline`), or missing required capabilities (`pinned_worker_incompatible`), Router keeps the task queued in `OPEN` (`dispatchWait`), consumes neither a start budget nor a concurrency slot, and does not spill over to another Worker. Once the pinned Worker becomes free, Router dispatches the pinned Attempt exactly once.
- If task authorization or input constraints change while waiting (`pinned_rework_authorization_changed` or `pinned_rework_input_changed`), Router halts automatic dispatch until resolved.
- When a pinned Worker is permanently unavailable or has lost local state, an operator can call `POST /api/v1/tasks/:taskId/rebind` (or `axon task rebind`) with CAS guards (`expectedInputVersion`, `expectedPriorAttemptId`) and `idempotencyKey` to either `release_worker_pin` (allowing fresh dispatch without `priorAttempt` on any eligible Worker) or `reconfirm_same_worker` (re-confirming revised input/constraints on the pinned Worker), subject to all existing approvals, revocations, child deadlines, and budgets.

## Bound autonomous rework decisions

A trusted WorkPlugin can opt into deterministic, per-goal rework ceilings
through its initial TaskPlan:

```typescript
reworkPolicy: {
  affinity: "none",
  maxReworks: 2,
  reworkBefore: "2026-03-01T01:00:00.000Z",
}
```

Either ceiling can be omitted. `maxReworks` counts accepted `rework`
proposals for that task ID, including across input revisions. A child
inherits the parent's ceilings unless its own policy tightens them; each
child has its own counter, not a share of a subtree pool. Use existing
`childPlanLimits.maxStarts` when the entire subtree needs a shared dispatch
budget. Legacy rework behavior is unchanged if neither ceiling is set.

Duplicate, rejected and stale proposals do not consume the budget. Acceptance
is persisted with the decision audit and goal transition in the same
transaction. The exclusive cutoff is checked again when accepting an async
proposal. This is a deadline for accepting new rework, not a cancellation or
handoff deadline for already accepted work. Unknown execution or outstanding
reconciliation blocks new budgeted rework without cancelling work in flight.
Existing authorization, verification, child-plan limits and approval still
apply. This does not budget model calls or general-purpose policy actions.

Task inspection and the DecisionPolicy context expose `reworkBudget` with
`used`, `remaining` (`null` if there is no count limit), the optional cutoff,
and current budget blockers. A DecisionPolicy can use those blockers to wait,
notify, or record a no-op; it cannot raise the limits through a proposal.

## Budget decision calls for a goal tree

A trusted root WorkPlugin can also set
`continuation: { executor: "review-recovery", maxCalls: 4, decideBefore: "2026-03-01T01:00:00.000Z" }`
on its initial TaskPlan, and register the named executor with
`registerContinuationExecutor`. This is opt-in. It evaluates authoritative
rejected/needs-review root results and existing independently accepted child
review events, not generic heartbeat, timer or user directive events.
Without `continuation`, the existing DecisionPolicy runs as before.

Each executor gets a frozen view of the current task/result, independent
verification reasons, and supported actions; it does not receive the Router,
Worker, generic task context, approval credentials, or tools. Return a
structured `rework` or `noop` with the expected input version. Rework is a
proposal subject to the existing authorization, review, dispatch and rework
budget checks; it cannot approve, verify, complete, or change task scope.
An executor is a trusted plugin that must not have side effects. The limit
counts AXON-mediated invocations, not hidden calls from arbitrary plugin code.

The configured root and all its descendants share one lifetime call allowance;
creating or revising child plans does not replenish it. An invocation is
debited in SQLite before the callback receives its stable `requestId`.
A saved proposal can be applied on recovery without executing the callback
again. If a process stops after reservation and before recording a proposal,
an outstanding invocation is not retried. After its invocation window it is
marked as reconciliation pending with an audited indeterminate result; the
reservation still counts. A separate review of the same task and result
snapshot cannot start a second unresolved invocation. Task inspection includes
the shared `continuationBudget` usage, deadline, and `reconcilePending` count.
Persisted indeterminate calls are not silently reset or treated as finished.
When a worker attempt is unknown, use the existing worker query/evidence
reconciliation instead of requesting a new continuation.

Both claim and apply check an exclusive deadline. Elapsed process time and a
persisted observed-clock high-water prevent clock rollback reopening an
observed expiry. Time spent offline relies on the host UTC clock. The executor
is not called for unresolved, stale, approval-blocked, or exhausted
continuation work, and an async proposal cannot apply against replaced
verification evidence. This does not add a Goal Owner runtime or an arbiter.

### Strategy switching and stalled work

To enable bounded strategy choice, add a trusted configuration like:

```typescript
strategy: {
  initial: "collect",
  allowed: ["collect", "cross-check"],
  maxStalledReworks: 2,
}
```

This lives inside the existing `continuation` TaskPlan policy, not a Worker
result, review comment, or executor proposal. The read-only executor may
supply `strategyId` on rework to choose the current strategy or switch to an
untried allowlisted strategy. The strategy is only a label for the way
existing rework is performed, not a credential, phase, tool grant, or
verification. Its choice appears in the durable rework audit, and selection
and the existing task update commit together. Children inherit the
allowlist and the shared call/deadline ceilings; their strategy histories
and stalled counts are separate.

Independent WorkPlugin verifiers may return
`continuationProgress: { evidenceKeys: ["ci:accepted-run"], findingKeys: ["failure:stale-input"] }`
on a rejected or needs-review result. These are compact stable semantic IDs
for evidence the verifier accepted or findings it independently established.
Do not encode timestamps, worker attempt IDs, raw text, or arbitrary
summaries. Without this field, progress is conservatively unchanged. Worker
conclusions, event IDs, elapsed time, revisions, and changing strategies
alone never renew the allowance. Keys already observed for the goal do not
renew it if they disappear and return. An explicit root result re-verification
can wake a stalled goal only if it independently adds a previously unseen key.
The exact persisted result and verification are bound to that wake; reordering
or repeating the same checks creates no new call. Child results keep their
existing independent review event mechanism.

The Router checks the bound before invoking the executor and checks again
before applying a proposal. A newly observed verifier key starts a fresh
stall window; reworks without such a key spend one stalled round. At the
configured bound, the Router audits the stall without another call or
dispatch. An explicit no-op also waits for new verified progress without
arming a timer. The overall root call allowance, deadline, independent
verification, approvals, and unknown-execution reconciliation still apply.
Without the optional strategy configuration, the prior continuation
behavior is unchanged.

### Local rounds and recovery advice

Optionally set a positive `strategy.maxLocalReworks` to cap the accepted rework rounds
for each allowed strategy **within each goal's verified-progress window**.
Omitting it keeps the earlier behavior. This cap is distinct from the total
`reworkPolicy.maxReworks`, the root tree's `continuation.maxCalls` and
deadline, and the goal's `maxStalledReworks`. A stall bound that has already
run out remains a stop, not permission to try another strategy.

For example, give `collect` and `cross-check` a local cap of one each and
set a higher total limit. If one `collect` round is insufficient and the
total limits and approvals permit more work, the executor receives
`available: ["cross-check"]`. It can suggest an explicit switch with
read-only rework instructions to supplement evidence, or return a no-op to
wait. Returning rework without an explicit eligible strategy does not
switch automatically. When neither is eligible, no extra call is reserved.
A switch and its existing rework action debit the existing total and one
local round atomically. Verified new evidence can reset the local counters;
attempt replay, restarts, and switching never do, and no action refunds
total rounds or calls.

Task inspection exposes local counters in `continuationBudget.strategy`
and, when work stops or waits, a structured `continuationBudget.recovery`.
This is durable, inspectable advice, not an auto-dispatched action or alert:

| Recovery action | Meaning |
| --- | --- |
| `await_verified_progress` | Explicit no-op, stall, or no eligible strategy. For a root, genuinely new independent evidence can wake via existing reverification; a child still uses accepted independent review. No retry timer is created. |
| `review_goal` | A total budget or deadline has stopped this goal. Review whether to leave it stopped or authorize separate work. No limit is raised in place. |
| `reconcile_worker_execution` | Inspect the referenced attempt through the existing worker query/evidence reconciliation path; do not launch a replacement blindly. |
| `inspect_indeterminate_call` | The referenced executor invocation is unresolved; inspecting it does not repeat it or mark it complete. |
| `review_existing_permissions` | Check the existing approval or permission gate; the continuation executor cannot authorize or change it. |

Only a currently applicable recovery is surfaced. It is replaced by a later
authoritative disposition, and accepted rework clears it. This path creates
no user notification, parent/owner arbitration, additional permission, or
quota expansion.

## Opt-in owner review advice

An embedding Router host may register a verifier module and an owner executor
module with separate explicit `PluginRegistry.use(plugin, { goalPrincipal:
{ principalId, revision } })` assignments. The host supplies a stable
administrative identity and pins its revision; neither plugin display names
nor data on an incoming event or Worker result can supply this identity.
The legacy plugin loader never assigns one. Trusted names and exact callbacks
cannot be silently replaced or registered under another trusted alias. A
rejected host-principal install publishes none of its staged registrations;
its callback cannot replace existing sources, policies, or notifiers on error.

A trusted WorkPlugin may opt its initial TaskPlan into an immutable
`goalOwner: { executor, principalId, reviewBefore }` alongside the existing
continuation policy. Its executor must be the budgeted host-registered owner
and differ in principal from the host-registered WorkPlugin verifier. Child
plans inherit the binding; an optional child `ownerReviewBefore` may only
tighten the lease. Scope and native child-plan limits still apply. There is
no new identity or approval endpoint. The host must configure actual
independent administrative roles. Distinct names, shared bearer access,
Worker IDs, or this in-process facility do **not** prove independent external
people or organizations. Do not load untrusted in-process code.

When ordinary Worker result ingestion commits a rejected/needs-review
verdict from the bound verifier, the Router may record an internal goal
review case and wake only that goal's bound executor. The immutable case
retains the original opinion, exact attempt/result/evidence fingerprint,
goal, input version, phase, authority/ancestor generation, principal pair
and exclusive lease. Only a committed matching callback mints a case.
Legacy `axon.child_review` source labels cannot wake owner-bound goals.
By default explicit re-verification and other recovery paths do not mint
owner cases; unbound goals continue their current behavior.

### Opt-in deferred independent verification

A trusted WorkPlugin can set `goalOwner.deferredVerification: true` at
initial admission. Child goals inheriting that owner also inherit the mode
and retain their own lease and parent-generation checks. A provisional
`needs_review` persists an immutable protected snapshot (the current
goal, attempt, input version, phase, result and evidence digest, verifier
principal/revision, and review authority). It consumes no owner invocation
or rework budget and does not start owner deliberation. The verifier may
consult its own authoritative data later; it should be read-only and safely
repeatable because an interrupted lookup can be retried.

Use the existing authenticated control route
`POST /api/v1/tasks/:taskId/reverify` with only
`{ "attemptId": "...", "expectedInputVersion": 1 }`, or the equivalent
Router service method. This is a pull, not a verdict callback or a Worker
operation. The caller cannot supply evidence, a principal, or a verdict.
Only the existing bound host verifier can decide, and its registration
must still match when the Router commits. Return `needs_review` if no
final opinion is available; it leaves the stored snapshot untouched.
A verified outcome completes the task without waking the owner. A rejected
outcome can enqueue one exact owner case in the same transaction, then
uses the existing owner budget, approval, deadline and recovery gates.
An exposed child start awaiting its deferred verdict does not count as
settled for an independent parent-native stop proof. The final result
can resume that existing, separately approved parent review, but a
verified child does not open a case for its own Goal Owner.
Retry the exact current snapshot after restart; a final decision replays
without calling the verifier again. A superseded or authority-mismatched
snapshot cannot accept a late decision; this mode does not backfill
results committed before opt-in. There is no new API for externally
pushing verdicts. Generic notifications contain only status and safe
identifiers for this lane, not verdict reasons or unresolved evidence,
and the machine result journal still excludes protected goals and their
delegated tree.

A wake uses the existing durable root invocation budget, snapshot checks
and no-blind-replay recovery. Unknown Worker outcomes, approval stops,
expired leases, changed authority/evidence, and changed host registration
fail closed. A saved owned proposal can recover without another invocation.
The default result is **advice only**, visible under the owning task's
`goalOwner.latestCase`. It does not queue Worker work or consume a rework.

Trusted admission can explicitly set `goalOwner.applyAdvice: { approvalKey }`.
The exact nonblank key must already be approved on the reviewed goal when the
case is captured and remain valid. Children are advisory-only unless the
trusted root also sets `useChildApprovalGate: true`, in which case each reviewed
child must have and approve its own Router-generated child gate; the parent's
key never counts. The child prompt should communicate that it also allows
bounded rework. Grants, scope, and ordinary ancestor controls are never changed by the
owner. Missing or mismatched grants stop the action, and new approval doesn't
revive a previously captured case.

Only the Router can apply the saved proposal. It atomically consumes the case
and either queues same-goal, same-phase rework under the unchanged scope or
records a no-op wait. Rework spends one existing round and advances the goal's
input version; it cannot verify the deliverable or rewrite the original
opinion. Before Worker handoff the Router still checks the exact authority,
original result and evidence, bound principals, approved scope and deadline.
A blocked unexposed reservation is retired without replaying the owner or
refunding the round. Exposed execution remains governed by existing Worker
reconciliation. The task view marks accepted actions as `advice_applied`.
No external review label, notification, or parent escalation is part of this
application flow.

### Advisory arbitration of an owner dispute

At trusted admission, `goalOwner.arbitration: { arbiter, principalId }` can
add a separately host-registered `GoalArbiter` using
`registerGoalArbiter` and the same explicit principal/revision host mechanism.
The Router pins this callback's role and revision and requires its
administrative principal to differ from both owner and verifier. The binding
inherits with the owner lease. Worker labels, process IDs, and a shared
bearer token are not authenticated administrative principals. Deployments
that require proof of independence from the producing Worker should set
`requireWorkerPrincipal: true`; admission fails closed because this protocol
does not yet bind a Worker to such a principal. These labels do not prove
external organizations or human identities, and embedding hosts must not
load arbitrary untrusted in-process modules.

Only a current trusted owner response may add `counterevidence`, a bounded
statement citing bounded IDs offered from the exact committed attempt. This
creates one internal arbitration per case and **suppresses automatic
application** of the contested proposal even when the goal permits applying
ordinary undisputed advice. The arbiter receives a frozen view: the original
committed opinion and only explicitly cited same-attempt IDs/kinds/excerpts,
not artifact references, source locations, or other goals' context. Evidence
text is untrusted data. An arbiter can advise `uphold`,
`suggest_local_follow_up`, or `unresolved`; none executes work, approves,
verifies, changes a grant or the original verifier opinion, or escalates to a
parent. Inspect it at `goalOwner.latestCase.arbitration`.

An invocation pre-debits the existing #81 tree-wide call budget and is
limited by the same lease, current authority/approvals, and worker-recovery
state. The certified exact saved outcome can be recovered without another
call. An indeterminate invocation after a crash/timeout is not replayed.
Stale evidence, owner/adjudicator revision changes, expired cases, and
restored permissions cannot revive the prior arbitration.

### Inspect-only handoff to the actual immediate parent

A trusted initial goal can set `goalOwner.handoffUnresolved: true` only with
its independent advisory arbitration bound. A trusted child plan then opts
into each permitted edge with `ownerHandoffToParent: true`. That field never
inherits to another edge, and the root's allowance alone does not enable a
child edge. Only an exact independently arbitrated `unresolved` verdict
qualifies; a timeout, unavailable identity, stale case, or other verdict
never does.

The Router captures the actual immediate slot and its parent generation
when the child case is created, and rechecks both goals, edge and authority
when it atomically records the verdict and one handoff. There is no new
event-ingress route or privilege derived from names or supplied task IDs.
The existing parent task GET exposes current handoffs under
`goalParentHandoffs`: the exact child task/phase/version, case and attempt,
an allowlisted reason and impact, opaque same-attempt evidence IDs, and
the review deadline. It does not include either rationale, evidence source
or excerpt, approval details, or evidence from another branch. This is a
scoped *record*, not a new external authentication or per-goal API
credential. Operators with the existing Router task-read access can still
read task details across goals; the direct-parent view selects only its exact
addressed child cases and does not create a new caller ACL. The Router rechecks
the current edge, generation, principals, case, scope, and exclusive deadline
each time the parent inspects it. A
stale record remains in the durable audit but is no longer an active
handoff. Inspection can advance the persisted deadline clock, not task
state.

The handoff does not reroute the child's dispute to the root, invoke a parent
policy, queue work, amend permissions, verify, notify, or approve. Existing
parent operators can inspect it and use their already-authorized procedures.
A further handoff needs a separately permitted immediate edge **and the
parent's own independently reviewed unresolved case**. A root with no parent
keeps the same inspect-only arbitration status. Automatic parent-local
processing and an explicitly configured, deduplicated root user-decision
request are not part of this slice.

### Optional parent-local decision

The trusted owning plan can bind an independent
`goalOwner.parentDecision: { handler, principalId, approvalKey }` registered
using `registerGoalParentDecisionHandler` under a distinct host principal.
The addressed root must already hold its exact named approval; a nested
parent must explicitly be enabled by `useChildApprovalGate: true` and hold
its own Router-generated planning approval. A child's approval, evidence
or output never counts as its parent's grant or verdict.

A single current direct handoff can invoke this read-only handler only once,
under the same persisted tree decision allowance, exact parent generation
and authority, and original lease. It receives only the minimal frozen
inbox item and the addressed parent's current ID/generation/phase. It can
record `acknowledge`, `await_local_follow_up`, or `unresolved`. The parent
can inspect the durable local outcome in `goalParentHandoffs`; expired or
superseded cases are no longer active. Crash/timeout state is not replayed.
These outcomes are parent-local decisions, not permission, Worker instructions,
independent parent evidence, or an automatic next-hop escalation. A next
hop still requires the parent's own independently reviewed case and a
separately authorized exact direct edge.

### Optional protected root decision request

An owning root may explicitly configure `goalOwner.rootDecisionNotice:
{ notifier, principalId, approvalKey }` with independently bound arbitration.
The root itself must already hold the exact named approval. The embedding host
registers one approved destination adapter through
`registerGoalDecisionNotifier` with a distinct host principal and revision.
This registration is not part of generic notifier fan-out. Direct name,
notifier-object and callback aliases to generic notifiers are rejected,
including one install containing both registrations. Independently wrapped
callbacks can still point to the same external endpoint; administrative
configuration must keep those routes separate. The Router cannot prove
endpoint independence from callback identity.

The true root alone can queue one `needs_input` notification per root input
generation, after its own current unresolved arbitration or its own current,
unresolved local decision on an addressed direct handoff. A nested parent's
local result is not promoted. The notification includes a fixed summary and
typed reason/impact, not any owner/Worker text, evidence, child IDs, grants,
or arbitrary destination. The existing outbox rechecks exact root and case
authority, the current grant, deadline, and pinned notifier at enqueue and
immediately before it hands off to the adapter.

The protected claim is a durable **at-most-once invocation**, not a guarantee
of delivery. A crash after the claim may lose the notice; the generic pending
scan excludes claimed work, and inspection reports delivery unconfirmed.
An ambiguous error or capped wait reports indeterminate and is not retried.
A notifier that has already been invoked might still deliver later; the
Router cannot retract an exposed external invocation. No generic notifier
retry rule is changed. Unconfigured roots remain inspect-only.

This sends an attention request only. No user-reply endpoint, new grant,
verification, relay, or automatic action is added. The shared Router auth
cannot authenticate an exact decision reply tied to this specific case:
until a separately authorized exact reply/decision path exists, use existing
manual operator procedures, and do not infer approval from a notification
or a reply elsewhere.

### Optional independently reviewed parent-native one-hop stop

A trusted owning plan can add a separately host-bound
`goalOwner.parentNativeReview: { verifier, principalId }`, distinct from
the owner, original verifier, arbiter, parent-local handler and protected
notifier. To enable a particular next hop, the nested planning goal's own
admitted outgoing edge must explicitly set `ownerParentStopHandoff: true`,
`ownerHandoffToParent: true`, an approval prompt, and its own finite positive
`childPlanLimits.maxStarts`. The Router's existing generated approval for
that exact planning slot explicitly describes this added purpose. It must
already be approved, still current, and contain the targeted parent's own
authorization. The root allowance, an inherited cap, a previous generic
approval, or a descendant's grant alone is not sufficient.

The only eligible fact is **that planning goal's own configured start cap
is exhausted by settled, durably exposed terminal starts**. A pending
reservation, transient concurrency pressure or someone else's cap does
not qualify. A genuine already-recorded parent-local unresolved decision
can wake the review when an authoritative immediate-child terminal result
makes that parent fact conclusive; if the result settles first, the local
decision's own commit can wake it instead. This does not bypass any #81
gate, scan ancestors or add a poller. Unsupported, ineligible, non-result
and late facts stay local.

No Worker result is fabricated for a planning node. The distinct native
verifier receives immutable parent ID/version/phase and bounded aggregate
facts about its own stop. It does not see the original child inbox ID,
opinion, instructions, evidence, details of the settled starts or sibling
data. It can only confirm, not confirm, or mark that fact indeterminate.
The same root-wide durable ledger and exclusive lease apply. Approval,
slot/gen, current admitted plan, cap, durable grants, authority and exact
provenance are rechecked before the callback and before committing a note.
Known stale uninvoked claims do not replay; unknown exposed claims also do
not replay.

A confirmed current fact yields at most one inspect-only
`goalParentNativeHandoffs` entry to the planning goal's actual immediate
parent. This view is separate from the Worker-origin inbox and contains
only the native assessment reference, source planning task/version/phase,
typed reason/impact, and deadline. It neither queues a recipient handler nor
forwards the original case. It cannot dispatch, grant, approve, notify the
root/user, or relay farther on its own. It does not change existing Router
caller ACLs. An exact user reply API and generalized recursive escalation
are not included.

### Optional root-local decision on a directly addressed native note

A root can additionally set `goalOwner.parentDecision.acceptNativeAtRoot:
true` and bind `decideNativeRoot` on the same trusted parent-local handler.
Its typed input is the addressed root's ID/generation/phase and the minimum
current confirmed native note. The ordinary parent callback and its
Worker-origin handoff input are unchanged. The Router pins both callback
identities under the same authorized host registration; it never falls back
from a missing or changed native callback to the ordinary handler.

This applies only if the note's real immediate recipient is the actual tree
root and the root's own named parent-decision approval is still valid when
the independently verified native note commits. A note that arrived while
the root was ineligible stays inspect-only; adding a grant later or returning
the root to an eligible state does not retroactively schedule its callback.
It reserves at most one
root-native local call per note under the same durable tree budget and lease.
The root decision and notice paths both recheck the native planning fact,
original authorization/generations, actual direct edge, registered roles,
exact root authority and deadline. Exposed unknown calls never replay.
A nested recipient retains the pull-only view; neither a local root decision
nor a native note can cause another hop or execute work.

Only the root's own current `unresolved` outcome can qualify for the
already guarded `rootDecisionNotice` (which has separate explicit opt-in and
authorization); acknowledgement/wait alone does not send. That request
is still one per root input generation and uses the pinned notifier and
final live delivery fence above. It contains no sender/child proof,
instructions, or evidence. There is no reply-to-authorization endpoint,
permission gain, generalized relay, or change to the existing caller ACL.

### Trusted Goal Owner modules in the Router CLI

The Router process normally loads `--plugin` modules without assigning a
Goal Owner principal. To opt in, keep an operator-owned JSON file (up to
64 KiB) with one exact triple per trusted module:

```json
[
  ["./plugins/verifier.mjs", "verification-admin", "verifier-v1"],
  ["./plugins/owner.mjs", "owner-admin", "owner-v4"]
]
```

```sh
axon router start \
  --plugin ./plugins/verifier.mjs --plugin ./plugins/owner.mjs \
  --plugin-principals ./operator-principals.json --decision-timeout-ms 5000
```

Both path lists resolve relative to the process working directory, not to
the JSON file. A trusted triple must match one explicit local
`--plugin` path (absolute or starting with `./` or `../`), after canonical
file resolution. A module not listed in a triple remains a legacy plugin.
Unknown paths, duplicate principals or bindings, duplicated module aliases
(including links to the same file), invalid identities, and competing
default/named exports for a trusted module are rejected. File identities and
bindings are checked before configured modules are imported when possible;
an invalid export can only be detected during module loading.
The programmatic equivalent is `PluginRegistry.use(plugin, { goalPrincipal })`.

A label declared by the plugin, in a task, or in a request is not authority.
The verifier and owner must use distinct host principals. Use a new revision
whenever deploying materially different trusted code or dependencies; review
state bound to the old revision cannot authorize further work after restart.
Keep the JSON, modules, code dependencies and directories under operator
control. This is host attestation of the selected local code, not package
signing, sandboxing, or an operating-system isolation boundary: all loaded
plugins execute in the Router process, including legacy modules.

`--decision-timeout-ms` accepts an integer from 1 to 30,000; the existing
default is 5,000 ms. It bounds Router policy/owner decision waits, also subject
to shorter existing review deadlines or budgets. It does not set the Worker
result verification timeout or terminate JavaScript that blocks the entire
process. An asynchronous decision that returns late gains no authority and
does not trigger a repeat dispatch.
