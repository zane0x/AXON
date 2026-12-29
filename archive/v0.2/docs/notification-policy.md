# Actionable notification decisions

AXON separates operational diagnostics from user notifications. By default, existing
notifier behavior is unchanged. Router plugins can opt in to the actionable outbox:

```ts
import { createActionableNotificationPolicy, definePlugin } from "axon/sdk";

export default definePlugin({
  name: "actionable-notifications",
  register(ctx) {
    ctx.registerNotificationPolicy?.(createActionableNotificationPolicy({
      graceMs: 15_000,
      stallGraceMs: 30_000,
    }));
  },
});
```

Load this plugin with the Router's existing plugin configuration. It works with the
standard SQLite store and any registered notifier, without changing the worker protocol.
A custom store must opt in by implementing the optional notification-incident store.
Approvals, requests for input and result deliveries bypass this policy.

The Router waits through a configurable grace period after detecting a stall, failure,
unsupported cancellation or unknown execution. It holds notices during automatic
reconciliation. A confirmed dispatch blocker can be surfaced immediately. A healthy
heartbeat without new progress is not itself a user notification. Stale results stay
available for diagnosis but are not sent through this policy.

A case is scoped to a task, input version and phase. The first actionable alert includes
its reason, available attempt history, a recommendation and suggested next actions
(never commands or approvals); further diagnostics are kept but coalesced. A materially
worse condition can update the same case once. Confirmed progress or completion can
send one recovery update, not for cancellation or merely starting a retry. Before
sending or retrying, AXON checks the current task and its relevant observations again.
An input version or phase change supersedes older pending notices.

An unsupported cancellation is actionable while its originating attempt remains
the task's current `CANCEL_REQUESTED` attempt. A later progress report does not
confirm a stop or restart the grace period: the same alert remains eligible for
delivery or retry, including after restarting the Router. A confirmed cancellation,
terminal task or superseded attempt retires the cancellation diagnostic without
a progress-based recovery message for that signal. Delivery is rechecked before
each notifier invocation; a send already in progress cannot be recalled.

While an attempt is `CANCEL_REQUESTED`, the Router records a valid late Worker
question or `waiting` report as processed without opening or replacing a question.
An exact wire replay is acknowledged as a duplicate. A live execution reported
on reconnect also leaves the stop in place. These rules apply with or without
the actionable policy. The attempt can still report a confirmed stop or failure.

## Writing a policy

Register a synchronous, deterministic `NotificationPolicy` to decide from current
task state and the unresolved signals. The first matching registered policy wins.
Registering any policy opts diagnostic notices into the actionable outbox; if no
registered policy matches, the built-in default decides. Neither `silent` (nothing
actionable now) nor `aggregate` (wait for more evidence) sends a notice. Both retain
diagnostics and may be reevaluated as task state and time change. `escalate` requests
user attention with optional reason, recommendation and suggested actions.

## Persistence and delivery

The existing task details endpoint retains original diagnostic rows; `suppressed`
means the raw row was not delivered directly. It also shows separate actionable
outbox rows. An actionable payload carries `attention.incidentId` and stage
(`escalated`, `updated` or `recovered`). Per-notifier delivery receipts prevent a
later sink failure or Router restart from knowingly resending to a successful sink.
Update and recovery notices go only to the sinks that saw the escalation, using
stable notifier names. A missing recipient leaves an update pending until that
notifier returns or the update expires.

A process can still crash between a successful external delivery and the receipt
commit. Notifiers that support idempotency should use `payload.idempotencyKey` at
their destination. Do not derive a key from a title or replace every retry with a
new message ID.

## Worker requests for input

A Worker can specify an optional `requestId` in `requestInput`. It identifies one
question **within the originating task and attempt**, not globally or across
attempts. A new task or a retry with a new attempt can reuse the same request
ID. If omitted, the Worker SDK generates an ID. The original request ID remains
in the pending request, the notification's `details.requestId`, and the input
reply correlation. The root notification key is an opaque, deterministic hash of
the exact task/attempt/request-ID tuple in the `needs_input_v2:` namespace.
Child questions retain their existing attempt-scoped `child_input:` keys.

Repeating the exact question (kind, prompt, ordered options, including whether
options were supplied) under the same request ID and attempt adds no notification
and does not overwrite the original pending message/timestamp or reopen an
already answered question. Use a new request ID for a different question;
conflicting reuse is rejected with a recorded inbound disposition. Replaying the
same wire envelope returns its duplicate/rejected disposition, not a new input
request. No change to child clarification authority or actionable notification
policy is implied.

An upgraded Router keeps existing `needs_input:<requestId>` rows and their
payload keys/statuses intact. A legacy row deduplicates only the exact persisted
task and attempt that owns it. This preserves pending retries and avoids sending
an already handled legacy question again. A legacy row for another task/attempt
does not mask a new question. If an old collision already masked a notice for a
still-pending question, a fresh identical logical retry can create that missing
scoped notice without replacing the original pending binding. An answered or
superseded historical question is not resurrected. There is no automatic history
backfill or claim that downgrading to a legacy writer fixes its collision behavior.

Worker questions bypass the actionable policy. Before each notifier call, the
Router checks the pending question, active attempt and, for a child, the current
ancestor plan generations. Answered or replaced questions and questions from
terminal executions remain in the outbox as `suppressed`. A matching question
stays `pending` during reconciliation, an unknown execution or an unconfirmed
cancellation. Once the execution is known to be live, the Router checks again.
Root progress can leave a question pending. Resuming a child clarification
through progress clears it.

The Router cannot retract a call already in progress. If the question becomes
obsolete during that call, the Router skips remaining notifiers and retries.
Suppression does not certify what an earlier notifier received. Concurrent
flushes in one Router guard the same in-flight question. After a committed
delivery, replay and restart see the existing `sent` row. A crash before that
commit or a partial failure across sinks can still lead to a retry. Use the exact
notification `idempotencyKey`, including legacy keys, for destination deduplication.

## Ordinary verified results

Within one Router, overlapping flushes skip a verified result while its
notifiers run and recheck pending status before acting on an older snapshot.
Other results can proceed independently. Each pass visits the configured
notifiers in registration order. A failed callback leaves the row pending
for retry with the same `payload.idempotencyKey`. Keep using that key at the
destination because a partial fan-out failure or a crash before the sent
status commits can still cause a retry.

## Machine result consumers

Human notifiers still receive existing result deliveries. In particular, a verified
result keeps its normal delivery, and a rejected result is a diagnostic anomaly
that an actionable policy can suppress. Do not use human notifications as a
machine workflow trigger when suppression is enabled.

A trusted Router host can opt in to a separate, persistent SQLite result journal:

```sh
axon router start --db /path/to/axon.db --record-machine-results
axon router machine-results --db /path/to/axon.db --after 0 --limit 100
```

Poll on the Router host using its existing local database permission. No HTTP
route or plugin callback is registered. The read command is read-only and emits
a JSON page containing `events` and `nextCursor`. Start at zero, process each
event using its `eventId` as the deduplication key, and persist `nextCursor`
only after processing succeeds. Resume with that same cursor and database after
a restart. Drain additional pages until an empty page, then wait before polling
again. A failed page can be reread; effects outside AXON are not exactly-once.
Cursors are monotonic within one database and need not be contiguous; reset them
if the database is replaced or restored to an earlier copy. Use one independent
checkpoint per consumer. Embedding hosts can use `SqliteStore.machineResults.read`
with `RouterService({ ..., recordMachineResults: true })`.

Events contain only result identity (`result:<attempt>:<verdict>:v<input>`),
task and attempt IDs, input version, committed verification status
(`rejected`, `needs_review`, or `verified`), timestamp, and cursor. No result
text, evidence, artifacts, or diagnostic reasons are copied. Current ordinary
results applied from worker delivery, reconciliation, or reverification use the
same key, so an unchanged verdict is not repeated; a changed verdict has its
own key. Stale results, already processed wire replays, and protected goal-owner
trees do not enter this journal. Enabling capture does not backfill notifications
or results. Journal entries share the database's lifecycle; hosts should size
and retain its storage for their deployment.

Keep human delivery and machine processing separate: a consumer migrating to the
journal should stop using the generic notifier as a second trigger. Enabling the
journal does not grant access to evidence, change verification, or authorize
follow-up actions.
