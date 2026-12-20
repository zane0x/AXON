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
