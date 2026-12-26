# Scoped Goal Input: internal Router embedding

This is an optional trusted-host handoff. It is not an HTTP input route,
a CLI mutation command, a model tool, a general write API, or a replacement
for read-only conversations. It is disabled unless a trusted Router
embedding host explicitly supplies scopedGoalInput.authorize. It is not yet
wired to a chat platform, public input endpoint, or model. The optional
internal composition below connects verified host metadata to that transaction.

The host must authenticate and authorize actor and conversation separately
from Router's shared bearer. Its synchronous authorize callback runs inside
the same Store transaction, both at mutation and at outbound exposure. It
must read authoritative local grants from that transactional boundary and
return literal true only for a current write grant for this goal and action.
Do not consult asynchronous remote auth or derive authority from an actor
name, model output, worker ID or task content. A Router restart without this
policy cannot replay previously guarded input.

Supply exact actor/conversation/message identity, task, input version, active
attempt, Worker and execution handle, and a trusted expiry at most five
minutes away. Clarifications additionally require the exact current
clarification request ID, timestamp and original request message ID. Older
questions without that message ID fail closed. The transaction rejects stale
or switched attempts, non-clarification prompts, awaiting or terminal task
revisions, and planning nodes. A child can only answer the exact current
clarification of a non-planning leaf with an accepted, handed-off attempt.
The host must bind the direct parent ID, parent input generation and child
key. Staging, actual egress and ACK recheck the current authoritative slot,
plan and all existing ancestor permissions, scope, dependency and approval
blockers. Substantive child writes and graph replans are denied. Existing
task/HTTP behavior is
unchanged.

The transaction records a scoped fingerprint and at most one outbox message.
A supported submission is only proposed until the exact Worker acknowledges
processed (or submitted with that negotiated granularity). Only then does a
substantive edit bump the task/attempt version or an exact clarification
clear its question. A result claiming the unaccepted future scoped version
is rejected; a Worker must acknowledge that scoped input before submitting
a result for it. A same-version clarification has no version distinction:
once a final transport handoff guard marks possible exposure, a durable exact-Attempt quarantine
also rejects that Attempt's Worker results until an accepted matching ACK.
Exposure is monotone even if one Router's synchronous send returns false:
another Router may already have handed off the same message. An
expired/revoked/negative acknowledgment does not prove the input was unseen:
retirement redacts the payload but keeps the quarantine through restart.
Only explicit existing operator recovery/supersession (such as a new Attempt)
can move work forward when no admissible ACK is possible. A never-exposed
guarded request does not quarantine an unrelated execution. This never creates a task or
attempt, reopens a task, extends a budget, grants permission, or enqueues a
fallback scheduling directive. If the Worker does not support appending, only
the receipt is recorded: no content is applied, no version is bumped and any
pending question remains. Incoming scope IDs and pending payload are stored
only in the guarded receipt store. Ordinary message rows have empty content;
only exact Worker exposure hydrates plaintext, after another guard. Ordinary
task context, queries and later assignments never receive that plaintext.
Expired/retired/acknowledged receipts logically redact their pending text.
Protect the Router SQLite/WAL/files and backups; redaction is not secure
physical erasure. Never automatically replay an unaccepted edit into a new
execution. The private receipt store
refuses new claims at 100,000 retained entries rather than forgetting
replay protection. Plan bounded operational retention before enabling at
scale; no automatic cleanup is provided in this slice.

Only the trusted embedding host can read a receipt with its exact scope.
Pending/sent is not a Worker acknowledgment: sent means handed to the
transport or included in a sync response, not applied. Received, submitted
and processed are the matching durable Worker acknowledgment stages. A
retired input may already have been exposed before revocation/completion;
the Router fences future replay but cannot undo delivery. The Worker/adapter
must handle crashes and replay with its own stable-message idempotency.
`WorkerClient` exposes the Router `attempt.append_input` envelope's
`messageId` as the SDK-owned, non-writable, non-configurable
`AppendInputPayload.deliveryId` own property (optional on manual/test literals
and narrowed to required via `DeliveredAppendInputPayload`, while leaving
legacy `AppendInputPayload` fields constructible, mutable, and directly
callable on `WorkerAdapter.appendInput` for backward compatibility). Each
outbound delivery gets a distinct `deliveryId`
(even when content is identical), unacknowledged redeliveries and Worker
restarts before `seenInbound` is persisted preserve that same `deliveryId`, and
the token is opaque (never derived from plaintext, actor ID, conversation ID, or
ingress secrets). Adapters cannot alter `deliveryId`, forge protocol ACKs, or
expand permissions through it. Completed-message deduplication in `WorkerClient`
(`seenInbound`) remains unchanged, and adapters without `supportsAppendInput`
still never have `appendInput` invoked.
The originally authorized Worker must not echo scoped plaintext through
other result/status/log channels; the Router does not sanitize arbitrary Worker
reports. This API does not promise exactly-once external side effects.

## Optional model-neutral composition

The internal embedding helper submitVerifiedConversationInput accepts
verified ingress binding, stable message ID and expiry, independently
authorized intent (revision or clarification), and the user's exact input.
An optional structured proposal can select only a visible exact title or
a numbered item from an exact already-delivered overview. The model must
not supply actor IDs, a write intent/grant, rewritten input text, or quote
metadata. Restrict the resolver inputs to the already-authenticated channel.
Unknown/hidden targets produce the same result; duplicate visible titles
require clarification. There is no default target or recent-task fallback.

The application can reuse the #104 conversation journal for a confirmed
overview reply ID from verified transport metadata. The helper only matches
candidate IDs against that stored scoped reference; the journal does not
expose a general goal lookup. For clarification, the host must separately
resolve the original question reply to trusted metadata containing the task,
input version, attempt, Worker, execution handle, and exact question
identity. A quote that no longer matches the visible current question does
not write, and an additional selector cannot redirect the quote.

Example composition (internal core embedding, not an HTTP example):

```ts
const result = submitVerifiedConversationInput(verifiedInput, { previous: 2 }, {
  journal: readOnlyConversationJournal,
  readVisible: readCurrentAuthorizedCandidateCards,
  append: (command) => router.appendScopedGoalInput(command),
});
```

The callback names are host-defined. The final Router transaction checks
current local write authority, task versions and execution again after
resolution. Reuse the original message and target binding on a retry;
readScopedGoalInputReceipt checks progress without submitting another
append. If authorization or exact content changes, nothing is silently
redirected. The read-only conversation SDK does not call this helper or
grant a path to it. No new host credentials are required
for composition, but an embedding without existing trustworthy scoped
grants and quote metadata must leave the capability disabled.

## Installed CLI adapter

In an installed AXON Router, the operator can explicitly opt in by selecting
one local, regular JavaScript module:

```sh
axon router start --scoped-input-adapter ./my-operator-adapter.mjs
```

The default export implements ScopedInputAdapter from axon/sdk; the
defineScopedInputAdapter helper is a type helper, not authority. This is a
separate explicit opt-in, not implied by ordinary plugin loading, a goal
principal/revision binding, a task label, or an environment variable. The
adapter is trusted in-process code, not sandboxed. Protect the file and any
dependencies under operator control.

The adapter supplies its existing read-only conversation journal, its
current authorized visible candidates, and its synchronous same-Store
authorization callback. connect receives only a frozen scoped submit and
scoped receipt handle plus a shutdown signal, not the Router, database or
raw append function. Complete local authority hydration before connect
returns. Router recovery and listening begin only afterward, and the handles
are disabled until the listener is live. On shutdown, the CLI first disables
new scoped calls and stops serving Workers before signalling adapter teardown.
This lets a pending receipt wait during initialization without treating an
uninitialized grant table as permanent revocation. On a restart it also
waits while the exact same authorized attempt/handle is reconciling: only
confirmed current state can replay the existing stable outbound message. This option adds no network listener, endpoint, token
or authorization mechanism. Implementations that do not already have
trustworthy local grants and verified ingress/quote metadata must not turn
it on.
