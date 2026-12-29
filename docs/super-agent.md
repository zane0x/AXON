# One read-only Super Agent

For a working two-process setup with one validated tool, start with the
[private assistant quickstart](assistant.md). It covers two domains, process
replacement, corrections, quiet delivery and an authorized follow-up.

For a private edit that needs an explicit button click, see
[Confirm a correction](amendment.md). The example repeats the click across a Router restart.

The [catalog host](../examples/super-agent.mjs) imports only `defineSuperAgent` from
`axon/sdk`. The [driver](../examples/run-super-agent.mjs) plays two conversations
over a local IPC pipe. It starts the installed CLI with a temporary SQLite file
and connects a real Worker in another process. No model or credentials are needed.

From a checkout, install dependencies, build and run the example.

```sh
pnpm install --frozen-lockfile
pnpm build
node examples/run-super-agent.mjs
```

With the built tarball installed as `axon` in a consumer, run the shipped files directly.

```sh
node node_modules/axon/examples/run-super-agent.mjs
EXTRA_BOOK=yes node node_modules/axon/examples/run-super-agent.mjs
```

```text
desk < list
desk > Which color?
shelf < red
shelf > Clay
Fresh Router and Worker. One question still waiting after 1600 ms.
desk < blue
desk > Rivers, Sky
One catalog read, one resume.
Verified v2 on the original attempt. Replay produced no extra reply.
```

The second run adds one row to the catalog. The blue report becomes
`Lakes, Rivers, Sky`. Both runs check the task, original attempt, processed
acknowledgement, stored text artifact and number of replies. The driver removes
its temporary database on exit.

## Separate the Router and Worker

Run the [synthetic driver](../examples/run-private.mjs) with a production install.

```sh
node node_modules/axon/examples/run-private.mjs
```

The application consists of two modules. Both import from `axon/sdk`.

- The [Router module](../examples/private-host.mjs) exports
  `defineSuperAgentHost({ name, execution, source, durableIntake, ownership,
  readPolicy, conversation, memory, authorize, deliver, verify })` as its default.
  Pass that file to `axon router start --super-agent`. It owns the authenticated
  transport, current grants, destination checks and independent reference data.
- The [Worker module](../examples/private-worker.mjs) calls
  `defineSuperAgentWorker({ name, scope, revision, planner, execute, continuation, memory })`.
  Call the returned factory with `{ workerId, routerUrl, authToken }` and
  `await worker.connect()`. Only this module needs the file reader. The Router
  schedules compatible work. Neither module imports the other.

Use the same name and memory limits on both sides. The Router's
`execution: { revision: "v1", continuation: "c1" }` matches the Worker's
`revision: "v1"` and `continuation.revision: "c1"`. Omit both continuation
settings for a live-only question. Supply a Worker planner unless the Router
supplies a synchronous `plan`. Change the execution revision for incompatible
planner, executor or domain changes and the continuation revision for changes
to saved data or resume behavior. The scoped resource also pins planning mode,
memory limits and repair support. A mismatched Worker cannot consume the
assignment or parse the checkpoint. Replacing a waiting Worker requires
the same Worker ID and contract. Keep the Router database and source identity.

### Let the Router prove private ownership

Set `ownership: "router"` with `durableIntake` for a single authenticated
human's private, read-only requests. This also works with the combined
`defineSuperAgent`. Authenticate every message, including its conversation
and any quoted delivery ID. Check live membership in `isMember`. In this mode
`readPolicy` receives the local `conversationRef` so it can look up the caller's
actual scope and current policy revision. Omit `workBinding`. The application
needs no task map, including on the first input with memory enabled.

The Router matches the original inbox request, scoped event, destination,
subscriptions, task and attempt under current authorization. A proposal or
a task ID cannot establish ownership. Expiry, cancellation, transfer,
conflicting evidence, changed grants and explicit denials (including
`workBinding: null`) block use. A verified completed report can still be
delivered or read under current access. It never reopens the task.
Keep explicit bindings for external ownership and single-source repair. For
split execution with `followUpRejected`, set `repair: true` on the Worker.
Without the ownership option, existing binding requirements still apply.

The driver gives one reader two rooms. Each Worker reads a different
`catalog.txt`. An obsolete Worker stays idle. After replacing the Router and
Workers and changing a file, the desk answer still selects `Sky` from saved
state. The other room loses membership and can neither see progress nor
answer. The driver checks both module guards, two plans, two reads, one
resume and one verified result. Replays produce no additional delivery.

**Isolation limits.** The driver trusts its local IPC parent. Fresh processes,
minimal environments and separate working directories prevent accidental
dependency sharing. They provide no OS sandbox. The resource label selects
a contract and authenticates nobody. Treat holders of the shared Router
token as trusted. Enforce actual file, network and service access in the
host environment. Keep secrets out of job data and checkpoints, which can
be persisted by the Router.

## Supply the domain and transport

The combined entry point below uses explicit grants.

```js
import { defineSuperAgent } from "axon/sdk";

export default defineSuperAgent({
  name: "catalog-reader", source, readPolicy, assessor,
  plan, execute, verify, authorize, deliver, receipt,
});
```

Start the Router with `AXON_TOKEN` set securely in both processes. Use a dedicated
allowlisted Worker. The CLI loads the trusted local module only when explicitly selected.

```sh
axon router start --db ./catalog.db --allow-worker catalog-worker --super-agent ./agent.mjs
```

In the Worker process, import the same definition. Loading it does not start any listeners.

```js
import agent from "./agent.mjs";
const worker = agent.worker({
  routerUrl: "http://127.0.0.1:8787", workerId: "catalog-worker",
  authToken: process.env.AXON_TOKEN,
});
await worker.connect();
```

- **Source** supplies a stable kind, instance ID, self actor, one authenticated principal
  and a revision. In `source.start(receive)`, authenticate the sender and recipient
  before calling `receive({ id, occurredAt, principal, conversationRef, text, kind })`.
  Use an ISO timestamp, an immutable message ID and a private conversation reference.
  For a `correction`, include `replyTo` with the original local request ID. The
  source owns cursors and replay. Rotate its revision when identity or addressing changes.
- **Global routing** uses one shared intake per channel, canonical scoped keys and
  the Router's durable subscription. `request` can start work. A passive
  `observation` stays quiet. The optional bounded assessor can select a permitted
  scope and summarize the request. It cannot choose a task, recipient or permissions.
- **Policy** supplies a synchronous, repeatable `readPolicy(query)`. For a correction,
  explicitly attest a live `workBinding` including the exact task ID, local work key,
  open status, ownership, scope and policy revision in the final policy snapshot.
  The Router checks the original conversation and task independently. A missing or
  changed grant withholds work. A policy check is a point-in-time decision. Enforce
  resource access at the actual read as well.
- **Synchronous planning** gets the original request text, summary and admitted scope.
  Return a goal with 1–12 steps of up to 500 characters each. AXON supplies the
  read-only assignment, runs a live pre-start check and tracks the attempt.
  `execute(job, { ask, signal })` runs the domain work and returns a text report.
  Awaiting `ask` keeps the same execution alive through a Router restart while the
  Worker stays up. A correction during computation aborts the outdated calculation
  and evaluates the new input on that attempt. Honor the signal. The adapter has
  four live slots. Cancellation signals the execution and checks for settlement.
  To survive Worker replacement
  at a question, opt into the data continuation below.
- **Independent proof** runs in the Router. `verify(job, report, signal)` must
  check the actual artifact against trusted data and the current input and return
  literal `true`. The Worker cannot assert success. Failed proof leaves the result
  unverified and prevents completion delivery. This example performs no automatic repair.
- **Private return** uses `authorize(target)` for current recipient access and
  `deliver(reply)` for transport. Resolve the opaque address only inside the host.
  Use `deliveryId` for transport deduplication. A result reply contains the verified
  text itself. An optional read-only `receipt(target)` can reconcile uncertainty.

| Evidence | What it establishes |
| --- | --- |
| Accepted request and task ID | Durable routing of that exact input |
| Accepted correction | Router committed a new input version |
| Worker `processed` acknowledgement | The execution incorporated that version |
| Verified result | Independent check passed for the current version |
| Transport `sent` | Transport attested delivery of that specific reply |

A duplicate cannot authorize work. An unknown delivery stays reserved until a
definitive receipt resolves it. Only `not_sent` permits retry. A rejected or
stale result cannot generate a verified reply.

## One private conversation

Run `node examples/run-conversation.mjs` after building. From an installed
consumer, run the same [driver](../examples/run-conversation.mjs) directly.

```sh
node node_modules/axon/examples/run-conversation.mjs
```

The [library host](../examples/conversation.mjs) uses a local CLI, a Worker
and a deterministic provider. “Hello” creates no task. “Find books” prompts
“Which topic?” A restart recovers the lost delivery receipt. “Nature” starts one
job. While the Worker waits for a shelf, “What is blocked?” reports the phase
and the question. With two jobs waiting, the reader picks a numbered entry.
Answering the original questions returns “Rivers, Sky” and “1” after verification.
The driver checks replay, a stale answer, another room and revoked membership.

Add `conversation` and `durableIntake` to the same `defineSuperAgent` call.
Omit `assessor` when using this option. Keep the existing source, policy,
planning, execution, verification and private return callbacks.

```ts
conversation: {
  name: "library-v1",
  replies: { hello: "Hello! I can list or count library books." },
  questions: { topic: "Which topic?" },
  propose: (view, signal) => provider.propose(view, signal),
  authorize, deliver, receipt,
},
```

Only forward the `AgentConversationView` to a model. It includes the current
`text`, `permittedScopes` and `openCandidateCount`. A confirmed quote may add
`clarification: { request, question }` or `selectionCount`. Task IDs, addresses,
work history, results and Worker prompts stay inside the trusted host. Passive
observations stay silent. Return one strict `AgentConversationProposal`.

| Proposal | What the Router does |
| --- | --- |
| `{ kind: "reply", key }` | Send a localized string from `replies`. |
| `{ kind: "reply", answer }` | Require a synchronous, repeatable `conversation.checkAnswer(text, answer)` to return literal `true` using trusted data. Omit this check to disable free text. Reserve it for general answers unrelated to work. |
| `{ kind: "clarify", key }` | Ask one question from `questions` before admission. |
| `{ kind: "progress", position? }` | Render current work. Only a quote of a confirmed numbered list permits a one-based position. |
| `{ kind: "overview" }` | With [private overview](day.md) enabled, show current responsibilities, blockers, measured progress and verified results in this room. |
| `{ kind: "delegate", scope, summary }` | Recheck the permitted scope and enter the ordinary admission gate. Only the independent verifier can establish success. |

Keep templates and checked answers within 450 characters. Change `name` if
the provider or the meaning of a key changes. Progress requires a current owner
binding even for v1. Supply `workBinding` unless using Router ownership. The Router filters by source, principal,
revision and conversation. It only repeats a live question with a matching
`sent` receipt. Multiple candidates produce a `choose` reply with up to 20
numbered titles. With an asynchronous planner the label comes from the
admitted summary, limited to one plain-text line of up to 64 characters.
Larger sets are withheld. A stale selection cannot slide to a different task.

Set `conversation.language` to `"zh-CN"` for Simplified Chinese progress
and overview text. Set `attention.language` independently for digest headings.
Both default to `"en"`. Application titles, prompts and conclusions keep their
original language.

Use `source.start(receive, inbox)` for the whole exchange. For a quoted reply,
send a `request` with `inReplyTo` set to the confirmed `deliveryId` from
authenticated transport metadata. Never derive it from the user's text.

- The first valid answer to a clarification consumes that reference. It needs
  a fresh `delegate` proposal. Its local ID becomes the work key. The original
  request, a newline and the answer form `job.request` (up to 4,000 UTF-16
  code units combined). `plan`, `planner`, `execute` and `verify` also receive
  `clarification: { request, answer }` with both exact strings.
- By default a quote of a live Worker clarification goes straight to that
  attempt without a proposal. Enable [withdrawal](#withdraw-one-private-request)
  to hold ambiguous replies for confirmation. Existing `correction` messages with a
  source-local `replyTo` retain their behavior. Progress checks never answer
  a Worker. This option supports one pre-admission clarification, with no
  cross-source linking, revision of completed work or long-term memory.

Share the private transport functions as in the example. Check membership
again at send time and deduplicate by `deliveryId`. Only `sent` confirms a
reference. Only `not_sent` permits another delivery. Startup or exact replay
can probe an uncertain `conversation.receipt(target)` at most three times,
first immediately, then after 5 and 30 seconds. To recover an interrupted
proposal, optionally supply a trusted read-only `conversation.reconcile(message,
signal)` returning the exact previous proposal or `"unknown"`. This has a
separate three-check budget. Each asynchronous call has a five-second deadline.
`inbox.lookup` triggers neither proposal nor transport.

The Router shares its SQLite connection with the scoped conversation journal.
References last at most 24 hours, subject to the intake TTL, current access
and journal capacity (100 per scope, 5,000 total). The inbox retains plaintext
inputs. Protect the database and use a stable source identity across restarts.

## Withdraw one private request

The [title example](../examples/run-withdraw.mjs) uses an installed
[Router host](../examples/withdraw-host.mjs) and
[Worker](../examples/withdraw-worker.mjs). Run it without an external service.

```sh
node node_modules/axon/examples/run-withdraw.mjs
```

Enable `withdrawal` on the host together with `ownership: "router"`,
`durableIntake` and `conversation`. Keep these settings across restarts.
Use a new conversation provider name if the meaning of the buttons changes.
For a free-text title any words might be an answer, so the example always
offers a choice before passing a quoted reply to a Worker.

```js
withdrawal: {
  classifyReply(text, prompt) { return "confirm"; }
}
```

A trusted, deterministic domain check can also return `"answer"` to release
an unambiguous reply immediately. Neither a proposal nor the classifier can
withdraw work. Leave this option off to keep the usual quoted-answer behavior.

In `source.start(receive, inbox)`, authenticate the sender, room, action and
reference in the channel. A button click has a fresh immutable source ID and
timestamp. Bind the two buttons to the private `kind: "confirm"` reply's
`deliveryId`. Render it in the thread of `questionDeliveryId`, the exact
question that was quoted. Send only the chosen action, without text.

```js
// Inside the authenticated withdrawal button handler
const action = { kind: "withdraw", id, occurredAt, principal, conversationRef, inReplyTo: deliveryId };
const receipt = await receive(action);
const latest = await inbox.lookup(action);
```

- A clear channel action can also withdraw by `inReplyTo` on the original
  confirmed live question, or by `replyTo` on the original local request ID.
  Use exactly one reference. Never take a task ID or action from message text.
- A typed `kind: "answer"` requires the current confirmed choice. It submits
  the held words exactly once on the original attempt. A newer choice for
  the same question supersedes an older one. Uncertain delivery, stale input,
  expiry, revocation and a different conversation all block selection.
- Only an `accepted` or exact `duplicate` receipt with a `withdrawal` field
  attests withdrawal. Reuse the same authenticated event for lookup. The
  source can display the following states privately. Lookup never sends
  another cancellation.

| `withdrawal` | Meaning |
| --- | --- |
| `pending` | Withdrawal accepted. AXON blocks new work and delivery. Execution may still be running. |
| `stopped` | No attempt started, or the matching Worker confirmed cancellation by ACK or fresh query. For `reason: "report_withdrawn"` the work already finished and the unsent report was withheld. |
| `unknown` | Withdrawal remains in force. Evidence is missing or inconclusive, including a replacement Worker reporting no execution. |

The Router commits the withdrawal with the existing cancellation outbox.
Questions, appends, restoration, results and digests check the fence.
A held result retains its verified artifact. Already sent or uncertain
transport effects cannot be recalled. A crash during a confirmation or
answer can leave an uncertain receipt. Never retry it under a new identity
as a substitute for proof.

The Worker aborts parked waits and signals callbacks. It counts unsettled
callbacks, including superseded executions. The supervisor can make up to
three follow-up queries after a pending acknowledgement. Reconnection can
also provide fresh evidence. A stop only covers the tracked execution.
It cannot preempt blocking code, terminate detached work or undo I/O.
Keep Worker credentials and channel controls trusted.

The driver withdraws a queued request, then replaces both processes with
two saved questions. It withdraws Shelf B and uses “Please Stop This One”
as Shelf A's title. It checks two plans, two starts, one resume, one title
and one verified reply. Separate checks cover a delayed planner, a callback
that ignores abort and an undelivered digest.

## Return to one digest after an interruption

Run `node examples/run-digest.mjs` after building, or run the installed
[driver](../examples/run-digest.mjs) in a consumer.

```sh
node node_modules/axon/examples/run-digest.mjs
```

The [local library](../examples/digest.mjs) has four jobs and one reader
in two conversations. The driver kills the Router while an assessment
is outstanding and restarts it on the same SQLite file. Its synthetic
assessor remembers the decision across that interruption. While A is
busy, the reader can still answer “Which book number?” and B gets its
closing time separately. Once A is free, one numbered summary covers
the three catalog requests. The driver loses an acknowledgement, checks
the exact transport receipt and compares each full report with its
artifact, including all 799 characters of the book list. It then
revokes access and checks both lookup paths.

### Let the Router remember a request

Add these independent options to `defineSuperAgent`. Keep the ordinary
`authorize`, `deliver` and optional `receipt` for individual questions
and review requests.

```ts
durableIntake: {
  ttlMs: 600_000,
  isMember: ({ principalId, conversationRef }) => members.has(principalId, conversationRef),
  reconcile: (message, signal) => assessments.lookup(message, signal),
},
attention: {
  windowMs: 2_000, maxChars: 450,
  decide: target => busy(target) ? "hold" : "interrupt",
  deliver: digest => transport.send(digest),
  receipt: digest => transport.lookup(digest.deliveryId),
},
```

With either option, `source.start(receive, inbox)` gets an `AgentInbox`
capability for that registration. Authenticate each caller in the source.
Derive `principal` and `conversationRef` from the authenticated session.
Never trust a user-supplied `verified` flag or let the caller pick an address.
Keep the capability private. It stops working when the source closes.

With `durableIntake`, the Router checks direct requests and stores their
exact input, identity, policy revision and expiry before calling an assessor.
Use a unique ID across the entire source. Changed text, time, principal or
conversation under that ID cannot start a second job. The TTL starts at
`occurredAt`. Future and expired messages are withheld. The source,
membership, policy and time must still match when resuming, reading a
receipt, dispatching or returning a report. Expiry restricts use of records.
It does not purge stored text. Protect the SQLite file accordingly.

Call `await inbox.lookup(originalMessage)` with the full original request.
This read never invokes an assessor or reconciliation callback.

| Receipt stage | Meaning |
| --- | --- |
| `received` | The input was journalled. Check the disposition for a negative decision. |
| `uncertain` | The previous outcome lacks proof. A duplicate cannot authorize a fresh assessment. |
| `replied` | The private conversation transport confirmed this `deliveryId`. No task was admitted by this reply. |
| `routed` | Both event keys and the original task binding match. `taskId` identifies that task. |

Recovery makes one pass over unfinished inputs at startup. A held assessment
does not block a new message. Before the first assessor call the Router commits
its intention. After a crash in that gap, even a call that never reached the
assessor needs reconciliation. The optional read-only `reconcile` must return
the exact previously recorded proposal or `"unknown"`. A saved proposal
passes through current admission checks again. Use a pure synchronous
`plan` because routing a pending event can run it again. Each uncertain
assessment has at most three read-only checks across startups and explicit
redeliveries, with a five-second deadline per check. Missing proof leaves it
uncertain for operator investigation. There is no background model polling.

Plain observations remain quiet. Corrections still target an existing live
task through `replyTo`. Without durable intake the source retains its normal
replay responsibility. Keep the same opt-ins, source identity, revisions and
agent definition when reopening work.

### Choose which results interrupt

For a reader who explicitly requests one later notice, see
[a private availability alert](alerts.md). It uses the same attention
policy and transport, including a hold across Router replacement.

`attention.decide(target)` is a synchronous, repeatable policy over individually
verified results. Each result requires current ownership, including v1.
Supply `workBinding` unless using Router ownership. The Router checks it again after asynchronous
authorization. Continue to enforce recipient access at transport time.

| Decision | Behavior |
| --- | --- |
| `silent` | Suppress the notice and withhold the report from this capability. |
| `available` | Allow a private read without sending anything. |
| `hold` | Leave the report readable and reconsider it on later flushes. |
| `interrupt` | Bundle ready reports for that exact source, principal, revision and conversation. |

In a private conversation, an authenticated human turn takes priority over
background digests. If the user becomes available during a progress reply,
the Router waits for every overlapping turn and its live reply transport to
settle. Other rooms and sources continue independently. A flush rechecks the
room after asynchronous authorization, immediately before reserving a digest.
This does not cancel a send that has already crossed the transport boundary.

A flush can send once the oldest eligible result has waited `windowMs`
(0–60000). The CLI uses the existing supervisor every 500 ms in attention
mode. Embedders can set `supervisorIntervalMs` or call
`router.flushPendingNotifications()` when due and when a recipient returns.
Questions and review requests bypass grouping. The summary limit of
64–4000 Unicode code points applies to displayed summaries. Structured
prompts, options, review details and stored reports stay intact.

Use `digest.summary` as plain text and attach a private action for each
`digest.items` entry, even when only a subset fits the preview. For a
selected item or a previously routed task, call the following in the source.

```ts
const report = await inbox.report({ principal, conversationRef, taskId });
if (report) showFullText(report.conclusion);
```

The Router checks the current verified version, the original artifact and
recipient access. A missing or unauthorized report returns `undefined`.
The report includes the individual `deliveryId`, the group `digestId` when
reserved, and a state of `ready`, `available`, `unknown` or `sent`. Reading
does not mark anything sent. Deduplicate transport sends on the digest's
own `deliveryId`. The group is reserved atomically before delivery. A lost
acknowledgement permits at most three read-only probes on later flushes
(first eligible flush, then after 5 and 30 seconds). Each has a five-second
deadline. Only an explicit `not_sent` permits another send. A missing
receipt leaves the original group uncertain even across a restart.

## Change the goal while work is running

Run the [second driver](../examples/run-planner.mjs) with the installed package.

```sh
node node_modules/axon/examples/run-planner.mjs
```

```text
desk < list the books
v1 held: List books / list titles
shelf < list shelf A
shelf > Rivers
desk < exclude shelf B in every later format
Worker reconnected on v2.
desk < give me only the count
v3 executed and checked: Count books / exclude shelf B, count
Late titles ignored. Count 3 rejected. One repair verified count 2.
desk > 2
```

The [catalog domain](../examples/planner.mjs) uses the following options in
`defineSuperAgent`. For an asynchronous planner, replace the synchronous
`plan` option with `planner`. Keep the same source, policy and transport hooks.

```ts
plannerTimeoutMs: 2000,
async planner({ request, input, inputVersion, history, scope }, { signal }) {
  const rules = await loadLocalRules(scope, { signal });
  return rules.plan({ request, input, inputVersion, history });
},
async execute(job, { signal }) {
  return readCatalog(job.goal, job.steps, job.reworkInstructions, signal);
},
preflight: (job, report) => validFormat(job, report),
verify: (job, report) => checkAgainstCatalog(job.scope, job.history, report),
```

The Router admits a fixed read-only task. Its routing goal stays stable. The
Worker planner supplies just `{ goal, steps }` for execution. Both fields are
required, with 1–12 nonempty steps and at most 500 characters per string.
Extra fields, including authority proposals, are rejected. The Router checks
the plan shape and version again and supplies its **own** ordered inputs to
the verifier. The plan is a proposal. Check the actual text independently
against the instructions and the domain data.

- `AgentPlanningInput` contains `taskId`, `scope`, the original `request`,
  latest `input`, current `inputVersion` and `history`. By default history starts with
  the exact request at v1 and includes each correction and clarification
  answer as `{ inputVersion, input }`. No sender, address or receipt is exposed.
  `AgentJob` adds the checked `goal` and `steps`. The input snapshots are frozen.
- Each message is limited to 4000 UTF-16 code units. Without `memory` the limit is
  32 versions including the request. An excess update supersedes earlier
  work, with receipt reason `input_history_overflow`. Execution stops with no
  result. Inspect the task and issue a shorter request. Missing history also
  prevents completion.
- By default a correction while computing aborts the earlier signal and starts a new
  calculation on the same attempt. An answer to a pending clarification
  advances the input version and continues the existing plan. Live `ask`
  resolves to the answer. The original execution snapshot stays unchanged.
  The optional durable wait below stores the plan alongside the checkpoint.
- The planning deadline defaults to 5000 ms, configurable from 1 to 30000.
  Exceptions, invalid proposals and timeouts fail the attempt without
  automatic retries. Honor the signal in local I/O. A pending proposal can
  be cancelled before execution. AXON discards late values but cannot
  interrupt blocking JavaScript or undo external work. Reconnection keeps
  a live Worker. A fresh process can only restore a confirmed wait.

## Share an allowance across private calls

[Role profiles and settlement](roles.md) walks through the installed
`node node_modules/axon/examples/run-roles.mjs` example, including a slow
corrected plan and an unknown receipt recovered after restart. Each of
assessment, planning, reader decisions and independent verification can
use an explicit local implementation or a separately priced profile.

## Group private corrections

Run the [installed inventory](../examples/run-schedule.mjs) from a project
with `axon` installed. It uses the package CLI and `axon/sdk` on loopback.

```sh
node node_modules/axon/examples/run-schedule.mjs
```

From a built checkout use `node examples/run-schedule.mjs dist/cli/index.js`.
Set the same optional `plannerSchedule` in the [host](../examples/schedule-host.mjs)
and [Worker](../examples/schedule-worker.mjs). For example, with your existing
private host and Worker options in separate entry points,

```ts
import { defineSuperAgentHost, defineSuperAgentWorker, type AgentPlannerSchedule } from "axon/sdk"

const plannerSchedule: AgentPlannerSchedule = { quietMs: 220, maxWaitMs: 600 }
const host = defineSuperAgentHost({ ...hostOptions, plannerSchedule })
const createWorker = defineSuperAgentWorker({ ...workerOptions, plannerSchedule })
```

Use one durable private source, `ownership: "router"`, matching `memory: {}`
and a split Worker with an asynchronous `planner`. The timings are part
of the execution resource. A different window or an older Worker will not
match. Keep the same options across restarts. The option excludes automatic
repair, immutable progress replay and observation sources. Omit it on both
sides for immediate replanning.

1. The initial assignment starts without a grouping delay. Each accepted
   correction retains its own text, timestamp and version. The Worker applies
   each consecutive append, signals cancellation of obsolete computation
   immediately and acknowledges processing independently. A quoted answer
   continues its existing plan. Confirmation and withdrawal use their usual
   private controls. Withdrawal drops a queued start.
2. Each assignment has one queued start and one wake-up. Its window ends
   at the earlier of `quietMs` since the latest correction and `maxWaitMs`
   since the first queued correction, measured on the Worker's monotonic
   clock. Both are integer milliseconds, `1 ≤ quietMs ≤ maxWaitMs ≤ 30000`.
   A new window can begin while a previous callback is still settling.
3. At most one planner callback per assignment can be outstanding. Its
   actual return or rejection frees the slot. If a superseded call is still
   outstanding, wait up to its original `plannerTimeoutMs` deadline (default
   5000 ms). The grouping window and this wait overlap. If the callback is
   still unresolved at the later deadline, the private overview can show
   `planner_unconfirmed`. The same applies if the current provider misses
   its deadline without confirming settlement. No proposal, retry or stop is
   inferred. A late value is discarded. After settlement a fresh correction
   can start another window. Unrelated assignments can proceed independently.
4. The Worker checks the latest original through the scoped Router reader
   before planning and again before execution. Changed authority, a stale
   version or missing input prevents the next callback. A live reconnect
   retains the assignment. Before dispatch, a restarted Router assigns the
   latest version. A fresh Worker without an established handoff leaves an
   interrupted computation unresolved. No timer or pending provider is
   reconstructed from an intake receipt.

The delay bounds grouping, subject to event loop scheduling. It does not
bound network latency, callback duration or time to a verified answer.
A sustained stream needs time for a current read and proposal to finish
between changes to reach execution. The example uses a 420 ms burst provider
and a separate stream with 100–160 ms gaps. The latter assumes a responsive
local machine so the 600 ms boundary can start v7 before v8 arrives.

Read the example's counters separately. `admitted` counts intake receipts.
`processed` lists versions observed through matching private timeline
acceptances. `invoked`, `peak` and `settled` count actual local planner
callbacks, including any that finish after abort. These counters provide
no billing evidence. For the burst, all six versions are processed, v1
and v6 invoke the planner, and only v6 is verified and delivered. The verifier
checks the original inputs independently. For the restart before assignment,
two inputs are admitted and only v2 has a Worker acceptance.

## Recall original inputs

Add `memory: {}` to `defineSuperAgent` on both the Router and the Worker.
The defaults below work without a summarizer or a model. The optional
callback illustrates a deterministic extract.

```js
memory: {
  maxBytes: 16384,
  softFraction: 0.6,
  hardFraction: 0.95,
  summarize({ history, brief }, signal) {
    signal.throwIfAborted()
    const refs = history.filter(row => row.input.startsWith("Exclude "))
      .map(row => "v" + row.inputVersion)
    return [brief?.text, ...refs].filter(Boolean).join(" ")
  }
}
```

The frozen `job` keeps the original `request`, latest `input` and an exact
recent `history` ending at `inputVersion`. Use `job.memory.omittedThrough`
to locate the last version outside that suffix. Zero means it is complete.
The optional `job.memory.brief` has advisory `text` and an inclusive
`fromVersion` to `throughVersion` range. It can cover just part of the
omitted range. Treat even a plausible reference in its text as a hint.
Check the actual instructions against the domain data before delivery.

```js
const { inputVersion, kind, input } = await job.memory.recall(19)
```

Each call reads one exact admitted event (`request`, `correction` or `answer`).
The sole argument is an integer from 1 through the pinned version. Use this
in `planner`, `execute`, replacement `resume`, `preflight` and `verify`. For
unknown references, read sequentially and retain only the facts needed.
The verifier gets a fresh view and independent access to the originals.
It never receives the Worker's summary. Await each read within its run.
A correction invalidates older readers. A live `ask` returns the new answer
directly and leaves the original snapshot pinned.

- Unless using Router ownership, supply a current `workBinding` in
  `readPolicy` whenever a task ID is present, including v1. The Router checks the source, policy, scope, owner, live
  attempt and version on each read, plus membership and expiry with
  `durableIntake`. A reader cannot select a task or change a grant.
- `maxBytes` accepts 1024 through 1048576. Keep
  `0 < softFraction < hardFraction <= 1`. At the soft threshold or 32 recent
  entries, the Worker can prepare a brief in the background. Short jobs
  below both thresholds skip this work. A five-second deadline bounds the
  wait for an asynchronous callback. Honor its abort signal. A slow,
  failed or obsolete callback cannot prevent the exact tail from shrinking.
- The hard limit is `floor(maxBytes * hardFraction)` UTF-8 bytes of JSON
  per job or summary input, including escaped text, steps and repair
  instructions. The defaults allow 15564 bytes. Budget individual reads,
  reports, checkpoint state, transport and any model prompts separately.
  Mandatory fields including the newest entry must fit unchanged.
- Missing originals, denied reads or an oversized job block delivery.
  A Worker can report `agent:input-unavailable:vN` and wait for a fresh
  authorized correction. Failed proof at verification requires review.
  SQLite keeps the admitted events and a per-version index. The Worker
  brief is disposable. Keep the same budget when restarting either side.

Run the [installed demo](../examples/run-memory.mjs) at either capacity.

```sh
node node_modules/axon/examples/run-memory.mjs
AXON_DEMO_BYTES=4096 node node_modules/axon/examples/run-memory.mjs
```

The [catalog reader](../examples/memory.mjs) starts with five books. It
recalls exclusions at v2, v19 and v37 after 37 updates to the initial
request. The restarted Router checks all 38 originals and delivers only
`2` to the requesting desk. The example also measures each callback and
checks a second reader's result while summarization is delayed.

## Allow one corrective pass

The default is no automatic repair. Use the optional synchronous, deterministic
`followUpRejected` policy on the same definition to opt into the existing
verification budget. Return `null` to withhold. For example, a count-only domain
might use the following rule.

```ts
followUpRejected({ remaining }) {
  return remaining
    ? { action: "rework", instructions: "Apply all exclusions before counting." }
    : { action: "review", summary: "Count still unverified.",
        prompt: "Check the shelf exclusions or stop." };
},
```

Explicitly bind a trusted verifier, distinct from the Worker. Pin its revision
and change it when the policy changes.

```sh
axon router start --db ./catalog.db --allow-worker books-worker \
  --super-agent ./planner.mjs --super-agent-verifier operator-verifier \
  --super-agent-verifier-revision v1
```

Only a literal `false` from Router `preflight` or `verify` on a structurally valid
report qualifies. A failed preflight skips the substantive check. Rework
requires the same live owner binding as a correction, even on v1. The Router
checks proof of the rejected report, current permissions and the policy again.
It debits one pass on the same task and supplies `job.reworkInstructions` to a
fresh attempt with the same inputs and plan. The planner does not run again.
The version is pinned during repair. Further amendments are withheld and
the repair cannot ask a new question.

The driver reads both stored artifacts and the verification outcomes. The
first count includes shelf B. After the Worker fixes the filter, the Router
checks the corrected text again. Only the verified answer goes to the
original reader. If the second check also fails, a policy returning `review`
leaves the task unverified and sends one private `review_required` prompt
through the same receipt mechanism.

## Leave a confirmed question overnight

The [catalog Worker](../examples/catalog-worker.mjs) needs no local state.
Keep the Router SQLite database, the same authenticated source, policy revision,
agent definition and dedicated Worker ID. Configure both processes identically.
For example, inside `defineSuperAgent<{ rows: string[][] }>` supply these hooks
with the same validated domain functions as the catalog host.

```ts
async execute(job, { ask }) {
  const rows = readCatalog();
  const color = await ask("Which color?", { rows });
  return report(rows, color);
},
continuation: {
  revision: "catalog-v1",
  parse: validateSnapshot,
  resume(job, { rows }, { signal }) {
    signal.throwIfAborted();
    return report(rows, job.input);
  },
},
```

- Use one clarification on the initial dispatched input. Pass plain JSON of
  at most 8192 UTF-8 bytes. The synchronous, pure `parse` must return equivalent
  data or throw. Change `revision` when the format or resume semantics change.
  SQLite stores this data with the original request message. Authorized task
  inspectors can read it. Keep credentials and transport addresses out.
- A live Worker continues its original promise. On replacement the existing
  reconciliation query restores only the wait. The Router checks the exact
  processed question, sent receipt, version, assignment, origin, subscription,
  read-only scope and current policy including the open owner binding.
  Wait for `WAITING_INPUT` on the same attempt before answering via the original
  source. The Router checks again at answer handoff. Only then does a fresh
  Worker call `resume` with the next input version. Verification and the
  original private receipt path still govern delivery.
- The guarantee starts after confirmed question delivery and covers replacement
  while waiting. Lost proof or authority blocks continuation. A missing execution
  without a valid checkpoint becomes `UNKNOWN` and needs investigation. There is
  no recovery of arbitrary computation or automatic replay after accepting the
  answer. Use an idempotent transport for external effects. The default
  `ask(prompt)` without `continuation` still requires a live Worker.

## Connect a provider and read tools

Use `defineAgentReader` when your provider chooses one read or question at
a time. Keep your existing private host and standalone Worker. Run the
[installed example](../examples/run-reader.mjs) with no model account or
external service.

```sh
node node_modules/axon/examples/run-reader.mjs
```

The reader asks for the latest eligible note and excludes drafts. In the
delta catalog, the provider asks which area to search. A fresh Router and
Worker resume with the saved index and the answer “North”. During the desk
read, “Field notes only.” supersedes that work. The new computation uses all
three original instructions. The bay catalog has an extra link to follow.

| Catalog | Calls in order | Independently verified report |
| --- | --- | --- |
| Delta | list → desk (cancelled) → list → marsh → seal | Herons nesting [list, marsh, seal] |
| Bay | list → cove → survey → stamp | Terns arriving [list, cove, survey, stamp] |

The driver also proposes an undeclared tool, omits the final citation and
revokes access during a read. It checks the Router's recorded progress and
verification decisions. None of these controls delivers a result.

### Adopt the adapter

On the [Worker](../examples/reader-worker.mjs), supply your domain's tools,
snapshot version and live permission check. Replace the deterministic
[provider](../examples/reader-provider.mjs) with any function that takes
the same view and returns one proposal. For example, with the two tools
and catalog bindings from the Worker module, the entire execution setup is

```js
import { defineAgentReader, defineSuperAgentWorker } from "axon/sdk";
import { propose } from "./reader-provider.mjs";

const createWorker = defineSuperAgentWorker({
  name: "notes", scope: "public", revision: "v1", memory: {},
  ...defineAgentReader({
    revision: "notes1", tools: [list, open], dataVersion: () => version,
    authorize: authorized, propose,
    render(_job, conclusion, evidence) {
      const sources = evidence.map(f => f.tool === "list" ? "list" : f.args.id);
      return conclusion + " [" + sources.join(", ") + "]";
    },
  }),
});
await createWorker({ workerId: "notes", routerUrl, authToken }).connect();
```

On the [host](../examples/reader-host.mjs), set `ownership: "router"`,
`memory: {}` and `execution: { revision: "v1", continuation: "notes1" }`.
Keep the authenticated source, durable intake, policy, plan and private
delivery on that side. Supply a fixed `verify(job, text)` there. The sample
reopens its own fixture, checks which note is latest under the current
instructions and reconstructs the full citation chain. A candidate containing
only real references can still be incomplete. Only the host can approve it.
Rotate the execution and continuation revisions when their contracts change.

### What each layer can do

- **Provider** receives a detached, frozen data view with exact `instructions`
  in input order, optional intake `clarification`, public `tools`, `facts`,
  the scoped reasoning `budget`, `canAsk` and any prior `question`. Treat
  external prose in a fact as uncertain data. Administrative IDs, the internal
  plan, credentials, source address and callbacks stay outside the view.
  The application must approve all public descriptions, user text and fact
  fields for this provider. AXON does not scrub secrets embedded in prose.
- **Domain** registers 1–16 narrow operations with `defineAgentReadTool`.
  `parseArgs` and `parseResult` must return equivalent plain JSON or throw.
  `allow(job, args, prior)` checks current scope, input restrictions and
  discovery of the requested reference. `read(job, args, signal)` performs
  the read. `accept(job, args, value, prior)` checks that the result matches
  exactly what the domain permits. These guards must return literal `true`.
  Keep validation synchronous and repeatable. The adapter rechecks facts
  before reuse, including after an answer. Use `dataVersion(job)` to identify
  an immutable snapshot, and `authorize(job)` for live domain permission.
- **Adapter** dispatches one validated proposal per turn. A `read` names a
  registered `tool` and object `args`. An `ask` carries a clarification
  `prompt`. A `finish` carries a `conclusion` and a nonempty `evidence` list
  of observed `fact.ref` strings, once each in observation order. Only those
  exact facts reach `render`. A `block` carries a reason and ends execution.
  No proposal can register operations, approve a result or deliver a report.
  Repeated reads, invalid references and exhausted budgets raise a bounded
  `AgentReaderError.code`. Raw error and block text stay off the channel.
- **Operator** authenticates and isolates the host, Worker and provider.
  Local callback code is trusted and runs with process privileges. Run
  untrusted reasoning behind an isolation boundary that exchanges only the
  data view and proposal. Never expose a generic command, file or URL tool.

### Freshness and recovery limits

With `memory` enabled on both sides, the adapter recalls omitted originals
and checks the accepted input against the Router before acting and using
results. Without this option only complete local history is usable and the
domain must supply live authorization between Router checks. A correction
aborts the previous computation and starts with new instructions and no old
facts. A withdrawal fences late work. A deadline bounds waiting for callbacks,
but cannot forcibly stop arbitrary JavaScript or detached activity.

The default budget is four reads (1–5), six provider calls (2–6) and 5000 ms
per active invocation (1–30000 ms). Configure `maxReads`, `maxModelTurns`
and `timeoutMs`. One turn is reserved to finish. A question spends a turn.
An authorized answer starts a fresh active deadline with the remaining calls
and reads. Limits include 128 input versions, a 65536-byte view, 1024-byte
arguments, a 4096-byte result per read and an 8192-byte question checkpoint
in UTF-8 JSON. Oversized or unavailable context stops the adapter.

By default each accepted read records ordinary progress for its input version. A single
[suspended question](#release-a-slot-at-a-question) can resume across process
replacement after confirmed delivery. The Router authorizes the answer and the
adapter checks the saved prefix against this attempt, instructions, plan,
catalog and current permissions. A progress notification alone cannot restore
computation.

### Recover an immutable reader

Run `node node_modules/axon/examples/run-stalls.mjs` from an installed
consumer or `node examples/run-stalls.mjs` after a checkout build.
The [supervisor](../examples/run-stalls.mjs) kills the Worker during read
three and restarts the Router on the same database. Two checked facts are
visible through `inbox.observe(original)` with status `UNKNOWN`. Recording
the exit and reconnecting alone start no work. Two simultaneous trusted
signals produce one takeover. The four files contain 1, 2, 3 and 4. The
Worker reads stalls 1, 2, 3, 3, 4 under the original plan and uses five
proposals. The host checks 10 against its own counts and delivers once.

| Execution | Recovery contract |
| --- | --- |
| Ordinary `defineAgentReader` or snapshot reader | Existing questions, corrections and read notifications. A confirmed question can resume on its authorized answer. |
| [Immutable scan](#resume-an-immutable-scan) with custom `execute` | Application-defined progress and validation remain unchanged. |
| Supervised immutable reader | Split Router ownership, durable private intake, one input version, fixed or checked Worker plan, local repeatable callbacks. No runtime questions, outside observations, successors or repair. |
| Paid or changing provider, writes, untrusted exit signals | Ineligible. Keep recovery disabled. |

Use the same [domain](../examples/stalls-data.mjs) in both processes.
Set `repeatableLocal: true` only when proposals, tool reads and rendering
are deterministic, local, free of side effects and safe to repeat. Share
the reader revision, tool definitions, `authorize`, `dataVersion` and
limits. Import `defineAgentReaderProgress` from `axon/sdk` and spread the
complete returned object into each progress option.

```ts
const domain = {
  revision: "stalls1", tools: [shortage], authorize, dataVersion,
  maxReads: 5, maxModelTurns: 5, repeatableLocal: true as const,
}
const progress = defineAgentReaderProgress(domain)

// Private host
defineSuperAgentHost({
  ...host, ownership: "router",
  execution: { revision: "v1", continuation: domain.revision },
  progress: { ...progress, isFenced, recheck: true },
})

// Worker
defineSuperAgentWorker({
  name: host.name, scope, revision: "v1", planner,
  ...defineAgentReader({ ...domain, propose, render }),
  progress: { ...progress, instanceId },
})
```

Keep the verifier and the supervisor's proof source on the
[host](../examples/stalls-host.mjs). Follow the
[late evidence procedure](#when-supervisor-evidence-arrives-late) for
`inbox.recheckProgress`. Use a fresh incarnation of the same registered
Worker. The [Worker](../examples/stalls-worker.mjs) receives the original
packet, plan and one checked scan point. Both sides recheck tool arguments,
permissions, values, ordered references and snapshot identity. Validation
must be synchronous and must never perform the read. Rotate revisions
when a prompt, tool implementation, planner or executor changes. AXON
cannot detect code changes hidden behind unchanged revisions and metadata.

| Last durable point | After independent proof of exit |
| --- | --- |
| Fact accepted | Retain the checked prefix and propose the next step. |
| Proposal started, decision unknown | Stop. Never ask for that proposal again. |
| Exact read reserved | Recheck the same arguments and reserve one more physical read if budget remains. |
| Finish decision confirmed | Render from the same conclusion and citations without asking the provider again. |
| Report sealed for submission | Leave the outcome to normal result reconciliation. Never run the reader again. |

Each reservation spends a read even if the process dies before opening the
file. A repeat decreases `budget.remainingReads` and can make `readsUsed`
larger than `facts.length`. It spends no new proposal. The default four
reads leave no spare call for a four-file job. The active deadline applies
per invocation. The entire point, including arguments, facts and any pending
decision, must fit in 8192 UTF-8 JSON bytes in the private Router journal.

An authenticated correction to the original request fences the old answer
and returns `immutable_reader_stopped`. Check the withdrawal status for
evidence of an actual stop. A changed objective needs a freshly authorized
request. The adapter never infers permission to omit a stall. This example
demonstrates one verified delivery under these conditions. It provides no
exactly-once guarantee for arbitrary callbacks or external providers.
The adapter refuses scan mode and corrective verification passes.

## Subscribe to evidence from another source

A reader asks in chat whether the release named in a forthcoming checklist
exports `rainMap`. The same reader asks about `atlas.1` directly on a second
private surface. Both requests use room `7` and message `17`.
Run the [installed example](../examples/run-sources.mjs) to see the Router
restart, receive the checklist during execution and deliver two private replies.

```sh
node node_modules/axon/examples/run-sources.mjs
```

Use the existing single `source` option for one channel. To share one Router
and one read-only Worker definition, supply a `sources` array. Each
[private surface](../examples/sources-host.mjs) authenticates its own users
and owns its intake, membership policy, destination and delivery receipts.
Give each a unique `eventSource`. Register a runnable `SourceAdapter` whose
name matches the observing surface. Select it at startup with
`--super-agent ./sources-host.mjs --source feed`.

```ts
import { defineSuperAgentHost, type AgentInbox, type AgentRequestRef,
  type AgentSourceHostOptions, type AgentSurface, type SourceAdapter } from "axon/sdk";

export function catalog(chat: AgentSurface, feed: AgentSurface,
    adapter: SourceAdapter, verify: AgentSourceHostOptions["verify"]) {
  return defineSuperAgentHost({
    name: "catalog", execution: { revision: "v1" }, ownership: "router", memory: {},
    sources: [chat, feed], verify,
    observations: [{
      source: adapter, revision: "v1",
      authorize: t => t.source === "chat" && t.conversationRef === "7" &&
        t.principalId === "reader" && t.scope === "public" &&
        t.observer === "feed" && t.thread === "checklist",
      project({ kind, payload: { revision, version } }) {
        if (kind !== "release" || typeof revision !== "number" ||
            !Number.isSafeInteger(revision) || revision < 1 ||
            (version !== "atlas.1" && version !== "atlas.2")) return null;
        return { revision, value: version };
      },
    }],
  });
}

export function link(inbox: AgentInbox, request: AgentRequestRef) {
  return inbox.subscribe?.(request, { source: "feed", thread: "checklist" }) === true;
}
```

For a task that needs its subscription from the start, use
`await inbox.follow(original, { source: "feed", thread: "checklist" })`
and require a routed task with `following: true`. Keep the same original
for `inbox.lookup` and `inbox.observe`. See the [combined example](observation-transfer.md)
for private progress, waiting, transfer, reconfirmation and digest delivery.

For a later subscription, call `link` from the original source after `receive` confirms routing and
the reader explicitly subscribes. Pass the original local `id`, authenticated
`principal` and `conversationRef`. The Router resolves the task from its
durable inbox. Each task can bind one thread, and that thread belongs to one
task. Calling `inbox.unsubscribe` with the same arguments permanently retires
the pair. Keep the source clocks synchronized. Both the request and the
subscription must remain within their respective intake lifetimes.

Authenticate events inside the adapter. Its `start(emit)` can await
`emit({ source: "feed", eventId: "17", subscriptionKey: "checklist", kind: "release", occurredAt: new Date().toISOString(), payload: { revision: 2, version: "atlas.2" } })`.
Use a stable event ID unique within the source. The promise yields no task
information. Only the selected adapter can submit evidence. Matching keys
in a generic HTTP event confer no access. Both surfaces must still allow
the scope and membership, and the synchronous `authorize` check must pass.
Rotate the observer definition's `revision` when its interpretation changes.
Loss of access also blocks further use of accepted evidence.

Project only public data through a synchronous allowlist. A positive,
strictly increasing metadata revision and its value advance the task input
version once. The maximum is eight observations, 1024 characters per value
and 8192 bytes total as UTF-8 JSON. The planner, executor and verifier see
`job.observations` with `inputVersion`, `revision` and `value`. Human words
stay in `request`, `input` and `history`, which can have gaps in version
numbers. Exact recall tags each projected value as `kind: "observation"`.
Evidence cannot answer a pending question, change authority, stop work or
redirect a reply.

The [Worker](../examples/sources-worker.mjs) waits for its first invocation
to be superseded, then selects an immutable local catalog from the projected
version and reads its exports. The verifier opens its own copy. The example
uses synthetic snapshots, checks both receipts after restart and exercises
duplicate, stale, late, dropped and revoked updates. The multi-source host
requires Router ownership and bounded memory. A private source can configure
its own `attention` and `successor.approve` to [select a confirmed digest item](#revise-one-result-in-a-digest).
No policy is shared automatically with other sources. Projected evidence in
a selected predecessor stays tagged as `observation`. Immutable scans remain
single-source.

For [one corrective pass](#allow-one-corrective-pass), set
`followUpRejected` on the shared host, register its independent verifier
and set `repair: true` on the matching Worker. A confirmed observation
handoff can carry multiple edits made while waiting. The Router checks
the original checkpoint, the processed offer and acknowledgement, the
current grants for both sources and all indexed inputs. It checks those
grants again after the policy returns, before spending the repair. A rejection can
then authorize one fresh attempt on that exact version. It uses the
corrected plan and observation without a second wait. A second rejection
can prompt one private review. Missing evidence leaves the work unverified.

An earlier observation offer can be superseded before the Worker acknowledges
it. For a repair of the original assignment, the Router checks that the journal
marks the older offer as superseded, that its contents match the indexed facts
and that it has no receipt. The newer version still needs its own processed
offer and acknowledgement. An uncertain outcome or a transfer cannot use this
exception.

## Release a slot while waiting for evidence

Four readers have already asked complete questions. Each needs a different
release checklist. A fifth question can be answered from today's catalog.
Run the [installed example](../examples/run-wait.mjs) with one four-slot
Worker and a local feed.

```sh
node node_modules/axon/examples/run-wait.mjs
```

The [host](../examples/wait-host.mjs) uses the same
[explicit subscription](#subscribe-to-evidence-from-another-source).
Set `execution: { revision: "v1", continuation: "v1" }`, configure memory on
both sides and bind each request to its own authorized thread before it
can reach the wait. The example binds the first four before connecting
the Worker. Keep the original single-source setup for ordinary questions.

On the [Worker](../examples/wait-worker.mjs), add a matching continuation.
This smaller example accepts one exact question. The caller supplies a
reader for two approved snapshots. The host independently checks the result.

```ts
import { defineSuperAgentWorker, type AgentJob } from "axon/sdk";

export function checklist(read: (version: "atlas.1" | "atlas.2", signal: AbortSignal) =>
    Promise<readonly string[]>) {
  const request = "Does the listed release export rainMap?";
  async function check(job: AgentJob, signal: AbortSignal) {
    const version = job.observations?.at(-1)?.value;
    if (job.request !== request || job.input !== request ||
        (version !== "atlas.1" && version !== "atlas.2")) throw Error("Unsupported request");
    const names = await read(version, signal);
    return names.includes("rainMap") ? "Yes" : "No";
  }
  return defineSuperAgentWorker<string>({
    name: "catalog", scope: "public", revision: "v1", memory: {},
    planner: () => ({ goal: "Check the release", steps: ["Inspect exports"] }),
    execute(job, control) {
      if (job.observations?.length) return check(job, control.signal);
      if (!control.waitForObservation || job.input !== request) throw Error("Cannot wait");
      return control.waitForObservation("rainMap");
    },
    continuation: {
      revision: "v1",
      parse(raw) {
        if (raw !== "rainMap") throw Error("Invalid checkpoint");
        return raw;
      },
      resume(job, name, { signal }) {
        if (name !== "rainMap") throw Error("Unknown export");
        return check(job, signal);
      },
    },
  });
}
```

`waitForObservation(state)` ends the invocation. Let it unwind through
`finally` and keep detached work out of the callback. State must round-trip
through the synchronous parser and fit in 8192 bytes of UTF-8 JSON. The
Router records a checkpoint only after the callback exits. A fact that
wins the race before commitment follows the ordinary active update path,
so check for existing evidence in `execute`.

After commitment the Worker has no active callback or heartbeat for that
assignment. The private `inbox.observe(original)` view sets `waitingFor` to
`"observation"`, then `"capacity"` when new evidence is queued. Both have
`pendingInput: false`. The progress observer reports `waiting_observation`
or `waiting_capacity`. A [suspended question](#release-a-slot-at-a-question)
still requires a human response.

The Router retains the attempt and exact input versions across restart.
A correction stays in human history and invalidates the saved plan. Only
a later observation version than the checkpoint makes the task eligible.
The Worker receives all accepted facts in order and resumes once with the
latest instructions. The Router rechecks both policies, membership, link,
execution contract and available capacity before releasing the work.
Keep the Worker ID stable on replacement. A withdrawal stops a parked
assignment locally. Dropping the subscription permanently prevents release.

This path supports one observation checkpoint per read-only assignment.
Keep state independent of mutable user preferences and validate the current
instructions in `resume`. Rotate the continuation revision for incompatible
changes. An uncertain handoff after approval follows ordinary reconciliation.
There is no automatic replay of a potentially running callback.

A feed can publish while the Worker is already in `finally` and the Router
still shows `DISPATCHING`. The Router reserves one slot per assignment for
the first valid projection in this window. The existing event journal
stores its bounded value, revision and scoped keys. It drops the raw feed
body. Duplicates, conflicts and additional events cannot replace the held
projection. A pending receipt leaves the task version, accepted version,
private memory and execution unchanged.

The original Worker's acceptance or a matching running response to a
Router query lets the Router check the receipt. It rechecks the assignment,
both principals, membership, scope, policy, selected adapter revision,
subscription lifetime and event revision before routing. A failed commit
leaves the projection pending. Reconnecting the live Worker or reselecting
the source for a confirmed parked wait can finish the handoff. A replacement
Worker cannot restart an unconfirmed execution from this receipt.

Run the [installed timing example](../examples/run-early.mjs) with Node.js.

```sh
node node_modules/axon/examples/run-early.mjs
```

It sends the same release once per isolated CLI Router and [Worker
process](../examples/early-worker.mjs). Compare `early` and `restart`
(before acceptance, with and without a Router restart), `live` (accepted,
still in cleanup) and `parked` (checkpoint confirmed). The first two
show input v1 and accepted version 0 before and after emission. Each
original attempt delivers one independently verified private v2 reply.

## Revise a delivered report

A reader asks for functions excluding `debug*`, then answers a question
with `test` to exclude a second prefix. The verified list is
`forecast, wind`. After both processes restart the reader quotes that
delivery and asks for just the total. The new report says `2`.

Run the [installed demonstration](../examples/run-successor.mjs) with
synthetic data and separate copies of the catalog for the Router and Worker.

```sh
node node_modules/axon/examples/run-successor.mjs
```

Enable `successor` on a [private host](../examples/successor-host.mjs) with
`ownership: "router"`, `durableIntake`, `conversation` and a matching split
[Worker](../examples/successor-worker.mjs). Set `memory: {}` on both so the
Router can retrieve the original words independently. An application can
limit carryover to a specific change of goal.

```ts
import type { AgentReceive, AgentSuccessor, SuperAgentPrincipal } from "axon/sdk";

export const successor: AgentSuccessor = {
  approve({ text, scope, previous }) {
    const first = previous[0];
    return scope === "public" && text === "Same filters, only the total." &&
      previous.length === 1 && first.inputVersion === 2 &&
      /^List functions excluding [a-z]+\*\.$/.test(first.history[0].input) &&
      first.history[1].kind === "answer" && /^[a-z]+$/.test(first.history[1].input);
  },
};

export function revise(receive: AgentReceive, action: {
  principal: SuperAgentPrincipal; conversationRef: string; id: string;
  occurredAt: string; text: string; deliveryId: string;
}) {
  const { deliveryId, ...input } = action;
  return receive({ ...input, kind: "revise", inReplyTo: deliveryId });
}
```

Only the authenticated source can translate an explicit human action into
`revise`. Obtain `deliveryId` from the transport's confirmed reply binding.
A task ID, quoted text, observation or ordinary request cannot select an
earlier report. A `request` quoting a live question still answers it.
The application needs no task map or saved copy of prior instructions.

The Router checks the exact confirmed result, verified
artifact, input versions and live ownership of every link. It checks the
destination again through `authorize` before calling the synchronous
`approve` hook. Only literal `true` accepts the revision. The source,
principal, room, policy revision, read-only scope and original expiration
remain binding. Rotate the policy revision when changing approval rules.
Submit unrelated or wider work through ordinary fresh admission.

Each accepted action creates a distinct task starting at input version 1.
The planner, executor and independent host verifier get `previous` in
oldest-first order. Each entry contains `inputVersion`, complete `history`
with versioned request, answer and correction text, and any intake
`clarification`. Current `request` and `history` belong to the new task.
The read provider gets the same earlier words in `view.previous`, separate
from `view.instructions`. Read current evidence and verify the new goal
independently. Earlier plans, tool results and permissions never carry over.

Each confirmed delivery can start one successor. Replaying the same action
or calling `inbox.lookup(action)` can recover the routed receipt. A later
revision must quote the latest verified delivery. Stopping a successor
leaves the earlier result sealed and its link used. Missing, uncertain
or inconsistent evidence blocks carryover. The limit is four prior
reports, 128 earlier input versions and 8192 UTF-8 bytes of serialized
history including clarification fields. The working memory limit also
applies. AXON never drops a constraint to fit.

### Revise one result in a digest

The reader selects **West** in a private summary of library opening times
and asks “Now check this branch's closing time.” The Worker reads the
current hours. The host independently verifies **West closes at 19:30.**
East is still available for a separate request after restart.

Run the [installed example](../examples/run-selection.mjs) using local data.

```sh
node node_modules/axon/examples/run-selection.mjs
```

Use [attention](#choose-which-results-interrupt) and the same
`successor.approve` policy on a private host. In `attention.deliver`, build
one button per entry from the supplied `digest.items`. Keep the returned
pair in the transport's authenticated metadata. On selection, authenticate
the sender, room and original button, then submit the new text once.

```ts
import { selectDigestItem, type AgentAction, type AgentDigest,
  type AgentDigestSelection, type AgentReceive } from "axon/sdk";

export function buttons(digest: AgentDigest) {
  return digest.items.map(item => selectDigestItem(digest, item));
}

export function revise(receive: AgentReceive, button: AgentDigestSelection,
    event: Pick<AgentAction, "id" | "occurredAt" | "principal" | "conversationRef">,
    text: string) {
  return receive({ ...event, kind: "revise", ...button, text });
}
```

The two fields are `inReplyTo: digest.deliveryId` and `item: item.deliveryId`.
Keep both even for a one-item digest. A bare digest quote, an item handle
alone, a title or a task ID cannot select a result. No application task
map is needed. Keep the association with the original row even if titles
repeat or the preview omits some rows.

The Router checks the ordered receipt group and its confirmed summary,
then rechecks the selected report through the same authorization and
approval path as a standalone result. Each item can start one successor.
Only its approved instruction history enters the new work. See the
[host](../examples/selection-host.mjs) and [Worker](../examples/selection-worker.mjs).

If the digest delivery is uncertain, resolve it with `attention.receipt`.
Only a fresh action after confirmation is eligible. If the action receipt
is lost, pass the exact original action to `inbox.lookup(action)`, including
both handles, event ID, timestamp and text. Replaying a routed action
returns its receipt without starting another task or sending another digest.

## Resume an immutable scan

Run these independent examples after building, or use the installed paths shown here.

```sh
node node_modules/axon/examples/run-progress.mjs
node node_modules/axon/examples/run-slots.mjs
```

The [scan driver](../examples/run-progress.mjs) kills the Router and Worker
after the fifth and eighth confirmed file, waits for both exits, and starts
fresh processes against the same SQLite database. One original private
request produces one plan, 11 file reads, 11 committed units, one independent
verification and one delivery. There is no question. Two controls change the
catalog and withdraw the task. A fresh request still succeeds in each control.

Use separate [host](../examples/progress-host.mjs) and
[Worker](../examples/progress-worker.mjs) modules with durable intake,
`ownership: "router"`, matching execution settings and a dedicated Worker ID.
Choose repeatable, read-only work on one immutable snapshot. Configure
`progress` at the top level in both modules.

```ts
// Both sides know the snapshot independently of the saved marker.
const progress = { revision: "p1", dataVersion: () => catalog.version, validate };
// Host option
const hostProgress = { ...progress, isFenced: (id: string) => exited.has(id) };
// Worker option
const workerProgress = { ...progress, instanceId: supervisorAssignedId };
```

- Give each process a unique, never reused `instanceId`. The trusted
  supervisor must prove that the named process and its work can never run
  again. The example records actual exits. A lost socket, timeout, missing
  inventory entry or new registration proves no such thing. Keep the
  supervisor's evidence independent of Worker output. If it is lost, return
  false. Keep the same authenticated Worker ID across replacements.
- Pin an immutable data version covering the whole ordered catalog, including
  unread entries. Rotate `revision` for incompatible semantics. These labels
  and the instance ID accept 1–128 ASCII letters, digits or `_.:-`.
  Both callbacks are synchronous and pure. They receive the checked job
  and plan without a live memory reader. The [validator](../examples/progress-catalog.mjs)
  verifies the exact task, input, scope, steps, count, ordered prefix and
  per-file digests using trusted metadata. A cursor alone proves none of these.
- In `execute(job, { progress, signal })`, validate and copy
  `progress.restored` if present. Start with the **next** unit. Honor
  `signal` and await `progress.commit({ units, state })` before doing more work.
  Units are positive safe cumulative integers. Repeating the same count
  requires the same serialized state. Use plain JSON up to 8192 UTF-8 bytes.
  Each point and the checked plan stay in the Router message journal, visible
  to authorized operators. Avoid secrets and choose an appropriate frequency.
- Treat any commit error as a stop. The registered socket waits up to
  2.5 seconds for a correlated acknowledgement. A lost acknowledgement
  can leave a valid committed point. Reconciliation reads the last proven
  point from SQLite. A fresh query prepares a replacement without executing.
  The Router checks the current owner fence, membership, withdrawal, input,
  original assignment, plan and catalog again before committing the new owner.
  Only the matching processed acknowledgement starts execution. Even a crash
  before that process commits another unit requires fencing the new owner.
- The same task and attempt continue with the original plan. Uncommitted
  reads may repeat. The SDK cannot restore a stack, undo external effects,
  sandbox a Worker or make non-idempotent work safe to retry. Use a trusted
  Worker, source and supervisor, and independently verify the final artifact.
  A changed input invalidates this scan. Do not mix committed progress with
  a question or automatic repair. Missing or incompatible evidence requires
  investigation. There is no fallback to a new scan.

### When supervisor evidence arrives late

Run `node node_modules/axon/examples/run-recovery.mjs` with the installed
package, or `node examples/run-recovery.mjs` after building a checkout.
The [supervisor](../examples/run-recovery.mjs) stops both processes after
five confirmed files. With early proof, normal reconciliation continues at
file six. With delayed proof, the replacement answers another request.
Even reconnecting it after the supervisor records the exit leaves the first
request unconfirmed until the host signals that the evidence has changed.
Both runs check eight reads in order, one plan, one verification and one
delivery for the original assignment. All files are synthetic and local.

Opt in on the split [host](../examples/recovery-host.mjs) with
`progress: { ...hostProgress, recheck: true }`. Keep the independent
`isFenced` callback. In the live `source.start(receive, inbox)`, bind a
trusted supervisor event to the following call. Keep ordinary messages on
`receive`. A reader, model or Worker must never supply this event.

```ts
const sent = inbox?.recheckProgress?.({
  id: original.id,
  principal: original.principal,
  conversationRef: original.conversationRef,
  ownerId: supervisor.previousInstance,
  instanceId: supervisor.currentInstance,
}) === true
```

Use the authenticated original source ID and room. Keep the supervisor's
incarnation IDs separate from task IDs, Worker IDs and reader references.
The previous owner is the **last committed holder**, even if it died before
its first new unit. The supervisor must independently know which process
now holds the registered socket. The Router checks `isFenced(previous)`
for positive exit evidence and rejects a known fenced replacement.

- Only a checked read-only scan that lacked exit evidence on a compatible
  replacement's first query and has a correlated, processed negative reply
  can use this path. The evidence survives a Router restart. Reacquire the
  inbox from the new source. Enabling this later cannot recover unrelated
  `UNKNOWN` attempts or migrate old unconfirmed requests.
- `true` means one check went to the current socket. The task remains
  `UNKNOWN` until the Router validates the prepared response and commits
  ownership. Preparation is bounded to 2.5 seconds. The Worker must receive
  that exact acknowledgement to run. A lost acknowledgement can leave a
  committed owner with no new work. Fence that owner before replacing it.
- Missing authority, a changed input or snapshot, withdrawal, an incompatible
  registration, full capacity or a duplicate can block the check. Nothing
  queues an automatic retry. If capacity returns, use a fresh trusted event
  and the current owner information. Never use this for writes, paid calls
  or work that cannot safely repeat an uncommitted read.
- The [private overview](day.md) shows an unconfirmed execution before
  takeover. An authorized `inbox.observe(original)` can still see the last
  committed count. Neither read checks the exit fence or starts work.
  After takeover a first sample establishes a baseline. An increase proves
  progress. The reader can open a verified, held report before the digest
  has a delivery receipt.

### Observe from the source

With the exact authenticated original request, use `inbox.observe(request)`
as the `readDetail` callback of [observeTaskProgress](progress-observer.md).
Use the same Router's live health response for `readHealth`, the assigned
scope and the task ID from the original receipt. Carry forward only the
returned observer state. A repeated marker stays unchanged even when its
report time advances. A confirmed higher count advances progress. Waiting
is separate, lost evidence yields unknown, and a new Router starts a new
observation window. This projection omits the saved state and plan. An
unauthorized read returns null. See the [loopback test](../test/agent-scan.test.ts).

## Release a slot at a question

The [second driver](../examples/run-slots.mjs) keeps the four-slot limit.
Four private tasks suspend. A fifth answers immediately. Four ordinary
`ask()` calls then fill the Worker. The first shelf's answer survives a
restart in the outbox until a live question finishes and frees a slot.

Use the split private host and Worker with a matching
[continuation](#leave-a-confirmed-question-overnight). The Worker can
voluntarily end its initial invocation at one question.

```ts
if (!control.suspend) throw Error("No durable continuation");
return control.suspend("Which title?", shelf);
```

Let the suspension signal unwind through all cleanup. Do not intercept it
or leave detached work behind. The adapter waits for the callback to settle
before sending the question. Only a validated suspension with a confirmed
question receipt releases capacity. The attempt remains in reconciliation.
A running scan, a pending cleanup and a regular `ask()` still consume slots.
The authorized answer resumes via `continuation.resume` even on the original
Worker. An unexposed answer can wait for capacity across restart. Reservation
and egress require fresh authority. Once a handoff may have been exposed,
recovery is conservative and may require inspection. There is no automatic
replay of a possibly executed answer.

## Answer during a restart

Run `node node_modules/axon/examples/run-answers.mjs` in an installed
consumer or `node examples/run-answers.mjs` after a checkout build.
The [private source](../examples/answers-host.mjs) receives “Sunday” while
the [Worker](../examples/answers-worker.mjs) is offline. Another room can
chat. The [driver](../examples/run-answers.mjs) kills the Router again
before reconnecting the Worker. It counts actual question and report sends,
checks their private timeline confirmations and verifies one accepted input
at version 2. It replays the source event only after verified delivery.

For a single private `defineSuperAgentHost` with Router ownership, durable
intake, a conversation and a split continuation, add one option.

```ts
recoverAnswers: {
  accepts: (text, prompt) => prompt === "Saturday or Sunday?" &&
    (text === "Saturday" || text === "Sunday"),
},
```

Use a pure synchronous check for unambiguous answers. It can run several
times. The authenticated transport supplies the original reader and room,
one stable message ID, the actual timestamp and the quoted question's
`deliveryId` as `inReplyTo`. Call `receive` once with a normal `kind: "request"`.
Keep the exact event for optional `inbox.lookup(event)`. The Router stores
the original words with the assignment, attempt, version and exact
question reservation in its existing private inbox. Protect the SQLite file accordingly.

| Evidence | What the source can tell the reader |
| --- | --- |
| `stage: "received"`, `reason: "answer_received"`, `disposition: "unavailable"` | “I have your answer. Waiting for confirmation.” Leave the original version unchanged. |
| `stage: "routed"` | The Router adopted the answer. A live answer can return `accepted_follow_up`. Exact replay or lookup returns `duplicate` and the original task ID, including after completion while authorized. |
| Version 2 `accepted`, then `verified` and `delivered` in the private timeline | The Worker confirmed the new version, the verifier approved the report and the transport confirmed delivery. Each step has its own evidence. |

Run `node node_modules/axon/examples/run-quoted.mjs` to try answering before
the send receipt arrives. The [driver](../examples/run-quoted.mjs) pauses
the real private delivery callback while the reader quotes the question.
It checks immediate confirmation, confirmation after replacing both processes,
and an unresolved receipt. No case requires a second answer.

Only the current `suspend()` clarification qualifies. During its actual
`deliver` call, a quote dated at or after the start of that reservation can
be held. A prior unknown send does not open intake. The private overview
shows `input_queued` without the words. No version changes or continuation
runs until the exact delivery is confirmed. If the transport returns
`not_sent`, the held answer cannot carry over to a retry, even if the
delivery ID stays the same. After restart, the existing bounded, read-only
`receipt` checks can confirm an uncertain delivery. Without proof it stays
unresolved. Never infer delivery from the answer.

One answer wins custody. A changed replay or a fresh ID quoting a closed question
cannot reuse it. Keep ambiguous replies such as “yes” out of the allowlist.
If withdrawal is enabled its classifier must also allow the answer. Only
an authenticated withdrawal action can stop work. A withdrawal or a newer
admitted correction takes precedence.

Recovery requires both a sent receipt and the original Worker wait.
A reconnect before confirmation leaves the recovery query pending until
the receipt arrives. A confirmed delivery can also wait for a reconnect.
The Router rechecks the checkpoint, sent receipt, membership, scope, policy,
input version and expiry before using the normal follow-up and capacity
path. Waiting, chat, source replay and lookup trigger no recovery or model
calls for this answer. Missing proof can leave it pending. Lost authority
or expiry can also hide the receipt. Keep the original source, Worker ID,
domain revisions and database. No second host queue is needed.

Without the option the previous behavior applies. Ordinary `ask()` and
conversational clarification prompts retain their existing paths.
[Immutable readers](#recover-an-immutable-reader) cannot enable this option.
An exposed continuation still has the existing limits on replay after a
crash.

## Existing exact commands

For a dedicated, preauthorized command channel, use the other form of the same entry point.

```js
export default defineSuperAgent({
  work, channel, commands, authorize: currentCommandGrant,
  readOnlyPlan: { scope: exactReadScope, authorize: checkOriginalAndPlan },
  execute: async (packet, signal) => readReport(packet, signal),
});
```

This form uses `defineReturnCommands`. The existing WorkPlugin matches and plans
the original local command, rechecks execution authorization through
`recheckAttemptAuthorization` and verifies the report independently. The Worker
receives the domain's TaskPacket unchanged. Set `resources` on the connection for
any required Worker labels. This path only starts exact roots and accepts no
conversation amendments. The host retains any external binding authority.

The default mode is `read_only`. Only opt into a custom mode by pinning one
complete, trusted read-only AuthScope and synchronously checking the actual plan
and original registration. Never derive this pin from event data. Require exact
resource, action, restriction and note values. Treat application-defined actions
as untrusted until their read-only semantics are established by the host.
Privileged plans and unverified completion remain unavailable.
