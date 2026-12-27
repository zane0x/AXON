# One read-only Super Agent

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

## Supply the domain and transport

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
  four live slots. A host execution cannot confirm cancellation. To survive Worker replacement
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
  latest `input`, current `inputVersion` and `history`. History starts with
  the exact request at v1 and includes each correction and clarification
  answer as `{ inputVersion, input }`. No sender, address or receipt is exposed.
  `AgentJob` adds the checked `goal` and `steps`. The input snapshots are frozen.
- Each message is limited to 4000 UTF-16 code units. The maximum history is
  32 versions including the request. An excess update supersedes earlier
  work, with receipt reason `input_history_overflow`. Execution stops with no
  result. Inspect the task and issue a shorter request. Missing history also
  prevents completion.
- A correction while computing aborts the earlier signal and starts a new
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
  read-only scope and current policy including the open owner `workBinding`.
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
