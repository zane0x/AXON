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
- **Local planning** gets the original request text, summary and admitted scope.
  Return a goal with 1–12 steps of up to 500 characters each. AXON supplies the
  read-only assignment, runs a live pre-start check and tracks the attempt.
  `execute(job, { ask, signal })` runs the domain work and returns a text report.
  Awaiting `ask` keeps the same execution alive through a Router restart while the
  Worker stays up. A correction during computation aborts the outdated calculation
  and evaluates the new input on that attempt. Honor the signal. The adapter has
  four live slots. It cannot confirm cancellation. To survive Worker replacement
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
