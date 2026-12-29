# One allowance for private role calls

Run the synthetic library example from a directory with AXON installed.

```sh
node node_modules/axon/examples/run-roles.mjs
```

The [driver](../examples/run-roles.mjs) starts the installed CLI and a separate
Worker on loopback. All proposals, tools, prices and receipts are deterministic
local fixtures. The temporary Router token lives in memory. There are no model
requests, provider credentials or real charges.

| Saturday lookup | Assessment | Plans | Reader decisions | Tool reads | Verifier | Confirmed units | Deliveries |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Cap 15 | 1 | 1 | 3 | 2 | 0 | 12 | 0 |
| Cap 16 | 1 | 1 | 3 | 2 | 1 | 16 | 1 |
| Wrong answer, cap 16 | 1 | 1 | 3 | 2 | 1 | 16 | 0 |

The in-memory tariff assigns 1, 2, 3 and 4 fictional units to the four
roles. The two actual reads cost zero. Three remaining units cannot cover
verification. Even a fully settled answer needs independent verification.
A lookup and exact replay after process replacement add no calls or deliveries.

## Wire the installed SDK

The [shared configuration](../examples/roles-meter.mjs) imports
`openAgentAllowance` from `axon/sdk`. Open it on the [Host](../examples/roles-host.mjs)
with the authenticated `principalId` first. The [Worker](../examples/roles-worker.mjs)
opens the same file and authorization with identical settings, omitting
`principalId`. Supply the resulting `allowance` handle to both
`defineSuperAgentHost` and `defineSuperAgentWorker`. Omit the option on both
sides to keep the original behavior.

```js
import { openAgentAllowance } from "axon/sdk";

// Inputs come from trusted configuration. Keep the same absolute expiry on restart.
const allowance = openAgentAllowance({
  database: "roles.db", authorizationId: "weekend", agent: "hours", scope: "hours",
  principalId: process.env.HOURS_READER, costUnit: "UNIT", capAmount: 5, expiresAt,
  profiles: {
    assessment: { provider: "desk", revision: "a1" },
    planner: { provider: "agenda", revision: "p1" },
    reader: "local", verifier: "local",
  },
  authorize, meter,
});
```

- Use one Router-owned private conversation, durable intake, one read-only
  scope, split execution, memory on both sides and the versioned Worker planner.
  Optional `plannerSchedule` settings must match. This path excludes progress
  replay, continuations, repair, successor assignments, alerts, summaries,
  multiple sources and conversation proposal recovery.
- Each role selects a fixed provider and revision or explicitly declares
  deterministic local code. A metered verifier needs a separate identity.
  Use `execute: reader.execute` directly from `defineAgentReader` for a metered
  reader. Its per-job tool permissions, reads, model turns and evidence checks
  still apply. Only deterministic code belongs in the other callbacks.
- The optional operation ID reaches `conversation.propose(view, signal, id)`,
  `planner(job, { signal, operationId })`, `reader.propose(view, id)` and
  `verify(job, report, signal, id)`. Local roles get no ID and consume no units.
  The SDK passes no private channel, policy, meter or allowance to these
  callbacks or the executor. Keep trusted adapters separate from model code.
  JavaScript closures and OS access remain the host's responsibility.
- Provide a synchronous live `authorize(call)` and an independent meter with
  stable `id` and `revision`. Its synchronous `quote(call)` must return a
  trustworthy positive integer upper bound `{ costUnit, maxAmount }`.
  Its `lookup(call)` returns a verified usage record tied to the exact
  `operationId`, or no evidence. These hooks see the role, provider, revision,
  operation ID and version. Never derive a grant, receipt or price from model
  output. Keep tariff and usage lookups local and fast.

## Storage and recovery

The host supplies one durable SQLite file shared by trusted local processes
and a reliable clock. Use a separate file from the Router's private inbox.
AXON uses its existing monetary authorization, reservation, clock, evidence
and conflict tables. A random window identity binds Worker selection to that
file. Retain the file, its WAL and the original authorization ID. Reopening
with a changed reader, scope, tier, price source, cap or expiry fails. A new
authorization is a separate explicit grant. Copying or deleting the ledger
can defeat the shared limit. This adapter provides no distributed coordination.

An immediate transaction reserves the upper bound before each invocation.
The operation key pins the window, role, event or task, version and reader turn.
The receipt lineage binds the input and quote by digest. No prompt or reply
body is needed in the monetary ledger. An abort signal, timeout or missing
reply cannot free the reservation. A corrected task in the example retains
one 2-unit reservation after cancellation, blocks a competing request, settles
the old call and delivers only version 2. Its three reader decisions and
independent verifier run locally.

Read `allowance.summary()` for confirmed `actualAmount`, held
`outstandingAmount`, spendable `availableAmount` and blockers. Inspect
`allowance.reservations()` for individual operations. An interrupted call
can still be `reserved`. Indeterminate evidence retains the upper bound for
reconciliation. Only immutable final evidence of no further usage can settle
it. Conflicting evidence or overrun blocks further metered calls.

After restart, use `allowance.reconcile(operationId)` with the original
trusted meter. The delayed-receipt fixture keeps that one proof in the
driver's memory across Host and Worker replacement. A real host must retain
or recover its own independent evidence. Settlement updates accounting only.
A failed assignment stays failed. Without proof the hold can last indefinitely.
There is no automatic retry, polling, tier substitution or background provider.
`allowance.revoke()` stops new metered reservations and still permits late
settlement. Close each handle with `allowance.close()` after callbacks drain.
