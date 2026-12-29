# Verification follow-up

A catalog worker reports three available titles. The host counts two. With one
correction allowed, AXON can return a single verified answer or ask the reader
to check the discrepancy. The default is off.

| Worker results | What reaches each reader | Task state |
| --- | --- | --- |
| 2 | One verified count | `COMPLETED` |
| 3, then 2 | One verified count | `COMPLETED` |
| 3, then 3 | One `review_required` asking the reader to check the selection | `VERIFYING` |

In the last case the worker has stopped, no input request is open, and
`reworkBudget` reports `used: 1`, `remaining: 0` and `rework_budget_exhausted`.
Show `summary` and `review.prompt` together. The host decides how a person can
inspect the result, revise the input or stop. Delivery grants no permissions,
records no answer and starts no further work.

## Minimum configuration

Use SQLite and a trusted local plugin. Install the
[example plugin](../test/fixtures/review-catalog.mjs) as `./catalog.mjs`,
provide `[["./catalog.mjs","catalog-checker","r1"]]` in `principals.json` and run

```sh
axon router start --db ./catalog.db --plugin ./catalog.mjs --plugin-principals ./principals.json
```

The example uses synthetic data and test receivers. Replace those with your
own catalog and destinations. Connect a read-only worker. For an embedding
host the equivalent registration is
`plugins.use(plugin, { goalPrincipal: { principalId: "catalog-checker", revision: "r1" } })`.
Assign identities in host configuration, use a separate worker identity and
change the revision when trust or policy changes.

1. Register `createActionableNotificationPolicy()` with `ctx.registerNotificationPolicy`
   to filter background failures. Register shared notifiers with stable, unique
   names. The CLI also registers stdout. For exclusive delivery configure
   [the original channel](return-channels.md) and admit the event through its
   authenticated `emit`.
2. On selected `read_only` roots return `verificationFollowUp: true` and
   `reworkPolicy: { affinity: "none", maxReworks: 1 }` from `createInitialPlan`.
   Keep verification enabled. Check the actual catalog independently in
   `verifyResult`. Treat worker conclusions and metadata as claims.
3. Add a pure synchronous method to that WorkPlugin. It receives the current
   rejection, task, phase, goal, attempt and input identifiers, and durable
   `used` and `remaining` counts. Check any domain restrictions on every call.
   Return `null` to withhold. For example,

```js
followUpRejected({ verification, remaining }) {
  if (!verification.reasons.includes("catalog_count")) return null;
  return remaining
    ? { action: "rework", instructions: "Count only available entries." }
    : { action: "review", summary: "The count still differs after one correction.",
        prompt: "Please check the list and decide whether to revise the selection or stop." };
}
```

The Router owns this opt-in loop. It skips generic DecisionPolicy triggers
for these roots. Existing generic notifications cannot create a typed review.
Only a current trusted rejection can drive the hook. A finite allowance is
required. The audit and debit commit with the rejection. A repair uses normal
dispatch and `packet.context.reworkInstructions` at the same input version.
It consumes the allowance even if later withheld. Execution uses the existing
worker resources. No paid integration, new grant or approval is provisioned.
Keep approval, child, Goal Owner, native recovery, monetary and continuation
workflows separate. Leave the flag unset on those plans.

## Input changes during work

For example, a reader narrows “count all items” to “count only blue items”
while the worker runs or in reply to a clarification. The assignment stays
at v1. For a v2 correction the Router checks the original assignment and
acceptance, each matching `attempt.append_input` and the worker's ordered
`processed` acknowledgements through v2. A missing version, a negative reply
or a `submitted` receipt alone leaves the rejection for manual handling.
These checks run before verification and again before acting on a rejection.

Verify the latest selection independently using the current plugin context.
Approve only versions your host can verify. A repair keeps the goal and
current context. Its `packet.context.reworkInputs` lists the acknowledged
updates in order, each with `inputVersion`, `content`, `substantive` and an
optional `inReplyToRequestId`. Treat this list as input data. It describes
updates already reflected in the context, so avoid applying them twice.
The allowance follows the task across edits. If the corrected attempt is
also rejected, any approved review names the latest verified input version.

## Delivery boundaries

AXON rechecks the durable task, latest result and verification, budget, plugin
identity, scope and policy output before handing off. Changes during a wait
can invalidate the next delivery. Cancellation, new input versions, resolution
and revoked permission suppress obsolete reviews. Recovery uses the existing
outbox. Keep one active Router per database.

- Shared reviews snapshot the configured names. Each resolved `notify` is
  recorded separately. On restart only unconfirmed names are eligible.
  Keep names bound to the same destination. A crash between an external send
  and receipt persistence, or a throw after sending, can repeat a call.
  Deduplicate by `idempotencyKey` at the receiver.
- Private reviews use only the original authorized conversation. Each call
  requires a fresh `authorize`. Explicit denial expires the review. Unknown
  outcomes require read-only `receipt` resolution by stable `deliveryId`.
  Only definite non-delivery permits retry. There is no shared fallback.
- A call already in flight cannot be recalled. The transport must enforce
  permission through send time. Normal verified results keep their existing
  delivery behavior. The host supplies trustworthy verification and wording.

`pnpm test:smoke` installs the packed SDK and runs the
[consumer](../test/fixtures/review-consumer.mjs) with a real `WorkerClient`,
local receiver stubs, cancellation, replacement and two restarts. The
[input update cases](../test/fixtures/updated-consumer.mjs) exercise both
destinations, including a second update and incomplete acknowledgements.
