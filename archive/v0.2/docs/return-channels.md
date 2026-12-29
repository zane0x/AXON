# Private replies for ordinary root tasks

A host can opt individual admissions into one private return channel. Ordinary
HTTP events, plugin registrations and unbound tasks keep their existing shared
notification behavior. There is no default private destination.

## Host setup

Install AXON, supply a WorkPlugin and explicitly select a trusted local module.

```sh
./node_modules/.bin/axon router start --db ./catalog.db --plugin ./catalog.mjs \
  --return-channels ./channels.mjs
```

The module exports a nonempty default array of `ReturnChannel` from `axon/sdk`.
Each entry owns one unique source name. For example, a local bridge might
provide authenticated observations, an authorization lookup and a transport.

```js
// channels.mjs
import { catalog } from "./local-bridge.mjs";

/** @type {import("axon/sdk").ReturnChannel[]} */
const channels = [{
  source: "books",
  principalId: "catalog-operator",
  revision: "rev-1",
  start(emit) {
    return catalog.subscribe(async observation => {
      const item = await catalog.authenticateAndCheckScope(observation);
      if (!item) return;
      await emit({
        source: "books", eventId: item.messageId, occurredAt: item.timestamp,
        kind: item.kind, subscriptionKey: item.localThreadKey,
        payload: { text: item.text },
      }, item.opaqueConversationRef);
    });
  },
  stop() { return catalog.unsubscribe(); },
  authorize(target) { return catalog.mayReplyNow(target); },
  deliver(reply) { return catalog.sendOnce(reply.deliveryId, reply); },
  receipt(target) { return catalog.lookup(target.deliveryId); },
}];
export default channels;
```

Use one explicit relative (`./` or `../`) or absolute module path. Code in this
module runs with host privileges. It must authenticate and scope each observation,
filter echoes, and derive the opaque reference from trusted platform state. Keep
addresses, secrets and recipient metadata out of **every** event field, including
payload, text and local correlation keys. Treat reply text as untrusted content.
Pass only the intended display fields to the platform.

- Return from `start` after connecting. Await each `emit` before checkpointing.
  Success can include ignored or duplicate events. It says nothing about task
  completion. On failure retry the same stable identity. `stop` is optional.
- Supply plain JSON events up to 64 KiB with an ISO timestamp. Use nonempty,
  trimmed strings up to 1024 UTF-16 units without control characters for source,
  principal, revision, opaque reference and local keys. Never recycle a reference.
  Change revision on any change of recipient mapping or transport identity.
- Event IDs and dedup keys must be stable and unique within a source and
  principal. Replaying a key with a different revision or reference fails.
  Group and subscription equality also require the exact revision and reference.
  A WorkPlugin sees scoped keys. Use a stable subscription key on the request
  and amendments. Different sources can both use local thread `7`.
- Only this `emit(event, conversationRef)` binds an origin. A generic source's
  `emit(event)` remains unbound. Do not feed a private inbox to both paths.
  The Router reserves `axon.return.v1/` for scoped keys. It records the origin
  with the pending event, then binds it in the root creation transaction.
  A follow-up cannot replace that binding. No route data is added to task
  context, Worker packets, prompts or shared notification payloads.

## Matching a preapproved command

For a WorkPlugin that expects original local identifiers, use
[private command receipts and the optional adapter](return-commands.md).
The low-level comparison below remains available to projected-ID consumers.

Before calling `emit`, the host must authenticate the complete command and
bind its sender and conversation to the approved platform scope. Use a fixed
source and principal from trusted configuration. A WorkPlugin can compare
against that independent approval without learning the conversation address.

```js
import { isDeepStrictEqual } from "node:util";
import { deriveReturnEventId } from "axon/sdk";

const issuer = { source: "books", principalId: "catalog-operator" };
const approved = {
  eventId: deriveReturnEventId(issuer, "7"),
  dedupKey: deriveReturnEventId(issuer, "request-7"), // undefined if absent
  source: issuer.source, occurredAt: "2026-01-01T00:00:00Z",
  kind: "catalog.request", payload: { text: "List titles" },
};

// Use as the read-only WorkPlugin's matches method.
function matches({ eventId, dedupKey, source, occurredAt, kind, payload }) {
  return isDeepStrictEqual({ eventId, dedupKey, source, occurredAt, kind, payload }, approved);
}
```

Pass the **local** IDs to `emit`. The Router applies this same pure function
once to each ID. Anyone can compute it, so equality alone grants no authority.
Group and subscription keys have a separate scope. Keep any other command
fields in your checks and validate follow-ups independently of initial admission.

The projection preserves existing v1 IDs across restarts with no data rewrite.
It excludes the revision and reference so a conflicting replay still fails.
An ignored event stays ignored on replay, even after fixing the matcher. For
a new command obtain fresh approval and fresh local IDs.

## Delivery and receipts

`authorize(target)` must return exactly `true` on a live check before each
send or receipt lookup. The target contains `source`, `principalId`, `revision`,
`conversationRef`, `deliveryId`, `taskId`, `attemptId`, `inputVersion` and `kind`.
A missing, replaced, denied or throwing channel withholds the reply. Restoring
the exact configuration and permission can release still-current work. For
an opted-in review, explicit denial expires that review.
Keep the final permission check at the transport boundary too. A call already
in flight cannot be retracted.

`deliver(reply)` receives those fields plus `summary` and a verified
`result_ready` with `conclusion` or a current `needs_input` with `requestId`,
`questionKind`, `prompt` and optional `options`. A host that also enables
[verification follow-up](verification-follow-up.md) can receive a separate
`review_required` with `review.prompt` and the exhausted budget. It carries
no worker request or conclusion. Other notices for the task
are suppressed. Questions wait during uncertain execution. Answered, replaced
or superseded questions expire, including changes during authorization.

Use the stable `deliveryId` for destination-side deduplication. Both `deliver`
and optional read-only `receipt(target)` return one of these strings.

| Outcome | Router behavior |
| --- | --- |
| `sent` | Commit receipt and outbox success together. |
| `not_sent` | Definite non-delivery. Permit a fresh authorized attempt on a later flush. |
| `unknown` | Preserve uncertainty. Only a definitive lookup can resolve it. |

The Router commits uncertainty **before** calling the transport. A crash,
exception, invalid return or missing acknowledgement cannot authorize a resend.
Without `receipt`, an uncertain delivery stays withheld. A stale row can be
suppressed without establishing the outcome of an earlier call. There is no
external exactly-once guarantee. On shutdown the host gates new calls and drains
started work. A stuck adapter can force exit after five seconds.

## Scope and migration

Use one Router writer per SQLite database. Protect that database and backups
as private data. Authorized Router operators can still inspect work. This
feature controls reply delivery and confers no input, approval or action rights.
It does not provide tenant access control. Bindings and receipts extend the
existing events, tasks and outbox. Bound tasks skip stdout, generic notifiers,
attention fan-out and the optional machine-result export, even after a restart
without the module.

Only newly admitted ordinary verified root plans are supported. Child review,
child plans, goal owners, continuation, approval gates, monetary budgets and
verification opt-out are unsupported here. Specialized decision, scoped input,
triage and ordinary shared paths retain their own contracts. There is no
recipient inference, transfer to a new revision, retroactive binding or
supported downgrade to an older writer. Back up before migrating.

The [installed consumer](../test/fixtures/return-consumer.mjs) and its
[catalog adapters](../test/fixtures/return-catalog.mjs) exercise the CLI and
public SDKs with two local receivers, an amendment and an interrupted receipt.
Run `pnpm test:smoke` to build and test the production tarball.
