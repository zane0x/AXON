# One private availability alert

With this build installed as `axon`, run the synthetic library on Node 22.

```sh
node node_modules/axon/examples/run-alerts.mjs
```

From a checkout, run `pnpm build` and then `node examples/run-alerts.mjs`.
The [driver](../examples/run-alerts.mjs) uses temporary files, a local
Router, a separate [Worker](../examples/alerts-worker.mjs) and loopback
transport. It needs no accounts, models or external services.

1. The reader asks about Rivers. The answer is **Rivers is on loan.**
   The private digest offers **Notify you once this week when Rivers is available?**
   Archive has an answer without an offer.
2. Only the reader's authenticated confirmation enables a check. Idle
   time, a passive reply, a guest, a bot, a guessed handle and 100 fresh
   copies of the same fact trigger no extra decisions, reads or notices.
3. The reader revokes Maps during verification. Rivers and Stars become
   available while the reader is busy. The independent reads wait.
4. The driver replaces the Router without starting another Worker.
   Stars has lost consent. Only Rivers passes the live check. The original reader receives **Rivers is
   available.** A receipt lookup confirms the lost acknowledgement.
   Another restart, replay and subsequent changes produce no more notices.

## Connect a trusted adapter

Use a single `defineSuperAgentHost` with split execution, `ownership: "router"`,
`memory`, `durableIntake` and [attention](super-agent.md#choose-which-results-interrupt).
The [host](../examples/alerts-host.mjs) uses `privateAgentDelivery` and adds
`attention.receipt`. Keep the [starter](assistant.md) unchanged if the reader
doesn't need reminders. Multi-source hosts reject these options.

Set `alerts.feed` to a trusted observation source, `alerts.revision` to a
stable policy version and `alerts.ttlMs` to the offer lifetime. Rotate the
revision when the rule or permission contract changes. Expiry starts with
the offer and cannot exceed the original private request's expiry. The
Router uses its existing clock (`RouterService.now` in tests).

| Host callback | Responsibility |
| --- | --- |
| `offer({target, scope, conclusion})` | For a verified report, return a key, baseline revision and value, desired `when` value, plain-text prompt and short notice. Return `false` or `undefined` to omit the offer. |
| `current(grant)` | Synchronously check live consent and feed access for the exact confirmation ID, original target, scope, feed, key and expiry. Called at confirmation, verification and delivery, including after restart. |
| `verify(change, signal)` | Independently read the approved source and check the key, revision and value. Only literal `true` within five seconds qualifies. Keep this read-only. Never reserve a book. |

Keep both `inbox.alerts` methods inside the authenticated `source.start`
adapter. Never expose them to the Worker, model output or free text.

* Attach `digest.offers` to their respective `item` delivery IDs as private
  buttons. Pass the opaque `offerId`, `kind` (`confirm` or `revoke`), unique
  source action `id`, signed-in `principal`, `conversationRef` and ISO
  `occurredAt` to `respond`. A confirmation requires the exact original
  digest to have a positive receipt. A replay cannot renew the rule.
* Call `publish({feed, key, eventId, occurredAt, revision, value})` only for
  authenticated library events. Use a unique ID per feed, an ISO timestamp
  and increasing positive integer revisions per key. Values are JSON up
  to 1,024 bytes. Object key order is immaterial. Equal values advance
  the watermark without work. While a change is held, its latest equal
  revision replaces the pending verification input without resetting the
  window. An in-flight or uncertain delivery keeps its original receipt.
  Late, unrelated or replayed facts stay quiet.

## Verification and delivery

The first matching change is recorded as a pre-verification admission and
waits on the normal attention flush. If the Router is replaced before initial
authorization finishes, startup or a normal attention flush reconciles that
admission with fresh grants; earlier pre-verification admissions lacking queue,
check, notice, or reservation metadata are migrated safely on open, while
interruption during `verify` itself remains fail-closed. Once the
reader can be interrupted, the Router calls `verify` against the current
source, even if the hold spanned a restart without another feed event.
Reject a stale revision or changed value. Rejection, interruption during
verification or a conflicting event prevents disclosure. If the reader
becomes busy during the read or a newer matching revision supersedes a
successful check before transport, the next release needs a fresh check.
Receipt lookups do not repeat verification. The CLI uses its existing
supervisor. Embedders can call `router.flushPendingNotifications()` when the
reader returns. No scheduler polls the catalog or revisits idle rules.

`hold` defers delivery. `silent` and `available` suppress the reminder.
Before `interrupt` can deliver, the Router checks the original report,
ownership, membership, scope, consent, expiry and remaining allowance again.
Enforce current access at the transport too. Display `summary` privately
when `reminder === true`. There are no new result items.

Deduplicate on the reminder's own `deliveryId`. The Router reserves the
single notice before calling `attention.deliver`. Only `sent` confirms it.
On an uncertain outcome, `attention.receipt` can look up the same envelope
up to three times across restarts. Only a definitive `not_sent` permits
another attempt with a fresh independent check. An unresolved receipt stays uncertain. Never resend it
from the application.
