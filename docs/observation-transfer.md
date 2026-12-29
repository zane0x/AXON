# Reconfirm a corrected request after transfer

A private, read-only task can be waiting for evidence with its original Worker offline. Its owner can select a compatible replacement. If the owner corrects the request before the replacement has been offered work, the Router keeps the correction on that task and waits for fresh consent. A click on the old choice cannot authorize the new words.

## Try the installed example

Run this from a consumer that installed a package built from this tree.

```sh
node node_modules/axon/examples/run-reconfirm.mjs
node node_modules/axon/examples/run-reconfirm.mjs --digest
```

The example uses the installed CLI, SQLite, WebSockets, two Worker identities and separate processes. The Router and replacement restart before confirmation, while waiting for evidence and after delivery. The script checks that both exact corrections can be recalled, the latest report is verified, and a replay cannot repeat execution or delivery. It creates and removes its own temporary database. The private chat, clicks, CI output, material, grant and delivery transport are local fixtures. There is no external delivery or model call. No cost is measured.

With `--digest`, the same private room follows two CI threads concurrently. A private progress request gets an immediate answer while background delivery is on hold. The owner corrects one transferred task and confirms that task again. The example holds the progress transport open across a supervisor tick and switches the owner to available. Both results wait until the reply completes, then travel in a single digest. The transport saves the envelope but loses its acknowledgement. After a restart the host checks the original receipt and asserts that neither task ran or sent twice. The owner then selects a single result to extract the short passing commit. The Worker receives only that item’s history and the owner retrieves the answer privately.

## Configure a trusted private adapter

Use `defineSuperAgentHost` with Router ownership, durable intake, memory and two private surfaces. Register a separate authenticated observation source, project bounded public facts and subscribe through the original request. Give both Workers distinct allowed IDs and the same scope, revision, planner settings, memory and continuation revision. Use a read-only continuation without progress replay, scheduled planning, role allowances or repair. See [the host](../examples/reconfirm-host.mjs) and [the Worker](../examples/reconfirm-worker.mjs).

Bind the authenticated observer and thread to a new direct request in one call.

```js
const original = { ...request, kind: "request" }
if (!inbox.follow) return
const receipt = await inbox.follow(original, { source: "ci", thread: "release" })
if (receipt.stage !== "routed" || !receipt.taskId || !receipt.following) return
const admitted = await inbox.lookup(original)
const progress = inbox.observe(original)
const edit = { ...newMessage, kind: "correction", replyTo: original.id }
await receive(edit)
const proof = await inbox.lookup(edit)
```

Store the exact original and correction, including their own IDs and timestamps. A lookup is read-only. Only a routed receipt proves admission. The Router commits the task, link and inbox receipt together before any Worker can start. A missing grant or occupied thread cannot produce an unlinked task. The adapter chooses the link from authenticated metadata. Neither chat text nor a planner can add a subscription. Replaying with a different link, omitting it, using it on a correction or quoting a message cannot retarget the request.

For a transport that includes its authenticated link in the original, `receive({ ...original, follow: link })` uses the same transaction. In that form retain the complete message including `follow` for lookup and replay. Choose one form per message. A live subscription yields `following: true` on admission and exact lookup. An uncertain response calls for an exact lookup. Never fall back to an unlinked request.

The separate `inbox.subscribe(original, link)` interface remains available for requests that did not require a link at intake. Use `inbox.unsubscribe(original, link)` to retire the binding. For an atomic follow request this stops further work even before the first observation. The original thread stays reserved.

Set `observationWait` and `transfers` on the original chat surface in `sources`. The observing surface retains independent authorization. The host-wide `observations` list registers and projects the feeds. Keep an independently approved manifest on the host. The synchronous grant must check the authenticated scope, original room, task, checkpoint, both Worker IDs and requested input version. Return no grant on denial. Allow the Router to recheck every previously approved version for the same grant. Rotate the epoch on revocation, including changes while the Router is offline.

```js
const chat = {
  ...existingChat,
  observationWait: {
    satisfies(input, fact) {
      return passesForCurrentRequest(input, fact)
    }
  },
  transfers: {
    revision: "v1",
    grant(query) {
      if (mayTransfer(query)) return { epoch, name, sha256 }
    }
  }
}
```

Import `observationSnapshotId` from `axon/sdk` to compare the snapshot identity across processes. Call `observationSnapshotId(name, sha256)` with the same name and lowercase 64-character SHA-256 digest. The identifier alone grants no authority.

Each Worker uses `observationSnapshot: { name, sha256, read }` on `defineSuperAgentWorker`. Its synchronous `read()` returns local bytes. Park with `control.waitForObservation(name)` and validate the same name in the continuation parser. The approved data must remain immutable. Only the digest identifying the snapshot is advertised. An observation is data, never a new instruction or approval.

## Bind a click to the displayed input

The adapter owns authentication, the private UI and durable storage of clicks. In `source.start(receive, inbox)`, use the same control for initial selection and reconfirmation. Take the task and version from the authenticated original. Display the exact corrected words from the private conversation and the same selected pair. Keep the version returned by inspection with that prompt.

```js
const control = inbox.transfers
const detail = inbox.observe(original)
if (!control || !detail) return
const request = {
  principal: original.principal, conversationRef: original.conversationRef,
  taskId: detail.task.taskId, inputVersion: detail.task.inputVersion,
  fromWorkerId, toWorkerId
}
const version = control.inspect(request)
if (!version) return
const click = await showAndAuthenticateConfirmation(request, version)
if (!click) return
const action = { ...request, version, id: click.id, occurredAt: click.occurredAt }
await saveAction(action)
const accepted = control.confirm(action)
const status = control.lookup(action)
```

If the integration uses a [correction menu](amendment.md), a confirmed `amend` action selects the request and records its new words. Follow it with a separate prompt using `inbox.transfers` for the same task and pair. Reusing the menu click cannot grant permission to continue.

Always authenticate the clicking human again. Use a unique source action ID and an ISO timestamp at or after the last task update, no later than Router time and at most five minutes old. Never refresh a permit under a previous click. A stale or repeated click returns `false`. After restart or a lost reply, look up the exact saved action on the newly authenticated inbox. An undefined lookup supplies no evidence of approval.

## Group verified results in the same private room

The original chat surface can also set `overview: true`, `attention` and optionally `successor.approve`. A progress request uses the conversation's `overview` proposal. Only verified result notices enter the digest. In `attention.decide`, return `"hold"` while busy and `"interrupt"` when ready. Grouping respects the source, principal, revision and room. An unrelated surface can keep its direct delivery or supply its own policy.

For results based on observations, `observationWait.satisfies` also checks whether the latest evidence still applies before disclosure. Make this a repeatable, synchronous check against the current material. If one result goes stale while the owner is busy or during authorization, the other eligible results can still go out together. Return `false` only when the material is known to be stale. The Router permanently suppresses that pending result. Throw on a temporary read failure so the Router can retry the check on a later flush.

An uncertain send keeps the original group intact. Even if material changes, `attention.receipt` checks the exact saved group after current authority, membership and artifact checks. An `"unknown"` receipt never releases a second send. A `"sent"` receipt settles the group. Only `"not_sent"` releases the reservation. The Router checks each item and records any proven invalidation in the same transaction that releases the group. A later flush can retry unreadable items, even across restart. Restoring the old bytes cannot revive a result already suppressed. A stale result cannot be opened or selected for further work.

Use `attention.deliver(digest)` to send the group and `attention.receipt(digest)` to query the exact reserved envelope after an unknown outcome. Keep both handles from [`selectDigestItem(digest, item)`](super-agent.md#revise-one-result-in-a-digest) for each authenticated button. Only a confirmed delivery can start a revision. A selected report retains its own earlier corrections and projected evidence with the `observation` label. Other items and their permissions stay separate.

## Read progress and receipts

- `inbox.observe(original)` reports `pendingTransfer: true` and `waitingFor: "reconfirmation"` when a new human edit needs consent. With fresh health, `observeTaskProgress` reports `waiting_reconfirmation`. A private overview places it in the group that needs the owner's attention. A fact alone never requests consent.
- `lookup` returns `reconfirmation_required` for the last selection awaiting a new decision. After a fresh confirmation, the old action returns `superseded` and the new one returns `selected`. The task ID, executor pair, successor attempt, original checkpoint and original assignment packet stay fixed. Reconfirmation appends a decision and consumes the click in one transaction.
- A **newer matching fact after confirmation** is required. For example, v1 parks, v2 fails CI, v3 changes the request and selects a replacement, v4 corrects it again. After confirmation at v4, v5 can resume. If v5 arrived before confirmation, inspect and approve v5 with a fresh click and wait for v6. The fact sequence after the latest selection must cover every version. Another correction requires another decision, even with identical text.
- `processed` means the Router recorded the replacement's acceptance of the release. Only the decision used for that release can report it. Use `inbox.report` for independent verification and delivery status.

The replacement must be registered and compatible for inspection and confirmation. It may disconnect while waiting. A changed manifest, lost membership, stale policy or missing receipt can block progress. An in-flight offer or uncertain release stays fenced. Never create a new selection or automatically resend it to resolve uncertainty. Keep the same SQLite database and a single active Router. This protects AXON's release of the read-only continuation. External side effects and transport deduplication remain the application's responsibility.
