# What needs my reply?

Ask in the current private conversation. The reader sees a short page with
the question first, then blockers, observed progress and verified results.
For example, after restarting a library assistant the reader might see

```text
Needs you
• Find a book — Your reply is needed
Blocked or waiting
• Review returns — Prior execution unconfirmed
• Gym hours — Execution failed. No verified result
• Check locker — Verification failed. Work stopped
• Courier pickup — No compatible worker online
Observed progress
• Scan shelves — No new work observed
Recent results
• Library hours — Verified result · held while busy
```

## Run the installed examples

Use Node 22 with the built package installed as `axon`. These examples run
on loopback with synthetic files. From a checkout run `pnpm build` and
remove the `node_modules/axon/` prefix.

```sh
node node_modules/axon/examples/run-day.mjs
node node_modules/axon/examples/run-history.mjs
node node_modules/axon/examples/run-wait.mjs --overview
node node_modules/axon/examples/run-assistant.mjs --overview
```

The [library driver](../examples/run-day.mjs) replaces both processes,
revokes a scope, observes one shelf twice and then two shelves, and answers
the branch question. The reader can open **Rivers** before any notification.
Only when the reader is free does the regular digest deliver three results.
An incorrect locker number stays private even after restart.

The [subscription example](../examples/run-wait.mjs) waits for four outside
publications. None calls for a reader decision. The [assistant starter](assistant.md)
checks both catalog and revision requests using the same private inbox.

## Stopped work

The [history example](../examples/run-history.mjs) uses the installed CLI
and `axon/sdk`. From a built checkout pass the CLI path explicitly with
`node examples/run-history.mjs dist/cli/index.js`. Four requests arrive
before the Worker connects. A reader runs out of turns, a read throws,
one candidate fails independent verification and one report reaches the
reader. The example restarts both processes, repeats the checks while a
different room has work in progress and then revokes the first room's access.

With `overview: true`, keep the complete original message in the private
source. During its intake lifetime, `await inbox.lookup(original)` and an
exact redelivery can still confirm `duplicate` and `routed` for a stopped
job. Keep the receipt and all its keys inside the source. This confirms
admission only. It grants no correction, continuation or retry. Use the
authorized overview and detail for the outcome and `inbox.report` for a
verified result. Active observation can legitimately return `null`.

| Reason | Evidence |
| --- | --- |
| `execution_failed` | The task and its accepted attempt failed with no verified output. A processed failure after acceptance of the current input adds a `failed` event. |
| `verification_failed` | A verifier rejected the candidate. The candidate stays private. |
| `retry_pending` | An explicit retry reopened the task. A new execution is unconfirmed. |
| `unknown` | Evidence is incomplete. No failure is inferred from diagnostic text. |

Current membership, source, policy, room, expiry, input version and
ownership still apply. A withdrawal blocks the original receipt. Overview
and detail also check conversation and per-item transport permissions.
Only a verified report can add a conclusion or a delivery state. Reading
history never sends a warning or repeats the request.

## Add a private overview

Set `overview: true` alongside `ownership: "router"`, `durableIntake` and
`conversation` on a Super Agent or its split host. For multiple sources,
opt in on each desired surface. See the [library host](../examples/day-host.mjs).
In the existing conversation provider, use a strict proposal for a fresh request.

```ts
if (!clarification && text === "What needs me?") return { kind: "overview" }
```

The Router renders the first page as a normal private `progress` reply.
The provider cannot supply status text, a task selection or a destination.
The conversation records its own reply and receipt. Existing `progress`
proposals still support their quoted numbered choices.

For authenticated controls, use the `inbox` passed to `source.start`.
Get the principal and room from the transport. Keep the selected item's
reference in private button metadata. Never accept an identity from chat text.

```ts
import { describeAgentOverview, type AgentInbox, type AgentOverviewRequest } from "axon/sdk"

async function firstPage(inbox: AgentInbox, room: AgentOverviewRequest) {
  if (!inbox.overview) return
  const page = await inbox.overview({ ...room, limit: 5 })
  if (page.state === "unavailable") return
  return { text: describeAgentOverview(page, "zh-CN"), items: page.items, next: page.next }
}
```

- Pass `next` as `cursor` with the same identity and room to continue.
  Pages default to eight items and allow one to ten. Within each group,
  newer requests come first. Only `partial` has a next page. `ready` ends
  the list and `empty` means no visible items. `unavailable` has no fields
  beyond its state. Start fresh after an expired or invalidated cursor.
- Call `await inbox.detail?.({ principal, conversationRef, ref })` for one
  selected item. A stale or unauthorized selection yields `undefined`.
  References and cursors expire within five minutes and stop working on
  Router replacement. A changed visible list or grouping invalidates paging.
  Every read also checks the original request's lifetime and current access.
- Set `conversation.language: "zh-CN"` for progress and overview labels,
  and `attention.language: "zh-CN"` for digest headings, including with
  `privateAgentDelivery`. Both default to English. Render application titles,
  questions and verified conclusions as plain text in their original language.

## How to read the evidence

Only a live clarification with a matching confirmed delivery to this reader
can put a task in **Needs you**. An unresolved withdrawal takes precedence.
A queued answer is distinct from a processed Worker receipt. A subscribed
wait, an inactive link and missing authority are separate cases. If an
outside grant cannot be established, the dependency may be unknown or the
item hidden. A missing admission record alone never proves refusal. Only a
matching ignored event can establish non-admission for a pending request.

The short timeline uses available request, admission, assignment, latest
input, processed acceptance, question, verification and delivery evidence.
Missing times or receipts are left out. It contains no transcript. A stopped
verification exposes only the failure. Verified results distinguish held,
ready, privately available, uncertain and confirmed delivery. Only a
confirmed receipt adds a delivery event.

Independent observations use the Router's heartbeat and progress timeouts.
The first confirmed unit count sets a baseline. A repeat shows no change,
a sustained repeat can flag a stall, and a higher count proves advancement.
The host keeps at most 128 comparison samples in memory. After eviction or
restart it needs fresh observations. A heartbeat alone proves no advancement.

The page reads unexpired inbox entries in this room to rank authorized work.
The host checks conversation delivery permission and each routed item's
return target. Before a receipt exists, `authorize` may see an authorization-only
`purpose: "overview"` target with a synthetic delivery ID and, before assignment,
`attemptId: "unassigned"`. This check never sends anything. Keep authorization
and attention decisions read-only and fast. Authorization shares a five-second
budget per read. The typed reads do not admit, resume, verify, notify or
schedule work. They require no administrative endpoint or background service.
