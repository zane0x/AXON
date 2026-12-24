# Read-only conversations (optional SDK host)

Use ReadOnlyConversationHost from axon/sdk when a transport needs to answer
questions before a goal has been chosen. This is not a Router endpoint,
SourceAdapter, transport, task/worker API, or task-bound follow-up decision.
Nothing runs until an embedding host opts in.

For direct general replies, bounded on-demand read-only tool loops, and natural
follow-up context across intervening explanations, see the optional
[Read-only conversational agent](./conversational-agent.md) (`ReadOnlyConversationAgent`
and `SqliteConversationAgentJournal`). This strict typed host remains unchanged.

```ts
import { ReadOnlyConversationHost, SqliteConversationJournal } from "axon/sdk";

const journal = new SqliteConversationJournal("/operator-state/conversations.db");
const host = new ReadOnlyConversationHost({
  journal,
  readScope: (binding, signal) => readAuthorizedGoalCards(binding, signal),
  propose: (text, signal) => classifyGoalQuestion(text, signal),
});
const result = await host.handle({
  binding: { actorId: verifiedActorId, conversationId: verifiedConversationId },
  messageId: stableIngressMessageId,
  inReplyTo: verifiedQuotedReplyId, // only trusted reply/quote metadata
  text: incomingText,
}, {
  ready: (binding, signal) => acquireEgressOpportunity(binding, signal),
  // Atomically revalidate membership AND exact projected disclosures when
  // the transport itself can delay; return true only on confirmed delivery.
  send: (binding, reply, signal, disclosure) =>
    sendAuthorizedPlainText(binding, reply, signal, disclosure),
});
```

The adapter functions are illustrative, not AXON APIs. Authenticate the
sender/channel, namespace immutable IDs across accounts, and use a private
reply surface if shared-room members lack access. Do not take IDs from
message text or model output. Router HTTP's shared bearer and privileged task
records are not per-actor proof. The trusted readScope callback checks live
membership and goal grants for the exact actor/conversation pair on every call.
It returns denied or visible with only the deliberately authorized projection
(maximum twenty goals). Use stable goal IDs, safe display titles and enumerated
phases/blockers. Never project raw transcript, evidence, artifacts, free-form
reasons or secrets. An exception means unavailable, not denied or visible-empty. For cross-goal
queries, optionally return `complete: true` only when the bounded snapshot
covers every currently visible goal for this binding, regardless of filter.
Never include hidden goals or let their number affect completeness. Omitted
or false completeness means the result is partial, even when no matches exist.

The planner sees only the current normalized text and an abort signal. It
cannot get actor metadata, prior messages, goal records or arbitrary tools.
It must propose exactly one of:

- `{kind:"overview"}`
- `{kind:"pending"}` for visible goals whose phase is waiting for input or
  approval. This does not say which goals the actor has authority to resolve.
- `{kind:"blockers"}` for visible goals reporting a blocker other than "none",
  including "unknown" where the category is unavailable.
- `{kind:"status"|"blocker"|"decision",target:{title:"Exact displayed title"}}`
- The same queries with `target:{previous:2}` for an earlier overview item.
- `{kind:"read_only"}` for action requests such as continue or approve.

Extra keys, free-form replies and identifiers are not accepted. After
planning, the host reads a fresh scoped snapshot after transport readiness and deterministically
renders plain-text facts. An absent/hidden goal has the same result. Same-name
matches ask for clarification. Ordinals require the exact prior delivered
overview ID echoed by trusted reply/quote metadata, scoped to the same actor
and conversation. There is no implicit latest pointer. Missing, dropped and
unconfirmed overview IDs cannot resolve a reference.
Cross-goal pending/blocker lists intentionally have no numbered selections.
Use a visible title or request an overview to select a goal. They return
`pending` or `blockers` for complete matching results, `empty` for complete
absence, and `partial` when coverage is unconfirmed. Existing proposals and
their reply behavior are unchanged.
Verifying means execution ended and the result awaits verification, not that
the goal completed. Nothing writes goals, launches work, changes approval or
spends execution budget.

The host bounds queries to one proposal, two scope reads, 20 goals, 2,000
UTF-16 code units of input and 100 per title. The shared deadline defaults
to 3 seconds (maximum 30), with bounded active turns and unsettled callbacks.
Providers must honor abort signals; the SDK cannot preempt synchronous code.
The SDK does not return or cache raw reply text: it calls the trusted sender
once after a fresh disclosure read at actual transport readiness, passing
the exact allowed projections to the sender. This is not atomic with an
asynchronous platform send. The adapter must verify current membership and
each exact projection atomically with its external send where required, or
decline delivery. Filtered replies carry immutable `reply.query` metadata
(`kind` and `complete`). At an asynchronous send, validate the queried
snapshot's completeness and exact matching projection set/order against
current authorization and state, not just the listed goal grants; even an
empty disclosure can represent a stale completeness/absence assertion.
Do not queue, retain, or send stale payloads under
membership-only authorization; the delivery callback can return uncertainty.

The SQLite journal atomically claims a stable message for the actor and
conversation before planning. Same normalized text is a duplicate; changed
text under that ID conflicts. It persists hashes and bounded ordinal
references, never text, titles, identities, replies or transcripts. Retain
the same journal across restarts and protect its files. Confirmed overview
references expire with their individual claims. Defaults are a
24-hour replay window, 5,000 total claims and 100 per conversation/actor
pair. At capacity new work is refused, not evicted. Replay protection does
not cover expiration, clock jumps or replacing the journal. Alternative
journals must implement equivalent atomic and bounded semantics.

A claim is not delivery: a crash after claiming can lose the reply. The SDK
does not cache authorized reply text or resend an uncertain send. The stable
reply ID can serve as a transport idempotency key; without that guarantee the
transport should not retry an uncertain send. This is not exactly-once
external delivery.
