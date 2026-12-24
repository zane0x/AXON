# Scoped conversational runtime (optional SDK host)

Use `ScopedConversationHost` from `axon/sdk` if a channel wants general
explanations, on-demand read-only goal facts, and a natural follow-up to a
confirmed single-goal reply. This host is opt-in and provider-neutral. It does
not replace `ReadOnlyConversationHost` or its strict quoted-overview rules.
There is no new Router endpoint, worker operation, task mutation, approval,
generic tool executor, or provider-specific dependency.

```ts
import { ScopedConversationHost, SqliteConversationJournal,
  matchesScopedDisclosure } from "axon/sdk";

const journal = new SqliteConversationJournal("/operator-state/conversation.db");
const host = new ScopedConversationHost({
  journal,
  allowedTools: ["status", "blocker", "risk"],
  authorize: (binding, signal) => checkLiveChannelMembership(binding, signal),
  readScope: (binding, signal) => readAuthorizedGoalCards(binding, signal),
  propose: (turn, signal) => trustedModelAdapter(turn, signal),
});

const result = await host.handle({
  binding: { actorId: verifiedActorId, conversationId: verifiedConversationId },
  messageId: stableIngressMessageId,
  text: incomingText,
}, {
  ready: (binding, signal) => acquireEgressOpportunity(binding, signal),
  send: (binding, reply, signal, disclosure) =>
    sendUnderCurrentPolicy(binding, reply, signal, disclosure, matchesScopedDisclosure),
});
```

The integration functions are illustrative, not AXON APIs. The host owns
the policy, authenticated transport, authorized projection, provider and
delivery implementation. Use namespaced stable actor/channel/message IDs
from verified ingress, never model-supplied IDs or a shared Router bearer.
Only use a reply surface on which all recipients may receive the result.
`authorize` checks live membership separately from task scope, so a general
answer invokes no task-data lookup. `readScope` is called only after an
allowlisted goal-read request; it must supply a current bounded, already
authorized projection (at most 20 safe title/phase/blocker goal cards,
never task records, raw reasons, secrets, transcripts or evidence). Set
`complete:true` only when every currently visible goal is covered; hidden
goals must not affect the result.

## Provider protocol

The provider gets only the current normalized input, a boolean indicating
whether the journal has a confirmed selection, the immutable allowed-tool
names and the bounded list of categorical tool outcomes ("found",
"not_found", "ambiguous"). It does not receive goal IDs, goal cards, raw tool
output, prior utterances, or callbacks. The provider adapter translates its
own model API to exactly one proposal per turn:

- `{kind:"direct",text:"A general explanation"}`, only before any lookup,
  for questions that do not require task data or request an action.
- `{kind:"tool",name:"status"|"blocker"|"risk",target:{title:"Exact visible title"}}`
  asks AXON to resolve a card from the authorized bounded snapshot; use
  `target:{selected:true}` for a natural follow-up on the confirmed goal.
  The explicit host allowlist may omit any or all of these names.
- `{kind:"finish"}` after one or more tool calls renders the collected cards
  deterministically. "risk" means current reported phase/blocker, not risk
  prediction or permission advice. If the scope is partial, results are
  limited to the available cards. A hidden and absent match are indistinguishable.
- `{kind:"clarify"}` for ambiguity or unclear intent.
- `{kind:"read_only"}` for action requests such as changing, continuing, or
  approving a goal. The runtime refuses and has no way to execute a change.

The provider is a trusted integration responsible for classifying general
versus factual versus action requests and generating accurate general
explanations. Arbitrary model prose cannot be proven truthful or safe by
schema validation; label it as provider explanation with an explicit statement
that this run performed no task lookup or action. Do not configure task-data,
write, network-action or credential tools on the provider for this integration.
Use only a provider permitted to process the incoming question and categorical
outcomes. A provider cannot extend the allowlist through a prompt or proposal;
unrecognized or extra fields, disallowed tools, and direct prose after any
lookup are rejected. Task-derived statements are never arbitrary model prose.
A user saying "approve" or conversing about a goal confers no authority.

A deterministic synthetic provider can return the following sequence:

```ts
const fakeProvider = (turn: ScopedModelTurn): ScopedModelProposal => {
  if (turn.outcomes.length) return { kind: "finish" };
  switch (turn.text) {
    case "What is verification?":
      return { kind: "direct", text: "Verification checks whether a result matches its acceptance criteria." };
    case "How is Compile progressing?":
      return { kind: "tool", name: "status", target: { title: "Compile" } };
    case "What's its current risk?":
      return { kind: "tool", name: "risk", target: { selected: true } };
    case "Continue it":
      return { kind: "read_only" };
    default:
      return { kind: "clarify" };
  }
};
```

Import the model turn/proposal types from `axon/sdk`. The fake provider is a
test example, not a natural-language classifier.

## Authority, delivery and recovery

The SDK confirms membership before invoking the provider; on a lookup it
checks membership and captures the authorized bounded projection. At actual
transport readiness it rechecks membership; if the turn used task data,
it reads a new projection and rejects stale, revoked, or changed snapshots
(including completeness or additions/removals that alter absence or ambiguity).
The unique-goal selection is based only on the authorized available snapshot.
The model cannot turn its proposed title, tool outcome, or conversation
history into a grant. Membership is checked once more after the fresh projection.

The immutable disclosure proof binds the verified actor/conversation pair
and, when applicable, a digest of the entire canonical projected snapshot
(including completeness). Goal order is not significant: this host has no
ordinal references. The transport must revalidate the proof atomically with
egress where policy or state can change asynchronously. Call
`matchesScopedDisclosure(disclosure, binding, currentAuthorized, currentScope)`
with live membership and a newly authorized snapshot, or just live membership
for a direct reply. This pure helper is not itself an authorization authority
or an atomic external-send implementation. If the host cannot enforce the
check at actual delivery, decline rather than deliver stale facts; return
true only on definitive delivery. Do not queue past the deadline or retry
an uncertain send.

### Opt-in structured fact view for localized rendering (`exposeFacts`)

Set `exposeFacts: true` on `ScopedConversationOptions` when a trusted channel
renderer needs to localize the exact facts selected and authorized by AXON
without parsing English reply prose or rebuilding goal matching:

- When omitted or `false` (default), `reply.facts` is absent and reply keys
  remain `id`, `code`, and `text`. `ReadOnlyConversationHost` is unchanged.
- When `true`, `reply.facts` (`ScopedFactView`) is attached **only** on
  `code: "facts"` deliveries — never on `direct`, `clarify`, `read_only`,
  `denied`, or `stale` — and `ScopedDisclosure` uses
  `kind: "snapshot_facts"` carrying a domain-separated canonical `factsHash`
  over the exact ordered observations (strict discriminated shapes, no extra
  keys, bounded 1..3 entries, per-observation `complete`).
- `reply.facts` is deeply frozen and bound to `ScopedDisclosure.snapshotHash`,
  `ScopedDisclosure.factsHash`, and `complete`. Each entry in `observations`
  (`ScopedFactObservation`) contains `{ tool, outcome, complete }` plus, only
  when `outcome === "found"`, safe `{ title, phase, blocker }`
  (`ScopedSelectedGoalFacts`). Raw goal IDs, unselected goals, raw task records,
  evidence logs, and action authority are never exposed.
- Hidden and absent targets produce indistinguishable `outcome: "not_found"`
  observations; duplicate matching titles produce `outcome: "ambiguous"` with
  no goal fields; partial scope sets `complete: false` on both `facts` and
  each observation.
- Pass `reply.facts` as the 5th argument to
  `matchesScopedDisclosure(disclosure, binding, currentAuthorized, currentScope, reply.facts)`.
  A `"snapshot_facts"` proof **requires** the exact matching `facts` view
  (rejecting stripped/missing views, extra keys, empty arrays, altered fields,
  injected unselected/hidden goals, or added/deleted/reordered observations).
  A `"snapshot"` or `"membership"` proof never validates a `ScopedFactView`.
  Note: `matchesScopedDisclosure` is a pure integrity/freshness validator, not
  an authentication mechanism by itself.
- `ScopedModelTurn` is unchanged: the model provider still receives only
  `text`, `hasSelection`, `allowedTools`, and categorical `outcomes`, and
  direct explanations still perform zero task reads.

The existing SQLite journal stores bounded opaque claim/fingerprint and
selection hashes under a separate namespace from the quote-only host.
Only a confirmed delivered fact reply with one unique resolved goal selects
that goal; a confirmed ambiguous/missing/multi-goal fact reply clears selection.
Any confirmed clarification also clears it, including a clarification without
a lookup, so a slower earlier reply cannot replace the clarification with a
selection. A direct explanation or
plain action refusal preserves the previous confirmed selection. The journal atomically claims each message and snapshots its latest prior
confirmed selection in one SQLite immediate transaction. This is the state
at claim, not proof that the user saw the earlier reply. A confirmation
that arrives later cannot change this turn's selected target. Latest
selection is by ingress claim sequence, not delivery completion order;
an earlier slow reply cannot overwrite a newer confirmed selection. No
assumption about the preceding goal is made across actor/channel boundaries.
The previous selection is only usable if its hashed target matches a freshly
authorized card. No raw input, model reply, tool payload, title, actor or
transcript is stored by the runtime. For host-supplied journals implement
atomic claim-and-selection snapshots, bounded TTL,
capacity, and retention. See [the existing journal contract](read-only-conversations.md)
for defaults, restart and replay-window limitations. The two SDK hosts have
separate namespaces: the embedding adapter must route each stable ingress
message to exactly one host and pin that route throughout the replay window,
or enforce external cross-host idempotency. Invoking both hosts for one ingress
message is not deduplicated by their separate journals. It is not exactly-once
external delivery. Claims persist after failure or uncertainty during the
configured replay window; no automatic reissue.

Bounds: 4,000 UTF-8 bytes of input, 2,048 bytes of direct provider prose, at
most four model turns (default four, including explicit finish), at most
three fixed canonical read requests, at most two bounded scope reads, a
shared 5-second default deadline (maximum 30 seconds), default eight active
turns/unsettled callbacks (maximum 32 per host instance). Pending callbacks
remain charged even after timeout; callbacks must honor abort signals.
The SDK cannot preempt synchronous callbacks or guarantee global provider
concurrency across independent host instances; enforce deployment-wide
resource limits at the host. The journal's global/per-scope claim capacities
also bound replay state. Returned outcomes distinguish authentication,
authorization, provider/tool failures, malformed ingress, stale snapshots,
budgets, timeouts, uncertain sends and duplicates without returning diagnostic
secrets. Any send failure or send timeout is uncertain, not retryable. No
raw model input or output is returned or retained by the SDK.
