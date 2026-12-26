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
  A `"snapshot"`, `"membership"`, or `"membership_topic"` proof never validates a `ScopedFactView`.
  Note: `matchesScopedDisclosure` is a pure integrity/freshness validator, not
  an authentication mechanism by itself.
- `ScopedModelTurn` receives `text`, `hasSelection`, `allowedTools`, and
  categorical `outcomes` (plus optional `topic` only when
  `topicRetention.enabled === true`); the model provider still never receives
  task facts, and direct explanations still perform zero task reads.

### Opt-in structured direct notice view for localized rendering (`exposeDirect`)

Set `exposeDirect: true` on `ScopedConversationOptions` when a trusted channel
renderer needs to localize the required no-lookup disclosure on direct provider
explanations without parsing English `reply.text` or retaining raw model output
outside the validated reply:

- When omitted or `false` (default), `reply.direct` is absent, reply keys
  remain `id`, `code`, and `text`, and `proof.directHash` is omitted.
  `ReadOnlyConversationHost` is unchanged.
- When `true`, `reply.direct` (`ScopedDirectView`) is attached **only** on
  `code: "direct"` deliveries — never on `facts`, `clarify`, `read_only`,
  `denied`, or `stale`. `reply.text` keeps the existing default English notice
  followed by the validated body.
- `reply.direct` is deeply frozen with exact keys
  `{ notice: "general_explanation_no_lookup", body }`, where `body` is the
  exact trimmed, validated provider prose (max 2,048 UTF-8 bytes, no control
  characters except `\n`). Transports can emit their localized notice exactly
  once followed by `reply.direct.body`, even when `body` contains the English
  notice or newlines.
- The model has no control over `notice`: extra fields on
  `{ kind: "direct", ... }` are rejected as `model_error`, and direct replies
  after any lookup remain rejected as `model_error`. A localized notice must
  still explicitly identify a general model explanation and state that no task
  lookup or action occurred.
- When `exposeDirect: true`, `"membership"` and `"membership_topic"` proofs
  carry a domain-separated canonical `directHash`. Pass `reply.direct` as the
  **7th argument** to
  `matchesScopedDisclosure(disclosure, binding, currentAuthorized, currentScope, reply.facts, topicCheck, reply.direct)`.
  Omitting `reply.direct`, altering `notice` or `body`, adding extra keys,
  passing `reply.direct` on a proof without `directHash` (including `"snapshot"`
  and `"snapshot_facts"`), or failing live membership/topic checks fails closed.
  `matchesScopedDisclosure` is a pure in-process integrity/freshness validator,
  not a standalone authentication mechanism or atomic external-send
  implementation.

### Opt-in evidence-based reasoning over authorized goal sets (`reasoning`)

Configure `reasoning` on `ScopedConversationOptions` when a host wants a
trusted reasoning provider to inspect a bounded set of visible goals, make
follow-up detail reads based on what it observed, and return a structured,
evidence-bound comparison without exposing raw goal IDs, credentials, or
arbitrary tool execution:

```ts
reasoning: {
  enabled: true,
  capabilities: ["list_goals", "selected_goals", "goal_status", "goal_blocker", "goal_risk", "goal_detail", "goal_facts_batch"],
  readDetail: (binding, goalId, signal) => readAuthorizedDetailFacts(binding, goalId, signal),
  allowedFactKeys: ["viewer_role"], // 1..8 predeclared safe keys (required for goal_facts_batch)
  maxBatchGoals: 10,              // default 10, range 1..20 observed goals per batch read
  maxSelectedGoals: 10,           // default 10, range 2..20 ordered goals retained for selected_goals
  maxReads: 3, // default 3, range 1..5 (enables maxModelTurns up to 6)
  exposeBudget: true, // opt-in (default false): attach immutable turn.reasoningBudget
}
```

- When omitted or `enabled: false` (default), `ScopedModelTurn.capabilities`,
  `ScopedModelTurn.observations`, and `ScopedModelTurn.reasoningBudget` are
  omitted, `read` and `synthesize` proposals are rejected as `model_error`, and
  `maxModelTurns` remains capped at 4. `ReadOnlyConversationHost` and
  `SqliteConversationJournal` are unchanged.
- **Opt-in technical budget hint (`reasoning.exposeBudget`)**:
  - Defaults to `false`. When omitted or `false`,
    `ScopedModelTurn.reasoningBudget` is omitted so existing consumers retain
    their exact prior turn shape and behavior. Invalid non-boolean values fail
    closed with `RangeError` at construction (even when `enabled: false`).
  - When `reasoning.enabled === true` and `reasoning.exposeBudget === true`,
    each callback receives a deeply frozen `ScopedReasoningBudget` built from
    the host's actual validated limits:
    - `maxReads`: validated limit on reasoning read calls per turn (`1..5`,
      default `3`).
    - `readsUsed`: logical reasoning read calls completed so far
      (`0..maxReads`); a multi-goal `goal_facts_batch` counts as `1`.
    - `remainingReads`: `maxReads - readsUsed` (read allowance only,
      independent of model turns).
    - `maxModelTurns`: validated limit on total provider proposal callbacks in
      the turn (`1..6`, default `4`).
    - `modelTurnsUsed`: proposal callbacks completed before the current
      callback (`0..maxModelTurns - 1`, **exclusive** of the current callback).
    - `remainingModelTurns`: proposal callbacks remaining **inclusive** of the
      current callback (`maxModelTurns - modelTurnsUsed`, always `>= 1`).
    - `remainingModelTurnsAfterCurrent`: proposal callbacks remaining **after**
      the current callback completes (**exclusive** of the current callback:
      `remainingModelTurns - 1`, `0` on the final usable model round).
    - `canRead`: `true` only when no legacy `tool` call has occurred in this
      turn, `remainingReads > 0`, and `remainingModelTurnsAfterCurrent > 0`
      (leaving at least one later callback to synthesize or clarify).
  - The hint is immutable and contains only those 8 primitive fields — no task
    facts, goal IDs, user/conversation identifiers, credentials, or mutable
    internal state. It is strictly advisory: enforcement remains exclusively in
    the host (illegal extra reads still stop with `budget` before a new tool
    call), and it confers no authority, credits, or access to data.
- **Typed read capabilities**:
  - `list_goals` reads the authorized bounded snapshot with optional filters
    (`phase`, `blocker`, `onlyBlocked`, `onlyPending`) and returns opaque
    `goalRef` / `snapshotRef` values, `complete`, `totalVisible`, and safe
    `{ goalRef, title, phase, blocker }` summaries.
  - `selected_goals` (`{ kind: "read", capability: "selected_goals" }`) is
    opt-in and enables reauthorized follow-ups to the ordered set of goals
    (`2..maxSelectedGoals`, default `10`, range `2..20`) from the most recent
    confirmed `synthesis` reply (`needsClarification !== true`) in the same
    actor/conversation scope — stored separately in the opt-in
    `conversation_selected_groups` table while keeping legacy
    `conversation_replies.ids` strictly 0 or 1 hash (`'[]'` for multi-goal
    syntheses, never falling back to a prior single) so older binaries
    (`alpha.45`–`alpha.53`) never fail with `selection.length > 1` /
    `unavailable`:
    - When omitted from `capabilities`, `hasSelectedGoals`,
      `selectedGoalCount`, and `maxSelectedGoals` are omitted from
      `ScopedModelTurn`, multi-goal syntheses clear selection to `[]`, and
      `claimWithSelection` suppresses any multi-goal row left in a shared
      journal without crashing or resurrecting an older single selection.
    - When enabled, `ScopedModelTurn` adds `hasSelectedGoals`,
      `selectedGoalCount` (`0` when none, `2..maxSelectedGoals` when retained),
      and `maxSelectedGoals`. It exposes no goal IDs, titles, or task facts
      before an authorized read, keeps `hasSelection: false` for multi-goal
      sets (never inferring a single choice on `{ selected: true }`), and
      preserves the retained set across `direct` explanations and `read_only`
      refusals with zero `readScope` calls.
    - Oversized syntheses (`> maxSelectedGoals`), `needsClarification: true`,
      empty syntheses, and confirmed `clarify` replies clear the retained set
      to `[]`. Reopening with a smaller `maxSelectedGoals` suppresses an
      oversized retained set without silently truncating it.
    - On read, the host checks budget, live `authorize`, and fresh `readScope`,
      resolves every retained entry strictly by hashed goal ID in exact
      preserved order (never by title, never admitting newly visible unrelated
      goals), and returns `outcome: "not_found"` if **any** member is missing,
      deleted, revoked, or absent from the current snapshot.
    - Enabling `"selected_goals"` is **safe by construction**: it automatically
      enforces resolved-selection fencing (`requireResolvedSelection`), requires
      the journal to implement `resolveClaim`, `rememberSelectedGoals`, and
      `isSelectionSnapshotLive`, and rejects explicit
      `requireResolvedSelection: false` with `RangeError`. Legacy behavior when
      `"selected_goals"` is omitted remains unchanged.
    - Mixed-TTL superseding entries stay active across both candidate and
      older binaries (`alpha.45`–`alpha.53`):
      - Two additive SQLite triggers
        (`conversation_selected_groups_supersede_on_reply` on
        `AFTER INSERT ON conversation_replies`, and
        `conversation_selected_groups_fence_on_unresolved_delete` on
        `AFTER DELETE ON conversation_claims WHEN OLD.resolved = 0` guarded
        against claims that already have a confirmed `conversation_replies` row)
        execute atomically inside SQLite even when an older binary writes
        replies or runs duplicate-triggered garbage collection without any
        candidate process observing the transition. In addition to deleting or
        scrubbing existing `conversation_selected_groups` rows, both triggers
        record a bounded `conversation_selection_fence` for live earlier pending
        (`selection_fenced = 1, resolved = 0`) claims so delayed ACKs arriving
        after old-binary writes/GC drop the superseded group in
        `rememberSelectedGoals`.
      - When `rememberSelectedGoals` supersedes an older live reply or pending
        claim with a shorter claim TTL, the usable group row in
        `conversation_selected_groups` keeps its unextended `claim.expires_at`
        while only a single compacted per-scope legacy `'[]'` tombstone in
        `conversation_replies` (keyed by a deterministic per-scope synthetic
        `reply_key`, keeping at most `1` synthetic tombstone per scope without
        touching genuine message keys or accumulating unbounded rows under
        repeated turnover) lives up to that older live reply's expiry so older
        default binaries never resurrect superseded single selections.
      - Default opt-out compatibility on pure pre-feature `alpha.53` journals is
        preserved: `latestSelectionEntry` consults
        `conversation_selection_fence` only when resolved-selection fencing is
        enabled (`requireResolvedSelection` or `"selected_goals"`), while the
        compacted `'[]'` tombstone prevents multi-goal transitions from
        resurrecting older single goals on default readers.
      - **Known pre-existing rollback limitation**: unmodified `alpha.45` /
        `alpha.48` raw legacy readers ignore `conversation_selection_fence`
        altogether. If a longer-TTL single goal is followed by a shorter-TTL
        uncertain turn or explicit `clarify` (whether written by the candidate
        or stock `alpha.53`) and you roll back to a pre-fence `.45`/`.48`
        reader, that raw legacy reader can still select the older authorized
        single goal (`alpha.53` with `requireResolvedSelection: true` suppresses
        it). Keep implicit selection disabled when rolling back to pre-fence
        binaries after uncertain turns.
    - On claim, the host defensively copies and freezes `claim.selection` and
      `claim.selectedGoals` before validation so mutable custom journal
      wrappers cannot alias or reorder validated group hashes, and binds any
      retained group to its exact `selectionSource`
      (`{ sequence, expiresAt, groupHash }`, where `groupHash` is a
      scope-bound domain-separated digest of the exact ordered goal hashes and
      `expiresAt` is the unextended group expiry). It revalidates liveness
      against the persisted monotonic journal clock via
      `isSelectionSnapshotLive` before provider exposure, before and after
      `selected_goals` reads (zero `readScope` calls if expired), before
      `goal_detail` reads, before every observation-bearing `propose` callback,
      and again at egress readiness. Observed expiry persists the clock
      high-water and purges expired rows so wall-clock rollbacks cannot
      resurrect a group.
    - Overlapping turns follow strict ingress claim order without silent
      substitution: a pending earlier claim suppresses later turns at claim
      time even if it ACKs late; a delayed ACK for an older sequence never
      disrupts a newer retained group; and if a newer reply or fence supersedes
      or clarifies a captured source while a turn is in flight, liveness
      revalidation fails closed with `stale` (or `false` from
      `matchesScopedDisclosure`).
    - When a synthesis used `"selected_goals"`, `ScopedDisclosure`
      (`kind: "snapshot_synthesis"`) carries `selectedGoalsSource` and
      `ScopedSynthesisView` carries matching `selectedGoalsDependency`, which
      uses the `axon.scoped-conversation.synthesis.v2.selected-goals` domain
      for evidence alone, v3 with preferences, or v4 when a displayed
      suggestion mapping was exposed. Ordinary
      syntheses without `selectedGoalsDependency` preserve the exact
      `axon.scoped-conversation.synthesis.v1` hash domain for reciprocal
      compatibility with `alpha.53`. Trusted egress adapters must call
      `journal.readLiveSelectionState(binding, disclosure.selectedGoalsSource)` and pass
      `selectionCheck: { nowMs, currentSelection }` inside the 8th argument
      (`synthesisCheck`) of `matchesScopedDisclosure`. Missing, expired
      (`nowMs >= expiresAt`), mismatched, stripped, or cross-supplied
      selection metadata fails closed.
    - It counts as `1` read against `maxReads` and `reasoningBudget`, honors
      TTL expiry, duplicate/conflict replay, and actor/conversation isolation,
      composes with `goal_detail`, `goal_facts_batch`, and existing
      `snapshot_synthesis` disclosure checks, and grants no new action
      authority.
  - `goal_status`, `goal_blocker`, and `goal_risk` inspect one target resolved
    by `{ ref }`, `{ title }`, or `{ selected: true }` and return minimal
    capability-specific fields (never raw `goal.id`).
  - `goal_detail` requires a host-supplied `readDetail(binding, goalId, signal)`
    returning `{ status: "denied" }`, `{ status: "not_found" }`, or
    `{ status: "visible", goalId, complete?, facts }` (0..8 unique key/value
    pairs; key `/^[a-z][a-z0-9_]{0,31}$/`, trimmed single-line value ≤ 120
    chars without control or line/paragraph separators). Extra fields,
    mismatched `goalId`, or malformed content fail closed as `tool_error`
    without leaking diagnostics.
  - `goal_facts_batch` (`{ kind: "read", capability: "goal_facts_batch", goalRefs, keys }`)
    is opt-in and reuses `readDetail` to read a predeclared allowlist of safe
    fact keys (`allowedFactKeys`, 1..8 unique keys) across up to
    `maxBatchGoals` (default 10, range 1..20) previously observed `goalRef`s in
    one logical read round. Physically, the host invokes `readDetail`
    sequentially per goal (bounded by `maxBatchGoals` and the shared turn
    deadline/callback limit), running a shared guard before **every** goal
    detail read in batch and freshness-recheck loops (including `i = 0`, right
    after provider callbacks): check live `authorize`, await fresh `readScope`
    matching the original snapshot digest, and recheck live `authorize` again
    before invoking `readDetail`. Separate host callbacks cannot prove
    atomicity against arbitrary external races, so host callbacks must still
    enforce scoped access atomically on each read. It strips
    unrequested keys from both provider observations and `evidence.detailFacts`,
    preserves per-goal attribution (`found` with `detailComplete`, projected
    `facts`, and `missingKeys`, or `not_found`), and reports `requestedCount`,
    `coveredCount` (counting **only** `found` goals with `detailComplete: true`
    and zero `missingKeys`), and `batchComplete`. Unobserved `goalRef`s fail
    with `stale`, disallowed keys with `model_error`, over-budget batches with
    `budget`, and denied goals with `denied`.
- **Adaptive multi-step synthesis**:
  - Before every observation-bearing `propose` call (including after
    asynchronous `readScope`, `readDetail`, or `authorizeTopic` callbacks), the
    host rechecks live membership, any retained topic exposed on step 0, exact
    snapshot freshness, and all inspected detail states (including negative
    `not_found` results), re-reads `readScope` after async detail/topic
    callbacks, and finishes with a final `authorize` check plus synchronous
    `isTopicSnapshotLive` check so revoked or stale observations are never
    handed to the provider. Because JavaScript cannot guarantee multi-source
    atomicity across independent async callbacks, trusted provider integrations
    must still check combined current authorization, snapshot, and details at
    their actual disclosure boundary or decline.
  - On each turn the provider sees `turn.capabilities` and deeply frozen
    `turn.observations` (each tagged `obs:1`, `obs:2`, …). Direct prose after
    any read and mixing classic `tool`/`finish` with reasoning
    `read`/`synthesize` in one turn are rejected as `model_error`.
  - `{ kind: "synthesize", evidence, suggestions?, needsClarification? }`
    binds each evidence item to observed `goalRef` and `observationRefs` and
    emits/verifies **only observed fields**: `goal_status` contributes `phase`
    only, `goal_blocker` contributes `blocker` only, and
    `list_goals`/`goal_risk`/`goal_detail` contribute both.
  - Optional `classification` values are deterministically checked against
    observed fields only: `can_progress` requires a non-terminal active phase
    (`queued`, `running`, `verifying`) with observed `blocker: "none"` (no
    pending gate or unknown/reported blocker); `non_terminal` marks any phase
    other than `completed`/`failed`/`cancelled`; other classifications are
    `blocked`, `needs_input`, `needs_approval`, `in_progress`, `completed`,
    `failed`, `cancelled`, and `detail_observed`. Contradictory or
    unobserved-field claims are rejected as `model_error`.
  - Optional `suggestions` (up to 5 single-line items, ≤ 240 UTF-8 bytes) are
    always separated from verified evidence and labeled with
    `suggestionsNotice: "provider_suggestion_unverified"`.
  - Coverage is explicit and distinct from `scopeComplete`: `coverage` is
    `"full"` only when the scope is complete, unfiltered, free of
    missing/ambiguous reads, all inspected details are visible and complete,
    any requested batch fact coverage is complete, and every visible goal is
    cited; `"filtered"` when a filtered-only view matched all visible goals
    (`complete: false`); and `"partial"` otherwise (`complete: false`).
  - When `"goal_facts_batch"` was used, `ScopedSynthesisView.factCoverage`
    (`{ keys, inspectedGoals, completeGoals, totalVisible, complete, goals }`)
    explicitly records per-goal requested fact-field coverage (`complete`,
    `missing_keys` with sorted `missingKeys`, `partial_detail`, or `not_found`)
    separately from visible collection coverage. A requested key absent from a
    goal's detail marks that goal `missing_keys` (never counted complete),
    forcing `factCoverage.complete: false`, `coverage: "partial"`, and
    `complete: false`. `factCoverage` is committed inside `synthesisHash` and
    every per-goal outcome is revalidated against fresh `details` in
    `matchesScopedDisclosure`. Empty `evidence: []` is rendered honestly as
    `"No goal evidence cited"` (not a verified zero-match predicate) alongside
    the observed fact coverage status.
- **Freshness & egress verification**:
  - At readiness, the host re-reads the authorized goal snapshot and every
    inspected goal detail (including negative `not_found` outcomes on
    `{ title }` / `{ selected: true }`), rechecks any retained topic exposed
    on step 0, fails with `denied` or `stale` if anything changed or was
    revoked, and rechecks live membership.
  - `ScopedDisclosure` uses `kind: "snapshot_synthesis"` binding
    `snapshotHash`, `synthesisHash`, (when any `goal_detail` outcome was
    observed, including `not_found`) sorted `detailGoalRefs` plus `detailHash`,
    and (when a retained topic was exposed on step 0) `topicPolicyGeneration`
    plus exact `topicSource`. `synthesisHash` explicitly commits the topic
    dependency inside `ScopedSynthesisView.topicDependency` (either its exact
    `{ policyGeneration, topic, sequence, expiresAt }` tuple or explicit
    absence), and `matchesScopedDisclosure` requires exact proof/view parity so
    stripping or substituting topic metadata fails closed.
  - Pass `{ synthesis: reply.synthesis, details }` as the **8th argument** to
    `matchesScopedDisclosure(disclosure, binding, currentAuthorized, currentScope, reply.facts, topicCheck, reply.direct, synthesisCheck)`.
    Supply `details` (using `{ status: "not_found", goalId }` for negative
    detail outcomes) whenever `detailHash` is present, and pass `topicCheck`
    as the 6th argument whenever `topicSource` is present. Missing, tampered,
    stale, or revoked evidence/details/topic, or cross-supplying
    `synthesisCheck` on any other proof kind, fail closed. Use
    `resolveScopedGoalRef(binding, scope, goalRef)` to resolve an opaque
    `goalRef` back to the exact currently authorized card.
    `matchesScopedDisclosure` remains a pure in-process validator, not a
    standalone authentication mechanism or atomic external-send implementation.
- **Follow-up, idempotency, and isolation**:
  - General questions still perform zero `readScope` / `readDetail` calls.
  - A failing read (`tool_error`) does not disable subsequent general
    questions.
  - Only a confirmed, unambiguous single-goal `synthesis`
    (`needsClarification !== true`) sets the scoped `{ selected: true }`
    follow-up selection; `needsClarification: true`, multi-goal, or empty
    `synthesis` clears it (matching `clarify`/`facts` semantics), and
    uncertain deliveries never promote selection.

### Remembering which goals the displayed suggestions concerned

The order of a comparison's evidence and the order of recommendations on
screen can differ. Set `reasoning.suggestionBindings: true` alongside enabled
`"selected_goals"` to keep the second order. The option defaults to off and
the constructor rejects enabling it without that capability.

```ts
reasoning: {
  enabled: true,
  capabilities: ["list_goals", "selected_goals"],
  suggestionBindings: true,
}
```

The four-argument `send` retains its boolean acknowledgment contract. If both
the option and the transport's `sendWithSuggestions` method are present, the
host calls that method in place of `send` for qualifying multi-goal syntheses
with suggestions. Return its receipt only after definitive delivery. The
following transport assumes that the channel
atomically checks membership and disclosure at egress and returns the exact
suggestion objects it actually presented with their targets, in display order.

```ts
const transport: ScopedConversationTransport = {
  async send(binding, reply, signal, proof) {
    return (await channel.verifyAndDeliver(binding, reply, signal, proof)).delivered
  },
  async sendWithSuggestions(binding, reply, signal, proof, deliveredWithSuggestions) {
    const result = await channel.verifyAndDeliver(binding, reply, signal, proof)
    if (!result.delivered) return false
    if (!result.confirmedDisplay) return true
    return deliveredWithSuggestions(result.confirmedDisplay)
  },
}
```

- Use original objects from this `reply.synthesis.suggestions` only. If the
  channel hides the first suggestion and renumbers the second as first, pass
  `[suggestions[1]]`. For a gap, an edited suggestion or an unverified target,
  preserve the position with `null`. A general suggestion has a null target.
  Different suggestions can share a target. Copies, repeated objects, empty
  reports and reports over five positions yield evidence-only delivery.
- The factory snapshots the mapping in an immutable receipt for this send.
  Calling it without returning that receipt has no effect, even in a promise
  continuation. A plain `true` confirms delivery with no association. A
  foreign or copied receipt, `false`, a timeout or an exception leaves delivery
  uncertain. Never infer the display from the proposal, default text or facts.
- The provider may answer directly, clarify, or request the ordinary
  `{ kind: "read", capability: "selected_goals" }`. Only a successful, freshly
  authorized read can include `suggestionGoalRefs`. For evidence A, B and
  displayed suggestions concerning B, no specific goal, then B again,
  `items` stays in A, B order and the refs are
  `[items[1].goalRef, null, items[1].goalRef]`. A missing field, missing
  position or null has no target. Clarify instead of falling back to an
  evidence position or older suggestion. Normal read budgets, evidence checks,
  preference checks and action restrictions still apply.

`SqliteConversationJournal` stores only bounded evidence indices and nulls
with the original claim. No suggestion text, raw goal ID or historical fact
is required. `groupHash` always covers the ordered evidence alone. Only a read
that exposes the mapping adds `suggestionHash` to the selection dependency.
At actual egress, pass `proof.selectedGoalsSource` as the second argument to
`journal.readLiveSelectionState` to recompute that digest from current data.
Omitting it requests legacy evidence-only state and cannot validate a reply
that used a mapping. The actor, destination, expiry and live selection checks
remain mandatory. A newer direct reply cancels a pending presentation receipt
while allowing ordinary evidence retention under the usual fences. A superseding
comparison or an expired source cannot restore the older mapping.
Custom journals supporting the option
must atomically capture and validate the same ordered indices, fence late
writes and commit them with the selected group. An evidence-only journal
can omit the association.

### Opt-in clarification after unresolved turns (`requireResolvedSelection`)

Set `requireResolvedSelection: true` on `ScopedConversationOptions` when a host
wants implicit follow-ups (`target: { selected: true }`) to require
clarification after an unresolved intervening turn (for example, a proposal
failure, scope read failure, or uncertain delivery of a later turn) instead of
silently reusing an older confirmed goal selection:

- When omitted or `false` (default), continuity semantics are unchanged and
  `ScopedModelTurn.selectionClarificationRequired` is omitted.
  `ReadOnlyConversationHost` is unchanged.
- When `true`, the journal must implement `resolveClaim(scope, sequence)`
  (`SqliteConversationJournal` supports this with an automatic migration that
  backfills existing confirmed reply claims as resolved).
- Confirmed `facts` and `clarify` deliveries atomically record selection state
  and mark their claim resolved via `remember`; confirmed `direct` explanations
  and `read_only` refusals call `resolveClaim` so clean non-goal turns preserve
  the prior selection without overwriting newer replies. Failed, denied, stale,
  timed-out, unavailable, and uncertain turns remain unresolved.
- If any unresolved claim exists between the latest confirmed selection and a
  new claim in the same actor/conversation scope, `claimWithSelection`
  suppresses the prior selection (`hasSelection: false`,
  `selectionClarificationRequired: true`), including after restart or across
  later `direct` replies. `{ selected: true }` cannot resolve to the older goal.
- This guarantee applies only to eligible, authenticated, durably claimed turns.
  Invalid or unauthenticated requests, pre-claim `authorize` denials,
  busy/budget rejections, duplicates/conflicts, and claim failures create no
  durable unresolved marker and do not fence prior selection.
- Selection fence creation and enforcement are opt-in with
  `requireResolvedSelection: true` (`ReadOnlyConversationHost` and default
  `requireResolvedSelection` omitted/`false` neither write nor consult
  `conversation_selection_fence`, preserving legacy mixed-TTL behavior). When a
  journal is reopened with a shorter `ttlMs` (or run concurrently alongside a
  longer-TTL journal instance), `SqliteConversationJournal` fences both older
  confirmed selections and older live pending claims in
  `conversation_selection_fence` strictly until those older live claims'/replies'
  expirations (without silent omission if reopened with a smaller `capacity`,
  and garbage-collected once expired; retention is never extended
  indefinitely). A shorter-TTL unresolved turn, confirmed `clarify`, or
  confirmed newer selection expiring earlier cannot silently resurrect an older
  goal, including across delayed ACKs.
- Explicit `{ title }` lookups still work and establish a new confirmed
  selection; a confirmed `clarify` clears the ambiguity. Duplicates, stale
  out-of-order completions, and failures in other actor/conversation scopes
  cannot promote or clear another selection. No raw message bodies are stored.

The existing SQLite journal stores bounded opaque claim/fingerprint and
selection hashes under a separate namespace from the quote-only host.

### Opt-in confirmed user preferences (`preferences`)

By default, `ScopedConversationHost` exposes no cross-conversation user
preferences (`preferences` is omitted or `enabled: false`, zero preference
auth/source/clock calls occur, `ScopedModelTurn.preferences` is omitted, and all
existing disclosure proof shapes and `synthesisHash` domains are byte-exact
unchanged).

Embedding hosts that maintain an independently authorized, user-confirmed
preference store may opt in:

```ts
preferences: {
  enabled: true,
  allowedPreferences: ["pref:summary_first", "pref:detailed"], // 1..100 opaque catalog IDs
  maxPreferences: 5, // default 5, range 1..10
  authorizePreferences: (binding, signal) => hostAuth.canReadPreferences(binding, signal),
  readPreferences: (binding, signal) => hostPrefs.readConfirmed(binding, signal),
  authorizeProviderHandoff: (handoff) => hostAuth.checkJointHandoffSync(handoff),
}
```

- **Read-only catalog identifiers only**: `readPreferences` returns
  `{ status: "absent" }`, `{ status: "denied" }`, or
  `{ status: "authorized", preferences, revision, expiresAt }`. Values are
  host-approved opaque IDs (`/^[A-Za-z0-9][A-Za-z0-9_.:/-]{0,63}$/`), sorted
  and frozen defensively. No raw transcripts, user IDs, arbitrary instructions,
  or provider writes are permitted; extra `preferences` fields on provider
  proposals remain rejected as `model_error`. No SQLite tables or columns are
  added.
- **Independent actor + destination authorization**: `authorizePreferences` and
  `readPreferences` run per exact `(actorId, conversationId)` binding. Revoking
  access in one room prevents exposure there (zero `readPreferences` calls)
  without affecting other authorized rooms or actors. Preferences never expand
  `allowedTools`, `reasoning`, approvals, or recipients, and never represent
  task facts.
- **Absent context vs unusable evidence**:
  - When `preferences.enabled === true` evaluates preference access, the
    delivered result includes `preferenceStatus`: `"applied"` (confirmed
    snapshot exposed), `"absent"` (`readPreferences` returned
    `{ status: "absent" }`), or `"unauthorized"` (initial
    `authorizePreferences` returned `false`, invoking zero `readPreferences`
    calls so optional cross-conversation preferences are omitted without
    blocking the turn). `preferenceStatus` is omitted when `preferences` is
    disabled or on deterministic assent refusals.
  - A `readPreferences` result of `{ status: "denied" }` fails closed as
    `denied`; expired snapshots (checked against `journal.readMonotonicNow()`)
    fail closed as `stale`; malformed, duplicate, empty, over-limit, or
    unlisted entries fail closed as `tool_error`; and authorization callback
    errors fail closed as `authorization_error`.
- **Freshness, monotonic expiry, and disclosure proofs**:
  - Before provider exposure (after `authorize` and any `authorizeTopic`
    check), before subsequent reasoning/direct rounds (after the final
    `readScope`, `authorize`, and `authorizeTopic` checks), and again at egress
    readiness (with no trailing awaited call after preference revalidation),
    the host revalidates `authorizePreferences`, exact `preferences` /
    `revision` / `expiresAt` equality, and `journal.readMonotonicNow() <
    expiresAt`. Observed clock progress persists in `conversation_clock`, so
    restarts and wall-clock rollbacks cannot revive expired snapshots.
  - Every reply influenced by a preference carries deeply frozen
    `reply.preferenceDependency`, and every corresponding proof kind
    (`membership`, `membership_topic`, `snapshot`, `snapshot_facts`,
    `snapshot_synthesis`) carries both `preferenceSource`
    (`{ preferences, revision, expiresAt }`) and a domain-separated
    `preferenceHash` (`axon.scoped-conversation.preference-proof.v1`) bound to
    the proof kind, binding hash, preference snapshot, and proof anchors.
    Dependent `reply.direct` / `reply.facts` / `reply.synthesis` commitments
    also switch to `axon.scoped-conversation.direct.v2.preferences`,
    `axon.scoped-conversation.facts.v2.preferences`, and
    `axon.scoped-conversation.synthesis.v3.preferences` (or
    `axon.scoped-conversation.synthesis.v3.selected-goals-preferences`), while
    preserving byte-exact `v1` and `v2.selected-goals` domains whenever
    preferences are absent or disabled.
  - Trusted egress adapters must pass `preferenceCheck`
    (`{ authorized, nowMs, currentPreferences, expectedPreference }`, using
    `expectedPreference: reply.preferenceDependency`) as the **9th argument** to
    `matchesScopedDisclosure(disclosure, binding, currentAuthorized,
    currentScope, reply.facts, topicCheck, reply.direct, synthesisCheck,
    preferenceCheck)`. Missing, unauthorized, expired, changed, mismatched,
    downgraded, stripped, or cross-supplied preference metadata fails closed.
  - **Synchronous trusted provider-handoff guard (`authorizeProviderHandoff`)**:
    Required when `preferences.enabled === true` (omitted and never called when
    disabled or when no preference is applied). Immediately before every
    preference-bearing `propose` call — on the exact same synchronous tick, with
    zero intervening `await` — the host invokes
    `authorizeProviderHandoff(handoff)` with the deeply frozen
    `ScopedPreferenceProviderHandoff` (`binding`, `preferences`, `nowMs`, plus
    any active `topic`, `snapshotHash`, `detailHash`, and `selectedGoalsSource`;
    never exposed to the model). It must return literal `"allow"`, `"denied"`,
    or `"stale"`; async callbacks are unsupported (a native `Promise` return
    has any rejection contained without awaiting, arbitrary thenables are never
    executed, and all non-literal values or thrown errors fail closed with
    `authorization_error`). When `preferences.enabled === true` yields
    `absent` or `unauthorized`, `authorizeProviderHandoff` is not invoked, and
    ordinary live membership (`authorize`) is still rechecked after those async
    preference callbacks. When `preferences` is omitted or disabled, the exact
    prior `alpha.56` callback ordering and counts are preserved. Hosts that cannot jointly validate live
    membership, preference, topic, and snapshot dependencies synchronously at
    handoff must decline or leave `preferences` disabled. AXON makes no
    freshness claim stronger than what the embedding host's synchronous handoff
    guard and atomic egress validation enforce.
  - **Validation limits**: `matchesScopedDisclosure` is a pure in-process
    integrity/freshness validator, not standalone authentication or cross-source
    atomicity. Plain `membership`/`snapshot` prose without `exposeDirect` /
    `exposeFacts` relies on keeping `reply` and `disclosure` paired inside the
    trusted host. Because JavaScript async callbacks cannot preempt concurrent
    policy changes across independent stores, trusted egress adapters must
    still enforce atomic membership and preference checks at actual delivery or
    decline.
  - Preferences are completely separate from `topicRetention` and goal
    selection: switching/expiring topics or changing goal selections leaves
    preferences unchanged, and replacing/withdrawing preferences leaves topics
    and goal selections unchanged.

### Opt-in non-goal topic continuity (`topicRetention`)

By default, non-goal explanations retain no topic state (`topicRetention` is
disabled and `ScopedModelTurn.topic` is omitted). Embedding hosts that want
follow-ups across confirmed general explanations without selecting a goal may
configure:

```ts
topicRetention: {
  enabled: true,
  allowedTopics: ["topic:trees", "topic:rivers"], // host-approved opaque IDs (max 100)
  authorizeTopic: (binding, topicId, signal) => hostAuth.canUseTopic(binding, topicId, signal),
  policyGeneration: 1, // bump when re-enabling after opt-out to prevent silent revival
  maxTurns: 6,         // default 6, max 20 claims elapsed (independent of expired claims)
  ttlMs: 1_800_000,    // default 30 min, range 1s..24h (claim-anchored, monotonic clock)
}
```

- Providers may return `{ kind: "direct", text, topic: "topic:trees" }` using
  only opaque IDs from `allowedTopics` (`/^[A-Za-z0-9][A-Za-z0-9_.:/-]{0,63}$/`),
  or `{ kind: "direct", text, topic: null }` to explicitly clear the topic.
  Arbitrary model plaintext, spaces, newlines, or unlisted IDs are rejected as
  `model_error`. When `topicRetention` is omitted or disabled, the strict
  default proposal shape rejects any `topic` field (including `null`) as
  `model_error`. Never persist raw transcripts, secrets, or task facts.
- `authorizeTopic` must check live **binding-specific membership and topic
  permission** at the actual approval boundary. It runs immediately **before
  provider exposure** followed by a live `authorize` recheck and an exact
  captured-state liveness check via the required journal method
  `isTopicSnapshotLive` (no `Date.now()`-only fallback; never substituted with
  a newer topic or carried into subsequent task-tool rounds where `step > 0`).
  After transport readiness it runs for any retained topic used or newly
  proposed topic, followed by a live `authorize` recheck and a final
  `isTopicSnapshotLive` check before proof construction. After confirmed
  delivery, retention rechecks live `authorize`, then `authorizeTopic`, then
  live `authorize` again before persisting. Both `isTopicSnapshotLive` and
  `readLiveTopicState` persist the monotonic high-water clock in
  `conversation_clock` and scrub expired references, so an observed expiry
  survives later wall-clock rollbacks. Because JavaScript callbacks cannot
  preempt concurrent policy changes, trusted provider and egress adapters must
  enforce final membership/topic authorization atomically at actual exposure
  and delivery boundaries.
- For direct replies that used a retained topic or propose a new topic,
  `ScopedDisclosure` uses `kind: "membership_topic"` containing the sorted
  unique opaque `topics` (1..2 entries), `policyGeneration`, and (when a
  retained topic was exposed) exact `source: { topic, sequence, expiresAt }`.
  Trusted egress adapters must pass `topicCheck: { authorizedTopics,
  policyGeneration, nowMs, currentTopic }` as the **6th argument** to
  `matchesScopedDisclosure(disclosure, binding, currentAuthorized, currentScope,
  reply.facts, topicCheck, reply.direct)` (preserving the 5th `reply.facts`
  argument for `exposeFacts` and passing `reply.direct` as the 7th argument
  when `exposeDirect: true`; obtain `nowMs` and `currentTopic` atomically from
  `journal.readLiveTopicState(binding)`). Passing `facts` on a
  `membership_topic` proof, or omitting `topicCheck`, `policyGeneration`,
  `nowMs`, (when `source` is present) the exact matching `currentTopic`, or
  (when `directHash` is present) the exact `reply.direct`, fails closed.
  `matchesScopedDisclosure` is a pure in-process
  validator, not a standalone authentication mechanism or atomic external send
  implementation: if an adapter cannot enforce live topic authorization and
  exact state atomically at egress, it must decline rather than send stale
  topic-derived text.
- `SqliteConversationJournal` uses bounded opt-in storage in
  `conversation_topic_state` (legacy `ReadOnlyConversationHost` and
  default-disabled `ScopedConversationHost` never read or insert topic/counter
  rows). The bounded counter row is created at the first opted-in claim and
  ticks every tracked claim atomically under global `capacity`, so a slow
  initial seed confirmation cannot appear younger than intervening claims.
  When a topic expires, its reference value is scrubbed to `NULL`; fence
  metadata (`sequence`, `policy_generation`) is kept only while an earlier live
  claim could still settle and is garbage-collected once no live topic and no
  live claim remain for that scope, bounded by the journal's global `capacity`.
  Expired or cleared states never fall back to older rows, and delayed older
  confirmations cannot resurrect a newer topic or reset tombstone.
- `rememberTopic` accepts `ttlMs` within the API maximum (`1_000..86_400_000`)
  and clamps the actual expiration to the live claim lifetime
  (`min(claim.expires_at, claim.claimed_at + ttlMs)`) under the persisted
  monotonic clock high-water mark (`conversation_clock`), so wall-clock
  rollbacks or restarts cannot make history younger. `turnsElapsed` advances
  via the bounded per-scope `claim_count` while the topic state row is live,
  independent of expired intervening claims.
- Setting `enabled: false` (explicit opt-out) never reads or exposes retained
  topic data and writes a clear tombstone only when a topic row or earlier live
  claim exists for that scope. Deployments should run a single active host
  configuration per scope and bump `policyGeneration` when re-enabling after an
  opt-out period; stale lower `policyGeneration` writes are fenced and cannot
  overwrite newer policy state.
- Topics never confer authority, never populate `target: { selected: true }`,
  and are never updated from task-fact turns or uncertain sends.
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
