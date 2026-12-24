# Read-only conversational agent (optional SDK runtime)

Related to Issue #131 (alongside #104 and #110). Use `ReadOnlyConversationAgent` and `SqliteConversationAgentJournal` from `axon/sdk` when a channel adapter needs a provider-neutral, read-only conversational assistant that can:

- answer general questions directly **without** reading task/goal data,
- invoke explicitly allowlisted read-only tools on demand in a bounded loop,
- resolve natural follow-ups to a previously confirmed visible goal across intervening explanations (and clarify ambiguous references), and
- preserve deduplication, uncertain-send handling, live access/disclosure authorization, stale checks, and zero-write guarantees.

The existing typed [ReadOnlyConversationHost](./read-only-conversations.md) remains completely unchanged with its strict explicit-quote reference semantics.

```ts
import {
  ReadOnlyConversationAgent,
  SqliteConversationAgentJournal,
} from "axon/sdk";

const journal = new SqliteConversationAgentJournal("/operator-state/agent.db");
const agent = new ReadOnlyConversationAgent({
  journal,
  authorizeAccess: (binding, signal) => hostAuth.canUseChat(binding, signal),
  authorizeDisclosure: (binding, check, signal) =>
    hostAuth.recheckDisclosureAndFreshness(binding, check, signal),
  provider: (request, signal) => modelAdapter.complete(request, signal),
  tools: [
    {
      name: "list_visible_goals",
      description: "Return currently visible goals for the verified binding.",
      execute: async (_args, ctx) => {
        const goals = await hostStore.listVisibleGoals(ctx.binding, ctx.signal);
        return {
          data: goals,
          goalIds: goals.map((g) => g.id),
          snapshotVersion: hostStore.currentVersion(),
        };
      },
    },
    {
      name: "read_goal_risk",
      description: "Read current risk summary for a single visible goal.",
      validateArgs: (args) =>
        typeof args.ref === "string" || args.useActiveFocus === true,
      execute: async (args, ctx) => {
        const visible = await hostStore.listVisibleGoalIds(ctx.binding, ctx.signal);
        const goalId =
          typeof args.ref === "string"
            ? ctx.resolveGoalRef(args.ref, visible)
            : ctx.resolveActiveGoal(visible).status === "resolved"
              ? ctx.resolveActiveGoal(visible).goalId
              : undefined;
        if (!goalId) {
          throw new Error("goal unavailable");
        }
        const risk = await hostStore.readRisk(goalId, ctx.signal);
        return {
          data: risk,
          goalIds: [goalId],
          snapshotVersion: risk.version,
        };
      },
    },
  ],
});

const result = await agent.handle(
  {
    binding: { actorId: verifiedActorId, conversationId: verifiedConversationId },
    messageId: stableIngressMessageId,
    inReplyTo: verifiedQuotedReplyId, // optional trusted reply/quote metadata
    text: incomingText,
  },
  {
    ready: (binding, signal) => transport.acquireEgress(binding, signal),
    send: (binding, reply, signal, disclosure) =>
      transport.sendAuthorizedPlainText(binding, reply, signal, disclosure),
  },
);
```

## Security & Consistency Guarantees

### Direct Replies vs Bounded Read-Only Tools
- General questions answered with `{ kind: "reply", text }` perform **zero** tool or task reads.
- `tool_calls` are restricted strictly to the configured `tools` allowlist. Tool names, argument plain-JSON shape, forbidden prototype keys (`__proto__`, `constructor`, `prototype`), byte limits (`maxToolArgsBytes`, `maxToolOutputBytes`), and optional `validateArgs` are enforced before execution.
- Tool outputs are deep-cloned, frozen, and wrapped as `{ role: "tool_observation", untrustedData: true, callId, toolName, payload }` before being returned to the model provider.

### Live Authorization, Disclosure & Stale Checks
- `authorizeAccess(binding, signal)` runs **before** any model or tool call. Any return value other than literal `true` fails closed with a static `denied` reply (`failureCategory: "auth"`). Exceptions fail closed without sending.
- History, confirmed focus, and conversational assent (`"agree"`, `"continue"`, `"approve"`, `"同意"`, `"批准"`, `"继续"`, etc.) never grant authorization or mutate state.
- Unambiguous write/approval/change requests are refused deterministically with `code: "read_only"` before invoking the model or tools. Models may also return `{ kind: "read_only" }`.
- Immediately before `transport.send` (after optional `transport.ready`), `authorizeDisclosure(binding, { disclosedGoalIds, usedTools, snapshotVersions }, signal)` rechecks live per-goal disclosure rights and snapshot freshness:
  - `denied` replaces the draft with a static `denied` reply and empty disclosure.
  - `stale` replaces the draft with a static `stale` reply (`failureCategory: "stale"`) and empty disclosure.

### Scoped Opaque-Digest Follow-Up Context
- `SqliteConversationAgentJournal` stores **only** 64-hex SHA-256 digests and bounded integer timestamps/sequences in separate WAL-mode tables (`conversation_agent_claims`, `conversation_agent_focus`). It never persists secrets, raw messages, replies, titles, raw goal IDs, or transcripts.
- Context is scoped strictly to `(actorId, conversationId)`. The model receives only opaque handles (`ref_1`, `ref_2`, ...), `hasAmbiguousFocus`, and `hasPriorFocus`.
- Tools resolve handles via `ctx.resolveGoalRef(ref, visibleGoalIds)` or `ctx.resolveActiveGoal(visibleGoalIds)` against **freshly authorized** visible goal IDs. Revoked or hidden goals never resolve; multiple goals in focus yield `"ambiguous"` so the assistant can ask for clarification.
- Only **confirmed** deliveries (`transport.send` returning literal `true`) with `code: "reply"` and non-empty `goalIds` advance focus. Intervening general explanations preserve previously confirmed focus; uncertain or failed sends never advance focus.

### Bounds, Deduplication & Failure Categories
- Defaults: `timeoutMs: 5000` (max `30_000`), `maxInFlight: 8` (max `32`), `maxModelTurns: 4` (max `8`), `maxToolCallsPerTurn: 4` (max `8`), `maxTotalToolCalls: 8` (max `16`), `maxToolArgsBytes: 4096` (max `16_384`), `maxToolOutputBytes: 16_384` (max `65_536`), `maxReplyLength: 4000` (max `8000`).
- Journal defaults: 24-hour TTL, `5,000` total claims, `100` claims per `(actorId, conversationId)`. At capacity new claims return `budget` rather than evicting replay history.
- Hung provider/tool/host callbacks stay charged to the concurrency budget even after timeout.
- Explicit `failureCategory` distinguishes `none`, `auth`, `model`, `tool`, `stale`, `timeout`, `budget`, and `transport` without leaking raw exception strings or secrets.

## Compatibility & Explicit Limitations
- **Backward compatible**: `ReadOnlyConversationHost` and `SqliteConversationJournal` remain untouched and retain strict `inReplyTo` overview-reference semantics.
- **Read-only only**: No writes, task dispatch, approvals, or external mutations are performed.
- **Host trust boundary**: The embedding host remains responsible for authenticating `binding`, enforcing per-goal access inside read tools, returning authoritative `goalIds`/`snapshotVersion`, and enforcing atomic egress authorization if platform sends can delay asynchronously.
- **Single-process SQLite journal**: Replay/focus bounds apply within a single WAL SQLite database file; losing or replacing the journal resets replay protection and focus.
- **Cooperative cancellation**: Providers and tools must honor `AbortSignal`; synchronous JS work cannot be forcibly preempted.
