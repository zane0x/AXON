# Portable Super Agent intake

`axon/sdk` provides an optional, vendor-neutral intake helper (`createSuperAgentIntake`) for long-lived agents that receive triggers from multiple independent sources. It separates **Source**, **Trigger**, **Thread**, **Policy**, **Eval** (deterministic gate + bounded replaceable assessor), and immutable **Mandate** while delegating task persistence, routing, assignment, and deduplication to AXON's existing `RouterService`, `WorkPlugin`, `Task`, `Attempt`, and `WorkerClient` contracts.

Low-level Router keys (`eventId`, `dedupKey`, `groupKey`, `subscriptionKey`) intentionally retain their global semantics for backward compatibility. `createSuperAgentIntake` derives collision-resistant, domain-separated keys per source instance without introducing a replacement task store, private imports, model calls, or credentials.

## Scoped keys

`deriveSuperAgentScopedKeys` computes SHA-256 keys over structured, domain-separated tuples:

| Key | Domain | Purpose |
| --- | --- | --- |
| `eventId` | `axon.super_agent.event.v1` | Scopes local event identity by `(source.kind, source.instanceId, localEventId)`. |
| `dedupKey` | `axon.super_agent.dedup.v1` | Ensures replay of the same source-local event deduplicates even across restarts. |
| `threadKey` | `axon.super_agent.thread.v1` | Isolates threads with identical local IDs across different sources. |
| `relationKey` | `axon.super_agent.relation.v1` | Binds work items and explicitly attributed follow-ups via `subscriptionKey` without assuming every message on a thread targets one task. |

Ambient thread history is never treated as standing authority. Applications cannot inject global routing or authority keys (`eventId`, `dedupKey`, `groupKey`, `subscriptionKey`, `taskId`, `replyChannel`, `destination`, `channelRef`, `conversationRef`, `mandate`, `authScope`, `capabilities`, `principalId`, `actorId`) via `context.attributes`.

## Minimal out-of-tree integration

```ts
import {
  createSuperAgentIntake,
  definePlugin,
  readSuperAgentInboundEnvelope,
} from "axon/sdk";

export const workPlugin = definePlugin({
  name: "my-catalog-plugin",
  register(ctx) {
    ctx.registerWorkPlugin({
      name: "my-catalog",
      matches: (event) => {
        const env = readSuperAgentInboundEnvelope(event);
        return env !== null && env.action === "start_work" && env.mandate !== undefined;
      },
      deriveGroupKey: () => undefined,
      createInitialPlan(event) {
        const env = readSuperAgentInboundEnvelope(event)!;
        return {
          title: env.summary,
          goal: `${env.sourceInstanceId}: ${env.summary}`,
          phase: "execute",
          authScope: {
            mode: "read_only",
            allowedResources: [env.mandate!.scope],
            allowedActions: [],
            forbiddenActions: [],
          },
          deliverableSpec: {},
          context: { sourceInstanceId: env.sourceInstanceId, scope: env.mandate!.scope },
        };
      },
      onEvent(_ctx, event) {
        const env = readSuperAgentInboundEnvelope(event);
        if (!env || env.action === "start_work") return { action: "ignore" };
        return { action: "update_input", substantive: env.substantive, summary: env.summary };
      },
      verifyResult: (_ctx, result) => ({ status: "verified", summary: result.conclusion, reasons: [] }),
    });
  },
});

const intake = createSuperAgentIntake({
  readPolicy: (query) => loadHostPolicy(query),
  resolveWorkBinding: (query) => loadLiveWorkBinding(query), // optional live binding resolver
  submitEvent: (event) => postToAxonRouter(event),
  assessor: myOptionalAssessor, // bounded, replaceable, strictly validated
});
```

## Gate, assessment, and policy revalidation

1. **Deterministic gate (before deduplication or any assessor call)**:
   - Denies unverified principals (`verified !== true`), self-generated events (`actorId === source.selfActorId`), disabled sources, revoked policy, bot actors unless explicitly enabled (`allowBotActors: true`), and unauthorized direct requests/follow-ups.
   - Records unsolicited observations and rules in `"observe"` mode as `observed` without starting work or invoking assessment. Proactive action requires an explicit `"opt_in_action"` rule with permitted scopes.
   - Attributed `follow_up` triggers require **one final authoritative, coherent policy + live work binding decision** from `readPolicy({ stage: "pre_effect", relationKey, taskId, localWorkKey, scope, mandatePolicyRevision, ... })` returning a fresh `workBinding` (`status: "open"`, `ownedByPrincipal: true`, `mandateScope`, `mandatePolicyRevision`) alongside `taskId` or `localWorkKey`. Static `attributedWork` metadata alone cannot prove live authorization and fails closed as `withheld` (`live_work_binding_required`); explicit negative flags (`terminal`, `revoked`, `ownedByPrincipal: false`) remain honored.
     - **Preliminary resolver (`resolveWorkBinding`)**: Optional lookup invoked **only at `pre_gate`** to discover target identity and admitted scope/revision before the `pre_gate` policy query (and if `readPolicy("pre_gate")` also returns `workBinding`, both must agree identically or it fails closed with `work_binding_mismatch`). It is **never** called at `pre_effect`, avoiding split async reads where policy can change while a separate binding lookup is awaited.
     - **Final authoritative host boundary (`readPolicy("pre_effect").workBinding`)**: Regardless of whether `resolveWorkBinding` was supplied, `readPolicy("pre_effect")` receives exact work identity (`relationKey`, `taskId`, `localWorkKey`, `scope`, `mandatePolicyRevision`) and must atomically attest both policy facts and the fresh `workBinding` in one snapshot. Omitting `workBinding` fails closed as `withheld` (`live_work_binding_required`); returning `null` or incomplete metadata fails closed as `withheld` (`incomplete_work_binding`).
     - Stale policy revisions fail closed as `withheld` (`stale_work_binding`), and missing/changed scope fails closed as `denied` (`scope_not_authorized` / `scope_revoked`), even if the principal remains authorized for chat. Valid attributed follow-ups route via `subscriptionKey` with `assessorCalled: false`.
   - Terminal, revoked, unowned, and unattributed/ambiguous follow-ups are withheld or denied without guessing or creating unintended tasks.
2. **Bounded replaceable assessment**:
   - Receives a deeply frozen, permitted read-only view (`SuperAgentAssessmentView`).
   - Proposals are parsed with strict Zod schemas rejecting extra fields (`actor`, `thread`, `authority`, `taskId`, `capabilities`, `destination`, `evidence`, etc.), out-of-scope selections, or strength elevation on inferred observations.
   - Timeouts abort the signal and fail closed as `unavailable` (`assessment_timeout`).
3. **Mandatory post-wait policy and binding revalidation (`pre_effect`)**:
   - Immediately before issuing a mandate or submitting the detached `InboundEvent`, `readPolicy` is called **once** with `stage: "pre_effect"`, carrying exact work identity (`relationKey`, `taskId`, `localWorkKey`, `scope`, `mandatePolicyRevision`) for follow-ups.
   - For follow-ups, the trusted host must attest **both** policy facts (`revision`, `sourceEnabled`, `revoked`, `principalAuthorized`, `allowBotActors`, `allowedScopes`) **and** live work binding (`status`, `ownedByPrincipal`, `mandateScope`, `mandatePolicyRevision`, `taskId`, `localWorkKey`) atomically from a single coherent view inside `readPolicy("pre_effect")`. `resolveWorkBinding` is never awaited after `readPolicy("pre_effect")`.
   - **Boundary honesty**: The SDK validates and fails closed on that single final snapshot before calling `submitEvent`, but it cannot enforce transactionality inside host storage or prevent mutations occurring *after* `readPolicy("pre_effect")` resolves or during `submitEvent`. Hosts that require hard race-freedom after handoff must enforce it inside their own atomic submission or Router boundary.
   - Any revocation, disabled source, withdrawn bot eligibility, revision drift, withdrawn scope, tightened proactive strength bound, omitted/null binding, or changed binding stops submission cleanly.

## Interpreting `duplicate` and delivery outcomes

- **`duplicate` is never an authorization grant.** Every caller runs its own trust, policy, actor, and binding gates *before* entering in-flight deduplication or calling `submitEvent`. Unverified, unauthorized, or bot-revoked callers are denied without leaking another caller's `taskId` or `policyRevision`. In-flight equality hashes the full canonical validated trigger semantics (including `context`, `threadCandidates`, `attributedWork`, `source`, `thread`, `principal`), scoped keys, current `policyRevision`, and live binding; different authorized principals or any mismatch sharing the same `localEventId` while in flight return `withheld` (`conflicting_in_flight_event`) without leaking `taskId`.
- **Transport acceptance vs Worker completion.** When `submitEvent` returns a Router receipt, `disposition: "accepted"` or `"accepted_follow_up"` reflects that receipt. When `submitEvent` returns `void`, the resolved callback does **not** independently verify durability or downstream execution. When `submitEvent` throws before returning a receipt, the intake returns `unavailable` (`submission_outcome_uncertain`): non-delivery is not proven, so callers should replay with the same scoped `eventId`/`dedupKey` to reconcile safely. For a correction, verify actual execution progress by checking the Router task's `inputVersion` and the Worker attempt's `acceptedInputVersion`.

## Migration note for follow-up callers

Older callers relying on static `attributedWork` metadata alone, or supplying only `resolveWorkBinding` without returning a fresh atomic `workBinding` from `readPolicy("pre_effect")`, now receive `withheld` (`live_work_binding_required`). Callers passing incomplete bindings or `null` receive `withheld` (`incomplete_work_binding`). Return a fresh coherent `workBinding` from `readPolicy` at `pre_effect` (and at `pre_gate` if `resolveWorkBinding` is not supplied).

## Host vs AXON guarantees

| Guarantee | Owner |
| --- | --- |
| Authenticating platform payloads, verifying `principal.verified`, supplying `source.selfActorId`, and mapping live authorization | Trusted host adapter |
| Persisting source read cursors and choosing local event/thread/work IDs | Host adapter |
| Optional assessment semantics (rule-based or model-backed) | Host-supplied `SuperAgentAssessor` |
| Domain-separated key derivation, strict input/proposal gating, post-wait policy revalidation, and safe structured outcome explanations | `createSuperAgentIntake` (`axon/sdk`) |
| Durable event deduplication, subscription routing, Task/Attempt state machine, `inputVersion` tracking, Worker assignment, restart recovery, and replay safety | AXON `RouterService` + SQLite store |

## Composing with source lifecycle and optional return channels

- **SourceAdapter lifecycle (#183)**: Pass the bounded `emit` callback into `createSuperAgentIntake({ ..., submitEvent: emit })` and set `source.eventSource` to the registered `SourceAdapter.name`. When `submitEvent` returns `void`, the intake reports acceptance after `emit` resolves, noting explicitly that a resolved `void` callback does not independently verify durability or Worker completion.
- **Original return channel (#184)**: Align `source.eventSource` with the operator-configured return channel's source so AXON can bind and deliver replies exclusively to the originating thread. Do not place recipient references inside trigger `context`, assessment proposals, or worker packets.
- **Compatibility**: Existing low-level `POST /api/v1/events` callers and plugins using global `eventId`, `dedupKey`, `groupKey`, or `subscriptionKey` are completely unaffected.
