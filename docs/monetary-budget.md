# Shared Monetary Cap and Metered Settlement (Opt-In)

An embedding host can opt a root Goal into a shared monetary spending cap with
versioned, revocable authorizations, atomic operation-bound reservations, and
trusted receipt-based settlement. Existing Goals without `TaskPlan.monetaryBudget`
retain their current behavior unchanged.

This first defensive slice covers **only Router-managed operations that
forward an operation-bound reservation directly**:
- `worker_attempt` (via `TaskPacket.monetaryReservation`)
- `continuation_call` (via `ContinuationExecutorInput.monetaryBudget`, including
  ordinary continuation and `goalOwner` review cases routed through `evaluateContinuation`)

Explicit caller-minted `external_operation` reservations and Goal Owner
sub-callbacks without accounting input contracts (`goal_arbitration`,
`goal_parent_decision`, `goal_parent_native_review`, `goal_root_native_decision`)
are **explicitly deferred**. On monetary-budgeted Goals, those 4 sub-callbacks
fail closed with `monetary_callback_not_supported` before invoking the callback.

## Design principles

- **Frozen goal vs. mutable authorization**: the admitted Task's title, goal,
  deliverables (`deliverableSpec`), and `authScope` are fingerprinted as
  `goalDigest` and `scopeDigest`. Spending authority lives in a separate
  append-only sequence of versioned `monetary_authorizations` records bound to
  those digests, `principalId`, `costUnit`, `capAmount` (integer minor units),
  RFC 3339 `expiresAt`, and a host-pinned trusted `MonetaryMeteringAdapter`.
  Revising an authorization never rewrites the goal, never applies to a terminal
  (`COMPLETED`/`CANCELLED`) task, and never resets accumulated usage.
- **No implicit zero cost**: once a reservation may have been exposed, missing,
  failed, cancelled, disconnected, or indeterminate outcomes stay outstanding as
  `reconcile_pending` until settled by a trusted metering receipt. Only a
  proven unexposed worker reservation (`exposed === false`) may be retired as
  `cancelled_unexposed`.
- **Atomic shared envelope**: SQLite `BEGIN IMMEDIATE` transactions serialize
  competing child starts and continuation calls against the same root envelope.
  Two concurrent 60-unit children against a 100-unit cap admit at most one.
- **Conflicts fail closed with structured evidence**: any provider overrun,
  trusted-meter currency mismatch, duplicate `providerReceiptId` across
  reservations, or conflicting receipt (including for an already settled or
  `cancelled_unexposed` reservation) records an immutable, non-spend-authorizing
  conflict with structured `incomingAmount`, `incomingCostUnit`, and
  `incomingMeteredAt`, deduplicates exact conflict replays, keeps `actualAmount`
  strictly same-unit, and blocks all further spending while preserving real
  charges on record.
- **Defense-in-depth operator binding**: `RouterService` requires the exact
  configured `monetaryBudgetOperator` ID (distinct from allowed Workers,
  `capabilityGrantOperator`, the verifier, the metering adapter, and Goal Owner
  principals) inside `reviseMonetaryAuthorization`, `revokeMonetaryAuthorization`,
  `settleMonetaryReservation`, and `reconcileMonetaryReservation`.
- **No provider pricing or automatic approvals**: AXON enforces integer minor
  unit arithmetic and exact `costUnit` equality. It does not price models,
  convert currencies, purchase external services, or bypass existing approvals,
  revocations, independent verification, `maxCalls`, `maxStarts`, `maxReworks`,
  or strategy stall limits.

## Host registration

Register a `MonetaryMeteringAdapter` via `PluginRegistry.use(plugin, { goalPrincipal })`
using a host principal distinct from allowed Worker IDs, the monetary budget
operator, the verifier, the Goal Owner, arbiter, parent-decision handler,
parent-native verifier, and protected decision notifier:

```ts
ctx.registerMonetaryMeteringAdapter?.({
  name: "trusted-meter",
  async verifyUsageReceipt(ctx, receipt, signal) {
    // Independently verify providerReceiptId, costUnit, and actual minor-unit cost.
    return {
      status: "verified",
      actualAmount: 30,
      costUnit: ctx.costUnit,
      providerReceiptId: receipt.providerReceiptId,
      meteredAt: new Date().toISOString(),
    };
  },
  async readUsageReceipt(ctx, signal) {
    // Optional reconciliation lookup for indeterminate / lost-receipt operations.
    return { status: "indeterminate", reason: "usage_not_yet_posted" };
  },
});
```

Legacy plugin loads (without an explicit host `goalPrincipal`) cannot register
a metering adapter. If the adapter is missing on restart or its host revision
changes, new spending fails closed (`monetary_meter_missing`), and attempting to
settle a `reserved` operation durably commits `reconcile_pending` **before**
throwing `RouterConflictError`.

## Enabling on a Goal

Set `monetaryBudget` on the root `TaskPlan`:

```ts
monetaryBudget: {
  authorizationId: "auth-v1",
  principalId: "budget-owner",
  costUnit: "USD_MINOR",
  capAmount: 100,
  expiresAt: "2030-01-01T00:00:00.000Z",
  meteringAdapter: "trusted-meter",
  meteringPrincipalId: "meter-admin",
  defaultAttemptMaxSpend: 60,
  continuationCallMaxSpend: 5,
  strategyMaxSpend: {
    "low-cost": 10,
    "deep-scan": 90,
  },
}
```

- Leaf children may declare `monetaryMaxSpend: { costUnit, maxAmount }`.
  Planning nodes cannot declare `monetaryMaxSpend`.
- If `defaultAttemptMaxSpend` is omitted, every leaf child must declare
  `monetaryMaxSpend`.
- Currency mismatches reject child plan admission, authorization revisions,
  and request-level settlements (`409` without poisoning the envelope). A
  **trusted meter** returning verified usage with a mismatched `costUnit` records
  a durable `currency_mismatch` conflict and blocks further spending without
  mixing currencies into `actualAmount`.
- When `continuation` is enabled on a budgeted Goal, `continuationCallMaxSpend`
  is required (including across revisions).
- Workers accepting attempts under a budgeted Goal must declare both
  `capabilities.supportsMonetaryCaps: true` and `capabilities.supportsQuery: true`.
  The Worker SDK rejects missing, mismatched, zero-cap, or expired
  `TaskPacket.monetaryReservation` envelopes before calling `startAttempt`.

## Strategy switching and verified progress

- `DecisionPolicyContext.monetaryBudget` and `ContinuationExecutorInput.monetaryBudget`
  expose read-only totals (`capAmount`, `actualAmount`, `outstandingAmount`,
  `availableAmount`, `blockers`, `strategyMaxSpend`, and for continuation calls,
  the operation-bound `reservation`).
- Existing `continuation.strategy` stall tracking runs **before** monetary
  reservation for continuation calls, so repeated or renamed findings cannot
  restart a stalled loop or spend additional funds.
- When remaining headroom covers `continuationCallMaxSpend` and a low-cost
  strategy's `strategyMaxSpend`, a continuation can switch to the low-cost
  strategy within the same grant even if a more expensive strategy would exceed
  remaining funds.
- Technical limits (`maxCalls`, `maxStarts`, `maxReworks`, deadlines, approvals,
  and revocations) remain hard backstops.

## Dedicated operator HTTP API

Enable on the Router CLI with both `AXON_MONETARY_BUDGET_OPERATOR_ID` and
`AXON_MONETARY_BUDGET_OPERATOR_TOKEN` (distinct from all other operator and
Worker tokens, at least 32 bytes). Programmatically, pass
`HttpWsServerOptions.monetaryBudget`.

All routes set `Cache-Control: no-store` and require the dedicated monetary
budget bearer token:

| Method & Path | Purpose | Status codes |
| --- | --- | --- |
| `GET /api/v1/monetary-budget/tasks/:rootTaskId` | Inspect summary, authorizations, reservations, and conflicts | `200`, `404` |
| `POST /api/v1/monetary-budget/tasks/:rootTaskId/authorizations` | Revise authorization (CAS `expectedVersion`, idempotent `idempotencyKey`, same `costUnit`, preserves usage) | `201`, `200` (idempotent), `400`, `404`, `409` |
| `POST /api/v1/monetary-budget/tasks/:rootTaskId/authorizations/revoke` | Revoke active authorization (append-only, retires unexposed reservations, retains exposed/settled history) | `200`, `400`, `404`, `409` |
| `GET /api/v1/monetary-budget/tasks/:rootTaskId/reservations/:reservationId` | Read immutable reservation receipt and current settlement state | `200`, `404` |
| `POST /api/v1/monetary-budget/tasks/:rootTaskId/settlements` | Verify and settle a usage receipt (`settled`, `settled_overrun`, `duplicate`, `indeterminate`, or `conflict`) | `200`, `202` (indeterminate), `400`, `404`, `409` (conflict) |
| `POST /api/v1/monetary-budget/tasks/:rootTaskId/reservations/:reservationId/reconcile` | Poll trusted adapter `readUsageReceipt` to reconcile an outstanding reservation | `200`, `202` (indeterminate), `404`, `409` (conflict) |

`GET /api/v1/tasks/:taskId` also includes `monetaryBudget` when the task's root
has an active or historical monetary authorization.

## Recovery & limitations

- **Late settlements**: usage receipts verified after expiry or revocation are
  still recorded as real charges with `lateAfterExpiry: true` /
  `lateAfterRevocation: true`; they never reopen spending authority.
- **Provider overruns**: when `actualAmount > reservedAmount`, the full real
  charge is persisted, `overrunAmount` is recorded, and an unresolved `overrun`
  conflict (with structured incoming evidence) blocks all further spending.
- **Explicit deferred scope**: caller-minted `external_operation` reservations,
  Goal Owner sub-callbacks without accounting input contracts (`goal_arbitration`,
  `goal_parent_decision`, `goal_parent_native_review`, `goal_root_native_decision`),
  external provider-side cap enforcement and payment integrations, automatic
  conflict clearing, currency conversion, provider-specific pricing rules, and
  per-Worker cryptographic authentication beyond existing trusted host boundaries.
- **Clock monotonicity**: a persisted `monetary_budget_clocks` high-water mark
  and in-process monotonic projection prevent wall-clock rollback from reviving
  an observed expiry.
