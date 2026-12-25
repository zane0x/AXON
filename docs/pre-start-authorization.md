# Pre-Start Host Authorization Recheck

Before starting an external operation that produces an Attempt's first execution
handle, an adapter may need to verify that the **existing** host authorization
for that exact assignment is still in force.

## Relation to adjacent contracts

- **Advice (`#41`, `GET .../advice`)** is read-only informational text. It is
  explicitly excluded from authorization and is never used as a fallback here.
- **Capability grants (`#119`)** authorize additional exact permissions for a
  bound `RUNNING` Attempt that already holds an execution handle and has a
  completed prior Attempt.
- **Pre-execution rejection recovery (`#111`)** recovers an ordinary Task after
  an explicit no-start rejection.

This contract covers the gap before the first handle exists: an already
assigned, exposed `DISPATCHING` Attempt with no execution handle yet. It
grants **no** new permission, approval, self-approval, free-text authorization,
or transferable capability.

## Plugin contract (`axon/sdk`)

A Router-side `WorkPlugin` may optionally implement:

```ts
recheckAttemptAuthorization?(
  ctx: WorkPluginAttemptAuthorizationContext,
  signal: AbortSignal,
): WorkPluginAttemptAuthorizationResult | Promise<WorkPluginAttemptAuthorizationResult>;
```

The Router constructs `ctx` strictly from current persisted Router records
(never from caller-supplied selectors): `workerId`, `taskId`, `attemptId`,
`inputVersion`, `dispatchedInputVersion`, `title`, `goal`, `phase`, `context`,
`authScope`, `deliverableSpec`, and optional `priorAttempt` / `parent`.

The hook must validate the original decision, scope, and revision against
authoritative host state and return a strict plain object:

- `{ decision: "allow" }`
- `{ decision: "deny", reason?: "withdrawn" | "expired" | "revision_drift" | "scope_mismatch" | "unauthorized" }`
- `{ decision: "unavailable" }`

Enforcement is fail-closed:

- Missing hook returns `status: "not_configured"`.
- Thrown errors, timeouts (1.5 s with `AbortSignal`), non-plain objects, extra
  properties, or free-text reasons return `status: "unavailable"` without
  leaking internal error details.
- The Router rechecks every pre-start invariant and exact assignment snapshot
  after the async callback finishes. Any state change returns HTTP `409`
  instead of a stale answer.
- The check is strictly read-only: it consumes no starts, creates no Attempt,
  and mutates no task input, approval, or evidence.

## HTTP endpoint

```http
GET /api/v1/workers/<workerId>/tasks/<taskId>/attempts/<attemptId>/authorization?inputVersion=<version>
Authorization: Bearer <router-worker-token>
```

Responses set `Cache-Control: no-store`. Only a single positive safe integer
`inputVersion` query parameter is accepted (otherwise `400`).

- `200`: strict `WorkerAttemptAuthorizationResponse` (`workerId`, `taskId`,
  `attemptId`, `inputVersion`, `dispatchedInputVersion`, `phase`,
  `authScopeSha256`, `status`, optional `reason` only when `status === "denied"`,
  and `checkedAt`).
- `400`: invalid path encoding or query parameters.
- `401`: missing/invalid bearer token.
- `403`: disallowed worker.
- `404`: assignment not found or wrong `workerId`/`taskId` binding.
- `409`: assignment is not currently pre-start executable (not exposed/`sent`,
  not `DISPATCHING`, has an execution handle, `acceptedInputVersion !== 0`,
  `resultJson !== null`, wrong `inputVersion`/`phase`, scope or deliverable
  drift, `dispatch_phase` or rework permission revoked/unapproved, cancelled,
  superseded, child blockers/start window closed, missing dynamic resources, or
  changed while the callback ran).
- `500`: unexpected server failure without internal details.

### Transport & identity boundary

This route uses the existing shared Router/Worker bearer token — it does
**not** introduce per-Worker cryptographic authentication, and does not claim
stronger adversarial cross-worker isolation than the transport provides. It
enforces exact active assignment and `workerId`/`taskId`/`attemptId`/`inputVersion`
binding against Router records, returns no permission token, credential, or
authority extension, and performs no resource operation. Deploy only with
trusted Workers and trusted plugins (over TLS or an isolated trusted network).

## Worker SDK opt-in (`axon/worker-sdk`)

Existing integrations that do not configure either side remain unchanged.

Two opt-in entry points are provided:

1. **`WorkerClientOptions.requirePreStartAuthorization: true`**: before invoking
   `adapter.startAttempt(packet, callbacks)`, the SDK runs a live check and
   only proceeds on `{ allowed: true, status: "allowed" }`. Any other outcome
   (`denied`, `not_configured`, `unavailable`, `conflict`, `rejected_response`)
   stops before `startAttempt` and reports `{ accepted: false, preExecutionRejected: true }`.
   Dynamic resource snapshots are also rechecked after the async call.
2. **`callbacks.recheckAttemptAuthorization({ signal })`** (exposed only on
   `startAttempt`, not on `attachAttempt`): allows an adapter to perform an
   on-demand recheck immediately before its first external operation.

The SDK validates HTTP status, strict response schema, exact binding fields
(`workerId`, `taskId`, `attemptId`, `inputVersion`, `dispatchedInputVersion`,
`phase`, canonical `authScopeSha256`), and local pre-start liveness both before
and after the `fetch`. It never caches positive outcomes and never falls back
to `readAttemptAdvice`.

## Point-in-time boundary

A positive `{ allowed: true }` outcome is a **point-in-time** observation, not
a bearer token, transferable grant, or distributed lock with an external
system. A host decision can still change between the Router check and the
external side effect:

- The executor and target resource boundary must still enforce authoritative
  resource authorization and idempotency.
- If a crash, disconnect, timeout, or restart occurs after uncertainty begins,
  reconcile the existing Attempt rather than starting a second external job.
- Process restarts transition exposed `DISPATCHING` Attempts to
  `NEEDS_RECONCILE`, which rejects further pre-start checks with `409`
  (`conflict`).
