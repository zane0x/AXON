# Explicit capability grants on an existing Task

## Architecture decision

Keep the admitted Task's scope, limits, required evidence, input version,
and prior Attempt records unchanged. A separate append-only capability
grant authorizes a finite list of **exact action/resource pairs**, not
free-text instructions, glob patterns, an unrestricted union of permissions,
or a new Task. Router owns issuance identity, attempt binding, revocation,
expiry, transport checks, result acceptance and audit. The trusted host
still owns domain authorization and execution-side enforcement.

This is an opt-in first slice for ordinary root Tasks with a completed
prior Attempt and no live/uncertain attempt. The Task itself must remain
open, waiting, or verifying (not already terminal). The next phase must
preserve the original scope, required resources/capabilities, and
deliverable specification. The grant targets that phase and exact input
version; a source digest pins the prior completed Attempt's original
result, evidence and verification. A scope digest pins the existing
constraints. The source is never rewritten by granting permission.

No delegation/inheritance: child/planning tasks, Goal Owner, continuation,
stateful/pinned rework, rework budgets and dynamic-resource workflows are
ineligible; their separate constraints cannot be bypassed. Existing
unrelated legacy Tasks are unchanged. Grant-bearing Attempts do not opt into
native output recovery or generic delivered-result recovery, retry,
replacement-result reconciliation or generic reverify; these paths have
different proof/authority assumptions. A terminal or revoked grant is not
automatically reused, even if the Worker claimed no execution occurred.

## Enable at the trusted host

1. Register a WorkPlugin as a trusted host-controlled module with principal
   ID and revision using the existing
   [operator configuration](child-task-plans.md#trusted-goal-owner-modules-in-the-router-cli).
   Its independent `verifyResult` remains mandatory.
2. Implement the new synchronous, pure `authorizeCapabilityGrant(ctx, grant)`
   hook. It must independently validate the configured actor, exact action
   **and** resource pairs, target phase, decision reference, evidence kinds
   and any immutable revision against authoritative host state. Return
   literally `true` only for a permitted grant. A missing, changed, false,
   throwing or asynchronous hook does not authorize a grant. Neither
   executor text nor a plugin decision proposal can mint a grant. Do not use
   task context populated by untrusted events as authoritative proof.
3. Configure both `AXON_CAPABILITY_GRANT_OPERATOR_ID` and
   `AXON_CAPABILITY_GRANT_OPERATOR_TOKEN` on the Router host. The credential
   must be distinct from the shared Worker/Router bearer, and from the
   delivered-result and dispatch-recovery operator credentials, at least
   32 bytes; the operator ID and trusted verifier ID must not be allowed
   Worker IDs or the same principal. Omit both to disable issuance/use.
   Use TLS or an isolated trusted network. Do not share this credential
   with an executor, model, or Worker.
4. Use a trusted WorkerAdapter that understands grants and advertises
   `capabilities.supportsCapabilityGrants: true` and supports exact query recovery. No legacy adapter receives
   a grant-bearing assignment. A grant is descriptive scope, **not a bearer
   token**. A host/resource broker must independently authenticate the
   actual requesting execution and check the exact grant before every
   external effect, outside the untrusted executor. Do not give arbitrary
   Workers unrestricted credentials to the protected resource.

### Issue and read the immutable receipt

After a preliminary Attempt has completed, the existing Task may remain
`VERIFYING`, awaiting its next phase. The separately authenticated operator
can issue a grant, e.g. an immutable revision to a test environment, without
altering Task `authScope`:

```http
POST /api/v1/capability-grants/tasks/<taskId>
Authorization: Bearer <operator-token>
Content-Type: application/json

{
  "grantId": "grant-deploy-1",
  "inputVersion": 1,
  "phase": "execute",
  "sourceAttemptId": "<completed-attempt-id>",
  "permissions": [{"action": "deploy", "resource": "env:test"}],
  "revision": "sha256:immutable-revision",
  "expiresAt": "<future RFC3339 timestamp within 24h>",
  "reason": "Approve the tested revision",
  "decisionRef": "approved-decision-123",
  "requiredEvidenceKinds": ["deployment-receipt"]
}
```

Fields and schemas are exported by `axon/protocol`. Input is strict and
bounded: at most 16 grants for one version, 32 exact pairs and 16 required
evidence kinds per grant. Expiry is an exclusive cutoff, using a persistent
high-water clock. Optional `revision` is an opaque immutable identifier
interpreted by the trusted policy, not a value AXON dereferences. Optional
`attemptId` nominates the exact **future** Attempt ID before reservation;
if absent Router chooses an ID and records the separate immutable binding.
An already allocated/exposed Attempt cannot be retroactively modified.
The source Attempt is mandatory in both cases. Existing approvals for
`dispatch_phase`, `complete_task` or `reverify_result`, explicit forbidden
actions and independent verification remain in force. The original gate
key (even if later cleared upon approval) and pre-existing approved keys
are immutable constraints. Task permission revocation of one of these
keys or the relevant actions permanently invalidates the grant; approving
again cannot silently revive it. Decision policies cannot replace the
existing gate while grants are staged/bound; inbound event proposals cannot
silently revise a current grant-bearing input. A new input requires the
explicit revision path after execution is settled.

The issue operation returns the original immutable issuance. Replaying
the exact same grant ID/request returns exactly that issuance, even after
revocation, expiry or restart. Different reuse conflicts. On uncertain
response, GET the original operation rather than re-execute an action:

```http
GET /api/v1/capability-grants/tasks/<taskId>/<grantId>
Authorization: Bearer <operator-token>
```

The response has `grant`, optional immutable `binding` (attempt/worker/time),
and optional immutable `revocation` / task-permission `invalidation`. `GET /api/v1/tasks/<taskId>` includes
these facts and a derived state (staged, reserved, active, spent, inactive,
expired or revoked). A record is not proof that an action ran. Store
operator credentials separately and do not put secrets in reasons,
decision references, labels or evidence.

Issuance does not automatically dispatch a phase, approve an existing
gate, or cause an external effect. The existing DecisionPolicy and normal
approval transitions select the next phase. Once matching and scheduled,
the assignment includes the grant snapshot alongside unmodified original
`authScope` and deliverable. The snapshot is atomically bound to one
Attempt/Worker, then rechecked before exposure. After possible exposure
the grant assignment is not replayed: reconcile/query original execution
instead. Revoked/expired/unavailable **unexposed** assignments are
retired; no silent stripping of permissions or new ungranted execution.
This conservative slice treats the grants for one version as one immutable
snapshot; if a staged or bound grant becomes unusable, the snapshot is
blocked rather than automatically substituted. Explicit cancellation or
a new substantive input with new independent review is the recovery path.

### Check an external effect and submit evidence

A trusted host broker holding the protected operator credential can call:

```http
POST /api/v1/capability-grants/tasks/<taskId>/<grantId>/check
Authorization: Bearer <operator-token>
Content-Type: application/json

{
  "attemptId": "<actual-bound-attempt-id>",
  "workerId": "<authenticated-worker-id>",
  "inputVersion": 1,
  "executionHandle": "<actual-running-execution-handle>",
  "permission": {"action": "deploy", "resource": "env:test"},
  "revision": "sha256:immutable-revision"
}
```

Only an exact bound RUNNING Attempt on a current connected Worker,
matching permitted action/resource/revision and live policy may receive
`{"allowed":true}`. This is a point-in-time check, not a transferable
capability or an atomic transaction with an external system. The broker
must enforce the actual action, bind the authenticated caller and immutable
resource, check and apply under its own authorization boundary, and ensure
idempotency if the external action has one-shot semantics. Revocation
cannot undo an effect already executed. The existing shared Worker bearer
does not provide per-Worker credential isolation: a hostile holder with
another allowlisted Worker ID must not be trusted by the resource broker.
The token-aware host is a required security boundary; AXON does not
sandbox external executors or replace authorization at the resource.

The trusted WorkerAdapter reports result evidence via
`callbacks.deliverResult(payload)`. Include one use entry per dispatched
grant, the exact optional revision, and evidence IDs belonging to the
submitted result:

```ts
await callbacks.deliverResult({
  inputVersion: packet.inputVersion,
  conclusion: "Test deployment completed",
  evidence: [
    {id:"design",kind:"design",source:"proof:design",excerpt:"Design retained"},
    {id:"receipt",kind:"deployment-receipt",source:"proof:deployment",excerpt:"Immutable receipt"},
  ],
  artifacts: [],
  unresolved: [],
  capabilityGrantUses: [{
    grantId:"grant-deploy-1",
    revision:"sha256:immutable-revision",
    evidenceIds:["receipt"],
  }],
});
```

These claims are **not** authorization or proof alone. The Router checks
all original and grant evidence kinds, exact use/lease bindings and
trusted verifier identity. The independent WorkPlugin sees
`capabilityGrants` and `capabilityGrantBindings` (including the pinned
execution handle after acceptance) in its context and must
independently resolve/check the evidence and actual revision/effect.
The actual verifier-visible Task/Attempt/checkpoint/evidence snapshot is
bound before evaluation and again at commit; unrelated Worker heartbeats
do not change that snapshot. Before committing the verifier's verdict, Router rechecks the immutable
assignment, current original authority, policy, expiry and revocation.
Missing evidence, wrong revision, revoked/expired permission, or changed
trusted principal cannot be accepted. A committed historical result is
not retroactively rewritten. The first accept must refer to the exact exposed assignment and report a
nonempty actual execution handle. Later lifecycle and reconnect reports
cannot replace that handle; recovery requires the original exact query
result or replay of the original accepted assignment receipt. No live input
revision is accepted on the grant-bearing Attempt. Direct Worker result
or exact query result requires the current opted-in registered WebSocket; shared HTTP cannot
mint a new grant-bearing result or assignment. The existing semantic
submitter and native normalizer do not infer grant use from executor text;
use the explicit trusted adapter delivery above.

### Revoke

```http
POST /api/v1/capability-grants/tasks/<taskId>/<grantId>/revoke
Authorization: Bearer <operator-token>
Content-Type: application/json

{"reason":"Withdraw the authorization","decisionRef":"revoke-123"}
```

Revocation is an append-only fact, idempotent for the exact request.
It immediately denies later broker checks and acceptance of as-yet
uncommitted results, including a race with asynchronous verification.
Query the original grant to recover uncertain issue/revoke responses.

## Reproduce with a production-only installation

Build and pack the package, install the tarball in a fresh consumer using
`pnpm install --prod` (allow the existing SQLite native dependency build),
copy `test/fixtures/capability-grants-installed.mjs` into that consumer,
and run it using plain Node. The synthetic fixture exercises the actual
installed CLI and Worker SDK from separate processes, checks the original
Task/Attempt/authorization, exact evidence, idempotent grant receipt and
protected check, and reopens the same SQLite database after Router restart.
