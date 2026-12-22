# Protected recovery of an explicit pre-execution rejection

A dispatch can fail before a Worker starts or submits anything. The legacy
`POST /api/v1/tasks/:taskId/retry` still accepts its existing reason-only request.
It is **not** safe to replay after a lost response: it can advance the current
rejection generation again. Use the optional protected recovery instead.

Enable it on a trusted Router host with both
`AXON_DISPATCH_RECOVERY_OPERATOR_ID` (stable principal ID) and
`AXON_DISPATCH_RECOVERY_OPERATOR_TOKEN` (separate secret, at least 32 bytes).
The token must differ from both the shared Router/Worker bearer and the
delivered-result recovery secret. No route is enabled by default. Treat this
operator as privileged across ordinary Router tasks, and use protected local
transport or TLS. Do not share this credential with Worker agents, decision
models or conversation adapters. Rotating a credential for the **same**
principal preserves its receipt access; a different principal has no access
to its original receipt.

The trusted Worker adapter can explicitly return
`{accepted:false, preExecutionRejected:true, reason:"precheck failed"}`
from its SDK start callback only when there has been **no** execution, external
submission, handle, or lifecycle callback for that assignment. The Worker SDK
persists the rejected assignment disposition when a persistent state store
is configured. The Router records proof only from an authenticated current
registered connection's exact unaccepted assignment (not from HTTP catch-up
or reconciliation). It rejects contradictory state or lifecycle history,
and a later contradictory Worker report invalidates the proof. This is a
trusted Worker assertion, not independent external proof. Old reason-only
rejections and old clients remain valid for legacy behavior, but cannot
establish a protected recovery proof retrospectively.

Once the cause is resolved, read the ordinary task status and its latest
rejected attempt and dispatch generation. Send the exact expected values,
an operator-generated stable idempotency key and a reason:

```http
POST /api/v1/dispatch-recovery/tasks/<taskId>
Authorization: Bearer <dispatch-recovery-operator-token>
Content-Type: application/json

{"idempotencyKey":"recovery-001","expectedInputVersion":1,
 "expectedRejectedAttemptId":"att_...","expectedDispatchGeneration":0,
 "reason":"Precheck dependencies restored"}
```

Only a current dispatch-blocked ordinary task with an exact definitive
pre-start rejection, unchanged input and task state, and permission to
dispatch can reopen. Unknown, in-flight, business input or approval waits,
child/planning/continuation tasks, rework-policy or bound tasks, and dynamic
resource special recovery are excluded. No budget, permission, resource
requirement, approval, or input changes are made. New dispatch still follows
the normal scheduler and live permission checks. The receipt binds the
no-start proof chain. A later contradictory report monotonically quarantines
that chain, including after the recovery was committed but before dispatch.
Reservation and actual handoff check the chain again. Possible exposure is
persisted before egress and never rolled back on an uncertain send; ordinary
reconciliation remains responsible for an already-exposed attempt. A
quarantined recovery does not advance itself again or change its old receipt.

A successful HTTP 200 receipt includes `taskId`, `recoveredAttemptId`,
`inputVersion`, incremented `dispatchGeneration` and `status:"reopened"`.
It acknowledges the durable reopening, **not** a new execution's dispatch or
success. The task can remain queued waiting for an eligible Worker.
Receipt insertion and state transition are a single SQLite transaction.
Identical requests by that principal on that task return the original
receipt without invoking the scheduler, even after a restart, later
rejection or a lost response. A same-key mismatch, stale/unknown record,
or inability to establish proof returns 409 without state changes.
Use a new key and the new rejection's exact identity for a distinct recovery.
Receipts are private to this protected endpoint; the ordinary task summary
does not expose them. Preserve the same SQLite database across restarts.
