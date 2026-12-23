# Exclusive child write-resource starts and budget receipts

The native child scheduler remains the only component that reserves and starts
children. For an executable (non-planning) child in a `write_scoped` plan,
a DecisionPolicy may declare:

```json
{
  "key": "edit",
  "title": "Edit document",
  "goal": "Apply the approved edit",
  "phase": "edit",
  "authScope": {
    "mode": "write_scoped",
    "allowedResources": ["document:one"],
    "allowedActions": ["edit"],
    "forbiddenActions": ["publish"]
  },
  "deliverableSpec": {},
  "exclusiveWriteResources": {
    "resources": ["document:one"],
    "startBefore": "2030-01-01T12:00:00.000Z"
  }
}
```

Resource IDs are exact, case-sensitive, host-canonical labels (no wildcard or
path equivalence); define all overlapping writes with the same IDs. They must
be authorized by the immutable child and ancestor scope. The declaration is
only a scheduling constraint, never a new resource or action authorization.
Duplicates, invalid labels, planning-node declarations or resources outside
the child's scope reject the entire graph. Legacy plans with no declaration
retain ordinary behavior. A declared lease also queues behind a legacy
`write_scoped` **child** with overlapping allowed resources, and vice versa;
two unleased legacy children remain unchanged. Ordinary root work and
independent external tools are outside this child scheduler's exclusivity.

The Router atomically reserves all declared resources, an Attempt, an
outbound assignment, an immutable start receipt and the existing ancestor
budget debit in its durable SQLite transaction. A conflicting resource or
budget leaves no partial reservation/attempt/debit; the current child view
reports `write_resource_conflict:<resource>` or the existing budget blockers.
Distinct declared resources can run concurrently, subject to approval,
dependencies, Worker matching and every ancestor's limits.

## Deadline and ownership

A Worker adapter must explicitly declare `supportsChildWriteLeases: true` and
`supportsQuery: true` and list the relevant resource IDs. The assignment's
`TaskPacket.childWriteLease` holds the exact resources, operation ID and
effective `startBefore` (earliest of this declaration and all ancestor plan
cutoffs at reservation). The Router rechecks current scope, generations,
deadline, exact assignment and Worker before possible exposure. A persistent
time high-water prevents clock rollback from reviving an observed deadline.
The Worker SDK refuses expired or unsupported contracts before invoking the
adapter. The unique operation/attempt ID is the ownership fence; a stale
acceptance or report cannot change a later attempt.

This is a start lease, not proof that a remote process has stopped at expiry.
A never-exposed expired reservation is retired without handoff. Possible
exposure conservatively retains exclusive ownership until the exact trusted
execution settles (or an authorized operator definitively reconciles it).
Unknown response, generic rejection without explicit no-start evidence,
missing local execution on query after potential exposure, cancellation still
pending, and restart do not unlock a resource, and the Router does not resend
a possibly exposed leased assignment. A reconnect can query the original
operation again even if an earlier query returned no execution. A fresh,
exact pending query may establish the original execution handle if its
acceptance was lost; a previously established handle cannot be replaced.
Successful completion may be reported
after the start deadline by the exact original holder. This mechanism
coordinates AXON child attempts; hosts must ensure their adapters honestly
report settlement and enforce external resource access. It is not an
external storage lock, an exactly-once side-effect guarantee or a sandbox.

If the adapter cannot settle an uncertain execution, a trusted host operator
may use the existing `POST /api/v1/tasks/:taskId/reconcile` endpoint. For a
leased attempt supply its exact `attemptId`, `expectedInputVersion`,
`outcome` and nonempty `detail` describing the actual settlement evidence.
An established handle must match `executionHandle`; a running or completed
assertion must provide the original handle (completed also requires its
result). Do not declare failure or cancellation merely to free a resource.
An operator attestation remains a trust boundary, not automated proof of an
external effect.

The lease binds the dispatched input version. Non-substantive legacy
clarification at that same version remains possible; version-changing scoped
input and the specialized native-output recovery protocol do not apply to
leased attempts. The ordinary independent semantic result verifier and the
existing parent/child lifecycle continue to apply.

## Budget reservation proof and start outcome

Task inspection and the SDK child view expose `startReceipts` for durable new
child reservations, as well as `writeResources` if declared. Each receipt
records the immutable `operationId` (the Attempt ID), task, dispatched input,
Worker, assignment ID, reservation time, initial outcome (`reserved`), and
all exact ancestor plan IDs/versions/digests and limits, starts used/remaining,
and concurrency used **after** this reservation. The lease, if any, is
included. These are historical facts, not mutable permissions or an
independent debit. Existing child-plan capacity views continue to describe
live budget totals; receipts are not retroactively rewritten.

There is no new plugin-controlled start or unlock operation. To recover an
uncertain start outcome, read child inspection to identify the original
operation and then query:

```http
GET /api/v1/tasks/<childTaskId>/child-starts/<operationId>?inputVersion=1
Authorization: Bearer <router-token>
```

The response contains the same immutable `receipt` and a separate current
`state` with Attempt status and exposure (true, false or legacy null). Unknown
operation or wrong child returns 404; conflicting version returns 409.
Repeated reads create no work or reservations. A later explicitly authorized
retry or new input creates a distinct Attempt and receipt under the existing
scheduler and budget rules. Pre-upgrade attempts have no fabricated receipt.
