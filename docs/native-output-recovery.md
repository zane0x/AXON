# Native execution output and independent normalization review

The existing strict `AttemptResultSubmitter.submit()` remains unchanged for
adapters that already produce semantic results. It accepts semantic input
only; executor text cannot authorize a task, override identity, version or
lifecycle state, or supply an accepted verification verdict.

A host whose executor returns text, file identifiers or exit codes can opt
into the new `submitNativeOutput` helper exported from `axon/worker-sdk`.
This is **not** a general JSON-in-text parser or a file reader. Only the
trusted runtime adapter determines the actual execution outcome, execution
handle, operation name and original bytes. It extracts at most sixteen
candidate semantic objects. Identical valid candidates after canonical
normalization are deduplicated; conflicting or invalid candidates are
not silently selected. Valid results still enter normal strict submission and
ordinary Router verification. Genuine execution failure reports failure,
not normalization failure.

## Enable at the trusted host

Configure the existing separate delivered-result recovery operator
credential and stable operator identity (not the shared Router/Worker
bearer). Register the WorkPlugin through the existing trusted host
principal/revision configuration (the same one used for trusted Goal
verifiers), with an explicitly separate `readNativeResult(binding, signal)`
callback. This is the independent evidence resolver/normalizer; it must
not start or retry the original execution. The WorkPlugin's normal
`verifyResult` still determines verification. The Worker adapter is not
the trusted reviewer. Do not share operator credentials with Workers.

Only a current registered Worker WebSocket connection can first assert a native receipt; the shared HTTP bearer cannot mint one. HTTP can recognize an already committed exact immutable replay without changing state.

The Router advertises `packet.nativeResultRecovery === true` only for
an eligible execution (ordinary or protected root execution, or a task leaf), and records the trusted
reviewer's principal/revision in the exact immutable assignment. Check this
flag **before** selecting native-output mode. If absent, use the existing
strict semantic result contract; the native helper returns
`{kind:"unsupported"}` without changing state. Planning nodes and an active child plan are not Worker executions and do
not advertise this mode. Capability-grant-bearing attempts are excluded:
their independent authorization/evidence lifecycle remains separate. The
bound reviewer and operator are administrative host identities, not
executor output fields.

### Protected trees (Goal Owner, continuation and bounded rework)

In protected trees the Router additionally pins
`packet.nativeResultProtectionSha256` to the admitted task and complete
ancestor chain, immutable plan/control/slots, current authorization,
owner/continuation executor registrations and rework policy/binding. Only
the trusted host may register the normal independent verifier and native
resolver. Where a Goal Owner is configured, the verifier and owner must
match their admitted independent principal/revision; a continuation-only
host must also register a distinct trusted continuation executor. The
same Worker cannot be the trusted reviewer or recovery operator. A
protected assignment requires explicit Worker capability
`supportsProtectedNativeResultRecovery:true` and `supportsQuery:true`
on the live registered WebSocket, durably
exposed assignment and exact accepted execution handle. Inventory or
HTTP reports cannot replace the handle or mint a receipt. Use the strict
semantic contract for legacy HTTP workers, untrusted registrations, or
unsupported configurations. Query-capable Workers can recover the
original receipt through the existing exact-query contract; a missing
query capability or uncertain original handle is not permission to start
another execution.

An explicitly configured `same_worker` policy (including an actual
pinned rework attempt) is eligible when the original assignment, target
Worker and prior attempt binding are current. No rework budget or child
start quota is spent by resolving the already-executed attempt; an
exhausted start/rework budget or elapsed *start* cutoff alone does not
invalidate a delivered protected result. A changed ancestor generation,
revocation, owner/continuation registration or review deadline does
invalidate adoption; the receipt remains auditable and a new execution
is not automatically scheduled. A new task version or explicit
cancellation is the supported way to supersede an irrecoverably stale
receipt. One recovery adoption per task/input version remains supported;
a new semantic phase at the same version uses strict submission rather
than another native recovery adoption.

After the Router has accepted the execution (with actual external handle),
the trusted adapter can call:

```ts
import { submitNativeOutput } from "axon/worker-sdk";

// Retention functions below are trusted adapter implementations, not AXON APIs.
const outcome = await submitNativeOutput(callbacks, {
  extractCandidates: bytes => extractStrictCandidates(bytes),
  retainOriginal: (binding, bytes) => persistImmutableDelivery(binding, bytes),
}, {
  outcome: "completed", // or "failed", from the actual external execution
  externalJobId: actualHandle,
  operation: "generate-summary",
}, originalBytes);
```

The SDK verifies the attempt-bound current original dispatched version and actual execution handle
before extraction. Maximum original byte count is 1 MiB; candidate payload
is bounded to 256 KiB per candidate. Retention supplies a short opaque
receipt identifier and must persist original immutable bytes and full
binding (task, attempt, input version, external job, operation, hash,
reason) before returning. The Router does not dereference paths, URLs,
or arbitrary executor selectors. No raw bytes enter the Worker outbox,
Router task projection or notification. The bounded reference and parsing
reason stay in the recovery record; regular task trace shows the safe
reason only. Protect the provider and state database, and retain bytes
across restarts. The evidence provider is responsible for preserving the
actual execution identity and immutable originals.

Unresolved delivery returns a receipt with `nativeReason`:
`missing_evidence`, `invalid_format`, `ambiguous` or `identity_conflict`.
An unresolved receipt indicates only a completed execution that lacks a
formal semantic result. The returned delivery disposition is `queued`
unless the exact Router acknowledgement confirms `recorded`; a rejected
handoff is `unavailable`. Use `worker.getNativeResultDelivery(attemptId)`
for durable disposition after async ACK/restart. Do not treat `queued` as
confirmed or automatically rerun on `unavailable`. For queried external
execution that completed without a semantic result, the trusted query
adapter can return `state:"completed", found:true, querySupported:true`,
the exact executionHandle, inputVersion and same `decodeFailureReceipt`
(the legacy protocol field name; distinguish by `nativeReason`).
It must not include a competing semantic result or invent a new receipt.
When a Worker persists its own state, an already-recorded marker is reused
after reconnect and stale assignment replay.

## Independent review

The Router records the bound receipt transactionally, releases the execution
slot, keeps the attempt `COMPLETED` and the task `VERIFYING` without result
or verdict, and sends a fixed safe notification. Generic retry, automatic
rework, completion and late ordinary results cannot consume this result.
Explicit cancellation or a substantive new input version supersedes it,
without retroactively changing the recorded delivery.

Use the protected existing recovery routes (separate credential):

1. GET `/api/v1/recovery/tasks/<taskId>/attempts/<attemptId>` returns the
   exact eligible receipt and native reviewer identity.
2. POST the `/verify` route with a stable `requestId`,
   `expectedInputVersion`, and operator reason. The trusted reviewer
   receives the exact immutable binding, resolves its original bytes,
   and returns `{outcome:"native_unresolved", binding, originalBytes,
   result}` with **strict semantic input**, no protocol identity or
   lifecycle fields. Router checks the original digest, exact binding,
   live reviewer registration and permissions, builds the result bound
   to the original input version, and runs the usual independent verifier.
   A normal verdict may reject the result. A provider outage leaves the
   same request pending/resumable; an immutable digest mismatch or invalid
   review result fails closed. Missing original bytes are explicitly
   rejected as `original_evidence_missing`, never accepted. Concurrent
   requests share one durable SQLite review claim, fenced by an exact
   token with a six-second lease and five-second bounded callback. A
   crashed claim may be resumed under the same request after expiry.
   Trusted reviewer callbacks must be read-only and honor abort; a late
   callback cannot commit after claim expiry/replacement. No new execution
   is triggered.
3. For ordinary recovery, only if verified, POST `/adopt` with the same `requestId`, expected
   input version, receipt `verifiedSha256`, exact returned
   `verifiedResultSha256` (the normalized result digest), and an explicit
   reason. The same currently authenticated operator identity is required.
   The Router rechecks binding, current reviewer, input, parent/dependency
   and approval constraints. Adoption never re-dispatches. A replacement
   reviewer revision, old input, wrong result digest or insufficient
   authority is not accepted.

For a protected receipt, `verify` may also return `status:"reviewed"`,
`nativeNextAction:"adopt_reviewed"` when normalization succeeded but the
independent semantic verifier returned `needs_review` or `rejected`.
This is **not** verification or approval. The returned
`verifiedResultSha256` field retains its existing wire name and binds
the exact reviewed normalized bytes, not a successful verdict. POST the
same digest-bound adoption request to commit the reviewed semantic result
and its actual verdict to the original Attempt. The Router enters the
same protected semantic completion path as a normal Worker result:
verified evidence satisfies that exact attempt, a provisional deferred
Goal Owner verdict creates its existing durable pending record, and
other current nonverified verdicts create the normal bounded Goal Owner
case/continuation or child-review path. Existing approval keys, budgets,
required evidence, parent-native terminal-proof rules and continuation
leases remain authoritative; no new execution is implied by normalization
or the adoption operation itself. Any later rework is solely through
the existing independently authorized bounded policy. The existing
`/api/v1/tasks/<taskId>/reverify` can continue an admitted deferred
or ordinary bounded semantic review after adoption, only under the
exact post-adoption lineage, required evidence and original current
trusted verifier/owner/continuation bindings. A later revocation, changed
registration or expired review lease cannot turn the prior normalized
result into completion. Even a task normally opting out of verification
requires independent verified proof for this protected native lineage.
The receipt and lifecycle records commit in one transaction; startup
replays any durable pending policy/wake, not the Worker execution.
The original bytes and receipt remain immutable; replaying the original
operation is idempotent even after restart.

Protected normalization that omits a required evidence kind remains pending
with `required_evidence_missing`: it cannot enter the deferred verifier or
be adopted. Restore the required evidence from the same immutable original
and retry the identical request, or explicitly supersede the receipt.

If no evidence can be established, verification is pending/unavailable or
rejected, never an implicit verified result. The protected `nativeNextAction`
indicates verify, restore provider/retry the same request, adopt, or
cancel/supersede as applicable. Inspect the protected receipt
and recover the original immutable source; if it cannot be recovered,
explicitly cancel or submit a new substantive task input as appropriate.
An unresolved review does not automatically restart anything or spend
rework budget.

Use synthetic original bytes and candidate objects in tests. Existing
strict adapters and legacy decode-failure recovery do not need to change.
