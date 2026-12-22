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
an eligible ordinary execution or leaf child, and records the trusted
reviewer's principal/revision in the exact immutable assignment. Check this
flag **before** selecting native-output mode. If absent, use the existing
strict semantic result contract; the native helper returns
`{kind:"unsupported"}` without changing state. Planning nodes, trees with
Goal Owner/continuation/rework budget or pinned rework policies are
intentionally not eligible: their separate review/continuation machinery
must not be bypassed by direct recovery adoption. The bound reviewer and
operator are administrative host identities, not executor output fields.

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
3. Only if verified, POST `/adopt` with the same `requestId`, expected
   input version, receipt `verifiedSha256`, exact returned
   `verifiedResultSha256` (the normalized result digest), and an explicit
   reason. The same currently authenticated operator identity is required.
   The Router rechecks binding, current reviewer, input, parent/dependency
   and approval constraints. Adoption never re-dispatches. A replacement
   reviewer revision, old input, wrong result digest or insufficient
   authority is not accepted.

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
