# Observe task progress from another process

A worker keeps reporting the same checkpoint. Is it doing new work? An
independent catalog reader can count the entries actually inspected. A recent
heartbeat and a new report time are useful facts, but neither proves that
another entry was checked.

`observeTaskProgress` from `axon/sdk` checks **one task once**. The caller chooses
when to check again and owns the checkpoint. Importing the SDK starts nothing.
The existing Router supervisor, its thresholds and notification policy are
unchanged. This observer has no action or delivery hooks.

## Installed example

Run the [sample](../examples/observe-progress.mjs) as a separate process with
Node 22 or 24. The process prints one JSON observation and exits.

```sh
node node_modules/axon/examples/observe-progress.mjs ./observation.json
```

The host supplies one regular JSON file up to 64 KiB. For a check without
network access, serialize `{ scope, taskId, intervalMs, heartbeatMaxAgeMs,
previous, snapshots: { health, detail } }`. The trusted snapshots have the
`ProgressHealth` and `ProgressDetail` shapes below. Use null for an unavailable
read. This mode only reports on the supplied observation and never contacts a server.

For a live check, omit `snapshots` and supply the trusted AXON origin in
`AXON_ROUTER_URL` and its authorized credential in `AXON_TOKEN` through the
host environment. Serialize the following object from authenticated local observations.

```js
const input = {
  scope: "catalog-reader-revision-1", taskId, intervalMs: 60000, heartbeatMaxAgeMs: 15000,
  previous: lastObservation?.state ?? null,
  catalog: {
    scope: "catalog-reader-revision-1", taskId, attemptId, inputVersion, serverInstanceId,
    observedAtMs: localReadTimeMs, checkedIds: ["book-1", "book-2"],
  },
};
```

Use actual bindings from your trusted source. The sample counts distinct local
entries in a cumulative set of up to 512 simple identifiers. An empty array
attests that the independent check found zero entries. Omit `catalog` if the
evidence is unavailable. Never refresh its timestamp by copying an old reading.
Set `paused: true` for an intentional host pause.

Live mode makes GET requests to `/health` and `/api/v1/tasks/{taskId}` and
checks the server instance again. It
rejects redirects and limits each response to 1 MiB and the task to 512 attempts.
Only an authorized host should handle the full detail response. Keep credentials
out of the input, use a trusted transport and restrict the reader to the selected
task and read operations. A general Router token can carry broader privileges.
The example gives no other process a token or a new permission.

## Embed the same check

```ts
import { observeTaskProgress, type ProgressObserverOptions } from "axon/sdk";

export async function inspect(readers: Pick<ProgressObserverOptions, "readHealth" | "readDetail">,
  scope: string, taskId: string, previous: ProgressObserverOptions["previous"]) {
  return observeTaskProgress({
    scope, taskId, previous, intervalMs: 60_000, heartbeatMaxAgeMs: 15_000,
    readHealth: readers.readHealth, readDetail: readers.readDetail,
  });
}
```

Both callbacks receive an `AbortSignal`. Return current snapshots synchronously
or via a promise. Return `null` when unavailable. A failed health check yields
`router: "unavailable"`. A successful probe with missing or denied detail yields
`router: "reachable"` with unknown activity. Neither proves execution or failure.

- `ProgressHealth` contains `ok: true`, `serverInstanceId` and `observedAtMs`.
- `ProgressDetail` requires fresh `authorized: true`, the same host `scope` and
  Router instance, `observedAtMs`, `pendingInput`, optional `paused`, `units`,
  and the projected `task` and active `attempt` fields shown in the sample.
  Bind these readings to the exact task, phase, attempt and accepted input
  version. Use the oldest observation time contributing to the evidence.
  Map inaccessible, partial or ambiguous data to `null`. Do not pass message
  bodies, addresses, question text, credentials or result content.
- `units` is a nonnegative safe integer. The host chooses a monotone measure
  of independently confirmed work for this execution. A verified local
  revision counter works for domains where item counts can stay constant.
  Use `null` when unknown. Checkpoint names, report frequency, descriptions
  and worker claims cannot establish this quantity.
- Use a stable, nonsecret scope label for the authorized reader, data source
  and measurement policy. Rotate it when any changes. Identity fields are
  limited to 256 characters. Use UTC ISO timestamps from AXON and reliable
  epoch milliseconds for observer reads and `now` (default `Date.now`).
  The default `maxReadAgeMs` is 5,000. Future, stale or regressing evidence
  cannot establish recovery. Elapsed time advances only with fresh observations.

Persist exactly `state`, including null, per scope and task. Serialize calls
for a given key. Protect checkpoints as trusted host data. Digests avoid
echoing identifiers but provide no authentication. A new scope, Router epoch,
task, phase, attempt, input version or comparison interval starts a new window.
Waits, cancellation, missing evidence and lost visibility clear continuity.

| Current observation | Transition | Next step |
| --- | --- | --- |
| First comparable sample | `first` | `observe` |
| Same units for less than the interval | `unchanged` | `observe` |
| Same units for the interval with recent heartbeats | `review` | `inspect_work` |
| Still in that condition after restart of the observer | `unchanged` | `inspect_work` |
| Independently confirmed increase after review | `recovered` | `observe` |
| Ordinary increase | `advanced` | `observe` |
| Waiting for input, paused or cancelling | `unknown` | `wait` |
| Router unavailable | `unknown` | `check_router` |

Use `transition === "review"` for the first recommendation. Repeated observations
retain the current next step. Report changes and heartbeat freshness remain
separate facts. A review suggests human inspection only. It cannot establish a
stall, successful completion, why the work paused or what answer to give.
A reply starts no work here.

## Optional assessment

The deterministic path requires no model. On entry to review, a trusted host
may supply one `assess(view, signal)` callback. Its frozen view contains only
`intervalMs`, `elapsedMs`, `checkpoint` (same, changed or absent) and
`reportAdvanced`. It can suggest `"reporting"` or `"evidence"` as a focus.
Errors, late replies and other answers leave the focus unknown. It cannot
change facts or the next step. After awaiting it, AXON requires new health and
authorized detail reads taken at or after the end of the assessment. Omit this
option when only precomputed snapshots are available.

Each callback has a `timeoutMs` budget of 1,000 ms by default, configurable
from 1 through 5,000. One check makes at most two health reads, two detail
reads and one assessment. The caller must bound its I/O and honor cancellation.
JavaScript cannot preempt blocking synchronous code or sandbox a host callback.
Point-in-time reads cannot establish changes between observations or guarantee
that permission will persist. No automatic polling, retry or notification occurs.
