# Dynamic Worker resources

Use `requiredCapabilities.dynamicResources` in a WorkPlugin task plan for
labels that depend on present availability, such as a model accessible on
one device but not another. Child tasks inherit their parent's required
capabilities. Keep fixed resources in `requiredResources`.

```ts
requiredResources: ["text"],
requiredCapabilities: { dynamicResources: ["model:m"] },
```

A task requiring a dynamic label does not match a Worker that only advertises
that same label in its static resource list. Workers do not need to opt in if
they only run static tasks. Matching changes neither the task's authorization
scope nor approval, dependency, or budget rules.

## Publish an availability snapshot

After connecting, an adapter can call the SDK's
`worker.updateDynamicResources(["model:m"], 30_000)`. Send a replacement
snapshot periodically, promptly after a change, and after reconnecting,
using fresh adapter observations. On an unavailable or failed catalogue
lookup, publish an empty list rather than retaining an old result. Use
short labels only; never send credentials, raw provider errors, or complete
provider catalogues. A `true` SDK return means the update was sent, not
acknowledged. A disconnected update is not buffered.

At the wire level, `worker.dynamic_resources` includes the normal message
envelope plus `version`, `resources`, and `ttlMs`. The registered
WebSocket is the only source of dynamic availability. The positive,
increasing integer version is scoped to that connection. Older or duplicate
versions neither replace the snapshot nor extend its lifetime. The Router
limits TTL to 1–300,000 ms measured from receipt; once the TTL elapses,
nothing in the snapshot is eligible. New connections and Router restarts
require fresh reports. HTTP sync remains available for legacy work and
reconciliation, not initial handoff of dynamic work.

## Routing and the final check

The Router checks freshness before reserving and before handing off an
assignment. If no matching Worker has a fresh snapshot, the task remains
queued and its task detail can show
`dispatchWait.reason = "dynamic_resources_unavailable"`, with the required
labels. It does not create Attempts merely for waiting. A reservation that
never left the Router can be retired without charging the child start
budget. A matching refresh wakes the queue without cancelling in-flight work
or changing the identity of an existing execution.

The SDK also checks its local snapshot before invoking `startAttempt`.
Because a provider can change after the last observation, adapters should
make their final check before any external action. If the resource is no
longer available **and nothing has been submitted or executed**, an adapter
may return `{ accepted: false, rejectionCode: "dynamic_resources_unavailable" }`.
The Router clears that Worker's snapshot until it gets a newer refresh.
An already handed-off reservation still counts under the existing budget
rules. If a submission might have happened, preserve its handle and
reconcile that execution; never use this rejection to trigger a blind retry.
