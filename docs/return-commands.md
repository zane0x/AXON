# Receipts for preapproved private commands

An installed reader can submit one registered catalog request and learn the
ID of its actual root task. The host keeps its own registration, grant and
recipient. AXON correlates the event with the Router's durable decision.
No user-facing receipt endpoint or additional service is needed.

Find the installed adapter in `node_modules/axon/examples/return-commands.mjs`.
The catalog is synthetic and requires no credentials.

## Connect an existing WorkPlugin

The [synthetic example](../examples/return-commands.mjs) uses the public
`axon/sdk` import. Its catalog checks the complete **local** command, preserves
that command in the task context and verifies the count independently.
For an existing reader the integration looks like this.

```js
import { definePlugin, defineReturnCommands } from "axon/sdk";

const pair = defineReturnCommands({
  work: catalogPlugin,
  channel: authenticatedChannel,
  commands: approved, // [{ event: originalLocalEvent, conversationRef: opaqueRef }]
  authorize(command, taskId) {
    // Synchronous read from the host's own current authority.
    const grant = host.currentExactGrant(command);
    return grant?.canRead === true &&
      (grant.boundTaskId === undefined ||
        (taskId !== undefined && grant.boundTaskId === taskId));
  },
});

export const channels = [pair.channel];
export default definePlugin({
  name: "reader",
  register(ctx) { ctx.registerWorkPlugin(pair.work); },
});
```

Export `{ channels as default }` from the same module through a small
re-export file for [`--return-channels`](return-channels.md). Register only
the returned pair, from the same SDK instance. Do not also register the raw
plugin or feed the command into ordinary intake. The wrapper never matches
ordinary events. Its configured source is dedicated to registered roots.
Use separate channels for unrelated observations and low-level amendments.

- Load the immutable registrations independently on each boot. Keep the
  original local event ID, timestamp, source, kind, payload, text and optional
  deduplication, subscription and grouping keys. Use distinct IDs and dedup
  keys across commands. Supply plain JSON within the return channel size
  limit. Omit absent fields. Keep opaque addresses outside all event fields.
- Authenticate the sender and recipient independently before submitting.
  The host check must be synchronous, read-only and safe to repeat. Return
  exactly `true` only for a current grant and a compatible binding. Without
  a task ID require an available registration. With an ID allow only the
  same ID or an available registration. If the grant cannot be read, withhold.
- AXON checks the actual channel, persisted origin, plugin and command before
  calling `matches`, `deriveGroupKey` and `createInitialPlan` with fresh local
  copies. It checks again before committing. Keep those methods side-effect
  free. An active subscription or group collision cannot substitute a different
  task. Only ordinary verified read-only root plans are supported.
- A pending command can be reconsidered once its configured channel starts or
  on exact resubmission. Restore the same registrations and authorization
  checks before startup. Change the channel revision when the principal's
  scope or recipient mapping changes. An earlier receipt grants no new work.

## Submit and check one task

`ReturnChannel.start(emit, intake)` retains the original `Promise<void>` emit.
The second argument is an optional `ReturnIntake` scoped to that channel.
A low-level channel can also use it independently with projected WorkPlugin
IDs as before. Treat missing support as unavailable.

```js
async function check(intake, command, readTask, replayOnly = false) {
  if (!intake) return;
  const { event, conversationRef } = command;
  const receipt = replayOnly
    ? await intake.lookup(event, conversationRef)
    : await intake.submit(event, conversationRef);
  if (receipt.routingStatus !== "ROUTED") return;
  const { task } = await readTask(receipt.taskId); // authenticated GET /api/v1/tasks/:taskId
  if (!confirmsTask(command, receipt, task)) return;
  return task.taskId;
}
```

Use the example's `confirmsTask` or your own stricter domain check. Compare
the returned task ID, plugin, phase, goal, version, scope and complete
registered command in its context. Handle failed reads as unknown. Only the
host may bind, under a fresh independent authorization and an atomic
empty-or-same check in its own system. AXON never performs that operation.

| Routing status | Evidence |
| --- | --- |
| `ROUTED` | `taskId` and `duplicate` for this exact event and origin |
| `IGNORED` | `duplicate` only, with no association |
| `UNKNOWN` | No proof. Check again later using the original complete command. |

`lookup` only reads. A final decision read back this way has `duplicate: true`.
It never replays pending work or sends replies. `submit` can route new or
pending work. Exact terminal replays return the stored outcome. A conflict,
stale capability, incomplete state or failed check withholds evidence.
Receipts describe historical routing. Completion, current visibility and
delivery each require their own checks. The existing outbound `receipt` hook
continues to resolve delivery uncertainty separately.

For a domain-defined read-only mode, see the [exact contract option](super-agent.md#existing-exact-commands).
It is available on both `defineReturnCommands` and the composed agent.
