# Confirm a correction to a private request

Run the example from a consumer with the built package installed.

```sh
node node_modules/axon/examples/run-amendment.mjs
```

The [driver](../examples/run-amendment.mjs) starts the CLI Router with a temporary SQLite file. It submits two requests with the same title, displays the delivered menu, selects B, clicks again, kills the Router and reopens the same database. A local SDK Worker then reads A at v1 and the corrected B at v2. The driver checks both results and looks up the original click.

The CLI, SDK, Worker, SQLite writes, local WebSocket and process restart are real. The [host](../examples/amendment-host.mjs) simulates a private transport, membership, delivery receipts and a button click over IPC. The planner and book lookup use fixed data. There is no external account, model call or usage charge.

## Connect a private transport

Use a Router-owned host with durable intake, a private conversation and `overview: true`. Keep the same database, source identity, revisions, membership checks and authorization callbacks across restarts.

1. Set `conversation.amendmentIntent(message)` to return `"amend"` for a direct request to change an existing task and `"ordinary"` for other messages. This synchronous host callback can also be supplied through `privateAgentDelivery`. The request holds the new wording. It changes no task until confirmed.
2. In `conversation.deliver`, display `reply.text`. When `reply.amendmentChoices` is present, render one confirmation button per exact label. Bind each button to its label, the authenticated conversation and `reply.deliveryId`. Return `"sent"` only after confirmed delivery. A label typed in chat has no authority.
3. Verify the button callback and send the following action through the source's existing `receive`. Keep the original event ID and timestamp on retries. Read the current receipt with `inbox.lookup(action)`.

```ts
import type { AmendmentAction } from "axon/sdk";

const action: AmendmentAction = {
  kind: "amend",
  confirmed: true,
  id: click.id,
  occurredAt: click.occurredAt,
  principal: session.principal,
  conversationRef: session.conversationRef,
  inReplyTo: button.deliveryId,
  label: button.label,
};
const receipt = await receive(action);
```

Use authenticated transport metadata for the click and the stored button. Never infer confirmation from free text, a list position, or a model response. The action carries no task ID or replacement text. The Router checks the sent menu, original words, current list, permissions, exact task version and any outstanding question again. An expired or changed menu needs a fresh request. The maximum menu lifetime is five minutes, subject to the shorter intake lifetime.

## Receipts and limits

A menu can be claimed once, including when two buttons race or a second click has a new event ID. Replaying the identical action only reads the existing outcome. A routed receipt identifies the selected task and its new input version. `amendment: "accepted"` needs Worker evidence and `"verified"` needs a verified result for that version. `"pending"` or `stage: "uncertain"` does not prove a change. Keep the action for lookup. If a process stops between claiming the menu and committing the update, AXON leaves that claim consumed and never submits it automatically.

A confirmed correction to a waiting request supersedes its question. It starts work on the replacement objective without passing the new wording to the previous answer callback. Use an updated Worker that advertises `supportsQuestionCorrection` for this case. Immutable scans, unconfirmed deliveries and incompatible active Workers cannot accept this operation. The one-change guarantee covers AXON's task update. External side effects performed by a custom Worker require their own idempotency controls.
