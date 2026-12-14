# One-level child task plans

A Router-side DecisionPolicy can propose `dispatch_children` with
`expectedInputVersion` and a `children` array. Each child has a stable `key`,
`title`, `goal`, `phase`, `authScope`, and `deliverableSpec`. Set
`dependsOn` to sibling keys and optionally set `approvalPrompt` for an
individual child's human gate. Every child is a required deliverable.

For example, propose A with an approval prompt, B without a dependency, and
C with `dependsOn: ["a"]`. B can run while A waits. Approving A lets it run;
it does not unblock C. C becomes eligible after the WorkPlugin verifies A's
current result. If verification returns `needs_review`, use the existing
attempt re-verification endpoint after the underlying check or evidence is
ready. The parent has no Worker attempt of its own while the plan is current;
the Router completes it only after all required results independently verify
and any parent completion gate is satisfied.

- The Router admits one immutable, acyclic plan per parent input version,
  with up to 32 first-level children. Identical proposals reuse the same slots
  and a conflicting proposal for the same input version is rejected. To
  supersede the graph, send substantive input to the parent; it may then accept a
  new plan with new child task IDs and approval keys.
- Each child keeps the parent's authorization mode and inherits its forbidden
  actions and Worker requirements. It can only request resources and actions
  within the parent scope. A child receives its own explicit goal and scope,
  not the parent's task context. Children cannot propose another graph.
- Read `GET /api/v1/tasks/:taskId` or use `axon task show` to inspect plan
  generations, sibling dependencies, verified attempt IDs, and blockers.
  On the child, use its generated current `approvalKey` with the usual
  `axon task approve <childTaskId> --key <approvalKey>`. A parent approval or
  a key from a different generation does not approve a child.
- Cancelling or superseding the parent stops new child assignments, including
  undelivered ones. It does not promise to terminate external work that has
  already begun. Results and attempt history are retained; old results cannot
  complete a newer parent plan. Revise child instructions through the parent.
  A non-substantive reply to a current `clarification` request may be sent to
  the child with its exact `replyToRequestId` when the Worker supports appending
  input. This does not approve a gate, grant permissions, or change the plan.

## Observe child transitions from the parent policy

DecisionPolicy receives a `child_state_changed` trigger on meaningful request,
approval, and verification transitions, with previous and current child views.
`ctx.childPlan` shows the current input generation, sibling dependencies,
blocking reasons, and verification/attempt identity. Heartbeats and replayed
requests are not new events. The Router commits the trigger with the state
change and processes any pending triggers on restart.

Child observations, including their follow-up timers, may propose only
`notify`, `schedule_timer`, or `noop`. The Router rechecks the child snapshot
and parent authority after the async policy returns; stale proposals are
discarded and recorded. A timer for an obsolete snapshot is cancelled rather
than firing a stale reminder. Without a DecisionPolicy, the original scheduling
and approval behavior remains unchanged.
