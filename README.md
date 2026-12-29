<div align="center">

# AXON

**Agent eXecution & Orchestration Network**

_Durable AI Agent Control Plane & Cross-Device Task Router for Long-Running Engineering Work_

**English** | [简体中文](./README.zh-CN.md)

[![CI](https://github.com/zane0x/AXON/actions/workflows/ci.yml/badge.svg)](https://github.com/zane0x/AXON/actions/workflows/ci.yml)
[![Node.js >= 22](https://img.shields.io/badge/Node.js-%3E%3D22-339933?logo=node.js&logoColor=white)](https://nodejs.org/)
[![TypeScript ESM](https://img.shields.io/badge/TypeScript-ESM-3178C6?logo=typescript&logoColor=white)](https://www.typescriptlang.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](./LICENSE)
[![PRs Welcome](https://img.shields.io/badge/PRs-welcome-brightgreen.svg)](https://github.com/zane0x/AXON/pulls)

</div>

**AXON** is an open-source, TypeScript (Node.js 22 ESM) control plane for building a **Super Personal Agent (SPA)** — your durable work counterpart that coordinates long-running tasks such as incident triage, panic investigation, code review follow-ups, and multi-step engineering workflows across devices and heterogeneous AI agent runtimes.

Instead of wrapping an LLM in another fragile single-session CLI chat loop, AXON separates **control-plane durability and orchestration** (Router) from **autonomous execution** (external Workers like Codex, Claude Code, or internal remote agent services).

---

## Why AXON?

Most coding and ops agents break down when moved into real daily engineering workflows:

| Real-World Failure Mode | Typical Single-Session Agent | How AXON Handles It |
| :--- | :--- | :--- |
| **Laptop sleeps or network drops** | Session dies; context and progress are lost | Active attempts enter `NEEDS_RECONCILE`, re-attach via `attempt.query` on reconnect, and never blindly relaunch |
| **Dispatch ack lost before restart** | Restarts blindly and spawns duplicate sessions | State transitions and outbound intents commit atomically in SQLite WAL; unconfirmed executions resolve to recoverable `UNKNOWN` |
| **Alert storms & follow-up threads** | Spawns a fresh agent per webhook or loses replies | Separates **deduplication**, **`groupKey` coalescing**, and **`subscriptionKey` routing** |
| **User changes scope mid-run** | Stale worker output overwrites newer requirements | Tracks monotonic `inputVersion`; stale results (`result.inputVersion < task.inputVersion`) are kept for inspection and never auto-accepted |
| **Unsupported worker capabilities** | Silently ignores or fakes message delivery | Workers declare capabilities explicitly; unsupported `append_input` or `cancel` is reported honestly (`unsupported`) |
| **Internal company integrations** | Hardcoded private endpoints pollute the core repo | Clean plugin SDK (`axon/sdk`) and cross-process worker SDK (`axon/worker-sdk`) keep internal tools strictly external |

---

## Architecture Overview

AXON uses a **worker-initiated, single-port WebSocket + HTTP** architecture. Workers connect outbound to the Router (so laptops behind NAT or remote runtimes require no inbound ports), collaborate in real time over WebSocket, and catch up reliably via HTTP sync.

```text
  Alertmanager / Ticket / IM / CLI
                 │
                 ▼
       SourceAdapter (axon/sdk)
                 │  InboundEvent
                 ▼
┌─────────────────────────────────────────────────────────┐
│             AXON Router Control Plane                   │
│                                                         │
│  • Event Dedup ──► Subscription Routing ──► Grouping    │
│  • Task & Attempt State Machine (SQLite WAL Outbox)     │
│  • Capability / Resource Scheduler & Reconciler         │
│  • WorkPlugin (Goals, AuthScope, Evidence Verification) │
│  • Notifier (Unified Alerts & Pending Decisions)        │
└────────────────────────┬────────────────────────────────┘
                         │  Single Outbound Dispatch Path
                         │  WSS (real-time) + HTTPS (/sync catch-up)
                         ▼
             WorkerClient (axon/worker-sdk)
                         │
                         ▼
        WorkerAdapter (Simulated / Codex / Remote)
```

### Three Explicit ESM Subpath Exports

| Subpath | Source | Responsibility |
| :--- | :--- | :--- |
| `axon/protocol` | [src/protocol/index.ts](./src/protocol/index.ts) | Pure cross-process wire schemas (Zod) and inferred TypeScript types (`TaskPacket`, `WorkerCapabilities`, `AuthScope`, `EvidenceRef`, `ArtifactRef`, protocol messages, HTTP sync/control payloads). Contains zero SQLite or scheduling logic. |
| `axon/sdk` | [src/sdk/index.ts](./src/sdk/index.ts) | Router plugin contracts and optional host tools, including [one-shot external progress observation](docs/progress-observer.md). |
| `axon/worker-sdk` | [src/worker-sdk/index.ts](./src/worker-sdk/index.ts) | Worker-side client runtime (`WorkerClient`) and `WorkerAdapter`. All workers — local or remote — communicate with the Router over the same protocol. |

---

## Core Engineering Guarantees (Verified in v0.1)

Every guarantee below is implemented in [`RouterService`](./src/core/router/router-service.ts) and [`SqliteStore`](./src/core/store/sqlite-store.ts), and locked down by the test suite against real on-disk SQLite WAL databases and real WebSocket/HTTP connections:

- **Task vs. Attempt Separation**: A `Task` persists across devices and attempts; retrying or switching workers creates a new `Attempt` under the same `Task`.
- **Atomic State + Outbox Persistence**: Task/Attempt transitions and outbound commands (`attempt.assign`, `attempt.append_input`, `attempt.cancel`, `attempt.query`) commit in the same SQLite WAL transaction.
- **Disconnect & Restart Reconciliation**: Disconnects, heartbeat timeouts, and Router restarts transition active Attempts to `NEEDS_RECONCILE` — never `FAILED` and never blindly re-dispatched.
- **Recoverable `UNKNOWN` State**: When a worker lacks `supportsQuery` and execution state cannot be verified, the Attempt moves to `UNKNOWN` (blocking auto-relaunch while remaining recoverable later via external evidence).
- **Stale Connection Takeover Guard**: Closing an obsolete socket after a newer connection registers for the same `workerId` never marks the worker offline or disrupts active Attempts.
- **Heartbeat vs. Progress Separation**: Heartbeats update `lastHeartbeatAt` only; meaningful checkpoints and evidence update `lastProgressAt`.
- **Two-Phase Cancel & Version Gates**: Cancels distinguish `CANCEL_REQUESTED` from `CANCELLED` (`cancel_confirmed`). `inputVersion` increments only on substantive input.

---

## Run one Super Agent

Run `node examples/run-assistant.mjs` after building to try the
[private assistant quickstart](docs/assistant.md). Switch from books to
revision history with the same two processes, recovery and quiet delivery.

Run `node examples/run-day.mjs` to ask [what needs my reply?](docs/day.md)
See a stopped verification, an interrupted scan and a verified result held
for later, all from the reader's private conversation.

Run `node examples/run-history.mjs dist/cli/index.js` to [inspect four private requests](docs/day.md#stopped-work).
After a restart, the original reader can still distinguish two execution
failures, a rejected candidate and one delivered report.

Run `node examples/run-alerts.mjs` to [confirm one private availability alert](docs/alerts.md).
The library reports a change while the reader is busy. After restart, the
Router checks consent again and confirms delivery without a second send.

After building, run `node examples/run-super-agent.mjs`. One catalog request waits
for clarification while another finishes. Both processes restart. A fresh Worker
continues the same attempt after a delayed answer and returns an independently checked report.
See the [short host](examples/super-agent.mjs) and [SDK guide](docs/super-agent.md).

Run `node examples/run-planner.mjs` to change a list to a count while work is running.
The Worker keeps the earlier shelf exclusion and repairs one incorrect count before delivery.

Run `node examples/run-schedule.mjs dist/cli/index.js` to [group private corrections](docs/super-agent.md#group-private-corrections).
Inspect six processed input versions, two planner calls and one verified
answer, then see an unrelated request finish while an older planner settles.

Run `node examples/run-digest.mjs` to interrupt intake and resume four jobs.
One conversation gets a three-item digest, the other gets its own result.
[Look up each verified report](docs/super-agent.md#return-to-one-digest-after-an-interruption)
and reconcile a lost receipt without repeating the delivery.

Run `node examples/run-conversation.mjs` for [one private conversation](docs/super-agent.md#one-private-conversation).
Greet the reader, clarify a request, check what two tasks are waiting for
and answer each question on its original attempt.

Run `node examples/run-memory.mjs` to keep three exclusions across 37 updates.
The [bounded working view](docs/super-agent.md#recall-original-inputs)
lets a fresh Router check the exact words before returning the count.

Run `node examples/run-private.mjs` to try [separate Router and Worker modules](docs/super-agent.md#separate-the-router-and-worker).
One reader uses two private catalogs. After process replacement, one question
resumes and the other room loses access. The Router checks task ownership.

Run `node examples/run-withdraw.mjs` to [withdraw one private request](docs/super-agent.md#withdraw-one-private-request).
After a restart the reader withdraws one report and uses “Please Stop This One”
as the other report's title. The demo checks what actually stopped.

Run `node examples/run-progress.mjs` to [resume an immutable scan](docs/super-agent.md#resume-an-immutable-scan)
after two real interruptions. The 11-file catalog uses one plan and 11 work reads.
Run `node examples/run-recovery.mjs` to [resume after delayed supervisor evidence](docs/super-agent.md#when-supervisor-evidence-arrives-late).
Another request completes while the original scan waits for proof of exit.

Run `node examples/run-slots.mjs` separately to [release a slot at a question](docs/super-agent.md#release-a-slot-at-a-question)
and preserve a queued answer across restart.

Run `node examples/run-answers.mjs` to [answer during a restart](docs/super-agent.md#answer-during-a-restart).
The reader quotes one confirmed question before the Worker reconnects. After
another restart the original answer reaches the Worker without a second prompt.

Run `node examples/run-quoted.mjs` to answer while the question is still being sent.
See what happens when delivery is confirmed immediately, after a restart, or never.

Run `node examples/run-reader.mjs` to [connect a provider and read tools](docs/super-agent.md#connect-a-provider-and-read-tools).
Follow two different citation chains, resume a question after restart and see the
private host reject incomplete proof. The example uses synthetic notes and a local provider.

Run `node examples/run-stalls.mjs` to [recover a supervised reader](docs/super-agent.md#recover-an-immutable-reader).
After both processes stop, only the interrupted third read repeats. The host
independently verifies the total shortage of 10 and delivers it once.

Run `node examples/run-successor.mjs` to [revise a delivered report](docs/super-agent.md#revise-a-delivered-report).
Quote a verified list after restart and get a count using both original filters.
The example checks replay, withdrawal and the unchanged earlier artifact.

Run `node examples/run-selection.mjs` to [revise one result in a digest](docs/super-agent.md#revise-one-result-in-a-digest).
Choose West in a summary of opening times and ask when it closes. After
restart, choose East independently. The host checks each new answer.

Run `node examples/run-sources.mjs` to [subscribe to evidence from another source](docs/super-agent.md#subscribe-to-evidence-from-another-source).
A checklist selects the release to inspect. Two private requests with identical
local IDs receive independent, verified replies across a Router restart.

Run `node examples/run-wait.mjs` to [release a slot while waiting for evidence](docs/super-agent.md#release-a-slot-while-waiting-for-evidence).
Four assignments wait through a restart. The fifth gets a verified answer before
any checklist arrives. Queued observations resume as capacity returns.

Run `node examples/run-reconfirm.mjs` to [confirm a correction after selecting another Worker](docs/observation-transfer.md).
The private request survives restarts and resumes once on a newer passing build.

Run `node examples/run-early.mjs` to trace one release through dispatch, recovery, live cleanup and a parked wait.

## 60-Second Quickstart

Requires **Node.js 22+** and **pnpm**.

### 1. Install, Build & Run All Acceptance Tests

```bash
pnpm install
pnpm typecheck && pnpm build
pnpm test
```

### 2. Run the Cross-Process Panic Triage Demo

Start the **Router** in Terminal 1 (with the built-in reference `panic` plugin and stdout notifier):

```bash
pnpm cli router start --port 8787 --db ./.axon/axon.db --token dev-secret --allow-worker sim-worker-1
```

Start the **Simulated Worker** in Terminal 2 (built on `axon/worker-sdk` in [examples/sim-worker/run-sim-worker.ts](./examples/sim-worker/run-sim-worker.ts)):

```bash
pnpm cli worker sim --url http://127.0.0.1:8787 --worker-id sim-worker-1 --token dev-secret
```

Inject the **sample panic alert** ([examples/sample-panic-event.json](./examples/sample-panic-event.json)) in Terminal 3 and inspect the resulting Task, Attempts, and Artifact references:

```bash
pnpm cli event send examples/sample-panic-event.json --url http://127.0.0.1:8787 --token dev-secret
pnpm cli task list --url http://127.0.0.1:8787 --token dev-secret
pnpm cli task show <taskId> --url http://127.0.0.1:8787 --token dev-secret
```

---

## Extending AXON

AXON keeps the open-source core clean of any private company URLs, tokens, or workflows. Private integrations plug in from outside via two clean boundaries:

### Inspect Worker attention (`axon/sdk`)

Pass an already authorized JSON response from `GET /api/v1/tasks/:taskId` to
`inspectTaskAttention`. The function is synchronous and reads only the supplied
snapshot. It returns two fields and never fetches data, sends input or grants permission.

```ts
import { inspectTaskAttention } from "axon/sdk";

const { state, question } = inspectTaskAttention(detail);
```

| `state` | `question` | Meaning |
| --- | --- | --- |
| `clear` | `none` | The current execution is running without a pending Worker question. Other blockers may exist. |
| `question` | `clarification`, `decision` or `permission` | The current question matches a processed inbound request. Progress alone can leave it pending. |
| `stop_pending` | A verified kind, `none` or `unknown` | The current attempt has an unconfirmed stop. Do not prompt for a reply. |
| `inactive` | `none` | The task is terminal. This view does not distinguish the outcome. |
| `unknown` | `unknown` | Evidence is missing, stale, malformed or conflicting. Refresh the authorized detail before relying on it. |

Matching uses the active attempt, Worker, phase, accepted input version and exact
request message. After a substantive revision, the Router's records must establish
acceptance before the question. Ambiguous timing yields an unknown question.
When retries of the same request share the original Router millisecond, older
Routers can reopen an answered request under a new message ID. The SDK returns
`unknown` for that tie unless the matching scoped v2 key confirms that retries
preserve the original binding. It never uses message order to break a tie.
If a live status conflicts with an unresolved cancellation for that same attempt,
the result is `unknown`. A notification alone cannot establish a question. The
function does not verify the snapshot's origin or track changes after the read.

### Router-Side Plugin (`axon/sdk`)

Add custom event sources, workflow plugins (phases, read/write `authScope`, evidence verification), or IM notifiers, and load them with `axon router start --plugin ./my-plugin.js`:

```ts
import { definePlugin } from "axon/sdk";

export default definePlugin({
  name: "corp-integrations",
  register(ctx) {
    ctx.registerNotifier({
      name: "team-webhook",
      async notify(payload) {
        console.log(`[${payload.kind}] ${payload.taskId}: ${payload.summary}`);
      },
    });
  },
});
```

#### Run a trusted event source

`--plugin` loads and registers a module. Sources stay passive until selected by
their exact registered name. Try the [catalog example](./examples/catalog-source.mjs)
from a local installation on an empty database.

```sh
./node_modules/.bin/axon router start --db ./catalog.db --port 0 \
  --plugin ./node_modules/axon/examples/catalog-source.mjs --source books
```

The source awaits two events with different IDs and one subscription key. The
first creates a task and the reply updates its input to version 2. Stop with
Ctrl-C and run again against the same database to replay both without repeating
the work. Omit `--source books` to leave the source idle.

Implement `start(emit)` with one awaited `emit(event)` at a time. Keep the
platform cursor in the adapter. Resolution includes ignored and duplicate
events and says nothing about Worker completion. See the
[source integration guide](./docs/ARCHITECTURE.md#running-a-source) for identity,
scope, limits and shutdown.

### Worker-Side Adapter (`axon/worker-sdk`)

Wrap any local CLI agent or remote agent platform in a `WorkerAdapter` and run `WorkerClient` wherever that runtime is reachable:

```ts
import { WorkerClient, type WorkerAdapter } from "axon/worker-sdk";

const adapter: WorkerAdapter = {
  capabilities: {
    runtime: "custom-agent",
    resources: ["repo:payments"],
    supportsAppendInput: false,
    supportsQuery: true,
    supportsCancel: true,
    supportsResume: false,
    inputAckGranularity: "received",
    maxConcurrency: 2,
  },
  async startAttempt(packet, callbacks) {
    // Launch runtime within packet.authScope and report via callbacks
    return { accepted: true, executionHandle: `exec_${packet.attemptId}` };
  },
};

const client = new WorkerClient({
  workerId: "worker-laptop-1",
  routerUrl: "http://127.0.0.1:8787",
  authToken: process.env.AXON_TOKEN!,
  adapter,
});
await client.connect();
```

---

## Project Status & Roadmap (Help Wanted)

### Implemented Today (`v0.1.0`)

- [x] `axon/protocol` Zod wire schemas & inferred TypeScript types
- [x] `axon/sdk` Router plugin interfaces (`definePlugin`, `SourceAdapter`, `WorkPlugin`, `Notifier`)
- [x] `axon/worker-sdk` resilient WS/HTTP `WorkerClient` (outbox replay, inbound dedup, `/sync` catch-up, heartbeat loop)
- [x] SQLite WAL persistence (`SqliteStore`), `RouterService` state machine, and single-port HTTP/WS server
- [x] Reference `panic` plugin ([src/plugins/panic/index.ts](./src/plugins/panic/index.ts)) and cross-process simulated worker ([examples/sim-worker/simulated-worker.ts](./examples/sim-worker/simulated-worker.ts))
- [x] CLI for Router, simulated worker, event injection, and task control ([src/cli/index.ts](./src/cli/index.ts))
- [x] Verified test suite covering unit, on-disk SQLite E2E failure recovery, and cross-process execution ([protocol-and-store.test.ts](./test/protocol-and-store.test.ts), [acceptance-e2e.test.ts](./test/acceptance-e2e.test.ts), [cross-process.test.ts](./test/cross-process.test.ts))

### Roadmap & Contribution Opportunities

Contributions are very welcome on any of the next building blocks:

- [ ] **Real Worker Adapters**: Open-source `WorkerAdapter` implementations for **Codex CLI**, **Claude Code CLI**, or **OpenCode**
- [ ] **More Open-Source `WorkPlugin`s**: Pull request / code review assistant, feature-dev planner, CI failure triager
- [ ] **Source & Notification Plugins**: GitHub Issues/PR webhook `SourceAdapter`, Alertmanager/Sentry `SourceAdapter`, Slack / Discord / Feishu / DingTalk `Notifier`s
- [ ] **Artifact Storage**: Optional artifact upload/download endpoints beyond metadata references
- [ ] **Multi-Instance Storage**: Postgres `Store` implementation alongside SQLite WAL
- [ ] **Security Hardening**: Per-worker scoped tokens, rotation, and fine-grained resource authorization policies

---

## Documentation & Contributing

- Read [docs/ARCHITECTURE.md](./docs/ARCHITECTURE.md) for module boundaries, state invariants, and recovery semantics.
- Open an [Issue](https://github.com/zane0x/AXON/issues) or [Pull Request](https://github.com/zane0x/AXON/pulls) to discuss adapters, plugins, or protocol improvements.

---

## License

AXON is open-source software licensed under the [MIT](./LICENSE) License.

For optional notification aggregation and recovery updates, see [Actionable notification decisions](docs/notification-policy.md).

For private worker questions and verified results, see [Return channels](docs/return-channels.md).

For one permitted correction followed by a human review if necessary, see [Verification follow-up](docs/verification-follow-up.md).
For later, bounded authorization on an existing Task, see [Explicit capability grants](docs/capability-grants.md).
For host-authorized scoped event matching, immutable evidence tracking, persistent fenced leases, and read-only preview, see [Scoped event triage](docs/event-triage.md).

For optional general answers, bounded read-only goal tools, and confirmed scoped follow-ups, see [Scoped conversational runtime](docs/scoped-conversations.md).
