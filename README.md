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
| `axon/sdk` | [src/sdk/index.ts](./src/sdk/index.ts) | Router-process extension contracts only: `definePlugin`, `SourceAdapter`, `WorkPlugin`, `Notifier`. `WorkerAdapter` intentionally does **not** live here. |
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
For later, bounded authorization on an existing Task, see [Explicit capability grants](docs/capability-grants.md).
For host-authorized scoped event matching, immutable evidence tracking, persistent fenced leases, and read-only preview, see [Scoped event triage](docs/event-triage.md).

For a provider-neutral read-only conversational agent with direct replies, allowlisted read-only tools, and opaque-digest follow-up context, see [Read-only conversational agent](docs/conversational-agent.md).
