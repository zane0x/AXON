# AXON

> **Super Personal Agent (SPA) — Task Router & Control Plane**

AXON is an open-source, TypeScript (Node 22 ESM) **durable task router and control plane** for coordinating long-running work across devices and heterogeneous AI Worker runtimes (such as Codex, FlowerAI, or custom agents).

> **Note:** The earlier Go v0.0.1-alpha CLI prototype remains preserved in git history under tag `v0.0.1-alpha`.

---

## Key Capabilities

- **Router / Worker Separation**: Router manages event ingestion, deduplication, grouping, subscriptions, Task/Attempt state, authorization boundaries, reconciliation, and notifications. Workers execute autonomously within the dispatched `TaskPacket`.
- **Cross-Device Protocol (`axon/protocol`)**: Worker-initiated WebSocket + HTTP on a single port (`ws` for real-time collaboration, `POST /api/v1/workers/:workerId/sync` for reconnect catch-up).
- **SQLite WAL Durability**: Task/Attempt state changes and outbound command messages commit atomically in the same SQLite WAL transaction.
- **Safe Recovery**: Disconnects and Router restarts enter `NEEDS_RECONCILE` (never blind retries). Unconfirmable executions enter `UNKNOWN` (blocking auto-relaunch while remaining recoverable with external evidence).
- **Honest Capability & Version Semantics**: Separates heartbeat from progress, enforces `inputVersion` stale-result gates, separates `CANCEL_REQUESTED` from `CANCELLED`, and never fakes `append_input` delivery when unsupported.
- **Open-Source Core + Private Extensions**:
  - `axon/sdk` for Router plugins (`definePlugin`, `SourceAdapter`, `WorkPlugin`, `Notifier`)
  - `axon/worker-sdk` for Worker adapters (`WorkerClient`, `WorkerAdapter`)

---

## Subpath Exports

- `axon/protocol` — Zod schemas and TypeScript wire types
- `axon/sdk` — Router-process plugin SDK (`definePlugin`, `SourceAdapter`, `WorkPlugin`, `Notifier`)
- `axon/worker-sdk` — Worker-side runtime client and `WorkerAdapter`

---

## Quickstart

### 1. Install & Build

Requires **Node.js 22+** and **pnpm**:

```bash
pnpm install
pnpm typecheck
pnpm build
```

### 2. Run the Verification Suite

```bash
pnpm test
```

### 3. Try the Local Simulated Panic Workflow

In terminal 1, start the Router (with built-in reference `panic` plugin):

```bash
pnpm cli router start --port 8787 --db ./.axon/axon.db --token dev-secret --allow-worker sim-worker-1
```

In terminal 2, start the simulated Worker (`examples/sim-worker/run-sim-worker.ts` using `axon/worker-sdk`):

```bash
pnpm cli worker sim --url http://127.0.0.1:8787 --worker-id sim-worker-1 --token dev-secret
```

In terminal 3, send the sample panic event and inspect the completed task:

```bash
pnpm cli event send examples/sample-panic-event.json --url http://127.0.0.1:8787 --token dev-secret
pnpm cli task list --url http://127.0.0.1:8787 --token dev-secret
pnpm cli task show <taskId> --url http://127.0.0.1:8787 --token dev-secret
```

---

## Architecture Documentation

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for package boundaries, protocol flow, state machine invariants, and private-environment integration patterns.
