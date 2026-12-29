# AXON v0.3

Multi-Runtime 24h Super Work Harness · MIT · [中文](README.zh-CN.md)

Pi or Codex CLI owns inference, natural-language replies, tool selection and conversation history. AXON adds subscription routing, Markdown memory, direct assignment to registered workers, independent review and a human checkpoint for writes. A worker may run remotely without MCP.

## Run locally

Use Node.js 22.18+ on 22.x or 24.2+, pnpm 10 or 11 and a Pi CLI with native HTTP MCP, explicit tool selection and session IDs. Tested with Pi 1.12.0.

```sh
pnpm install --frozen-lockfile
npm run build
node dist/cli.js
```

[Try the GitHub assistant](examples/github-assistant/README.md) with a local Pi model and a read-only GitHub token. Set `AXON_POLL_SECONDS=120 AXON_PANEL_PORT=4317` to monitor changes and inspect work at http://127.0.0.1:4317/. Reject comment proposals during testing. Approving one with a write-capable token posts it to GitHub. Type `/pending` to inspect approvals, `/approve <id>` or `/reject <id>` to decide, and `/exit` to drain and stop. Only feed trusted human input to the CLI.

For [M4 loops and reverse WebSocket workers](docs/m4.md), try `npm run github:loop` or `npm run github:ws` after building. Both commands analyze a public GitHub update with Pi, run a fixed local check, then exit at a persistent human checkpoint. The second starts the read-only node in a separate process. Follow the printed command to accept or reject the local result. Neither command can post a comment.

## Configure Pi

Use `new PiRuntime({ binary, args, env, model })` or the following CLI environment variables.

| Variable | Purpose |
| --- | --- |
| `AXON_PI_BINARY` | Executable name or absolute wrapper path, defaults to `pi` |
| `AXON_PI_ARGS` | JSON string array of wrapper arguments, passed without a shell |
| `AXON_PI_ENV` | JSON string map of child environment overrides |
| `AXON_MODEL` | Pi provider/model ID |
| `AXON_HOME` | Local state root, defaults to `.axon/` |

Use a trusted wrapper that forwards Pi flags, stdin and JSONL stdout. AXON reserves the tool selection, extension and isolation flags. It gives Pi a private agent directory for each turn with access to the local model configuration and Pi login. The GitHub token stays in the host. Only AXON tools enumerated for the active role are allowed, with built-in tools and unrelated extensions disabled. Verifiers receive only read tools. A turn without an endpoint runs with both MCP and tools disabled.

## Use Codex CLI from the SDK

Install and authenticate [Codex CLI](https://developers.openai.com/codex/noninteractive/) locally. The built-in CLI still uses Pi. In a host with a store, tools and a notification handler, use Codex as the manager or register it as a worker.

```js
import { CodexRuntime, Harness } from "axon";

const harness = new Harness(store, new CodexRuntime(), tools, notify);
harness.dispatcher.register(new CodexRuntime({ id: "reviewer" }));
```

`CodexRuntime` accepts `id`, `binary` (default `codex`), `model`, trusted wrapper prefix `args`, `env` and `sandbox`. Managers and verifiers are always read-only. To enable edits, use `new CodexRuntime({ sandbox: "workspace-write" })` with `runTurn({ role: "worker", readOnly: false, cwd, prompt })`. Choose an isolated checkout for `cwd`. The built-in dispatcher passes the store directory, so keep that worker read-only when the store contains trusted state.

Tested with Codex CLI 0.172.0-alpha.2. AXON reserves sandbox and config flags, uses `--ignore-user-config --ignore-rules`, and supplies the AXON MCP server only for the current invocation. Keep the same `CODEX_HOME` across restarts for login, session history and worker ID mappings. Pass the returned `sessionId` to resume.

## State and decisions

- One process owns each thread directory. Keep standard input open for continuing operation. SQLite, Markdown and runtime sessions may contain sensitive plaintext. Back up the directory with the CLI stopped.
- Events deduplicate by source and thread. User input preempts background inference. L0 stays silent, L1 batches for two seconds, and L2 is capped at 450 Unicode code points. Unacknowledged replies may be delivered again after a crash.
- Approved preferences append to `MEMORY.md`. Approved goal summaries replace `brief.md`. The `verbatim` tool searches original user messages protected by database triggers.
- A write stores its arguments and immediately returns `{ status: "pending_gate", gateId, summary }`. Check the full target and arguments before approving. A decision is bound to the originating user and thread. Approval executes a validated action once. A receipt wakes the stored session. Interrupted writes are marked uncertain for manual reconciliation.
- The [M3 guide](docs/m3.md) describes subscriptions, worker registration, corrections and crash recovery. The verifier reviews captured evidence after the configured command passes. A review may reject the work. Plugins run in the trusted host process.

[Plugin contracts](src/types.ts) · [Engineering rules](AGENTS.md) · [v0.2 archive](https://github.com/zane0x/AXON/tree/backup/v0.2-archive)

Run `npm test` and `node scripts/check-budget.mjs` before every push to main. The legacy Git tag and branch are `v0.2-legacy-archive` and `backup/v0.2-archive`.
