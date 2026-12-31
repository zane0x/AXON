# AXON v0.3

Multi-Runtime 24h Super Work Harness · MIT · [中文](README.zh-CN.md)

Pi, Codex CLI, Claude Code and Antigravity CLI handle inference, natural-language replies, tool selection and conversation history. AXON adds subscription routing, Markdown memory, direct assignment to registered workers, independent review and human approval for MCP writes. A worker may run remotely without MCP.

## Run locally

Use Node.js 22.18+ on 22.x or 24.2+ and pnpm 10 or 11. The default command uses Pi with HTTP MCP, explicit tool selection and session IDs (tested with Pi 1.12.0). For Codex and Antigravity, use the configuration below after building.

```sh
pnpm install --frozen-lockfile
npm run build
node dist/cli.js
```

[Try the GitHub assistant](examples/github-assistant/README.md) with a local Pi model and a read-only GitHub token. Set `AXON_POLL_SECONDS=120 AXON_PANEL_PORT=4317` to monitor changes and inspect work at http://127.0.0.1:4317/. Reject comment proposals during testing. Approving one with a write-capable token posts it to GitHub. Type `/pending` to inspect approvals, `/approve <id>` or `/reject <id>` to decide, and `/exit` to drain and stop. Only feed trusted human input to the CLI.

For [M4 loops and reverse WebSocket workers](docs/m4.md), try `npm run github:loop` or `npm run github:ws` after building. Both commands analyze a public GitHub update with Pi, run a fixed local check, then exit at a persistent human checkpoint. The second starts the read-only node in a separate process. Follow the printed command to accept or reject the local result. Neither command can post a comment.

## Run coding agents from the CLI

Install Codex CLI and [Antigravity CLI](https://antigravity.google/docs/ide/extensions/acp/) locally. Sign in with `codex login` and an interactive `agy` session (or `agy acp --login` for a personal Google account). The [example](docs/coding-agents.json) uses Codex for the manager and independent verifier. Pi is optional.

```sh
npm run build
node dist/cli.js --config docs/coding-agents.json
```

1. Enter “Delegate to codex and agy separately. Each should use its native tools to write its runtime name to result.md, read it back and report the contents.”
2. After both reviews, enter `/exit`, run the same command again and ask “Resume the existing agy job. Read result.md, append a second line with the word revised and verify the original line is intact.”
3. Inspect `.axon-work/<runtime>/<jobId>/result.md`. Each job keeps its own directory and session. The host snapshots `reviewFile` for strict review. A missing, empty, linked or oversized file (over 64 KiB) leaves the job unverified. A review may be negative.

Use a trusted JSON file. Set `manager.runtime` and optional `verifier.runtime` to `pi`, `codex` or `claude`. The verifier defaults to the manager runtime in an independent read-only turn. List one or more `workers`. The first is the default. Select others by unique `id` (defaults to the runtime name, fixed for Pi). Wrappers can set `binary` and prefix `args`. Each built-in runtime accepts `model`. Keep credentials in local CLI profiles. Writable workers need `mode: "workspace-write"` and a dedicated `workspaceRoot` outside `AXON_HOME`. Paths resolve from the launch directory. Keep the configuration and directories stable for follow-ups.

`AgyRuntime` is a writable worker only. It starts `agy acp --stdio` (ACP v1, CLI 1.6.7), attaches the current HTTP MCP server and uses advertised resume or load support. A failed resume stops the job. Native shell, edits, skills, hooks and configured tools follow your local AGY policy. A working directory alone provides no OS sandbox. Review each native request before typing `/allow-once <id>` or `/deny <id>`. Closing stdin denies outstanding requests. AXON MCP writes still use `/approve` and `/reject` separately.

SDK hosts can call `cli(thread, tools, undefined, { config, workers: [{ adapter }] })` with a parsed `RuntimeConfig` and additional custom adapters, or register them directly with `harness.dispatcher.register(adapter, options)`. For `new AgyRuntime({ binary, args, env, timeoutMs, onPermission })`, register a `workspaceRoot`. The trusted async callback receives the command details in `toolCall`, `cwd`, `options` and an abort `signal`. Return the selected `allow_once` option ID after human approval. Omitting the callback denies requests.

### Change model and effort on the same job

Codex and AGY accept `effort` and `profiles` in the CLI configuration and SDK. For example, merge these fields into a worker and substitute model IDs available to your account.

```json
{
  "model": "standard-model",
  "effort": "medium",
  "profiles": {
    "low": { "model": "fast-model" },
    "high": { "model": "reasoning-model", "effort": "xhigh" }
  }
}
```

The manager can request `low`, `medium`, `high` or `xhigh` with `delegate`. A new task without a request uses the runtime default. Reusing a job ID retains its last requested level, workspace and resumable session. In this example, moving from `low` to `high` selects `reasoning-model` at `xhigh`. Omitted profile fields use the runtime model and the requested effort. AGY selects the model first and matches the thinking level against that model's ACP choices. An unsupported selection fails before prompting.

AGY's required `mode: "workspace-write"` identifies a writable worker. Its separate `sandbox` setting controls native approvals.

| AGY sandbox | Behavior |
| --- | --- |
| `ask` (default) | Keep local AGY rules and require explicit approval for requests sent to AXON. |
| `workspace-write` | Require AGY's terminal sandbox and Auto mode on every session. Remaining requests need approval or are denied. |
| `danger-full-access` | Skip native permission prompts. Use only in an externally isolated container. |

Set `sandbox` in trusted host configuration. The manager cannot change it. A policy change requires a new job. AXON MCP write gates still apply in every mode.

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

Install and authenticate [Codex CLI](https://developers.openai.com/codex/noninteractive/) locally. In a host with a store, tools and a notification handler, use Codex as the manager or register it as a worker.

```js
import { CodexRuntime, Harness } from "axon";

const harness = new Harness(store, new CodexRuntime(), tools, notify);
harness.dispatcher.register(new CodexRuntime({ id: "reviewer" }));
```

`CodexRuntime` accepts `id`, `binary` (default `codex`), `model`, trusted wrapper prefix `args`, `env`, `effort`, `serviceTier`, `managerTimeoutMs` (default 120000) and `timeoutMs` (default 600000 for workers and verifiers). Codex CLI 0.180.0 accepts `--service-tier` and `--no-subagents` only for new prompts. AXON mounts MCP for one invocation. Keep the same `CODEX_HOME` and pass the returned `sessionId` to resume.

Managers, verifiers and read-only workers always run with the local shell disabled. A write-enabled worker needs an explicit `cwd`. Set `sandbox: "workspace-write"` to enable edits with optional `writableRoots` and `networkAccess`. Use `danger-full-access` only inside an externally isolated environment. Register writable workers with a dedicated `workspaceRoot` outside the AXON state directory.

## Use Claude Code from the SDK

Install and authenticate [Claude Code](https://code.claude.com/docs/en/cli-reference) locally. The adapter requires `--restricted` (v2.1.248+) and was tested with 2.1.358. Use an isolated checkout outside the state directory for the writable worker.

```js
import { ClaudeRuntime, Harness } from "axon";

const router = new ClaudeRuntime();
const worker = new ClaudeRuntime({ id: "coder", cwd: checkout, mode: "workspace-write" });
const harness = new Harness(store, router, tools, notify, worker);
```

`ClaudeOptions` accepts `binary` and `id` (both default to `claude`), `model`, trusted wrapper prefix `args`, `env`, `cwd` and `mode`. A configured `cwd` takes precedence over the turn directory. Keep the same directory and Claude profile across restarts and pass the returned `sessionId` to resume.

The default mode is `read-only`. Managers, verifiers and read-only workers get Read, Glob, Grep and the current role's AXON MCP tools. Only a `workspace-write` worker with `readOnly: false` gets Edit, Write and sandboxed Bash. Install the [native sandbox dependencies](https://code.claude.com/docs/en/sandbox-setup) first. AXON disables unsandboxed retries. A pending proposal stops the CLI and leaves the decision to the human channel.

## Worker visibility and tool roles

Use `roles: ["worker"]` on a tool to restrict both MCP discovery and execution. Omitting `roles` preserves the existing access rules. Codex managers and verifiers disable the local shell even on resume. Only the manager can call `remember` and `update_brief`. For independent tasks omit `jobId`. A user-rooted delivery can prompt another dispatch within the [shared limit](docs/m3.md#worker-lifecycle) of three assignments by default. See [worker progress and watchdogs](docs/m3.md#live-progress-and-watchdogs) for on-demand status, limits and optional stage notices.

## State and decisions

- One process owns each thread directory. Keep standard input open for continuing operation. SQLite, Markdown and runtime sessions may contain sensitive plaintext. Back up the directory with the CLI stopped.
- Events deduplicate by source and thread. User input preempts background inference. L0 stays silent, L1 batches for two seconds, and L2 is capped at 450 Unicode code points. Unacknowledged replies may be delivered again after a crash.
- Approved preferences append to `MEMORY.md`. Approved goal summaries replace `brief.md`. The `verbatim` tool searches original user messages protected by database triggers.
- A write stores its arguments and immediately returns `{ status: "pending_gate", gateId, summary }`. Check the full target and arguments before approving. A decision is bound to the originating user and thread. Approval executes a validated action once. A receipt wakes the stored session. Interrupted writes are marked uncertain for manual reconciliation.
- The [M3 guide](docs/m3.md) describes subscriptions, worker registration, corrections and crash recovery. By default the verifier reviews captured evidence after the configured command passes. A review may reject the work. Plugins run in the trusted host process.

[Plugin contracts](src/types.ts) · [Engineering rules](AGENTS.md) · [v0.2 archive](https://github.com/zane0x/AXON/tree/backup/v0.2-archive)

Run `npm test` and `node scripts/check-budget.mjs` before every push to main. The legacy Git tag and branch are `v0.2-legacy-archive` and `backup/v0.2-archive`.
