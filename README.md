# AXON v0.3

Multi-Runtime 24h Super Work Harness · MIT · [中文](README.zh-CN.md)

AXON gives a running CLI a durable inbox, memory outside the model window and a human checkpoint for writes. Codex CLI or Pi owns the conversation, tool calls and reasoning. The harness does not require model output to follow a schema.

## Run

Use Node.js 22.18+ (22.x) or 24.2+ and pnpm 10 or 11. Install and authenticate a runtime separately. The GitHub example also needs `gh` with access to the selected repository.

```sh
pnpm install --frozen-lockfile
pnpm build
node dist/cli.js
# Or run the GitHub assistant with a configured Pi installation
AXON_RUNTIME=pi AXON_MODEL=provider/model pnpm github
```

Set `AXON_RUNTIME` to `codex` (default) or `pi`. `AXON_MODEL` is optional. Use a Codex CLI that supports `exec --ignore-user-config --sandbox read-only` or Pi with native HTTP MCP and `--no-builtin-tools` (tested with Pi 1.12.0). Pi uses the provider configuration and credentials in its agent directory. Other extensions, project settings and built-in tools are disabled. Codex uses its own login and ignores user configuration.

Type a question, `/pending` to inspect approvals or `/exit` to drain and stop. Inspect **both the target and the exact arguments** displayed by the terminal before typing `/approve <id>`. Use `/reject <id>` to cancel. Never pipe untrusted text into the human channel.

[GitHub assistant and real-run procedure](examples/github-assistant/README.md) · [Plugin contracts](src/types.ts) · [Engineering constitution](AGENTS.md)

## Boundaries and recovery

- One process owns each thread directory under `AXON_HOME` (default `.axon/`). Keep it private. SQLite, Markdown and the runtime's own session files can contain sensitive plaintext. Back up the directory with the CLI stopped. Run the CLI under a supervisor with an open input stream for continuous use.
- SQLite retains user text, delivery records, sessions, subscriptions and gate decisions. Identical event keys deduplicate per source and thread. Delivery is at least once across a crash. Failed turns are retried on restart. A pending write still needs a human decision. An interrupted external write is marked uncertain and requires manual reconciliation.
- L0 is silent. L1 groups events per thread for two seconds. L2 is immediate and capped at 450 Unicode code points. User input preempts background work. A manager can delegate one level. A worker result needs a successful read and no pending action before a separate read-only verification turn.
- Native runtime restrictions and a short-lived loopback MCP endpoint limit access. Only the host can approve a write. The verifier gets read tools only. Install trusted plugins since their implementations run in the host process.
- A brief and preferences live in `brief.md` and `MEMORY.md` per thread. The verbatim log is searchable with the `verbatim` tool. Database triggers protect original user entries from normal updates or deletion. The local database owner can change the schema.

Run `pnpm typecheck` and `pnpm test`. The tests include the M1 line budget. The [archive](archive/v0.2/) is historical source. Check out `v0.2-legacy-archive` to build the old version with its original dependencies.
