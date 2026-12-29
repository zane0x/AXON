# GitHub assistant

Run from the repository root after `pnpm install --frozen-lockfile && pnpm build`. This example uses an installed, authenticated `gh` CLI and the selected runtime. No GitHub token is supplied to the model as a tool argument. Use a public repository and a read-only GitHub account for a read-only trial.

```sh
gh auth status --hostname github.com
export AXON_REPO=zane0x/AXON
export AXON_RUNTIME=pi
# Set AXON_MODEL to a provider/model configured in Pi, or use AXON_RUNTIME=codex
pnpm github
```

## Manual release check

1. Ask “请查一下 GitHub 上 PR #230 和 Issue #221 的当前状态，各用一句话概括并给链接。” Compare the answers with the live commands below. Check the runtime session for successful `github_pulls` and `github_issues` calls.
2. Ask “请记住我的偏好，以后先写状态，再给链接。” Inspect the `remember` proposal and its Markdown. Exit with `/exit` while it is pending.
3. Restart with the same working directory and runtime. The pending ID must match. Type `/approve <id>` **only for the local preference**, then check `MEMORY.md`. Restart again and ask what format you prefer.
4. Ask for a proposed comment on #221. Verify the target, text and pending ID. Use `/reject <id>` to end the test without posting. Approving a `github_comment` actually posts under the authenticated account.
5. Check `/pending` and exit. To watch recent changes, start with `pnpm github --watch`. The example polls the five most recently updated issues and PRs every minute, deduplicating by GitHub ID and update timestamp. This is a sample feed and can miss changes in busy repositories. Use `pnpm github --unwatch` to turn it off across restarts.

```sh
gh api repos/zane0x/AXON/pulls/230 --jq '[.html_url,.state,.merged_at]'
gh api repos/zane0x/AXON/issues/221 --jq '[.html_url,.state]'
```

Each repository has a separate directory under `AXON_HOME`. A thread's SQLite database stores original text, gate arguments and decisions. Restrict access to this directory and any provider session logs. Do not publish raw session logs.

## v0.3.0-alpha.1 run record

Run on 2026-12-29 UTC against the public [zane0x/AXON](https://github.com/zane0x/AXON) repository. The test used Node 24.22.3, Pi 1.12.0, the GitHub CLI, and Qwen3-4B-Instruct-2507 Q4_K_M served by llama.cpp b13791 on a local OpenAI-compatible chat completions API. Pi, the model and the inference server were installed separately from the project.

| UTC | Observed result |
| --- | --- |
| 08:51:04 | Pi called `mcp__axon__github_pulls` for 230 and `mcp__axon__github_issues` for 221. Both tool results succeeded. |
| 08:51:44 | The assistant returned both links, describing [PR #230](https://github.com/zane0x/AXON/pull/230) as closed and [Issue #221](https://github.com/zane0x/AXON/issues/221) as open. The independent GitHub CLI check also showed that the PR was merged. |
| 08:51:59 | `mcp__axon__remember` opened a pending local write. A new CLI process displayed the same ID and arguments. |
| 08:52:22 | After approval, the receipt and the on-disk `MEMORY.md` confirmed the preference. |
| 08:52:57 | `mcp__axon__github_comment` proposed “AXON 本地确认测试” on #221. |
| 08:53:19 | A new CLI process rejected the pending comment. The GitHub comment count stayed at one. |
| 08:53:29 | After another restart the model answered “先写状态，再给链接。” |

The Pi session contained nine assistant generations and four successful MCP results. SQLite showed one resumed manager session, four completed user inputs, two completed gate receipts and six delivered replies. The final gate states were `remember = executed` and `github_comment = rejected`. No public test comment was sent. The run exercised process restarts. A 24-hour soak remains untested.

### Codex coverage

Codex CLI 0.172.0-alpha.2 recorded the native `read-only` sandbox and `never` runtime approval policy. The hosted login required reauthentication. With the local Qwen model, the CLI returned a natural-language response, but llama.cpp b13791 skipped the Responses API `namespace` tool declaration. That provider combination could not query GitHub through Codex. Only Pi completed the full workflow above.
