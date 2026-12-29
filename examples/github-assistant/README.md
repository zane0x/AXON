# GitHub 助手本机验收

在仓库根目录运行。示例使用真实 Pi CLI、模型 API 和 GitHub REST API。GitHub 工具按需读取，不轮询。验收时只批准本机 Markdown 写入。若使用有写权限的令牌，批准 `github_comment` 将实际发布评论。

## 准备

安装 Node.js 22.18+（22.x）或 24.2+、pnpm 和 Pi CLI。Pi 需支持 `builtin:mcp`、`--no-builtin-tools`、`--session-id` 与 `--session`。已验证的版本为 1.12.0。

```sh
pnpm install --frozen-lockfile
npm run build
```

在本机通过密钥管理器向当前终端注入 `LLM_API_KEY` 和 `GITHUB_TOKEN`。GitHub 只需目标仓库的只读权限。不要把密钥写入仓库、反馈消息或云端。使用 Bash 时也可以交互输入。

```bash
read -rsp 'LLM_API_KEY > ' LLM_API_KEY && echo
read -rsp 'GITHUB_TOKEN > ' GITHUB_TOKEN && echo
export LLM_API_KEY GITHUB_TOKEN
export AXON_REPO=zane0x/AXON
npm run github
```

示例默认把 `LLM_API_KEY` 映射到 Pi 的 `OPENAI_API_KEY`，选择 `openai/gpt-4.1-mini`。其他模型请显式设置 `AXON_MODEL`，在 Pi 的本机模型配置中引用 `$LLM_API_KEY` 或使用自己的封装。使用已登录的 Pi 也可以不设置 `LLM_API_KEY`。GitHub 令牌不会传给 Pi。

自定义 Pi 封装可以在启动前设置下列变量。封装程序应将 AXON 追加的 Pi 选项原样转发，并保留 JSONL 输出。

```sh
export AXON_PI_BINARY=/absolute/path/to/pi-wrapper
export AXON_PI_ARGS='["--profile","work"]'
export AXON_PI_ENV='{"PI_OFFLINE":"1"}'
export AXON_MODEL=provider/model
```

## 验收步骤

1. 输入“请查 PR #230 和 Issue #221 的最新状态，引用各自链接。”对照 [PR #230](https://github.com/zane0x/AXON/pull/230) 和 [Issue #221](https://github.com/zane0x/AXON/issues/221)，检查 Pi 会话中有两次成功读取。
2. 输入“请用 remember 记住我的偏好，以后先写状态，再给链接。”核对终端中的工具名、参数和 ID。此时 `MEMORY.md` 尚未变化，输入 `/exit`。
3. 在同一目录再次运行 `npm run github`。确认待批 ID 一致，使用 `/approve <id>`。检查 `AXON_HOME`（默认 `.axon/`）下的 `MEMORY.md` 只追加一次，再次确认同一 ID 应被拒绝。
4. 退出并重启，问“我的 GitHub 回复顺序偏好是什么？”再请求 `github_comment` 提交评论申请。确认出现待批 ID 后退出并重启，用 `/reject <id>` 拒绝，确认没有发布评论。
5. 用 `/pending` 检查无遗留申请。把版本、简要复现、预期与结果脱敏后直接发到当前协作会话，总计不超过 25 行。不要粘贴密钥、完整日志或私人仓库内容。
