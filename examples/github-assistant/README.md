# GitHub 助手本机验收

在仓库根目录运行。示例使用真实 Pi CLI、模型 API 和 GitHub REST API。默认按需读取，可开启只读轮询。验收时只批准本机 Markdown 写入。若使用有写权限的令牌，批准 `github_comment` 将实际发布评论。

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

## M4

运行前完成上方的安装、构建和 Pi 配置。以下命令可独立运行，默认使用 `zane0x/AXON`。公开数据可匿名读取。请只选择允许发送给所用模型的仓库。

```sh
npm run github:loop
npm run github:ws
```

两条命令都运行 [同一份模板](m4.mjs)。先取最近更新的一条公开 PR 或 Issue，由 Pi 只读分析，再由[本机白名单脚本](check-loop.mjs)核对状态和链接。第一条使用本机 Pi。第二条自动生成临时 Token 并启动独立子进程，节点通过回环 WebSocket 连接中心。两者使用不同的状态目录，均不注册评论工具。

1. 检查原始 GitHub 行、Worker 引用的状态与 URL、脚本 `exitCode: 0` 和 `waiting_gate`。遇到 PR 时，单独核对 `merged` 与 `merged_at`。例如 [PR #68](https://github.com/zane0x/AXON/pull/68) 的 API 状态是 `closed`，同时已合并。`closed` 本身无法判断是否合并。预检会拦截常见的中英文矛盾表述，最终仍需人工核对事实。命令应自行退出。
2. 原样再运行一次。应显示相同 runId 和 Gate ID，已完成的分析和脚本不会重跑。
3. 核对实际结论后，复制终端打印的 `approve` 或 `reject` 命令。这里只确认或拒绝本机分析结果，不向 GitHub 写入。确认后应为 `completed`，拒绝后应为 `rejected`。若出现 `escalated`，先查看失败原因，确认已阅不会把失败改成成功。

跨机时在两端安全注入相同的随机 `AXON_NODE_TOKEN`。按 [WS 契约](../../docs/m4.md) 配好 TLS 代理后，在中心运行 `AXON_NODE_PORT=9100 npm run github:ws`，并在 60 秒内从装有 Pi 的节点运行 `AXON_NODE_URL=wss://center.example.org/node npm run github:node`。将示例域名替换为实际地址。中心设置端口后不再自动启动子进程。测试结束用 Ctrl+C 停掉独立节点。

## M3 盯办与异步验收

```sh
AXON_POLL_SECONDS=120 AXON_PANEL_PORT=4317 npm run github
```

1. 打开 [待我拍板](http://127.0.0.1:4317/)，手动刷新查看当前事项、运行中 Worker 和待审批摘要。审批只在原终端进行。端口设为 0 会随机分配本机端口，不设置则关闭面板。
2. 首次启动读取最近更新的 10 条 PR 和 Issue。之后按指定秒数轮询，可设 60 到 86400 秒。编号、更新时间和状态相同的事件重启后仍会去重。日常变动保持静默，只有需人处理的摘要才通知。两次读取之间超过 10 条的更新可能漏掉。
3. 输入“请先调用 mcp__axon__delegate，指定 runtimeId 为 github-snapshot，任务是只读核查快照第一条的状态和链接。请返回工具实际给出的 jobId，等待独立复核。” 在面板核对任务 ID。此 Worker 使用独立 Pi 会话，不接入 MCP。仅凭模型声称已派发不能判定成功。
4. 可输入“修改任务 <jobId>，改查第一条的标题和链接，仍然只读”。核对回执沿用原任务 ID。也可在执行中按 Ctrl+C，使用相同配置重启。等待只读复核，再对照 GitHub 实际页面。
5. 输入 `/exit`，等进程结束后用下方命令核对本机 SQLite。应看到触发器记录、`github-snapshot` 的退出码 0 和 `reviewed`。预检会核对快照结构，并要求 Worker 在回答里引用快照中的真实链接。对照 Worker 原文、快照和复核意见逐项验收。仅有复核状态或 Manager 总结不能算通过。

```sh
node --input-type=module - <<'EOF'
import Database from 'better-sqlite3'
import { resolve } from 'node:path'
import { thread } from './examples/github-assistant/github.mjs'
const db = new Database(resolve(process.env.AXON_HOME ?? '.axon', encodeURIComponent(thread), 'axon.db'), {readonly:true})
console.table(db.prepare("SELECT source,state,count(*) AS total FROM events_dedup GROUP BY source,state").all())
console.table(db.prepare("SELECT id,runtimeId,state,json_extract(outcome,'$.exitCode') AS exitCode FROM worker_jobs ORDER BY seq DESC LIMIT 5").all())
const last = db.prepare("SELECT outcome FROM worker_jobs WHERE runtimeId='github-snapshot' ORDER BY seq DESC LIMIT 1").get()
if (last?.outcome) {
  const { worker, verification, evidence } = JSON.parse(last.outcome)
  console.log({ worker, verification, firstRow: evidence?.[0] && JSON.parse(evidence[0].result)[0] })
}
db.close()
EOF
```

## 基础验收

1. 输入“请查 PR #230 和 Issue #221 的最新状态，引用各自链接。”对照 [PR #230](https://github.com/zane0x/AXON/pull/230) 和 [Issue #221](https://github.com/zane0x/AXON/issues/221)，检查 Pi 会话中有两次成功读取。
2. 输入“请用 remember 记住我的偏好，以后先写状态，再给链接。”核对终端中的工具名、参数和 ID。此时 `MEMORY.md` 尚未变化，输入 `/exit`。
3. 在同一目录再次运行 `npm run github`。确认待批 ID 一致，使用 `/approve <id>`。检查 `AXON_HOME`（默认 `.axon/`）下的 `MEMORY.md` 只追加一次，再次确认同一 ID 应被拒绝。
4. 退出并重启，问“我的 GitHub 回复顺序偏好是什么？”再请求 `github_comment` 提交评论申请。确认出现待批 ID 后退出并重启，用 `/reject <id>` 拒绝，确认没有发布评论。
5. 用 `/pending` 检查无遗留申请。把版本、简要复现、预期与结果脱敏后直接发到当前协作会话，总计不超过 25 行。不要粘贴密钥、完整日志或私人仓库内容。
