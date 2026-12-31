# AXON v0.3

Multi-Runtime 24h Super Work Harness · MIT · [English](README.md)

Pi、Codex CLI、Claude Code 和 Antigravity CLI 负责推理、多轮对话和工具调用。AXON 按订阅主动盯办，保存窗口外记忆，支持单层异步委派、独立复核和 MCP 写入审批。外部 Worker 可以不接入 MCP。

## 本机启动

安装 Node.js 22.18+（22.x）或 24.2+，搭配 pnpm 10 或 11。默认启动命令需要支持 HTTP MCP、原生工具白名单和会话恢复的 Pi CLI（实测 Pi 1.12.0）。使用 Codex 和 Antigravity 时，构建后按下一节的配置启动即可。

```sh
pnpm install --frozen-lockfile
npm run build
node dist/cli.js
```

[GitHub 助手本机验收](examples/github-assistant/README.md) 可通过 `AXON_POLL_SECONDS=120 AXON_PANEL_PORT=4317` 启动只读轮询和本机面板。验收时请拒绝评论申请，使用有写权限的令牌批准后会实际发布评论。输入 `/pending` 查看待批操作，核对目标与完整参数，再用 `/approve <id>` 或 `/reject <id>` 决定。`/exit` 等当前工作完成后退出。只向 CLI 输入可信的人类指令。

[M4 接入契约](docs/m4.md) 覆盖受控 IM、写前授权、隔离工作区取件、白名单脚本和独立只读节点。构建后用 `npm run github:loop` 运行声明式阶段链，用 `npm run github:ws` 在独立进程中执行反向 WS 环回。两条命令均仅读取公开 GitHub 数据，终端会打印人工验收命令。

## 用配置组合编程助手

在本机安装 Codex CLI 和 [Antigravity CLI](https://antigravity.google/docs/ide/extensions/acp/)。运行 `codex login` 和交互式 `agy` 完成登录，个人 Google 账号也可使用 `agy acp --login`。[示例配置](docs/coding-agents.json) 用 Codex 担任大管家和独立验收员，无需安装 Pi。

```sh
npm run build
node dist/cli.js --config docs/coding-agents.json
```

1. 输入「分别派给 codex 和 agy。各自在自己的工作目录用原生工具把自己的运行时名称写入 result.md，读回并汇报内容。」
2. 等两份复核结果返回后输入 `/exit`。用同一命令重新启动，输入「续接刚才的 agy 任务，先读 result.md，第二行追加 revised，确认首行保留。」
3. 查看 `.axon-work/<runtime>/<jobId>/result.md`。每个任务保留独立目录和会话。默认严格复核会读取指定的 `reviewFile` 作为证据。缺失、空白、链接或超过 64 KiB 的文件会使任务停在未验证状态。复核意见也可能是否定的。

只加载可信的 JSON 文件。`manager.runtime` 和可选的 `verifier.runtime` 支持 `pi`、`codex`、`claude`。省略验收员时，大管家使用的运行时会另开只读轮复核。`workers` 至少列一个，首项为默认执行者，其他可按唯一 `id` 派发。默认 ID 为运行时名称，Pi 固定为 `pi`。可用 `binary` 和前置 `args` 指定封装程序。各内置运行时均支持 `model`。凭据留在本机 CLI 登录配置中。可写 Worker 须显式配置 `mode: "workspace-write"` 和独立于 `AXON_HOME` 的 `workspaceRoot`。相对路径从启动目录解析，续跑请沿用同一配置和目录。

`AgyRuntime` 仅支持可写 Worker。每轮启动 `agy acp --stdio`（ACP v1，CLI 1.6.7），挂载本轮 HTTP MCP，并按声明的能力选择 resume 或 load。续接失败会停止并报错。原生 Shell、编辑、Skills、钩子和已有工具沿用本机 AGY 策略，工作目录本身不提供系统级沙盒。核对原生请求后用 `/allow-once <id>` 单次允许或 `/deny <id>` 拒绝。关闭输入会拒绝待决请求。AXON MCP 写操作仍单独使用 `/approve` 和 `/reject`。

SDK 宿主可把解析好的 `RuntimeConfig` 和自定义适配器一起传给 `cli(thread, tools, undefined, { config, workers: [{ adapter }] })`，也可继续用 `harness.dispatcher.register(adapter, options)`。注册 `new AgyRuntime({ binary, args, env, timeoutMs, onPermission })` 时需指定 `workspaceRoot`。可信异步回调会收到 `toolCall`、`cwd`、`options` 和取消信号 `signal`，经人确认后才返回所选 `allow_once` 的选项 ID。默认拒绝未经确认的请求。

### 同一任务切换模型与强度

Codex 和 AGY 的 CLI 配置与 SDK 均支持 `effort` 和 `profiles`。可将以下字段合并到 Worker 配置中，模型 ID 请替换为账号可用的值。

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

大管家调用 `delegate` 时可以选择 `low`、`medium`、`high` 或 `xhigh`。首次派发不指定时使用运行时默认值。同一任务续跑时沿用上次请求的档位、工作目录和可恢复的会话。上例中从 `low` 升到 `high` 会切换至 `reasoning-model` 的 `xhigh` 强度。映射中省略模型或强度时，分别沿用运行时模型或请求的档位。AGY 先选模型，再根据该模型的 ACP 选项匹配思考档位。不支持的选项会在提交提示词前报错。

AGY 的 `mode: "workspace-write"` 表示该 Worker 可写。单独的 `sandbox` 字段决定原生工具审批方式。

| AGY sandbox | 行为 |
| --- | --- |
| `ask`（默认） | 沿用 AGY 本机规则，转交 AXON 的请求需要明确批准。 |
| `workspace-write` | 每次建会话或续跑都要求 AGY 终端沙盒和 Auto 模式。仍需审批的操作未获批准即拒绝。 |
| `danger-full-access` | 跳过原生权限提示，仅限已做外层隔离的容器。 |

`sandbox` 仅由可信宿主配置，大管家无法修改。切换权限策略需新建任务。三种模式均保留 AXON MCP 写入审批。

## 配置 Pi

可直接构造 `new PiRuntime({ binary, args, env, model })`，CLI 也支持下列变量。

| 变量 | 用途 |
| --- | --- |
| `AXON_PI_BINARY` | Pi 命令名或本机封装程序的绝对路径，默认 `pi` |
| `AXON_PI_ARGS` | JSON 字符串数组，作为封装程序的前置参数，不经过 shell |
| `AXON_PI_ENV` | JSON 字符串键值对，用来覆盖 Pi 子进程环境 |
| `AXON_MODEL` | Pi 的 provider/model 标识 |
| `AXON_HOME` | 状态目录，默认 `.axon/` |

封装程序须保留 Pi 的启动参数、标准输入和 JSONL 标准输出。工具、扩展与隔离选项由 AXON 管理。每轮使用独立的 Pi 配置目录，读取本机模型和认证配置。GitHub 令牌留在宿主侧。Pi 禁用内置工具和无关扩展，只逐项开放当前角色可用的 AXON 工具。Verifier 只读，无 MCP 端点的会话同时禁用 MCP 和工具。

## 在 SDK 中使用 Codex CLI

在本机安装并登录 [Codex CLI](https://developers.openai.com/codex/noninteractive/)。宿主已有存储、工具和通知回调时，可以让 Codex 担任大管家，也可以单独注册为 Worker。

```js
import { CodexRuntime, Harness } from "axon";

const harness = new Harness(store, new CodexRuntime(), tools, notify);
harness.dispatcher.register(new CodexRuntime({ id: "reviewer" }));
```

可配置 `id`、`binary`（默认 `codex`）、`model`、`args`、`env`、`effort`、`serviceTier`、`managerTimeoutMs`（大管家默认 120000 毫秒）和 `timeoutMs`（Worker 与验收员默认 600000 毫秒）。实测 Codex CLI 0.180.0 仅在新建会话时接受 `--service-tier` 和 `--no-subagents`。保留同一个 `CODEX_HOME` 并传回 `sessionId` 即可续聊。AXON 仅为本轮挂载 MCP。

大管家、验收员和只读 Worker 始终禁用本地 shell。仅在 Worker 获准写入并指定 `cwd` 时启用 `sandbox: "workspace-write"`，可选 `writableRoots` 和 `networkAccess`。仅在已有外部隔离时使用 `danger-full-access`。为可写 Worker 配置独立的 `workspaceRoot`，避免在 AXON 状态目录中操作。

## 在 SDK 中使用 Claude Code

在本机安装并登录 [Claude Code](https://code.claude.com/docs/en/cli-reference)。适配器需要支持 `--restricted` 的版本（2.1.248 起），实测版本为 2.1.358。为可写 Worker 准备独立的代码工作区 `checkout`，与 AXON 状态目录分开。

```js
import { ClaudeRuntime, Harness } from "axon";

const router = new ClaudeRuntime();
const worker = new ClaudeRuntime({ id: "coder", cwd: checkout, mode: "workspace-write" });
const harness = new Harness(store, router, tools, notify, worker);
```

`ClaudeOptions` 支持 `binary` 和 `id`（均默认 `claude`）、`model`、可信封装程序的前置参数 `args`、`env`、`cwd` 和 `mode`。配置的 `cwd` 优先于单轮传入的目录。重启后沿用相同目录和 Claude 配置，传回上轮返回的 `sessionId` 即可续聊。

默认模式为 `read-only`。大管家、验收员和只读 Worker 仅可使用 Read、Glob、Grep 及当轮角色获准的 AXON MCP 工具。仅当 Worker 配置 `workspace-write` 且本轮 `readOnly: false` 时，开放 Edit、Write 和沙箱内的 Bash。请先安装[原生沙箱依赖](https://code.claude.com/docs/en/sandbox-setup)，AXON 禁止在沙箱外重试。写入提案落库后，CLI 立即停止，交由用户在可信通道中决定。

## Worker 进度与工具权限

为工具设置 `roles: ["worker"]`，即可同时限制 MCP 工具发现与调用。省略 `roles` 时沿用原有权限。Codex 大管家和验收员在新会话和续聊时均禁用本地 shell。独立任务省略 `jobId`，同一任务的跟进、改口和重试复用原编号。支持续聊的 MCP Worker 默认接收实时插话或在本轮结束后合并处理，明确要求立即改向时才传 `interrupt: true`。`worker_status` 每轮每个任务最多查询两次，终态摘要最多 400 字符。详见[看门狗与可选阶段播报](docs/m3.md#live-progress-and-watchdogs)。

只有大管家能调用 `remember` 和 `update_brief`。用户发起的任务交卷后，大管家可以换路或重试。`Harness` 第八个参数可传 `{ maxAutonomousHops: 3 }`，同一条原始指令默认共计三次派发，包含首次派发、并行分派和原地续跑。达到上限后停止自动派发，向用户汇总事实和缺口。

## 状态与审批

- 每个线程目录只允许一个进程持有。持续运行时保持标准输入打开。SQLite、Markdown 和运行时会话可能包含敏感明文，请限制访问并停机后备份。
- 事件按线程和来源去重，用户输入抢占后台推理。L0 静默，L1 合批两秒，L2 最多 450 个 Unicode 码点。崩溃前未确认送达的回复可能再次投递。
- 审批通过后，偏好追加至 `MEMORY.md`，事项简报写入 `brief.md`。工具 `verbatim` 可检索用户原话，数据库触发器阻止常规修改和删除。
- 写入先持久化参数，立即返回 `{ status: "pending_gate", gateId, summary }`。只有原用户在原线程确认后才会执行。审批回执唤醒已保存的会话。执行中断的写入标为结果不确定，需人工核对。
- [M3 接入说明](docs/m3.md) 介绍订阅、运行时注册、改口与重启恢复。只允许 Manager 直派一层。默认 `verify: "strict"` 要求 Worker 提交真实读取证据或可核验产物，通过预设命令检查后，由只读 Verifier 独立复核。复核结论可能为不通过。`preflight` 只校验所附产物和已配置的检查，`none` 跳过验收。两者都将 Worker 原文和产物交给前台。插件在宿主进程内运行，只安装可信插件。
- `notify_user` 可向用户直接发送卡点或问题，每轮最多三次，每条最多 450 字符。前台可见本人在此线程的最近五条通知。宿主可用 `parseGateDecision` 解析简短审批回复，多项待批时须明确序号。
- 无 MCP 的远端 Worker 默认不接收本机工作目录。提供 `status` 时，首次受理返回的 `sessionId` 会持久化。用 `worker_status` 查进度，用 `delegate` 携带原 `jobId` 改口，`cancel_worker` 由本人在原线程确认。仅有受理回执不能交卷。[独立进程示例](test/remote.test.mjs) 涵盖个人订阅、重启、改口及远端产物读取。
- 有 `status` 的无 MCP 队列默认开启 `requireApproval`。通过 `JSON.parse(gate.args).prompt` 核对完整正文，包含宿主约束、Manager 整理的事件任务、用户原话和改口。AXON 不自动拼入本地记忆和简报。拒绝改口保留原远端任务。宿主收到可信完成通知后，调用 `await harness.dispatcher.status({ threadId, userId }, jobId)` 触发取件和只读复核。
- [个人授权](docs/m3.md#personal-permissions) 默认关闭。宿主可通过 `harness.personal.allow` 按已认证的通道、本人、私聊线程和操作授权。只登记个人订阅工具和独立的只读排查运行时。派发、改口、取消分别授权。团队写入、后台事件和 LOOP 审批不继承个人授权。旧适配器已自行审批时请显式配置 `requireApproval: false`，并由宿主负责所有外发审批。

[冻结接口](src/types.ts) · [工程宪法](AGENTS.md) · [旧版源码](https://github.com/zane0x/AXON/tree/backup/v0.2-archive)

每次直推 main 前必须通过 `npm test` 和 `node scripts/check-budget.mjs`。旧版可从 `backup/v0.2-archive` 或 `v0.2-legacy-archive` 检出。
