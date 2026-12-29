<div align="center">

# AXON

**Agent eXecution & Orchestration Network**

_面向长生命周期工程任务的持久化 AI Agent 控制面与跨设备任务路由器_

[English](./README.md) | **简体中文**

[![CI](https://github.com/zane0x/AXON/actions/workflows/ci.yml/badge.svg)](https://github.com/zane0x/AXON/actions/workflows/ci.yml)
[![Node.js >= 22](https://img.shields.io/badge/Node.js-%3E%3D22-339933?logo=node.js&logoColor=white)](https://nodejs.org/)
[![TypeScript ESM](https://img.shields.io/badge/TypeScript-ESM-3178C6?logo=typescript&logoColor=white)](https://www.typescriptlang.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](./LICENSE)
[![PRs Welcome](https://img.shields.io/badge/PRs-welcome-brightgreen.svg)](https://github.com/zane0x/AXON/pulls)

</div>

**AXON** 是一个开源的 TypeScript（Node.js 22 ESM）**Super Personal Agent（SPA / 个人工作分身）任务路由与控制面**，用于协调跨设备、跨会话的长周期工程与研发任务（如线上 Panic 报警排查、需求开发跟进、CR 评论处理等）。

AXON 不把 Agent 写成又一个脆弱的“单次 CLI 对话套壳”，而是把**控制面持久化与编排调度（Router）**和**自主执行（Codex、Claude Code 或远端 Agent 服务等 Worker）**彻底解耦：Router 管任务、权限、恢复与通知，Worker 在授权范围内自主使用自身工具链完成任务并交付证据。

---

## 为什么做 AXON？

单会话对话式 Agent 一旦进入真实的研发与值班场景，通常会撞上这些工程痛点：

| 真实工程故障场景 | 传统单会话 Agent | AXON 的控制面解法 |
| :--- | :--- | :--- |
| **笔记本休眠或网络抖动** | 会话直接中断，进度和上下文丢失 | 活跃 Attempt 转入 `NEEDS_RECONCILE`，重连后先通过 `attempt.query` 核对原执行，绝不盲目重派 |
| **派发回执丢失后进程重启** | 重启后重复派发，开出多个重复执行会话 | 状态变更与出站意图在同一 SQLite WAL 事务原子落库；无法确认的执行进入可恢复的 `UNKNOWN` 态 |
| **报警风暴与工单追加消息** | 每条报警新开会话，或后续补充信息找不到原任务 | 严格区分**事件去重**、**`groupKey` 归组**与 **`subscriptionKey` 订阅路由** |
| **执行中途人工修改目标或约束** | 旧版本结果照常通过，覆盖最新要求 | 仅实质性输入递增 `inputVersion`；过期版本结果（`result.inputVersion < task.inputVersion`）保留供参考但禁止自动验收 |
| **Worker 不支持运行时追加输入或恢复** | 静默丢弃或向用户虚报“已送达” | Worker 显式声明能力；不支持时 Router 如实持久化并报告 `unsupported` |
| **公司内部系统接入** | 私有地址、鉴权和内部 SOP 污染开源主干 | 通过 `axon/sdk` 与跨进程 `axon/worker-sdk` 外部扩展，开源仓库零内网硬编码 |

---

## 架构概览

AXON 采用 **Worker 主动建连、单端口承载 WebSocket + HTTP** 的通信模式：运行在 NAT 后的个人开发机或远端环境中的 Worker 主动向 Router 发起连接，无需开放入站端口；WebSocket 承担实时双向协作，HTTP 承担重连后的消息补拉（`/sync`）与控制面操作。

```text
  监控报警 / 工单 / IM / CLI
                 │
                 ▼
       SourceAdapter (axon/sdk)
                 │  InboundEvent
                 ▼
┌─────────────────────────────────────────────────────────┐
│             AXON Router 控制面核心                       │
│                                                         │
│  • 事件去重 ──► 订阅路由 ──► 同类归组                     │
│  • Task / Attempt 状态机（SQLite WAL 同事务落库）         │
│  • 能力/资源匹配调度器与断线核对引擎（Reconciler）         │
│  • WorkPlugin（目标、只读/受限权限范围、证据验收）          │
│  • Notifier（统一结果与待决策提醒出口）                    │
└────────────────────────┬────────────────────────────────┘
                         │  统一出站派发路径
                         │  WSS（实时协作）+ HTTPS（/sync 补拉）
                         ▼
             WorkerClient (axon/worker-sdk)
                         │
                         ▼
        WorkerAdapter (模拟 Worker / Codex / 远端 Runtime)
```

### 三个显式 ESM 子路径导出

| 子路径 | 源码位置 | 职责边界 |
| :--- | :--- | :--- |
| `axon/protocol` | [src/protocol/index.ts](./src/protocol/index.ts) | 纯跨进程协议数据契约（Zod 校验与推导类型，含 `TaskPacket`、`WorkerCapabilities`、`AuthScope`、`EvidenceRef`、`ArtifactRef`、双向消息与 HTTP 同步结构）。不含任何 SQLite 记录或调度逻辑。 |
| `axon/sdk` | [src/sdk/index.ts](./src/sdk/index.ts) | Router 插件接口和可选宿主工具，包括[在独立进程中检查任务进展](docs/progress-observer.md)。 |
| `axon/worker-sdk` | [src/worker-sdk/index.ts](./src/worker-sdk/index.ts) | Worker 侧运行客户端（`WorkerClient`）与 `WorkerAdapter` 接口。本地和远端 Worker 统一经标准协议与 Router 协作。 |

---

## 核心可靠性保证（v0.1 已实现并测试验证）

以下机制均已在 [`RouterService`](./src/core/router/router-service.ts) 与 [`SqliteStore`](./src/core/store/sqlite-store.ts) 中实现，并通过真实磁盘 SQLite WAL 与真实 WS/HTTP 自动化测试锁死行为：

- **Task 与 Attempt 分离**：`Task` 代表长期工作目标，可跨设备、跨会话持续存在；重试或切换执行器新建 `Attempt`，不新建 `Task`。
- **状态与出站意图同事务落库**：Task/Attempt 状态流转与出站消息（`attempt.assign`、`attempt.append_input`、`attempt.cancel`、`attempt.query`）在同一个 SQLite WAL 事务中提交。
- **断线与重启先核对再恢复**：断线、心跳超时或 Router 重启后，活跃 Attempt 统一进入 `NEEDS_RECONCILE`，不判失败、不直接重派。
- **可恢复的 `UNKNOWN` 兜底态**：当 Worker 不支持查询且无法核实执行状态时，Attempt 转入 `UNKNOWN`（禁止自动重派，后续拿到可信证据后可恢复）。
- **旧连接残留防护**：同一 `workerId` 新连接接管后，旧 socket 晚到的关闭事件不会将 Worker 误判为离线或打断当前 Attempt。
- **心跳与进展分离**：心跳只刷新 `lastHeartbeatAt`；只有实际检查点与证据增量才推进 `lastProgressAt`。
- **取消两阶段确认与版本闸门**：严格区分 `CANCEL_REQUESTED` 与 `CANCELLED`（`cancel_confirmed`）；`inputVersion` 仅在有效实质性输入时递增。

---

## 运行一个 Super Agent

构建后运行 `node examples/run-assistant.mjs`，体验[私聊助手快速入门](docs/assistant.md)。
图书目录和修订索引共用同一套双进程配置，支持重启后继续提问，并在读者空闲时合并投递已核验的结果。

运行 `node examples/run-day.mjs`，从[私聊概览](docs/day.md)了解哪些问题需要你回答、
哪些工作因核验失败而停止、哪些结果已核验但暂缓投递。概览、进度和摘要标题均支持简体中文。

运行 `node examples/run-history.mjs dist/cli/index.js`，体验[重启后查阅四份私聊请求](docs/day.md#stopped-work)。
原读者可以查到全部四份受理回执，区分两次执行失败、一次核验拒绝和一份已送达的报告。

运行 `node examples/run-alerts.mjs`，体验[由读者确认的一次性到馆提醒](docs/alerts.md)。
读者忙碌时，Router 核验图书可借状态并暂缓投递。重启后再次检查授权，回执丢失时查证送达状态，避免重发。

构建后运行 `node examples/run-super-agent.mjs`。第一条目录请求等待澄清时，第二条可以先完成。
Router 和 Worker 一起重启后，新的 Worker 在原执行尝试上接收延迟回答，独立验证器核对报告，再将结果发回原会话。
参见[宿主示例](examples/super-agent.mjs)和[SDK 指南](docs/super-agent.md)。

运行 `node examples/run-planner.mjs`，可在执行中把书目改成计数。
Worker 会保留之前排除 B 书架的要求，修正一次错误计数，验证通过后只送达正确答案。

运行 `node examples/run-schedule.mjs dist/cli/index.js`，体验[私聊中连续更正同一任务](docs/super-agent.md#group-private-corrections)。
六个输入版本都有独立的处理确认，只有首尾两个版本调用规划器，最终核验并送达一次。
旧规划器尚未返回时，另一项请求仍可独立完成。

运行 `node examples/run-digest.mjs`，模拟接收请求时中断，重启后并行处理四个任务。
A 会话收到一条含三项结果的摘要，B 会话单独收到结果。
示例会[取回每份已验证的报告](docs/super-agent.md#return-to-one-digest-after-an-interruption)，并在回执丢失时查证送达状态，避免重复发送。

运行 `node examples/run-conversation.mjs`，在[同一个私聊](docs/super-agent.md#one-private-conversation)中问候、澄清需求、查询两个任务各自在等什么，再分别回答 Worker 的原问题，取得经独立验证的结果。

运行 `node examples/run-memory.mjs`，在 37 次更新中保留三条排除条件。
[限定工作上下文大小](docs/super-agent.md#recall-original-inputs)后，Router 重启仍能逐条核对原文，再返回正确的数量。

运行 `node examples/run-private.mjs`，体验[分开编写的 Router 和 Worker](docs/super-agent.md#separate-the-router-and-worker)。
同一位读者在两个私聊中查询不同的目录。替换进程后，一个私聊继续回答原问题，另一个因撤权无法查看进度或回答。Router 负责核对任务归属。

运行 `node examples/run-withdraw.mjs`，体验[在私聊中撤回一个请求](docs/super-agent.md#withdraw-one-private-request)。
重启后，读者撤回其中一份报告，把“Please Stop This One”用作另一份的标题。示例会区分已受理、等待停止和已确认停止。

运行 `node examples/run-progress.mjs`，查看[目录扫描如何从已确认的进度继续](docs/super-agent.md#resume-an-immutable-scan)。
两次强制结束并替换 Router 和 Worker 后，11 个文件各读取一次，只规划一次。
运行 `node examples/run-recovery.mjs`，体验[旧进程退出证明延迟到达后的恢复](docs/super-agent.md#when-supervisor-evidence-arrives-late)。
等待证明时可以完成另一条请求。宿主明确发出复核信号并通过检查后，原任务从第六个文件继续。

单独运行 `node examples/run-slots.mjs`，验证[主动挂起后释放执行槽位](docs/super-agent.md#release-a-slot-at-a-question)，以及满载时回答如何跨重启排队。

运行 `node examples/run-answers.mjs`，体验[在重启期间回答问题](docs/super-agent.md#answer-during-a-restart)。
读者在 Worker 重连前引用已送达的问题，回答一次。即使 Router 再次重启，Worker 仍能收到原话，无需重复提问。

运行 `node examples/run-quoted.mjs`，在问题的送达回执返回前引用它作答。
示例分别演示即时确认、重启后确认、始终无法确认时如何处理这条回答。

运行 `node examples/run-reader.mjs`，试用[推理提供方与只读工具](docs/super-agent.md#connect-a-provider-and-read-tools)。
示例用两组合成笔记和本地推理函数展示如何追查不同的引用、重启后续接问题，以及由私有宿主拒绝证据不完整的结果。

运行 `node examples/run-stalls.mjs`，查看[受监督的只读助手如何恢复](docs/super-agent.md#recover-an-immutable-reader)。
两个进程都被替换后，只重复中断的第三次读取，沿用原提案和前两条事实。宿主独立核实总缺口为 10，只投递一次。

运行 `node examples/run-successor.mjs`，体验[引用已交付的报告发起新任务](docs/super-agent.md#revise-a-delivered-report)。
重启后，读者只需引用已验证的列表并要求总数，两个过滤条件都会保留。示例还会核对重放、撤回和原始报告的完整性。

运行 `node examples/run-selection.mjs`，体验[从摘要中选一条结果继续提问](docs/super-agent.md#revise-one-result-in-a-digest)。
读者从开馆时间摘要里选中西馆，追问闭馆时间。重启后可以单独选择东馆，宿主会分别核验新答案。

运行 `node examples/run-sources.mjs`，体验[订阅另一个来源提供的证据](docs/super-agent.md#subscribe-to-evidence-from-another-source)。
发布清单送达后，Worker 读取指定版本的导出项。两个私聊使用相同的会话号和消息号，Router 重启后仍会分别核验并回复。

运行 `node examples/run-wait.mjs`，查看[等待外部事实时如何释放执行槽位](docs/super-agent.md#release-a-slot-while-waiting-for-evidence)。
四个任务跨重启等待发布清单。清单到达前，第五个问题就能得到核验后的答复。执行槽位空出后，已收到清单且仍获授权的任务会继续执行。

运行 `node examples/run-reconfirm.mjs`，查看[转交后如何重新确认更正](docs/observation-transfer.md)。
私有请求在重启后保留。用户重新确认后，新的构建检查通过才会恢复执行，最终只交付一次。

运行 `node examples/run-early.mjs`，查看同一条发布信号在分派确认前、重启恢复、清理中和停驻后的处理过程。

## 60 秒本地体验

环境要求：**Node.js 22+** 与 **pnpm**。

### 1. 安装依赖、编译并运行验收测试

```bash
pnpm install
pnpm typecheck && pnpm build
pnpm test
```

### 2. 跑通跨进程 Panic 排查样例

在终端 1 启动 **Router**（内置参考 `panic` 插件与标准输出通知器）：

```bash
pnpm cli router start --port 8787 --db ./.axon/axon.db --token dev-secret --allow-worker sim-worker-1
```

在终端 2 启动 **模拟 Worker**（[examples/sim-worker/run-sim-worker.ts](./examples/sim-worker/run-sim-worker.ts)，基于 `axon/worker-sdk` 运行独立进程）：

```bash
pnpm cli worker sim --url http://127.0.0.1:8787 --worker-id sim-worker-1 --token dev-secret
```

在终端 3 注入 **样例 Panic 报警**（[examples/sample-panic-event.json](./examples/sample-panic-event.json)），并查看任务与证据产物状态：

```bash
pnpm cli event send examples/sample-panic-event.json --url http://127.0.0.1:8787 --token dev-secret
pnpm cli task list --url http://127.0.0.1:8787 --token dev-secret
pnpm cli task show <taskId> --url http://127.0.0.1:8787 --token dev-secret
```

---

## 接入自有环境与扩展开发

AXON 开源主干保持零私有逻辑。接入公司内部环境或个人工作流时，通过以下两类扩展点即可轻松集成：

### 读取 Worker 待答问题和停止状态（`axon/sdk`）

将已获授权的 `GET /api/v1/tasks/:taskId` 响应 JSON 传给同步函数
`inspectTaskAttention`。它只读取这份快照，返回两个字段，不联网、不写入，也不授予操作权限。

```ts
import { inspectTaskAttention } from "axon/sdk";

const { state, question } = inspectTaskAttention(detail);
```

| `state` | `question` | 含义 |
| --- | --- | --- |
| `clear` | `none` | 当前执行正在运行，未挂起 Worker 问题。仍可能有其他阻塞。 |
| `question` | `clarification`、`decision` 或 `permission` | 当前问题与已处理的入站请求匹配。上报进度后问题仍可能待答。 |
| `stop_pending` | 已核实的类型、`none` 或 `unknown` | 当前执行尚未确认停止。此时不应提示用户继续作答。 |
| `inactive` | `none` | 任务已进入终态，具体结果需另查。 |
| `unknown` | `unknown` | 证据缺失、已过期、损坏或相互冲突。请重新读取已获授权的详情再判断。 |

函数会核对当前执行、Worker、阶段、已接受的输入版本和原始请求消息。实质性输入变更后，
Router 的记录必须能证明变更已在提问前被接受。时间顺序无法判定时，问题类型为 `unknown`。
同一执行中，同一请求在首条消息入库的毫秒内重发时，旧版 Router 可能用新消息 ID 重新挂起
已答问题。此时只有匹配的 v2 去重键能确认 Router 会保留原始绑定，否则问题类型为
`unknown`。函数不会用消息排列顺序推断先后。
如果运行或等待状态与同一次执行尚未解决的取消记录冲突，结果为 `unknown`。
仅凭通知无法确认问题。函数不验证快照来源，也不跟踪读取后的变化。

### 1. Router 侧插件（`axon/sdk`）

在外部包中定义内部事件源、业务工作插件（阶段、只读/受限 `authScope`、证据验收规则）或群消息通知器，启动时通过 `--plugin ./my-plugin.js` 挂载：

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

#### 启动可信事件源

`--plugin` 负责加载并注册模块。只有通过 `--source` 指定注册名后，Router 才会启动对应的事件源。
本地安装后，可以用空数据库运行包内的[目录查询示例](./examples/catalog-source.mjs)。

```sh
./node_modules/.bin/axon router start --db ./catalog.db --port 0 \
  --plugin ./node_modules/axon/examples/catalog-source.mjs --source books
```

示例先后提交两个事件，事件 ID 不同，订阅键相同。首次请求创建任务，后续回复把输入版本更新到 2。
按 Ctrl-C 停止后用同一数据库重启，重放不会重复创建任务或追加输入。省略 `--source books` 时事件源保持空闲。

在 `start(emit)` 中逐条等待 `emit(event)` 完成，适配器自行维护平台游标。成功返回也可能表示事件已被忽略或去重，
不能据此判断 Worker 已完成工作。身份、范围、限额与关停顺序见[事件源接入说明](./docs/ARCHITECTURE.md#running-a-source)。

### 2. Worker 侧适配器（`axon/worker-sdk`）

将本地 Coding Agent CLI 或内网远端 Agent 平台包装为 `WorkerAdapter`，运行在能访问目标环境的机器上并主动连回 Router：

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
    // 在 packet.authScope 约束内启动底层执行器，并通过 callbacks 上报进展与结果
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

## 当前进展与路线图（欢迎参与共建）

### 当前已实现（`v0.1.0`）

- [x] `axon/protocol` Zod 跨进程协议契约与 TS 类型推导
- [x] `axon/sdk` Router 侧插件 SDK（`definePlugin`、`SourceAdapter`、`WorkPlugin`、`Notifier`）
- [x] `axon/worker-sdk` 可靠 `WorkerClient`（出站队列重放、入站去重、`/sync` 断线补拉、心跳上报）
- [x] 磁盘 SQLite WAL 持久化（`SqliteStore`）、`RouterService` 核心状态机与单端口 HTTP/WS 服务端
- [x] 参考 `panic` 工作插件（[src/plugins/panic/index.ts](./src/plugins/panic/index.ts)）与跨进程模拟 Worker（[examples/sim-worker/simulated-worker.ts](./examples/sim-worker/simulated-worker.ts)）
- [x] CLI 工具（Router 启停、模拟 Worker、事件注入、任务查看/追加输入/取消，见 [src/cli/index.ts](./src/cli/index.ts)）
- [x] 覆盖单元、真实磁盘 SQLite 断线/重启恢复与真实跨进程链路的全套测试（[protocol-and-store.test.ts](./test/protocol-and-store.test.ts)、[acceptance-e2e.test.ts](./test/acceptance-e2e.test.ts)、[cross-process.test.ts](./test/cross-process.test.ts)）

### 后续演进方向（Roadmap / Help Wanted）

如果你对持久化 Agent 控制面、多设备协作或具体适配器感兴趣，非常欢迎认领以下方向：

- [ ] **真实 Worker 适配器**：开源 **Codex CLI**、**Claude Code CLI**、**OpenCode** 等 `WorkerAdapter` 实现
- [ ] **更多通用 `WorkPlugin`**：PR Review 辅助、需求拆解研发、CI 失败自动排查插件
- [ ] **常用开源生态接入**：GitHub Issues/PR Webhook `SourceAdapter`、Alertmanager/Sentry `SourceAdapter`、Slack / Discord / 飞书 / 钉钉 `Notifier`
- [ ] **产物传输扩展**：在现有 `ArtifactRef` 元数据引用基础上补充受控的文件上传/下载端点
- [ ] **多实例存储后端**：在 `Store` 接口下补充 Postgres 实现
- [ ] **企业级安全治理增强**：Per-Worker 独立 Token 与轮换、细粒度资源授权策略引擎

---

## 架构文档与参与贡献

- 详细架构边界、状态机不变量与恢复语义请参阅 [docs/ARCHITECTURE.md](./docs/ARCHITECTURE.md)。
- 欢迎通过 [GitHub Issues](https://github.com/zane0x/AXON/issues) 或 [Pull Requests](https://github.com/zane0x/AXON/pulls) 参与讨论与共建。

---

## 开源协议

AXON 基于 [MIT](./LICENSE) 协议开源。

如需启用通知聚合、持久化去重与恢复更新，请参阅[通知决策指南](docs/notification-policy.md)。

如需将 Worker 的当前问题和已验证结果仅发回原会话，请参阅[私有回传通道](docs/return-channels.md)。

如需允许一次纠错，并在仍未通过独立验算时请人复核，请参阅[验证后续处理](docs/verification-follow-up.md)。

已有 Task 的后续受限授权与撤销，见 [Capability Grants](docs/capability-grants.md)（默认关闭；独立授权、验收，原有 scope 与历史记录保持不变）。

受作用域保护的事件归并、唯一活跃 Goal、不可变证据/版本元数据、持久化 Fencing Lease 与只读预览，见 [Scoped Event Triage](docs/event-triage.md)（外部自动动作 Hook 因安全边界原因明确保留为后续待办）。

可选通用答复、受限只读 Goal 查询与已确认对话上下文，见 [Scoped conversational runtime](docs/scoped-conversations.md)。
