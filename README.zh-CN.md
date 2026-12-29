# AXON v0.3

Multi-Runtime 24h Super Work Harness · MIT · [English](README.md)

AXON 把会话与工具调用交给 Codex CLI 或 Pi，负责持续接收事件、保存窗口外记忆、安排单层委派与验证，以及等待用户批准写入。

## 开始使用

安装 Node.js 22.18+（22.x）或 24.2+、pnpm 10 或 11，并单独配置好至少一个运行时。GitHub 示例还需能访问目标仓库的 `gh`。

```sh
pnpm install --frozen-lockfile
pnpm build
node dist/cli.js
# 使用已配置模型的 Pi 启动 GitHub 助手
AXON_RUNTIME=pi AXON_MODEL=provider/model pnpm github
```

- `AXON_RUNTIME` 默认 `codex`，也可选 `pi`。`AXON_MODEL` 可省略。Codex 需要支持 `exec --ignore-user-config --sandbox read-only`，使用 CLI 自身的登录。Pi 需要原生 HTTP MCP 和 `--no-builtin-tools`，实测版本为 1.12.0。Pi 读取用户的模型和认证配置，禁用内置工具、其他扩展与项目配置。
- 输入自然语言提问，用 `/pending` 查看待审批操作。核对终端显示的完整目标和参数后，输入 `/approve <id>` 或 `/reject <id>`。`/exit` 会等当前任务完成后退出。请勿把不可信文本通过管道传给人工通道。
- [GitHub 助手与实跑说明](examples/github-assistant/README.md) · [插件接口](src/types.ts) · [工程宪法](AGENTS.md)

## 运行边界

每个线程在 `AXON_HOME`（默认 `.axon/`）下使用独立目录，同时只允许一个进程持有该目录。持续运行时需保持标准输入打开。SQLite、Markdown 和运行时自身的会话文件可能含有敏感明文，请限制访问并停机后备份。

SQLite 保存用户原话、收发记录、订阅、会话 ID 与审批结果。相同线程和来源的事件按稳定键去重。崩溃后未确认送达的回复可能再次投递，失败的推理在重启时重试。待审批写入仍需用户确认。执行过程中发生中断的写入标为结果不确定，需人工核对。

L0 静默，L1 按线程合并两秒内的事件，L2 立即处理并限制在 450 个 Unicode 码点内。用户输入可以抢占后台推理。Manager 最多委派一层。Worker 返回结果、具有成功读取的证据且没有待批写入后，才调用独立的只读 Verifier。

每轮只开放临时的本机 MCP 端口。Verifier 仅能调用读取工具，写工具只能提交申请，只有人工通道可以批准。插件在宿主进程中执行，应只安装可信插件。`brief.md` 保存事项简报，`MEMORY.md` 记录偏好。`verbatim` 检索原话。数据库触发器阻止常规更新和删除，数据库所有者仍能修改表结构。

运行 `pnpm typecheck` 和 `pnpm test` 检查类型、功能与行数。旧源码位于 [archive/v0.2](archive/v0.2/)，构建旧版请检出 `v0.2-legacy-archive`。
