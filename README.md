<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="./assets/lockbay_icon_dark.svg" />
    <source media="(prefers-color-scheme: light)" srcset="./assets/lockbay_icon_light.svg" />
    <img src="./assets/lockbay_icon_light.svg" alt="Lockbay" width="72" />
  </picture>
</p>

<div align="center">

# Lockbay

**本地 AI 编码工作台。用一个对话安排多个 Agent 并行改代码，跟进每个任务的进度，查看差异和独立审查结果。**

![Rust](https://img.shields.io/badge/Rust-262320?style=flat&logo=rust&logoColor=DEA584)
![Tauri v2](https://img.shields.io/badge/Tauri_v2-262320?style=flat&logo=tauri&logoColor=24C8DB)
![React 19](https://img.shields.io/badge/React_19-262320?style=flat&logo=react&logoColor=61DAFB)
![TypeScript](https://img.shields.io/badge/TypeScript-262320?style=flat&logo=typescript&logoColor=3178C6)

[快速开始](#快速开始) · [工作原理](#工作原理) · [命令行](#命令行)

</div>

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="./assets/preview_dark.png" />
    <source media="(prefers-color-scheme: light)" srcset="./assets/preview_light.png" />
    <img src="./assets/preview_dark.png" alt="Lockbay 工作台中的会话导航、任务进程树和检视器" width="100%" />
  </picture>
</p>

[查看暗色预览](./assets/preview_dark.png) · [查看浅色预览](./assets/preview_light.png)

## 快速开始

准备 Git、[Rust 1.100.0](./rust-toolchain.toml)、Node.js 22.12+、pnpm 12.31.0、Python 3.12 和 [Tauri v2 系统依赖](https://v2.tauri.app/start/prerequisites/)。先在终端确认 `claude` 或 `codex` 能正常执行任务。

```bash
git clone https://github.com/ZhaoJun233/lockbay.git
cd lockbay
pnpm --dir frontend install --frozen-lockfile
cargo build --locked --bin lockbay
python scripts/dev.py
```

先构建 `lockbay`，让受管进程可以调用它来分派任务。启动脚本会构建并启动守护进程 `lockbayd`，再启动前端和桌面窗口。默认端口分别为 `18420` 和 `5173`。如果系统只有 `python3`，请用它替换 `python`。

### 试一次并行开发

1. 打开可信的本地 Git 仓库，按 `Ctrl+K` 选择「新建 Goal 对话」，选择已配置的编码工具。
2. 输入目标，例如「给搜索增加日期筛选。分别实现后端参数校验和前端日期选择器，补上测试，再请独立审查者检查跨时区的边界情况。」
3. 展开「任务 / 进程树」跟进分工。按 `Alt+A` 处理提问或审批，按 `Alt+3` 并排查看对话和终端，在检视器核对代码差异。

## 工作原理

- **分工与合入**。主进程 Root 可派出 Probe 只读探索、Worker 在各自的 Git 工作树里修改代码，再请 Reviewer 独立审查。运行时按顺序处理合入请求。
- **跟进与恢复**。桌面端通过本机 HTTP 和 WebSocket 连接 `lockbayd`。守护进程管理编码进程，用 SQLite 保存工作区状态和事件。重新连接时，工作台可从上次收到的事件继续同步，必要时重新加载快照。
- **检查与清理**。打开「Worktrees & 安全审计」查看归档工作树的只读差异，或清理符合条件的工作树。安全审计记录覆盖整台机器上的 Lockbay 工作区。

请只运行可信的命令。命令策略不能提供操作系统级隔离。代码和提示词是否发送到远端，取决于编码工具和模型服务的配置。

## 命令行

保持工作台运行，在 Lockbay 源码目录另开终端。先检查服务状态，再列出工作区，取出目标仓库的工作区 ID。

```bash
cargo run --locked --bin lockbay -- health
cargo run --locked --bin lockbay -- workspaces
cargo run --locked --bin lockbay -- goal --help
```

将 `<ws_id>` 换成工作区 ID，即可查询该仓库的目标。

```bash
cargo run --locked --bin lockbay -- goal list --workspace "<ws_id>"
```

`goal create`、`goal message` 和 `goal cancel` 分别用于创建目标、补充指令和取消任务。普通终端默认从 `~/.lockbay/daemon.token` 读取凭据，`LOCKBAY_TOKEN` 优先。`lockbay kernel` 仅供受管进程使用。
