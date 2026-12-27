# 0004 依赖安全升级与 Linux 单实例的限时例外

| 字段 | 值 |
| --- | --- |
| 状态 | Accepted |
| 日期 | 2026-12-27 |

## 问题背景

桌面锁文件中的 `serde_json 1.0.154` 命中三条安全公告，`glib 0.18.5` 存在健全性问题。前端测试链中的 `tinypool` 有两条 Critical 远程代码执行公告，Vitest 及其 mocker 还有三条 Moderate 告警。运行时的 Zod 3 存在 High 拒绝服务风险。保留旧锁会使安全巡检持续阻断。

Linux 单实例插件 `tauri-plugin-single-instance@2.5.5` 仍依赖 `zbus@5.19.0`。这条链上有三个停止维护的包，另有一项待正式编号的 D-Bus 安全风险。插件尚未支持所需的 `zbus >= 6.9`，仅刷新锁文件无法消除该风险。

## 决策结论

本批优先修复 P0 安全问题，并将 Tauri 两端对齐到 2.13.x。

- 桌面锁定 `serde_json 1.0.157`，消除 `RUSTSEC-2026-0649`、`RUSTSEC-2026-0650`、`RUSTSEC-2026-0659`。采用 `tauri 2.13.1` 和 `glib 0.22.11`，消除 `RUSTSEC-2024-0429`，桌面依赖图移除 `proc-macro-error` 和 `chrono`。前端 `@tauri-apps/api` 和 `@tauri-apps/cli` 分别锁定 2.13.0 和 2.13.1。
- 升级至 `vitest 4.1.12`，补齐 `@types/node ^24.0.0`。移除两项 Critical（`GHSA-5gmw-xhrv-c9v3`、`GHSA-85c8-ppgw-ccpr`），同时消除 `GHSA-82fw-gwwq-j7x9` 在两包上的告警及 `GHSA-qxg6-89mg-rqv8`。迁移到 `zod 4.6.7` 修复 `GHSA-mrhx-c7xc-m3w5`，前端审计要求 Critical 和 High 均为零。
- 保留 Linux 单实例功能。独立的 [桌面策略](../src-tauri/deny.toml) 对全图启用 `unmaintained = "all"`、`unsound = "all"` 和 `unused-ignored-advisory = "deny"`。仅对 `RUSTSEC-2026-0370`、`RUSTSEC-2026-0371`、`RUSTSEC-2026-0372` 按直接父包的精确 `包名@版本` 放行，统一设 `expiry = "2027-03-30"`。
- [安全巡检](../.github/workflows/security.yml) 单次预取公告库并记录快照版本，根工作区与桌面共用该快照离线审计。另设只读门禁，在修复前只接受上述插件作为 `zbus@5.19.0` 的唯一直接父包。自 **2027-03-31 UTC** 起，下一次巡检阻断仍存在的未修复版本。合入前须将限时风险接受审批绑定到实际候选提交 SHA，不预先忽略占位编号或 GHSA。

## 为什么这样决策

当前版本组合已经能解除可修复的安全阻断。分开评估 Vite 8、TypeScript 7 和 rusqlite 0.44 等 P2 升级，便于在回归时定位构建、类型或存储层问题。分离桌面策略可保留根工作区的薄壳边界，避免扩大例外范围。独立校验 D-Bus 风险的期限，可防止三个停止维护公告的变化使期限失效。

## 备选方案

| 方案 | 优势 | 短板 |
| --- | --- | --- |
| 同批升级 Vite 8、Vitest 5 和 TypeScript 7 | 集中迁移工具链 | 增加插件兼容和类型回归面，延迟安全修复 |
| 禁用或自研 Linux 单实例 | 可移除当前 D-Bus 依赖链 | 损失单实例行为或增加跨进程协调的维护成本 |
| 共用根策略或仅检查工作区成员 | 配置较少 | 桌面例外会影响根审计，默认范围又可能漏检传递依赖 |

## 后果

### 正面收益

消除上述可修复公告，减少桌面传递依赖。前端去除重复的 27 个 esbuild 锁项，并收敛到单一 Zod 版本。巡检可分别识别新增公告、父链变化和例外到期。

### 代价与权衡

仓库维护者须在 2027-03-31 UTC 前复审 [zbus 进展](https://github.com/z-galaxy/zbus/issues/2251) 和 [插件适配](https://github.com/tauri-apps/plugins-workspace)，持续维护两套策略。Linux 单实例仍依赖会话 D-Bus。两处 `mtime_ns` 延续 JavaScript 整数语义，超出安全整数范围时可能损失精度，写入并发校验依赖 `expected_etag`。

### 风险与缓解

正式 RustSec 公告发布后，首次包含该主键且命中锁版本的巡检即阻断。届时应升级，或经独立复审另行批准限时例外。过期与未使用的忽略项均阻断巡检。用类型检查、Vitest 与 Zod 回归用例及候选分支 Release 实测覆盖迁移风险。

### 可逆性与回滚

插件支持稳定版 `zbus >= 6.9` 后，更新 `src-tauri/Cargo.lock`，确认旧链消失，删除桌面策略中对应例外和占位期门禁，再复跑巡检。

整批回滚须还原桌面锁、根 `deny.toml` 注释、`frontend/package.json` 和 `frontend/pnpm-lock.yaml`，移除新增的 `src-tauri/deny.toml`。同步还原 `settingsDefaults.ts`、`workspaceFiles.ts`、`requests.ts` 及 `phase4cDefaults.test.tsx`、`workspaceFilePreviewAndShortcuts.test.ts`、`phase3AgentOsContractsAndStream.test.ts`、`phase4dPages.test.tsx`，并回退 `scripts/verify.py`、`xtask/src/gates.rs`、`.github/workflows/ci.yml` 和 `.github/workflows/security.yml`。这会重新引入 Critical 和 High 风险并恢复巡检阻断。保留本记录及接受历史，后续决定获批后通过新 ADR 标记取代关系并更新索引。
