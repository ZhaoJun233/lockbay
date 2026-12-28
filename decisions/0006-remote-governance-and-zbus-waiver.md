# 0006 远端仓库治理与 Linux zbus 限时例外绑定

| 字段 | 值 |
| --- | --- |
| 状态 | Accepted |
| 日期 | 2026-12-28 |
| 关联 ADR | [0002](0002-ci-supply-chain-and-workflow-hardening.md)、[0004](0004-dependency-security-upgrade-and-zbus-exception.md) |

## 问题背景

仓内工作流已固定外部 Action 的提交 SHA，但仅靠工作流文件无法要求后续变更继续锁定引用，也无法阻止未经检查的提交进入 `main`。单人维护时，如果必需检查配置错误，连修复工作流的 PR 也可能无法合并。

Linux 单实例插件 `tauri-plugin-single-instance@2.5.5` 仍要求 `zbus ^5.9`，无法直接升级至 `zbus >= 6.9.0`。ADR 0004 要求将风险接受审批绑定到具体提交，避免后续依赖变化沿用原审批。

## 决策结论

2026-12-28 批准以下远端治理目标，须在推送并确认线上全套工作流通过后实施：

- `main` 规则集默认要求通过 PR 合并，必需 CI 检查须全部通过，禁止强制推送和删除分支。为 Repository Admin 设置 `bypass_mode: always`，仅在紧急修复时直接推送。
- 启用 `sha_pinning_required: true`，要求 Actions 引用锁定完整提交 SHA。开启 Dependabot 漏洞告警 `vulnerability-alerts` 和自动安全修复 `automated-security-fixes`，启用 `secret_scanning_validity_checks`。
- 启用 `delete_branch_on_merge: true`，合并后自动删除源分支。

同日批准将 `RUSTSEC-2026-0724` / `GHSA-pw6x-mf6v-82h4` 对应的临时风险接受绑定到已推送至 `main` 的提交 `1ea7e2796a548045fecf7971589b06fb90c16295`。该审批仅限当时 `src-tauri` 的 Linux 依赖链 `tauri-plugin-single-instance@2.5.5 → zbus@5.19.0`，有效期至 **2027-03-30**，不扩展至根工作区、其他父包或后续提交，也不自动续期。

本次[桌面锁文件](../src-tauri/Cargo.lock)已升级至 `zbus@5.19.1` 和 `zbus_macros@5.19.1`，纳入忽略未知 D-Bus 头字段的 5.x 安全回移（[修复 #2267](https://github.com/z-galaxy/zbus/pull/2267)、[发布 #2269](https://github.com/z-galaxy/zbus/pull/2269)），并以 `field-offset@0.3.8` 替换已撤回的 `0.3.7`。独立门禁不再放行 `5.19.0`。

## 为什么这样决策

先用线上结果确认真实检查名称和工作流兼容性，再强制执行规则，可避免尚未锁定的工作流被提前阻断。管理员应急通道保留修复能力，日常变更仍走 PR。将风险接受限定到提交、依赖链和日期，既保留 Linux 单实例行为，又给上游适配设定明确的复审期限。

## 备选方案

| 方案 | 优势 | 短板 |
| --- | --- | --- |
| 严格 PR-only，不允许绕过 | 所有变更统一检查 | 检查失效时单人维护者可能无法合入修复 |
| PR 优先，管理员可紧急绕过（采用） | 正常变更有门禁，故障时可恢复 | 绕过权限本身不限于紧急场景 |
| 暂缓配置分支规则 | 不影响现有推送 | 无法强制检查或防止误删、强推 |
| 验绿后全开安全与合并开关（采用） | 同时约束 Action 引用、处理告警并清理分支 | 需维护固定引用并处理修复 PR |
| 仅开启告警或维持现状 | 配置和维护成本较低 | 无法同时约束可变引用、跟进修复和清理源分支 |
| 按提交独立限时接受（采用） | 保留单实例功能并限制风险范围 | 修复前仍承担已知风险 |
| 立即移除单实例插件 | 移除当前依赖链 | 改变 Linux 多次启动行为 |
| 长期全局忽略 | 减少短期巡检阻断 | 可能掩盖新依赖链，失去到期复审约束 |

## 后果

### 正面收益

常规合并可以追溯到 PR 和检查结果。安全告警与修复 PR 便于跟踪处置，临时例外可对照提交和锁文件复核。

### 代价与权衡

维护者需随 CI 作业更名同步更新必需检查，复核自动修复 PR，并在合并前确认源分支无需保留。Linux 仍依赖已停止维护的 `zvariant`、`zbus_names` 和 `zvariant_derive` 旧版本。

### 风险与缓解

`always` 可绕过所在规则集的限制，并非只放行普通推送。紧急操作应保留原因和提交记录，事后补验 CI，不以此绕过安全巡检。持续跟踪上游适配；若公告命中、父链变化或例外到期导致巡检失败，须处理阻断，不得凭本记录放行。

### 可逆性与回滚

实施前保存远端配置。误阻断时恢复受影响的规则或开关并复核，修正工作流后重新验绿。关闭自动删除不会恢复已删分支，必要时按保留的分支头 SHA 重建。插件支持 `zbus >= 6.9.0` 后升级并核对旧链消失，清理不再需要的桌面例外和独立门禁，重跑巡检。若提前撤销风险接受，修复或移除受影响链前不得继续放行。

## 生效前提与验证边界

1. `Accepted` 表示策略和风险范围获批。提交已推送不等于线上 [CI](../.github/workflows/ci.yml) 已通过，也不证明远端规则或开关已启用。先核对推送 SHA 对应的线上 [CI](../.github/workflows/ci.yml)、[Release](../.github/workflows/release.yml) 和 [Security Patrol](../.github/workflows/security.yml) 全部通过及必需检查名称，确认工作流引用符合锁定要求，再逐项启用规则与开关。通过 GitHub API 回读规则集的生效范围、必需检查、绕过角色和各开关值；未经复核不得报告已生效。
2. 截至决策日，[RustSec 公告](https://github.com/RustSec/advisory-db/blob/main/crates/zbus/RUSTSEC-2026-0724.md) 的 `patched = [">= 6.9.0"]` 尚未收录 `5.19.1`。[桌面策略](../src-tauri/deny.toml) 因此限时登记 `RUSTSEC-2026-0724`，仅允许 `allow = ["tauri-plugin-single-instance@2.5.5"]`，与停止维护公告 `RUSTSEC-2026-0370`、`RUSTSEC-2026-0371`、`RUSTSEC-2026-0372` 同设 `expiry = "2027-03-30"`。保留 `unused-ignored-advisory = "deny"`，公告补录修复版本后须移除失效的例外。
3. 线上 Security Patrol 按计划或手动运行，须持续通过。独立门禁拒绝预发行版；稳定版低于 `6.9.0` 时，仅允许 `5.19.1` 且唯一直接父包须为 `tauri-plugin-single-instance@2.5.5`，自 **2027-03-31 UTC** 起不再例外。该门禁不核验审批 SHA，提交绑定须另行复核；本地检查不能替代线上巡检。
