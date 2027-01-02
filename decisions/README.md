# Lockbay 决策记录

`decisions/` 保存影响系统边界、依赖、安全策略或交付流程的架构决策记录（ADR）。编号按入库顺序分配，日期记录决策时间。

| 编号 | 决策 | 状态 | 日期 |
| --- | --- | --- | --- |
| 0001 | [在公开仓库维护决策记录](0001-public-decision-records-in-repo.md) | Accepted | 2026-12-27 |
| 0002 | [分三阶段加固 CI/CD 供应链与工作流](0002-ci-supply-chain-and-workflow-hardening.md) | Accepted | 2026-12-27 |
| 0003 | [发布前强制独立全栈工程化复审](0003-pre-release-engineering-review-gate.md) | Accepted | 2026-12-26 |
| 0004 | [依赖安全升级与 Linux 单实例的限时例外](0004-dependency-security-upgrade-and-zbus-exception.md) | Accepted | 2026-12-27 |
| 0005 | [统一 pnpm 版本源并分批维护兼容依赖](0005-pnpm-package-manager-and-patch-hygiene.md) | Accepted | 2026-12-27 |
| 0006 | [远端仓库治理与 Linux zbus 限时例外绑定](0006-remote-governance-and-zbus-waiver.md) | Accepted | 2026-12-28 |
| 0007 | [阶段采用 Gemini 单审，终验采用双路盲测交叉复审](0007-stage-gemini-single-and-two-way-cross-review.md) | Superseded by 0008 | 2026-12-29 |
| 0008 | [统一 Gemini 执行通道、额度兜底与失败集合止损](0008-agy-gemini-fallback-and-failure-set-guard.md) | Accepted | 2026-12-29 |
| 0009 | [Dependabot 仅自动提交安全更新 PR](0009-dependabot-security-only-updates.md) | Accepted | 2027-01-02 |

## 新增与取代

1. 查阅索引，沿用已覆盖该决定的记录。新决定使用下一个四位编号和 `NNNN-kebab-slug.md` 文件名，按 [0001](0001-public-decision-records-in-repo.md) 的结构撰写并同步索引。待批准用 `Proposed`，获批后用 `Accepted`。
2. 改变既有决定时另立新篇，写清变化的约束。获批后才将旧文及索引状态改为 `Superseded by NNNN`，新旧互链，保留原日期、结论和理由。无继任者的停用记录标为 `Deprecated`，注明日期和原因。编号永不复用。
3. 逐项核对证据、链接和取代关系。正文、索引、示例及链接参数均不得包含凭据、个人路径、主机信息、私有材料或内部标识。仅引用可公开核实的证据。
4. 使用外部维护工具 `check_decisions.py` 检查本目录，再按仓库流程将记录和索引随相关变更一并提交。该工具未随仓库分发，结构检查范围见 [0001](0001-public-decision-records-in-repo.md)。
