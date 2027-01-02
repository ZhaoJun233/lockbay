# 0009 Dependabot 仅自动提交安全更新 PR

| 字段 | 值 |
| --- | --- |
| 状态 | Accepted |
| 日期 | 2027-01-02 |
| 关联 ADR | [0005](0005-pnpm-package-manager-and-patch-hygiene.md)、[0006](0006-remote-governance-and-zbus-waiver.md) |

## 问题背景

2026-12-28，Dependabot 一次生成了 11 个常规版本更新 PR（#1–#11），集中占用评审时间和 CI 资源。原有分组只覆盖次版本和补丁更新，因此 11 个 PR 中有 9 个是未分组的大版本升级。决策时，仓库开放的 Dependabot 安全告警为 0。

## 决策结论

1. 在 [Dependabot 配置](../.github/dependabot.yml) 中，将 GitHub Actions（`/`）、Cargo（`/` 和 `/src-tauri`）及 npm（`/frontend`）四项的 `open-pull-requests-limit` 从 `5` 设为 `0`，停止自动创建常规版本更新 PR。保留每周一的计划和现有分组。
2. 沿用 0006 的仓库设置，保持漏洞告警 `vulnerability-alerts` 和自动安全修复 `automated-security-fixes` 开启，仅让 Dependabot 为可自动修复的安全漏洞提交 PR。
3. 单独关闭本批常规更新 PR #1–#11，不合并。后续常规升级由维护者按 0005 分批安排。

## 为什么这样决策

本批多数 PR 是需要单独评估兼容性的大版本迁移，调整分组无法决定合适的迁移时间。根据 [GitHub 配置参考](https://docs.github.com/en/code-security/reference/supply-chain-security/dependabot-options-reference)，上限为 `0` 只停用常规版本更新，安全更新有独立上限。现有 `groups` 未指定 `applies-to`，默认只对常规版本更新生效，保留它们不会把安全修复并入常规升级。

## 备选方案

| 方案 | 优势 | 短板 |
| --- | --- | --- |
| 改为按月分组并忽略大版本 | 仍能自动跟进次版本和补丁 | 每月仍会产生常规 PR，大版本迁移仍需手动安排 |
| 只手动关闭现有 PR | 无需改配置 | 后续新版本仍可能集中触发 PR |

## 后果

### 正面收益

减少常规升级触发的评审和 CI 排队，让维护者更容易识别并优先处理安全修复。

### 代价与权衡

维护者不再收到常规升级 PR，依赖可能逐渐陈旧，后续迁移成本随之增加。每月主动检查上游版本和支持期限，分批验证兼容更新，大版本单独安排迁移。

### 风险与缓解

没有安全修复 PR 不代表没有漏洞。上游尚未发布修复或版本约束阻止升级时，维护者需跟进开放告警和[安全巡检](../.github/workflows/security.yml)结果，手动处理，不等到月度检查。

### 可逆性与回滚

将四项 `open-pull-requests-limit` 恢复为 `5` 即可按原计划和分组恢复常规更新，无需改动安全开关。已关闭的 PR 不会因此自动重开，仍需逐项判断是否重新纳入升级计划。
