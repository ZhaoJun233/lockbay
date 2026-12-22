import { z } from "zod";
import { GoalStateSchema, ProcessKindSchema } from "./agentOs";

// Agent OS 线格式：十进制非负整数字符串（0 合法），计数为非负安全整数。
export const DecimalString = z.string().regex(/^\d+$/);
export const CurrencyCode = z.string().regex(/^[A-Z]{3}$/);
export const UsageCount = z.number().int().nonnegative().safe();

// 旧 task_ledger 维持原有十进制口径，不引入精度计数字段。
const legacyDecimal = z.string().regex(/^(0|[1-9]\d{0,38})$/);
const taskAmount = z
  .object({
    tokens: legacyDecimal.nullable(),
    costs: z.record(CurrencyCode, legacyDecimal),
    requests: UsageCount,
    missing_tokens: UsageCount,
    missing_cost: UsageCount,
  })
  .strict();
const agentAmount = z
  .object({
    tokens: DecimalString.nullable(),
    costs: z.record(CurrencyCode, DecimalString),
    requests: UsageCount,
    missing_tokens: UsageCount,
    missing_cost: UsageCount,
    estimated_tokens_count: UsageCount,
    estimated_cost_count: UsageCount,
    pending: UsageCount,
  })
  .strict();
const limit = legacyDecimal.refine((value) => value !== "0");
const limits = z
  .object({
    tokens: limit.nullable(),
    cost: z.object({ currency: CurrencyCode, minor: limit }).strict().nullable(),
  })
  .strict();
const process = z
  .object({
    process_id: z.string(),
    kind: ProcessKindSchema,
    preset_id: z.string(),
    model_name: z.string().nullable(),
    reasoning_effort: z.string().nullable(),
    usage: agentAmount,
  })
  .strict();
const budget = { usage: agentAmount, usage_limits: limits, exhausted: z.boolean() };
const goal = z
  .object({
    ...budget,
    goal_id: z.string(),
    title: z.string(),
    state: GoalStateSchema,
    processes: z.array(process),
    exhausted_reason: z.literal("Goal usage budget exhausted").nullable(),
    process_exec_ms: legacyDecimal.nullable(),
  })
  .strict();
const group = z
  .object({ preset_id: z.string(), model_name: z.string(), usage: agentAmount })
  .strict();
const taskBudget = { usage: taskAmount, usage_limits: limits, exhausted: z.boolean() };
const task = z
  .object({ ...taskBudget, task_id: z.string(), online: z.boolean(), paused: z.boolean() })
  .strict();
export const UsageSummarySchema = z
  .object({
    agent_os: z
      .object({
        totals: agentAmount,
        goals: z.array(goal),
        goals_count: UsageCount,
        by_provider_model: z.array(group),
        exhausted_count: UsageCount,
        process_exec_ms: legacyDecimal.nullable(),
        execution_scope: z.literal("current_daemon_process_sum"),
        execution_measured_goals: UsageCount,
        execution_unmeasured_goals: UsageCount,
      })
      .strict(),
    task_ledger: z
      .object({
        totals: taskAmount,
        tasks: z.array(task),
        tasks_count: UsageCount,
        online_count: UsageCount,
        paused_count: UsageCount,
        exhausted_count: UsageCount,
        lease_ms: UsageCount,
      })
      .strict(),
    offset: UsageCount.max(4294967295),
    limit: UsageCount.min(1).max(200),
  })
  .strict();
export type UsageAmount = z.infer<typeof agentAmount>;
export type TaskUsageAmount = z.infer<typeof taskAmount>;
export type UsageLimits = z.infer<typeof limits>;
export type UsageGoal = z.infer<typeof goal>;
export type UsageSummary = z.infer<typeof UsageSummarySchema>;

export function exactUsageCounts(usage: UsageAmount) {
  const tokens = usage.requests - usage.missing_tokens - usage.estimated_tokens_count;
  const cost = usage.requests - usage.missing_cost - usage.estimated_cost_count;
  return {
    exact_tokens_count: tokens < 0 ? null : tokens,
    exact_cost_count: cost < 0 ? null : cost,
  };
}

const currencies = new Set(Intl.supportedValuesOf("currency"));
export function formatMinor(currency: string, minor: string) {
  if (!currencies.has(currency)) return `${minor} minor ${currency}`;
  const digits = new Intl.NumberFormat("en", { style: "currency", currency }).resolvedOptions()
    .maximumFractionDigits;
  if (!digits) return `${minor} ${currency}`;
  const padded = minor.padStart(digits + 1, "0");
  return `${padded.slice(0, -digits)}.${padded.slice(-digits)} ${currency}`;
}
export function formatTokens(tokens: string | null): string {
  if (tokens === null) return "未上报";
  if (!/^\d+$/.test(tokens)) return tokens;
  return BigInt(tokens).toLocaleString("en-US");
}
