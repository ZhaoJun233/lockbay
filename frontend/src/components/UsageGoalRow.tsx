import { useState } from "react";
import {
  exactUsageCounts,
  formatMinor,
  type TaskUsageAmount,
  type UsageAmount,
  type UsageGoal,
  type UsageLimits,
} from "../types/usageLedger";
import { AgentBrandIcon } from "./AgentBrandIcon";

type DisplayAmount = UsageAmount | TaskUsageAmount;

function isAgentAmount(usage: DisplayAmount): usage is UsageAmount {
  return "estimated_tokens_count" in usage;
}

function PrecisionNote({ usage }: { readonly usage: UsageAmount }) {
  const exact = exactUsageCounts(usage);
  return (
    <>
      {usage.estimated_tokens_count > 0 && (
        <p>
          估算 Token {usage.estimated_tokens_count} · 精确 {exact.exact_tokens_count ?? "—"}
        </p>
      )}
      {usage.estimated_cost_count > 0 && (
        <p>
          估算费用 {usage.estimated_cost_count} · 精确 {exact.exact_cost_count ?? "—"}
        </p>
      )}
      {usage.pending > 0 && <p className="warning">待结算 {usage.pending} 笔</p>}
    </>
  );
}

export function Costs({ usage }: { readonly usage: Pick<UsageAmount, "costs"> }) {
  const entries = Object.entries(usage.costs);
  if (!entries.length) return "未上报";
  return entries.map(([currency, minor]) => (
    <div key={currency} title={`${minor} minor ${currency}`}>
      {formatMinor(currency, minor)}
    </div>
  ));
}

function Limit({
  used,
  maximum,
  currency,
}: {
  readonly used?: string | null;
  readonly maximum: string;
  readonly currency?: string;
}) {
  // 只将 0–100 的展示百分比交给 progress，原始金额和 Token 始终无损。
  const percent = used == null ? null : (BigInt(used) * 100n) / BigInt(maximum);
  return (
    <>
      <p>限额 {currency ? formatMinor(currency, maximum) : maximum}</p>
      {percent !== null && (
        <progress
          data-exhausted={percent >= 100n}
          aria-label={currency ? `${currency} 限额进度` : "Token 限额进度"}
          max={100}
          value={String(percent > 100n ? 100n : percent)}
        />
      )}
    </>
  );
}

export function AmountCells({
  usage,
  limits,
}: {
  readonly usage: DisplayAmount;
  readonly limits?: UsageLimits;
}) {
  const cost = limits?.cost;
  const agent = isAgentAmount(usage) ? usage : null;
  return (
    <>
      <td className="amount">
        {usage.tokens ?? "未上报"}
        {limits?.tokens && <Limit maximum={limits.tokens} used={usage.tokens} />}
        {limits && !limits.tokens && <p>无限额</p>}
        {usage.missing_tokens > 0 && <p className="warning">缺报 {usage.missing_tokens} 笔</p>}
        {agent && <PrecisionNote usage={agent} />}
      </td>
      <td className="amount">
        <Costs usage={usage} />
        {cost && (
          <Limit maximum={cost.minor} used={usage.costs[cost.currency]} currency={cost.currency} />
        )}
        {limits && !cost && <p>无限额</p>}
        {usage.missing_cost > 0 && <p className="warning">缺报 {usage.missing_cost} 笔</p>}
      </td>
      <td>{usage.requests}</td>
    </>
  );
}

export function UsageGoalRow({ goal }: { readonly goal: UsageGoal }) {
  const [expanded, setExpanded] = useState(false);
  const root = goal.processes.find((proc) => proc.kind === "root");
  return (
    <>
      <tr data-selected={expanded}>
        <td>
          <button
            type="button"
            className="link"
            aria-expanded={expanded}
            onClick={() => setExpanded(!expanded)}
          >
            {expanded ? "▾" : "▸"} {goal.title}
          </button>
          <p>
            {goal.goal_id} · {goal.state}
          </p>
          {goal.exhausted && <p className="warning">{goal.exhausted_reason ?? "预算已耗尽"}</p>}
        </td>
        <td>
          {root?.model_name ?? "未知"}
          <p>{goal.process_exec_ms === null ? "时长未覆盖" : `${goal.process_exec_ms} ms`}</p>
        </td>
        <AmountCells usage={goal.usage} limits={goal.usage_limits} />
      </tr>
      {expanded &&
        goal.processes.map((proc) => (
          <tr data-process={proc.process_id} key={proc.process_id}>
            <td>
              ↳ {proc.kind}
              <p>{proc.process_id}</p>
            </td>
            <td>
              <span className="inline-flex items-center gap-1">
                <AgentBrandIcon presetId={proc.preset_id} size={13} />
                {proc.preset_id}
              </span>
              <p>
                {proc.model_name ?? "未知"} · {proc.reasoning_effort ?? "未指定"}
              </p>
            </td>
            <AmountCells usage={proc.usage} />
          </tr>
        ))}
    </>
  );
}
