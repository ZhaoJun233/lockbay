import { useState } from "react";
import type { AgentOsGoal, AgentOsProcess, ReviewVerdict } from "../types/agentOs";
import type { ProcessLog, ProcessReview, ProcessUsage } from "../types/agentOsPayloads";
import { exactUsageCounts, formatMinor, formatTokens } from "../types/usageLedger";
import { BorderlessSelect } from "./BorderlessSelect";
import { VerdictViewCard } from "./ChatVerdictCard";
import { RefreshIcon } from "./Icons";

export type ProcessSheetTab = "log" | "review" | "usage";

export interface ManualReviewSheetProps {
  readonly processes: readonly AgentOsProcess[];
  readonly selectedProcessId: string | null;
  readonly activeGoal: AgentOsGoal | null;
  readonly verdicts: readonly ReviewVerdict[];
  readonly log: ProcessLog | null;
  readonly review: ProcessReview | null;
  readonly usage: ProcessUsage | null;
  readonly loading: boolean;
  readonly error: string | null;
  readonly initialTab?: ProcessSheetTab;
  readonly onSelectProcess: (procId: string) => void;
  readonly onReload: () => void;
}

const SHEET_TABS: ReadonlyArray<{ readonly id: ProcessSheetTab; readonly label: string }> = [
  { id: "log", label: "运行日志" },
  { id: "review", label: "只读回看" },
  { id: "usage", label: "用量与预算" },
];

function UsageTabBody(props: {
  readonly usage: ProcessUsage | null;
  readonly goal: AgentOsGoal | null;
}) {
  const { usage, goal } = props;
  if (!usage) {
    return (
      <div className="p-4 text-xs text-[var(--text-muted)]">
        暂无该进程的 Token 与费用计量记录。
      </div>
    );
  }
  const costEntries = Object.entries(usage.costs);
  const exact = exactUsageCounts(usage);
  return (
    <div data-process-usage-view="true" className="space-y-3 p-3.5 text-xs">
      <div className="grid grid-cols-2 gap-2.5">
        <div className="rounded-xl bg-[var(--bg-card)] p-3">
          <div className="text-3xs text-[var(--text-muted)]">累计 Token</div>
          <div className="mt-0.5 font-mono text-sm font-semibold text-[var(--text-primary)] tabular-nums">
            {formatTokens(usage.tokens)}
          </div>
          {goal?.usage_limits.tokens && (
            <div className="mt-0.5 font-mono text-3xs text-[var(--text-muted)]">
              上限 {goal.usage_limits.tokens.toLocaleString()}
            </div>
          )}
        </div>
        <div className="rounded-xl bg-[var(--bg-card)] p-3">
          <div className="text-3xs text-[var(--text-muted)]">请求次数</div>
          <div className="mt-0.5 font-mono text-sm font-semibold text-[var(--text-primary)] tabular-nums">
            {usage.requests}
          </div>
          <div className="mt-0.5 font-mono text-3xs text-[var(--text-muted)]">
            缺 Token {usage.missing_tokens} · 缺费用 {usage.missing_cost}
          </div>
          <div className="mt-0.5 font-mono text-3xs text-[var(--text-muted)]">
            精确 Token {exact.exact_tokens_count ?? "—"} · 估算 {usage.estimated_tokens_count}
          </div>
          <div className="mt-0.5 font-mono text-3xs text-[var(--text-muted)]">
            精确费用 {exact.exact_cost_count ?? "—"} · 估算 {usage.estimated_cost_count} · 待结算{" "}
            {usage.pending}
          </div>
        </div>
      </div>

      <div className="rounded-xl bg-[var(--bg-card)] p-3">
        <div className="text-3xs font-medium text-[var(--text-muted)]">多币种费用明细</div>
        {costEntries.length === 0 ? (
          <p className="mt-1 text-2xs text-[var(--text-muted)]">暂无费用产生</p>
        ) : (
          <ul className="mt-1 space-y-1">
            {costEntries.map(([currency, minor]) => (
              <li
                key={currency}
                className="flex items-center justify-between font-mono text-2xs text-[var(--text-primary)] tabular-nums"
              >
                <span>{currency}</span>
                <span>{formatMinor(currency, minor)}</span>
              </li>
            ))}
          </ul>
        )}
      </div>
    </div>
  );
}

function ReviewTabBody(props: {
  readonly review: ProcessReview | null;
  readonly verdicts: readonly ReviewVerdict[];
}) {
  const { review, verdicts } = props;
  return (
    <div data-process-review-view="true" className="flex flex-1 flex-col overflow-auto p-3 text-xs">
      {review?.exit_summary && (
        <div className="mb-2.5 rounded-xl bg-[var(--bg-card)] px-3 py-2 text-2xs text-[var(--text-secondary)]">
          <span className="font-medium text-[var(--text-primary)]">退出摘要：</span>
          {review.exit_summary}
        </div>
      )}
      {review?.truncated && (
        <p className="mb-2 text-3xs text-[var(--state-warning)]">
          只读快照已截断，仅展示最近尾部内容。
        </p>
      )}
      {verdicts.map((v) => (
        <VerdictViewCard key={v.verdict_id} verdict={v} />
      ))}
      <pre className="flex-1 overflow-auto rounded-lg bg-[var(--bg-terminal)] p-3 font-mono text-2xs leading-relaxed whitespace-pre-wrap text-[var(--text-primary)]">
        {review?.content || "暂无该进程的只读回看输出。"}
      </pre>
    </div>
  );
}

function ProcessLogBody({ log }: { readonly log: ProcessLog | null }) {
  return (
    <div data-process-log-view="true" className="flex flex-1 flex-col overflow-hidden">
      {log?.truncated && (
        <div className="bg-amber-500/12 px-3 py-1 text-3xs text-[var(--state-warning)]">
          日志已截断，仅保留最新尾部输出。
        </div>
      )}
      <pre className="flex-1 overflow-auto bg-[var(--bg-terminal)] p-3 font-mono text-2xs leading-relaxed whitespace-pre-wrap text-[var(--text-primary)]">
        {log?.content || "暂无该进程的运行日志。"}
      </pre>
    </div>
  );
}

function SheetBody(props: ManualReviewSheetProps & { readonly tab: ProcessSheetTab }) {
  if (props.loading) {
    return (
      <div className="flex flex-1 items-center justify-center text-xs text-[var(--text-muted)]">
        正在读取进程快照...
      </div>
    );
  }
  if (props.tab === "usage") return <UsageTabBody usage={props.usage} goal={props.activeGoal} />;
  if (props.tab === "review")
    return <ReviewTabBody review={props.review} verdicts={props.verdicts} />;
  return <ProcessLogBody log={props.log} />;
}

export function ManualReviewSheet(props: ManualReviewSheetProps) {
  const [tab, setTab] = useState<ProcessSheetTab>(props.initialTab ?? "review");
  const { processes, selectedProcessId } = props;

  if (processes.length === 0 && !selectedProcessId) {
    return (
      <div className="flex flex-1 items-center justify-center p-6 text-center text-xs text-[var(--text-muted)]">
        当前会话暂无可检视的 Agent OS 进程。
      </div>
    );
  }

  return (
    <div data-manual-review-sheet="true" className="flex min-h-0 flex-1 flex-col overflow-hidden">
      <div className="flex shrink-0 flex-wrap items-center justify-between gap-2 bg-[var(--bg-chrome)] px-3 py-1.5">
        <div className="flex items-center gap-1">
          {SHEET_TABS.map((item) => (
            <button
              key={item.id}
              type="button"
              aria-pressed={tab === item.id}
              data-sheet-tab={item.id}
              onClick={() => setTab(item.id)}
              className={`ui-transition rounded-lg px-2.5 py-0.5 text-2xs font-medium ${
                tab === item.id
                  ? "bg-[var(--bg-elevated)] text-[var(--text-primary)]"
                  : "text-[var(--text-secondary)] hover:text-[var(--text-primary)]"
              }`}
            >
              {item.label}
            </button>
          ))}
        </div>

        <div className="flex items-center gap-1.5">
          {processes.length > 0 && (
            <BorderlessSelect
              ariaLabel="选择检视进程"
              value={selectedProcessId ?? ""}
              menuAlign="right"
              options={processes.map((proc) => ({
                value: proc.process_id,
                label: `${proc.kind} · ${proc.process_id} (${proc.state})`,
              }))}
              onChange={props.onSelectProcess}
              className="bg-[var(--bg-canvas)] px-2 py-0.5 font-mono text-3xs text-[var(--text-primary)] hover:bg-[var(--bg-elevated)]"
            />
          )}
          <button
            type="button"
            aria-label="刷新进程检视"
            disabled={props.loading}
            onClick={props.onReload}
            className="rounded-lg p-1 text-[var(--text-secondary)] hover:bg-[var(--bg-elevated)] hover:text-[var(--text-primary)] disabled:opacity-40"
          >
            <RefreshIcon className="h-3.5 w-3.5" />
          </button>
        </div>
      </div>

      {props.error && (
        <div className="bg-[var(--cta-danger-bg)] px-3 py-1.5 text-2xs text-[var(--state-danger)]">
          {props.error}
        </div>
      )}

      <SheetBody {...props} tab={tab} />
    </div>
  );
}
