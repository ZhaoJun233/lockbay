import type { AgentOsGoal, AgentOsPreset } from "../types/agentOs";
import type { ProcessUsage } from "../types/agentOsPayloads";
import { formatTokens } from "../types/usageLedger";
import { AgentBrandIcon } from "./AgentBrandIcon";
import { BorderlessSelect } from "./BorderlessSelect";

export function formatReasoningEffort(effort: string | null | undefined): string {
  if (!effort) return "High";
  const lower = effort.toLowerCase();
  if (lower === "xhigh") return "XHigh";
  return lower.charAt(0).toUpperCase() + lower.slice(1);
}

export function BudgetRing(props: {
  readonly usage: ProcessUsage | null;
  readonly tokenLimit: number | null;
}) {
  const usedRaw = props.usage?.tokens ?? "0";
  const used = BigInt(usedRaw);
  const limit = props.tokenLimit;
  const pct =
    limit && limit > 0 ? Math.min(1, Number((used * 10_000n) / BigInt(limit)) / 10_000) : 0;
  const radius = 6.5;
  const circ = 2 * Math.PI * radius;
  const dashOffset = circ * (1 - pct);
  const title = limit
    ? `Token 预算：${formatTokens(usedRaw)} / ${limit.toLocaleString()}`
    : `已用 Token：${formatTokens(usedRaw)}（无硬上限）`;

  return (
    <span
      title={title}
      data-budget-ring="true"
      className="inline-flex h-6 w-6 items-center justify-center text-[var(--text-muted)]"
    >
      <svg width={18} height={18} viewBox="0 0 18 18" aria-hidden="true">
        <circle
          cx="9"
          cy="9"
          r={radius}
          fill="none"
          stroke="var(--border-subtle)"
          strokeWidth="1.8"
        />
        <circle
          cx="9"
          cy="9"
          r={radius}
          fill="none"
          stroke={pct > 0.85 ? "var(--state-warning)" : "var(--state-running)"}
          strokeWidth="1.8"
          strokeDasharray={circ}
          strokeDashoffset={dashOffset}
          strokeLinecap="round"
          transform="rotate(-90 9 9)"
        />
      </svg>
    </span>
  );
}

export function ComposerModelControls(props: {
  readonly presets: readonly AgentOsPreset[];
  readonly activeGoal: AgentOsGoal | null;
  readonly selectedPresetId: string;
  readonly currentPreset: AgentOsPreset | null;
  readonly rootPresetId?: string;
  readonly effort: string;
  readonly onSelectPreset: (id: string) => void;
  readonly onSelectEffort: (effort: string) => void;
}) {
  const { presets, activeGoal, currentPreset } = props;
  const model = activeGoal?.model_name ?? currentPreset?.model_name ?? "Claude";
  const efforts =
    currentPreset && currentPreset.supported_reasoning_efforts.length > 0
      ? currentPreset.supported_reasoning_efforts
      : ["low", "medium", "high", "xhigh"];

  const presetOptions = presets.map((p) => ({
    value: p.preset_id,
    label: p.model_name ?? p.label,
    disabled: !p.available,
  }));
  const effortOptions = efforts.map((opt) => ({
    value: opt,
    label: formatReasoningEffort(opt),
  }));

  return (
    <div className="inline-flex items-center gap-1.5 text-2xs text-[var(--text-secondary)]">
      <AgentBrandIcon
        presetId={props.rootPresetId ?? currentPreset?.preset_id}
        modelName={model}
        size={15}
      />
      {presets.length > 0 && !activeGoal ? (
        <BorderlessSelect
          ariaLabel="选择模型预设"
          value={props.selectedPresetId}
          options={presetOptions}
          onChange={props.onSelectPreset}
          menuAlign="right"
          className="px-1.5 py-0.5 text-2xs font-medium text-[var(--text-primary)] hover:bg-[var(--bg-elevated)]"
        />
      ) : (
        <span className="font-medium text-[var(--text-primary)]">{model}</span>
      )}
      <BorderlessSelect
        ariaLabel="推理强度"
        value={activeGoal?.reasoning_effort ?? props.effort}
        options={effortOptions}
        onChange={props.onSelectEffort}
        menuAlign="right"
        className="px-1.5 py-0.5 text-2xs text-[var(--text-muted)] hover:bg-[var(--bg-elevated)] hover:text-[var(--text-primary)]"
      />
    </div>
  );
}
