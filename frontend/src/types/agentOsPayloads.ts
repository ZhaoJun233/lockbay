import { z } from "zod";
import {
  AgentOsGoalSchema,
  AgentOsProcessSchema,
  type IsolationMode,
  type LimitsDto,
  type PermissionMode,
  ProcessAskSchema,
  ReviewVerdictSchema,
} from "./agentOs";
import { CurrencyCode, DecimalString, UsageCount } from "./usageLedger";

export const ProcessLogSchema = z
  .object({
    process_id: z.string(),
    content: z.string(),
    truncated: z.boolean(),
  })
  .readonly();
export type ProcessLog = z.infer<typeof ProcessLogSchema>;

export const ProcessReviewSchema = z
  .object({
    process_id: z.string(),
    content: z.string(),
    truncated: z.boolean(),
    exit_summary: z.string().nullable(),
  })
  .readonly();
export type ProcessReview = z.infer<typeof ProcessReviewSchema>;

export const ProcessUsageSchema = z
  .object({
    process_id: z.string(),
    goal_id: z.string(),
    tokens: DecimalString.nullable(),
    costs: z.record(CurrencyCode, DecimalString).readonly(),
    requests: UsageCount,
    missing_tokens: UsageCount,
    missing_cost: UsageCount,
    estimated_tokens_count: UsageCount,
    estimated_cost_count: UsageCount,
    pending: UsageCount,
  })
  .readonly();
export type ProcessUsage = z.infer<typeof ProcessUsageSchema>;

export interface CreateGoalPayload {
  readonly title: string;
  readonly prompt: string;
  readonly preset_id?: string;
  readonly model_name?: string | null;
  readonly reasoning_effort?: string | null;
  readonly custom_cmd?: string | null;
  readonly permission_mode?: PermissionMode;
  readonly isolation_mode?: IsolationMode;
  readonly max_turns?: number | null;
  readonly context_threshold_pct?: number | null;
  readonly max_exec_ms?: number | null;
  readonly reference_dirs?: readonly string[];
  readonly usage_limits?: LimitsDto | null;
}

export interface UpdatePermissionPayload {
  readonly permission_mode: PermissionMode;
  readonly reasoning_effort?: string | null;
}

export interface ResumeGoalPayload {
  readonly idempotency_key?: string | null;
  readonly title?: string | null;
  readonly prompt?: string | null;
  readonly preset_id?: string | null;
  readonly model_name?: string | null;
  readonly reasoning_effort?: string | null;
  readonly custom_cmd?: string | null;
  readonly permission_mode?: PermissionMode | null;
  readonly isolation_mode?: IsolationMode | null;
  readonly usage_limits?: LimitsDto | null;
  readonly max_turns?: number | null;
  readonly context_threshold_pct?: number | null;
  readonly max_exec_ms?: number | null;
}

export const AgentOsWsEventSchema = z
  .discriminatedUnion("type", [
    z.object({
      type: z.literal("goal_updated"),
      workspace_id: z.string(),
      payload: AgentOsGoalSchema,
    }),
    z.object({
      type: z.literal("process_updated"),
      workspace_id: z.string(),
      payload: AgentOsProcessSchema,
    }),
    z.object({
      type: z.literal("process_reaped"),
      workspace_id: z.string(),
      payload: AgentOsProcessSchema,
    }),
    z.object({
      type: z.literal("process_ask_required"),
      workspace_id: z.string(),
      payload: ProcessAskSchema,
    }),
    z.object({
      type: z.literal("review_completed"),
      workspace_id: z.string(),
      payload: ReviewVerdictSchema,
    }),
  ])
  .readonly();
export type AgentOsWsEvent = z.infer<typeof AgentOsWsEventSchema>;

const AGENT_OS_EVENTS = new Set<string>([
  "goal_updated",
  "process_updated",
  "process_reaped",
  "process_ask_required",
  "review_completed",
]);

export function isAgentOsWsEvent(event: { readonly type: string }): event is AgentOsWsEvent {
  return AGENT_OS_EVENTS.has(event.type);
}
