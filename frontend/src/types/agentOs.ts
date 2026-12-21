import { z } from "zod";

export const StageModeSchema = z.enum(["chat", "cli", "split"]);
export type StageMode = z.infer<typeof StageModeSchema>;

export const GoalStateSchema = z.enum([
  "ACTIVE",
  "WAITING_APPROVAL",
  "WAITING_INPUT",
  "REVIEWING",
  "COMPLETED",
  "FAILED",
  "CANCELLED",
]);
export type GoalState = z.infer<typeof GoalStateSchema>;

export const ProcessKindSchema = z.enum(["root", "worker", "probe", "reviewer"]);
export const ProcessStateSchema = z.enum([
  "STARTING",
  "RUNNING",
  "PAUSED",
  "WAITING_APPROVAL",
  "WAITING_INPUT",
  "COMPLETED",
  "FAILED",
  "CANCELLED",
  "REAPED",
]);

export const PermissionModeSchema = z.enum(["ask", "accept_edits", "auto", "full_access"]);
export type PermissionMode = z.infer<typeof PermissionModeSchema>;

export const IsolationModeSchema = z.enum(["shared_read_only", "shared_read_write", "worktree"]);
export type IsolationMode = z.infer<typeof IsolationModeSchema>;

const ContextModeSchema = z.enum(["persistent", "inherit", "fresh"]);

export const TranscriptKindSchema = z.enum([
  "text",
  "thinking",
  "tool_call",
  "tool_result",
  "diff",
  "status",
  "verdict",
  "handoff",
]);

const ReviewVerdictStatusSchema = z.enum(["PASS", "NEEDS_FIX"]);
const AskStatusSchema = z.enum(["OPEN", "ANSWERED", "CANCELLED"]);
const SkillScopeSchema = z.enum(["builtin", "user", "project"]);

const ChargeDtoSchema = z.object({ currency: z.string(), minor: z.number().int() }).readonly();
const LimitsDtoSchema = z
  .object({ tokens: z.number().int().nullable(), cost: ChargeDtoSchema.nullable() })
  .readonly();
export type LimitsDto = z.infer<typeof LimitsDtoSchema>;

export const AgentOsPresetSchema = z
  .object({
    preset_id: z.string(),
    label: z.string(),
    executable: z.string(),
    available: z.boolean(),
    resolved_path: z.string().nullable(),
    model_name: z.string().nullable(),
    default_cli_model: z.string().nullable(),
    reasoning_effort: z.string().nullable(),
    supported_reasoning_efforts: z.array(z.string()).readonly(),
  })
  .readonly();
export type AgentOsPreset = z.infer<typeof AgentOsPresetSchema>;

export const AgentOsGoalSchema = z
  .object({
    goal_id: z.string(),
    workspace_id: z.string(),
    title: z.string(),
    prompt: z.string(),
    state: GoalStateSchema,
    permission_mode: PermissionModeSchema,
    isolation_mode: IsolationModeSchema,
    generation: z.number().int().nonnegative(),
    model_name: z.string().nullable(),
    reasoning_effort: z.string().nullable(),
    reference_dirs: z.array(z.string()).readonly(),
    usage_limits: LimitsDtoSchema,
    root_process_id: z.string().nullable(),
    source_goal_id: z.string().nullable(),
    can_resume: z.boolean(),
    resume_reason: z.string().nullable(),
    created_at: z.string(),
    updated_at: z.string(),
  })
  .readonly();
export type AgentOsGoal = z.infer<typeof AgentOsGoalSchema>;

export const AgentOsProcessSchema = z
  .object({
    process_id: z.string(),
    goal_id: z.string(),
    parent_id: z.string().nullable(),
    kind: ProcessKindSchema,
    state: ProcessStateSchema,
    isolation_mode: IsolationModeSchema,
    context_mode: ContextModeSchema,
    cap_mask: z.number().int().nonnegative(),
    depth: z.number().int().nonnegative(),
    generation: z.number().int().nonnegative(),
    preset_id: z.string(),
    model_name: z.string().nullable(),
    reasoning_effort: z.string().nullable(),
    worktree_path: z.string().nullable(),
    snapshot_commit: z.string().nullable(),
    exit_summary: z.string().nullable(),
    created_at: z.string(),
    updated_at: z.string(),
  })
  .readonly();
export type AgentOsProcess = z.infer<typeof AgentOsProcessSchema>;

export const TranscriptEventSchema = z
  .object({
    goal_id: z.string(),
    seq: z.number().int().nonnegative(),
    process_id: z.string(),
    kind: TranscriptKindSchema,
    payload: z.unknown(),
    created_at: z.string(),
  })
  .readonly();
export type TranscriptEvent = z.infer<typeof TranscriptEventSchema>;

export const ProcessAskSchema = z
  .object({
    ask_id: z.string(),
    goal_id: z.string(),
    from_process_id: z.string(),
    to_process_id: z.string().nullable(),
    question: z.string(),
    answer: z.string().nullable(),
    escalated_to_user: z.boolean(),
    status: AskStatusSchema,
    created_at: z.string(),
    answered_at: z.string().nullable(),
  })
  .readonly();
export type ProcessAsk = z.infer<typeof ProcessAskSchema>;

const ReviewFindingSchema = z
  .object({ severity: z.string(), location: z.string().nullable(), message: z.string() })
  .readonly();

export const ReviewVerdictSchema = z
  .object({
    verdict_id: z.string(),
    goal_id: z.string(),
    reviewer_process_id: z.string(),
    target_process_id: z.string().nullable(),
    status: ReviewVerdictStatusSchema,
    summary: z.string(),
    findings: z.array(ReviewFindingSchema).readonly(),
    snapshot_commit: z.string().nullable(),
    created_at: z.string(),
  })
  .readonly();
export type ReviewVerdict = z.infer<typeof ReviewVerdictSchema>;

export const SkillSummarySchema = z
  .object({
    id: z.string(),
    name: z.string(),
    trigger_summary: z.string(),
    scope: SkillScopeSchema,
  })
  .readonly();
export type SkillSummary = z.infer<typeof SkillSummarySchema>;

export const SkillIndexSchema = z
  .object({
    version: z.number().int().nonnegative(),
    skills: z.array(SkillSummarySchema).readonly(),
  })
  .readonly();
export type SkillIndex = z.infer<typeof SkillIndexSchema>;
