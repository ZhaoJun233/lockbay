import { z } from "zod";
import {
  type WorkspaceInfo,
  WorkspaceInfoSchema,
  WorkspacesSnapshotResponseSchema,
} from "./workspaces";

export type { WorkspaceInfo };

const SAFE_ID_RE = /^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$/;
export const SafeIdSchema = z.string().regex(SAFE_ID_RE, "Invalid identifier format");
export const NonBlankStrSchema = z
  .string()
  .min(1)
  .refine((value) => value.trim().length > 0, "Value must not be empty or whitespace-only");

export const ErrorCodeSchema = z.enum([
  "VALIDATION_ERROR",
  "UNAUTHORIZED",
  "FORBIDDEN",
  "NOT_FOUND",
  "CONFLICT",
  "GIT_ERROR",
  "PROCESS_ERROR",
  "INTERNAL_ERROR",
]);
export type ErrorCode = z.infer<typeof ErrorCodeSchema>;

export const ErrorResponseSchema = z
  .object({
    code: ErrorCodeSchema,
    message: z.string(),
  })
  .readonly();

export const TaskStatusSchema = z.enum([
  "PENDING",
  "RUNNING",
  "WAITING_APPROVAL",
  "VERIFYING",
  "COMPLETED",
  "FAILED",
]);
export type TaskStatus = z.infer<typeof TaskStatusSchema>;

export const AgentStatusSchema = z.enum([
  "IDLE",
  "RUNNING",
  "WAITING_APPROVAL",
  "VERIFYING",
  "STOPPED",
  "FAILED",
]);
export type AgentStatus = z.infer<typeof AgentStatusSchema>;

export const RiskLevelSchema = z.enum(["SAFE", "REQUIRES_APPROVAL", "BLOCKED"]);

export const CliPresetIdSchema = z.enum(["claude", "codex", "gemini", "shell", "custom"]);
export type CliPresetId = z.infer<typeof CliPresetIdSchema>;

export const DesignAssetsSchema = z
  .object({
    note: z.string().regex(/^\.(?:lockbay|harness)\/design-notes\/dn-[0-9a-f]{12}\.md$/),
    screenshot: z
      .string()
      .regex(/^\.(?:lockbay|harness)\/design-captures\/cap-[0-9a-f]{12}\.png$/)
      .nullable(),
  })
  .readonly();
export type DesignAssets = z.infer<typeof DesignAssetsSchema>;

export const TaskSpecSchema = z
  .object({
    task_id: z.string(),
    title: z.string(),
    prompt: z.string(),
    design_assets: DesignAssetsSchema.nullable(),
    verify_cmd: z.string().nullable(),
    depends_on: z.array(z.string()).readonly(),
    status: TaskStatusSchema,
    assigned_agent_id: z.string().nullable(),
    worktree_id: z.string().nullable(),
    worktree_path: z.string().nullable(),
    base_commit: z.string().nullable(),
    snapshot_commit: z.string().nullable(),
    attempt_count: z.number().int().nonnegative(),
    summary_result: z.string().nullable(),
    created_at: z.string(),
    updated_at: z.string(),
  })
  .readonly();
export type TaskSpec = z.infer<typeof TaskSpecSchema>;

export const DiffFileStatSchema = z
  .object({
    path: z.string(),
    additions: z.number().int().nonnegative(),
    deletions: z.number().int().nonnegative(),
    status: z.enum(["modified", "added", "deleted", "renamed"]),
  })
  .readonly();
export type DiffFileStat = z.infer<typeof DiffFileStatSchema>;

export const MergeResultSchema = z
  .object({
    worktree_id: z.string(),
    merged: z.boolean(),
    target_branch: z.string(),
    merge_commit: z.string().nullable(),
    detail: z.string(),
  })
  .readonly();
export type MergeResult = z.infer<typeof MergeResultSchema>;

export const AgentSlotStateSchema = z
  .object({
    agent_id: z.string(),
    status: AgentStatusSchema,
    pid: z.number().int().nullable(),
    current_task_id: z.string().nullable(),
    preset_id: CliPresetIdSchema,
    worktree_id: z.string().nullable(),
    worktree_path: z.string().nullable(),
    last_error: z.string().nullable(),
  })
  .readonly();
export type AgentSlotState = z.infer<typeof AgentSlotStateSchema>;

export const ApprovalRequestSchema = z
  .object({
    request_id: z.string(),
    agent_id: z.string(),
    task_id: z.string().nullable(),
    action_type: z.string(),
    command: z.string(),
    cwd: z.string(),
    reason: z.string(),
    approved: z.boolean().nullable(),
    allow_task_similar: z.boolean(),
    created_at: z.string(),
  })
  .readonly();
export type ApprovalRequest = z.infer<typeof ApprovalRequestSchema>;

export const DirectoryEntrySchema = z
  .object({
    name: z.string(),
    path: z.string(),
    is_git_repo: z.boolean(),
  })
  .readonly();

export const CliPresetStatusSchema = z
  .object({
    preset_id: CliPresetIdSchema,
    label: z.string(),
    executable: z.string(),
    available: z.boolean(),
    resolved_path: z.string().nullable(),
  })
  .readonly();
export type CliPresetStatus = z.infer<typeof CliPresetStatusSchema>;

const LegacyWsEventSchema = z
  .discriminatedUnion("type", [
    z.object({
      type: z.literal("agent_status"),
      workspace_id: z.string(),
      payload: AgentSlotStateSchema,
    }),
    z.object({
      type: z.literal("task_updated"),
      workspace_id: z.string(),
      payload: TaskSpecSchema,
    }),
    z.object({
      type: z.literal("task_deleted"),
      workspace_id: z.string(),
      payload: z.object({ task_id: z.string() }).readonly(),
    }),
    z.object({
      type: z.literal("approval_required"),
      workspace_id: z.string(),
      payload: ApprovalRequestSchema,
    }),
    z.object({
      type: z.literal("approval_resolved"),
      workspace_id: z.string(),
      payload: ApprovalRequestSchema,
    }),
    z.object({
      type: z.literal("workspace_changed"),
      workspace_id: z.string(),
      payload: WorkspaceInfoSchema,
    }),
    z.object({
      type: z.literal("workspaces_changed"),
      payload: WorkspacesSnapshotResponseSchema,
    }),
  ])
  .readonly();
type LegacyWsEvent = z.infer<typeof LegacyWsEventSchema>;

export const WsEventSchema = LegacyWsEventSchema;
export type WsEvent = z.infer<typeof WsEventSchema>;
export type ScopedWsEvent = Exclude<LegacyWsEvent, { readonly type: "workspaces_changed" }>;

export const TerminalClientFrameSchema = z
  .discriminatedUnion("type", [
    z.object({ type: z.literal("input"), data: z.string() }),
    z.object({
      type: z.literal("resize"),
      cols: z.number().int().min(1).max(1000),
      rows: z.number().int().min(1).max(1000),
    }),
  ])
  .readonly();
export type TerminalClientFrame = z.infer<typeof TerminalClientFrameSchema>;

export type WsConnectionState = "connecting" | "open" | "reconnecting" | "closed";
