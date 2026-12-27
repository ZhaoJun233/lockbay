import { z } from "zod";
import {
  AgentSlotStateSchema,
  ApprovalRequestSchema,
  type CliPresetId,
  CliPresetIdSchema,
  CliPresetStatusSchema,
  type DesignAssets,
  DesignAssetsSchema,
  DiffFileStatSchema,
  DirectoryEntrySchema,
  NonBlankStrSchema,
  SafeIdSchema,
  type TaskSpec,
  TaskSpecSchema,
} from "./protocol";

export { HealthResponseSchema } from "./workspaces";

export type TaskFormMode =
  | {
      readonly kind: "create";
      readonly initialTitle?: string;
      readonly initialPrompt?: string;
      readonly designAssets?: DesignAssets;
    }
  | { readonly kind: "retry"; readonly task: TaskSpec };

function validateCustomCmdRule(
  presetId: CliPresetId | undefined,
  customCmd: string | null | undefined,
  ctx: z.RefinementCtx,
  defaultPreset: CliPresetId = "shell",
): void {
  const effectivePreset = presetId ?? defaultPreset;
  const hasCustom = Boolean(customCmd && customCmd.trim().length > 0);
  if (effectivePreset === "custom" && !hasCustom) {
    ctx.addIssue({
      code: "custom",
      path: ["custom_cmd"],
      message: "custom_cmd is required when preset_id is 'custom'",
    });
  }
  if (effectivePreset !== "custom" && hasCustom) {
    ctx.addIssue({
      code: "custom",
      path: ["custom_cmd"],
      message: "custom_cmd is only allowed when preset_id is 'custom'",
    });
  }
}

export const DirectoryBrowseResponseSchema = z
  .object({
    current_path: z.string(),
    parent_path: z.string().nullable(),
    drives: z.array(z.string()).readonly(),
    entries: z.array(DirectoryEntrySchema).readonly(),
  })
  .readonly();
export type DirectoryBrowseResponse = z.infer<typeof DirectoryBrowseResponseSchema>;

export const CreateTaskRequestSchema = z
  .object({
    title: NonBlankStrSchema,
    prompt: NonBlankStrSchema,
    design_assets: DesignAssetsSchema.nullish(),
    verify_cmd: z.string().nullish(),
    depends_on: z.array(SafeIdSchema).readonly().optional(),
  })
  .readonly();
export type CreateTaskRequest = z.infer<typeof CreateTaskRequestSchema>;

const RetryTaskRequestSchema = z
  .object({
    prompt: NonBlankStrSchema.nullish(),
    verify_cmd: z.string().nullish(),
  })
  .readonly();
export type RetryTaskRequest = z.infer<typeof RetryTaskRequestSchema>;

export const DeleteTaskResponseSchema = z
  .object({
    task_id: z.string(),
    deleted: z.boolean(),
  })
  .readonly();
export type DeleteTaskResponse = z.infer<typeof DeleteTaskResponseSchema>;

export const TaskLogResponseSchema = z
  .object({
    task_id: z.string(),
    log: z.string(),
  })
  .readonly();
export type TaskLogResponse = z.infer<typeof TaskLogResponseSchema>;

export const AgentsSnapshotResponseSchema = z
  .object({
    orchestrator_running: z.boolean(),
    auto_fix_enabled: z.boolean(),
    agents: z.array(AgentSlotStateSchema).readonly(),
  })
  .readonly();
export type AgentsSnapshotResponse = z.infer<typeof AgentsSnapshotResponseSchema>;

export const StartAgentRequestSchema = z
  .object({
    preset_id: CliPresetIdSchema.optional(),
    custom_cmd: z.string().nullish(),
    use_worktree: z.boolean().optional(),
    verify_cmd: z.string().nullish(),
  })
  .superRefine((data, ctx) => {
    validateCustomCmdRule(data.preset_id, data.custom_cmd, ctx);
  })
  .readonly();
export type StartAgentRequest = z.infer<typeof StartAgentRequestSchema>;

export const KillAgentResponseSchema = z
  .object({
    agent_id: z.string(),
    killed: z.boolean(),
  })
  .readonly();
export type KillAgentResponse = z.infer<typeof KillAgentResponseSchema>;

export const StartOrchestratorRequestSchema = z
  .object({
    agent_ids: z.array(SafeIdSchema).min(1).max(4).readonly().optional(),
    preset_id: CliPresetIdSchema.optional(),
    custom_cmd: z.string().nullish(),
    auto_fix: z.boolean().optional(),
    task_timeout_sec: z.number().positive().max(86400).optional(),
    verify_timeout_sec: z.number().positive().max(86400).optional(),
  })
  .superRefine((data, ctx) => {
    validateCustomCmdRule(data.preset_id, data.custom_cmd, ctx, "claude");
    if ((data.preset_id ?? "claude") === "shell") {
      ctx.addIssue({
        code: "custom",
        path: ["preset_id"],
        message: "Interactive 'shell' preset is for manual terminals only",
      });
    }
    if (data.agent_ids && new Set(data.agent_ids).size !== data.agent_ids.length) {
      ctx.addIssue({
        code: "custom",
        path: ["agent_ids"],
        message: "agent_ids must contain unique slot identifiers",
      });
    }
  })
  .readonly();
export type StartOrchestratorRequest = z.infer<typeof StartOrchestratorRequestSchema>;

export const OrchestratorStateResponseSchema = z
  .object({
    orchestrator_running: z.boolean(),
    auto_fix_enabled: z.boolean(),
    active_agent_ids: z.array(z.string()).readonly(),
  })
  .readonly();
export type OrchestratorStateResponse = z.infer<typeof OrchestratorStateResponseSchema>;

export const WorktreeDiffResponseSchema = z
  .object({
    worktree_id: z.string(),
    base_commit: z.string().nullable(),
    diff: z.string(),
    files: z.array(DiffFileStatSchema).readonly(),
  })
  .readonly();
export type WorktreeDiffResponse = z.infer<typeof WorktreeDiffResponseSchema>;

export const RemoveWorktreeResponseSchema = z
  .object({
    worktree_id: z.string(),
    removed: z.boolean(),
  })
  .readonly();
export type RemoveWorktreeResponse = z.infer<typeof RemoveWorktreeResponseSchema>;

const ResolveApprovalRequestSchema = z
  .object({
    approved: z.boolean(),
    allow_task_similar: z.boolean().optional(),
  })
  .readonly();
export type ResolveApprovalRequest = z.infer<typeof ResolveApprovalRequestSchema>;

export const TaskListResponseSchema = z.array(TaskSpecSchema).readonly();
export const PresetListResponseSchema = z.array(CliPresetStatusSchema).readonly();
export const ApprovalListResponseSchema = z.array(ApprovalRequestSchema).readonly();

export {
  type WorkspaceFileEntry,
  type WorkspaceFilePreviewResponse,
  WorkspaceFilePreviewResponseSchema,
  type WorkspaceFilesResponse,
  WorkspaceFilesResponseSchema,
  type WriteWorkspaceFileRequest,
  WriteWorkspaceFileRequestSchema,
  type WriteWorkspaceFileResponse,
  WriteWorkspaceFileResponseSchema,
} from "./workspaceFiles";
