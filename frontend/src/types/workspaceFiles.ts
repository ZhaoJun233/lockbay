import { z } from "zod";
import { NonBlankStrSchema, SafeIdSchema } from "./protocol";

const WorkspaceFileEntrySchema = z
  .object({
    name: z.string(),
    rel_path: z.string(),
    is_dir: z.boolean(),
    size: z.number().int().nonnegative(),
    is_sensitive: z.boolean(),
    is_ignored: z.boolean(),
  })
  .readonly();
export type WorkspaceFileEntry = z.infer<typeof WorkspaceFileEntrySchema>;

export const WorkspaceFilesResponseSchema = z
  .object({
    root_label: z.string(),
    worktree_id: z.string().nullable(),
    current_rel_path: z.string(),
    entries: z.array(WorkspaceFileEntrySchema).readonly(),
  })
  .readonly();
export type WorkspaceFilesResponse = z.infer<typeof WorkspaceFilesResponseSchema>;

export const WorkspaceFilePreviewResponseSchema = z
  .object({
    rel_path: z.string(),
    worktree_id: z.string().nullable(),
    size: z.number().int().nonnegative(),
    line_count: z.number().int().nonnegative(),
    is_binary: z.boolean(),
    redacted: z.boolean(),
    truncated: z.boolean(),
    language_hint: z.string(),
    content: z.string().nullable(),
    etag: z.string().nullable(),
    mtime_ns: z.number().refine(Number.isInteger).nullable(),
    editable: z.boolean(),
    readonly_reason: z.string().nullable(),
  })
  .readonly();
export type WorkspaceFilePreviewResponse = z.infer<typeof WorkspaceFilePreviewResponseSchema>;

export const WriteWorkspaceFileRequestSchema = z
  .object({
    path: NonBlankStrSchema,
    worktree_id: SafeIdSchema.nullish(),
    content: z.string(),
    expected_etag: z.string().nullish(),
    force_overwrite: z.boolean().optional(),
  })
  .readonly();
export type WriteWorkspaceFileRequest = z.infer<typeof WriteWorkspaceFileRequestSchema>;

export const WriteWorkspaceFileResponseSchema = z
  .object({
    rel_path: z.string(),
    worktree_id: z.string().nullable(),
    size: z.number().int().nonnegative(),
    line_count: z.number().int().nonnegative(),
    etag: z.string(),
    mtime_ns: z.number().refine(Number.isInteger),
  })
  .readonly();
export type WriteWorkspaceFileResponse = z.infer<typeof WriteWorkspaceFileResponseSchema>;
