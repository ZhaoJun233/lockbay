import { z } from "zod";
import { SafeIdSchema } from "./protocol";

const timestamp = z.string().datetime({ offset: true });
const count = z.number().int().safe().nonnegative();
const revisionSchema = z.number().int().safe().min(1);
const operationId = z.string().regex(/^[ -~]{1,128}$/);
export const TeardownWorktreeRequestSchema = z
  .object({ expected_revision: revisionSchema, operation_id: operationId })
  .strict();
export const TeardownWorktreeResponseSchema = z
  .object({
    worktree_id: SafeIdSchema,
    state: z.literal("removed"),
    revision: revisionSchema,
    operation_id: operationId,
    already_removed: z.boolean(),
  })
  .strict();
export type TeardownWorktreeRequest = z.infer<typeof TeardownWorktreeRequestSchema>;
export type TeardownWorktreeResponse = z.infer<typeof TeardownWorktreeResponseSchema>;

const item = z
  .object({
    worktree_id: SafeIdSchema,
    branch: z.string(),
    ownership: z.enum(["process", "task", "unknown"]),
    goal_id: z.string().nullable(),
    process_id: z.string().nullable(),
    revision: revisionSchema.nullable(),
    state: z
      .enum([
        "prepared",
        "running",
        "snapshot_ready",
        "merging",
        "merged",
        "failed_retained",
        "crash_retained",
        "conflict_retained",
        "cancelled_retained",
        "gc_eligible",
        "tearing_down",
        "removed",
        "unresolved",
      ])
      .nullable(),
    reason: z.string().nullable(),
    status: z.enum([
      "prepared",
      "running",
      "snapshot_ready",
      "merging",
      "merged",
      "failed_retained",
      "crash_retained",
      "conflict_retained",
      "cancelled_retained",
      "gc_eligible",
      "tearing_down",
      "removed",
      "unresolved",
      "task",
      "live",
      "unknown",
      "COMPLETED",
      "FAILED",
      "CANCELLED",
      "REAPED",
    ]),
    expires_at: timestamp.nullable(),
    retention_reason: z.enum([
      "unknown",
      "live",
      "task",
      "terminal_goal",
      "non_worker",
      "worker_ttl",
      "prepared",
      "running",
      "snapshot_ready",
      "merging",
      "merged",
      "failed_retained",
      "crash_retained",
      "conflict_retained",
      "cancelled_retained",
      "gc_eligible",
      "tearing_down",
      "removed",
      "unresolved",
    ]),
    can_merge: z.literal(false),
    can_teardown: z.boolean(),
    disabled_reason: z.string(),
  })
  .strict();
export type WorktreeLedgerItem = z.infer<typeof item>;
export const WorktreeLedgerSchema = z
  .object({
    as_of: timestamp,
    effective_ttl_ms: count,
    startup_ttl_ms: count,
    items: z.array(item),
  })
  .strict();

export const AuditResult = z.enum(["pending", "approved", "denied", "reused", "stopped"]);
export const AuditAction = z.enum([
  "git_config_override",
  "git_push",
  "destructive_git",
  "shell_context",
  "privilege_escalation",
  "shell_execution",
  "encoded_command",
  "network_transfer",
  "unparseable_command",
  "outside_workspace",
  "stop",
]);
const id = z.string().regex(/^[0-9a-f]{32}$/);
const eventSchema = z
  .object({
    utc_ms: count,
    event_id: id,
    correlation_id: id,
    action: AuditAction,
    result: AuditResult,
    reason_code: z.enum([
      "requested",
      "decision",
      "cancelled",
      "inactive",
      "worker",
      "hook",
      "kill",
      "drain",
    ]),
    reuse_scope: z.enum(["none", "task"]),
  })
  .strict();
export const AuditPageSchema = z
  .object({ status: z.enum(["ok", "missing"]), events: z.array(eventSchema).max(200) })
  .strict();
export type AuditEvent = z.infer<typeof eventSchema>;
export type AuditFilter = Partial<Pick<AuditEvent, "result" | "action" | "correlation_id">>;
export type AuditCursor = Pick<AuditEvent, "utc_ms" | "event_id">;
