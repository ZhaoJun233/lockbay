import { z } from "zod";
import {
  AgentOsGoalSchema,
  AgentOsProcessSchema,
  ProcessAskSchema,
  ReviewVerdictSchema,
} from "./agentOs";

/** 非负十进制整数字符串（禁止前导零、小数值、符号与空白），JS 侧统一用 BigInt 比较。 */
export const DecimalSeqSchema = z
  .string()
  .regex(/^(0|[1-9][0-9]*)$/, "Expected decimal non-negative integer string");
const PositiveDecimalSeqSchema = DecimalSeqSchema.refine(
  (value) => value !== "0",
  "Expected decimal integer string >= 1",
);

const ResyncReasonSchema = z.enum([
  "missing_cursor",
  "epoch_mismatch",
  "pruned",
  "ahead_of_head",
  "gap_detected",
  "lagged",
]);
const eventEnvelope = {
  type: z.literal("event"),
  workspace_id: z.string(),
  epoch: z.string(),
  payload_version: z.number().int().min(1).max(Number.MAX_SAFE_INTEGER),
  created_at_ms: z.number().int().nonnegative().max(Number.MAX_SAFE_INTEGER),
};

const GoalUpdatedFrameSchema = z.object({
  ...eventEnvelope,
  kind: z.literal("goal_updated"),
  seq: PositiveDecimalSeqSchema,
  payload: AgentOsGoalSchema,
});

const ProcessUpdatedFrameSchema = z.object({
  ...eventEnvelope,
  kind: z.literal("process_updated"),
  seq: PositiveDecimalSeqSchema,
  payload: AgentOsProcessSchema,
});

const ProcessReapedFrameSchema = z.object({
  ...eventEnvelope,
  kind: z.literal("process_reaped"),
  seq: PositiveDecimalSeqSchema,
  payload: AgentOsProcessSchema,
});

const ProcessAskRequiredFrameSchema = z.object({
  ...eventEnvelope,
  kind: z.literal("process_ask_required"),
  seq: PositiveDecimalSeqSchema,
  payload: ProcessAskSchema,
});

const ReviewCompletedFrameSchema = z.object({
  ...eventEnvelope,
  kind: z.literal("review_completed"),
  seq: PositiveDecimalSeqSchema,
  payload: ReviewVerdictSchema,
});

const WorkspaceEventFrameSchema = z
  .discriminatedUnion("kind", [
    GoalUpdatedFrameSchema,
    ProcessUpdatedFrameSchema,
    ProcessReapedFrameSchema,
    ProcessAskRequiredFrameSchema,
    ReviewCompletedFrameSchema,
  ])
  .readonly();
export type WorkspaceEventFrame = z.infer<typeof WorkspaceEventFrameSchema>;

const ResyncRequiredFrameSchema = z
  .object({
    type: z.literal("resync_required"),
    workspace_id: z.string(),
    epoch: z.string(),
    pruned_through: DecimalSeqSchema,
    high_seq: DecimalSeqSchema,
    reason: ResyncReasonSchema,
  })
  .readonly();
export type ResyncRequiredFrame = z.infer<typeof ResyncRequiredFrameSchema>;

export const WorkspaceControlWsFrameSchema = z.union([
  WorkspaceEventFrameSchema,
  ResyncRequiredFrameSchema,
]);
export type WorkspaceControlWsFrame = z.infer<typeof WorkspaceControlWsFrameSchema>;

export const AgentOsSnapshotSchema = z
  .object({
    workspace_id: z.string(),
    epoch: z.string(),
    watermark: DecimalSeqSchema,
    pruned_through: DecimalSeqSchema,
    goals: z.array(AgentOsGoalSchema).readonly(),
    processes: z.array(AgentOsProcessSchema).readonly(),
    open_asks: z.array(ProcessAskSchema).readonly(),
    verdicts: z.array(ReviewVerdictSchema).readonly(),
  })
  .readonly();
export type AgentOsSnapshot = z.infer<typeof AgentOsSnapshotSchema>;
