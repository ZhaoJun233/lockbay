import { z } from "zod";
import {
  type AgentOsGoal,
  AgentOsGoalSchema,
  type AgentOsPreset,
  AgentOsPresetSchema,
  type AgentOsProcess,
  AgentOsProcessSchema,
  type ProcessAsk,
  ProcessAskSchema,
  type ReviewVerdict,
  ReviewVerdictSchema,
  type SkillIndex,
  SkillIndexSchema,
  type TranscriptEvent,
  TranscriptEventSchema,
} from "../types/agentOs";
import { type AgentOsSnapshot, AgentOsSnapshotSchema } from "../types/agentOsControl";
import {
  type CreateGoalPayload,
  type ProcessLog,
  ProcessLogSchema,
  type ProcessReview,
  ProcessReviewSchema,
  type ProcessUsage,
  ProcessUsageSchema,
  type ResumeGoalPayload,
  type UpdatePermissionPayload,
} from "../types/agentOsPayloads";
import { createTransport, DEFAULT_API_BASE_URL } from "./apiTransport";

const AgentOsPresetListSchema = z.array(AgentOsPresetSchema).readonly();
const AgentOsGoalListSchema = z.array(AgentOsGoalSchema).readonly();
const AgentOsProcessListSchema = z.array(AgentOsProcessSchema).readonly();
const ProcessAskListSchema = z.array(ProcessAskSchema).readonly();
const ReviewVerdictListSchema = z.array(ReviewVerdictSchema).readonly();
const TranscriptEventListSchema = z.array(TranscriptEventSchema).readonly();

function wsPath(wsId: string, suffix: string): string {
  return `/api/workspaces/${encodeURIComponent(wsId)}${suffix}`;
}

function goalPath(wsId: string, goalId: string, suffix = ""): string {
  return wsPath(wsId, `/goals/${encodeURIComponent(goalId)}${suffix}`);
}

function procPath(wsId: string, procId: string, suffix: string): string {
  return wsPath(wsId, `/processes/${encodeURIComponent(procId)}${suffix}`);
}

export function createAgentOsApi(baseUrl = DEFAULT_API_BASE_URL) {
  const { baseUrl: base, get, post, patch } = createTransport(baseUrl);

  return {
    baseUrl: base,
    listAgentOsPresets: (): Promise<readonly AgentOsPreset[]> =>
      get("/api/agent-os/presets", AgentOsPresetListSchema),

    listGoals: (wsId: string): Promise<readonly AgentOsGoal[]> =>
      get(wsPath(wsId, "/goals"), AgentOsGoalListSchema),

    createGoal: (wsId: string, body: CreateGoalPayload): Promise<AgentOsGoal> =>
      post(wsPath(wsId, "/goals"), AgentOsGoalSchema, body),

    sendGoalMessage: (wsId: string, goalId: string, content: string): Promise<AgentOsGoal> =>
      post(goalPath(wsId, goalId, "/message"), AgentOsGoalSchema, { content }),

    updateGoalPermission: (
      wsId: string,
      goalId: string,
      body: UpdatePermissionPayload,
    ): Promise<AgentOsGoal> =>
      patch(goalPath(wsId, goalId, "/permission"), AgentOsGoalSchema, body),

    cancelGoal: (wsId: string, goalId: string): Promise<AgentOsGoal> =>
      post(goalPath(wsId, goalId, "/cancel"), AgentOsGoalSchema),

    resumeGoal: (
      wsId: string,
      goalId: string,
      body: ResumeGoalPayload = {},
    ): Promise<AgentOsGoal> => post(goalPath(wsId, goalId, "/resume"), AgentOsGoalSchema, body),

    listGoalProcesses: (wsId: string, goalId: string): Promise<readonly AgentOsProcess[]> =>
      get(goalPath(wsId, goalId, "/processes"), AgentOsProcessListSchema),

    pauseProcess: (wsId: string, procId: string): Promise<AgentOsProcess> =>
      post(procPath(wsId, procId, "/pause"), AgentOsProcessSchema),

    resumeProcess: (wsId: string, procId: string): Promise<AgentOsProcess> =>
      post(procPath(wsId, procId, "/resume"), AgentOsProcessSchema),

    messageProcess: (wsId: string, procId: string, content: string): Promise<AgentOsProcess> =>
      post(procPath(wsId, procId, "/message"), AgentOsProcessSchema, { content }),

    cancelProcess: (wsId: string, procId: string): Promise<AgentOsProcess> =>
      post(procPath(wsId, procId, "/cancel"), AgentOsProcessSchema),

    getProcessLog: (wsId: string, procId: string): Promise<ProcessLog> =>
      get(procPath(wsId, procId, "/log"), ProcessLogSchema),

    getProcessReview: (wsId: string, procId: string): Promise<ProcessReview> =>
      get(procPath(wsId, procId, "/review"), ProcessReviewSchema),

    getProcessUsage: (wsId: string, procId: string): Promise<ProcessUsage> =>
      get(procPath(wsId, procId, "/usage"), ProcessUsageSchema),

    listGoalAsks: (
      wsId: string,
      goalId: string,
      openOnly = false,
    ): Promise<readonly ProcessAsk[]> => {
      const qs = openOnly ? "?open_only=true" : "";
      return get(goalPath(wsId, goalId, `/asks${qs}`), ProcessAskListSchema);
    },

    replyAsk: (wsId: string, askId: string, answer: string): Promise<ProcessAsk> =>
      post(wsPath(wsId, `/asks/${encodeURIComponent(askId)}/reply`), ProcessAskSchema, { answer }),

    listGoalVerdicts: (wsId: string, goalId: string): Promise<readonly ReviewVerdict[]> =>
      get(goalPath(wsId, goalId, "/verdicts"), ReviewVerdictListSchema),

    listWorkspaceSkills: (wsId: string): Promise<SkillIndex> =>
      get(wsPath(wsId, "/skills"), SkillIndexSchema),

    getWorkspaceSnapshot: (wsId: string): Promise<AgentOsSnapshot> =>
      get(wsPath(wsId, "/agent-os/snapshot"), AgentOsSnapshotSchema),

    listTranscriptAfter: (
      wsId: string,
      goalId: string,
      afterSeq = 0,
      limit = 200,
    ): Promise<readonly TranscriptEvent[]> => {
      const safeAfter = Math.max(0, Math.floor(afterSeq));
      const safeLimit = Math.min(500, Math.max(1, Math.floor(limit)));
      return get(
        goalPath(wsId, goalId, `/transcript?after_seq=${safeAfter}&limit=${safeLimit}`),
        TranscriptEventListSchema,
      );
    },

    listTranscriptTail: (
      wsId: string,
      goalId: string,
      limit = 200,
    ): Promise<readonly TranscriptEvent[]> => {
      const safeLimit = Math.min(500, Math.max(1, Math.floor(limit)));
      return get(
        goalPath(wsId, goalId, `/transcript?tail=true&limit=${safeLimit}`),
        TranscriptEventListSchema,
      );
    },

    listTranscriptBefore: (
      wsId: string,
      goalId: string,
      beforeSeq: number,
      limit = 200,
    ): Promise<readonly TranscriptEvent[]> => {
      const safeBefore = Math.max(1, Math.floor(beforeSeq));
      const safeLimit = Math.min(500, Math.max(1, Math.floor(limit)));
      return get(
        goalPath(wsId, goalId, `/transcript?before_seq=${safeBefore}&limit=${safeLimit}`),
        TranscriptEventListSchema,
      );
    },
  } as const;
}
