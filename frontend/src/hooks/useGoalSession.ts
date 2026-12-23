import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { createAgentOsApi } from "../services/agentOsApi";
import type { AgentOsGoal, AgentOsPreset, PermissionMode, SkillSummary } from "../types/agentOs";
import type { CreateGoalPayload } from "../types/agentOsPayloads";
import { subscribeAgentOsEvent } from "./agentOsEventBus";
import {
  createResumeIdempotencyKey,
  EMPTY_GOAL_SELECTION,
  formatGoalError,
  refreshedGoalSelection,
  sortGoals,
  upsertGoal,
  useGoalSelections,
} from "./goalSessionHelpers";
import { useResidentTranscript } from "./useResidentTranscript";

export interface UseGoalSessionOptions {
  readonly workspaceId: string | null;
  readonly workspaceIds?: readonly string[];
  readonly apiBaseUrl?: string;
  readonly enabled?: boolean;
}

export function useGoalSession(options: UseGoalSessionOptions) {
  const { workspaceId, apiBaseUrl, enabled = true } = options;
  const api = useMemo(() => createAgentOsApi(apiBaseUrl), [apiBaseUrl]);
  const [agentOsPresets, setAgentOsPresets] = useState<readonly AgentOsPreset[]>([]);
  const ids = enabled ? (options.workspaceIds ?? (workspaceId ? [workspaceId] : [])) : [];
  const current = enabled ? workspaceId : null;
  const { goals, activeGoalId, update, select } = useGoalSelections(current, ids);
  const resident = useResidentTranscript(api, ids, current, activeGoalId);
  const [skills, setSkills] = useState<readonly SkillSummary[]>([]);
  const pending = useRef(new Map<string, symbol>());
  const resumeKeysRef = useRef(new Map<string, string>());
  const [submittingKeys, setSubmittingKeys] = useState<ReadonlySet<string>>(new Set());
  const submitting = submittingKeys.has(JSON.stringify([workspaceId, activeGoalId]));
  const [goalError, setGoalError] = useState<string | null>(null);
  const workspaceIdRef = useRef<string | null>(workspaceId);
  const loadSeqRef = useRef(0);
  const snapshotSeq = useRef(0);
  workspaceIdRef.current = workspaceId;
  useEffect(() => {
    if (!enabled) return;
    let alive = true;
    void api
      .listAgentOsPresets()
      .then((list) => alive && setAgentOsPresets(list))
      .catch(() => {});
    return () => {
      alive = false;
    };
  }, [api, enabled]);

  const refreshGoals = useCallback(async (): Promise<void> => {
    const seq = ++loadSeqRef.current;
    const generation = snapshotSeq.current;
    const originWs = workspaceId;
    if (!enabled || !originWs) {
      setSkills([]);
      return;
    }
    const [goalsRes, skillsRes] = await Promise.allSettled([
      api.listGoals(originWs),
      api.listWorkspaceSkills(originWs),
    ]);
    if (seq !== loadSeqRef.current || workspaceIdRef.current !== originWs) return;
    if (generation === snapshotSeq.current && goalsRes.status === "fulfilled") {
      const sorted = sortGoals(goalsRes.value);
      update((prev) => refreshedGoalSelection(sorted, prev));
    }
    setSkills(skillsRes.status === "fulfilled" ? skillsRes.value.skills : []);
  }, [api, enabled, workspaceId, update]);
  useEffect(() => {
    setSkills([]);
    setGoalError(null);
    void refreshGoals();
    return () => {
      loadSeqRef.current += 1;
    };
  }, [refreshGoals]);

  useEffect(() => {
    if (!enabled || !workspaceId) return;
    return subscribeAgentOsEvent((notification) => {
      if (notification.type === "snapshot") {
        if (notification.snapshot.workspace_id !== workspaceId) return;
        snapshotSeq.current += 1;
        const snapshotGoals = sortGoals(notification.snapshot.goals);
        update((prev = EMPTY_GOAL_SELECTION) => refreshedGoalSelection(snapshotGoals, prev));
        return;
      }
      const ev = notification.event;
      if (ev.workspace_id === workspaceId && ev.kind === "goal_updated") {
        update((prev = EMPTY_GOAL_SELECTION) => ({
          ...prev,
          goals: upsertGoal(prev.goals, ev.payload),
        }));
      }
    });
  }, [enabled, workspaceId, update]);

  const activeGoal = useMemo(
    () => goals.find((g) => g.goal_id === activeGoalId) ?? null,
    [activeGoalId, goals],
  );

  const commitGoalResult = useCallback(
    (originWs: string, result: AgentOsGoal, shouldSelect: boolean): void => {
      if (workspaceIdRef.current !== originWs || result.workspace_id !== originWs) return;
      update((prev = EMPTY_GOAL_SELECTION) => ({
        goals: upsertGoal(prev.goals, result),
        activeGoalId: shouldSelect ? result.goal_id : prev.activeGoalId,
      }));
    },
    [update],
  );

  const beginDraft = useCallback((ws: string, goalId: string | null) => {
    const key = JSON.stringify([ws, goalId]);
    if (pending.current.has(key)) return null;
    const request = Symbol();
    pending.current.set(key, request);
    setSubmittingKeys(new Set(pending.current.keys()));
    return () => {
      if (pending.current.get(key) !== request) return;
      pending.current.delete(key);
      setSubmittingKeys(new Set(pending.current.keys()));
    };
  }, []);

  const runGoalOp = useCallback(
    async (
      originWs: string,
      task: () => Promise<AgentOsGoal>,
      shouldSelect = false,
      draftGoalId?: string | null,
    ) => {
      const release = draftGoalId === undefined ? undefined : beginDraft(originWs, draftGoalId);
      if (release === null) return null;
      setGoalError(null);
      try {
        const result = await task();
        commitGoalResult(originWs, result, shouldSelect);
        return result;
      } catch (err) {
        if (workspaceIdRef.current === originWs) setGoalError(formatGoalError(err));
        return null;
      } finally {
        release?.();
      }
    },
    [beginDraft, commitGoalResult],
  );

  const createGoal = useCallback(
    (payload: CreateGoalPayload) =>
      workspaceId
        ? runGoalOp(workspaceId, () => api.createGoal(workspaceId, payload), true, null)
        : Promise.resolve(null),
    [api, runGoalOp, workspaceId],
  );
  const sendGoalMessage = useCallback(
    (content: string) =>
      workspaceId && activeGoalId
        ? runGoalOp(
            workspaceId,
            () => api.sendGoalMessage(workspaceId, activeGoalId, content),
            false,
            activeGoalId,
          )
        : Promise.resolve(null),
    [activeGoalId, api, runGoalOp, workspaceId],
  );
  const resumeGoal = useCallback(
    async (goalId?: string) => {
      const targetId = goalId ?? activeGoalId;
      if (!workspaceId || !targetId) return null;
      const cacheKey = `${workspaceId}:${targetId}`;
      let idempotencyKey = resumeKeysRef.current.get(cacheKey);
      if (!idempotencyKey) {
        idempotencyKey = createResumeIdempotencyKey(targetId);
        resumeKeysRef.current.set(cacheKey, idempotencyKey);
      }
      const res = await runGoalOp(
        workspaceId,
        () => api.resumeGoal(workspaceId, targetId, { idempotency_key: idempotencyKey }),
        true,
        targetId,
      );
      if (res) resumeKeysRef.current.delete(cacheKey);
      return res;
    },
    [activeGoalId, api, runGoalOp, workspaceId],
  );
  const updatePermission = useCallback(
    (mode: PermissionMode, reasoningEffort?: string | null) =>
      workspaceId && activeGoalId
        ? runGoalOp(workspaceId, () =>
            api.updateGoalPermission(workspaceId, activeGoalId, {
              permission_mode: mode,
              ...(reasoningEffort !== undefined ? { reasoning_effort: reasoningEffort } : {}),
            }),
          )
        : Promise.resolve(null),
    [activeGoalId, api, runGoalOp, workspaceId],
  );
  const cancelGoal = useCallback(
    () =>
      workspaceId && activeGoalId
        ? runGoalOp(workspaceId, () => api.cancelGoal(workspaceId, activeGoalId))
        : Promise.resolve(null),
    [activeGoalId, api, runGoalOp, workspaceId],
  );
  const startNewChat = useCallback((): void => {
    select(null);
    setGoalError(null);
  }, [select]);
  const dismissGoalError = useCallback((): void => setGoalError(null), []);

  return {
    agentOsPresets,
    goals,
    activeGoalId,
    activeGoal,
    transcript: resident.transcript,
    transcriptStatus: resident.transcriptStatus,
    hasMoreHistory: resident.hasMoreHistory,
    hasNewerGap: resident.hasNewerGap,
    missedLiveCount: resident.missedLiveCount,
    loadingHistory: resident.loadingHistory,
    historyError: resident.historyError,
    prependCount: resident.prependCount,
    jumpToLatestCount: resident.jumpToLatestCount,
    loadOlderHistory: resident.loadOlderHistory,
    jumpToLatest: resident.jumpToLatest,
    retryInitialLoad: resident.retryInitialLoad,
    skills,
    submitting,
    goalError,
    selectGoal: select,
    startNewChat,
    createGoal,
    sendGoalMessage,
    resumeGoal,
    updatePermission,
    cancelGoal,
    refreshGoals,
    dismissGoalError,
  };
}
