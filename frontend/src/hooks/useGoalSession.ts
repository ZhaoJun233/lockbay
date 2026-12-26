import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { createAgentOsApi } from "../services/agentOsApi";
import type { AgentOsGoal, AgentOsPreset, PermissionMode, SkillSummary } from "../types/agentOs";
import type { CreateGoalPayload } from "../types/agentOsPayloads";
import { createAgentOsRefresh } from "./agentOsRefresh";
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
  const scope = useMemo(() => ({ workspaceId: current, activeGoalId }), [current, activeGoalId]);
  const [failure, setFailure] = useState<{ scope: typeof scope; message: string } | null>(null);
  const scopeRef = useRef(scope);
  const loadSeqRef = useRef(0);
  const [sync] = useState(() => createAgentOsRefresh((goal: AgentOsGoal) => goal.goal_id));
  scopeRef.current = scope;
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

  const replaceGoals = useCallback(
    (goals: readonly AgentOsGoal[]) => {
      const selected = scopeRef.current.activeGoalId;
      if (selected !== null && !goals.some((goal) => goal.goal_id === selected)) sync.invalidate();
      update((prev) => refreshedGoalSelection(goals, prev));
    },
    [sync, update],
  );
  useEffect(() => {
    if (!current) return;
    return sync.subscribe(
      current,
      (snapshot) => replaceGoals(sortGoals(snapshot.goals)),
      (event) => {
        if (event.kind !== "goal_updated" || event.payload.workspace_id !== current) return;
        sync.record(event.payload);
        update((prev) =>
          refreshedGoalSelection(upsertGoal(prev?.goals ?? [], event.payload), prev),
        );
      },
    );
  }, [current, replaceGoals, sync, update]);

  const refreshGoals = useCallback(async (): Promise<void> => {
    if (!current || scopeRef.current.workspaceId !== current) return;
    const seq = ++loadSeqRef.current;
    const finish = sync.beginList();
    const [goalsRes, skillsRes] = await Promise.allSettled([
      api.listGoals(current),
      api.listWorkspaceSkills(current),
    ]);
    const changes = finish();
    if (seq !== loadSeqRef.current || scopeRef.current.workspaceId !== current) return;
    if (changes && goalsRes.status === "fulfilled") {
      replaceGoals(changes.reduce(upsertGoal, sortGoals(goalsRes.value)));
    }
    setSkills(skillsRes.status === "fulfilled" ? skillsRes.value.skills : []);
  }, [api, current, replaceGoals, sync]);
  useEffect(() => {
    setSkills([]);
    setFailure(null);
    void refreshGoals();
    return () => {
      sync.invalidate();
      loadSeqRef.current += 1;
    };
  }, [refreshGoals, sync]);

  const activeGoal = useMemo(
    () => goals.find((g) => g.goal_id === activeGoalId) ?? null,
    [activeGoalId, goals],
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

  const setGoalError = useCallback(
    (message: string | null, target = scope.activeGoalId) => {
      if (scopeRef.current !== scope || target !== scope.activeGoalId) return;
      setFailure(message === null ? null : { scope, message });
    },
    [scope],
  );
  const runGoalOp = useCallback(
    async (
      originWs: string,
      task: () => Promise<AgentOsGoal>,
      shouldSelect = false,
      draftGoalId?: string | null,
    ) => {
      if (scopeRef.current !== scope || scope.workspaceId !== originWs) return null;
      const release = draftGoalId === undefined ? undefined : beginDraft(originWs, draftGoalId);
      if (release === null) return null;
      setGoalError(null, draftGoalId);
      try {
        return await sync.runAction(task, (result, changed) => {
          if (scopeRef.current !== scope || result.workspace_id !== originWs) return;
          if (!changed) sync.record(result);
          update((prev = EMPTY_GOAL_SELECTION) => ({
            goals: changed ? prev.goals : upsertGoal(prev.goals, result),
            activeGoalId: shouldSelect ? result.goal_id : prev.activeGoalId,
          }));
        });
      } catch (err) {
        setGoalError(formatGoalError(err), draftGoalId);
        return null;
      } finally {
        release?.();
      }
    },
    [beginDraft, scope, setGoalError, sync, update],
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
  const selectGoal = useCallback(
    (id: string | null) => {
      if (id !== activeGoalId) sync.invalidate();
      select(id);
    },
    [activeGoalId, select, sync],
  );
  const startNewChat = useCallback((): void => {
    selectGoal(null);
    setFailure(null);
  }, [selectGoal]);
  const dismissGoalError = useCallback((): void => setFailure(null), []);

  return {
    agentOsPresets,
    goals,
    activeGoalId,
    activeGoal,
    ...resident,
    skills,
    submitting,
    goalError: failure?.scope === scope ? failure.message : null,
    selectGoal,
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
