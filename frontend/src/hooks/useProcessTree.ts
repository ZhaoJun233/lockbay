import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { createAgentOsApi } from "../services/agentOsApi";
import type { AgentOsProcess, ProcessAsk, ReviewVerdict } from "../types/agentOs";
import type { WorkspaceEventFrame } from "../types/agentOsControl";
import { subscribeAgentOsEvent } from "./agentOsEventBus";

export interface UseProcessTreeOptions {
  readonly workspaceId: string | null;
  readonly goalId: string | null;
  readonly apiBaseUrl?: string;
}

function upsertById<T>(list: readonly T[], next: T, getId: (item: T) => string): readonly T[] {
  const id = getId(next);
  const idx = list.findIndex((item) => getId(item) === id);
  return idx >= 0 ? list.map((item, i) => (i === idx ? next : item)) : [...list, next];
}

function routeProcessEvent(
  event: WorkspaceEventFrame,
  goalId: string,
  setters: {
    readonly onProcess: (proc: AgentOsProcess) => void;
    readonly onAsk: (ask: ProcessAsk) => void;
    readonly onVerdict: (verdict: ReviewVerdict) => void;
  },
): void {
  if (event.kind === "goal_updated") return;
  if (event.payload.goal_id !== goalId) return;
  if (event.kind === "process_updated" || event.kind === "process_reaped") {
    setters.onProcess(event.payload);
  } else if (event.kind === "process_ask_required") {
    setters.onAsk(event.payload);
  } else if (event.kind === "review_completed") {
    setters.onVerdict(event.payload);
  }
}

export function useProcessTree(options: UseProcessTreeOptions) {
  const { workspaceId, goalId, apiBaseUrl } = options;
  const api = useMemo(() => createAgentOsApi(apiBaseUrl), [apiBaseUrl]);
  const [processes, setProcesses] = useState<readonly AgentOsProcess[]>([]);
  const [asks, setAsks] = useState<readonly ProcessAsk[]>([]);
  const [verdicts, setVerdicts] = useState<readonly ReviewVerdict[]>([]);
  const [busyProcessIds, setBusyProcessIds] = useState<ReadonlySet<string>>(() => new Set());
  const scopeRef = useRef({ workspaceId, goalId });
  const loadSeqRef = useRef(0);
  scopeRef.current = { workspaceId, goalId };

  const isCurrentScope = useCallback(
    (ws: string | null, goal: string | null): boolean =>
      scopeRef.current.workspaceId === ws && scopeRef.current.goalId === goal,
    [],
  );

  const refresh = useCallback(async (): Promise<void> => {
    const seq = ++loadSeqRef.current;
    if (!workspaceId || !goalId) {
      setProcesses([]);
      setAsks([]);
      setVerdicts([]);
      return;
    }
    const [procsRes, asksRes, verdictsRes] = await Promise.allSettled([
      api.listGoalProcesses(workspaceId, goalId),
      api.listGoalAsks(workspaceId, goalId, true),
      api.listGoalVerdicts(workspaceId, goalId),
    ]);
    if (seq !== loadSeqRef.current || !isCurrentScope(workspaceId, goalId)) return;
    setProcesses(procsRes.status === "fulfilled" ? procsRes.value : []);
    setAsks(asksRes.status === "fulfilled" ? asksRes.value : []);
    setVerdicts(verdictsRes.status === "fulfilled" ? verdictsRes.value : []);
  }, [api, goalId, isCurrentScope, workspaceId]);

  useEffect(() => {
    setProcesses([]);
    setAsks([]);
    setVerdicts([]);
    void refresh();
    return () => {
      loadSeqRef.current += 1;
    };
  }, [refresh]);

  useEffect(() => {
    if (!workspaceId || !goalId) return;
    return subscribeAgentOsEvent((notification) => {
      if (notification.type === "snapshot") {
        const snapshot = notification.snapshot;
        if (snapshot.workspace_id !== workspaceId) return;
        loadSeqRef.current += 1;
        setProcesses(snapshot.processes.filter((proc) => proc.goal_id === goalId));
        setAsks(snapshot.open_asks.filter((ask) => ask.goal_id === goalId));
        setVerdicts(snapshot.verdicts.filter((verdict) => verdict.goal_id === goalId));
        return;
      }
      const event = notification.event;
      if (event.workspace_id !== workspaceId) return;
      routeProcessEvent(event, goalId, {
        onProcess: (proc) => setProcesses((prev) => upsertById(prev, proc, (p) => p.process_id)),
        onAsk: (ask) => setAsks((prev) => upsertById(prev, ask, (a) => a.ask_id)),
        onVerdict: (verdict) =>
          setVerdicts((prev) => upsertById(prev, verdict, (v) => v.verdict_id)),
      });
    });
  }, [goalId, workspaceId]);

  const withBusy = useCallback(async <T>(id: string, task: () => Promise<T>): Promise<T | null> => {
    setBusyProcessIds((prev) => new Set(prev).add(id));
    try {
      return await task();
    } catch {
      return null;
    } finally {
      setBusyProcessIds((prev) => {
        const next = new Set(prev);
        next.delete(id);
        return next;
      });
    }
  }, []);

  const runProcessOp = useCallback(
    (procId: string, op: (ws: string) => Promise<AgentOsProcess>) => {
      const originWs = workspaceId;
      const originGoal = goalId;
      if (!originWs) return Promise.resolve(null);
      return withBusy(procId, async () => {
        const updated = await op(originWs);
        if (isCurrentScope(originWs, originGoal) && updated.goal_id === originGoal) {
          setProcesses((prev) => upsertById(prev, updated, (p) => p.process_id));
        }
        return updated;
      });
    },
    [goalId, isCurrentScope, withBusy, workspaceId],
  );

  const pauseProcess = useCallback(
    (procId: string) => runProcessOp(procId, (ws) => api.pauseProcess(ws, procId)),
    [api, runProcessOp],
  );
  const resumeProcess = useCallback(
    (procId: string) => runProcessOp(procId, (ws) => api.resumeProcess(ws, procId)),
    [api, runProcessOp],
  );
  const messageProcess = useCallback(
    (procId: string, content: string) =>
      runProcessOp(procId, (ws) => api.messageProcess(ws, procId, content)),
    [api, runProcessOp],
  );
  const cancelProcess = useCallback(
    (procId: string) => runProcessOp(procId, (ws) => api.cancelProcess(ws, procId)),
    [api, runProcessOp],
  );

  const replyAsk = useCallback(
    (askId: string, answer: string) => {
      const originWs = workspaceId;
      const originGoal = goalId;
      if (!originWs) return Promise.resolve(null);
      return withBusy(askId, async () => {
        const updated = await api.replyAsk(originWs, askId, answer);
        if (isCurrentScope(originWs, originGoal) && updated.goal_id === originGoal) {
          setAsks((prev) => prev.filter((a) => a.ask_id !== askId));
        }
        return updated;
      });
    },
    [api, goalId, isCurrentScope, withBusy, workspaceId],
  );

  const openAsks = useMemo(() => asks.filter((a) => a.status === "OPEN"), [asks]);

  return {
    processes,
    asks: openAsks,
    verdicts,
    busyProcessIds,
    pauseProcess,
    resumeProcess,
    messageProcess,
    cancelProcess,
    replyAsk,
    refresh,
  };
}
