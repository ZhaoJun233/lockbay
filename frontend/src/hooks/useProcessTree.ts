import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { createAgentOsApi } from "../services/agentOsApi";
import type { AgentOsProcess, ProcessAsk, ReviewVerdict } from "../types/agentOs";
import type { AgentOsSnapshot } from "../types/agentOsControl";
import { createAgentOsRefresh } from "./agentOsRefresh";
import { formatGoalError } from "./goalSessionHelpers";

export interface UseProcessTreeOptions {
  readonly workspaceId: string | null;
  readonly goalId: string | null;
  readonly apiBaseUrl?: string;
}

type TreeItem = AgentOsProcess | ProcessAsk | ReviewVerdict;
interface ProcessTree {
  readonly processes: readonly AgentOsProcess[];
  readonly asks: readonly ProcessAsk[];
  readonly verdicts: readonly ReviewVerdict[];
}
const EMPTY_TREE: ProcessTree = { processes: [], asks: [], verdicts: [] };

// 快照可能改变活动 Goal，紧随其后的同步重放先于 React 提交新选择。
function snapshotTrees(snapshot: AgentOsSnapshot): Map<string, ProcessTree> {
  const trees = new Map<
    string,
    { processes: AgentOsProcess[]; asks: ProcessAsk[]; verdicts: ReviewVerdict[] }
  >();
  function rows(id: string) {
    let tree = trees.get(id);
    if (!tree) {
      tree = { processes: [], asks: [], verdicts: [] };
      trees.set(id, tree);
    }
    return tree;
  }
  for (const proc of snapshot.processes) rows(proc.goal_id).processes.push(proc);
  for (const ask of snapshot.open_asks) rows(ask.goal_id).asks.push(ask);
  for (const verdict of snapshot.verdicts) rows(verdict.goal_id).verdicts.push(verdict);
  return trees;
}

function treeKey(item: TreeItem): string {
  if ("process_id" in item) return `process:${item.process_id}`;
  if ("ask_id" in item) return `ask:${item.ask_id}`;
  return `verdict:${item.verdict_id}`;
}

function upsertById<T extends TreeItem>(list: readonly T[], next: T): readonly T[] {
  const key = treeKey(next);
  const idx = list.findIndex((item) => treeKey(item) === key);
  return idx >= 0 ? list.map((item, i) => (i === idx ? next : item)) : [...list, next];
}

function applyItem(tree: ProcessTree, item: TreeItem): ProcessTree {
  if ("process_id" in item) {
    return { ...tree, processes: upsertById(tree.processes, item) };
  }
  if ("ask_id" in item) {
    const asks =
      item.status === "OPEN"
        ? upsertById(tree.asks, item)
        : tree.asks.filter((ask) => ask.ask_id !== item.ask_id);
    return { ...tree, asks };
  }
  return { ...tree, verdicts: upsertById(tree.verdicts, item) };
}

export function useProcessTree(options: UseProcessTreeOptions) {
  const { workspaceId, goalId, apiBaseUrl } = options;
  const api = useMemo(() => createAgentOsApi(apiBaseUrl), [apiBaseUrl]);
  const [view, setView] = useState(() => ({ workspaceId, trees: new Map<string, ProcessTree>() }));
  const { processes, asks, verdicts } =
    (goalId && view.workspaceId === workspaceId ? view.trees.get(goalId) : null) ?? EMPTY_TREE;
  const [sync] = useState(() => createAgentOsRefresh(treeKey));
  const [busyProcessIds, setBusyProcessIds] = useState<ReadonlySet<string>>(() => new Set());
  const scope = useMemo(() => ({ workspaceId, goalId }), [workspaceId, goalId]);
  const scopeRef = useRef(scope);
  scopeRef.current = scope;
  const [failure, setFailure] = useState<{ scope: typeof scope; message: string } | null>(null);

  const isCurrentScope = useCallback(
    (ws: string | null, goal: string | null): boolean =>
      scopeRef.current.workspaceId === ws && scopeRef.current.goalId === goal,
    [],
  );

  const updateTree = useCallback(
    (id: string, apply: (tree: ProcessTree) => ProcessTree) => {
      setView((prev) => {
        if (prev.workspaceId !== workspaceId) return prev;
        const trees = new Map(prev.trees);
        trees.set(id, apply(trees.get(id) ?? EMPTY_TREE));
        return { workspaceId, trees };
      });
    },
    [workspaceId],
  );

  const publish = useCallback(
    (item: TreeItem) => {
      if (isCurrentScope(workspaceId, item.goal_id)) sync.record(item);
      updateTree(item.goal_id, (prev) => applyItem(prev, item));
    },
    [isCurrentScope, sync, updateTree, workspaceId],
  );

  const refresh = useCallback(async (): Promise<void> => {
    if (!workspaceId || !goalId || !isCurrentScope(workspaceId, goalId)) return;
    const finish = sync.beginList();
    const [procsRes, asksRes, verdictsRes] = await Promise.allSettled([
      api.listGoalProcesses(workspaceId, goalId),
      api.listGoalAsks(workspaceId, goalId, true),
      api.listGoalVerdicts(workspaceId, goalId),
    ]);
    const changes = finish();
    if (!changes || !isCurrentScope(workspaceId, goalId)) return;
    updateTree(goalId, (prev) =>
      changes.reduce<ProcessTree>(applyItem, {
        processes: procsRes.status === "fulfilled" ? procsRes.value : prev.processes,
        asks: asksRes.status === "fulfilled" ? asksRes.value : prev.asks,
        verdicts: verdictsRes.status === "fulfilled" ? verdictsRes.value : prev.verdicts,
      }),
    );
  }, [api, goalId, isCurrentScope, sync, updateTree, workspaceId]);

  useEffect(() => {
    setView({ workspaceId, trees: new Map() });
    if (!workspaceId) return;
    return sync.subscribe(
      workspaceId,
      (snapshot) => setView({ workspaceId, trees: snapshotTrees(snapshot) }),
      (event) => {
        if (event.kind !== "goal_updated") publish(event.payload);
      },
    );
  }, [publish, sync, workspaceId]);

  useEffect(() => {
    void refresh();
    return sync.invalidate;
  }, [refresh, sync]);

  const runTreeOp = useCallback(
    async <T extends AgentOsProcess | ProcessAsk>(id: string, op: (ws: string) => Promise<T>) => {
      if (!workspaceId || scopeRef.current !== scope) return null;
      setFailure(null);
      setBusyProcessIds((prev) => new Set(prev).add(id));
      try {
        return await sync.runAction(
          () => op(workspaceId),
          (updated, changed) => {
            if (!changed && updated.goal_id === goalId && scopeRef.current === scope)
              publish(updated);
          },
        );
      } catch (err) {
        if (scopeRef.current === scope) setFailure({ scope, message: formatGoalError(err) });
        return null;
      } finally {
        setBusyProcessIds((prev) => {
          const next = new Set(prev);
          next.delete(id);
          return next;
        });
      }
    },
    [goalId, publish, scope, sync, workspaceId],
  );

  const pauseProcess = useCallback(
    (procId: string) => runTreeOp(procId, (ws) => api.pauseProcess(ws, procId)),
    [api, runTreeOp],
  );
  const resumeProcess = useCallback(
    (procId: string) => runTreeOp(procId, (ws) => api.resumeProcess(ws, procId)),
    [api, runTreeOp],
  );
  const messageProcess = useCallback(
    (procId: string, content: string) =>
      runTreeOp(procId, (ws) => api.messageProcess(ws, procId, content)),
    [api, runTreeOp],
  );
  const cancelProcess = useCallback(
    (procId: string) => runTreeOp(procId, (ws) => api.cancelProcess(ws, procId)),
    [api, runTreeOp],
  );
  const replyAsk = useCallback(
    (askId: string, answer: string) => runTreeOp(askId, (ws) => api.replyAsk(ws, askId, answer)),
    [api, runTreeOp],
  );

  const openAsks = useMemo(() => asks.filter((a) => a.status === "OPEN"), [asks]);

  return {
    processes,
    asks: openAsks,
    verdicts,
    busyProcessIds,
    processError: failure?.scope === scope ? failure.message : null,
    pauseProcess,
    resumeProcess,
    messageProcess,
    cancelProcess,
    replyAsk,
    refresh,
  };
}
