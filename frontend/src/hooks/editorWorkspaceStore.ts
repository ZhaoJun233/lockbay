import { ApiError } from "../services/apiClient";
import type { WorkspaceFilePreviewResponse, WriteWorkspaceFileResponse } from "../types/requests";
import {
  applyTabReloaded,
  applyTabSaved,
  type EditorTab,
  isTabDirty,
  patchTabStatus,
  upsertTabFromPreview,
} from "./editorTabsState";

export type EditorCallOutcome<T> =
  { readonly ok: true; readonly data: T } | { readonly ok: false; readonly err: unknown };

function formatEditorError(err: unknown, fallback: string): string {
  return err instanceof ApiError ? err.message : fallback;
}

function buildSaveErrorPatch(
  err: unknown,
): Pick<EditorTab, "saving" | "conflictMessage" | "saveFeedback"> {
  if (err instanceof ApiError && err.code === "CONFLICT") {
    return { saving: false, conflictMessage: err.message, saveFeedback: null };
  }
  return {
    saving: false,
    conflictMessage: null,
    saveFeedback: { ok: false, text: formatEditorError(err, "保存失败") },
  };
}

export async function runEditorCall<T>(fn: () => Promise<T>): Promise<EditorCallOutcome<T>> {
  try {
    return { ok: true, data: await fn() };
  } catch (err) {
    return { ok: false, err };
  }
}

function pruneKeys(keys: Set<string> | Map<string, number>, prefix: string): void {
  for (const key of Array.from(keys.keys())) {
    if (key.startsWith(prefix)) keys.delete(key);
  }
}

export function createEditorOpTracker() {
  const savingKeys = new Set<string>();
  const tabSeqs = new Map<string, number>();
  const reloadSeqs = new Map<string, number>();

  const bump = (map: Map<string, number>, scopedKey: string): number => {
    const next = (map.get(scopedKey) ?? 0) + 1;
    map.set(scopedKey, next);
    return next;
  };

  return {
    savingKeys,
    tabSeqs,
    reloadSeqs,
    bumpTab: (scopedKey: string) => bump(tabSeqs, scopedKey),
    bumpReload: (scopedKey: string) => bump(reloadSeqs, scopedKey),
    pruneWorkspace: (wsId: string) => {
      const prefix = `${wsId}::`;
      pruneKeys(savingKeys, prefix);
      pruneKeys(tabSeqs, prefix);
      pruneKeys(reloadSeqs, prefix);
    },
  };
}

export type EditorOpTracker = ReturnType<typeof createEditorOpTracker>;

export function applyOpenFileOutcome(
  prev: EditorWorkspaceState,
  outcome: EditorCallOutcome<WorkspaceFilePreviewResponse>,
): EditorWorkspaceState {
  if (!outcome.ok) return { ...prev, error: formatEditorError(outcome.err, "读取文件失败") };
  const res = upsertTabFromPreview(prev.tabs, outcome.data, prev.activeTabKey);
  return res.error
    ? { ...prev, error: res.error }
    : { tabs: res.tabs, activeTabKey: res.activeKey, error: null };
}

export function applyReloadTabOutcome(
  prev: EditorWorkspaceState,
  key: string,
  outcome: EditorCallOutcome<WorkspaceFilePreviewResponse>,
): EditorWorkspaceState {
  return {
    ...prev,
    tabs: outcome.ok
      ? applyTabReloaded(prev.tabs, key, outcome.data)
      : patchTabStatus(prev.tabs, key, {
          saveFeedback: { ok: false, text: formatEditorError(outcome.err, "重新加载失败") },
        }),
  };
}

export function applySaveTabOutcome(
  prev: EditorWorkspaceState,
  key: string,
  snapshot: string,
  outcome: EditorCallOutcome<WriteWorkspaceFileResponse>,
): EditorWorkspaceState {
  return {
    ...prev,
    tabs: outcome.ok
      ? applyTabSaved(prev.tabs, key, outcome.data, snapshot)
      : patchTabStatus(prev.tabs, key, buildSaveErrorPatch(outcome.err)),
  };
}

export interface EditorWorkspaceState {
  readonly tabs: readonly EditorTab[];
  readonly activeTabKey: string | null;
  readonly error: string | null;
}

export type EditorBuckets = Readonly<Record<string, EditorWorkspaceState>>;

const EMPTY_EDITOR_WORKSPACE_STATE: EditorWorkspaceState = {
  tabs: [],
  activeTabKey: null,
  error: null,
};

export function makeScopedTabKey(workspaceId: string, tabKey: string): string {
  return `${workspaceId}::${tabKey}`;
}

export function getWorkspaceEditorState(
  buckets: EditorBuckets,
  workspaceId: string | null,
): EditorWorkspaceState {
  if (!workspaceId) return EMPTY_EDITOR_WORKSPACE_STATE;
  return buckets[workspaceId] ?? EMPTY_EDITOR_WORKSPACE_STATE;
}

export function updateWorkspaceEditorBucket(
  buckets: EditorBuckets,
  workspaceId: string,
  updater: (prev: EditorWorkspaceState) => EditorWorkspaceState,
): EditorBuckets {
  const prev = buckets[workspaceId] ?? EMPTY_EDITOR_WORKSPACE_STATE;
  const next = updater(prev);
  if (next === prev) return buckets;
  return { ...buckets, [workspaceId]: next };
}

export function pruneClosedWorkspaceBuckets(
  buckets: EditorBuckets,
  openWorkspaceIds: readonly string[],
  activeWorkspaceId: string | null,
): { readonly buckets: EditorBuckets; readonly removedIds: readonly string[] } {
  const keep = new Set(openWorkspaceIds);
  if (activeWorkspaceId) keep.add(activeWorkspaceId);
  const removedIds: string[] = [];
  let changed = false;
  const next: Record<string, EditorWorkspaceState> = {};
  for (const [wsId, state] of Object.entries(buckets)) {
    if (keep.has(wsId)) {
      next[wsId] = state;
    } else {
      removedIds.push(wsId);
      changed = true;
    }
  }
  return changed ? { buckets: next, removedIds } : { buckets, removedIds: [] };
}

export function countTotalDirtyTabs(buckets: EditorBuckets): number {
  let total = 0;
  for (const ws of Object.values(buckets)) {
    for (const tab of ws.tabs) {
      if (isTabDirty(tab)) total += 1;
    }
  }
  return total;
}
