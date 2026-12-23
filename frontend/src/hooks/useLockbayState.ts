import { useCallback, useEffect, useMemo, useState } from "react";
import { ApiError, createApiClient } from "../services/apiClient";
import { clearRuntimeAuthCredentials, isInstanceMismatchError } from "../services/apiErrors";
import { createEventsSocket, type WsConnectionState } from "../services/wsClient";
import type {
  AgentSlotState,
  ApprovalRequest,
  CliPresetStatus,
  TaskSpec,
  WorkspaceInfo,
  WsEvent,
} from "../types/protocol";
import type {
  ActiveWorkspaceWorkSummary,
  BackgroundApprovalSummary,
  WorkspaceSlice,
} from "../types/workspaces";
import { requestShutdownActive } from "./shutdownCoordinator";
import { createWorkspaceSyncRegistry } from "./snapshotSync";
import {
  type CloseGuardState,
  computeEffectiveActiveWorkspaces,
  useCloseGuard,
} from "./useCloseGuard";
import { useDaemonDiagnostics } from "./useDaemonDiagnostics";
import { type BootPhase, useHealthBootstrap } from "./useHealthBootstrap";
import { useLockbaySync } from "./useLockbaySync";
import { collectWorkspacesNeedingHydrate, useMultiWorkspaceState } from "./useMultiWorkspaceState";
import { isSlotBusy } from "./useWorkbenchLayout";
import { useWorkspaceControlSocket } from "./useWorkspaceControlSocket";
import type { FocusProjection, FocusUpdate } from "./workspaceFocusOrder";

export type { BootPhase };
export { isSlotBusy };

const OWNERSHIP_CONFLICT_MSG = "当前窗口与 Lockbay 守护进程的归属不匹配，已断开连接。";

export interface LockbayStateResult {
  readonly bootPhase: BootPhase;
  readonly bootAttempt: number;
  readonly bootMessage: string;
  readonly wsStatus: WsConnectionState;
  readonly activeWorkspaceId: string | null;
  readonly workspaceOrder: readonly string[];
  readonly workspacesById: Readonly<Record<string, WorkspaceSlice>>;
  readonly recentWorkspaces: readonly string[];
  readonly workspace: WorkspaceInfo | null;
  readonly presets: readonly CliPresetStatus[];
  readonly tasks: readonly TaskSpec[];
  readonly agents: readonly AgentSlotState[];
  readonly orchestratorRunning: boolean;
  readonly autoFixEnabled: boolean;
  readonly approvals: readonly ApprovalRequest[];
  readonly backgroundApprovals: readonly BackgroundApprovalSummary[];
  readonly activeWorkspacesSummary: readonly ActiveWorkspaceWorkSummary[];
  readonly hasActiveWork: boolean;
  readonly totalActiveWork: boolean;
  readonly bannerError: string | null;
  readonly apiBaseUrl: string;
  readonly closeGuard: CloseGuardState;
  readonly diagnostics: ReturnType<typeof useDaemonDiagnostics>;
  readonly setDirtyTabCount: (count: number) => void;
  readonly retryBootstrap: () => void;
  readonly refreshAll: () => Promise<void>;
  readonly hydrateWorkspace: (wsId: string) => Promise<void>;
  readonly applyWorkspacesUpdate: (update: FocusUpdate) => Promise<void>;
  readonly reportError: (err: unknown) => void;
  readonly dismissError: () => void;
}

export function useLockbayState(focusOrder?: FocusProjection): LockbayStateResult {
  const api = useMemo(() => createApiClient(), []);
  const [wsStatus, setWsStatus] = useState<WsConnectionState>("closed");
  const [presets, setPresets] = useState<readonly CliPresetStatus[]>([]);
  const [bannerError, setBannerError] = useState<string | null>(null);
  const [dirtyTabCount, setDirtyTabCount] = useState(0);

  const multi = useMultiWorkspaceState(focusOrder);
  const { storeRef, applySnapshot, applyMetadata, applyScopedEvent, seedFromHealth } = multi;
  const clearMulti = multi.clearAll;
  const [registry] = useState(createWorkspaceSyncRegistry);

  const clearAll = useCallback((): void => {
    registry.clear();
    clearMulti();
  }, [clearMulti, registry]);
  const bootstrap = useHealthBootstrap(
    api,
    (health) => {
      if (registry.authority.confirm(health.active_workspace?.metadata_version?.instance, clearAll))
        seedFromHealth(health);
    },
    clearAll,
  );
  const { failOwnership } = bootstrap;
  const handleOwnershipConflict = useCallback((): void => {
    clearRuntimeAuthCredentials();
    clearAll();
    failOwnership(OWNERSHIP_CONFLICT_MSG);
  }, [clearAll, failOwnership]);
  const reportError = useCallback(
    (err: unknown): void => {
      if (isInstanceMismatchError(err)) {
        handleOwnershipConflict();
        return;
      }
      setBannerError(err instanceof Error ? err.message : "发生未知错误");
    },
    [handleOwnershipConflict],
  );
  const dismissError = useCallback((): void => setBannerError(null), []);
  const bootReady = bootstrap.bootPhase === "ready";

  const sync = useLockbaySync({
    api,
    registry,
    applySnapshot,
    applyMetadata,
    applyHydration: multi.applyHydration,
    clearAll,
    failOwnership,
    reportError,
    onPresets: setPresets,
  });
  const { refreshAll, hydrateWorkspace, syncAgentSnapshot, requestAgentSync, pruneSyncEntries } =
    sync;

  const applyWorkspacesUpdate = useCallback(
    async (snapshot: FocusUpdate): Promise<void> => {
      if ("showWorkspaceId" in snapshot) return applySnapshot(snapshot);
      if (!registry.authority.acceptsSnapshot(snapshot.workspaces)) return;
      if (!registry.acceptSnapshot(snapshot.revision, "change"))
        return applyMetadata(snapshot.workspaces);
      const wsIds = snapshot.workspaces.map((w) => w.workspace_id);
      const needsHydrate = collectWorkspacesNeedingHydrate(
        snapshot,
        storeRef.current.workspacesById,
      );
      registry.retainOnly(wsIds);
      pruneSyncEntries(wsIds);
      applySnapshot(snapshot);
      if (needsHydrate.length > 0) {
        await Promise.allSettled(needsHydrate.map((wsId) => hydrateWorkspace(wsId)));
      }
    },
    [applyMetadata, applySnapshot, hydrateWorkspace, pruneSyncEntries, registry, storeRef],
  );

  const triggerAgentResync = useCallback(
    (wsId: string, slot: AgentSlotState): void => {
      const orchRunning = storeRef.current.workspacesById[wsId]?.orchestratorRunning ?? false;
      if (orchRunning && slot.status === "FAILED") void syncAgentSnapshot(wsId);
      else if (!orchRunning && isSlotBusy(slot)) requestAgentSync(wsId);
    },
    [requestAgentSync, storeRef, syncAgentSnapshot],
  );

  const applyEvent = useCallback(
    (event: WsEvent): void => {
      if (!registry.authority.acceptsEvent(event)) return;
      registry.recordEvent(event);
      if (event.type === "workspaces_changed") {
        void applyWorkspacesUpdate(event.payload);
        focusOrder?.observeBroadcast(event.payload);
        return;
      }
      applyScopedEvent(event);
      if (event.type === "agent_status") triggerAgentResync(event.workspace_id, event.payload);
    },
    [applyScopedEvent, applyWorkspacesUpdate, focusOrder, registry, triggerAgentResync],
  );

  useWorkspaceControlSocket({
    baseUrl: api.baseUrl,
    enabled: bootReady,
    workspaceId: multi.store.activeWorkspaceId,
    onProtocolError: reportError,
    onOwnershipConflict: handleOwnershipConflict,
  });

  useEffect(() => {
    if (!bootReady) return;
    void refreshAll();
    const handle = createEventsSocket({
      baseUrl: api.baseUrl,
      onEvent: applyEvent,
      onStatusChange: setWsStatus,
      onReconnect: () => void refreshAll(),
      onLagged: () => void refreshAll(),
      onDecodeError: reportError,
      onOwnershipConflict: handleOwnershipConflict,
    });
    return () => handle.dispose();
  }, [api.baseUrl, applyEvent, bootReady, handleOwnershipConflict, refreshAll, reportError]);

  const effectiveActiveWorkspaces = computeEffectiveActiveWorkspaces(
    bootstrap.bootPhase,
    multi.activeWorkspacesSummary,
  );
  const diagnostics = useDaemonDiagnostics(api.baseUrl, bootReady);
  const totalActiveWork = effectiveActiveWorkspaces.length > 0 || diagnostics.active;
  const offline =
    bootstrap.bootPhase === "daemon_failed" || bootstrap.bootPhase === "port_conflict";
  const hasActiveWork = !offline && multi.activeWorkspaceHasWork;
  const shutdownActive = useCallback(async () => {
    registry.advanceAllAgentSeq();
    if (offline || bootstrap.bootPhase !== "ready") {
      throw new ApiError(409, "CONFLICT", bootstrap.bootMessage || OWNERSHIP_CONFLICT_MSG);
    }
    const result = await requestShutdownActive(api.baseUrl);
    if (!result.can_exit || !result.all_stopped || result.failed.length > 0 || result.remaining > 0)
      void refreshAll();
    return result;
  }, [api.baseUrl, bootstrap.bootMessage, bootstrap.bootPhase, offline, refreshAll, registry]);
  const closeGuard = useCloseGuard(
    totalActiveWork,
    async () => {},
    reportError,
    effectiveActiveWorkspaces,
    { dirtyTabCount, diagnostics, shutdownActive },
  );

  return {
    ...bootstrap,
    wsStatus,
    ...multi.store,
    workspace: multi.workspace,
    presets,
    tasks: multi.tasks,
    agents: multi.agents,
    orchestratorRunning: multi.orchestratorRunning,
    autoFixEnabled: multi.autoFixEnabled,
    approvals: multi.approvals,
    backgroundApprovals: multi.backgroundApprovals,
    activeWorkspacesSummary: effectiveActiveWorkspaces,
    hasActiveWork,
    totalActiveWork,
    bannerError,
    apiBaseUrl: api.baseUrl,
    closeGuard,
    diagnostics,
    setDirtyTabCount,
    refreshAll,
    hydrateWorkspace,
    applyWorkspacesUpdate,
    reportError,
    dismissError,
  };
}
