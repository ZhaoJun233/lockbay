import type {
  AgentOsSnapshot,
  WorkspaceControlWsFrame,
  WorkspaceEventFrame,
} from "../types/agentOsControl";
import { createAgentOsApi } from "./agentOsApi";
import { isAuthBarrierActive } from "./apiErrors";
import { DEFAULT_API_BASE_URL } from "./apiTransport";
import {
  decodeWorkspaceControlFrame,
  protocolError,
  replayBufferedFrames,
  type WorkspaceControlCursor,
  type WorkspaceControlSocketHandle,
  type WorkspaceControlSocketOptions,
} from "./workspaceControlProtocol";
import {
  closeSocketSafely,
  handleManagedDisconnect,
  handlePolicyClose,
  nextBackoffMs,
  openAuthenticatedSocket,
  subscribeAuthRecovery,
} from "./wsTicket";
export function createWorkspaceControlSocket(
  options: WorkspaceControlSocketOptions,
): WorkspaceControlSocketHandle {
  const httpBase = options.baseUrl ?? DEFAULT_API_BASE_URL;
  const workspaceId = options.workspaceId;
  const api = createAgentOsApi(httpBase);
  const callbacks = {
    onStatusChange: options.onStatusChange,
    onOwnershipConflict: options.onOwnershipConflict,
  };
  let socket: WebSocket | null = null;
  let timer: number | null = null;
  let disposed = false;
  let attempt = 0;
  let connectSeq = 0;
  let authBlocked = false;
  let cursor: WorkspaceControlCursor | null = null;
  let resyncGen = 0;
  let resyncing = false;
  let buffered: WorkspaceControlWsFrame[] = [];
  let unsubscribeAuth = (): void => {};

  const clearTimer = (): void => {
    if (timer !== null) window.clearTimeout(timer);
    timer = null;
  };

  const reportError = (error: Error): void => {
    options.onProtocolError?.(error);
  };

  const closeActiveSocket = (): void => {
    const current = socket;
    socket = null;
    closeSocketSafely(current);
  };

  const scheduleReconnect = (): void => {
    clearTimer();
    const delay = nextBackoffMs(attempt);
    attempt += 1;
    timer = window.setTimeout(() => {
      timer = null;
      connect();
    }, delay);
  };

  const applySnapshot = (snapshot: AgentOsSnapshot, gen: number): void => {
    if (disposed || gen !== resyncGen) return;
    if (snapshot.workspace_id !== workspaceId) {
      resyncing = false;
      cursor = null;
      reportError(protocolError("snapshot workspace mismatch"));
      closeActiveSocket();
      scheduleReconnect();
      return;
    }
    cursor = { epoch: snapshot.epoch, lastSeq: BigInt(snapshot.watermark) };
    options.onSnapshot(snapshot);
    closeActiveSocket();
    attempt = 0;
    const frames = buffered;
    buffered = [];
    const replay = replayBufferedFrames(frames, snapshot, {
      workspaceId,
      onEvent: options.onEvent,
    });
    cursor = replay.cursor;
    if (replay.outcome === "resync") {
      resyncing = false;
      startResync(true);
      return;
    }
    resyncing = false;
    connect();
  };

  const startResync = (detachOldSocket = false): void => {
    if (disposed) return;
    const gen = ++resyncGen;
    resyncing = true;
    buffered = [];
    clearTimer();
    connectSeq += 1;
    if (detachOldSocket) closeActiveSocket();
    options.onStatusChange?.("reconnecting");
    void api.getWorkspaceSnapshot(workspaceId).then(
      (snapshot) => applySnapshot(snapshot, gen),
      (err: unknown) => {
        if (disposed || gen !== resyncGen) return;
        resyncing = false;
        cursor = null;
        reportError(protocolError("snapshot fetch failed", err));
        closeActiveSocket();
        scheduleReconnect();
      },
    );
  };

  const handleEventFrame = (frame: WorkspaceEventFrame): void => {
    if (frame.workspace_id !== workspaceId) return;
    if (cursor === null || frame.epoch !== cursor.epoch) {
      startResync();
      return;
    }
    const seq = BigInt(frame.seq);
    if (seq <= cursor.lastSeq) return;
    if (seq !== cursor.lastSeq + 1n) {
      reportError(
        protocolError(`event sequence gap: expected ${cursor.lastSeq + 1n}, received ${seq}`),
      );
      startResync();
      return;
    }
    cursor = { epoch: cursor.epoch, lastSeq: seq };
    options.onEvent(frame);
  };

  const handleFrame = (frame: WorkspaceControlWsFrame): void => {
    if (resyncing) {
      if (buffered.length < 200) buffered.push(frame);
      else closeActiveSocket();
      return;
    }
    if (frame.type === "resync_required") {
      if (frame.workspace_id !== workspaceId) return;
      options.onResyncRequired?.(frame);
      startResync(true);
      return;
    }
    handleEventFrame(frame);
  };

  const failFrame = (error: Error): void => {
    reportError(error);
    if (resyncing) closeActiveSocket();
    else startResync(true);
  };

  const handleRawMessage = (raw: unknown): void => {
    const decoded = decodeWorkspaceControlFrame(raw);
    if (!decoded.ok) {
      failFrame(decoded.error);
      return;
    }
    handleFrame(decoded.frame);
  };

  const handleClose = (ws: WebSocket, event: CloseEvent): void => {
    if (disposed || socket !== ws) return;
    socket = null;
    if (handlePolicyClose(event, callbacks)) return;
    if (resyncing) return;
    if (handleManagedDisconnect()) authBlocked = true;
    options.onStatusChange?.("reconnecting");
    scheduleReconnect();
  };

  const bindSocket = (ws: WebSocket): void => {
    socket = ws;
    ws.onopen = () => {
      if (disposed || socket !== ws) {
        ws.close(1000, "client dispose");
        return;
      }
      attempt = 0;
      options.onStatusChange?.("open");
    };
    ws.onmessage = (msg) => {
      if (!disposed && socket === ws) handleRawMessage(msg.data);
    };
    ws.onclose = (event) => handleClose(ws, event);
    ws.onerror = () => {
      if (!disposed && socket === ws && ws.readyState === WebSocket.OPEN) ws.close();
    };
  };

  const connect = (): void => {
    if (disposed || resyncing) return;
    if (cursor === null) {
      startResync();
      return;
    }
    authBlocked = isAuthBarrierActive();
    const seq = ++connectSeq;
    const wsPath = `/ws/events/${encodeURIComponent(workspaceId)}?epoch=${encodeURIComponent(cursor.epoch)}&after_seq=${cursor.lastSeq.toString()}`;
    options.onStatusChange?.(attempt === 0 ? "connecting" : "reconnecting");
    openAuthenticatedSocket(
      httpBase,
      wsPath,
      () => !disposed && seq === connectSeq,
      bindSocket,
      () => {
        options.onStatusChange?.("reconnecting");
        scheduleReconnect();
      },
    );
  };

  unsubscribeAuth = subscribeAuthRecovery(() => {
    if (disposed || socket !== null || (!authBlocked && timer === null)) return;
    clearTimer();
    authBlocked = false;
    attempt = 0;
    connect();
  });

  connect();

  return {
    dispose: () => {
      if (disposed) return;
      disposed = true;
      resyncGen += 1;
      unsubscribeAuth();
      clearTimer();
      closeActiveSocket();
      cursor = null;
      buffered = [];
      options.onStatusChange?.("closed");
    },
    getCursor: () => cursor,
  };
}
