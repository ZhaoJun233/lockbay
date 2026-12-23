import { type WsConnectionState, type WsEvent, WsEventSchema } from "../types/protocol";
import { DEFAULT_API_BASE_URL } from "./apiClient";
import { isAuthBarrierActive } from "./apiErrors";
import {
  closeSocketSafely,
  handleManagedDisconnect,
  handlePolicyClose,
  nextBackoffMs,
  openAuthenticatedSocket,
  subscribeAuthRecovery,
} from "./wsTicket";

export type { TerminalSocketHandle } from "./terminalSocket";
export { createTerminalSocket } from "./terminalSocket";
export type { WorkspaceControlSocketHandle } from "./workspaceControlProtocol";
export { createWorkspaceControlSocket } from "./workspaceControlSocket";

export type { WsConnectionState };

const LAGGED_CLOSE_CODES = new Set([4001, 1013]);

export interface EventsSocketOptions {
  readonly baseUrl?: string;
  readonly onEvent: (event: WsEvent) => void;
  readonly onStatusChange?: (status: WsConnectionState) => void;
  readonly onReconnect?: () => void;
  readonly onLagged?: () => void;
  readonly onDecodeError?: (error: Error) => void;
  readonly onOwnershipConflict?: (reason: string) => void;
}

export function createEventsSocket(options: EventsSocketOptions): { readonly dispose: () => void } {
  const httpBase = options.baseUrl ?? DEFAULT_API_BASE_URL;
  let socket: WebSocket | null = null;
  let timer: number | null = null;
  let disposed = false;
  let attempt = 0;
  let hasOpenedOnce = false;
  let connectSeq = 0;
  let authBlocked = false;

  const scheduleReconnect = (): void => {
    if (timer !== null) window.clearTimeout(timer);
    const delay = nextBackoffMs(attempt);
    attempt += 1;
    timer = window.setTimeout(connect, delay);
  };

  const handleMessage = (raw: unknown): void => {
    if (typeof raw !== "string") {
      options.onDecodeError?.(new Error("legacy events socket expects text frames"));
      return;
    }
    let decoded: unknown;
    try {
      decoded = JSON.parse(raw);
    } catch (err) {
      options.onDecodeError?.(new Error("invalid legacy events JSON frame", { cause: err }));
      return;
    }
    const parsed = WsEventSchema.safeParse(decoded);
    if (!parsed.success) {
      options.onDecodeError?.(
        new Error("invalid legacy events Zod frame", { cause: parsed.error }),
      );
      return;
    }
    options.onEvent(parsed.data);
  };

  const handleClose = (ws: WebSocket, event: CloseEvent): void => {
    if (disposed || socket !== ws) return;
    socket = null;
    if (LAGGED_CLOSE_CODES.has(event.code)) options.onLagged?.();
    if (handlePolicyClose(event, options)) return;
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
      const isReconnect = hasOpenedOnce || attempt > 0;
      hasOpenedOnce = true;
      attempt = 0;
      options.onStatusChange?.("open");
      if (isReconnect) options.onReconnect?.();
    };
    ws.onmessage = (msg) => {
      if (disposed || socket !== ws) return;
      handleMessage(msg.data);
    };
    ws.onclose = (event) => handleClose(ws, event);
    ws.onerror = () => {
      if (!disposed && socket === ws && ws.readyState === WebSocket.OPEN) ws.close();
    };
  };

  const connect = (): void => {
    if (disposed) return;
    authBlocked = isAuthBarrierActive();
    const seq = ++connectSeq;
    options.onStatusChange?.(attempt === 0 ? "connecting" : "reconnecting");
    openAuthenticatedSocket(
      httpBase,
      "/ws/events",
      () => !disposed && seq === connectSeq,
      bindSocket,
      () => {
        options.onStatusChange?.("reconnecting");
        scheduleReconnect();
      },
    );
  };

  const unsubscribeAuth = subscribeAuthRecovery(() => {
    if (disposed || socket !== null || (!authBlocked && timer === null)) return;
    if (timer !== null) window.clearTimeout(timer);
    timer = null;
    authBlocked = false;
    attempt = 0;
    connect();
  });

  connect();

  return {
    dispose: () => {
      disposed = true;
      unsubscribeAuth();
      if (timer !== null) window.clearTimeout(timer);
      timer = null;
      closeSocketSafely(socket);
      socket = null;
      options.onStatusChange?.("closed");
    },
  };
}
