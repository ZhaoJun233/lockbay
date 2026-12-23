import { useEffect, useRef } from "react";
import { createWorkspaceControlSocket } from "../services/wsClient";
import { emitAgentOsEvent, emitAgentOsSnapshot } from "./agentOsEventBus";

export interface UseWorkspaceControlOptions {
  readonly workspaceId: string | null;
  readonly enabled: boolean;
  readonly baseUrl: string;
  readonly onProtocolError?: (error: Error) => void;
  readonly onOwnershipConflict?: (reason: string) => void;
}

export function useWorkspaceControlSocket(options: UseWorkspaceControlOptions): void {
  const { workspaceId, enabled, baseUrl, onProtocolError, onOwnershipConflict } = options;
  const errorRef = useRef(onProtocolError);
  errorRef.current = onProtocolError;
  const conflictRef = useRef(onOwnershipConflict);
  conflictRef.current = onOwnershipConflict;

  useEffect(() => {
    if (!enabled || workspaceId === null) return;
    const handle = createWorkspaceControlSocket({
      baseUrl,
      workspaceId,
      onEvent: emitAgentOsEvent,
      onSnapshot: emitAgentOsSnapshot,
      onProtocolError: (error) => errorRef.current?.(error),
      onOwnershipConflict: (reason) => conflictRef.current?.(reason),
    });
    return () => handle.dispose();
  }, [baseUrl, enabled, workspaceId]);
}
