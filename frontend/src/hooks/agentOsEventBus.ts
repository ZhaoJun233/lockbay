import type { AgentOsSnapshot, WorkspaceEventFrame } from "../types/agentOsControl";

type AgentOsControlUpdate =
  | { readonly type: "event"; readonly event: WorkspaceEventFrame }
  | { readonly type: "snapshot"; readonly snapshot: AgentOsSnapshot };

type AgentOsListener = (update: AgentOsControlUpdate) => void;

const listeners = new Set<AgentOsListener>();

export function emitAgentOsEvent(event: WorkspaceEventFrame): void {
  for (const listener of Array.from(listeners)) {
    listener({ type: "event", event });
  }
}

export function emitAgentOsSnapshot(snapshot: AgentOsSnapshot): void {
  for (const listener of Array.from(listeners)) {
    listener({ type: "snapshot", snapshot });
  }
}

export function subscribeAgentOsEvent(listener: AgentOsListener): () => void {
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
  };
}
