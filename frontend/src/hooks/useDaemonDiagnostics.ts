import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { createSettingsApi } from "../services/settingsApi";
import type { Diagnostics } from "../types/settingsDefaults";
import { subscribeAgentOsEvent } from "./agentOsEventBus";

export function useDaemonDiagnostics(baseUrl: string, ready: boolean) {
  const api = useMemo(() => createSettingsApi(baseUrl), [baseUrl]);
  const [snapshot, setSnapshot] = useState<Diagnostics | null>(null);
  const [failed, setFailed] = useState(false);
  const seq = useRef(0);
  const refresh = useCallback(async () => {
    if (!ready) return false;
    const request = ++seq.current;
    try {
      const result = await api.diagnostics();
      if (seq.current !== request) return true;
      setSnapshot(result);
      setFailed(false);
      return result.active_goals_count + result.active_processes_count > 0;
    } catch {
      if (seq.current === request) setFailed(true);
      return true;
    }
  }, [api, ready]);
  useEffect(() => {
    setSnapshot(null);
    setFailed(false);
    if (!ready) return;
    void refresh();
    const timer = window.setInterval(refresh, 15000);
    window.addEventListener("focus", refresh);
    const unsubscribe = subscribeAgentOsEvent((notification) => {
      if (notification.type === "snapshot") {
        void refresh();
        return;
      }
      const { kind } = notification.event;
      if (kind === "goal_updated" || kind === "process_updated" || kind === "process_reaped") {
        void refresh();
      }
    });
    return () => {
      seq.current++;
      unsubscribe();
      window.clearInterval(timer);
      window.removeEventListener("focus", refresh);
    };
  }, [ready, refresh]);
  const active = ready && Boolean(snapshot?.active_goals_count || snapshot?.active_processes_count);
  const uncertain = ready && (!snapshot || failed);
  return { snapshot, failed, active, refresh, uncertain };
}
