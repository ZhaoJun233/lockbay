import { useCallback, useLayoutEffect, useMemo, useRef, useState } from "react";
import { ApiError } from "../services/apiErrors";
import { createWorktreesAuditApi } from "../services/worktreesAuditApi";
import type {
  AuditCursor,
  AuditEvent,
  AuditFilter,
  WorktreeLedgerItem,
} from "../types/worktreesAudit";
import { useSecondaryRequest } from "./useSecondaryRequest";

type Api = ReturnType<typeof createWorktreesAuditApi>;
const limit = 50;

function descending(events: readonly AuditEvent[], before: AuditCursor | null) {
  let previous = before;
  for (const row of events) {
    if (
      previous &&
      (row.utc_ms > previous.utc_ms ||
        (row.utc_ms === previous.utc_ms && row.event_id >= previous.event_id))
    )
      return false;
    previous = row;
  }
  return true;
}

export function useAuditTimeline(api: Api) {
  const [filter, setFilter] = useState<AuditFilter>({});
  const [events, setEvents] = useState<readonly AuditEvent[]>([]);
  const [status, setStatus] = useState<"loading" | "ok" | "missing" | "busy" | "error">("loading");
  const [more, setMore] = useState(false);
  const loadSeqRef = useRef(0);
  const load = useCallback(
    async (cursor: AuditCursor | null) => {
      const seq = ++loadSeqRef.current;
      if (!cursor) {
        setEvents([]);
        setMore(false);
      }
      setStatus("loading");
      const page = await api.events(filter, cursor, limit);
      if (seq !== loadSeqRef.current) return;
      if (!descending(page.events, cursor)) return setStatus("error");
      setStatus(page.status);
      if (page.status === "busy" || page.status === "error") return;
      if (page.status === "missing") {
        setEvents([]);
        setMore(false);
        return;
      }
      setMore(page.events.length === limit);
      setEvents((previous) => (cursor ? [...previous, ...page.events] : page.events));
    },
    [api, filter],
  );
  useLayoutEffect(() => {
    void load(null);
    return () => {
      loadSeqRef.current++;
    };
  }, [load]);
  return {
    events,
    filter,
    status,
    more,
    change: (patch: AuditFilter) => setFilter((prev) => ({ ...prev, ...patch })),
    reload: () => load(null),
    next: () => load(events.at(-1) ?? null),
  };
}

function teardownFailure(error: unknown) {
  const conflict = error instanceof ApiError && error.status === 409;
  const detail = error instanceof Error ? error.message : String(error);
  const reason = conflict ? "拆解冲突，请核对最新台账" : "拆解失败";
  return { conflict, message: `${reason}：${detail}` };
}

export function useWorktreesAudit(baseUrl: string, workspaceId: string | null) {
  const api = useMemo(() => createWorktreesAuditApi(baseUrl), [baseUrl]);
  const [selected, setSelected] = useState<string | null>(null);
  const read = useMemo(
    () => (workspaceId ? () => api.worktrees(workspaceId) : null),
    [api, workspaceId],
  );
  const readDiff = useMemo(
    () => (workspaceId && selected ? () => api.diff(workspaceId, selected) : null),
    [api, selected, workspaceId],
  );
  const ledger = useSecondaryRequest(read);
  const diff = useSecondaryRequest(readDiff);
  const locks = useRef(new Set<string>());
  const [pending, setPending] = useState<ReadonlySet<string>>(new Set());
  const [errors, setErrors] = useState<Record<string, string>>({});
  async function teardown(item: WorktreeLedgerItem) {
    const id = item.worktree_id;
    if (!workspaceId || !item.can_teardown || item.revision === null || locks.current.has(id))
      return;
    if (!window.confirm(`确认拆解工作树 ${id}（${item.branch}）？未合入的更改可能永久丢失。`))
      return;
    locks.current.add(id);
    setPending(new Set(locks.current));
    setErrors((prev) => ({ ...prev, [id]: "" }));
    try {
      await api.teardownWorktree(workspaceId, id, {
        expected_revision: item.revision,
        operation_id: `teardown-${crypto.randomUUID()}`,
      });
      setSelected((current) => (current === id ? null : current));
      await ledger.reload();
    } catch (error) {
      const { conflict, message } = teardownFailure(error);
      setErrors((prev) => ({ ...prev, [id]: `${id} ${message}` }));
      if (conflict) await ledger.reload();
    } finally {
      locks.current.delete(id);
      setPending(new Set(locks.current));
    }
  }
  return {
    teardown,
    pending,
    errors,
    api,
    ledger,
    diff,
    selected,
    select: (id: string) => setSelected((prev) => (prev === id ? null : id)),
    close: () => setSelected(null),
    refresh: () => {
      setErrors({});
      setSelected(null);
      void ledger.reload();
    },
  };
}
