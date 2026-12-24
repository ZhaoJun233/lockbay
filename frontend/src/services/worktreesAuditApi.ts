import { SafeIdSchema } from "../types/protocol";
import { WorktreeDiffResponseSchema } from "../types/requests";
import {
  type AuditCursor,
  type AuditFilter,
  AuditPageSchema,
  type TeardownWorktreeRequest,
  TeardownWorktreeRequestSchema,
  type TeardownWorktreeResponse,
  TeardownWorktreeResponseSchema,
  WorktreeLedgerSchema,
} from "../types/worktreesAudit";
import { ApiError } from "./apiErrors";
import { createTransport } from "./apiTransport";

function auditQuery(filter: AuditFilter, before: AuditCursor | null, limit: number) {
  const params = new URLSearchParams({ limit: String(limit) });
  if (filter.result) params.set("result", filter.result);
  if (filter.action) params.set("action", filter.action);
  if (filter.correlation_id) params.set("correlation_id", filter.correlation_id);
  if (before) {
    params.set("before_utc_ms", String(before.utc_ms));
    params.set("before_event_id", before.event_id);
  }
  return params;
}

export function createWorktreesAuditApi(baseUrl: string) {
  const { get, post } = createTransport(baseUrl);
  const ledger = (ws: string) =>
    `/api/workspaces/${encodeURIComponent(SafeIdSchema.parse(ws))}/worktrees`;
  return {
    teardownWorktree: (
      ws: string,
      id: string,
      payload: TeardownWorktreeRequest,
    ): Promise<TeardownWorktreeResponse> =>
      post(
        `${ledger(ws)}/${encodeURIComponent(SafeIdSchema.parse(id))}/teardown`,
        TeardownWorktreeResponseSchema.refine(
          (result) => result.worktree_id === id && result.operation_id === payload.operation_id,
        ),
        TeardownWorktreeRequestSchema.parse(payload),
      ),
    worktrees: (ws: string) => get(ledger(ws), WorktreeLedgerSchema),
    diff: (ws: string, id: string) =>
      get(
        `${ledger(ws)}/${SafeIdSchema.parse(id)}/diff`,
        WorktreeDiffResponseSchema.refine((result) => result.worktree_id === id),
      ),
    async events(filter: AuditFilter, before: AuditCursor | null, limit: number) {
      const params = auditQuery(filter, before, limit);
      try {
        return await get(`/api/audit/events?${params}`, AuditPageSchema);
      } catch (error) {
        return {
          status: error instanceof ApiError && error.status === 503 ? "busy" : "error",
          events: [],
        } as const;
      }
    },
  };
}
