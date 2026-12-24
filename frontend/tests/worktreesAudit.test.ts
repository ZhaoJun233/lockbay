import { afterEach, expect, it, vi } from "vitest";
import { createWorktreesAuditApi } from "../src/services/worktreesAuditApi";
import {
  TeardownWorktreeRequestSchema as request,
  TeardownWorktreeResponseSchema as response,
  WorktreeLedgerSchema,
} from "../src/types/worktreesAudit";
import { item, trees } from "./phase4dFixtures";

const payload = { expected_revision: 7, operation_id: "teardown-a" };
const removed = {
  worktree_id: "proc-a",
  state: "removed",
  revision: 8,
  operation_id: payload.operation_id,
  already_removed: false,
};
const api = createWorktreesAuditApi("http://localhost");
afterEach(() => {
  vi.unstubAllGlobals();
});

it("accepts only explicit teardown capabilities and never manual merge", () => {
  const valid = (patch: Record<string, unknown>) =>
    WorktreeLedgerSchema.safeParse({ ...trees, items: [{ ...item, ...patch }] }).success;
  expect(valid({ revision: null, state: null, reason: null })).toBe(true);
  expect(valid({ can_teardown: false })).toBe(true);
  expect(
    valid({ can_teardown: true, status: "failed_retained", retention_reason: "failed_retained" }),
  ).toBe(true);
  for (const patch of [
    { can_merge: true },
    { can_teardown: 1 },
    { state: "task" },
    { reason: 1 },
    { revision: undefined },
    { revision: 0 },
    { status: "custom" },
    { retention_reason: "custom" },
  ])
    expect(valid(patch)).toBe(false);
});

it("requires positive safe revisions, printable operation IDs and exact teardown shapes", () => {
  expect(request.parse(payload)).toEqual(payload);
  expect(response.parse(removed)).toEqual(removed);
  expect(response.safeParse({ ...removed, already_removed: true }).success).toBe(true);
  for (const operation_id of [" ", "~".repeat(128)])
    expect(request.safeParse({ ...payload, operation_id }).success).toBe(true);
  for (const operation_id of ["", "a".repeat(129), "x\n", "\x7f", "作业", undefined]) {
    expect(request.safeParse({ ...payload, operation_id }).success).toBe(false);
    expect(response.safeParse({ ...removed, operation_id }).success).toBe(false);
  }
  for (const revision of [0, -1, 1.5, 2 ** 53, "1", undefined]) {
    expect(request.safeParse({ ...payload, expected_revision: revision }).success).toBe(false);
    expect(response.safeParse({ ...removed, revision }).success).toBe(false);
  }
  expect(request.safeParse({ ...payload, force: true }).success).toBe(false);
  for (const patch of [
    { state: "tearing_down" },
    { worktree_id: "" },
    { already_removed: 0 },
    { extra: 1 },
  ])
    expect(response.safeParse({ ...removed, ...patch }).success).toBe(false);
});

it.each([
  [403, "FORBIDDEN"],
  [404, "NOT_FOUND"],
  [409, "CONFLICT"],
] as const)("preserves HTTP %i and daemon details", async (status, code) => {
  const error = { code, message: "daemon detail" };
  vi.stubGlobal("fetch", async () => Response.json(error, { status }));
  await expect(api.teardownWorktree("a", "proc-a", payload)).rejects.toMatchObject({
    ...error,
    status,
  });
});

it.each([{ worktree_id: "proc-b" }, { operation_id: "other" }, { extra: true }])(
  "rejects unrelated or malformed success %o",
  async (patch) => {
    vi.stubGlobal("fetch", async () => Response.json({ ...removed, ...patch }));
    await expect(api.teardownWorktree("a", "proc-a", payload)).rejects.toMatchObject({
      code: "SCHEMA_ERROR",
    });
  },
);
