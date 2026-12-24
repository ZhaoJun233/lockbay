export const skill = {
  id: "lockbay.verify",
  name: "Verify",
  scope: "builtin",
  trigger_summary: "Run the verification gate",
} as const;
export const body = "# 验证\n<img src='not-an-image'>";
export const doc = {
  ...skill,
  scope: "project",
  source: "project",
  body,
  body_bytes: new TextEncoder().encode(body).length,
};
export const hub = {
  servers: [
    {
      id: "demo",
      enabled: true,
      runnable: true,
      read_only: false,
      active: false,
      source: "mcp.d",
      idle_timeout_sec: 300,
      call_timeout_sec: 30,
      read_only_tools: ["read"],
      cached: false,
      cached_at: null,
    },
  ],
};
export const uncached = { cached: false, cached_at: null, truncated: false, tools: [] };
export const probed = {
  cached: true,
  cached_at: "2026-03-10T00:00:00+00:00",
  truncated: true,
  tools: [
    { name: "read", description: null, read_only: true },
    { name: "update", description: "probe result", read_only: false },
  ],
};
export const item = {
  worktree_id: "proc-a",
  branch: "lockbay/proc-a",
  ownership: "process",
  goal_id: "goal-a",
  process_id: "proc-a",
  revision: 7,
  state: null,
  reason: null,
  status: "COMPLETED",
  expires_at: "2026-03-10T01:00:00+00:00",
  retention_reason: "worker_ttl",
  can_merge: false,
  can_teardown: false,
  disabled_reason: "只读",
};
export const trees = {
  as_of: "2026-03-10T00:00:00+00:00",
  effective_ttl_ms: 3600000,
  startup_ttl_ms: 86400000,
  items: [item],
};
export const diff = {
  worktree_id: "proc-a",
  base_commit: null,
  diff: "@@ -1 +1 @@\n-previous\n+current",
  files: [],
};
export const audit = { status: "ok", events: [] };
export function auditRow(n: number) {
  return {
    utc_ms: 1785000000000,
    event_id: n.toString(16).padStart(32, "0"),
    correlation_id: "f".repeat(32),
    action: "git_push",
    result: "denied",
    reason_code: "decision",
    reuse_scope: "none",
  };
}
export const wide = "90071992547409931234567899";
const amount = {
  tokens: wide,
  costs: { USD: wide, JPY: "0", ZZZ: "314" },
  requests: 12,
  missing_tokens: 3,
  missing_cost: 4,
  estimated_tokens_count: 2,
  estimated_cost_count: 1,
  pending: 2,
};
const limits = { tokens: "1000", cost: { currency: "CNY", minor: "10000" } };
const taskUsage = {
  tokens: "42",
  costs: { EUR: "13" },
  requests: 1,
  missing_tokens: 0,
  missing_cost: 0,
};
const goal = {
  goal_id: "goal-a",
  title: "First goal",
  state: "FAILED",
  usage: amount,
  usage_limits: limits,
  exhausted: true,
  exhausted_reason: "Goal usage budget exhausted",
  process_exec_ms: null,
  processes: [
    {
      process_id: "proc-1",
      kind: "worker",
      preset_id: "codex",
      model_name: "server/group/astra",
      reasoning_effort: "high",
      usage: amount,
    },
  ],
};
const empty = {
  tokens: null,
  costs: {},
  requests: 0,
  missing_tokens: 0,
  missing_cost: 0,
  estimated_tokens_count: 0,
  estimated_cost_count: 0,
  pending: 0,
};
export const summary = {
  offset: 0,
  limit: 50,
  agent_os: {
    totals: amount,
    goals_count: 2,
    exhausted_count: 1,
    process_exec_ms: "0",
    execution_scope: "current_daemon_process_sum",
    execution_measured_goals: 1,
    execution_unmeasured_goals: 1,
    goals: [
      goal,
      {
        ...goal,
        goal_id: "goal-b",
        title: "Second goal",
        state: "ACTIVE",
        exhausted: false,
        exhausted_reason: null,
        process_exec_ms: "0",
        usage: empty,
        processes: [],
      },
    ],
    by_provider_model: [{ preset_id: "codex", model_name: "server/group/astra", usage: amount }],
  },
  task_ledger: {
    totals: taskUsage,
    tasks_count: 1,
    online_count: 0,
    paused_count: 1,
    exhausted_count: 0,
    lease_ms: 5000,
    tasks: [
      {
        task_id: "manual-example",
        usage: taskUsage,
        usage_limits: { tokens: "100", cost: null },
        online: false,
        paused: true,
        exhausted: false,
      },
    ],
  },
};
