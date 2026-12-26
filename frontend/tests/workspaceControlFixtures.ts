import type { AgentOsGoal, AgentOsProcess, ProcessAsk, ReviewVerdict } from "../src/types/agentOs";
import type { AgentOsSnapshot } from "../src/types/agentOsControl";

export function deferred<T>() {
  let resolve!: (value: T) => void;
  let reject!: (error: unknown) => void;
  const promise = new Promise<T>((done, fail) => {
    resolve = done;
    reject = fail;
  });
  return { promise, resolve, reject };
}

export function makeGoal(
  wsId: string,
  goalId: string,
  updatedAt = "2026-12-15T00:01:00Z",
): AgentOsGoal {
  return {
    goal_id: goalId,
    workspace_id: wsId,
    title: `Goal ${goalId}`,
    prompt: "run",
    state: "ACTIVE",
    permission_mode: "auto",
    isolation_mode: "worktree",
    generation: 1,
    model_name: null,
    reasoning_effort: null,
    reference_dirs: [],
    usage_limits: { tokens: null, cost: null },
    root_process_id: `proc-${goalId}`,
    source_goal_id: null,
    can_resume: false,
    resume_reason: null,
    created_at: "2026-12-15T00:00:00Z",
    updated_at: updatedAt,
  };
}

export function makeProcess(goalId: string, processId: string): AgentOsProcess {
  return {
    process_id: processId,
    goal_id: goalId,
    parent_id: null,
    kind: "root",
    state: "RUNNING",
    isolation_mode: "worktree",
    context_mode: "persistent",
    cap_mask: 7,
    depth: 0,
    generation: 1,
    preset_id: "claude",
    model_name: null,
    reasoning_effort: null,
    worktree_path: null,
    snapshot_commit: null,
    exit_summary: null,
    created_at: "2026-12-15T00:00:00Z",
    updated_at: "2026-12-15T00:00:05Z",
  };
}

export function makeAsk(goalId: string, askId: string): ProcessAsk {
  return {
    ask_id: askId,
    goal_id: goalId,
    from_process_id: "proc-worker",
    to_process_id: null,
    question: "Proceed?",
    answer: null,
    escalated_to_user: true,
    status: "OPEN",
    created_at: "2026-12-15T00:02:00Z",
    answered_at: null,
  };
}

export function makeVerdict(goalId: string, verdictId: string): ReviewVerdict {
  return {
    verdict_id: verdictId,
    goal_id: goalId,
    reviewer_process_id: "proc-reviewer",
    target_process_id: null,
    status: "PASS",
    summary: "ok",
    findings: [],
    snapshot_commit: null,
    created_at: "2026-12-15T00:03:00Z",
  };
}

export function makeSnapshot(
  wsId: string,
  epoch: string,
  watermark: string,
  extra: Partial<AgentOsSnapshot> = {},
): AgentOsSnapshot {
  return {
    workspace_id: wsId,
    epoch,
    watermark,
    pruned_through: "0",
    goals: [],
    processes: [],
    open_asks: [],
    verdicts: [],
    ...extra,
  };
}

export function makeEventFrame(input: {
  readonly wsId: string;
  readonly epoch: string;
  readonly seq: string;
  readonly kind?:
    | "goal_updated"
    | "process_updated"
    | "process_reaped"
    | "process_ask_required"
    | "review_completed";
  readonly payload: unknown;
}) {
  return {
    type: "event",
    workspace_id: input.wsId,
    epoch: input.epoch,
    seq: input.seq,
    kind: input.kind ?? "goal_updated",
    payload_version: 1,
    created_at_ms: 1_700_000_000_000,
    payload: input.payload,
  };
}
