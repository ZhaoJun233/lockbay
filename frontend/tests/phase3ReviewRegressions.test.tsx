// @vitest-environment happy-dom
import { act, createElement, useEffect, useRef } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { App } from "../src/App";
import { ChatComposer } from "../src/components/ChatComposer";
import { useGoalSession } from "../src/hooks/useGoalSession";
import { useProcessTree } from "../src/hooks/useProcessTree";
import type { AgentOsGoal, AgentOsPreset, AgentOsProcess, ProcessAsk } from "../src/types/agentOs";

const termTracker = vi.hoisted(() => ({
  mounts: new Map<string, number>(),
  unmounts: new Map<string, number>(),
  activeAgents: new Set<string>(),
}));

vi.mock("../src/services/wsClient", async (original) => ({
  ...(await original<typeof import("../src/services/wsClient")>()),
  createEventsSocket: () => ({ dispose() {} }),
  createWorkspaceControlSocket: () => ({ dispose() {}, getCursor: () => null }),
}));

vi.mock("../src/services/transcriptWs", async (original) => ({
  ...(await original<typeof import("../src/services/transcriptWs")>()),
  createTranscriptSocket: () => ({ dispose() {} }),
}));

vi.mock("../src/hooks/useAgentTerminal", () => ({
  useAgentTerminal: (opts: { readonly workspaceId: string; readonly agentId: string }) => {
    const key = `${opts.workspaceId}:${opts.agentId}`;
    useEffect(() => {
      termTracker.mounts.set(key, (termTracker.mounts.get(key) ?? 0) + 1);
      termTracker.activeAgents.add(key);
      return () => {
        termTracker.unmounts.set(key, (termTracker.unmounts.get(key) ?? 0) + 1);
        termTracker.activeAgents.delete(key);
      };
    }, [key]);
    return { containerRef: useRef(null), wsStatus: "open", hasOutput: false, clearTerminal() {} };
  },
}));

function deferred<T>() {
  let resolve!: (val: T) => void;
  let reject!: (err: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

function TreeHarness(props: {
  readonly goalId: string;
  readonly outRef: { current: ReturnType<typeof useProcessTree> | null };
}) {
  props.outRef.current = useProcessTree({ workspaceId: "ws-A", goalId: props.goalId });
  return null;
}

function GoalHarness(props: {
  readonly workspaceId: string;
  readonly outRef: { current: ReturnType<typeof useGoalSession> | null };
}) {
  props.outRef.current = useGoalSession({ workspaceId: props.workspaceId });
  return null;
}

const makeGoal = (wsId: string, goalId: string, rootProcId: string): AgentOsGoal => ({
  goal_id: goalId,
  workspace_id: wsId,
  title: `Goal ${goalId}`,
  prompt: "run",
  state: "ACTIVE",
  permission_mode: "auto",
  isolation_mode: "worktree",
  generation: 1,
  model_name: "Claude Sonnet 4.6",
  reasoning_effort: "high",
  reference_dirs: ["docs/a", "docs/b"],
  usage_limits: { tokens: 100000, cost: null },
  source_goal_id: null,
  can_resume: false,
  resume_reason: null,
  root_process_id: rootProcId,
  created_at: "2026-12-15T00:00:00Z",
  updated_at: "2026-12-15T00:01:00Z",
});

const makeProc = (
  goalId: string,
  procId: string,
  kind: AgentOsProcess["kind"],
  state: AgentOsProcess["state"] = "RUNNING",
): AgentOsProcess => ({
  process_id: procId,
  goal_id: goalId,
  parent_id: kind === "root" ? null : "proc-root-1",
  kind,
  state,
  isolation_mode: kind === "worker" ? "worktree" : "shared_read_only",
  context_mode: kind === "root" ? "persistent" : "inherit",
  cap_mask: 7,
  depth: kind === "root" ? 0 : 1,
  generation: 1,
  preset_id: "claude",
  model_name: "Claude Sonnet 4.6",
  reasoning_effort: "high",
  worktree_path: kind === "worker" ? "/repo/A/.lockbay/wt/w1" : null,
  snapshot_commit: null,
  exit_summary: null,
  created_at: "2026-12-15T00:00:00Z",
  updated_at: "2026-12-15T00:00:05Z",
});

const makeAsk = (goalId: string, askId: string): ProcessAsk => ({
  ask_id: askId,
  goal_id: goalId,
  from_process_id: "proc-worker-1",
  to_process_id: null,
  question: `Question for ${goalId}`,
  answer: null,
  escalated_to_user: true,
  status: "OPEN",
  created_at: "2026-12-15T00:00:02Z",
  answered_at: null,
});

const PRESETS: readonly AgentOsPreset[] = [
  {
    preset_id: "claude",
    label: "Claude Code",
    executable: "claude",
    available: true,
    resolved_path: "/bin/claude",
    model_name: "Claude Sonnet 4.6",
    reasoning_effort: "high",
    default_cli_model: null,
    supported_reasoning_efforts: ["low", "medium", "high"],
  },
];

interface AppStubOpts {
  readonly goals: readonly AgentOsGoal[];
  readonly processes: readonly AgentOsProcess[];
  readonly approvals?: readonly Record<string, unknown>[];
  readonly tasks?: readonly Record<string, unknown>[];
  readonly onRequest?: (path: string) => void;
}

function buildStaticRoutes(opts: AppStubOpts): Readonly<Record<string, unknown>> {
  const wsA = {
    workspace_id: "ws-A",
    repo_root: "/repo/A",
    branch: "main",
    head_commit: null,
    is_git_repo: true,
  };
  const summaryA = {
    ...wsA,
    active_agents: 1,
    orchestrator_running: false,
    pending_approvals: opts.approvals?.length ?? 0,
  };
  return {
    "/api/health": {
      app: "lockbay",
      status: "ok",
      active_workspace_id: "ws-A",
      active_workspace: { ...wsA, recent_workspaces: [] },
      parent_pid: null,
      workspaces_count: 1,
      total_active_agents: 1,
    },
    "/api/workspaces": {
      revision: 1,
      active_workspace_id: "ws-A",
      workspaces: [summaryA],
      recent_workspaces: [],
    },
    "/api/presets": [],
    "/api/agent-os/presets": PRESETS,
    "/api/workspaces/ws-A/agents": {
      orchestrator_running: false,
      auto_fix_enabled: false,
      agents: [],
    },
    "/api/workspaces/ws-A/tasks": opts.tasks ?? [],
    "/api/workspaces/ws-A/approvals": opts.approvals ?? [],
    "/api/workspaces/ws-A/skills": { version: 1, skills: [] },
    "/api/workspaces/ws-A/goals": opts.goals,
  };
}

function routeProcessSuffix(path: string, opts: AppStubOpts): Response | null {
  const id = path.split("/")[5] ?? "proc-1";
  if (path.endsWith("/processes")) {
    return Response.json(opts.processes.filter((p) => p.goal_id === id));
  }
  if (path.endsWith("/asks") || path.endsWith("/verdicts") || path.endsWith("/transcript")) {
    return Response.json([]);
  }
  if (path.endsWith("/usage")) {
    return Response.json({
      process_id: id,
      goal_id: opts.goals[0]?.goal_id ?? "goal-1",
      tokens: "1000",
      costs: {},
      requests: 1,
      missing_tokens: 0,
      missing_cost: 0,
      estimated_tokens_count: 0,
      estimated_cost_count: 0,
      pending: 0,
    });
  }
  if (path.includes("/tasks/") && path.endsWith("/log")) {
    return Response.json({ task_id: id, log: "LEGACY_TASK_LOG_ONLY" });
  }
  if (path.endsWith("/log")) {
    return Response.json({ process_id: id, content: `AGENT_OS_LOG_${id}`, truncated: false });
  }
  if (path.endsWith("/review")) {
    return Response.json({
      process_id: id,
      content: `AGENT_OS_REVIEW_${id}`,
      truncated: false,
      exit_summary: null,
    });
  }
  return null;
}

function stubAppFetch(opts: AppStubOpts) {
  const staticRoutes = buildStaticRoutes(opts);
  vi.stubGlobal("fetch", async (raw: string) => {
    const path = new URL(raw).pathname;
    opts.onRequest?.(path);
    if (Object.hasOwn(staticRoutes, path)) return Response.json(staticRoutes[path]);
    return routeProcessSuffix(path, opts) ?? new Response("not found", { status: 404 });
  });
}

describe("Phase 3 review P1 & P2 regressions", () => {
  let host: HTMLDivElement;
  let root: Root;

  beforeEach(() => {
    vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true);
    window.localStorage.clear();
    termTracker.mounts.clear();
    termTracker.unmounts.clear();
    termTracker.activeAgents.clear();
    host = document.createElement("div");
    document.body.append(host);
    root = createRoot(host);
  });

  afterEach(async () => {
    await act(async () => root.unmount());
    host.remove();
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
  });

  it("P1-2 & P2-1: attaches Agent OS proc-* terminal without bouncing back to agent-1, keeps agent-* mounted, and renders single LockbayIcon", async () => {
    const goal = makeGoal("ws-A", "goal-1", "proc-root-1");
    const procs = [
      makeProc("goal-1", "proc-root-1", "root"),
      makeProc("goal-1", "proc-worker-1", "worker"),
    ];
    stubAppFetch({ goals: [goal], processes: procs });

    await act(async () => root.render(createElement(App)));
    await vi.waitFor(() =>
      expect(host.querySelector('[data-process-tree-pill="true"]')).not.toBeNull(),
    );

    // P2-1: 左上角仅保留单个 LockbayIcon（无 AppRail 重复图标）
    expect(host.querySelectorAll('[data-lockbay-icon="true"]')).toHaveLength(1);
    expect(termTracker.activeAgents.has("ws-A:agent-1")).toBe(true);
    expect(termTracker.activeAgents.has("ws-A:agent-2")).toBe(true);

    const pillToggle = host.querySelector<HTMLButtonElement>(
      '[data-process-tree-pill="true"] > button',
    );
    await act(async () => pillToggle?.click());
    const workerRow = host.querySelector('[data-process-row="proc-worker-1"]');
    const cliBtn = Array.from(workerRow?.querySelectorAll("button") ?? []).find(
      (b) => b.textContent?.trim() === "CLI",
    );
    expect(cliBtn).toBeDefined();
    await act(async () => cliBtn?.click());

    const procPane = host.querySelector<HTMLElement>('[data-slot-id="proc-worker-1"]');
    expect(procPane).not.toBeNull();
    expect(procPane?.classList.contains("hidden")).toBe(false);
    expect(termTracker.activeAgents.has("ws-A:proc-worker-1")).toBe(true);
    expect(termTracker.unmounts.get("ws-A:agent-1") ?? 0).toBe(0);
    expect(termTracker.unmounts.get("ws-A:agent-2") ?? 0).toBe(0);

    const chatBtn = Array.from(host.querySelectorAll("button")).find(
      (b) => b.textContent?.trim() === "对话",
    );
    await act(async () => chatBtn?.click());
    const openRootCli = host.querySelector<HTMLButtonElement>('button[aria-label="直达 CLI 终端"]');
    await act(async () => openRootCli?.click());
    expect(host.querySelector('[data-slot-id="proc-root-1"]')).not.toBeNull();
    expect(termTracker.activeAgents.has("ws-A:proc-root-1")).toBe(true);
  });

  it("P1-3 & P2-4: suppresses ApprovalModal in Chat/Split (with or without activeGoal), keeps hotkeys alive, focuses dock on Alt+A, and shows modal in CLI mode", async () => {
    const approval = {
      request_id: "apr-1",
      agent_id: "agent-1",
      task_id: null,
      action_type: "shell_exec",
      command: "pnpm test",
      cwd: "/repo/A",
      reason: "run tests",
      approved: null,
      allow_task_similar: false,
      created_at: "2026-12-15T00:00:00Z",
    };
    stubAppFetch({ goals: [], processes: [], approvals: [approval] });
    await act(async () => root.render(createElement(App)));
    await vi.waitFor(() =>
      expect(host.querySelector('[data-approval-dock="command"]')).not.toBeNull(),
    );

    expect(host.textContent).not.toContain("批准放行");

    await act(async () => {
      window.dispatchEvent(new KeyboardEvent("keydown", { key: "a", altKey: true, bubbles: true }));
    });
    expect(document.activeElement?.getAttribute("data-approval-dock-primary")).toBe("true");

    await act(async () => {
      window.dispatchEvent(
        new KeyboardEvent("keydown", { key: "k", ctrlKey: true, bubbles: true }),
      );
    });
    expect(host.querySelector('[data-command-palette="true"]')).not.toBeNull();
    await act(async () => {
      window.dispatchEvent(new KeyboardEvent("keydown", { key: "Escape", bubbles: true }));
    });

    const splitBtn = Array.from(host.querySelectorAll("button")).find(
      (b) => b.textContent?.trim() === "分屏",
    );
    await act(async () => splitBtn?.click());
    expect(host.querySelector('[data-approval-dock="command"]')).not.toBeNull();
    expect(host.textContent).not.toContain("批准放行");

    const cliBtn = Array.from(host.querySelectorAll("button")).find(
      (b) => b.textContent?.trim() === "终端",
    );
    await act(async () => cliBtn?.click());
    expect(host.textContent).toContain("批准放行");
  });

  it("P1-4 & P2-3: drops stale Goal/Workspace responses, clears skills on switch, resets inspectedProcessId, and prioritizes Agent OS ManualReviewSheet over legacy task log", async () => {
    const goalAProcs = deferred<Response>();
    const goalAPause = deferred<Response>();
    const goalBProcs = deferred<Response>();
    const wsACreate = deferred<Response>();

    const raceRoutes: Readonly<Record<string, () => Promise<Response> | Response>> = {
      "GET /api/agent-os/presets": () => Response.json(PRESETS),
      "POST /api/workspaces/ws-A/goals": () => wsACreate.promise,
      "GET /api/workspaces/ws-A/goals": () => Response.json([makeGoal("ws-A", "goal-A", "proc-A")]),
      "GET /api/workspaces/ws-B/goals": () => Response.json([makeGoal("ws-B", "goal-B", "proc-B")]),
      "GET /api/workspaces/ws-A/skills": () =>
        Response.json({
          version: 1,
          skills: [{ id: "s-a", name: "skill-a", trigger_summary: "only A", scope: "project" }],
        }),
      "GET /api/workspaces/ws-B/skills": () => new Response("boom", { status: 500 }),
      "GET /api/workspaces/ws-A/goals/goal-A/processes": () => goalAProcs.promise,
      "GET /api/workspaces/ws-A/goals/goal-B/processes": () => goalBProcs.promise,
      "POST /api/workspaces/ws-A/processes/proc-A/pause": () => goalAPause.promise,
      "GET /api/workspaces/ws-A/goals/goal-A/asks": () =>
        Response.json([makeAsk("goal-A", "ask-A")]),
    };

    vi.stubGlobal("fetch", async (raw: string, init?: RequestInit) => {
      const path = new URL(raw).pathname;
      const key = `${init?.method ?? "GET"} ${path}`;
      const handler = raceRoutes[key];
      if (handler) return handler();
      if (path.endsWith("/asks") || path.endsWith("/verdicts") || path.endsWith("/transcript")) {
        return Response.json([]);
      }
      return new Response("not found", { status: 404 });
    });

    const treeRef: { current: ReturnType<typeof useProcessTree> | null } = { current: null };
    await act(async () =>
      root.render(createElement(TreeHarness, { goalId: "goal-A", outRef: treeRef })),
    );
    let pausePromise: Promise<unknown> | undefined;
    await act(async () => {
      pausePromise = treeRef.current?.pauseProcess("proc-A");
    });

    await act(async () =>
      root.render(createElement(TreeHarness, { goalId: "goal-B", outRef: treeRef })),
    );
    expect(treeRef.current?.processes).toEqual([]);
    expect(treeRef.current?.asks).toEqual([]);

    await act(async () => {
      goalAProcs.resolve(Response.json([makeProc("goal-A", "proc-A", "root")]));
      goalAPause.resolve(Response.json(makeProc("goal-A", "proc-A", "root", "PAUSED")));
      await pausePromise;
    });
    expect(treeRef.current?.processes).toEqual([]);

    await act(async () => {
      goalBProcs.resolve(Response.json([makeProc("goal-B", "proc-B", "root")]));
    });
    expect(treeRef.current?.processes.map((p) => p.process_id)).toEqual(["proc-B"]);

    const goalRef: { current: ReturnType<typeof useGoalSession> | null } = { current: null };
    await act(async () =>
      root.render(createElement(GoalHarness, { workspaceId: "ws-A", outRef: goalRef })),
    );
    await vi.waitFor(() => expect(goalRef.current?.skills).toHaveLength(1));

    let pendingCreate: Promise<unknown> | undefined;
    await act(async () => {
      pendingCreate = goalRef.current?.createGoal({ title: "old", prompt: "old" });
    });
    await act(async () =>
      root.render(createElement(GoalHarness, { workspaceId: "ws-B", outRef: goalRef })),
    );
    await vi.waitFor(() => expect(goalRef.current?.activeGoalId).toBe("goal-B"));
    expect(goalRef.current?.skills).toEqual([]);

    await act(async () => {
      wsACreate.resolve(Response.json(makeGoal("ws-A", "goal-stale-A", "proc-stale")));
      await pendingCreate;
    });
    expect(goalRef.current?.activeGoalId).toBe("goal-B");
    expect(goalRef.current?.goals.map((g) => g.goal_id)).toEqual(["goal-B"]);

    // inspectedProcessId 重置 + P2-3（先看旧 Task 日志，再点 Agent OS 回看必须优先展示 ManualReviewSheet）
    const fetchedPaths: string[] = [];
    const legacyTask = {
      task_id: "task-legacy",
      title: "旧任务日志",
      prompt: "run",
      design_assets: null,
      verify_cmd: null,
      depends_on: [],
      status: "COMPLETED",
      assigned_agent_id: null,
      worktree_id: null,
      worktree_path: null,
      base_commit: null,
      snapshot_commit: null,
      attempt_count: 1,
      summary_result: null,
      created_at: "2026-12-15T00:00:00Z",
      updated_at: "2026-12-15T00:00:00Z",
    };
    stubAppFetch({
      goals: [makeGoal("ws-A", "goal-1", "proc-1"), makeGoal("ws-A", "goal-2", "proc-2")],
      processes: [makeProc("goal-1", "proc-1", "root"), makeProc("goal-2", "proc-2", "root")],
      tasks: [legacyTask],
      onRequest: (p) => fetchedPaths.push(p),
    });
    await act(async () => root.render(createElement(App)));
    await vi.waitFor(() =>
      expect(host.querySelector('[data-process-tree-pill="true"]')).not.toBeNull(),
    );

    const legacyToggle = host.querySelector<HTMLButtonElement>(
      '[data-legacy-slots-toggle="true"][aria-expanded="false"]',
    );
    if (legacyToggle) await act(async () => legacyToggle.click());

    const legacyBtn = Array.from(host.querySelectorAll("button")).find(
      (b) => b.textContent?.trim() === "查看日志",
    );
    expect(legacyBtn).toBeDefined();
    await act(async () => legacyBtn?.click());
    await vi.waitFor(() => expect(host.textContent).toContain("LEGACY_TASK_LOG_ONLY"));

    await act(async () =>
      host.querySelector<HTMLButtonElement>('[data-process-tree-pill="true"] > button')?.click(),
    );
    const reviewBtn = Array.from(
      host.querySelector('[data-process-row="proc-1"]')?.querySelectorAll("button") ?? [],
    ).find((b) => b.textContent?.trim() === "回看");
    await act(async () => reviewBtn?.click());
    await vi.waitFor(() =>
      expect(host.querySelector('[data-manual-review-sheet="true"]')?.textContent).toContain(
        "AGENT_OS_REVIEW_proc-1",
      ),
    );
    expect(host.textContent).not.toContain("LEGACY_TASK_LOG_ONLY");

    fetchedPaths.length = 0;
    const goal2Btn = Array.from(host.querySelectorAll("button")).find((b) =>
      b.textContent?.includes("Goal goal-2"),
    );
    await act(async () => goal2Btn?.click());
    await vi.waitFor(() =>
      expect(fetchedPaths).toContain("/api/workspaces/ws-A/processes/proc-2/log"),
    );
    expect(fetchedPaths.some((p) => p.includes("/processes/proc-1/"))).toBe(false);
  });

  it("P2-2: preserves composer draft on failed submit, clears on success, and reflects activeGoal.reference_dirs count", async () => {
    const goal = makeGoal("ws-A", "goal-1", "proc-root-1");
    const onSend = vi
      .fn<(c: string) => Promise<AgentOsGoal | null>>()
      .mockResolvedValueOnce(null)
      .mockResolvedValueOnce(goal);

    await act(async () =>
      root.render(
        createElement(ChatComposer, {
          workspaceName: "myAgent",
          branch: "main",
          presets: PRESETS,
          skills: [],
          activeGoal: goal,
          processes: [],
          rootUsage: null,
          submitting: false,
          onCreateGoal: vi.fn(async () => null),
          onSendMessage: onSend,
          onUpdatePermission: vi.fn(async () => null),
          onOpenCli: vi.fn(),
        }),
      ),
    );

    expect(host.querySelector('[data-composer-footer-strip="true"]')?.textContent).toContain(
      "2 只读参考",
    );

    const textarea = host.querySelector<HTMLTextAreaElement>(
      'textarea[aria-label="输入目标或续聊消息"]',
    );
    const sendBtn = host.querySelector<HTMLButtonElement>('button[aria-label="发送消息"]');
    const setter = Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, "value")?.set;

    await act(async () => {
      setter?.call(textarea, "不要丢失这条草稿");
      textarea?.dispatchEvent(new Event("input", { bubbles: true }));
    });
    await act(async () => sendBtn?.click());
    expect(onSend).toHaveBeenCalledTimes(1);
    expect(textarea?.value).toBe("不要丢失这条草稿");

    await act(async () => sendBtn?.click());
    expect(onSend).toHaveBeenCalledTimes(2);
    expect(textarea?.value).toBe("");
  });
});
