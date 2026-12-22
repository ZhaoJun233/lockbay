// @vitest-environment happy-dom
import { act, createElement, useEffect, useState } from "react";
import { createRoot, type Root } from "react-dom/client";
import { renderToStaticMarkup } from "react-dom/server";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { AgentBrandIcon, resolveAgentBrand } from "../src/components/AgentBrandIcon";
import { AppRail } from "../src/components/AppRail";
import { ChatTimeline } from "../src/components/ChatTimeline";
import { CloseConfirmModal } from "../src/components/CloseConfirmModal";
import { LockbayIcon } from "../src/components/LockbayIcon";
import { StartupGuard } from "../src/components/StartupGuard";
import { WorkbenchMainArea } from "../src/components/WorkbenchMainArea";
import { useLayoutPreferences } from "../src/hooks/useLayoutPreferences";
import type { useLockbayActions } from "../src/hooks/useLockbayActions";
import type { LockbayStateResult } from "../src/hooks/useLockbayState";
import type { useWorkbenchControllers } from "../src/hooks/useWorkbenchControllers";
import { useWorkbenchPaneLayout } from "../src/hooks/useWorkbenchPaneLayout";
import type { WorkbenchSessionPrefs } from "../src/hooks/useWorkbenchSessionPrefs";
import type { useWorkspaceNavigation } from "../src/hooks/useWorkspaceNavigation";
import type { AgentOsGoal, AgentOsPreset, StageMode, TranscriptEvent } from "../src/types/agentOs";
import { WARM_DARK_XTERM_THEME } from "../src/types/terminalThemes";

const terminalLifecycle = vi.hoisted(() => ({ mounts: 0, unmounts: 0 }));

vi.mock("../src/components/TerminalSplitGrid", () => ({
  TerminalSplitGrid: () => {
    useEffect(() => {
      terminalLifecycle.mounts += 1;
      return () => {
        terminalLifecycle.unmounts += 1;
      };
    }, []);
    return createElement("div", { "data-mock-split-grid": "true" }, "terminal-grid");
  },
}));

const PRESETS: readonly AgentOsPreset[] = [
  {
    preset_id: "claude",
    label: "Claude Code",
    executable: "claude",
    available: true,
    resolved_path: "/bin/claude",
    model_name: "Claude Opus 4.6",
    reasoning_effort: "high",
    default_cli_model: null,
    supported_reasoning_efforts: ["low", "medium", "high", "xhigh"],
  },
];

const ACTIVE_GOAL: AgentOsGoal = {
  goal_id: "goal-42",
  workspace_id: "ws-1",
  title: "实现极简 Chat/CLI 双模式",
  prompt: "请实现对话与终端零断连切换",
  state: "ACTIVE",
  permission_mode: "auto",
  isolation_mode: "worktree",
  generation: 1,
  model_name: "Claude Opus 4.6",
  reasoning_effort: "high",
  reference_dirs: [],
  usage_limits: { tokens: null, cost: null },
  source_goal_id: null,
  can_resume: false,
  resume_reason: null,
  root_process_id: "proc-root",
  created_at: "2026-12-15T00:00:00Z",
  updated_at: "2026-12-15T00:01:00Z",
};

const STRUCTURED_EVENTS: readonly TranscriptEvent[] = [
  {
    goal_id: "goal-42",
    seq: 1,
    process_id: "proc-root",
    kind: "thinking",
    payload: { text: "先分析前后端契约边界" },
    created_at: "2026-12-15T00:00:01Z",
  },
  {
    goal_id: "goal-42",
    seq: 2,
    process_id: "proc-root",
    kind: "tool_call",
    payload: { name: "cargo test --workspace" },
    created_at: "2026-12-15T00:00:02Z",
  },
  {
    goal_id: "goal-42",
    seq: 3,
    process_id: "proc-root",
    kind: "diff",
    payload: {
      path: "src/components/ChatTimeline.tsx",
      additions: 42,
      deletions: 4,
      patch: "+line",
    },
    created_at: "2026-12-15T00:00:03Z",
  },
  {
    goal_id: "goal-42",
    seq: 4,
    process_id: "proc-root",
    kind: "text",
    payload: { text: "已完成双模式主舞台与零断连保活。" },
    created_at: "2026-12-15T00:00:04Z",
  },
  {
    goal_id: "goal-42",
    seq: 5,
    process_id: "proc-rev",
    kind: "verdict",
    payload: {
      verdict_id: "v-1",
      goal_id: "goal-42",
      reviewer_process_id: "proc-rev",
      target_process_id: "proc-root",
      status: "PASS",
      summary: "所有门禁验证通过",
      findings: [],
      snapshot_commit: "1234567890",
      created_at: "2026-12-15T00:00:05Z",
    },
    created_at: "2026-12-15T00:00:05Z",
  },
];

function StageKeepAliveHarness(props: {
  readonly modeRef: { current: ((mode: StageMode) => void) | null };
}) {
  const layout = useLayoutPreferences();
  const pane = useWorkbenchPaneLayout(layout);
  const [stageMode, setStageMode] = useState<StageMode>("chat");
  props.modeRef.current = setStageMode;

  const state = {
    bootPhase: "ready",
    bootAttempt: 1,
    bootMessage: "",
    wsStatus: "open",
    activeWorkspaceId: "ws-1",
    workspaceOrder: ["ws-1"],
    workspacesById: {
      "ws-1": {
        summary: {
          workspace_id: "ws-1",
          repo_root: "/repo/lockbay",
          branch: "main",
          head_commit: "1111111",
          is_git_repo: true,
          active_agents: 0,
          pending_approvals: 0,
          orchestrator_running: false,
        },
        info: null,
        tasks: [],
        agents: [],
        orchestratorRunning: false,
        autoFixEnabled: true,
        approvals: [],
        loaded: true,
      },
    },
    recentWorkspaces: [],
    workspace: {
      workspace_id: "ws-1",
      repo_root: "/repo/lockbay",
      branch: "main",
      head_commit: "1111111",
      is_git_repo: true,
      recent_workspaces: [],
    },
    presets: [],
    tasks: [],
    agents: [],
    orchestratorRunning: false,
    autoFixEnabled: true,
    approvals: [],
    backgroundApprovals: [],
    activeWorkspacesSummary: [],
    hasActiveWork: false,
    totalActiveWork: false,
    bannerError: null,
    apiBaseUrl: "http://127.0.0.1:18420",
    closeGuard: {
      closeConfirmOpen: false,
      forceClosing: false,
      activeWorkspaces: [],
      dirtyTabCount: 0,
      cancelClose: () => {},
      confirmCloseWindowOnly: async () => {},
      confirmForceClose: async () => {},
      exitApp: async () => {},
    },
    setDirtyTabCount: () => {},
    retryBootstrap: () => {},
    refreshAll: async () => {},
    hydrateWorkspace: async () => {},
    applyWorkspacesUpdate: async () => {},
    reportError: () => {},
    dismissError: () => {},
  } as unknown as LockbayStateResult;

  const actions = {
    busyKeys: new Set<string>(),
    isBusy: () => false,
    killAgent: async () => {},
    deleteTask: async () => {},
  } as unknown as ReturnType<typeof useLockbayActions>;

  const prefs = {
    selectedPreset: "claude",
    focusedAgentId: "agent-1",
    expandedAgentId: null,
    renameTarget: null,
    setFocusedAgentId: () => {},
    toggleExpandPane: () => {},
    startRename: () => {},
    cancelRename: () => {},
    registerWriter: () => {},
    setPickerOpen: () => {},
    setTaskFormMode: () => {},
  } as unknown as WorkbenchSessionPrefs;

  const ctrl = {
    pane,
    stageMode,
    railOpen: true,
    selectStageMode: setStageMode,
    toggleRail: () => {},
    goalSession: {
      agentOsPresets: PRESETS,
      goals: [ACTIVE_GOAL],
      activeGoalId: ACTIVE_GOAL.goal_id,
      activeGoal: ACTIVE_GOAL,
      transcript: STRUCTURED_EVENTS,
      transcriptStatus: "open",
      skills: [],
      submitting: false,
      goalError: null,
      selectGoal: () => {},
      startNewChat: () => {},
      createGoal: async () => null,
      sendGoalMessage: async () => null,
      updatePermission: async () => null,
      cancelGoal: async () => null,
      refreshGoals: async () => {},
      dismissGoalError: () => {},
    },
    processTree: {
      processes: [],
      asks: [],
      verdicts: [],
      busyProcessIds: new Set<string>(),
      pauseProcess: async () => null,
      resumeProcess: async () => null,
      messageProcess: async () => null,
      cancelProcess: async () => null,
      replyAsk: async () => null,
      refresh: async () => {},
    },
    presetReady: true,
    canStartManual: true,
    wideInspector: false,
    setContextMenuOpen: () => {},
    focusWorkspaceAgent: () => {},
    startWorkspaceRename: () => {},
    commitRename: () => {},
    openAgentTab: () => {},
    startWorkspaceAgent: () => {},
    openTaskTab: () => {},
    startManual: () => {},
    addTerminalSlot: () => {},
    hideTerminalSlot: () => {},
    killAndCloseTerminalSlot: () => {},
  } as unknown as ReturnType<typeof useWorkbenchControllers>;

  const navigation = {
    navigate: () => {},
    cancel: () => {},
  } as unknown as ReturnType<typeof useWorkspaceNavigation>;

  return createElement(WorkbenchMainArea, {
    state,
    actions,
    prefs,
    theme: {
      themeMode: "dark",
      resolvedTheme: "dark",
      terminalForceDark: true,
      xtermTheme: WARM_DARK_XTERM_THEME,
      setThemeMode: () => {},
      cycleTheme: () => {},
      setTerminalForceDark: () => {},
    },
    layout,
    ctrl,
    navigation,
    aliases: {},
    aliasesByRepo: {},
    visibleSlots: [
      {
        agent_id: "agent-1",
        status: "IDLE",
        pid: null,
        current_task_id: null,
        preset_id: "claude",
        worktree_id: null,
        worktree_path: null,
        last_error: null,
      },
    ],
    diffTarget: null,
    stageMode,
    onClearAlias: () => {},
    onOpenWorkspace: async () => {},
    onRequestCloseWorkspace: () => {},
  });
}

describe("Phase 3A ChatTimeline, Brand Icons, Zero-Disconnect Stage, and Legacy Fixes", () => {
  let container: HTMLDivElement;
  let root: Root;

  beforeEach(() => {
    vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true);
    vi.stubGlobal("fetch", async () =>
      Response.json({
        process_id: "proc-root",
        goal_id: "goal-42",
        tokens: "1200",
        costs: {},
        requests: 1,
        missing_tokens: 0,
        missing_cost: 0,
        estimated_tokens_count: 0,
        estimated_cost_count: 0,
        pending: 0,
      }),
    );
    window.localStorage.clear();
    terminalLifecycle.mounts = 0;
    terminalLifecycle.unmounts = 0;
    container = document.createElement("div");
    document.body.appendChild(container);
    root = createRoot(container);
  });

  afterEach(async () => {
    await act(async () => root.unmount());
    container.remove();
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
  });

  it("renders authentic Lockbay & Agent brand logos and fixes CloseConfirmModal & StartupGuard bugs", () => {
    expect(resolveAgentBrand("claude", null)).toBe("claude");
    expect(resolveAgentBrand(null, "GPT-5.3-Codex")).toBe("codex");
    expect(resolveAgentBrand(null, "Gemini 2.5 Pro")).toBe("gemini");
    expect(resolveAgentBrand("shell", null)).toBe("shell");

    const iconsHtml = renderToStaticMarkup(
      createElement(
        "div",
        null,
        createElement(LockbayIcon, { size: 22, resolvedTheme: "light" }),
        createElement(AgentBrandIcon, { presetId: "claude" }),
        createElement(AgentBrandIcon, { presetId: "codex" }),
        createElement(AgentBrandIcon, { presetId: "gemini" }),
      ),
    );
    expect(iconsHtml).toContain('data-lockbay-icon="true"');
    expect(iconsHtml).toContain('fill="#D97757"');
    expect(iconsHtml).toContain('data-agent-brand="codex"');
    expect(iconsHtml).toContain('data-agent-brand="gemini"');

    const closeHtml = renderToStaticMarkup(
      createElement(CloseConfirmModal, {
        open: true,
        busy: false,
        activeWorkspaces: [
          {
            workspaceId: "ws-1",
            name: "repo",
            repoRoot: "/repo",
            activeAgents: 1,
            orchestratorRunning: false,
          },
        ],
        onCancel: () => {},
        onCloseWindowOnly: async () => {},
        onConfirmForceClose: async () => {},
      }),
    );
    expect(closeHtml).not.toContain("--border-strong");
    expect(closeHtml).not.toContain("--bg-hover");
    expect(closeHtml).toContain("--border-subtle");

    const guardHtml = renderToStaticMarkup(
      createElement(StartupGuard, {
        phase: "connecting",
        attempt: 6,
        message: "waiting",
        apiBaseUrl: "http://127.0.0.1:18420",
        onRetry: () => {},
      }),
    );
    expect(guardHtml).not.toContain("Python 后端");
    expect(guardHtml).toContain("lockbayd");
  });

  it("renders empty onboarding state and structured transcript events in ChatTimeline", async () => {
    const onCreateGoal = vi.fn(async () => null);
    const onSendMessage = vi.fn(async () => null);

    await act(async () =>
      root.render(
        createElement(ChatTimeline, {
          workspaceName: "myAgent",
          branch: "main",
          resolvedTheme: "light",
          presets: PRESETS,
          activeGoal: null,
          processes: [],
          transcript: [],
          verdicts: [],
          submitting: false,
          error: null,
          onCreateGoal,
          onSendMessage,
        }),
      ),
    );
    expect(container.querySelector('[data-chat-empty-state="true"]')).not.toBeNull();
    expect(container.querySelector('[data-lockbay-icon="true"]')).not.toBeNull();
    expect(
      container.querySelector('[data-borderless-select="true"][aria-label="推理强度"]'),
    ).not.toBeNull();

    await act(async () =>
      root.render(
        createElement(ChatTimeline, {
          workspaceName: "myAgent",
          branch: "main",
          resolvedTheme: "dark",
          presets: PRESETS,
          activeGoal: ACTIVE_GOAL,
          processes: [],
          transcript: STRUCTURED_EVENTS,
          verdicts: [],
          submitting: false,
          error: null,
          onCreateGoal,
          onSendMessage,
        }),
      ),
    );

    expect(container.querySelector('[data-chat-thinking="true"]')).not.toBeNull();
    expect(container.querySelector('[data-chat-tool="tool_call"]')?.textContent).toContain(
      "cargo test --workspace",
    );
    const diffRow = container.querySelector('[data-chat-diff-row="true"]');
    expect(diffRow?.textContent).toContain("src/components/ChatTimeline.tsx");
    expect(diffRow?.textContent).toContain("+42");
    expect(container.querySelector('[data-chat-text="assistant"]')?.textContent).toContain(
      "已完成双模式主舞台与零断连保活。",
    );
    expect(container.querySelector('[data-chat-verdict="PASS"]')?.textContent).toContain(
      "所有门禁验证通过",
    );
  });

  it("keeps TerminalSplitGrid mounted (zero unmount) across chat <-> cli <-> split transitions and supports AppRail collapse", async () => {
    const modeRef: { current: ((mode: StageMode) => void) | null } = { current: null };
    await act(async () => root.render(createElement(StageKeepAliveHarness, { modeRef })));

    const termRegion = () => container.querySelector<HTMLElement>('[data-terminal-region="true"]');
    expect(terminalLifecycle.mounts).toBe(1);
    expect(terminalLifecycle.unmounts).toBe(0);
    expect(container.querySelector('[data-chat-timeline="true"]')).not.toBeNull();
    expect(termRegion()?.classList.contains("hidden")).toBe(true);
    expect(termRegion()?.inert).toBe(true);

    await act(async () => modeRef.current?.("cli"));
    expect(container.querySelector('[data-chat-timeline="true"]')).toBeNull();
    expect(termRegion()?.classList.contains("hidden")).toBe(false);
    expect(termRegion()?.inert).toBe(false);
    expect(terminalLifecycle.mounts).toBe(1);
    expect(terminalLifecycle.unmounts).toBe(0);

    await act(async () => modeRef.current?.("split"));
    expect(container.querySelector('[data-chat-timeline="true"]')).not.toBeNull();
    expect(termRegion()?.classList.contains("hidden")).toBe(false);
    expect(termRegion()?.inert).toBe(false);
    expect(terminalLifecycle.mounts).toBe(1);
    expect(terminalLifecycle.unmounts).toBe(0);

    await act(async () => modeRef.current?.("chat"));
    expect(termRegion()?.classList.contains("hidden")).toBe(true);
    expect(termRegion()?.inert).toBe(true);
    expect(terminalLifecycle.mounts).toBe(1);
    expect(terminalLifecycle.unmounts).toBe(0);

    // 验证 AppRail 收起为左边缘悬停呼出条并可恢复
    const onToggleRail = vi.fn();
    await act(async () =>
      root.render(
        createElement(AppRail, {
          open: false,
          stageMode: "chat",
          sidebarOpen: false,
          rightPanelOpen: false,
          resolvedTheme: "dark",
          onSelectStageMode: vi.fn(),
          onToggleSidebar: vi.fn(),
          onToggleRightPanel: vi.fn(),
          onCycleTheme: vi.fn(),
          onToggleRail,
        }),
      ),
    );
    expect(container.querySelector('[data-app-rail="true"]')).toBeNull();
    const restoreBtn = container.querySelector<HTMLButtonElement>(
      '[data-rail-edge-trigger="true"] button',
    );
    expect(restoreBtn).not.toBeNull();
    await act(async () => restoreBtn?.click());
    expect(onToggleRail).toHaveBeenCalledTimes(1);
  });

  it("P1-1: renders backend status user_message, process_message, and pause/resume events without losing body text", async () => {
    const wireEvents: readonly TranscriptEvent[] = [
      {
        goal_id: "goal-42",
        seq: 10,
        process_id: "proc-root",
        kind: "status",
        payload: { event: "user_message", content: "请补充回归测试并检查双模式切换" },
        created_at: "2026-12-15T00:01:00Z",
      },
      {
        goal_id: "goal-42",
        seq: 11,
        process_id: "proc-worker-1",
        kind: "status",
        payload: {
          event: "process_message",
          process_id: "proc-worker-1",
          content: "仅修改 frontend 目录并保持单文件 <= 250 行",
        },
        created_at: "2026-12-15T00:01:01Z",
      },
      {
        goal_id: "goal-42",
        seq: 12,
        process_id: "proc-worker-1",
        kind: "status",
        payload: { event: "process_paused", process_id: "proc-worker-1" },
        created_at: "2026-12-15T00:01:02Z",
      },
      {
        goal_id: "goal-42",
        seq: 13,
        process_id: "proc-worker-1",
        kind: "status",
        payload: { event: "process_resumed", process_id: "proc-worker-1" },
        created_at: "2026-12-15T00:01:03Z",
      },
    ];

    await act(async () =>
      root.render(
        createElement(ChatTimeline, {
          workspaceName: "myAgent",
          branch: "main",
          resolvedTheme: "dark",
          presets: PRESETS,
          activeGoal: ACTIVE_GOAL,
          processes: [],
          transcript: wireEvents,
          verdicts: [],
          submitting: false,
          error: null,
          onCreateGoal: vi.fn(async () => null),
          onSendMessage: vi.fn(async () => null),
        }),
      ),
    );

    const userBubble = container.querySelector('[data-chat-text="user"]');
    expect(userBubble?.textContent).toContain("请补充回归测试并检查双模式切换");
    const procMsg = container.querySelector('[data-chat-text="process_message"]');
    expect(procMsg?.textContent).toContain("proc-worker-1");
    expect(procMsg?.textContent).toContain("仅修改 frontend 目录并保持单文件 <= 250 行");
    const statusRows = Array.from(container.querySelectorAll('[data-chat-status="status"]')).map(
      (el) => el.textContent,
    );
    expect(statusRows).toContain("已暂停进程 proc-worker-1");
    expect(statusRows).toContain("已恢复进程 proc-worker-1");
    expect(container.textContent).not.toContain("状态更新");
  });
});
