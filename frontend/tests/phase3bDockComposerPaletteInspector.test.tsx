// @vitest-environment happy-dom
import { act, createElement, useState } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { ApprovalDockBar } from "../src/components/ApprovalDockBar";
import { ChatComposer } from "../src/components/ChatComposer";
import { CommandPalette } from "../src/components/CommandPalette";
import { ManualReviewSheet } from "../src/components/ManualReviewSheet";
import { ProcessTreePill } from "../src/components/ProcessTreePill";
import { RightInspectorPanel } from "../src/components/RightInspectorPanel";
import { DEFAULT_LAYOUT_PREFS_V2 } from "../src/hooks/layoutPrefsSchema";
import { useGlobalShortcuts } from "../src/hooks/useGlobalShortcuts";
import { useProcessInspector } from "../src/hooks/useProcessInspector";
import type {
  AgentOsGoal,
  AgentOsPreset,
  AgentOsProcess,
  ProcessAsk,
  ReviewVerdict,
  SkillSummary,
} from "../src/types/agentOs";
import type { ApprovalRequest } from "../src/types/protocol";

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
  {
    preset_id: "codex",
    label: "OpenAI Codex",
    executable: "codex",
    available: true,
    resolved_path: "/bin/codex",
    model_name: "GPT-5.3-Codex",
    reasoning_effort: "xhigh",
    default_cli_model: null,
    supported_reasoning_efforts: ["low", "medium", "high", "xhigh"],
  },
];

const SKILLS: readonly SkillSummary[] = [
  {
    id: "lockbay.verify",
    name: "Offline Verify",
    trigger_summary: "Run full 6 offline gates",
    scope: "builtin",
  },
];

const GOAL: AgentOsGoal = {
  goal_id: "goal-99",
  workspace_id: "ws-1",
  title: "收官 Phase 3B",
  prompt: "完成 Composer 与检视器",
  state: "ACTIVE",
  permission_mode: "auto",
  isolation_mode: "worktree",
  generation: 1,
  model_name: "GPT-5.3-Codex",
  reasoning_effort: "xhigh",
  reference_dirs: [],
  usage_limits: { tokens: 100000, cost: { currency: "USD", minor: 250 } },
  source_goal_id: null,
  can_resume: false,
  resume_reason: null,
  root_process_id: "proc-root",
  created_at: "2026-12-15T00:00:00Z",
  updated_at: "2026-12-15T00:01:00Z",
};

const PROCESSES: readonly AgentOsProcess[] = [
  {
    process_id: "proc-root",
    goal_id: "goal-99",
    parent_id: null,
    kind: "root",
    state: "RUNNING",
    isolation_mode: "worktree",
    context_mode: "persistent",
    cap_mask: 16383,
    depth: 0,
    generation: 2,
    preset_id: "codex",
    model_name: "GPT-5.3-Codex",
    reasoning_effort: "xhigh",
    worktree_path: "/repo/.lockbay/worktrees/proc-root",
    snapshot_commit: null,
    exit_summary: null,
    created_at: "2026-12-15T00:00:00Z",
    updated_at: "2026-12-15T00:01:00Z",
  },
  {
    process_id: "proc-worker-1",
    goal_id: "goal-99",
    parent_id: "proc-root",
    kind: "worker",
    state: "PAUSED",
    isolation_mode: "worktree",
    context_mode: "inherit",
    cap_mask: 257,
    depth: 1,
    generation: 1,
    preset_id: "claude",
    model_name: "Claude Opus 4.6",
    reasoning_effort: "high",
    worktree_path: "/repo/.lockbay/worktrees/proc-worker-1",
    snapshot_commit: null,
    exit_summary: null,
    created_at: "2026-12-15T00:00:10Z",
    updated_at: "2026-12-15T00:01:00Z",
  },
  {
    process_id: "proc-probe-1",
    goal_id: "goal-99",
    parent_id: "proc-root",
    kind: "probe",
    state: "REAPED",
    isolation_mode: "shared_read_only",
    context_mode: "inherit",
    cap_mask: 768,
    depth: 1,
    generation: 1,
    preset_id: "gemini",
    model_name: "Gemini 2.5 Pro",
    reasoning_effort: "medium",
    worktree_path: null,
    snapshot_commit: null,
    exit_summary: "完成代码排查",
    created_at: "2026-12-15T00:00:20Z",
    updated_at: "2026-12-15T00:01:00Z",
  },
];

const APPROVAL: ApprovalRequest = {
  request_id: "apr-1",
  agent_id: "proc-worker-1",
  task_id: null,
  action_type: "shell",
  command: "git merge --no-ff worker-1",
  cwd: "/repo/.lockbay/worktrees/proc-worker-1",
  reason: "合并分支需要审批",
  approved: null,
  allow_task_similar: false,
  created_at: "2026-12-15T00:00:00Z",
};

const ASK: ProcessAsk = {
  ask_id: "ask-7",
  goal_id: "goal-99",
  from_process_id: "proc-worker-1",
  to_process_id: "proc-root",
  question: "是否需要保留 legacy 路由兼容？",
  answer: null,
  escalated_to_user: true,
  status: "OPEN",
  created_at: "2026-12-15T00:00:00Z",
  answered_at: null,
};

const VERDICT: ReviewVerdict = {
  verdict_id: "ver-9",
  goal_id: "goal-99",
  reviewer_process_id: "proc-rev-1",
  target_process_id: "proc-worker-1",
  status: "PASS",
  summary: "独立复审通过，零回归",
  findings: [],
  snapshot_commit: "abcdef01234",
  created_at: "2026-12-15T00:02:00Z",
};

function InspectorShortcutHarness() {
  const [open, setOpen] = useState(DEFAULT_LAYOUT_PREFS_V2.rightPanelOpen);
  const [procId, setProcId] = useState("proc-root");
  useGlobalShortcuts({ onToggleInspector: () => setOpen((v) => !v) });
  const inspector = useProcessInspector({
    workspaceId: "ws-1",
    processId: procId,
    apiBaseUrl: "http://127.0.0.1:18420",
    enabled: open,
  });

  return createElement(RightInspectorPanel, {
    open,
    width: 440,
    activeTab: "log",
    workspaceId: "ws-1",
    target: null,
    targetBranch: "main",
    aliases: {},
    hasProcess: true,
    processLogContent: createElement(ManualReviewSheet, {
      processes: PROCESSES,
      selectedProcessId: procId,
      activeGoal: GOAL,
      verdicts: [VERDICT],
      log: inspector.log,
      review: inspector.review,
      usage: inspector.usage,
      loading: inspector.loading,
      error: inspector.error,
      initialTab: "log",
      onSelectProcess: setProcId,
      onReload: () => void inspector.reload(),
    }),
    onChangeTab: () => {},
    onClose: () => setOpen(false),
    onMutated: async () => {},
  });
}

function setNativeInputValue(el: HTMLInputElement | HTMLTextAreaElement, value: string): void {
  const proto =
    el instanceof HTMLTextAreaElement ? HTMLTextAreaElement.prototype : HTMLInputElement.prototype;
  const setter = Object.getOwnPropertyDescriptor(proto, "value")?.set;
  setter?.call(el, value);
  el.dispatchEvent(new Event("input", { bubbles: true }));
}

describe("Phase 3B ProcessTreePill, ApprovalDockBar, ChatComposer, CommandPalette, and Inspector", () => {
  let container: HTMLDivElement;
  let root: Root;

  beforeEach(() => {
    vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true);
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

  it("expands ProcessTreePill and triggers pause, resume, micro-intervention message, CLI, inspect, and cancel", async () => {
    const spies = {
      onPause: vi.fn(async () => null),
      onResume: vi.fn(async () => null),
      onMessage: vi.fn(async () => null),
      onCancel: vi.fn(async () => null),
      onAttachCli: vi.fn(),
      onInspectProcess: vi.fn(),
    };

    await act(async () =>
      root.render(
        createElement(ProcessTreePill, {
          processes: PROCESSES,
          busyProcessIds: new Set<string>(),
          ...spies,
        }),
      ),
    );

    const toggle = container.querySelector<HTMLButtonElement>("[data-process-tree-pill] button");
    expect(toggle?.textContent).toContain("任务 / 进程树");
    expect(toggle?.textContent).toContain("1/3");

    await act(async () => toggle?.click());
    const rootRow = container.querySelector('[data-process-row="proc-root"]');
    const workerRow = container.querySelector('[data-process-row="proc-worker-1"]');
    expect(rootRow?.textContent).toContain("G2");

    const findBtn = (parent: Element | null, label: string) =>
      Array.from(parent?.querySelectorAll("button") ?? []).find(
        (b) => b.textContent?.trim() === label,
      );

    await act(async () => findBtn(rootRow, "暂停")?.click());
    expect(spies.onPause).toHaveBeenCalledWith("proc-root");

    await act(async () => findBtn(workerRow, "继续")?.click());
    expect(spies.onResume).toHaveBeenCalledWith("proc-worker-1");

    await act(async () => findBtn(rootRow, "纠偏")?.click());
    const input = rootRow?.querySelector<HTMLInputElement>("input");
    expect(input).not.toBeNull();
    await act(async () => {
      if (input) setNativeInputValue(input, "只检查前端目录");
    });
    await act(async () => findBtn(rootRow, "发送")?.click());
    expect(spies.onMessage).toHaveBeenCalledWith("proc-root", "只检查前端目录");

    await act(async () => findBtn(rootRow, "CLI")?.click());
    expect(spies.onAttachCli).toHaveBeenCalledWith("proc-root");

    await act(async () => findBtn(rootRow, "回看")?.click());
    expect(spies.onInspectProcess).toHaveBeenCalledWith("proc-root");

    await act(async () => findBtn(workerRow, "取消")?.click());
    expect(spies.onCancel).toHaveBeenCalledWith("proc-worker-1");
  });

  it("handles both command approvals and escalated process asks in 64px ApprovalDockBar", async () => {
    const onResolveApproval = vi.fn(async () => null);
    const onReplyAsk = vi.fn(async () => null);
    const onViewInCli = vi.fn();

    await act(async () =>
      root.render(
        createElement(ApprovalDockBar, {
          approvals: [APPROVAL],
          asks: [ASK],
          busy: false,
          onResolveApproval,
          onReplyAsk,
          onViewInCli,
        }),
      ),
    );

    expect(container.querySelector('[data-approval-dock="command"]')?.textContent).toContain(
      APPROVAL.command,
    );
    const detailsBtn = Array.from(container.querySelectorAll("button")).find((b) =>
      b.textContent?.includes("详情"),
    );
    await act(async () => detailsBtn?.click());
    expect(container.querySelector('[data-approval-dock-details="true"]')?.textContent).toContain(
      APPROVAL.reason,
    );

    const allowSimilarBtn = Array.from(container.querySelectorAll("button")).find(
      (b) => b.textContent?.trim() === "本任务同类免审",
    );
    await act(async () => allowSimilarBtn?.click());
    expect(onResolveApproval).toHaveBeenCalledWith("apr-1", true, true);

    const cliBtn = Array.from(container.querySelectorAll("button")).find((b) =>
      b.textContent?.includes("在 CLI 中查看"),
    );
    await act(async () => cliBtn?.click());
    expect(onViewInCli).toHaveBeenCalledWith("proc-worker-1");

    // 切至仅子进程提问模式
    await act(async () =>
      root.render(
        createElement(ApprovalDockBar, {
          approvals: [],
          asks: [ASK],
          busy: false,
          onResolveApproval,
          onReplyAsk,
          onViewInCli,
        }),
      ),
    );
    expect(container.querySelector('[data-approval-dock="ask"]')?.textContent).toContain(
      ASK.question,
    );
    const askInput = container.querySelector<HTMLInputElement>(
      'input[aria-label="回复子进程提问"]',
    );
    await act(async () => {
      if (askInput) setNativeInputValue(askInput, "保留旧路由兼容");
    });
    const replyBtn = Array.from(container.querySelectorAll("button")).find(
      (b) => b.textContent?.trim() === "回复 ↵",
    );
    await act(async () => replyBtn?.click());
    expect(onReplyAsk).toHaveBeenCalledWith("ask-7", "保留旧路由兼容");
  });

  it("renders ChatComposer with official logo, model+effort, 4-tier shield, + menu, budget ring, and footer isolation strip", async () => {
    const onCreateGoal = vi.fn(async () => null);
    const onSendMessage = vi.fn(async () => null);
    const onUpdatePermission = vi.fn(async () => null);
    const onOpenCli = vi.fn();

    await act(async () =>
      root.render(
        createElement(ChatComposer, {
          workspaceName: "myAgent",
          branch: "main",
          presets: PRESETS,
          skills: SKILLS,
          activeGoal: null,
          processes: PROCESSES,
          rootUsage: {
            process_id: "proc-root",
            goal_id: "goal-99",
            tokens: "42000",
            costs: { USD: "125" },
            requests: 4,
            missing_tokens: 0,
            missing_cost: 0,
            estimated_tokens_count: 0,
            estimated_cost_count: 0,
            pending: 0,
          },
          submitting: false,
          onCreateGoal,
          onSendMessage,
          onUpdatePermission,
          onOpenCli,
        }),
      ),
    );

    expect(container.querySelector('[data-budget-ring="true"]')).not.toBeNull();
    const footer = container.querySelector('[data-composer-footer-strip="true"]');
    expect(footer?.textContent).toContain("隔离 Worktree");

    // 切换 4 档盾牌至 full_access
    const shield = container.querySelector<HTMLButtonElement>('[data-permission-shield="true"]');
    await act(async () => shield?.click());
    const popover = container.querySelector('[data-permission-popover="true"]');
    expect(popover?.textContent).toContain("BLOCKED");
    const fullOpt = container.querySelector<HTMLButtonElement>(
      '[data-permission-option="full_access"]',
    );
    await act(async () => fullOpt?.click());

    // 打开 + 菜单添加只读参考目录与插入共享 Skill
    const plusBtn = container.querySelector<HTMLButtonElement>('[data-composer-plus="true"]');
    await act(async () => plusBtn?.click());
    const dirInput = container.querySelector<HTMLInputElement>(
      'input[aria-label="输入只读参考目录路径"]',
    );
    await act(async () => {
      if (dirInput) setNativeInputValue(dirInput, "E:/docs/reference");
    });
    const addDirBtn = Array.from(container.querySelectorAll("button")).find(
      (b) => b.textContent?.trim() === "添加",
    );
    await act(async () => addDirBtn?.click());
    const skillBtn = Array.from(
      container.querySelectorAll<HTMLButtonElement>('button[role="menuitem"]'),
    ).find((b) => b.textContent?.includes("Offline Verify"));
    await act(async () => skillBtn?.click());

    // 选择 Codex + XHigh 并发送创建 Goal
    const presetTrigger = container.querySelector<HTMLButtonElement>(
      '[data-borderless-select="true"][aria-label="选择模型预设"]',
    );
    await act(async () => presetTrigger?.click());
    const codexOpt = document.body.querySelector<HTMLButtonElement>(
      '[role="option"][data-option-value="codex"]',
    );
    await act(async () => codexOpt?.click());
    const textarea = container.querySelector<HTMLTextAreaElement>("textarea");
    await act(async () => {
      if (textarea) setNativeInputValue(textarea, `${textarea.value}执行离线验收`);
    });
    const sendBtn = container.querySelector<HTMLButtonElement>('button[aria-label="发送消息"]');
    await act(async () => sendBtn?.click());

    expect(onCreateGoal).toHaveBeenCalledWith(
      expect.objectContaining({
        preset_id: "codex",
        model_name: "GPT-5.3-Codex",
        reasoning_effort: "xhigh",
        permission_mode: "full_access",
        isolation_mode: "worktree",
        reference_dirs: ["E:/docs/reference"],
      }),
    );

    const cliBtn = container.querySelector<HTMLButtonElement>('button[aria-label="直达 CLI 终端"]');
    await act(async () => cliBtn?.click());
    expect(onOpenCli).toHaveBeenCalledWith("proc-root");
  });

  it("navigates and executes commands in CommandPalette with ArrowDown, Enter, and Escape", async () => {
    const onClose = vi.fn();
    const onSelectStageMode = vi.fn();
    const onOpenManualReview = vi.fn();

    await act(async () =>
      root.render(
        createElement(CommandPalette, {
          open: true,
          workspaces: [
            {
              workspace_id: "ws-1",
              repo_root: "/repo/myAgent",
              branch: "main",
              head_commit: "1111111",
              is_git_repo: true,
              active_agents: 1,
              pending_approvals: 0,
              orchestrator_running: false,
            },
          ],
          goals: [GOAL],
          skills: SKILLS,
          onClose,
          onFocusWorkspace: vi.fn(),
          onSelectGoal: vi.fn(),
          onNewGoal: vi.fn(),
          onSelectStageMode,
          onFocusApproval: vi.fn(),
          onToggleSidebar: vi.fn(),
          onToggleInspector: vi.fn(),
          onCycleTheme: vi.fn(),
          onOpenManualReview,
        }),
      ),
    );

    const input = container.querySelector<HTMLInputElement>('[data-command-palette="true"] input');
    expect(input).not.toBeNull();
    // 默认索引 0 是新建 Goal；ArrowDown 移到 1 (对话)，再 ArrowDown 移到 2 (终端)
    await act(async () => {
      input?.dispatchEvent(new KeyboardEvent("keydown", { key: "ArrowDown", bubbles: true }));
      input?.dispatchEvent(new KeyboardEvent("keydown", { key: "ArrowDown", bubbles: true }));
    });
    await act(async () => {
      input?.dispatchEvent(new KeyboardEvent("keydown", { key: "Enter", bubbles: true }));
    });
    expect(onClose).toHaveBeenCalledTimes(1);
    expect(onSelectStageMode).toHaveBeenCalledWith("cli");

    await act(async () => {
      input?.dispatchEvent(new KeyboardEvent("keydown", { key: "Escape", bubbles: true }));
    });
    expect(onClose).toHaveBeenCalledTimes(2);
  });

  it("keeps RightInspectorPanel hidden by default, opens on Ctrl+], and loads real log/review/usage via agentOsApi", async () => {
    expect(DEFAULT_LAYOUT_PREFS_V2.rightPanelOpen).toBe(false);
    vi.stubGlobal("fetch", async (raw: string) => {
      if (raw.endsWith("/log")) {
        return Response.json({
          process_id: "proc-root",
          content: "booting root process\nall checks ok",
          truncated: false,
        });
      }
      if (raw.endsWith("/review")) {
        return Response.json({
          process_id: "proc-root",
          content: "readonly verification snapshot",
          truncated: true,
          exit_summary: "completed cleanly",
        });
      }
      if (raw.endsWith("/usage")) {
        return Response.json({
          process_id: "proc-root",
          goal_id: "goal-99",
          tokens: "18500",
          costs: { USD: "42" },
          requests: 3,
          missing_tokens: 0,
          missing_cost: 0,
          estimated_tokens_count: 0,
          estimated_cost_count: 0,
          pending: 0,
        });
      }
      return Response.json({});
    });

    await act(async () => root.render(createElement(InspectorShortcutHarness)));
    expect(container.querySelector('[data-right-inspector="true"]')).toBeNull();

    // Ctrl+] 呼出右侧检视器
    await act(async () => {
      window.dispatchEvent(
        new KeyboardEvent("keydown", {
          key: "]",
          code: "BracketRight",
          ctrlKey: true,
          bubbles: true,
        }),
      );
    });
    await vi.waitFor(() =>
      expect(container.querySelector('[data-process-log-view="true"]')?.textContent).toContain(
        "booting root process",
      ),
    );

    // 切换至 只读回看
    const reviewTab = container.querySelector<HTMLButtonElement>('[data-sheet-tab="review"]');
    await act(async () => reviewTab?.click());
    expect(container.querySelector('[data-process-review-view="true"]')?.textContent).toContain(
      "completed cleanly",
    );
    expect(container.querySelector('[data-chat-verdict="PASS"]')).not.toBeNull();

    // 切换至 用量与预算
    const usageTab = container.querySelector<HTMLButtonElement>('[data-sheet-tab="usage"]');
    await act(async () => usageTab?.click());
    const usageText = container.querySelector('[data-process-usage-view="true"]')?.textContent;
    expect(usageText).toContain("18,500");
    expect(usageText).toContain("0.42 USD");
    expect(usageText).toContain("精确 Token 3");

    // 点击收起 × 关闭检视器
    const closeBtn = container.querySelector<HTMLButtonElement>(
      'button[aria-label="收起检视面板"]',
    );
    await act(async () => closeBtn?.click());
    expect(container.querySelector('[data-right-inspector="true"]')).toBeNull();
  });
});
