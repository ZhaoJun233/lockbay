// @vitest-environment happy-dom
import { act, useState } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { ChatComposer } from "../src/components/ChatComposer";
import { ChatTimeline } from "../src/components/ChatTimeline";
import { CloseConfirmModal } from "../src/components/CloseConfirmModal";
import { DesignSelectionCard } from "../src/components/DesignSelectionCard";
import { ProcessCliBar } from "../src/components/ProcessCliBar";
import { SettingsDiagnostics } from "../src/components/SettingsDiagnostics";
import { TerminalPane } from "../src/components/TerminalPane";
import { Toolbar } from "../src/components/Toolbar";
import { WorkspaceSidebar } from "../src/components/WorkspaceSidebar";
import {
  appendTextToNewGoalDraft,
  buildDesignGoalDraftSnippet,
} from "../src/hooks/designGoalDraft";
import { DEFAULT_LAYOUT_PREFS_V2 } from "../src/hooks/layoutPrefsSchema";
import {
  runCoordinatedShutdown,
  type ShutdownFailureState,
} from "../src/hooks/shutdownCoordinator";
import { attachSmartKeyHandler } from "../src/hooks/terminalFit";
import { useAttachedProcessCli } from "../src/hooks/useAttachedProcessCli";
import { useDaemonDiagnostics } from "../src/hooks/useDaemonDiagnostics";
import { createGoalDraftStore, type GoalDraftStore, useGoalDraft } from "../src/hooks/useGoalDraft";
import { useGoalSession } from "../src/hooks/useGoalSession";
import type { LayoutPreferencesHandle } from "../src/hooks/useLayoutPreferences";
import { useLayoutPreferences } from "../src/hooks/useLayoutPreferences";
import type { useLockbayActions } from "../src/hooks/useLockbayActions";
import type { LockbayStateResult } from "../src/hooks/useLockbayState";
import type { WorkbenchPaneLayout } from "../src/hooks/useWorkbenchPaneLayout";
import { useWorkbenchSessionPrefs } from "../src/hooks/useWorkbenchSessionPrefs";
import type { useWorkspaceNavigation } from "../src/hooks/useWorkspaceNavigation";
import { createWorkbenchSlotHandlers } from "../src/hooks/workbenchSlotActions";
import { createAgentOsApi } from "../src/services/agentOsApi";
import type { TranscriptSocketOptions } from "../src/services/transcriptWs";
import type {
  AgentOsGoal,
  AgentOsPreset,
  AgentOsProcess,
  StageMode,
  TranscriptEvent,
} from "../src/types/agentOs";
import type { DesignElementSelection, DesignNoteResponse } from "../src/types/designMode";
import type { AgentSlotState, TaskSpec } from "../src/types/protocol";
import { DiagnosticsSchema, type SettingsDefaults } from "../src/types/settingsDefaults";
import { makeTerminalKey, type WorkspaceSlice } from "../src/types/workspaces";

const transcriptSockets = vi.hoisted(() => ({
  latest: null as TranscriptSocketOptions | null,
}));

vi.mock("../src/services/transcriptWs", async (original) => ({
  ...(await original<typeof import("../src/services/transcriptWs")>()),
  createTranscriptSocket: (opts: TranscriptSocketOptions) => {
    transcriptSockets.latest = opts;
    opts.onStatusChange?.("open");
    return { dispose() {} };
  },
}));

const terminalHarness = vi.hoisted(() => ({
  sent: [] as string[],
  customKeyHandler: null as ((event: KeyboardEvent) => boolean) | null,
  onDataCb: null as ((data: string) => void) | null,
  disableStdin: undefined as boolean | undefined,
  selection: "",
}));

vi.mock("@xterm/xterm", () => ({
  Terminal: class MockTerminal {
    options: Record<string, unknown>;
    constructor(opts: Record<string, unknown>) {
      this.options = opts;
      terminalHarness.disableStdin = opts.disableStdin as boolean | undefined;
    }
    loadAddon() {}
    open() {}
    write() {}
    clear() {}
    focus() {}
    dispose() {}
    hasSelection() {
      return terminalHarness.selection.length > 0;
    }
    getSelection() {
      return terminalHarness.selection;
    }
    attachCustomKeyEventHandler(fn: (event: KeyboardEvent) => boolean) {
      terminalHarness.customKeyHandler = fn;
    }
    onData(cb: (data: string) => void) {
      terminalHarness.onDataCb = cb;
      return { dispose() {} };
    }
  },
}));

vi.mock("@xterm/addon-fit", () => ({
  FitAddon: class {
    fit() {}
  },
}));

vi.mock("../src/services/wsClient", async (original) => ({
  ...(await original<typeof import("../src/services/wsClient")>()),
  createTerminalSocket: (opts: { onStatusChange?: (s: "open") => void }) => {
    opts.onStatusChange?.("open");
    return {
      sendInput: (data: string) => terminalHarness.sent.push(data),
      sendResize: () => {},
      dispose: () => {},
    };
  },
}));

const PRESETS: readonly AgentOsPreset[] = [
  {
    preset_id: "claude",
    label: "Claude",
    executable: "claude",
    available: true,
    resolved_path: "/usr/bin/claude",
    model_name: "claude-opus-4-6",
    default_cli_model: "claude-opus-4-6",
    reasoning_effort: "high",
    supported_reasoning_efforts: ["low", "medium", "high"],
  },
];

function makeGoal(overrides: Partial<AgentOsGoal> = {}): AgentOsGoal {
  return {
    goal_id: "goal-1",
    workspace_id: "ws-1",
    title: "Refactor auth",
    prompt: "Refactor auth flow",
    state: "ACTIVE",
    permission_mode: "auto",
    isolation_mode: "worktree",
    generation: 1,
    model_name: "claude-opus-4-6",
    reasoning_effort: "high",
    reference_dirs: [],
    usage_limits: { tokens: null, cost: null },
    source_goal_id: null,
    can_resume: false,
    resume_reason: null,
    root_process_id: "proc-root-1",
    created_at: "2026-12-18T10:00:00Z",
    updated_at: "2026-12-18T10:01:00Z",
    ...overrides,
  };
}

function makeProcess(overrides: Partial<AgentOsProcess> = {}): AgentOsProcess {
  return {
    process_id: "proc-root-1",
    goal_id: "goal-1",
    parent_id: null,
    kind: "root",
    state: "RUNNING",
    isolation_mode: "worktree",
    context_mode: "persistent",
    cap_mask: 0,
    depth: 0,
    generation: 1,
    preset_id: "claude",
    model_name: "claude-opus-4-6",
    reasoning_effort: "high",
    worktree_path: null,
    snapshot_commit: null,
    exit_summary: null,
    created_at: "2026-12-18T10:00:00Z",
    updated_at: "2026-12-18T10:01:00Z",
    ...overrides,
  };
}

function makeSlot(agentId: string, status: AgentSlotState["status"] = "IDLE"): AgentSlotState {
  return {
    agent_id: agentId,
    status,
    pid: status === "RUNNING" ? 1001 : null,
    current_task_id: null,
    preset_id: "claude",
    worktree_id: null,
    worktree_path: null,
    last_error: null,
  };
}

function makeEvent(
  seq: number,
  kind: TranscriptEvent["kind"] = "text",
  payload: unknown = { text: `msg-${seq}` },
): TranscriptEvent {
  return {
    seq,
    goal_id: "goal-1",
    process_id: "proc-root-1",
    kind,
    payload,
    created_at: "2026-12-18T10:00:00Z",
  };
}

function TimelineSessionHarness(props: {
  readonly processes: readonly AgentOsProcess[];
  readonly onSnapshot?: (s: ReturnType<typeof useGoalSession>) => void;
}) {
  const session = useGoalSession({ workspaceId: "ws-1", workspaceIds: ["ws-1"] });
  props.onSnapshot?.(session);
  return (
    <ChatTimeline
      workspaceName="repo"
      branch="main"
      resolvedTheme="dark"
      presets={session.agentOsPresets}
      activeGoal={session.activeGoal}
      processes={props.processes}
      transcript={session.transcript}
      verdicts={[]}
      hasMoreHistory={session.hasMoreHistory}
      hasNewerGap={session.hasNewerGap}
      missedLiveCount={session.missedLiveCount}
      loadingHistory={session.loadingHistory}
      historyError={session.historyError}
      prependCount={session.prependCount}
      jumpToLatestCount={session.jumpToLatestCount}
      submitting={session.submitting}
      error={session.goalError}
      onLoadOlderHistory={session.loadOlderHistory}
      onJumpToLatest={session.jumpToLatest}
      onRetryHistory={session.retryInitialLoad}
      onResumeGoal={session.resumeGoal}
      onCreateGoal={session.createGoal}
      onSendMessage={session.sendGoalMessage}
    />
  );
}

function DiagnosticsHarness() {
  const diagnostics = useDaemonDiagnostics("http://127.0.0.1:18421", true);
  return <SettingsDiagnostics baseUrl="http://127.0.0.1:18421" diagnostics={diagnostics} />;
}

function SidebarToolbarHarness(props: {
  readonly ws1: WorkspaceSlice;
  readonly onFocusWorkspace: (id: string) => void;
}) {
  const layout = useLayoutPreferences();
  return (
    <>
      <Toolbar
        workspace={props.ws1.info}
        workspaces={[props.ws1.summary]}
        recentWorkspaces={[]}
        backgroundApprovals={[]}
        presets={[]}
        selectedPreset="claude"
        selectedPresetAvailable
        customCmd=""
        paneCount={2}
        minPaneCount={1}
        activeSlotCount={0}
        autoFix={false}
        orchestratorRunning={false}
        hasActiveWork={false}
        wsStatus="open"
        hasAnyBusy={false}
        openingWorkspace={false}
        stoppingOrchestrator={false}
        sidebarOpen
        terminalOpen
        rightPanelOpen={false}
        stageMode="cli"
        legacySlotsExpanded={layout.prefs.expandedLegacySlots}
        theme={{
          themeMode: "dark",
          resolvedTheme: "dark",
          terminalForceDark: false,
          setTerminalForceDark: () => {},
          xtermTheme: {},
          setThemeMode: () => {},
          cycleTheme: () => {},
        }}
        onToggleLegacyControls={() =>
          layout.patchPrefs((p) => ({ ...p, expandedLegacySlots: !p.expandedLegacySlots }))
        }
        onResetLayout={() => {}}
        onToggleSidebar={() => {}}
        onToggleTerminal={() => {}}
        onToggleRightPanel={() => {}}
        onSelectPreset={() => {}}
        onCustomCmdChange={() => {}}
        onPaneCountChange={() => {}}
        onAutoFixChange={() => {}}
        onFocusWorkspace={props.onFocusWorkspace}
        onFocusApproval={() => {}}
        onOpenWorkspace={() => {}}
        onOpenPicker={() => {}}
        onStartAll={() => {}}
        onStopAll={() => {}}
      />
      <WorkspaceSidebar
        layout={layout}
        workspaceOrder={["ws-1"]}
        workspacesById={{ "ws-1": props.ws1 }}
        activeWorkspaceId="ws-1"
        recentWorkspaces={[]}
        defaultPreset="claude"
        slots={[makeSlot("agent-1")]}
        tasks={[]}
        aliases={{}}
        aliasesByRepo={{}}
        focusedAgentId="agent-1"
        renamingAgentId={null}
        busyKeys={new Set()}
        presetReady
        openingWorkspace={false}
        goalNav={{
          goals: [makeGoal()],
          activeGoalId: "goal-1",
          onSelectGoal: () => {},
          onNewGoal: () => {},
        }}
        onFocusWorkspace={props.onFocusWorkspace}
        onCloseWorkspace={() => {}}
        onOpenWorkspace={() => {}}
        onOpenPicker={() => {}}
        onFocusAgent={() => {}}
        onStartRename={() => {}}
        onCommitRename={() => {}}
        onCancelRename={() => {}}
        onResetAlias={() => {}}
        onBrowseFiles={() => {}}
        onInspectDiff={() => {}}
        onStartAgent={() => {}}
        onKillAgent={() => {}}
        onNewTask={() => {}}
        onDeleteTask={() => {}}
        onRetryTask={() => {}}
        onInspectTask={() => {}}
      />
    </>
  );
}

interface CliHarnessRef {
  hookApi?: ReturnType<typeof useAttachedProcessCli>;
  setStage?: (m: StageMode) => void;
  setRootId?: (id: string) => void;
  focused: string;
}

function AttachedCliHarness(props: { readonly capture: CliHarnessRef }) {
  const [stageMode, updateStage] = useState<StageMode>("chat");
  const [rootId, updateRoot] = useState("proc-root-1");
  const [focusedId, setFocusedId] = useState("agent-1");
  props.capture.setStage = updateStage;
  props.capture.setRootId = updateRoot;
  props.capture.focused = focusedId;
  props.capture.hookApi = useAttachedProcessCli({
    stageMode,
    workspaceId: "ws-1",
    activeGoal: makeGoal({ root_process_id: rootId }),
    processes: [
      makeProcess({ process_id: "proc-root-1" }),
      makeProcess({ process_id: "proc-root-2" }),
    ],
    visibleSlots: [makeSlot("agent-1")],
    aliases: {},
    focusedAgentId: focusedId,
    setFocusedAgentId: setFocusedId,
    onHideSlot: () => {},
    onKillSlot: () => {},
    onKillAndCloseSlot: () => {},
  });
  return null;
}

function DraftReaderHarness(props: {
  readonly store: GoalDraftStore;
  readonly defaults?: SettingsDefaults;
  readonly onRead: (text: string, model: string | null, effort: string) => void;
}) {
  const d = useGoalDraft({
    workspaceId: "ws-1",
    goalId: null,
    draftStore: props.store,
    presets: PRESETS,
    defaults: props.defaults,
  });
  props.onRead(d.draft, d.currentPreset?.model_name ?? null, d.effort);
  return null;
}

interface SidebarCliFlowRef {
  stageMode: StageMode;
  focused: string;
  setStageMode?: (m: StageMode) => void;
  setGoal?: (g: AgentOsGoal) => void;
  focusWorkspaceAgent?: (wsId: string, agentId: string) => void;
}

function SidebarCliFlowHarness(props: { readonly capture: SidebarCliFlowRef }) {
  const [mode, updateMode] = useState<StageMode>("chat");
  const [goal, updateGoal] = useState<AgentOsGoal>(() =>
    makeGoal({ goal_id: "goal-1", root_process_id: "proc-root-1" }),
  );
  const prefs = useWorkbenchSessionPrefs([], "ws-1");
  props.capture.stageMode = mode;
  props.capture.setStageMode = updateMode;
  props.capture.setGoal = updateGoal;
  props.capture.focused = prefs.focusedAgentId;

  const handlers = createWorkbenchSlotHandlers({
    state: {
      activeWorkspaceId: "ws-1",
      workspace: { repo_root: "/repo/a", is_git_repo: true },
      workspacesById: {},
    } as unknown as LockbayStateResult,
    actions: {
      startManualAgent: async () => {},
      killAgent: async () => {},
    } as unknown as ReturnType<typeof useLockbayActions>,
    prefs,
    layout: {
      prefs: { terminalOpen: mode !== "chat", stageMode: mode },
    } as unknown as LayoutPreferencesHandle,
    pane: {
      openTerminalCanvas: () => updateMode("cli"),
      openSlot: (_r: string | null, _c: number, id?: string) => id ?? "agent-2",
      hideSlot: () => ["agent-1"],
    } as unknown as WorkbenchPaneLayout,
    navigation: { cancel: () => {}, navigate: () => {} } as unknown as ReturnType<
      typeof useWorkspaceNavigation
    >,
    inspectorPrefs: { openTab: () => {} } as never,
    workspaceFiles: { setSourceWorktreeId: () => {} } as never,
    openSlotIds: ["agent-1", "agent-2"],
    onSetAlias: () => {},
  });
  props.capture.focusWorkspaceAgent = handlers.focusWorkspaceAgent;

  useAttachedProcessCli({
    stageMode: mode,
    workspaceId: "ws-1",
    activeGoal: goal,
    processes: [
      makeProcess({ process_id: "proc-root-1", goal_id: "goal-1" }),
      makeProcess({ process_id: "proc-root-2", goal_id: "goal-1" }),
      makeProcess({ process_id: "proc-goal2-root", goal_id: "goal-2" }),
    ],
    visibleSlots: [makeSlot("agent-1"), makeSlot("agent-2")],
    aliases: {},
    focusedAgentId: prefs.focusedAgentId,
    manualFocusSeq: prefs.manualFocusSeq,
    setFocusedAgentId: prefs.setFocusedAgentId,
    onHideSlot: () => {},
    onKillSlot: () => {},
    onKillAndCloseSlot: () => {},
  });
  return null;
}

function ReloadableSidebarHarness(props: {
  readonly ws: WorkspaceSlice;
  readonly tasks: readonly TaskSpec[];
}) {
  const layout = useLayoutPreferences();
  return (
    <WorkspaceSidebar
      layout={layout}
      workspaceOrder={["ws-1"]}
      workspacesById={{ "ws-1": props.ws }}
      activeWorkspaceId="ws-1"
      recentWorkspaces={[]}
      defaultPreset="claude"
      slots={[makeSlot("agent-1", "RUNNING")]}
      tasks={props.tasks}
      aliases={{}}
      aliasesByRepo={{}}
      focusedAgentId="agent-1"
      renamingAgentId={null}
      busyKeys={new Set()}
      presetReady
      openingWorkspace={false}
      goalNav={{
        goals: [makeGoal()],
        activeGoalId: "goal-1",
        onSelectGoal: () => {},
        onNewGoal: () => {},
      }}
      onFocusWorkspace={() => {}}
      onCloseWorkspace={() => {}}
      onOpenWorkspace={() => {}}
      onOpenPicker={() => {}}
      onFocusAgent={() => {}}
      onStartRename={() => {}}
      onCommitRename={() => {}}
      onCancelRename={() => {}}
      onResetAlias={() => {}}
      onBrowseFiles={() => {}}
      onInspectDiff={() => {}}
      onStartAgent={() => {}}
      onKillAgent={() => {}}
      onNewTask={() => {}}
      onDeleteTask={() => {}}
      onRetryTask={() => {}}
      onInspectTask={() => {}}
    />
  );
}

function serveBoundedTranscriptFetch(
  url: URL,
  allEvents: TranscriptEvent[],
  state: { tailCalls: number; deferBefore209: ((rows: TranscriptEvent[]) => void) | null },
): Promise<Response> | Response {
  if (url.pathname.endsWith("/agent-os/presets")) return Response.json(PRESETS);
  if (url.pathname.endsWith("/skills")) return Response.json({ version: 1, skills: [] });
  if (url.pathname.endsWith("/goals")) return Response.json([makeGoal()]);
  if (!url.pathname.endsWith("/transcript")) return Response.json([]);
  if (url.searchParams.get("tail") === "true") {
    state.tailCalls += 1;
    return state.tailCalls === 1
      ? new Response("fail", { status: 503 })
      : Response.json(allEvents.slice(-200));
  }
  const before = Number(url.searchParams.get("before_seq"));
  const rows = allEvents.filter((e) => e.seq < before).slice(-200);
  if (before === 209 && state.deferBefore209 === null) {
    return new Promise<Response>((resolve) => {
      state.deferBefore209 = () => resolve(Response.json(rows));
    });
  }
  return Response.json(rows);
}

function serveResumeRetryFetch(
  url: URL,
  init: RequestInit | undefined,
  failedGoal: AgentOsGoal,
  resumedGoal: AgentOsGoal,
  state: { attempt: number; keys: string[] },
): Response {
  const path = url.pathname;
  if (path.endsWith("/goals/goal-retry-1/resume") && init?.method === "POST") {
    const body = JSON.parse(String(init.body ?? "{}")) as { idempotency_key: string };
    state.keys.push(body.idempotency_key);
    state.attempt += 1;
    return state.attempt === 1
      ? new Response("timeout", { status: 504 })
      : Response.json(resumedGoal);
  }
  if (path.endsWith("/goals")) return Response.json([failedGoal]);
  if (path.endsWith("/agent-os/presets")) return Response.json(PRESETS);
  if (path.endsWith("/skills")) return Response.json({ version: 1, skills: [] });
  return Response.json([]);
}

function serveTranscriptScenario(url: URL, state: { tailCalls: number }): Response {
  if (url.pathname.endsWith("/agent-os/presets")) return Response.json(PRESETS);
  if (url.pathname.endsWith("/skills")) return Response.json({ version: 1, skills: [] });
  if (url.pathname.endsWith("/goals")) return Response.json([makeGoal()]);
  if (!url.pathname.endsWith("/transcript")) return Response.json([]);
  if (url.searchParams.get("tail") === "true") {
    state.tailCalls += 1;
    if (state.tailCalls === 1) return new Response("boom", { status: 500 });
    return Response.json([
      makeEvent(201, "text", { text: "tail-201" }),
      makeEvent(202, "status", {
        event: "process_stderr",
        category: "cli_warn",
        summary: "stderr safe summary",
        truncated: true,
      }),
      makeEvent(203, "status", { event: "turn_completed", exec_seq: 3 }),
    ]);
  }
  if (url.searchParams.get("before_seq") === "201") {
    return Response.json([
      makeEvent(199, "text", { text: "older-199" }),
      makeEvent(200, "text", { text: "older-200" }),
    ]);
  }
  return Response.json([]);
}

let host: HTMLDivElement;
let root: Root;

beforeEach(() => {
  vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true);
  window.localStorage.clear();
  transcriptSockets.latest = null;
  terminalHarness.sent = [];
  terminalHarness.customKeyHandler = null;
  terminalHarness.onDataCb = null;
  terminalHarness.disableStdin = undefined;
  terminalHarness.selection = "";
  host = document.createElement("div");
  document.body.append(host);
  root = createRoot(host);
});

afterEach(async () => {
  await act(async () => root.unmount());
  host.remove();
  vi.useRealTimers();
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

describe("Phase 5 Batch 5C UX regressions", () => {
  it("1. paginates long transcripts (tail + before_seq without scroll-to-bottom), retries on initial failure, merges WS live events, and renders stderr & turn_completed", async () => {
    vi.useFakeTimers();
    const scrollIntoView = vi.fn();
    Element.prototype.scrollIntoView = scrollIntoView;
    const requestedUrls: string[] = [];
    const fetchState = { tailCalls: 0 };

    vi.stubGlobal("fetch", async (raw: string) => {
      requestedUrls.push(raw);
      return serveTranscriptScenario(new URL(raw), fetchState);
    });

    await act(async () => root.render(<TimelineSessionHarness processes={[makeProcess()]} />));
    await act(async () => {
      await Promise.resolve();
    });
    expect(host.textContent).toContain("加载会话记录失败，正在自动重试");
    await act(async () => {
      await vi.advanceTimersByTimeAsync(500);
    });
    expect(requestedUrls.some((u) => u.includes("tail=true") && u.includes("limit=200"))).toBe(
      true,
    );
    expect(transcriptSockets.latest?.initialAfterSeq).toBe(203);
    expect(host.textContent).toContain("第 3 轮已完成");

    const stderrToggle = host.querySelector<HTMLButtonElement>('[data-chat-stderr="true"] button');
    expect(stderrToggle?.getAttribute("aria-expanded")).toBe("false");
    await act(async () => stderrToggle?.click());
    expect(host.textContent).toContain("stderr safe summary");

    const scrollCallsBeforePrepend = scrollIntoView.mock.calls.length;
    const loadOlderBtn = host.querySelector<HTMLButtonElement>('[data-load-older-history="true"]');
    expect(loadOlderBtn).not.toBeNull();
    await act(async () => loadOlderBtn?.click());
    expect(requestedUrls.some((u) => u.includes("before_seq=201") && u.includes("limit=200"))).toBe(
      true,
    );
    expect(host.textContent).toContain("older-199");
    expect(scrollIntoView.mock.calls.length).toBe(scrollCallsBeforePrepend);

    await act(async () => {
      transcriptSockets.latest?.onEvent(
        makeEvent(203, "status", { event: "turn_completed", exec_seq: 3 }),
      );
      transcriptSockets.latest?.onEvent(makeEvent(204, "text", { text: "live-204" }));
    });
    expect(host.textContent).toContain("live-204");
    expect(scrollIntoView.mock.calls.length).toBeGreaterThan(scrollCallsBeforePrepend);
  });

  it("2. displays failed Goal resume banner with file-change notice, posts /resume with idempotency_key, and switches to linked Goal", async () => {
    const resumeBodies: unknown[] = [];
    const failedGoal = makeGoal({
      goal_id: "goal-failed-1",
      state: "FAILED",
      can_resume: true,
      resume_reason: "process crashed",
    });
    const resumedGoal = makeGoal({
      goal_id: "goal-linked-2",
      title: "Refactor auth (resumed)",
      source_goal_id: "goal-failed-1",
      state: "ACTIVE",
    });
    const routes: Record<string, () => Response> = {
      "/api/agent-os/presets": () => Response.json(PRESETS),
      "/api/workspaces/ws-1/skills": () => Response.json({ version: 1, skills: [] }),
      "/api/workspaces/ws-1/goals": () => Response.json([failedGoal]),
    };

    vi.stubGlobal("fetch", async (raw: string, init?: RequestInit) => {
      const path = new URL(raw).pathname;
      if (path.endsWith("/goals/goal-failed-1/resume") && init?.method === "POST") {
        resumeBodies.push(JSON.parse(String(init.body ?? "{}")));
        return Response.json(resumedGoal);
      }
      return routes[path]?.() ?? Response.json([]);
    });

    await act(async () => root.render(<TimelineSessionHarness processes={[]} />));
    expect(host.querySelector('[data-goal-resume-banner="true"]')).not.toBeNull();
    expect(host.textContent).toContain("不会自动恢复已清理隔离区中的未合并文件变更");

    const btn = host.querySelector<HTMLButtonElement>('[data-resume-goal-btn="true"]');
    await act(async () => btn?.click());
    expect(resumeBodies).toHaveLength(1);
    expect((resumeBodies[0] as { idempotency_key?: string }).idempotency_key).toMatch(
      /^resume-goal-failed-1-/,
    );
    expect(host.querySelector('[data-linked-source-goal="goal-failed-1"]')).not.toBeNull();
  });

  it("3. loads Provider Diagnostics strictly on-demand in Settings without 15s polling and keeps /api/diagnostics strict", async () => {
    vi.useFakeTimers();
    const calls: string[] = [];
    const diagPayload = {
      listen_address: "127.0.0.1:18421",
      memory_enabled: true,
      memory_max_bytes: 1024 * 1024,
      startup_worktree_ttl_ms: 60_000,
      effective_worktree_ttl_ms: 300_000,
      logs_dir: "logs",
      log_filename_pattern: "lockbayd.YYYY-MM-DD.log" as const,
      log_level: "info" as const,
      log_format: "json" as const,
      log_retention: 7,
      crash_log: "logs/crash.log",
      cli_crash_log: "logs/cli-crash.log",
      active_goals_count: 1,
      active_processes_count: 2,
    };
    const providersPayload = {
      schema_version: 1,
      providers: [
        {
          provider: "claude",
          available: true,
          version: "1.2.3",
          supported_modes: ["launch", "resume"],
          capabilities: [{ scenario: "launch", supported: true, reason: null }],
          error: null,
          unsupported_reasons: [],
        },
        {
          provider: "codex",
          available: false,
          version: null,
          supported_modes: [],
          capabilities: [{ scenario: "launch", supported: false, reason: "missing binary" }],
          error: "not_installed",
          unsupported_reasons: ["not installed"],
        },
      ],
    };

    vi.stubGlobal("fetch", async (raw: string) => {
      calls.push(raw);
      if (raw.endsWith("/api/diagnostics/providers")) return Response.json(providersPayload);
      if (raw.endsWith("/api/diagnostics")) return Response.json(diagPayload);
      if (raw.endsWith("/api/schedules/jobs")) return Response.json({ jobs: [] });
      return Response.json({
        app: "lockbay",
        status: "ok",
        active_workspace_id: null,
        active_workspace: null,
        parent_pid: null,
        workspaces_count: 1,
        total_active_agents: 0,
      });
    });

    await act(async () => root.render(<DiagnosticsHarness />));
    await act(async () => {
      await Promise.resolve();
    });
    expect(calls.filter((u) => u.endsWith("/api/diagnostics/providers"))).toHaveLength(1);
    expect(host.textContent).toContain("Provider 能力矩阵");
    expect(host.textContent).toContain("可用 · 1.2.3");
    expect(host.textContent).toContain("未安装");

    await act(async () => {
      await vi.advanceTimersByTimeAsync(45_000);
    });
    expect(calls.filter((u) => u.endsWith("/api/diagnostics/providers"))).toHaveLength(1);
    expect(calls.filter((u) => u.endsWith("/api/diagnostics")).length).toBeGreaterThanOrEqual(2);

    const probeBtn = Array.from(host.querySelectorAll("button")).find((b) =>
      b.textContent?.includes("重新探测 Provider"),
    );
    expect(probeBtn).toBeDefined();
    await act(async () => probeBtn?.click());
    expect(calls.filter((u) => u.endsWith("/api/diagnostics/providers"))).toHaveLength(2);
    expect(DiagnosticsSchema.safeParse({ ...diagPayload, providers: [] }).success).toBe(false);
  });

  it("4. folds LegacySlotsSection & Toolbar RunControlGroup by default, persists toggle, and enforces safe useAttachedProcessCli focus follow", async () => {
    const ws1: WorkspaceSlice = {
      summary: {
        workspace_id: "ws-1",
        repo_root: "/repo/alpha",
        branch: "main",
        head_commit: null,
        is_git_repo: true,
        active_agents: 1,
        pending_approvals: 2,
        orchestrator_running: false,
      },
      info: {
        workspace_id: "ws-1",
        repo_root: "/repo/alpha",
        branch: "main",
        head_commit: null,
        is_git_repo: true,
        recent_workspaces: [],
      },
      tasks: [],
      agents: [makeSlot("agent-1")],
      orchestratorRunning: false,
      autoFixEnabled: false,
      approvals: [],
      loaded: true,
    };
    const onFocusWorkspace = vi.fn();

    await act(async () =>
      root.render(<SidebarToolbarHarness ws1={ws1} onFocusWorkspace={onFocusWorkspace} />),
    );
    expect(
      host.querySelector('[data-legacy-slots-section="true"]')?.getAttribute("data-expanded"),
    ).toBe("false");
    expect(host.querySelector('[data-workspace-compact-list="true"]')?.textContent).toContain(
      "alpha",
    );
    expect(
      host
        .querySelector('[data-borderless-select="true"][aria-label="并发槽位数"]')
        ?.closest(".hidden"),
    ).not.toBeNull();
    expect(host.querySelector('[data-legacy-run-controls-toggle="true"]')).not.toBeNull();

    await act(async () => {
      host.querySelector<HTMLButtonElement>('[data-legacy-slots-toggle="true"]')?.click();
    });
    expect(
      host.querySelector('[data-legacy-slots-section="true"]')?.getAttribute("data-expanded"),
    ).toBe("true");
    expect(
      host
        .querySelector('[data-borderless-select="true"][aria-label="并发槽位数"]')
        ?.closest(".hidden"),
    ).toBeNull();
    expect(host.querySelector('[data-legacy-run-controls-toggle="true"]')).toBeNull();

    const capture: CliHarnessRef = { focused: "agent-1" };
    await act(async () => root.render(<AttachedCliHarness capture={capture} />));
    expect(capture.focused).toBe("agent-1");
    await act(async () => capture.setStage?.("cli"));
    expect(capture.focused).toBe("proc-root-1");
    await act(async () => capture.setRootId?.("proc-root-2"));
    expect(capture.focused).toBe("proc-root-2");

    await act(async () => capture.hookApi?.handleHideSlot("proc-root-2"));
    expect(capture.focused).toBe("agent-1");
    expect(capture.hookApi?.terminalSlots.some((s) => s.agent_id === "proc-root-2")).toBe(false);

    await act(async () => capture.hookApi?.handleFocusSlot("agent-1"));
    await act(async () => capture.setRootId?.("proc-root-1"));
    expect(capture.focused).toBe("agent-1");
  });

  it("5. locks proc-* terminal input & external writer while preserving copy, wires ProcessCliBar deliverability, and routes proc-* review to Process Inspector", async () => {
    const writers = new Map<string, ((text: string) => void) | null>();
    const onInspectProcess = vi.fn();
    const onMessageProcess = vi.fn(async () => makeProcess());

    await act(async () =>
      root.render(
        <TerminalPane
          workspaceId="ws-1"
          slot={makeSlot("proc-root-1", "RUNNING")}
          process={makeProcess({ process_id: "proc-root-1", state: "WAITING_INPUT" })}
          isFocused
          isExpanded={false}
          editing={false}
          busy={false}
          canStart={false}
          xtermTheme={{}}
          fontSize={13}
          onFocus={() => {}}
          onToggleExpand={() => {}}
          onStartRename={() => {}}
          onCommitRename={() => {}}
          onCancelRename={() => {}}
          onRegisterWriter={(k, w) => writers.set(k, w)}
          onStartManual={() => {}}
          onKill={() => {}}
          onInspect={() => {}}
          onInspectProcess={onInspectProcess}
          onMessageProcess={onMessageProcess}
        />,
      ),
    );

    expect(terminalHarness.disableStdin).toBe(true);
    expect(writers.get(makeTerminalKey("ws-1", "proc-root-1"))).toBeNull();
    terminalHarness.onDataCb?.("echo hacked\n");
    expect(terminalHarness.sent).toEqual([]);

    const writeText = vi.fn(async () => {});
    Object.defineProperty(navigator, "clipboard", {
      value: { writeText },
      configurable: true,
    });
    terminalHarness.selection = "copied output";
    const copyEv = new KeyboardEvent("keydown", { key: "c", ctrlKey: true, cancelable: true });
    expect(terminalHarness.customKeyHandler?.(copyEv)).toBe(false);
    expect(writeText).toHaveBeenCalledWith("copied output");

    const pasteEv = new KeyboardEvent("keydown", { key: "v", ctrlKey: true, cancelable: true });
    expect(terminalHarness.customKeyHandler?.(pasteEv)).toBe(false);
    expect(pasteEv.defaultPrevented).toBe(true);

    const reviewBtn = host.querySelector<HTMLButtonElement>('[data-process-review-btn="true"]');
    await act(async () => reviewBtn?.click());
    expect(onInspectProcess).toHaveBeenCalledWith("proc-root-1");

    const input = host.querySelector<HTMLInputElement>('[data-process-cli-bar="true"] input');
    const sendBtn = host.querySelector<HTMLButtonElement>('[data-process-cli-send="true"]');
    await act(async () => {
      if (!input) return;
      const setter = Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")?.set;
      setter?.call(input, "focus on tests");
      input.dispatchEvent(new Event("input", { bubbles: true }));
    });
    await act(async () => sendBtn?.click());
    expect(onMessageProcess).toHaveBeenCalledWith("proc-root-1", "focus on tests");

    // RUNNING root is busy in turn-scoped mode -> disabled and explicitly labeled
    await act(async () =>
      root.render(
        <ProcessCliBar
          processId="proc-root-busy"
          process={makeProcess({ process_id: "proc-root-busy", kind: "root", state: "RUNNING" })}
          onSendMessage={onMessageProcess}
        />,
      ),
    );
    expect(
      host.querySelector('[data-process-cli-bar="true"]')?.getAttribute("data-deliverable"),
    ).toBe("false");
    expect(host.textContent).toContain("本轮运行中（忙态不可投递，等待空闲）");
    expect(
      host.querySelector<HTMLInputElement>('[data-process-cli-bar="true"] input')?.disabled,
    ).toBe(true);
    expect(host.querySelector<HTMLButtonElement>('[data-process-cli-send="true"]')?.disabled).toBe(
      true,
    );

    // RUNNING continuous-stream child process remains deliverable
    await act(async () =>
      root.render(
        <ProcessCliBar
          processId="proc-worker-1"
          process={makeProcess({ process_id: "proc-worker-1", kind: "worker", state: "RUNNING" })}
          onSendMessage={onMessageProcess}
        />,
      ),
    );
    expect(
      host.querySelector('[data-process-cli-bar="true"]')?.getAttribute("data-deliverable"),
    ).toBe("true");
    expect(
      host.querySelector<HTMLInputElement>('[data-process-cli-bar="true"] input')?.disabled,
    ).toBe(false);

    await act(async () =>
      root.render(
        <ProcessCliBar
          processId="proc-done-1"
          process={makeProcess({ process_id: "proc-done-1", state: "COMPLETED" })}
          onSendMessage={onMessageProcess}
        />,
      ),
    );
    expect(
      host.querySelector('[data-process-cli-bar="true"]')?.getAttribute("data-deliverable"),
    ).toBe("false");
    expect(
      host.querySelector<HTMLInputElement>('[data-process-cli-bar="true"] input')?.disabled,
    ).toBe(true);

    const mockTerm = {
      attachCustomKeyEventHandler: vi.fn(),
      hasSelection: () => false,
      getSelection: () => "",
    };
    attachSmartKeyHandler(mockTerm as never, () => true, true);
    expect(mockTerm.attachCustomKeyEventHandler).toHaveBeenCalledOnce();
  });

  it("6. redacts Design Mode snippet, preserves existing new-Goal draft, keeps CreateGoalRequest clean, and preserves legacy TaskFormModal entry", async () => {
    const store = createGoalDraftStore();
    appendTextToNewGoalDraft(store, "ws-1", "已有草稿内容", PRESETS);
    const selection: DesignElementSelection = {
      selector: "button.primary",
      tagName: "button",
      outerHtml: '<button class="primary">Submit</button>',
      textSummary: "Submit",
      pageUrl: "http://127.0.0.1:5173/",
      viewport: { width: 1280, height: 720 },
      boundingRect: { x: 0, y: 0, width: 100, height: 32 },
      computedStyles: { color: "red" },
      breadcrumbs: ["main", "button.primary"],
      hasParent: true,
      hasChild: false,
      consoleErrors: [],
      sourceHint: {
        fileName: "C:\\Users\\alice\\secret-proj\\Button.tsx",
        lineNumber: 42,
        columnNumber: 3,
        componentName: "PrimaryBtn",
      },
    };
    const noteRes: DesignNoteResponse = {
      note_id: "note-1",
      rel_path: ".lockbay/design-notes/note-1.md",
      screenshot_rel_path: null,
      cdp_console_errors: [],
      cdp_network_errors: [],
      capture_status: "skipped",
      capture_warning: null,
      terminal_prompt: "prompt",
      task_title: "Adjust button",
      task_prompt: "Adjust button spacing",
    };

    const onCreateTask = vi.fn();
    const onSendToGoalDraft = vi.fn(
      (res: DesignNoteResponse, sel: DesignElementSelection, note: string) => {
        const snippet = buildDesignGoalDraftSnippet(sel, note, res);
        appendTextToNewGoalDraft(store, "ws-1", snippet, PRESETS);
      },
    );

    await act(async () =>
      root.render(
        <DesignSelectionCard
          selection={selection}
          consoleErrors={[]}
          savingNote={false}
          noteFeedback={null}
          cdpStatus={null}
          captureWithCdp={false}
          onToggleCaptureWithCdp={() => {}}
          onNavigate={() => {}}
          onClear={() => {}}
          onSubmitNote={async () => noteRes}
          onCreateDesignTask={onCreateTask}
          onSendToGoalDraft={onSendToGoalDraft}
        />,
      ),
    );

    const textarea = host.querySelector("textarea");
    await act(async () => {
      if (!textarea) return;
      const setter = Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, "value")?.set;
      setter?.call(
        textarea,
        "修复样式 Bearer eyJhbGciOiJIUzI1NiJ9.secret sk-1234567890abcdef token=abc123",
      );
      textarea.dispatchEvent(new Event("input", { bubbles: true }));
    });
    await act(async () => {
      host.querySelector<HTMLButtonElement>('[data-design-send-goal-draft="true"]')?.click();
    });

    let draftText = "";
    await act(async () =>
      root.render(
        <DraftReaderHarness
          store={store}
          onRead={(text) => {
            draftText = text;
          }}
        />,
      ),
    );
    expect(draftText).toContain("已有草稿内容");
    expect(draftText).toContain("[REDACTED]");
    expect(draftText).toContain("[REDACTED_KEY]");
    expect(draftText).toContain("[LOCAL_PATH]");
    expect(draftText).not.toContain("eyJhbGciOiJIUzI1NiJ9");
    expect(draftText).not.toContain("sk-1234567890abcdef");
    expect(draftText).not.toContain("C:\\Users\\alice");

    const postedBodies: Record<string, unknown>[] = [];
    vi.stubGlobal("fetch", async (_raw: string, init?: RequestInit) => {
      postedBodies.push(JSON.parse(String(init?.body ?? "{}")));
      return Response.json(makeGoal());
    });
    const api = createAgentOsApi("http://127.0.0.1:18421");
    await api.createGoal("ws-1", {
      title: "Design polish",
      prompt: draftText,
      preset_id: "claude",
    });
    expect(Object.keys(postedBodies[0] ?? {}).sort()).toEqual(["preset_id", "prompt", "title"]);
    expect(onCreateTask).not.toHaveBeenCalled();
  });

  it("7. surfaces cross-workspace Goal/process counts and shutdown failure retry / explicit force exit in CloseConfirmModal", async () => {
    let failure: ShutdownFailureState | null = null;
    const destroyWindow = vi.fn(async () => {});
    const failedItem = { workspace_id: "ws-2", target_id: "proc-9", reason: "timeout" };
    const ok = await runCoordinatedShutdown({
      isBusy: () => false,
      setBusy: () => {},
      stopActive: async () => ({
        can_exit: false,
        all_stopped: false,
        stopped_goals: 1,
        stopped_slots: 0,
        failed: [failedItem],
        remaining: 1,
        workspaces: [
          {
            workspace_id: "ws-2",
            stopped_goals: 1,
            stopped_slots: 0,
            failed: [failedItem],
            remaining: 1,
          },
        ],
      }),
      destroyWindow,
      onResetModal: () => {},
      onFailure: (f) => {
        failure = f;
      },
      onClearFailure: () => {
        failure = null;
      },
    });
    expect(ok).toBe(false);
    expect(destroyWindow).not.toHaveBeenCalled();
    expect(failure).not.toBeNull();

    const onRetry = vi.fn(async () => {});
    const onForceExit = vi.fn(async () => {});
    await act(async () =>
      root.render(
        <CloseConfirmModal
          open
          busy={false}
          diagnostics={{
            snapshot: {
              listen_address: "127.0.0.1:18421",
              memory_enabled: true,
              memory_max_bytes: 1024 * 1024,
              startup_worktree_ttl_ms: 60_000,
              effective_worktree_ttl_ms: 300_000,
              logs_dir: "<data_dir>/logs",
              log_filename_pattern: "lockbayd.YYYY-MM-DD.log",
              log_level: "info",
              log_format: "json",
              log_retention: 7,
              crash_log: "<data_dir>/logs/crash.log",
              cli_crash_log: "<data_dir>/logs/cli-crash.log",
              active_goals_count: 3,
              active_processes_count: 5,
            },
            failed: false,
            active: true,
            uncertain: false,
            refresh: async () => true,
          }}
          shutdownFailure={failure}
          onCancel={() => {}}
          onConfirmForceClose={onRetry}
          onConfirmExplicitForceExit={onForceExit}
        />,
      ),
    );
    expect(host.textContent).toContain("3 个活跃 Goal、5 个活跃进程");
    expect(host.textContent).toContain("ws-2");
    expect(host.textContent).toContain("proc-9");

    const buttons = Array.from(host.querySelectorAll("button"));
    const retryBtn = buttons.find((b) => b.textContent?.includes("重试停止"));
    const forceBtn = buttons.find((b) => b.textContent?.includes("强制退出"));
    expect(retryBtn).toBeDefined();
    expect(forceBtn).toBeDefined();
    await act(async () => retryBtn?.click());
    await act(async () => forceBtn?.click());
    expect(onRetry).toHaveBeenCalledOnce();
    expect(onForceExit).toHaveBeenCalledOnce();
    expect(DEFAULT_LAYOUT_PREFS_V2.expandedLegacySlots).toBe(false);
  });

  it("8. redacts lbp_/ticket=/paths in Design Mode, preserves existing draft trailing breaks verbatim, and applies Settings preset_defaults", async () => {
    const store = createGoalDraftStore();
    const defaults: SettingsDefaults = {
      version: 1,
      schema_version: 1,
      selected_preset_id: "claude",
      preset_defaults: {
        claude: { model_name: "claude-sonnet-4-6", reasoning_effort: "medium" },
        codex: { model_name: null, reasoning_effort: null },
        gemini: { model_name: null, reasoning_effort: null },
      },
      default_permission_mode: "accept_edits",
      workspace_reference_dirs: { "ws-1": ["docs"] },
    };

    const selection: DesignElementSelection = {
      selector: "a[href='http://127.0.0.1/?ticket=sec_tkt_99']",
      tagName: "a",
      outerHtml: "<a>link</a>",
      textSummary: "link",
      pageUrl: "http://127.0.0.1:5173/",
      viewport: { width: 1280, height: 720 },
      boundingRect: { x: 0, y: 0, width: 100, height: 24 },
      computedStyles: {},
      breadcrumbs: [],
      hasParent: false,
      hasChild: false,
      consoleErrors: [],
      sourceHint: {
        fileName: "C:/Users/bob/proj/Link.tsx",
        lineNumber: 12,
        columnNumber: 1,
        componentName: "LinkBtn",
      },
    };
    const noteRes: DesignNoteResponse = {
      note_id: "note-2",
      rel_path: ".lockbay/design-notes/note-2.md",
      screenshot_rel_path: "/Users/bob/shot.png",
      cdp_console_errors: [],
      cdp_network_errors: [],
      capture_status: "skipped",
      capture_warning: null,
      terminal_prompt: "",
      task_title: "",
      task_prompt: "",
    };

    const snippet = buildDesignGoalDraftSnippet(
      selection,
      "Check lbp_proc_secret_123 and ?ticket=tkt_xyz&ok=1",
      noteRes,
    );
    appendTextToNewGoalDraft(store, "ws-1", snippet, PRESETS, defaults);

    let readModel: string | null = null;
    let readEffort = "";
    let readText = "";
    await act(async () =>
      root.render(
        <DraftReaderHarness
          store={store}
          defaults={defaults}
          onRead={(text, model, effort) => {
            readText = text;
            readModel = model;
            readEffort = effort;
          }}
        />,
      ),
    );
    expect(readModel).toBe("claude-sonnet-4-6");
    expect(readEffort).toBe("medium");
    expect(readText).not.toContain("lbp_proc_secret_123");
    expect(readText).not.toContain("tkt_xyz");
    expect(readText).not.toContain("sec_tkt_99");
    expect(readText).not.toContain("C:/Users/bob");
    expect(readText).not.toContain("/Users/bob");

    const note = [
      "Authorization: Bearer R2MARKER_FAKE_SAMPLE",
      `"Proxy-Authorization"='Basic R2MARKER'`,
      `Authorization: Digest username="demo", response="R2MARKER"`,
      "Authorization=Token R2MARKER",
      String.raw`"C:\Users\Demo User\R2MARKER\Example.tsx" 'D:/My Projects/R2MARKER/src'`,
      String.raw`'\\server\My Share\R2MARKER' "~/My Projects/R2MARKER" '/home/Demo User/R2MARKER'`,
      `file:///home/R2MARKER/view.tsx 'file://localhost/My Projects/R2MARKER' file:///C:/R2MARKER`,
    ].join("\n");
    const draftStore = createGoalDraftStore();
    for (const fileName of [
      "D:/My Projects/R2MARKER/src/View.tsx",
      "file:///home/R2MARKER/View.tsx",
    ]) {
      const safe = buildDesignGoalDraftSnippet(
        {
          ...selection,
          sourceHint: { fileName, lineNumber: 12, columnNumber: 1, componentName: null },
        },
        note,
      );
      expect(safe).toContain("a[href='http://127.0.0.1/?ticket=[REDACTED]']");
      expect(safe).toContain("([LOCAL_PATH]:12)");
      appendTextToNewGoalDraft(draftStore, "ws-1", safe, PRESETS, defaults);
    }
    const posted: { title: string; prompt: string }[] = [];
    vi.stubGlobal("fetch", async (_url: string, init: RequestInit) => {
      posted.push(JSON.parse(String(init.body)));
      return Response.json(makeGoal());
    });
    const api = createAgentOsApi("http://127.0.0.1:18421");
    await act(async () =>
      root.render(
        <ChatComposer
          workspaceId="ws-1"
          workspaceName="repo"
          branch="main"
          draftStore={draftStore}
          defaults={defaults}
          presets={PRESETS}
          skills={[]}
          processes={[]}
          activeGoal={null}
          rootUsage={null}
          submitting={false}
          onCreateGoal={(payload) => api.createGoal("ws-1", payload)}
          onSendMessage={vi.fn()}
          onUpdatePermission={vi.fn()}
          onOpenCli={vi.fn()}
        />,
      ),
    );
    const editor = host.querySelector("textarea");
    const draft = editor?.value;
    await act(async () => {
      editor?.dispatchEvent(new KeyboardEvent("keydown", { key: "Enter", bubbles: true }));
    });
    expect(posted).toHaveLength(1);
    expect(posted[0]?.title).toBe("Authorization: [REDACTED]");
    expect(posted[0]?.prompt).toBe(draft);
    expect(draft).not.toMatch(/R2MARKER|sec_tkt_99|file:\/\//);

    // Verbatim preservation of existing draft trailing spaces & Markdown hard line breaks
    const store2 = createGoalDraftStore();
    const key = JSON.stringify(["ws-1", null]);
    store2.update(key, {
      text: "existing  \n\n  ",
      defaults,
      limits: { tokens: "", currency: "", minor: "" },
      presets: [...PRESETS],
      id: "claude",
      effort: null,
      permission: "auto",
      dirs: [],
      confirmed: false,
    });
    appendTextToNewGoalDraft(store2, "ws-1", "new note", PRESETS, defaults);
    expect(store2.get(key)?.text.startsWith("existing  \n\n  ")).toBe(true);
    expect(store2.get(key)?.text).toContain("new note");
  });

  it("9. prevents internal seq gaps on >600-item paging + WS live events (A2 & A4), offers jump-to-latest and manual initial retry", async () => {
    const scrollIntoView = vi.fn();
    Element.prototype.scrollIntoView = scrollIntoView;
    const allEvents = Array.from({ length: 808 }, (_, idx) => makeEvent(idx + 1));
    const fetchState: {
      tailCalls: number;
      deferBefore209: ((rows: TranscriptEvent[]) => void) | null;
    } = { tailCalls: 0, deferBefore209: null };
    const sessionRef: { current: ReturnType<typeof useGoalSession> | null } = { current: null };

    vi.stubGlobal("fetch", async (raw: string) =>
      serveBoundedTranscriptFetch(new URL(raw), allEvents, fetchState),
    );

    await act(async () =>
      root.render(
        <TimelineSessionHarness
          processes={[makeProcess()]}
          onSnapshot={(s) => {
            sessionRef.current = s;
          }}
        />,
      ),
    );
    // Initial load failed -> manual retry button works
    const retryBtn = host.querySelector<HTMLButtonElement>('[data-retry-history="true"]');
    expect(retryBtn).not.toBeNull();
    await act(async () => retryBtn?.click());
    expect(sessionRef.current?.transcript.map((e) => e.seq)[0]).toBe(609);
    expect(sessionRef.current?.transcript.at(-1)?.seq).toBe(808);

    // Page 2 times to reach full 600-item window [209..808]
    await act(async () => {
      host.querySelector<HTMLButtonElement>('[data-load-older-history="true"]')?.click();
    });
    await act(async () => {
      host.querySelector<HTMLButtonElement>('[data-load-older-history="true"]')?.click();
    });
    expect(sessionRef.current?.transcript).toHaveLength(600);
    expect(sessionRef.current?.transcript[0]?.seq).toBe(209);

    // A4 concurrent race: start before_seq=209, deliver WS 809 before HTTP resolves
    const loadOlderBtn = host.querySelector<HTMLButtonElement>('[data-load-older-history="true"]');
    await act(async () => loadOlderBtn?.click());
    await act(async () => {
      transcriptSockets.latest?.onEvent(makeEvent(809, "text", { text: "live-809" }));
    });
    await act(async () => {
      fetchState.deferBefore209?.([]);
    });

    const seqsAfterA4 = sessionRef.current?.transcript.map((e) => e.seq) ?? [];
    expect(seqsAfterA4).toHaveLength(600);
    expect(seqsAfterA4[0]).toBe(9);
    expect(seqsAfterA4.at(-1)).toBe(608);
    // Strictly contiguous: no internal gap (209 preserved, 809 not spliced across gap)
    for (let i = 1; i < seqsAfterA4.length; i += 1) {
      expect(seqsAfterA4[i]).toBe((seqsAfterA4[i - 1] ?? 0) + 1);
    }
    expect(sessionRef.current?.hasNewerGap).toBe(true);
    expect(sessionRef.current?.missedLiveCount).toBe(1);

    // A2: further WS event 810 while in history mode must NOT splice or scroll to bottom
    const scrollCallsBeforeWs = scrollIntoView.mock.calls.length;
    await act(async () => {
      transcriptSockets.latest?.onEvent(makeEvent(810, "text", { text: "live-810" }));
    });
    expect(sessionRef.current?.transcript.at(-1)?.seq).toBe(608);
    expect(sessionRef.current?.missedLiveCount).toBe(2);
    expect(scrollIntoView.mock.calls.length).toBe(scrollCallsBeforeWs);

    // Jump back to latest restores tail and clears gap
    const jumpBtn = host.querySelector<HTMLButtonElement>('[data-jump-to-latest="true"]');
    expect(jumpBtn).not.toBeNull();
    allEvents.push(makeEvent(809), makeEvent(810));
    await act(async () => jumpBtn?.click());
    expect(sessionRef.current?.hasNewerGap).toBe(false);
    expect(sessionRef.current?.transcript.at(-1)?.seq).toBe(810);
    expect(scrollIntoView.mock.calls.length).toBeGreaterThan(scrollCallsBeforeWs);
  });

  it.each([
    { tail: 808, cursor: 609, first: 409, burst: 601, missed: 401 },
    { tail: 599, cursor: 200, first: 1, burst: 2, missed: 1 },
    // Simulate a byte-limited 199-row page instead of the requested 200.
    { tail: 808, cursor: 409, first: 210, burst: 2, missed: 1 },
    { tail: 808, cursor: 609, first: 409, burst: 3, missed: 1, offsets: [3, 1, 3] },
  ])(
    "9b. merges $burst live frames during before_seq=$cursor without holes or inflated unread counts",
    async ({ tail, cursor, first, burst, missed, offsets }) => {
      const rows = Array.from({ length: tail }, (_, i) => makeEvent(i + 1));
      const state = { tailCalls: 1, deferBefore209: null };
      const ref: { current?: ReturnType<typeof useGoalSession> } = {};
      let finish: (() => void) | undefined;
      vi.stubGlobal("fetch", async (raw: string) => {
        const url = new URL(raw);
        if (url.searchParams.get("before_seq") !== String(cursor))
          return serveBoundedTranscriptFetch(url, rows, state);
        return new Promise<Response>((resolve) => {
          finish = () => resolve(Response.json(rows.slice(first - 1, cursor - 1)));
        });
      });
      await act(async () =>
        root.render(
          <TimelineSessionHarness
            processes={[makeProcess()]}
            onSnapshot={(s) => {
              ref.current = s;
            }}
          />,
        ),
      );
      const load = () =>
        host.querySelector<HTMLButtonElement>("[data-load-older-history]")?.click();
      if (cursor !== tail - 199) await act(async () => load());
      expect(ref.current?.transcript[0]?.seq).toBe(cursor);
      await act(async () => load());
      expect(finish).toBeDefined();
      await act(async () => {
        for (const i of offsets ?? Array.from({ length: burst }, (_, index) => index + 1)) {
          transcriptSockets.latest?.onEvent(makeEvent(tail + i));
        }
        finish?.();
      });
      expect(ref.current?.transcript.map((e) => e.seq)).toEqual(
        Array.from({ length: offsets ? 401 : 600 }, (_, i) => first + i),
      );
      expect(ref.current?.hasNewerGap).toBe(true);
      expect(ref.current?.missedLiveCount).toBe(missed);
      await act(async () => {
        for (const offset of [2, 1, 2, 0])
          transcriptSockets.latest?.onEvent(makeEvent(tail + burst + offset));
      });
      expect(ref.current?.missedLiveCount).toBe(missed + 2);
    },
  );

  it("10. honors sidebar focusWorkspaceAgent manual pin on first CLI entry and Root rotation, and resets pin on Goal switch", async () => {
    const capture: SidebarCliFlowRef = { stageMode: "chat", focused: "agent-1" };
    await act(async () => root.render(<SidebarCliFlowHarness capture={capture} />));
    // From chat mode, clicking sidebar agent-2 must enter CLI on agent-2 without proc-root-1 hijack
    await act(async () => capture.focusWorkspaceAgent?.("ws-1", "agent-2"));
    expect(capture.stageMode).toBe("cli");
    expect(capture.focused).toBe("agent-2");

    // Same Goal Root generation rotation must NOT hijack agent-2
    await act(async () =>
      capture.setGoal?.(makeGoal({ goal_id: "goal-1", root_process_id: "proc-root-2" })),
    );
    expect(capture.focused).toBe("agent-2");

    // Switching to another Goal resets manual pin so entering CLI follows new Goal's Root
    await act(async () => {
      capture.setStageMode?.("chat");
      capture.setGoal?.(makeGoal({ goal_id: "goal-2", root_process_id: "proc-goal2-root" }));
    });
    await act(async () => capture.setStageMode?.("cli"));
    expect(capture.focused).toBe("proc-goal2-root");
  });

  it("11. keeps LegacySlotsSection collapsed across reload when tasks exist, and reuses resumeGoal idempotency_key on retry", async () => {
    const wsWithTask: WorkspaceSlice = {
      summary: {
        workspace_id: "ws-1",
        repo_root: "/repo/alpha",
        branch: "main",
        head_commit: null,
        is_git_repo: true,
        active_agents: 0,
        pending_approvals: 0,
        orchestrator_running: false,
      },
      info: {
        workspace_id: "ws-1",
        repo_root: "/repo/alpha",
        branch: "main",
        head_commit: null,
        is_git_repo: true,
        recent_workspaces: [],
      },
      tasks: [],
      agents: [makeSlot("agent-1", "RUNNING")],
      orchestratorRunning: false,
      autoFixEnabled: false,
      approvals: [
        {
          request_id: "req-1",
          agent_id: "agent-1",
          tool: "bash",
          summary: "run",
          created_at: "2026-12-18T10:00:00Z",
        } as never,
      ],
      loaded: true,
    };
    const legacyTask: TaskSpec = {
      task_id: "task-legacy-1",
      title: "Old task",
      prompt: "do something",
      design_assets: null,
      verify_cmd: null,
      depends_on: [],
      status: "PENDING",
      assigned_agent_id: null,
      worktree_id: null,
      worktree_path: null,
      base_commit: null,
      snapshot_commit: null,
      attempt_count: 0,
      summary_result: null,
      created_at: "2026-12-18T10:00:00Z",
      updated_at: "2026-12-18T10:00:00Z",
    };

    await act(async () =>
      root.render(<ReloadableSidebarHarness ws={wsWithTask} tasks={[legacyTask]} />),
    );
    expect(
      host.querySelector('[data-legacy-slots-section="true"]')?.getAttribute("data-expanded"),
    ).toBe("false");
    // CompactWorkspaceList reflects live loaded slice approvals & busy state
    const compact = host.querySelector('[data-workspace-compact-list="true"]');
    expect(compact?.textContent).toContain("1");

    // Remount simulates page reload: persisted expandedLegacySlots=false still respected with tasks > 0
    await act(async () => root.unmount());
    root = createRoot(host);
    await act(async () =>
      root.render(<ReloadableSidebarHarness ws={wsWithTask} tasks={[legacyTask]} />),
    );
    expect(
      host.querySelector('[data-legacy-slots-section="true"]')?.getAttribute("data-expanded"),
    ).toBe("false");

    // resumeGoal reuses the same idempotency_key across failed network retry
    const retryState = { attempt: 0, keys: [] as string[] };
    const failedGoal = makeGoal({
      goal_id: "goal-retry-1",
      state: "FAILED",
      can_resume: true,
    });
    const resumedGoal = makeGoal({
      goal_id: "goal-retry-2",
      source_goal_id: "goal-retry-1",
      state: "ACTIVE",
    });
    vi.stubGlobal("fetch", async (raw: string, init?: RequestInit) =>
      serveResumeRetryFetch(new URL(raw), init, failedGoal, resumedGoal, retryState),
    );

    await act(async () => root.render(<TimelineSessionHarness processes={[]} />));
    const resumeBtn = host.querySelector<HTMLButtonElement>('[data-resume-goal-btn="true"]');
    await act(async () => resumeBtn?.click());
    await act(async () => resumeBtn?.click());
    expect(retryState.keys).toHaveLength(2);
    expect(retryState.keys[0]).toBe(retryState.keys[1]);
  });
});
