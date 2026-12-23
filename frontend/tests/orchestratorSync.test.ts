// @vitest-environment happy-dom
import { act, createElement } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { type LockbayStateResult, useLockbayState } from "../src/hooks/useLockbayState";
import type { AgentSlotState, WsEvent } from "../src/types/protocol";
import { idleDiagnostics } from "./diagnosticsFixture";

const mocks = vi.hoisted(() => ({
  getAgents: vi.fn(),
  socket: vi.fn<(options: { onEvent: (event: WsEvent) => void }) => { dispose(): void }>(),
}));

const workspace = {
  workspace_id: "ws-repo",
  repo_root: "E:/repo",
  branch: "main",
  head_commit: "abc1234",
  is_git_repo: true,
  recent_workspaces: [],
};

const workspaceSummary = {
  workspace_id: "ws-repo",
  repo_root: "E:/repo",
  branch: "main",
  head_commit: "abc1234",
  is_git_repo: true,
  active_agents: 0,
  orchestrator_running: false,
  pending_approvals: 0,
};

function makeSlot(id: string, status: AgentSlotState["status"]): AgentSlotState {
  return {
    agent_id: id,
    status,
    pid: status === "RUNNING" ? 1234 : null,
    current_task_id: null,
    preset_id: "codex",
    worktree_id: null,
    worktree_path: null,
    last_error: null,
  };
}

vi.mock("../src/services/apiClient", async (load) => ({
  ...(await load<object>()),
  createApiClient: () => ({
    baseUrl: "http://127.0.0.1:18420",
    checkHealth: async () => ({
      status: "ok",
      app: "lockbay",
      workspaces_count: 1,
      total_active_agents: 0,
      active_workspace_id: "ws-repo",
      active_workspace: workspace,
      parent_pid: null,
    }),
    listWorkspaces: async () => ({
      revision: 1,
      workspaces: [workspaceSummary],
      active_workspace_id: "ws-repo",
      recent_workspaces: [],
    }),
    listTasks: async () => [],
    listPresets: async () => [],
    listApprovals: async () => [],
    getAgents: mocks.getAgents,
    stopOrchestrator: async () => ({
      orchestrator_running: false,
      auto_fix_enabled: true,
      active_agent_ids: [],
    }),
  }),
}));
vi.mock("../src/services/wsClient", () => ({
  createEventsSocket: mocks.socket,
  createWorkspaceControlSocket: () => ({ dispose: () => {}, getCursor: () => null }),
}));

let latestState: LockbayStateResult;
function Probe() {
  latestState = useLockbayState();
  return null;
}

describe("orchestratorSync (D3)", () => {
  let root: Root;

  beforeEach(async () => {
    vi.resetAllMocks();
    vi.useFakeTimers();
    vi.setSystemTime(new Date("2026-11-28T08:00:00Z"));
    vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true);
    vi.stubGlobal("fetch", async () => Response.json(idleDiagnostics));
    mocks.getAgents.mockResolvedValue({
      agents: [makeSlot("agent-1", "IDLE")],
      orchestrator_running: false,
      auto_fix_enabled: true,
    });
    mocks.socket.mockReturnValue({ dispose: () => {} });
    root = createRoot(document.createElement("div"));
    await act(async () => root.render(createElement(Probe)));
    expect(latestState.bootPhase).toBe("ready");
    expect(latestState.orchestratorRunning).toBe(false);
  });

  afterEach(async () => {
    await act(async () => root.unmount());
    vi.useRealTimers();
    vi.unstubAllGlobals();
  });

  it("throttles GET /api/agents sync when active agent_status arrives while idle", async () => {
    mocks.getAgents.mockClear();
    mocks.getAgents.mockResolvedValue({
      agents: [makeSlot("agent-1", "RUNNING")],
      orchestrator_running: true,
      auto_fix_enabled: true,
    });

    const socket = mocks.socket.mock.lastCall?.[0];
    expect(socket).toBeDefined();

    await act(async () => {
      vi.advanceTimersByTime(2000);
      socket?.onEvent({
        type: "agent_status",
        workspace_id: "ws-repo",
        payload: makeSlot("agent-1", "RUNNING"),
      });
      socket?.onEvent({
        type: "agent_status",
        workspace_id: "ws-repo",
        payload: makeSlot("agent-2", "VERIFYING"),
      });
    });

    expect(mocks.getAgents).toHaveBeenCalledTimes(1);
    expect(latestState.orchestratorRunning).toBe(true);
  });
});
