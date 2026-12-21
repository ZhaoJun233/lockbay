// @vitest-environment happy-dom
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { App } from "../src/App";
import { useGoalSession } from "../src/hooks/useGoalSession";
import { idleDiagnostics } from "./diagnosticsFixture";

vi.mock("@xterm/xterm", () => ({
  Terminal: class {
    options = {};
    open = vi.fn();
    loadAddon = vi.fn();
    dispose = vi.fn();
    attachCustomKeyEventHandler = vi.fn();
    onData = () => ({ dispose: vi.fn() });
  },
}));
vi.mock("@xterm/addon-fit", () => ({
  FitAddon: class {
    fit = vi.fn();
  },
}));
const workspaces = ["a", "b"].map((workspace_id) => ({
  workspace_id,
  repo_root: `/repo/${workspace_id}`,
  branch: "main",
  head_commit: null,
  is_git_repo: true,
  active_agents: 0,
  orchestrator_running: false,
  pending_approvals: 0,
}));
const goal = {
  goal_id: "goal-a",
  workspace_id: "a",
  title: "Goal A",
  prompt: "start",
  state: "ACTIVE",
  generation: 1,
  permission_mode: "auto",
  isolation_mode: "worktree",
  model_name: "Active",
  reasoning_effort: "high",
  reference_dirs: [],
  usage_limits: { tokens: null, cost: null },
  source_goal_id: null,
  can_resume: false,
  resume_reason: null,
  root_process_id: null,
  created_at: "now",
  updated_at: "now",
};
const posts: { path: string; finish: (response: Response) => void }[] = [];
function routes(existing: boolean) {
  let revision = 1;
  const responses: Record<string, unknown> = {
    "/api/health": {
      app: "lockbay",
      status: "ok",
      workspaces_count: 2,
      total_active_agents: 0,
      parent_pid: null,
      active_workspace_id: "a",
      active_workspace: { ...workspaces[0], recent_workspaces: [] },
    },
    "/api/settings/defaults": {
      schema_version: 1,
      version: 0,
      selected_preset_id: null,
      default_permission_mode: "auto",
      preset_defaults: {},
      workspace_reference_dirs: {},
    },
    "/api/diagnostics": idleDiagnostics,
    "/api/auth/ws-ticket": { ticket: "once", expires_in_secs: 30 },
    "/api/workspaces/a/goals": existing ? [goal, { ...goal, goal_id: "other" }] : [],
  };
  vi.stubGlobal("fetch", async (url: string, init: RequestInit) => {
    const path = new URL(url).pathname;
    if (init.method === "POST" && /\/(goals|message)$/.test(path))
      return new Promise<Response>((finish) => posts.push({ path, finish }));
    if (path === "/api/workspaces" || path.endsWith("/focus"))
      return Response.json({
        workspaces,
        revision: revision++,
        active_workspace_id: path.split("/")[3] ?? "a",
        recent_workspaces: [],
      });
    if (path.endsWith("/agents"))
      return Response.json({ orchestrator_running: false, auto_fix_enabled: false, agents: [] });
    if (path.endsWith("/skills")) return Response.json({ version: 1, skills: [] });
    return Response.json(responses[path] ?? []);
  });
}
let host: HTMLDivElement;
let root: Root;
beforeEach(() => {
  vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true);
  vi.stubGlobal(
    "WebSocket",
    class {
      static OPEN = 1;
      readyState = 1;
      close = vi.fn();
    },
  );
  posts.length = 0;
  localStorage.clear();
  host = document.createElement("div");
  document.body.append(host);
  root = createRoot(host);
});
afterEach(async () => {
  await act(async () => root.unmount());
  host.remove();
  vi.unstubAllGlobals();
});
function find<T extends HTMLElement>(selector: string) {
  const el = host.querySelector<T>(selector);
  if (!el) throw Error(`Missing ${selector}`);
  return el;
}
const input = () => find<HTMLTextAreaElement>("[data-chat-composer] textarea");
const send = () => find<HTMLButtonElement>('[aria-label="发送消息"]');
const fill = (value: string) =>
  act(async () => {
    Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, "value")?.set?.call(
      input(),
      value,
    );
    input().dispatchEvent(new Event("input", { bubbles: true }));
  });
const key = (key: string, target: EventTarget = window) =>
  act(async () => {
    target.dispatchEvent(
      new KeyboardEvent("keydown", { key, altKey: key === "1", bubbles: true, cancelable: true }),
    );
  });
async function switchTo(id: string) {
  await act(async () => find('[data-workbench-surface] [data-route="settings"]').click());
  await act(async () => {
    find<HTMLButtonElement>('[aria-label="切换当前工作区"]').click();
  });
  await act(async () => {
    const opt = document.body.querySelector<HTMLButtonElement>(
      `[role="listbox"][aria-label="切换当前工作区"] [role="option"][data-option-value="${id}"]`,
    );
    if (!opt) throw new Error(`Missing workspace option ${id}`);
    opt.click();
  });
  await key("Escape");
}
const settle = (index: number, response: Response) =>
  act(async () => posts[index]?.finish(response));

it.each(["create", "message", "failure"])(
  "R2 %s: guards A across settings while B submits independently",
  async (scenario) => {
    routes(scenario === "message");
    await act(async () => root.render(<App />));
    await key("1");
    await fill("unsent");
    await act(async () => send().click());
    expect(send().disabled).toBe(true);
    await switchTo("b");
    await fill("independent");
    expect(send().disabled).toBe(false);
    await act(async () => send().click());
    await switchTo("a");
    expect(input().value).toBe("unsent");
    expect(send().disabled).toBe(true);
    await act(async () => send().click());
    await key("Enter", input());
    const path =
      scenario === "message" ? "/api/workspaces/a/goals/goal-a/message" : "/api/workspaces/a/goals";
    expect(posts.map((p) => p.path)).toEqual([path, "/api/workspaces/b/goals"]);
    if (scenario === "failure") {
      await settle(0, new Response(null, { status: 500 }));
      expect(input().value).toBe("unsent");
      expect(send().disabled).toBe(false);
      await key("Enter", input());
      expect(posts[2]?.path).toBe(path);
      await settle(2, Response.json(goal));
    } else {
      await settle(0, Response.json(goal));
      expect(posts).toHaveLength(2);
    }
    expect(input().value).toBe("");
    await switchTo("b");
    expect(input().value).toBe("independent");
    expect(send().disabled).toBe(true);
    await settle(1, Response.json({ ...goal, workspace_id: "b", goal_id: "goal-b" }));
    expect(input().value).toBe("");
    await switchTo("a");
    expect(input().value).toBe("");
  },
);

let session: ReturnType<typeof useGoalSession>;
function Harness() {
  session = useGoalSession({ workspaceId: "a" });
  return null;
}

it("R2 rejects same-tick reentry and isolates two existing Goals", async () => {
  routes(true);
  await act(async () => root.render(<Harness />));
  await act(async () => {
    void session.sendGoalMessage("first");
    void session.sendGoalMessage("duplicate");
  });
  expect(posts).toHaveLength(1);
  await act(async () => session.selectGoal("other"));
  await act(async () => {
    void session.sendGoalMessage("second");
  });
  expect(posts[1]?.path).toBe("/api/workspaces/a/goals/other/message");
  await settle(0, Response.json(goal));
  await act(async () => {
    void session.sendGoalMessage("duplicate");
  });
  expect(posts).toHaveLength(2);
  await settle(1, Response.json({ ...goal, goal_id: "other" }));
});
