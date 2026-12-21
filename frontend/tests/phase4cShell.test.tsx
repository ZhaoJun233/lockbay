// @vitest-environment happy-dom

import type { Terminal } from "@xterm/xterm";
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { App } from "../src/App";
import { LAYOUT_PREFS_V2_KEY } from "../src/hooks/layoutPrefsSchema";
import { attachSmartKeyHandler } from "../src/hooks/terminalFit";

const tracker = vi.hoisted(() => ({
  terminal: vi.fn(),
  dispose: vi.fn(),
  close: vi.fn(),
  tickets: vi.fn(),
  socket: vi.fn(),
}));
vi.mock("@xterm/xterm", () => ({
  Terminal: class {
    options = {};
    open = tracker.terminal;
    loadAddon = vi.fn();
    dispose = tracker.dispose;
    attachCustomKeyEventHandler = vi.fn();
    onData = () => ({ dispose: vi.fn() });
  },
}));
vi.mock("@xterm/addon-fit", () => ({
  FitAddon: class {
    fit = vi.fn();
  },
}));

const ws = {
  workspace_id: "ws-A",
  repo_root: "/repo/A",
  branch: "main",
  head_commit: null,
  is_git_repo: true,
};
const goal = {
  goal_id: "goal-A",
  workspace_id: "ws-A",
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
const approval = {
  request_id: "apr-1",
  agent_id: "agent-1",
  task_id: null,
  action_type: "shell_exec",
  command: "git status",
  cwd: "/repo/A",
  reason: "check",
  approved: null,
  allow_task_similar: false,
  created_at: "now",
};
const preset = {
  preset_id: "codex",
  label: "OpenAI Codex",
  executable: "codex",
  available: true,
  resolved_path: null,
  model_name: "GPT-5.3-Codex",
  reasoning_effort: "xhigh",
  default_cli_model: null,
  supported_reasoning_efforts: ["low", "medium", "high", "xhigh"],
};
const defaults = {
  schema_version: 1,
  version: 0,
  selected_preset_id: "codex",
  preset_defaults: { codex: { model_name: null, reasoning_effort: "low" } },
  default_permission_mode: "ask",
  workspace_reference_dirs: { "ws-A": ["/docs"] },
};
const patch = vi.fn();
function stubRoutes(active: boolean, pending = active) {
  const routes: Record<string, unknown> = {
    "/api/health": {
      app: "lockbay",
      status: "ok",
      active_workspace_id: "ws-A",
      active_workspace: { ...ws, recent_workspaces: [] },
      parent_pid: null,
      workspaces_count: 1,
      total_active_agents: 0,
    },
    "/api/workspaces": {
      revision: 1,
      active_workspace_id: "ws-A",
      workspaces: [
        {
          ...ws,
          active_agents: 0,
          orchestrator_running: false,
          pending_approvals: pending ? 1 : 0,
        },
      ],
      recent_workspaces: [],
    },
    "/api/agent-os/presets": [preset],
    "/api/workspaces/ws-A/agents": {
      orchestrator_running: false,
      auto_fix_enabled: false,
      agents: [],
    },
    "/api/workspaces/ws-A/approvals": pending ? [approval] : [],
    "/api/workspaces/ws-A/skills": { version: 1, skills: [] },
    "/api/workspaces/ws-A/goals": active ? [goal] : [],
    "/api/settings/defaults": defaults,
  };
  vi.stubGlobal("fetch", async (url: string, init: RequestInit) => {
    const path = new URL(url).pathname;
    if (path === "/api/auth/ws-ticket") {
      tracker.tickets();
      return Response.json({ ticket: "test", expires_in_secs: 30 });
    }
    if (path === "/api/settings/defaults" && init.method === "PATCH") {
      patch(JSON.parse(String(init.body)));
      return Response.json({
        ...defaults,
        version: 1,
        preset_defaults: {
          codex: { model_name: "server/group/gpt-6.3-astra", reasoning_effort: "low" },
        },
      });
    }
    return Response.json(routes[path] ?? []);
  });
}

let root: Root;
let host: HTMLDivElement;
function find<T extends HTMLElement = HTMLButtonElement>(selector: string) {
  const el = host.querySelector<T>(selector);
  if (!el) throw new Error(`missing ${selector}`);
  return el;
}
const settings = "[data-secondary-page=settings]";
const key = async (name: string, init: KeyboardEventInit = {}, target: EventTarget = window) => {
  await act(async () => {
    target.dispatchEvent(
      new KeyboardEvent("keydown", { key: name, bubbles: true, cancelable: true, ...init }),
    );
  });
};
const click = async (selector: string) => act(async () => find(selector).click());
const type = async (selector: string, value: string) =>
  act(async () => {
    const input = find<HTMLInputElement>(selector);
    Object.getOwnPropertyDescriptor(Object.getPrototypeOf(input), "value")?.set?.call(input, value);
    input.dispatchEvent(new Event("input", { bubbles: true }));
  });
const mod = { ctrlKey: true };

beforeEach(() => {
  vi.clearAllMocks();
  vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true);
  vi.stubGlobal(
    "WebSocket",
    class {
      static OPEN = 1;
      readyState = 1;
      close = tracker.close;
      constructor(url: string) {
        tracker.socket(new URL(url).pathname);
      }
    },
  );
  window.localStorage.clear();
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

it("keeps the actual terminal hook and all authenticated WS subscriptions alive in every stage", async () => {
  stubRoutes(true, false);
  await act(async () => root.render(<App />));
  const surface = find("[data-workbench-surface]");
  const terminal = find("[data-terminal-region]");
  expect(tracker.terminal).toHaveBeenCalled();
  expect(tracker.socket).toHaveBeenCalledWith("/ws/events");
  expect(tracker.socket).toHaveBeenCalledWith("/ws/transcript/ws-A/goal-A");
  expect(tracker.socket).toHaveBeenCalledWith(expect.stringContaining("/ws/terminal/ws-A/"));
  const count = tracker.tickets.mock.calls.length;
  const mounts = tracker.terminal.mock.calls.length;
  for (const mode of ["1", "2", "3"]) {
    await key(mode, { altKey: true });
    const gear = find('[aria-label="设置"]');
    gear.focus();
    await key(",", mod);
    expect(surface.hidden).toBe(true);
    expect(surface.hasAttribute("inert")).toBe(true);
    expect(surface.nextElementSibling).toBe(find(settings));
    expect(document.activeElement).toBe(find(`${settings} h1`));
    await key("Escape");
    expect(document.activeElement).toBe(gear);
    expect(surface.hidden).toBe(false);
    expect(surface.hasAttribute("inert")).toBe(false);
    expect(find("[data-terminal-region]")).toBe(terminal);
  }
  expect(tracker.terminal).toHaveBeenCalledTimes(mounts);
  expect(tracker.dispose).not.toHaveBeenCalled();
  expect(tracker.tickets).toHaveBeenCalledTimes(count);
  expect(tracker.socket).toHaveBeenCalledTimes(count);
  expect(tracker.close).not.toHaveBeenCalled();
  await act(async () => root.render(null));
  expect(tracker.dispose).toHaveBeenCalledTimes(mounts);
  expect(tracker.close).toHaveBeenCalledTimes(count);
});

it("orders popovers, palette, inputs, and settings, ignores hidden menus and restores approval focus", async () => {
  stubRoutes(true);
  await act(async () => root.render(<App />));
  await click("[data-composer-plus]");
  await key("x", { code: "Comma", metaKey: true });
  const layout = localStorage.getItem(LAYOUT_PREFS_V2_KEY);
  for (const k of ["b", "]", "j", "`"]) await key(k, mod);
  expect(localStorage.getItem(LAYOUT_PREFS_V2_KEY)).toBe(layout);
  await click(`${settings} [aria-label="外观与布局"]`);
  await key("k", mod);
  expect(find('[data-command-item="settings:open"]')).toBeTruthy();
  await key("Escape");
  expect(host.querySelector("[data-command-palette]")).toBeNull();
  expect(find(`${settings} [data-appearance-menu]`)).toBeTruthy();
  await key("Escape");
  expect(host.querySelector(`${settings} [data-appearance-menu]`)).toBeNull();
  const input = find(`${settings} input`);
  input.focus();
  await key("Escape", {}, input);
  expect(document.activeElement).not.toBe(input);
  expect(find(settings)).toBeTruthy();
  await key("Escape");
  expect(host.querySelector(settings)).toBeNull();
  await key("k", mod);
  await click('[data-command-item="settings:open"]');
  await key("a", { altKey: true });
  expect(host.querySelector(settings)).toBeNull();
  expect(document.activeElement).toBe(find("[data-approval-dock-primary]"));
  await key("2", { altKey: true });
  await key(",", mod);
  expect(find("[data-security-modal]")).toBeTruthy();
  expect(host.querySelector(settings)).toBeNull();
});

it("routes bare Mod+Comma from xterm, guards composition and shows committed defaults only in pristine drafts", async () => {
  stubRoutes(false);
  await act(async () => root.render(<App />));
  let handle = (_event: KeyboardEvent) => true;
  attachSmartKeyHandler(
    {
      attachCustomKeyEventHandler: (fn: typeof handle) => {
        handle = fn;
      },
    } as unknown as Terminal,
    () => true,
  );
  expect(handle(new KeyboardEvent("keydown", { key: ",", ctrlKey: true }))).toBe(false);
  for (const init of [
    { shiftKey: true },
    { altKey: true },
    { isComposing: true },
    { keyCode: 229 },
  ])
    await key(",", { ...mod, ...init });
  expect(host.querySelector(settings)).toBeNull();
  await key("2", { altKey: true });
  const count = tracker.tickets.mock.calls.length;
  await key(",", mod);
  expect(find(settings)).toBeTruthy();
  await key(",", { metaKey: true });
  expect(host.querySelector(settings)).toBeNull();
  expect(tracker.tickets).toHaveBeenCalledTimes(count);
  await key("1", { altKey: true });
  const select = find<HTMLButtonElement>('[aria-label="选择模型预设"]');
  await click('[aria-label="设置"]');
  await type(`${settings} input`, "server/group/gpt-6.3-astra");
  expect(select.textContent).toBe("GPT-5.3-Codex");
  await click(`${settings} .primary`);
  expect(patch).toHaveBeenCalledWith({
    version: 0,
    preset_defaults: { codex: { model_name: "server/group/gpt-6.3-astra" } },
  });
  await key(",", mod);
  expect(select.textContent).toBe("server/group/gpt-6.3-astra");
  expect(find<HTMLButtonElement>('[aria-label="推理强度"]').dataset.value).toBe("low");
  expect(find('[data-chat-composer] [data-agent-brand="codex"]')).toBeTruthy();
});
