// @vitest-environment happy-dom
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { App } from "../src/App";
import { idleDiagnostics } from "./diagnosticsFixture";
import { audit, diff, doc, hub, skill, summary, trees, uncached } from "./phase4dFixtures";

const counters = vi.hoisted(() => ({
  construct: vi.fn(),
  dispose: vi.fn(),
  opened: vi.fn(),
  closed: vi.fn(),
  ticket: vi.fn(),
}));
vi.mock("@xterm/xterm", () => ({
  Terminal: class {
    constructor() {
      counters.construct();
    }
    options = {};
    open = vi.fn();
    loadAddon = vi.fn();
    dispose = counters.dispose;
    attachCustomKeyEventHandler = vi.fn();
    onData = () => ({ dispose: vi.fn() });
  },
}));
vi.mock("@xterm/addon-fit", () => ({
  FitAddon: class {
    fit = vi.fn();
  },
}));
const pages = ["settings", "skills-mcp", "usage-budgets", "worktrees-audit"];
const ws = (id: string) => ({
  workspace_id: id,
  repo_root: `/repo/${id}`,
  branch: "main",
  head_commit: null,
  is_git_repo: true,
});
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
const approval = {
  request_id: "apr-1",
  agent_id: "agent-1",
  task_id: null,
  action_type: "shell_exec",
  command: "git status",
  cwd: "/repo/a",
  reason: "check",
  approved: null,
  allow_task_similar: false,
  created_at: "now",
};
function routes(pending: boolean, active: boolean) {
  let revision = 1;
  let focused = "a";
  const workspaces = ["a", "b"].map((id) => ({
    ...ws(id),
    active_agents: 0,
    orchestrator_running: false,
    pending_approvals: pending ? 1 : 0,
  }));
  const snapshot = (id: string) => ({
    workspaces,
    revision: revision++,
    active_workspace_id: id,
    recent_workspaces: [],
  });
  const responses: Record<string, unknown> = {
    "/api/agent-os/presets": ["claude", "codex"].map((preset_id) => ({
      preset_id,
      label: preset_id,
      executable: preset_id,
      available: true,
      resolved_path: null,
      model_name: `${preset_id}-model`,
      reasoning_effort: "high",
      default_cli_model: null,
      supported_reasoning_efforts: ["low", "high"],
    })),
    "/api/settings/defaults": {
      schema_version: 1,
      version: 0,
      selected_preset_id: null,
      default_permission_mode: "auto",
      preset_defaults: {},
      workspace_reference_dirs: {},
    },
    "/api/diagnostics": idleDiagnostics,
    "/api/mcp/hub/servers": hub,
    "/api/mcp/hub/servers/demo/tools": uncached,
    "/api/audit/events": audit,
    "/agents": { orchestrator_running: false, auto_fix_enabled: false, agents: [] },
    "/approvals": pending ? [approval] : [],
    "/skills": { version: 1, skills: [skill] },
    "/skills/lockbay.verify": doc,
    "/goals": active
      ? [goal, { ...goal, goal_id: "goal-older", title: "Older", updated_at: "0001" }]
      : [],
    "/worktrees": trees,
    "/worktrees/proc-a/diff": diff,
    "/usage/summary": summary,
  };
  vi.stubGlobal("fetch", async (url: string) => {
    const path = new URL(url).pathname;
    if (path === "/api/auth/ws-ticket") {
      counters.ticket();
      return Response.json({ ticket: "once", expires_in_secs: 30 });
    }
    if (path === "/api/workspaces") return Response.json(snapshot("a"));
    if (path.endsWith("/focus")) {
      focused = path.split("/")[3] ?? "";
      return Response.json(snapshot(focused));
    }
    if (path === "/api/health")
      return Response.json({
        app: "lockbay",
        status: "ok",
        workspaces_count: 2,
        total_active_agents: 0,
        parent_pid: null,
        active_workspace_id: focused,
        active_workspace: { ...ws(focused), recent_workspaces: [] },
      });
    if (path === "/api/workspaces/b/goals") return Response.json([]);
    return Response.json(responses[path.replace(/^\/api\/workspaces\/[ab]/, "")] ?? []);
  });
}
let root: Root;
let host: HTMLDivElement;
const overlay = "[data-secondary-page]";
function find<T extends HTMLElement = HTMLElement>(selector: string) {
  const el = host.querySelector<T>(selector);
  if (!el) throw Error(`Missing ${selector}`);
  return el;
}
const key = async (name: string, init: KeyboardEventInit = {}) =>
  act(async () => {
    window.dispatchEvent(
      new KeyboardEvent("keydown", { key: name, cancelable: true, bubbles: true, ...init }),
    );
  });
const click = (selector: string) =>
  act(async () => {
    const el = find(selector);
    el.focus();
    el.click();
  });
const open = async (page: string) => {
  await click(`[data-workbench-surface] [data-route="${page}"]`);
  expect(find(overlay).dataset.secondaryPage).toBe(page);
  expect(document.activeElement).toBe(find(`${overlay} h1`));
};
const switchWorkspace = async (id: string) => {
  const selector = `${overlay} [aria-label="切换当前工作区"]`;
  await act(async () => {
    find<HTMLButtonElement>(selector).click();
  });
  await act(async () => {
    const opt = document.body.querySelector<HTMLButtonElement>(
      `[role="listbox"][aria-label="切换当前工作区"] [role="option"][data-option-value="${id}"]`,
    );
    if (!opt) throw new Error(`Missing workspace option ${id}`);
    opt.click();
  });
  expect(find<HTMLButtonElement>(selector).dataset.value).toBe(id);
};
function baseline() {
  const workbench = find("[data-workbench-surface]");
  const grid = find("[data-terminal-split-grid]");
  const slots = Array.from(grid.querySelectorAll("[data-slot-id]"));
  const count = counters.opened.mock.calls.length;
  const terminals = counters.construct.mock.calls.length;
  expect(terminals).toBeGreaterThan(0);
  expect(counters.opened).toHaveBeenCalledWith("/ws/events");
  return () => {
    expect(find("[data-workbench-surface]")).toBe(workbench);
    expect(find("[data-terminal-split-grid]")).toBe(grid);
    for (const slot of slots) expect(grid.contains(slot)).toBe(true);
    expect(counters.construct).toHaveBeenCalledTimes(terminals);
    expect(counters.dispose).not.toHaveBeenCalled();
    expect(counters.opened).toHaveBeenCalledTimes(count);
    expect(counters.ticket).toHaveBeenCalledTimes(count);
    expect(counters.closed).not.toHaveBeenCalled();
  };
}
function setup() {
  vi.clearAllMocks();
  vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true);
  vi.stubGlobal(
    "WebSocket",
    class {
      static OPEN = 1;
      readyState = 1;
      close = counters.closed;
      constructor(url: string) {
        counters.opened(new URL(url).pathname);
      }
    },
  );
  localStorage.clear();
  host = document.createElement("div");
  document.body.append(host);
  root = createRoot(host);
}
async function teardown() {
  await act(async () => root.unmount());
  host.remove();
  vi.unstubAllGlobals();
}

// Preserve the shared baseline on success; a failed case may leave an overlay open.
function shareApp(mount: () => Promise<void>) {
  let dirty = false;
  beforeAll(mount);
  beforeEach(async ({ onTestFailed }) => {
    onTestFailed(() => {
      dirty = true;
    });
    if (!dirty) return;
    await teardown();
    await mount();
    dirty = false;
  });
  afterAll(teardown);
}

describe.each(["1", "2", "3"])("Alt+%s: both resident workspaces", (mode) => {
  let unchanged: ReturnType<typeof baseline>;
  shareApp(async () => {
    setup();
    routes(false, false);
    await act(async () => root.render(<App />));
    await key(mode, { altKey: true });
    await open("settings");
    await switchWorkspace("b");
    await switchWorkspace("a");
    await key("Escape");
    for (const id of ["a", "b"])
      expect(counters.opened).toHaveBeenCalledWith(`/ws/terminal/${id}/agent-1`);
    unchanged = baseline();
  });
  it.each(pages)("retains both through %s and real focus responses", async (page) => {
    await open(page);
    expect(find("[data-workbench-surface]").hidden).toBe(true);
    expect(find("[data-workbench-surface]").hasAttribute("inert")).toBe(true);
    await switchWorkspace("b");
    unchanged();
    await switchWorkspace("a");
    unchanged();
    await key("Escape");
    expect(host.querySelector(overlay)).toBeNull();
    expect(document.activeElement).toBe(find(`[data-workbench-surface] [data-route="${page}"]`));
    unchanged();
  });
});

describe("active Goal transcript across all 12 page/stage pairs", () => {
  let unchanged: ReturnType<typeof baseline>;
  shareApp(async () => {
    setup();
    routes(false, true);
    await act(async () => root.render(<App />));
    expect(counters.opened).toHaveBeenCalledWith("/ws/transcript/a/goal-a");
    unchanged = baseline();
  });

  it.each(["1", "2", "3"])(
    "Alt+%s: Ctrl+, moves to settings and preserves the transcript",
    async (mode) => {
      await key(mode, { altKey: true });
      for (const page of pages) {
        await open(page);
        if (page !== "settings") await key(",", { ctrlKey: true });
        expect(find(overlay).dataset.secondaryPage).toBe("settings");
        await key(",", { metaKey: true });
        expect(host.querySelector(overlay)).toBeNull();
        unchanged();
      }
    },
  );
});

const composer = () => find<HTMLTextAreaElement>("[data-chat-composer] textarea");
const fill = (element: HTMLInputElement | HTMLTextAreaElement, value: string) =>
  act(async () => {
    Object.getOwnPropertyDescriptor(Object.getPrototypeOf(element), "value")?.set?.call(
      element,
      value,
    );
    element.dispatchEvent(new Event("input", { bubbles: true }));
  });
const select = (label: string) => find<HTMLButtonElement>(`[aria-label="${label}"]`);
const choose = async (label: string, value: string) => {
  await act(async () => {
    select(label).click();
  });
  await act(async () => {
    const opt = document.body.querySelector<HTMLButtonElement>(
      `[role="listbox"][aria-label="${label}"] [role="option"][data-option-value="${value}"]`,
    );
    if (!opt) throw new Error(`Missing option ${label}=${value}`);
    opt.click();
  });
};

async function mountGoalState(active: boolean) {
  setup();
  routes(false, active);
  await act(async () => root.render(<App />));
}

describe("selected Goal", () => {
  beforeEach(() => mountGoalState(true));
  afterEach(teardown);

  it.each(["A1", "A11"])(
    "%s keeps the selected Goal, unsent reply and one resident subscription through B without Goals",
    async (scenario) => {
      await key("1", { altKey: true });
      if (scenario === "A11") {
        await key("k", { ctrlKey: true });
        const item = Array.from(
          host.querySelectorAll<HTMLButtonElement>("[data-command-item]"),
        ).find((b) => b.textContent?.includes("Older"));
        await act(async () => item?.click());
      }
      const goalId = scenario === "A11" ? "goal-older" : "goal-a";
      expect(counters.opened).toHaveBeenCalledWith(`/ws/transcript/a/${goalId}`);
      const count = counters.closed.mock.calls.length;
      await fill(composer(), "unsent reply");
      expect(host.querySelector('[aria-label="新建 Goal 硬限额"]')).toBeNull();
      await open("usage-budgets");
      await switchWorkspace("b");
      expect(composer().value).toBe("");
      await switchWorkspace("a");
      await key("Escape");
      expect(counters.closed).toHaveBeenCalledTimes(count);
      expect(
        counters.opened.mock.calls.filter(([path]) => path === `/ws/transcript/a/${goalId}`),
      ).toHaveLength(1);
      expect(composer().value).toBe("unsent reply");
    },
  );
});

describe("new Goal and settings state", () => {
  beforeEach(() => mountGoalState(false));
  afterEach(teardown);

  it.each(["A2", "A10"])(
    "%s restores new Goal text, preset, effort, permission and limits after settings and workspace or CLI navigation",
    async (scenario) => {
      await key("1", { altKey: true });
      await fill(composer(), "unsent");
      await choose("选择模型预设", "codex");
      await choose("推理强度", "low");
      await click("[data-permission-shield]");
      await click('[data-permission-option="ask"]');
      await click('[aria-label="新建 Goal 硬限额"]');
      await fill(find('[aria-label="Token 上限"]'), "125");
      await open("settings");
      if (scenario === "A2") {
        await switchWorkspace("b");
        expect(composer().value).toBe("");
        await fill(composer(), "B");
        await switchWorkspace("a");
        await key("Escape");
      } else {
        await key("2", { altKey: true });
        await key("1", { altKey: true });
      }
      expect(composer().value).toBe("unsent");
      expect(select("选择模型预设").dataset.value).toBe("codex");
      expect(select("选择模型预设").textContent?.trim()).toBe("codex-model");
      expect(select("推理强度").dataset.value).toBe("low");
      expect(find("[data-permission-shield]").getAttribute("aria-label")).toContain("每次询问");
      await click('[aria-label="新建 Goal 硬限额"]');
      expect(find<HTMLInputElement>('[aria-label="Token 上限"]').value).toBe("125");
    },
  );

  it("A4 keeps unsaved global settings visible across A → B → A", async () => {
    await open("settings");
    const preset = `${overlay} .segments button:nth-child(3)`;
    await click(preset);
    for (const id of ["b", "a"]) {
      await switchWorkspace(id);
      expect(find(overlay).textContent).toContain("有未保存的更改");
      expect(find(preset).getAttribute("aria-pressed")).toBe("true");
    }
  });

  it("A5 refreshes diagnostic health on focus change", async () => {
    await open("settings");
    await click(`${overlay} [aria-label="守护进程与诊断"]`);
    const current = () =>
      Array.from(host.querySelectorAll(`${overlay} .setting-row`))
        .find((el) => el.textContent?.includes("当前工作区 ID"))
        ?.querySelector("code")?.textContent;
    expect(current()).toBe("a");
    await switchWorkspace("b");
    expect(current()).toBe("b");
  });
});

describe("drawers and pending approval", () => {
  shareApp(async () => {
    setup();
    routes(true, true);
    await act(async () => root.render(<App />));
  });

  it("closes only the visible drawer and drops hidden layers on navigation", async () => {
    await open("skills-mcp");
    await click(`${overlay} tbody button`);
    expect(find(`${overlay} aside pre`)).toBeTruthy();
    await key("Escape");
    expect(host.querySelector(`${overlay} aside`)).toBeNull();
    await click(`${overlay} .segments button:nth-child(2)`);
    await click(`${overlay} tbody button`);
    expect(find(`${overlay} aside`).textContent).toContain("Probe");
    await click(`${overlay} [data-route="worktrees-audit"]`);
    await click(`${overlay} tbody button`);
    expect(find(`${overlay} aside pre`).textContent).toBe(diff.diff);
    await key(",", { ctrlKey: true });
    expect(find(overlay).dataset.secondaryPage).toBe("settings");
    await key("Escape");
    expect(host.querySelector(overlay)).toBeNull();
  });

  it.each(pages)("reaches pending approval from %s", async (page) => {
    await key("k", { ctrlKey: true });
    await click(`[data-command-item="${page}:open"]`);
    expect(find(overlay).dataset.secondaryPage).toBe(page);
    await key("a", { altKey: true });
    expect(document.activeElement).toBe(find("[data-approval-dock-primary]"));
  });
});
