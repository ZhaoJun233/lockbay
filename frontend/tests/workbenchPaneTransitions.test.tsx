// @vitest-environment happy-dom
import { act, useRef } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { App } from "../src/App";
import type { EventsSocketOptions } from "../src/services/wsClient";
import type { WsEvent } from "../src/types/protocol";

const socket = vi.hoisted(() => ({ deliver: (_: WsEvent) => {}, reconnect: () => {} }));
vi.mock("../src/services/wsClient", async (original) => ({
  ...(await original<typeof import("../src/services/wsClient")>()),
  createEventsSocket: (options: EventsSocketOptions) => {
    socket.deliver = options.onEvent;
    socket.reconnect = () => options.onReconnect?.();
    return { dispose() {} };
  },
  createWorkspaceControlSocket: () => ({ dispose() {}, getCursor: () => null }),
}));
vi.mock("../src/hooks/useAgentTerminal", () => ({
  useAgentTerminal: () => ({
    containerRef: useRef(null),
    wsStatus: "open",
    hasOutput: false,
    clearTerminal() {},
  }),
}));

let host: HTMLDivElement;
let root: Root;
beforeEach(() => {
  vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true);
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

const workspace = (id: string) => ({
  workspace_id: id,
  repo_root: `/repo/${id}`,
  branch: "main",
  head_commit: null,
  is_git_repo: true,
});
const summary = (id: string, n: number) => ({
  ...workspace(id),
  active_agents: n,
  pending_approvals: n,
  orchestrator_running: false,
});
const approval = {
  request_id: "request",
  agent_id: "agent-3",
  task_id: null,
  action_type: "review",
  command: "review fixture",
  cwd: "/repo/B",
  reason: "review",
  approved: null,
  allow_task_similar: false,
  created_at: "2026-01-01T00:00:00Z",
};
const health = {
  app: "lockbay",
  status: "ok",
  active_workspace_id: "A",
  active_workspace: { ...workspace("A"), recent_workspaces: [] },
  parent_pid: null,
  workspaces_count: 2,
  total_active_agents: 1,
};
const snapshot = (active: string, revision: number) => ({
  active_workspace_id: active,
  revision,
  workspaces: [summary("A", 0), summary("B", 1)],
  recent_workspaces: [],
});
const agentSnapshot = (pending: boolean) => ({
  orchestrator_running: false,
  auto_fix_enabled: true,
  agents: pending
    ? [
        {
          agent_id: "agent-3",
          status: "WAITING_APPROVAL",
          pid: null,
          current_task_id: null,
          preset_id: "shell",
          worktree_id: null,
          worktree_path: null,
          last_error: null,
        },
      ]
    : [],
});
function serveWorkspaces(
  details: Promise<void>,
  agents: unknown = agentSnapshot(true),
  intercept?: (path: string, init: RequestInit) => Promise<Response> | undefined,
) {
  const responses: Record<string, unknown> = {
    "/api/health": health,
    "/api/workspaces": snapshot("A", 1),
    "/api/workspaces/B/focus": snapshot("B", 2),
    "/api/presets": [],
    "/api/workspaces/A/tasks": [],
    "/api/workspaces/B/tasks": [],
    "/api/workspaces/A/agents": agentSnapshot(false),
    "/api/workspaces/B/agents": agents,
    "/api/workspaces/A/approvals": [],
    "/api/workspaces/B/approvals": details.then(() => [approval]),
  };
  vi.stubGlobal("fetch", async (raw: string, init: RequestInit) => {
    const path = new URL(raw).pathname;
    const response = intercept?.(path, init);
    if (response) return response;
    if (!Object.hasOwn(responses, path)) throw new Error(`Unexpected request: ${path}`);
    return Response.json(await responses[path]);
  });
}

function visible() {
  return Array.from(host.querySelectorAll<HTMLElement>("[data-slot-id]"))
    .filter((el) => !el.inert && !el.classList.contains("hidden"))
    .map((el) => el.dataset.slotId);
}
const click = (button: HTMLButtonElement) => act(async () => button.click());
function findButton(text: string, parent: ParentNode = host) {
  const el = Array.from(parent.querySelectorAll("button")).find(
    (b) => b.textContent.trim() === text || b.getAttribute("aria-label") === text,
  );
  if (!el) throw new Error(`Missing button: ${text}`);
  return el;
}
async function selectPaneCount(count: number) {
  const trigger = host.querySelector<HTMLButtonElement>(
    '[data-borderless-select="true"][aria-label="并发槽位数"]',
  );
  if (!trigger) throw new Error("Missing pane-count select");
  await act(async () => {
    trigger.click();
  });
  const option = document.body.querySelector<HTMLButtonElement>(
    `[role="listbox"][aria-label="并发槽位数"] [role="option"][data-option-value="${count}"]`,
  );
  if (!option) throw new Error(`Missing pane-count option ${count}`);
  await act(async () => {
    option.click();
  });
}

it("shrinks an expanded idle pane without losing the selected terminal", async () => {
  serveWorkspaces(Promise.resolve());
  vi.spyOn(window, "innerWidth", "get").mockReturnValue(1440);
  await act(async () => root.render(<App />));
  await selectPaneCount(4);
  const fourth = host.querySelector('[data-slot-id="agent-4"]');
  if (!fourth) throw new Error("Missing fourth terminal");
  await click(findButton("展开单终端", fourth));
  expect(visible()).toEqual(["agent-4"]);
  await selectPaneCount(2);
  expect(visible()).toEqual(["agent-1", "agent-2"]);
  expect(host.querySelectorAll('[role="tab"][aria-selected="true"]')).toHaveLength(1);
});

function deferred<T>() {
  let resolve!: (value: T) => void;
  let reject!: (error: Error) => void;
  const promise = new Promise<T>((done, fail) => {
    resolve = done;
    reject = fail;
  });
  return { promise, resolve, reject };
}

const idleSlots = {
  ...agentSnapshot(false),
  agents: [1, 2, 3, 4].map((n) => ({
    ...agentSnapshot(true).agents[0],
    agent_id: `agent-${n}`,
    status: "IDLE",
  })),
};

async function expandLegacySlots() {
  const legacyToggle = host.querySelector<HTMLButtonElement>(
    '[data-legacy-slots-toggle="true"][aria-expanded="false"]',
  );
  if (legacyToggle) await click(legacyToggle);
}

async function chooseBackgroundSlot(n: number) {
  await expandLegacySlots();
  const tree = host.querySelector('[data-workspace-node="B"]');
  if (!tree) throw new Error("Missing workspace B");
  const expand = tree.querySelector<HTMLButtonElement>('button[aria-expanded="false"]');
  if (expand) await click(expand);
  const row = Array.from(tree.querySelectorAll<HTMLElement>('[role="treeitem"]')).find((el) =>
    el.textContent.includes(`agent-${n}`),
  );
  if (!row) throw new Error(`Missing B/agent-${n}`);
  await act(async () => row.click());
}

it.each(["http", "broadcast"])(
  "keeps the scoped HEAD between two deliveries of one focus snapshot, %s first",
  async (first) => {
    const focus = deferred<Response>();
    serveWorkspaces(Promise.resolve(), idleSlots, (path) =>
      path.endsWith("/B/focus") ? focus.promise : undefined,
    );
    vi.spyOn(window, "innerWidth", "get").mockReturnValue(1024);
    await act(async () => root.render(<App />));
    await chooseBackgroundSlot(4);
    const withHead = (revision: number, head: string) => ({
      ...snapshot("B", revision),
      workspaces: [summary("A", 0), { ...summary("B", 1), head_commit: head }],
    });
    const original = withHead(17, "1".repeat(40));
    const broadcast = (payload: typeof original) =>
      act(async () => socket.deliver({ type: "workspaces_changed", payload }));
    const reply = () => act(async () => focus.resolve(Response.json(original)));
    const header = () => host.querySelector("header button[title='/repo/B']");
    await (first === "http" ? reply() : broadcast(original));
    expect(header()?.textContent).toContain("main · 1111111");
    await act(async () =>
      socket.deliver({
        type: "workspace_changed",
        workspace_id: "B",
        payload: { ...workspace("B"), head_commit: "2".repeat(40), recent_workspaces: [] },
      }),
    );
    expect(header()?.textContent).toContain("main · 2222222");
    await (first === "http" ? broadcast(original) : reply());
    expect(header()?.textContent).toContain("main · 2222222");
    expect(visible()).toEqual(["agent-4"]);
    await broadcast(withHead(18, "3".repeat(40)));
    expect(header()?.textContent).toContain("main · 3333333");
  },
);

it("accepts a first revision of zero and refreshed data at the same revision", async () => {
  const list = deferred<Response>();
  serveWorkspaces(Promise.resolve(), idleSlots, (path) =>
    path === "/api/workspaces" ? list.promise : undefined,
  );
  await act(async () => root.render(<App />));
  const initial = snapshot("B", 0);
  await act(async () => socket.deliver({ type: "workspaces_changed", payload: initial }));
  const header = () => host.querySelector("header button[title='/repo/B']");
  expect(header()?.textContent).toContain("main · init");
  await act(async () =>
    list.resolve(
      Response.json({
        ...initial,
        workspaces: [summary("A", 0), { ...summary("B", 1), head_commit: "4".repeat(40) }],
      }),
    ),
  );
  expect(header()?.textContent).toContain("main · 4444444");
});

it.each(["http", "broadcast"])(
  "applies the first open snapshot after an independent list read, %s first",
  async (first) => {
    const list = deferred<Response>();
    const open = deferred<Response>();
    const lists = vi.fn(() => list.promise);
    const opens = vi.fn(() => open.promise);
    let reconnecting = false;
    serveWorkspaces(Promise.resolve(), idleSlots, (path, init) => {
      if (path === "/api/workspace/browse")
        return Promise.resolve(
          Response.json({ current_path: "/repo/B", parent_path: "/repo", drives: [], entries: [] }),
        );
      if (path !== "/api/workspaces") return;
      if (init.method === "POST") return opens();
      if (reconnecting) return lists();
    });
    vi.spyOn(window, "innerWidth", "get").mockReturnValue(1024);
    await act(async () => root.render(<App />));
    await click(findButton("+ 打开仓库"));
    await click(findButton("选择当前目录"));
    reconnecting = true;
    await act(async () => socket.reconnect());
    const withHead = (head: string) => ({
      ...snapshot("B", 2),
      workspaces: [summary("A", 0), { ...summary("B", 1), head_commit: head }],
    });
    const scoped = (head: string) =>
      act(async () =>
        socket.deliver({
          type: "workspace_changed",
          workspace_id: "B",
          payload: { ...workspace("B"), head_commit: head, recent_workspaces: [] },
        }),
      );
    const published = withHead("2".repeat(40));
    await scoped("2".repeat(40));
    await act(async () => list.resolve(Response.json(withHead("1".repeat(40)))));
    const reply = () => act(async () => open.resolve(Response.json(published)));
    const broadcast = () =>
      act(async () => socket.deliver({ type: "workspaces_changed", payload: published }));
    const header = () => host.querySelector("header button[title='/repo/B']")?.textContent;
    await (first === "http" ? reply() : broadcast());
    expect(header()).toContain("2222222");
    await scoped("3".repeat(40));
    await (first === "http" ? broadcast() : reply());
    expect(header()).toContain("3333333");
    expect(visible()).toEqual(["agent-1"]);
    expect(lists).toHaveBeenCalledTimes(1);
    expect(opens).toHaveBeenCalledTimes(1);
  },
);

it("tracks the approval actually displayed as the ordered queue arrives", async () => {
  const details = deferred<void>();
  const later = { ...approval, request_id: "later", agent_id: "agent-2", command: "later fixture" };
  const posts: string[] = [];
  serveWorkspaces(details.promise, idleSlots, (path, init) => {
    if (init.method === "POST") posts.push(path);
    if (path.endsWith("/B/approvals")) {
      return details.promise.then(() => Response.json([approval, later]));
    }
  });
  vi.spyOn(window, "innerWidth", "get").mockReturnValue(1024);
  await act(async () => root.render(<App />));
  const banner = host.querySelector<HTMLButtonElement>("[data-background-approval-banner] button");
  if (!banner) throw new Error("Missing approval banner");
  await click(banner);
  await act(async () =>
    socket.deliver({ type: "approval_required", workspace_id: "B", payload: later }),
  );
  expect(host.querySelector("pre")?.textContent).toBe(later.command);
  expect(visible()).toEqual([later.agent_id]);
  await act(async () => details.resolve());
  expect(host.querySelector("pre")?.textContent).toBe(approval.command);
  expect(visible()).toEqual([approval.agent_id]);
  expect(posts).toEqual(["/api/workspaces/B/focus"]);
});

it.each([true, false])(
  "only applies the latest slot request, older rejected=%s",
  async (olderRejected) => {
    const requests = [deferred<Response>(), deferred<Response>()] as const;
    let count = 0;
    serveWorkspaces(Promise.resolve(), idleSlots, (path) => {
      if (path.endsWith("/focus")) return requests[count++]?.promise;
    });
    vi.spyOn(window, "innerWidth", "get").mockReturnValue(1024);
    await act(async () => root.render(<App />));
    await chooseBackgroundSlot(4);
    await chooseBackgroundSlot(3);
    expect(count).toBe(2);
    const rejected = Response.json(
      { code: "CONFLICT", message: "focus rejected" },
      { status: 409 },
    );
    const accepted = Response.json(snapshot("B", 2));
    await act(async () => requests[0].resolve(olderRejected ? rejected : accepted));
    expect(visible()).toEqual(["agent-1"]);
    await act(async () => requests[1].resolve(olderRejected ? accepted : rejected));
    expect(visible()).toEqual([olderRejected ? "agent-3" : "agent-1"]);
  },
);

it("previews B/4 without changing the two slots in a simulated launch in B or A", async () => {
  const starts: { path: string; ids: unknown }[] = [];
  serveWorkspaces(Promise.resolve(), idleSlots, (path, init) => {
    if (path === "/api/presets")
      return Promise.resolve(
        Response.json([
          {
            preset_id: "codex",
            label: "fixture",
            executable: "fixture",
            available: true,
            resolved_path: null,
          },
        ]),
      );
    if (path.endsWith("/A/focus")) return Promise.resolve(Response.json(snapshot("A", 3)));
    if (path.endsWith("/orchestrator/start")) {
      starts.push({ path, ids: JSON.parse(String(init.body)).agent_ids });
      return Promise.resolve(
        Response.json({
          orchestrator_running: false,
          auto_fix_enabled: true,
          active_agent_ids: [],
        }),
      );
    }
  });
  vi.spyOn(window, "innerWidth", "get").mockReturnValue(1024);
  await act(async () => root.render(<App />));
  await selectPaneCount(2);
  await chooseBackgroundSlot(4);
  expect(visible()).toEqual(["agent-4"]);
  await click(findButton("全部启动"));
  const header = host.querySelector<HTMLButtonElement>(
    '[data-workspace-node="A"] button[title="/repo/A"]',
  );
  if (!header) throw new Error("Missing workspace A header");
  await click(header);
  await click(findButton("全部启动"));
  expect(starts).toEqual(
    ["B", "A"].map((id) => ({
      path: `/api/workspaces/${id}/orchestrator/start`,
      ids: ["agent-1", "agent-2"],
    })),
  );
});

it.each([true, false])(
  "applies a background file source only on accepted focus=%s",
  async (accepted) => {
    const files = {
      ...idleSlots,
      agents: idleSlots.agents.map((s) => ({ ...s, worktree_id: s.agent_id })),
    };
    const focus = deferred<Response>();
    let count = 0;
    serveWorkspaces(Promise.resolve(), files, (path) => {
      if (path.endsWith("/B/focus")) {
        count++;
        if (count === 1) return focus.promise;
        if (count === 2 && !accepted)
          return Promise.resolve(
            Response.json({ code: "CONFLICT", message: "focus rejected" }, { status: 409 }),
          );
        return Promise.resolve(Response.json(snapshot("B", 2)));
      }
      if (path.endsWith("/files"))
        return Promise.resolve(
          Response.json({
            root_label: "fixture",
            worktree_id: null,
            current_rel_path: "",
            entries: [],
          }),
        );
    });
    vi.spyOn(window, "innerWidth", "get").mockReturnValue(1024);
    await act(async () => root.render(<App />));
    await expandLegacySlots();
    const tree = host.querySelector('[data-workspace-node="B"]');
    if (!tree) throw new Error("Missing workspace B");
    const expand = tree.querySelector<HTMLButtonElement>('button[aria-expanded="false"]');
    if (expand) await click(expand);
    await click(findButton("agent-4 更多操作", tree));
    await click(findButton("浏览工作区文件"));
    expect(count).toBe(2);
    await act(async () =>
      focus.resolve(Response.json({ code: "CONFLICT", message: "old request" }, { status: 409 })),
    );
    if (!accepted) {
      const header = tree.querySelector<HTMLButtonElement>('button[title="/repo/B"]');
      if (!header) throw new Error("Missing workspace B header");
      await click(header);
    }
    expect(visible()).toEqual([accepted ? "agent-4" : "agent-1"]);
    expect(
      host.querySelector<HTMLButtonElement>(
        '[data-borderless-select="true"][aria-label="切换文件预览源"]',
      )?.dataset.value,
    ).toBe(accepted ? "agent-4" : "");
  },
);

it.each([true, false])(
  "aligns the selected terminal with the approval, delayed=%s",
  async (delayed) => {
    let release = () => {};
    serveWorkspaces(
      new Promise<void>((resolve) => {
        release = resolve;
      }),
    );
    if (!delayed) release();
    vi.spyOn(window, "innerWidth", "get").mockReturnValue(1024);
    await act(async () => root.render(<App />));
    const banner = host.querySelector<HTMLButtonElement>(
      "[data-background-approval-banner] button",
    );
    if (!banner) throw new Error("Missing approval banner");
    expect(banner.title).toContain(delayed ? "切换至 B 审批" : "agent-3");
    await click(banner);
    await act(async () => release());
    await vi.waitFor(() => expect(host.textContent).toContain(approval.command));
    expect(visible()).toEqual([approval.agent_id]);
  },
);

it("waits for the approval terminal when its live event precedes the slot snapshot", async () => {
  let release = () => {};
  const pending = new Promise<void>((resolve) => {
    release = resolve;
  });
  serveWorkspaces(
    pending,
    pending.then(() => agentSnapshot(true)),
  );
  vi.spyOn(window, "innerWidth", "get").mockReturnValue(1024);
  await act(async () => root.render(<App />));
  const banner = host.querySelector<HTMLButtonElement>("[data-background-approval-banner] button");
  if (!banner) throw new Error("Missing approval banner");
  await click(banner);
  await act(async () =>
    socket.deliver({ type: "approval_required", workspace_id: "B", payload: approval }),
  );
  expect(host.textContent).toContain(approval.command);
  await act(async () => release());
  expect(visible()).toEqual([approval.agent_id]);
});

it.each(["http", "broadcast"])(
  "keeps a late custom approval read-only until its pane exists, %s first",
  async (first) => {
    const details = deferred<void>();
    const focus = deferred<Response>();
    const custom = {
      ...approval,
      agent_id: "reviewer",
      task_id: "task",
      command: "review details",
    };
    const posts: string[] = [];
    serveWorkspaces(
      details.promise,
      details.promise.then(() => ({
        ...idleSlots,
        agents: [{ ...idleSlots.agents[0], agent_id: custom.agent_id, status: "IDLE" }],
      })),
      (path, init) => {
        if (init.method === "POST") posts.push(path);
        if (path.endsWith("/focus")) return focus.promise;
        if (path.endsWith("/B/approvals"))
          return details.promise.then(() => Response.json([custom]));
      },
    );
    vi.spyOn(window, "innerWidth", "get").mockReturnValue(1024);
    await act(async () => root.render(<App />));
    const banner = host.querySelector<HTMLButtonElement>(
      "[data-background-approval-banner] button",
    );
    if (!banner) throw new Error("Missing approval banner");
    await click(banner);
    const notice = { type: "workspaces_changed", payload: snapshot("B", 2) } as const;
    const publish = () => act(async () => socket.deliver(notice));
    const reply = () => act(async () => focus.resolve(Response.json(notice.payload)));
    await (first === "http" ? reply() : publish());
    await act(async () =>
      socket.deliver({ type: "approval_required", workspace_id: "B", payload: custom }),
    );
    expect(host.querySelector("pre")?.textContent).toBe(custom.command);
    const controls = () => [
      findButton("批准放行").disabled,
      findButton("拒绝执行").disabled,
      host.querySelector<HTMLInputElement>('input[type="checkbox"].accent-amber-500')?.disabled,
    ];
    expect(controls()).toEqual([true, true, true]);
    await act(async () => details.resolve());
    expect(visible()).toEqual([custom.agent_id]);
    expect(controls()).toEqual([false, false, false]);
    await (first === "http" ? publish() : reply());
    expect(visible()).toEqual([custom.agent_id]);
    expect(posts).toEqual(["/api/workspaces/B/focus"]);
  },
);

it.each(["http", "broadcast"])(
  "retains a newer local selection while merging and reconciling an obsolete focus, %s first",
  async (first) => {
    const old = deferred<Response>();
    const repair = deferred<Response>();
    const posts: string[] = [];
    serveWorkspaces(Promise.resolve(), idleSlots, (path, init) => {
      if (init.method === "POST") posts.push(path);
      if (path.endsWith("/B/focus")) return old.promise;
      if (path.endsWith("/A/focus")) return repair.promise;
      if (path.includes("/C/"))
        return Promise.resolve(Response.json(path.endsWith("/agents") ? idleSlots : []));
    });
    vi.spyOn(window, "innerWidth", "get").mockReturnValue(1024);
    await act(async () => root.render(<App />));
    await chooseBackgroundSlot(4);
    const second = Array.from(host.querySelectorAll<HTMLElement>('[role="tab"]')).find((tab) =>
      tab.textContent.includes("agent-2"),
    );
    if (!second) throw new Error("Missing second slot tab");
    await act(async () => second.click());
    const notice = {
      ...snapshot("B", 2),
      workspaces: [...snapshot("B", 2).workspaces, summary("C", 0)],
    };
    const publish = () =>
      act(async () => socket.deliver({ type: "workspaces_changed", payload: notice }));
    const reply = () => act(async () => old.resolve(Response.json(notice)));
    const selected = () =>
      host.querySelector<HTMLElement>('[data-slot-id="agent-2"]:not(.hidden)')?.dataset.workspaceId;
    await (first === "http" ? reply() : publish());
    expect(selected()).toBe("A");
    expect(host.querySelector('[data-workspace-node="C"]')).not.toBeNull();
    await (first === "http" ? publish() : reply());
    expect(posts).toEqual(["/api/workspaces/B/focus", "/api/workspaces/A/focus"]);
    await act(async () => repair.resolve(Response.json(snapshot("A", 3))));
    expect(selected()).toBe("A");
    await act(async () =>
      socket.deliver({ type: "workspaces_changed", payload: snapshot("B", 4) }),
    );
    expect(
      host.querySelector('[data-workspace-id="B"][data-slot-id="agent-1"]:not(.hidden)'),
    ).not.toBeNull();
  },
);

it("shows the idle fourth slot selected in a background tree, then honors an explicit shrink", async () => {
  const idle = agentSnapshot(false);
  serveWorkspaces(Promise.resolve(), {
    ...idle,
    agents: [1, 2, 3, 4].map((i) => ({
      ...agentSnapshot(true).agents[0],
      agent_id: `agent-${i}`,
      status: "IDLE",
    })),
  });
  vi.spyOn(window, "innerWidth", "get").mockReturnValue(1024);
  await act(async () => root.render(<App />));
  await expandLegacySlots();
  const tree = host.querySelector('[data-workspace-node="B"]');
  if (!tree) throw new Error("Missing workspace B");
  const expand = tree.querySelector<HTMLButtonElement>('button[aria-expanded="false"]');
  if (expand) await click(expand);
  const fourth = Array.from(tree.querySelectorAll<HTMLElement>('[role="treeitem"]')).find((el) =>
    el.textContent.includes("agent-4"),
  );
  if (!fourth) throw new Error("Missing B/agent-4");
  await act(async () => fourth.click());
  expect(visible()).toEqual(["agent-4"]);
  await selectPaneCount(2);
  expect(visible()).toEqual(["agent-1"]);
});

it("keeps an explicit slot until the user requests the foreground approval context", async () => {
  const posts: string[] = [];
  serveWorkspaces(Promise.resolve(), idleSlots, (path, init) => {
    if (init.method === "POST") posts.push(path);
    return undefined;
  });
  vi.spyOn(window, "innerWidth", "get").mockReturnValue(1024);
  await act(async () => root.render(<App />));
  await chooseBackgroundSlot(4);
  expect(visible()).toEqual(["agent-4"]);
  expect(findButton("批准放行").disabled).toBe(true);
  await click(findButton("查看审批终端"));
  expect(visible()).toEqual([approval.agent_id]);
  expect(findButton("批准放行").disabled).toBe(false);
  expect(posts).toEqual(["/api/workspaces/B/focus"]);
});

it("surfaces a rejected focus correction and resumes server focus without retrying", async () => {
  const old = deferred<Response>();
  const posts: string[] = [];
  serveWorkspaces(Promise.resolve(), idleSlots, (path, init) => {
    if (init.method === "POST") posts.push(path);
    if (path.endsWith("/B/focus")) return old.promise;
    if (path.endsWith("/A/focus"))
      return Promise.resolve(
        Response.json({ code: "CONFLICT", message: "focus unavailable" }, { status: 409 }),
      );
  });
  vi.spyOn(window, "innerWidth", "get").mockReturnValue(1024);
  await act(async () => root.render(<App />));
  await chooseBackgroundSlot(4);
  const tab = host.querySelector<HTMLButtonElement>('[role="tab"][aria-selected="false"]');
  if (!tab) throw new Error("Missing alternate tab");
  await click(tab);
  expect(visible()).toEqual(["agent-2"]);
  await act(async () => old.resolve(Response.json(snapshot("B", 2))));
  expect(host.textContent).toContain("focus unavailable");
  expect(
    host.querySelector('[data-workspace-id="B"][data-slot-id="agent-1"]:not(.hidden)'),
  ).not.toBeNull();
  expect(posts).toEqual(["/api/workspaces/B/focus", "/api/workspaces/A/focus"]);
});

it("corrects a superseded focus with a lost response once, then accepts a new external focus", async () => {
  const lost = deferred<Response>();
  const repair = deferred<Response>();
  const posts: string[] = [];
  serveWorkspaces(Promise.resolve(), idleSlots, (path, init) => {
    if (init.method === "POST") posts.push(path);
    if (path.endsWith("/B/focus")) return lost.promise;
    if (path.endsWith("/A/focus")) return repair.promise;
  });
  vi.spyOn(window, "innerWidth", "get").mockReturnValue(1024);
  await act(async () => root.render(<App />));
  await chooseBackgroundSlot(4);
  const tab = host.querySelector<HTMLButtonElement>('[role="tab"][aria-selected="false"]');
  if (!tab) throw new Error("Missing alternate tab");
  await click(tab);
  expect(visible()).toEqual(["agent-2"]);
  await act(async () => lost.reject(new TypeError("lost focus reply")));
  const broadcast = (id: string, revision: number) =>
    act(async () =>
      socket.deliver({ type: "workspaces_changed", payload: snapshot(id, revision) }),
    );
  await broadcast("B", 2);
  expect(visible()).toEqual(["agent-2"]);
  expect(posts).toEqual(["/api/workspaces/B/focus", "/api/workspaces/A/focus"]);
  await act(async () => repair.resolve(Response.json(snapshot("A", 3))));
  await broadcast("B", 4);
  expect(
    host.querySelector('[data-workspace-id="B"][data-slot-id="agent-1"]:not(.hidden)'),
  ).not.toBeNull();
});

it.each([true, false])(
  "applies the requested slot when only its broadcast survives, broadcast first=%s",
  async (broadcastFirst) => {
    const request = deferred<Response>();
    const posts: string[] = [];
    serveWorkspaces(Promise.resolve(), idleSlots, (path, init) => {
      if (init.method === "POST") posts.push(path);
      if (path.endsWith("/B/focus")) return request.promise;
    });
    vi.spyOn(window, "innerWidth", "get").mockReturnValue(1024);
    await act(async () => root.render(<App />));
    await chooseBackgroundSlot(4);
    const broadcast = () =>
      act(async () => socket.deliver({ type: "workspaces_changed", payload: snapshot("B", 2) }));
    const loseReply = () => act(async () => request.reject(new TypeError("lost focus reply")));
    await (broadcastFirst ? broadcast() : loseReply());
    await (broadcastFirst ? loseReply() : broadcast());
    expect(
      host.querySelector('[data-workspace-id="B"][data-slot-id="agent-4"]:not(.hidden)'),
    ).not.toBeNull();
    expect(posts).toEqual(["/api/workspaces/B/focus"]);
  },
);

it("reserves a wide pane for a custom approval only when its context is selected", async () => {
  const note = { ...approval, agent_id: "reviewer" };
  const posts: string[] = [];
  serveWorkspaces(Promise.resolve(), idleSlots, (path, init) => {
    if (init.method === "POST") posts.push(path);
    if (path.endsWith("/B/approvals")) return Promise.resolve(Response.json([note]));
    if (path.endsWith("/B/agents"))
      return Promise.resolve(
        Response.json({
          ...idleSlots,
          agents: [{ ...idleSlots.agents[0], agent_id: note.agent_id }],
        }),
      );
  });
  vi.spyOn(window, "innerWidth", "get").mockReturnValue(1440);
  await act(async () => root.render(<App />));
  await selectPaneCount(4);
  const header = host.querySelector<HTMLButtonElement>(
    '[data-workspace-node="B"] button[title="/repo/B"]',
  );
  if (!header) throw new Error("Missing workspace B header");
  await click(header);
  expect(visible()).toEqual(["agent-1", "agent-2", "agent-3", "agent-4"]);
  expect(findButton("批准放行").disabled).toBe(true);
  await click(findButton("查看审批终端"));
  expect(visible()).toEqual(["agent-1", "agent-2", "agent-3", "reviewer"]);
  expect(findButton("批准放行").disabled).toBe(false);
  expect(posts).toEqual(["/api/workspaces/B/focus"]);
});

it("keeps the selected fourth tab visible when a custom terminal becomes busy", async () => {
  const posts: string[] = [];
  const reviewer = {
    agent_id: "reviewer",
    status: "RUNNING",
    pid: null,
    current_task_id: null,
    preset_id: "shell",
    worktree_id: null,
    worktree_path: null,
    last_error: null,
  } as const;
  let running = false;
  serveWorkspaces(Promise.resolve(), idleSlots, (path, init) => {
    if (init.method === "POST") posts.push(path);
    if (path.endsWith("/A/agents"))
      return Promise.resolve(Response.json({ ...idleSlots, agents: running ? [reviewer] : [] }));
  });
  vi.spyOn(window, "innerWidth", "get").mockReturnValue(1440);
  await act(async () => root.render(<App />));
  await selectPaneCount(4);
  const fourth = host.querySelector<HTMLButtonElement>('[role="tab"]:nth-child(4)');
  if (!fourth) throw new Error("Fourth tab missing");
  await click(fourth);
  const selected = () =>
    host.querySelector('[role="tab"][aria-selected="true"] span.truncate')?.textContent;
  expect(selected()).toBe("agent-4");
  running = true;
  await act(async () =>
    socket.deliver({ type: "agent_status", workspace_id: "A", payload: reviewer }),
  );
  expect(visible()).toEqual(["agent-1", "agent-2", "agent-4", "reviewer"]);
  expect(selected()).toBe("agent-4");
  expect(posts).toEqual([]);
});
