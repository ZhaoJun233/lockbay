// @vitest-environment happy-dom
import { act, type ReactNode } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { SkillsMcpPage } from "../src/components/SkillsMcpPage";
import { UsageBudgetsPage } from "../src/components/UsageBudgetsPage";
import { WorktreesAuditPage } from "../src/components/WorktreesAuditPage";
import { HubSchema, SkillDetailSchema, ToolsSchema } from "../src/types/skillsHub";
import { formatMinor, UsageSummarySchema } from "../src/types/usageLedger";
import { AuditPageSchema, WorktreeLedgerSchema } from "../src/types/worktreesAudit";
import {
  audit,
  auditRow,
  body,
  diff,
  doc,
  hub,
  item,
  probed,
  skill,
  summary,
  trees,
  uncached,
  wide,
} from "./phase4dFixtures";

const baseUrl = "http://localhost";
const props = { baseUrl, workspaceId: "a", onPickWorkspace: vi.fn() };
const servers = "/api/mcp/hub/servers";
const workspace = "/api/workspaces/a";
const requests: { path: string; method: string; body?: BodyInit | null }[] = [];
let host: HTMLDivElement;
let root: Root;
function route(resolve: (url: URL) => Response | Promise<Response>) {
  vi.stubGlobal("fetch", async (raw: string, init: RequestInit) => {
    const url = new URL(raw);
    requests.push({
      path: url.pathname + url.search,
      method: init.method ?? "GET",
      body: init.body,
    });
    return resolve(url);
  });
}
function find<T extends HTMLElement = HTMLElement>(selector: string) {
  const node = host.querySelector<T>(selector);
  if (!node) throw Error(`missing ${selector}`);
  return node;
}
const render = (element: ReactNode) => act(async () => root.render(element));
const click = (label: string) =>
  act(async () => {
    const target = Array.from(host.querySelectorAll("button")).find((button) =>
      button.textContent?.includes(label),
    );
    if (!target) throw Error(`missing button: ${label}`);
    target.click();
  });
function deferred() {
  let resolve: (value: Response) => void = () => {};
  const promise = new Promise<Response>((done) => {
    resolve = done;
  });
  return { promise, deliver: (value: unknown) => act(async () => resolve(Response.json(value))) };
}
beforeEach(() => {
  vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true);
  requests.length = 0;
  host = document.createElement("div");
  document.body.append(host);
  root = createRoot(host);
});
afterEach(async () => {
  await act(async () => root.unmount());
  host.remove();
  vi.unstubAllGlobals();
});

it("B1 reads only one selected skill as literal text; B2 only probes on explicit click and surfaces failures", async () => {
  let probes = 0;
  route(({ pathname }) => {
    if (pathname === servers) return Response.json(hub);
    if (pathname === `${workspace}/skills/lockbay.verify`) return Response.json(doc);
    if (pathname.endsWith("/tools")) return Response.json(uncached);
    if (pathname.endsWith("/probe") && ++probes === 1) return Response.json(probed);
    return new Response(null, { status: 503 });
  });
  await render(<SkillsMcpPage {...props} skills={[skill]} />);
  expect(requests.map((r) => r.path)).toEqual([servers]);
  expect(host.textContent).not.toContain(body);
  await click("查看正文");
  expect(find("aside pre").textContent).toBe(body);
  expect(host.querySelector("img")).toBeNull();
  expect(find("aside").textContent).toContain(`${doc.body_bytes} B`);
  expect(find("aside").textContent).toContain("生效层级已变更");
  await click("托管 MCP Hub");
  await click("未探测 · 查看");
  expect(requests.at(-1)?.path).toBe(`${servers}/demo/tools`);
  expect(requests.every((r) => r.method === "GET")).toBe(true);
  expect(find("aside").textContent).toContain("缓存为空");
  await click("Probe");
  expect(requests.filter((r) => r.method === "POST")).toEqual([
    { method: "POST", path: `${servers}/demo/probe`, body: "{}" },
  ]);
  expect(find("aside").textContent).toContain("probe result");
  expect(find("aside").textContent).toContain("已截断");
  await click("Probe");
  expect(find("aside [role=alert]").textContent).toContain("超时");
});

it("discards closed skill requests after filtering; disabled MCP never spawns", async () => {
  const old = deferred();
  const disabled = { ...hub.servers[0], enabled: false };
  route(({ pathname }) => {
    if (pathname === servers) return Response.json({ servers: [disabled] });
    if (pathname.endsWith("/tools")) return Response.json(uncached);
    return old.promise;
  });
  await render(<SkillsMcpPage {...props} skills={[skill]} />);
  await click("查看正文");
  await click("项目");
  await old.deliver(doc);
  expect(host.querySelector("aside")).toBeNull();
  await click("托管 MCP Hub");
  await click("未探测 · 查看");
  expect(find<HTMLButtonElement>("aside .primary").disabled).toBe(true);
  expect(requests.some((r) => r.path.endsWith("/probe"))).toBe(false);
});

it("B5 separates task and Goal ledgers, renders exact decimal strings, missing values and per-process coverage", async () => {
  route(() => Response.json(summary));
  await render(<UsageBudgetsPage {...props} />);
  const agent = find('[aria-label="Agent OS Goals 账本"]');
  const manual = find('[aria-label="手动 PTY 账本"]');
  expect(agent.textContent).toContain(wide);
  expect(agent.textContent).toContain("900719925474099312345678.99 USD");
  expect(agent.textContent).toContain("0 JPY");
  expect(agent.textContent).toContain("314 minor ZZZ");
  expect(agent.textContent).toContain("缺报 3 笔");
  expect(agent.textContent).toContain("缺报 4 笔");
  expect(agent.textContent).toContain("未上报");
  expect(agent.textContent).toContain("覆盖 1 · 未覆盖 1");
  expect(agent.textContent).toContain("精确 7 · 估算 2 · 待结算 2");
  expect(agent.textContent).toContain("终态 Goal 未覆盖");
  expect(agent.textContent).toContain("限额 100.00 CNY");
  expect(agent.querySelector('[aria-label="CNY 限额进度"]')).toBeNull();
  expect(agent.textContent).not.toContain("manual-example");
  expect(manual.textContent).toContain("0.13 EUR");
  expect(manual.textContent).not.toContain(wide);
  await click("First goal");
  expect(find("[data-process=proc-1]").textContent).toContain("codex");
  expect(find("[data-process=proc-1]").textContent).toContain("sample/fleet/alpha");
  await click("按 Provider");
  expect(agent.textContent).toContain("sample/fleet/alpha");
  expect(requests).toHaveLength(1);
  expect(formatMinor("KWD", "1")).toBe("0.001 KWD");
});

it("resets usage offset before the first request after changing workspace without a remount", async () => {
  route(({ searchParams }) =>
    Response.json({
      ...summary,
      offset: Number(searchParams.get("offset")),
      task_ledger: { ...summary.task_ledger, tasks_count: 51 },
    }),
  );
  await render(<UsageBudgetsPage {...props} />);
  await click("下一页");
  expect(host.textContent).toContain("第 2 页");
  await render(<UsageBudgetsPage {...props} workspaceId="b" />);
  expect(host.textContent).toContain("第 1 页");
  expect(requests.filter((r) => r.path.includes("/b/")).map((r) => r.path)).toEqual([
    "/api/workspaces/b/usage/summary?offset=0&limit=50",
  ]);
});

it("drops late usage pages after switching workspaces", async () => {
  const old = deferred();
  route(({ pathname }) => (pathname.includes("/a/") ? old.promise : Response.json(summary)));
  await render(<UsageBudgetsPage {...props} />);
  await render(<UsageBudgetsPage {...props} workspaceId="b" />);
  await old.deliver({ ...summary, agent_os: { ...summary.agent_os, goals: [] } });
  expect(host.textContent).toContain("First goal");
  expect(requests.at(-1)?.path).toContain("/b/usage/summary");
});

it("B3 is read-only; B4 uses the full same-millisecond composite cursor and links by full correlation", async () => {
  const events = Array.from({ length: 50 }, (_, i) => auditRow(51 - i));
  route(({ pathname, searchParams }) => {
    if (pathname.endsWith("/worktrees")) return Response.json(trees);
    if (pathname.endsWith("/diff")) return Response.json(diff);
    return Response.json({
      ...audit,
      events: searchParams.has("before_event_id") ? [auditRow(1)] : events,
    });
  });
  await render(<WorktreesAuditPage {...props} />);
  expect(host.textContent).toContain("lockbay/proc-a");
  expect(host.textContent).toContain("worker_ttl");
  expect(
    Array.from(host.querySelectorAll("button")).some((b) =>
      /合并|删除|拆解|销毁/.test(b.textContent ?? ""),
    ),
  ).toBe(false);
  await click("查看 Diff");
  expect(find("aside pre").textContent).toContain("+current");
  expect(host.querySelectorAll('[aria-label="审计事件"] thead th')).toHaveLength(7);
  await click("加载更多");
  const url = new URL(requests.at(-1)?.path ?? "", baseUrl);
  expect(url.searchParams.get("before_utc_ms")).toBe(String(auditRow(2).utc_ms));
  expect(url.searchParams.get("before_event_id")).toBe(auditRow(2).event_id);
  expect(host.querySelectorAll('[aria-label="审计事件"] tbody tr')).toHaveLength(51);
  await click("#ffff");
  expect(requests.at(-1)?.path).toContain(`correlation_id=${auditRow(1).correlation_id}`);
  expect(requests.at(-1)?.path).not.toContain("before_");
  expect(requests.every((r) => r.method === "GET")).toBe(true);
});

it("keeps audit global without a workspace and distinguishes empty/missing/busy/error; outdated filters cannot overwrite results", async () => {
  const old = deferred();
  route(({ searchParams }) => {
    switch (searchParams.get("result")) {
      case "denied":
        return old.promise;
      case "approved":
        return Response.json({ status: "missing", events: [] });
      case "pending":
        return new Response(null, { status: 503 });
      case "stopped":
        return new Response(null, { status: 500 });
      default:
        return Response.json(audit);
    }
  });
  await render(<WorktreesAuditPage {...props} workspaceId={null} />);
  expect(host.textContent).toContain("暂无匹配的审计记录");
  await click("denied");
  await click("approved");
  await old.deliver({ status: "ok", events: [auditRow(1)] });
  expect(host.textContent).toContain("尚无审计库");
  await click("pending");
  expect(host.textContent).toContain("审计库正忙");
  await click("stopped");
  expect(host.textContent).toContain("审计记录读取异常");
  expect(
    requests.every((r) => r.path.startsWith("/api/audit/events?") && !r.path.includes("ws_id")),
  ).toBe(true);
});

it("accepts UTC and colon-separated offsets in worktree timestamps", () => {
  const parse = (as_of: string) => WorktreeLedgerSchema.safeParse({ ...trees, as_of }).success;
  expect(parse("2026-12-27T08:00:00+08:00")).toBe(true);
  expect(parse("2026-12-27T00:00:00Z")).toBe(true);
  expect(parse("2026-12-27T08:00:00+0800")).toBe(false);
});

it("rejects non-wire fields, unsupported enums, imprecise amounts and write capabilities", () => {
  expect(
    HubSchema.safeParse({ servers: [{ ...hub.servers[0], command: "private" }] }).success,
  ).toBe(false);
  expect(SkillDetailSchema.safeParse({ ...doc, source: "bad-scope" }).success).toBe(false);
  expect(SkillDetailSchema.safeParse({ ...doc, body_bytes: 1 }).success).toBe(false);
  expect(
    ToolsSchema.safeParse({ ...probed, tools: [{ ...probed.tools[0], input_schema: {} }] }).success,
  ).toBe(false);
  expect(
    WorktreeLedgerSchema.safeParse({ ...trees, items: [{ ...item, can_merge: true }] }).success,
  ).toBe(false);
  expect(
    AuditPageSchema.safeParse({ status: "ok", events: [{ ...auditRow(1), result: "BLOCKED" }] })
      .success,
  ).toBe(false);
  expect(
    UsageSummarySchema.safeParse({
      ...summary,
      agent_os: { ...summary.agent_os, totals: { ...summary.agent_os.totals, tokens: 0 } },
    }).success,
  ).toBe(false);
});

const allowed = {
  ...item,
  can_teardown: true,
  state: "failed_retained",
  reason: "worker_failed",
  status: "failed_retained",
  retention_reason: "failed_retained",
};
const other = { ...allowed, worktree_id: "proc-b" };
const teardownPath = `${workspace}/worktrees/proc-a/teardown`;
const posts = () => requests.filter((r) => r.method === "POST");
const ledgerReads = () => requests.filter((r) => r.path === `${workspace}/worktrees`);
const actions = () =>
  Array.from(host.querySelectorAll<HTMLButtonElement>("tbody button")).filter((b) =>
    b.textContent?.includes("拆解"),
  );
function noMerge() {
  expect(
    Array.from(host.querySelectorAll("button")).some((b) =>
      /merge|合并|合入/i.test(b.textContent ?? ""),
    ),
  ).toBe(false);
}

it.each([false, true])(
  "locks only the confirmed row and closes only its current Diff (switch=%s)",
  async (switchDiff) => {
    const pending = deferred();
    const confirm = vi.fn().mockReturnValueOnce(false).mockReturnValue(true);
    vi.stubGlobal("confirm", confirm);
    route(({ pathname }) => {
      if (pathname.endsWith("/worktrees"))
        return Response.json({
          ...trees,
          items:
            ledgerReads().length === 1
              ? [allowed, other, { ...allowed, revision: null, worktree_id: "proc-c" }]
              : [other],
        });
      if (pathname.endsWith("/diff"))
        return Response.json({ ...diff, worktree_id: pathname.split("/").at(-2) });
      if (pathname === teardownPath) return pending.promise;
      return Response.json(audit);
    });
    await render(<WorktreesAuditPage {...props} />);
    expect(actions()).toHaveLength(2);
    noMerge();
    await click("查看 Diff");
    expect(find("aside").textContent).toContain("proc-a");
    await click("拆解工作树");
    expect(posts()).toHaveLength(0);
    const button = find<HTMLButtonElement>("tbody tr:first-child button:last-child");
    await act(async () => {
      button.click();
      button.click();
    });
    expect(confirm).toHaveBeenCalledTimes(2);
    expect(button.disabled).toBe(true);
    expect(actions().at(1)?.disabled).toBe(false);
    noMerge();
    expect(posts()).toHaveLength(1);
    expect(posts()[0]?.path).toBe(teardownPath);
    const payload = JSON.parse(String(posts()[0]?.body));
    expect(payload).toEqual({
      expected_revision: item.revision,
      operation_id: expect.stringMatching(/^teardown-[ -~]{1,119}$/),
    });
    if (switchDiff)
      await act(async () => find<HTMLButtonElement>("tbody tr:nth-child(2) button").click());
    await pending.deliver({
      worktree_id: item.worktree_id,
      operation_id: payload.operation_id,
      state: "removed",
      revision: 8,
      already_removed: false,
    });
    expect(ledgerReads()).toHaveLength(2);
    expect(actions()).toHaveLength(1);
    if (switchDiff) expect(find("aside").textContent).toContain("proc-b");
    else expect(host.querySelector("aside")).toBeNull();
    noMerge();
  },
);

it("refreshes stale revisions after 409 and exposes conflict details", async () => {
  vi.stubGlobal("confirm", () => true);
  route(({ pathname }) => {
    if (pathname.endsWith("/worktrees"))
      return Response.json({
        ...trees,
        items: [{ ...allowed, revision: ledgerReads().length + 6 }],
      });
    if (pathname === teardownPath)
      return Response.json({ code: "CONFLICT", message: "stale revision" }, { status: 409 });
    return Response.json(audit);
  });
  await render(<WorktreesAuditPage {...props} />);
  await click("拆解工作树");
  expect(ledgerReads()).toHaveLength(2);
  expect(find('[role="alert"]').textContent).toMatch(/拆解冲突.*stale revision/);
  await click("拆解工作树");
  const bodies = posts().map((r) => JSON.parse(String(r.body)));
  expect(bodies.map((b) => b.expected_revision)).toEqual([7, 8]);
  expect(bodies[0].operation_id).not.toBe(bodies[1].operation_id);
  noMerge();
});
