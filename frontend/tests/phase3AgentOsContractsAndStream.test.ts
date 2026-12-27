// @vitest-environment happy-dom
import type { Terminal } from "@xterm/xterm";
import { act, createElement } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { attachSmartKeyHandler } from "../src/hooks/terminalFit";
import {
  type UseGlobalShortcutsOptions,
  useGlobalShortcuts,
} from "../src/hooks/useGlobalShortcuts";
import { createAgentOsApi } from "../src/services/agentOsApi";
import { createTranscriptSocket, mergeTranscriptEvents } from "../src/services/transcriptWs";
import {
  AgentOsGoalSchema,
  AgentOsPresetSchema,
  AgentOsProcessSchema,
  GoalStateSchema,
  IsolationModeSchema,
  PermissionModeSchema,
  ProcessAskSchema,
  ProcessKindSchema,
  ProcessStateSchema,
  ReviewVerdictSchema,
  SkillIndexSchema,
  SkillSummarySchema,
  StageModeSchema,
  type TranscriptEvent,
  TranscriptEventSchema,
  TranscriptKindSchema,
} from "../src/types/agentOs";
import { AgentOsWsEventSchema, isAgentOsWsEvent } from "../src/types/agentOsPayloads";
import { WsEventSchema } from "../src/types/protocol";

class FakeWebSocket {
  static readonly CONNECTING = 0;
  static readonly OPEN = 1;
  static readonly CLOSING = 2;
  static readonly CLOSED = 3;
  static instances: FakeWebSocket[] = [];

  readonly url: string;
  readyState = FakeWebSocket.CONNECTING;
  onopen: (() => void) | null = null;
  onmessage: ((ev: { readonly data: unknown }) => void) | null = null;
  onclose: ((ev: CloseEvent) => void) | null = null;
  onerror: (() => void) | null = null;
  closed = false;

  constructor(url: string) {
    this.url = url;
    FakeWebSocket.instances.push(this);
  }

  open(): void {
    this.readyState = FakeWebSocket.OPEN;
    this.onopen?.();
  }

  emitText(payload: unknown): void {
    this.onmessage?.({ data: JSON.stringify(payload) });
  }

  drop(code = 1006, reason = "network drop"): void {
    this.readyState = FakeWebSocket.CLOSED;
    this.onclose?.({ code, reason } as CloseEvent);
  }

  close(): void {
    this.closed = true;
    this.readyState = FakeWebSocket.CLOSED;
  }
}

const SAMPLE_GOAL = {
  goal_id: "goal-01",
  workspace_id: "ws-1",
  title: "实现前端双模式壳层",
  prompt: "落地 Chat / CLI 双模式",
  state: "ACTIVE",
  permission_mode: "auto",
  isolation_mode: "worktree",
  generation: 1,
  model_name: "Claude Opus 4.6",
  reasoning_effort: "high",
  reference_dirs: [],
  usage_limits: { tokens: 200000, cost: { currency: "USD", minor: 500 } },
  source_goal_id: null,
  can_resume: false,
  resume_reason: null,
  root_process_id: "proc-root-1",
  created_at: "2026-12-15T00:00:00Z",
  updated_at: "2026-12-15T00:01:00Z",
} as const;

const SAMPLE_PROCESS = {
  process_id: "proc-root-1",
  goal_id: "goal-01",
  parent_id: null,
  kind: "root",
  state: "RUNNING",
  isolation_mode: "worktree",
  context_mode: "persistent",
  cap_mask: 16383,
  depth: 0,
  generation: 1,
  preset_id: "claude",
  model_name: "Claude Opus 4.6",
  reasoning_effort: "high",
  worktree_path: "/repo/.lockbay/worktrees/proc-root-1",
  snapshot_commit: null,
  exit_summary: null,
  created_at: "2026-12-15T00:00:00Z",
  updated_at: "2026-12-15T00:01:00Z",
} as const;

function makeTranscriptEvent(seq: number, text: string): TranscriptEvent {
  return {
    goal_id: "goal-01",
    seq,
    process_id: "proc-root-1",
    kind: "text",
    payload: { text },
    created_at: "2026-12-15T00:01:00Z",
  };
}

function ShortcutHarness({ options }: { readonly options: UseGlobalShortcutsOptions }) {
  useGlobalShortcuts(options);
  return createElement("div");
}

describe("Phase 3A Agent OS contracts, transcriptWs, and global shortcuts", () => {
  it("requires the transcript payload key even when its value is null", () => {
    const { payload: _payload, ...event } = makeTranscriptEvent(1, "hello");
    expect(TranscriptEventSchema.safeParse({ ...event, payload: null }).success).toBe(true);
    expect(TranscriptEventSchema.safeParse(event).success).toBe(false);
  });

  afterEach(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
    FakeWebSocket.instances = [];
  });

  it("validates frozen Phase 1+2 Agent OS Zod schemas and rejects invalid enum variants", () => {
    expect(StageModeSchema.parse("chat")).toBe("chat");
    expect(GoalStateSchema.parse("REVIEWING")).toBe("REVIEWING");
    expect(ProcessKindSchema.parse("probe")).toBe("probe");
    expect(ProcessStateSchema.parse("WAITING_INPUT")).toBe("WAITING_INPUT");
    expect(PermissionModeSchema.parse("full_access")).toBe("full_access");
    expect(IsolationModeSchema.parse("shared_read_only")).toBe("shared_read_only");
    expect(TranscriptKindSchema.parse("handoff")).toBe("handoff");

    const preset = AgentOsPresetSchema.parse({
      preset_id: "codex",
      label: "OpenAI Codex",
      executable: "codex",
      available: true,
      resolved_path: "/usr/bin/codex",
      model_name: "GPT-5.3-Codex",
      reasoning_effort: "xhigh",
      default_cli_model: null,
      supported_reasoning_efforts: ["low", "medium", "high", "xhigh"],
    });
    expect(preset.model_name).toBe("GPT-5.3-Codex");
    expect(preset.reasoning_effort).toBe("xhigh");

    expect(AgentOsGoalSchema.parse(SAMPLE_GOAL).reasoning_effort).toBe("high");
    expect(AgentOsProcessSchema.parse(SAMPLE_PROCESS).kind).toBe("root");
    expect(TranscriptEventSchema.parse(makeTranscriptEvent(1, "hello")).seq).toBe(1);

    const ask = ProcessAskSchema.parse({
      ask_id: "ask-1",
      goal_id: "goal-01",
      from_process_id: "proc-worker-1",
      to_process_id: "proc-root-1",
      question: "是否保留兼容路由？",
      answer: null,
      escalated_to_user: true,
      status: "OPEN",
      created_at: "2026-12-15T00:02:00Z",
      answered_at: null,
    });
    expect(ask.escalated_to_user).toBe(true);

    const verdict = ReviewVerdictSchema.parse({
      verdict_id: "ver-1",
      goal_id: "goal-01",
      reviewer_process_id: "proc-rev-1",
      target_process_id: "proc-worker-1",
      status: "NEEDS_FIX",
      summary: "缺少权限边界检查",
      findings: [{ severity: "high", location: "src/api.ts:42", message: "未校验只读目录" }],
      snapshot_commit: "abcdef1234567",
      created_at: "2026-12-15T00:03:00Z",
    });
    expect(verdict.findings).toHaveLength(1);

    const skill = SkillSummarySchema.parse({
      id: "lockbay.verify",
      name: "Verify",
      trigger_summary: "Run offline gates",
      scope: "builtin",
    });
    expect(SkillIndexSchema.parse({ version: 1, skills: [skill] }).skills).toHaveLength(1);

    const wsEvent = AgentOsWsEventSchema.parse({
      type: "goal_updated",
      workspace_id: "ws-1",
      payload: SAMPLE_GOAL,
    });
    expect(isAgentOsWsEvent(wsEvent)).toBe(true);
    expect(AgentOsGoalSchema.safeParse({ ...SAMPLE_GOAL, can_resume: null }).success).toBe(false);
    expect(AgentOsGoalSchema.safeParse({ ...SAMPLE_GOAL, resume_reason: undefined }).success).toBe(
      false,
    );
    expect(WsEventSchema.safeParse(wsEvent).success).toBe(false);

    expect(PermissionModeSchema.safeParse("yolo").success).toBe(false);
    expect(AgentOsGoalSchema.safeParse({ ...SAMPLE_GOAL, state: "UNKNOWN" }).success).toBe(false);
  });

  it("calls frozen Agent OS HTTP endpoints with PATCH permission and transcript query params", async () => {
    const calls: { readonly url: string; readonly method: string; readonly body?: string }[] = [];
    vi.stubGlobal("fetch", async (raw: string, init: RequestInit) => {
      calls.push({ url: raw, method: init.method ?? "GET", body: init.body as string | undefined });
      if (raw.endsWith("/api/agent-os/presets")) return Response.json([]);
      if (raw.includes("/permission")) return Response.json(SAMPLE_GOAL);
      if (raw.includes("/transcript?")) return Response.json([makeTranscriptEvent(3, "ok")]);
      return Response.json(SAMPLE_GOAL);
    });

    const api = createAgentOsApi("http://127.0.0.1:18420");
    await api.listAgentOsPresets();
    await api.updateGoalPermission("ws-1", "goal-01", {
      permission_mode: "full_access",
      reasoning_effort: "xhigh",
    });
    const events = await api.listTranscriptAfter("ws-1", "goal-01", 2, 100);

    expect(events).toHaveLength(1);
    expect(calls[0]).toMatchObject({
      url: "http://127.0.0.1:18420/api/agent-os/presets",
      method: "GET",
    });
    expect(calls[1]).toMatchObject({
      url: "http://127.0.0.1:18420/api/workspaces/ws-1/goals/goal-01/permission",
      method: "PATCH",
    });
    expect(JSON.parse(calls[1]?.body ?? "{}")).toEqual({
      permission_mode: "full_access",
      reasoning_effort: "xhigh",
    });
    expect(calls[2]?.url).toContain("/goals/goal-01/transcript?after_seq=2&limit=100");
  });

  it("deduplicates, orders by seq, and passes contiguous after_seq on transcriptWs reconnect", async () => {
    vi.useFakeTimers();
    const merged = mergeTranscriptEvents(
      [makeTranscriptEvent(2, "second")],
      [
        makeTranscriptEvent(3, "third"),
        makeTranscriptEvent(2, "dup"),
        makeTranscriptEvent(1, "first"),
      ],
    );
    expect(merged.map((e) => e.seq)).toEqual([1, 2, 3]);
    expect(mergeTranscriptEvents(merged, [makeTranscriptEvent(2, "dup")])).toBe(merged);

    vi.stubGlobal("WebSocket", FakeWebSocket);
    vi.stubGlobal("fetch", async () => Response.json({ ticket: "tk-123", expires_in_secs: 60 }));

    const received: number[] = [];
    const handle = createTranscriptSocket({
      baseUrl: "http://127.0.0.1:18420",
      workspaceId: "ws-1",
      goalId: "goal-01",
      initialAfterSeq: 1,
      onEvent: (ev) => received.push(ev.seq),
    });

    await vi.advanceTimersByTimeAsync(10);
    expect(FakeWebSocket.instances).toHaveLength(1);
    const ws1 = FakeWebSocket.instances[0];
    expect(ws1?.url).toBe(
      "ws://127.0.0.1:18420/ws/transcript/ws-1/goal-01?after_seq=1&ticket=tk-123",
    );
    ws1?.open();

    // 乱序到达 seq=3 再到 seq=2，再收到重复 seq=2 和过期 seq=1
    ws1?.emitText(makeTranscriptEvent(3, "three"));
    expect(handle.getLastSeq()).toBe(1);
    ws1?.emitText(makeTranscriptEvent(2, "two"));
    expect(handle.getLastSeq()).toBe(3);
    ws1?.emitText(makeTranscriptEvent(2, "dup-two"));
    ws1?.emitText(makeTranscriptEvent(1, "stale-one"));
    expect(received).toEqual([3, 2]);

    // 断线重连后应携带 ?after_seq=3 续传
    ws1?.drop();
    await vi.advanceTimersByTimeAsync(600);
    expect(FakeWebSocket.instances).toHaveLength(2);
    const ws2 = FakeWebSocket.instances[1];
    expect(ws2?.url).toBe(
      "ws://127.0.0.1:18420/ws/transcript/ws-1/goal-01?after_seq=3&ticket=tk-123",
    );

    handle.dispose();
  });

  describe("useGlobalShortcuts and terminalFit passthrough", () => {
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
    });

    it("fires Ctrl+K, Ctrl+B, Ctrl+], Alt+1..3, Alt+A and passes them through xterm", async () => {
      const spies = {
        onCommandPalette: vi.fn(),
        onToggleSidebar: vi.fn(),
        onToggleInspector: vi.fn(),
        onSelectStageMode: vi.fn(),
        onFocusApproval: vi.fn(),
      };
      await act(async () => root.render(createElement(ShortcutHarness, { options: spies })));

      const chords = [
        new KeyboardEvent("keydown", { key: "k", ctrlKey: true, bubbles: true }),
        new KeyboardEvent("keydown", { key: "b", ctrlKey: true, bubbles: true }),
        new KeyboardEvent("keydown", {
          key: "]",
          code: "BracketRight",
          ctrlKey: true,
          bubbles: true,
        }),
        new KeyboardEvent("keydown", { key: "1", altKey: true, bubbles: true }),
        new KeyboardEvent("keydown", { key: "2", altKey: true, bubbles: true }),
        new KeyboardEvent("keydown", { key: "3", altKey: true, bubbles: true }),
        new KeyboardEvent("keydown", { key: "a", altKey: true, bubbles: true }),
      ];
      for (const ev of chords) {
        await act(async () => {
          window.dispatchEvent(ev);
        });
      }

      expect(spies.onCommandPalette).toHaveBeenCalledTimes(1);
      expect(spies.onToggleSidebar).toHaveBeenCalledTimes(1);
      expect(spies.onToggleInspector).toHaveBeenCalledTimes(1);
      expect(spies.onSelectStageMode.mock.calls.map((c) => c[0])).toEqual(["chat", "cli", "split"]);
      expect(spies.onFocusApproval).toHaveBeenCalledTimes(1);

      const holder: { fn: ((event: KeyboardEvent) => boolean) | null } = { fn: null };
      const fakeTerm = {
        attachCustomKeyEventHandler: (fn: (event: KeyboardEvent) => boolean) => {
          holder.fn = fn;
        },
        hasSelection: () => false,
      } as unknown as Terminal;
      attachSmartKeyHandler(fakeTerm, () => true);
      expect(holder.fn).not.toBeNull();
      for (const ev of chords) {
        expect(holder.fn?.(ev)).toBe(false);
      }
    });
  });
});
