// @vitest-environment happy-dom
import { act, createElement } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, describe, expect, it, vi } from "vitest";
import { emitAgentOsEvent, emitAgentOsSnapshot } from "../src/hooks/agentOsEventBus";
import { useGoalSession } from "../src/hooks/useGoalSession";
import { useProcessTree } from "../src/hooks/useProcessTree";
import { useWorkspaceControlSocket } from "../src/hooks/useWorkspaceControlSocket";
import { replayBufferedFrames } from "../src/services/workspaceControlProtocol";
import {
  createEventsSocket,
  createWorkspaceControlSocket,
  type WorkspaceControlSocketHandle,
} from "../src/services/wsClient";
import type { AgentOsGoal, AgentOsProcess, ProcessAsk, ReviewVerdict } from "../src/types/agentOs";
import {
  type AgentOsSnapshot,
  AgentOsSnapshotSchema,
  DecimalSeqSchema,
  type ResyncRequiredFrame,
  WorkspaceControlWsFrameSchema,
  type WorkspaceEventFrame,
} from "../src/types/agentOsControl";
import { type WsEvent, WsEventSchema } from "../src/types/protocol";

const BASE_URL = "http://127.0.0.1:18420";

class FakeWebSocket {
  static readonly CONNECTING = 0;
  static readonly OPEN = 1;
  static readonly CLOSING = 2;
  static readonly CLOSED = 3;
  static instances: FakeWebSocket[] = [];

  readyState = FakeWebSocket.CONNECTING;
  onopen: (() => void) | null = null;
  onmessage: ((ev: { readonly data: unknown }) => void) | null = null;
  onclose: ((ev: { readonly code: number; readonly reason: string }) => void) | null = null;
  onerror: (() => void) | null = null;
  closed = false;

  constructor(readonly url: string) {
    FakeWebSocket.instances.push(this);
  }

  open(): void {
    this.readyState = FakeWebSocket.OPEN;
    this.onopen?.();
  }

  emit(payload: unknown): void {
    const data = typeof payload === "string" ? payload : JSON.stringify(payload);
    this.onmessage?.({ data });
  }

  drop(code = 1006, reason = "network drop"): void {
    this.readyState = FakeWebSocket.CLOSED;
    this.onclose?.({ code, reason });
  }

  close(): void {
    this.closed = true;
    this.readyState = FakeWebSocket.CLOSED;
  }
}

function deferred<T>() {
  let resolve!: (value: T) => void;
  let reject!: (error: unknown) => void;
  const promise = new Promise<T>((done, fail) => {
    resolve = done;
    reject = fail;
  });
  return { promise, resolve, reject };
}

function makeGoal(wsId: string, goalId: string, updatedAt = "2026-12-15T00:01:00Z"): AgentOsGoal {
  return {
    goal_id: goalId,
    workspace_id: wsId,
    title: `Goal ${goalId}`,
    prompt: "run",
    state: "ACTIVE",
    permission_mode: "auto",
    isolation_mode: "worktree",
    generation: 1,
    model_name: null,
    reasoning_effort: null,
    reference_dirs: [],
    usage_limits: { tokens: null, cost: null },
    root_process_id: `proc-${goalId}`,
    source_goal_id: null,
    can_resume: false,
    resume_reason: null,
    created_at: "2026-12-15T00:00:00Z",
    updated_at: updatedAt,
  };
}

function makeProcess(goalId: string, processId: string): AgentOsProcess {
  return {
    process_id: processId,
    goal_id: goalId,
    parent_id: null,
    kind: "root",
    state: "RUNNING",
    isolation_mode: "worktree",
    context_mode: "persistent",
    cap_mask: 7,
    depth: 0,
    generation: 1,
    preset_id: "claude",
    model_name: null,
    reasoning_effort: null,
    worktree_path: null,
    snapshot_commit: null,
    exit_summary: null,
    created_at: "2026-12-15T00:00:00Z",
    updated_at: "2026-12-15T00:00:05Z",
  };
}

function makeAsk(goalId: string, askId: string): ProcessAsk {
  return {
    ask_id: askId,
    goal_id: goalId,
    from_process_id: "proc-worker",
    to_process_id: null,
    question: "Proceed?",
    answer: null,
    escalated_to_user: true,
    status: "OPEN",
    created_at: "2026-12-15T00:02:00Z",
    answered_at: null,
  };
}

function makeVerdict(goalId: string, verdictId: string): ReviewVerdict {
  return {
    verdict_id: verdictId,
    goal_id: goalId,
    reviewer_process_id: "proc-reviewer",
    target_process_id: null,
    status: "PASS",
    summary: "ok",
    findings: [],
    snapshot_commit: null,
    created_at: "2026-12-15T00:03:00Z",
  };
}

function makeSnapshot(
  wsId: string,
  epoch: string,
  watermark: string,
  extra: Partial<AgentOsSnapshot> = {},
): AgentOsSnapshot {
  return {
    workspace_id: wsId,
    epoch,
    watermark,
    pruned_through: "0",
    goals: [],
    processes: [],
    open_asks: [],
    verdicts: [],
    ...extra,
  };
}

function makeEventFrame(input: {
  readonly wsId: string;
  readonly epoch: string;
  readonly seq: string;
  readonly kind?:
    | "goal_updated"
    | "process_updated"
    | "process_reaped"
    | "process_ask_required"
    | "review_completed";
  readonly payload: unknown;
}) {
  return {
    type: "event",
    workspace_id: input.wsId,
    epoch: input.epoch,
    seq: input.seq,
    kind: input.kind ?? "goal_updated",
    payload_version: 1,
    created_at_ms: 1_700_000_000_000,
    payload: input.payload,
  };
}

function makeResyncFrame(input: {
  readonly wsId: string;
  readonly epoch: string;
  readonly highSeq: string;
  readonly reason:
    | "missing_cursor"
    | "epoch_mismatch"
    | "pruned"
    | "ahead_of_head"
    | "gap_detected"
    | "lagged";
  readonly prunedThrough?: string;
}): ResyncRequiredFrame {
  return {
    type: "resync_required",
    workspace_id: input.wsId,
    epoch: input.epoch,
    pruned_through: input.prunedThrough ?? "0",
    high_seq: input.highSeq,
    reason: input.reason,
  };
}

function installFetch(
  routes: Record<string, (init: RequestInit) => Response | Promise<Response>>,
): { readonly calls: string[] } {
  const calls: string[] = [];
  let ticket = 0;
  vi.stubGlobal("fetch", async (input: RequestInfo | URL, init: RequestInit = {}) => {
    const path = new URL(String(input)).pathname;
    calls.push(path);
    if (path === "/api/auth/ws-ticket") {
      ticket += 1;
      return Response.json({ ticket: `ticket-${ticket}`, expires_in_secs: 30 });
    }
    const route = routes[path];
    if (!route) throw new Error(`Unexpected fetch: ${path}`);
    return route(init);
  });
  return { calls };
}

function snapshotRoute(wsId: string, response: () => Response | Promise<Response>) {
  return { [`/api/workspaces/${wsId}/agent-os/snapshot`]: response };
}

async function settle(ms = 10): Promise<void> {
  await vi.advanceTimersByTimeAsync(ms);
}

function SwitchHarness({ workspaceId }: { readonly workspaceId: string }) {
  useWorkspaceControlSocket({ workspaceId, enabled: true, baseUrl: BASE_URL });
  return null;
}

function OwnershipHarness({ onConflict }: { readonly onConflict: (reason: string) => void }) {
  useWorkspaceControlSocket({
    workspaceId: "ws-1",
    enabled: true,
    baseUrl: BASE_URL,
    onOwnershipConflict: onConflict,
  });
  return null;
}

function CombinedHarness(props: {
  readonly sessionRef: { current: ReturnType<typeof useGoalSession> | null };
  readonly treeRef: { current: ReturnType<typeof useProcessTree> | null };
}) {
  props.sessionRef.current = useGoalSession({ workspaceId: "ws-1" });
  props.treeRef.current = useProcessTree({ workspaceId: "ws-1", goalId: "goal-a" });
  return null;
}

function startControl(
  wsId: string,
  callbacks: {
    readonly onEvent?: (frame: WorkspaceEventFrame) => void;
    readonly onSnapshot?: (snapshot: AgentOsSnapshot) => void;
    readonly onProtocolError?: (error: Error) => void;
    readonly onResyncRequired?: (frame: ResyncRequiredFrame) => void;
  } = {},
): WorkspaceControlSocketHandle {
  return createWorkspaceControlSocket({
    baseUrl: BASE_URL,
    workspaceId: wsId,
    onEvent: callbacks.onEvent ?? (() => {}),
    onSnapshot: callbacks.onSnapshot ?? (() => {}),
    onProtocolError: callbacks.onProtocolError,
    onResyncRequired: callbacks.onResyncRequired,
  });
}

describe("phase 2b workspace control plane WS client", () => {
  afterEach(() => {
    FakeWebSocket.instances = [];
    vi.useRealTimers();
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  it("validates decimal seq strings and strict control frames/snapshots", () => {
    for (const valid of ["0", "1", "9007199254740993", "9223372036854775807"]) {
      expect(DecimalSeqSchema.safeParse(valid).success).toBe(true);
    }
    for (const invalid of ["", "01", "-1", "1.0", " 1", "+1", "1e3", "abc"]) {
      expect(DecimalSeqSchema.safeParse(invalid).success).toBe(false);
    }

    const goal = makeGoal("ws-1", "goal-1");
    const validEvent = makeEventFrame({ wsId: "ws-1", epoch: "e-1", seq: "1", payload: goal });
    expect(WorkspaceControlWsFrameSchema.safeParse(validEvent).success).toBe(true);
    expect(WorkspaceControlWsFrameSchema.safeParse({ ...validEvent, seq: "bad" }).success).toBe(
      false,
    );
    expect(
      WorkspaceControlWsFrameSchema.safeParse({
        ...validEvent,
        seq: "0",
      }).success,
    ).toBe(false);
    expect(
      WorkspaceControlWsFrameSchema.safeParse({
        ...validEvent,
        payload_version: 0,
      }).success,
    ).toBe(false);
    expect(
      WorkspaceControlWsFrameSchema.safeParse({
        ...validEvent,
        created_at_ms: -1,
      }).success,
    ).toBe(false);
    expect(
      WorkspaceControlWsFrameSchema.safeParse({
        ...validEvent,
        kind: "process_updated",
      }).success,
    ).toBe(false);
    const validResync = makeResyncFrame({
      wsId: "ws-1",
      epoch: "e-1",
      highSeq: "10",
      reason: "pruned",
    });
    expect(WorkspaceControlWsFrameSchema.safeParse(validResync).success).toBe(true);
    expect(
      WorkspaceControlWsFrameSchema.safeParse({ ...validResync, high_seq: "01" }).success,
    ).toBe(false);
    expect(
      WorkspaceControlWsFrameSchema.safeParse({ ...validResync, reason: "unknown" }).success,
    ).toBe(false);

    const snapshot = makeSnapshot("ws-1", "e-1", "42");
    expect(AgentOsSnapshotSchema.safeParse(snapshot).success).toBe(true);
    expect(AgentOsSnapshotSchema.safeParse({ ...snapshot, watermark: "-1" }).success).toBe(false);
    expect(
      WsEventSchema.safeParse({
        type: "goal_updated",
        workspace_id: "ws-1",
        payload: goal,
      }).success,
    ).toBe(false);
  });

  it("establishes cursor from snapshot, applies contiguous frames with BigInt precision, and ignores duplicates", async () => {
    vi.useFakeTimers();
    vi.stubGlobal("WebSocket", FakeWebSocket);
    const snapshot = makeSnapshot("ws-1", "epoch-1", "9007199254740992");
    const { calls } = installFetch(snapshotRoute("ws-1", () => Response.json(snapshot)));
    const events: string[] = [];
    const snapshots: AgentOsSnapshot[] = [];
    const errors: Error[] = [];
    const handle = startControl("ws-1", {
      onEvent: (frame) => events.push(frame.seq),
      onSnapshot: (value) => snapshots.push(value),
      onProtocolError: (error) => errors.push(error),
    });

    await settle();
    expect(calls[0]).toBe("/api/workspaces/ws-1/agent-os/snapshot");
    expect(snapshots).toEqual([snapshot]);
    expect(FakeWebSocket.instances).toHaveLength(1);
    const ws = FakeWebSocket.instances[0];
    expect(ws?.url).toBe(
      "ws://127.0.0.1:18420/ws/events/ws-1?epoch=epoch-1&after_seq=9007199254740992&ticket=ticket-1",
    );
    ws?.open();
    expect(handle.getCursor()).toEqual({ epoch: "epoch-1", lastSeq: 9007199254740992n });
    expect(errors).toEqual([]);

    ws?.emit(
      makeEventFrame({
        wsId: "ws-1",
        epoch: "epoch-1",
        seq: "9007199254740993",
        payload: makeGoal("ws-1", "goal-1"),
      }),
    );
    expect(handle.getCursor()?.lastSeq).toBe(9007199254740993n);
    ws?.emit(
      makeEventFrame({
        wsId: "ws-1",
        epoch: "epoch-1",
        seq: "9007199254740993",
        payload: makeGoal("ws-1", "goal-1"),
      }),
    );
    ws?.emit(
      makeEventFrame({
        wsId: "ws-1",
        epoch: "epoch-1",
        seq: "9007199254740992",
        payload: makeGoal("ws-1", "goal-old"),
      }),
    );
    expect(events).toEqual(["9007199254740993"]);
    expect(handle.getCursor()?.lastSeq).toBe(9007199254740993n);

    ws?.emit(
      makeEventFrame({
        wsId: "ws-1",
        epoch: "epoch-1",
        seq: "9007199254740994",
        payload: makeGoal("ws-1", "goal-1"),
      }),
    );
    expect(handle.getCursor()?.lastSeq).toBe(9007199254740994n);
    expect(events).toEqual(["9007199254740993", "9007199254740994"]);

    ws?.drop(1006);
    await settle(600);
    expect(FakeWebSocket.instances).toHaveLength(2);
    expect(FakeWebSocket.instances[1]?.url).toBe(
      "ws://127.0.0.1:18420/ws/events/ws-1?epoch=epoch-1&after_seq=9007199254740994&ticket=ticket-2",
    );
    expect(errors).toEqual([]);
    handle.dispose();
  });

  it("never advances cursor on sequence gap and resyncs through snapshot watermark", async () => {
    vi.useFakeTimers();
    vi.stubGlobal("WebSocket", FakeWebSocket);
    const first = makeSnapshot("ws-1", "epoch-1", "5");
    const second = makeSnapshot("ws-1", "epoch-2", "10", {
      goals: [makeGoal("ws-1", "goal-new")],
    });
    let snapshotCalls = 0;
    installFetch(
      snapshotRoute("ws-1", () => {
        snapshotCalls += 1;
        return Response.json(snapshotCalls === 1 ? first : second);
      }),
    );
    const events: string[] = [];
    const errors: Error[] = [];
    const snapshots: AgentOsSnapshot[] = [];
    const handle = startControl("ws-1", {
      onEvent: (frame) => events.push(frame.seq),
      onSnapshot: (value) => snapshots.push(value),
      onProtocolError: (error) => errors.push(error),
    });

    await settle();
    const ws1 = FakeWebSocket.instances[0];
    ws1?.open();
    ws1?.emit(
      makeEventFrame({
        wsId: "ws-1",
        epoch: "epoch-1",
        seq: "6",
        payload: makeGoal("ws-1", "goal-6"),
      }),
    );
    expect(handle.getCursor()?.lastSeq).toBe(6n);
    ws1?.emit(
      makeEventFrame({
        wsId: "ws-1",
        epoch: "epoch-1",
        seq: "8",
        payload: makeGoal("ws-1", "goal-8"),
      }),
    );
    expect(errors.some((error) => error.message.includes("sequence gap"))).toBe(true);
    expect(handle.getCursor()?.lastSeq).toBe(6n);
    expect(events).toEqual(["6"]);
    await settle();
    expect(snapshotCalls).toBe(2);
    expect(snapshots.at(-1)).toEqual(second);
    expect(handle.getCursor()).toEqual({ epoch: "epoch-2", lastSeq: 10n });
    expect(FakeWebSocket.instances).toHaveLength(2);
    expect(FakeWebSocket.instances[1]?.url).toBe(
      "ws://127.0.0.1:18420/ws/events/ws-1?epoch=epoch-2&after_seq=10&ticket=ticket-2",
    );
    expect(ws1?.closed).toBe(true);
    handle.dispose();
  });

  it("reports bad JSON and bad Zod frames explicitly without advancing cursor and starts resync", async () => {
    vi.useFakeTimers();
    vi.stubGlobal("WebSocket", FakeWebSocket);
    for (const raw of [
      "{not-json",
      JSON.stringify(
        makeEventFrame({
          wsId: "ws-1",
          epoch: "epoch-1",
          seq: "01",
          payload: makeGoal("ws-1", "goal-1"),
        }),
      ),
    ]) {
      FakeWebSocket.instances = [];
      const snapshots = [makeSnapshot("ws-1", "epoch-1", "1")];
      let snapshotCalls = 0;
      installFetch(
        snapshotRoute("ws-1", () => {
          snapshotCalls += 1;
          return Response.json(snapshots[snapshotCalls - 1] ?? snapshots[0]);
        }),
      );
      const events: string[] = [];
      const errors: Error[] = [];
      const handle = startControl("ws-1", {
        onEvent: (frame) => events.push(frame.seq),
        onProtocolError: (error) => errors.push(error),
      });
      await settle();
      const ws = FakeWebSocket.instances[0];
      ws?.open();
      ws?.emit(raw);
      await settle();
      expect(errors).toHaveLength(1);
      expect(errors[0]?.message).toMatch(/invalid (JSON|Zod) control frame/);
      expect(handle.getCursor()?.lastSeq).toBe(1n);
      expect(events).toEqual([]);
      expect(snapshotCalls).toBe(2);
      handle.dispose();
    }
  });

  it("buffers frames during gap-triggered resync and replays only contiguous frames", async () => {
    vi.useFakeTimers();
    vi.stubGlobal("WebSocket", FakeWebSocket);
    const nextSnapshot = deferred<Response>();
    let snapshotCalls = 0;
    installFetch(
      snapshotRoute("ws-1", () => {
        snapshotCalls += 1;
        if (snapshotCalls === 1) {
          return Response.json(makeSnapshot("ws-1", "epoch-1", "1"));
        }
        return nextSnapshot.promise;
      }),
    );
    const events: string[] = [];
    const snapshots: AgentOsSnapshot[] = [];
    const handle = startControl("ws-1", {
      onEvent: (frame) => events.push(frame.seq),
      onSnapshot: (value) => snapshots.push(value),
    });
    await settle();
    const ws1 = FakeWebSocket.instances[0];
    ws1?.open();
    ws1?.emit(
      makeEventFrame({
        wsId: "ws-1",
        epoch: "epoch-1",
        seq: "3",
        payload: makeGoal("ws-1", "goal-3"),
      }),
    );
    await settle();
    expect(snapshotCalls).toBe(2);
    ws1?.emit(
      makeEventFrame({
        wsId: "ws-1",
        epoch: "epoch-2",
        seq: "11",
        payload: makeGoal("ws-1", "goal-11"),
      }),
    );
    ws1?.emit(
      makeEventFrame({
        wsId: "ws-1",
        epoch: "epoch-2",
        seq: "12",
        payload: makeGoal("ws-1", "goal-12"),
      }),
    );
    ws1?.emit(
      makeEventFrame({
        wsId: "ws-1",
        epoch: "epoch-2",
        seq: "14",
        payload: makeGoal("ws-1", "goal-14"),
      }),
    );
    expect(events).toEqual([]);
    nextSnapshot.resolve(Response.json(makeSnapshot("ws-1", "epoch-2", "10")));
    await settle();
    expect(snapshots.at(-1)).toEqual(makeSnapshot("ws-1", "epoch-2", "10"));
    expect(events).toEqual(["11", "12"]);
    expect(handle.getCursor()).toEqual({ epoch: "epoch-2", lastSeq: 12n });
    expect(ws1?.closed).toBe(true);
    expect(FakeWebSocket.instances[1]?.url).toBe(
      "ws://127.0.0.1:18420/ws/events/ws-1?epoch=epoch-2&after_seq=12&ticket=ticket-2",
    );
    handle.dispose();
  });

  it("reconnects from replayed cursor lastSeq instead of snapshot.watermark after gap resync", async () => {
    vi.useFakeTimers();
    vi.stubGlobal("WebSocket", FakeWebSocket);
    const snap2 = deferred<Response>();
    let snapshotCalls = 0;
    installFetch(
      snapshotRoute("ws-1", () => {
        snapshotCalls += 1;
        if (snapshotCalls === 1) return Response.json(makeSnapshot("ws-1", "ep-1", "10"));
        return snap2.promise;
      }),
    );
    const events: string[] = [];
    const handle = startControl("ws-1", {
      onEvent: (frame) => events.push(frame.seq),
    });
    await settle();
    const ws1 = FakeWebSocket.instances[0];
    ws1?.open();
    ws1?.emit(
      makeEventFrame({
        wsId: "ws-1",
        epoch: "ep-1",
        seq: "15",
        payload: makeGoal("ws-1", "goal-15"),
      }),
    );
    await settle();
    ws1?.emit(
      makeEventFrame({
        wsId: "ws-1",
        epoch: "ep-1",
        seq: "11",
        payload: makeGoal("ws-1", "goal-11"),
      }),
    );
    ws1?.emit(
      makeEventFrame({
        wsId: "ws-1",
        epoch: "ep-1",
        seq: "12",
        payload: makeGoal("ws-1", "goal-12"),
      }),
    );
    snap2.resolve(Response.json(makeSnapshot("ws-1", "ep-1", "10")));
    await settle();
    expect(events).toEqual(["11", "12"]);
    expect(handle.getCursor()).toEqual({ epoch: "ep-1", lastSeq: 12n });
    expect(FakeWebSocket.instances).toHaveLength(2);
    expect(FakeWebSocket.instances[1]?.url).toBe(
      "ws://127.0.0.1:18420/ws/events/ws-1?epoch=ep-1&after_seq=12&ticket=ticket-2",
    );
    handle.dispose();
  });

  it("ignores trailing resync_required already covered by the new snapshot during resync", async () => {
    vi.useFakeTimers();
    vi.stubGlobal("WebSocket", FakeWebSocket);
    const snap2 = deferred<Response>();
    let snapshotCalls = 0;
    installFetch(
      snapshotRoute("ws-1", () => {
        snapshotCalls += 1;
        if (snapshotCalls === 1) return Response.json(makeSnapshot("ws-1", "ep-1", "10"));
        return snap2.promise;
      }),
    );
    const handle = startControl("ws-1");
    await settle();
    const ws1 = FakeWebSocket.instances[0];
    ws1?.open();
    ws1?.emit(
      makeEventFrame({
        wsId: "ws-1",
        epoch: "ep-1",
        seq: "15",
        payload: makeGoal("ws-1", "goal-15"),
      }),
    );
    await settle();
    ws1?.emit(
      makeResyncFrame({
        wsId: "ws-1",
        epoch: "ep-1",
        highSeq: "20",
        prunedThrough: "12",
        reason: "pruned",
      }),
    );
    snap2.resolve(Response.json(makeSnapshot("ws-1", "ep-1", "20", { pruned_through: "12" })));
    await settle();
    expect(snapshotCalls).toBe(2);
    expect(handle.getCursor()).toEqual({ epoch: "ep-1", lastSeq: 20n });
    expect(FakeWebSocket.instances).toHaveLength(2);
    expect(FakeWebSocket.instances[1]?.url).toBe(
      "ws://127.0.0.1:18420/ws/events/ws-1?epoch=ep-1&after_seq=20&ticket=ticket-2",
    );
    handle.dispose();
  });

  it("detaches the old socket immediately when resync_required starts a resync", async () => {
    vi.useFakeTimers();
    vi.stubGlobal("WebSocket", FakeWebSocket);
    const snap2 = deferred<Response>();
    let snapshotCalls = 0;
    installFetch(
      snapshotRoute("ws-1", () => {
        snapshotCalls += 1;
        if (snapshotCalls === 1) return Response.json(makeSnapshot("ws-1", "ep-1", "1"));
        return snap2.promise;
      }),
    );
    const events: string[] = [];
    const handle = startControl("ws-1", {
      onEvent: (frame) => events.push(frame.seq),
    });
    await settle();
    const ws1 = FakeWebSocket.instances[0];
    ws1?.open();
    ws1?.emit(makeResyncFrame({ wsId: "ws-1", epoch: "ep-1", highSeq: "9", reason: "lagged" }));
    expect(ws1?.closed).toBe(true);
    ws1?.emit(
      makeEventFrame({
        wsId: "ws-1",
        epoch: "ep-2",
        seq: "11",
        payload: makeGoal("ws-1", "goal-11"),
      }),
    );
    snap2.resolve(Response.json(makeSnapshot("ws-1", "ep-2", "10")));
    await settle();
    expect(events).toEqual([]);
    expect(snapshotCalls).toBe(2);
    expect(handle.getCursor()).toEqual({ epoch: "ep-2", lastSeq: 10n });
    handle.dispose();
  });

  it("only treats buffered resync_required as uncovered for new epoch or pruned beyond cursor", () => {
    const snapshot = makeSnapshot("ws-1", "ep-1", "20", { pruned_through: "12" });
    const deps = { workspaceId: "ws-1", onEvent: () => {} };
    const covered = replayBufferedFrames(
      [
        makeResyncFrame({
          wsId: "ws-1",
          epoch: "ep-1",
          highSeq: "20",
          prunedThrough: "12",
          reason: "pruned",
        }),
      ],
      snapshot,
      deps,
    );
    expect(covered).toEqual({ outcome: "connect", cursor: { epoch: "ep-1", lastSeq: 20n } });

    const newEpoch = replayBufferedFrames(
      [
        makeResyncFrame({
          wsId: "ws-1",
          epoch: "ep-2",
          highSeq: "30",
          prunedThrough: "1",
          reason: "epoch_mismatch",
        }),
      ],
      snapshot,
      deps,
    );
    expect(newEpoch.outcome).toBe("resync");

    const prunedAhead = replayBufferedFrames(
      [
        makeResyncFrame({
          wsId: "ws-1",
          epoch: "ep-1",
          highSeq: "30",
          prunedThrough: "25",
          reason: "pruned",
        }),
      ],
      snapshot,
      deps,
    );
    expect(prunedAhead.outcome).toBe("resync");
  });

  it("forwards WebSocket 1008 parent_pid ownership conflicts from the hook", async () => {
    vi.useFakeTimers();
    vi.stubGlobal("WebSocket", FakeWebSocket);
    vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true);
    installFetch(snapshotRoute("ws-1", () => Response.json(makeSnapshot("ws-1", "epoch-1", "1"))));
    const conflicts: string[] = [];
    const root = createRoot(document.createElement("div"));
    try {
      await act(async () =>
        root.render(
          createElement(OwnershipHarness, { onConflict: (reason) => conflicts.push(reason) }),
        ),
      );
      await act(async () => settle());
      const ws = FakeWebSocket.instances[0];
      await act(async () => {
        ws?.open();
        ws?.drop(1008, "parent_pid mismatch");
      });
      expect(conflicts).toEqual(["parent_pid mismatch"]);
      expect(ws?.closed).toBe(false);
    } finally {
      await act(async () => root.unmount());
    }
  });

  it.each([
    "missing_cursor",
    "epoch_mismatch",
    "pruned",
    "ahead_of_head",
    "gap_detected",
    "lagged",
  ] as const)(
    "resync_required(%s) fetches snapshot and resubscribes from snapshot.watermark not high_seq",
    async (reason) => {
      vi.useFakeTimers();
      vi.stubGlobal("WebSocket", FakeWebSocket);
      const first = makeSnapshot("ws-1", "epoch-1", "2");
      const second = makeSnapshot("ws-1", "epoch-2", "7", {
        goals: [makeGoal("ws-1", "goal-snap")],
      });
      let snapshotCalls = 0;
      installFetch(
        snapshotRoute("ws-1", () => {
          snapshotCalls += 1;
          return Response.json(snapshotCalls === 1 ? first : second);
        }),
      );
      const snapshots: AgentOsSnapshot[] = [];
      const resyncReasons: string[] = [];
      const handle = startControl("ws-1", {
        onSnapshot: (value) => snapshots.push(value),
        onResyncRequired: (frame) => resyncReasons.push(frame.reason),
      });
      await settle();
      const ws1 = FakeWebSocket.instances[0];
      ws1?.open();
      ws1?.emit(makeResyncFrame({ wsId: "ws-1", epoch: "epoch-1", highSeq: "99", reason }));
      await settle();
      expect(resyncReasons).toEqual([reason]);
      expect(snapshotCalls).toBe(2);
      expect(snapshots).toEqual([first, second]);
      expect(handle.getCursor()).toEqual({ epoch: "epoch-2", lastSeq: 7n });
      expect(FakeWebSocket.instances).toHaveLength(2);
      expect(FakeWebSocket.instances[1]?.url).toBe(
        "ws://127.0.0.1:18420/ws/events/ws-1?epoch=epoch-2&after_seq=7&ticket=ticket-2",
      );
      handle.dispose();
    },
  );

  it("resyncs when an event frame epoch mismatches the active cursor", async () => {
    vi.useFakeTimers();
    vi.stubGlobal("WebSocket", FakeWebSocket);
    let snapshotCalls = 0;
    installFetch(
      snapshotRoute("ws-1", () => {
        snapshotCalls += 1;
        return Response.json(
          snapshotCalls === 1
            ? makeSnapshot("ws-1", "epoch-1", "1")
            : makeSnapshot("ws-1", "epoch-2", "3"),
        );
      }),
    );
    const events: string[] = [];
    const handle = startControl("ws-1", {
      onEvent: (frame) => events.push(frame.seq),
    });
    await settle();
    const ws1 = FakeWebSocket.instances[0];
    ws1?.open();
    ws1?.emit(
      makeEventFrame({
        wsId: "ws-1",
        epoch: "epoch-other",
        seq: "2",
        payload: makeGoal("ws-1", "goal-1"),
      }),
    );
    await settle();
    expect(events).toEqual([]);
    expect(snapshotCalls).toBe(2);
    expect(handle.getCursor()).toEqual({ epoch: "epoch-2", lastSeq: 3n });
    expect(FakeWebSocket.instances[1]?.url).toContain("epoch=epoch-2&after_seq=3");
    handle.dispose();
  });

  it("keeps independent cursors across workspace switches and drops stale snapshots/frames", async () => {
    vi.useFakeTimers();
    vi.stubGlobal("WebSocket", FakeWebSocket);
    vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true);
    const snapA = deferred<Response>();
    const snapB = deferred<Response>();
    let snapshotCalls = 0;
    installFetch({
      "/api/workspaces/ws-A/agent-os/snapshot": () => {
        snapshotCalls += 1;
        return snapA.promise;
      },
      "/api/workspaces/ws-B/agent-os/snapshot": () => {
        snapshotCalls += 1;
        return snapB.promise;
      },
    });
    const seenSnapshots: string[] = [];
    const seenEvents: string[] = [];
    const { subscribeAgentOsEvent } = await import("../src/hooks/agentOsEventBus");
    const unsubscribe = subscribeAgentOsEvent((update) => {
      if (update.type === "snapshot") seenSnapshots.push(update.snapshot.workspace_id);
      else seenEvents.push(`${update.event.workspace_id}:${update.event.seq}`);
    });
    const root = createRoot(document.createElement("div"));
    try {
      await act(async () => root.render(createElement(SwitchHarness, { workspaceId: "ws-A" })));
      await act(async () => settle());
      expect(snapshotCalls).toBe(1);
      expect(FakeWebSocket.instances).toHaveLength(0);

      await act(async () => root.render(createElement(SwitchHarness, { workspaceId: "ws-B" })));
      await act(async () => settle());
      expect(snapshotCalls).toBe(2);

      await act(async () => {
        snapB.resolve(Response.json(makeSnapshot("ws-B", "epoch-B", "2")));
        await settle();
      });
      expect(seenSnapshots).toEqual(["ws-B"]);
      expect(FakeWebSocket.instances).toHaveLength(1);
      expect(FakeWebSocket.instances[0]?.url).toContain(
        "/ws/events/ws-B?epoch=epoch-B&after_seq=2",
      );

      FakeWebSocket.instances[0]?.open();
      FakeWebSocket.instances[0]?.emit(
        makeEventFrame({
          wsId: "ws-B",
          epoch: "epoch-B",
          seq: "3",
          payload: makeGoal("ws-B", "goal-B"),
        }),
      );
      expect(seenEvents).toEqual(["ws-B:3"]);

      await act(async () => {
        snapA.resolve(Response.json(makeSnapshot("ws-A", "epoch-A", "9")));
        await settle();
      });
      expect(seenSnapshots).toEqual(["ws-B"]);
      expect(FakeWebSocket.instances).toHaveLength(1);
      expect(seenEvents).toEqual(["ws-B:3"]);
    } finally {
      unsubscribe();
      await act(async () => root.unmount());
    }

    // Connected ws-A socket closes on switch and late frames are ignored.
    FakeWebSocket.instances = [];
    const secondDeferreds = { a: deferred<Response>(), b: deferred<Response>() };
    installFetch({
      "/api/workspaces/ws-A/agent-os/snapshot": () => secondDeferreds.a.promise,
      "/api/workspaces/ws-B/agent-os/snapshot": () => secondDeferreds.b.promise,
    });
    const events: string[] = [];
    const unsub2 = subscribeAgentOsEvent((update) => {
      if (update.type === "event") events.push(`${update.event.workspace_id}:${update.event.seq}`);
    });
    const root2 = createRoot(document.createElement("div"));
    try {
      await act(async () => root2.render(createElement(SwitchHarness, { workspaceId: "ws-A" })));
      await act(async () => {
        secondDeferreds.a.resolve(Response.json(makeSnapshot("ws-A", "epoch-A", "1")));
        await settle();
      });
      const wsA = FakeWebSocket.instances[0];
      wsA?.open();
      wsA?.emit(
        makeEventFrame({
          wsId: "ws-A",
          epoch: "epoch-A",
          seq: "2",
          payload: makeGoal("ws-A", "goal-A"),
        }),
      );
      expect(events).toEqual(["ws-A:2"]);

      await act(async () => root2.render(createElement(SwitchHarness, { workspaceId: "ws-B" })));
      await act(async () => settle());
      expect(wsA?.closed).toBe(true);
      wsA?.emit(
        makeEventFrame({
          wsId: "ws-A",
          epoch: "epoch-A",
          seq: "3",
          payload: makeGoal("ws-A", "goal-A"),
        }),
      );
      expect(events).toEqual(["ws-A:2"]);

      await act(async () => {
        secondDeferreds.b.resolve(Response.json(makeSnapshot("ws-B", "epoch-B", "4")));
        await settle();
      });
      expect(FakeWebSocket.instances[1]?.url).toContain(
        "/ws/events/ws-B?epoch=epoch-B&after_seq=4",
      );
      expect(events).toEqual(["ws-A:2"]);
    } finally {
      unsub2();
      await act(async () => root2.unmount());
    }
  });

  it("atomically replaces goal/process/ask/verdict state on snapshot and clears stale entries", async () => {
    vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true);
    const goalA = makeGoal("ws-1", "goal-a", "2026-12-15T00:02:00Z");
    const goalB = makeGoal("ws-1", "goal-b", "2026-12-15T00:01:00Z");
    const procA = makeProcess("goal-a", "proc-a");
    const askA = makeAsk("goal-a", "ask-a");
    const verdictA = makeVerdict("goal-a", "verdict-a");
    const routes: Record<string, () => Response> = {
      "/api/agent-os/presets": () => Response.json([]),
      "/api/workspaces/ws-1/skills": () => Response.json({ version: 1, skills: [] }),
      "/api/workspaces/ws-1/goals": () => Response.json([goalA, goalB]),
      "/api/workspaces/ws-1/goals/goal-a/processes": () => Response.json([procA]),
      "/api/workspaces/ws-1/goals/goal-a/asks": () => Response.json([askA]),
      "/api/workspaces/ws-1/goals/goal-a/verdicts": () => Response.json([verdictA]),
    };
    vi.stubGlobal("fetch", async (raw: string) => {
      const path = new URL(raw).pathname;
      return routes[path]?.() ?? Response.json([]);
    });

    const sessionRef: { current: ReturnType<typeof useGoalSession> | null } = { current: null };
    const treeRef: { current: ReturnType<typeof useProcessTree> | null } = { current: null };
    const root: Root = createRoot(document.createElement("div"));
    try {
      await act(async () => root.render(createElement(CombinedHarness, { sessionRef, treeRef })));
      await vi.waitFor(() =>
        expect(sessionRef.current?.goals.map((goal) => goal.goal_id).sort()).toEqual([
          "goal-a",
          "goal-b",
        ]),
      );
      await vi.waitFor(() =>
        expect(treeRef.current?.processes.map((p) => p.process_id)).toEqual(["proc-a"]),
      );

      const snapGoal = makeGoal("ws-1", "goal-snap", "2026-12-15T00:03:00Z");
      const snapProc = makeProcess("goal-a", "proc-snap");
      const otherGoalProc = makeProcess("goal-other", "proc-other");
      const snapAsk = makeAsk("goal-a", "ask-snap");
      const snapVerdict = makeVerdict("goal-a", "verdict-snap");
      await act(async () => {
        const stale = [sessionRef.current?.refreshGoals(), treeRef.current?.refresh()];
        emitAgentOsSnapshot(
          makeSnapshot("ws-1", "epoch-1", "5", {
            goals: [snapGoal],
            processes: [snapProc, otherGoalProc],
            open_asks: [snapAsk],
            verdicts: [snapVerdict],
          }),
        );
        await Promise.all(stale);
      });
      expect(sessionRef.current?.goals.map((goal) => goal.goal_id)).toEqual(["goal-snap"]);
      expect(treeRef.current?.processes.map((p) => p.process_id)).toEqual(["proc-snap"]);
      expect(treeRef.current?.asks.map((a) => a.ask_id)).toEqual(["ask-snap"]);
      expect(treeRef.current?.verdicts.map((v) => v.verdict_id)).toEqual(["verdict-snap"]);

      await act(async () => {
        const liveEvent: WorkspaceEventFrame = {
          type: "event",
          workspace_id: "ws-1",
          epoch: "epoch-1",
          seq: "6",
          kind: "process_updated",
          payload_version: 1,
          created_at_ms: 1_700_000_000_000,
          payload: makeProcess("goal-a", "proc-live"),
        };
        emitAgentOsEvent(liveEvent);
      });
      expect(treeRef.current?.processes.map((p) => p.process_id)).toEqual([
        "proc-snap",
        "proc-live",
      ]);

      await act(async () => {
        emitAgentOsSnapshot(makeSnapshot("ws-other", "epoch-x", "1", { goals: [goalA] }));
      });
      expect(sessionRef.current?.goals.map((goal) => goal.goal_id)).toEqual(["goal-snap"]);
    } finally {
      await act(async () => root.unmount());
    }
  });

  it("triggers legacy refresh callback on /ws/events 4001/1013 Lagged closes and rejects old Agent OS frames", async () => {
    vi.useFakeTimers();
    vi.stubGlobal("WebSocket", FakeWebSocket);
    let ticket = 0;
    vi.stubGlobal("fetch", async (input: RequestInfo | URL) => {
      const path = new URL(String(input)).pathname;
      if (path === "/api/auth/ws-ticket") {
        ticket += 1;
        return Response.json({ ticket: `legacy-${ticket}`, expires_in_secs: 30 });
      }
      throw new Error(`Unexpected fetch: ${path}`);
    });
    const events: WsEvent[] = [];
    const lagged = vi.fn();
    const reconnects = vi.fn();
    const decodeErrors: Error[] = [];
    const handle = createEventsSocket({
      baseUrl: BASE_URL,
      onEvent: (event) => events.push(event),
      onLagged: lagged,
      onReconnect: reconnects,
      onDecodeError: (error) => decodeErrors.push(error),
    });
    await settle();
    const ws1 = FakeWebSocket.instances[0];
    ws1?.open();
    ws1?.emit({ type: "task_deleted", workspace_id: "ws-1", payload: { task_id: "task-1" } });
    expect(events).toHaveLength(1);
    ws1?.emit({
      type: "goal_updated",
      workspace_id: "ws-1",
      payload: makeGoal("ws-1", "goal-1"),
    });
    expect(events).toHaveLength(1);
    expect(decodeErrors).toHaveLength(1);
    expect(decodeErrors[0]?.message).toContain("invalid legacy events Zod frame");

    ws1?.drop(4001, "lagged");
    expect(lagged).toHaveBeenCalledTimes(1);
    await settle(600);
    expect(FakeWebSocket.instances).toHaveLength(2);
    expect(FakeWebSocket.instances[1]?.url).toBe("ws://127.0.0.1:18420/ws/events?ticket=legacy-2");
    FakeWebSocket.instances[1]?.open();
    expect(reconnects).toHaveBeenCalledTimes(1);

    FakeWebSocket.instances[1]?.drop(1013, "try again later");
    expect(lagged).toHaveBeenCalledTimes(2);
    expect(decodeErrors[0]?.message).toContain("invalid legacy events Zod frame");
    handle.dispose();
  });
});
