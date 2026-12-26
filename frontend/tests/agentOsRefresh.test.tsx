// @vitest-environment happy-dom
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { emitAgentOsEvent, emitAgentOsSnapshot } from "../src/hooks/agentOsEventBus";
import { useGoalSession } from "../src/hooks/useGoalSession";
import { useProcessTree } from "../src/hooks/useProcessTree";
import { useWorkspaceControlSocket } from "../src/hooks/useWorkspaceControlSocket";
import {
  AgentOsSnapshotSchema,
  WorkspaceControlWsFrameSchema,
  type WorkspaceEventFrame,
} from "../src/types/agentOsControl";
import {
  deferred,
  makeAsk,
  makeEventFrame,
  makeGoal,
  makeProcess,
  makeSnapshot,
  makeVerdict,
} from "./workspaceControlFixtures";

const ws = "ws-1";
const first = makeGoal(ws, "goal-a", "2026-12-15T00:02:00Z");
const second = makeGoal(ws, "goal-b");
const goalsPath = "/api/workspaces/ws-1/goals";
const firstPath = `${goalsPath}/goal-a`;
const requests = new Map<string, () => Promise<Response>>();
let root: Root;
let session: ReturnType<typeof useGoalSession>;
let tree: ReturnType<typeof useProcessTree>;

function Harness({
  workspaceId = ws,
  control = false,
}: {
  workspaceId?: string;
  control?: boolean;
}) {
  session = useGoalSession({ workspaceId });
  tree = useProcessTree({ workspaceId, goalId: session.activeGoalId });
  useWorkspaceControlSocket({ workspaceId, enabled: control, baseUrl: "http://127.0.0.1:18420" });
  return null;
}

function delay(path: string) {
  const response = deferred<Response>();
  const read = vi.fn(() => response.promise);
  requests.set(path, read);
  return {
    read,
    finish: (rows: unknown) => response.resolve(Response.json(rows)),
    fail: () => response.resolve(new Response(null, { status: 500 })),
  };
}

function emit(
  seq: bigint,
  kind: WorkspaceEventFrame["kind"],
  payload: unknown,
  wsId = ws,
  epoch = "epoch-1",
) {
  const frame = WorkspaceControlWsFrameSchema.parse(
    makeEventFrame({ wsId, epoch, seq: String(seq), kind, payload }),
  );
  if (frame.type !== "event") throw new Error("Expected a control event");
  emitAgentOsEvent(frame);
}

beforeEach(async () => {
  vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true);
  vi.stubGlobal(
    "WebSocket",
    class {
      close() {}
    },
  );
  vi.stubGlobal("fetch", async (raw: string) => {
    const path = new URL(raw).pathname;
    const request = requests.get(path);
    if (request) return request();
    if (path === goalsPath) return Response.json([first, second]);
    if (path.endsWith("/goals")) return Response.json([makeGoal("ws-2", "goal-c")]);
    if (path.endsWith("/skills")) return Response.json({ version: 1, skills: [] });
    if (path.endsWith("/ws-ticket")) return Response.json({ ticket: "once", expires_in_secs: 30 });
    return Response.json([]);
  });
  root = createRoot(document.createElement("div"));
  await act(async () => root.render(<Harness />));
  expect(session.activeGoalId).toBe(first.goal_id);
});

afterEach(async () => {
  await act(async () => root.unmount());
  requests.clear();
  vi.unstubAllGlobals();
});

it("keeps seq 9 COMPLETED across a goal switch and the late REST response after watermark 8", async () => {
  const old = makeProcess(second.goal_id, "proc-b");
  const worker = makeProcess(second.goal_id, "worker");
  const done = { ...old, state: "COMPLETED" };
  await act(async () => {
    const snapshot = makeSnapshot(ws, "epoch-1", "8", { goals: [first, second], processes: [old] });
    emitAgentOsSnapshot(AgentOsSnapshotSchema.parse(snapshot));
  });
  const list = delay(`${goalsPath}/goal-b/processes`);
  await act(async () => session.selectGoal(second.goal_id));
  expect(list.read).toHaveBeenCalledTimes(1);
  await act(async () => emit(9n, "process_updated", done));
  expect(tree.processes).toEqual([done]);
  await act(async () => list.finish([old, worker]));
  expect(tree.processes).toEqual([done, worker]);
  await act(async () => emit(10n, "process_reaped", { ...done, state: "REAPED" }));
  expect(tree.processes[0]?.state).toBe("REAPED");
});

it("keeps the workspace watermark across goal switches and ignores old epochs and duplicates", async () => {
  const baseline = 9007199254740992n;
  const old = makeProcess(second.goal_id, "proc-b");
  const done = { ...old, state: "COMPLETED" };
  await act(async () => {
    emitAgentOsSnapshot(makeSnapshot(ws, "epoch-1", String(baseline), { goals: [first, second] }));
  });
  const list = delay(`${goalsPath}/goal-b/processes`);
  await act(async () => session.selectGoal(second.goal_id));
  await act(async () => {
    emit(baseline, "process_updated", old);
    emit(baseline + 1n, "process_updated", old, ws, "stale");
  });
  expect(tree.processes).toEqual([]);
  await act(async () => {
    emit(baseline + 1n, "process_updated", done);
    emit(baseline + 1n, "process_updated", old);
    list.finish([old]);
  });
  expect(tree.processes).toEqual([done]);
});

it.each(["ANSWERED", "CANCELLED"])(
  "keeps an Ask marked %s out of the open-only list",
  async (status) => {
    const ask = makeAsk(first.goal_id, "ask-1");
    const other = makeAsk(first.goal_id, "ask-2");
    const list = delay(`${firstPath}/asks`);
    const refresh = tree.refresh();
    await act(async () => emit(1n, "process_ask_required", ask));
    expect(tree.asks).toEqual([ask]);
    await act(async () => emit(2n, "process_ask_required", { ...ask, status }));
    expect(tree.asks).toEqual([]);
    await act(async () => {
      list.finish([ask, other]);
      await refresh;
    });
    expect(tree.asks).toEqual([other]);
  },
);

it("merges both replaced and new verdicts in sequence order above the safe integer limit", async () => {
  const old = makeVerdict(first.goal_id, "review-1");
  const latest = { ...old, status: "NEEDS_FIX" };
  const extra = makeVerdict(first.goal_id, "review-2");
  const list = delay(`${firstPath}/verdicts`);
  await act(async () => {
    const refresh = tree.refresh();
    emit(9007199254740992n, "review_completed", old);
    emit(9007199254740993n, "review_completed", latest);
    emit(9007199254740994n, "review_completed", extra);
    emit(9007199254740995n, "review_completed", makeVerdict(second.goal_id, "foreign"));
    emit(9007199254740996n, "review_completed", old, "ws-2");
    list.finish([old]);
    await refresh;
  });
  expect(tree.verdicts).toEqual([latest, extra]);
});

it("merges goal events before sorting the REST list and deriving the active detail", async () => {
  const done = { ...first, state: "COMPLETED" };
  const added = makeGoal(ws, "goal-new", "2026-12-15T00:03:00Z");
  const list = delay(goalsPath);
  const refresh = session.refreshGoals();
  await act(async () => {
    emit(1n, "goal_updated", { ...first, state: "REVIEWING" });
    emit(2n, "goal_updated", done);
    emit(3n, "goal_updated", added);
  });
  expect(session.activeGoal).toEqual(done);
  await act(async () => {
    list.finish([second, first]);
    await refresh;
  });
  expect(session.activeGoal).toEqual(done);
  expect(session.goals).toEqual([added, done, second]);
});

it("replays interleaved updates in sequence order when the final timestamps tie", async () => {
  const list = delay(goalsPath);
  const refresh = session.refreshGoals();
  const updated_at = "2026-12-15T00:03:00Z";
  const a = { ...first, updated_at, state: "COMPLETED" };
  const b = { ...second, updated_at, state: "COMPLETED" };
  const proc = makeProcess(first.goal_id, "root");
  const child = makeProcess(first.goal_id, "child");
  const processes = delay(`${firstPath}/processes`);
  const loading = tree.refresh();
  await act(async () => {
    emit(1n, "goal_updated", { ...second, state: "REVIEWING" });
    emit(2n, "process_updated", proc);
    emit(3n, "goal_updated", a);
    emit(4n, "process_updated", child);
    emit(5n, "goal_updated", b);
    emit(6n, "process_reaped", { ...proc, state: "REAPED" });
  });
  expect(session.goals).toEqual([a, b]);
  const live = [{ ...proc, state: "REAPED" }, child];
  expect(tree.processes).toEqual(live);
  await act(async () => {
    list.finish([first, second]);
    processes.finish([]);
    await Promise.all([refresh, loading]);
  });
  expect(session.goals).toEqual([a, b]);
  expect(tree.processes).toEqual(live);
});

it("selects the updated goal on first load while preserving an explicitly opened draft", async () => {
  const initial = makeGoal("ws-2", "goal-c");
  const done = { ...initial, state: "COMPLETED" };
  const list = delay("/api/workspaces/ws-2/goals");
  await act(async () => root.render(<Harness workspaceId="ws-2" />));
  await act(async () => emit(1n, "goal_updated", done, "ws-2"));
  await act(async () => list.finish([initial]));
  expect(session.goals).toEqual([done]);
  expect(session.activeGoal).toEqual(done);
  await act(async () => session.startNewChat());
  await act(async () => emit(2n, "goal_updated", { ...done, title: "renamed" }, "ws-2"));
  expect(session.activeGoalId).toBeNull();
});

it("discards in-flight lists and their queued events when a snapshot replaces the scope", async () => {
  const goals = delay(goalsPath);
  const processes = delay(`${firstPath}/processes`);
  const active = { ...first, title: "snapshot" };
  const proc = makeProcess(first.goal_id, "snapshot");
  await act(async () => {
    const loading = Promise.all([session.refreshGoals(), tree.refresh()]);
    emit(9n, "process_updated", makeProcess(first.goal_id, "old"));
    emit(10n, "goal_updated", second);
    emitAgentOsSnapshot(makeSnapshot(ws, "epoch-2", "1", { goals: [active], processes: [proc] }));
    goals.finish([second]);
    processes.finish([]);
    await loading;
  });
  expect(session.goals).toEqual([active]);
  expect(tree.processes).toEqual([proc]);
});

it("ignores old requests when the selected goal and then the workspace change", async () => {
  const processes = delay(`${firstPath}/processes`);
  const goals = delay(goalsPath);
  const treeLoad = tree.refresh();
  const goalLoad = session.refreshGoals();
  await act(async () => session.selectGoal(second.goal_id));
  await act(async () => {
    processes.finish([makeProcess(first.goal_id, "stale")]);
    await treeLoad;
  });
  expect(tree.processes).toEqual([]);
  await act(async () => root.render(<Harness workspaceId="ws-2" />));
  await act(async () => {
    goals.finish([first]);
    await goalLoad;
  });
  expect(session.activeGoalId).toBe("goal-c");
});

it("discards a goal list started before selecting a goal missing from the response", async () => {
  const goals = delay(goalsPath);
  const loading = session.refreshGoals();
  await act(async () => session.selectGoal(second.goal_id));
  await act(async () => {
    goals.finish([first]);
    await loading;
  });
  expect(session.activeGoal).toEqual(second);
  expect(session.goals).toEqual([first, second]);
});

it("does not let an older parallel refresh consume the newest list's changes", async () => {
  const proc = makeProcess(first.goal_id, "proc-a");
  const older = delay(`${firstPath}/processes`);
  const stale = tree.refresh();
  const newer = delay(`${firstPath}/processes`);
  const latest = tree.refresh();
  await act(async () => {
    emit(1n, "process_updated", { ...proc, state: "PAUSED" });
    older.finish([proc]);
    await stale;
  });
  expect(tree.processes[0]?.state).toBe("PAUSED");
  await act(async () => {
    emit(2n, "process_reaped", { ...proc, state: "REAPED" });
    newer.finish([proc]);
    await latest;
  });
  expect(tree.processes[0]?.state).toBe("REAPED");
});

it("keeps a local Ask reply even when the open-only list settles before the WS echo", async () => {
  const ask = makeAsk(first.goal_id, "ask-1");
  await act(async () => emit(1n, "process_ask_required", ask));
  const list = delay(`${firstPath}/asks`);
  const reply = delay("/api/workspaces/ws-1/asks/ask-1/reply");
  const refresh = tree.refresh();
  await act(async () => {
    const result = tree.replyAsk(ask.ask_id, "yes");
    reply.finish({ ...ask, answer: "yes", status: "ANSWERED" });
    await result;
  });
  expect(tree.asks).toEqual([]);
  await act(async () => {
    list.finish([ask]);
    await refresh;
  });
  expect(tree.asks).toEqual([]);
});

it("keeps newer process and goal details when action responses arrive late", async () => {
  const proc = makeProcess(first.goal_id, "proc-a");
  const pause = delay("/api/workspaces/ws-1/processes/proc-a/pause");
  const message = delay(`${firstPath}/message`);
  await act(async () => {
    const actions = Promise.all([
      tree.pauseProcess(proc.process_id),
      session.sendGoalMessage("go"),
    ]);
    emit(1n, "process_updated", { ...proc, state: "COMPLETED" });
    emit(2n, "goal_updated", { ...first, state: "COMPLETED" });
    pause.finish({ ...proc, state: "PAUSED" });
    message.finish(first);
    await actions;
  });
  expect(tree.processes[0]?.state).toBe("COMPLETED");
  expect(session.activeGoal?.state).toBe("COMPLETED");
});

it("keeps a same-goal snapshot and its replay when earlier actions succeed", async () => {
  const proc = makeProcess(first.goal_id, "proc-a");
  const latest = { ...first, title: "snapshot" };
  const pause = delay("/api/workspaces/ws-1/processes/proc-a/pause");
  const message = delay(`${firstPath}/message`);
  await act(async () => {
    const sending = session.sendGoalMessage("go");
    const pausing = tree.pauseProcess(proc.process_id);
    emitAgentOsSnapshot(makeSnapshot(ws, "epoch-1", "8", { goals: [latest], processes: [proc] }));
    emit(9n, "process_updated", { ...proc, state: "COMPLETED" });
    message.finish(first);
    pause.finish({ ...proc, state: "PAUSED" });
    expect(await sending).toEqual(first);
    await pausing;
  });
  expect(session.activeGoal).toEqual(latest);
  expect(session.submitting).toBe(false);
  expect(tree.processes[0]?.state).toBe("COMPLETED");
});

it("does not let a late Ask reply remove a newer control update", async () => {
  const ask = makeAsk(first.goal_id, "ask-1");
  const latest = { ...ask, question: "Updated question" };
  const reply = delay("/api/workspaces/ws-1/asks/ask-1/reply");
  await act(async () => emit(1n, "process_ask_required", ask));
  await act(async () => {
    const pending = tree.replyAsk(ask.ask_id, "yes");
    emit(2n, "process_ask_required", latest);
    reply.finish({ ...ask, answer: "yes", status: "ANSWERED" });
    await pending;
  });
  expect(tree.asks).toEqual([latest]);
});

it.each(["same goal", "other goal", "other workspace"])(
  "scopes process failures after a snapshot to the %s",
  async (target) => {
    const pause = delay("/api/workspaces/ws-1/processes/proc-a/pause");
    let pending: ReturnType<typeof tree.pauseProcess>;
    await act(async () => {
      pending = tree.pauseProcess("proc-a");
    });
    expect(tree.busyProcessIds.has("proc-a")).toBe(true);
    await act(async () => {
      const goals = target === "other goal" ? [second] : [first];
      emitAgentOsSnapshot(makeSnapshot(ws, "epoch-1", "8", { goals }));
    });
    if (target === "other workspace") {
      await act(async () => root.render(<Harness workspaceId="ws-2" />));
      expect(session.activeGoalId).toBe("goal-c");
    } else {
      expect(session.activeGoalId).toBe(target === "same goal" ? first.goal_id : second.goal_id);
    }
    await act(async () => {
      pause.fail();
      expect(await pending).toBeNull();
    });
    expect(tree.busyProcessIds.size).toBe(0);
    expect(tree.processError).toBe(target === "same goal" ? "HTTP 500" : null);
  },
);

it("keeps the newly selected goal's snapshot and synchronous replay if REST fails", async () => {
  const old = makeProcess(second.goal_id, "proc-b");
  const done = { ...old, state: "COMPLETED" };
  const ask = makeAsk(second.goal_id, "ask-b");
  const verdict = makeVerdict(second.goal_id, "review-b");
  for (const path of ["processes", "asks", "verdicts"]) {
    requests.set(`${goalsPath}/goal-b/${path}`, async () => new Response(null, { status: 500 }));
  }
  const snapshot = makeSnapshot(ws, "epoch-1", "9", {
    goals: [second],
    processes: [old],
    open_asks: [ask],
  });
  await act(async () => {
    emitAgentOsSnapshot(AgentOsSnapshotSchema.parse(snapshot));
    emit(10n, "process_updated", done);
    emit(11n, "review_completed", verdict);
  });
  expect(session.activeGoal).toEqual(second);
  expect(tree).toMatchObject({ processes: [done], asks: [ask], verdicts: [verdict] });
});

it.each([true, false])("scopes failed actions to the current goal (switch=%s)", async (change) => {
  const response = deferred<Response>();
  requests.set(`${firstPath}/message`, () => response.promise);
  let pending: ReturnType<typeof session.sendGoalMessage>;
  await act(async () => {
    pending = session.sendGoalMessage("go");
  });
  if (change) await act(async () => session.selectGoal(second.goal_id));
  await act(async () => {
    response.resolve(new Response(null, { status: 500 }));
    await pending;
  });
  expect(session.goalError).toBe(change ? null : "HTTP 500");
});

it.each(["manual", "snapshot", "list"])(
  "clears a reported error when %s selection moves to another goal",
  async (source) => {
    requests.set(`${firstPath}/message`, async () => new Response(null, { status: 500 }));
    await act(async () => {
      await session.sendGoalMessage("go");
    });
    expect(session.goalError).toBe("HTTP 500");
    await act(async () => {
      if (source === "manual") session.selectGoal(second.goal_id);
      if (source === "snapshot") {
        emitAgentOsSnapshot(makeSnapshot(ws, "epoch-2", "10", { goals: [second] }));
      }
      if (source === "list") {
        requests.set(goalsPath, async () => Response.json([second]));
        await session.refreshGoals();
      }
    });
    expect(session.activeGoalId).toBe(second.goal_id);
    expect(session.goalError).toBeNull();
  },
);

it.each(["repeat", "delayed initial control"])(
  "reports the current message failure after a %s snapshot",
  async (source) => {
    const latest = { ...first, title: "from snapshot" };
    const snapshot = makeSnapshot(ws, "epoch-1", "8", { goals: [latest] });
    const initial = delay("/api/workspaces/ws-1/agent-os/snapshot");
    if (source === "repeat") {
      await act(async () => emitAgentOsSnapshot(snapshot));
    } else {
      await act(async () => root.render(<Harness control />));
      expect(initial.read).toHaveBeenCalledTimes(1);
      expect(session.activeGoal).toEqual(first);
    }
    const message = delay(`${firstPath}/message`);
    let pending: ReturnType<typeof session.sendGoalMessage>;
    await act(async () => {
      pending = session.sendGoalMessage("go");
    });
    expect(session.submitting).toBe(true);
    await act(async () => {
      if (source === "repeat") emitAgentOsSnapshot(snapshot);
      else initial.finish(snapshot);
    });
    expect(session.activeGoal).toEqual(latest);
    expect(session.submitting).toBe(true);
    expect(message.read).toHaveBeenCalledTimes(1);
    await act(async () => {
      message.fail();
      await pending;
    });
    expect(session.activeGoalId).toBe(first.goal_id);
    expect(session.submitting).toBe(false);
    expect(session.goalError).toBe("HTTP 500");
  },
);

it.each(["list", "snapshot"])(
  "ignores an old action failure after a %s selects a different goal",
  async (source) => {
    const message = delay(`${firstPath}/message`);
    let pending: ReturnType<typeof session.sendGoalMessage>;
    await act(async () => {
      pending = session.sendGoalMessage("go");
    });
    await act(async () => {
      if (source === "snapshot") {
        emitAgentOsSnapshot(makeSnapshot(ws, "epoch-1", "8", { goals: [second] }));
      } else {
        requests.set(goalsPath, async () => Response.json([second]));
        await session.refreshGoals();
      }
    });
    expect(session.activeGoalId).toBe(second.goal_id);
    await act(async () => {
      message.fail();
      await pending;
    });
    expect(session.goalError).toBeNull();
  },
);

it("invalidates actions before React commits a list-driven selection", async () => {
  const message = delay(`${firstPath}/message`);
  requests.set(goalsPath, async () => Response.json([second]));
  await act(async () => {
    const pending = session.sendGoalMessage("go");
    await session.refreshGoals();
    message.finish(first);
    await pending;
  });
  expect(session.activeGoalId).toBe(second.goal_id);
  expect(session.goals).toEqual([second]);
});

it("keeps current goal failures when refreshed lists retain the selection", async () => {
  const response = deferred<Response>();
  requests.set(`${firstPath}/cancel`, () => response.promise);
  await act(async () => {
    const pending = session.cancelGoal();
    await session.refreshGoals();
    response.resolve(new Response(null, { status: 500 }));
    await pending;
  });
  expect(session.activeGoalId).toBe(first.goal_id);
  expect(session.goalError).toBe("HTTP 500");
  await act(async () => session.refreshGoals());
  expect(session.goalError).toBe("HTTP 500");
  await act(async () => session.dismissGoalError());
  expect(session.goalError).toBeNull();
});

it("does not reuse failures for the same goal ID in a different workspace", async () => {
  requests.set(`${firstPath}/message`, async () => new Response(null, { status: 500 }));
  await act(async () => {
    await session.sendGoalMessage("go");
  });
  expect(session.goalError).toBe("HTTP 500");
  const other = makeGoal("ws-2", first.goal_id);
  requests.set("/api/workspaces/ws-2/goals", async () => Response.json([other]));
  await act(async () => root.render(<Harness workspaceId="ws-2" />));
  expect(session.activeGoal).toEqual(other);
  expect(session.goalError).toBeNull();
});

it("shows creation errors only in the draft that submitted the new goal", async () => {
  await act(async () => session.startNewChat());
  requests.set(goalsPath, async () => new Response(null, { status: 500 }));
  await act(async () => {
    await session.createGoal({ title: "new", prompt: "go" });
  });
  expect(session.activeGoalId).toBeNull();
  expect(session.goalError).toBe("HTTP 500");
  await act(async () => session.selectGoal(second.goal_id));
  expect(session.goalError).toBeNull();
});
