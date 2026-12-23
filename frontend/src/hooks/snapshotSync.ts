import type {
  AgentSlotState,
  ApprovalRequest,
  ScopedWsEvent,
  TaskSpec,
  WsEvent,
} from "../types/protocol";
import { upsertAgent, upsertApproval, upsertTask } from "./useWorkbenchLayout";
import { createMetadataAuthority } from "./workspaceGitMetadata";

export interface LockbaySnapshot {
  readonly tasks: readonly TaskSpec[];
  readonly agents: readonly AgentSlotState[];
  readonly approvals: readonly ApprovalRequest[];
}

export interface AgentSyncTicket {
  readonly epoch: number;
  readonly seq: number;
}

export interface AgentsSnapshotPayload {
  readonly agents: readonly AgentSlotState[];
  readonly orchestrator_running: boolean;
  readonly auto_fix_enabled: boolean;
}

export function replayEventsOnSnapshot(
  snapshot: LockbaySnapshot,
  events: readonly ScopedWsEvent[],
): LockbaySnapshot {
  let tasks = snapshot.tasks;
  let agents = snapshot.agents;
  let approvals = snapshot.approvals;
  for (const event of events) {
    switch (event.type) {
      case "agent_status":
        agents = upsertAgent(agents, event.payload);
        break;
      case "task_updated":
        tasks = upsertTask(tasks, event.payload);
        break;
      case "task_deleted":
        tasks = tasks.filter((item) => item.task_id !== event.payload.task_id);
        break;
      case "approval_required":
        approvals = upsertApproval(approvals, event.payload);
        break;
      case "approval_resolved":
        approvals = approvals.filter((item) => item.request_id !== event.payload.request_id);
        break;
      case "workspace_changed":
        break;
    }
  }
  return { tasks, agents, approvals };
}

function replayAgentEvents(
  agents: readonly AgentSlotState[],
  events: readonly AgentSlotState[],
): readonly AgentSlotState[] {
  let next = agents;
  for (const payload of events) {
    next = upsertAgent(next, payload);
  }
  return next;
}

export function createSnapshotCoordinator() {
  let refreshEpoch = 0;
  let refreshBuffer: ScopedWsEvent[] | null = null;
  let nextAgentSeq = 0;
  let appliedAgentSeq = 0;
  const agentBuffers = new Map<number, AgentSlotState[]>();

  return {
    isCurrentRefresh: (epoch: number): boolean => epoch === refreshEpoch,
    beginRefresh(): number {
      refreshEpoch += 1;
      refreshBuffer = [];
      appliedAgentSeq = nextAgentSeq;
      agentBuffers.clear();
      return refreshEpoch;
    },
    finishRefresh(epoch: number, snapshot: LockbaySnapshot | null): LockbaySnapshot | null {
      if (epoch !== refreshEpoch) return null;
      const buffered = refreshBuffer ?? [];
      refreshBuffer = null;
      return snapshot ? replayEventsOnSnapshot(snapshot, buffered) : null;
    },
    beginAgentSync(): AgentSyncTicket {
      const seq = ++nextAgentSeq;
      agentBuffers.set(seq, []);
      return { epoch: refreshEpoch, seq };
    },
    finishAgentSync(
      ticket: AgentSyncTicket,
      agents: readonly AgentSlotState[] | null,
    ): readonly AgentSlotState[] | null {
      if (ticket.epoch !== refreshEpoch) return null;
      const buffered = agentBuffers.get(ticket.seq);
      agentBuffers.delete(ticket.seq);
      if (!agents || ticket.seq <= appliedAgentSeq) {
        return null;
      }
      appliedAgentSeq = ticket.seq;
      for (const pendingSeq of Array.from(agentBuffers.keys())) {
        if (pendingSeq <= ticket.seq) agentBuffers.delete(pendingSeq);
      }
      return replayAgentEvents(agents, buffered ?? []);
    },
    finishAgentsSnapshot(
      ticket: AgentSyncTicket,
      snapshot: AgentsSnapshotPayload | null,
    ): AgentsSnapshotPayload | null {
      if (ticket.epoch !== refreshEpoch) return null;
      const buffered = agentBuffers.get(ticket.seq);
      agentBuffers.delete(ticket.seq);
      if (!snapshot || ticket.seq <= appliedAgentSeq) {
        return null;
      }
      appliedAgentSeq = ticket.seq;
      for (const pendingSeq of Array.from(agentBuffers.keys())) {
        if (pendingSeq <= ticket.seq) agentBuffers.delete(pendingSeq);
      }
      return {
        agents: replayAgentEvents(snapshot.agents, buffered ?? []),
        orchestrator_running: snapshot.orchestrator_running,
        auto_fix_enabled: snapshot.auto_fix_enabled,
      };
    },
    advanceAgentSeq(): void {
      nextAgentSeq += 1;
      appliedAgentSeq = nextAgentSeq;
      agentBuffers.clear();
    },
    releaseAgentTicket(ticket: AgentSyncTicket | null): void {
      if (ticket !== null) this.finishAgentsSnapshot(ticket, null);
    },
    pendingAgentBufferCount(): number {
      return agentBuffers.size;
    },
    recordEvent(event: ScopedWsEvent): void {
      if (event.type !== "workspace_changed" && refreshBuffer !== null) {
        refreshBuffer.push(event);
      }
      if (event.type === "agent_status") {
        for (const buf of agentBuffers.values()) {
          buf.push(event.payload);
        }
      }
    },
  };
}

export type SnapshotCoordinator = ReturnType<typeof createSnapshotCoordinator>;

export function createWorkspaceSyncRegistry() {
  const coordinators = new Map<string, SnapshotCoordinator>();
  let latestRevision = -1;
  let appliedChange = -1;

  const get = (workspaceId: string): SnapshotCoordinator => {
    let existing = coordinators.get(workspaceId);
    if (!existing) {
      existing = createSnapshotCoordinator();
      coordinators.set(workspaceId, existing);
    }
    return existing;
  };

  return {
    get,
    authority: createMetadataAuthority(),
    acceptSnapshot(revision: number, source: "list" | "change"): boolean {
      // A list read can see the new revision before the mutation publishes its final snapshot.
      if (revision < latestRevision || (source === "change" && revision === appliedChange))
        return false;
      latestRevision = revision;
      if (source === "change") appliedChange = revision;
      return true;
    },
    has: (workspaceId: string): boolean => coordinators.has(workspaceId),
    remove: (workspaceId: string): void => {
      coordinators.delete(workspaceId);
    },
    retainOnly: (workspaceIds: Iterable<string>): void => {
      const keep = new Set(workspaceIds);
      for (const id of Array.from(coordinators.keys())) {
        if (!keep.has(id)) coordinators.delete(id);
      }
    },
    clear: (): void => {
      coordinators.clear();
      latestRevision = -1;
      appliedChange = -1;
    },
    advanceAllAgentSeq: (): void => {
      for (const coord of coordinators.values()) coord.advanceAgentSeq();
    },
    recordEvent: (event: WsEvent): void => {
      if (event.type === "workspaces_changed") return;
      get(event.workspace_id).recordEvent(event);
    },
  };
}

export type WorkspaceSyncRegistry = ReturnType<typeof createWorkspaceSyncRegistry>;
