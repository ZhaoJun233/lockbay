import type {
  AgentOsSnapshot,
  ResyncRequiredFrame,
  WorkspaceControlWsFrame,
  WorkspaceEventFrame,
} from "../types/agentOsControl";
import { WorkspaceControlWsFrameSchema } from "../types/agentOsControl";
import type { WsConnectionState } from "../types/protocol";

export interface WorkspaceControlCursor {
  readonly epoch: string;
  readonly lastSeq: bigint;
}

export interface WorkspaceControlSocketOptions {
  readonly workspaceId: string;
  readonly baseUrl?: string;
  readonly onEvent: (frame: WorkspaceEventFrame) => void;
  readonly onSnapshot: (snapshot: AgentOsSnapshot) => void;
  readonly onProtocolError?: (error: Error) => void;
  readonly onResyncRequired?: (frame: ResyncRequiredFrame) => void;
  readonly onStatusChange?: (status: WsConnectionState) => void;
  readonly onOwnershipConflict?: (reason: string) => void;
}

export interface WorkspaceControlSocketHandle {
  readonly dispose: () => void;
  readonly getCursor: () => WorkspaceControlCursor | null;
}

export interface ReplayResult {
  readonly outcome: "connect" | "resync";
  readonly cursor: WorkspaceControlCursor;
}

export function protocolError(reason: string, cause?: unknown): Error {
  if (cause instanceof Error) return new Error(`${reason}: ${cause.message}`, { cause });
  if (cause !== undefined) return new Error(`${reason}: ${String(cause)}`, { cause });
  return new Error(reason);
}

function applyBufferedFrame(
  frame: WorkspaceControlWsFrame,
  snapshot: AgentOsSnapshot,
  lastSeq: bigint,
  deps: {
    readonly workspaceId: string;
    readonly onEvent: (frame: WorkspaceEventFrame) => void;
  },
): bigint | "resync" | "stop" {
  if (frame.workspace_id !== deps.workspaceId) return lastSeq;
  if (frame.type === "resync_required") {
    const covered = frame.epoch === snapshot.epoch && BigInt(frame.pruned_through) <= lastSeq;
    return covered ? lastSeq : "resync";
  }
  if (frame.epoch !== snapshot.epoch) return "resync";
  const seq = BigInt(frame.seq);
  if (seq <= lastSeq) return lastSeq;
  if (seq !== lastSeq + 1n) return "stop";
  deps.onEvent(frame);
  return seq;
}

export function replayBufferedFrames(
  frames: readonly WorkspaceControlWsFrame[],
  snapshot: AgentOsSnapshot,
  deps: {
    readonly workspaceId: string;
    readonly onEvent: (frame: WorkspaceEventFrame) => void;
  },
): ReplayResult {
  let lastSeq = BigInt(snapshot.watermark);
  for (const frame of frames) {
    const next = applyBufferedFrame(frame, snapshot, lastSeq, deps);
    if (next === "resync") {
      return { outcome: "resync", cursor: { epoch: snapshot.epoch, lastSeq } };
    }
    if (next === "stop") break;
    lastSeq = next;
  }
  return { outcome: "connect", cursor: { epoch: snapshot.epoch, lastSeq } };
}

export type DecodeResult =
  | { readonly ok: true; readonly frame: WorkspaceControlWsFrame }
  | { readonly ok: false; readonly error: Error };

export function decodeWorkspaceControlFrame(raw: unknown): DecodeResult {
  if (typeof raw !== "string") {
    return { ok: false, error: protocolError("non-text control frame") };
  }
  let decoded: unknown;
  try {
    decoded = JSON.parse(raw);
  } catch (err) {
    return { ok: false, error: protocolError("invalid JSON control frame", err) };
  }
  const parsed = WorkspaceControlWsFrameSchema.safeParse(decoded);
  if (!parsed.success) {
    return { ok: false, error: protocolError("invalid Zod control frame", parsed.error) };
  }
  return { ok: true, frame: parsed.data };
}
