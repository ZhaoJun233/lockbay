import type { WorkspaceControlCursor } from "../services/workspaceControlProtocol";
import type { AgentOsSnapshot, WorkspaceEventFrame } from "../types/agentOsControl";
import { subscribeAgentOsEvent } from "./agentOsEventBus";

export function createAgentOsRefresh<T>(keyOf: (item: T) => string) {
  let list: T[] | null = null;
  const pendingWrites = new Set<Set<string>>();
  let scope = Symbol();

  // 快照取代旧写回；只有切换作用域才连同动作错误一起失效。
  function discardWrites() {
    list = null;
    pendingWrites.clear();
  }

  function invalidate() {
    discardWrites();
    scope = Symbol();
  }

  function subscribe(
    workspaceId: string,
    onSnapshot: (snapshot: AgentOsSnapshot) => void,
    onEvent: (frame: WorkspaceEventFrame) => void,
  ) {
    let cursor: WorkspaceControlCursor | null = null;
    const acceptEvent = (event: WorkspaceEventFrame) => {
      if (event.workspace_id !== workspaceId) return;
      const seq = BigInt(event.seq);
      if (cursor && (event.epoch !== cursor.epoch || seq <= cursor.lastSeq)) return;
      cursor = { epoch: event.epoch, lastSeq: seq };
      onEvent(event);
    };
    return subscribeAgentOsEvent((update) => {
      if (update.type === "event") return acceptEvent(update.event);
      const { snapshot } = update;
      if (snapshot.workspace_id !== workspaceId) return;
      discardWrites();
      cursor = { epoch: snapshot.epoch, lastSeq: BigInt(snapshot.watermark) };
      onSnapshot(snapshot);
    });
  }

  function beginList() {
    const changes: T[] = [];
    list = changes;
    return () => {
      if (list !== changes) return null;
      list = null;
      return changes;
    };
  }

  function record(item: T) {
    // 按游标顺序重放完整更新，保留相同时间戳下的稳定排序和 Ask 的关闭操作。
    list?.push(item);
    if (!pendingWrites.size) return;
    const key = keyOf(item);
    for (const touched of pendingWrites) touched.add(key);
  }

  async function runAction<R extends T>(
    task: () => Promise<R>,
    apply: (item: R, changed: boolean) => void,
  ) {
    const origin = scope;
    const touched = new Set<string>();
    pendingWrites.add(touched);
    try {
      const item = await task();
      if (pendingWrites.has(touched)) apply(item, touched.has(keyOf(item)));
      return item;
    } catch (err) {
      if (origin !== scope) return null;
      throw err;
    } finally {
      pendingWrites.delete(touched);
    }
  }

  return { invalidate, subscribe, beginList, record, runAction };
}
