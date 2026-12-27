import type { DiffFileStat, TaskStatus } from "./protocol";

const MIN_AB_HEADER_LEN = 5;
const OCTAL_RE = /^[0-7]{3}/;
const ESCAPE_BYTE_MAP: Record<string, number> = {
  "\\": 0x5c,
  '"': 0x22,
  a: 0x07,
  n: 0x0a,
  r: 0x0d,
  t: 0x09,
  b: 0x08,
  f: 0x0c,
  v: 0x0b,
};

function decodeEscapedToken(
  raw: string,
  index: number,
): { readonly byte: number; readonly next: number } {
  const octal = OCTAL_RE.exec(raw.slice(index));
  if (octal) {
    return { byte: Number.parseInt(octal[0], 8), next: index + 3 };
  }
  const ch = raw[index] ?? "";
  const mapped = ESCAPE_BYTE_MAP[ch];
  if (mapped !== undefined) {
    return { byte: mapped, next: index + 1 };
  }
  return { byte: ch.charCodeAt(0) & 0xff, next: index + 1 };
}

function consumeGitPathToken(
  inner: string,
  index: number,
  bytes: number[],
  encoder: TextEncoder,
): number {
  if (inner[index] === "\\" && index + 1 < inner.length) {
    const decoded = decodeEscapedToken(inner, index + 1);
    bytes.push(decoded.byte);
    return decoded.next;
  }
  const cp = inner.codePointAt(index);
  if (cp === undefined) return index + 1;
  bytes.push(...encoder.encode(String.fromCodePoint(cp)));
  return index + (cp > 0xffff ? 2 : 1);
}

export function unquoteGitPath(raw: string): string {
  const trimmed = raw.replace(/\t+$/, "");
  if (trimmed.length < 2 || !trimmed.startsWith('"') || !trimmed.endsWith('"')) {
    return trimmed;
  }
  const inner = trimmed.slice(1, -1);
  const bytes: number[] = [];
  const encoder = new TextEncoder();
  let i = 0;
  while (i < inner.length) {
    i = consumeGitPathToken(inner, i, bytes, encoder);
  }
  return new TextDecoder("utf-8").decode(new Uint8Array(bytes));
}

function stripDiffPrefix(rawPath: string, prefix: "a/" | "b/"): string {
  const decoded = unquoteGitPath(rawPath);
  return decoded.startsWith(prefix) ? decoded.slice(2) : decoded;
}

function splitHeaderPath(header: string): string {
  const secondQuote = header.lastIndexOf(' "b/');
  if (secondQuote !== -1) {
    return stripDiffPrefix(header.slice(secondQuote + 1), "b/");
  }
  if (header.startsWith('"')) {
    const unquotedB = header.lastIndexOf('" b/');
    if (unquotedB !== -1) {
      return stripDiffPrefix(header.slice(unquotedB + 2), "b/");
    }
  }
  if (header.startsWith("a/") && (header.length - MIN_AB_HEADER_LEN) % 2 === 0) {
    const mid = 2 + (header.length - MIN_AB_HEADER_LEN) / 2;
    if (header.slice(mid, mid + 3) === " b/" && header.slice(2, mid) === header.slice(mid + 3)) {
      return header.slice(mid + 3);
    }
  }
  const bIdx = header.lastIndexOf(" b/");
  return bIdx !== -1 ? header.slice(bIdx + 3) : unquoteGitPath(header);
}

export function extractBlockPath(header: string, headLines: readonly string[]): string {
  for (const line of headLines) {
    if (line.startsWith("rename to ")) return unquoteGitPath(line.slice(10));
  }
  for (const line of headLines) {
    if (line.startsWith("+++ ") && line !== "+++ /dev/null") {
      return stripDiffPrefix(line.slice(4), "b/");
    }
  }
  for (const line of headLines) {
    if (line.startsWith("--- ") && line !== "--- /dev/null") {
      return stripDiffPrefix(line.slice(4), "a/");
    }
  }
  return splitHeaderPath(header);
}

export function extractBlockStatus(headLines: readonly string[]): DiffFileStat["status"] {
  if (headLines.some((ln) => ln.startsWith("new file mode"))) return "added";
  if (headLines.some((ln) => ln.startsWith("deleted file mode"))) return "deleted";
  if (headLines.some((ln) => ln.startsWith("rename from "))) return "renamed";
  return "modified";
}

export interface DiffDrawerTarget {
  readonly key: string;
  readonly worktreeId: string | null;
  readonly taskId: string | null;
  readonly agentId?: string | null;
  readonly taskStatus?: TaskStatus | null;
  readonly title: string;
}

export type DrawerTab = "diff" | "log";
export type DrawerFeedback = { readonly ok: boolean; readonly text: string };
export type DrawerSyncDecision =
  "reset" | "load_new" | "clear_worktree" | "clear_task" | "reload_worktree" | "noop";

export interface DrawerSyncSnapshot {
  readonly key: string | null;
  readonly worktreeId: string | null;
  readonly taskId: string | null;
}

export function decideDrawerSyncAction(
  prev: DrawerSyncSnapshot,
  next: DrawerSyncSnapshot,
): DrawerSyncDecision {
  if (next.key === null) return "reset";
  if (prev.key !== next.key) return "load_new";
  if (prev.worktreeId !== next.worktreeId) {
    return next.worktreeId === null ? "clear_worktree" : "reload_worktree";
  }
  if (prev.taskId !== next.taskId) {
    return next.taskId === null ? "clear_task" : "reload_worktree";
  }
  return "noop";
}

export function summarizeSettledResults<TDiff, TLog>(
  diffResult: PromiseSettledResult<TDiff | null>,
  logResult: PromiseSettledResult<TLog | null>,
  onDiff: (val: TDiff) => {
    readonly baseCommit: string | null;
    readonly files: readonly import("./diff").ParsedDiffFile[];
  },
  onLog: (val: TLog) => string,
  errMsg: (reason: unknown, fallback: string) => string,
): {
  readonly baseCommit: string | null;
  readonly files: readonly import("./diff").ParsedDiffFile[];
  readonly log: string;
  readonly errorText: string | null;
} {
  const errors: string[] = [];
  let baseCommit: string | null = null;
  let files: readonly import("./diff").ParsedDiffFile[] = [];
  let log = "";
  if (diffResult.status === "fulfilled" && diffResult.value) {
    const parsed = onDiff(diffResult.value);
    baseCommit = parsed.baseCommit;
    files = parsed.files;
  } else if (diffResult.status === "rejected") {
    errors.push(`Diff: ${errMsg(diffResult.reason, "加载变更失败")}`);
  }
  if (logResult.status === "fulfilled" && logResult.value) {
    log = onLog(logResult.value);
  } else if (logResult.status === "rejected") {
    errors.push(`日志: ${errMsg(logResult.reason, "加载日志失败")}`);
  }
  return { baseCommit, files, log, errorText: errors.length > 0 ? errors.join("；") : null };
}
