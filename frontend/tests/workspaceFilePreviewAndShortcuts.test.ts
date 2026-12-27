// @vitest-environment happy-dom
import { act, createElement } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { FilePreviewPane } from "../src/components/FilePreviewPane";
import { shouldTriggerF2Rename, useWorkbenchShortcuts } from "../src/hooks/useWorkbenchShortcuts";
import { parseInlineMarkdown, parseMarkdownBlocks } from "../src/types/markdownPreview";
import type { WorkspaceFilePreviewResponse } from "../src/types/requests";
import { hasPrintableTerminalOutput } from "../src/types/terminalThemes";
import {
  WorkspaceFilePreviewResponseSchema,
  WriteWorkspaceFileResponseSchema,
} from "../src/types/workspaceFiles";

const written = {
  rel_path: "README.md",
  worktree_id: null,
  size: 5,
  line_count: 1,
  etag: "etag-md",
  mtime_ns: 1_790_000_000_000_000_000,
};

it("accepts nanoseconds or null in a file preview", () => {
  const preview = {
    ...written,
    is_binary: false,
    redacted: false,
    truncated: false,
    language_hint: "markdown",
    content: "hello",
    editable: true,
    readonly_reason: null,
  };
  const parse = (mtime_ns: number | null) =>
    WorkspaceFilePreviewResponseSchema.safeParse({ ...preview, mtime_ns }).success;
  expect(parse(written.mtime_ns)).toBe(true);
  expect(parse(null)).toBe(true);
  for (const invalid of [1.5, NaN, Infinity]) expect(parse(invalid)).toBe(false);
});

it("requires integer nanoseconds after a file write", () => {
  expect(WriteWorkspaceFileResponseSchema.parse(written).mtime_ns).toBe(written.mtime_ns);
  for (const mtime_ns of [null, 1.5, NaN, Infinity]) {
    const result = WriteWorkspaceFileResponseSchema.safeParse({ ...written, mtime_ns });
    expect(result.success).toBe(false);
  }
});

function ShortcutHarness(props: {
  readonly hasOpenContextMenu: boolean;
  readonly isRenaming: boolean;
  readonly hasSecurityModal?: boolean;
  readonly hasNonSecurityModal: boolean;
  readonly modalBusy?: boolean;
  readonly isRightPanelOpen: boolean;
  readonly hasDesignSelection?: boolean;
  readonly onToggleSidebar: () => void;
  readonly onToggleTerminal?: () => void;
  readonly onToggleRightPanel: () => void;
  readonly onToggleMaximizeRegion?: (region: "terminal" | "inspector") => void;
  readonly onCloseActiveEditorTab?: () => void;
  readonly onClearDesignSelection?: () => void;
  readonly onCycleTheme: () => void;
  readonly onStartRenameFocused: () => void;
  readonly onCloseContextMenu: () => void;
  readonly onCancelRename: () => void;
  readonly onCloseModals: () => void;
  readonly onCloseRightPanel: () => void;
}) {
  useWorkbenchShortcuts(props);
  return createElement(
    "div",
    null,
    createElement("input", { id: "plain-input" }),
    createElement("div", { className: "xterm" }, createElement("div", { id: "term-inner" })),
    createElement(
      "div",
      { "data-workspace-sidebar": "true" },
      createElement("div", { id: "sidebar-row", tabIndex: 0 }),
    ),
    createElement("div", { id: "outside-btn", tabIndex: 0 }),
  );
}

describe("workspaceFilePreviewAndShortcuts", () => {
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
    vi.unstubAllGlobals();
  });

  it("handles Ctrl+B / Ctrl+` / Ctrl+J / Ctrl+Shift+L/F/W / F2 guards and Escape layering", async () => {
    const callbacks = {
      onToggleSidebar: vi.fn(),
      onToggleTerminal: vi.fn(),
      onToggleRightPanel: vi.fn(),
      onToggleMaximizeRegion: vi.fn(),
      onCloseActiveEditorTab: vi.fn(),
      onClearDesignSelection: vi.fn(),
      onCycleTheme: vi.fn(),
      onStartRenameFocused: vi.fn(),
      onCloseContextMenu: vi.fn(),
      onCancelRename: vi.fn(),
      onCloseModals: vi.fn(),
      onCloseRightPanel: vi.fn(),
    };

    await act(async () =>
      root.render(
        createElement(ShortcutHarness, {
          hasOpenContextMenu: false,
          isRenaming: false,
          hasNonSecurityModal: false,
          isRightPanelOpen: true,
          hasDesignSelection: true,
          ...callbacks,
        }),
      ),
    );

    const inputEl = container.querySelector("#plain-input");
    const xtermInner = container.querySelector("#term-inner");
    const rowEl = container.querySelector("#sidebar-row");
    const outsideEl = container.querySelector("#outside-btn");
    expect(shouldTriggerF2Rename(inputEl)).toBe(false);
    expect(shouldTriggerF2Rename(xtermInner)).toBe(false);
    expect(shouldTriggerF2Rename(outsideEl)).toBe(false);
    expect(shouldTriggerF2Rename(rowEl)).toBe(true);

    await act(async () => {
      window.dispatchEvent(
        new KeyboardEvent("keydown", { key: "b", ctrlKey: true, bubbles: true }),
      );
      window.dispatchEvent(
        new KeyboardEvent("keydown", {
          key: "`",
          code: "Backquote",
          ctrlKey: true,
          bubbles: true,
        }),
      );
      window.dispatchEvent(
        new KeyboardEvent("keydown", { key: "j", ctrlKey: true, bubbles: true }),
      );
      window.dispatchEvent(
        new KeyboardEvent("keydown", { key: "L", ctrlKey: true, shiftKey: true, bubbles: true }),
      );
      window.dispatchEvent(
        new KeyboardEvent("keydown", { key: "F", ctrlKey: true, shiftKey: true, bubbles: true }),
      );
      window.dispatchEvent(
        new KeyboardEvent("keydown", { key: "W", ctrlKey: true, shiftKey: true, bubbles: true }),
      );
      rowEl?.dispatchEvent(new KeyboardEvent("keydown", { key: "F2", bubbles: true }));
      window.dispatchEvent(new KeyboardEvent("keydown", { key: "Escape", bubbles: true }));
    });

    expect(callbacks.onToggleSidebar).toHaveBeenCalledTimes(1);
    expect(callbacks.onToggleTerminal).toHaveBeenCalledTimes(1);
    expect(callbacks.onToggleRightPanel).toHaveBeenCalledTimes(1);
    expect(callbacks.onCycleTheme).toHaveBeenCalledTimes(1);
    expect(callbacks.onToggleMaximizeRegion).toHaveBeenCalledWith("terminal");
    expect(callbacks.onCloseActiveEditorTab).toHaveBeenCalledTimes(1);
    expect(callbacks.onStartRenameFocused).toHaveBeenCalledTimes(1);
    // Q9: Esc clears Design selection and never closes right inspector panel
    expect(callbacks.onClearDesignSelection).toHaveBeenCalledTimes(1);
    expect(callbacks.onCloseRightPanel).not.toHaveBeenCalled();

    await act(async () =>
      root.render(
        createElement(ShortcutHarness, {
          hasOpenContextMenu: false,
          isRenaming: false,
          hasSecurityModal: true,
          hasNonSecurityModal: true,
          modalBusy: true,
          isRightPanelOpen: true,
          hasDesignSelection: true,
          ...callbacks,
        }),
      ),
    );
    await act(async () => {
      window.dispatchEvent(new KeyboardEvent("keydown", { key: "Escape", bubbles: true }));
    });
    expect(callbacks.onCloseModals).not.toHaveBeenCalled();
    expect(callbacks.onClearDesignSelection).toHaveBeenCalledTimes(1);
    expect(callbacks.onCloseRightPanel).not.toHaveBeenCalled();
  });

  it("ignores ANSI VT control sequences when checking first printable terminal output", () => {
    const esc = String.fromCharCode(0x1b);
    expect(hasPrintableTerminalOutput(`${esc}[?25l${esc}]0;ConPTY${String.fromCharCode(7)}`)).toBe(
      false,
    );
    expect(hasPrintableTerminalOutput(`${esc}[32mhello${esc}[0m\r\n`)).toBe(true);
  });

  it("parses inline bold, inline code, and ordered markdown lists safely", () => {
    const tokens = parseInlineMarkdown("Supports **read-only** `file` preview");
    expect(tokens.some((t) => t.kind === "bold" && t.value === "read-only")).toBe(true);
    expect(tokens.some((t) => t.kind === "code" && t.value === "file")).toBe(true);
    const blocks = parseMarkdownBlocks("1. First item\n2. Second item");
    expect(blocks[0]).toEqual({
      kind: "list",
      ordered: true,
      items: ["First item", "Second item"],
    });
  });

  it("renders redacted guard, binary/truncation notices, safe Markdown toggle, and terminal path insertion", async () => {
    const redactedPreview: WorkspaceFilePreviewResponse = {
      rel_path: ".env.local",
      worktree_id: null,
      size: 64,
      line_count: 0,
      is_binary: false,
      redacted: true,
      truncated: false,
      language_hint: "plaintext",
      content: null,
      etag: null,
      mtime_ns: null,
      editable: false,
      readonly_reason: "sensitive",
    };
    const onInsert = vi.fn();

    await act(async () =>
      root.render(
        createElement(FilePreviewPane, {
          preview: redactedPreview,
          loading: false,
          onInsertToTerminal: onInsert,
        }),
      ),
    );
    expect(container.textContent).toContain("敏感凭据文件已受保护脱敏");
    const insertBtn = Array.from(container.querySelectorAll("button")).find((b) =>
      b.textContent?.includes("插入聚焦终端"),
    );
    await act(async () => {
      insertBtn?.dispatchEvent(new MouseEvent("click", { bubbles: true }));
    });
    expect(onInsert).toHaveBeenCalledWith(".env.local");

    const mdPreview: WorkspaceFilePreviewResponse = {
      rel_path: "README.md",
      worktree_id: "wt-1",
      size: 1024,
      line_count: 3,
      is_binary: false,
      redacted: false,
      truncated: true,
      language_hint: "markdown",
      content: "# Title\n\n<script>alert(1)</script>\n```ts\nconst x = 1;\n```",
      etag: "etag-md",
      mtime_ns: 1700000000,
      editable: false,
      readonly_reason: "truncated",
    };
    await act(async () =>
      root.render(
        createElement(FilePreviewPane, {
          preview: mdPreview,
          loading: false,
          onInsertToTerminal: onInsert,
        }),
      ),
    );
    expect(container.textContent).toContain("256 KB / 2000 行只读上限");
    expect(container.querySelector("script")).toBeNull();
    expect(container.textContent).toContain("<script>alert(1)</script>");

    const rawToggle = Array.from(container.querySelectorAll("button")).find((b) =>
      b.textContent?.includes("原文"),
    );
    await act(async () => {
      rawToggle?.dispatchEvent(new MouseEvent("click", { bubbles: true }));
    });
    expect(container.textContent).toContain("# Title");

    const binaryPreview: WorkspaceFilePreviewResponse = {
      rel_path: "assets/logo.png",
      worktree_id: null,
      size: 4096,
      line_count: 0,
      is_binary: true,
      redacted: false,
      truncated: false,
      language_hint: "plaintext",
      content: null,
      etag: null,
      mtime_ns: null,
      editable: false,
      readonly_reason: "binary",
    };
    await act(async () =>
      root.render(
        createElement(FilePreviewPane, {
          preview: binaryPreview,
          loading: false,
          onInsertToTerminal: onInsert,
        }),
      ),
    );
    expect(container.textContent).toContain("二进制文件");
  });
});
