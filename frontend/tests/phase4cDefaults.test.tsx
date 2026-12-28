// @vitest-environment happy-dom
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { ChatComposer } from "../src/components/ChatComposer";
import { type SettingsEditor, useSettingsDefaults } from "../src/hooks/useSettingsDefaults";
import { createSettingsApi } from "../src/services/settingsApi";
import {
  DefaultsPatchSchema,
  type SettingsDefaults,
  SettingsSchema,
} from "../src/types/settingsDefaults";

const model = "sample/fleet/xyz-1.2-alpha";
const defaults: SettingsDefaults = {
  schema_version: 1,
  version: 5,
  selected_preset_id: "codex",
  preset_defaults: { codex: { model_name: model, reasoning_effort: "high" } },
  default_permission_mode: "full_access",
  workspace_reference_dirs: { a: ["/docs"], b: ["/other"] },
};
let root: Root;
let host: HTMLDivElement;
let editor: SettingsEditor;
function Harness({ id }: { id: string }) {
  editor = useSettingsDefaults("http://localhost", id);
  return null;
}
const render = (id: string) => act(async () => root.render(<Harness id={id} />));
beforeEach(() => {
  vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true);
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

it("strictly validates actual B7 fields, model namespaces, absolute directories, and explicit clears before transport", async () => {
  expect(SettingsSchema.parse(defaults)).toEqual(defaults);
  expect(SettingsSchema.safeParse({ ...defaults, theme: "dark", font_size: 12 }).success).toBe(
    false,
  );
  for (const value of ["../bad", "bad//model", "foo/./bar", "D:/bad", "ctrl\n", "a".repeat(129)]) {
    expect(
      DefaultsPatchSchema.safeParse({
        version: 1,
        preset_defaults: { codex: { model_name: value } },
      }).success,
    ).toBe(false);
  }
  const fetcher = vi.fn(async () => Response.json(defaults));
  vi.stubGlobal("fetch", fetcher);
  const api = createSettingsApi();
  for (const dirs of [["relative"], Array.from({ length: 9 }, (_, i) => `/dir${i}`)]) {
    await expect(
      api.patch({ version: 1, workspace_reference_dirs: { a: dirs } }),
    ).rejects.toThrow();
  }
  expect(fetcher).not.toHaveBeenCalled();
  await api.patch({
    version: 1,
    workspace_reference_dirs: { a: Array.from({ length: 8 }, (_, i) => `C:\\dir${i}`) },
  });
  expect(fetcher).toHaveBeenCalledOnce();
});

it("rebases only local changes after 409, preserves concurrent effort and uses the new version", async () => {
  const payloads: unknown[] = [];
  const fresh = {
    ...defaults,
    version: 6,
    preset_defaults: { codex: { model_name: model, reasoning_effort: "medium" } },
  };
  vi.stubGlobal("fetch", async (_url: string, init: RequestInit) => {
    if (init.method === "GET") return Response.json(payloads.length ? fresh : defaults);
    payloads.push(JSON.parse(String(init.body)));
    if (payloads.length === 1) return Response.json({ message: "changed" }, { status: 409 });
    return Response.json({
      ...fresh,
      version: 7,
      selected_preset_id: null,
      preset_defaults: { codex: { model_name: null, reasoning_effort: "medium" } },
    });
  });
  await render("a");
  await act(async () =>
    editor.edit({
      selected_preset_id: null,
      preset_defaults: { codex: { model_name: null, reasoning_effort: "high" } },
    }),
  );
  expect(editor.base).toEqual(defaults);
  await act(async () => editor.save());
  expect(editor.status).toBe("conflict");
  expect(editor.error).toContain("409");
  await act(async () => editor.save());
  expect(payloads).toHaveLength(1);
  await act(async () => editor.reload());
  expect(editor.draft?.preset_defaults.codex).toEqual({
    model_name: null,
    reasoning_effort: "medium",
  });
  await act(async () => editor.save());
  expect(payloads).toEqual(
    [5, 6].map((version) => ({
      version,
      selected_preset_id: null,
      preset_defaults: { codex: { model_name: null } },
    })),
  );
  expect(editor.base?.version).toBe(7);
  expect(editor.status).toBe("saved");
  expect(editor.dirty).toBe(false);
});

it("drops stale GET and PATCH completions across A → B → A, and overlapping reloads", async () => {
  const waits: ((value: Response) => void)[] = [];
  vi.stubGlobal("fetch", () => new Promise<Response>((resolve) => waits.push(resolve)));
  const resolve = async (index: number, version: number) =>
    act(async () => {
      waits[index]?.(Response.json({ ...defaults, version }));
    });
  await render("a");
  await render("b");
  await resolve(1, 2);
  await resolve(0, 1);
  expect(editor.base?.version).toBe(2);
  await act(async () => editor.edit({ default_permission_mode: "auto" }));
  await act(async () => {
    void editor.save();
  });
  await render("a");
  await resolve(3, 4);
  await resolve(2, 3);
  expect(editor.base?.version).toBe(4);
  await act(async () => {
    void editor.reload();
    void editor.reload();
  });
  await resolve(5, 6);
  await resolve(4, 5);
  expect(editor.base?.version).toBe(6);
  expect(editor.status).toBe("ready");
});

it("A4 keeps global deltas and saves only the current workspace's directory draft", async () => {
  const patches: unknown[] = [];
  let server = defaults;
  vi.stubGlobal("fetch", async (_url: string, init: RequestInit) => {
    if (init.method === "PATCH") {
      const patch = JSON.parse(String(init.body));
      patches.push(patch);
      server = {
        ...server,
        ...patch,
        preset_defaults: {
          codex: { ...server.preset_defaults.codex, ...patch.preset_defaults.codex },
        },
        version: 6,
        workspace_reference_dirs: {
          ...server.workspace_reference_dirs,
          ...patch.workspace_reference_dirs,
        },
      };
    }
    return Response.json(server);
  });
  await render("a");
  await act(async () =>
    editor.edit({
      selected_preset_id: "gemini",
      default_permission_mode: "ask",
      preset_defaults: { codex: { model_name: "edited", reasoning_effort: "high" } },
      workspace_reference_dirs: { a: ["/a-draft"] },
    }),
  );
  await render("b");
  expect(editor.draft?.workspace_reference_dirs.b).toEqual(["/other"]);
  expect(editor.dirty).toBe(true);
  await act(async () => editor.edit({ workspace_reference_dirs: { b: ["/b-draft"] } }));
  await act(async () => editor.save());
  expect(editor.status).toBe("saved");
  expect(patches).toEqual([
    {
      version: 5,
      selected_preset_id: "gemini",
      default_permission_mode: "ask",
      preset_defaults: { codex: { model_name: "edited" } },
      workspace_reference_dirs: { b: ["/b-draft"] },
    },
  ]);
  await render("a");
  expect(editor.dirty).toBe(true);
  expect(editor.draft?.workspace_reference_dirs.a).toEqual(["/a-draft"]);
  await act(async () => editor.discard());
  expect(editor.dirty).toBe(false);
});

it("A6 flags concurrent changes to one global field and retains the local edit on reload", async () => {
  let server = defaults;
  vi.stubGlobal("fetch", async () => Response.json(server));
  await render("a");
  await act(async () => editor.edit({ default_permission_mode: "ask" }));
  server = { ...defaults, version: 6, default_permission_mode: "auto" };
  await render("b");
  expect(editor.status).toBe("conflict");
  expect(editor.base?.default_permission_mode).toBe("auto");
  expect(editor.draft?.default_permission_mode).toBe("ask");
  await act(async () => editor.reload());
  expect(editor.status).toBe("ready");
  expect(editor.draft?.default_permission_mode).toBe("ask");
});

it.each(["GET first", "PATCH first"])(
  "A6 applies the newest global version across workspaces (%s) without overwriting newer edits",
  async (order) => {
    const waits: ((value: Response) => void)[] = [];
    vi.stubGlobal("fetch", () => new Promise<Response>((resolve) => waits.push(resolve)));
    const v1 = { ...defaults, version: 1, default_permission_mode: "ask" };
    const v2 = {
      ...v1,
      version: 2,
      default_permission_mode: "auto",
      workspace_reference_dirs: { a: ["/canonical"], b: ["/other"] },
    };
    const deliver = (i: number, value: unknown) =>
      act(async () => waits[i]?.(Response.json(value)));
    await render("a");
    await deliver(0, v1);
    await act(async () =>
      editor.edit({
        default_permission_mode: "auto",
        workspace_reference_dirs: { a: ["/save-me"] },
      }),
    );
    await act(async () => {
      void editor.save();
    });
    await render("b");
    if (order === "GET first") {
      await deliver(2, v1);
      await act(async () =>
        editor.edit({
          selected_preset_id: "gemini",
          workspace_reference_dirs: { b: ["/b-draft"] },
        }),
      );
      await deliver(1, v2);
      expect(editor.draft?.selected_preset_id).toBe("gemini");
      expect(editor.draft?.workspace_reference_dirs.b).toEqual(["/b-draft"]);
      expect(editor.dirty).toBe(true);
    } else {
      await deliver(1, v2);
      await deliver(2, v1);
      expect(editor.dirty).toBe(false);
    }
    expect(editor.base).toEqual(v2);
    expect(editor.draft?.default_permission_mode).toBe("auto");
    expect(editor.draft?.workspace_reference_dirs.a).toEqual(["/canonical"]);
  },
);

it("freezes edited new Goal drafts, requires inherited FullAccess confirmation, and submits only current workspace references", async () => {
  const create = vi.fn(async () => true);
  const confirm = vi.fn().mockReturnValueOnce(false).mockReturnValueOnce(true);
  vi.stubGlobal("confirm", confirm);
  const props = {
    workspaceName: "A",
    workspaceId: "a",
    branch: null,
    presets: ["claude", "codex"].map((preset_id) => ({
      preset_id,
      label: preset_id,
      executable: preset_id,
      available: true,
      resolved_path: null,
      model_name: "factory",
      reasoning_effort: "medium",
      default_cli_model: null,
      supported_reasoning_efforts: ["medium", "high"],
    })),
    skills: [],
    activeGoal: null,
    processes: [],
    rootUsage: null,
    submitting: false,
    onCreateGoal: create,
    onSendMessage: vi.fn(),
    onUpdatePermission: vi.fn(),
    onOpenCli: vi.fn(),
  };
  await act(async () => root.render(<ChatComposer {...props} defaults={defaults} />));
  const text = host.querySelector("textarea");
  if (!text) throw Error("missing composer");
  await act(async () => {
    Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, "value")?.set?.call(
      text,
      "new goal",
    );
    text.dispatchEvent(new Event("input", { bubbles: true }));
  });
  await act(async () =>
    root.render(
      <ChatComposer
        {...props}
        defaults={{ ...defaults, selected_preset_id: "claude", default_permission_mode: "auto" }}
      />,
    ),
  );
  const send = () =>
    act(async () => host.querySelector<HTMLButtonElement>('[aria-label="发送消息"]')?.click());
  await send();
  expect(confirm).toHaveBeenCalledOnce();
  expect(create).not.toHaveBeenCalled();
  await send();
  expect(create).toHaveBeenCalledWith(
    expect.objectContaining({
      prompt: "new goal",
      model_name: model,
      preset_id: "codex",
      reasoning_effort: "high",
      permission_mode: "full_access",
      reference_dirs: ["/docs"],
    }),
  );
});
