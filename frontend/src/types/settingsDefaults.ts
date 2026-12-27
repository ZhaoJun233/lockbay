import { z } from "zod";
import { PermissionModeSchema } from "./agentOs";
import { SafeIdSchema } from "./protocol";

const count = z.number().int().nonnegative().safe();
export const OfficialPreset = z.enum(["claude", "codex", "gemini"]);
export const ReasoningEffort = z.enum(["low", "medium", "high", "xhigh"]);
const byteLength = (s: string) => new TextEncoder().encode(s).length;
const model = z
  .string()
  .regex(/^[\p{L}\p{N}][\p{L}\p{N} ._:+/-]*$/u)
  .refine(
    (s) =>
      byteLength(s) <= 128 &&
      !s.includes("..") &&
      !s.includes(":/") &&
      s.split("/").every((part) => part.trim() !== "" && part.trim() !== "."),
  );
export const ReferenceDir = z
  .string()
  .regex(/^(?:\/|[A-Za-z]:[\\/]|\\\\)/)
  .refine((s) => !/\p{Cc}/u.test(s) && byteLength(s) <= 4096);
const directories = z.record(SafeIdSchema, z.array(ReferenceDir).max(8));
const preset = z
  .object({ model_name: model.nullable(), reasoning_effort: ReasoningEffort.nullable() })
  .strict();
const common = {
  schema_version: z.literal(1),
  selected_preset_id: OfficialPreset.nullable(),
  default_permission_mode: PermissionModeSchema,
  workspace_reference_dirs: directories,
};
export const SettingsSchema = z
  .object({ ...common, version: count, preset_defaults: z.partialRecord(OfficialPreset, preset) })
  .strict();
export type SettingsDefaults = z.infer<typeof SettingsSchema>;
export const DefaultsPatchSchema = z
  .object({ ...common, preset_defaults: z.partialRecord(OfficialPreset, preset.partial()) })
  .strict()
  .partial()
  .extend({ version: count });
export type DefaultsPatch = z.infer<typeof DefaultsPatchSchema>;

const logPath = (suffix: string) =>
  z
    .string()
    .refine(
      (value) =>
        value.replaceAll("\\", "/").endsWith(`/logs${suffix}`) ||
        value.replaceAll("\\", "/") === `logs${suffix}`,
    )
    .transform(() => `<data_dir>/logs${suffix}`);
export const DiagnosticsSchema = z
  .object({
    listen_address: z.string().regex(/^127\.0\.0\.1:\d{1,5}$/),
    memory_enabled: z.boolean(),
    memory_max_bytes: count.nullable(),
    startup_worktree_ttl_ms: count,
    effective_worktree_ttl_ms: count.max(604800000),
    logs_dir: logPath(""),
    log_filename_pattern: z.literal("lockbayd.YYYY-MM-DD.log"),
    log_level: z.enum(["error", "warn", "info", "debug", "trace", "off"]),
    log_format: z.enum(["text", "json"]),
    log_retention: count.min(1).max(90),
    crash_log: logPath("/crash.log"),
    cli_crash_log: logPath("/cli-crash.log"),
    active_goals_count: count,
    active_processes_count: count,
  })
  .strict();
export type Diagnostics = z.infer<typeof DiagnosticsSchema>;

export const SimulationRequestSchema = z
  .object({
    ws_id: SafeIdSchema,
    permission_mode: PermissionModeSchema,
    command: z.string().refine((s) => !!s.trim() && !s.includes("\0") && byteLength(s) <= 4096),
  })
  .strict();
export const SimulationSchema = z
  .object({
    risk_level: z.enum(["SAFE", "NEEDS_CONTEXT", "REQUIRES_APPROVAL", "BLOCKED"]),
    needs_context: z.boolean(),
    authorized: z.literal(false),
    reason: z.string().min(1).max(512),
  })
  .strict();

const ProviderCapabilityScenarioSchema = z.enum([
  "launch",
  "resume",
  "root_ask",
  "root_accept_edits",
  "root_full_access",
  "worker",
  "probe",
  "reviewer",
]);

const ProviderCapabilityCellSchema = z
  .object({
    scenario: ProviderCapabilityScenarioSchema,
    supported: z.boolean(),
    reason: z.string().nullable(),
  })
  .strict();

const ProviderDiagnosticSchema = z
  .object({
    provider: OfficialPreset,
    available: z.boolean(),
    version: z.string().nullable(),
    supported_modes: z.array(z.enum(["launch", "resume"])).readonly(),
    capabilities: z.array(ProviderCapabilityCellSchema).readonly(),
    error: z.enum(["not_installed", "probe_failed", "version_unverified"]).nullable(),
    unsupported_reasons: z.array(z.string()).readonly(),
  })
  .strict();
export type ProviderDiagnostic = z.infer<typeof ProviderDiagnosticSchema>;

export const ProviderDiagnosticsSchema = z
  .object({
    schema_version: z.literal(1),
    providers: z.array(ProviderDiagnosticSchema).readonly(),
  })
  .strict();
