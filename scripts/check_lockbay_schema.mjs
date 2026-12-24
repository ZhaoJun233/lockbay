import { checkAgent } from "./schema_agent.mjs";
import { checkControlContracts, checkLegacyWsEvent } from "./schema_control.mjs";
import { checkFrontContracts } from "./schema_front.mjs";
import { AGENT_MAPPING, EXEMPT_KEYS, FRONT_CONTRACT_KEYS, FRONT_REQUEST_KEYS, LEGACY_KEYS, REQUEST_KEYS, registeredKeys } from "./schema_manifest.mjs";
import { assertSupportedSchemas } from "./schema_wire.mjs";
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import fs from "node:fs";
import { createRequire } from "node:module";
import { resolve } from "node:path";
import { fileURLToPath } from "node:url";

const require = createRequire(new URL("../frontend/package.json", import.meta.url));
const ts = require("typescript");
const target = process.env.CARGO_TARGET_DIR ?? fileURLToPath(new URL("../target/", import.meta.url));
const daemon = process.argv[2] ?? resolve(target, "debug", process.platform === "win32" ? "lockbayd.exe" : "lockbayd");
const schemas = JSON.parse(execFileSync(daemon, ["--print-schema"], { encoding: "utf8" }));
assertSupportedSchemas(schemas);
const registered = registeredKeys();
const agentKeys = Object.values(AGENT_MAPPING).flatMap((roots) => Object.values(roots));
for (const [label, keys] of [["legacy", LEGACY_KEYS], ["request", REQUEST_KEYS], ["agent", agentKeys], ["front", FRONT_CONTRACT_KEYS], ["frontRequest", FRONT_REQUEST_KEYS], ["exempt", Object.keys(EXEMPT_KEYS)]]) {
  for (const key of keys) assert.ok(typeof key === "string" && key.length > 0, label + " key");
}
assert.equal(new Set(registered).size, registered.length, "duplicate schema manifest key");
const expected = new Set(registered);
const actual = new Set(Object.keys(schemas));
assert.deepEqual([...expected].filter((k) => !actual.has(k)).sort(), [], "registered keys missing from backend --print-schema");
assert.deepEqual([...actual].filter((k) => !expected.has(k)).sort(), [], "unregistered keys exported by backend --print-schema");
const contracts = new Map();

// Look through the readonly/nullish wrappers, but only accept literal Zod objects.
function findShape(expr) {
  if (!ts.isCallExpression(expr) || !ts.isPropertyAccessExpression(expr.expression)) return;
  const callee = expr.expression;
  if (callee.name.text === "object" && ts.isIdentifier(callee.expression) && callee.expression.text === "z") {
    const obj = expr.arguments[0];
    assert.ok(obj && ts.isObjectLiteralExpression(obj));
    return obj.properties.map((p) => {
      assert.ok(ts.isPropertyAssignment(p) && ts.isIdentifier(p.name));
      return p.name.text;
    });
  }
  return findShape(callee.expression);
}

for (const name of ["workspaces", "requests", "protocol", "workspaceFiles", "designModeSchemas", "personal"]) {
  const path = fileURLToPath(new URL(`../frontend/src/types/${name}.ts`, import.meta.url));
  const doc = ts.createSourceFile(path, fs.readFileSync(path, "utf8"), ts.ScriptTarget.Latest);
  for (const stmt of doc.statements.filter(ts.isVariableStatement)) {
    for (const decl of stmt.declarationList.declarations) {
      const keys = decl.initializer && findShape(decl.initializer);
      if (keys) contracts.set(decl.name.getText(doc), keys.sort());
    }
  }
}

const pairs = [
  ["discovery", schemas.discovery, "DiscoverySchema"],
  ["discovery", schemas.discovery.$defs.Agent, "PersonalAgentSchema"],
  ["servers", schemas.servers, "ServersSchema"],
  ["servers", schemas.servers.$defs.Server, "ServerSchema"],
  ["jobs", schemas.jobs, "JobsSchema"],
  ["jobs", schemas.jobs.$defs.Job, "JobSchema"],
  ["records", schemas.records, "RecordsSchema"],
  ["memory_record", schemas.memory_record, "MemoryRecordSchema"],
  ["memory_record", schemas.memory_record.$defs.Provenance, "ProvenanceSchema"],
  ["deleted_record", schemas.deleted_record, "DeletedRecordSchema"],
  ["health", schemas.health, "HealthResponseSchema"],
  ["health", schemas.health.$defs.WorkspaceInfo, "WorkspaceInfoSchema"],
  ["health", schemas.health.$defs.MetadataVersion, "MetadataVersion"],
  ["snapshot", schemas.snapshot, "WorkspacesSnapshotResponseSchema"],
  ["snapshot", schemas.snapshot.$defs.Summary, "WorkspaceSummarySchema"],
  ["close", schemas.close, "CloseWorkspaceResponseSchema"],
  ["agents", schemas.agents, "AgentsSnapshotResponseSchema"],
  ["agents", schemas.agents.$defs.AgentSlot, "AgentSlotStateSchema"],
  ["listing", schemas.listing, "WorkspaceFilesResponseSchema"],
  ["listing", schemas.listing.$defs.Entry, "WorkspaceFileEntrySchema"],
  ["preview", schemas.preview, "WorkspaceFilePreviewResponseSchema"],
  ["written", schemas.written, "WriteWorkspaceFileResponseSchema"],
  ["diff", schemas.diff, "WorktreeDiffResponseSchema"],
  ["diff", schemas.diff.$defs.DiffFile, "DiffFileStatSchema"],
  ["merged", schemas.merged, "MergeResultSchema"],
  ["removed", schemas.removed, "RemoveWorktreeResponseSchema"],
  ["task", schemas.task, "TaskSpecSchema"],
  ["task", schemas.task.$defs.DesignAssets, "DesignAssetsSchema"],
  ["deleted_task", schemas.deleted_task, "DeleteTaskResponseSchema"],
  ["task_log", schemas.task_log, "TaskLogResponseSchema"],
  ["browse", schemas.browse, "DirectoryBrowseResponseSchema"],
  ["browse", schemas.browse.$defs.DirectoryEntry, "DirectoryEntrySchema"],
  ["preset", schemas.preset, "CliPresetStatusSchema"],
  ["cdp_status", schemas.cdp_status, "CdpStatusResponseSchema"],
  ["ports", schemas.ports, "PreviewPortsResponseSchema"],
  ["ports", schemas.ports.$defs.LocalPort, "LocalPortCandidateSchema"],
  ["killed", schemas.killed, "KillAgentResponseSchema"],
  ["approval", schemas.approval, "ApprovalRequestSchema"],
  ["schedule_state", schemas.schedule_state, "OrchestratorStateResponseSchema"],
  ["preview_session", schemas.preview_session, "PreviewSessionInfoSchema"],
  ["closed_session", schemas.closed_session, "ClosePreviewSessionResponseSchema"],
  ["design_note", schemas.design_note, "DesignNoteResponseSchema"],
];
for (const [key, wire, name] of pairs) {
  assert.ok(wire && wire.properties, `${key}: missing backend schema`);
  assert.deepEqual(Object.keys(wire.properties).sort(), contracts.get(name), `${name}: wire field drift`);
  assert.deepEqual([...wire.required].sort(), contracts.get(name), `${name}: response omitted a field`);
}
assert.deepEqual([...new Set(pairs.map(([key]) => key))].sort(), LEGACY_KEYS.slice().sort(), "legacy pair manifest drift");
console.log(`[OK] ${pairs.length} serialized DTO field sets match the frontend.`);
const requests = [["start", schemas.start, "StartAgentRequestSchema"], ["decision", schemas.decision, "ResolveApprovalRequestSchema"], ["schedule_config", schemas.schedule_config, "StartOrchestratorRequestSchema"],
  ["new_record", schemas.new_record, "NewRecordSchema"],
  ["new_session", schemas.new_session, "CreatePreviewSessionRequestSchema"], ["new_note", schemas.new_note, "CreateDesignNoteRequestSchema"],
  ["new_note", schemas.new_note.$defs.Viewport, "DesignViewportSchema"], ["new_note", schemas.new_note.$defs.Rect, "DesignBoundingRectSchema"], ["new_note", schemas.new_note.$defs.Hint, "DesignSourceHintSchema"]];
for (const [key, wire, name] of requests) {
  assert.ok(wire && wire.properties, `${key}: missing backend request schema`);
  assert.deepEqual(Object.keys(wire.properties).sort(), contracts.get(name), `${name}: request field drift`);
}
assert.deepEqual([...new Set(requests.map(([key]) => key))].sort(), REQUEST_KEYS.slice().sort(), "request manifest drift");
console.log(`[OK] ${requests.length} request and nested DTO field sets match the frontend.`);

checkAgent(schemas, ts);
checkControlContracts(schemas, ts);
checkLegacyWsEvent(schemas, ts);
checkFrontContracts(schemas, ts);
