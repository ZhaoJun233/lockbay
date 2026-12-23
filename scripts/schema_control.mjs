import assert from "node:assert/strict";
import fs from "node:fs";
import { fileURLToPath } from "node:url";

const EVENT_KINDS = ["goal_updated", "process_updated", "process_reaped", "process_ask_required", "review_completed"];
const PAYLOAD_SCHEMAS = {
  goal_updated: "AgentOsGoalSchema", process_updated: "AgentOsProcessSchema", process_reaped: "AgentOsProcessSchema",
  process_ask_required: "ProcessAskSchema", review_completed: "ReviewVerdictSchema",
};
const RESYNC_REASONS = ["missing_cursor", "epoch_mismatch", "pruned", "ahead_of_head", "gap_detected", "lagged"];
const LEGACY_TYPES = ["agent_status", "task_updated", "task_deleted", "approval_required", "approval_resolved", "workspace_changed", "workspaces_changed"];
const EVENT_ENVELOPE = ["created_at_ms", "epoch", "payload_version", "type", "workspace_id"];

function loadModule(ts, url, cache) {
  if (cache.has(url.href)) return cache.get(url.href);
  const path = fileURLToPath(url);
  const sf = ts.createSourceFile(path, fs.readFileSync(path, "utf8"), ts.ScriptTarget.Latest, true);
  assert.equal(sf.parseDiagnostics.length, 0, path);
  const vars = new Map(), imports = new Map();
  for (const stmt of sf.statements) {
    if (ts.isImportDeclaration(stmt) && ts.isStringLiteral(stmt.moduleSpecifier)) {
      for (const el of stmt.importClause?.namedBindings?.elements ?? []) {
        imports.set(el.name.text, { spec: stmt.moduleSpecifier.text, name: (el.propertyName ?? el.name).text });
      }
    }
    if (!ts.isVariableStatement(stmt)) continue;
    for (const decl of stmt.declarationList.declarations) if (ts.isIdentifier(decl.name)) vars.set(decl.name.text, decl.initializer);
  }
  const mod = { sf, url, vars, imports };
  cache.set(url.href, mod);
  return mod;
}

function resolveInit(ts, mod, name, cache) {
  if (mod.vars.has(name)) return { mod, init: mod.vars.get(name) };
  const imp = mod.imports.get(name);
  assert.ok(imp && imp.spec.startsWith("."), "unresolved identifier " + name);
  const target = new URL(imp.spec.endsWith(".ts") ? imp.spec : imp.spec + ".ts", mod.url);
  return resolveInit(ts, loadModule(ts, target, cache), imp.name, cache);
}

function resolved(ts, mod, expr, cache) {
  return ts.isIdentifier(expr) ? resolveInit(ts, mod, expr.text, cache) : { mod, init: expr };
}

function unwrapReadonly(ts, expr) {
  let node = expr;
  while (ts.isCallExpression(node) && ts.isPropertyAccessExpression(node.expression) && node.expression.name.text === "readonly") {
    node = node.expression.expression;
  }
  return node;
}

function callReceiver(ts, expr, method, calleeName) {
  const node = unwrapReadonly(ts, expr);
  assert.ok(ts.isCallExpression(node) && ts.isPropertyAccessExpression(node.expression), method + " call");
  assert.equal(node.expression.name.text, method);
  if (calleeName) assert.ok(ts.isIdentifier(node.expression.expression) && node.expression.expression.text === calleeName);
  return node;
}

function rawObject(ts, expr) {
  const node = unwrapReadonly(ts, expr);
  if (ts.isObjectLiteralExpression(node)) return node;
  const call = callReceiver(ts, node, "object", "z");
  assert.ok(ts.isObjectLiteralExpression(call.arguments[0]));
  return call.arguments[0];
}

function fields(ts, mod, expr, cache) {
  const r = resolved(ts, mod, expr, cache);
  const out = new Map();
  for (const prop of rawObject(ts, r.init).properties) {
    if (ts.isSpreadAssignment(prop)) {
      assert.ok(ts.isIdentifier(prop.expression));
      for (const [key, value] of fields(ts, r.mod, prop.expression, cache)) out.set(key, value);
    } else {
      assert.ok(ts.isPropertyAssignment(prop) && ts.isIdentifier(prop.name));
      out.set(prop.name.text, prop.initializer);
    }
  }
  return out;
}

function unionVariants(ts, expr, tag) {
  const call = callReceiver(ts, expr, "discriminatedUnion", "z");
  assert.ok(ts.isStringLiteral(call.arguments[0]) && call.arguments[0].text === tag);
  assert.ok(ts.isArrayLiteralExpression(call.arguments[1]));
  return call.arguments[1].elements;
}

function unionMembers(ts, expr) {
  const call = callReceiver(ts, expr, "union", "z");
  assert.ok(ts.isArrayLiteralExpression(call.arguments[0]));
  return call.arguments[0].elements.map((item) => {
    assert.ok(ts.isIdentifier(item));
    return item.text;
  });
}

function literalOf(ts, expr) {
  const call = callReceiver(ts, expr, "literal");
  assert.ok(ts.isStringLiteral(call.arguments[0]));
  return call.arguments[0].text;
}

function enumValues(ts, mod, expr, cache) {
  const r = resolved(ts, mod, expr, cache);
  const call = callReceiver(ts, r.init, "enum", "z");
  assert.ok(ts.isArrayLiteralExpression(call.arguments[0]));
  return call.arguments[0].elements.map((item) => {
    assert.ok(ts.isStringLiteral(item));
    return item.text;
  });
}

function decimalRegex(ts, expr) {
  let node = expr;
  while (ts.isCallExpression(node) && ts.isPropertyAccessExpression(node.expression)) {
    if (node.expression.name.text === "regex") {
      assert.ok(ts.isRegularExpressionLiteral(node.arguments[0]));
      return node.arguments[0].text;
    }
    node = node.expression.expression;
  }
  assert.fail("DecimalSeqSchema regex missing");
}

function deref(schema, defs) {
  let node = schema;
  while (node && node.$ref) {
    assert.match(node.$ref, /^#\/\$defs\/\w+$/);
    node = defs[node.$ref.slice(8)];
    assert.ok(node, "missing schema ref");
  }
  return node;
}

function checkControlWire(wire) {
  assert.ok(wire && Array.isArray(wire.oneOf) && wire.oneOf.length === 2, "control oneOf");
  const defs = wire.$defs ?? {}, variants = new Map();
  for (const entry of wire.oneOf) {
    const tag = entry.properties?.type?.const;
    assert.ok(tag && !variants.has(tag), "control variant tag");
    assert.deepEqual([...(entry.required ?? [])].sort(), ["type"]);
    const target = entry.$ref ? defs[entry.$ref.slice(8)] : entry;
    assert.ok(target?.properties, "control variant body " + tag);
    variants.set(tag, {
      props: { ...target.properties, type: entry.properties.type },
      required: [...new Set([...(target.required ?? []), ...entry.required])].sort(),
    });
  }
  assert.deepEqual([...variants.keys()].sort(), ["event", "resync_required"]);
  const event = variants.get("event"), eventKeys = ["created_at_ms", "epoch", "kind", "payload", "payload_version", "seq", "type", "workspace_id"];
  assert.deepEqual(Object.keys(event.props).sort(), eventKeys);
  assert.deepEqual(event.required, eventKeys);
  assert.equal(event.props.payload, true, "event payload schema");
  for (const key of ["epoch", "kind", "seq", "workspace_id"]) assert.equal(event.props[key].type, "string");
  for (const key of ["created_at_ms", "payload_version"]) assert.equal(event.props[key].type, "integer");
  const resync = variants.get("resync_required"), resyncKeys = ["epoch", "high_seq", "pruned_through", "reason", "type", "workspace_id"];
  assert.deepEqual(Object.keys(resync.props).sort(), resyncKeys);
  assert.deepEqual(resync.required, resyncKeys);
  for (const value of Object.values(resync.props)) assert.equal(value?.type, "string");
}

export function checkControlContracts(schemas, ts) {
  const cache = new Map();
  const mod = loadModule(ts, new URL("../frontend/src/types/agentOsControl.ts", import.meta.url), cache);
  assert.equal(decimalRegex(ts, mod.vars.get("DecimalSeqSchema")), "/^(0|[1-9][0-9]*)$/");
  const positive = mod.vars.get("PositiveDecimalSeqSchema")?.getText() ?? "";
  assert.ok(positive.includes("DecimalSeqSchema.refine") && positive.includes('value !== "0"'), "PositiveDecimalSeqSchema");
  assert.deepEqual([...enumValues(ts, mod, mod.vars.get("ResyncReasonSchema"), cache)].sort(), [...RESYNC_REASONS].sort());
  const envelope = fields(ts, mod, mod.vars.get("eventEnvelope"), cache);
  assert.deepEqual([...envelope.keys()].sort(), EVENT_ENVELOPE);
  assert.equal(literalOf(ts, envelope.get("type")), "event");
  assert.equal(envelope.get("workspace_id").getText(), "z.string()");
  assert.equal(envelope.get("epoch").getText(), "z.string()");
  assert.equal(envelope.get("payload_version").getText(), "z.number().int().min(1).max(Number.MAX_SAFE_INTEGER)");
  assert.equal(envelope.get("created_at_ms").getText(), "z.number().int().nonnegative().max(Number.MAX_SAFE_INTEGER)");
  const variants = unionVariants(ts, mod.vars.get("WorkspaceEventFrameSchema"), "kind");
  assert.equal(variants.length, EVENT_KINDS.length);
  const kinds = [];
  for (const variant of variants) {
    const f = fields(ts, mod, variant, cache);
    assert.deepEqual([...f.keys()].sort(), [...EVENT_ENVELOPE, "kind", "seq", "payload"].sort());
    assert.equal(literalOf(ts, f.get("type")), "event");
    const kind = literalOf(ts, f.get("kind"));
    assert.ok(PAYLOAD_SCHEMAS[kind], "unexpected control kind " + kind);
    kinds.push(kind);
    assert.equal(f.get("seq").getText(), "PositiveDecimalSeqSchema");
    assert.equal(f.get("payload").getText(), PAYLOAD_SCHEMAS[kind]);
  }
  assert.deepEqual(kinds.sort(), [...EVENT_KINDS].sort());
  const resync = fields(ts, mod, mod.vars.get("ResyncRequiredFrameSchema"), cache);
  assert.deepEqual([...resync.keys()].sort(), ["epoch", "high_seq", "pruned_through", "reason", "type", "workspace_id"]);
  assert.equal(literalOf(ts, resync.get("type")), "resync_required");
  assert.equal(resync.get("workspace_id").getText(), "z.string()");
  assert.equal(resync.get("epoch").getText(), "z.string()");
  assert.equal(resync.get("pruned_through").getText(), "DecimalSeqSchema");
  assert.equal(resync.get("high_seq").getText(), "DecimalSeqSchema");
  assert.equal(resync.get("reason").getText(), "ResyncReasonSchema");
  assert.deepEqual(unionMembers(ts, mod.vars.get("WorkspaceControlWsFrameSchema")).sort(), ["WorkspaceEventFrameSchema", "ResyncRequiredFrameSchema"].sort());
  checkControlWire(schemas.workspace_control_ws_frame);
  console.log("[OK] WorkspaceControlWsFrameSchema matches workspace_control_ws_frame");
}

export function checkLegacyWsEvent(schemas, ts) {
  const cache = new Map();
  const mod = loadModule(ts, new URL("../frontend/src/types/protocol.ts", import.meta.url), cache);
  const legacy = resolved(ts, mod, mod.vars.get("WsEventSchema"), cache);
  const variants = unionVariants(ts, legacy.init, "type");
  assert.equal(variants.length, LEGACY_TYPES.length);
  const front = new Map();
  for (const variant of variants) {
    const f = fields(ts, mod, variant, cache);
    const tag = literalOf(ts, f.get("type"));
    assert.ok(!front.has(tag), "duplicate legacy type " + tag);
    const keys = (tag === "workspaces_changed" ? ["payload", "type"] : ["payload", "type", "workspace_id"]).sort();
    assert.deepEqual([...f.keys()].sort(), keys, "legacy variant " + tag);
    if (tag !== "workspaces_changed") assert.equal(f.get("workspace_id").getText(), "z.string()");
    const payload = resolved(ts, mod, f.get("payload"), cache);
    front.set(tag, { keys: [...fields(ts, payload.mod, payload.init, cache).keys()].sort(), payload });
  }
  const wire = schemas.ws_event;
  assert.ok(wire && Array.isArray(wire.oneOf) && wire.oneOf.length === LEGACY_TYPES.length, "ws_event oneOf");
  const defs = wire.$defs ?? {}, back = new Map();
  for (const entry of wire.oneOf) {
    const tag = entry.properties?.type?.const;
    assert.ok(tag && !back.has(tag), "ws_event variant tag");
    const keys = Object.keys(entry.properties ?? {}).sort();
    assert.deepEqual([...(entry.required ?? [])].sort(), keys, `${tag} legacy fields required`);
    back.set(tag, { keys, payload: deref(entry.properties?.payload, defs) });
  }
  assert.deepEqual([...front.keys()].sort(), [...LEGACY_TYPES].sort());
  assert.deepEqual([...back.keys()].sort(), [...LEGACY_TYPES].sort());
  for (const tag of LEGACY_TYPES) {
    const f = front.get(tag), b = back.get(tag);
    assert.ok(b.payload?.properties, "ws_event payload missing " + tag);
    assert.deepEqual(Object.keys(b.payload.properties).sort(), f.keys, `${tag} payload field drift`);
    assert.deepEqual([...(b.payload.required ?? [])].sort(), f.keys, `${tag} payload required drift`);
  }
  const taskPayload = front.get("task_updated").payload, agentPayload = front.get("agent_status").payload;
  const taskFront = fields(ts, taskPayload.mod, taskPayload.init, cache);
  const taskStatus = deref(back.get("task_updated").payload.properties.status, defs);
  assert.deepEqual([...taskStatus.enum].sort(), [...enumValues(ts, taskPayload.mod, taskFront.get("status"), cache)].sort(), "TaskStatus enum drift");
  const agentFront = fields(ts, agentPayload.mod, agentPayload.init, cache);
  assert.deepEqual([...enumValues(ts, agentPayload.mod, agentFront.get("status"), cache)].sort(), ["FAILED", "IDLE", "RUNNING", "STOPPED", "VERIFYING", "WAITING_APPROVAL"]);
  assert.deepEqual([...enumValues(ts, agentPayload.mod, agentFront.get("preset_id"), cache)].sort(), ["claude", "codex", "custom", "gemini", "shell"]);
  console.log("[OK] WsEventSchema matches ws_event legacy 7 variants");
}
