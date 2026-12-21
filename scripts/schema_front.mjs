import assert from "node:assert/strict";
import fs from "node:fs";
import { fileURLToPath } from "node:url";

const ZOD_CONTRACTS = [
  ["diagnostics", "types/settingsDefaults.ts", "DiagnosticsSchema"],
  ["provider_diagnostics", "types/settingsDefaults.ts", "ProviderDiagnosticsSchema"],
  ["policy_simulation", "types/settingsDefaults.ts", "SimulationSchema"],
  ["policy_simulation_request", "types/settingsDefaults.ts", "SimulationRequestSchema"],
  ["ui_defaults", "types/settingsDefaults.ts", "SettingsSchema"],
  ["ui_defaults_patch", "types/settingsDefaults.ts", "DefaultsPatchSchema"],
  ["ws_ticket", "types/workspaces.ts", "WsTicketResponseSchema"],
  ["shutdown_active", "hooks/shutdownCoordinator.ts", "ShutdownActiveResponseSchema"],
];

function packageFile(relative) {
  return fileURLToPath(new URL("../frontend/src/" + relative, import.meta.url));
}

function parseFile(ts, relative) {
  const path = packageFile(relative);
  const text = fs.readFileSync(path, "utf8");
  const sf = ts.createSourceFile(path, text, ts.ScriptTarget.Latest, true);
  assert.equal(sf.parseDiagnostics.length, 0, relative);
  return { sf, text };
}

function findNode(ts, node, predicate) {
  if (predicate(node)) return node;
  let found = null;
  ts.forEachChild(node, (child) => {
    if (found) return;
    const result = findNode(ts, child, predicate);
    if (result) found = result;
  });
  return found;
}

function variableInitializer(sf, ts, name) {
  for (const stmt of sf.statements) {
    if (!ts.isVariableStatement(stmt)) continue;
    for (const decl of stmt.declarationList.declarations) {
      if (ts.isIdentifier(decl.name) && decl.name.text === name) {
        assert.ok(decl.initializer, "missing initializer " + name);
        return decl.initializer;
      }
    }
  }
  assert.fail("unresolved variable " + name);
}

function objectKeys(ts, obj) {
  assert.ok(ts.isObjectLiteralExpression(obj), "expected object literal");
  const keys = [];
  for (const prop of obj.properties) {
    assert.ok(ts.isPropertyAssignment(prop) || ts.isShorthandPropertyAssignment(prop));
    assert.ok(ts.isIdentifier(prop.name) || ts.isStringLiteral(prop.name));
    keys.push(prop.name.text);
  }
  return keys;
}

function shapeKeys(ts, sf, expression) {
  const keys = new Set();
  const addObject = (obj) => {
    assert.ok(ts.isObjectLiteralExpression(obj), "expected object literal");
    for (const prop of obj.properties) {
      if (ts.isSpreadAssignment(prop)) {
        assert.ok(ts.isIdentifier(prop.expression));
        const spread = variableInitializer(sf, ts, prop.expression.text);
        assert.ok(ts.isObjectLiteralExpression(spread), "unsupported spread source");
        for (const key of objectKeys(ts, spread)) keys.add(key);
      } else if (ts.isPropertyAssignment(prop) || ts.isShorthandPropertyAssignment(prop)) {
        assert.ok(ts.isIdentifier(prop.name) || ts.isStringLiteral(prop.name));
        keys.add(prop.name.text);
      } else {
        assert.fail("unsupported object member");
      }
    }
  };
  const walk = (node) => {
    if (ts.isObjectLiteralExpression(node)) {
      addObject(node);
      return;
    }
    assert.ok(ts.isCallExpression(node), "unsupported schema expression " + node.getText());
    const callee = node.expression;
    assert.ok(ts.isPropertyAccessExpression(callee), "unsupported schema call");
    const method = callee.name.text;
    if (method === "object" && ts.isIdentifier(callee.expression) && callee.expression.text === "z") {
      addObject(node.arguments[0]);
      return;
    }
    if (method === "extend") {
      walk(callee.expression);
      addObject(node.arguments[0]);
      return;
    }
    if (["partial", "strict", "readonly", "passthrough"].includes(method)) {
      walk(callee.expression);
      return;
    }
    assert.fail("unsupported schema method " + method);
  };
  walk(expression);
  return keys;
}

function postObjectKeys(ts, sf, propertyName) {
  const property = findNode(
    ts,
    sf,
    (node) =>
      ts.isPropertyAssignment(node) &&
      ts.isIdentifier(node.name) &&
      node.name.text === propertyName,
  );
  assert.ok(property, "unresolved API property " + propertyName);
  const call = findNode(
    ts,
    property.initializer,
    (node) =>
      ts.isCallExpression(node) &&
      ((ts.isPropertyAccessExpression(node.expression) &&
        node.expression.name.text === "post") ||
        (ts.isIdentifier(node.expression) && node.expression.text === "post")) &&
      node.arguments.length >= 3 &&
      ts.isObjectLiteralExpression(node.arguments[node.arguments.length - 1]),
  );
  assert.ok(call, "unresolved post contract " + propertyName);
  return objectKeys(ts, call.arguments[call.arguments.length - 1]);
}

export function checkFrontContracts(schemas, ts) {
  for (const [wireKey, relative, schemaName] of ZOD_CONTRACTS) {
    const wire = schemas[wireKey];
    assert.ok(wire && wire.properties, "missing " + wireKey);
    const { sf } = parseFile(ts, relative);
    const keys = [...shapeKeys(ts, sf, variableInitializer(sf, ts, schemaName))].sort();
    assert.deepEqual(
      Object.keys(wire.properties).sort(),
      keys,
      `${wireKey} (${schemaName}) frontend Zod field drift`,
    );
  }
  const { sf: agentOs } = parseFile(ts, "services/agentOsApi.ts");
  for (const [wireKey, propertyName] of [
    ["goal_message", "sendGoalMessage"],
    ["process_message", "messageProcess"],
    ["desktop_reply_ask", "replyAsk"],
  ]) {
    const keys = [...new Set(postObjectKeys(ts, agentOs, propertyName))].sort();
    assert.deepEqual(
      Object.keys(schemas[wireKey].properties).sort(),
      keys,
      `${wireKey} frontend request field drift`,
    );
  }
  const { text: auditText } = parseFile(ts, "services/worktreesAuditApi.ts");
  const auditKeys = new Set();
  for (const match of auditText.matchAll(/params\.set\(\s*"([^"]+)"/g)) auditKeys.add(match[1]);
  if (/new URLSearchParams\(\{\s*limit\s*:/.test(auditText)) auditKeys.add("limit");
  assert.ok(auditKeys.size >= 6, "audit query fields unresolved");
  assert.deepEqual(
    Object.keys(schemas.audit_query.properties).sort(),
    [...auditKeys].sort(),
    "audit_query frontend request field drift",
  );
  const { text: usageText } = parseFile(ts, "services/usageLedgerApi.ts");
  const usageMatch = usageText.match(/usage\/summary\?([^`"']+)/);
  assert.ok(usageMatch, "usage query fields unresolved");
  const usageKeys = [
    ...new Set(
      usageMatch[1]
        .split("&")
        .map((part) => part.split("=")[0])
        .filter(Boolean),
    ),
  ].sort();
  assert.deepEqual(
    Object.keys(schemas.usage_query.properties).sort(),
    usageKeys,
    "usage_query frontend request field drift",
  );
  const { sf: hub } = parseFile(ts, "services/skillsHubApi.ts");
  const probeKeys = postObjectKeys(ts, hub, "probe").sort();
  assert.deepEqual(
    Object.keys(schemas.mcp_hub_probe.properties ?? {}).sort(),
    probeKeys,
    "mcp_hub_probe frontend request field drift",
  );
}
