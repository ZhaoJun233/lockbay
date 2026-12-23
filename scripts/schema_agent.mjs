import assert from "node:assert/strict";
import fs from "node:fs";
import { compare } from "./schema_wire.mjs";
import { AGENT_MAPPING } from "./schema_manifest.mjs";

const ALLOWED_RECORD_KEY_PATTERNS = ["/^[A-Z]{3}$/"];

function isInferAlias(node, ts) {
  const type = node.type;
  return (
    type &&
    ts.isTypeReferenceNode(type) &&
    ["z.infer", "z.input"].includes(type.typeName.getText())
  );
}

export function checkAgent(schemas, ts) {
  const declarations = new Map();
  const inferAliases = new Set();
  const covered = new Set();
  for (const file of [...Object.keys(AGENT_MAPPING), "protocol"]) {
    const path = new URL("../frontend/src/types/" + file + ".ts", import.meta.url);
    const doc = ts.createSourceFile(
      path.pathname,
      fs.readFileSync(path, "utf8"),
      ts.ScriptTarget.Latest,
      true,
    );
    assert.equal(doc.parseDiagnostics.length, 0, file);
    for (const stmt of doc.statements) {
      if (ts.isImportDeclaration(stmt)) {
        for (const imported of stmt.importClause?.namedBindings?.elements ?? []) {
          const source = stmt.moduleSpecifier.text;
          if (!source.startsWith("./")) continue;
          declarations.set(
            file + "." + imported.name.text,
            source.slice(2) + "." + (imported.propertyName ?? imported.name).text,
          );
        }
      }
      if (ts.isInterfaceDeclaration(stmt)) declarations.set(file + "." + stmt.name.text, stmt);
      if (ts.isTypeAliasDeclaration(stmt)) {
        const key = file + "." + stmt.name.text;
        declarations.set(key, stmt);
        if (isInferAlias(stmt, ts)) inferAliases.add(key);
      }
      if (ts.isVariableStatement(stmt)) {
        for (const decl of stmt.declarationList.declarations) {
          if (ts.isIdentifier(decl.name)) declarations.set(file + "." + decl.name.text, decl.initializer);
        }
      }
    }
  }
  function resolve(key) {
    covered.add(key);
    const node = declarations.get(key);
    assert.ok(node, "unresolved declaration " + key);
    if (typeof node === "string") return resolve(node);
    return parse(node, key.split(".")[0]);
  }
  function parse(node, file) {
    const read = (child) => parse(child, file);
    const fail = () => assert.fail(file + ": unsupported contract " + node.getText());
    if (ts.isIdentifier(node)) return resolve(file + "." + node.text);
    if (ts.isTypeAliasDeclaration(node)) return read(node.type);
    if (ts.isInterfaceDeclaration(node)) {
      assert.ok(!node.heritageClauses);
      const fields = {};
      for (const member of node.members) {
        assert.ok(ts.isPropertySignature(member) && ts.isIdentifier(member.name) && member.type);
        fields[member.name.text] = { ...read(member.type), optional: !!member.questionToken };
      }
      return { kind: "object", fields };
    }
    if (ts.isTypeOperatorNode(node) && node.operator === ts.SyntaxKind.ReadonlyKeyword) {
      return read(node.type);
    }
    if (ts.isArrayTypeNode(node)) return { kind: "array", item: read(node.elementType) };
    if (ts.isUnionTypeNode(node)) {
      const rest = node.types.filter((t) => t.getText() !== "null");
      assert.equal(rest.length, 1);
      assert.equal(node.types.length, 2);
      return { ...read(rest[0]), nullable: true };
    }
    // 解析 z.infer<typeof X> 与真实类型别名声明，禁止硬编码绕过别名定义。
    if (ts.isTypeReferenceNode(node)) {
      const name = node.typeName.getText();
      if (name === "z.infer" || name === "z.input") {
        const arg = node.typeArguments?.[0];
        assert.ok(arg && ts.isTypeQueryNode(arg) && ts.isIdentifier(arg.exprName));
        return resolve(file + "." + arg.exprName.text);
      }
      assert.ok(!node.typeArguments, "unexpected generic type reference " + name);
      return resolve(file + "." + name);
    }
    if (node.kind === ts.SyntaxKind.StringKeyword) return { kind: "string" };
    if (node.kind === ts.SyntaxKind.NumberKeyword) return { kind: "integer" };
    if (node.kind === ts.SyntaxKind.BooleanKeyword) return { kind: "boolean" };
    if (
      ts.isPropertyAccessExpression(node) &&
      ts.isPropertyAccessExpression(node.expression) &&
      node.expression.name.text === "shape"
    ) {
      const field = read(node.expression.expression).fields[node.name.text];
      assert.ok(field);
      return field;
    }
    if (ts.isObjectLiteralExpression(node)) {
      const fields = {};
      for (const prop of node.properties) {
        if (ts.isSpreadAssignment(prop)) {
          assert.ok(ts.isIdentifier(prop.expression));
          const spread = read(prop.expression);
          assert.equal(spread.kind, "shape");
          Object.assign(fields, spread.fields);
        } else if (ts.isShorthandPropertyAssignment(prop)) {
          fields[prop.name.text] = read(prop.name);
        } else if (ts.isPropertyAssignment(prop) && ts.isIdentifier(prop.name)) {
          fields[prop.name.text] = read(prop.initializer);
        } else fail();
      }
      return { kind: "shape", fields };
    }
    if (!ts.isCallExpression(node) || !ts.isPropertyAccessExpression(node.expression)) return fail();
    const method = node.expression.name.text;
    const receiver = node.expression.expression;
    const [arg, second] = node.arguments;
    if (receiver.getText() === "z") {
      if (["string", "number", "boolean", "unknown"].includes(method)) return { kind: method };
      if (method === "object") {
        const shape = read(arg);
        assert.equal(shape.kind, "shape");
        return { ...shape, kind: "object" };
      }
      if (method === "array") return { kind: "array", item: read(arg) };
      if (method === "record") {
        const key = read(arg);
        assert.equal(key.kind, "string");
        assert.ok(!key.nullable && !key.optional && key.value === undefined && key.values === undefined);
        const constraints = key.constraints ?? [];
        if (constraints.length > 0) {
          assert.equal(constraints.length, 1, "record key has stacked constraints: " + constraints.join(", "));
          assert.ok(
            ALLOWED_RECORD_KEY_PATTERNS.includes(constraints[0]),
            "record key constraint not explicitly modeled: " + constraints[0],
          );
        }
        return { kind: "record", item: read(second) };
      }
      if (method === "literal") {
        const value = JSON.parse(arg.getText());
        return { kind: typeof value === "number" ? "integer" : typeof value, value };
      }
      if (method === "enum") {
        assert.ok(ts.isArrayLiteralExpression(arg));
        return {
          kind: "string",
          values: arg.elements.map((e) => {
            assert.ok(ts.isStringLiteral(e));
            return e.text;
          }),
        };
      }
      if (method === "discriminatedUnion") {
        assert.equal(arg.text, "type");
        assert.ok(ts.isArrayLiteralExpression(second));
        return { kind: "union", variants: second.elements.map(read) };
      }
      return fail();
    }
    const base = read(receiver);
    if (method === "extend") {
      const extra = read(arg);
      assert.equal(extra.kind, "shape");
      assert.equal(base.kind, "object");
      return { ...base, fields: { ...base.fields, ...extra.fields } };
    }
    if (method === "nullable" || method === "optional") {
      return {
        ...base,
        [method]: true,
        wrappers: [...(base.wrappers ?? []), method],
      };
    }
    if (method === "int") return { ...base, kind: "integer" };
    if (method === "unwrap") {
      const wrappers = [...(base.wrappers ?? [])];
      wrappers.pop();
      return {
        ...base,
        wrappers,
        nullable: wrappers.includes("nullable"),
        optional: wrappers.includes("optional"),
      };
    }
    const constraints = [...(base.constraints ?? [])];
    if (method === "regex") {
      constraints.push(arg.getText());
    } else if (
      [
        "datetime", "endsWith", "length", "max", "min",
        "nonnegative", "refine", "safe", "startsWith", "superRefine", "trim",
      ].includes(method)
    ) {
      const args = node.arguments.map((a) => a.getText()).join(", ");
      constraints.push("." + method + "(" + args + ")");
    } else if (["readonly", "strict"].includes(method)) {
      return base;
    } else {
      return fail();
    }
    return { ...base, constraints };
  }
  let count = 0;
  for (const [file, roots] of Object.entries(AGENT_MAPPING)) {
    for (const [name, wire] of Object.entries(roots)) {
      const key = file + "." + name;
      assert.ok(Object.hasOwn(schemas, wire), "missing " + wire);
      compare(schemas[wire], resolve(key), key, schemas[wire].$defs ?? {});
      count++;
    }
  }
  for (const [key, node] of declarations) {
    if (typeof node === "string" || key.startsWith("protocol.") || key.startsWith("agentOsControl.") || inferAliases.has(key)) continue;
    if (
      [
        "agentOs.StageModeSchema",
        "skillsHub.bytes",
        "agentOsPayloads.AGENT_OS_EVENTS",
        "usageLedger.currencies",
        "worktreesAudit.AuditFilter",
        "worktreesAudit.AuditCursor",
      ].includes(key)
    ) {
      continue;
    }
    assert.ok(covered.has(key), "uncovered contract " + key);
  }
  console.log("[OK] " + count + " Agent OS contracts including nested schemas");
}
