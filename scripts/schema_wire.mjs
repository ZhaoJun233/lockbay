import assert from "node:assert/strict";
import { EXPECTED_LITERALS, STRING_ENUM_EXPECTATIONS } from "./schema_enums.mjs";

const SCHEMA_KEYS = new Set([
  "$defs",
  "$ref",
  "$schema",
  "additionalProperties",
  "anyOf",
  "const",
  "default",
  "description",
  "enum",
  "format",
  "items",
  "maximum",
  "minimum",
  "oneOf",
  "pattern",
  "properties",
  "required",
  "title",
  "type",
]);
const TYPES = new Set(["array", "boolean", "integer", "null", "number", "object", "string"]);

function validateSchemaNode(node, path) {
  if (node === true) return;
  assert.ok(node && typeof node === "object" && !Array.isArray(node), path);
  for (const key of Object.keys(node)) {
    assert.ok(SCHEMA_KEYS.has(key), path + ": unsupported backend schema keyword " + key);
  }
  if (node.type !== undefined) {
    const types = Array.isArray(node.type) ? node.type : [node.type];
    assert.ok(types.length > 0 && types.every((t) => TYPES.has(t)), path + ": unsupported type");
  }
  if (node.$ref !== undefined) {
    assert.match(node.$ref, /^#\/\$defs\/\w+$/, path);
  }
  if (node.properties !== undefined) {
    assert.ok(node.properties && typeof node.properties === "object", path);
    for (const [key, child] of Object.entries(node.properties)) {
      validateSchemaNode(child, path + "." + key);
    }
  }
  if (node.$defs !== undefined) {
    assert.ok(node.$defs && typeof node.$defs === "object", path);
    for (const [key, child] of Object.entries(node.$defs)) {
      validateSchemaNode(child, path + "#" + key);
    }
  }
  if (node.items !== undefined) validateSchemaNode(node.items, path + "[]");
  if (node.additionalProperties && typeof node.additionalProperties === "object") {
    validateSchemaNode(node.additionalProperties, path + ".*");
  }
  for (const key of ["anyOf", "oneOf"]) {
    if (node[key] !== undefined) {
      assert.ok(Array.isArray(node[key]) && node[key].length > 0, path + "." + key);
      node[key].forEach((child, index) => validateSchemaNode(child, path + "." + key + "[" + index + "]"));
    }
  }
}

export function assertSupportedSchemas(schemas) {
  for (const [key, schema] of Object.entries(schemas)) validateSchemaNode(schema, key);
}

export function compare(schema, node, path, defs) {
  const check = (wire, ts, key) => compare(wire, ts, path + "." + key, defs);
  const deref = (schemaNode) => {
    if (!schemaNode.$ref) return schemaNode;
    assert.match(schemaNode.$ref, /^#\/\$defs\/\w+$/);
    const target = defs[schemaNode.$ref.slice(8)];
    assert.ok(target, path);
    return target;
  };
  let wire = deref(schema);
  if (node.kind === "unknown") {
    assert.deepEqual(wire, true, path);
    return;
  }
  let nullable = false;
  if (wire.anyOf) {
    assert.equal(wire.anyOf.length, 2, path);
    assert.ok(wire.anyOf.some((s) => s.type === "null"), path);
    wire = deref(wire.anyOf.find((s) => s.type !== "null"));
    nullable = true;
  }
  if (Array.isArray(wire.type)) {
    assert.equal(wire.type.length, 2, path);
    assert.ok(wire.type.includes("null"), path);
    wire = { ...wire, type: wire.type.find((t) => t !== "null") };
    nullable = true;
  }
  assert.equal(!!node.nullable, nullable, path + " nullability");
  if (wire.oneOf) {
    assert.equal(node.kind, "union", path);
    const keys = wire.oneOf.map((v) => v.properties.type.const);
    assert.deepEqual(node.variants.map((v) => v.fields.type.value).sort(), keys.slice().sort(), path);
    for (const v of node.variants) {
      const tag = v.fields.type.value;
      check(wire.oneOf[keys.indexOf(tag)], v, tag);
    }
    return;
  }
  assert.equal(wire.type, node.kind === "record" ? "object" : node.kind, path);
  if (node.kind === "array") check(wire.items, node.item, "[]");
  if (node.kind === "record") check(wire.additionalProperties, node.item, "currency");
  if (node.kind === "object") {
    assert.deepEqual(Object.keys(node.fields).sort(), Object.keys(wire.properties).sort(), path);
    const required = Object.keys(node.fields).filter((k) => !node.fields[k].optional);
    const requestLimits =
      path.endsWith(".usage_limits") &&
      (path.startsWith("agentOsPayloads.CreateGoalPayload.") ||
        path.startsWith("agentOsPayloads.ResumeGoalPayload."));
    if (requestLimits) {
      const wireRequired = (wire.required ?? []).slice().sort();
      const wireFields = Object.keys(wire.properties).sort();
      assert.deepEqual(wireRequired, [], path + " request usage_limits backend must allow omission");
      assert.deepEqual(required.slice().sort(), ["cost", "tokens"], path + " request usage_limits frontend subset");
      for (const field of required) {
        assert.ok(wireFields.includes(field), path + " frontend required field missing in backend");
      }
    } else {
      assert.deepEqual(required.slice().sort(), (wire.required ?? []).slice().sort(), path + " required");
    }
    for (const [key, child] of Object.entries(node.fields)) check(wire.properties[key], child, key);
  }
  const expectedEnum = STRING_ENUM_EXPECTATIONS[path];
  if (wire.enum !== undefined) {
    assert.equal(node.kind, "string", path + " enum kind");
    assert.ok(Array.isArray(node.values), path + " backend enum requires frontend enum");
    assert.deepEqual(node.values.slice().sort(), wire.enum.slice().sort(), path);
  } else if (expectedEnum !== undefined) {
    assert.equal(wire.type, "string", path + " enum backend type");
    assert.ok(Array.isArray(node.values), path + ": frontend enum required by backend contract");
    assert.deepEqual(node.values.slice().sort(), expectedEnum.slice().sort(), path);
  } else if (node.values !== undefined) {
    assert.fail(path + ": backend string enum not explicitly modeled");
  }
  const expectedLiteral = Object.hasOwn(EXPECTED_LITERALS, path);
  if ("const" in wire) {
    const expectedKind = typeof wire.const === "number" ? "integer" : typeof wire.const;
    assert.equal(node.kind, expectedKind, path + " const kind");
    assert.equal(node.value, wire.const, path);
    if (expectedLiteral) assert.equal(wire.const, EXPECTED_LITERALS[path], path + " backend literal");
  } else if (node.value !== undefined && !expectedLiteral) {
    assert.fail(path + ": frontend literal not explicitly modeled");
  }
  if (expectedLiteral) assert.equal(node.value, EXPECTED_LITERALS[path], path + " literal required");
}
