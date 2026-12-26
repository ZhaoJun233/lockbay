use super::migration_validate::invalid;
use crate::{StoreError, migration_v2::V2_TABLE_DEF};
use rusqlite::{Connection, OptionalExtension};

const METER_TABLE: &str = "process_meter_requests";

const EXPECTED_COLUMNS: &[(&str, &str, bool, i64)] = &[
    ("request_id", "TEXT", true, 1),
    ("goal_id", "TEXT", true, 0),
    ("process_id", "TEXT", true, 0),
    ("tokens", "INTEGER", false, 0),
    ("currency", "TEXT", false, 0),
    ("minor", "INTEGER", false, 0),
    ("tokens_precision", "TEXT", true, 0),
    ("cost_precision", "TEXT", true, 0),
    ("settled", "INTEGER", true, 0),
];

const EXPECTED_FOREIGN_KEYS: &[(&str, &str, &str, &str)] = &[
    ("goals", "goal_id", "goal_id", "cascade"),
    ("processes", "process_id", "process_id", "cascade"),
];

fn require_strict(conn: &Connection) -> Result<(), StoreError> {
    let row: Option<(String, i64)> = conn
        .query_row(
            "SELECT type, strict FROM pragma_table_list(?1) WHERE schema = 'main';",
            [METER_TABLE],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(StoreError::from)?;
    match row {
        Some((kind, 1)) if kind == "table" => Ok(()),
        _ => Err(invalid(format!(
            "unsupported v2 schema for table {METER_TABLE}: expected STRICT table"
        ))),
    }
}

fn validate_columns(conn: &Connection) -> Result<(), StoreError> {
    let mut stmt = conn
        .prepare("SELECT name, type, \"notnull\", pk FROM pragma_table_info(?1) ORDER BY cid;")
        .map_err(StoreError::from)?;
    let actual = stmt
        .query_map([METER_TABLE], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, i64>(3)?,
            ))
        })
        .map_err(StoreError::from)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(StoreError::from)?;
    let matches = actual.len() == EXPECTED_COLUMNS.len()
        && actual.iter().zip(EXPECTED_COLUMNS).all(
            |((name, kind, notnull, pk), (want_name, want_type, want_nn, want_pk))| {
                name.eq_ignore_ascii_case(want_name)
                    && kind.eq_ignore_ascii_case(want_type)
                    && *notnull == i64::from(*want_nn)
                    && *pk == *want_pk
            },
        );
    if !matches {
        return Err(invalid(format!(
            "unsupported v2 schema for table {METER_TABLE}: column definitions drifted"
        )));
    }
    Ok(())
}

fn validate_foreign_keys(conn: &Connection) -> Result<(), StoreError> {
    let mut stmt = conn
        .prepare(
            "SELECT lower(\"table\"), lower(\"from\"), lower(\"to\"), lower(on_delete) \
             FROM pragma_foreign_key_list(?1);",
        )
        .map_err(StoreError::from)?;
    let actual = stmt
        .query_map([METER_TABLE], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, String>(3)?,
            ))
        })
        .map_err(StoreError::from)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(StoreError::from)?;
    let matches = actual.len() == EXPECTED_FOREIGN_KEYS.len()
        && EXPECTED_FOREIGN_KEYS.iter().all(|want| {
            actual.iter().any(|(table, from, to, on_delete)| {
                table.as_str() == want.0
                    && from.as_str() == want.1
                    && to.as_deref() == Some(want.2)
                    && on_delete.as_str() == want.3
            })
        });
    if !matches {
        return Err(invalid(format!(
            "unsupported v2 schema for table {METER_TABLE}: foreign keys drifted"
        )));
    }
    Ok(())
}

pub(super) fn tokenize(sql: &str) -> Result<Vec<String>, StoreError> {
    let chars: Vec<char> = sql.chars().collect();
    let mut tokens = Vec::new();
    let mut index = 0;
    while index < chars.len() {
        let ch = chars[index];
        if ch.is_whitespace() {
            index += 1;
        } else if ch == '-' && chars.get(index + 1) == Some(&'-') {
            index += 2;
            while index < chars.len() && chars[index] != '\n' {
                index += 1;
            }
        } else if ch == '/' && chars.get(index + 1) == Some(&'*') {
            index += 2;
            loop {
                if index + 1 >= chars.len() {
                    return Err(invalid("unterminated SQL comment"));
                }
                if chars[index] == '*' && chars[index + 1] == '/' {
                    break;
                }
                index += 1;
            }
            index += 2;
        } else if ch == '\'' {
            let mut literal = String::from("'");
            index += 1;
            loop {
                let Some(&current) = chars.get(index) else {
                    return Err(invalid("unterminated SQL string"));
                };
                literal.push(current);
                index += 1;
                if current == '\'' {
                    if chars.get(index) == Some(&'\'') {
                        literal.push('\'');
                        index += 1;
                    } else {
                        break;
                    }
                }
            }
            tokens.push(literal);
        } else if matches!(ch, '"' | '`' | '[') {
            let close = if ch == '[' { ']' } else { ch };
            let mut name = String::new();
            index += 1;
            loop {
                let Some(&current) = chars.get(index) else {
                    return Err(invalid("unterminated quoted identifier"));
                };
                index += 1;
                if current == close {
                    if close != ']' && chars.get(index) == Some(&close) {
                        name.push(close);
                        index += 1;
                    } else {
                        break;
                    }
                } else {
                    name.push(current);
                }
            }
            tokens.push(name.to_ascii_lowercase());
        } else if ch.is_alphanumeric() || ch == '_' {
            let start = index;
            while index < chars.len() && (chars[index].is_alphanumeric() || chars[index] == '_') {
                index += 1;
            }
            let word: String = chars[start..index].iter().collect();
            tokens.push(word.to_ascii_lowercase());
        } else {
            tokens.push(ch.to_string());
            index += 1;
        }
    }
    Ok(tokens)
}

fn matching_close(tokens: &[String]) -> Option<usize> {
    let mut depth = 0_i64;
    tokens.iter().position(|token| {
        depth += match token.as_str() {
            "(" => 1,
            ")" => -1,
            _ => 0,
        };
        depth == 0
    })
}

fn fold_check(mut expr: &[String]) -> &[String] {
    while expr.len() >= 2 && expr[0] == "(" && matching_close(expr) == Some(expr.len() - 1) {
        expr = &expr[1..expr.len() - 1];
    }
    expr
}

pub(super) fn canonical_sql(sql: &str) -> Result<String, StoreError> {
    let tokens = tokenize(sql)?;
    let mut out = Vec::with_capacity(tokens.len());
    let mut index = 0;
    while index < tokens.len() {
        if tokens[index] == "check"
            && tokens.get(index + 1).is_some_and(|t| t == "(")
            && let Some(close) = matching_close(&tokens[index + 1..])
        {
            let expr = fold_check(&tokens[index + 2..index + 1 + close]);
            out.push("check".into());
            out.push("(".into());
            out.extend(expr.iter().cloned());
            out.push(")".into());
            index += close + 2;
            continue;
        }
        out.push(tokens[index].clone());
        index += 1;
    }
    Ok(out.join(" "))
}

/// v2 结构强校验：`process_meter_requests` 必须是 STRICT 表，外键、列定义及全部 CHECK 约束与权威 DDL 一致。
pub(crate) fn validate_v2(conn: &Connection) -> Result<(), StoreError> {
    require_strict(conn)?;
    validate_columns(conn)?;
    validate_foreign_keys(conn)?;
    let sql: String = conn
        .query_row(
            "SELECT sql FROM sqlite_schema WHERE type = 'table' AND lower(name) = lower(?1);",
            [METER_TABLE],
            |row| row.get(0),
        )
        .map_err(StoreError::from)?;
    if canonical_sql(&sql)? != canonical_sql(V2_TABLE_DEF)? {
        return Err(invalid(format!(
            "unsupported v2 schema for table {METER_TABLE}: table definition drifted"
        )));
    }
    Ok(())
}
