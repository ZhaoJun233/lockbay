use rusqlite::{Connection, types::ValueRef};
use serde_json::{Map, Value};
use std::{io, path::Path};

#[derive(PartialEq, Eq)]
pub struct Binding {
    pub id: String,
    pub status: String,
    pub snapshot: Option<String>,
    pub dependent: bool,
}
pub struct WorktreeTasks {
    connection: Option<Connection>,
}

impl WorktreeTasks {
    pub fn open(path: &Path) -> Result<Self, crate::StoreError> {
        match path.symlink_metadata() {
            Ok(m) if m.is_file() && !m.is_symlink() => (),
            Ok(_) => return Err(io::Error::other("unexpected blackboard file type").into()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Self { connection: None }),
            Err(e) => return Err(e.into()),
        }
        let canonical = dunce::canonicalize(path)?;
        let zone = canonical
            .parent()
            .and_then(|parent| parent.file_name())
            .and_then(|name| name.to_str());
        let file = canonical.file_name().and_then(|name| name.to_str());
        let eq = |left: &str, right: &str| {
            if cfg!(windows) {
                left.eq_ignore_ascii_case(right)
            } else {
                left == right
            }
        };
        let zone_match = zone.filter(|name| eq(name, ".harness") || eq(name, ".lockbay"));
        if let Some(zone) = zone_match
            && file.is_some_and(|name| eq(name, "blackboard.db"))
            && let Some(root) = canonical.parent().and_then(Path::parent)
        {
            let peer_zone = if eq(zone, ".harness") {
                ".lockbay"
            } else {
                ".harness"
            };
            let peer = root.join(peer_zone).join("blackboard.db");
            match peer.symlink_metadata() {
                Ok(_) => {
                    return Err(io::Error::other("ambiguous blackboard database layout").into());
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => (),
                Err(e) => return Err(e.into()),
            }
        }
        let conn =
            crate::migration::open(path, false).map_err(|e| io::Error::other(e.to_string()))?;
        Ok(Self {
            connection: Some(conn),
        })
    }
    pub fn bindings(&self, id: &str) -> Result<Vec<Binding>, crate::StoreError> {
        let Some(conn) = &self.connection else {
            return Ok(vec![]);
        };
        let collate = if cfg!(any(windows, target_os = "macos")) {
            "NOCASE"
        } else {
            "BINARY"
        };
        let sql = format!(
            "SELECT p.task_id,p.status,p.snapshot_commit,EXISTS(SELECT 1 FROM tasks c,json_each(c.depends_on) d WHERE c.status!='COMPLETED' AND d.value=p.task_id) FROM tasks p WHERE p.worktree_id=?1 COLLATE {collate} ORDER BY p.created_at,p.task_id"
        );
        let mut q = conn.prepare(&sql)?;
        Ok(q.query_map([id], |r| {
            Ok(Binding {
                id: r.get(0)?,
                status: r.get(1)?,
                snapshot: r.get(2)?,
                dependent: r.get(3)?,
            })
        })?
        .collect::<Result<_, _>>()?)
    }
    pub fn release(self, id: &str, bindings: &[Binding]) -> Result<Vec<Value>, crate::StoreError> {
        let Some(conn) = &self.connection else {
            return Ok(vec![]);
        };
        // Git runs under workspace exclusivity, without a SQLite writer. Recheck
        // the complete binding set inside the short publication transaction.
        conn.execute_batch("BEGIN IMMEDIATE")?;
        if self.bindings(id)? != bindings {
            return Err(io::Error::other("Worktree bindings changed during cleanup").into());
        }
        let mut events = Vec::new();
        for b in bindings {
            conn.execute("UPDATE tasks SET worktree_id=NULL,worktree_path=NULL, updated_at=strftime('%Y-%m-%dT%H:%M:%f+00:00','now') WHERE task_id=?1",[&b.id])?;
            let mut q=conn.prepare("SELECT task_id,title,prompt,design_assets,verify_cmd,depends_on,status,assigned_agent_id,worktree_id,worktree_path,base_commit,snapshot_commit,attempt_count,summary_result,created_at,updated_at FROM tasks WHERE task_id=?1")?;
            let keys = q.column_names().map(String::from).collect::<Vec<_>>();
            let mut rows = q.query([&b.id])?;
            if let Some(row) = rows.next()? {
                let mut payload = Map::new();
                for (i, key) in keys.iter().enumerate() {
                    let value = match row.get_ref(i)? {
                        ValueRef::Null => Value::Null,
                        ValueRef::Integer(n) => Value::from(n),
                        ValueRef::Text(s) => {
                            let s = std::str::from_utf8(s).map_err(io::Error::other)?;
                            if matches!(key.as_str(), "depends_on" | "design_assets") {
                                serde_json::from_str(s)?
                            } else {
                                Value::from(s)
                            }
                        }
                        _ => return Err(io::Error::other("invalid task field").into()),
                    };
                    payload.insert(key.clone(), value);
                }
                events.push(Value::Object(payload));
            }
        }
        conn.execute_batch("COMMIT")?;
        Ok(events)
    }
}
