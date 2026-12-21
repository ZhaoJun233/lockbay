use super::{Worktree, git};
use crate::artifacts::{ArtifactError as E, Result};
use lockbay_store::{Binding, WorktreeTasks};
use std::io;

pub(super) struct Tasks {
    id: String,
    boards: Vec<(WorktreeTasks, Vec<Binding>)>,
}
impl Tasks {
    pub(super) fn guard(t: &Worktree, remove: bool) -> Result<Self> {
        // 先按双路径规则选库并拒绝歧义，再做连接初始化与 Git 检查，避免静默升级双库。
        let database = crate::tasks::logs::db_path(&t.repo)?;
        let board = WorktreeTasks::open(&database).map_err(io::Error::other)?;
        let bindings = board
            .bindings(&t.id.to_string())
            .map_err(io::Error::other)?;
        for b in &bindings {
            if matches!(
                b.status.as_str(),
                "RUNNING" | "VERIFYING" | "WAITING_APPROVAL"
            ) {
                return Err(E::Conflict(format!(
                    "Cannot operate on active worktree: {}",
                    t.id
                )));
            }
            if remove && b.dependent {
                let tip = b.snapshot.clone().unwrap_or_else(|| t.reference());
                if b.status != "COMPLETED"
                    || (b.snapshot.is_some() && !git::oid(&tip))
                    || !git::run(&t.repo, &["merge-base", "--is-ancestor", &tip, "HEAD"])?
                        .status
                        .success()
                {
                    return Err(E::Conflict(format!(
                        "Worktree {} has unfinished dependents",
                        t.id
                    )));
                }
            }
        }
        Ok(Self {
            id: t.id.to_string(),
            boards: vec![(board, bindings)],
        })
    }
    pub(super) fn release(self) -> Result<Vec<serde_json::Value>> {
        let mut events = Vec::new();
        for (board, bindings) in self.boards {
            events.extend(
                board
                    .release(&self.id, &bindings)
                    .map_err(io::Error::other)?,
            );
        }
        Ok(events)
    }
}

pub struct Removal(Tasks);

impl Worktree {
    pub fn prepare_remove(&self) -> Result<Removal> {
        let tasks = Tasks::guard(self, true)?;
        super::teardown::remove(self)?;
        Ok(Removal(tasks))
    }
}

impl Removal {
    pub fn publish(self) -> Result<(super::Removed, Vec<serde_json::Value>)> {
        Ok((
            super::Removed {
                worktree_id: self.0.id.clone(),
                removed: true,
            },
            self.0.release()?,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use lockbay_core::SafeId;
    use std::path::Path;

    fn git(root: &Path, args: &[&str]) -> bool {
        std::process::Command::new("git")
            .current_dir(root)
            .args(args)
            .output()
            .is_ok_and(|out| out.status.success())
    }

    #[test]
    fn prepare_remove_rejects_dual_database_layout_before_git_or_upgrade()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let root = dunce::canonicalize(dir.path())?;
        assert!(git(&root, &["init", "-b", "main"]));
        assert!(git(
            &root,
            &[
                "-c",
                "user.name=test",
                "-c",
                "user.email=t@local",
                "commit",
                "--allow-empty",
                "-m",
                "base"
            ]
        ));
        let id: SafeId = "proc-dual001".parse().map_err(std::io::Error::other)?;
        let wt = Worktree::locate(&root, &id)?;
        wt.create(None)?;
        let marker = wt.planned_path().join("unpublished.txt");
        std::fs::write(&marker, "keep")?;
        let harness = root.join(".harness");
        let lockbay = root.join(".lockbay");
        std::fs::create_dir_all(&harness)?;
        std::fs::create_dir_all(&lockbay)?;
        let hdb = harness.join("blackboard.db");
        let ldb = lockbay.join("blackboard.db");
        std::fs::write(&hdb, [])?;
        std::fs::write(&ldb, [])?;
        assert!(
            wt.prepare_remove().is_err(),
            "ambiguous dual database layout must be rejected"
        );
        assert!(marker.exists(), "worktree must survive rejected removal");
        assert!(git(
            &root,
            &[
                "show-ref",
                "--verify",
                "--quiet",
                "refs/heads/lockbay/proc-dual001"
            ]
        ));
        for db in [&hdb, &ldb] {
            let conn = rusqlite::Connection::open(db)?;
            let version: i32 = conn.query_row("PRAGMA user_version", [], |row| row.get(0))?;
            assert_eq!(version, 0, "ambiguous database must not be upgraded");
        }
        Ok(())
    }
}
