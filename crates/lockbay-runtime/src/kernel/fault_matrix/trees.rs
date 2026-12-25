use super::{Fixture, Test};
use crate::{kernel::worktree_archive::head_oid, worktrees::Worktree};
use lockbay_core::PermissionMode;
use std::process::Command;

pub(super) fn repository() -> Test<Fixture> {
    let f = Fixture::new(PermissionMode::Auto, Default::default())?;
    assert_eq!(f.repo, f.temp_root()?.join("repo"));
    assert!(!f.repo.join(".git").try_exists()?);
    for args in [
        &["init", "--object-format=sha1", "-b", "main"][..],
        &["commit", "--allow-empty", "-m", "base"],
    ] {
        let output = Command::new("git")
            .current_dir(&f.repo)
            .env_clear()
            .envs(crate::child_env::inherited())
            .args([
                "-c",
                "core.hooksPath=/dev/null",
                "-c",
                "commit.gpgSign=false",
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@localhost",
            ])
            .args(args)
            .output()?;
        if !output.status.success() {
            return Err(format!(
                "git {args:?} failed: {}",
                String::from_utf8_lossy(&output.stderr)
            )
            .into());
        }
    }
    Ok(f)
}

pub(super) fn create(f: &Fixture, id: &str) -> Test<Worktree> {
    let tree = Worktree::locate(&f.repo, &id.parse()?)?;
    tree.create(None)?;
    assert_eq!(head_oid(tree.planned_path())?, head_oid(&f.repo)?);
    Ok(tree)
}
