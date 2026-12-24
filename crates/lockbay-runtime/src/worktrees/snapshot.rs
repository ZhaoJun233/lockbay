use super::{Worktree, diff, git, ownership};
use crate::artifacts::{ArtifactError as E, Result};
pub(super) fn git_identity(t: &Worktree) -> Result<Vec<String>> {
    let mut configured = true;
    for key in ["user.name", "user.email"] {
        let out = git::run(&t.repo, &["config", key])?;
        match out.status.code() {
            Some(0) => configured &= !out.stdout.trim_ascii().is_empty(),
            Some(1) => configured = false,
            _ => return Err(E::Git(String::from_utf8_lossy(&out.stderr).trim().into())),
        }
    }
    if configured {
        return Ok(vec![]);
    }
    Ok([
        "-c",
        "user.name=Lockbay",
        "-c",
        "user.email=lockbay@localhost",
    ]
    .map(String::from)
    .to_vec())
}

pub(super) fn snapshot(t: &Worktree, extra: &[String]) -> Result<()> {
    let reg = ownership::active(t, true)?;
    let old = ownership::branch_oid(t)?
        .ok_or_else(|| E::Conflict(format!("Branch '{}' is missing", t.branch())))?;
    let head = git::checked_oid(&t.path, "HEAD")?;
    if reg.branch.is_none() && !super::execution::ancestor(t, &old, &head)? {
        return Err(E::Conflict("Refusing snapshot on unrelated HEAD".into()));
    }
    let paths = git::text(
        &t.path,
        &[
            "ls-files",
            "--cached",
            "--others",
            "--exclude-standard",
            "-z",
        ],
    )?;
    let mut omit = std::collections::BTreeSet::new();
    for p in paths
        .split('\0')
        .filter(|p| !p.is_empty() && diff::protected(p, extra))
    {
        omit.insert(p);
    }
    let mut args = vec!["add".into(), "-A".into(), "--".into(), ".".into()];
    args.extend(omit.iter().map(|s| format!(":(literal,exclude){s}")));
    git::text(&t.path, &args)?;
    for p in omit {
        git::text(
            &t.path,
            &["--literal-pathspecs", "reset", "-q", "HEAD", "--", p],
        )?;
    }
    match git::run(&t.path, &["diff", "--cached", "--quiet", "--no-ext-diff"])?
        .status
        .code()
    {
        Some(0) => (),
        Some(1) => {
            let mut args = git_identity(t)?;
            args.extend([
                "commit".into(),
                "-m".into(),
                format!("chore(lockbay): snapshot {}", t.id),
            ]);
            git::text(&t.path, &args)?;
        }
        _ => return Err(E::Git("Cannot inspect snapshot index".into())),
    }
    if reg.branch.is_none() {
        let sha = git::checked_oid(&t.path, "HEAD")?;
        git::text(
            &t.repo,
            &["update-ref", "--no-deref", &t.reference(), &sha, &old],
        )?;
    }
    Ok(())
}
