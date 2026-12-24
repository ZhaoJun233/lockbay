use super::{
    MergeFailure, MergeReport, MergeState, Merged, PrepareContext, PrepareOperation, Worktree,
    WorktreePrepareHook, execution::ancestor, git, history, manifest, snapshot, with_detached,
};
use crate::artifacts::{ArtifactError as E, Result};

fn collect_conflicts(t: &Worktree) -> Result<Vec<String>> {
    let raw = git::text(&t.repo, &["diff", "--name-only", "-z", "--diff-filter=U"])?;
    Ok(raw
        .split_terminator('\0')
        .filter(|p| !p.is_empty())
        .map(str::to_owned)
        .collect())
}

fn require_clean(t: &Worktree) -> Result<()> {
    if !git::text(&t.repo, &["status", "--porcelain", "--untracked-files=no"])?.is_empty() {
        return Err(E::Conflict(
            "Main workspace has uncommitted changes; commit or stash first".into(),
        ));
    }
    Ok(())
}

fn merging(t: &Worktree) -> Result<bool> {
    match git::run(&t.repo, &["rev-parse", "--verify", "--quiet", "MERGE_HEAD"])?
        .status
        .code()
    {
        Some(0) => Ok(true),
        Some(1) => Ok(false),
        _ => Err(E::Git("Cannot inspect MERGE_HEAD".into())),
    }
}

fn abort(t: &Worktree, detail: &str) -> Result<Vec<String>> {
    let conflicts = collect_conflicts(t);
    let cleanup = merging(t).and_then(|active| {
        if active {
            git::text(&t.repo, &["merge", "--abort"]).map(|_| ())
        } else {
            Ok(())
        }
    });
    match (conflicts, cleanup) {
        (Ok(paths), Ok(())) => Ok(paths),
        (paths, result) => {
            let mut errors = vec![detail.to_owned()];
            if let Err(e) = paths {
                errors.push(format!("inspect conflicts: {e}"));
            }
            if let Err(e) = result {
                errors.push(format!("abort: {e}"));
            }
            Err(E::Git(errors.join("; ")))
        }
    }
}

pub(super) fn execute_detailed(
    t: &Worktree,
    target_commit: Option<&str>,
    hooks: &[&dyn WorktreePrepareHook],
) -> std::result::Result<MergeReport, MergeFailure> {
    let ctx = PrepareContext::new(
        t,
        PrepareOperation::Merge {
            snapshot_oid: target_commit.map(str::to_owned),
        },
    )?;
    let extra = manifest::exclusions(t, Some(&ctx.baseline))?;
    let mut state = MergeState::NotMerged;
    // Report an already integrated retry even if its recovery marker still blocks mutation.
    if ctx.baseline.pending.is_some()
        && let Some(sha) = target_commit.filter(|sha| git::oid(sha))
    {
        let head = git::checked_oid(&t.repo, "HEAD")?;
        if ancestor(t, sha, &head)? {
            state = MergeState::AlreadyMerged { head };
        }
    }
    let mut conflicts = Vec::new();
    let mut conflict_detail = None;
    let result = with_detached(hooks, &ctx, || {
        let branch = git::text(&t.repo, &["symbolic-ref", "--quiet", "--short", "HEAD"])
            .map_err(|e| E::Conflict(format!("Cannot merge into detached HEAD: {e}")))?;
        if merging(t)? {
            return Err(E::Conflict(
                "Main workspace already has an unfinished merge in progress".into(),
            ));
        }
        let main = git::checked_oid(&t.repo, "HEAD")?;
        state = MergeState::NotMerged;
        if target_commit.is_none() {
            require_clean(t)?;
        }
        let tip = if let Some(sha) = target_commit {
            let branch_tip = git::checked_oid(&t.repo, &t.reference())?;
            if !git::oid(sha) || !ancestor(t, sha, &branch_tip)? {
                return Err(E::Conflict(format!(
                    "Snapshot commit '{sha}' is not an ancestor of '{}'",
                    t.branch()
                )));
            }
            sha.to_owned()
        } else {
            snapshot::snapshot(t, &extra)?;
            git::checked_oid(&t.repo, &t.reference())?
        };
        let mut response = Merged {
            worktree_id: t.id.to_string(),
            merged: false,
            target_branch: branch.trim().into(),
            merge_commit: None,
            detail: "No new commits to merge".into(),
        };
        if ancestor(t, &tip, &main)? {
            state = MergeState::AlreadyMerged { head: main };
            return Ok(response);
        }
        if target_commit.is_some() {
            require_clean(t)?;
        }
        history::guard_range(t, &main, &tip, &extra)?;
        let mut args = snapshot::git_identity(t)?;
        args.extend([
            "merge".into(),
            "--no-ff".into(),
            "-m".into(),
            format!("Merge {}", t.branch()),
            tip.clone(),
        ]);
        // Git 2.43 can leave MERGE_HEAD behind when an existing lock also blocks abort.
        let lock = git::text(
            &t.repo,
            &[
                "rev-parse",
                "--path-format=absolute",
                "--git-path",
                "index.lock",
            ],
        )?;
        match std::fs::symlink_metadata(lock.trim_end_matches(['\r', '\n'])) {
            Ok(_) => return Err(E::Git("Cannot merge while index.lock exists".into())),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        if git::checked_oid(&t.repo, "HEAD")? != main
            || git::text(&t.repo, &["symbolic-ref", "--quiet", "--short", "HEAD"])? != branch
        {
            return Err(E::Conflict("Merge target changed".into()));
        }
        let attempt = git::run(&t.repo, &args);
        state = MergeState::HeadUnknown;
        let failure = match attempt {
            Ok(out) if out.status.success() => None,
            Ok(out) => Some(
                format!(
                    "{}\n{}",
                    String::from_utf8_lossy(&out.stdout),
                    String::from_utf8_lossy(&out.stderr)
                )
                .trim()
                .to_owned(),
            ),
            Err(e) => Some(e.to_string()),
        };
        let head = git::checked_oid(&t.repo, "HEAD").map_err(|e| {
            E::Git(format!(
                "{}; verify HEAD: {e}",
                failure.as_deref().unwrap_or("Merge completed")
            ))
        })?;
        if head != main
            && ancestor(t, &tip, &head).map_err(|e| {
                E::Git(format!(
                    "{}; verify {head}: {e}",
                    failure.as_deref().unwrap_or("Merge completed")
                ))
            })?
        {
            state = MergeState::Merged {
                merged_oid: head.clone(),
            };
            if let Some(error) = failure {
                return Err(E::Git(error));
            }
            response.merged = true;
            response.detail = "Merged cleanly".into();
            response.merge_commit = Some(head);
            return Ok(response);
        }
        if head != main {
            return Err(E::Conflict(format!(
                "{}; unexpected HEAD after merge: {head}",
                failure.as_deref().unwrap_or("Merge completed")
            )));
        }
        state = MergeState::NotMerged;
        let detail = failure.ok_or_else(|| E::Git("Merge did not advance HEAD".into()))?;
        conflicts = abort(t, &detail)?;
        if conflicts.is_empty() {
            return Err(E::Git(detail));
        }
        if target_commit.is_none() {
            return Err(E::Conflict(detail));
        }
        conflict_detail = Some(detail.clone());
        response.detail = detail;
        Ok(response)
    });
    match result {
        Ok(merged) => Ok(MergeReport {
            merged,
            conflicts,
            state,
        }),
        Err(e) => Err(MergeFailure {
            state,
            source: match conflict_detail {
                Some(detail) => E::Conflict(format!("{detail}; {e}")),
                None => e,
            },
        }),
    }
}
