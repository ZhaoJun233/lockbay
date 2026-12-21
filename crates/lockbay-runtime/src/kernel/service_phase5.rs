use super::{
    process_log::{ProcessLogBinding, ProcessLogStore},
    redaction::redact_text,
    rpc_wire::{ProcessLogView, ProcessReviewView},
    service::KernelInner,
};
use crate::{
    artifacts::{ArtifactError as E, Result},
    manual::Terminals,
    tasks::{logs::db_path, map_board_err},
};
use lockbay_core::ProcessId;
use lockbay_store::ProcessRecord;
use std::{path::Path, sync::Arc};

fn read_artifact(
    inner: &Arc<KernelInner>,
    repo_root: &Path,
    terminals: &Terminals,
    process_id: &ProcessId,
    review: bool,
) -> Result<(ProcessRecord, String, bool)> {
    let db = db_path(repo_root)?;
    if !db.try_exists()? {
        return Err(E::Missing(format!("Process not found: {process_id}")));
    }
    let board = lockbay_store::Blackboard::read_snapshot(&db)
        .map_err(|e| E::Io(std::io::Error::other(e)))?;
    let proc_rec = board
        .get_process(process_id)
        .map_err(map_board_err)?
        .ok_or_else(|| E::Missing(format!("Process not found: {process_id}")))?;
    let goal = board.get_goal(&proc_rec.goal_id).map_err(map_board_err)?;
    let stored = match goal {
        Some(goal) => {
            let store = ProcessLogStore::new(&inner.data_dir)?;
            let binding = ProcessLogBinding::parse(
                &goal.workspace_id,
                proc_rec.goal_id.as_str(),
                process_id.as_str(),
            )?;
            if review {
                store.read_review(&binding, &db)?
            } else {
                store.read_log(&binding, &db)?
            }
        }
        None => None,
    };
    let (content, truncated) = stored.unwrap_or_else(|| {
        if review {
            terminals
                .manual_review(process_id.as_safe_id())
                .unwrap_or_default()
        } else {
            terminals
                .read_process_log(process_id.as_safe_id())
                .unwrap_or_default()
        }
    });
    Ok((proc_rec, content, truncated))
}

pub(super) fn read_process_log(
    inner: &Arc<KernelInner>,
    repo_root: &Path,
    terminals: &Terminals,
    process_id: &ProcessId,
) -> Result<ProcessLogView> {
    let (_, content, truncated) = read_artifact(inner, repo_root, terminals, process_id, false)?;
    Ok(ProcessLogView {
        process_id: process_id.to_string(),
        content: redact_text(&content),
        truncated,
    })
}

pub(super) fn read_process_review(
    inner: &Arc<KernelInner>,
    repo_root: &Path,
    terminals: &Terminals,
    process_id: &ProcessId,
) -> Result<ProcessReviewView> {
    let (proc_rec, content, truncated) =
        read_artifact(inner, repo_root, terminals, process_id, true)?;
    Ok(ProcessReviewView {
        process_id: process_id.to_string(),
        content: redact_text(&content),
        truncated,
        exit_summary: proc_rec.exit_summary.map(|s| redact_text(&s)),
    })
}
