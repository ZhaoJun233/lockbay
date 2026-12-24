use super::{
    NodeEnvGraftHook, PrepareContext, PrepareOperation, PrepareReceipt, WorktreePrepareHook, git,
    hooks, manifest,
};
use crate::artifacts::{ArtifactError as E, Result};
use serde::{Deserialize, Serialize};

// A crash or loss of ownership must leave evidence without writing through a suspect path.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Pending {
    id: String,
    operation: PrepareOperation,
    head: String,
    worktree_head: String,
    unresolved: bool,
    retryable: bool,
}

fn receipts(
    ctx: &PrepareContext,
    hooks: &[&dyn WorktreePrepareHook],
) -> Result<Vec<PrepareReceipt>> {
    hooks::validate(hooks)?;
    let mut receipts = ctx.baseline.receipts.clone();
    if receipts.is_empty() {
        receipts.push(PrepareReceipt {
            hook_id: NodeEnvGraftHook.id().into(),
            data: String::new(),
        });
    }
    if !hooks
        .iter()
        .map(|h| h.id())
        .eq(receipts.iter().map(|r| r.hook_id.as_str()))
    {
        return Err(E::Conflict(
            "Prepare hooks differ from installation receipts".into(),
        ));
    }
    Ok(receipts)
}

pub fn with_detached<T>(
    hooks: &[&dyn WorktreePrepareHook],
    ctx: &PrepareContext,
    op: impl FnOnce() -> Result<T>,
) -> Result<T> {
    if ctx.operation == PrepareOperation::Install {
        return Err(E::Invalid("Cannot detach during installation".into()));
    }
    ctx.verify(ctx.original.as_ref())?;
    let receipts = receipts(ctx, hooks)?;
    if let Some(pending) = &ctx.baseline.pending
        && (!pending.retryable || pending.operation != ctx.operation)
    {
        return Err(E::Conflict(format!(
            "unresolved operation {} requires review",
            pending.id
        )));
    }
    let mut m = ctx.baseline.clone();
    m.pending = Some(Pending {
        id: uuid::Uuid::new_v4().to_string(),
        operation: ctx.operation.clone(),
        head: git::checked_oid(ctx.repo(), "HEAD")?,
        worktree_head: git::checked_oid(ctx.path(), "HEAD")?,
        unresolved: true,
        retryable: false,
    });
    ctx.verify(ctx.original.as_ref())?;
    manifest::save(ctx.tree, &m)?;
    let mut detached = Vec::new();
    let mut started = false;
    let primary = (|| {
        for (hook, receipt) in hooks.iter().zip(&receipts).rev() {
            ctx.verify(Some(&m))?;
            let state = hook
                .detach(ctx, receipt)
                .map_err(|e| E::Conflict(format!("detach {}: {e}", hook.id())))?;
            detached.push((hook, state));
        }
        ctx.verify(Some(&m))?;
        started = true;
        op()
    })();
    let mut errors = Vec::new();
    let recovery = (|| -> Result<()> {
        for (hook, state) in detached.into_iter().rev() {
            if ctx.recovery_blocked.get() {
                break;
            }
            ctx.verify(Some(&m))?;
            if let Err(e) = hook.restore(ctx, &state) {
                errors.push(format!("restore {}: {e}", hook.id()));
            }
        }
        ctx.verify(Some(&m))?;
        if !ctx.recovery_blocked.get() {
            if errors.is_empty() {
                m.pending = if started {
                    None
                } else {
                    ctx.baseline.pending.clone()
                };
            } else if let Some(pending) = &mut m.pending {
                pending.retryable = true;
            }
            manifest::save(ctx.tree, &m)?;
        }
        Ok(())
    })();
    if let Err(e) = recovery {
        errors.push(format!("ownership or cleanup: {e}"));
    }
    if errors.is_empty() {
        return primary;
    }
    let detail = errors.join("; ");
    Err(E::Conflict(match primary {
        Ok(_) => format!("unresolved: {detail}"),
        Err(e) => format!("{e}; unresolved: {detail}"),
    }))
}
