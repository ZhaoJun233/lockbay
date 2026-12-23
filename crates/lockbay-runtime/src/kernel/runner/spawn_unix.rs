use crate::{artifacts::Result, git_exec::tree};
use std::process::{Child, Command};

pub(super) struct TreeGuard(tree::Guard);

pub(super) fn prepare_command(cmd: &mut Command) {
    tree::prepare(cmd);
}

pub(super) fn attach_suspended(child: &Child) -> Result<TreeGuard> {
    Ok(TreeGuard(tree::attach(child)))
}

pub(super) fn resume(_child: &Child) -> Result<()> {
    Ok(())
}

pub(super) fn kill_tree(child: &mut Child, guard: &mut TreeGuard) {
    tree::kill(child, &mut guard.0);
}

pub(super) fn kill_unattached(child: &mut Child) {
    let _ = child.kill();
    let _ = child.wait();
}
