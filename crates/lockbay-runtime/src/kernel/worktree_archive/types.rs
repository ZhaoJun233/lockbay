#[derive(Clone, Copy)]
pub(crate) struct WorktreeKey<'a> {
    pub workspace_id: &'a str,
    pub worktree_id: &'a str,
}

pub(crate) struct PreparedWorktreeSpec<'a> {
    pub workspace_id: &'a str,
    pub worktree_id: &'a str,
    pub process_id: Option<&'a str>,
    pub goal_id: Option<&'a str>,
    pub generation: Option<u32>,
    pub branch: Option<&'a str>,
    pub base_oid: Option<&'a str>,
    pub now_rfc3339: &'a str,
}

pub(crate) struct UnresolvedSpec<'a> {
    pub workspace_id: &'a str,
    pub worktree_id: &'a str,
    pub branch: &'a str,
    pub reason: &'a str,
    pub now_rfc3339: &'a str,
}

pub(crate) fn branch_from_path(worktree_id: &str, path: &str) -> String {
    let normalized = path.replace('\\', "/");
    let prefix = if normalized.contains("/.harness/") {
        "harness"
    } else {
        "lockbay"
    };
    format!("{prefix}/{worktree_id}")
}
