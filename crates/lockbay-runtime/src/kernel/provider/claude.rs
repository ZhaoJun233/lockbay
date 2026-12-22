pub(crate) fn default_model() -> &'static str {
    "claude-opus-4-6"
}

/// Verified against Claude Code 2.1.348 `--help` permission-mode choices.
pub(crate) fn min_version() -> (u16, u16) {
    (2, 1)
}
