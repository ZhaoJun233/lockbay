pub(crate) fn default_model() -> &'static str {
    "gpt-5.3-codex"
}

/// Verified against codex-cli 0.178.0 `exec` and `exec resume` flags.
pub(crate) fn min_version() -> (u16, u16) {
    (0, 178)
}
