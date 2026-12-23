use super::SpawnSpec;
use crate::{
    artifacts::{ArtifactError as E, Result},
    kernel::provider,
};
use std::{
    collections::BTreeMap,
    ffi::OsString,
    path::{Component, Path},
    process::Command,
};

pub(crate) fn apply_command(cmd: &mut Command, spec: &SpawnSpec) -> Result<()> {
    if spec.argv.iter().any(|arg| {
        arg.bytes()
            .any(|byte| byte == 0 || byte == b'\r' || byte == b'\n')
    }) {
        return Err(E::Invalid(
            "process argument contains NUL or newline".into(),
        ));
    }
    if let Some(tail) = &spec.raw_tail
        && (tail.contains('\0') || tail.contains('\n') || tail.contains('\r'))
    {
        return Err(E::Invalid("raw_tail contains control characters".into()));
    }
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        match &spec.raw_tail {
            Some(tail) => {
                cmd.raw_arg(tail);
            }
            None => {
                cmd.args(&spec.argv);
            }
        }
    }
    #[cfg(not(windows))]
    {
        if spec.raw_tail.is_some() {
            return Err(E::Invalid(
                "windows raw_tail is unsupported on this platform".into(),
            ));
        }
        cmd.args(&spec.argv);
    }
    Ok(())
}

/// 构造子进程环境：继承白名单 -> 编排器 env -> Driver extra_env（禁保留键）
/// -> 同包 PATH -> 最后注入 `LOCKBAY_PROC_TOKEN` 与 `LOCKBAY_PROCESS_ID`。
pub(crate) fn build_process_env(spec: &SpawnSpec) -> Result<BTreeMap<OsString, OsString>> {
    provider::validate_extra_env(&spec.extra_env)?;
    if spec.extra_env.iter().any(|(_, value)| value.contains('\0')) {
        return Err(E::Invalid("extra_env value contains NUL".into()));
    }
    let mut env = crate::child_env::inherited();
    env.retain(|key, _| !key.eq_ignore_ascii_case("LOCKBAY_TOKEN"));
    for (key, value) in &spec.env {
        if key.is_empty()
            || key.contains(['=', '\0'])
            || key.bytes().any(|byte| byte == b'\r' || byte == b'\n')
        {
            return Err(E::Invalid("Invalid spawn env key".into()));
        }
        if value.contains('\0') {
            return Err(E::Invalid("spawn env value contains NUL".into()));
        }
        env.insert(OsString::from(key), OsString::from(value));
    }
    provider::apply_extra_env(&mut env, &spec.extra_env);
    provider::inject_same_package_path(&mut env);
    if let Some(dir) = &spec.same_package_dir {
        prepend_package_dir(&mut env, dir)?;
    }
    if let Some(token) = &spec.proc_token {
        env.insert(
            OsString::from(crate::kernel::PROC_TOKEN_ENV),
            OsString::from(token),
        );
    }
    if !spec.process_id.is_empty() {
        env.insert(
            OsString::from("LOCKBAY_PROCESS_ID"),
            OsString::from(&spec.process_id),
        );
    }
    Ok(env)
}

fn prepend_package_dir(env: &mut BTreeMap<OsString, OsString>, dir: &Path) -> Result<()> {
    if !dir.is_absolute()
        || dir
            .components()
            .any(|part| matches!(part, Component::CurDir | Component::ParentDir))
    {
        return Err(E::Invalid(
            "same_package_dir must be a normalized absolute path".into(),
        ));
    }
    let key = env
        .keys()
        .find(|key| {
            key.to_str()
                .is_some_and(|text| text.eq_ignore_ascii_case("PATH"))
        })
        .cloned()
        .unwrap_or_else(|| OsString::from("PATH"));
    let existing = env.get(&key).cloned().unwrap_or_default();
    let mut entries = vec![dir.to_path_buf()];
    for entry in std::env::split_paths(&existing) {
        if entry.is_absolute() && entry != dir {
            entries.push(entry);
        }
    }
    let joined = std::env::join_paths(entries)
        .map_err(|err| E::Invalid(format!("invalid PATH entries: {err}")))?;
    env.insert(key, joined);
    Ok(())
}
