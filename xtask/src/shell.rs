mod syntax;

use crate::Result;
use cargo_metadata::{DependencyKind, MetadataCommand};
use regex::Regex;
use serde_json::Value;
use std::{collections::BTreeSet, fs, path::Path};
use walkdir::WalkDir;

const ALLOWED_RUST_FILES: &[&str] = &[
    "lib.rs",
    "main.rs",
    "daemon_bootstrap.rs",
    "ownership.rs",
    "http_codec.rs",
    "shutdown_receipt.rs",
    "shell_state.rs",
    "sidecar.rs",
    "tray.rs",
];
const ALLOWED_DEPS: &[&str] = &[
    "tauri",
    "tauri-plugin-shell",
    "tauri-plugin-single-instance",
];
const ALLOWED_BUILD_DEPS: &[&str] = &["tauri-build"];
const REQUIRED_PERMS: &[&str] = &[
    "core:default",
    "core:window:allow-close",
    "core:window:allow-destroy",
];
const REQUIRED_EXTERNAL_BINS: &[&str] = &["binaries/lockbayd", "binaries/lockbay"];
const MAX_LINES: usize = 250;

fn allowed_dep(name: &str, kind: DependencyKind) -> bool {
    match kind {
        DependencyKind::Build => ALLOWED_BUILD_DEPS.contains(&name),
        _ => ALLOWED_DEPS.contains(&name),
    }
}

fn check_cargo_deps(tauri_dir: &Path) -> Result {
    let manifest = tauri_dir.join("Cargo.toml");
    let meta = MetadataCommand::new()
        .manifest_path(&manifest)
        .no_deps()
        .other_options(vec!["--locked".into()])
        .exec()?;
    let pkg = meta
        .root_package()
        .ok_or("src-tauri/Cargo.toml: missing root package")?;
    for dep in &pkg.dependencies {
        if !allowed_dep(&dep.name, dep.kind) {
            return Err(format!(
                "src-tauri/Cargo.toml: disallowed dependency `{}` ({:?})",
                dep.name, dep.kind
            )
            .into());
        }
    }
    Ok(())
}

fn assert_no_shell_perms(perms: &Value, source: &str) -> Result {
    let items = perms
        .as_array()
        .ok_or_else(|| format!("{source}: capabilities permissions must be an array"))?;
    for entry in items {
        let ident = match entry {
            Value::String(s) => s.as_str(),
            Value::Object(map) => map
                .get("identifier")
                .and_then(Value::as_str)
                .unwrap_or_default(),
            _ => "",
        };
        if ident.starts_with("shell:") {
            return Err(format!("{source}: grants WebView shell permission `{ident}`").into());
        }
    }
    Ok(())
}

fn check_capabilities(tauri_dir: &Path) -> Result {
    let cap_dir = tauri_dir.join("capabilities");
    let default_path = cap_dir.join("default.json");
    if !default_path.is_file() {
        return Err("src-tauri/capabilities/default.json is required".into());
    }
    let default_doc: Value = serde_json::from_str(&fs::read_to_string(&default_path)?)?;
    let perms = default_doc
        .get("permissions")
        .and_then(Value::as_array)
        .ok_or("src-tauri/capabilities/default.json: missing permissions array")?;
    let str_perms: BTreeSet<&str> = perms.iter().filter_map(Value::as_str).collect();
    for req in REQUIRED_PERMS {
        if !str_perms.contains(req) {
            return Err(format!(
                "src-tauri/capabilities/default.json: missing required permission `{req}`"
            )
            .into());
        }
    }
    for entry in WalkDir::new(&cap_dir) {
        let entry = entry?;
        if !entry.file_type().is_file() {
            continue;
        }
        let path = entry.path();
        let name = path.file_name().and_then(|s| s.to_str()).unwrap_or("");
        match path.extension().and_then(|s| s.to_str()) {
            Some("json") => {
                let doc: Value = serde_json::from_str(&fs::read_to_string(path)?)?;
                if let Some(p) = doc.get("permissions") {
                    assert_no_shell_perms(p, name)?;
                }
            }
            Some("toml") => {
                let raw = fs::read_to_string(path)?;
                if raw.contains("\"shell:") || raw.contains("'shell:") {
                    return Err(format!("{name}: grants WebView shell permission").into());
                }
            }
            _ => return Err(format!("src-tauri/capabilities: unexpected file `{name}`").into()),
        }
    }
    Ok(())
}

fn check_tauri_conf(tauri_dir: &Path) -> Result {
    let conf_path = tauri_dir.join("tauri.conf.json");
    let doc: Value = serde_json::from_str(&fs::read_to_string(&conf_path)?)?;
    if let Some(caps) = doc
        .pointer("/app/security/capabilities")
        .and_then(Value::as_array)
    {
        for cap in caps {
            if let Some(perms) = cap.get("permissions") {
                assert_no_shell_perms(perms, "tauri.conf.json")?;
            }
        }
    }
    let bins: BTreeSet<&str> = doc
        .pointer("/bundle/externalBin")
        .and_then(Value::as_array)
        .map(|arr| arr.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default();
    if bins.contains("binaries/agent-harness-backend") {
        return Err(
            "tauri.conf.json: obsolete binaries/agent-harness-backend must be removed".into(),
        );
    }
    for req in REQUIRED_EXTERNAL_BINS {
        if !bins.contains(req) {
            return Err(format!("tauri.conf.json: bundle.externalBin missing `{req}`").into());
        }
    }
    let csp = doc
        .pointer("/app/security/csp")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if !csp.contains("http://ipc.localhost") || !csp.contains("127.0.0.1:18420") {
        return Err(
            "tauri.conf.json: CSP must allow http://ipc.localhost and 127.0.0.1:18420".into(),
        );
    }
    Ok(())
}

fn check_rust_source(name: &str, raw: &str) -> Result {
    if raw.lines().count() > MAX_LINES {
        return Err(format!("src-tauri/{name}: exceeds {MAX_LINES} lines").into());
    }
    syntax::check(name, raw).map_err(|error| format!("src-tauri/{name}:{error}"))?;
    if name == "lib.rs" && (raw.contains("debug_assertions") || !raw.contains("tauri::is_dev()")) {
        return Err(
            "src-tauri/src/lib.rs: must use tauri::is_dev() instead of debug_assertions".into(),
        );
    }
    let forbidden = [
        r"#\[\s*(?:tauri\s*::\s*)?command\b",
        r"\b(?:invoke_handler|generate_handler)\b",
        r"\b(?:rusqlite|sqlx|portable_pty|reqwest|axum|tonic|warp|ptyprocess)\b",
        r"(?is)\bSELECT\s+.+?\s+FROM\b",
    ];
    for pat in forbidden {
        if Regex::new(pat)?.is_match(raw) {
            return Err(
                format!("src-tauri/{name}: matches forbidden thin-shell pattern `{pat}`").into(),
            );
        }
    }
    Ok(())
}

/// 校验 src-tauri 薄壳红线：依赖白名单、WebView 权限、外部二进制配置与零业务 Rust。
pub(super) fn check(root: &Path) -> Result {
    let tauri_dir = root.join("src-tauri");
    check_cargo_deps(&tauri_dir)?;
    check_capabilities(&tauri_dir)?;
    check_tauri_conf(&tauri_dir)?;
    check_sources(&tauri_dir.join("src"))?;
    let build_rs = tauri_dir.join("build.rs");
    if build_rs.is_file() {
        check_rust_source("build.rs", &fs::read_to_string(&build_rs)?)?;
    }
    Ok(())
}

fn check_sources(src_dir: &Path) -> Result {
    for entry in WalkDir::new(src_dir) {
        let entry = entry?;
        if !entry.file_type().is_file() || entry.path().extension().is_none_or(|e| e != "rs") {
            continue;
        }
        let rel = entry.path().strip_prefix(src_dir)?.to_string_lossy();
        if !ALLOWED_RUST_FILES.contains(&rel.as_ref()) {
            return Err(format!("src-tauri/src: disallowed Rust file `{rel}`").into());
        }
        check_rust_source(&rel, &fs::read_to_string(entry.path())?)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
