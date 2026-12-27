use crate::{Result, architecture, budgets, contracts, shell};
use std::{
    env,
    io::ErrorKind,
    path::{Path, PathBuf},
    process::Command,
};

fn program(bin: &str) -> PathBuf {
    if cfg!(windows) && bin == "pnpm" {
        for dir in env::split_paths(&env::var_os("PATH").unwrap_or_default()) {
            for ext in ["exe", "cmd", "bat"] {
                let path = dir.join(bin).with_extension(ext);
                if path.is_file() {
                    return path;
                }
            }
        }
    }
    bin.into()
}

pub(super) fn run(dir: &Path, bin: &str, args: &[&str]) -> Result {
    eprintln!("==> {bin} {}", args.join(" "));
    let status = Command::new(program(bin))
        .args(args)
        .current_dir(dir)
        .status()
        .map_err(|e| format!("{bin}: {e}"))?;
    if status.success() {
        Ok(())
    } else {
        Err(format!("{bin} {}: {status}", args.join(" ")).into())
    }
}

fn installed(dir: &Path, bin: &str) -> Result<bool> {
    match Command::new(program(bin))
        .arg("--version")
        .current_dir(dir)
        .output()
    {
        Ok(out) if out.status.success() => Ok(true),
        Ok(out) => Err(format!(
            "{bin} --version failed ({}): {}",
            out.status,
            String::from_utf8_lossy(&out.stderr)
        )
        .into()),
        Err(e) if e.kind() == ErrorKind::NotFound => {
            eprintln!("[NOT INSTALLED] {bin}; optional check not run");
            Ok(false)
        }
        Err(e) => Err(e.into()),
    }
}

pub(super) fn tools(root: &Path) -> Result {
    for name in ["cargo-nextest", "cargo-deny"] {
        if installed(root, name)? {
            eprintln!("[AVAILABLE] {name}");
        }
    }
    run(root, "cargo-machete", &["--version"])?;
    for name in ["ast-grep", "knip"] {
        run(&root.join("frontend"), "pnpm", &["exec", name, "--version"])?;
    }
    Ok(())
}

pub(super) fn migration(root: &Path) -> Result {
    run(&root.join("frontend"), "pnpm", &["run", "check:migration"])
}

pub(super) fn tier1(root: &Path) -> Result {
    architecture::check(root)?;
    budgets::check(root)?;
    shell::check(root)?;
    contracts::check(root)?;
    migration(root)?;
    run(root, "cargo", &["check", "--workspace", "--locked"])?;
    if installed(root, "cargo-nextest")? {
        run(
            root,
            "cargo",
            &["nextest", "run", "--locked", "-p", "lockbay-core"],
        )?;
    } else {
        run(root, "cargo", &["test", "--locked", "-p", "lockbay-core"])?;
    }
    let fe = root.join("frontend");
    run(&fe, "pnpm", &["exec", "biome", "check", "src", "tests"])?;
    for config in ["tsconfig.app.json", "tsconfig.test.json"] {
        run(&fe, "pnpm", &["exec", "tsc", "-p", config, "--noEmit"])?;
    }
    run(root, "node", &["scripts/check_ts_budgets.mjs"])
}

fn find_python(root: &Path) -> Result<&'static str> {
    let candidates: &[&str] = if cfg!(windows) {
        &["python", "python3"]
    } else {
        &["python3", "python"]
    };
    for bin in candidates {
        if Command::new(program(bin))
            .arg("--version")
            .current_dir(root)
            .output()
            .is_ok_and(|out| out.status.success())
        {
            return Ok(bin);
        }
    }
    Err("python3/python executable not found in PATH".into())
}

pub(super) fn tier2(root: &Path) -> Result {
    let python = find_python(root)?;
    run(root, python, &["scripts/verify.py"])
}

fn workspace_tests(nextest: bool) -> &'static [&'static [&'static str]] {
    if nextest {
        &[
            &["nextest", "run", "--locked", "--workspace"],
            &["test", "--locked", "--workspace", "--doc"],
        ]
    } else {
        &[&["test", "--locked", "--workspace"]]
    }
}

pub(super) fn rust_checks(root: &Path) -> Result {
    architecture::check(root)?;
    budgets::check(root)?;
    shell::check(root)?;
    contracts::check(root)?;
    migration(root)?;
    run(root, "cargo", &["fmt", "--all", "--check"])?;
    run(
        root,
        "cargo",
        &[
            "clippy",
            "--locked",
            "--workspace",
            "--all-targets",
            "--",
            "-D",
            "warnings",
        ],
    )?;
    let nextest = installed(root, "cargo-nextest").unwrap_or_else(|error| {
        eprintln!("[NOT INSTALLED] cargo-nextest; probe failed: {error}; using cargo test");
        false
    });
    for args in workspace_tests(nextest) {
        run(root, "cargo", args)?;
    }
    if installed(root, "cargo-deny")? {
        let args: &[&str] = match env::var("CARGO_NET_OFFLINE").as_deref() {
            Ok("true" | "1") => &["deny", "--offline", "--locked", "check"],
            _ => &["deny", "--locked", "check"],
        };
        run(root, "cargo", args)?;
    }
    run(root, "cargo-machete", &[])?;
    run(&root.join("frontend"), "pnpm", &["run", "check:unused"])
}

#[test]
fn workspace_test_commands_preserve_doctests() {
    let fallback = workspace_tests(false);
    assert_eq!(fallback.len(), 1);
    assert_eq!(fallback[0], ["test", "--locked", "--workspace"]);
    let fast = workspace_tests(true);
    assert_eq!(fast.len(), 2);
    assert_eq!(fast[0], ["nextest", "run", "--locked", "--workspace"]);
    assert_eq!(fast[1], ["test", "--locked", "--workspace", "--doc"]);
}

fn host_triple(root: &Path) -> Result<String> {
    let out = Command::new("rustc")
        .arg("-vV")
        .current_dir(root)
        .output()?;
    if !out.status.success() {
        return Err("rustc -vV failed".into());
    }
    let stdout = String::from_utf8_lossy(&out.stdout);
    stdout
        .lines()
        .find_map(|l| l.strip_prefix("host:").map(|v| v.trim().to_owned()))
        .filter(|v| !v.is_empty())
        .ok_or_else(|| "unable to parse rustc host triple".into())
}

/// 编译原生 lockbayd 与 lockbay 并按 Tauri externalBin 命名约定复制到 src-tauri/binaries/。
pub(super) fn stage_binaries(root: &Path, release: bool) -> Result {
    let triple = host_triple(root)?;
    let mut args = vec!["build", "--locked", "--bin", "lockbayd", "--bin", "lockbay"];
    if release {
        args.push("--release");
    }
    run(root, "cargo", &args)?;
    let profile = if release { "release" } else { "debug" };
    let suffix = if triple.to_ascii_lowercase().contains("windows") {
        ".exe"
    } else {
        ""
    };
    let out_dir = root.join("src-tauri").join("binaries");
    std::fs::create_dir_all(&out_dir)?;
    for name in ["lockbayd", "lockbay"] {
        let src = root
            .join("target")
            .join(profile)
            .join(format!("{name}{suffix}"));
        let dst = out_dir.join(format!("{name}-{triple}{suffix}"));
        std::fs::copy(&src, &dst)
            .map_err(|e| format!("copy {} -> {}: {e}", src.display(), dst.display()))?;
    }
    Ok(())
}
