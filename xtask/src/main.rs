mod architecture;
mod budgets;
mod contracts;
mod gates;
mod parity;
mod production;
mod shell;

use std::{env, error::Error, path::Path, process::ExitCode};

type Result<T = ()> = std::result::Result<T, Box<dyn Error>>;

fn run() -> Result {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .ok_or("missing workspace root")?;
    let args: Vec<_> = env::args().skip(1).collect();
    match args.as_slice() {
        [cmd] if cmd == "arch" => {
            architecture::check(root)?;
            budgets::check(root)?;
            shell::check(root)?;
            contracts::check(root)?;
            gates::migration(root)
        }
        [cmd] if cmd == "tier1" => gates::tier1(root),
        [cmd] if cmd == "tier2" => gates::tier2(root),
        [cmd] if cmd == "rust-checks" => gates::rust_checks(root),
        [cmd] if cmd == "tools" => gates::tools(root),
        [cmd] if cmd == "stage-binaries" => gates::stage_binaries(root, false),
        [cmd, flag] if cmd == "stage-binaries" && flag == "--release" => {
            gates::stage_binaries(root, true)
        }
        _ => Err(
            "usage: cargo xtask <arch | tier1 | tier2 | rust-checks | tools | stage-binaries [--release]>"
                .into(),
        ),
    }
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("[xtask] {err}");
            ExitCode::FAILURE
        }
    }
}
