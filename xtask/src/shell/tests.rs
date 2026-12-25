use super::*;
use std::sync::atomic::{AtomicU64, Ordering};

#[test]
fn enforces_dev_check_and_exact_io_exemptions() -> Result {
    rejects(
        "lib.rs",
        "fn f() { cfg!(debug_assertions); }",
        "tauri::is_dev()",
    );
    let safe = "use std::{collections::{BTreeMap, HashMap}, path::PathBuf};
                use std::process::id; fn f() { tauri::is_dev(); std::process::id(); id(); }";
    for &name in ALLOWED_RUST_FILES {
        check_fixture(name, safe)?;
    }
    let bootstrap = "daemon_bootstrap.rs";
    check_fixture(
        bootstrap,
        r#"
        use ::std::{fs::read_to_string, net::TcpStream};
        fn f() { std::fs::read_to_string("x"); ::std::r#net::TcpStream::connect("127.0.0.1:1"); }
    "#,
    )?;
    for path in [
        "std::fs::write",
        "std::net::TcpListener",
        "std::process::Command",
        "std::process::id_extra",
        "tokio::fs::read_to_string",
        "tokio::net::TcpStream",
        "tokio::process::id",
    ] {
        rejects(bootstrap, &format!("use {path};"), path);
        rejects(bootstrap, &format!("fn f() {{ {path}(); }}"), path);
    }
    Ok(())
}

#[test]
fn allows_single_instance_plugin_and_rejects_any_other_dependency() {
    assert!(allowed_dep(
        "tauri-plugin-single-instance",
        DependencyKind::Normal
    ));
    assert!(allowed_dep("tauri", DependencyKind::Normal));
    assert!(allowed_dep("tauri-plugin-shell", DependencyKind::Normal));
    for rejected in [
        "tauri-plugin-store",
        "tauri-plugin-deep-link",
        "reqwest",
        "serde",
        "serde_json",
        "tokio",
        "windows-sys",
        "tokio-tungstenite",
        "single-instance",
        "zbus",
    ] {
        assert!(
            !allowed_dep(rejected, DependencyKind::Normal),
            "unexpected allowed dependency `{rejected}`"
        );
    }
    assert!(allowed_dep("tauri-build", DependencyKind::Build));
    assert!(!allowed_dep("reqwest", DependencyKind::Build));
    assert!(!allowed_dep("tauri", DependencyKind::Build));
}

fn check_fixture(name: &str, source: &str) -> Result {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let dir = std::env::temp_dir().join(format!(
        "lockbay-shell-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    fs::create_dir(&dir)?;
    let result = fs::write(dir.join(name), source)
        .map_err(Into::into)
        .and_then(|()| check_sources(&dir));
    fs::remove_dir_all(dir)?;
    result
}

fn rejects(name: &str, source: &str, message: &str) -> String {
    let Err(error) = check_fixture(name, source) else {
        panic!("accepted {name} with {message}");
    };
    let error = error.to_string();
    assert!(error.contains(name) && error.contains(message), "{error}");
    error
}

#[test]
fn accepts_only_the_nine_shell_files() -> Result {
    let names = [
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
    assert_eq!(ALLOWED_RUST_FILES.len(), names.len());
    for name in names {
        check_fixture(name, "fn f() { let _ = tauri::is_dev(); }")?;
    }
    rejects("extra.rs", "fn f() {}", "disallowed Rust file");
    Ok(())
}

#[test]
fn rejects_io_outside_bootstrap() {
    for &name in ALLOWED_RUST_FILES {
        if name != "daemon_bootstrap.rs" {
            rejects(
                name,
                r#"fn f() { std::fs::read_to_string("x"); }"#,
                "std::fs::read_to_string",
            );
            rejects(name, "use ::std::net::TcpStream;", "std::net::TcpStream");
            rejects(name, "use std::process::Command;", "std::process::Command");
        }
    }
}

#[test]
fn expands_each_member_of_nested_imports() {
    let source =
        "use std::{collections::{BTreeMap, HashMap}, fs::write, net::TcpStream, process::Command};";
    for name in ["sidecar.rs", "daemon_bootstrap.rs"] {
        let errors = rejects(name, source, "std::fs::write");
        assert!(errors.contains("std::process::Command"), "{errors}");
        assert_eq!(
            errors.contains("std::net::TcpStream"),
            name != "daemon_bootstrap.rs"
        );
    }
}

#[test]
fn rejects_crate_aliases_globs_and_module_renames() {
    for source in [
        "use std as s;",
        "use ::std as s;",
        "use std::{self as s};",
        "use {::std as s, ::std::path::Path};",
        "fn f() { use {::std::io, ::std::fs::write}; }",
        "use tokio as t;",
        "use ::r#tokio::{self as t};",
        "extern crate std as s;",
        "extern crate r#tokio as t;",
        "use std::*;",
        "use tokio::{*};",
        "use std::fs::*;",
        "use std::net::TcpStream::*;",
        "use std::fs::{};",
        "use std::fs as my_fs;",
        "use r#std::{process::{self as p, id}};",
        "fn f() { use ::tokio::{io, r#net::TcpStream as Stream}; }",
    ] {
        rejects("daemon_bootstrap.rs", source, "disallowed");
    }
}

#[test]
fn checks_raw_paths_in_types_expressions_methods_and_macros() {
    for source in [
        "const F: F = std::r#fs::read_to_string;",
        "static S: Option<std::r#net::TcpStream> = None;",
        "impl S { fn f() { let _ = || std::r#process::Command::new(0); } }",
        "fn f() { obj.fetch::<::r#tokio::r#fs::File>(); }",
        "fn f() { ::std::fs::read(); }",
        "fn f() { std::process::run!(); }",
        "fn f() { log!(inner!(::std::r#fs::read(0))); }",
        "fn f() { log!(std::fs::read::<&str>(path)); }",
        "fn f() { wrap!({ extern crate std as s; s::fs::read(0) }); }",
        "fn f() { wrap!({ use std as s; s::net::TcpStream }); }",
    ] {
        rejects("tray.rs", source, "disallowed");
    }
}

#[test]
fn enforces_physical_line_limit() -> Result {
    let line = "const _: () = ();\n";
    check_fixture("tray.rs", &line.repeat(250))?;
    rejects("tray.rs", &line.repeat(251), "exceeds 250 lines");
    Ok(())
}

#[test]
fn rejects_production_skip_but_ignores_test_modules_and_text() -> Result {
    let skip = "rustfmt::skip";
    let allowed = format!(
        r##"// #[{skip}]
        const TEXT: &str = "#[{skip}]";
        #[cfg(test)] mod tests {{ #[{skip}] fn fixture() {{}} }}
        #[r#cfg(test)] fn helper() {{ use std as s; }}
        #[cfg(test)] use {{::std as s, ::std::fs::write}};
        use {{::std::io, ::std::path::Path}};
        impl S {{ #[cfg(test)] #[{skip}] fn f() {{ std::fs::write(); }} }}
        trait T {{ #[cfg(test)] #[{skip}] type Output; }}
        fn f() {{ #[cfg(test)] std::fs::read(); log!("std::net::TcpStream"); }}
        #[rustfmt::skip_extra] fn unrelated() {{}}"##
    );
    check_fixture("shell_state.rs", &allowed)?;
    for attr in [
        skip,
        "::rustfmt :: skip",
        "other::rustfmt::skip",
        "::r#rustfmt::r#skip",
        "cfg_attr(not(test), rustfmt::skip)",
        "cfg_attr(test, rustfmt::skip)",
        "r#cfg_attr(all(), rustfmt::skip)",
        "r#cfg_attr(test, r#rustfmt::r#skip)",
        "cfg_attr(all(), r#cfg_attr(test, rustfmt::skip))",
        "::r#cfg_attr(any(), ::r#cfg_attr(test, ::rustfmt::skip))",
    ] {
        rejects(
            "shell_state.rs",
            &format!("{allowed}\n#[{attr}] fn f() {{}}"),
            skip,
        );
    }
    rejects("daemon_bootstrap.rs", &format!("#![{skip}]"), skip);
    rejects(
        "sidecar.rs",
        &format!("trait T {{ #[cfg_attr(test, {skip})] type A; }}"),
        skip,
    );
    rejects(
        "sidecar.rs",
        &format!("fn f() {{ #[r#cfg_attr(test, {skip})] work(); }}"),
        skip,
    );
    rejects(
        "sidecar.rs",
        &format!("impl S {{ #[{skip}] fn f(&self) {{}} }}"),
        skip,
    );
    Ok(())
}
