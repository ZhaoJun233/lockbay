mod common;
use common::{Daemon, TestResult, init_repo};
use lockbay_runtime::kernel::AgentOsKernel;
use std::{fs, path::Path};

async fn fixture(tmp: &Path) -> Result<Daemon, Box<dyn std::error::Error>> {
    let repo = tmp.join("repo");
    init_repo(&repo)?;
    let kernel = AgentOsKernel::new(tmp.join("fixture"), 0, None);
    assert!(matches!(
        kernel.record_process_usage(
            &repo,
            &"proc-init0001".parse()?,
            "fixture-init",
            (None, None)
        ),
        Err(lockbay_runtime::ArtifactError::Missing(_))
    ));
    drop(kernel);
    let d = Daemon::start_with_env(
        &repo,
        &tmp.join("data"),
        &[
            ("LOCKBAY_BUDGET_TICK_MS", "60000"),
            ("LOCKBAY_GC_TICK_MS", "3600000"),
        ],
    )
    .await?;
    let response = d
        .req(
            "GET",
            &format!("/api/workspaces/{}/worktrees", d.ws_id),
            None,
            &[],
        )
        .await?;
    assert_eq!(response.status, 200);
    assert_eq!(post(&d).await?.status, 409);
    Ok(d)
}
async fn post(d: &Daemon) -> Result<common::HttpRes, Box<dyn std::error::Error>> {
    d.req(
        "POST",
        &format!(
            "/api/workspaces/{}/worktrees/proc-negative/teardown",
            d.ws_id
        ),
        Some(serde_json::json!({"operation_id":"op-negative","expected_revision":7})),
        &[],
    )
    .await
}
#[tokio::test]
async fn redirects_on_unselected_side_are_forbidden() -> TestResult {
    let tmp = tempfile::tempdir()?;
    let d = fixture(tmp.path()).await?;
    let repo = tmp.path().join("repo");
    let other = repo.join(".lockbay");
    assert!(repo.join(".harness/blackboard.db").is_file());
    let outside = tmp.path().join("outside");
    fs::create_dir(&outside)?;
    let sentinel = outside.join("keep");
    fs::write(&sentinel, b"unchanged")?;
    let backup = repo.join("other-backup");
    if other.try_exists()? {
        fs::rename(&other, &backup)?;
    }
    for link in [other.clone(), other.join("blackboard.db-wal")] {
        common::link_dir(&link, &outside)?;
        let res = post(&d).await;
        #[cfg(windows)]
        fs::remove_dir(&link)?;
        #[cfg(unix)]
        fs::remove_file(&link)?;
        let res = res?;
        assert_eq!(res.status, 403);
        assert_eq!(res.json()?["message"], "Task artifact contains a redirect");
        assert_eq!(fs::read(&sentinel)?, b"unchanged");
        assert_eq!(fs::read_dir(&outside)?.count(), 1);
    }
    if backup.try_exists()? {
        fs::remove_dir(&other)?;
        fs::rename(backup, other)?;
    }
    d.stop().await?;
    tmp.close()?;
    Ok(())
}

#[cfg(windows)]
#[tokio::test]
#[ignore = "requires Windows file symlink privilege or Developer Mode"]
async fn unselected_wal_file_symlink_is_forbidden() -> TestResult {
    let tmp = tempfile::tempdir()?;
    let d = fixture(tmp.path()).await?;
    let other = tmp.path().join("repo/.lockbay");
    fs::create_dir_all(&other)?;
    let link = other.join("blackboard.db-wal");
    let sentinel = tmp.path().join("outside-file");
    fs::write(&sentinel, b"unchanged")?;
    if let Err(error) = std::os::windows::fs::symlink_file(&sentinel, &link) {
        d.stop().await?;
        tmp.close()?;
        return Err(error.into());
    }
    let res = post(&d).await;
    fs::remove_file(&link)?;
    let res = res?;
    assert_eq!(res.status, 403);
    assert_eq!(res.json()?["message"], "Task artifact contains a redirect");
    assert_eq!(fs::read(&sentinel)?, b"unchanged");
    d.stop().await?;
    tmp.close()?;
    Ok(())
}

#[cfg(unix)]
mod chmod {
    use super::*;
    use std::{io::ErrorKind, os::unix::fs::PermissionsExt, time::Duration};

    struct Restore<'a>(&'a Path, fs::Permissions);
    impl Drop for Restore<'_> {
        fn drop(&mut self) {
            if let Err(e) = fs::set_permissions(self.0, self.1.clone()) {
                eprintln!("chmod restoration failed: {e}");
            }
        }
    }

    async fn check_logs(d: &Daemon, root: &str) -> TestResult {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            let mut logs = String::new();
            for entry in fs::read_dir(d.data.join("logs"))? {
                let path = entry?.path();
                if path.extension().is_some_and(|ext| ext == "log") {
                    logs.push_str(&fs::read_to_string(path)?);
                }
            }
            assert!(
                !logs.contains(root) && !logs.contains(&d.token),
                "unsafe daemon log"
            );
            if logs.contains(r#""stage":"db_probe""#)
                && logs.contains(r#""stage":"cleanup_snapshot""#)
            {
                return Ok(());
            }
            if tokio::time::Instant::now() >= deadline {
                return Err("missing permission denial events".into());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    #[tokio::test]
    async fn real_denials_preserve_http_mapping() -> TestResult {
        if nix::unistd::geteuid().is_root() {
            eprintln!("SKIP chmod: root can bypass file permissions");
            return Ok(());
        }
        let tmp = tempfile::tempdir()?;
        let repo = tmp.path().join("repo");
        init_repo(&repo)?;
        let d = Daemon::start_with_env(
            &repo,
            &tmp.path().join("data"),
            &[
                ("LOCKBAY_BUDGET_TICK_MS", "60000"),
                ("LOCKBAY_GC_TICK_MS", "3600000"),
                ("LOCKBAY_LOG_FORMAT", "json"),
                ("RUST_LOG", "info"),
            ],
        )
        .await?;
        // Reconcile without a DB, then let a separate SQLite process create and close it.
        let empty = post(&d).await?;
        assert_eq!(empty.status, 409);
        assert_eq!(empty.json()?["message"], "unknown worktree");
        let parent = repo.join(".harness");
        let db = parent.join("blackboard.db");
        assert!(!db.try_exists()?);
        fs::create_dir_all(&parent)?;
        common::sqlite_exec(&db, "VACUUM;")?;
        let root = tmp.path().to_string_lossy();
        for (path, mask, status, message) in [
            (&parent, !0o111, 403, "db_probe"),
            (&db, 0, 409, "cleanup database unavailable (io)"),
        ] {
            let original = fs::metadata(path)?.permissions();
            let mode = original.mode();
            let restore = Restore(path, original);
            fs::set_permissions(path, fs::Permissions::from_mode(mode & mask))?;
            let denial = if path == &parent {
                db.symlink_metadata().err()
            } else {
                fs::File::open(&db).err()
            }
            .ok_or("chmod did not deny access")?;
            assert_eq!(denial.kind(), ErrorKind::PermissionDenied);
            assert_eq!(denial.raw_os_error(), Some(nix::libc::EACCES));
            let response = post(&d).await?;
            drop(restore);
            assert_eq!(fs::metadata(path)?.permissions().mode(), mode);
            assert_eq!(response.status, status);
            assert!(
                !response.text.contains(&*root) && !response.text.contains(&d.token),
                "unsafe teardown response"
            );
            let body = response.json()?;
            let actual = body["message"].as_str().ok_or("missing error message")?;
            assert!(actual.starts_with(message));
            eprintln!("chmod {message}: EACCES, HTTP {status}, mode restored");
        }
        assert_eq!(
            post(&d).await?.json()?["message"],
            "cannot teardown Unknown worktree"
        );
        check_logs(&d, &root).await?;
        d.stop().await?;
        tmp.close()?;
        Ok(())
    }
}

#[cfg(windows)]
mod acl {
    use super::*;
    use std::{
        io::{BufRead, BufReader},
        process::{Command, Stdio},
    };
    // Restoring the saved DACL also runs on stdin EOF if the client unwinds.
    const SCRIPT: &str = r#"
$ErrorActionPreference='Stop'
# SetAccessControl recomputes inheritance and can turn D: into D:AI.
# Write just this object's DACL, preserving its ACEs and inheritance flags.
Add-Type -Name Native -Namespace Acl -MemberDefinition '
    [DllImport("advapi32.dll", CharSet=CharSet.Unicode, SetLastError=true)]
    public static extern bool SetFileSecurity(string path, uint info, byte[] descriptor);'
function Set-Dacl($path,$security) {
    $bytes=$security.GetSecurityDescriptorBinaryForm()
    # High byte of SECURITY_DESCRIPTOR.Control: AI (0x0400) needs AR (0x0100) on write.
    if ($bytes[3] -band 4) { $bytes[3]=$bytes[3] -bor 1 }
    if (![Acl.Native]::SetFileSecurity($path,4,$bytes)) {
        throw [ComponentModel.Win32Exception]::new([Runtime.InteropServices.Marshal]::GetLastWin32Error())
    }
}
$file=$env:TEST_DB
$parent=Split-Path $file
$sid=[Security.Principal.WindowsIdentity]::GetCurrent().User
$access=[Security.AccessControl.AccessControlSections]::Access
$acl=[IO.File]::GetAccessControl($file,$access)
$dir=[IO.Directory]::GetAccessControl($parent,$access)
$original=$acl.GetSecurityDescriptorSddlForm($access)
$before=$dir.GetSecurityDescriptorSddlForm($access)
try {
    if ($env:TEST_RIGHT -eq 'ReadAttributes') {
        $dir.AddAccessRule([Security.AccessControl.FileSystemAccessRule]::new($sid,'ListDirectory','Deny'))
        Set-Dacl $parent $dir
    }
    $acl.AddAccessRule([Security.AccessControl.FileSystemAccessRule]::new($sid,$env:TEST_RIGHT,'Deny'))
    Set-Dacl $file $acl
    [Console]::WriteLine('ready')
    [void][Console]::ReadLine()
} finally {
    try {
        $acl.SetSecurityDescriptorSddlForm($original,$access)
        Set-Dacl $file $acl
    } finally {
        if ($env:TEST_RIGHT -eq 'ReadAttributes') {
            $dir.SetSecurityDescriptorSddlForm($before,$access)
            Set-Dacl $parent $dir
        }
    }
    if ([IO.File]::GetAccessControl($file,$access).GetSecurityDescriptorSddlForm($access) -ne $original -or [IO.Directory]::GetAccessControl($parent,$access).GetSecurityDescriptorSddlForm($access) -ne $before) { throw 'ACL restoration failed' }
}
"#;
    #[tokio::test]
    async fn real_denials_preserve_http_mapping() -> TestResult {
        let tmp = tempfile::tempdir()?;
        let d = fixture(tmp.path()).await?;
        let db = common::workspace_db(&tmp.path().join("repo"));
        for right in ["ReadAttributes", "ReadData"] {
            let mut child = Command::new("powershell.exe")
                .args(["-NoProfile", "-NonInteractive", "-Command", SCRIPT])
                .env("TEST_DB", &db)
                .env("TEST_RIGHT", right)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .spawn()?;
            let mut line = String::new();
            BufReader::new(child.stdout.take().ok_or("missing stdout")?).read_line(&mut line)?;
            let meta = right == "ReadAttributes";
            let denial = if meta {
                db.symlink_metadata().err()
            } else {
                fs::File::open(&db).err()
            };
            let response = post(&d).await;
            drop(child.stdin.take());
            assert!(child.wait()?.success(), "ACL restoration");
            assert_eq!(line.trim(), "ready");
            assert_eq!(
                denial.and_then(|e| e.raw_os_error()),
                Some(5),
                "{right} prerequisite"
            );
            let response = response?;
            assert_eq!(response.status, if meta { 403 } else { 409 });
            let body = response.json()?;
            let message = body["message"].as_str().ok_or("message")?;
            assert!(message.starts_with(if meta {
                "db_probe"
            } else {
                "cleanup database unavailable"
            }));
            assert!(!message.contains(&*tmp.path().to_string_lossy()));
        }
        d.stop().await?;
        tmp.close()?;
        Ok(())
    }
}
