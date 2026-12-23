mod common;

use common::{
    Daemon, TestResult, git, init_repo, process_exec_rows, python_bin, sqlite_exec,
    trusted_scripts_env, workspace_db, worktree_records, ws_connect,
};
use futures_util::StreamExt;
use lockbay_runtime::kernel::runner::{
    OsIdentityToken, OsProcessIdentityVerifier, ProcessIdentityVerifier, TrustedExecRecord,
    TrustedExecStore,
};
use serde_json::{Value, json};
use std::{
    error::Error,
    fs,
    io::{BufRead, BufReader},
    path::Path,
    process::{Child, Command, Stdio},
    time::Duration,
};
use tempfile::tempdir;
use tokio::time::sleep;
use tokio_tungstenite::tungstenite::Message;

const ISO: &str = "2026-12-22T00:00:00.000Z";

fn posix_path(p: &Path) -> String {
    p.to_string_lossy().replace('\\', "/")
}

fn sql_quote(raw: &str) -> String {
    format!("'{}'", raw.replace('\'', "''"))
}

struct Sleeper {
    child: Child,
}

impl Sleeper {
    fn spawn() -> Result<Self, Box<dyn Error>> {
        let py = python_bin()?;
        let child = Command::new(py)
            .args(["-B", "-u", "-c", "import time; time.sleep(180)"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()?;
        Ok(Self { child })
    }

    fn pid(&self) -> u32 {
        self.child.id()
    }

    fn is_alive(&mut self) -> bool {
        matches!(self.child.try_wait(), Ok(None))
    }
}

impl Drop for Sleeper {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn pid_alive(pid: u32) -> Result<bool, Box<dyn Error>> {
    let script = r#"import os,sys
pid=int(sys.argv[1])
if os.name=='nt':
    import ctypes
    k=ctypes.windll.kernel32
    h=k.OpenProcess(0x00100000|0x1000,False,pid)
    if not h:
        print('0')
    else:
        r=k.WaitForSingleObject(h,0)
        k.CloseHandle(h)
        print('0' if r==0 else '1')
else:
    try:
        with open(f'/proc/{pid}/stat') as f: s=f.read()
        i=s.rfind(')')
        state=s[i+2:i+3]
        print('0' if state in ('Z','X','x') else '1')
    except FileNotFoundError:
        print('0')
"#;
    let out = Command::new(python_bin()?)
        .args(["-B", "-c", script])
        .arg(pid.to_string())
        .output()?;
    if !out.status.success() {
        return Err(format!("pid probe failed: {}", String::from_utf8_lossy(&out.stderr)).into());
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim() == "1")
}

async fn read_json_file(path: &Path) -> Result<Value, Box<dyn Error>> {
    for _ in 0..100 {
        if let Ok(raw) = fs::read_to_string(path)
            && let Ok(value) = serde_json::from_str::<Value>(&raw)
        {
            return Ok(value);
        }
        sleep(Duration::from_millis(50)).await;
    }
    Err(format!("timed out waiting for {}", path.display()).into())
}

fn insert_process_exec(
    db: &Path,
    process_id: &str,
    state: &str,
    identity: Option<(u32, &str)>,
) -> TestResult {
    let (os_pid, token) = match identity {
        Some((pid, token)) => (pid.to_string(), sql_quote(token)),
        None => ("NULL".into(), "NULL".into()),
    };
    let script = format!(
        "INSERT INTO process_execs(process_id,generation,exec_seq,instance_id,os_pid,pid_start_token,state,created_at,updated_at) \
         VALUES ({},{},1,{},{},{},{},{},{});",
        sql_quote(process_id),
        1,
        sql_quote(&format!("inst-{process_id}-1")),
        os_pid,
        token,
        sql_quote(state),
        sql_quote(ISO),
        sql_quote(ISO),
    );
    sqlite_exec(db, &script)
}

fn insert_worktree_record(
    db: &Path,
    ws_id: &str,
    worktree_id: &str,
    process_id: Option<&str>,
    state: &str,
    retained: Option<(&str, &str)>,
) -> TestResult {
    let proc_sql = process_id.map(sql_quote).unwrap_or_else(|| "NULL".into());
    let gen_sql = if process_id.is_some() { "1" } else { "NULL" };
    let (retained_sql, expires_sql) = match retained {
        Some((at, expires)) => (sql_quote(at), sql_quote(expires)),
        None => ("NULL".into(), "NULL".into()),
    };
    let script = format!(
        "INSERT INTO worktree_records(workspace_id,worktree_id,process_id,goal_id,generation,branch,base_oid,snapshot_oid,state,revision,retained_at,expires_at,reason,operation_id,last_error,created_at,updated_at) \
         VALUES ({},{},{},NULL,{}, {},NULL,NULL,{},1,{},{},NULL,NULL,NULL,{},{});",
        sql_quote(ws_id),
        sql_quote(worktree_id),
        proc_sql,
        gen_sql,
        sql_quote(&format!("lockbay/{worktree_id}")),
        sql_quote(state),
        retained_sql,
        expires_sql,
        sql_quote(ISO),
        sql_quote(ISO),
    );
    sqlite_exec(db, &script)
}

fn create_worktree_artifact(repo: &Path, id: &str) -> TestResult {
    let dir = repo.join(".lockbay/worktrees").join(id);
    fs::create_dir_all(&dir)?;
    fs::write(dir.join("artifact.txt"), "retained\n")?;
    git(repo, &["branch", &format!("lockbay/{id}")])?;
    Ok(())
}

fn capture_token(os_pid: u32) -> Result<OsIdentityToken, Box<dyn Error>> {
    let verifier = OsProcessIdentityVerifier::new();
    Ok(verifier.capture(os_pid)?)
}

fn write_trusted_record(
    data: &Path,
    ws_id: &str,
    process_id: &str,
    token: &OsIdentityToken,
) -> TestResult {
    let store = TrustedExecStore::new(data);
    let rec = TrustedExecRecord {
        daemon_instance_id: "daemon-old-test".into(),
        workspace_id: ws_id.into(),
        workspace_lease_gen: 1,
        process_id: process_id.into(),
        generation: 1,
        exec_seq: 1,
        os_pid: token.os_pid,
        pid_start_token: token.pid_start_token.clone(),
        platform_fingerprint: token.platform_fingerprint.clone(),
        recorded_at: ISO.into(),
    };
    store.record_active(&rec)?;
    Ok(())
}

async fn prime_workspace(repo: &Path, data: &Path) -> Result<String, Box<dyn Error>> {
    fs::create_dir_all(data)?;
    let dump = data.with_extension("prime-dump");
    fs::create_dir_all(&dump)?;
    let script = dump.join("prime_root.py");
    fs::write(&script, "import sys\nfor _ in sys.stdin:\n    pass\n")?;
    let py = python_bin()?;
    let trusted = trusted_scripts_env(&[&script]);
    let daemon = Daemon::start_with_env(
        repo,
        data,
        &[("LOCKBAY_TRUSTED_CUSTOM_SCRIPTS", trusted.as_str())],
    )
    .await?;
    let ws = daemon.ws_id.clone();
    let cmd = format!("{py} -u \"{}\"", posix_path(&script));
    let created = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{ws}/goals"),
            Some(json!({
                "title": "Prime DB",
                "prompt": "wait",
                "preset_id": "claude",
                "custom_cmd": cmd,
                "permission_mode": "auto",
                "isolation_mode": "shared_read_write"
            })),
            &[],
        )
        .await?;
    if created.status != 201 {
        return Err(format!("prime goal failed: {} {}", created.status, created.text).into());
    }
    let goal_id = created.json()?["goal_id"]
        .as_str()
        .ok_or("missing prime goal id")?
        .to_owned();
    let cancelled = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{ws}/goals/{goal_id}/cancel"),
            None,
            &[],
        )
        .await?;
    if cancelled.status != 200 {
        return Err(format!(
            "prime cancel failed: {} {}",
            cancelled.status, cancelled.text
        )
        .into());
    }
    daemon.stop().await?;
    Ok(ws)
}

fn worktree_record_for<'a>(rows: &'a [Value], id: &str) -> Option<&'a Value> {
    rows.iter().find(|rec| {
        rec["worktree_id"].as_str() == Some(id) || rec["process_id"].as_str() == Some(id)
    })
}

#[tokio::test]
async fn lazy_open_reconciles_once_and_repeated_focus_does_not_rescan() -> TestResult {
    let temp = tempdir()?;
    let repo = temp.path().join("repo");
    init_repo(&repo)?;
    let prime_data = temp.path().join("prime-data");
    let ws_id = prime_workspace(&repo, &prime_data).await?;
    let mut sleeper = Sleeper::spawn()?;
    let token = capture_token(sleeper.pid())?;
    let db = workspace_db(&repo);
    insert_process_exec(
        &db,
        "proc-sleeper1",
        "active",
        Some((token.os_pid, &token.pid_start_token)),
    )?;
    insert_worktree_record(
        &db,
        &ws_id,
        "proc-sleeper1",
        Some("proc-sleeper1"),
        "running",
        None,
    )?;
    create_worktree_artifact(&repo, "proc-sleeper1")?;
    let data = temp.path().join("lazy-data");
    fs::create_dir_all(&data)?;
    write_trusted_record(&data, &ws_id, "proc-sleeper1", &token)?;
    let mut daemon = Daemon::start_lazy(&data, &[]).await?;
    assert!(sleeper.is_alive(), "no reconcile before lazy open");
    let open = daemon
        .req(
            "POST",
            "/api/workspaces",
            Some(json!({"repo_root": repo})),
            &[],
        )
        .await?;
    assert_eq!(open.status, 200, "{}", open.text);
    let opened_id = open.json()?["active_workspace_id"]
        .as_str()
        .ok_or("missing active workspace id")?
        .to_owned();
    assert_eq!(opened_id, ws_id);
    daemon.ws_id = ws_id.clone();
    assert!(
        !sleeper.is_alive(),
        "lazy open reconcile must terminate verified stale process"
    );
    let rows = process_exec_rows(&repo, &ws_id)?;
    let exec = rows
        .iter()
        .find(|row| row["process_id"] == "proc-sleeper1")
        .ok_or("missing reconciled exec row")?;
    let expected_exec = if cfg!(windows) {
        "reconciled"
    } else {
        "unresolved"
    };
    assert_eq!(exec["state"], expected_exec, "exec={exec}");
    let records = worktree_records(&repo, &ws_id)?;
    let wt = worktree_record_for(&records, "proc-sleeper1").ok_or("missing worktree record")?;
    let expected_wt = if cfg!(windows) {
        "crash_retained"
    } else {
        "unresolved"
    };
    assert_eq!(wt["state"], expected_wt, "worktree={wt}");
    assert!(repo.join(".lockbay/worktrees/proc-sleeper1").is_dir());
    // 在打开完成后植入未对账行；重复 focus / 重复 open 不得触发第二次扫盘。
    insert_process_exec(&db, "proc-focus1", "launching", None)?;
    for _ in 0..2 {
        let focused = daemon
            .req("POST", &format!("/api/workspaces/{ws_id}/focus"), None, &[])
            .await?;
        assert_eq!(focused.status, 200, "{}", focused.text);
    }
    let reopened = daemon
        .req(
            "POST",
            "/api/workspaces",
            Some(json!({"repo_root": repo})),
            &[],
        )
        .await?;
    assert_eq!(reopened.status, 200, "{}", reopened.text);
    let rows = process_exec_rows(&repo, &ws_id)?;
    let focus_row = rows
        .iter()
        .find(|row| row["process_id"] == "proc-focus1")
        .ok_or("missing focus probe row")?;
    assert_eq!(
        focus_row["state"], "launching",
        "repeated focus must not rescan: {focus_row}"
    );
    // 关闭工作区清理租约/对账槽位；重开获得新 lease_gen 并重新执行单次对账。
    let closed = daemon
        .req("DELETE", &format!("/api/workspaces/{ws_id}"), None, &[])
        .await?;
    assert_eq!(closed.status, 200, "{}", closed.text);
    let reopened = daemon
        .req(
            "POST",
            "/api/workspaces",
            Some(json!({"repo_root": repo})),
            &[],
        )
        .await?;
    assert_eq!(reopened.status, 200, "{}", reopened.text);
    let rows = process_exec_rows(&repo, &ws_id)?;
    let reopened_row = rows
        .iter()
        .find(|row| row["process_id"] == "proc-focus1")
        .ok_or("missing reopened reconcile probe row")?;
    assert_eq!(
        reopened_row["state"], "reconciled",
        "reopen with new lease must reconcile pending launches: {reopened_row}"
    );
    daemon.stop().await?;
    Ok(())
}

#[tokio::test]
async fn crash_restart_reconciles_real_child_and_retains_worktree() -> TestResult {
    let temp = tempdir()?;
    let repo = temp.path().join("repo");
    let data = temp.path().join("data");
    let dump = temp.path().join("dump");
    init_repo(&repo)?;
    fs::create_dir_all(&data)?;
    fs::create_dir_all(&dump)?;
    let script = dump.join("root_sleep.py");
    fs::write(
        &script,
        r#"import json,os,pathlib,sys,time
dump=pathlib.Path(sys.argv[1]); pid=os.environ["LOCKBAY_PROCESS_ID"]
dump.joinpath(f"{pid}.json").write_text(json.dumps({"pid":pid,"os_pid":os.getpid(),"token":os.environ["LOCKBAY_PROC_TOKEN"]}),encoding="utf-8")
while True:
    time.sleep(0.5)
"#,
    )?;
    let py = python_bin()?;
    let trusted = trusted_scripts_env(&[&script]);
    let envs = [("LOCKBAY_TRUSTED_CUSTOM_SCRIPTS", trusted.as_str())];
    let daemon = Daemon::start_with_env(&repo, &data, &envs).await?;
    let ws_id = daemon.ws_id.clone();
    let cmd = format!(
        "{py} -u \"{}\" \"{}\"",
        posix_path(&script),
        posix_path(&dump)
    );
    let goal = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{ws_id}/goals"),
            Some(json!({
                "title": "Crash Recovery",
                "prompt": "stay alive",
                "preset_id": "claude",
                "custom_cmd": cmd,
                "permission_mode": "auto",
                "isolation_mode": "worktree"
            })),
            &[],
        )
        .await?;
    assert_eq!(goal.status, 201, "{}", goal.text);
    let root_id = goal.json()?["root_process_id"]
        .as_str()
        .ok_or("missing root pid")?
        .to_owned();
    let info = read_json_file(&dump.join(format!("{root_id}.json"))).await?;
    let os_pid = u32::try_from(info["os_pid"].as_u64().ok_or("missing os_pid")?)?;
    assert!(
        pid_alive(os_pid)?,
        "root child must be running before crash"
    );
    daemon.stop().await?;
    sleep(Duration::from_millis(200)).await;
    let restarted = Daemon::start_with_env(&repo, &data, &envs).await?;
    let rows = process_exec_rows(&repo, &ws_id)?;
    let exec = rows
        .iter()
        .find(|row| row["process_id"] == root_id)
        .ok_or("missing process_exec after restart")?;
    let expected_exec = if cfg!(windows) {
        "reconciled"
    } else {
        "unresolved"
    };
    assert_eq!(exec["state"], expected_exec, "exec={exec}");
    assert!(
        !pid_alive(os_pid)?,
        "stale child {os_pid} must not keep running"
    );
    let records = worktree_records(&repo, &ws_id)?;
    let wt = worktree_record_for(&records, &root_id).ok_or("missing retained worktree")?;
    let expected_wt = if cfg!(windows) {
        "crash_retained"
    } else {
        "unresolved"
    };
    assert_eq!(wt["state"], expected_wt, "worktree={wt}");
    let wt_dir = repo.join(".lockbay/worktrees").join(&root_id);
    assert!(wt_dir.is_dir(), "worktree must not be deleted on reconcile");
    let trusted_left = TrustedExecStore::new(&data).list_workspace_records(&ws_id)?;
    assert!(
        !trusted_left.iter().any(|rec| rec.process_id == root_id),
        "trusted exec record must be cleaned after verified exit"
    );
    restarted.stop().await?;
    Ok(())
}

#[tokio::test]
async fn missing_or_tampered_private_record_refuses_kill_and_retains_unresolved() -> TestResult {
    for mode in ["missing", "tampered"] {
        let temp = tempdir()?;
        let repo = temp.path().join("repo");
        init_repo(&repo)?;
        let prime_data = temp.path().join("prime-data");
        let ws_id = prime_workspace(&repo, &prime_data).await?;
        let mut sleeper = Sleeper::spawn()?;
        let token = capture_token(sleeper.pid())?;
        let db = workspace_db(&repo);
        insert_process_exec(
            &db,
            "proc-refuse1",
            "active",
            Some((token.os_pid, &token.pid_start_token)),
        )?;
        insert_worktree_record(
            &db,
            &ws_id,
            "proc-refuse1",
            Some("proc-refuse1"),
            "running",
            None,
        )?;
        create_worktree_artifact(&repo, "proc-refuse1")?;
        let daemon_data = temp.path().join("daemon-data");
        fs::create_dir_all(&daemon_data)?;
        let other_sleeper = if mode == "tampered" {
            let mut other = Sleeper::spawn()?;
            let other_token = capture_token(other.pid())?;
            write_trusted_record(&daemon_data, &ws_id, "proc-refuse1", &other_token)?;
            let _ = other.is_alive();
            Some(other)
        } else {
            None
        };
        let daemon = Daemon::start_with_env(&repo, &daemon_data, &[]).await?;
        assert!(
            sleeper.is_alive(),
            "mode={mode}: missing/tampered trusted record must never authorize termination"
        );
        let rows = process_exec_rows(&repo, &ws_id)?;
        let exec = rows
            .iter()
            .find(|row| row["process_id"] == "proc-refuse1")
            .ok_or("missing exec row")?;
        assert_eq!(exec["state"], "unresolved", "mode={mode} exec={exec}");
        let records = worktree_records(&repo, &ws_id)?;
        let wt = worktree_record_for(&records, "proc-refuse1").ok_or("missing worktree")?;
        assert_eq!(wt["state"], "unresolved", "mode={mode} worktree={wt}");
        assert!(wt["retained_at"].is_null() && wt["expires_at"].is_null());
        assert!(repo.join(".lockbay/worktrees/proc-refuse1").is_dir());
        let trusted = TrustedExecStore::new(&daemon_data).list_workspace_records(&ws_id)?;
        if mode == "tampered" {
            assert_eq!(trusted.len(), 1, "tampered private record must be retained");
        } else {
            assert!(trusted.is_empty(), "missing private record stays missing");
        }
        daemon.stop().await?;
        drop(other_sleeper);
    }
    Ok(())
}

#[tokio::test]
async fn restart_does_not_refresh_expires_at_and_expiry_reclaims_with_tombstone() -> TestResult {
    let temp = tempdir()?;
    let repo = temp.path().join("repo");
    let data = temp.path().join("data");
    let dump = temp.path().join("dump");
    init_repo(&repo)?;
    fs::create_dir_all(&data)?;
    fs::create_dir_all(&dump)?;
    let script = dump.join("root_sleep.py");
    fs::write(
        &script,
        r#"import json,os,pathlib,sys
dump=pathlib.Path(sys.argv[1]); pid=os.environ["LOCKBAY_PROCESS_ID"]
dump.joinpath(f"{pid}.json").write_text(json.dumps({"pid":pid,"os_pid":os.getpid()}),encoding="utf-8")
for _ in sys.stdin:
    pass
"#,
    )?;
    let py = python_bin()?;
    let trusted = trusted_scripts_env(&[&script]);
    let ttl = "3600000";
    let envs = [
        ("LOCKBAY_WORKTREE_TTL_MS", ttl),
        ("LOCKBAY_TRUSTED_CUSTOM_SCRIPTS", trusted.as_str()),
    ];
    let daemon = Daemon::start_with_env(&repo, &data, &envs).await?;
    let ws_id = daemon.ws_id.clone();
    let cmd = format!(
        "{py} -u \"{}\" \"{}\"",
        posix_path(&script),
        posix_path(&dump)
    );
    let goal = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{ws_id}/goals"),
            Some(json!({
                "title": "Retention TTL",
                "prompt": "stay alive",
                "preset_id": "claude",
                "custom_cmd": cmd,
                "permission_mode": "auto",
                "isolation_mode": "worktree"
            })),
            &[],
        )
        .await?;
    assert_eq!(goal.status, 201, "{}", goal.text);
    let goal_json = goal.json()?;
    let root_id = goal_json["root_process_id"]
        .as_str()
        .ok_or("missing root id")?
        .to_owned();
    let goal_id = goal_json["goal_id"]
        .as_str()
        .ok_or("missing goal id")?
        .to_owned();
    let _ = read_json_file(&dump.join(format!("{root_id}.json"))).await?;
    let cancelled = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{ws_id}/goals/{goal_id}/cancel"),
            None,
            &[],
        )
        .await?;
    assert_eq!(cancelled.status, 200, "{}", cancelled.text);
    let records = worktree_records(&repo, &ws_id)?;
    let wt = worktree_record_for(&records, &root_id).ok_or("missing retained worktree")?;
    assert_eq!(wt["state"], "cancelled_retained", "worktree={wt}");
    let retained_at = wt["retained_at"]
        .as_str()
        .ok_or("missing retained_at")?
        .to_owned();
    let expires_at = wt["expires_at"]
        .as_str()
        .ok_or("missing expires_at")?
        .to_owned();
    let worktree_id = wt["worktree_id"]
        .as_str()
        .ok_or("missing worktree_id")?
        .to_owned();
    let wt_dir = repo.join(".lockbay/worktrees").join(&worktree_id);
    assert!(wt_dir.is_dir());
    daemon.stop().await?;
    for _ in 0..2 {
        let restarted = Daemon::start_with_env(&repo, &data, &envs).await?;
        let records = worktree_records(&repo, &ws_id)?;
        let wt = worktree_record_for(&records, &worktree_id).ok_or("record vanished")?;
        assert_eq!(wt["state"], "cancelled_retained", "record={wt}");
        assert_eq!(wt["retained_at"].as_str(), Some(retained_at.as_str()));
        assert_eq!(wt["expires_at"].as_str(), Some(expires_at.as_str()));
        assert!(
            wt_dir.is_dir(),
            "unexpired retained worktree must survive restart"
        );
        restarted.stop().await?;
    }
    let expired_iso = "2020-01-01T00:00:00.000Z";
    sqlite_exec(
        &workspace_db(&repo),
        &format!(
            "UPDATE worktree_records SET expires_at={} WHERE workspace_id={} AND worktree_id={};",
            sql_quote(expired_iso),
            sql_quote(&ws_id),
            sql_quote(&worktree_id)
        ),
    )?;
    let restarted = Daemon::start_with_env(&repo, &data, &envs).await?;
    let records = worktree_records(&repo, &ws_id)?;
    let wt = worktree_record_for(&records, &worktree_id).ok_or("record vanished after gc")?;
    assert_eq!(wt["state"], "removed", "record={wt}");
    assert_eq!(wt["retained_at"].as_str(), Some(retained_at.as_str()));
    assert_eq!(wt["expires_at"].as_str(), Some(expired_iso));
    assert!(!wt_dir.exists(), "expired worktree must be reclaimed");
    let branches = git(
        &repo,
        &[
            "for-each-ref",
            "--format=%(refname:short)",
            "refs/heads/lockbay/proc-*",
        ],
    )?;
    assert!(
        !branches
            .lines()
            .any(|b| b.trim() == format!("lockbay/{worktree_id}"))
    );
    restarted.stop().await?;
    Ok(())
}

#[tokio::test]
async fn corrupt_or_busy_database_fails_explicitly_without_deleting_worktree() -> TestResult {
    for mode in ["corrupt", "busy"] {
        let temp = tempdir()?;
        let repo = temp.path().join("repo");
        init_repo(&repo)?;
        let prime_data = temp.path().join("prime-data");
        let _ = prime_workspace(&repo, &prime_data).await?;
        let id = "proc-orphan77";
        create_worktree_artifact(&repo, id)?;
        let db = workspace_db(&repo);
        let mut lock_child = None;
        if mode == "corrupt" {
            for suffix in ["", "-wal", "-shm"] {
                let path = if suffix.is_empty() {
                    db.clone()
                } else {
                    db.with_file_name(format!("blackboard.db{suffix}"))
                };
                let _ = fs::remove_file(path);
            }
            fs::write(&db, b"corrupted blackboard database")?;
        } else {
            let py = python_bin()?;
            let mut child = Command::new(py)
                .args([
                    "-B",
                    "-u",
                    "-c",
                    "import sqlite3,sys; c=sqlite3.connect(sys.argv[1]); c.execute('BEGIN EXCLUSIVE'); print('locked',flush=True); sys.stdin.readline()",
                ])
                .arg(&db)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .spawn()?;
            let stdout = child.stdout.take().ok_or("missing lock stdout")?;
            let mut line = String::new();
            BufReader::new(stdout).read_line(&mut line)?;
            assert_eq!(line.trim(), "locked");
            lock_child = Some(child);
        }
        let lazy_data = temp.path().join("lazy-data");
        fs::create_dir_all(&lazy_data)?;
        let daemon = Daemon::start_lazy(&lazy_data, &[]).await?;
        let opened = daemon
            .req(
                "POST",
                "/api/workspaces",
                Some(json!({"repo_root": repo})),
                &[],
            )
            .await?;
        assert!(
            opened.status >= 400,
            "mode={mode} expected explicit failure, got {} {}",
            opened.status,
            opened.text
        );
        let dir = repo.join(".lockbay/worktrees").join(id);
        assert!(dir.is_dir(), "mode={mode}: worktree must not be deleted");
        let branches = git(
            &repo,
            &[
                "for-each-ref",
                "--format=%(refname:short)",
                "refs/heads/lockbay/proc-*",
            ],
        )?;
        assert!(
            branches
                .lines()
                .any(|b| b.trim() == format!("lockbay/{id}")),
            "mode={mode}: branch must be preserved"
        );
        daemon.stop().await?;
        if let Some(mut child) = lock_child {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
    Ok(())
}

#[tokio::test]
async fn interrupted_launch_is_reconciled_and_retains_worktree() -> TestResult {
    let temp = tempdir()?;
    let repo = temp.path().join("repo");
    init_repo(&repo)?;
    let prime_data = temp.path().join("prime-data");
    let ws_id = prime_workspace(&repo, &prime_data).await?;
    let db = workspace_db(&repo);
    insert_process_exec(&db, "proc-int1", "launching", None)?;
    insert_worktree_record(&db, &ws_id, "proc-int1", Some("proc-int1"), "running", None)?;
    create_worktree_artifact(&repo, "proc-int1")?;
    let data = temp.path().join("data");
    fs::create_dir_all(&data)?;
    let daemon = Daemon::start_with_env(&repo, &data, &[]).await?;
    let rows = process_exec_rows(&repo, &ws_id)?;
    let exec = rows
        .iter()
        .find(|row| row["process_id"] == "proc-int1")
        .ok_or("missing interrupted exec row")?;
    assert_eq!(exec["state"], "reconciled", "exec={exec}");
    let records = worktree_records(&repo, &ws_id)?;
    let wt = worktree_record_for(&records, "proc-int1").ok_or("missing retained worktree")?;
    assert_eq!(wt["state"], "crash_retained", "worktree={wt}");
    assert!(wt["retained_at"].is_string() && wt["expires_at"].is_string());
    assert!(repo.join(".lockbay/worktrees/proc-int1").is_dir());
    daemon.stop().await?;
    Ok(())
}

async fn mounted_workspace_ids(daemon: &Daemon) -> Result<Vec<String>, Box<dyn Error>> {
    let snap = daemon.req("GET", "/api/workspaces", None, &[]).await?;
    if snap.status != 200 {
        return Err(format!("GET /api/workspaces failed: {} {}", snap.status, snap.text).into());
    }
    let body = snap.json()?;
    let list = body["workspaces"]
        .as_array()
        .ok_or("missing workspaces array")?;
    Ok(list
        .iter()
        .filter_map(|w| w["workspace_id"].as_str().map(str::to_owned))
        .collect())
}

#[tokio::test]
async fn failed_lazy_open_does_not_mount_or_broadcast_and_retry_stays_failed() -> TestResult {
    let temp = tempdir()?;
    let repo = temp.path().join("repo");
    init_repo(&repo)?;
    let prime_data = temp.path().join("prime-data");
    let ws_id = prime_workspace(&repo, &prime_data).await?;
    let lazy_data = temp.path().join("lazy-data");
    fs::create_dir_all(&lazy_data)?;
    let daemon =
        Daemon::start_lazy(&lazy_data, &[("LOCKBAY_WORKTREE_TTL_MS", "not-a-number")]).await?;
    let ticket = daemon.ws_ticket().await?;
    let mut ws = ws_connect(
        &daemon.ws_url(&format!("/ws/events?ticket={ticket}")),
        "http://localhost:5173",
    )
    .await?;
    let first = daemon
        .req(
            "POST",
            "/api/workspaces",
            Some(json!({"repo_root": repo})),
            &[],
        )
        .await?;
    assert!(
        first.status >= 400,
        "first lazy open must fail explicitly: {} {}",
        first.status,
        first.text
    );
    let leaked = tokio::time::timeout(Duration::from_millis(400), async {
        while let Some(item) = ws.next().await {
            if let Ok(Message::Text(text)) = item
                && let Ok(value) = serde_json::from_str::<Value>(text.as_str())
                && value["type"] == "workspaces_changed"
            {
                return Some(value);
            }
        }
        None
    })
    .await;
    assert!(
        !matches!(leaked, Ok(Some(_))),
        "failed lazy open must not broadcast workspaces_changed: {leaked:?}"
    );
    let mounted = mounted_workspace_ids(&daemon).await?;
    assert!(
        mounted.is_empty(),
        "failed lazy open must not remain mounted: {mounted:?}"
    );
    for attempt in 0..2 {
        let retry = daemon
            .req(
                "POST",
                "/api/workspaces",
                Some(json!({"repo_root": repo})),
                &[],
            )
            .await?;
        assert!(
            retry.status >= 400,
            "retry {attempt} with broken reconcile config must fail, got {} {}",
            retry.status,
            retry.text
        );
        let mounted = mounted_workspace_ids(&daemon).await?;
        assert!(
            mounted.is_empty(),
            "retry {attempt} must not leave workspace mounted: {mounted:?}"
        );
    }
    let goal = daemon
        .req(
            "POST",
            &format!("/api/workspaces/{ws_id}/goals"),
            Some(json!({
                "title": "After failed opens",
                "prompt": "hi",
                "preset_id": "claude",
                "permission_mode": "auto",
                "isolation_mode": "shared_read_write"
            })),
            &[],
        )
        .await?;
    assert!(
        goal.status >= 400,
        "goal on unmounted workspace must fail explicitly: {} {}",
        goal.status,
        goal.text
    );
    daemon.stop().await?;
    Ok(())
}

#[tokio::test]
async fn failed_startup_sweep_focus_retries_and_fails_explicitly() -> TestResult {
    let temp = tempdir()?;
    let repo = temp.path().join("repo");
    init_repo(&repo)?;
    let prime_data = temp.path().join("prime-data");
    let ws_id = prime_workspace(&repo, &prime_data).await?;
    let data = temp.path().join("data");
    fs::create_dir_all(&data)?;
    let daemon =
        Daemon::start_with_env(&repo, &data, &[("LOCKBAY_WORKTREE_TTL_MS", "not-a-number")])
            .await?;
    assert_eq!(daemon.ws_id, ws_id);
    for attempt in 0..2 {
        let opened = daemon
            .req(
                "POST",
                "/api/workspaces",
                Some(json!({"repo_root": repo})),
                &[],
            )
            .await?;
        assert!(
            opened.status >= 400,
            "open on startup-unreconciled workspace attempt {attempt} must fail: {} {}",
            opened.status,
            opened.text
        );
        let focused = daemon
            .req("POST", &format!("/api/workspaces/{ws_id}/focus"), None, &[])
            .await?;
        assert!(
            focused.status >= 400,
            "focus on startup-unreconciled workspace attempt {attempt} must fail: {} {}",
            focused.status,
            focused.text
        );
    }
    let mounted = mounted_workspace_ids(&daemon).await?;
    assert_eq!(mounted, vec![ws_id]);
    daemon.stop().await?;
    Ok(())
}
