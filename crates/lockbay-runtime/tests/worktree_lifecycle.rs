use lockbay_runtime::worktrees::Worktree;
use std::{
    error::Error,
    fs, io,
    path::{Path, PathBuf},
    process::Command,
};
use tempfile::tempdir;

type Test = Result<(), Box<dyn Error>>;
fn git(root: &Path, args: &[&str]) -> io::Result<String> {
    let out = Command::new("git").args(args).current_dir(root).output()?;
    if !out.status.success() {
        return Err(io::Error::other(
            String::from_utf8_lossy(&out.stderr).into_owned(),
        ));
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().into())
}
fn seed(root: &Path) -> io::Result<()> {
    fs::create_dir_all(root)?;
    git(root, &["init", "-b", "main"])?;
    fs::write(root.join("note"), "base")?;
    git(root, &["add", "note"])?;
    git(
        root,
        &[
            "-c",
            "user.name=T",
            "-c",
            "user.email=t@local",
            "commit",
            "-m",
            "fixture",
        ],
    )?;
    fs::create_dir(root.join("node_modules"))?;
    fs::write(root.join("node_modules/keep"), "sentinel")?;
    fs::write(root.join(".env.local"), "fixture")?;
    Ok(())
}
fn link(source: &Path, dst: &Path) -> io::Result<()> {
    #[cfg(windows)]
    {
        junction::create(source, dst)
    }
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(source, dst)
    }
}
fn unlink(path: &Path) -> io::Result<()> {
    #[cfg(windows)]
    {
        fs::remove_dir(path)
    }
    #[cfg(unix)]
    {
        fs::remove_file(path)
    }
}
fn setup(root: &Path, id: &str) -> Result<(Worktree, PathBuf), Box<dyn Error>> {
    seed(root)?;
    let tree = Worktree::locate(root, &id.parse()?)?;
    tree.create(None)?;
    Ok((tree, root.join(".lockbay/worktrees").join(id)))
}

#[test]
fn git_category_timings() -> Test {
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let (_tree, _path) = setup(&repo, "timing")?;
    for (category, args) in [
        ("rev-parse", &["rev-parse", "HEAD"][..]),
        ("worktree-list", &["worktree", "list", "--porcelain", "-z"]),
        (
            "for-each-ref",
            &["for-each-ref", "refs/heads/lockbay/timing"],
        ),
    ] {
        let start = std::time::Instant::now();
        git(&repo, args)?;
        eprintln!(
            "git_category={category} elapsed_us={}",
            start.elapsed().as_micros()
        );
    }
    Ok(())
}

// The shim runs in the removal child's private PATH. Only the second list
// holds its already sampled output until the parent has locked the tree.
const SHIM: &str = r#"
use std::{env,fs,io::{Read,Write},net::TcpStream,process::Command,time::Duration};
fn main()->Result<(),Box<dyn std::error::Error>>{
    let dir=env::current_exe()?.parent().ok_or("shim")?.to_owned();
    let args:Vec<_>=env::args_os().skip(1).collect();
    let real=env::split_paths(&env::var_os("PATH").ok_or("PATH")?).skip(1)
        .map(|d|d.join(format!("git{}",env::consts::EXE_SUFFIX))).find(|p|p.is_file()).ok_or("git")?;
    let out=Command::new(real).args(&args).output()?;
    if out.status.success() && args.windows(2).any(|a|a[0]=="worktree" && a[1]=="list") {
        let marker=dir.join("first");
        if !marker.exists(){fs::write(marker,[])?;}
        else if !dir.join("released").exists(){
            let mut stream=TcpStream::connect(fs::read_to_string(dir.join("endpoint"))?)?;
            stream.set_read_timeout(Some(Duration::from_secs(15)))?;
            stream.write_all(b"sampled")?;
            let mut ack=[0];stream.read_exact(&mut ack)?;assert_eq!(&ack,b"1");
            fs::write(dir.join("released"),[])?;
        }else{fs::write(dir.join("rechecked"),[])?;}
    }
    std::io::stdout().write_all(&out.stdout)?;
    std::io::stderr().write_all(&out.stderr)?;
    std::process::exit(out.status.code().unwrap_or(1));
}
"#;

#[test]
fn second_list_race_preserves_worktree() -> Test {
    use std::{
        env,
        io::{Read, Write},
        net::TcpListener,
        time::{Duration, Instant},
    };
    if let Some(root) = env::var_os("LOCKBAY_TEST_REMOVE_CHILD") {
        let tree = Worktree::locate(Path::new(&root), &"guarded".parse()?)?;
        assert!(
            matches!(tree.remove(),Err(lockbay_runtime::ArtifactError::Conflict(message)) if message.contains("Cannot safely verify worktree"))
        );
        return Ok(());
    }
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let (_, work) = setup(&repo, "guarded")?;
    let manifest = repo.join(".lockbay/env-links/guarded.json");
    let before = fs::read(&manifest)?;
    let head = git(&repo, &["rev-parse", "refs/heads/lockbay/guarded"])?;
    let shim = tmp.path().join("shim.rs");
    fs::write(&shim, SHIM)?;
    let exe = tmp.path().join(format!("git{}", env::consts::EXE_SUFFIX));
    assert!(
        Command::new("rustc")
            .arg(&shim)
            .arg("-o")
            .arg(exe)
            .status()?
            .success()
    );
    let listener = TcpListener::bind("127.0.0.1:0")?;
    listener.set_nonblocking(true)?;
    fs::write(
        tmp.path().join("endpoint"),
        listener.local_addr()?.to_string(),
    )?;
    let path = env::var_os("PATH").ok_or("missing PATH")?;
    let private =
        env::join_paths(std::iter::once(tmp.path().to_owned()).chain(env::split_paths(&path)))?;
    let mut child = Command::new(env::current_exe()?)
        .args([
            "--exact",
            "second_list_race_preserves_worktree",
            "--nocapture",
        ])
        .env("PATH", private)
        .env("LOCKBAY_TEST_REMOVE_CHILD", &repo)
        .spawn()?;
    let until = Instant::now() + Duration::from_secs(25);
    let mut locked = false;
    let result = (|| -> Test {
        let mut stream = loop {
            match listener.accept() {
                Ok((stream, _)) => break stream,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    if Instant::now() >= until || child.try_wait()?.is_some() {
                        return Err("missing second Git list barrier".into());
                    }
                    std::thread::park_timeout(Duration::from_millis(10));
                }
                Err(e) => return Err(e.into()),
            }
        };
        stream.set_nonblocking(false)?;
        stream.set_read_timeout(Some(Duration::from_secs(5)))?;
        let mut sampled = [0; 7];
        stream.read_exact(&mut sampled)?;
        assert_eq!(&sampled, b"sampled");
        git(&repo, &["worktree", "lock", &work.to_string_lossy()])?;
        locked = true;
        stream.write_all(b"1")?;
        while child.try_wait()?.is_none() {
            if Instant::now() >= until {
                return Err("removal child timed out".into());
            }
            std::thread::park_timeout(Duration::from_millis(10));
        }
        Ok(())
    })();
    if child.try_wait()?.is_none() {
        child.kill()?;
    }
    let status = child.wait()?;
    if locked {
        git(&repo, &["worktree", "unlock", &work.to_string_lossy()])?;
    }
    result?;
    assert!(status.success());
    assert!(tmp.path().join("rechecked").is_file());
    assert!(same_file::is_same_file(
        work.join("node_modules"),
        repo.join("node_modules")
    )?);
    assert_eq!(fs::read(manifest)?, before);
    assert_eq!(
        git(&repo, &["rev-parse", "refs/heads/lockbay/guarded"])?,
        head
    );
    Ok(())
}

#[test]
fn new_layout_grafts_without_admin_and_only_detaches_pointers() -> Test {
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let (t, w) = setup(&repo, "instance")?;
    assert!(same_file::is_same_file(
        w.join("node_modules"),
        repo.join("node_modules")
    )?);
    #[cfg(windows)]
    assert!(junction::exists(w.join("node_modules"))?);
    assert_eq!(fs::read(w.join(".env.local"))?, b"fixture");
    let m: serde_json::Value =
        serde_json::from_slice(&fs::read(repo.join(".lockbay/env-links/instance.json"))?)?;
    assert_eq!(m["links"], serde_json::json!(["node_modules"]));
    fs::create_dir(w.join("real"))?;
    link(&w.join("real"), &w.join("internal"))?;
    let outside = tmp.path().join("outside");
    fs::create_dir(&outside)?;
    fs::write(outside.join("keep"), "outside")?;
    link(&outside, &w.join("foreign"))?;
    assert!(t.remove().is_err());
    assert!(same_file::is_same_file(
        w.join("node_modules"),
        repo.join("node_modules")
    )?);
    assert_eq!(fs::read(outside.join("keep"))?, b"outside");
    unlink(&w.join("foreign"))?;
    assert!(t.remove()?.0.removed);
    assert!(!w.exists());
    assert_eq!(fs::read(repo.join("node_modules/keep"))?, b"sentinel");
    assert_eq!(fs::read(outside.join("keep"))?, b"outside");
    Ok(())
}

#[test]
fn foreign_registration_and_broken_backlink_are_never_deleted() -> Test {
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let (t, w) = setup(&repo, "instance")?;
    let admin = PathBuf::from(git(&w, &["rev-parse", "--absolute-git-dir"])?);
    let original = fs::read(admin.join("gitdir"))?;
    fs::write(
        admin.join("gitdir"),
        repo.join(".git").to_string_lossy().as_bytes(),
    )?;
    assert!(t.remove().is_err());
    assert!(w.join("note").is_file());
    fs::write(admin.join("gitdir"), original)?;
    git(&w, &["switch", "-c", "foreign"])?;
    assert!(t.remove().is_err());
    assert!(w.join("note").is_file());
    git(&w, &["switch", "lockbay/instance"])?;
    let moved = tmp.path().join("relocated");
    unlink(&w.join("node_modules"))?;
    git(
        &repo,
        &[
            "worktree",
            "move",
            w.to_str().ok_or("invalid path")?,
            moved.to_str().ok_or("invalid path")?,
        ],
    )?;
    assert!(t.remove().is_err());
    assert_eq!(fs::read(moved.join("note"))?, b"base");
    Ok(())
}

#[test]
fn offline_recovery_needs_the_recorded_oid_and_does_not_prune_other_ids() -> Test {
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let (t, w) = setup(&repo, "one")?;
    let other = Worktree::locate(&repo, &"two".parse()?)?;
    other.create(None)?;
    let w2 = repo.join(".lockbay/worktrees/two");
    let admin2 = PathBuf::from(git(&w2, &["rev-parse", "--absolute-git-dir"])?);
    let oid = git(&w, &["rev-parse", "HEAD"])?;
    let manifest = repo.join(".lockbay/env-links/one.json");
    let mut m: serde_json::Value = serde_json::from_slice(&fs::read(&manifest)?)?;
    for (path, name) in [(&w, "one-offline"), (&w2, "two-offline")] {
        unlink(&path.join("node_modules"))?;
        fs::rename(path, tmp.path().join(name))?;
    }
    for bad in ["", "0000000000000000000000000000000000000000"] {
        m["teardown_oid"] = bad.into();
        fs::write(&manifest, serde_json::to_vec(&m)?)?;
        assert!(t.remove().is_err());
        assert_eq!(git(&repo, &["rev-parse", "lockbay/one"])?, oid);
    }
    m["teardown_oid"] = oid.into();
    fs::write(&manifest, serde_json::to_vec(&m)?)?;
    assert!(t.remove()?.0.removed);
    assert!(t.remove()?.0.removed);
    assert!(admin2.join("gitdir").exists());
    assert!(git(&repo, &["rev-parse", "--verify", "lockbay/two"]).is_ok());
    assert_eq!(fs::read(tmp.path().join("one-offline/note"))?, b"base");
    Ok(())
}

#[test]
fn detached_ref_changes_corrupt_manifests_and_external_cache_alias_are_not_authority() -> Test {
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let (t, w) = setup(&repo, "slot")?;
    let manifest = repo.join(".lockbay/env-links/slot.json");
    let original = fs::read(&manifest)?;
    fs::write(&manifest, br#"{"links":["../note"]}"#)?;
    assert!(t.remove().is_err());
    fs::write(&manifest, &original)?;
    let foreign = tmp.path().join("foreign-cache");
    fs::rename(repo.join("node_modules"), &foreign)?;
    link(&foreign, &repo.join("node_modules"))?;
    assert!(t.remove().is_err());
    assert_eq!(fs::read(foreign.join("keep"))?, b"sentinel");
    unlink(&repo.join("node_modules"))?;
    fs::rename(foreign, repo.join("node_modules"))?;
    git(&w, &["switch", "--detach"])?;
    let oid = git(&w, &["rev-parse", "HEAD"])?;
    git(
        &repo,
        &[
            "-c",
            "user.name=T",
            "-c",
            "user.email=t@local",
            "commit",
            "--allow-empty",
            "-m",
            "other",
        ],
    )?;
    git(
        &repo,
        &["update-ref", "refs/heads/lockbay/slot", "HEAD", &oid],
    )?;
    assert!(t.remove().is_err());
    assert!(w.join("note").is_file());
    git(
        &repo,
        &["update-ref", "refs/heads/lockbay/slot", &oid, "HEAD"],
    )?;
    assert!(t.remove()?.0.removed);
    git(&repo, &["branch", "lockbay/slot", "HEAD"])?;
    assert!(t.remove().is_err());
    assert_eq!(
        git(&repo, &["rev-parse", "lockbay/slot"])?,
        git(&repo, &["rev-parse", "HEAD"])?
    );
    git(
        &repo,
        &["symbolic-ref", "refs/heads/lockbay/slot", "refs/heads/main"],
    )?;
    assert!(t.remove().is_err());
    assert!(git(&repo, &["rev-parse", "--verify", "refs/heads/main"]).is_ok());
    Ok(())
}

use lockbay_runtime::{
    ArtifactError as E,
    worktrees::{
        DetachedState, MergeState, NodeEnvGraftHook, PrepareContext, PrepareOperation,
        PrepareReceipt, WorktreePrepareHook, with_detached,
    },
};
use std::sync::{
    Mutex,
    atomic::{AtomicBool, Ordering},
};

struct Probe<'a> {
    name: &'static str,
    events: &'a Mutex<Vec<String>>,
    fail_detach: AtomicBool,
    fail_restore: AtomicBool,
}
impl<'a> Probe<'a> {
    fn new(name: &'static str, events: &'a Mutex<Vec<String>>) -> Self {
        Self {
            name,
            events,
            fail_detach: false.into(),
            fail_restore: false.into(),
        }
    }
    fn record(&self, step: &str) -> Result<(), E> {
        self.events
            .lock()
            .map_err(|e| E::Conflict(e.to_string()))?
            .push(format!("{step} {}", self.name));
        Ok(())
    }
}
impl WorktreePrepareHook for Probe<'_> {
    fn id(&self) -> &'static str {
        self.name
    }
    fn install(&self, ctx: &PrepareContext) -> Result<PrepareReceipt, E> {
        assert_eq!(ctx.operation(), &PrepareOperation::Install);
        Ok(PrepareReceipt {
            hook_id: self.name.into(),
            data: ctx.base_commit().into(),
        })
    }
    fn detach(&self, ctx: &PrepareContext, receipt: &PrepareReceipt) -> Result<DetachedState, E> {
        assert_eq!(receipt.data, ctx.base_commit());
        assert_eq!(receipt.hook_id, self.name);
        self.record("detach")?;
        if self.fail_detach.load(Ordering::Relaxed) {
            return Err(E::Conflict("detach fault".into()));
        }
        Ok(DetachedState::new(self.name.into()))
    }
    fn restore(&self, _: &PrepareContext, state: &DetachedState) -> Result<(), E> {
        assert_eq!(state.data, self.name);
        self.record("restore")?;
        if self.fail_restore.load(Ordering::Relaxed) {
            return Err(E::Conflict("restore fault".into()));
        }
        Ok(())
    }
}
fn prepared(
    root: &Path,
    hooks: &[&dyn WorktreePrepareHook],
) -> Result<(Worktree, PathBuf), Box<dyn Error>> {
    seed(root)?;
    let tree = Worktree::locate(root, &"slot".parse()?)?;
    tree.create_with_hooks(None, hooks)?;
    Ok((tree, root.join(".lockbay/worktrees/slot")))
}
fn ordered(events: &Mutex<Vec<String>>) -> Test {
    let mut log = events.lock().map_err(|e| io::Error::other(e.to_string()))?;
    assert_eq!(*log, ["detach b", "detach a", "restore a", "restore b"]);
    log.clear();
    Ok(())
}

#[test]
fn hooks_wrap_snapshots_merges_and_already_merged_retries() -> Test {
    let tmp = tempdir()?;
    let repo = tmp.path();
    let events = Mutex::default();
    let a = Probe::new("a", &events);
    let b = Probe::new("b", &events);
    let hooks: &[&dyn WorktreePrepareHook] = &[&a, &NodeEnvGraftHook, &b];
    let (t, w) = prepared(repo, hooks)?;
    let base = t.complete_snapshot_with_hooks(hooks)?;
    assert_eq!(base, git(repo, &["rev-parse", "HEAD"])?);
    ordered(&events)?;
    fs::write(w.join("note"), "new")?;
    let tip = t.complete_snapshot_with_hooks(hooks)?;
    assert_ne!(tip, base);
    ordered(&events)?;
    a.fail_restore.store(true, Ordering::Relaxed);
    let failed = t
        .merge_with_hooks(Some(&tip), hooks)
        .err()
        .ok_or("expected restore failure")?;
    let head = git(repo, &["rev-parse", "HEAD"])?;
    assert_ne!(base, head);
    assert_eq!(
        failed.state,
        MergeState::Merged {
            merged_oid: head.clone()
        }
    );
    assert!(failed.to_string().contains("restore fault"));
    ordered(&events)?;
    a.fail_restore.store(false, Ordering::Relaxed);
    let retry = t.merge_with_hooks(Some(&tip), hooks)?;
    assert_eq!(
        retry.state,
        MergeState::AlreadyMerged { head: head.clone() }
    );
    assert_eq!(git(repo, &["rev-parse", "HEAD"])?, head);
    ordered(&events)?;
    fs::write(w.join("note"), "again")?;
    assert!(t.merge_with_hooks(None, hooks)?.merged.merged);
    ordered(&events)
}

#[test]
fn hooks_restore_after_conflict_abort_and_git_failure() -> Test {
    let tmp = tempdir()?;
    let repo = tmp.path();
    let events = Mutex::default();
    let a = Probe::new("a", &events);
    let b = Probe::new("b", &events);
    let hooks: &[&dyn WorktreePrepareHook] = &[&a, &b, &NodeEnvGraftHook];
    let (t, w) = prepared(repo, hooks)?;
    fs::write(w.join("note"), "worker")?;
    let admin = PathBuf::from(git(&w, &["rev-parse", "--absolute-git-dir"])?);
    fs::write(admin.join("index.lock"), [])?;
    assert!(matches!(
        t.complete_snapshot_with_hooks(hooks),
        Err(E::Git(_))
    ));
    ordered(&events)?;
    fs::remove_file(admin.join("index.lock"))?;
    let tip = t.complete_snapshot_with_hooks(hooks)?;
    ordered(&events)?;
    fs::write(repo.join(".git/index.lock"), [])?;
    let failure = t
        .merge_with_hooks(Some(&tip), hooks)
        .err()
        .ok_or("Git failure expected")?;
    assert!(matches!(failure.source, E::Git(_)));
    assert_eq!(failure.state, MergeState::NotMerged);
    assert!(failure.to_string().contains("index.lock"));
    assert!(repo.join(".git/index.lock").is_file());
    assert!(!repo.join(".git/MERGE_HEAD").try_exists()?);
    assert_eq!(fs::read(repo.join("note"))?, b"base");
    ordered(&events)?;
    fs::remove_file(repo.join(".git/index.lock"))?;
    fs::write(repo.join("note"), "main")?;
    git(
        repo,
        &[
            "-c",
            "user.name=T",
            "-c",
            "user.email=t@local",
            "commit",
            "-am",
            "diverge",
        ],
    )?;
    let conflict = t.merge_with_hooks(Some(&tip), hooks)?;
    assert_eq!(conflict.conflicts, ["note"]);
    assert_eq!(conflict.state, MergeState::NotMerged);
    assert!(!repo.join(".git/MERGE_HEAD").exists());
    assert_eq!(fs::read(repo.join("note"))?, b"main");
    ordered(&events)
}

#[test]
fn partial_detach_dual_failure_and_ownership_loss() -> Test {
    let tmp = tempdir()?;
    let repo = tmp.path();
    let events = Mutex::default();
    let a = Probe::new("a", &events);
    let b = Probe::new("b", &events);
    let hooks: &[&dyn WorktreePrepareHook] = &[&a, &b, &NodeEnvGraftHook];
    let (t, w) = prepared(repo, hooks)?;
    a.fail_detach.store(true, Ordering::Relaxed);
    let err = t
        .complete_snapshot_with_hooks(hooks)
        .err()
        .ok_or("expected error")?;
    assert!(err.to_string().contains("detach fault"));
    assert_eq!(
        events
            .lock()
            .map_err(|_| "lock")?
            .drain(..)
            .collect::<Vec<_>>(),
        ["detach b", "detach a", "restore b"]
    );
    assert!(w.join("node_modules/keep").is_file());
    a.fail_detach.store(false, Ordering::Relaxed);
    b.fail_restore.store(true, Ordering::Relaxed);
    let ctx = PrepareContext::new(&t, PrepareOperation::Snapshot)?;
    let err = with_detached(hooks, &ctx, || -> Result<(), E> {
        assert!(w.join("node_modules").symlink_metadata().is_err());
        assert!(!w.join(".env.local").exists());
        Err(E::Git("primary fault".into()))
    })
    .err()
    .ok_or("expected error")?
    .to_string();
    assert!(err.contains("primary fault") && err.contains("restore fault"));
    ordered(&events)?;
    #[cfg(windows)]
    assert!(junction::exists(w.join("node_modules"))?);
    #[cfg(unix)]
    assert!(w.join("node_modules").is_symlink());
    assert_eq!(fs::read(w.join(".env.local"))?, b"fixture");
    b.fail_restore.store(false, Ordering::Relaxed);
    let ctx = PrepareContext::new(&t, PrepareOperation::Snapshot)?;
    let marker = fs::read(w.join(".git"))?;
    let err = with_detached(hooks, &ctx, || {
        fs::write(w.join(".git"), "invalid")?;
        Ok(())
    })
    .err()
    .ok_or("expected error")?;
    assert!(err.to_string().contains("unresolved"));
    assert_eq!(
        *events.lock().map_err(|_| "lock")?,
        ["detach b", "detach a"]
    );
    assert!(!w.join(".env.local").exists());
    let m: serde_json::Value =
        serde_json::from_slice(&fs::read(repo.join(".lockbay/env-links/slot.json"))?)?;
    assert_eq!(m["pending"]["unresolved"], true);
    assert_eq!(m["pending"]["operation"], "Snapshot");
    fs::write(w.join(".git"), marker)?;
    assert!(t.complete_snapshot_with_hooks(hooks).is_err());
    assert!(!w.join(".env.local").exists());
    Ok(())
}

#[test]
fn replaced_graft_is_never_followed_or_overwritten() -> Test {
    let tmp = tempdir()?;
    let repo = tmp.path().join("repo");
    let (t, w) = setup(&repo, "slot")?;
    let external = tmp.path().join("external");
    fs::create_dir(&external)?;
    fs::write(external.join("sentinel"), b"unchanged")?;
    let hooks = lockbay_runtime::worktrees::default_prepare_hooks();
    let ctx = PrepareContext::new(&t, PrepareOperation::Snapshot)?;
    let err = with_detached(hooks, &ctx, || {
        link(&external, &w.join("node_modules"))?;
        Ok(())
    })
    .err()
    .ok_or("replaced destination should block recovery")?;
    assert!(err.to_string().contains("unresolved"));
    assert!(same_file::is_same_file(&external, w.join("node_modules"))?);
    assert_eq!(fs::read(external.join("sentinel"))?, b"unchanged");
    assert!(!w.join(".env.local").exists());
    assert!(t.complete_snapshot_with_hooks(hooks).is_err());
    unlink(&w.join("node_modules"))?;
    Ok(())
}
