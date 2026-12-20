mod common;
#[path = "scheduled_scope/drain.rs"]
mod drain;

use common::{TestResult, git, init_repo};
use lockbay_runtime::{
    manual::{Approval, Decision, Notice, Preset, ScheduleConfig, StartContext, Terminals},
    tasks::{CreateTask, TaskBoard, WireTaskStatus as Status},
};
use std::{
    fs,
    path::Path,
    sync::{Arc, mpsc},
    time::Duration,
};

type Fallible<T> = Result<T, Box<dyn std::error::Error>>;

struct Fixture {
    hub: Terminals,
    ctx: StartContext,
    events: mpsc::Receiver<Notice>,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.hub.close();
    }
}

fn config() -> ScheduleConfig {
    ScheduleConfig {
        agent_ids: vec!["agent-1".into()],
        preset_id: Preset::Custom,
        custom_cmd: Some("git -c color.ui=false status --short".into()),
        auto_fix: false,
        ..Default::default()
    }
}

fn fixture(root: &Path) -> Fixture {
    let (sender, events) = mpsc::channel();
    Fixture {
        #[cfg(unix)]
        hub: Terminals::with_pty_owner(env!("CARGO_BIN_EXE_lockbayd").into()),
        #[cfg(not(unix))]
        hub: Terminals::default(),
        ctx: StartContext {
            root: root.into(),
            workspace_id: "fixture".into(),
            api_port: 0,
            notify: Arc::new(move |notice| {
                let _ = sender.send(notice);
            }),
        },
        events,
    }
}

impl Fixture {
    fn board(&self) -> TaskBoard<'_> {
        TaskBoard::new(&self.ctx.root, &self.hub.snapshot())
    }

    fn add(&self, name: &str, parents: &[String]) -> Fallible<String> {
        Ok(self
            .board()
            .create(CreateTask {
                title: name.into(),
                prompt: name.into(),
                design_assets: None,
                verify_cmd: Some("git -c color.ui=false status --porcelain".into()),
                depends_on: parents.to_vec(),
            })?
            .task_id)
    }

    fn next(&self) -> Fallible<Notice> {
        Ok(self.events.recv_timeout(Duration::from_secs(45))?)
    }

    fn request(&self, task: &str) -> Fallible<Approval> {
        loop {
            match self.next()? {
                Notice::Required(req) => {
                    assert_eq!(req.agent_id, "agent-1");
                    assert_eq!(req.task_id.as_deref(), Some(task));
                    assert_eq!(self.hub.pending().len(), 1);
                    let row = self
                        .board()
                        .list()?
                        .into_iter()
                        .find(|row| row.task_id == task)
                        .ok_or("task missing")?;
                    assert_eq!(row.status, Status::WaitingApproval);
                    return Ok(req);
                }
                Notice::Task(row) if row.status == Status::Failed => {
                    return Err(
                        format!("task failed before approval: {:?}", row.summary_result).into(),
                    );
                }
                _ => (),
            }
        }
    }

    fn approve(&self, req: &Approval, similar: bool) -> TestResult {
        let resolved = self.hub.decide(
            &req.request_id.parse()?,
            Decision {
                approved: true,
                allow_task_similar: similar,
            },
        )?;
        assert_eq!(resolved.approved, Some(true));
        assert_eq!(resolved.allow_task_similar, similar);
        Ok(())
    }

    fn finish(&self, task: &str) -> Fallible<String> {
        let mut verifying = false;
        loop {
            match self.next()? {
                Notice::Required(_) => return Err("unexpected approval".into()),
                Notice::Task(row) if row.task_id == task => match row.status {
                    Status::Verifying => verifying = true,
                    Status::Completed => {
                        assert!(verifying);
                        return row.snapshot_commit.ok_or_else(|| "missing snapshot".into());
                    }
                    Status::Failed => {
                        return Err(format!("task failed: {:?}", row.summary_result).into());
                    }
                    _ => (),
                },
                _ => (),
            }
        }
    }
}

#[test]
fn approval_reuse_is_opt_in_and_ends_with_the_task() -> TestResult {
    let temp = tempfile::tempdir()?;
    init_repo(temp.path())?;
    let test = fixture(temp.path());
    let first = test.add("one", &[])?;
    let second = test.add("two", std::slice::from_ref(&first))?;
    test.hub.schedule(config(), test.ctx.clone())?;
    let initial = test.request(&first)?;
    test.approve(&initial, true)?;
    test.finish(&first)?;
    let fresh = test.request(&second)?;
    assert_ne!(initial.request_id, fresh.request_id);
    assert_eq!(initial.action_type, fresh.action_type);
    test.approve(&fresh, false)?;
    let verify = test.request(&second)?;
    assert_eq!(fresh.action_type, verify.action_type);
    assert_ne!(fresh.request_id, verify.request_id);
    assert!(fresh.command != verify.command);
    test.approve(&verify, false)?;
    test.finish(&second)?;
    assert!(test.hub.pending().is_empty());
    Ok(())
}

#[test]
fn sibling_snapshots_defer_until_head_contains_both_trees() -> TestResult {
    let temp = tempfile::tempdir()?;
    let root = temp.path();
    let base = init_repo(root)?;
    let test = fixture(root);
    test.hub.schedule(config(), test.ctx.clone())?;
    let mut parents = vec![];
    let mut tips = vec![];
    for name in ["left", "right"] {
        let task = test.add(name, &[])?;
        let req = test.request(&task)?;
        let tree = Path::new(&req.cwd);
        assert_eq!(git(tree, &["rev-parse", "HEAD"])?, base);
        fs::write(tree.join(name), name)?;
        test.approve(&req, true)?;
        let tip = test.finish(&task)?;
        assert_eq!(git(root, &["show", &format!("{tip}:{name}")])?, name);
        parents.push(task);
        tips.push(tip);
    }
    assert_eq!(git(root, &["merge-base", &tips[0], &tips[1]])?, base);
    assert!(!tips.contains(&base));
    let child = test.add("child", &parents)?;
    loop {
        match test.next()? {
            Notice::Required(_) => return Err("child started before convergence".into()),
            Notice::Task(row) if row.task_id == child => {
                assert_eq!(row.status, Status::Pending);
                assert_eq!(row.attempt_count, 0);
                assert!(row.base_commit.is_none() && row.worktree_path.is_none());
                break;
            }
            _ => (),
        }
    }
    test.hub.stop_schedule(test.ctx.notify.clone());
    git(root, &["merge", "--no-edit", "--no-ff", &tips[0], &tips[1]])?;
    let merged = git(root, &["rev-parse", "HEAD"])?;
    for tip in &tips {
        git(root, &["merge-base", "--is-ancestor", tip, &merged])?;
    }
    test.hub.schedule(config(), test.ctx.clone())?;
    let req = test.request(&child)?;
    let tree = Path::new(&req.cwd);
    assert_eq!(git(tree, &["rev-parse", "HEAD"])?, merged);
    for name in ["left", "right"] {
        assert_eq!(fs::read(tree.join(name))?, name.as_bytes());
    }
    test.approve(&req, true)?;
    assert_eq!(test.finish(&child)?, merged);
    let row = test
        .board()
        .list()?
        .into_iter()
        .find(|row| row.task_id == child)
        .ok_or("child missing")?;
    assert_eq!(row.depends_on, parents);
    assert_eq!(row.attempt_count, 1);
    assert_eq!(row.base_commit, Some(merged));
    Ok(())
}
