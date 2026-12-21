use super::super::child_monitor::ChildMeta;
use std::{
    sync::atomic::Ordering,
    thread,
    time::{Duration, Instant},
};

const MAX_ASK_DEFER: Duration = Duration::from_secs(600);

fn has_open_ask_pending(meta: &ChildMeta) -> Result<bool, lockbay_store::BoardError> {
    let board = lockbay_store::Blackboard::read_snapshot(&meta.db_path)?;
    Ok(board
        .list_asks(&meta.goal_id, true)?
        .iter()
        .any(|ask| ask.from_process_id == meta.proc_id))
}
fn allow_reap(pending: bool, cancelled: bool, timed_out: bool) -> bool {
    !cancelled && (!pending || timed_out)
}

/// 短命子进程仍有未答 ask 时暂缓回收，直到 ask 解决或取消/超时兜底。
pub(crate) fn defer_for_open_ask(meta: &ChildMeta) -> bool {
    let deadline = Instant::now() + MAX_ASK_DEFER;
    loop {
        let cancelled = meta.cancel.load(Ordering::Acquire);
        let pending = match has_open_ask_pending(meta) {
            Ok(pending) => pending,
            Err(error) => {
                tracing::error!(%error,"ask read failed");
                return false;
            }
        };
        let timed_out = Instant::now() >= deadline;
        if !(pending && !cancelled) || timed_out {
            return allow_reap(pending, cancelled, timed_out);
        }
        thread::sleep(Duration::from_millis(20));
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn ask_deferral_is_fail_closed() {
        assert!(!super::allow_reap(true, false, false));
        assert!(super::allow_reap(true, false, true));
        assert!(!super::allow_reap(true, true, true));
        assert!(super::allow_reap(false, false, false));
    }
}
