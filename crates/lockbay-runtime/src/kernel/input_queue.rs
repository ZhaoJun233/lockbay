use crate::artifacts::{ArtifactError as E, Result};
use std::{
    collections::VecDeque,
    io::Write,
    sync::{Arc, Condvar, Mutex},
    thread,
    time::{Duration, Instant},
};

#[path = "input_queue_gate.rs"]
mod gate;
pub(super) use gate::{StartupGate, validate_input};

pub(super) const DEFAULT_WRITE_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_PENDING_LINES: usize = 64;

struct QueueState {
    pending: VecDeque<(u64, Vec<u8>)>,
    next_seq: u64,
    written_seq: u64,
    closed: bool,
    failed: Option<String>,
}

impl QueueState {
    fn fail(&mut self, message: String) {
        if self.failed.is_none() {
            self.failed = Some(message);
        }
        self.closed = true;
        self.pending.clear();
    }
}

struct QueueInner {
    state: Mutex<QueueState>,
    cv: Condvar,
}

/// 有界异步 stdin 投递队列：独立写线程消费，调用方等待写入确认且受超时约束，绝不持有全局锁阻塞。
pub(super) struct InputQueue {
    inner: Arc<QueueInner>,
}

impl InputQueue {
    pub(super) fn start<W: Write + Send + 'static>(stdin: W) -> Self {
        Self::with_writer(stdin)
    }

    fn with_writer<W: Write + Send + 'static>(writer: W) -> Self {
        let inner = Arc::new(QueueInner {
            state: Mutex::new(QueueState {
                pending: VecDeque::new(),
                next_seq: 0,
                written_seq: 0,
                closed: false,
                failed: None,
            }),
            cv: Condvar::new(),
        });
        let worker = Arc::clone(&inner);
        let _ = thread::Builder::new()
            .name("lockbay-input-writer".into())
            .spawn(move || writer_loop(worker, writer));
        Self { inner }
    }

    pub(super) fn check_open(&self, text: &str) -> Result<()> {
        validate_input(text)?;
        let state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(err) = &state.failed {
            return Err(E::Io(std::io::Error::other(err.clone())));
        }
        if state.closed {
            return Err(E::Conflict("Root process stdin closed".into()));
        }
        if state.pending.len() >= MAX_PENDING_LINES {
            return Err(E::Conflict("Root input queue is full".into()));
        }
        Ok(())
    }

    pub(super) fn send_line(&self, text: &str) -> Result<()> {
        self.check_open(text)?;
        self.send_line_timeout(text, DEFAULT_WRITE_TIMEOUT)
    }

    pub(super) fn send_line_timeout(&self, text: &str, timeout: Duration) -> Result<()> {
        validate_input(text)?;
        let mut bytes = Vec::with_capacity(text.len() + 1);
        bytes.extend_from_slice(text.as_bytes());
        bytes.push(b'\n');
        let deadline = Instant::now() + timeout;
        let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        while state.pending.len() >= MAX_PENDING_LINES && !state.closed && state.failed.is_none() {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(E::Conflict("Root input queue is full".into()));
            }
            let (guard, _) = self
                .inner
                .cv
                .wait_timeout(state, remaining)
                .unwrap_or_else(|e| e.into_inner());
            state = guard;
        }
        if let Some(err) = &state.failed {
            return Err(E::Io(std::io::Error::other(err.clone())));
        }
        if state.closed {
            return Err(E::Conflict("Root process stdin closed".into()));
        }
        let seq = state.next_seq;
        state.next_seq = state.next_seq.wrapping_add(1);
        state.pending.push_back((seq, bytes));
        self.inner.cv.notify_all();
        loop {
            if state.written_seq > seq {
                return Ok(());
            }
            if let Some(err) = &state.failed {
                return Err(E::Io(std::io::Error::other(err.clone())));
            }
            if state.closed {
                return Err(E::Conflict("Root process stdin closed".into()));
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                state.pending.retain(|(s, _)| *s != seq);
                state.fail("stdin write timed out".into());
                self.inner.cv.notify_all();
                return Err(E::Io(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "stdin write timed out",
                )));
            }
            let (guard, _) = self
                .inner
                .cv
                .wait_timeout(state, remaining)
                .unwrap_or_else(|e| e.into_inner());
            state = guard;
        }
    }

    pub(super) fn close(&self) {
        let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        state.closed = true;
        state.pending.clear();
        self.inner.cv.notify_all();
    }
}

impl Drop for InputQueue {
    fn drop(&mut self) {
        self.close();
    }
}

fn writer_loop<W: Write>(inner: Arc<QueueInner>, mut writer: W) {
    loop {
        let item = {
            let mut state = inner.state.lock().unwrap_or_else(|e| e.into_inner());
            loop {
                if let Some(item) = state.pending.pop_front() {
                    break Some(item);
                }
                if state.closed {
                    break None;
                }
                state = inner.cv.wait(state).unwrap_or_else(|e| e.into_inner());
            }
        };
        let Some((seq, bytes)) = item else {
            return;
        };
        let result = writer.write_all(&bytes).and_then(|_| writer.flush());
        let mut state = inner.state.lock().unwrap_or_else(|e| e.into_inner());
        match result {
            Ok(()) => {
                state.written_seq = state.written_seq.max(seq.saturating_add(1));
                inner.cv.notify_all();
            }
            Err(err) => {
                state.fail(err.to_string());
                inner.cv.notify_all();
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::gate::MAX_LINE_BYTES;
    use super::*;
    use std::io;

    #[derive(Clone, Default)]
    struct Capture(Arc<Mutex<Vec<u8>>>);

    impl Write for Capture {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    struct Broken;
    impl Write for Broken {
        fn write(&mut self, _buf: &[u8]) -> io::Result<usize> {
            Err(io::Error::new(io::ErrorKind::BrokenPipe, "broken pipe"))
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    struct Blocking {
        release: Arc<(Mutex<bool>, Condvar)>,
    }

    impl Write for Blocking {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            let (lock, cv) = &*self.release;
            let mut open = lock.lock().unwrap_or_else(|e| e.into_inner());
            while !*open {
                open = cv.wait(open).unwrap_or_else(|e| e.into_inner());
            }
            Ok(buf.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    fn wait_for(pred: impl Fn() -> bool) {
        for _ in 0..100 {
            if pred() {
                return;
            }
            thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn delivers_lines_in_order_with_newline() {
        let capture = Capture::default();
        let queue = InputQueue::with_writer(capture.clone());
        assert!(queue.send_line("first").is_ok());
        assert!(queue.send_line("second").is_ok());
        queue.close();
        wait_for(|| {
            let bytes = capture.0.lock().unwrap_or_else(|e| e.into_inner());
            bytes.as_slice() == b"first\nsecond\n"
        });
        let bytes = capture.0.lock().unwrap_or_else(|e| e.into_inner());
        assert_eq!(bytes.as_slice(), b"first\nsecond\n");
    }

    #[test]
    fn rejects_nul_and_oversized_input_without_writing() {
        let capture = Capture::default();
        let queue = InputQueue::with_writer(capture.clone());
        assert!(matches!(queue.send_line("a\0b"), Err(E::Invalid(_))));
        let huge = "x".repeat(MAX_LINE_BYTES + 1);
        assert!(matches!(queue.send_line(&huge), Err(E::Invalid(_))));
        assert!(queue.check_open("ok").is_ok());
        assert!(
            capture
                .0
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .is_empty()
        );
    }

    #[test]
    fn broken_pipe_fails_pending_and_future_writes() {
        let queue = InputQueue::with_writer(Broken);
        assert!(matches!(queue.send_line("one"), Err(E::Io(_))));
        assert!(queue.check_open("two").is_err());
        assert!(queue.send_line("two").is_err());
    }

    #[test]
    fn blocked_writer_times_out_and_fails_closed() {
        let release = Arc::new((Mutex::new(false), Condvar::new()));
        let queue = InputQueue::with_writer(Blocking {
            release: Arc::clone(&release),
        });
        let result = queue.send_line_timeout("slow", Duration::from_millis(60));
        assert!(matches!(result, Err(E::Io(_))));
        assert!(queue.check_open("after").is_err());
        let (lock, cv) = &*release;
        *lock.lock().unwrap_or_else(|e| e.into_inner()) = true;
        cv.notify_all();
    }

    #[test]
    fn startup_gate_waits_for_commit_or_abort() {
        let gate = StartupGate::new();
        let waiter = gate.clone();
        let handle = thread::spawn(move || waiter.wait());
        thread::sleep(Duration::from_millis(10));
        gate.commit();
        assert!(handle.join().unwrap_or(false));
        assert!(gate.wait());

        let aborted = StartupGate::new();
        aborted.abort();
        assert!(!aborted.wait());
        aborted.commit();
        assert!(!aborted.wait());
    }
}
