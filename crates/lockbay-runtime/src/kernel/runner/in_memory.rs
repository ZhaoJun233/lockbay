use super::{
    ExecIdentity, ExecStreams, ExecutionRunner, ExitFacts, OsIdentityToken, RunningExec, SpawnSpec,
    os_identity::mock::mock_identity_token,
};
use crate::artifacts::{ArtifactError as E, Result};
use std::{
    io::{Cursor, Read, Write},
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

pub(crate) use super::mock_driver::MockDriver;

#[derive(Default)]
struct RunnerStats {
    spawned: usize,
    active: usize,
    terminated: usize,
}

struct IoGate {
    open: Mutex<bool>,
    cv: Condvar,
}

impl IoGate {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            open: Mutex::new(false),
            cv: Condvar::new(),
        })
    }

    fn release(&self) {
        let mut open = self.open.lock().unwrap_or_else(|e| e.into_inner());
        *open = true;
        self.cv.notify_all();
    }

    fn wait_until_open(&self) {
        let mut open = self.open.lock().unwrap_or_else(|e| e.into_inner());
        while !*open {
            open = self.cv.wait(open).unwrap_or_else(|e| e.into_inner());
        }
    }
}

struct GateReader(Arc<IoGate>);

impl Read for GateReader {
    fn read(&mut self, _buf: &mut [u8]) -> std::io::Result<usize> {
        self.0.wait_until_open();
        Ok(0)
    }
}

/// 最小内存 Runner 替身：记录 spawn/activate/terminate 计数与回收状态。
pub(crate) struct InMemoryRunner {
    stats: Arc<Mutex<RunnerStats>>,
    next_pid: AtomicUsize,
    block_io: bool,
}

impl InMemoryRunner {
    pub(crate) fn new() -> Self {
        Self::with_io(false)
    }

    /// 阻塞 stdout/stderr 直至句柄被 `terminate_and_wait` 回收，供多线程监控测试确定性等待。
    pub(crate) fn blocking() -> Self {
        Self::with_io(true)
    }

    fn with_io(block_io: bool) -> Self {
        Self {
            stats: Arc::new(Mutex::new(RunnerStats::default())),
            next_pid: AtomicUsize::new(1000),
            block_io,
        }
    }

    pub(crate) fn spawned_count(&self) -> usize {
        self.stats.lock().unwrap_or_else(|e| e.into_inner()).spawned
    }

    pub(crate) fn active_count(&self) -> usize {
        self.stats.lock().unwrap_or_else(|e| e.into_inner()).active
    }

    pub(crate) fn terminated_count(&self) -> usize {
        self.stats
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .terminated
    }
}

impl ExecutionRunner for InMemoryRunner {
    fn spawn(&self, spec: SpawnSpec) -> Result<Box<dyn RunningExec>> {
        if spec.program.as_os_str().is_empty() {
            return Err(E::Invalid("empty program".into()));
        }
        let pid = u32::try_from(self.next_pid.fetch_add(1, Ordering::SeqCst)).unwrap_or(u32::MAX);
        {
            let mut stats = self.stats.lock().unwrap_or_else(|e| e.into_inner());
            stats.spawned += 1;
            stats.active += 1;
        }
        Ok(Box::new(InMemoryExec {
            identity: ExecIdentity { pid },
            stats: Arc::clone(&self.stats),
            activated: false,
            terminated: false,
            exit: ExitFacts {
                exit_code: None,
                success: false,
            },
            gate: self.block_io.then(IoGate::new),
        }))
    }
}

struct InMemoryExec {
    identity: ExecIdentity,
    stats: Arc<Mutex<RunnerStats>>,
    activated: bool,
    terminated: bool,
    exit: ExitFacts,
    gate: Option<Arc<IoGate>>,
}

impl RunningExec for InMemoryExec {
    fn identity_token(&self) -> Result<Option<OsIdentityToken>> {
        Ok(mock_identity_token(self.identity.pid))
    }

    fn identity(&self) -> Result<ExecIdentity> {
        Ok(self.identity.clone())
    }

    fn activate(&mut self) -> Result<ExecStreams> {
        if self.terminated {
            return Err(E::Conflict("process already terminated".into()));
        }
        if self.activated {
            return Err(E::Conflict("process streams already activated".into()));
        }
        self.activated = true;
        let (stdout, stderr): (Box<dyn Read + Send>, Box<dyn Read + Send>) = match &self.gate {
            Some(gate) => (
                Box::new(GateReader(Arc::clone(gate))),
                Box::new(GateReader(Arc::clone(gate))),
            ),
            None => (
                Box::new(Cursor::new(Vec::new())),
                Box::new(Cursor::new(Vec::new())),
            ),
        };
        Ok(ExecStreams {
            stdin: Some(Box::new(MemoryWriter) as Box<dyn Write + Send>),
            stdout,
            stderr,
        })
    }

    fn try_wait(&mut self) -> Result<Option<ExitFacts>> {
        if self.terminated {
            return Ok(Some(self.exit.clone()));
        }
        Ok(None)
    }

    fn terminate_and_wait(&mut self) -> Result<ExitFacts> {
        if self.terminated {
            return Ok(self.exit.clone());
        }
        self.terminated = true;
        if let Some(gate) = &self.gate {
            gate.release();
        }
        let mut stats = self.stats.lock().unwrap_or_else(|e| e.into_inner());
        stats.active = stats.active.saturating_sub(1);
        stats.terminated += 1;
        Ok(self.exit.clone())
    }
}

impl Drop for InMemoryExec {
    fn drop(&mut self) {
        if let Some(gate) = &self.gate {
            gate.release();
        }
    }
}

struct MemoryWriter;

impl Write for MemoryWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
