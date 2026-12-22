use super::transcript::read_bounded_line;
use std::{
    io::{BufReader, Read},
    sync::mpsc::{Receiver, RecvTimeoutError, sync_channel},
    thread::{self, JoinHandle},
    time::Duration,
};

enum RawChunk {
    Out(String),
    Err(String),
    OutEof,
}

/// 监控线程的统一唤醒事件：stdout 行、stderr 块、单次 EOF 或超时批次。
pub(super) enum PumpItem {
    Stdout(String),
    Stderr(String),
    Eof,
    Timeout,
}

/// 并发排水 stdout/stderr 的泵：stdout EOF 发送唯一 Eof 屏障，stderr 以块形式并入同一通道。
pub(super) struct StdioPump {
    rx: Receiver<RawChunk>,
    stdout: Option<JoinHandle<()>>,
}

impl StdioPump {
    pub(super) fn start(stdout: Box<dyn Read + Send>, stderr: Box<dyn Read + Send>) -> Self {
        let (tx, rx) = sync_channel::<RawChunk>(64);
        let out_tx = tx.clone();
        let stdout_thread = thread::spawn(move || {
            let mut reader = BufReader::new(stdout);
            let mut line = String::new();
            loop {
                match read_bounded_line(&mut reader, &mut line) {
                    Ok(0) => break,
                    Ok(_) => {
                        if out_tx
                            .send(RawChunk::Out(std::mem::take(&mut line)))
                            .is_err()
                        {
                            return;
                        }
                    }
                    Err(err) => {
                        tracing::debug!(%err, "stdout reader ended");
                        break;
                    }
                }
            }
            let _ = out_tx.send(RawChunk::OutEof);
        });
        thread::spawn(move || {
            let mut reader = stderr;
            let mut buf = [0u8; 4096];
            loop {
                match reader.read(&mut buf) {
                    Ok(0) => break,
                    Ok(n) => {
                        let text = String::from_utf8_lossy(&buf[..n]).into_owned();
                        if tx.send(RawChunk::Err(text)).is_err() {
                            return;
                        }
                    }
                    Err(err) => {
                        tracing::debug!(%err, "stderr reader ended");
                        break;
                    }
                }
            }
        });
        Self {
            rx,
            stdout: Some(stdout_thread),
        }
    }

    pub(super) fn next(&self, timeout: Duration) -> PumpItem {
        match self.rx.recv_timeout(timeout) {
            Ok(RawChunk::Out(line)) => PumpItem::Stdout(line),
            Ok(RawChunk::Err(chunk)) => PumpItem::Stderr(chunk),
            Ok(RawChunk::OutEof) => PumpItem::Eof,
            Err(RecvTimeoutError::Timeout) => PumpItem::Timeout,
            Err(RecvTimeoutError::Disconnected) => PumpItem::Eof,
        }
    }

    pub(super) fn finish(mut self) {
        if let Some(handle) = self.stdout.take()
            && handle.join().is_err()
        {
            tracing::error!("stdout reader thread panicked");
        }
    }
}
