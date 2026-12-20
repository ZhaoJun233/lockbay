use super::{Size, Terminals};
use crate::pty::{Launch, Process, Spawned};
use std::{
    io::{self, Read, Write},
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};
use uuid::Uuid;

fn read(mut file: impl Read, mut output: impl FnMut(String)) {
    let mut buf = [0u8; 8192];
    let mut pending = Vec::new();
    loop {
        let n = match file.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => break,
        };
        pending.extend_from_slice(&buf[..n]);
        let mut used = 0;
        let mut text = String::new();
        loop {
            match std::str::from_utf8(&pending[used..]) {
                Ok(s) => {
                    text.push_str(s);
                    used = pending.len();
                    break;
                }
                Err(e) => {
                    let valid = e.valid_up_to();
                    text.push_str(std::str::from_utf8(&pending[used..used + valid]).unwrap_or(""));
                    used += valid;
                    if let Some(len) = e.error_len() {
                        text.push('\u{fffd}');
                        used += len;
                    } else {
                        break;
                    }
                }
            }
        }
        pending.drain(..used);
        if !text.is_empty() {
            output(text);
        }
    }
    if !pending.is_empty() {
        output(String::from_utf8_lossy(&pending).into_owned());
    }
}

pub struct PtyTimeout {
    limit: Duration,
    fired: bool,
}
impl PtyTimeout {
    pub fn new(limit: Duration) -> Self {
        Self {
            limit,
            fired: false,
        }
    }
    pub fn poll(&mut self, elapsed: impl FnOnce() -> Duration, mut stop: impl FnMut()) -> bool {
        if !self.fired && elapsed() >= self.limit {
            self.fired = true;
            stop();
        }
        self.fired
    }
}

pub(super) struct Pump<'a> {
    pub hub: &'a Terminals,
    pub id: &'a str,
    pub token: Uuid,
    pub timeout: Duration,
    pub verify: bool,
    pub timed_out: bool,
}
impl Pump<'_> {
    pub(super) fn run(&mut self, launch: &Launch, spawned: &mut bool) -> io::Result<i32> {
        self.timed_out = false;
        let Some(size) = self.begin_metered() else {
            return Ok(1);
        };
        let Spawned {
            process,
            input,
            output,
        } = self.hub.spawn_pty(launch, size)?;
        *spawned = true;
        let h = self.hub.clone();
        let id = self.id.to_owned();
        let token = self.token;
        let reader = thread::Builder::new()
            .name("pty-output".into())
            .spawn(move || {
                read(output, |text| {
                    let mut s = h.state();
                    if s.runs.get(&id).is_some_and(|r| r.token == token) {
                        s.output(&id, text)
                    }
                })
            })?;
        let (tx, rx) = mpsc::sync_channel::<String>(16);
        let writer = thread::Builder::new()
            .name("pty-input".into())
            .spawn(move || {
                let mut f = input;
                for data in rx {
                    if f.write_all(data.as_bytes()).is_err() {
                        break;
                    }
                }
            })?;
        {
            let mut s = self.hub.state();
            if s.live(self.id, token) {
                let notice = s.runs.get(self.id).map(|r| r.notify.clone());
                let waiting = s.pending.iter().any(|p| p.request.agent_id == self.id);
                if !self.verify
                    && let Some(r) = s.runs.get_mut(self.id)
                {
                    r.writer = Some(tx.clone());
                }
                if let Some(v) = s.slots.agents.iter_mut().find(|v| v.agent_id == self.id) {
                    v.status = if self.verify {
                        "VERIFYING"
                    } else if waiting {
                        "WAITING_APPROVAL"
                    } else {
                        "RUNNING"
                    };
                    v.pid = Some(process.pid);
                    if let Some(n) = notice {
                        n(super::Notice::Slot(v.clone()))
                    }
                }
            }
        }
        let pid = process.pid;
        let mut process = Some(process);
        let result = self.monitor(&mut process, size);
        if result.is_ok() {
            self.hub.state().retired_pid(self.id, token, pid);
        }
        if let Some(r) = self.hub.state().runs.get_mut(self.id)
            && r.token == token
        {
            r.writer = None;
            r.hook_open = false;
            if let Some(clock) = &mut r.budget {
                clock.tick(Instant::now(), false);
            }
        }
        drop(tx);
        let ended = process.map(Process::finish).transpose();
        if result.is_err() {
            self.hub.state().retired_pid(self.id, token, pid);
        }
        let _ = writer.join();
        let _ = reader.join();
        ended?;
        result
    }
    fn monitor(&mut self, process: &mut Option<Process>, mut current: Size) -> io::Result<i32> {
        let start = Instant::now();
        let mut deadline = PtyTimeout::new(self.timeout);
        let stopped_error = || io::Error::other("Process stopped");
        loop {
            let code = process.as_mut().ok_or_else(stopped_error)?.exited()?;
            let mut s = self.hub.state();
            let observed = Instant::now();
            let stopped = !s.live(self.id, self.token);
            if stopped || s.poll_budget(self.id, observed) {
                drop(s);
                process.take().ok_or_else(stopped_error)?.finish()?;
                return Ok(if stopped { 1 } else { 124 });
            }
            if let Some(code) = code {
                s.end_process(self.id, observed);
                return Ok(code);
            }
            if let Some(e) = s
                .runs
                .get_mut(self.id)
                .and_then(|r| r.stream.as_mut())
                .and_then(|s| s.error.take())
            {
                return Err(e);
            }
            let mut expired = None;
            if s.budget_clock(self.id).is_none()
                && deadline.poll(|| start.elapsed(), || expired = process.take())
            {
                self.timed_out = true;
                s.output(
                    self.id,
                    "\r\n[Lockbay] Process timeout, terminating.\r\n".into(),
                );
                drop(s);
                expired.ok_or_else(stopped_error)?.finish()?;
                return Ok(124);
            }
            if s.pending.iter().any(|p| {
                p.request.agent_id == self.id && p.when.elapsed() >= Duration::from_secs(3600)
            }) {
                s.cancel(self.id);
            }
            let next = s.channels.get(self.id).map(|ch| ch.size);
            let snapshot = s.budget_snapshot(self.id);
            drop(s);
            if let Some((owner, used)) = snapshot {
                owner
                    .queue
                    .save_execution_time(&owner.attempt, used)
                    .map_err(io::Error::other)?;
            }
            if let Some(next) = next
                && (next.cols, next.rows) != (current.cols, current.rows)
            {
                // ConPTY can wait for its output reader while applying the new size.
                current = next;
                process
                    .as_mut()
                    .ok_or_else(stopped_error)?
                    .resize(current)?;
            }
            thread::sleep(Duration::from_millis(15));
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn split_utf8_keeps_whole_scalars_and_replaces_only_invalid_bytes() {
        use std::io::Read;
        let input = b"tty:\xe6\xb3"
            .as_slice()
            .chain(b"\xa2\xff!\xf0\x9f".as_slice());
        let mut text = String::new();
        super::read(input, |chunk| text.push_str(&chunk));
        assert_eq!(text, "tty:\u{6ce2}\u{fffd}!\u{fffd}");
    }
}
