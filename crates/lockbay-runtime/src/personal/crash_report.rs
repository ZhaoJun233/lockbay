use super::permissions::{ensure_private_dir, is_reparse_point, protect, reject_unsafe};
use chrono::{SecondsFormat, Utc};
use std::{
    backtrace::Backtrace,
    cell::Cell,
    fs::{File, OpenOptions},
    io::{self, Write},
    panic::PanicHookInfo,
    path::Path,
    sync::Mutex,
};

const MAX_LOG_FIELD_BYTES: usize = 512;
const MAX_MESSAGE_BYTES: usize = 1024;
const MAX_BACKTRACE_BYTES: usize = 32 * 1024;

thread_local! {
    static IN_HOOK: Cell<bool> = const { Cell::new(false) };
    static CAUGHT_DEPTH: Cell<usize> = const { Cell::new(0) };
}

struct HookGuard;
impl Drop for HookGuard {
    fn drop(&mut self) {
        IN_HOOK.with(|flag| flag.set(false));
    }
}

struct DepthGuard;
impl Drop for DepthGuard {
    fn drop(&mut self) {
        CAUGHT_DEPTH.with(|depth| depth.set(depth.get().saturating_sub(1)));
    }
}

/// 清洗外部文本字段中的控制字符与换行符，防止日志注入，并按 UTF-8 边界截断至 512 字节。
pub fn sanitize_log_field(raw: &str) -> String {
    sanitize_text(raw, MAX_LOG_FIELD_BYTES)
}

fn sanitize_text(raw: &str, max_bytes: usize) -> String {
    let mut out = String::with_capacity(raw.len().min(max_bytes));
    for ch in raw.chars() {
        let mapped =
            if ch.is_control() || matches!(ch, '\r' | '\n' | '\t' | '\u{2028}' | '\u{2029}') {
                ' '
            } else {
                ch
            };
        if out.len() + mapped.len_utf8() > max_bytes {
            break;
        }
        out.push(mapped);
    }
    out
}

fn truncate_utf8(raw: &str, max_bytes: usize) -> &str {
    if raw.len() <= max_bytes {
        return raw;
    }
    let mut end = max_bytes;
    while end > 0 && !raw.is_char_boundary(end) {
        end -= 1;
    }
    &raw[..end]
}

fn open_private_crash_log(logs_dir: &Path) -> io::Result<File> {
    ensure_private_dir(logs_dir)?;
    let path = logs_dir.join("crash.log");
    let existing = reject_unsafe(&path, false)?;
    #[cfg(unix)]
    let file = {
        use std::os::unix::fs::OpenOptionsExt;
        if existing.is_none() {
            let _ = OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .custom_flags(libc::O_NOFOLLOW)
                .open(&path)?;
        }
        protect(&path, false)?;
        OpenOptions::new()
            .append(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&path)?
    };
    #[cfg(windows)]
    let file = {
        if existing.is_none() {
            let _ = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&path)?;
        }
        protect(&path, false)?;
        if reject_unsafe(&path, false)?.is_none() {
            return Err(io::Error::new(io::ErrorKind::NotFound, "crash log missing"));
        }
        OpenOptions::new().append(true).open(&path)?
    };
    let meta = file.metadata()?;
    if !meta.is_file() || is_reparse_point(&meta) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "unsafe crash log handle",
        ));
    }
    Ok(file)
}

fn panic_payload(info: &PanicHookInfo<'_>) -> String {
    let raw = if let Some(s) = info.payload().downcast_ref::<&str>() {
        *s
    } else if let Some(s) = info.payload().downcast_ref::<String>() {
        s.as_str()
    } else {
        "non-string panic payload"
    };
    sanitize_text(raw, MAX_MESSAGE_BYTES)
}

fn format_report(component: &str, info: &PanicHookInfo<'_>) -> String {
    let ts = Utc::now().to_rfc3339_opts(SecondsFormat::Secs, true);
    let thread = sanitize_log_field(std::thread::current().name().unwrap_or("unnamed"));
    let loc = info.location().map_or_else(
        || "unknown".to_owned(),
        |l| {
            format!(
                "{}:{}:{}",
                sanitize_log_field(l.file()),
                l.line(),
                l.column()
            )
        },
    );
    let msg = panic_payload(info);
    let raw_bt = Backtrace::force_capture().to_string();
    let bt = truncate_utf8(&raw_bt, MAX_BACKTRACE_BYTES);
    format!(
        "=== crash report ===\ntimestamp: {ts}\ncomponent: {component}\nthread: {thread}\nlocation: {loc}\nmessage: {msg}\nbacktrace:\n{bt}\n"
    )
}

fn handle_panic(handle: Option<&Mutex<File>>, info: &PanicHookInfo<'_>, stderr: &mut dyn Write) {
    if IN_HOOK.with(|flag| flag.replace(true)) {
        return;
    }
    let _guard = HookGuard;
    let report = format_report("lockbayd", info);
    let written = handle
        .and_then(|mutex| mutex.try_lock().ok())
        .is_some_and(|mut file| {
            file.write_all(report.as_bytes())
                .and_then(|_| file.flush())
                .is_ok()
        });
    let caught = CAUGHT_DEPTH.with(|depth| depth.get() > 0);
    if !caught {
        let _ = writeln!(
            stderr,
            "lockbayd: fatal internal error (report_written={written})"
        );
    }
}

/// 在 `catch_unwind` 边界内屏蔽崩溃钩子的 stderr 输出，仅静默写入私密崩溃日志。
pub fn with_caught_unwind<F, R>(f: F) -> std::thread::Result<R>
where
    F: FnOnce() -> R + std::panic::UnwindSafe,
{
    CAUGHT_DEPTH.with(|depth| depth.set(depth.get().saturating_add(1)));
    let _guard = DepthGuard;
    std::panic::catch_unwind(f)
}

/// 启动期预打开私密 `crash.log` 并安装守护进程 panic 钩子；目录不可写时优雅降级。
pub fn install_daemon_panic_hook(logs_dir: &Path) {
    let handle = open_private_crash_log(logs_dir).ok().map(Mutex::new);
    std::panic::set_hook(Box::new(move |info| {
        handle_panic(handle.as_ref(), info, &mut io::stderr().lock());
    }));
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, sync::Arc};

    #[test]
    fn sanitize_log_field_strips_controls_and_truncates_utf8() {
        let raw = "hello\r\nfake=1\t\x1b[31m\u{2028}end";
        let cleaned = sanitize_log_field(raw);
        assert!(!cleaned.contains('\n') && !cleaned.contains('\r') && !cleaned.contains('\t'));
        assert!(!cleaned.contains('\u{2028}'));

        let long = "中".repeat(300);
        let truncated = sanitize_log_field(&long);
        assert!(truncated.len() <= MAX_LOG_FIELD_BYTES);
        assert!(truncated.is_char_boundary(truncated.len()));
    }

    #[test]
    fn open_private_crash_log_rejects_symlink_or_directory() -> io::Result<()> {
        let root =
            std::env::temp_dir().join(format!("lockbay-crashlog-test-{}", uuid::Uuid::new_v4()));
        let logs = root.join("logs");
        fs::create_dir_all(&logs)?;

        // Directory at crash.log must fail
        let crash_as_dir = logs.join("crash.log");
        fs::create_dir(&crash_as_dir)?;
        assert!(open_private_crash_log(&logs).is_err());
        fs::remove_dir(&crash_as_dir)?;

        // Valid creation succeeds
        let file = open_private_crash_log(&logs)?;
        drop(file);
        assert!(logs.join("crash.log").is_file());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(logs.join("crash.log"))?.permissions().mode() & 0o777,
                0o600
            );
        }

        let _ = fs::remove_dir_all(&root);
        Ok(())
    }

    #[test]
    fn caught_unwind_writes_report_without_stderr_and_uncaught_writes_redacted_summary()
    -> io::Result<()> {
        let _panic_test_guard = crate::PANIC_TEST_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let root = std::env::temp_dir().join(format!("lockbay-hook-test-{}", uuid::Uuid::new_v4()));
        let logs = root.join("logs");
        let file = Arc::new(Mutex::new(open_private_crash_log(&logs)?));
        let stderr_buf = Arc::new(Mutex::new(Vec::<u8>::new()));

        type PanicHook = Box<dyn Fn(&PanicHookInfo<'_>) + Sync + Send + 'static>;
        struct RestoreHook(Option<PanicHook>);
        impl Drop for RestoreHook {
            fn drop(&mut self) {
                if let Some(prev) = self.0.take()
                    && !std::thread::panicking()
                {
                    std::panic::set_hook(prev);
                }
            }
        }
        let _restore = RestoreHook(Some(std::panic::take_hook()));
        let f_clone = Arc::clone(&file);
        let s_clone = Arc::clone(&stderr_buf);
        std::panic::set_hook(Box::new(move |info| {
            if let Ok(mut buf) = s_clone.lock() {
                handle_panic(Some(&f_clone), info, &mut *buf);
            }
        }));

        // 1. Inside with_caught_unwind: stderr must stay completely empty, crash.log written.
        let caught = with_caught_unwind(std::panic::AssertUnwindSafe(|| {
            panic!("secret-token-should-not-hit-stderr");
        }));
        assert!(caught.is_err());
        let after_caught =
            String::from_utf8_lossy(&stderr_buf.lock().unwrap_or_else(|e| e.into_inner()))
                .into_owned();
        assert!(
            after_caught.is_empty(),
            "expected empty stderr, got: {after_caught}"
        );

        // 2. Uncaught panic (CAUGHT_DEPTH == 0): stderr receives only fixed redacted summary.
        let uncaught = std::panic::catch_unwind(|| {
            panic!("Bearer super-secret-value-12345");
        });
        assert!(uncaught.is_err());
        let after_uncaught =
            String::from_utf8_lossy(&stderr_buf.lock().unwrap_or_else(|e| e.into_inner()))
                .into_owned();
        assert_eq!(
            after_uncaught.trim(),
            "lockbayd: fatal internal error (report_written=true)"
        );
        assert!(!after_uncaught.contains("super-secret-value-12345"));

        // 3. Busy mutex skips writing without deadlock and reports report_written=false.
        if let Ok(mut buf) = stderr_buf.lock() {
            buf.clear();
        }
        let _held = file.lock();
        let busy = std::panic::catch_unwind(|| {
            panic!("busy lock test");
        });
        assert!(busy.is_err());
        drop(_held);
        let after_busy =
            String::from_utf8_lossy(&stderr_buf.lock().unwrap_or_else(|e| e.into_inner()))
                .into_owned();
        assert_eq!(
            after_busy.trim(),
            "lockbayd: fatal internal error (report_written=false)"
        );

        drop(_restore);
        let log_content = fs::read_to_string(logs.join("crash.log"))?;
        assert!(log_content.contains("=== crash report ==="));
        assert!(log_content.contains("component: lockbayd"));
        let _ = fs::remove_dir_all(&root);
        Ok(())
    }
}
