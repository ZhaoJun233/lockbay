use crate::artifacts::Result;
use nix::{sys::signal::*, unistd::*};
use std::{
    io,
    os::unix::process::CommandExt,
    process::{Child, Command},
};

/// Unix 进程组守卫：`prepare` 在子进程 `pre_exec` 中自建进程组，杀负 pgid 覆盖后代。
pub(crate) struct Guard(Option<u32>);

pub(crate) fn prepare(cmd: &mut Command) {
    // SAFETY: 仅调用 async-signal-safe 的 `setpgid`，失败映射为 IO 错误阻止 exec。
    unsafe {
        cmd.pre_exec(|| setpgid(Pid::from_raw(0), Pid::from_raw(0)).map_err(io::Error::from));
    }
}

/// Unix 无挂起创建语义，与兼容路径等同。
pub(crate) fn prepare_suspended(cmd: &mut Command) {
    prepare(cmd);
}

/// Unix 无 Job 句柄，进程组由 `pre_exec` 建立。
pub(crate) fn attach(child: &Child) -> Guard {
    Guard(Some(child.id()))
}

pub(crate) fn attach_suspended(child: &Child) -> Result<Guard> {
    Ok(attach(child))
}

pub(crate) fn resume(_child: &Child) -> Result<()> {
    Ok(())
}

/// 组长自然退出后仍可能有后代持有输出管道。
pub(crate) fn finish_group(guard: &mut Guard) -> std::result::Result<(), String> {
    let Some(id) = guard.0 else { return Ok(()) };
    let pid = i32::try_from(id).map_err(|err| err.to_string())?;
    match nix::sys::signal::kill(Pid::from_raw(-pid), Signal::SIGKILL) {
        Ok(()) | Err(nix::errno::Errno::ESRCH) => {
            guard.0 = None;
            Ok(())
        }
        Err(err) => Err(format!("Failed to terminate process group {pid}: {err}")),
    }
}

/// 杀掉整个进程组并回收子进程。
pub(crate) fn kill(child: &mut Child, guard: &mut Guard) {
    let _ = finish_group(guard);
    let _ = child.kill();
    let _ = child.wait();
}

pub(crate) fn kill_unattached(child: &mut Child) {
    let _ = child.kill();
    let _ = child.wait();
}
