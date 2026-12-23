use crate::artifacts::{ArtifactError as E, Result};
use std::{
    io,
    mem::{size_of, size_of_val},
    os::windows::{
        io::{AsRawHandle, FromRawHandle, OwnedHandle},
        process::CommandExt,
    },
    process::{Child, Command},
    ptr::null,
};
use windows_sys::Win32::{
    Foundation::INVALID_HANDLE_VALUE,
    System::{
        Diagnostics::ToolHelp::{
            CreateToolhelp32Snapshot, TH32CS_SNAPTHREAD, THREADENTRY32, Thread32First, Thread32Next,
        },
        JobObjects::{
            AssignProcessToJobObject, CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
            JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JobObjectExtendedLimitInformation,
            SetInformationJobObject, TerminateJobObject,
        },
        Threading::{
            CREATE_NO_WINDOW, CREATE_SUSPENDED, OpenThread, ResumeThread, THREAD_SUSPEND_RESUME,
        },
    },
};

/// 子进程创建期 Job 守卫：关闭句柄即按 `KILL_ON_JOB_CLOSE` 回收整棵进程树。
pub(super) struct TreeGuard {
    job: Option<OwnedHandle>,
}

pub(super) fn prepare_command(cmd: &mut Command) {
    cmd.creation_flags(CREATE_NO_WINDOW | CREATE_SUSPENDED);
}

/// 挂起创建后、放行首条指令前把子进程绑定到 Job；失败时由调用方立即终止子进程。
pub(super) fn attach_suspended(child: &Child) -> Result<TreeGuard> {
    let raw = unsafe { CreateJobObjectW(null(), null()) };
    if raw.is_null() {
        return Err(E::Io(io::Error::last_os_error()));
    }
    let job = unsafe { OwnedHandle::from_raw_handle(raw) };
    let mut limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
    limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
    let set_ok = unsafe {
        SetInformationJobObject(
            job.as_raw_handle(),
            JobObjectExtendedLimitInformation,
            (&raw const limits).cast(),
            size_of_val(&limits) as u32,
        )
    };
    if set_ok == 0 {
        return Err(E::Io(io::Error::last_os_error()));
    }
    let assign_ok = unsafe { AssignProcessToJobObject(job.as_raw_handle(), child.as_raw_handle()) };
    if assign_ok == 0 {
        return Err(E::Io(io::Error::last_os_error()));
    }
    Ok(TreeGuard { job: Some(job) })
}

/// 恢复被 `CREATE_SUSPENDED` 挂起的主线程，使子进程在 Job 绑定完成后才开始执行。
pub(super) fn resume(child: &Child) -> Result<()> {
    let pid = child.id();
    let snapshot = unsafe { CreateToolhelp32Snapshot(TH32CS_SNAPTHREAD, 0) };
    if snapshot.is_null() || snapshot == INVALID_HANDLE_VALUE {
        return Err(E::Io(io::Error::last_os_error()));
    }
    let snapshot = unsafe { OwnedHandle::from_raw_handle(snapshot) };
    let mut entry = THREADENTRY32 {
        dwSize: size_of::<THREADENTRY32>() as u32,
        ..THREADENTRY32::default()
    };
    let mut ok = unsafe { Thread32First(snapshot.as_raw_handle(), &mut entry) };
    while ok != 0 {
        if entry.th32OwnerProcessID == pid {
            let raw_thread = unsafe { OpenThread(THREAD_SUSPEND_RESUME, 0, entry.th32ThreadID) };
            if raw_thread.is_null() {
                return Err(E::Io(io::Error::last_os_error()));
            }
            let thread = unsafe { OwnedHandle::from_raw_handle(raw_thread) };
            let previous = unsafe { ResumeThread(thread.as_raw_handle()) };
            if previous == u32::MAX {
                return Err(E::Io(io::Error::last_os_error()));
            }
            return Ok(());
        }
        ok = unsafe { Thread32Next(snapshot.as_raw_handle(), &mut entry) };
    }
    Err(E::Conflict(format!(
        "suspended child main thread not found for pid {pid}"
    )))
}

pub(super) fn kill_tree(child: &mut Child, guard: &mut TreeGuard) {
    if let Some(job) = guard.job.take() {
        unsafe { TerminateJobObject(job.as_raw_handle(), 1) };
    }
    let _ = child.kill();
    let _ = child.wait();
}

pub(super) fn kill_unattached(child: &mut Child) {
    let _ = child.kill();
    let _ = child.wait();
}
