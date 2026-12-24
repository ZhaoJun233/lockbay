use crate::artifacts::{ArtifactError as E, Result};
use std::{
    ffi::c_void,
    io,
    mem::size_of_val,
    os::windows::{
        io::{AsRawHandle, FromRawHandle, OwnedHandle},
        process::CommandExt,
    },
    process::{Child, Command},
    ptr::null,
};
use windows_sys::Win32::{
    Foundation::{
        ERROR_INVALID_PARAMETER, ERROR_MORE_DATA, INVALID_HANDLE_VALUE, WAIT_FAILED, WAIT_OBJECT_0,
    },
    System::{
        Diagnostics::ToolHelp::{
            CreateToolhelp32Snapshot, TH32CS_SNAPTHREAD, THREADENTRY32, Thread32First, Thread32Next,
        },
        JobObjects::{
            AssignProcessToJobObject, CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
            JOBOBJECT_BASIC_PROCESS_ID_LIST, JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
            JobObjectBasicProcessIdList, JobObjectExtendedLimitInformation,
            QueryInformationJobObject, SetInformationJobObject, TerminateJobObject,
        },
        Threading::{
            CREATE_NO_WINDOW, CREATE_SUSPENDED, OpenProcess, OpenThread, PROCESS_SYNCHRONIZE,
            ResumeThread, THREAD_SUSPEND_RESUME, WaitForSingleObject,
        },
    },
};

/// 子进程创建期 Job 守卫：关闭句柄即按 `KILL_ON_JOB_CLOSE` 回收整棵进程树。
pub(crate) struct Guard {
    job: Option<OwnedHandle>,
}

fn attach_job(child: &Child) -> io::Result<Guard> {
    let raw = unsafe { CreateJobObjectW(null(), null()) };
    if raw.is_null() {
        return Err(io::Error::last_os_error());
    }
    let job = unsafe { OwnedHandle::from_raw_handle(raw) };
    let mut limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
    limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
    let set_ok = unsafe {
        SetInformationJobObject(
            job.as_raw_handle(),
            JobObjectExtendedLimitInformation,
            (&raw const limits).cast::<c_void>(),
            size_of_val(&limits) as u32,
        )
    };
    if set_ok == 0 {
        return Err(io::Error::last_os_error());
    }
    let assign_ok = unsafe { AssignProcessToJobObject(job.as_raw_handle(), child.as_raw_handle()) };
    if assign_ok == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(Guard { job: Some(job) })
}

/// Git/MCP 兼容创建路径：不挂起进程，仅禁用控制台窗口。
pub(crate) fn prepare(cmd: &mut Command) {
    cmd.creation_flags(CREATE_NO_WINDOW);
}

/// Git/MCP 兼容挂载：Job 绑定失败时退回无守卫（由调用方显式 kill）。
pub(crate) fn attach(child: &Child) -> Guard {
    attach_job(child).unwrap_or(Guard { job: None })
}

/// Runner 创建路径：挂起创建，待 Job 绑定与身份登记后再 `resume`。
pub(crate) fn prepare_suspended(cmd: &mut Command) {
    cmd.creation_flags(CREATE_NO_WINDOW | CREATE_SUSPENDED);
}

/// Runner 挂载：失败必须显式报错，由调用方立即终止未登记子进程。
pub(crate) fn attach_suspended(child: &Child) -> Result<Guard> {
    attach_job(child).map_err(E::Io)
}

/// 恢复被 `CREATE_SUSPENDED` 挂起的主线程，使子进程在 Job 绑定完成后才开始执行。
pub(crate) fn resume(child: &Child) -> Result<()> {
    let pid = child.id();
    let snapshot = unsafe { CreateToolhelp32Snapshot(TH32CS_SNAPTHREAD, 0) };
    if snapshot.is_null() || snapshot == INVALID_HANDLE_VALUE {
        return Err(E::Io(io::Error::last_os_error()));
    }
    let snapshot = unsafe { OwnedHandle::from_raw_handle(snapshot) };
    let mut entry = THREADENTRY32 {
        dwSize: std::mem::size_of::<THREADENTRY32>() as u32,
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

// Job 活跃计数和管道 EOF 都可能先于进程句柄变为有信号，终止前先保留成员句柄。
fn member_handles(job: &OwnedHandle) -> io::Result<Vec<OwnedHandle>> {
    let mut words = vec![0usize; 32];
    loop {
        let bytes = u32::try_from(size_of_val(words.as_slice())).map_err(io::Error::other)?;
        let ok = unsafe {
            QueryInformationJobObject(
                job.as_raw_handle(),
                JobObjectBasicProcessIdList,
                words.as_mut_ptr().cast(),
                bytes,
                std::ptr::null_mut(),
            )
        };
        if ok != 0 {
            break;
        }
        let err = io::Error::last_os_error();
        if err.raw_os_error() != Some(ERROR_MORE_DATA as i32) {
            return Err(err);
        }
        words.resize(words.len() * 2, 0);
    }
    // 缓冲区按 ULONG_PTR 对齐，两个 DWORD 之后为变长 PID 数组。
    let header = unsafe { &*words.as_ptr().cast::<JOBOBJECT_BASIC_PROCESS_ID_LIST>() };
    let start =
        std::mem::offset_of!(JOBOBJECT_BASIC_PROCESS_ID_LIST, ProcessIdList) / size_of::<usize>();
    let mut handles = Vec::new();
    for &pid in &words[start..start + header.NumberOfProcessIdsInList as usize] {
        let raw = unsafe { OpenProcess(PROCESS_SYNCHRONIZE, 0, pid as u32) };
        if raw.is_null() {
            let err = io::Error::last_os_error();
            if err.raw_os_error() == Some(ERROR_INVALID_PARAMETER as i32) {
                continue;
            }
            return Err(err);
        }
        handles.push(unsafe { OwnedHandle::from_raw_handle(raw) });
    }
    Ok(handles)
}

/// 取出句柄确保所有返回路径都关闭 Job，枚举失败也必须执行终止。
pub(crate) fn finish_group(guard: &mut Guard) -> std::result::Result<(), String> {
    let Some(job) = guard.job.take() else {
        return Ok(());
    };
    let members = member_handles(&job);
    if unsafe { TerminateJobObject(job.as_raw_handle(), 1) } == 0 {
        return Err(format!(
            "TerminateJobObject failed: {}",
            io::Error::last_os_error()
        ));
    }
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    for member in members.map_err(|err| format!("Job enumeration failed: {err}"))? {
        let ms = deadline
            .saturating_duration_since(std::time::Instant::now())
            .as_millis() as u32;
        match unsafe { WaitForSingleObject(member.as_raw_handle(), ms) } {
            WAIT_OBJECT_0 => (),
            WAIT_FAILED => {
                return Err(format!(
                    "Job member wait failed: {}",
                    io::Error::last_os_error()
                ));
            }
            _ => return Err("Job member termination timed out".into()),
        }
    }
    Ok(())
}

/// 强杀 Job 树并回收子进程。
pub(crate) fn kill(child: &mut Child, guard: &mut Guard) {
    let _ = finish_group(guard);
    let _ = child.kill();
    let _ = child.wait();
}

/// 未绑定 Job 的创建失败路径：直接终止并回收子进程。
pub(crate) fn kill_unattached(child: &mut Child) {
    let _ = child.kill();
    let _ = child.wait();
}
