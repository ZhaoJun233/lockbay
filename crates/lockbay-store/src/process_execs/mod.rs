//! `process_execs` 执行实例身份持久化与严格状态机 CAS。

mod model;
mod query;
mod state;
mod store;

pub use model::{ExecIdentityBind, ExecRecordKey, NewProcessExec, ProcessExecRecord};
pub use state::ProcessExecState;
