//! 独立 `PolicyEngine`：Hook 属协作授权点，不等价于 OS 级沙箱。
//!
//! 身份核验（令牌、claims、`(generation, exec_seq)`、进程活跃态与内核运行态）与动作授权
//! （命令分类、路径沙箱、角色能力、预算与人工审批）清晰分离。`Probe`/`Reviewer` 只读角色
//! 仅允许明确只读动作，任何写操作、重定向、提权或不明命令均硬拒绝且不进入审批。
//! 需要审批时释放全部 DB 连接与内存锁后挂起等待，批准唤醒后必须重新执行完整复核。

mod api;
mod approval;
mod decision;
mod engine;
mod error;
mod initial;
mod readonly;
mod recheck;
mod scope;
mod verify;

pub use approval::{
    ApprovalResolution, ApprovalTicket, PolicyApproval, PolicyApprovalEvent, PolicyApprovalNotify,
    PolicyApprovals,
};
pub use decision::{CommandClass, PolicyDecision, PolicyDecisionKind, PolicyRequest};
pub use engine::PolicyEngine;
pub use error::PolicyError;
