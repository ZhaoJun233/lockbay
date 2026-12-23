//! `worktree_records` 归档台账：原子状态 CAS 与单次起算不可刷新 TTL。

mod cas;
mod model;
mod state;
mod store;
mod timestamp;
mod validate;

pub use model::{NewWorktreeRecord, WorktreeRecord, WorktreeTransition};
pub use state::WorktreeRecordState;
