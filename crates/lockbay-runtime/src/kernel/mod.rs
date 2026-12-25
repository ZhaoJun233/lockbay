mod activity;
mod ask_deliver;
mod audit_page;
mod board_pool;
pub use audit_page::{AuditPage, AuditQuery, AuditReadError};
mod budget_children;
mod budget_guard;
mod budget_tracker;
mod budget_tree;
mod child_finish;
mod child_monitor;
mod child_pool;
mod child_preauth;
mod child_prep;
mod child_proc;
mod child_settlement;
mod child_setup;
mod child_spawn;
mod command_inspect;
pub mod control_events;
mod coordination;
pub mod drivers;
mod exec_events;
mod exec_handle;
mod exec_launch;
mod exec_lifecycle;
mod exec_output;
mod exit_merge;
#[cfg(test)]
mod fault_matrix;
mod finalize;
mod fork;
mod gc;
mod gc_backfill;
mod gc_reclaim;
mod gc_records;
mod gc_worktree;
mod handoff;
mod input_queue;
mod intervention;
mod intervention_cancel;
mod ipc;
mod kernel_inner;
mod merge_arbiter;
pub mod model;
mod monitor_io;
pub mod paths;
mod permission;
pub mod phase2_wire;
pub mod phase2b_wire;
pub mod policy;
pub mod policy_gate;
mod process_log;
mod provider;
pub mod provider_probe;
mod reap;
mod reconcile_api;
pub(crate) mod redaction;
mod resume;
mod review_bundle;
mod reviewer;
mod root_guard;
mod root_hooks;
mod root_monitor;
pub mod rpc_wire;
pub mod runner;
pub mod service;
mod service_mutations;
mod service_ops;
mod service_phase5;
mod session_meta;
mod shutdown;
mod spawning;
mod stdio_pump;
pub mod token;
pub mod transcript;
mod transcript_api;
mod usage_summary;
mod verdict_util;
pub use usage_summary::{UsageQuery, UsageSummary};
mod simulation;
pub use simulation::{Simulation, SimulationRequest};
mod verify_cmd;
pub mod wire;
mod worktree_arbiter;
pub(crate) mod worktree_archive;
pub use lockbay_store::worktree_records::WorktreeOwner;
pub use worktree_arbiter::{TeardownRequest, TeardownResponse};
mod worktree_ledger;
pub use worktree_ledger::WorktreeLedger;

pub use control_events::{
    AgentOsSnapshotView, EventPrunePolicy, EventPruneReport, EventStreamMetricsSnapshot,
    ResyncRequiredFrameView, WorkspaceControlPage, WorkspaceControlWsFrame,
    WorkspaceEventFrameView, WorkspaceEventWakeup, WorkspaceEventsQuery,
};
pub use fork::{MAX_CONCURRENT_CHILDREN_PER_GOAL, MAX_PROCESS_DEPTH};
pub use gc::DEFAULT_WORKTREE_TTL_SECS;
pub use lockbay_store::transcript_page::{TranscriptPage, TranscriptPageQuery};
pub use model::{
    default_cli_model, default_preset_model, resolve_model_name, resolve_reasoning_effort,
};
pub use paths::{CanonicalReadOnlyPath, PathPolicyError, PathScope};
pub use phase2_wire::{
    AskParentRequest, AwaitProcessesRequest, AwaitProcessesResponse, DesktopReplyAskRequest,
    ForkWorkerRequest, ProcessAskView, ProcessMessageRequest, ReplyAskRequest, SpawnProbeRequest,
};
pub use phase2b_wire::{
    GcReport, MergeWorkerRequest, MergeWorkerResponse, ReviewFindingDto, ReviewVerdictView,
    SpawnReviewRequest, SubmitVerdictRequest, VerdictView,
};
pub use policy::{
    ApprovalResolution, ApprovalTicket, CommandClass, PolicyApproval, PolicyApprovalEvent,
    PolicyApprovalNotify, PolicyDecision, PolicyDecisionKind, PolicyEngine, PolicyError,
    PolicyRequest,
};
pub use policy_gate::{GateDecision, PolicyContext, PolicyGate, PolicyGateError};
pub use process_log::{ProcessLogBinding, ProcessLogLimits, ProcessLogStore};
pub use resume::ResumeGoalRequest;
pub use rpc_wire::{
    KernelNotice, McpCallBody, McpListRequest, ProcessLogView, ProcessReviewView, ProcessUsageView,
    ReapRequest, TranscriptEventView,
};
pub use runner::{ReconcileReport, ReconcileRunState};
pub use service::{AgentOsKernel, KernelNotify};
pub use shutdown::{
    ShutdownActiveResponse, ShutdownFailure, ShutdownTarget, WorkspaceShutdownReport,
    ownership_proof, shutdown_blocked,
};
pub use token::{
    NewTokenClaims, PROC_TOKEN_ENV, ProcessClaims, ProcessTokenRegistry, TokenError,
    child_process_env,
};
pub use wire::{
    AgentOsPresetView, ChargeDto, CreateGoalRequest, GoalMessageRequest, GoalView, LimitsDto,
    ProcessView, UpdatePermissionRequest,
};
