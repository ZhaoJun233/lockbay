use super::super::{
    phase2_wire::ProcessAskView,
    phase2b_wire::ReviewVerdictView,
    wire::{GoalView, ProcessView},
};
use super::types::AgentOsSnapshotView;
use lockbay_core::{GoalId, ProcessKind};
use lockbay_store::{
    GoalRecord, ProcessRecord, agent_sessions::AgentSessionMeta,
    workspace_events::WorkspaceAgentOsSnapshotMeta,
};
use std::collections::HashMap;

/// 缺库时的空快照，不创建数据库文件。
pub(crate) fn empty_snapshot(workspace_id: &str) -> AgentOsSnapshotView {
    AgentOsSnapshotView {
        workspace_id: workspace_id.to_owned(),
        epoch: String::new(),
        watermark: "0".into(),
        pruned_through: "0".into(),
        goals: Vec::new(),
        processes: Vec::new(),
        open_asks: Vec::new(),
        verdicts: Vec::new(),
    }
}

/// 由单读事务快照数据纯内存组装全部视图：root/do 衍生字段不跨第二个事务。
pub(crate) fn build_snapshot_view(data: WorkspaceAgentOsSnapshotMeta) -> AgentOsSnapshotView {
    let WorkspaceAgentOsSnapshotMeta { data, metas } = data;
    let meta_by_goal: HashMap<GoalId, &AgentSessionMeta> =
        metas.iter().map(|m| (m.goal_id.clone(), m)).collect();
    let root_by_goal = root_process_ids(&data.goals, &data.processes);
    let goals = data
        .goals
        .iter()
        .map(|goal| {
            GoalView::from_record_with_meta(
                goal.clone(),
                root_by_goal.get(&goal.goal_id).cloned(),
                meta_by_goal.get(&goal.goal_id).copied(),
            )
        })
        .collect();
    AgentOsSnapshotView {
        workspace_id: data.workspace_id.clone(),
        epoch: data.head.epoch.clone(),
        watermark: data.watermark_decimal(),
        pruned_through: data.head.pruned_through_decimal(),
        goals,
        processes: data.processes.into_iter().map(ProcessView::from).collect(),
        open_asks: data
            .open_asks
            .into_iter()
            .map(ProcessAskView::from)
            .collect(),
        verdicts: data
            .verdicts
            .into_iter()
            .map(ReviewVerdictView::from)
            .collect(),
    }
}

/// 当前代次 Root 进程 ID：仅非终态 Goal 且 Root 存活时匹配当前 `generation`（后创建的覆盖）。
fn root_process_ids(goals: &[GoalRecord], processes: &[ProcessRecord]) -> HashMap<GoalId, String> {
    let generation_by_goal: HashMap<&GoalId, u32> = goals
        .iter()
        .filter(|g| !g.state.is_terminal())
        .map(|g| (&g.goal_id, g.generation))
        .collect();
    let mut roots = HashMap::new();
    for proc in processes {
        if proc.kind != ProcessKind::Root || !proc.state.is_live() {
            continue;
        }
        if generation_by_goal.get(&proc.goal_id) == Some(&proc.generation) {
            roots.insert(proc.goal_id.clone(), proc.process_id.to_string());
        }
    }
    roots
}
