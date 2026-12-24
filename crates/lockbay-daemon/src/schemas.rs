use crate::{auth, terminal};
use lockbay_runtime::{kernel, mcp_hub, skills};
use schemars::JsonSchema;
use serde_json::{Map, Value};
use std::{error::Error, io};

fn put_ser<T: JsonSchema>(
    map: &mut Map<String, Value>,
    generator: &schemars::SchemaGenerator,
    key: &str,
) -> Result<(), Box<dyn Error>> {
    let schema = generator.clone().into_root_schema_for::<T>();
    map.insert(key.into(), serde_json::to_value(schema)?);
    Ok(())
}

fn put_de<T: JsonSchema>(map: &mut Map<String, Value>, key: &str) -> Result<(), Box<dyn Error>> {
    let schema = schemars::schema_for!(T);
    map.insert(key.into(), serde_json::to_value(schema)?);
    Ok(())
}

pub(super) fn print() -> Result<(), Box<dyn Error>> {
    let generator = schemars::generate::SchemaSettings::draft2020_12()
        .for_serialize()
        .into_generator();
    let mut map = Map::new();
    put_ser::<lockbay_runtime::personal::Discovery>(&mut map, &generator, "discovery")?;
    put_ser::<lockbay_runtime::personal::Servers>(&mut map, &generator, "servers")?;
    put_ser::<lockbay_runtime::personal::Jobs>(&mut map, &generator, "jobs")?;
    put_ser::<lockbay_runtime::personal::Page>(&mut map, &generator, "records")?;
    put_ser::<lockbay_runtime::personal::Record>(&mut map, &generator, "memory_record")?;
    put_ser::<lockbay_runtime::personal::Deleted>(&mut map, &generator, "deleted_record")?;
    put_de::<lockbay_runtime::personal::NewRecord>(&mut map, "new_record")?;
    put_ser::<lockbay_runtime::Health>(&mut map, &generator, "health")?;
    put_ser::<auth::WsTicket>(&mut map, &generator, "ws_ticket")?;
    put_ser::<lockbay_runtime::Snapshot>(&mut map, &generator, "snapshot")?;
    put_ser::<lockbay_runtime::Agents>(&mut map, &generator, "agents")?;
    put_ser::<lockbay_runtime::Closed>(&mut map, &generator, "close")?;
    put_ser::<lockbay_runtime::files::Listing>(&mut map, &generator, "listing")?;
    put_ser::<lockbay_runtime::files::Preview>(&mut map, &generator, "preview")?;
    put_ser::<lockbay_runtime::files::Written>(&mut map, &generator, "written")?;
    put_ser::<lockbay_runtime::worktrees::Diff>(&mut map, &generator, "diff")?;
    put_ser::<lockbay_runtime::worktrees::Merged>(&mut map, &generator, "merged")?;
    put_ser::<lockbay_runtime::worktrees::Removed>(&mut map, &generator, "removed")?;
    put_ser::<lockbay_runtime::tasks::TaskSpec>(&mut map, &generator, "task")?;
    put_ser::<lockbay_runtime::tasks::DeletedTask>(&mut map, &generator, "deleted_task")?;
    put_ser::<lockbay_runtime::tasks::TaskLog>(&mut map, &generator, "task_log")?;
    put_ser::<lockbay_runtime::discovery::Browse>(&mut map, &generator, "browse")?;
    put_ser::<lockbay_runtime::discovery::Preset>(&mut map, &generator, "preset")?;
    put_ser::<lockbay_runtime::discovery::BrowserStatus>(&mut map, &generator, "cdp_status")?;
    put_ser::<lockbay_runtime::discovery::PortList>(&mut map, &generator, "ports")?;
    put_ser::<lockbay_runtime::preview::SessionInfo>(&mut map, &generator, "preview_session")?;
    put_ser::<lockbay_runtime::preview::ClosedSession>(&mut map, &generator, "closed_session")?;
    put_ser::<lockbay_runtime::preview::DesignNote>(&mut map, &generator, "design_note")?;
    put_de::<lockbay_runtime::preview::CreateSession>(&mut map, "new_session")?;
    put_de::<lockbay_runtime::preview::NoteRequest>(&mut map, "new_note")?;
    put_ser::<lockbay_runtime::manual::Killed>(&mut map, &generator, "killed")?;
    put_ser::<lockbay_runtime::manual::Approval>(&mut map, &generator, "approval")?;
    put_ser::<lockbay_runtime::manual::ScheduleState>(&mut map, &generator, "schedule_state")?;
    put_de::<lockbay_runtime::manual::ScheduleConfig>(&mut map, "schedule_config")?;
    put_ser::<lockbay_runtime::manual::CheckResult>(&mut map, &generator, "policy_check")?;
    put_de::<lockbay_runtime::manual::Start>(&mut map, "start")?;
    put_de::<lockbay_runtime::manual::Decision>(&mut map, "decision")?;
    put_de::<terminal::Frame>(&mut map, "terminal_frame")?;
    put_ser::<kernel::AgentOsPresetView>(&mut map, &generator, "agent_os_preset")?;
    put_ser::<kernel::GoalView>(&mut map, &generator, "goal")?;
    put_de::<kernel::CreateGoalRequest>(&mut map, "create_goal")?;
    put_de::<kernel::GoalMessageRequest>(&mut map, "goal_message")?;
    put_de::<kernel::UpdatePermissionRequest>(&mut map, "update_permission")?;
    put_de::<kernel::ResumeGoalRequest>(&mut map, "resume_goal")?;
    put_ser::<kernel::ProcessView>(&mut map, &generator, "process")?;
    put_ser::<kernel::TranscriptEventView>(&mut map, &generator, "transcript_event")?;
    put_ser::<kernel::ProcessLogView>(&mut map, &generator, "process_log")?;
    put_ser::<kernel::ProcessReviewView>(&mut map, &generator, "process_review")?;
    put_ser::<kernel::ProcessUsageView>(&mut map, &generator, "process_usage")?;
    put_ser::<crate::secondary::SkillDetail>(&mut map, &generator, "skill_detail")?;
    put_ser::<mcp_hub::HubSnapshot>(&mut map, &generator, "mcp_hub_servers")?;
    put_ser::<mcp_hub::ToolSnapshot>(&mut map, &generator, "mcp_hub_tools")?;
    put_de::<crate::secondary::ProbeRequest>(&mut map, "mcp_hub_probe")?;
    put_de::<kernel::TeardownRequest>(&mut map, "teardown_request")?;
    put_ser::<kernel::TeardownResponse>(&mut map, &generator, "teardown_response")?;
    put_ser::<kernel::WorktreeLedger>(&mut map, &generator, "worktree_ledger")?;
    put_ser::<kernel::UsageSummary>(&mut map, &generator, "usage_summary")?;
    put_de::<kernel::UsageQuery>(&mut map, "usage_query")?;
    put_ser::<crate::secondary::settings::Diagnostics>(&mut map, &generator, "diagnostics")?;
    put_ser::<kernel::provider_probe::ProviderDiagnostics>(
        &mut map,
        &generator,
        "provider_diagnostics",
    )?;
    put_de::<kernel::SimulationRequest>(&mut map, "policy_simulation_request")?;
    put_ser::<kernel::Simulation>(&mut map, &generator, "policy_simulation")?;
    put_ser::<lockbay_runtime::personal::UiDefaults>(&mut map, &generator, "ui_defaults")?;
    put_de::<lockbay_runtime::personal::DefaultsPatch>(&mut map, "ui_defaults_patch")?;
    put_ser::<kernel::AuditPage>(&mut map, &generator, "audit_events")?;
    put_de::<kernel::AuditQuery>(&mut map, "audit_query")?;
    put_ser::<skills::SkillIndex>(&mut map, &generator, "skill_index")?;
    put_ser::<skills::SkillDocument>(&mut map, &generator, "skill_document")?;
    put_ser::<mcp_hub::McpToolInfo>(&mut map, &generator, "mcp_tool")?;
    put_de::<kernel::McpListRequest>(&mut map, "mcp_list")?;
    put_de::<kernel::McpCallBody>(&mut map, "mcp_call")?;
    put_de::<kernel::ReapRequest>(&mut map, "reap")?;
    put_de::<kernel::ForkWorkerRequest>(&mut map, "fork_worker")?;
    put_de::<kernel::SpawnProbeRequest>(&mut map, "spawn_probe")?;
    put_de::<kernel::AwaitProcessesRequest>(&mut map, "await_processes_request")?;
    put_ser::<kernel::AwaitProcessesResponse>(&mut map, &generator, "await_processes_response")?;
    put_de::<kernel::AskParentRequest>(&mut map, "ask_parent")?;
    put_de::<kernel::ReplyAskRequest>(&mut map, "reply_ask")?;
    put_de::<kernel::DesktopReplyAskRequest>(&mut map, "desktop_reply_ask")?;
    put_ser::<kernel::ProcessAskView>(&mut map, &generator, "process_ask")?;
    put_de::<kernel::ProcessMessageRequest>(&mut map, "process_message")?;
    put_de::<kernel::SpawnReviewRequest>(&mut map, "spawn_review")?;
    put_de::<kernel::SubmitVerdictRequest>(&mut map, "submit_verdict")?;
    put_ser::<kernel::VerdictView>(&mut map, &generator, "verdict")?;
    put_de::<kernel::MergeWorkerRequest>(&mut map, "merge_worker_request")?;
    put_ser::<kernel::MergeWorkerResponse>(&mut map, &generator, "merge_worker_response")?;
    put_ser::<kernel::GcReport>(&mut map, &generator, "gc_report")?;
    put_ser::<kernel::KernelNotice>(&mut map, &generator, "kernel_notice")?;
    put_ser::<kernel::WorkspaceControlWsFrame>(&mut map, &generator, "workspace_control_ws_frame")?;
    put_ser::<kernel::AgentOsSnapshotView>(&mut map, &generator, "agent_os_snapshot")?;
    put_ser::<crate::events::Event>(&mut map, &generator, "ws_event")?;
    put_ser::<kernel::ShutdownActiveResponse>(&mut map, &generator, "shutdown_active")?;
    put_ser::<crate::shutdown::OwnershipChallengeResponse>(
        &mut map,
        &generator,
        "ownership_challenge",
    )?;
    put_de::<crate::shutdown::ManagedShutdownRequest>(&mut map, "managed_shutdown")?;
    put_ser::<crate::shutdown::ManagedShutdownResponse>(
        &mut map,
        &generator,
        "managed_shutdown_response",
    )?;
    serde_json::to_writer_pretty(io::stdout().lock(), &Value::Object(map))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shutdown_and_ownership_schemas_match_frozen_contract() -> Result<(), Box<dyn Error>> {
        let mut schemas = Map::new();
        let generator = schemars::generate::SchemaSettings::draft2020_12()
            .for_serialize()
            .into_generator();
        put_ser::<kernel::ShutdownActiveResponse>(&mut schemas, &generator, "shutdown_active")?;
        put_ser::<crate::shutdown::OwnershipChallengeResponse>(
            &mut schemas,
            &generator,
            "ownership_challenge",
        )?;
        put_de::<crate::shutdown::ManagedShutdownRequest>(&mut schemas, "managed_shutdown")?;
        put_ser::<crate::shutdown::ManagedShutdownResponse>(
            &mut schemas,
            &generator,
            "managed_shutdown_response",
        )?;
        let required = |schema: &Value| -> Vec<String> {
            schema["required"]
                .as_array()
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str().map(str::to_owned))
                        .collect()
                })
                .unwrap_or_default()
        };
        let active = &schemas["shutdown_active"];
        let fields = required(active);
        for key in [
            "can_exit",
            "all_stopped",
            "stopped_goals",
            "stopped_slots",
            "failed",
            "remaining",
            "workspaces",
        ] {
            assert!(fields.iter().any(|f| f == key), "missing {key}");
        }
        assert_eq!(active["properties"]["all_stopped"]["type"], "boolean");
        assert_eq!(active["properties"]["workspaces"]["type"], "array");
        let failure = &active["$defs"]["ShutdownFailure"];
        let failure_fields = required(failure);
        for key in ["workspace_id", "target_id", "reason"] {
            assert!(failure_fields.iter().any(|f| f == key), "missing {key}");
        }
        let challenge = &schemas["ownership_challenge"];
        assert!(challenge["properties"].get("shutdown_secret").is_none());
        assert!(challenge["properties"].get("challenge").is_some());
        let managed = &schemas["managed_shutdown"];
        assert_eq!(managed["additionalProperties"], false);
        let managed_fields = required(managed);
        for key in ["parent_pid", "instance_id", "shutdown_secret"] {
            assert!(managed_fields.iter().any(|f| f == key), "missing {key}");
        }
        let receipt = required(&schemas["managed_shutdown_response"]);
        for key in ["accepted", "pid", "instance_id"] {
            assert!(receipt.iter().any(|f| f == key), "missing {key}");
        }
        Ok(())
    }

    #[test]
    fn usage_coverage_and_nullable_preset_patch_are_in_schema() -> Result<(), Box<dyn Error>> {
        let mut schemas = Map::new();
        let generator = schemars::generate::SchemaSettings::draft2020_12()
            .for_serialize()
            .into_generator();
        put_ser::<kernel::UsageSummary>(&mut schemas, &generator, "usage_summary")?;
        let agent = &schemas["usage_summary"]["$defs"]["AgentLedger"];
        for key in ["execution_measured_goals", "execution_unmeasured_goals"] {
            assert_eq!(agent["properties"][key]["type"], "integer");
            assert!(
                agent["required"]
                    .as_array()
                    .is_some_and(|fields| fields.iter().any(|name| name == key))
            );
        }
        put_de::<lockbay_runtime::personal::DefaultsPatch>(&mut schemas, "ui_defaults_patch")?;
        let patch = &schemas["ui_defaults_patch"]["$defs"]["PresetOverridePatch"];
        assert_eq!(patch["additionalProperties"], false);
        for key in ["model_name", "reasoning_effort"] {
            let types = patch["properties"][key]["type"]
                .as_array()
                .ok_or("nullable field")?;
            assert!(types.iter().any(|ty| ty == "null"));
            assert!(types.iter().any(|ty| ty == "string"));
            assert!(
                !patch["required"]
                    .as_array()
                    .is_some_and(|fields| fields.iter().any(|name| name == key))
            );
        }
        Ok(())
    }
}
