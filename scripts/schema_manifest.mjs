// Phase 0 契约清单：后端 lockbayd --print-schema 的每个顶层键必须且只能归属以下六组分类之一
// （legacy、request、Agent OS 映射、前端 Zod 契约、前端构造请求、豁免）。
export const LEGACY_KEYS = [
  "discovery",
  "servers",
  "jobs",
  "records",
  "memory_record",
  "deleted_record",
  "health",
  "snapshot",
  "close",
  "agents",
  "listing",
  "preview",
  "written",
  "diff",
  "merged",
  "removed",
  "task",
  "deleted_task",
  "task_log",
  "browse",
  "preset",
  "cdp_status",
  "ports",
  "killed",
  "approval",
  "schedule_state",
  "preview_session",
  "closed_session",
  "design_note",
];

export const REQUEST_KEYS = [
  "start",
  "decision",
  "schedule_config",
  "new_record",
  "new_session",
  "new_note",
];

// 8 个前端已有真实 Zod 定义的契约，键集从 settingsDefaults.ts、workspaces.ts、
// shutdownCoordinator.ts 的实际 Zod 对象提取，由 schema_front.mjs 与后端双向核对。
export const FRONT_CONTRACT_KEYS = [
  "diagnostics",
  "provider_diagnostics",
  "policy_simulation",
  "policy_simulation_request",
  "ui_defaults",
  "ui_defaults_patch",
  "ws_ticket",
  "shutdown_active",
];

// 6 个前端调用处直接构造、无独立导出 Zod 对象的请求：schema_front.mjs 从实际调用参数/
// 查询串字段核对真实结构。goal_message、process_message、desktop_reply_ask 来自
// agentOsApi.ts；audit_query 来自 worktreesAuditApi.ts；usage_query 来自 usageLedgerApi.ts；
// mcp_hub_probe 来自 skillsHubApi.ts（发送空对象）。
export const FRONT_REQUEST_KEYS = [
  "goal_message",
  "process_message",
  "desktop_reply_ask",
  "audit_query",
  "usage_query",
  "mcp_hub_probe",
];

export const AGENT_MAPPING = {
  agentOs: {
    AgentOsPresetSchema: "agent_os_preset",
    AgentOsGoalSchema: "goal",
    AgentOsProcessSchema: "process",
    TranscriptEventSchema: "transcript_event",
    ProcessAskSchema: "process_ask",
    ReviewVerdictSchema: "verdict",
    SkillIndexSchema: "skill_index",
  },
  agentOsPayloads: {
    ProcessLogSchema: "process_log",
    ProcessReviewSchema: "process_review",
    ProcessUsageSchema: "process_usage",
    CreateGoalPayload: "create_goal",
    UpdatePermissionPayload: "update_permission",
    ResumeGoalPayload: "resume_goal",
    // AgentOsWsEventSchema 保留为运行期 KernelNotice 结构映射（旧 /ws/events 不再承载它；
    // 旧轨线格式由 CONTROL_MAPPING.protocol.WsEventSchema -> ws_event 独立校验）。
    AgentOsWsEventSchema: "kernel_notice",
  },
  agentOsControl: {
    AgentOsSnapshotSchema: "agent_os_snapshot",
  },
  worktreesAudit: {
    TeardownWorktreeRequestSchema: "teardown_request",
    TeardownWorktreeResponseSchema: "teardown_response",
    WorktreeLedgerSchema: "worktree_ledger",
    AuditPageSchema: "audit_events",
  },
  skillsHub: {
    SkillDetailSchema: "skill_detail",
    HubSchema: "mcp_hub_servers",
    ToolsSchema: "mcp_hub_tools",
  },
  usageLedger: {
    UsageSummarySchema: "usage_summary",
  },
};

// 控制面与旧 /ws/events 线协议的专用校验映射（由 schema_control.mjs 做语义级 AST 核对）。
export const CONTROL_MAPPING = {
  agentOsControl: {
    WorkspaceControlWsFrameSchema: "workspace_control_ws_frame",
  },
  protocol: {
    WsEventSchema: "ws_event",
  },
};

// 不在当前前端 Zod 契约映射内的导出键，逐项记录豁免理由（仍参与双向存在性校验）。
export const EXEMPT_KEYS = {
  ask_parent: "Agent OS 子进程 IPC 请求，仅 daemon/CLI 构造，前端无 Zod 类型",
  await_processes_request: "Agent OS 子进程 IPC 请求，仅 daemon/CLI 构造",
  await_processes_response: "Agent OS 子进程 IPC 响应，仅 daemon/CLI 消费",
  fork_worker: "Agent OS 子进程派生 IPC 请求，前端无同名独立 Zod 契约",
  gc_report: "内核维护/启动扫盘内部报告，不直接暴露给前端类型",
  managed_shutdown: "桌面壳受管关停握手请求，仅 src-tauri 与 daemon 之间使用",
  managed_shutdown_response: "桌面壳受管关停握手响应，仅 src-tauri 与 daemon 之间使用",
  mcp_call: "MCP 调用请求属于工具桥内部协议，前端无 Zod 契约",
  mcp_list: "MCP 工具列表内部请求，前端无 Zod 契约",
  mcp_tool: "MCP 单工具元数据内部投影，前端实际使用 mcp_hub_tools 契约",
  merge_worker_request: "Agent OS 子进程 IPC 请求，仅 daemon/CLI 构造",
  merge_worker_response: "Agent OS 子进程 IPC 响应，仅 daemon/CLI 消费",
  ownership_challenge: "单实例所有权校验响应，仅 src-tauri/daemon 之间使用",
  policy_check: "策略检查响应由手动代理审批路径内部消费，前端无 Zod 对象契约",
  reap: "Agent OS 进程回收 IPC 请求，仅 daemon/CLI 构造",
  reply_ask: "Agent OS 子进程回复 ask IPC 请求，仅 daemon/CLI 构造",
  skill_document: "技能文档内部投影，前端技能详情实际使用 skill_detail 契约",
  spawn_probe: "Agent OS Probe 派生 IPC 请求，仅 daemon/CLI 构造",
  spawn_review: "Agent OS Reviewer 派生 IPC 请求，仅 daemon/CLI 构造",
  submit_verdict: "Agent OS Reviewer 提交裁决 IPC 请求，仅 daemon/CLI 构造",
  terminal_frame: "PTY 终端帧属冻结旧轨范围豁免：前端 services/wsClient.ts 构造并向 daemon 发送 Input/Resize 客户端输入帧，由 daemon terminal.rs 反序列化",
};

export function registeredKeys() {
  const agentKeys = Object.values(AGENT_MAPPING).flatMap((roots) => Object.values(roots));
  const controlKeys = Object.values(CONTROL_MAPPING).flatMap((roots) => Object.values(roots));
  return [
    ...LEGACY_KEYS,
    ...REQUEST_KEYS,
    ...agentKeys,
    ...controlKeys,
    ...FRONT_CONTRACT_KEYS,
    ...FRONT_REQUEST_KEYS,
    ...Object.keys(EXEMPT_KEYS),
  ];
}
