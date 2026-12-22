use lockbay_core::{IsolationMode, PermissionMode, ProcessKind};
use std::path::PathBuf;

/// 输入投递方式：所有 CLI 的 prompt 均经 stdin 写入，绝不进入 argv。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InputMode {
    /// 单行/多行 prompt 经 stdin 写入。
    StdinPrompt,
    /// 交互式 shell 输入经 stdin 逐行写入。
    StdinShell,
}

/// 单个执行实例的 turn 生命周期。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TurnMode {
    /// 单次执行一个 turn；续接通过原生 resume 参数完成。
    SingleTurn,
    /// 常驻交互进程，多 turn 复用同一进程 stdin。
    Interactive,
}

/// 驱动静态能力元数据：编排层据此判断轮次语义、命令策略与默认展示模型。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DriverMeta {
    pub display_model: Option<&'static str>,
    pub default_effort: Option<&'static str>,
    pub turn_scoped_native: bool,
    pub command_policy: bool,
    pub custom_preset: bool,
}

impl DriverMeta {
    pub const NONE: Self = Self {
        display_model: None,
        default_effort: None,
        turn_scoped_native: false,
        command_policy: false,
        custom_preset: false,
    };
}

/// Driver 启动输入：纯数据，不携带内核、DB 或终端句柄。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LaunchInput {
    pub preset_id: String,
    pub repo_root: PathBuf,
    pub model_name: Option<String>,
    pub reasoning_effort: Option<String>,
    pub custom_cmd: Option<String>,
    pub permission: PermissionMode,
    pub role: ProcessKind,
    pub isolation: IsolationMode,
    pub session_id: Option<String>,
    pub extra_env: Vec<(String, String)>,
}

/// Driver 启动计划：纯数据；由 Runner 在能力预检与令牌签发后执行。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LaunchPlan {
    /// 可执行文件路径（Windows batch 包装时为 cmd.exe）。
    pub program: PathBuf,
    /// 完整 argv；原生续接参数已合入此处。
    pub argv: Vec<String>,
    /// 已校验且拒绝保留键的额外环境变量。
    pub extra_env: Vec<(String, String)>,
    pub input_mode: InputMode,
    /// 原生续接参数摘要（已包含在 argv 中；无续接时为空）。
    pub resume_args: Vec<String>,
    pub turn_mode: TurnMode,
    /// Windows `.cmd`/`.bat` 包装尾参数（非 Windows 或直接可执行时为 None）。
    pub raw_tail: Option<String>,
}
