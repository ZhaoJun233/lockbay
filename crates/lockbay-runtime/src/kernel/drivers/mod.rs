mod batch;
mod claude;
mod codex;
mod custom;
mod decode;
mod display;
mod display_claude;
mod display_protocols;
mod display_state;
mod display_status;
mod exec_path;
mod gemini;
mod launch;
mod plan;
mod registry;
mod shell;
mod usage;
mod usage_tokens;

pub use launch::{DriverMeta, InputMode, LaunchInput, LaunchPlan, TurnMode};
pub use registry::{default_preset_id, driver_for};

pub(crate) use decode::{LineDecoder, Protocol};

use crate::artifacts::Result;
use lockbay_core::{DriverEvent, EndReason, ExecKey};

/// 逐执行解码输入帧：私有原始输入与安全展示输入在类型上严格分离。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DriverFrame<'a> {
    RawStdout(&'a str),
    RawStderr(&'a str),
    SafeStdout(&'a str),
    SafeStderr(&'a str),
}

impl DriverFrame<'_> {
    pub const fn is_raw(&self) -> bool {
        matches!(self, Self::RawStdout(_) | Self::RawStderr(_))
    }

    pub const fn is_stderr(&self) -> bool {
        matches!(self, Self::RawStderr(_) | Self::SafeStderr(_))
    }
}

/// Driver 端口：仅按输入生成纯数据启动计划并分配解码器，不签发令牌、不执行命令。
pub trait AgentDriver: Send + Sync {
    fn plan(&self, input: &LaunchInput) -> Result<LaunchPlan>;
    fn decoder(&self, key: ExecKey) -> Box<dyn DriverDecoder>;
    fn meta(&self) -> DriverMeta {
        DriverMeta::NONE
    }
    fn resume_config_error(
        &self,
        has_prompt: bool,
        custom_cmd: Option<&str>,
    ) -> Option<&'static str> {
        let _ = (has_prompt, custom_cmd);
        None
    }
}

/// 逐执行协议解码器：Raw 帧仅允许产出私有事件，Safe 帧仅允许产出展示安全事件。
pub trait DriverDecoder: Send {
    fn push(&mut self, frame: DriverFrame<'_>) -> Result<Vec<DriverEvent>>;
    fn finish(&mut self, reason: EndReason) -> Result<Vec<DriverEvent>>;
}
