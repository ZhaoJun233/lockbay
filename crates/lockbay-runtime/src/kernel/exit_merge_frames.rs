/// 协议终帧分类：成功终帧、明确失败的协议终帧、未观察到终帧。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TerminalFrameOutcome {
    None,
    Success,
    Failed,
}

pub(crate) fn verdict_satisfied(kind_is_reviewer: bool, verdict_present: bool) -> bool {
    !kind_is_reviewer || verdict_present
}
