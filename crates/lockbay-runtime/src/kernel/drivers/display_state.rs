use lockbay_core::TranscriptKind;
use std::collections::{BTreeMap, HashSet};

/// 逐执行展示去重状态：屏蔽已流式输出的完整块、快照前缀与重复 item。
#[derive(Default)]
pub(crate) struct DisplayState {
    claude_blocks: BTreeMap<u64, (TranscriptKind, String)>,
    claude_implicit: u64,
    claude_streamed_any: bool,
    claude_done: HashSet<String>,
    gemini: Option<(TranscriptKind, String)>,
    codex_done: HashSet<String>,
}

impl DisplayState {
    pub(crate) fn claude_record_delta(
        &mut self,
        index: Option<u64>,
        kind: TranscriptKind,
        text: &str,
    ) {
        let key = index.unwrap_or(self.claude_implicit);
        match self.claude_blocks.get_mut(&key) {
            Some((seen, buf)) if *seen == kind => buf.push_str(text),
            _ => {
                self.claude_blocks.insert(key, (kind, text.to_owned()));
            }
        }
        self.claude_streamed_any = true;
    }

    pub(crate) fn claude_block_stop(&mut self, index: Option<u64>) {
        if index.is_none() {
            self.claude_implicit = self.claude_implicit.saturating_add(1);
        }
    }

    pub(crate) fn claude_block_streamed(
        &mut self,
        index: usize,
        kind: TranscriptKind,
        text: &str,
    ) -> bool {
        let key = u64::try_from(index).unwrap_or(u64::MAX);
        let Some((seen_kind, buf)) = self.claude_blocks.remove(&key) else {
            return false;
        };
        seen_kind == kind && buf == text
    }

    pub(crate) fn claude_assistant_seen(
        &mut self,
        message_id: Option<&str>,
        index: usize,
        kind: TranscriptKind,
        text: &str,
    ) -> bool {
        let Some(message_id) = message_id else {
            return false;
        };
        let key = format!("{message_id}\0{index}\0{}\0{text}", kind.as_str());
        !self.claude_done.insert(key)
    }

    pub(crate) fn claude_take_streamed_any(&mut self) -> bool {
        std::mem::take(&mut self.claude_streamed_any)
    }

    pub(crate) fn claude_clear_stream(&mut self) {
        self.claude_blocks.clear();
        self.claude_implicit = 0;
        self.claude_streamed_any = false;
    }

    pub(crate) fn claude_reset(&mut self) {
        self.claude_clear_stream();
        self.claude_done.clear();
    }

    pub(crate) fn gemini_record_delta(&mut self, kind: TranscriptKind, text: &str) {
        match &mut self.gemini {
            Some((seen, buf)) if *seen == kind => buf.push_str(text),
            _ => self.gemini = Some((kind, text.to_owned())),
        }
    }

    /// 返回完成帧需要补发的剩余文本；None 表示与已流式文本完全重合。
    pub(crate) fn gemini_complete(&mut self, kind: TranscriptKind, text: &str) -> Option<String> {
        match self.gemini.take() {
            Some((seen, buf)) if seen == kind => match text.strip_prefix(&buf) {
                Some("") => None,
                Some(rest) => Some(rest.to_owned()),
                None => Some(text.to_owned()),
            },
            _ => Some(text.to_owned()),
        }
    }

    pub(crate) fn gemini_clear(&mut self) {
        self.gemini = None;
    }

    pub(crate) fn codex_seen(
        &mut self,
        id: Option<&str>,
        kind: TranscriptKind,
        text: &str,
    ) -> bool {
        let Some(id) = id else {
            return false;
        };
        let key = format!("{id}\0{}\0{text}", kind.as_str());
        !self.codex_done.insert(key)
    }

    pub(crate) fn codex_clear(&mut self) {
        self.codex_done.clear();
    }
}
