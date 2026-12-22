/// 具长度上限的原始行；`truncated` 表示该行超出限制已被截断并丢弃尾段。
pub(crate) struct RawLine {
    pub text: String,
    pub truncated: bool,
}

/// 有界行切分器：按 `\n` 切分 chunk，超长行在 UTF-8 边界截断并安全丢弃至下一个换行。
pub(crate) struct LineSplitter {
    pending: String,
    discarding: bool,
    max_bytes: usize,
}

impl LineSplitter {
    pub(crate) fn new(max_bytes: usize) -> Self {
        Self {
            pending: String::new(),
            discarding: false,
            max_bytes: max_bytes.max(1),
        }
    }

    pub(crate) fn push(&mut self, chunk: &str) -> Vec<RawLine> {
        let mut out = Vec::new();
        let mut input = chunk;
        while !input.is_empty() {
            if self.discarding {
                let Some(pos) = input.find('\n') else {
                    break;
                };
                self.discarding = false;
                input = &input[pos + 1..];
                continue;
            }
            if let Some(pos) = input.find('\n') {
                let segment = &input[..pos];
                input = &input[pos + 1..];
                if let Some(line) = self.append_segment(segment) {
                    out.push(line);
                }
                continue;
            }
            if self.pending.len().saturating_add(input.len()) > self.max_bytes {
                let head = self.take_overflow(input);
                out.push(RawLine {
                    text: head,
                    truncated: true,
                });
                self.discarding = true;
                break;
            }
            self.pending.push_str(input);
            break;
        }
        out
    }

    pub(crate) fn finish(&mut self) -> Option<String> {
        self.discarding = false;
        let tail = std::mem::take(&mut self.pending);
        if tail.is_empty() {
            None
        } else if tail.len() > self.max_bytes {
            let cut = floor_char_boundary(&tail, self.max_bytes);
            Some(tail[..cut].to_owned())
        } else {
            Some(tail)
        }
    }

    fn append_segment(&mut self, segment: &str) -> Option<RawLine> {
        self.pending.push_str(segment);
        if self.pending.len() > self.max_bytes {
            let cut = floor_char_boundary(&self.pending, self.max_bytes);
            let head: String = self.pending.drain(..cut).collect();
            self.pending.clear();
            return Some(RawLine {
                text: head,
                truncated: true,
            });
        }
        let line = std::mem::take(&mut self.pending);
        (!line.is_empty()).then_some(RawLine {
            text: line,
            truncated: false,
        })
    }

    fn take_overflow(&mut self, rest: &str) -> String {
        let room = self.max_bytes.saturating_sub(self.pending.len());
        if room > 0 {
            let end = floor_char_boundary(rest, room.min(rest.len()));
            self.pending.push_str(&rest[..end]);
        }
        let cut = floor_char_boundary(&self.pending, self.max_bytes);
        let head: String = self.pending.drain(..cut).collect();
        self.pending.clear();
        head
    }
}

fn floor_char_boundary(raw: &str, mut index: usize) -> usize {
    if index > raw.len() {
        index = raw.len();
    }
    while index > 0 && !raw.is_char_boundary(index) {
        index -= 1;
    }
    index
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splits_chunks_and_truncates_oversized_lines_without_losing_next() {
        let mut splitter = LineSplitter::new(8);
        let first = splitter.push("hel");
        assert!(first.is_empty());
        let second = splitter.push("lo\nworld\n");
        let texts: Vec<&str> = second.iter().map(|line| line.text.as_str()).collect();
        assert_eq!(texts, vec!["hello", "world"]);
        assert!(second.iter().all(|line| !line.truncated));

        let third = splitter.push("0123456789abcdef\nnext\n");
        assert_eq!(third.len(), 2);
        assert!(third[0].truncated);
        assert!(third[0].text.len() <= 8);
        assert_eq!(third[1].text, "next");
        assert!(!third[1].truncated);
    }

    #[test]
    fn truncation_respects_utf8_boundaries_and_flushes_tail() {
        let mut splitter = LineSplitter::new(4);
        let lines = splitter.push("中中\nlast");
        assert_eq!(lines.len(), 1);
        assert!(lines[0].truncated);
        assert_eq!(lines[0].text, "中");
        assert_eq!(splitter.finish().as_deref(), Some("last"));
    }
}
