use std::io::{self, BufRead, Read};

pub(crate) const MAX_STDOUT_LINE_BYTES: usize = 2 * 1024 * 1024;

/// 限制单行最大读取字节（2 MiB），超长无换行输出截断并安全丢弃尾段，避免内存暴涨。
pub(crate) fn read_bounded_line<R: BufRead>(reader: &mut R, out: &mut String) -> io::Result<usize> {
    out.clear();
    let mut buf = Vec::new();
    let n = reader
        .by_ref()
        .take((MAX_STDOUT_LINE_BYTES + 1) as u64)
        .read_until(b'\n', &mut buf)?;
    if n == 0 {
        return Ok(0);
    }
    if buf.len() > MAX_STDOUT_LINE_BYTES {
        let ends_newline = buf.last() == Some(&b'\n');
        buf.truncate(MAX_STDOUT_LINE_BYTES);
        if !ends_newline {
            let mut drain = [0u8; 4096];
            loop {
                let avail = reader.fill_buf()?;
                if avail.is_empty() {
                    break;
                }
                if let Some(pos) = avail.iter().position(|&b| b == b'\n') {
                    reader.consume(pos + 1);
                    break;
                }
                let consume = avail.len().min(drain.len());
                drain[..consume].copy_from_slice(&avail[..consume]);
                reader.consume(consume);
            }
        }
    }
    out.push_str(&String::from_utf8_lossy(&buf));
    Ok(n)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufReader, Cursor};

    #[test]
    fn read_bounded_line_truncates_oversized_line_and_advances_to_next() -> io::Result<()> {
        let mut raw = vec![b'a'; MAX_STDOUT_LINE_BYTES + 10_000];
        raw.push(b'\n');
        raw.extend_from_slice(b"next-line\n");
        let mut reader = BufReader::new(Cursor::new(raw));
        let mut line = String::new();
        let n1 = read_bounded_line(&mut reader, &mut line)?;
        assert!(n1 > MAX_STDOUT_LINE_BYTES);
        assert_eq!(line.len(), MAX_STDOUT_LINE_BYTES);
        let n2 = read_bounded_line(&mut reader, &mut line)?;
        assert_eq!(n2, b"next-line\n".len());
        assert_eq!(line, "next-line\n");
        Ok(())
    }

    #[test]
    fn exact_limit_followed_by_newline_does_not_swallow_next_line() -> io::Result<()> {
        let mut raw = vec![b'b'; MAX_STDOUT_LINE_BYTES];
        raw.push(b'\n');
        raw.extend_from_slice(b"second\nthird\n");
        let mut reader = BufReader::new(Cursor::new(raw));
        let mut line = String::new();
        let _ = read_bounded_line(&mut reader, &mut line)?;
        assert_eq!(line.len(), MAX_STDOUT_LINE_BYTES);
        let _ = read_bounded_line(&mut reader, &mut line)?;
        assert_eq!(line, "second\n");
        let _ = read_bounded_line(&mut reader, &mut line)?;
        assert_eq!(line, "third\n");
        Ok(())
    }

    #[test]
    fn oversized_utf8_line_at_eof_survives_without_panic() -> io::Result<()> {
        let mut raw = "中".repeat(66_000 / 3 + 1).into_bytes();
        raw.extend_from_slice(b"\nnext\n");
        let mut reader = BufReader::new(Cursor::new(raw));
        let mut line = String::new();
        let _ = read_bounded_line(&mut reader, &mut line)?;
        assert!(line.len() <= MAX_STDOUT_LINE_BYTES * 2);
        let _ = read_bounded_line(&mut reader, &mut line)?;
        assert_eq!(line, "next\n");
        Ok(())
    }
}
