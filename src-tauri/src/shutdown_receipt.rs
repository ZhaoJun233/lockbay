struct JsonCursor<'a> {
    s: &'a [u8],
    i: usize,
}

impl<'a> JsonCursor<'a> {
    fn ws(&mut self) {
        while self
            .s
            .get(self.i)
            .is_some_and(|b| matches!(b, b' ' | b'\t' | b'\r' | b'\n'))
        {
            self.i += 1;
        }
    }

    fn peek(&self) -> Option<u8> {
        self.s.get(self.i).copied()
    }

    fn eat(&mut self, expected: u8) -> bool {
        if self.peek() == Some(expected) {
            self.i += 1;
            true
        } else {
            false
        }
    }

    fn string(&mut self) -> Option<String> {
        if !self.eat(b'"') {
            return None;
        }
        let start = self.i;
        while let Some(b) = self.peek() {
            if b == b'"' {
                let raw = &self.s[start..self.i];
                self.i += 1;
                return std::str::from_utf8(raw).ok().map(str::to_owned);
            }
            if !(0x20..=0x7e).contains(&b) || b == b'\\' {
                return None;
            }
            self.i += 1;
        }
        None
    }

    fn u32(&mut self) -> Option<u32> {
        let start = self.i;
        while self.peek().is_some_and(|b| b.is_ascii_digit()) {
            self.i += 1;
        }
        let raw = &self.s[start..self.i];
        if raw.len() > 1 && raw[0] == b'0' {
            return None;
        }
        std::str::from_utf8(raw).ok()?.parse::<u32>().ok()
    }

    fn bool(&mut self) -> Option<bool> {
        if self.s[self.i..].starts_with(b"true") {
            self.i += 4;
            Some(true)
        } else if self.s[self.i..].starts_with(b"false") {
            self.i += 5;
            Some(false)
        } else {
            None
        }
    }
}

/// 严格解析 200 JSON 回执：仅接受 accepted==true 且 pid、instance_id 与本次持有 child 匹配。
pub(super) fn parse_shutdown_receipt(body: &str, child_pid: u32, instance_id: &str) -> bool {
    let mut c = JsonCursor {
        s: body.as_bytes(),
        i: 0,
    };
    c.ws();
    if !c.eat(b'{') {
        return false;
    }
    let (mut accepted, mut pid, mut inst) = (None::<bool>, None::<u32>, None::<String>);
    c.ws();
    if c.peek() == Some(b'}') {
        return false;
    }
    loop {
        c.ws();
        let Some(key) = c.string() else {
            return false;
        };
        c.ws();
        if !c.eat(b':') {
            return false;
        }
        c.ws();
        match key.as_str() {
            "accepted" if accepted.is_none() => {
                accepted = c.bool();
                if accepted.is_none() {
                    return false;
                }
            }
            "pid" if pid.is_none() => {
                pid = c.u32();
                if pid.is_none() {
                    return false;
                }
            }
            "instance_id" if inst.is_none() => {
                inst = c.string();
                if inst.is_none() {
                    return false;
                }
            }
            _ => return false,
        }
        c.ws();
        if c.eat(b',') {
            continue;
        }
        if c.eat(b'}') {
            break;
        }
        return false;
    }
    c.ws();
    c.i == c.s.len()
        && accepted == Some(true)
        && pid == Some(child_pid)
        && inst.as_deref() == Some(instance_id)
}
