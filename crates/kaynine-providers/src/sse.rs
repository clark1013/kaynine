//! Incremental Server-Sent Events parser.
//!
//! Feed arbitrary byte chunks; the parser buffers partial UTF-8 sequences and
//! emits completed frames (`ServerEvent`) once a blank line terminates them.

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServerEvent {
    pub event: Option<String>,
    pub data: String,
}

#[derive(Debug, Default)]
pub struct SseParser {
    buffer: String,
    pending_bytes: Vec<u8>,
    /// Accumulates fields of the frame currently being parsed.
    event: Option<String>,
    data_lines: Vec<String>,
}

impl SseParser {
    pub fn new() -> Self {
        Self::default()
    }

    /// Feed a byte chunk, returning any completed frames.
    ///
    /// Incomplete multi-byte UTF-8 sequences at the chunk boundary are kept in
    /// `pending_bytes` until the next feed supplies the remaining bytes.
    pub fn feed(&mut self, bytes: &[u8]) -> Vec<ServerEvent> {
        if !self.pending_bytes.is_empty() {
            let mut combined = std::mem::take(&mut self.pending_bytes);
            combined.extend_from_slice(bytes);
            let combined = combined;
            if let Some((complete, rest)) = split_complete_utf8(&combined) {
                self.append_str(&complete);
                self.pending_bytes = rest;
            } else {
                self.pending_bytes = combined;
                return Vec::new();
            }
        } else if let Some((complete, rest)) = split_complete_utf8(bytes) {
            self.append_str(&complete);
            self.pending_bytes = rest;
        } else {
            // Entire chunk is an incomplete multi-byte prefix.
            self.pending_bytes = bytes.to_vec();
            return Vec::new();
        }
        self.drain_events()
    }

    fn append_str(&mut self, s: &str) {
        self.buffer.push_str(s);
    }

    fn drain_events(&mut self) -> Vec<ServerEvent> {
        let mut out = Vec::new();
        while let Some(idx) = self.buffer.find('\n') {
            let mut line_end = idx;
            if idx > 0 && self.buffer.as_bytes()[idx - 1] == b'\r' {
                line_end -= 1;
            }
            let consumed = idx + 1;
            let line: String = self.buffer[..line_end].to_string();
            self.buffer.drain(..consumed);
            self.process_line(&line, &mut out);
        }
        out
    }

    fn process_line(&mut self, line: &str, out: &mut Vec<ServerEvent>) {
        if line.is_empty() {
            // Blank line: complete the frame.
            if self.event.is_some() || !self.data_lines.is_empty() {
                out.push(ServerEvent {
                    event: self.event.take(),
                    data: self.data_lines.join("\n"),
                });
            }
            self.data_lines.clear();
            return;
        }
        if line.starts_with(':') {
            return; // comment
        }
        let (field, value) = match line.find(':') {
            Some(idx) => {
                let value = &line[idx + 1..];
                (&line[..idx], value.strip_prefix(' ').unwrap_or(value))
            }
            None => (line, ""),
        };
        match field {
            "event" => self.event = Some(value.to_string()),
            "data" => self.data_lines.push(value.to_string()),
            _ => {}
        }
    }

    /// Flush a trailing frame that was not terminated by a blank line.
    pub fn finish(&mut self) -> Vec<ServerEvent> {
        let mut out = Vec::new();
        if !self.pending_bytes.is_empty() {
            let pending = String::from_utf8_lossy(&self.pending_bytes).to_string();
            self.pending_bytes.clear();
            self.append_str(&pending);
        }
        let rest = std::mem::take(&mut self.buffer);
        if !rest.is_empty() {
            self.process_line(&rest, &mut out);
        }
        if self.event.is_some() || !self.data_lines.is_empty() {
            out.push(ServerEvent {
                event: self.event.take(),
                data: self.data_lines.join("\n"),
            });
            self.data_lines.clear();
        }
        out
    }
}

/// Split a byte slice into (complete UTF-8 text, incomplete trailing bytes).
/// Returns None when the chunk contains no complete character.
fn split_complete_utf8(bytes: &[u8]) -> Option<(String, Vec<u8>)> {
    if bytes.is_empty() {
        return None;
    }
    match std::str::from_utf8(bytes) {
        Ok(s) => Some((s.to_string(), Vec::new())),
        Err(e) => {
            let valid = e.valid_up_to();
            if e.error_len().is_some() {
                // Malformed byte: salvage everything with replacement chars.
                Some((String::from_utf8_lossy(bytes).into_owned(), Vec::new()))
            } else {
                // Truncated multi-byte sequence at the chunk boundary.
                if valid == 0 {
                    None
                } else {
                    Some((
                        std::str::from_utf8(&bytes[..valid])
                            .unwrap_or_default()
                            .to_string(),
                        bytes[valid..].to_vec(),
                    ))
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn collect(parser: &mut SseParser, doc: &str) -> Vec<ServerEvent> {
        let mut events = parser.feed(doc.as_bytes());
        events.extend(parser.finish());
        events
    }

    #[test]
    fn single_byte_feeding_multi_event_document() {
        let doc = "event: a\ndata: 1\n\nevent: b\ndata: 2\n\n";
        let mut parser = SseParser::new();
        let mut events = Vec::new();
        for b in doc.bytes() {
            events.extend(parser.feed(&[b]));
        }
        events.extend(parser.finish());
        assert_eq!(
            events,
            vec![
                ServerEvent {
                    event: Some("a".into()),
                    data: "1".into()
                },
                ServerEvent {
                    event: Some("b".into()),
                    data: "2".into()
                },
            ]
        );
    }

    #[test]
    fn multi_line_data_joined_with_newline() {
        let mut parser = SseParser::new();
        let events = collect(&mut parser, "data: line1\ndata: line2\n\n");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].data, "line1\nline2");
        assert_eq!(events[0].event, None);
    }

    #[test]
    fn crlf_line_endings() {
        let mut parser = SseParser::new();
        let events = collect(&mut parser, "event: x\r\ndata: y\r\n\r\n");
        assert_eq!(
            events,
            vec![ServerEvent {
                event: Some("x".into()),
                data: "y".into()
            }]
        );
    }

    #[test]
    fn comment_lines_ignored() {
        let mut parser = SseParser::new();
        let events = collect(&mut parser, ": keep-alive\ndata: z\n: another\n\n");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].data, "z");
    }

    #[test]
    fn split_multi_byte_utf8_across_feeds() {
        // 中 = E4 B8 AD
        let mut parser = SseParser::new();
        let mut events = parser.feed(b"data: a");
        assert!(events.is_empty());
        events.extend(parser.feed(&[0xE4]));
        assert!(events.is_empty());
        events.extend(parser.feed(&[0xB8]));
        assert!(events.is_empty());
        events.extend(parser.feed(&[0xAD, b'\n', b'\n']));
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].data, "a中");
    }

    #[test]
    fn finish_flushes_frame_without_trailing_blank_line() {
        let mut parser = SseParser::new();
        let events = parser.feed(b"event: done\ndata: tail");
        assert!(events.is_empty());
        let events = parser.finish();
        assert_eq!(
            events,
            vec![ServerEvent {
                event: Some("done".into()),
                data: "tail".into()
            }]
        );
    }

    #[test]
    fn strips_single_leading_space_only() {
        let mut parser = SseParser::new();
        let events = collect(&mut parser, "data:  two spaces\n\n");
        assert_eq!(events[0].data, " two spaces");
    }
}
