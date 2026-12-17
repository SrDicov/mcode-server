//! Push-based, zero-alloc SSE byte scanner and OpenAI-chat delta extractor (`#![no_std]`).

use crate::json_scan::{JsonCursor, JsonError, JsonStr};
use crate::{MAX_SSE_EVENT, MAX_SSE_LINE, Usage};

/// Errors produced by `SseScanner` or `scan_chat_chunk`.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum SseError {
    LineTooLong,
    EventTooLarge,
    InvalidUtf8,
    InvalidJson,
    BufferFull,
}

impl From<JsonError> for SseError {
    fn from(e: JsonError) -> Self {
        match e {
            JsonError::BufferFull => SseError::BufferFull,
            JsonError::InvalidUtf8 => SseError::InvalidUtf8,
            _ => SseError::InvalidJson,
        }
    }
}

/// Result of feeding bytes into `SseScanner`.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum SseStep {
    /// Need more bytes; `consumed` bytes of the input slice were processed.
    NeedMore { consumed: usize },
    /// One complete SSE `data` payload of `data_len` bytes was assembled into `data_buf`.
    Event { consumed: usize, data_len: usize },
}

/// Zero-alloc SSE line/event state machine backed by caller-owned scratch slices.
#[derive(Default)]
pub struct SseScanner {
    line_len: usize,
    data_len: usize,
    has_event: bool,
    skip_lf: bool,
}

impl SseScanner {
    /// Creates an empty scanner ready at offset 0.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            line_len: 0,
            data_len: 0,
            has_event: false,
            skip_lf: false,
        }
    }

    /// Resets per-event accumulators after an `Event` has been consumed by the caller.
    pub fn clear_event(&mut self) {
        self.data_len = 0;
        self.has_event = false;
    }

    /// Feeds `input` bytes into `line_buf` and `data_buf` until one SSE event completes or `input` empties.
    pub fn feed(
        &mut self,
        input: &[u8],
        line_buf: &mut [u8],
        data_buf: &mut [u8],
    ) -> Result<SseStep, SseError> {
        let mut i = 0usize;
        while i < input.len() {
            let b = input[i];
            i += 1;
            if self.skip_lf {
                self.skip_lf = false;
                if b == b'\n' {
                    continue;
                }
            }
            match b {
                b'\r' => {
                    self.skip_lf = true;
                    if let Some(data_len) = self.finish_line(line_buf, data_buf)? {
                        return Ok(SseStep::Event {
                            consumed: i,
                            data_len,
                        });
                    }
                }
                b'\n' => {
                    if let Some(data_len) = self.finish_line(line_buf, data_buf)? {
                        return Ok(SseStep::Event {
                            consumed: i,
                            data_len,
                        });
                    }
                }
                _ => {
                    if self.line_len >= MAX_SSE_LINE {
                        return Err(SseError::LineTooLong);
                    }
                    let slot = line_buf
                        .get_mut(self.line_len)
                        .ok_or(SseError::BufferFull)?;
                    *slot = b;
                    self.line_len += 1;
                }
            }
        }
        Ok(SseStep::NeedMore { consumed: i })
    }

    fn finish_line(
        &mut self,
        line_buf: &[u8],
        data_buf: &mut [u8],
    ) -> Result<Option<usize>, SseError> {
        let mut line = &line_buf[..self.line_len];
        self.line_len = 0;

        if line.starts_with(&[0xEF, 0xBB, 0xBF]) {
            line = &line[3..];
        }
        if line.is_empty() {
            if self.data_len == 0 && !self.has_event {
                return Ok(None);
            }
            if self.data_len > 0 && data_buf[self.data_len - 1] == b'\n' {
                self.data_len -= 1;
            }
            let data_len = self.data_len;
            self.clear_event();
            if core::str::from_utf8(&data_buf[..data_len]).is_err() {
                return Err(SseError::InvalidUtf8);
            }
            return Ok(Some(data_len));
        }
        if line[0] == b':' {
            return Ok(None);
        }
        let (field, mut value) = match line.iter().position(|&b| b == b':') {
            Some(pos) => (&line[..pos], &line[pos + 1..]),
            None => (line, &line[line.len()..]),
        };
        if value.first() == Some(&b' ') {
            value = &value[1..];
        }
        if field == b"data" {
            let need = self
                .data_len
                .checked_add(value.len() + 1)
                .ok_or(SseError::EventTooLarge)?;
            if need > MAX_SSE_EVENT {
                return Err(SseError::EventTooLarge);
            }
            let dst = data_buf
                .get_mut(self.data_len..need)
                .ok_or(SseError::BufferFull)?;
            dst[..value.len()].copy_from_slice(value);
            dst[value.len()] = b'\n';
            self.data_len = need;
        } else if field == b"event" {
            if value.len() > MAX_SSE_EVENT {
                return Err(SseError::EventTooLarge);
            }
            self.has_event = true;
        }
        Ok(None)
    }
}

/// Zero-alloc delta event emitted while scanning one OpenAI-compatible SSE `data` JSON object.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum ChatDelta<'a> {
    Done,
    Reasoning(JsonStr<'a>),
    Content(JsonStr<'a>),
    ToolCall {
        index: u32,
        id: Option<JsonStr<'a>>,
        name: Option<JsonStr<'a>>,
        arguments: Option<JsonStr<'a>>,
    },
    FinishReason(JsonStr<'a>),
    Usage(Usage),
    Error {
        message: Option<JsonStr<'a>>,
        kind: Option<JsonStr<'a>>,
    },
}

/// Scans one SSE `data` payload (`b"[DONE]"` or JSON object) without heap allocation.
pub fn scan_chat_chunk<'a>(
    data: &'a [u8],
    mut emit: impl FnMut(ChatDelta<'a>),
) -> Result<(), SseError> {
    if data == b"[DONE]" {
        emit(ChatDelta::Done);
        return Ok(());
    }
    let mut cur = JsonCursor::new(data);
    cur.for_each_object_field(|key, c| match key {
        "error" => {
            if c.try_null() {
                return Ok(());
            }
            let mut msg = None;
            let mut kind = None;
            c.for_each_object_field(|ek, ec| match ek {
                "message" => {
                    msg = ec.next_opt_str()?;
                    Ok(())
                }
                "type" => {
                    kind = ec.next_opt_str()?;
                    Ok(())
                }
                _ => ec.skip_value(),
            })?;
            emit(ChatDelta::Error { message: msg, kind });
            Ok(())
        }
        "choices" => {
            if c.try_null() {
                return Ok(());
            }
            c.for_each_array_elem(|_, cc| {
                cc.for_each_object_field(|ck, cv| match ck {
                    "delta" => {
                        if cv.try_null() {
                            return Ok(());
                        }
                        cv.for_each_object_field(|dk, dv| match dk {
                            "reasoning_content" => {
                                if let Some(s) = dv.next_opt_str()? {
                                    emit(ChatDelta::Reasoning(s));
                                }
                                Ok(())
                            }
                            "content" => {
                                if let Some(s) = dv.next_opt_str()? {
                                    emit(ChatDelta::Content(s));
                                }
                                Ok(())
                            }
                            "tool_calls" => {
                                if dv.try_null() {
                                    return Ok(());
                                }
                                dv.for_each_array_elem(|_, tc| {
                                    let mut index = 0u32;
                                    let mut id = None;
                                    let mut name = None;
                                    let mut arguments = None;
                                    tc.for_each_object_field(|tk, tv| match tk {
                                        "index" => {
                                            index = tv.next_u32()?;
                                            Ok(())
                                        }
                                        "id" => {
                                            id = tv.next_opt_str()?;
                                            Ok(())
                                        }
                                        "function" => {
                                            if tv.try_null() {
                                                return Ok(());
                                            }
                                            tv.for_each_object_field(|fk, fv| match fk {
                                                "name" => {
                                                    name = fv.next_opt_str()?;
                                                    Ok(())
                                                }
                                                "arguments" => {
                                                    arguments = fv.next_opt_str()?;
                                                    Ok(())
                                                }
                                                _ => fv.skip_value(),
                                            })
                                        }
                                        _ => tv.skip_value(),
                                    })?;
                                    emit(ChatDelta::ToolCall {
                                        index,
                                        id,
                                        name,
                                        arguments,
                                    });
                                    Ok(())
                                })
                            }
                            _ => dv.skip_value(),
                        })
                    }
                    "finish_reason" => {
                        if let Some(s) = cv.next_opt_str()? {
                            emit(ChatDelta::FinishReason(s));
                        }
                        Ok(())
                    }
                    _ => cv.skip_value(),
                })
            })
        }
        "usage" => {
            if c.try_null() {
                return Ok(());
            }
            let mut prompt_tokens = 0u32;
            let mut completion_tokens = 0u32;
            let mut hit_ds = 0u32;
            let mut miss_ds = 0u32;
            let mut cached_oai = 0u32;
            let mut reasoning_tokens = 0u32;
            c.for_each_object_field(|uk, uv| match uk {
                "prompt_tokens" => {
                    prompt_tokens = uv.next_u32()?;
                    Ok(())
                }
                "completion_tokens" => {
                    completion_tokens = uv.next_u32()?;
                    Ok(())
                }
                "prompt_cache_hit_tokens" => {
                    hit_ds = uv.next_u32()?;
                    Ok(())
                }
                "prompt_cache_miss_tokens" => {
                    miss_ds = uv.next_u32()?;
                    Ok(())
                }
                "prompt_tokens_details" => {
                    if uv.try_null() {
                        return Ok(());
                    }
                    uv.for_each_object_field(|pk, pv| match pk {
                        "cached_tokens" => {
                            cached_oai = pv.next_u32()?;
                            Ok(())
                        }
                        _ => pv.skip_value(),
                    })
                }
                "completion_tokens_details" => {
                    if uv.try_null() {
                        return Ok(());
                    }
                    uv.for_each_object_field(|pk, pv| match pk {
                        "reasoning_tokens" => {
                            reasoning_tokens = pv.next_u32()?;
                            Ok(())
                        }
                        _ => pv.skip_value(),
                    })
                }
                _ => uv.skip_value(),
            })?;
            let cache_hit = hit_ds.max(cached_oai);
            let cache_miss = if miss_ds > 0 {
                miss_ds
            } else if cache_hit > 0 {
                prompt_tokens.saturating_sub(cache_hit)
            } else {
                0
            };
            emit(ChatDelta::Usage(Usage {
                prompt_tokens,
                completion_tokens,
                reasoning_tokens,
                cache_hit,
                cache_miss,
            }));
            Ok(())
        }
        _ => c.skip_value(),
    })?;
    cur.expect_eof()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::string::String;
    use std::vec::Vec;
    use tear_pbt::prelude::*;

    #[test]
    fn sse_scanner_handles_split_bom_comments_and_crlf() {
        let stream =
            b"\xEF\xBB\xBF: ping\r\nevent: message\r\ndata: {\"a\":1}\r\n\r\ndata: [DONE]\n\n";
        let mut scanner = SseScanner::new();
        let mut line_buf = [0u8; 4096];
        let mut data_buf = [0u8; 4096];
        let mut events: Vec<Vec<u8>> = Vec::new();
        let mut pos = 0;
        while pos < stream.len() {
            let end = (pos + 3).min(stream.len());
            let mut slice = &stream[pos..end];
            while !slice.is_empty() {
                match scanner.feed(slice, &mut line_buf, &mut data_buf).unwrap() {
                    SseStep::NeedMore { consumed } => slice = &slice[consumed..],
                    SseStep::Event { consumed, data_len } => {
                        events.push(data_buf[..data_len].to_vec());
                        slice = &slice[consumed..];
                    }
                }
            }
            pos = end;
        }
        assert_eq!(events, [b"{\"a\":1}".to_vec(), b"[DONE]".to_vec()]);
    }

    #[test]
    fn chat_chunk_scanner_extracts_content_reasoning_tools_and_usage() {
        let payload = br#"{"choices":[{"delta":{"reasoning_content":"think","content":"hi\n\"world\" \uD83D\uDE00","tool_calls":[{"index":0,"id":"c1","function":{"name":"bash","arguments":"{\"cmd\":\"ls\"}"}}]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":100,"completion_tokens":20,"prompt_cache_hit_tokens":80,"completion_tokens_details":{"reasoning_tokens":5}}}"#;
        let mut seen_reasoning = String::new();
        let mut seen_content = String::new();
        let mut seen_tool = None;
        let mut seen_finish = String::new();
        let mut seen_usage = None;
        let mut scratch = [0u8; 256];

        scan_chat_chunk(payload, |d| match d {
            ChatDelta::Reasoning(s) => {
                seen_reasoning.push_str(s.unescape_into(&mut scratch).unwrap());
            }
            ChatDelta::Content(s) => {
                seen_content.push_str(s.unescape_into(&mut scratch).unwrap());
            }
            ChatDelta::ToolCall {
                index,
                id,
                name,
                arguments,
            } => {
                seen_tool = Some((
                    index,
                    id.unwrap().unescape_into(&mut scratch).unwrap().into(),
                    name.unwrap().unescape_into(&mut scratch).unwrap().into(),
                    arguments
                        .unwrap()
                        .unescape_into(&mut scratch)
                        .unwrap()
                        .into(),
                ));
            }
            ChatDelta::FinishReason(s) => {
                seen_finish.push_str(s.unescape_into(&mut scratch).unwrap());
            }
            ChatDelta::Usage(u) => seen_usage = Some(u),
            ChatDelta::Done | ChatDelta::Error { .. } => {}
        })
        .unwrap();

        assert_eq!(seen_reasoning, "think");
        assert_eq!(seen_content, "hi\n\"world\" 😀");
        assert_eq!(
            seen_tool,
            Some((
                0u32,
                String::from("c1"),
                String::from("bash"),
                String::from("{\"cmd\":\"ls\"}")
            ))
        );
        assert_eq!(seen_finish, "tool_calls");
        assert_eq!(
            seen_usage,
            Some(Usage {
                prompt_tokens: 100,
                completion_tokens: 20,
                reasoning_tokens: 5,
                cache_hit: 80,
                cache_miss: 20,
            })
        );
    }

    #[tear_pbt::test]
    fn sse_scanner_is_invariant_to_arbitrary_chunk_splits(
        _cx: &mut PropCx,
        lines: Vec<String>,
        splits: Vec<u8>,
    ) {
        let mut raw = Vec::new();
        let mut expected = Vec::new();
        for l in &lines {
            let clean: String = l
                .chars()
                .filter(|c| !matches!(c, '\r' | '\n' | '\0'))
                .take(128)
                .collect();
            if clean.is_empty() {
                continue;
            }
            raw.extend_from_slice(b"data: ");
            raw.extend_from_slice(clean.as_bytes());
            raw.extend_from_slice(b"\n\n");
            expected.push(clean.into_bytes());
        }

        let mut scanner = SseScanner::new();
        let mut line_buf = [0u8; 4096];
        let mut data_buf = [0u8; 8192];
        let mut got = Vec::new();
        let mut pos = 0usize;
        let mut split_idx = 0usize;
        while pos < raw.len() {
            let step = if splits.is_empty() {
                1
            } else {
                (splits[split_idx % splits.len()] as usize % 19) + 1
            };
            split_idx += 1;
            let end = (pos + step).min(raw.len());
            let mut slice = &raw[pos..end];
            while !slice.is_empty() {
                match scanner.feed(slice, &mut line_buf, &mut data_buf).unwrap() {
                    SseStep::NeedMore { consumed } => slice = &slice[consumed..],
                    SseStep::Event { consumed, data_len } => {
                        got.push(data_buf[..data_len].to_vec());
                        slice = &slice[consumed..];
                    }
                }
            }
            pos = end;
        }
        prop_assert_eq!(got, expected);
    }

    #[test]
    fn chat_chunk_handles_empty_content_and_empty_reasoning() {
        let payload = br#"{"choices":[{"delta":{"reasoning_content":"","content":""}}]}"#;
        let mut deltas = 0usize;
        scan_chat_chunk(payload, |d| match d {
            ChatDelta::Reasoning(s) | ChatDelta::Content(s) => {
                assert!(s.raw.is_empty());
                deltas += 1;
            }
            _ => {}
        })
        .unwrap();
        assert_eq!(deltas, 2);
    }

    #[test]
    #[ignore = "heavy 1M-iteration SSE split fuzz check; run with --ignored"]
    fn fuzz_sse_split_1m() {
        let payload = br#"data: {"choices":[{"delta":{"content":"ok"}}]}

data: [DONE]

"#;
        let mut scanner = SseScanner::new();
        let mut line_buf = [0u8; 512];
        let mut data_buf = [0u8; 512];
        let mut rng = 0xD1B5_4A32_D192_ED03u64;
        for _ in 0..1_000_000u64 {
            let mut pos = 0usize;
            let mut ev_count = 0usize;
            while pos < payload.len() {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                let step = ((rng as usize) % 13) + 1;
                let end = (pos + step).min(payload.len());
                let mut slice = &payload[pos..end];
                while !slice.is_empty() {
                    match scanner.feed(slice, &mut line_buf, &mut data_buf).unwrap() {
                        SseStep::NeedMore { consumed } => slice = &slice[consumed..],
                        SseStep::Event { consumed, data_len } => {
                            let _ = scan_chat_chunk(&data_buf[..data_len], |_| {});
                            ev_count += 1;
                            slice = &slice[consumed..];
                        }
                    }
                }
                pos = end;
            }
            assert_eq!(ev_count, 2);
        }
    }
}
