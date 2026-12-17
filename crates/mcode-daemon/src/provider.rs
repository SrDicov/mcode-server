//! OpenAI-compatible HTTP/SSE turn driver built on `mcode-core::sse` (`IoSlot` zero-alloc scan)
//! and `tls::UpstreamTransport`. Tool calls are assembled into `TurnStep::ToolCalls` for sandboxed execution in `reactor.rs`.

use std::path::Path;
use std::time::Instant;

use mcode_core::json_scan::JsonStr;
use mcode_core::mcd::ErrorCode;
use mcode_core::model_caps::{mime_modality, model_caps};
use mcode_core::sse::{ChatDelta, SseScanner, SseStep, scan_chat_chunk};
use mcode_core::{MAX_TURN_BUF, Retry, Usage, retry_decision};
use serde::Serialize;

use crate::error::{Error, Result};
use crate::media::{MediaKind, MediaStore, extract_text};
use crate::memory::IoSlot;
use crate::session::{ToolCallMsg, TranscriptMsg};
use crate::tls::{
    BaseUrl, BodyDecoder, LazyTlsConfig, UpstreamTransport, connect_tcp_nonblocking, take_so_error,
    try_parse_http_head,
};

#[derive(Serialize)]
struct WireFunction<'a> {
    name: &'a str,
    arguments: &'a str,
}

#[derive(Serialize)]
struct WireToolCall<'a> {
    id: &'a str,
    #[serde(rename = "type")]
    kind: &'static str,
    function: WireFunction<'a>,
}

#[derive(Serialize)]
#[serde(untagged)]
enum WireContent<'a> {
    Text(&'a str),
    Parts(Vec<WirePart>),
}

#[derive(Serialize)]
struct WireImageUrl {
    url: String,
}

#[derive(Serialize)]
struct WireInputAudio {
    data: String,
    format: String,
}

#[derive(Serialize)]
#[serde(tag = "type")]
enum WirePart {
    #[serde(rename = "text")]
    Text { text: String },
    #[serde(rename = "image_url")]
    ImageUrl { image_url: WireImageUrl },
    #[serde(rename = "input_audio")]
    InputAudio { input_audio: WireInputAudio },
}

#[derive(Serialize)]
struct WireMessage<'a> {
    role: &'a str,
    content: WireContent<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tool_calls: Option<Vec<WireToolCall<'a>>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tool_call_id: Option<&'a str>,
}

fn base64_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = chunk.get(1).copied().map_or(0, u32::from);
        let b2 = chunk.get(2).copied().map_or(0, u32::from);
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 63) as usize] as char);
        out.push(TABLE[((n >> 12) & 63) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[((n >> 6) & 63) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(n & 63) as usize] as char
        } else {
            '='
        });
    }
    out
}

fn audio_format(mime: &str) -> Option<&'static str> {
    match mime {
        "audio/wav" => Some("wav"),
        "audio/mpeg" => Some("mp3"),
        "audio/ogg" => Some("ogg"),
        "audio/flac" => Some("flac"),
        _ => None,
    }
}

fn user_parts(
    m: &TranscriptMsg,
    model: &str,
    mut media: Option<&mut MediaStore>,
    workdir: &Path,
) -> Result<Vec<WirePart>> {
    let mut parts = Vec::with_capacity(1 + m.media.len());
    if !m.content.is_empty() {
        parts.push(WirePart::Text {
            text: m.content.clone(),
        });
    }
    let caps = model_caps(model);
    for mr in &m.media {
        let modality = mime_modality(&mr.mime).unwrap_or("unsupported");
        let supported = caps.input.contains(&modality);
        let label = mr.name.as_deref().unwrap_or("attachment");
        if !supported {
            parts.push(WirePart::Text {
                text: format!(
                    "[Attachment {label} ({}) omitted: model {model} does not support {modality} input]",
                    mr.mime
                ),
            });
            continue;
        }
        let Some(store) = media.as_deref_mut() else {
            parts.push(WirePart::Text {
                text: format!("[Attachment {label} ({}) unavailable]", mr.mime),
            });
            continue;
        };
        let fetched = match store.fetch(mr.id) {
            Ok(v) => Some(v),
            Err(e) if e.code() == ErrorCode::NotFound => None,
            Err(e) => return Err(e),
        };
        let Some((bytes, meta)) = fetched else {
            parts.push(WirePart::Text {
                text: format!("[Attachment {label} ({}) expired or unavailable]", mr.mime),
            });
            continue;
        };
        if modality == "image" {
            let url = format!("data:{};base64,{}", meta.mime, base64_encode(&bytes));
            parts.push(WirePart::ImageUrl {
                image_url: WireImageUrl { url },
            });
        } else if modality == "audio" {
            let Some(format) = audio_format(meta.mime) else {
                parts.push(WirePart::Text {
                    text: format!(
                        "[Attachment {label} ({}): unsupported audio format]",
                        meta.mime
                    ),
                });
                continue;
            };
            parts.push(WirePart::InputAudio {
                input_audio: WireInputAudio {
                    data: base64_encode(&bytes),
                    format: format.to_string(),
                },
            });
        } else if modality == "pdf" {
            let text = extract_text(MediaKind::Pdf, &bytes, workdir)?;
            let body = if text.trim().is_empty() {
                format!("[Attached PDF {label}: no extractable text]")
            } else {
                format!("[Attached PDF {label}]\n{text}")
            };
            parts.push(WirePart::Text { text: body });
        } else {
            parts.push(WirePart::Text {
                text: format!("[Attachment {label} ({}) unavailable]", meta.mime),
            });
        }
    }
    Ok(parts)
}

fn messages_to_json(
    model: &str,
    history: &[TranscriptMsg],
    extra: Option<&TranscriptMsg>,
    mut media: Option<&mut MediaStore>,
    workdir: &Path,
) -> Result<Vec<u8>> {
    let iter = history.iter().chain(extra);
    let mut messages = Vec::with_capacity(history.len() + usize::from(extra.is_some()));
    for m in iter {
        let tool_calls = if m.tool_calls.is_empty() {
            None
        } else {
            Some(
                m.tool_calls
                    .iter()
                    .map(|tc| WireToolCall {
                        id: &tc.id,
                        kind: "function",
                        function: WireFunction {
                            name: &tc.name,
                            arguments: &tc.arguments,
                        },
                    })
                    .collect(),
            )
        };
        let content = if m.role == mcode_core::Role::User && !m.media.is_empty() {
            WireContent::Parts(user_parts(m, model, media.as_deref_mut(), workdir)?)
        } else {
            WireContent::Text(&m.content)
        };
        messages.push(WireMessage {
            role: m.role.as_str(),
            content,
            tool_calls,
            tool_call_id: m.tool_call_id.as_deref(),
        });
    }
    Ok(serde_json::to_vec(&messages)?)
}

/// Serializes the JSON body for `/chat/completions`, intentionally omitting any prior
/// `reasoning_content` so prompt prefixes stay byte-identical across turns.
#[cfg(test)]
pub fn build_chat_json_body(model: &str, history: &[TranscriptMsg]) -> Result<Vec<u8>> {
    build_chat_json_body_with_media(model, history, None, None, None, Path::new("."), None)
}

/// Builds the JSON body, optionally appending `extra` (the not-yet-persisted user
/// message) and resolving persisted media attachments through `media`.
#[allow(clippy::too_many_arguments)]
pub fn build_chat_json_body_with_media(
    model: &str,
    history: &[TranscriptMsg],
    extra: Option<&TranscriptMsg>,
    tools_json: Option<&[u8]>,
    media: Option<&mut MediaStore>,
    workdir: &Path,
    effort: Option<&str>,
) -> Result<Vec<u8>> {
    let msgs = messages_to_json(model, history, extra, media, workdir)?;
    let model_json = serde_json::to_vec(model)?;
    let mut out = Vec::with_capacity(msgs.len() + model_json.len() + 512);
    out.extend_from_slice(b"{\"model\":");
    out.extend_from_slice(&model_json);
    out.extend_from_slice(b",\"messages\":");
    out.extend_from_slice(&msgs);
    if let Some(effort) = effort.filter(|e| !e.is_empty())
        && mcode_core::model_caps::model_spec(model).is_some_and(|s| s.supports_reasoning)
    {
        let effort_json = serde_json::to_vec(effort)?;
        out.extend_from_slice(b",\"reasoning_effort\":");
        out.extend_from_slice(&effort_json);
    }
    if let Some(tools) = tools_json {
        out.extend_from_slice(b",\"tools\":");
        out.extend_from_slice(tools);
    }
    out.extend_from_slice(b",\"stream\":true,\"stream_options\":{\"include_usage\":true}}");
    Ok(out)
}

/// Builds the full HTTP/1.1 `POST` request with media attachment resolution.
#[allow(clippy::too_many_arguments)]
pub fn build_chat_http_request_with_media(
    base: &BaseUrl,
    api_key: Option<&str>,
    model: &str,
    history: &[TranscriptMsg],
    extra: Option<&TranscriptMsg>,
    tools_json: Option<&[u8]>,
    media: Option<&mut MediaStore>,
    workdir: &Path,
    effort: Option<&str>,
) -> Result<Vec<u8>> {
    let body =
        build_chat_json_body_with_media(model, history, extra, tools_json, media, workdir, effort)?;
    let mut head = format!(
        "POST {} HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\nAccept: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n",
        base.chat_path(),
        base.host_header(),
        body.len(),
    );
    if let Some(k) = api_key
        && !k.is_empty()
    {
        head.push_str("Authorization: Bearer ");
        head.push_str(k);
        head.push_str("\r\n");
    }
    head.push_str("\r\n");
    let mut out = head.into_bytes();
    out.extend_from_slice(&body);
    Ok(out)
}

/// Lifecycle state of one upstream turn request.
#[derive(Debug)]
pub enum UpstreamPhase {
    Connecting,
    StreamingHead,
    StreamingBody,
    RetryWait(Instant),
}

/// Progress outcome emitted when stepping a turn's upstream transport or retry timer.
#[derive(Debug, PartialEq, Eq)]
pub enum TurnStep {
    Pending {
        re_register_fd: bool,
        close_old_fd: bool,
    },
    RetryScheduled {
        close_old_fd: bool,
    },
    Done {
        finish_reason: Option<String>,
        usage: Usage,
        elapsed_ms: u64,
    },
    Failed {
        code: ErrorCode,
        message: String,
        finish_reason: Option<String>,
        usage: Usage,
    },
    ToolCalls {
        calls: Vec<ToolCallMsg>,
        content: String,
        finish_reason: Option<String>,
        usage: Usage,
    },
}

#[derive(Clone, Debug, Default)]
struct ToolCallAcc {
    id: String,
    name: String,
    arguments: String,
}

fn json_str_owned(s: JsonStr<'_>, stage: &mut [u8]) -> String {
    if let Some(v) = s.as_unescaped_str() {
        return v.to_string();
    }
    match s.unescape_into(stage) {
        Ok(v) => v.to_string(),
        Err(_) => {
            let mut big = vec![0u8; s.raw.len() * 2 + 16];
            s.unescape_into(&mut big).unwrap_or("").to_string()
        }
    }
}

/// Active upstream HTTP/SSE execution owning one `80 KiB` `IoSlot`.
pub struct TurnDriver {
    pub turn_id: u64,
    pub session_id: u64,
    pub base: BaseUrl,
    pub request_bytes: Vec<u8>,
    pub slot: Option<IoSlot>,
    pub transport: Option<UpstreamTransport>,
    stale_transport: Option<UpstreamTransport>,
    pub phase: UpstreamPhase,
    head_buf: Vec<u8>,
    decoder: Option<BodyDecoder>,
    scanner: SseScanner,
    pub reasoning_buf: Vec<u8>,
    pub content_buf: Vec<u8>,
    /// Offset in `content_buf` where this upstream request's content starts.
    pub content_start: usize,
    tool_calls: Vec<ToolCallAcc>,
    pub seq: u64,
    pub usage: Usage,
    pub finish_reason: Option<String>,
    pub before_first_delta: bool,
    pub attempt: u8,
    pub started_at: Instant,
}

impl TurnDriver {
    /// Initializes a turn driver ready to begin TCP connect inside the reactor.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        turn_id: u64,
        session_id: u64,
        base: BaseUrl,
        request_bytes: Vec<u8>,
        slot: IoSlot,
    ) -> Self {
        Self {
            turn_id,
            session_id,
            base,
            request_bytes,
            slot: Some(slot),
            transport: None,
            stale_transport: None,
            phase: UpstreamPhase::Connecting,
            head_buf: Vec::new(),
            decoder: None,
            scanner: SseScanner::new(),
            reasoning_buf: Vec::new(),
            content_buf: Vec::new(),
            content_start: 0,
            tool_calls: Vec::new(),
            seq: 0,
            usage: Usage::default(),
            finish_reason: None,
            before_first_delta: true,
            attempt: 0,
            started_at: Instant::now(),
        }
    }

    /// Takes ownership of the `IoSlot` back into `IoSlotPool` on turn termination.
    pub fn take_slot(&mut self) -> Option<IoSlot> {
        self.slot.take()
    }

    /// Returns any closed-out stale transport fd so the reactor can `EPOLL_CTL_DEL` before `close(2)`.
    pub fn take_stale_transport(&mut self) -> Option<UpstreamTransport> {
        self.stale_transport.take()
    }

    /// Opens non-blocking TCP + optional lazy TLS connection. Call on start and after backoff timers.
    pub fn start_connect(&mut self, tls_cfg: &mut LazyTlsConfig) -> TurnStep {
        self.head_buf.clear();
        self.decoder = None;
        self.scanner = SseScanner::new();
        match connect_tcp_nonblocking(&self.base.host, self.base.port) {
            Ok((stream, connected)) => {
                match UpstreamTransport::new(
                    stream,
                    &self.base,
                    tls_cfg,
                    self.request_bytes.clone(),
                ) {
                    Ok(mut tr) => {
                        if connected && let Err(e) = tr.drive_write() {
                            return self.schedule_retry_or_fail(None, None, &e.to_string(), false);
                        }
                        self.phase = if connected {
                            UpstreamPhase::StreamingHead
                        } else {
                            UpstreamPhase::Connecting
                        };
                        self.transport = Some(tr);
                        TurnStep::Pending {
                            re_register_fd: true,
                            close_old_fd: false,
                        }
                    }
                    Err(e) => self.schedule_retry_or_fail(None, None, &e.to_string(), false),
                }
            }
            Err(e) => self.schedule_retry_or_fail(None, None, &e.to_string(), false),
        }
    }

    /// Advances timer if waiting in backoff; returns `Some(step)` if ready to reconnect or fail.
    pub fn poll_timer(&mut self, now: Instant, tls_cfg: &mut LazyTlsConfig) -> Option<TurnStep> {
        if let UpstreamPhase::RetryWait(deadline) = self.phase
            && now >= deadline
        {
            return Some(self.start_connect(tls_cfg));
        }
        None
    }

    #[must_use]
    pub fn retry_deadline(&self) -> Option<Instant> {
        match self.phase {
            UpstreamPhase::RetryWait(t) => Some(t),
            _ => None,
        }
    }

    /// Drives socket readability/writability from epoll events.
    pub fn on_socket_event(&mut self, readable: bool, writable: bool) -> TurnStep {
        if matches!(self.phase, UpstreamPhase::Connecting) && (writable || readable) {
            let Some(tr) = &self.transport else {
                return self.schedule_retry_or_fail(None, None, "missing socket", true);
            };
            if let Err(e) = take_so_error(tr.fd()) {
                return self.schedule_retry_or_fail(
                    None,
                    None,
                    &format!("connect failed: {e}"),
                    true,
                );
            }
            self.phase = UpstreamPhase::StreamingHead;
        }

        if writable || readable {
            let write_res = match &mut self.transport {
                Some(tr) => tr.drive_write(),
                None => {
                    return TurnStep::Pending {
                        re_register_fd: false,
                        close_old_fd: false,
                    };
                }
            };
            if let Err(e) = write_res {
                return self.schedule_retry_or_fail(None, None, &e.to_string(), true);
            }
        }

        if !readable
            && !matches!(
                self.phase,
                UpstreamPhase::StreamingHead | UpstreamPhase::StreamingBody
            )
        {
            return TurnStep::Pending {
                re_register_fd: false,
                close_old_fd: false,
            };
        }

        // Read available plaintext chunks directly into `IoSlot` rx region.
        loop {
            let mut slot = match self.slot.take() {
                Some(s) => s,
                None => {
                    return TurnStep::Failed {
                        code: ErrorCode::Internal,
                        message: "missing IoSlot during read".into(),
                        finish_reason: self.finish_reason.clone(),
                        usage: self.usage,
                    };
                }
            };
            let read_res = {
                let (rx, _, _, _) = slot.split_regions();
                match &mut self.transport {
                    Some(tr) => tr.drive_read(rx),
                    None => Ok(Some(0)),
                }
            };
            self.slot = Some(slot);

            match read_res {
                Ok(None) => {
                    return TurnStep::Pending {
                        re_register_fd: false,
                        close_old_fd: false,
                    };
                }
                Ok(Some(0)) => {
                    return self.on_eof();
                }
                Ok(Some(n)) => {
                    if let Some(step) = self.consume_rx_bytes(n) {
                        return step;
                    }
                }
                Err(e @ Error::Protocol(_)) => {
                    return TurnStep::Failed {
                        code: ErrorCode::BadRequest,
                        message: e.to_string(),
                        finish_reason: self.finish_reason.clone(),
                        usage: self.usage,
                    };
                }
                Err(e) => {
                    return self.schedule_retry_or_fail(None, None, &e.to_string(), true);
                }
            }
        }
    }

    fn consume_rx_bytes(&mut self, n: usize) -> Option<TurnStep> {
        let mut body_offset = 0usize;
        if matches!(self.phase, UpstreamPhase::StreamingHead) {
            let mut slot = self.slot.take()?;
            let (rx, _, _, _) = slot.split_regions();
            self.head_buf.extend_from_slice(&rx[..n]);
            self.slot = Some(slot);

            match try_parse_http_head(&self.head_buf) {
                Ok(None) => return None,
                Ok(Some((head, off))) => {
                    if !(200..300).contains(&head.status) {
                        let tail_snippet =
                            String::from_utf8_lossy(&self.head_buf[off.min(self.head_buf.len())..])
                                .into_owned();
                        let msg = if tail_snippet.is_empty() {
                            format!("upstream HTTP {}", head.status)
                        } else {
                            format!("upstream HTTP {}: {tail_snippet}", head.status)
                        };
                        return Some(self.schedule_retry_or_fail(
                            Some(head.status),
                            head.retry_after_s,
                            &msg,
                            true,
                        ));
                    }
                    self.decoder = Some(BodyDecoder::from_head(head));
                    self.phase = UpstreamPhase::StreamingBody;
                    body_offset = off;
                }
                Err(e) => {
                    return Some(self.schedule_retry_or_fail(None, None, &e.to_string(), true));
                }
            }
        }

        // Feed pending decoded body slice cleanly through `SseScanner`.
        let mut slot = self.slot.take()?;
        let res = {
            let (rx, line_buf, data_buf, stage) = slot.split_regions();
            let raw_body: Vec<u8> = if body_offset > 0 {
                self.head_buf.drain(body_offset..).collect()
            } else {
                rx[..n].to_vec()
            };
            self.head_buf.clear();

            let mut decoder = self.decoder.take()?;
            let mut outcome: Option<TurnStep> = None;
            let dec_res = decoder.push(&raw_body, |chunk| {
                if outcome.is_some() {
                    return Ok(());
                }
                if let Some(step) = self.feed_sse_chunk(chunk, line_buf, data_buf, stage) {
                    outcome = Some(step);
                }
                Ok(())
            });
            let decoder_done = decoder.is_done();
            self.decoder = Some(decoder);

            if let Err(e) = dec_res {
                outcome = Some(TurnStep::Failed {
                    code: e.code(),
                    message: e.to_string(),
                    finish_reason: self.finish_reason.clone(),
                    usage: self.usage,
                });
            } else if outcome.is_none() && decoder_done {
                outcome = Some(TurnStep::Done {
                    finish_reason: self.finish_reason.clone(),
                    usage: self.usage,
                    elapsed_ms: self.started_at.elapsed().as_millis() as u64,
                });
            }
            outcome
        };
        self.slot = Some(slot);
        res
    }

    fn feed_sse_chunk(
        &mut self,
        mut input: &[u8],
        line_buf: &mut [u8],
        data_buf: &mut [u8],
        stage: &mut [u8],
    ) -> Option<TurnStep> {
        while !input.is_empty() {
            match self.scanner.feed(input, line_buf, data_buf) {
                Ok(SseStep::NeedMore { consumed }) => {
                    input = &input[consumed..];
                }
                Ok(SseStep::Event { consumed, data_len }) => {
                    input = &input[consumed..];
                    if let Some(step) = self.handle_sse_event(&data_buf[..data_len], stage) {
                        return Some(step);
                    }
                }
                Err(e) => {
                    return Some(TurnStep::Failed {
                        code: ErrorCode::BadRequest,
                        message: format!("sse parse error: {e:?}"),
                        finish_reason: self.finish_reason.clone(),
                        usage: self.usage,
                    });
                }
            }
        }
        None
    }

    fn handle_sse_event(&mut self, event: &[u8], stage: &mut [u8]) -> Option<TurnStep> {
        let mut saw_done = false;
        let mut err_msg: Option<String> = None;

        let scan_res = scan_chat_chunk(event, |delta| {
            if err_msg.is_some() {
                return;
            }
            match delta {
                ChatDelta::Done => saw_done = true,
                ChatDelta::Error { message, kind } => {
                    let m = message
                        .and_then(|s| s.unescape_into(stage).ok())
                        .unwrap_or("upstream error");
                    let k = kind
                        .and_then(|s| s.as_unescaped_str())
                        .unwrap_or("api_error");
                    err_msg = Some(format!("{k}: {m}"));
                }
                ChatDelta::ToolCall {
                    index,
                    id,
                    name,
                    arguments,
                } => {
                    let idx = index as usize;
                    if idx > 1024 {
                        err_msg = Some("too many tool call slots".into());
                        return;
                    }
                    while self.tool_calls.len() <= idx {
                        self.tool_calls.push(ToolCallAcc::default());
                    }
                    if let Some(id_s) = id {
                        self.tool_calls[idx]
                            .id
                            .push_str(&json_str_owned(id_s, stage));
                    }
                    if let Some(name_s) = name {
                        let piece = json_str_owned(name_s, stage);
                        if self.tool_calls[idx].name.len() + piece.len() > MAX_TURN_BUF {
                            err_msg = Some("tool call name exceeds MAX_TURN_BUF".into());
                        } else {
                            self.tool_calls[idx].name.push_str(&piece);
                        }
                    }
                    if let Some(arg_s) = arguments {
                        let piece = json_str_owned(arg_s, stage);
                        if self.tool_calls[idx].arguments.len() + piece.len() > MAX_TURN_BUF {
                            err_msg = Some("tool call arguments exceed MAX_TURN_BUF".into());
                        } else {
                            self.tool_calls[idx].arguments.push_str(&piece);
                        }
                    }
                }
                ChatDelta::FinishReason(r) => {
                    if let Ok(fr) = r.unescape_into(stage) {
                        self.finish_reason = Some(fr.to_string());
                    }
                }
                ChatDelta::Reasoning(r) => {
                    self.before_first_delta = false;
                    match r.unescape_into(stage) {
                        Ok(s) => {
                            if !s.is_empty() {
                                if self.reasoning_buf.len() + s.len() > MAX_TURN_BUF {
                                    err_msg = Some("turn reasoning exceeds MAX_TURN_BUF".into());
                                } else {
                                    self.reasoning_buf.extend_from_slice(s.as_bytes());
                                    self.seq = self.seq.saturating_add(1);
                                }
                            }
                        }
                        Err(_) => err_msg = Some("invalid reasoning delta".into()),
                    }
                }
                ChatDelta::Content(c) => {
                    self.before_first_delta = false;
                    match c.unescape_into(stage) {
                        Ok(s) => {
                            if !s.is_empty() {
                                if self.content_buf.len() + s.len() > MAX_TURN_BUF {
                                    err_msg = Some("turn content exceeds MAX_TURN_BUF".into());
                                } else {
                                    self.content_buf.extend_from_slice(s.as_bytes());
                                    self.seq = self.seq.saturating_add(1);
                                }
                            }
                        }
                        Err(_) => err_msg = Some("invalid content delta".into()),
                    }
                }
                ChatDelta::Usage(u) => self.usage = u,
            }
        });

        if let Err(e) = scan_res {
            return Some(TurnStep::Failed {
                code: ErrorCode::BadRequest,
                message: format!("malformed chat SSE chunk: {e:?}"),
                finish_reason: self.finish_reason.clone(),
                usage: self.usage,
            });
        }
        if let Some(msg) = err_msg {
            return Some(TurnStep::Failed {
                code: ErrorCode::Internal,
                message: msg,
                finish_reason: self.finish_reason.clone(),
                usage: self.usage,
            });
        }
        let wants_tools = !self.tool_calls.is_empty()
            && (saw_done || self.finish_reason.as_deref() == Some("tool_calls"));
        if wants_tools {
            return Some(self.build_tool_calls_step());
        }
        if saw_done {
            return Some(TurnStep::Done {
                finish_reason: self.finish_reason.clone(),
                usage: self.usage,
                elapsed_ms: self.started_at.elapsed().as_millis() as u64,
            });
        }
        None
    }

    fn build_tool_calls_step(&mut self) -> TurnStep {
        let accs = std::mem::take(&mut self.tool_calls);
        let mut calls = Vec::with_capacity(accs.len());
        for (idx, acc) in accs.into_iter().enumerate() {
            if acc.name.is_empty() {
                continue;
            }
            let id = if acc.id.is_empty() {
                format!("call_{idx}")
            } else {
                acc.id
            };
            calls.push(ToolCallMsg {
                id,
                name: acc.name,
                arguments: if acc.arguments.trim().is_empty() {
                    "{}".into()
                } else {
                    acc.arguments
                },
            });
        }
        let start = self.content_start.min(self.content_buf.len());
        TurnStep::ToolCalls {
            calls,
            content: String::from_utf8_lossy(&self.content_buf[start..]).into_owned(),
            finish_reason: Some("tool_calls".into()),
            usage: self.usage,
        }
    }

    fn on_eof(&mut self) -> TurnStep {
        if matches!(self.phase, UpstreamPhase::StreamingBody) && !self.tool_calls.is_empty() {
            return self.build_tool_calls_step();
        }
        if matches!(self.phase, UpstreamPhase::StreamingBody) && !self.before_first_delta {
            // Stream closed cleanly without `[DONE]` after delivering deltas.
            return TurnStep::Done {
                finish_reason: self.finish_reason.clone(),
                usage: self.usage,
                elapsed_ms: self.started_at.elapsed().as_millis() as u64,
            };
        }
        self.schedule_retry_or_fail(None, None, "upstream closed connection prematurely", true)
    }

    fn schedule_retry_or_fail(
        &mut self,
        status: Option<u16>,
        retry_after_s: Option<u64>,
        msg: &str,
        had_fd: bool,
    ) -> TurnStep {
        match retry_decision(status, retry_after_s, self.before_first_delta, self.attempt) {
            Retry::After(delay) => {
                self.attempt = self.attempt.saturating_add(1);
                // Hold stale transport open until reactor runs `EPOLL_CTL_DEL`, avoiding close-before-del.
                self.stale_transport = self.transport.take();
                self.phase = UpstreamPhase::RetryWait(Instant::now() + delay);
                TurnStep::RetryScheduled {
                    close_old_fd: had_fd,
                }
            }
            Retry::Never => TurnStep::Failed {
                code: match status {
                    Some(400..=499) => ErrorCode::BadRequest,
                    _ => ErrorCode::Internal,
                },
                message: msg.to_string(),
                finish_reason: self.finish_reason.clone(),
                usage: self.usage,
            },
        }
    }
}

/// Clips `slice` down to at most `max_bytes` ending cleanly on a UTF-8 codepoint boundary.
#[must_use]
pub fn clip_utf8_slice(slice: &[u8], max_bytes: usize) -> usize {
    if slice.len() <= max_bytes {
        return slice.len();
    }
    let mut end = max_bytes;
    while end > 0 && (slice[end] & 0b1100_0000) == 0b1000_0000 {
        end -= 1;
    }
    end
}

#[cfg(test)]
mod tests {
    use super::*;
    use mcode_core::Role;

    #[test]
    fn reasoning_drop_yields_byte_identical_next_turn_prefix() {
        let base = BaseUrl::parse("http://127.0.0.1:8080").unwrap();
        let history_with_plain = vec![
            TranscriptMsg {
                seq: 1,
                role: Role::User,
                content: "2+2?".into(),
                media: Vec::new(),
                tool_calls: Vec::new(),
                tool_call_id: None,
            },
            TranscriptMsg {
                seq: 2,
                role: Role::Assistant,
                content: "4".into(),
                media: Vec::new(),
                tool_calls: Vec::new(),
                tool_call_id: None,
            },
            TranscriptMsg {
                seq: 3,
                role: Role::User,
                content: "and +1?".into(),
                media: Vec::new(),
                tool_calls: Vec::new(),
                tool_call_id: None,
            },
        ];

        // Even if Turn 1 streamed reasoning_content, `TurnDriver` stores it in `reasoning_buf`
        // and commits only `content_buf` to `TranscriptMsg`.
        let slot = IoSlot::alloc().unwrap();
        let mut drv = TurnDriver::new(1, 1, base.clone(), Vec::new(), slot);
        let mut stage = [0u8; 4096];
        let step = drv.handle_sse_event(
            br#"{"choices":[{"delta":{"reasoning_content":"2+2 equals 4","content":"4"}}]}"#,
            &mut stage,
        );
        assert!(step.is_none());
        let committed_from_reasoning_turn = vec![
            TranscriptMsg {
                seq: 1,
                role: Role::User,
                content: "2+2?".into(),
                media: Vec::new(),
                tool_calls: Vec::new(),
                tool_call_id: None,
            },
            TranscriptMsg {
                seq: 2,
                role: Role::Assistant,
                content: String::from_utf8(drv.content_buf.clone()).unwrap(),
                media: Vec::new(),
                tool_calls: Vec::new(),
                tool_call_id: None,
            },
            TranscriptMsg {
                seq: 3,
                role: Role::User,
                content: "and +1?".into(),
                media: Vec::new(),
                tool_calls: Vec::new(),
                tool_call_id: None,
            },
        ];

        let b1 = build_chat_json_body("deepseek-reasoner", &history_with_plain).unwrap();
        let b2 = build_chat_json_body("deepseek-reasoner", &committed_from_reasoning_turn).unwrap();
        assert_eq!(b1, b2);
    }

    #[test]
    fn user_media_renders_image_data_url_and_respects_model_caps() {
        use crate::session::MediaRef;

        let dir = std::env::temp_dir().join(format!(
            "mcode-provider-media-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let mut store = MediaStore::new(dir.clone()).unwrap();
        let png = b"\x89PNG\r\n\x1a\npayload";
        let meta = store.insert_named(png, Some("photo.png")).unwrap();
        let msg = TranscriptMsg {
            seq: 1,
            role: Role::User,
            content: "look".into(),
            media: vec![MediaRef {
                id: meta.id,
                mime: meta.mime.to_string(),
                name: Some("photo.png".into()),
                size: png.len() as u64,
            }],
            tool_calls: Vec::new(),
            tool_call_id: None,
        };
        let body = build_chat_json_body_with_media(
            "deepseek-flash",
            &[],
            Some(&msg),
            None,
            Some(&mut store),
            Path::new("."),
            None,
        )
        .unwrap();
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v["messages"][0]["content"][0]["type"], "text");
        assert_eq!(v["messages"][0]["content"][1]["type"], "image_url");
        let url = v["messages"][0]["content"][1]["image_url"]["url"]
            .as_str()
            .unwrap();
        assert!(
            url.starts_with("data:image/png;base64,iVBORw0KGg"),
            "unexpected data URL: {url}"
        );

        let body2 = build_chat_json_body_with_media(
            "deepseek-v4-pro",
            &[],
            Some(&msg),
            None,
            Some(&mut store),
            Path::new("."),
            None,
        )
        .unwrap();
        let text = String::from_utf8(body2).unwrap();
        assert!(
            text.contains("omitted: model deepseek-v4-pro does not support image input"),
            "{text}"
        );
        assert!(!text.contains("image_url"), "{text}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn tool_call_deltas_assemble_into_tool_calls_step() {
        let base = BaseUrl::parse("http://127.0.0.1:8080").unwrap();
        let slot = IoSlot::alloc().unwrap();
        let mut drv = TurnDriver::new(1, 1, base, Vec::new(), slot);
        let mut stage = [0u8; 4096];
        let step = drv
            .handle_sse_event(
                br#"{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"t1","function":{"name":"bash","arguments":"{\"cmd\":\"id\"}"}}]},"finish_reason":"tool_calls"}]}"#,
                &mut stage,
            )
            .expect("finish_reason tool_calls must yield TurnStep::ToolCalls");
        match step {
            TurnStep::ToolCalls { calls, .. } => {
                assert_eq!(calls.len(), 1);
                assert_eq!(calls[0].id, "t1");
                assert_eq!(calls[0].name, "bash");
                assert_eq!(calls[0].arguments, r#"{"cmd":"id"}"#);
            }
            other => panic!("expected ToolCalls, got {other:?}"),
        }
    }

    #[test]
    fn tool_calls_content_uses_current_request_start() {
        let base = BaseUrl::parse("http://127.0.0.1:8080").unwrap();
        let slot = IoSlot::alloc().unwrap();
        let mut drv = TurnDriver::new(1, 1, base, Vec::new(), slot);
        drv.content_buf.extend_from_slice(b"previo\n\nsiguiente");
        drv.content_start = b"previo\n\n".len();
        let mut stage = [0u8; 4096];
        let step = drv
            .handle_sse_event(
                br#"{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"t1","function":{"name":"bash","arguments":"{}"}}]},"finish_reason":"tool_calls"}]}"#,
                &mut stage,
            )
            .expect("tool calls step");
        match step {
            TurnStep::ToolCalls { content, .. } => assert_eq!(content, "siguiente"),
            other => panic!("expected ToolCalls, got {other:?}"),
        }
    }
}
