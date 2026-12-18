//! `mcd/1` NDJSON protocol codec, stable error codes, and typed frames (`#![no_std]`, zero-alloc).
//!
//! `seq` values inside `turn.delta` notifications are strictly monotonic per turn
//! (`seq > last_seq`); gaps indicate daemon-side coalescing via `sent_offset`.

use crate::caps::{CapMatrix, MediaMask, SizeUnit};
use crate::ir::{BlockKind, MessageBlock, SpanKind};
use crate::json_scan::{FixedBuf, JsonCursor, JsonError, JsonStr};
use crate::{DEFAULT_PROMPT_TIMEOUT_S, MAX_MCD_LINE, MAX_QUEUE, Metrics, Usage};

pub const PROTO_VERSION: &str = "mcd/1";
pub const MAX_AUDIT_TAIL_LIMIT: u32 = 1000;
pub const MAX_LOGS_TAIL_LIMIT: u32 = 512;

/// Stable wire error codes returned by `mcode-daemon` on `mcd/1`.
#[repr(u8)]
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum ErrorCode {
    NotFound = 0,
    PermissionDenied = 1,
    Timeout = 2,
    Busy = 3,
    Unsupported = 4,
    BadRequest = 5,
    Internal = 6,
}

impl ErrorCode {
    /// Canonical uppercase error identifier.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            ErrorCode::NotFound => "E_NOT_FOUND",
            ErrorCode::PermissionDenied => "E_PERMISSION_DENIED",
            ErrorCode::Timeout => "E_TIMEOUT",
            ErrorCode::Busy => "E_BUSY",
            ErrorCode::Unsupported => "E_UNSUPPORTED",
            ErrorCode::BadRequest => "E_BAD_REQUEST",
            ErrorCode::Internal => "E_INTERNAL",
        }
    }

    /// Parses an error code identifier.
    #[must_use]
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "E_NOT_FOUND" => Some(ErrorCode::NotFound),
            "E_PERMISSION_DENIED" => Some(ErrorCode::PermissionDenied),
            "E_TIMEOUT" => Some(ErrorCode::Timeout),
            "E_BUSY" => Some(ErrorCode::Busy),
            "E_UNSUPPORTED" => Some(ErrorCode::Unsupported),
            "E_BAD_REQUEST" => Some(ErrorCode::BadRequest),
            "E_INTERNAL" => Some(ErrorCode::Internal),
            _ => None,
        }
    }
}

impl From<JsonError> for ErrorCode {
    fn from(e: JsonError) -> Self {
        match e {
            JsonError::BufferFull => ErrorCode::Internal,
            _ => ErrorCode::BadRequest,
        }
    }
}

/// RPC methods supported by `mcd/1`.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum Method {
    Hello,
    SessionOpen,
    SessionList,
    SessionCreate,
    SessionRemove,
    SessionClose,
    SessionRename,
    SessionCompact,
    SessionUndo,
    SessionUndoTo,
    SessionClear,
    SessionMessages,
    SessionFork,
    SessionQueueList,
    TurnSend,
    TurnCancel,
    ModelList,
    ModelGet,
    ModelSet,
    EffortSet,
    PlanGet,
    PlanSet,
    PermissionsGet,
    PermissionsReply,
    MediaIngest,
    MediaFetch,
    AuditTail,
    LogsTail,
    MetricsSnapshot,
    Health,
    McpList,
}

impl Method {
    /// Wire method name.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Method::Hello => "hello",
            Method::SessionOpen => "session.open",
            Method::SessionList => "session.list",
            Method::SessionCreate => "session.create",
            Method::SessionRemove => "session.remove",
            Method::SessionClose => "session.close",
            Method::SessionRename => "session.rename",
            Method::SessionCompact => "session.compact",
            Method::SessionUndo => "session.undo",
            Method::SessionUndoTo => "session.undo_to",
            Method::SessionClear => "session.clear",
            Method::SessionMessages => "session.messages",
            Method::SessionFork => "session.fork",
            Method::SessionQueueList => "session.queue.list",
            Method::TurnSend => "turn.send",
            Method::TurnCancel => "turn.cancel",
            Method::ModelList => "model.list",
            Method::ModelGet => "model.get",
            Method::ModelSet => "model.set",
            Method::EffortSet => "effort.set",
            Method::PlanGet => "plan.get",
            Method::PlanSet => "plan.set",
            Method::PermissionsGet => "permissions.get",
            Method::PermissionsReply => "permissions.reply",
            Method::MediaIngest => "media.ingest",
            Method::MediaFetch => "media.fetch",
            Method::AuditTail => "audit.tail",
            Method::LogsTail => "logs.tail",
            Method::MetricsSnapshot => "metrics.snapshot",
            Method::Health => "health",
            Method::McpList => "mcp.list",
        }
    }

    /// Parses a wire method name.
    #[must_use]
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "hello" => Some(Method::Hello),
            "session.open" => Some(Method::SessionOpen),
            "session.list" => Some(Method::SessionList),
            "session.create" => Some(Method::SessionCreate),
            "session.remove" => Some(Method::SessionRemove),
            "session.close" => Some(Method::SessionClose),
            "session.rename" => Some(Method::SessionRename),
            "session.compact" => Some(Method::SessionCompact),
            "session.undo" => Some(Method::SessionUndo),
            "session.undo_to" => Some(Method::SessionUndoTo),
            "session.clear" => Some(Method::SessionClear),
            "session.messages" => Some(Method::SessionMessages),
            "session.fork" => Some(Method::SessionFork),
            "session.queue.list" => Some(Method::SessionQueueList),
            "turn.send" => Some(Method::TurnSend),
            "turn.cancel" => Some(Method::TurnCancel),
            "model.list" => Some(Method::ModelList),
            "model.get" => Some(Method::ModelGet),
            "model.set" => Some(Method::ModelSet),
            "effort.set" => Some(Method::EffortSet),
            "plan.get" => Some(Method::PlanGet),
            "plan.set" => Some(Method::PlanSet),
            "permissions.get" => Some(Method::PermissionsGet),
            "permissions.reply" => Some(Method::PermissionsReply),
            "media.ingest" => Some(Method::MediaIngest),
            "media.fetch" => Some(Method::MediaFetch),
            "audit.tail" => Some(Method::AuditTail),
            "logs.tail" => Some(Method::LogsTail),
            "metrics.snapshot" => Some(Method::MetricsSnapshot),
            "health" => Some(Method::Health),
            "mcp.list" => Some(Method::McpList),
            _ => None,
        }
    }
}

/// Decoded top-level `mcd/1` request line borrowing `params_raw` from the input frame.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct RequestEnvelope<'a> {
    pub id: Option<u64>,
    pub method: Method,
    pub params_raw: &'a [u8],
}

/// Parses one NDJSON request line (`<= MAX_MCD_LINE`).
pub fn parse_request_line<'a>(line: &'a [u8]) -> Result<RequestEnvelope<'a>, ErrorCode> {
    let trimmed = line
        .strip_suffix(b"\n")
        .unwrap_or(line)
        .strip_suffix(b"\r")
        .unwrap_or_else(|| line.strip_suffix(b"\n").unwrap_or(line));
    if trimmed.len() > MAX_MCD_LINE {
        return Err(ErrorCode::BadRequest);
    }
    let mut cur = JsonCursor::new(trimmed);
    let mut id: Option<u64> = None;
    let mut method: Option<Method> = None;
    let mut method_known = true;
    let mut params_raw: &'a [u8] = b"{}";
    let mut method_buf = [0u8; 64];

    cur.for_each_object_field(|key, c| match key {
        "id" => {
            if c.try_null() {
                id = None;
            } else {
                id = Some(c.next_u64()?);
            }
            Ok(())
        }
        "method" => {
            let s = c.next_str()?;
            let name = match s.as_unescaped_str() {
                Some(v) => v,
                None => s.unescape_into(&mut method_buf)?,
            };
            match Method::parse(name) {
                Some(m) => method = Some(m),
                None => method_known = false,
            }
            Ok(())
        }
        "params" => {
            if !c.try_null() {
                params_raw = c.capture_raw_value()?;
            }
            Ok(())
        }
        _ => c.skip_value(),
    })?;
    cur.expect_eof()?;

    if !method_known {
        return Err(ErrorCode::Unsupported);
    }
    Ok(RequestEnvelope {
        id,
        method: method.ok_or(ErrorCode::BadRequest)?,
        params_raw,
    })
}

/// Decoded `hello` parameters.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct HelloParams<'a> {
    pub proto: &'a str,
    pub adapter: &'a str,
    pub prompt_timeout_s: u32,
    pub caps: CapMatrix,
}

/// Parses `hello` parameters from `params_raw` (`proto` must equal `"mcd/1"`).
pub fn parse_hello_params<'a>(params_raw: &'a [u8]) -> Result<HelloParams<'a>, ErrorCode> {
    let mut cur = JsonCursor::new(params_raw);
    let mut proto: Option<&'a str> = None;
    let mut adapter: &'a str = "";
    let mut prompt_timeout_s: u32 = DEFAULT_PROMPT_TIMEOUT_S;
    let mut caps = CapMatrix::daemon_default();
    let mut unit_buf = [0u8; 32];

    cur.for_each_object_field(|key, c| match key {
        "proto" => {
            proto = c.next_str()?.as_unescaped_str();
            if proto.is_none() {
                return Err(JsonError::Syntax);
            }
            Ok(())
        }
        "adapter" => {
            adapter = c.next_str()?.as_unescaped_str().ok_or(JsonError::Syntax)?;
            Ok(())
        }
        "prompt_timeout_s" => {
            prompt_timeout_s = c.next_u32()?;
            Ok(())
        }
        "caps" => c.for_each_object_field(|ck, cv| match ck {
            "supports_edit" => {
                caps.supports_edit = cv.next_bool()?;
                Ok(())
            }
            "edit_rate_hz" => {
                let v = cv.next_u32()?;
                caps.edit_rate_hz = u16::try_from(v).map_err(|_| JsonError::NumberOverflow)?;
                Ok(())
            }
            "max_message_size" => {
                caps.max_message_size = cv.next_u32()?;
                Ok(())
            }
            "size_unit" => {
                let s = cv.next_str()?;
                let name = match s.as_unescaped_str() {
                    Some(v) => v,
                    None => s.unescape_into(&mut unit_buf)?,
                };
                caps.size_unit = SizeUnit::parse(name).ok_or(JsonError::Syntax)?;
                Ok(())
            }
            "media_in" => {
                caps.media_in = parse_media_array(cv)?;
                Ok(())
            }
            "media_out" => {
                caps.media_out = parse_media_array(cv)?;
                Ok(())
            }
            "supports_interactive_prompt" => {
                caps.supports_interactive_prompt = cv.next_bool()?;
                Ok(())
            }
            _ => cv.skip_value(),
        }),
        _ => c.skip_value(),
    })?;
    cur.expect_eof()?;

    let proto = proto.ok_or(ErrorCode::BadRequest)?;
    if proto != PROTO_VERSION || adapter.is_empty() {
        return Err(ErrorCode::BadRequest);
    }
    Ok(HelloParams {
        proto,
        adapter,
        prompt_timeout_s,
        caps,
    })
}

fn parse_media_array(cur: &mut JsonCursor<'_>) -> Result<MediaMask, JsonError> {
    let mut mask = MediaMask::NONE.0;
    let mut item_buf = [0u8; 16];
    cur.for_each_array_elem(|_, ec| {
        let s = ec.next_str()?;
        let name = match s.as_unescaped_str() {
            Some(v) => v,
            None => s.unescape_into(&mut item_buf)?,
        };
        match name {
            "text" => mask |= MediaMask::TEXT.0,
            "image" => mask |= MediaMask::IMAGE.0,
            "pdf" => mask |= MediaMask::PDF.0,
            "audio" => mask |= MediaMask::AUDIO.0,
            "file" => mask |= MediaMask::FILE.0,
            _ => return Err(JsonError::Syntax),
        }
        Ok(())
    })?;
    Ok(MediaMask(mask))
}

/// Interactive permission decision sent in `permissions.reply`.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum PermissionDecision {
    AllowOnce,
    AllowSession,
    Deny,
}

impl PermissionDecision {
    /// Wire string representation.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            PermissionDecision::AllowOnce => "allow_once",
            PermissionDecision::AllowSession => "allow_session",
            PermissionDecision::Deny => "deny",
        }
    }

    /// Parses a decision string.
    #[must_use]
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "allow_once" => Some(PermissionDecision::AllowOnce),
            "allow_session" => Some(PermissionDecision::AllowSession),
            "deny" => Some(PermissionDecision::Deny),
            _ => None,
        }
    }
}

/// Decoded `permissions.reply` payload.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct PermissionsReplyParams {
    pub permission_id: u64,
    pub decision: PermissionDecision,
}

/// Parses `permissions.reply` parameters.
pub fn parse_permissions_reply(params_raw: &[u8]) -> Result<PermissionsReplyParams, ErrorCode> {
    let mut cur = JsonCursor::new(params_raw);
    let mut permission_id = None;
    let mut decision = None;
    let mut dec_buf = [0u8; 32];
    cur.for_each_object_field(|key, c| match key {
        "permission_id" => {
            permission_id = Some(c.next_u64()?);
            Ok(())
        }
        "decision" => {
            let s = c.next_str()?;
            let name = match s.as_unescaped_str() {
                Some(v) => v,
                None => s.unescape_into(&mut dec_buf)?,
            };
            decision = Some(PermissionDecision::parse(name).ok_or(JsonError::Syntax)?);
            Ok(())
        }
        _ => c.skip_value(),
    })?;
    cur.expect_eof()?;
    Ok(PermissionsReplyParams {
        permission_id: permission_id.ok_or(ErrorCode::BadRequest)?,
        decision: decision.ok_or(ErrorCode::BadRequest)?,
    })
}

/// Parameters for `audit.tail` (`limit <= MAX_AUDIT_TAIL_LIMIT`).
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct AuditTailParams {
    pub session_id: u64,
    pub since_lsn: u64,
    pub limit: u32,
}

/// Parses `audit.tail` parameters, clamping `limit` at `MAX_AUDIT_TAIL_LIMIT`.
pub fn parse_audit_tail(params_raw: &[u8]) -> Result<AuditTailParams, ErrorCode> {
    let mut cur = JsonCursor::new(params_raw);
    let mut session_id = None;
    let mut since_lsn = 0u64;
    let mut limit = 100u32;
    cur.for_each_object_field(|key, c| match key {
        "session_id" => {
            session_id = Some(c.next_u64()?);
            Ok(())
        }
        "since_lsn" => {
            since_lsn = c.next_u64()?;
            Ok(())
        }
        "limit" => {
            limit = c.next_u32()?.min(MAX_AUDIT_TAIL_LIMIT);
            Ok(())
        }
        _ => c.skip_value(),
    })?;
    cur.expect_eof()?;
    Ok(AuditTailParams {
        session_id: session_id.ok_or(ErrorCode::BadRequest)?,
        since_lsn,
        limit,
    })
}

/// Parameters for `logs.tail` (`limit <= MAX_LOGS_TAIL_LIMIT`).
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct LogsTailParams {
    pub since_seq: u64,
    pub limit: u32,
}

/// Parses `logs.tail` parameters.
pub fn parse_logs_tail(params_raw: &[u8]) -> Result<LogsTailParams, ErrorCode> {
    let mut cur = JsonCursor::new(params_raw);
    let mut since_seq = 0u64;
    let mut limit = 100u32;
    cur.for_each_object_field(|key, c| match key {
        "since_seq" => {
            since_seq = c.next_u64()?;
            Ok(())
        }
        "limit" => {
            limit = c.next_u32()?.min(MAX_LOGS_TAIL_LIMIT);
            Ok(())
        }
        _ => c.skip_value(),
    })?;
    cur.expect_eof()?;
    Ok(LogsTailParams { since_seq, limit })
}

/// Snapshot returned by `health`.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct HealthSnapshot<'a> {
    pub daemon_version: &'a str,
    pub uptime_ms: u64,
    pub landlock_abi: u8,
    pub cgroup_kill: bool,
    pub yolo: bool,
    pub wal_bytes: u64,
    pub sessions_active: u32,
    pub sessions_idle: u32,
    pub rss_kb: u64,
    pub pss_kb: u64,
    pub uss_kb: u64,
}

/// Writes an `mcd/1` error NDJSON line into `out`, returning bytes written.
pub fn write_error(
    out: &mut [u8],
    id: Option<u64>,
    code: ErrorCode,
    message: &str,
) -> Result<usize, ErrorCode> {
    let mut w = FixedBuf::new(out);
    (|| -> Result<(), JsonError> {
        w.write_bytes(b"{\"id\":")?;
        match id {
            Some(v) => w.write_u64(v)?,
            None => w.write_bytes(b"null")?,
        }
        w.write_bytes(b",\"error\":{\"code\":")?;
        w.write_json_str(code.as_str())?;
        w.write_bytes(b",\"message\":")?;
        w.write_json_str(message)?;
        w.write_bytes(b"}}\n")
    })()?;
    Ok(w.len())
}

/// Writes a `hello` success NDJSON line into `out`.
pub fn write_hello_result(
    out: &mut [u8],
    id: u64,
    daemon_version: &str,
    landlock_abi: u8,
    cgroup_kill: bool,
    yolo: bool,
    caps: &CapMatrix,
) -> Result<usize, ErrorCode> {
    let mut w = FixedBuf::new(out);
    (|| -> Result<(), JsonError> {
        w.write_bytes(b"{\"id\":")?;
        w.write_u64(id)?;
        w.write_bytes(b",\"result\":{\"proto\":")?;
        w.write_json_str(PROTO_VERSION)?;
        w.write_bytes(b",\"daemon_version\":")?;
        w.write_json_str(daemon_version)?;
        w.write_bytes(b",\"landlock_abi\":")?;
        w.write_u64(u64::from(landlock_abi))?;
        w.write_bytes(b",\"cgroup_kill\":")?;
        w.write_bool(cgroup_kill)?;
        w.write_bytes(b",\"yolo\":")?;
        w.write_bool(yolo)?;
        w.write_bytes(b",\"caps_negotiated\":{\"supports_edit\":")?;
        w.write_bool(caps.supports_edit)?;
        w.write_bytes(b",\"edit_rate_hz\":")?;
        w.write_u64(u64::from(caps.edit_rate_hz))?;
        w.write_bytes(b",\"max_message_size\":")?;
        w.write_u64(u64::from(caps.max_message_size))?;
        w.write_bytes(b",\"size_unit\":")?;
        w.write_json_str(caps.size_unit.as_str())?;
        w.write_bytes(b",\"media_in\":")?;
        write_media_array(&mut w, caps.media_in)?;
        w.write_bytes(b",\"media_out\":")?;
        write_media_array(&mut w, caps.media_out)?;
        w.write_bytes(b",\"supports_interactive_prompt\":")?;
        w.write_bool(caps.supports_interactive_prompt)?;
        w.write_bytes(b"}}}\n")
    })()?;
    Ok(w.len())
}

fn write_media_array(w: &mut FixedBuf<'_>, mask: MediaMask) -> Result<(), JsonError> {
    w.push(b'[')?;
    let mut first = true;
    for (bit, name) in [
        (MediaMask::TEXT, "text"),
        (MediaMask::IMAGE, "image"),
        (MediaMask::PDF, "pdf"),
        (MediaMask::AUDIO, "audio"),
        (MediaMask::FILE, "file"),
    ] {
        if mask.contains(bit) {
            if !first {
                w.push(b',')?;
            }
            first = false;
            w.write_json_str(name)?;
        }
    }
    w.push(b']')
}

/// Writes a `health` response NDJSON line into `out`.
pub fn write_health_result(
    out: &mut [u8],
    id: u64,
    h: &HealthSnapshot<'_>,
) -> Result<usize, ErrorCode> {
    let mut w = FixedBuf::new(out);
    (|| -> Result<(), JsonError> {
        w.write_bytes(b"{\"id\":")?;
        w.write_u64(id)?;
        w.write_bytes(b",\"result\":{\"proto\":")?;
        w.write_json_str(PROTO_VERSION)?;
        w.write_bytes(b",\"daemon_version\":")?;
        w.write_json_str(h.daemon_version)?;
        w.write_bytes(b",\"uptime_ms\":")?;
        w.write_u64(h.uptime_ms)?;
        w.write_bytes(b",\"landlock_abi\":")?;
        w.write_u64(u64::from(h.landlock_abi))?;
        w.write_bytes(b",\"cgroup_kill\":")?;
        w.write_bool(h.cgroup_kill)?;
        w.write_bytes(b",\"yolo\":")?;
        w.write_bool(h.yolo)?;
        w.write_bytes(b",\"wal_bytes\":")?;
        w.write_u64(h.wal_bytes)?;
        w.write_bytes(b",\"sessions_active\":")?;
        w.write_u64(u64::from(h.sessions_active))?;
        w.write_bytes(b",\"sessions_idle\":")?;
        w.write_u64(u64::from(h.sessions_idle))?;
        w.write_bytes(b",\"rss_kb\":")?;
        w.write_u64(h.rss_kb)?;
        w.write_bytes(b",\"pss_kb\":")?;
        w.write_u64(h.pss_kb)?;
        w.write_bytes(b",\"uss_kb\":")?;
        w.write_u64(h.uss_kb)?;
        w.write_bytes(b"}}\n")
    })()?;
    Ok(w.len())
}

/// Writes a `turn.delta` notification line referencing spans in `backing`.
pub fn write_turn_delta(
    out: &mut [u8],
    turn_id: u64,
    seq: u64,
    block: &MessageBlock<'_>,
    backing: &[u8],
) -> Result<usize, ErrorCode> {
    let mut w = FixedBuf::new(out);
    (|| -> Result<(), JsonError> {
        w.write_bytes(b"{\"method\":\"turn.delta\",\"params\":{\"turn_id\":")?;
        w.write_u64(turn_id)?;
        w.write_bytes(b",\"seq\":")?;
        w.write_u64(seq)?;
        w.write_bytes(b",\"block\":{\"kind\":")?;
        match block.kind {
            BlockKind::Text => w.write_json_str("text")?,
            BlockKind::Reasoning => w.write_json_str("reasoning")?,
            BlockKind::Notice => w.write_json_str("notice")?,
            BlockKind::ToolStatus { ok } => {
                w.write_json_str("tool_status")?;
                w.write_bytes(b",\"ok\":")?;
                w.write_bool(ok)?;
            }
            BlockKind::Code { lang } => {
                w.write_json_str("code")?;
                if lang.len > 0 {
                    let s = lang.resolve(backing).ok_or(JsonError::InvalidUtf8)?;
                    w.write_bytes(b",\"lang\":")?;
                    w.write_json_str(s)?;
                }
            }
        }
        w.write_bytes(b",\"spans\":[")?;
        for (idx, sp) in block.spans.iter().enumerate() {
            if idx > 0 {
                w.push(b',')?;
            }
            let text = sp.text.resolve(backing).ok_or(JsonError::InvalidUtf8)?;
            w.write_bytes(b"{\"kind\":")?;
            match sp.kind {
                SpanKind::Plain => w.write_json_str("plain")?,
                SpanKind::Bold => w.write_json_str("bold")?,
                SpanKind::Italic => w.write_json_str("italic")?,
                SpanKind::CodeInline => w.write_json_str("code_inline")?,
                SpanKind::Link { url } => {
                    w.write_json_str("link")?;
                    let href = url.resolve(backing).ok_or(JsonError::InvalidUtf8)?;
                    w.write_bytes(b",\"url\":")?;
                    w.write_json_str(href)?;
                }
            }
            w.write_bytes(b",\"text\":")?;
            w.write_json_str(text)?;
            w.push(b'}')?;
        }
        w.write_bytes(b"]}}}\n")
    })()?;
    Ok(w.len())
}

/// Writes a `turn.reset` notification marking the start of a new upstream iteration.
pub fn write_turn_reset(out: &mut [u8], turn_id: u64) -> Result<usize, ErrorCode> {
    let mut w = FixedBuf::new(out);
    (|| -> Result<(), JsonError> {
        w.write_bytes(b"{\"method\":\"turn.reset\",\"params\":{\"turn_id\":")?;
        w.write_u64(turn_id)?;
        w.write_bytes(b"}}\n")
    })()?;
    Ok(w.len())
}

/// Validates a session identifier (`1..=64` ASCII `[A-Za-z0-9._-]`, never `.` or `..`).
#[must_use]
pub fn is_valid_session_name(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 64
        && s != "."
        && s != ".."
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

/// Target selector accepted by session/turn/model/metrics RPC calls.
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq)]
pub struct SessionSelector<'a> {
    pub session_id: Option<u64>,
    pub name: Option<JsonStr<'a>>,
}

fn parse_selector_field<'a>(
    sel: &mut SessionSelector<'a>,
    key: &str,
    c: &mut JsonCursor<'a>,
) -> Result<bool, JsonError> {
    match key {
        "session_id" => {
            if !c.try_null() {
                sel.session_id = Some(c.next_u64()?);
            }
            Ok(true)
        }
        "session" | "name" => {
            if let Some(s) = c.next_opt_str()? {
                sel.name = Some(s);
            }
            Ok(true)
        }
        _ => Ok(false),
    }
}

/// Parses a standalone session selector (`session_id` / `session` / `name`).
pub fn parse_session_selector<'a>(params_raw: &'a [u8]) -> Result<SessionSelector<'a>, ErrorCode> {
    let mut cur = JsonCursor::new(params_raw);
    let mut sel = SessionSelector::default();
    cur.for_each_object_field(|key, c| {
        if !parse_selector_field(&mut sel, key, c)? {
            c.skip_value()?;
        }
        Ok(())
    })?;
    cur.expect_eof()?;
    Ok(sel)
}

/// Parameters for `session.rename`.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct SessionRenameParams<'a> {
    pub selector: SessionSelector<'a>,
    pub new_name: JsonStr<'a>,
}

/// Parses `session.rename` parameters.
pub fn parse_session_rename<'a>(
    params_raw: &'a [u8],
) -> Result<SessionRenameParams<'a>, ErrorCode> {
    let mut cur = JsonCursor::new(params_raw);
    let mut selector = SessionSelector::default();
    let mut new_name = None;
    cur.for_each_object_field(|key, c| {
        if parse_selector_field(&mut selector, key, c)? {
            return Ok(());
        }
        match key {
            "new_name" => {
                new_name = Some(c.next_str()?);
                Ok(())
            }
            _ => c.skip_value(),
        }
    })?;
    cur.expect_eof()?;
    Ok(SessionRenameParams {
        selector,
        new_name: new_name.ok_or(ErrorCode::BadRequest)?,
    })
}

/// Parameters for `session.messages`.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct SessionMessagesParams<'a> {
    pub selector: SessionSelector<'a>,
    pub since_seq: Option<u32>,
    pub limit: Option<u32>,
}

/// Parses `session.messages` parameters.
pub fn parse_session_messages<'a>(
    params_raw: &'a [u8],
) -> Result<SessionMessagesParams<'a>, ErrorCode> {
    let mut cur = JsonCursor::new(params_raw);
    let mut selector = SessionSelector::default();
    let mut since_seq = None;
    let mut limit = None;
    cur.for_each_object_field(|key, c| {
        if parse_selector_field(&mut selector, key, c)? {
            return Ok(());
        }
        match key {
            "since_seq" => {
                if !c.try_null() {
                    since_seq = Some(c.next_u32()?);
                }
                Ok(())
            }
            "limit" => {
                if !c.try_null() {
                    limit = Some(c.next_u32()?);
                }
                Ok(())
            }
            _ => c.skip_value(),
        }
    })?;
    cur.expect_eof()?;
    Ok(SessionMessagesParams {
        selector,
        since_seq,
        limit,
    })
}

/// Parameters for `session.fork`.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct SessionForkParams<'a> {
    pub selector: SessionSelector<'a>,
    pub new_name: JsonStr<'a>,
    /// Fork copies messages with `seq < before_seq`; omit to copy the full history.
    pub before_seq: Option<u32>,
}

/// Parses `session.fork` parameters.
pub fn parse_session_fork<'a>(params_raw: &'a [u8]) -> Result<SessionForkParams<'a>, ErrorCode> {
    let mut cur = JsonCursor::new(params_raw);
    let mut selector = SessionSelector::default();
    let mut new_name = None;
    let mut before_seq = None;
    cur.for_each_object_field(|key, c| {
        if parse_selector_field(&mut selector, key, c)? {
            return Ok(());
        }
        match key {
            "new_name" => {
                new_name = Some(c.next_str()?);
                Ok(())
            }
            "before_seq" => {
                if !c.try_null() {
                    before_seq = Some(c.next_u32()?);
                }
                Ok(())
            }
            _ => c.skip_value(),
        }
    })?;
    cur.expect_eof()?;
    Ok(SessionForkParams {
        selector,
        new_name: new_name.ok_or(ErrorCode::BadRequest)?,
        before_seq,
    })
}

/// Parameters for `session.undo_to`.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct SessionUndoToParams<'a> {
    pub selector: SessionSelector<'a>,
    /// Drops messages with `seq >= target_seq`.
    pub target_seq: u32,
}

/// Parses `session.undo_to` parameters.
pub fn parse_session_undo_to<'a>(
    params_raw: &'a [u8],
) -> Result<SessionUndoToParams<'a>, ErrorCode> {
    let mut cur = JsonCursor::new(params_raw);
    let mut selector = SessionSelector::default();
    let mut target_seq = None;
    cur.for_each_object_field(|key, c| {
        if parse_selector_field(&mut selector, key, c)? {
            return Ok(());
        }
        match key {
            "seq" => {
                target_seq = Some(c.next_u32()?);
                Ok(())
            }
            _ => c.skip_value(),
        }
    })?;
    cur.expect_eof()?;
    Ok(SessionUndoToParams {
        selector,
        target_seq: target_seq.ok_or(ErrorCode::BadRequest)?,
    })
}

/// Maximum media attachments accepted on one `turn.send`.
pub const MAX_TURN_MEDIA: usize = 8;

/// Parameters for `turn.send`.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct TurnSendParams<'a> {
    pub selector: SessionSelector<'a>,
    pub prompt: JsonStr<'a>,
    pub media_ids: [u64; MAX_TURN_MEDIA],
    pub media_count: u8,
}

impl TurnSendParams<'_> {
    /// Borrows the parsed media ids in request order.
    #[must_use]
    pub fn media_slice(&self) -> &[u64] {
        &self.media_ids[..usize::from(self.media_count)]
    }
}

/// Parses `turn.send` parameters (`prompt` must be non-empty).
pub fn parse_turn_send<'a>(params_raw: &'a [u8]) -> Result<TurnSendParams<'a>, ErrorCode> {
    let mut cur = JsonCursor::new(params_raw);
    let mut selector = SessionSelector::default();
    let mut prompt = None;
    let mut media_ids = [0u64; MAX_TURN_MEDIA];
    let mut media_count = 0usize;
    cur.for_each_object_field(|key, c| {
        if parse_selector_field(&mut selector, key, c)? {
            return Ok(());
        }
        match key {
            "prompt" => {
                prompt = Some(c.next_str()?);
                Ok(())
            }
            "media_ids" => {
                if c.try_null() {
                    return Ok(());
                }
                c.for_each_array_elem(|_, ec| {
                    let id = ec.next_u64()?;
                    if id == 0 || media_count >= MAX_TURN_MEDIA {
                        return Err(JsonError::Syntax);
                    }
                    media_ids[media_count] = id;
                    media_count += 1;
                    Ok(())
                })
            }
            _ => c.skip_value(),
        }
    })?;
    cur.expect_eof()?;
    let prompt = prompt.ok_or(ErrorCode::BadRequest)?;
    if prompt.raw.is_empty() && media_count == 0 {
        return Err(ErrorCode::BadRequest);
    }
    Ok(TurnSendParams {
        selector,
        prompt,
        media_ids,
        media_count: media_count as u8,
    })
}

/// Parameters for `turn.cancel`.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct TurnCancelParams<'a> {
    pub selector: SessionSelector<'a>,
    pub turn_id: Option<u64>,
}

/// Parses `turn.cancel` parameters.
pub fn parse_turn_cancel<'a>(params_raw: &'a [u8]) -> Result<TurnCancelParams<'a>, ErrorCode> {
    let mut cur = JsonCursor::new(params_raw);
    let mut selector = SessionSelector::default();
    let mut turn_id = None;
    cur.for_each_object_field(|key, c| {
        if parse_selector_field(&mut selector, key, c)? {
            return Ok(());
        }
        match key {
            "turn_id" => {
                if !c.try_null() {
                    turn_id = Some(c.next_u64()?);
                }
                Ok(())
            }
            _ => c.skip_value(),
        }
    })?;
    cur.expect_eof()?;
    Ok(TurnCancelParams { selector, turn_id })
}

/// Parameters for `media.ingest` (`{"extract_text"?:bool}`; payload fd travels via `SCM_RIGHTS`).
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct MediaIngestParams<'a> {
    pub extract_text: bool,
    pub name: Option<JsonStr<'a>>,
}

/// Parses `media.ingest` parameters.
pub fn parse_media_ingest<'a>(params_raw: &'a [u8]) -> Result<MediaIngestParams<'a>, ErrorCode> {
    let mut cur = JsonCursor::new(params_raw);
    let mut extract_text = false;
    let mut name = None;
    cur.for_each_object_field(|key, c| match key {
        "extract_text" => {
            extract_text = c.next_bool()?;
            Ok(())
        }
        "name" => {
            if !c.try_null() {
                name = Some(c.next_str()?);
            }
            Ok(())
        }
        _ => c.skip_value(),
    })?;
    cur.expect_eof()?;
    Ok(MediaIngestParams { extract_text, name })
}

/// Parameters for `media.fetch` (`{"media_id":u64}`).
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct MediaFetchParams {
    pub media_id: u64,
}

/// Parses `media.fetch` parameters.
pub fn parse_media_fetch(params_raw: &[u8]) -> Result<MediaFetchParams, ErrorCode> {
    let mut cur = JsonCursor::new(params_raw);
    let mut media_id = None;
    cur.for_each_object_field(|key, c| match key {
        "media_id" => {
            media_id = Some(c.next_u64()?);
            Ok(())
        }
        _ => c.skip_value(),
    })?;
    cur.expect_eof()?;
    Ok(MediaFetchParams {
        media_id: media_id.ok_or(ErrorCode::BadRequest)?,
    })
}

/// Writes `media.ingest` result line, optionally including extracted text.
pub fn write_media_ingest_result_text(
    out: &mut [u8],
    id: u64,
    media_id: u64,
    mime: &str,
    size: u64,
    text: Option<&str>,
) -> Result<usize, ErrorCode> {
    let mut w = FixedBuf::new(out);
    (|| -> Result<(), JsonError> {
        w.write_bytes(b"{\"id\":")?;
        w.write_u64(id)?;
        w.write_bytes(b",\"result\":{\"media_id\":")?;
        w.write_u64(media_id)?;
        w.write_bytes(b",\"mime\":")?;
        w.write_json_str(mime)?;
        w.write_bytes(b",\"size\":")?;
        w.write_u64(size)?;
        if let Some(t) = text {
            w.write_bytes(b",\"text\":")?;
            w.write_json_str(t)?;
        }
        w.write_bytes(b"}}\n")
    })()?;
    Ok(w.len())
}

/// Writes `media.ingest` result line (metadata only).
pub fn write_media_ingest_result(
    out: &mut [u8],
    id: u64,
    media_id: u64,
    mime: &str,
    size: u64,
) -> Result<usize, ErrorCode> {
    write_media_ingest_result_text(out, id, media_id, mime, size, None)
}

/// Writes `media.fetch` result line (payload follows as a sealed `memfd` via `SCM_RIGHTS`).
pub fn write_media_fetch_result(
    out: &mut [u8],
    id: u64,
    media_id: u64,
    mime: &str,
    size: u64,
) -> Result<usize, ErrorCode> {
    write_media_ingest_result(out, id, media_id, mime, size)
}

/// Parameters for `model.set` (`{"session_id"?,"session"?,"model":str}`).
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct ModelSetParams<'a> {
    pub selector: SessionSelector<'a>,
    pub model: JsonStr<'a>,
}

/// Parses `model.set` parameters.
pub fn parse_model_set<'a>(params_raw: &'a [u8]) -> Result<ModelSetParams<'a>, ErrorCode> {
    let mut cur = JsonCursor::new(params_raw);
    let mut selector = SessionSelector::default();
    let mut model = None;
    cur.for_each_object_field(|key, c| {
        if parse_selector_field(&mut selector, key, c)? {
            return Ok(());
        }
        match key {
            "model" => {
                model = Some(c.next_str()?);
                Ok(())
            }
            _ => c.skip_value(),
        }
    })?;
    cur.expect_eof()?;
    let model = model.ok_or(ErrorCode::BadRequest)?;
    if model.raw.is_empty() {
        return Err(ErrorCode::BadRequest);
    }
    Ok(ModelSetParams { selector, model })
}

/// Parameters for `effort.set` (`{"session_id"?,"session"?,"effort":str}`).
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct EffortSetParams<'a> {
    pub selector: SessionSelector<'a>,
    pub effort: JsonStr<'a>,
}

/// Parses `effort.set` parameters.
pub fn parse_effort_set<'a>(params_raw: &'a [u8]) -> Result<EffortSetParams<'a>, ErrorCode> {
    let mut cur = JsonCursor::new(params_raw);
    let mut selector = SessionSelector::default();
    let mut effort = None;
    cur.for_each_object_field(|key, c| {
        if parse_selector_field(&mut selector, key, c)? {
            return Ok(());
        }
        match key {
            "effort" => {
                effort = Some(c.next_str()?);
                Ok(())
            }
            _ => c.skip_value(),
        }
    })?;
    cur.expect_eof()?;
    let effort = effort.ok_or(ErrorCode::BadRequest)?;
    if effort.raw.is_empty() {
        return Err(ErrorCode::BadRequest);
    }
    Ok(EffortSetParams { selector, effort })
}

/// Metadata summary returned for `session.open` / `session.create` / `session.list`.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct SessionSummary<'a> {
    pub session_id: u64,
    pub name: &'a str,
    pub model: &'a str,
    pub effort: &'a str,
    pub wal_bytes: u64,
    pub active: bool,
    pub queue_len: u32,
}

/// One globally configured MCP server reported by mcp.list (never exposes command/env).
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct McpServerStatus<'a> {
    pub name: &'a str,
    pub status: &'a str,
    pub error: Option<&'a str>,
}

fn write_session_fields(w: &mut FixedBuf<'_>, s: &SessionSummary<'_>) -> Result<(), JsonError> {
    w.write_bytes(b"\"session_id\":")?;
    w.write_u64(s.session_id)?;
    w.write_bytes(b",\"name\":")?;
    w.write_json_str(s.name)?;
    w.write_bytes(b",\"model\":")?;
    w.write_json_str(s.model)?;
    w.write_bytes(b",\"effort\":")?;
    w.write_json_str(s.effort)?;
    w.write_bytes(b",\"wal_bytes\":")?;
    w.write_u64(s.wal_bytes)?;
    w.write_bytes(b",\"active\":")?;
    w.write_bool(s.active)?;
    w.write_bytes(b",\"queue_len\":")?;
    w.write_u64(u64::from(s.queue_len))?;
    w.write_bytes(b",\"max_queue\":")?;
    w.write_u64(MAX_QUEUE as u64)
}

/// Writes `session.open` / `session.create` result line.
pub fn write_session_open_result(
    out: &mut [u8],
    id: u64,
    s: &SessionSummary<'_>,
) -> Result<usize, ErrorCode> {
    let mut w = FixedBuf::new(out);
    (|| -> Result<(), JsonError> {
        w.write_bytes(b"{\"id\":")?;
        w.write_u64(id)?;
        w.write_bytes(b",\"result\":{")?;
        write_session_fields(&mut w, s)?;
        w.write_bytes(b"}}\n")
    })()?;
    Ok(w.len())
}

/// Writes `session.list` result line.
pub fn write_session_list_result(
    out: &mut [u8],
    id: u64,
    sessions: &[SessionSummary<'_>],
) -> Result<usize, ErrorCode> {
    let mut w = FixedBuf::new(out);
    (|| -> Result<(), JsonError> {
        w.write_bytes(b"{\"id\":")?;
        w.write_u64(id)?;
        w.write_bytes(b",\"result\":{\"sessions\":[")?;
        for (i, s) in sessions.iter().enumerate() {
            if i > 0 {
                w.push(b',')?;
            }
            w.push(b'{')?;
            write_session_fields(&mut w, s)?;
            w.push(b'}')?;
        }
        w.write_bytes(b"]}}\n")
    })()?;
    Ok(w.len())
}

/// Writes `session.remove` result line.
pub fn write_session_removed_result(
    out: &mut [u8],
    id: u64,
    removed: bool,
    name: &str,
) -> Result<usize, ErrorCode> {
    let mut w = FixedBuf::new(out);
    (|| -> Result<(), JsonError> {
        w.write_bytes(b"{\"id\":")?;
        w.write_u64(id)?;
        w.write_bytes(b",\"result\":{\"removed\":")?;
        w.write_bool(removed)?;
        w.write_bytes(b",\"name\":")?;
        w.write_json_str(name)?;
        w.write_bytes(b"}}\n")
    })()?;
    Ok(w.len())
}

/// Writes `session.close` result line (unloads from memory without deleting WAL).
pub fn write_session_closed_result(
    out: &mut [u8],
    id: u64,
    closed: bool,
    name: &str,
) -> Result<usize, ErrorCode> {
    let mut w = FixedBuf::new(out);
    (|| -> Result<(), JsonError> {
        w.write_bytes(b"{\"id\":")?;
        w.write_u64(id)?;
        w.write_bytes(b",\"result\":{\"closed\":")?;
        w.write_bool(closed)?;
        w.write_bytes(b",\"name\":")?;
        w.write_json_str(name)?;
        w.write_bytes(b"}}\n")
    })()?;
    Ok(w.len())
}

/// Writes `session.rename` result line.
pub fn write_session_renamed_result(
    out: &mut [u8],
    id: u64,
    session_id: u64,
    name: &str,
) -> Result<usize, ErrorCode> {
    let mut w = FixedBuf::new(out);
    (|| -> Result<(), JsonError> {
        w.write_bytes(b"{\"id\":")?;
        w.write_u64(id)?;
        w.write_bytes(b",\"result\":{\"session_id\":")?;
        w.write_u64(session_id)?;
        w.write_bytes(b",\"name\":")?;
        w.write_json_str(name)?;
        w.write_bytes(b"}}\n")
    })()?;
    Ok(w.len())
}

/// Writes `session.compact` / `session.undo` / `session.clear` result line.
pub fn write_session_wal_action_result(
    out: &mut [u8],
    id: u64,
    session_id: u64,
    wal_bytes: u64,
    flag_key: &str,
    flag_val: bool,
) -> Result<usize, ErrorCode> {
    let mut w = FixedBuf::new(out);
    (|| -> Result<(), JsonError> {
        w.write_bytes(b"{\"id\":")?;
        w.write_u64(id)?;
        w.write_bytes(b",\"result\":{\"session_id\":")?;
        w.write_u64(session_id)?;
        w.write_bytes(b",\"wal_bytes\":")?;
        w.write_u64(wal_bytes)?;
        w.push(b',')?;
        w.write_json_str(flag_key)?;
        w.push(b':')?;
        w.write_bool(flag_val)?;
        w.write_bytes(b"}}\n")
    })()?;
    Ok(w.len())
}

/// Borrowed view of one assistant tool call inside `session.messages`.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct ToolCallView<'a> {
    pub id: &'a str,
    pub name: &'a str,
    pub arguments: &'a str,
}

/// Borrowed view of one transcript message inside `session.messages`.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct MessageView<'a> {
    pub seq: u32,
    pub role: &'a str,
    pub content: &'a str,
    pub tool_calls: &'a [ToolCallView<'a>],
    pub tool_call_id: Option<&'a str>,
}

/// Writes `session.messages` result line.
pub fn write_session_messages_result(
    out: &mut [u8],
    id: u64,
    session_id: u64,
    msgs: &[MessageView<'_>],
) -> Result<usize, ErrorCode> {
    let mut w = FixedBuf::new(out);
    (|| -> Result<(), JsonError> {
        w.write_bytes(b"{\"id\":")?;
        w.write_u64(id)?;
        w.write_bytes(b",\"result\":{\"session_id\":")?;
        w.write_u64(session_id)?;
        w.write_bytes(b",\"messages\":[")?;
        for (i, m) in msgs.iter().enumerate() {
            if i > 0 {
                w.push(b',')?;
            }
            w.write_bytes(b"{\"seq\":")?;
            w.write_u64(u64::from(m.seq))?;
            w.write_bytes(b",\"role\":")?;
            w.write_json_str(m.role)?;
            w.write_bytes(b",\"content\":")?;
            w.write_json_str(m.content)?;
            if !m.tool_calls.is_empty() {
                w.write_bytes(b",\"tool_calls\":[")?;
                for (j, tc) in m.tool_calls.iter().enumerate() {
                    if j > 0 {
                        w.push(b',')?;
                    }
                    w.write_bytes(b"{\"id\":")?;
                    w.write_json_str(tc.id)?;
                    w.write_bytes(b",\"name\":")?;
                    w.write_json_str(tc.name)?;
                    w.write_bytes(b",\"arguments\":")?;
                    w.write_json_str(tc.arguments)?;
                    w.push(b'}')?;
                }
                w.push(b']')?;
            }
            if let Some(tid) = m.tool_call_id {
                w.write_bytes(b",\"tool_call_id\":")?;
                w.write_json_str(tid)?;
            }
            w.push(b'}')?;
        }
        w.write_bytes(b"]}}\n")
    })()?;
    Ok(w.len())
}

/// Writes `session.fork` result line.
pub fn write_session_fork_result(
    out: &mut [u8],
    id: u64,
    session_id: u64,
    name: &str,
    forked_from: &str,
    forked_messages: u32,
) -> Result<usize, ErrorCode> {
    let mut w = FixedBuf::new(out);
    (|| -> Result<(), JsonError> {
        w.write_bytes(b"{\"id\":")?;
        w.write_u64(id)?;
        w.write_bytes(b",\"result\":{\"session_id\":")?;
        w.write_u64(session_id)?;
        w.write_bytes(b",\"name\":")?;
        w.write_json_str(name)?;
        w.write_bytes(b",\"forked_from\":")?;
        w.write_json_str(forked_from)?;
        w.write_bytes(b",\"forked_messages\":")?;
        w.write_u64(u64::from(forked_messages))?;
        w.write_bytes(b"}}\n")
    })()?;
    Ok(w.len())
}

/// Writes `session.undo_to` result line.
pub fn write_session_undo_to_result(
    out: &mut [u8],
    id: u64,
    session_id: u64,
    wal_bytes: u64,
    undone: bool,
    removed: u32,
) -> Result<usize, ErrorCode> {
    let mut w = FixedBuf::new(out);
    (|| -> Result<(), JsonError> {
        w.write_bytes(b"{\"id\":")?;
        w.write_u64(id)?;
        w.write_bytes(b",\"result\":{\"session_id\":")?;
        w.write_u64(session_id)?;
        w.write_bytes(b",\"wal_bytes\":")?;
        w.write_u64(wal_bytes)?;
        w.write_bytes(b",\"undone\":")?;
        w.write_bool(undone)?;
        w.write_bytes(b",\"removed\":")?;
        w.write_u64(u64::from(removed))?;
        w.write_bytes(b"}}\n")
    })()?;
    Ok(w.len())
}

/// Writes `session.queue.list` result line.
pub fn write_session_queue_list_result(
    out: &mut [u8],
    id: u64,
    session_id: u64,
    items: &[(u64, &str)],
) -> Result<usize, ErrorCode> {
    let mut w = FixedBuf::new(out);
    (|| -> Result<(), JsonError> {
        w.write_bytes(b"{\"id\":")?;
        w.write_u64(id)?;
        w.write_bytes(b",\"result\":{\"session_id\":")?;
        w.write_u64(session_id)?;
        w.write_bytes(b",\"items\":[")?;
        for (i, (turn_id, prompt)) in items.iter().enumerate() {
            if i > 0 {
                w.push(b',')?;
            }
            w.write_bytes(b"{\"turn_id\":")?;
            w.write_u64(*turn_id)?;
            w.write_bytes(b",\"prompt\":")?;
            w.write_json_str(prompt)?;
            w.push(b'}')?;
        }
        w.write_bytes(b"]}}\n")
    })()?;
    Ok(w.len())
}

/// Writes mcp.list result line.
pub fn write_mcp_list_result(
    out: &mut [u8],
    id: u64,
    servers: &[McpServerStatus<'_>],
) -> Result<usize, ErrorCode> {
    let mut w = FixedBuf::new(out);
    (|| -> Result<(), JsonError> {
        w.write_bytes(b"{\"id\":")?;
        w.write_u64(id)?;
        w.write_bytes(b",\"result\":{\"servers\":[")?;
        for (i, s) in servers.iter().enumerate() {
            if i > 0 {
                w.push(b',')?;
            }
            w.write_bytes(b"{\"name\":")?;
            w.write_json_str(s.name)?;
            w.write_bytes(b",\"status\":")?;
            w.write_json_str(s.status)?;
            if let Some(err) = s.error {
                w.write_bytes(b",\"error\":")?;
                w.write_json_str(err)?;
            }
            w.push(b'}')?;
        }
        w.write_bytes(b"]}}\n")
    })()?;
    Ok(w.len())
}

/// Writes `turn.send` admission acknowledgment line.
pub fn write_turn_accepted_result(
    out: &mut [u8],
    id: u64,
    session_id: u64,
    turn_id: u64,
    queued: bool,
    queue_pos: u32,
) -> Result<usize, ErrorCode> {
    let mut w = FixedBuf::new(out);
    (|| -> Result<(), JsonError> {
        w.write_bytes(b"{\"id\":")?;
        w.write_u64(id)?;
        w.write_bytes(b",\"result\":{\"session_id\":")?;
        w.write_u64(session_id)?;
        w.write_bytes(b",\"turn_id\":")?;
        w.write_u64(turn_id)?;
        w.write_bytes(b",\"queued\":")?;
        w.write_bool(queued)?;
        w.write_bytes(b",\"queue_pos\":")?;
        w.write_u64(u64::from(queue_pos))?;
        w.write_bytes(b"}}\n")
    })()?;
    Ok(w.len())
}

/// Writes `turn.cancel` result line.
pub fn write_turn_cancel_result(
    out: &mut [u8],
    id: u64,
    session_id: u64,
    cancelled: bool,
) -> Result<usize, ErrorCode> {
    let mut w = FixedBuf::new(out);
    (|| -> Result<(), JsonError> {
        w.write_bytes(b"{\"id\":")?;
        w.write_u64(id)?;
        w.write_bytes(b",\"result\":{\"session_id\":")?;
        w.write_u64(session_id)?;
        w.write_bytes(b",\"cancelled\":")?;
        w.write_bool(cancelled)?;
        w.write_bytes(b"}}\n")
    })()?;
    Ok(w.len())
}

/// Terminal outcome emitted in `turn.done`.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum TurnStatus {
    Ok,
    Cancelled,
    Error,
}

impl TurnStatus {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            TurnStatus::Ok => "ok",
            TurnStatus::Cancelled => "cancelled",
            TurnStatus::Error => "error",
        }
    }
}

/// Writes `turn.done` notification line.
#[allow(clippy::too_many_arguments)]
pub fn write_turn_done(
    out: &mut [u8],
    session_id: u64,
    turn_id: u64,
    status: TurnStatus,
    error_code: Option<ErrorCode>,
    message: Option<&str>,
    finish_reason: Option<&str>,
    usage: &Usage,
) -> Result<usize, ErrorCode> {
    let mut w = FixedBuf::new(out);
    (|| -> Result<(), JsonError> {
        w.write_bytes(b"{\"method\":\"turn.done\",\"params\":{\"session_id\":")?;
        w.write_u64(session_id)?;
        w.write_bytes(b",\"turn_id\":")?;
        w.write_u64(turn_id)?;
        w.write_bytes(b",\"status\":")?;
        w.write_json_str(status.as_str())?;
        if let Some(code) = error_code {
            w.write_bytes(b",\"error_code\":")?;
            w.write_json_str(code.as_str())?;
        }
        if let Some(msg) = message {
            w.write_bytes(b",\"message\":")?;
            w.write_json_str(msg)?;
        }
        if let Some(fr) = finish_reason {
            w.write_bytes(b",\"finish_reason\":")?;
            w.write_json_str(fr)?;
        }
        w.write_bytes(b",\"usage\":{\"prompt_tokens\":")?;
        w.write_u64(u64::from(usage.prompt_tokens))?;
        w.write_bytes(b",\"completion_tokens\":")?;
        w.write_u64(u64::from(usage.completion_tokens))?;
        w.write_bytes(b",\"reasoning_tokens\":")?;
        w.write_u64(u64::from(usage.reasoning_tokens))?;
        w.write_bytes(b",\"cache_hit\":")?;
        w.write_u64(u64::from(usage.cache_hit))?;
        w.write_bytes(b",\"cache_miss\":")?;
        w.write_u64(u64::from(usage.cache_miss))?;
        w.write_bytes(b"}}}\n")
    })()?;
    Ok(w.len())
}

/// Model descriptor returned in `model.list`.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct ModelEntry<'a> {
    pub id: &'a str,
    pub context_window: u32,
    /// Provider cap on input tokens when below `context_window`.
    pub input_limit: Option<u32>,
    pub max_output: u32,
    pub supports_reasoning: bool,
    pub supports_tools: bool,
    pub input: &'a [&'a str],
    pub output: &'a [&'a str],
    pub temperature: Option<bool>,
    /// Reasoning efforts accepted by the model; empty omits the field.
    pub efforts: &'a [&'a str],
}

/// Writes `model.list` result line.
pub fn write_model_list_result(
    out: &mut [u8],
    id: u64,
    models: &[ModelEntry<'_>],
) -> Result<usize, ErrorCode> {
    let mut w = FixedBuf::new(out);
    (|| -> Result<(), JsonError> {
        w.write_bytes(b"{\"id\":")?;
        w.write_u64(id)?;
        w.write_bytes(b",\"result\":{\"models\":[")?;
        for (i, m) in models.iter().enumerate() {
            if i > 0 {
                w.push(b',')?;
            }
            w.write_bytes(b"{\"id\":")?;
            w.write_json_str(m.id)?;
            w.write_bytes(b",\"context_window\":")?;
            w.write_u64(u64::from(m.context_window))?;
            if let Some(limit) = m.input_limit {
                w.write_bytes(b",\"input_limit\":")?;
                w.write_u64(u64::from(limit))?;
            }
            w.write_bytes(b",\"max_output\":")?;
            w.write_u64(u64::from(m.max_output))?;
            w.write_bytes(b",\"supports_reasoning\":")?;
            w.write_bool(m.supports_reasoning)?;
            w.write_bytes(b",\"supports_tools\":")?;
            w.write_bool(m.supports_tools)?;
            w.write_bytes(b",\"input\":[")?;
            for (j, v) in m.input.iter().enumerate() {
                if j > 0 {
                    w.push(b',')?;
                }
                w.write_json_str(v)?;
            }
            w.write_bytes(b"],\"output\":[")?;
            for (j, v) in m.output.iter().enumerate() {
                if j > 0 {
                    w.push(b',')?;
                }
                w.write_json_str(v)?;
            }
            w.push(b']')?;
            if let Some(temp) = m.temperature {
                w.write_bytes(b",\"temperature\":")?;
                w.write_bool(temp)?;
            }
            if !m.efforts.is_empty() {
                w.write_bytes(b",\"efforts\":[")?;
                for (j, e) in m.efforts.iter().enumerate() {
                    if j > 0 {
                        w.push(b',')?;
                    }
                    w.write_json_str(e)?;
                }
                w.push(b']')?;
            }
            w.push(b'}')?;
        }
        w.write_bytes(b"]}}\n")
    })()?;
    Ok(w.len())
}

/// Writes `model.get` / `model.set` / `effort.set` result line.
pub fn write_model_state_result(
    out: &mut [u8],
    id: u64,
    session_id: u64,
    model: &str,
    effort: &str,
) -> Result<usize, ErrorCode> {
    let mut w = FixedBuf::new(out);
    (|| -> Result<(), JsonError> {
        w.write_bytes(b"{\"id\":")?;
        w.write_u64(id)?;
        w.write_bytes(b",\"result\":{\"session_id\":")?;
        w.write_u64(session_id)?;
        w.write_bytes(b",\"model\":")?;
        w.write_json_str(model)?;
        w.write_bytes(b",\"effort\":")?;
        w.write_json_str(effort)?;
        w.write_bytes(b"}}\n")
    })()?;
    Ok(w.len())
}

/// Writes `metrics.snapshot` result line.
pub fn write_metrics_snapshot_result(
    out: &mut [u8],
    id: u64,
    session_id: u64,
    m: &Metrics,
    wal_bytes: u64,
) -> Result<usize, ErrorCode> {
    let mut w = FixedBuf::new(out);
    (|| -> Result<(), JsonError> {
        w.write_bytes(b"{\"id\":")?;
        w.write_u64(id)?;
        w.write_bytes(b",\"result\":{\"session_id\":")?;
        w.write_u64(session_id)?;
        w.write_bytes(b",\"context_tokens\":")?;
        w.write_u64(u64::from(m.context_tokens))?;
        w.write_bytes(b",\"speed_tps\":")?;
        w.write_fixed_f64(m.speed_tps, 2)?;
        w.write_bytes(b",\"in_tokens\":")?;
        w.write_u64(m.in_tokens)?;
        w.write_bytes(b",\"out_tokens\":")?;
        w.write_u64(m.out_tokens)?;
        w.write_bytes(b",\"cache_hit\":")?;
        w.write_u64(m.cache_hit)?;
        w.write_bytes(b",\"cache_miss\":")?;
        w.write_u64(m.cache_miss)?;
        w.write_bytes(b",\"cost_usd\":")?;
        w.write_fixed_f64(m.cost_usd, 6)?;
        w.write_bytes(b",\"wal_bytes\":")?;
        w.write_u64(wal_bytes)?;
        w.write_bytes(b"}}\n")
    })()?;
    Ok(w.len())
}

/// One diagnostic ring entry emitted in `logs.tail`.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct LogEntryView<'a> {
    pub seq: u64,
    pub ts_ms: u64,
    pub level: &'a str,
    pub session_id: u64,
    pub msg: &'a str,
}

/// Writes `logs.tail` result line.
pub fn write_logs_tail_result(
    out: &mut [u8],
    id: u64,
    entries: &[LogEntryView<'_>],
) -> Result<usize, ErrorCode> {
    let mut w = FixedBuf::new(out);
    (|| -> Result<(), JsonError> {
        w.write_bytes(b"{\"id\":")?;
        w.write_u64(id)?;
        w.write_bytes(b",\"result\":{\"entries\":[")?;
        for (i, e) in entries.iter().enumerate() {
            if i > 0 {
                w.push(b',')?;
            }
            w.write_bytes(b"{\"seq\":")?;
            w.write_u64(e.seq)?;
            w.write_bytes(b",\"ts_ms\":")?;
            w.write_u64(e.ts_ms)?;
            w.write_bytes(b",\"level\":")?;
            w.write_json_str(e.level)?;
            w.write_bytes(b",\"session_id\":")?;
            w.write_u64(e.session_id)?;
            w.write_bytes(b",\"msg\":")?;
            w.write_json_str(e.msg)?;
            w.push(b'}')?;
        }
        w.write_bytes(b"]}}\n")
    })()?;
    Ok(w.len())
}

/// One WAL audit entry emitted in `audit.tail`.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct AuditEntryView<'a> {
    pub lsn: u64,
    pub ts_ms: u64,
    pub kind: u8,
    pub detail: &'a str,
}

/// Writes `audit.tail` result line.
pub fn write_audit_tail_result(
    out: &mut [u8],
    id: u64,
    session_id: u64,
    entries: &[AuditEntryView<'_>],
) -> Result<usize, ErrorCode> {
    let mut w = FixedBuf::new(out);
    (|| -> Result<(), JsonError> {
        w.write_bytes(b"{\"id\":")?;
        w.write_u64(id)?;
        w.write_bytes(b",\"result\":{\"session_id\":")?;
        w.write_u64(session_id)?;
        w.write_bytes(b",\"entries\":[")?;
        for (i, e) in entries.iter().enumerate() {
            if i > 0 {
                w.push(b',')?;
            }
            w.write_bytes(b"{\"lsn\":")?;
            w.write_u64(e.lsn)?;
            w.write_bytes(b",\"ts_ms\":")?;
            w.write_u64(e.ts_ms)?;
            w.write_bytes(b",\"kind\":")?;
            w.write_u64(u64::from(e.kind))?;
            w.write_bytes(b",\"detail\":")?;
            w.write_json_str(e.detail)?;
            w.push(b'}')?;
        }
        w.write_bytes(b"]}}\n")
    })()?;
    Ok(w.len())
}

/// Writes a `permissions.prompt` notification line for interactive `ask` tools.
pub fn write_permissions_prompt(
    out: &mut [u8],
    permission_id: u64,
    session_id: u64,
    tool: &str,
    subject: &str,
    expires_at_ms: u64,
) -> Result<usize, ErrorCode> {
    let mut w = FixedBuf::new(out);
    (|| -> Result<(), JsonError> {
        w.write_bytes(b"{\"method\":\"permissions.prompt\",\"params\":{\"permission_id\":")?;
        w.write_u64(permission_id)?;
        w.write_bytes(b",\"session_id\":")?;
        w.write_u64(session_id)?;
        w.write_bytes(b",\"tool\":")?;
        w.write_json_str(tool)?;
        w.write_bytes(b",\"subject\":")?;
        w.write_json_str(subject)?;
        w.write_bytes(b",\"expires_at_ms\":")?;
        w.write_u64(expires_at_ms)?;
        w.write_bytes(b"}}\n")
    })()?;
    Ok(w.len())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ir::{Span, SpanRange};
    use std::string::String;
    use tear_pbt::prelude::*;

    #[test]
    fn hello_roundtrips_with_serde_json_validation() {
        let req = br#"{"id":1,"method":"hello","params":{"proto":"mcd/1","adapter":"telegram","prompt_timeout_s":120,"caps":{"supports_edit":true,"edit_rate_hz":1,"max_message_size":4096,"size_unit":"utf16","media_in":["image","pdf","audio"],"media_out":["text","image","file"],"supports_interactive_prompt":true}}}"#;
        let env = parse_request_line(req).unwrap();
        assert_eq!(env.id, Some(1));
        assert_eq!(env.method, Method::Hello);

        let hello = parse_hello_params(env.params_raw).unwrap();
        assert_eq!(hello.proto, "mcd/1");
        assert_eq!(hello.adapter, "telegram");
        assert_eq!(hello.prompt_timeout_s, 120);
        assert_eq!(hello.caps, CapMatrix::telegram());

        let negotiated = CapMatrix::negotiate(hello.caps, CapMatrix::daemon_default());
        let mut out = [0u8; 1024];
        let n = write_hello_result(&mut out, 1, "0.1.0", 4, false, true, &negotiated).unwrap();
        let line = core::str::from_utf8(&out[..n]).unwrap();
        assert!(line.ends_with('\n'));
        let parsed: serde_json::Value = serde_json::from_str(line).unwrap();
        assert_eq!(parsed["result"]["proto"], "mcd/1");
        assert_eq!(parsed["result"]["yolo"], true);
        assert_eq!(parsed["result"]["caps_negotiated"]["size_unit"], "utf16");
    }

    #[test]
    fn session_close_method_and_result_roundtrip() {
        let env =
            parse_request_line(br#"{"id":9,"method":"session.close","params":{"name":"alpha"}}"#)
                .unwrap();
        assert_eq!(env.method, Method::SessionClose);
        let sel = parse_session_selector(env.params_raw).unwrap();
        assert_eq!(sel.name.unwrap().as_unescaped_str(), Some("alpha"));
        let mut out = [0u8; 128];
        let n = write_session_closed_result(&mut out, 9, true, "alpha").unwrap();
        let v: serde_json::Value = serde_json::from_slice(&out[..n]).unwrap();
        assert_eq!(v["result"]["closed"], true);
        assert_eq!(v["result"]["name"], "alpha");
    }

    #[test]
    fn mcp_list_method_and_result_roundtrip() {
        let env = parse_request_line(br#"{"id":11,"method":"mcp.list","params":{}}"#).unwrap();
        assert_eq!(env.method, Method::McpList);
        assert_eq!(Method::McpList.as_str(), "mcp.list");
        let mut out = [0u8; 256];
        let servers = [
            McpServerStatus {
                name: "docs",
                status: "connected",
                error: None,
            },
            McpServerStatus {
                name: "bad",
                status: "failed",
                error: Some("spawn failed \"x\"\n"),
            },
        ];
        let n = write_mcp_list_result(&mut out, 11, &servers).unwrap();
        let v: serde_json::Value = serde_json::from_slice(&out[..n]).unwrap();
        assert_eq!(v["result"]["servers"][0]["name"], "docs");
        assert_eq!(v["result"]["servers"][0]["status"], "connected");
        assert!(v["result"]["servers"][0].get("error").is_none());
        assert_eq!(v["result"]["servers"][1]["status"], "failed");
        assert_eq!(v["result"]["servers"][1]["error"], "spawn failed \"x\"\n");
    }

    #[test]
    fn unknown_method_returns_unsupported() {
        let req = br#"{"id":7,"method":"future.op","params":{}}"#;
        assert_eq!(parse_request_line(req), Err(ErrorCode::Unsupported));
    }

    #[test]
    fn permissions_reply_and_audit_limits_parse_cleanly() {
        let rep =
            parse_permissions_reply(br#"{"permission_id":42,"decision":"allow_session"}"#).unwrap();
        assert_eq!(rep.permission_id, 42);
        assert_eq!(rep.decision, PermissionDecision::AllowSession);

        let tail = parse_audit_tail(br#"{"session_id":9,"since_lsn":5,"limit":99999}"#).unwrap();
        assert_eq!(tail.session_id, 9);
        assert_eq!(tail.since_lsn, 5);
        assert_eq!(tail.limit, MAX_AUDIT_TAIL_LIMIT);
    }

    #[test]
    fn writers_emit_valid_ndjson_for_ir_health_and_errors() {
        let backing = b"rustfn main() {}";
        let spans = [Span {
            kind: SpanKind::Plain,
            text: SpanRange::new(4, 12),
        }];
        let block = MessageBlock {
            kind: BlockKind::Code {
                lang: SpanRange::new(0, 4),
            },
            spans: &spans,
        };
        let mut buf = [0u8; 1024];
        let n = write_turn_delta(&mut buf, 3, 9, &block, backing).unwrap();
        let v: serde_json::Value = serde_json::from_slice(&buf[..n]).unwrap();
        assert_eq!(v["method"], "turn.delta");
        assert_eq!(v["params"]["seq"], 9);
        assert_eq!(v["params"]["block"]["lang"], "rust");
        assert_eq!(v["params"]["block"]["spans"][0]["text"], "fn main() {}");

        let rn = write_turn_reset(&mut buf, 42).unwrap();
        let rv: serde_json::Value = serde_json::from_slice(&buf[..rn]).unwrap();
        assert_eq!(rv["method"], "turn.reset");
        assert_eq!(rv["params"]["turn_id"], 42);

        let en = write_error(&mut buf, Some(5), ErrorCode::Busy, "queue full").unwrap();
        let ev: serde_json::Value = serde_json::from_slice(&buf[..en]).unwrap();
        assert_eq!(ev["error"]["code"], "E_BUSY");

        let h = HealthSnapshot {
            daemon_version: "0.1.0",
            uptime_ms: 123,
            landlock_abi: 4,
            cgroup_kill: false,
            yolo: false,
            wal_bytes: 4096,
            sessions_active: 1,
            sessions_idle: 2,
            rss_kb: 1100,
            pss_kb: 1050,
            uss_kb: 1000,
        };
        let hn = write_health_result(&mut buf, 8, &h).unwrap();
        let hv: serde_json::Value = serde_json::from_slice(&buf[..hn]).unwrap();
        assert_eq!(hv["result"]["uss_kb"], 1000);
        assert_eq!(hv["result"]["landlock_abi"], 4);
    }

    #[tear_pbt::test]
    fn turn_delta_json_escaping_always_roundtrips_through_serde_json(
        _cx: &mut PropCx,
        turn_id: u64,
        seq: u64,
        text: String,
    ) {
        let truncated: String = text.chars().take(256).collect();
        let bytes = truncated.as_bytes();
        let spans = [Span {
            kind: SpanKind::Plain,
            text: SpanRange::new(0, bytes.len() as u32),
        }];
        let block = MessageBlock {
            kind: BlockKind::Text,
            spans: &spans,
        };
        let mut out = [0u8; 4096];
        let n = write_turn_delta(&mut out, turn_id, seq, &block, bytes).unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&out[..n]).unwrap();
        prop_assert_eq!(parsed["params"]["turn_id"].as_u64(), Some(turn_id));
        prop_assert_eq!(parsed["params"]["seq"].as_u64(), Some(seq));
        prop_assert_eq!(
            parsed["params"]["block"]["spans"][0]["text"].as_str(),
            Some(truncated.as_str())
        );
    }

    #[test]
    fn phase1_parsers_and_writers_roundtrip_via_serde_json() {
        let mut scratch = [0u8; 256];
        let ts = parse_turn_send(br#"{"session":"alpha","prompt":"hi\n\"m\""}"#).unwrap();
        assert_eq!(ts.selector.name.unwrap().as_unescaped_str(), Some("alpha"));
        assert_eq!(ts.prompt.as_unescaped_str(), None);
        assert_eq!(ts.prompt.unescape_into(&mut scratch).unwrap(), "hi\n\"m\"");
        assert_eq!(ts.media_slice(), &[] as &[u64]);
        assert_eq!(
            parse_turn_send(br#"{"prompt":""}"#),
            Err(ErrorCode::BadRequest)
        );
        let with_media =
            parse_turn_send(br#"{"session":"alpha","prompt":"","media_ids":[7,9]}"#).unwrap();
        assert_eq!(with_media.media_slice(), &[7, 9]);
        assert_eq!(with_media.prompt.unescape_into(&mut scratch).unwrap(), "");
        assert_eq!(
            parse_turn_send(br#"{"prompt":"x","media_ids":[0]}"#),
            Err(ErrorCode::BadRequest)
        );

        let rn = parse_session_rename(br#"{"session_id":2,"new_name":"beta"}"#).unwrap();
        assert_eq!(rn.selector.session_id, Some(2));
        assert_eq!(rn.new_name.as_unescaped_str(), Some("beta"));

        let ms = parse_model_set(br#"{"name":"alpha","model":"deepseek-chat"}"#).unwrap();
        assert_eq!(ms.model.as_unescaped_str(), Some("deepseek-chat"));

        let mut out = [0u8; 1024];
        let n = write_turn_done(
            &mut out,
            1,
            2,
            TurnStatus::Error,
            Some(ErrorCode::Unsupported),
            Some("tools disabled in phase 1"),
            Some("tool_calls"),
            &Usage {
                prompt_tokens: 10,
                completion_tokens: 5,
                reasoning_tokens: 2,
                cache_hit: 8,
                cache_miss: 2,
            },
        )
        .unwrap();
        let dv: serde_json::Value = serde_json::from_slice(&out[..n]).unwrap();
        assert_eq!(dv["method"], "turn.done");
        assert_eq!(dv["params"]["error_code"], "E_UNSUPPORTED");

        let mn = write_metrics_snapshot_result(
            &mut out,
            3,
            1,
            &Metrics {
                context_tokens: 100,
                speed_tps: 42.5,
                in_tokens: 100,
                out_tokens: 50,
                cache_hit: 80,
                cache_miss: 20,
                cost_usd: 0.001234,
            },
            4096,
        )
        .unwrap();
        let mv: serde_json::Value = serde_json::from_slice(&out[..mn]).unwrap();
        assert_eq!(mv["result"]["wal_bytes"], 4096);
        assert!(mv["result"]["speed_tps"].as_f64().unwrap() > 42.4);

        assert!(is_valid_session_name("alpha_1.test-2"));
        assert!(!is_valid_session_name(".."));
        assert!(!is_valid_session_name("bad/name"));
    }
}
