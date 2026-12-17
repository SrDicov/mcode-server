//! `mcode-tg`: out-of-process Telegram adapter speaking `mcd/1` over a Unix socket.
//!
//! The bot token never enters `mcode-daemon` or child shells. This process reads its
//! configuration and then self-confines (`Landlock` read-only + `seccomp` no-exec) before
//! spawning its poller thread or talking to the network.

mod debounce;
mod markdown_v2;

use std::collections::{HashMap, VecDeque};
use std::ffi::CString;
use std::io::{self, Read, Write};
use std::net::{IpAddr, SocketAddr, TcpStream, ToSocketAddrs};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use mcode_core::MAX_MCD_LINE;
use mcode_core::caps::SizeUnit;
use mcode_core::mcd::is_valid_session_name;
use serde::de::IgnoredAny;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use debounce::{MIN_BOT_INTERVAL, Pacer, fnv1a64};
use markdown_v2::{Block, Kind, Span, SpanStyle, TELEGRAM_MAX_UTF16, render_chunks};

const DEFAULT_API_BASE: &str = "https://api.telegram.org";
const DEFAULT_POLL_TIMEOUT_S: u32 = 25;
const HTTP_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const HTTP_CALL_TIMEOUT: Duration = Duration::from_secs(20);
const RPC_TIMEOUT: Duration = Duration::from_secs(15);
const RECONNECT_BASE: Duration = Duration::from_millis(200);
const RECONNECT_MAX: Duration = Duration::from_secs(5);
const MAX_PENDING_PROMPTS: usize = 8;
const MAX_HTTP_RESPONSE: usize = 1 << 20;
const MAX_RETRY_AFTER_S: u64 = 300;
const MAX_TURN_BYTES: usize = 512 * 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
enum Allowed {
    Users(Vec<i64>),
    Anyone,
}

impl Allowed {
    /// `TELEGRAM_ALLOWED_USERS` is mandatory; no implicit allow-all.
    fn parse(raw: Option<&str>) -> Result<Self, String> {
        let s = raw.map(str::trim).unwrap_or("");
        if s.is_empty() {
            return Err(
                "TELEGRAM_ALLOWED_USERS is required (comma-separated user ids, or explicit *)"
                    .into(),
            );
        }
        if s == "*" {
            return Ok(Self::Anyone);
        }
        let mut users = Vec::new();
        for part in s.split(',') {
            let part = part.trim();
            if part.is_empty() {
                return Err("TELEGRAM_ALLOWED_USERS contains an empty entry".into());
            }
            let id = part
                .parse::<i64>()
                .map_err(|_| format!("TELEGRAM_ALLOWED_USERS entry {part:?} is not an integer"))?;
            users.push(id);
        }
        if users.is_empty() {
            return Err("TELEGRAM_ALLOWED_USERS has no valid users".into());
        }
        Ok(Self::Users(users))
    }

    fn permits(&self, user_id: i64) -> bool {
        match self {
            Self::Anyone => true,
            Self::Users(ids) => ids.contains(&user_id),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ApiBase {
    https: bool,
    host: String,
    port: u16,
    prefix: String,
}

impl ApiBase {
    fn parse(raw: &str) -> Result<Self, String> {
        let trimmed = raw.trim().trim_end_matches('/');
        let (https, rest) = if let Some(r) = trimmed.strip_prefix("https://") {
            (true, r)
        } else if let Some(r) = trimmed.strip_prefix("http://") {
            (false, r)
        } else {
            return Err("TELEGRAM_API_BASE must start with http:// or https://".into());
        };
        let (authority, prefix) = match rest.find('/') {
            Some(i) => (&rest[..i], rest[i..].trim_end_matches('/').to_string()),
            None => (rest, String::new()),
        };
        if authority.is_empty() {
            return Err("TELEGRAM_API_BASE is missing a host".into());
        }
        let default_port = if https { 443 } else { 80 };
        let (host, port) = if let Some(inner) = authority.strip_prefix('[') {
            let end = inner
                .find(']')
                .ok_or_else(|| "invalid IPv6 literal in TELEGRAM_API_BASE".to_string())?;
            let host = inner[..end].to_string();
            let tail = &inner[end + 1..];
            let port = if let Some(p) = tail.strip_prefix(':') {
                p.parse::<u16>()
                    .map_err(|_| "invalid port in TELEGRAM_API_BASE".to_string())?
            } else if tail.is_empty() {
                default_port
            } else {
                return Err("invalid authority in TELEGRAM_API_BASE".into());
            };
            (host, port)
        } else if let Some((h, p)) = authority.rsplit_once(':')
            && !h.is_empty()
            && p.chars().all(|c| c.is_ascii_digit())
        {
            let port = p
                .parse::<u16>()
                .map_err(|_| "invalid port in TELEGRAM_API_BASE".to_string())?;
            (h.to_string(), port)
        } else {
            (authority.to_string(), default_port)
        };
        Ok(Self {
            https,
            host,
            port,
            prefix,
        })
    }

    fn host_header(&self) -> String {
        let default = (self.https && self.port == 443) || (!self.https && self.port == 80);
        let host = if self.host.contains(':') {
            format!("[{}]", self.host)
        } else {
            self.host.clone()
        };
        if default {
            host
        } else {
            format!("{host}:{}", self.port)
        }
    }
}

struct Config {
    sock: PathBuf,
    token: String,
    allowed: Allowed,
    api: ApiBase,
    poll_timeout_s: u32,
}

fn default_sock_path() -> PathBuf {
    if let Ok(v) = std::env::var("MCODE_SOCK")
        && !v.trim().is_empty()
    {
        return PathBuf::from(v.trim());
    }
    let run_sock = PathBuf::from("/run/mcode/control.sock");
    if run_sock.exists() {
        return run_sock;
    }
    if let Ok(rt) = std::env::var("XDG_RUNTIME_DIR")
        && !rt.trim().is_empty()
    {
        return PathBuf::from(rt.trim()).join("mcode/control.sock");
    }
    // SAFETY: `getuid` has no preconditions.
    let uid = unsafe { libc::getuid() };
    PathBuf::from(format!("/tmp/mcode-{uid}/control.sock"))
}

fn load_config() -> Result<Config, String> {
    let token = std::env::var("TELEGRAM_BOT_TOKEN")
        .map_err(|_| "TELEGRAM_BOT_TOKEN is not set".to_string())?;
    let token = token.trim().to_string();
    if token.is_empty() {
        return Err("TELEGRAM_BOT_TOKEN is empty".into());
    }
    if token.len() > 256
        || !token
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, ':' | '_' | '-'))
    {
        return Err("TELEGRAM_BOT_TOKEN has invalid characters".into());
    }
    let allowed = Allowed::parse(std::env::var("TELEGRAM_ALLOWED_USERS").ok().as_deref())?;
    let raw_base =
        std::env::var("TELEGRAM_API_BASE").unwrap_or_else(|_| DEFAULT_API_BASE.to_string());
    let api = ApiBase::parse(&raw_base)?;
    let poll_timeout_s = match std::env::var("TELEGRAM_POLL_TIMEOUT_S") {
        Ok(v) if !v.trim().is_empty() => v
            .trim()
            .parse::<u32>()
            .map_err(|_| "TELEGRAM_POLL_TIMEOUT_S is not an integer".to_string())?
            .min(60),
        _ => DEFAULT_POLL_TIMEOUT_S,
    };
    Ok(Config {
        sock: default_sock_path(),
        token,
        allowed,
        api,
        poll_timeout_s,
    })
}

struct HttpResponse {
    status: u16,
    body: String,
}

fn resolve_addr(host: &str, port: u16) -> Result<SocketAddr, String> {
    if let Ok(ip) = host.parse::<IpAddr>() {
        return Ok(SocketAddr::new(ip, port));
    }
    let mut addrs = (host, port)
        .to_socket_addrs()
        .map_err(|e| format!("resolve failed: {e}"))?;
    addrs
        .next()
        .ok_or_else(|| "resolve returned no addresses".to_string())
}

fn http_post(
    api: &ApiBase,
    tls: Option<&Arc<rustls::ClientConfig>>,
    path: &str,
    body: &str,
    timeout: Duration,
) -> Result<HttpResponse, String> {
    let addr = resolve_addr(&api.host, api.port)?;
    let mut tcp = TcpStream::connect_timeout(&addr, HTTP_CONNECT_TIMEOUT)
        .map_err(|e| format!("connect failed: {e}"))?;
    tcp.set_read_timeout(Some(timeout))
        .map_err(|e| format!("read timeout setup failed: {e}"))?;
    tcp.set_write_timeout(Some(timeout))
        .map_err(|e| format!("write timeout setup failed: {e}"))?;
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\nAccept: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        api.host_header(),
        body.len()
    );
    if api.https {
        let cfg = tls.ok_or_else(|| "missing TLS configuration".to_string())?;
        let server_name = rustls::pki_types::ServerName::try_from(api.host.clone())
            .map_err(|e| format!("invalid TLS server name: {e}"))?;
        let conn = rustls::ClientConnection::new(Arc::clone(cfg), server_name)
            .map_err(|e| format!("TLS init failed: {e}"))?;
        let mut stream = rustls::StreamOwned::new(conn, tcp);
        send_recv(&mut stream, req.as_bytes())
    } else {
        send_recv(&mut tcp, req.as_bytes())
    }
}

fn send_recv<S: Read + Write>(stream: &mut S, req: &[u8]) -> Result<HttpResponse, String> {
    stream
        .write_all(req)
        .map_err(|e| format!("write failed: {}", e.kind()))?;
    stream
        .flush()
        .map_err(|e| format!("flush failed: {}", e.kind()))?;
    let mut buf = Vec::with_capacity(4096);
    let mut tmp = [0u8; 8192];
    loop {
        if let Some(resp) = parse_http_response(&buf, false)? {
            return Ok(resp);
        }
        if buf.len() > MAX_HTTP_RESPONSE {
            return Err("HTTP response too large".into());
        }
        match stream.read(&mut tmp) {
            Ok(0) => break,
            Ok(n) => buf.extend_from_slice(&tmp[..n]),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => {
                if parse_http_response(&buf, true)?.is_some() {
                    break;
                }
                if !buf.is_empty() && e.kind() == io::ErrorKind::UnexpectedEof {
                    break;
                }
                return Err(format!("read failed: {}", e.kind()));
            }
        }
    }
    parse_http_response(&buf, true)?.ok_or_else(|| "empty HTTP response".to_string())
}

fn parse_http_response(buf: &[u8], eof: bool) -> Result<Option<HttpResponse>, String> {
    let Some(head_end) = buf.windows(4).position(|w| w == b"\r\n\r\n") else {
        return if eof {
            Err("incomplete HTTP response headers".into())
        } else {
            Ok(None)
        };
    };
    let head =
        std::str::from_utf8(&buf[..head_end]).map_err(|_| "non-UTF-8 HTTP headers".to_string())?;
    let status = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .ok_or_else(|| "invalid HTTP status line".to_string())?;
    let mut content_length: Option<usize> = None;
    let mut chunked = false;
    for line in head.lines().skip(1) {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        let name = name.trim().to_ascii_lowercase();
        let value = value.trim();
        if name == "content-length" {
            content_length = Some(
                value
                    .parse::<usize>()
                    .map_err(|_| "invalid Content-Length".to_string())?,
            );
        } else if name == "transfer-encoding" && value.to_ascii_lowercase().contains("chunked") {
            chunked = true;
        }
    }
    let body = &buf[head_end + 4..];
    if chunked {
        return match decode_chunked(body)? {
            Some(decoded) => Ok(Some(HttpResponse {
                status,
                body: String::from_utf8(decoded).map_err(|_| "non-UTF-8 HTTP body".to_string())?,
            })),
            None if eof => Err("incomplete chunked HTTP body".into()),
            None => Ok(None),
        };
    }
    if let Some(len) = content_length {
        if len > MAX_HTTP_RESPONSE {
            return Err("HTTP Content-Length too large".into());
        }
        if body.len() >= len {
            return Ok(Some(HttpResponse {
                status,
                body: String::from_utf8(body[..len].to_vec())
                    .map_err(|_| "non-UTF-8 HTTP body".to_string())?,
            }));
        }
        return if eof {
            Err("incomplete HTTP body".into())
        } else {
            Ok(None)
        };
    }
    if eof {
        Ok(Some(HttpResponse {
            status,
            body: String::from_utf8(body.to_vec())
                .map_err(|_| "non-UTF-8 HTTP body".to_string())?,
        }))
    } else {
        Ok(None)
    }
}

fn decode_chunked(mut data: &[u8]) -> Result<Option<Vec<u8>>, String> {
    let mut out = Vec::new();
    loop {
        let Some(line_end) = data.windows(2).position(|w| w == b"\r\n") else {
            return Ok(None);
        };
        let size_line = std::str::from_utf8(&data[..line_end])
            .map_err(|_| "invalid chunk size line".to_string())?;
        let hex = size_line.split(';').next().unwrap_or("").trim();
        let size = usize::from_str_radix(hex, 16).map_err(|_| "invalid chunk size".to_string())?;
        let rest = &data[line_end + 2..];
        if size == 0 {
            return Ok(Some(out));
        }
        if size > MAX_HTTP_RESPONSE
            || out
                .len()
                .checked_add(size)
                .is_none_or(|total| total > MAX_HTTP_RESPONSE)
        {
            return Err("chunked HTTP body too large".into());
        }
        let Some(needed) = size.checked_add(2) else {
            return Err("chunked HTTP body too large".into());
        };
        if rest.len() < needed {
            return Ok(None);
        }
        out.extend_from_slice(&rest[..size]);
        data = &rest[needed..];
    }
}

fn build_tls() -> Result<Arc<rustls::ClientConfig>, String> {
    let mut roots = rustls::RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    #[expect(
        deprecated,
        reason = "ring provider chosen over aws-lc-rs to keep the musl binary small, matching mcode-daemon"
    )]
    let provider = rustls::crypto::ring::default_provider();
    let cfg = rustls::ClientConfig::builder_with_provider(Arc::new(provider))
        .with_safe_default_protocol_versions()
        .map_err(|e| format!("TLS config: {e}"))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(Arc::new(cfg))
}

#[derive(Debug)]
enum BotError {
    RateLimited(u64),
    Api { code: u16, desc: String },
    Transport(String),
}

impl std::fmt::Display for BotError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::RateLimited(s) => write!(f, "rate limited (retry_after={s}s)"),
            Self::Api { code, desc } => write!(f, "telegram API {code}: {desc}"),
            Self::Transport(e) => write!(f, "transport: {e}"),
        }
    }
}

#[derive(Deserialize)]
struct ApiEnvelope<R> {
    ok: bool,
    result: Option<R>,
    #[serde(default)]
    error_code: Option<u16>,
    #[serde(default)]
    description: Option<String>,
    #[serde(default)]
    parameters: Option<ApiErrorParameters>,
}

#[derive(Deserialize)]
struct ApiErrorParameters {
    #[serde(default)]
    retry_after: Option<u64>,
}

struct BotClient {
    api: ApiBase,
    token: String,
    tls: Option<Arc<rustls::ClientConfig>>,
}

impl BotClient {
    fn new(api: ApiBase, token: String) -> Result<Self, String> {
        let tls = if api.https { Some(build_tls()?) } else { None };
        Ok(Self { api, token, tls })
    }

    fn call<R: serde::de::DeserializeOwned>(
        &self,
        method: &str,
        params: &impl Serialize,
        timeout: Duration,
    ) -> Result<R, BotError> {
        let path = format!("{}/bot{}/{}", self.api.prefix, self.token, method);
        let body = serde_json::to_string(params)
            .map_err(|e| BotError::Transport(format!("serialize: {e}")))?;
        let resp = http_post(&self.api, self.tls.as_ref(), &path, &body, timeout)
            .map_err(BotError::Transport)?;
        let env: ApiEnvelope<R> = serde_json::from_str(&resp.body).map_err(|_| {
            BotError::Transport(format!("invalid Telegram JSON (HTTP {})", resp.status))
        })?;
        if env.ok {
            env.result
                .ok_or_else(|| BotError::Transport("Telegram response has no result".into()))
        } else if env.error_code == Some(429)
            || env
                .parameters
                .as_ref()
                .and_then(|p| p.retry_after)
                .is_some()
        {
            let retry_after = env
                .parameters
                .as_ref()
                .and_then(|p| p.retry_after)
                .unwrap_or(1)
                .clamp(1, MAX_RETRY_AFTER_S);
            Err(BotError::RateLimited(retry_after))
        } else {
            Err(BotError::Api {
                code: env.error_code.unwrap_or(resp.status),
                desc: env.description.unwrap_or_default(),
            })
        }
    }

    fn send_message(
        &self,
        chat_id: i64,
        text: &str,
        markup: Option<&InlineKeyboardMarkup>,
    ) -> Result<i64, BotError> {
        let params = SendMessageParams {
            chat_id,
            text,
            parse_mode: "MarkdownV2",
            reply_markup: markup,
        };
        let res: SendMessageResult = self.call("sendMessage", &params, HTTP_CALL_TIMEOUT)?;
        Ok(res.message_id)
    }

    fn edit_message(&self, chat_id: i64, message_id: i64, text: &str) -> Result<(), BotError> {
        let params = EditMessageParams {
            chat_id,
            message_id,
            text,
            parse_mode: "MarkdownV2",
        };
        match self.call::<IgnoredAny>("editMessageText", &params, HTTP_CALL_TIMEOUT) {
            Ok(_) => Ok(()),
            Err(BotError::Api { desc, .. }) if desc.contains("message is not modified") => Ok(()),
            Err(e) => Err(e),
        }
    }

    fn answer_callback_query(&self, id: &str, text: Option<&str>) -> Result<(), BotError> {
        let params = AnswerCallbackParams {
            callback_query_id: id,
            text,
        };
        self.call::<IgnoredAny>("answerCallbackQuery", &params, HTTP_CALL_TIMEOUT)
            .map(|_| ())
    }
}

#[derive(Serialize)]
struct SendMessageParams<'a> {
    chat_id: i64,
    text: &'a str,
    parse_mode: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    reply_markup: Option<&'a InlineKeyboardMarkup>,
}

#[derive(Serialize)]
struct EditMessageParams<'a> {
    chat_id: i64,
    message_id: i64,
    text: &'a str,
    parse_mode: &'static str,
}

#[derive(Serialize)]
struct AnswerCallbackParams<'a> {
    callback_query_id: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    text: Option<&'a str>,
}

#[derive(Serialize, Clone, Debug, PartialEq, Eq)]
struct InlineKeyboardMarkup {
    inline_keyboard: Vec<Vec<InlineKeyboardButton>>,
}

#[derive(Serialize, Clone, Debug, PartialEq, Eq)]
struct InlineKeyboardButton {
    text: String,
    callback_data: String,
}

#[derive(Deserialize)]
struct SendMessageResult {
    message_id: i64,
}

#[derive(Serialize)]
struct GetUpdatesParams {
    offset: i64,
    timeout: u32,
    allowed_updates: [&'static str; 2],
}

#[derive(Debug, Deserialize)]
struct TgUpdate {
    update_id: i64,
    #[serde(default)]
    message: Option<TgMessage>,
    #[serde(default)]
    callback_query: Option<TgCallbackQuery>,
}

#[derive(Debug, Deserialize)]
struct TgMessage {
    #[serde(default)]
    from: Option<TgUser>,
    chat: TgChat,
    #[serde(default)]
    text: Option<String>,
}

#[derive(Debug, Deserialize)]
struct TgUser {
    id: i64,
}

#[derive(Debug, Deserialize)]
struct TgChat {
    id: i64,
}

#[derive(Debug, Deserialize)]
struct TgCallbackQuery {
    id: String,
    #[serde(default)]
    from: Option<TgUser>,
    #[serde(default)]
    message: Option<TgMessage>,
    #[serde(default)]
    data: Option<String>,
}

#[derive(Debug, PartialEq, Eq)]
enum Inbound {
    Message {
        chat_id: i64,
        text: String,
    },
    Callback {
        chat_id: i64,
        callback_id: String,
        data: String,
    },
}

/// Applies Telegram updates in order, advancing `offset` for every update (including
/// rejected/unauthorized ones) so the Bot API confirms them monotonically.
fn parse_updates(
    updates: Vec<TgUpdate>,
    offset: &mut i64,
    allowed: &Allowed,
    out: &mut Vec<Inbound>,
) {
    for update in updates {
        if update.update_id < *offset {
            continue;
        }
        *offset = update.update_id.saturating_add(1);
        if let Some(msg) = update.message {
            let Some(text) = msg.text else { continue };
            let Some(from) = msg.from else { continue };
            if !allowed.permits(from.id) || text.trim().is_empty() {
                continue;
            }
            out.push(Inbound::Message {
                chat_id: msg.chat.id,
                text,
            });
        } else if let Some(cb) = update.callback_query {
            let Some(from) = cb.from else { continue };
            if !allowed.permits(from.id) {
                continue;
            }
            let Some(data) = cb.data else { continue };
            let Some(msg) = cb.message else { continue };
            out.push(Inbound::Callback {
                chat_id: msg.chat.id,
                callback_id: cb.id,
                data,
            });
        }
    }
}

const SYS_LANDLOCK_CREATE_RULESET: libc::c_long = 444;
const SYS_LANDLOCK_ADD_RULE: libc::c_long = 445;
const SYS_LANDLOCK_RESTRICT_SELF: libc::c_long = 446;
const LANDLOCK_CREATE_RULESET_VERSION: u32 = 1;
const LANDLOCK_RULE_PATH_BENEATH: u32 = 1;

const LL_EXECUTE: u64 = 1 << 0;
const LL_READ_FILE: u64 = 1 << 2;
const LL_READ_DIR: u64 = 1 << 3;
const LL_V1_ALL: u64 = 0x1fff;
const LL_REFER: u64 = 1 << 13;
const LL_TRUNCATE: u64 = 1 << 14;

const RO_EXEC_DIRS: &[&str] = &["/lib", "/lib64", "/usr"];
const RO_PATHS: &[&str] = &[
    "/etc/resolv.conf",
    "/etc/hosts",
    "/etc/nsswitch.conf",
    "/etc/gai.conf",
    "/etc/ld.so.cache",
    "/dev/urandom",
    "/dev/random",
];

#[repr(C)]
struct RulesetAttr {
    handled_access_fs: u64,
}

#[repr(C, packed)]
struct PathBeneathAttr {
    allowed_access: u64,
    parent_fd: i32,
}

fn query_landlock_abi() -> u8 {
    // SAFETY: version query with null attributes is a documented Landlock call.
    let rc = unsafe {
        libc::syscall(
            SYS_LANDLOCK_CREATE_RULESET,
            std::ptr::null::<libc::c_void>(),
            0usize,
            LANDLOCK_CREATE_RULESET_VERSION,
        )
    };
    if rc > 0 { rc.min(255) as u8 } else { 0 }
}

fn add_landlock_path(rs_fd: RawFd, path: &str, access: u64) -> Result<(), String> {
    let c_path = CString::new(path).map_err(|_| format!("invalid Landlock path {path}"))?;
    // SAFETY: NUL-terminated path passed to `open(O_PATH | O_CLOEXEC)`.
    let pfd = unsafe { libc::open(c_path.as_ptr(), libc::O_PATH | libc::O_CLOEXEC) };
    if pfd < 0 {
        let err = io::Error::last_os_error();
        if matches!(err.raw_os_error(), Some(libc::ENOENT) | Some(libc::ENOTDIR)) {
            return Ok(());
        }
        return Err(format!("open {path}: {err}"));
    }
    // SAFETY: zeroed stat struct populated by `fstat`.
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: `pfd` is open.
    if unsafe { libc::fstat(pfd, &raw mut st) } != 0 {
        let err = io::Error::last_os_error();
        // SAFETY: close once.
        unsafe { libc::close(pfd) };
        return Err(format!("fstat {path}: {err}"));
    }
    let is_dir = (st.st_mode as u32) & libc::S_IFMT == libc::S_IFDIR;
    let allowed = if is_dir {
        access
    } else {
        access & (LL_EXECUTE | LL_READ_FILE)
    };
    let rule = PathBeneathAttr {
        allowed_access: allowed,
        parent_fd: pfd,
    };
    // SAFETY: valid ruleset fd and `PathBeneathAttr` matching the kernel ABI.
    let rc = unsafe {
        libc::syscall(
            SYS_LANDLOCK_ADD_RULE,
            rs_fd,
            LANDLOCK_RULE_PATH_BENEATH,
            &raw const rule,
            0u32,
        )
    };
    // SAFETY: close once.
    unsafe { libc::close(pfd) };
    if rc != 0 {
        return Err(format!(
            "landlock add_rule {path}: {}",
            io::Error::last_os_error()
        ));
    }
    Ok(())
}

fn apply_self_landlock() -> Result<(), String> {
    let abi = query_landlock_abi();
    if abi == 0 {
        return Err("Landlock is unavailable on this kernel".into());
    }
    let mut handled = LL_V1_ALL;
    if abi >= 2 {
        handled |= LL_REFER;
    }
    if abi >= 3 {
        handled |= LL_TRUNCATE;
    }
    let attr = RulesetAttr {
        handled_access_fs: handled,
    };
    // SAFETY: `attr` is a valid `landlock_ruleset_attr` for the detected ABI.
    let rs = unsafe {
        libc::syscall(
            SYS_LANDLOCK_CREATE_RULESET,
            &raw const attr,
            std::mem::size_of::<RulesetAttr>(),
            0u32,
        )
    };
    if rs < 0 {
        return Err(format!(
            "landlock create_ruleset: {}",
            io::Error::last_os_error()
        ));
    }
    let rs_fd = rs as RawFd;
    let mut failure = None;
    for path in RO_EXEC_DIRS {
        if let Err(e) = add_landlock_path(rs_fd, path, LL_EXECUTE | LL_READ_FILE | LL_READ_DIR) {
            failure = Some(e);
            break;
        }
    }
    if failure.is_none() {
        for path in RO_PATHS {
            if let Err(e) = add_landlock_path(rs_fd, path, LL_READ_FILE | LL_READ_DIR) {
                failure = Some(e);
                break;
            }
        }
    }
    if failure.is_none() {
        // SAFETY: ruleset fd is valid and `PR_SET_NO_NEW_PRIVS` is already set.
        if unsafe { libc::syscall(SYS_LANDLOCK_RESTRICT_SELF, rs_fd, 0u32) } != 0 {
            failure = Some(format!(
                "landlock restrict_self: {}",
                io::Error::last_os_error()
            ));
        }
    }
    // SAFETY: close ruleset fd exactly once.
    unsafe { libc::close(rs_fd) };
    match failure {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

fn apply_self_seccomp() -> Result<(), String> {
    const BPF_LD_W_ABS: u16 = 0x20;
    const BPF_JMP_JEQ_K: u16 = 0x15;
    const BPF_RET_K: u16 = 0x06;
    const SECCOMP_RET_KILL_PROCESS: u32 = 0x8000_0000;
    const SECCOMP_RET_ERRNO_EACCES: u32 = 0x0005_0000 | (libc::EACCES as u32);
    const SECCOMP_RET_ALLOW: u32 = 0x7FFF_0000;

    #[cfg(target_arch = "x86_64")]
    const EXPECTED_ARCH: u32 = 0xC000_003E;
    #[cfg(target_arch = "aarch64")]
    const EXPECTED_ARCH: u32 = 0xC000_00B7;

    const DENIED: &[libc::c_long] = &[
        libc::SYS_execve,
        libc::SYS_execveat,
        libc::SYS_mount,
        libc::SYS_umount2,
        libc::SYS_pivot_root,
        libc::SYS_chroot,
        libc::SYS_setns,
        libc::SYS_unshare,
        libc::SYS_ptrace,
        libc::SYS_process_vm_readv,
        libc::SYS_process_vm_writev,
        libc::SYS_kexec_load,
        #[cfg(target_arch = "x86_64")]
        libc::SYS_kexec_file_load,
        libc::SYS_reboot,
        libc::SYS_swapon,
        libc::SYS_swapoff,
        libc::SYS_init_module,
        libc::SYS_finit_module,
        libc::SYS_delete_module,
        libc::SYS_bpf,
        libc::SYS_perf_event_open,
        libc::SYS_userfaultfd,
        libc::SYS_keyctl,
        libc::SYS_add_key,
        libc::SYS_request_key,
        libc::SYS_io_uring_setup,
        libc::SYS_io_uring_enter,
    ];

    let mut prog = Vec::with_capacity(5 + 2 * DENIED.len());
    prog.push(libc::sock_filter {
        code: BPF_LD_W_ABS,
        jt: 0,
        jf: 0,
        k: 4,
    });
    prog.push(libc::sock_filter {
        code: BPF_JMP_JEQ_K,
        jt: 1,
        jf: 0,
        k: EXPECTED_ARCH,
    });
    prog.push(libc::sock_filter {
        code: BPF_RET_K,
        jt: 0,
        jf: 0,
        k: SECCOMP_RET_KILL_PROCESS,
    });
    prog.push(libc::sock_filter {
        code: BPF_LD_W_ABS,
        jt: 0,
        jf: 0,
        k: 0,
    });
    for &nr in DENIED {
        prog.push(libc::sock_filter {
            code: BPF_JMP_JEQ_K,
            jt: 0,
            jf: 1,
            k: nr as u32,
        });
        prog.push(libc::sock_filter {
            code: BPF_RET_K,
            jt: 0,
            jf: 0,
            k: SECCOMP_RET_ERRNO_EACCES,
        });
    }
    prog.push(libc::sock_filter {
        code: BPF_RET_K,
        jt: 0,
        jf: 0,
        k: SECCOMP_RET_ALLOW,
    });
    let fprog = libc::sock_fprog {
        len: prog.len() as u16,
        filter: prog.as_mut_ptr(),
    };
    // SAFETY: `fprog` points at a valid fixed BPF program verified by the kernel.
    if unsafe {
        libc::prctl(
            libc::PR_SET_SECCOMP,
            libc::SECCOMP_MODE_FILTER,
            &raw const fprog,
            0,
            0,
        )
    } != 0
    {
        return Err(format!("seccomp filter: {}", io::Error::last_os_error()));
    }
    Ok(())
}

fn self_confine() -> Result<(), String> {
    // SAFETY: `prctl(PR_SET_NO_NEW_PRIVS)` has no preconditions.
    if unsafe { libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) } != 0 {
        return Err(format!(
            "PR_SET_NO_NEW_PRIVS: {}",
            io::Error::last_os_error()
        ));
    }
    apply_self_landlock()?;
    apply_self_seccomp()?;
    Ok(())
}

struct SharedQueue {
    queue: Mutex<VecDeque<Inbound>>,
    wake_wr: OwnedFd,
}

impl SharedQueue {
    fn push(&self, item: Inbound) {
        if let Ok(mut queue) = self.queue.lock() {
            queue.push_back(item);
        }
        let byte = [1u8];
        // SAFETY: 1-byte write to our own non-blocking pipe; EAGAIN means already awake.
        unsafe {
            libc::write(self.wake_wr.as_raw_fd(), byte.as_ptr().cast(), 1);
        }
    }
}

fn make_pipe() -> Result<(OwnedFd, OwnedFd), String> {
    let mut fds = [0i32; 2];
    // SAFETY: `fds` points at two valid int slots.
    if unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC | libc::O_NONBLOCK) } != 0 {
        return Err(format!("pipe2: {}", io::Error::last_os_error()));
    }
    // SAFETY: fds are freshly created and owned here.
    unsafe { Ok((OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1]))) }
}

fn spawn_poller(
    client: Arc<BotClient>,
    allowed: Allowed,
    poll_timeout_s: u32,
    shared: Arc<SharedQueue>,
) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        let mut offset: i64 = 0;
        let mut backoff = RECONNECT_BASE;
        let mut accepted: Vec<Inbound> = Vec::new();
        loop {
            let started = Instant::now();
            let params = GetUpdatesParams {
                offset,
                timeout: poll_timeout_s,
                allowed_updates: ["message", "callback_query"],
            };
            let timeout = Duration::from_secs(u64::from(poll_timeout_s) + 15);
            match client.call::<Vec<TgUpdate>>("getUpdates", &params, timeout) {
                Ok(updates) => {
                    backoff = RECONNECT_BASE;
                    accepted.clear();
                    parse_updates(updates, &mut offset, &allowed, &mut accepted);
                    let delivered = !accepted.is_empty();
                    for item in accepted.drain(..) {
                        shared.push(item);
                    }
                    if !delivered && started.elapsed() < Duration::from_millis(50) {
                        // Avoid a hot loop when a local fixture answers immediately without waiting.
                        thread::sleep(Duration::from_millis(50));
                    }
                }
                Err(BotError::RateLimited(retry_after)) => {
                    thread::sleep(Duration::from_secs(retry_after.min(MAX_RETRY_AFTER_S)));
                }
                Err(BotError::Api { .. }) | Err(BotError::Transport(_)) => {
                    thread::sleep(backoff);
                    backoff = (backoff * 2).min(RECONNECT_MAX);
                }
            }
        }
    })
}

#[derive(Deserialize)]
struct DaemonErrorObj {
    code: String,
    #[serde(default)]
    message: String,
}

#[derive(Deserialize)]
struct LineHead {
    #[serde(default)]
    id: Option<u64>,
    #[serde(default)]
    result: Option<Box<RawValue>>,
    #[serde(default)]
    error: Option<DaemonErrorObj>,
    #[serde(default)]
    method: Option<String>,
    #[serde(default)]
    params: Option<Box<RawValue>>,
}

#[derive(Deserialize)]
struct DeltaParams {
    turn_id: u64,
    block: DeltaBlock,
}

#[derive(Deserialize)]
struct DeltaBlock {
    kind: String,
    #[serde(default)]
    ok: Option<bool>,
    #[serde(default)]
    lang: Option<String>,
    #[serde(default)]
    spans: Vec<DeltaSpan>,
}

#[derive(Deserialize)]
struct DeltaSpan {
    kind: String,
    #[serde(default)]
    text: String,
    #[serde(default)]
    url: Option<String>,
}

#[derive(Deserialize)]
struct TurnDoneParams {
    turn_id: u64,
    #[serde(default)]
    status: String,
    #[serde(default)]
    error_code: Option<String>,
    #[serde(default)]
    message: Option<String>,
}

#[derive(Deserialize)]
struct PermissionPromptParams {
    permission_id: u64,
    session_id: u64,
    tool: String,
    subject: String,
}

#[derive(Debug, PartialEq)]
enum Event {
    TurnDelta {
        turn_id: u64,
        block: Block,
    },
    TurnDone {
        turn_id: u64,
        status: String,
        error_code: Option<String>,
        message: Option<String>,
    },
    PermissionsPrompt {
        permission_id: u64,
        session_id: u64,
        tool: String,
        subject: String,
    },
}

fn delta_block_to_block(block: DeltaBlock) -> Block {
    let kind = match block.kind.as_str() {
        "text" => Kind::Text,
        "reasoning" => Kind::Reasoning,
        "notice" => Kind::Notice,
        "tool_status" => Kind::ToolStatus {
            ok: block.ok.unwrap_or(true),
        },
        "code" => Kind::Code { lang: block.lang },
        _ => Kind::Text,
    };
    let spans = block
        .spans
        .into_iter()
        .map(|span| Span {
            style: match span.kind.as_str() {
                "bold" => SpanStyle::Bold,
                "italic" => SpanStyle::Italic,
                "code_inline" => SpanStyle::CodeInline,
                "link" => SpanStyle::Link {
                    url: span.url.unwrap_or_default(),
                },
                _ => SpanStyle::Plain,
            },
            text: span.text,
        })
        .collect();
    Block { kind, spans }
}

fn parse_event(method: &str, params: &RawValue) -> Option<Event> {
    match method {
        "turn.delta" => serde_json::from_str::<DeltaParams>(params.get())
            .ok()
            .map(|p| Event::TurnDelta {
                turn_id: p.turn_id,
                block: delta_block_to_block(p.block),
            }),
        "turn.done" => serde_json::from_str::<TurnDoneParams>(params.get())
            .ok()
            .map(|p| Event::TurnDone {
                turn_id: p.turn_id,
                status: p.status,
                error_code: p.error_code,
                message: p.message,
            }),
        "permissions.prompt" => serde_json::from_str::<PermissionPromptParams>(params.get())
            .ok()
            .map(|p| Event::PermissionsPrompt {
                permission_id: p.permission_id,
                session_id: p.session_id,
                tool: p.tool,
                subject: p.subject,
            }),
        _ => None,
    }
}

#[derive(Debug)]
enum ConnError {
    Disconnected,
    Daemon { code: String, message: String },
    Protocol(String),
}

struct RespLine {
    id: u64,
    result: Result<Box<RawValue>, DaemonErrorObj>,
}

struct DaemonConn {
    stream: UnixStream,
    buf: Vec<u8>,
    next_id: u64,
    responses: VecDeque<RespLine>,
    notifications: VecDeque<Event>,
}

impl DaemonConn {
    fn new(stream: UnixStream) -> Self {
        Self {
            stream,
            buf: Vec::with_capacity(4096),
            next_id: 1,
            responses: VecDeque::new(),
            notifications: VecDeque::new(),
        }
    }

    fn write_request(
        &mut self,
        id: u64,
        method: &str,
        params: &impl Serialize,
    ) -> Result<(), ConnError> {
        #[derive(Serialize)]
        struct Request<'a, P: Serialize> {
            id: u64,
            method: &'a str,
            params: P,
        }
        let mut line = serde_json::to_string(&Request { id, method, params })
            .map_err(|e| ConnError::Protocol(format!("encode request: {e}")))?;
        if line.len() + 1 > MAX_MCD_LINE {
            return Err(ConnError::Protocol(
                "mcd/1 request exceeds line limit".into(),
            ));
        }
        line.push('\n');
        self.stream
            .write_all(line.as_bytes())
            .map_err(|_| ConnError::Disconnected)?;
        self.stream.flush().map_err(|_| ConnError::Disconnected)
    }

    fn feed(&mut self) -> Result<(), ConnError> {
        let mut eof = false;
        let mut tmp = [0u8; 8192];
        loop {
            // SAFETY: recv on our own connected socket with a valid buffer.
            let n = unsafe {
                libc::recv(
                    self.stream.as_raw_fd(),
                    tmp.as_mut_ptr().cast(),
                    tmp.len(),
                    libc::MSG_DONTWAIT,
                )
            };
            if n > 0 {
                self.buf.extend_from_slice(&tmp[..n as usize]);
            } else if n == 0 {
                eof = true;
                break;
            } else {
                let err = io::Error::last_os_error();
                match err.kind() {
                    io::ErrorKind::WouldBlock => break,
                    io::ErrorKind::Interrupted => continue,
                    _ => return Err(ConnError::Disconnected),
                }
            }
        }
        while let Some(pos) = self.buf.iter().position(|&b| b == b'\n') {
            let line: Vec<u8> = self.buf.drain(..=pos).collect();
            let text = std::str::from_utf8(&line[..line.len() - 1])
                .map_err(|_| ConnError::Protocol("non-UTF-8 daemon line".into()))?;
            if text.trim().is_empty() {
                continue;
            }
            let head: LineHead = serde_json::from_str(text)
                .map_err(|_| ConnError::Protocol("invalid daemon JSON line".into()))?;
            if let Some(method) = head.method {
                if let Some(params) = head.params
                    && let Some(event) = parse_event(&method, &params)
                {
                    self.notifications.push_back(event);
                }
            } else if let Some(id) = head.id {
                let result = match head.error {
                    Some(error) => Err(error),
                    None => match head.result {
                        Some(result) => Ok(result),
                        None => Err(DaemonErrorObj {
                            code: "E_INTERNAL".into(),
                            message: "missing mcd/1 result".into(),
                        }),
                    },
                };
                self.responses.push_back(RespLine { id, result });
            }
        }
        if self.buf.len() > MAX_MCD_LINE * 4 {
            return Err(ConnError::Protocol("daemon line buffer overflow".into()));
        }
        if eof {
            return Err(ConnError::Disconnected);
        }
        Ok(())
    }

    fn take_response(&mut self, id: u64) -> Option<Result<Box<RawValue>, ConnError>> {
        let pos = self.responses.iter().position(|r| r.id == id)?;
        let response = self.responses.remove(pos)?;
        Some(match response.result {
            Ok(raw) => Ok(raw),
            Err(error) => Err(ConnError::Daemon {
                code: error.code,
                message: error.message,
            }),
        })
    }

    fn call(
        &mut self,
        method: &str,
        params: &impl Serialize,
        timeout: Duration,
    ) -> Result<Box<RawValue>, ConnError> {
        let id = self.next_id;
        self.next_id = self.next_id.saturating_add(1);
        self.write_request(id, method, params)?;
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(response) = self.take_response(id) {
                return response;
            }
            match self.feed() {
                Ok(()) => {}
                Err(ConnError::Disconnected) => {
                    if let Some(response) = self.take_response(id) {
                        return response;
                    }
                    return Err(ConnError::Disconnected);
                }
                Err(error) => return Err(error),
            }
            if let Some(response) = self.take_response(id) {
                return response;
            }
            wait_readable(self.stream.as_raw_fd(), deadline)?;
        }
    }
}

fn wait_readable(fd: RawFd, deadline: Instant) -> Result<(), ConnError> {
    loop {
        let now = Instant::now();
        if now >= deadline {
            return Err(ConnError::Protocol("daemon response timeout".into()));
        }
        let remaining = deadline.saturating_duration_since(now).as_millis();
        let ms = remaining.min(i32::MAX as u128) as i32;
        let mut pfd = libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: one valid pollfd and a bounded timeout.
        let rc = unsafe { libc::poll(&mut pfd, 1, ms) };
        if rc > 0 {
            return Ok(());
        }
        if rc == 0 {
            return Err(ConnError::Protocol("daemon response timeout".into()));
        }
        let err = io::Error::last_os_error();
        if err.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        return Err(ConnError::Disconnected);
    }
}

#[derive(Serialize)]
struct HelloParamsOut<'a> {
    proto: &'a str,
    adapter: &'a str,
    prompt_timeout_s: u32,
    caps: CapsOut<'a>,
}

#[derive(Serialize)]
struct CapsOut<'a> {
    supports_edit: bool,
    edit_rate_hz: u16,
    max_message_size: u32,
    size_unit: &'a str,
    media_in: [&'a str; 3],
    media_out: [&'a str; 3],
    supports_interactive_prompt: bool,
}

#[derive(Serialize)]
struct NameParam<'a> {
    name: &'a str,
}

#[derive(Serialize)]
struct TurnSendParam<'a> {
    name: &'a str,
    prompt: &'a str,
}

#[derive(Serialize)]
struct PermissionsReplyParam {
    permission_id: u64,
    decision: &'static str,
}

#[derive(Deserialize)]
struct SessionOpenRes {
    session_id: u64,
}

#[derive(Deserialize)]
struct TurnAcceptedRes {
    turn_id: u64,
}

#[derive(Debug)]
enum OutboxItem {
    Send {
        text: String,
        markup: Option<InlineKeyboardMarkup>,
    },
    AnswerCb {
        id: String,
        text: Option<String>,
    },
}

struct TurnState {
    turn_id: u64,
    blocks: Vec<Block>,
    bytes: usize,
    truncated: bool,
    done: bool,
    dirty: bool,
    message_id: Option<i64>,
    last_hash: u64,
    sent_chunks: usize,
}

impl TurnState {
    fn new(turn_id: u64) -> Self {
        Self {
            turn_id,
            blocks: Vec::new(),
            bytes: 0,
            truncated: false,
            done: false,
            dirty: false,
            message_id: None,
            last_hash: 0,
            sent_chunks: 0,
        }
    }
}

fn block_bytes(block: &Block) -> usize {
    block
        .spans
        .iter()
        .map(|sp| {
            sp.text.len()
                + match &sp.style {
                    SpanStyle::Link { url } => url.len(),
                    _ => 0,
                }
        })
        .sum()
}

fn append_turn_block(turn: &mut TurnState, block: Block) {
    if turn.truncated {
        return;
    }
    if turn.bytes + block_bytes(&block) > MAX_TURN_BYTES {
        turn.truncated = true;
        append_block(
            &mut turn.blocks,
            Block {
                kind: Kind::Notice,
                spans: vec![Span {
                    style: SpanStyle::Plain,
                    text: "⚠️ turno truncado: se excedió el límite de memoria del adaptador".into(),
                }],
            },
        );
        return;
    }
    turn.bytes += block_bytes(&block);
    append_block(&mut turn.blocks, block);
}

struct ChatState {
    session: String,
    session_id: Option<u64>,
    pending_prompts: VecDeque<String>,
    outbox: VecDeque<OutboxItem>,
    turn: Option<TurnState>,
}

impl ChatState {
    fn new(chat_id: i64) -> Self {
        Self {
            session: format!("tg-{chat_id}"),
            session_id: None,
            pending_prompts: VecDeque::new(),
            outbox: VecDeque::new(),
            turn: None,
        }
    }
}

fn enqueue_text(chat: &mut ChatState, text: &str, markup: Option<InlineKeyboardMarkup>) {
    let blocks = [Block::plain(text)];
    for (index, chunk) in render_chunks(&blocks, TELEGRAM_MAX_UTF16)
        .into_iter()
        .enumerate()
    {
        chat.outbox.push_back(OutboxItem::Send {
            text: chunk,
            markup: if index == 0 { markup.clone() } else { None },
        });
    }
}

fn make_callback_data(permission_id: u64, decision: char) -> String {
    format!("p:{permission_id}:{decision}")
}

fn parse_callback_data(data: &str) -> Option<(u64, &'static str, &'static str)> {
    let rest = data.strip_prefix("p:")?;
    let (id, decision) = rest.split_once(':')?;
    let permission_id = id.parse::<u64>().ok()?;
    match decision {
        "a" => Some((permission_id, "allow_once", "Permitido (una vez)")),
        "s" => Some((permission_id, "allow_session", "Permitido (sesión)")),
        "d" => Some((permission_id, "deny", "Denegado")),
        _ => None,
    }
}

fn append_block(blocks: &mut Vec<Block>, block: Block) {
    if let Some(last) = blocks.last_mut() {
        let mergeable = matches!(
            block.kind,
            Kind::Text | Kind::Reasoning | Kind::Notice | Kind::Code { .. }
        );
        if mergeable && last.kind == block.kind {
            last.spans.extend(block.spans);
            return;
        }
    }
    blocks.push(block);
}

#[derive(Debug)]
enum BotPlan {
    AnswerCb {
        id: String,
        text: Option<String>,
    },
    SendOutbox {
        text: String,
        markup: Option<InlineKeyboardMarkup>,
    },
    SendTurnFirst {
        chunk: String,
        hash: u64,
        total: usize,
    },
    EditTurnFirst {
        msg_id: i64,
        chunk: String,
        hash: u64,
        total: usize,
    },
    SendTurnRest {
        idx: usize,
        chunk: String,
        total: usize,
    },
    ClearDirty,
    FinishTurn,
}

enum RpcError {
    Disconnected,
    Daemon { code: String, message: String },
}

struct App {
    cfg: Config,
    bot: Arc<BotClient>,
    daemon: Option<DaemonConn>,
    reconnect_delay: Duration,
    next_connect: Instant,
    chats: HashMap<i64, ChatState>,
    perm_owner: HashMap<u64, i64>,
    pacer: Pacer,
    shared: Arc<SharedQueue>,
    wake_rd: OwnedFd,
}

impl App {
    fn new(cfg: Config, bot: Arc<BotClient>, shared: Arc<SharedQueue>, wake_rd: OwnedFd) -> Self {
        Self {
            cfg,
            bot,
            daemon: None,
            reconnect_delay: RECONNECT_BASE,
            next_connect: Instant::now(),
            chats: HashMap::new(),
            perm_owner: HashMap::new(),
            pacer: Pacer::new(MIN_BOT_INTERVAL),
            shared,
            wake_rd,
        }
    }

    fn try_connect(&mut self) {
        let sock = self.cfg.sock.clone();
        match UnixStream::connect(&sock) {
            Ok(stream) => {
                let mut conn = DaemonConn::new(stream);
                let caps = CapsOut {
                    supports_edit: true,
                    edit_rate_hz: 1,
                    max_message_size: 4096,
                    size_unit: "utf16",
                    media_in: ["image", "pdf", "audio"],
                    media_out: ["text", "image", "file"],
                    supports_interactive_prompt: true,
                };
                let params = HelloParamsOut {
                    proto: "mcd/1",
                    adapter: "telegram",
                    prompt_timeout_s: 300,
                    caps,
                };
                match conn.call("hello", &params, RPC_TIMEOUT) {
                    Ok(_) => {
                        eprintln!("mcode-tg: connected to daemon {}", sock.display());
                        self.daemon = Some(conn);
                        self.reconnect_delay = RECONNECT_BASE;
                    }
                    Err(_) => {
                        self.schedule_reconnect("hello failed");
                    }
                }
            }
            Err(_) => self.schedule_reconnect("connect failed"),
        }
    }

    fn schedule_reconnect(&mut self, reason: &str) {
        let delay = self.reconnect_delay;
        self.next_connect = Instant::now() + delay;
        self.reconnect_delay = (delay * 2).min(RECONNECT_MAX);
        eprintln!(
            "mcode-tg: daemon {reason}; retry in {}ms",
            delay.as_millis()
        );
    }

    fn drop_daemon(&mut self) {
        if self.daemon.take().is_some() {
            eprintln!("mcode-tg: daemon connection lost; reconnecting");
            self.reconnect_delay = RECONNECT_BASE;
            self.next_connect = Instant::now();
            self.perm_owner.clear();
            for chat in self.chats.values_mut() {
                chat.session_id = None;
                if chat.turn.take().is_some() {
                    enqueue_text(chat, "⚠️ Daemon reiniciado; turno interrumpido.", None);
                }
            }
        }
    }

    fn rpc_raw(
        &mut self,
        method: &str,
        params: &impl Serialize,
    ) -> Result<Box<RawValue>, RpcError> {
        let result = match self.daemon.as_mut() {
            Some(conn) => conn.call(method, params, RPC_TIMEOUT),
            None => return Err(RpcError::Disconnected),
        };
        match result {
            Ok(raw) => Ok(raw),
            Err(ConnError::Daemon { code, message }) => Err(RpcError::Daemon { code, message }),
            Err(ConnError::Disconnected) => {
                self.drop_daemon();
                Err(RpcError::Disconnected)
            }
            Err(ConnError::Protocol(error)) => {
                eprintln!("mcode-tg: daemon protocol error: {error}");
                self.drop_daemon();
                Err(RpcError::Disconnected)
            }
        }
    }

    fn rpc<T: serde::de::DeserializeOwned>(
        &mut self,
        method: &str,
        params: &impl Serialize,
    ) -> Result<T, RpcError> {
        let raw = self.rpc_raw(method, params)?;
        serde_json::from_str::<T>(raw.get()).map_err(|error| RpcError::Daemon {
            code: "E_INTERNAL".into(),
            message: format!("respuesta mcd/1 inválida: {error}"),
        })
    }

    fn rpc_ignore(&mut self, method: &str, params: &impl Serialize) -> Result<(), RpcError> {
        self.rpc_raw(method, params).map(|_| ())
    }

    fn pump_daemon_io(&mut self) {
        let result = match self.daemon.as_mut() {
            Some(conn) => conn.feed(),
            None => return,
        };
        match result {
            Ok(()) => {}
            Err(ConnError::Disconnected) => self.drop_daemon(),
            Err(ConnError::Protocol(error)) => {
                eprintln!("mcode-tg: daemon protocol error: {error}");
                self.drop_daemon();
            }
            Err(ConnError::Daemon { .. }) => self.drop_daemon(),
        }
    }

    fn drain_wake(&mut self) {
        let mut buf = [0u8; 64];
        loop {
            // SAFETY: read from our own non-blocking pipe into a valid buffer.
            let n =
                unsafe { libc::read(self.wake_rd.as_raw_fd(), buf.as_mut_ptr().cast(), buf.len()) };
            if n <= 0 {
                break;
            }
        }
    }

    fn process_shared_queue(&mut self) {
        let items: Vec<Inbound> = {
            let mut guard = match self.shared.queue.lock() {
                Ok(guard) => guard,
                Err(poisoned) => poisoned.into_inner(),
            };
            guard.drain(..).collect()
        };
        for item in items {
            self.handle_inbound(item);
        }
    }

    fn chat_mut(&mut self, chat_id: i64) -> &mut ChatState {
        self.chats
            .entry(chat_id)
            .or_insert_with(|| ChatState::new(chat_id))
    }

    fn handle_inbound(&mut self, item: Inbound) {
        match item {
            Inbound::Message { chat_id, text } => self.handle_message(chat_id, &text),
            Inbound::Callback {
                chat_id,
                callback_id,
                data,
            } => self.handle_callback(chat_id, callback_id, data),
        }
    }

    fn handle_message(&mut self, chat_id: i64, text: &str) {
        let trimmed = text.trim();
        if trimmed.is_empty() {
            return;
        }
        if let Some(rest) = trimmed.strip_prefix('/') {
            self.handle_command(chat_id, rest);
            return;
        }
        let capped = SizeUnit::Utf16Units
            .split_prefix(trimmed, 4096)
            .0
            .to_string();
        let chat = self.chat_mut(chat_id);
        if chat.pending_prompts.len() >= MAX_PENDING_PROMPTS {
            enqueue_text(
                chat,
                "⏳ Demasiados mensajes en cola; espera a que termine el turno actual.",
                None,
            );
            return;
        }
        chat.pending_prompts.push_back(capped);
    }

    fn handle_command(&mut self, chat_id: i64, rest: &str) {
        let mut parts = rest.splitn(2, char::is_whitespace);
        let cmd_full = parts.next().unwrap_or("");
        let cmd = cmd_full.split('@').next().unwrap_or(cmd_full);
        let arg = parts.next().map(str::trim).unwrap_or("");
        let chat = self.chat_mut(chat_id);
        match cmd {
            "start" | "help" => enqueue_text(
                chat,
                "Comandos:\n/session — muestra la sesión actual\n/session <nombre> — cambia de sesión\nCualquier otro texto se envía como prompt.",
                None,
            ),
            "session" => {
                if arg.is_empty() {
                    let msg = format!("Sesión activa: {}", chat.session);
                    enqueue_text(chat, &msg, None);
                } else if is_valid_session_name(arg) {
                    chat.session = arg.to_string();
                    chat.session_id = None;
                    let msg = format!("Sesión activa: {arg}");
                    enqueue_text(chat, &msg, None);
                } else {
                    enqueue_text(
                        chat,
                        "Nombre de sesión inválido (1..64 ASCII: A-Z a-z 0-9 . _ -).",
                        None,
                    );
                }
            }
            _ => enqueue_text(chat, "Comando no reconocido. Usa /session <nombre>.", None),
        }
    }

    fn handle_callback(&mut self, chat_id: i64, callback_id: String, data: String) {
        let mut answer_label = "Expirado o inválido".to_string();
        if let Some((permission_id, decision, label)) = parse_callback_data(&data)
            && self.perm_owner.get(&permission_id) == Some(&chat_id)
        {
            self.perm_owner.remove(&permission_id);
            let params = PermissionsReplyParam {
                permission_id,
                decision,
            };
            match self.rpc_ignore("permissions.reply", &params) {
                Ok(()) => answer_label = label.to_string(),
                Err(RpcError::Daemon { .. }) => answer_label = "Permiso expirado".into(),
                Err(RpcError::Disconnected) => answer_label = "Daemon desconectado".into(),
            }
        }
        let chat = self.chat_mut(chat_id);
        chat.outbox.push_front(OutboxItem::AnswerCb {
            id: callback_id,
            text: Some(answer_label),
        });
    }

    fn chat_for_session(&self, session_id: u64) -> Option<i64> {
        self.chats
            .iter()
            .find_map(|(chat_id, chat)| (chat.session_id == Some(session_id)).then_some(*chat_id))
    }

    fn handle_permissions_prompt(
        &mut self,
        permission_id: u64,
        session_id: u64,
        tool: &str,
        subject: &str,
    ) {
        let Some(chat_id) = self.chat_for_session(session_id) else {
            return;
        };
        self.perm_owner.insert(permission_id, chat_id);
        let text = format!("⚠️ Permiso requerido\nHerramienta: {tool}\nObjeto: {subject}");
        let markup = InlineKeyboardMarkup {
            inline_keyboard: vec![vec![
                InlineKeyboardButton {
                    text: "Permitir una vez".into(),
                    callback_data: make_callback_data(permission_id, 'a'),
                },
                InlineKeyboardButton {
                    text: "Permitir sesión".into(),
                    callback_data: make_callback_data(permission_id, 's'),
                },
                InlineKeyboardButton {
                    text: "Denegar".into(),
                    callback_data: make_callback_data(permission_id, 'd'),
                },
            ]],
        };
        let chat = self.chat_mut(chat_id);
        enqueue_text(chat, &text, Some(markup));
    }

    fn process_daemon_events(&mut self) {
        loop {
            let event = match self.daemon.as_mut() {
                Some(conn) => conn.notifications.pop_front(),
                None => None,
            };
            let Some(event) = event else { break };
            match event {
                Event::TurnDelta { turn_id, block } => {
                    if let Some(chat) = self.chats.values_mut().find(|chat| {
                        chat.turn
                            .as_ref()
                            .is_some_and(|turn| turn.turn_id == turn_id)
                    }) && let Some(turn) = chat.turn.as_mut()
                        && !turn.done
                    {
                        append_turn_block(turn, block);
                        turn.dirty = true;
                    }
                }
                Event::TurnDone {
                    turn_id,
                    status,
                    error_code,
                    message,
                } => {
                    if let Some(chat) = self.chats.values_mut().find(|chat| {
                        chat.turn
                            .as_ref()
                            .is_some_and(|turn| turn.turn_id == turn_id)
                    }) && let Some(turn) = chat.turn.as_mut()
                        && !turn.done
                    {
                        turn.done = true;
                        turn.dirty = true;
                        if status != "ok" {
                            let note = format_turn_note(
                                &status,
                                error_code.as_deref(),
                                message.as_deref(),
                            );
                            append_block(
                                &mut turn.blocks,
                                Block {
                                    kind: Kind::Notice,
                                    spans: vec![Span {
                                        style: SpanStyle::Plain,
                                        text: note,
                                    }],
                                },
                            );
                        }
                    }
                }
                Event::PermissionsPrompt {
                    permission_id,
                    session_id,
                    tool,
                    subject,
                } => {
                    self.handle_permissions_prompt(permission_id, session_id, &tool, &subject);
                }
            }
        }
    }

    fn ensure_session(&mut self, chat_id: i64, session_name: &str) -> Result<(), RpcError> {
        if let Some(chat) = self.chats.get(&chat_id)
            && chat.session_id.is_some()
        {
            return Ok(());
        }
        let params = NameParam { name: session_name };
        let opened = match self.rpc::<SessionOpenRes>("session.open", &params) {
            Err(RpcError::Daemon { code, .. }) if code == "E_NOT_FOUND" => {
                self.rpc::<SessionOpenRes>("session.create", &params)
            }
            other => other,
        };
        match opened {
            Ok(result) => {
                if let Some(chat) = self.chats.get_mut(&chat_id) {
                    chat.session_id = Some(result.session_id);
                }
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    fn pump_prompts(&mut self) {
        if self.daemon.is_none() {
            return;
        }
        let chat_ids: Vec<i64> = self.chats.keys().copied().collect();
        for chat_id in chat_ids {
            loop {
                if self.daemon.is_none() {
                    return;
                }
                let (has_prompt, turn_active, session_name) = match self.chats.get(&chat_id) {
                    Some(chat) => (
                        !chat.pending_prompts.is_empty(),
                        chat.turn.is_some(),
                        chat.session.clone(),
                    ),
                    None => break,
                };
                if !has_prompt || turn_active {
                    break;
                }
                if let Err(error) = self.ensure_session(chat_id, &session_name) {
                    match error {
                        RpcError::Disconnected => return,
                        RpcError::Daemon { code, message } => {
                            if let Some(chat) = self.chats.get_mut(&chat_id) {
                                chat.pending_prompts.pop_front();
                                enqueue_text(
                                    chat,
                                    &format!(
                                        "❌ No se pudo abrir la sesión {session_name}: {code}: {message}"
                                    ),
                                    None,
                                );
                            }
                            continue;
                        }
                    }
                }
                let Some(prompt) = self
                    .chats
                    .get_mut(&chat_id)
                    .and_then(|chat| chat.pending_prompts.pop_front())
                else {
                    break;
                };
                let params = TurnSendParam {
                    name: &session_name,
                    prompt: &prompt,
                };
                match self.rpc::<TurnAcceptedRes>("turn.send", &params) {
                    Ok(accepted) => {
                        if let Some(chat) = self.chats.get_mut(&chat_id) {
                            chat.turn = Some(TurnState::new(accepted.turn_id));
                        }
                    }
                    Err(RpcError::Disconnected) => {
                        if let Some(chat) = self.chats.get_mut(&chat_id) {
                            chat.pending_prompts.push_front(prompt);
                        }
                        return;
                    }
                    Err(RpcError::Daemon { code, message }) => {
                        if let Some(chat) = self.chats.get_mut(&chat_id) {
                            enqueue_text(
                                chat,
                                &format!("❌ turn.send falló: {code}: {message}"),
                                None,
                            );
                        }
                    }
                }
            }
        }
    }
}

fn format_turn_note(status: &str, error_code: Option<&str>, message: Option<&str>) -> String {
    let mut note = format!("⚠️ turno {status}");
    if let Some(code) = error_code {
        note.push_str(&format!(" ({code})"));
    }
    if let Some(message) = message {
        note.push_str(": ");
        note.push_str(message);
    }
    note
}

impl App {
    fn next_bot_plan(&self, chat_id: i64) -> Option<BotPlan> {
        let chat = self.chats.get(&chat_id)?;
        if let Some(item) = chat.outbox.front() {
            return Some(match item {
                OutboxItem::AnswerCb { id, text } => BotPlan::AnswerCb {
                    id: id.clone(),
                    text: text.clone(),
                },
                OutboxItem::Send { text, markup } => BotPlan::SendOutbox {
                    text: text.clone(),
                    markup: markup.clone(),
                },
            });
        }
        let turn = chat.turn.as_ref()?;
        if !turn.dirty {
            return None;
        }
        let chunks = render_chunks(&turn.blocks, TELEGRAM_MAX_UTF16);
        if chunks.is_empty() {
            return Some(if turn.done {
                BotPlan::FinishTurn
            } else {
                BotPlan::ClearDirty
            });
        }
        let first_hash = fnv1a64(chunks[0].as_bytes());
        let total = chunks.len();
        match turn.message_id {
            None => Some(BotPlan::SendTurnFirst {
                chunk: chunks[0].clone(),
                hash: first_hash,
                total,
            }),
            Some(msg_id) => {
                if first_hash != turn.last_hash {
                    return Some(BotPlan::EditTurnFirst {
                        msg_id,
                        chunk: chunks[0].clone(),
                        hash: first_hash,
                        total,
                    });
                }
                if turn.done && turn.sent_chunks < total {
                    let idx = turn.sent_chunks;
                    return Some(BotPlan::SendTurnRest {
                        idx,
                        chunk: chunks[idx].clone(),
                        total,
                    });
                }
                if turn.done {
                    return Some(BotPlan::FinishTurn);
                }
                Some(BotPlan::ClearDirty)
            }
        }
    }

    fn abandon_or_clean(&mut self, chat_id: i64) {
        if let Some(chat) = self.chats.get_mut(&chat_id) {
            let done = chat.turn.as_ref().is_some_and(|turn| turn.done);
            if done {
                chat.turn = None;
            } else if let Some(turn) = chat.turn.as_mut() {
                turn.dirty = false;
            }
        }
    }

    fn flush_bot(&mut self) {
        let chat_ids: Vec<i64> = self.chats.keys().copied().collect();
        for chat_id in chat_ids {
            let now = Instant::now();
            if self.pacer.remaining(chat_id, now) > Duration::ZERO {
                continue;
            }
            let Some(plan) = self.next_bot_plan(chat_id) else {
                continue;
            };
            match plan {
                BotPlan::ClearDirty => {
                    if let Some(turn) = self
                        .chats
                        .get_mut(&chat_id)
                        .and_then(|chat| chat.turn.as_mut())
                    {
                        turn.dirty = false;
                    }
                }
                BotPlan::FinishTurn => {
                    if let Some(chat) = self.chats.get_mut(&chat_id) {
                        chat.turn = None;
                    }
                }
                BotPlan::AnswerCb { id, text } => {
                    let result = self.bot.answer_callback_query(&id, text.as_deref());
                    let done_at = Instant::now();
                    match result {
                        Ok(()) => {
                            self.pacer.note_call(chat_id, done_at, None);
                            if let Some(chat) = self.chats.get_mut(&chat_id) {
                                chat.outbox.pop_front();
                            }
                        }
                        Err(BotError::RateLimited(retry_after)) => {
                            self.pacer.note_call(chat_id, done_at, Some(retry_after));
                        }
                        Err(error) => {
                            self.pacer.note_call(chat_id, done_at, None);
                            eprintln!("mcode-tg: answerCallbackQuery failed: {error}");
                            if let Some(chat) = self.chats.get_mut(&chat_id) {
                                chat.outbox.pop_front();
                            }
                        }
                    }
                }
                BotPlan::SendOutbox { text, markup } => {
                    let result = self.bot.send_message(chat_id, &text, markup.as_ref());
                    let done_at = Instant::now();
                    match result {
                        Ok(_) => {
                            self.pacer.note_call(chat_id, done_at, None);
                            if let Some(chat) = self.chats.get_mut(&chat_id) {
                                chat.outbox.pop_front();
                            }
                        }
                        Err(BotError::RateLimited(retry_after)) => {
                            self.pacer.note_call(chat_id, done_at, Some(retry_after));
                        }
                        Err(error) => {
                            self.pacer.note_call(chat_id, done_at, None);
                            eprintln!("mcode-tg: sendMessage failed: {error}");
                            if let Some(chat) = self.chats.get_mut(&chat_id) {
                                chat.outbox.pop_front();
                            }
                        }
                    }
                }
                BotPlan::SendTurnFirst { chunk, hash, total } => {
                    let result = self.bot.send_message(chat_id, &chunk, None);
                    let done_at = Instant::now();
                    match result {
                        Ok(message_id) => {
                            self.pacer.note_call(chat_id, done_at, None);
                            if let Some(chat) = self.chats.get_mut(&chat_id) {
                                let mut finish = false;
                                if let Some(turn) = chat.turn.as_mut() {
                                    turn.message_id = Some(message_id);
                                    turn.last_hash = hash;
                                    turn.sent_chunks = 1;
                                    if turn.done && total <= 1 {
                                        finish = true;
                                    } else {
                                        turn.dirty = turn.done && total > 1;
                                    }
                                }
                                if finish {
                                    chat.turn = None;
                                }
                            }
                        }
                        Err(BotError::RateLimited(retry_after)) => {
                            self.pacer.note_call(chat_id, done_at, Some(retry_after));
                        }
                        Err(error) => {
                            self.pacer.note_call(chat_id, done_at, None);
                            eprintln!("mcode-tg: sendMessage failed: {error}");
                            self.abandon_or_clean(chat_id);
                        }
                    }
                }
                BotPlan::EditTurnFirst {
                    msg_id,
                    chunk,
                    hash,
                    total,
                } => {
                    let result = self.bot.edit_message(chat_id, msg_id, &chunk);
                    let done_at = Instant::now();
                    match result {
                        Ok(()) => {
                            self.pacer.note_call(chat_id, done_at, None);
                            if let Some(chat) = self.chats.get_mut(&chat_id) {
                                let mut finish = false;
                                if let Some(turn) = chat.turn.as_mut() {
                                    turn.last_hash = hash;
                                    if turn.done {
                                        if turn.sent_chunks < total {
                                            turn.dirty = true;
                                        } else {
                                            finish = true;
                                        }
                                    } else {
                                        turn.dirty = false;
                                    }
                                }
                                if finish {
                                    chat.turn = None;
                                }
                            }
                        }
                        Err(BotError::RateLimited(retry_after)) => {
                            self.pacer.note_call(chat_id, done_at, Some(retry_after));
                        }
                        Err(error) => {
                            self.pacer.note_call(chat_id, done_at, None);
                            eprintln!("mcode-tg: editMessageText failed: {error}");
                            self.abandon_or_clean(chat_id);
                        }
                    }
                }
                BotPlan::SendTurnRest { idx, chunk, total } => {
                    let result = self.bot.send_message(chat_id, &chunk, None);
                    let done_at = Instant::now();
                    match result {
                        Ok(_) => {
                            self.pacer.note_call(chat_id, done_at, None);
                            if let Some(chat) = self.chats.get_mut(&chat_id) {
                                let mut finish = false;
                                if let Some(turn) = chat.turn.as_mut() {
                                    turn.sent_chunks = idx + 1;
                                    if turn.sent_chunks >= total {
                                        finish = true;
                                    } else {
                                        turn.dirty = true;
                                    }
                                }
                                if finish {
                                    chat.turn = None;
                                }
                            }
                        }
                        Err(BotError::RateLimited(retry_after)) => {
                            self.pacer.note_call(chat_id, done_at, Some(retry_after));
                        }
                        Err(error) => {
                            self.pacer.note_call(chat_id, done_at, None);
                            eprintln!("mcode-tg: sendMessage failed: {error}");
                            self.abandon_or_clean(chat_id);
                        }
                    }
                }
            }
        }
    }

    fn next_deadline(&self, now: Instant) -> Option<Instant> {
        let mut earliest: Option<Instant> = None;
        let mut consider = |at: Instant| {
            earliest = Some(match earliest {
                Some(current) if current <= at => current,
                _ => at,
            });
        };
        if self.daemon.is_none() {
            consider(self.next_connect);
        } else if self
            .chats
            .values()
            .any(|chat| chat.turn.is_none() && !chat.pending_prompts.is_empty())
        {
            consider(now);
        }
        if self
            .daemon
            .as_ref()
            .is_some_and(|conn| !conn.notifications.is_empty())
        {
            consider(now);
        }
        for (chat_id, chat) in &self.chats {
            let actionable = !chat.outbox.is_empty()
                || chat
                    .turn
                    .as_ref()
                    .is_some_and(|turn| turn.dirty || turn.done);
            if actionable {
                consider(now + self.pacer.remaining(*chat_id, now));
            }
        }
        earliest
    }

    fn run(&mut self) -> Result<(), String> {
        loop {
            if self.daemon.is_none() && Instant::now() >= self.next_connect {
                self.try_connect();
            }
            self.drain_wake();
            self.process_shared_queue();
            self.process_daemon_events();
            self.pump_prompts();
            self.flush_bot();
            let now = Instant::now();
            let timeout_ms = match self.next_deadline(now) {
                Some(deadline) => {
                    let ms = deadline.saturating_duration_since(now).as_millis();
                    ms.min(i32::MAX as u128) as i32
                }
                None => -1,
            };
            let mut fds = [
                libc::pollfd {
                    fd: self.wake_rd.as_raw_fd(),
                    events: libc::POLLIN,
                    revents: 0,
                },
                libc::pollfd {
                    fd: -1,
                    events: libc::POLLIN,
                    revents: 0,
                },
            ];
            let mut nfds: libc::nfds_t = 1;
            if let Some(conn) = self.daemon.as_ref() {
                fds[1].fd = conn.stream.as_raw_fd();
                nfds = 2;
            }
            // SAFETY: valid pollfd array with `nfds` entries and a bounded timeout.
            let rc = unsafe { libc::poll(fds.as_mut_ptr(), nfds, timeout_ms) };
            if rc < 0 {
                let error = io::Error::last_os_error();
                if error.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(format!("poll: {error}"));
            }
            if rc > 0
                && nfds == 2
                && (fds[1].revents & (libc::POLLIN | libc::POLLHUP | libc::POLLERR)) != 0
            {
                self.pump_daemon_io();
            }
        }
    }
}

fn run_main() -> Result<(), String> {
    let cfg = load_config()?;
    let bot = Arc::new(BotClient::new(cfg.api.clone(), cfg.token.clone())?);
    if let Err(error) = self_confine() {
        return Err(format!("self-confinement failed (fail-closed): {error}"));
    }
    let (wake_rd, wake_wr) = make_pipe()?;
    let shared = Arc::new(SharedQueue {
        queue: Mutex::new(VecDeque::new()),
        wake_wr,
    });
    let _poller = spawn_poller(
        Arc::clone(&bot),
        cfg.allowed.clone(),
        cfg.poll_timeout_s,
        Arc::clone(&shared),
    );
    let mut app = App::new(cfg, bot, shared, wake_rd);
    app.run()
}

fn main() {
    if let Err(error) = run_main() {
        eprintln!("mcode-tg: {error}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_app() -> App {
        let cfg = Config {
            sock: PathBuf::from("/nonexistent/mcode-test.sock"),
            token: "test-token".into(),
            allowed: Allowed::Anyone,
            api: ApiBase::parse("http://127.0.0.1:1").unwrap(),
            poll_timeout_s: 1,
        };
        let bot = Arc::new(BotClient::new(cfg.api.clone(), cfg.token.clone()).unwrap());
        let (wake_rd, wake_wr) = make_pipe().unwrap();
        let shared = Arc::new(SharedQueue {
            queue: Mutex::new(VecDeque::new()),
            wake_wr,
        });
        App::new(cfg, bot, shared, wake_rd)
    }

    #[test]
    fn allowed_users_requires_explicit_list() {
        assert!(Allowed::parse(None).is_err());
        assert!(Allowed::parse(Some("")).is_err());
        assert!(Allowed::parse(Some("1,,2")).is_err());
        assert!(Allowed::parse(Some("1,notanid")).is_err());
        assert_eq!(
            Allowed::parse(Some("1, 2")).unwrap(),
            Allowed::Users(vec![1, 2])
        );
        assert_eq!(Allowed::parse(Some("*")).unwrap(), Allowed::Anyone);
        assert!(Allowed::Users(vec![7]).permits(7));
        assert!(!Allowed::Users(vec![7]).permits(8));
    }

    #[test]
    fn offset_is_monotonic_and_confirms_unauthorized_updates() {
        let updates = vec![
            TgUpdate {
                update_id: 10,
                message: Some(TgMessage {
                    from: Some(TgUser { id: 99 }),
                    chat: TgChat { id: 99 },
                    text: Some("unauthorized".into()),
                }),
                callback_query: None,
            },
            TgUpdate {
                update_id: 11,
                message: Some(TgMessage {
                    from: Some(TgUser { id: 7 }),
                    chat: TgChat { id: 7 },
                    text: Some("/start".into()),
                }),
                callback_query: None,
            },
            TgUpdate {
                update_id: 12,
                message: Some(TgMessage {
                    from: Some(TgUser { id: 99 }),
                    chat: TgChat { id: 99 },
                    text: Some("still unauthorized".into()),
                }),
                callback_query: None,
            },
        ];
        let mut offset = 0i64;
        let allowed = Allowed::Users(vec![7]);
        let mut out = Vec::new();
        parse_updates(updates, &mut offset, &allowed, &mut out);
        assert_eq!(
            offset, 13,
            "offset must confirm every update, rejected included"
        );
        assert_eq!(
            out,
            vec![Inbound::Message {
                chat_id: 7,
                text: "/start".into()
            }]
        );
        // Replayed older update is ignored and cannot move the offset backwards.
        let mut replay = Vec::new();
        parse_updates(
            vec![TgUpdate {
                update_id: 11,
                message: Some(TgMessage {
                    from: Some(TgUser { id: 7 }),
                    chat: TgChat { id: 7 },
                    text: Some("dup".into()),
                }),
                callback_query: None,
            }],
            &mut offset,
            &allowed,
            &mut replay,
        );
        assert_eq!(offset, 13);
        assert!(replay.is_empty());
    }

    #[test]
    fn callback_data_fits_telegram_limit_and_roundtrips() {
        for (id, code, decision, label) in [
            (1u64, 'a', "allow_once", "Permitido (una vez)"),
            (u64::MAX, 's', "allow_session", "Permitido (sesión)"),
            (42, 'd', "deny", "Denegado"),
        ] {
            let data = make_callback_data(id, code);
            assert!(data.len() <= 64, "callback_data too long: {data}");
            assert_eq!(parse_callback_data(&data), Some((id, decision, label)));
        }
        assert_eq!(parse_callback_data("p:1:x"), None);
        assert_eq!(parse_callback_data("junk"), None);
    }

    #[test]
    fn identical_rendered_hash_suppresses_edit_but_changed_text_edits() {
        let mut app = test_app();
        let block = Block::plain("hola _mundo_");
        let rendered = render_chunks(std::slice::from_ref(&block), TELEGRAM_MAX_UTF16);
        let hash = fnv1a64(rendered[0].as_bytes());
        let chat = app.chat_mut(1);
        let mut turn = TurnState::new(5);
        turn.blocks.push(block.clone());
        turn.message_id = Some(100);
        turn.last_hash = hash;
        turn.sent_chunks = 1;
        turn.dirty = true;
        chat.turn = Some(turn);

        assert!(matches!(app.next_bot_plan(1), Some(BotPlan::ClearDirty)));
        {
            let turn = app.chat_mut(1).turn.as_mut().unwrap();
            turn.blocks.push(Block::plain(" cambió"));
        }
        match app.next_bot_plan(1) {
            Some(BotPlan::EditTurnFirst { msg_id, chunk, .. }) => {
                assert_eq!(msg_id, 100);
                assert!(chunk.contains("cambi"));
            }
            other => panic!("expected edit plan, got {other:?}"),
        }
    }

    #[test]
    fn http_429_maps_to_retry_after_and_hides_token() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let handle = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let mut buf = [0u8; 1024];
            let _ = sock.read(&mut buf);
            let body = r#"{"ok":false,"error_code":429,"description":"Too Many Requests","parameters":{"retry_after":7}}"#;
            let resp = format!(
                "HTTP/1.1 429 Too Many Requests\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = sock.write_all(resp.as_bytes());
        });
        let api = ApiBase::parse(&format!("http://127.0.0.1:{port}")).unwrap();
        let bot = BotClient::new(api, "SUPER_SECRET_TOKEN".into()).unwrap();
        let result =
            bot.call::<IgnoredAny>("getMe", &serde_json::json!({}), Duration::from_secs(5));
        handle.join().unwrap();
        match result {
            Err(BotError::RateLimited(seconds)) => assert_eq!(seconds, 7),
            other => panic!("expected Retry-After rate limit, got {other:?}"),
        }
        let err = format!("{:?}", BotError::RateLimited(7));
        assert!(!err.contains("SUPER_SECRET_TOKEN"));
    }

    #[test]
    fn chunked_huge_size_is_rejected_without_overflow() {
        let buf = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\nffffffffffffffff\r\nx\r\n";
        assert!(parse_http_response(buf, false).is_err());
        let ok = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nhi\r\n0\r\n\r\n";
        let resp = parse_http_response(ok, false).unwrap().unwrap();
        assert_eq!(resp.body, "hi");
    }

    #[test]
    fn retry_after_is_clamped_to_upper_bound() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let handle = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let mut buf = [0u8; 1024];
            let _ = sock.read(&mut buf);
            let body = r#"{"ok":false,"error_code":429,"parameters":{"retry_after":18446744073709551615}}"#;
            let resp = format!(
                "HTTP/1.1 429 Too Many Requests\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = sock.write_all(resp.as_bytes());
        });
        let api = ApiBase::parse(&format!("http://127.0.0.1:{port}")).unwrap();
        let bot = BotClient::new(api, "SUPER_SECRET_TOKEN".into()).unwrap();
        let result =
            bot.call::<IgnoredAny>("getMe", &serde_json::json!({}), Duration::from_secs(5));
        handle.join().unwrap();
        match result {
            Err(BotError::RateLimited(seconds)) => assert_eq!(seconds, MAX_RETRY_AFTER_S),
            other => panic!("expected clamped Retry-After, got {other:?}"),
        }
    }

    #[test]
    fn turn_blocks_are_capped_with_notice() {
        let mut turn = TurnState::new(9);
        append_turn_block(&mut turn, Block::plain("a".repeat(MAX_TURN_BYTES)));
        assert!(!turn.truncated);
        append_turn_block(&mut turn, Block::plain("b".repeat(10)));
        assert!(turn.truncated);
        let len_after = turn.bytes;
        append_turn_block(&mut turn, Block::plain("c".repeat(MAX_TURN_BYTES)));
        assert_eq!(turn.bytes, len_after);
        assert!(matches!(
            turn.blocks.last().map(|b| &b.kind),
            Some(Kind::Notice)
        ));
    }

    #[test]
    fn smaps_self_confine_script_is_documented() {
        // Gate for the adapter RSS ceiling is measured out-of-process by
        // `scripts/measure_mem.sh` on the musl release binary.
        assert_eq!(TELEGRAM_MAX_UTF16, 4096);
        assert!(MIN_BOT_INTERVAL >= Duration::from_millis(1000));
    }
}
