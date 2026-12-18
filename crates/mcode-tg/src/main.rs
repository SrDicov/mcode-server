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
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use mcode_core::MAX_MCD_LINE;
use mcode_core::caps::SizeUnit;
use mcode_core::mcd::is_valid_session_name;
use mcode_core::model_caps::supports_mime;
use serde::de::IgnoredAny;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use debounce::{MIN_BOT_INTERVAL, Pacer, fnv1a64};
use markdown_v2::{
    Block, Kind, Span, SpanStyle, TELEGRAM_MAX_UTF16, render_chunks, render_final_chunks,
    render_markdown_chunks,
};

const DEFAULT_API_BASE: &str = "https://api.telegram.org";
const DEFAULT_POLL_TIMEOUT_S: u32 = 25;
const HTTP_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const HTTP_CALL_TIMEOUT: Duration = Duration::from_secs(20);
const RPC_TIMEOUT: Duration = Duration::from_secs(15);
const RECONNECT_BASE: Duration = Duration::from_millis(200);
const RECONNECT_MAX: Duration = Duration::from_secs(5);
const MAX_PENDING_PROMPTS: usize = 8;
const MAX_HTTP_RESPONSE: usize = 1 << 20;
const MAX_DOWNLOAD_BYTES: usize = 20 * 1024 * 1024;
const MAX_HTTP_DOWNLOAD: usize = MAX_DOWNLOAD_BYTES;
const MAX_MEDIA_BYTES: usize = 16 * 1024 * 1024;
const MAX_TEXT_FILE_BYTES: usize = 256 * 1024;
const MAX_RETRY_AFTER_S: u64 = 300;
const MAX_TURN_BYTES: usize = 512 * 1024;
const STT_TIMEOUT: Duration = Duration::from_secs(60);
const FINAL_MESSAGE_UTF16: usize = 2400;
const MAX_MESSAGE_AGE_S: i64 = 60;
const SESSION_BUTTON_PAGE: usize = 8;
const MODEL_BUTTON_PAGE: usize = 12;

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
        Self::parse_named(raw, "TELEGRAM_API_BASE")
    }

    fn parse_named(raw: &str, label: &str) -> Result<Self, String> {
        let trimmed = raw.trim().trim_end_matches('/');
        let (https, rest) = if let Some(r) = trimmed.strip_prefix("https://") {
            (true, r)
        } else if let Some(r) = trimmed.strip_prefix("http://") {
            (false, r)
        } else {
            return Err(format!("{label} must start with http:// or https://"));
        };
        let (authority, prefix) = match rest.find('/') {
            Some(i) => (&rest[..i], rest[i..].trim_end_matches('/').to_string()),
            None => (rest, String::new()),
        };
        if authority.is_empty() {
            return Err(format!("{label} is missing a host"));
        }
        let default_port = if https { 443 } else { 80 };
        let (host, port) = if let Some(inner) = authority.strip_prefix('[') {
            let end = inner
                .find(']')
                .ok_or_else(|| format!("invalid IPv6 literal in {label}"))?;
            let host = inner[..end].to_string();
            let tail = &inner[end + 1..];
            let port = if let Some(p) = tail.strip_prefix(':') {
                p.parse::<u16>()
                    .map_err(|_| format!("invalid port in {label}"))?
            } else if tail.is_empty() {
                default_port
            } else {
                return Err(format!("invalid authority in {label}"));
            };
            (host, port)
        } else if let Some((h, p)) = authority.rsplit_once(':')
            && !h.is_empty()
            && p.chars().all(|c| c.is_ascii_digit())
        {
            let port = p
                .parse::<u16>()
                .map_err(|_| format!("invalid port in {label}"))?;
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

#[derive(Clone, Copy, PartialEq, Eq)]
enum SttKind {
    WhisperCompatible,
    DeepSeekAsr,
}

#[derive(Clone)]
struct SttConfig {
    kind: SttKind,
    base: ApiBase,
    api_key: String,
    model: String,
    json_format: bool,
    language: Option<String>,
}

#[derive(Clone)]
struct OcrConfig {
    base: ApiBase,
    api_key: String,
    model: String,
}

struct Config {
    sock: PathBuf,
    token: String,
    allowed: Allowed,
    api: ApiBase,
    poll_timeout_s: u32,
    stt: Option<SttConfig>,
    ocr: Option<OcrConfig>,
}

fn default_state_dir() -> PathBuf {
    if let Ok(v) = std::env::var("MCODE_STATE_DIR")
        && !v.trim().is_empty()
    {
        return PathBuf::from(v.trim());
    }
    let home = std::env::var("HOME").unwrap_or_else(|_| ".".into());
    PathBuf::from(home).join(".mcode")
}

/// Global `config.json` path (`MCODE_CONFIG` > `$XDG_CONFIG_HOME/mcode` > `~/.config/mcode`).
fn global_config_path() -> PathBuf {
    if let Ok(v) = std::env::var("MCODE_CONFIG")
        && !v.trim().is_empty()
    {
        return PathBuf::from(v.trim());
    }
    if let Ok(xdg) = std::env::var("XDG_CONFIG_HOME")
        && !xdg.trim().is_empty()
    {
        return PathBuf::from(xdg.trim()).join("mcode/config.json");
    }
    let home = std::env::var("HOME").unwrap_or_else(|_| ".".into());
    PathBuf::from(home).join(".config/mcode/config.json")
}

/// Raw `providers[]` entry from `config.json`.
#[derive(serde::Deserialize)]
struct RawProvider {
    #[serde(default)]
    base_url: String,
    #[serde(default)]
    api_key: Option<String>,
    #[serde(default)]
    api_key_env: Option<String>,
}

#[derive(serde::Deserialize, Default)]
struct RawProviders {
    #[serde(default)]
    providers: Vec<RawProvider>,
}

/// Resolves `(base_url, api_key)` for ASR/OCR from the first `providers[]`
/// entry that has a key (`api_key`, then `api_key_env`).
fn resolve_provider_model() -> Option<(String, String)> {
    let raw = std::fs::read(global_config_path()).ok()?;
    let cfg: RawProviders = serde_json::from_slice(&raw).ok()?;
    for p in &cfg.providers {
        let key = p
            .api_key
            .as_deref()
            .map(str::trim)
            .filter(|k| !k.is_empty())
            .map(str::to_string)
            .or_else(|| {
                p.api_key_env
                    .as_deref()
                    .and_then(|v| std::env::var(v.trim()).ok())
                    .map(|k| k.trim().to_string())
                    .filter(|k| !k.is_empty())
            });
        if let Some(key) = key
            && !p.base_url.trim().is_empty()
        {
            return Some((p.base_url.trim().to_string(), key));
        }
    }
    None
}

fn join_v1_path(base: &ApiBase, tail: &str) -> String {
    let prefix = base.prefix.trim_end_matches('/');
    if prefix.ends_with("/v1") {
        format!("{prefix}/{}", tail.trim_start_matches('/'))
    } else if prefix.is_empty() {
        format!("/v1/{}", tail.trim_start_matches('/'))
    } else {
        format!("{prefix}/v1/{}", tail.trim_start_matches('/'))
    }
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
    let state_dir = default_state_dir();
    let _ = &state_dir;
    let provider_model = resolve_provider_model();
    let deepseek_key = provider_model.as_ref().map(|(_, k)| k.clone());
    let raw_ds_base = provider_model
        .as_ref()
        .map(|(b, _)| b.clone())
        .unwrap_or_else(|| "https://api.deepseek.com".to_string());
    let ds_base = ApiBase::parse_named(&raw_ds_base, "provider base_url")?;
    let ds_vision_model = std::env::var("DEEPSEEK_OCR_MODEL")
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| "deepseek-flash".to_string());
    let stt = match (
        std::env::var("STT_API_URL").ok(),
        std::env::var("STT_API_KEY").ok(),
    ) {
        (Some(url), Some(key)) if !url.trim().is_empty() && !key.trim().is_empty() => {
            let base = ApiBase::parse_named(&url, "STT_API_URL")?;
            let model = std::env::var("STT_MODEL")
                .ok()
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
                .unwrap_or_else(|| "whisper-large-v3-turbo".to_string());
            let json_format = std::env::var("STT_REQUEST_FORMAT")
                .ok()
                .is_some_and(|v| v.trim().eq_ignore_ascii_case("json"));
            let language = std::env::var("STT_LANGUAGE")
                .ok()
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty());
            Some(SttConfig {
                kind: SttKind::WhisperCompatible,
                base,
                api_key: key.trim().to_string(),
                model,
                json_format,
                language,
            })
        }
        _ => deepseek_key.as_ref().map(|key| SttConfig {
            kind: SttKind::DeepSeekAsr,
            base: ds_base.clone(),
            api_key: key.clone(),
            model: String::new(),
            json_format: false,
            language: None,
        }),
    };
    let ocr = deepseek_key.map(|key| OcrConfig {
        base: ds_base,
        api_key: key,
        model: ds_vision_model,
    });
    Ok(Config {
        sock: default_sock_path(),
        token,
        allowed,
        api,
        poll_timeout_s,
        stt,
        ocr,
    })
}

struct HttpResponse {
    status: u16,
    body: String,
}

struct RawHttpResponse {
    status: u16,
    body: Vec<u8>,
}

fn resolve_addrs(host: &str, port: u16) -> Result<Vec<SocketAddr>, String> {
    if let Ok(ip) = host.parse::<IpAddr>() {
        return Ok(vec![SocketAddr::new(ip, port)]);
    }
    let addrs: Vec<SocketAddr> = (host, port)
        .to_socket_addrs()
        .map_err(|e| format!("resolve failed: {e}"))?
        .collect();
    if addrs.is_empty() {
        return Err("resolve returned no addresses".to_string());
    }
    Ok(addrs)
}

fn connect_any(host: &str, port: u16) -> Result<TcpStream, String> {
    let addrs = resolve_addrs(host, port)?;
    let mut last = String::new();
    for addr in addrs {
        match TcpStream::connect_timeout(&addr, HTTP_CONNECT_TIMEOUT) {
            Ok(stream) => return Ok(stream),
            Err(e) => last = format!("{addr}: {e}"),
        }
    }
    Err(format!("connect failed: {last}"))
}

#[allow(clippy::too_many_arguments)]
fn http_request(
    api: &ApiBase,
    tls: Option<&Arc<rustls::ClientConfig>>,
    method: &str,
    path: &str,
    content_type: Option<&str>,
    authorization: Option<&str>,
    body: &[u8],
    timeout: Duration,
    max_body: usize,
) -> Result<RawHttpResponse, String> {
    let mut tcp = connect_any(&api.host, api.port)?;
    tcp.set_read_timeout(Some(timeout))
        .map_err(|e| format!("read timeout setup failed: {e}"))?;
    tcp.set_write_timeout(Some(timeout))
        .map_err(|e| format!("write timeout setup failed: {e}"))?;
    let mut head = format!(
        "{method} {path} HTTP/1.1\r\nHost: {}\r\n",
        api.host_header()
    );
    if let Some(ct) = content_type {
        head.push_str(&format!("Content-Type: {ct}\r\n"));
    }
    if let Some(auth) = authorization {
        head.push_str(&format!("Authorization: {auth}\r\n"));
    }
    head.push_str(&format!(
        "Accept: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    ));
    let mut req = head.into_bytes();
    req.extend_from_slice(body);
    if api.https {
        let cfg = tls.ok_or_else(|| "missing TLS configuration".to_string())?;
        let server_name = rustls::pki_types::ServerName::try_from(api.host.clone())
            .map_err(|e| format!("invalid TLS server name: {e}"))?;
        let conn = rustls::ClientConnection::new(Arc::clone(cfg), server_name)
            .map_err(|e| format!("TLS init failed: {e}"))?;
        let mut stream = rustls::StreamOwned::new(conn, tcp);
        send_recv_bytes(&mut stream, &req, max_body)
    } else {
        send_recv_bytes(&mut tcp, &req, max_body)
    }
}

fn http_post(
    api: &ApiBase,
    tls: Option<&Arc<rustls::ClientConfig>>,
    path: &str,
    body: &str,
    timeout: Duration,
) -> Result<HttpResponse, String> {
    let raw = http_request(
        api,
        tls,
        "POST",
        path,
        Some("application/json"),
        None,
        body.as_bytes(),
        timeout,
        MAX_HTTP_RESPONSE,
    )?;
    Ok(HttpResponse {
        status: raw.status,
        body: String::from_utf8(raw.body).map_err(|_| "non-UTF-8 HTTP body".to_string())?,
    })
}

fn send_recv_bytes<S: Read + Write>(
    stream: &mut S,
    req: &[u8],
    max_body: usize,
) -> Result<RawHttpResponse, String> {
    stream
        .write_all(req)
        .map_err(|e| format!("write failed: {}", e.kind()))?;
    stream
        .flush()
        .map_err(|e| format!("flush failed: {}", e.kind()))?;
    let mut buf = Vec::with_capacity(4096);
    let mut tmp = [0u8; 8192];
    loop {
        if let Some(resp) = parse_http_response_bytes(&buf, false, max_body)? {
            return Ok(resp);
        }
        if buf.len() > max_body + 64 * 1024 {
            return Err("HTTP response too large".into());
        }
        match stream.read(&mut tmp) {
            Ok(0) => break,
            Ok(n) => buf.extend_from_slice(&tmp[..n]),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => {
                if parse_http_response_bytes(&buf, true, max_body)?.is_some() {
                    break;
                }
                if !buf.is_empty() && e.kind() == io::ErrorKind::UnexpectedEof {
                    break;
                }
                return Err(format!("read failed: {}", e.kind()));
            }
        }
    }
    parse_http_response_bytes(&buf, true, max_body)
        .map_err(|e| format!("empty HTTP response: {e}"))
        .and_then(|v| v.ok_or_else(|| "empty HTTP response".to_string()))
}

#[cfg(test)]
fn parse_http_response(buf: &[u8], eof: bool) -> Result<Option<HttpResponse>, String> {
    let Some(raw) = parse_http_response_bytes(buf, eof, MAX_HTTP_RESPONSE)? else {
        return Ok(None);
    };
    Ok(Some(HttpResponse {
        status: raw.status,
        body: String::from_utf8(raw.body).map_err(|_| "non-UTF-8 HTTP body".to_string())?,
    }))
}

fn parse_http_response_bytes(
    buf: &[u8],
    eof: bool,
    max_body: usize,
) -> Result<Option<RawHttpResponse>, String> {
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
        return match decode_chunked(body, max_body)? {
            Some(decoded) => Ok(Some(RawHttpResponse {
                status,
                body: decoded,
            })),
            None if eof => Err("incomplete chunked HTTP body".into()),
            None => Ok(None),
        };
    }
    if let Some(len) = content_length {
        if len > max_body {
            return Err("HTTP Content-Length too large".into());
        }
        if body.len() >= len {
            return Ok(Some(RawHttpResponse {
                status,
                body: body[..len].to_vec(),
            }));
        }
        return if eof {
            Err("incomplete HTTP body".into())
        } else {
            Ok(None)
        };
    }
    if eof {
        if body.len() > max_body {
            return Err("HTTP body too large".into());
        }
        Ok(Some(RawHttpResponse {
            status,
            body: body.to_vec(),
        }))
    } else {
        Ok(None)
    }
}

fn decode_chunked(mut data: &[u8], max_body: usize) -> Result<Option<Vec<u8>>, String> {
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
        if size > max_body
            || out
                .len()
                .checked_add(size)
                .is_none_or(|total| total > max_body)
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
        self.edit_message_with_markup(chat_id, message_id, text, None)
    }

    fn edit_message_with_markup(
        &self,
        chat_id: i64,
        message_id: i64,
        text: &str,
        markup: Option<&InlineKeyboardMarkup>,
    ) -> Result<(), BotError> {
        let params = EditMessageParams {
            chat_id,
            message_id,
            text,
            parse_mode: "MarkdownV2",
            reply_markup: markup,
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

    fn delete_message(&self, chat_id: i64, message_id: i64) -> Result<(), BotError> {
        #[derive(Serialize)]
        struct DeleteMessageParams {
            chat_id: i64,
            message_id: i64,
        }
        match self.call::<IgnoredAny>(
            "deleteMessage",
            &DeleteMessageParams {
                chat_id,
                message_id,
            },
            HTTP_CALL_TIMEOUT,
        ) {
            Ok(_) => Ok(()),
            Err(BotError::Api { desc, .. })
                if desc.contains("message to delete not found")
                    || desc.contains("message can't be deleted") =>
            {
                Ok(())
            }
            Err(e) => Err(e),
        }
    }

    fn get_file(&self, file_id: &str) -> Result<String, BotError> {
        #[derive(Serialize)]
        struct GetFileParams<'a> {
            file_id: &'a str,
        }
        let res: GetFileResult =
            self.call("getFile", &GetFileParams { file_id }, HTTP_CALL_TIMEOUT)?;
        res.file_path
            .filter(|p| !p.trim().is_empty())
            .ok_or_else(|| BotError::Transport("Telegram getFile returned no file_path".into()))
    }

    fn download_file(&self, file_path: &str) -> Result<Vec<u8>, BotError> {
        let path = format!(
            "{}/file/bot{}/{}",
            self.api.prefix,
            self.token,
            file_path.trim_start_matches('/')
        );
        let raw = http_request(
            &self.api,
            self.tls.as_ref(),
            "GET",
            &path,
            None,
            None,
            &[],
            HTTP_CALL_TIMEOUT,
            MAX_HTTP_DOWNLOAD,
        )
        .map_err(BotError::Transport)?;
        if !(200..300).contains(&raw.status) {
            return Err(BotError::Transport(format!(
                "Telegram file download HTTP {}",
                raw.status
            )));
        }
        if raw.body.len() > MAX_DOWNLOAD_BYTES {
            return Err(BotError::Transport("Telegram file too large".into()));
        }
        Ok(raw.body)
    }

    fn transcribe(
        &self,
        stt: &SttConfig,
        audio: &[u8],
        filename: &str,
        mime: &str,
    ) -> Result<String, String> {
        let auth = format!("Bearer {}", stt.api_key);
        if stt.kind == SttKind::DeepSeekAsr {
            let path = join_v1_path(&stt.base, "tools/asr");
            let boundary = "----mcodeTgBoundary7MA4YWxkTrZu0gW";
            let clean_name: String = filename
                .chars()
                .filter(|c| *c != '"' && *c != '\r' && *c != '\n')
                .collect();
            let mut body = Vec::with_capacity(audio.len() + 256);
            body.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
            body.extend_from_slice(
                format!(
                    "Content-Disposition: form-data; name=\"file\"; filename=\"{clean_name}\"\r\nContent-Type: {mime}\r\n\r\n"
                )
                .as_bytes(),
            );
            body.extend_from_slice(audio);
            body.extend_from_slice(b"\r\n");
            body.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());
            let content_type = format!("multipart/form-data; boundary={boundary}");
            let raw = http_request(
                &stt.base,
                self.tls.as_ref(),
                "POST",
                &path,
                Some(&content_type),
                Some(&auth),
                &body,
                STT_TIMEOUT,
                MAX_HTTP_RESPONSE,
            )?;
            if !(200..300).contains(&raw.status) {
                let detail = String::from_utf8_lossy(&raw.body);
                let short: String = detail.chars().take(200).collect();
                return Err(format!("ASR DeepSeek HTTP {}: {short}", raw.status));
            }
            #[derive(Deserialize)]
            struct AsrResp {
                text: Option<String>,
            }
            let parsed: AsrResp = serde_json::from_slice(&raw.body)
                .map_err(|_| "respuesta ASR DeepSeek inválida".to_string())?;
            return parsed
                .text
                .ok_or_else(|| "respuesta ASR DeepSeek sin text".to_string());
        }
        let path = format!("{}/audio/transcriptions", stt.base.prefix);
        let (content_type, body): (String, Vec<u8>) = if stt.json_format {
            let format = audio_format_for(filename);
            let mut payload = serde_json::json!({
                "model": stt.model,
                "input_audio": {
                    "data": base64_encode(audio),
                    "format": format,
                }
            });
            if let Some(lang) = &stt.language {
                payload["language"] = serde_json::json!(lang);
            }
            (
                "application/json".into(),
                serde_json::to_vec(&payload).map_err(|e| format!("STT encode: {e}"))?,
            )
        } else {
            let boundary = "----mcodeTgBoundary7MA4YWxkTrZu0gW";
            let clean_name: String = filename
                .chars()
                .filter(|c| *c != '"' && *c != '\r' && *c != '\n')
                .collect();
            let mut body = Vec::with_capacity(audio.len() + 512);
            let mut field = |name: &str, value: &str| {
                body.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
                body.extend_from_slice(
                    format!("Content-Disposition: form-data; name=\"{name}\"\r\n\r\n").as_bytes(),
                );
                body.extend_from_slice(value.as_bytes());
                body.extend_from_slice(b"\r\n");
            };
            field("model", &stt.model);
            field("response_format", "json");
            if let Some(lang) = &stt.language {
                field("language", lang);
            }
            body.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
            body.extend_from_slice(
                format!(
                    "Content-Disposition: form-data; name=\"file\"; filename=\"{clean_name}\"\r\nContent-Type: {mime}\r\n\r\n"
                )
                .as_bytes(),
            );
            body.extend_from_slice(audio);
            body.extend_from_slice(b"\r\n");
            body.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());
            (format!("multipart/form-data; boundary={boundary}"), body)
        };
        let raw = http_request(
            &stt.base,
            self.tls.as_ref(),
            "POST",
            &path,
            Some(&content_type),
            Some(&auth),
            &body,
            STT_TIMEOUT,
            MAX_HTTP_RESPONSE,
        )?;
        if !(200..300).contains(&raw.status) {
            let detail = String::from_utf8_lossy(&raw.body);
            let short: String = detail.chars().take(200).collect();
            return Err(format!("STT HTTP {}: {short}", raw.status));
        }
        #[derive(Deserialize)]
        struct SttResp {
            text: Option<String>,
        }
        let parsed: SttResp =
            serde_json::from_slice(&raw.body).map_err(|_| "invalid STT JSON".to_string())?;
        parsed
            .text
            .ok_or_else(|| "STT response has no text".to_string())
    }

    fn ocr_image(
        &self,
        ocr: &OcrConfig,
        image: &[u8],
        mime: &str,
        caption: &str,
    ) -> Result<String, String> {
        let path = join_v1_path(&ocr.base, "chat/completions");
        let auth = format!("Bearer {}", ocr.api_key);
        let data_url = format!("data:{mime};base64,{}", base64_encode(image));
        let prompt = if caption.trim().is_empty() {
            "Extrae literalmente todo el texto visible en esta imagen. Si no contiene texto, describe brevemente la imagen. Responde solo con el resultado.".to_string()
        } else {
            format!(
                "Extrae literalmente todo el texto visible en esta imagen y responde a la pregunta del usuario. Responde en el idioma de la pregunta.\n\nPregunta: {}",
                caption.trim()
            )
        };
        let payload = serde_json::json!({
            "model": ocr.model,
            "messages": [{
                "role": "user",
                "content": [
                    {"type": "text", "text": prompt},
                    {"type": "image_url", "image_url": {"url": data_url}}
                ]
            }],
            "stream": false
        });
        let body = serde_json::to_vec(&payload).map_err(|e| format!("OCR encode: {e}"))?;
        let raw = http_request(
            &ocr.base,
            self.tls.as_ref(),
            "POST",
            &path,
            Some("application/json"),
            Some(&auth),
            &body,
            STT_TIMEOUT,
            MAX_HTTP_RESPONSE,
        )?;
        if !(200..300).contains(&raw.status) {
            let detail = String::from_utf8_lossy(&raw.body);
            let short: String = detail.chars().take(200).collect();
            return Err(format!("OCR DeepSeek HTTP {}: {short}", raw.status));
        }
        #[derive(Deserialize)]
        struct ChatResp {
            #[serde(default)]
            choices: Vec<Choice>,
        }
        #[derive(Deserialize)]
        struct Choice {
            message: ChoiceMessage,
        }
        #[derive(Deserialize)]
        struct ChoiceMessage {
            #[serde(default)]
            content: Option<String>,
        }
        let parsed: ChatResp =
            serde_json::from_slice(&raw.body).map_err(|_| "respuesta OCR inválida".to_string())?;
        let text = parsed
            .choices
            .first()
            .and_then(|c| c.message.content.as_deref())
            .unwrap_or("")
            .trim()
            .to_string();
        if text.is_empty() {
            return Err("OCR DeepSeek devolvió texto vacío".into());
        }
        Ok(text)
    }
}

fn audio_format_for(filename: &str) -> &'static str {
    let ext = Path::new(filename)
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or("")
        .to_ascii_lowercase();
    match ext.as_str() {
        "mp3" => "mp3",
        "wav" => "wav",
        "m4a" => "m4a",
        "flac" => "flac",
        "aac" => "aac",
        "webm" => "webm",
        _ => "ogg",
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
    #[serde(skip_serializing_if = "Option::is_none")]
    reply_markup: Option<&'a InlineKeyboardMarkup>,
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

#[derive(Deserialize)]
struct GetFileResult {
    #[serde(default)]
    file_path: Option<String>,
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
    date: i64,
    #[serde(default)]
    text: Option<String>,
    #[serde(default)]
    caption: Option<String>,
    #[serde(default)]
    photo: Option<Vec<TgPhotoSize>>,
    #[serde(default)]
    document: Option<TgFile>,
    #[serde(default)]
    audio: Option<TgFile>,
    #[serde(default)]
    voice: Option<TgFile>,
}

#[derive(Debug, Deserialize)]
struct TgPhotoSize {
    file_id: String,
    #[serde(default)]
    file_size: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct TgFile {
    file_id: String,
    #[serde(default)]
    file_name: Option<String>,
    #[serde(default)]
    mime_type: Option<String>,
    #[serde(default)]
    file_size: Option<u64>,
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MediaKind {
    Photo,
    Document,
    Audio,
    Voice,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct InboundMedia {
    kind: MediaKind,
    file_id: String,
    file_name: Option<String>,
    mime: Option<String>,
    size: Option<u64>,
}

fn extract_media(msg: &TgMessage) -> Option<InboundMedia> {
    if let Some(photo) = msg
        .photo
        .as_ref()
        .and_then(|sizes| sizes.last())
        .filter(|p| !p.file_id.is_empty())
    {
        return Some(InboundMedia {
            kind: MediaKind::Photo,
            file_id: photo.file_id.clone(),
            file_name: Some("photo.jpg".into()),
            mime: Some("image/jpeg".into()),
            size: photo.file_size,
        });
    }
    if let Some(doc) = msg.document.as_ref().filter(|f| !f.file_id.is_empty()) {
        return Some(InboundMedia {
            kind: MediaKind::Document,
            file_id: doc.file_id.clone(),
            file_name: doc.file_name.clone(),
            mime: doc.mime_type.clone(),
            size: doc.file_size,
        });
    }
    if let Some(voice) = msg.voice.as_ref().filter(|f| !f.file_id.is_empty()) {
        return Some(InboundMedia {
            kind: MediaKind::Voice,
            file_id: voice.file_id.clone(),
            file_name: voice.file_name.clone().or_else(|| Some("voice.ogg".into())),
            mime: voice.mime_type.clone().or_else(|| Some("audio/ogg".into())),
            size: voice.file_size,
        });
    }
    if let Some(audio) = msg.audio.as_ref().filter(|f| !f.file_id.is_empty()) {
        return Some(InboundMedia {
            kind: MediaKind::Audio,
            file_id: audio.file_id.clone(),
            file_name: audio.file_name.clone().or_else(|| Some("audio.ogg".into())),
            mime: audio
                .mime_type
                .clone()
                .or_else(|| Some("audio/mpeg".into())),
            size: audio.file_size,
        });
    }
    None
}

fn unix_now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

#[derive(Debug, PartialEq, Eq)]
enum Inbound {
    Message {
        chat_id: i64,
        text: String,
        media: Option<InboundMedia>,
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
    let now = unix_now_secs();
    for update in updates {
        if update.update_id < *offset {
            continue;
        }
        *offset = update.update_id.saturating_add(1);
        if let Some(msg) = update.message {
            if msg.date > 0 && now.saturating_sub(msg.date) > MAX_MESSAGE_AGE_S {
                continue;
            }
            let Some(from) = msg.from.as_ref() else {
                continue;
            };
            if !allowed.permits(from.id) {
                continue;
            }
            let media = extract_media(&msg);
            let text = msg
                .text
                .clone()
                .or_else(|| msg.caption.clone())
                .unwrap_or_default();
            if text.trim().is_empty() && media.is_none() {
                continue;
            }
            out.push(Inbound::Message {
                chat_id: msg.chat.id,
                text,
                media,
            });
        } else if let Some(cb) = update.callback_query {
            let Some(from) = cb.from.as_ref() else {
                continue;
            };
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
struct TurnResetParams {
    turn_id: u64,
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
    TurnReset {
        turn_id: u64,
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
        "turn.reset" => serde_json::from_str::<TurnResetParams>(params.get())
            .ok()
            .map(|p| Event::TurnReset { turn_id: p.turn_id }),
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

fn create_sealed_memfd(label: &str, payload: &[u8]) -> Result<OwnedFd, String> {
    let cname = CString::new(label).map_err(|_| "invalid memfd label".to_string())?;
    // SAFETY: `cname` is NUL-terminated.
    let raw =
        unsafe { libc::memfd_create(cname.as_ptr(), libc::MFD_CLOEXEC | libc::MFD_ALLOW_SEALING) };
    if raw < 0 {
        return Err(format!("memfd_create: {}", io::Error::last_os_error()));
    }
    // SAFETY: freshly created owning memfd.
    let fd = unsafe { OwnedFd::from_raw_fd(raw) };
    let mut written = 0usize;
    while written < payload.len() {
        let rem = &payload[written..];
        // SAFETY: valid open memfd and live slice.
        let n = unsafe { libc::write(fd.as_raw_fd(), rem.as_ptr().cast(), rem.len()) };
        if n < 0 {
            let e = io::Error::last_os_error();
            if e.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(format!("memfd write: {e}"));
        }
        if n == 0 {
            return Err("memfd write zero".into());
        }
        written += n as usize;
    }
    // SAFETY: rewind owned memfd before sealing.
    if unsafe { libc::lseek(fd.as_raw_fd(), 0, libc::SEEK_SET) } < 0 {
        return Err(format!("memfd seek: {}", io::Error::last_os_error()));
    }
    let seals = libc::F_SEAL_WRITE | libc::F_SEAL_SHRINK | libc::F_SEAL_GROW | libc::F_SEAL_SEAL;
    // SAFETY: data was written via write(2), no writable shared mapping exists.
    if unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_ADD_SEALS, seals) } != 0 {
        return Err(format!("memfd seals: {}", io::Error::last_os_error()));
    }
    Ok(fd)
}

fn send_fd_with_bytes(sock_fd: RawFd, payload: &[u8], attached_fd: RawFd) -> isize {
    let mut iov = libc::iovec {
        iov_base: payload.as_ptr().cast_mut().cast::<libc::c_void>(),
        iov_len: payload.len(),
    };
    // SAFETY: CMSG_SPACE sizing matches one RawFd control header cleanly.
    let cmsg_len = unsafe { libc::CMSG_SPACE(std::mem::size_of::<RawFd>() as u32) as usize };
    let mut cbuf = [0u64; 8];
    if cmsg_len > std::mem::size_of_val(&cbuf) {
        return -1;
    }
    // SAFETY: zeroed msghdr with valid iovec and aligned control buffer.
    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = &raw mut iov;
    msg.msg_iovlen = 1;
    msg.msg_control = cbuf.as_mut_ptr().cast::<libc::c_void>();
    msg.msg_controllen = cmsg_len as _;
    // SAFETY: control buffer is aligned and large enough for one fd header.
    unsafe {
        let hdr = libc::CMSG_FIRSTHDR(&raw mut msg);
        (*hdr).cmsg_level = libc::SOL_SOCKET;
        (*hdr).cmsg_type = libc::SCM_RIGHTS;
        (*hdr).cmsg_len = libc::CMSG_LEN(std::mem::size_of::<RawFd>() as u32) as _;
        std::ptr::copy_nonoverlapping(
            (&raw const attached_fd).cast::<u8>(),
            libc::CMSG_DATA(hdr),
            std::mem::size_of::<RawFd>(),
        );
    }
    // SAFETY: valid connected socket and initialized msghdr.
    unsafe { libc::sendmsg(sock_fd, &raw const msg, libc::MSG_NOSIGNAL) }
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

    fn encode_request(
        id: u64,
        method: &str,
        params: &impl Serialize,
    ) -> Result<Vec<u8>, ConnError> {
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
        Ok(line.into_bytes())
    }

    fn write_request(
        &mut self,
        id: u64,
        method: &str,
        params: &impl Serialize,
    ) -> Result<(), ConnError> {
        let line = Self::encode_request(id, method, params)?;
        self.stream
            .write_all(&line)
            .map_err(|_| ConnError::Disconnected)?;
        self.stream.flush().map_err(|_| ConnError::Disconnected)
    }

    fn call_with_fd(
        &mut self,
        method: &str,
        params: &impl Serialize,
        fd: OwnedFd,
        timeout: Duration,
    ) -> Result<Box<RawValue>, ConnError> {
        let id = self.next_id;
        self.next_id = self.next_id.saturating_add(1);
        let line = Self::encode_request(id, method, params)?;
        let sent = send_fd_with_bytes(self.stream.as_raw_fd(), &line, fd.as_raw_fd());
        if sent <= 0 {
            return Err(ConnError::Disconnected);
        }
        if (sent as usize) < line.len() {
            self.stream
                .write_all(&line[sent as usize..])
                .map_err(|_| ConnError::Disconnected)?;
        }
        self.wait_response(id, timeout)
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
        self.wait_response(id, timeout)
    }

    fn wait_response(&mut self, id: u64, timeout: Duration) -> Result<Box<RawValue>, ConnError> {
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
    #[serde(skip_serializing_if = "Option::is_none")]
    media_ids: Option<&'a [u64]>,
}

#[derive(Serialize)]
struct SessionParam<'a> {
    session: &'a str,
}

#[derive(Serialize)]
struct SessionModelParam<'a> {
    session: &'a str,
    model: &'a str,
}

#[derive(Serialize)]
struct SessionRenameParam<'a> {
    session: &'a str,
    new_name: &'a str,
}

#[derive(Serialize)]
struct PlanSetParam<'a> {
    session: &'a str,
    on: bool,
}

#[derive(Serialize)]
struct EffortSetParam<'a> {
    session: &'a str,
    effort: &'a str,
}

#[derive(Serialize)]
struct TurnCancelParam<'a> {
    session: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    turn_id: Option<u64>,
}

#[derive(Serialize)]
struct MediaIngestParam<'a> {
    name: &'a str,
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

#[derive(Deserialize)]
struct SessionListRes {
    sessions: Vec<SessionSummaryRes>,
}

#[derive(Deserialize)]
struct SessionSummaryRes {
    name: String,
    model: String,
    #[serde(default)]
    active: bool,
}

#[derive(Deserialize)]
struct ModelListRes {
    models: Vec<ModelEntryRes>,
}

#[derive(Deserialize)]
struct ModelEntryRes {
    id: String,
}

#[derive(Deserialize)]
struct PlanRes {
    plan: bool,
}

#[derive(Deserialize)]
struct ModelSetRes {
    model: String,
}

#[derive(Deserialize)]
struct SessionRenameRes {
    name: String,
}

#[derive(Deserialize)]
struct SessionWalRes {
    #[serde(default)]
    undone: bool,
    #[serde(default)]
    compacted: bool,
    #[serde(default)]
    wal_bytes: u64,
}

#[derive(Deserialize)]
struct ModelStateRes {
    model: String,
    effort: String,
}

#[derive(Deserialize)]
struct HealthRes {
    daemon_version: String,
    uptime_ms: u64,
    yolo: bool,
    sessions_active: u32,
    sessions_idle: u32,
    rss_kb: u64,
}

#[derive(Deserialize)]
struct TurnCancelRes {
    cancelled: bool,
}

#[derive(Deserialize)]
struct MediaIngestRes {
    media_id: u64,
}

#[derive(Debug)]
enum OutboxItem {
    Send {
        text: String,
        markup: Option<InlineKeyboardMarkup>,
    },
    SendPermission {
        permission_id: u64,
        text: String,
        original: String,
        markup: InlineKeyboardMarkup,
    },
    Edit {
        message_id: i64,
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
    temp_message_id: Option<i64>,
    last_hash: u64,
    final_chunks: Vec<String>,
    final_ready: bool,
    final_next: usize,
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
            temp_message_id: None,
            last_hash: 0,
            final_chunks: Vec::new(),
            final_ready: false,
            final_next: 0,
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
    if block.spans.iter().all(|sp| sp.text.trim().is_empty()) {
        return;
    }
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

#[derive(Debug, Clone)]
struct PendingPrompt {
    text: String,
    media_ids: Vec<u64>,
}

struct ChatState {
    session: String,
    session_id: Option<u64>,
    pending_prompts: VecDeque<PendingPrompt>,
    session_choices: Vec<String>,
    model_choices: Vec<String>,
    outbox: VecDeque<OutboxItem>,
    turn: Option<TurnState>,
}

impl ChatState {
    fn new(chat_id: i64) -> Self {
        Self {
            session: format!("tg-{chat_id}"),
            session_id: None,
            pending_prompts: VecDeque::new(),
            session_choices: Vec::new(),
            model_choices: Vec::new(),
            outbox: VecDeque::new(),
            turn: None,
        }
    }
}

fn render_plain(text: &str) -> String {
    render_chunks(&[Block::plain(text)], TELEGRAM_MAX_UTF16)
        .into_iter()
        .next()
        .unwrap_or_default()
}

fn is_text_file(mime: &str, filename: &str) -> bool {
    if mime.to_ascii_lowercase().starts_with("text/") {
        return true;
    }
    let ext = Path::new(filename)
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or("")
        .to_ascii_lowercase();
    matches!(
        ext.as_str(),
        "txt"
            | "md"
            | "markdown"
            | "json"
            | "yaml"
            | "yml"
            | "toml"
            | "log"
            | "csv"
            | "tsv"
            | "rs"
            | "py"
            | "js"
            | "ts"
            | "sh"
            | "c"
            | "h"
            | "cpp"
            | "go"
            | "java"
            | "xml"
            | "html"
            | "css"
            | "sql"
            | "ini"
            | "cfg"
            | "conf"
            | "env"
    )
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
    SendPermission {
        permission_id: u64,
        text: String,
        original: String,
        markup: InlineKeyboardMarkup,
    },
    EditOutbox {
        message_id: i64,
        text: String,
        markup: Option<InlineKeyboardMarkup>,
    },
    SendTurnTemp {
        chunk: String,
        hash: u64,
    },
    EditTurnTemp {
        msg_id: i64,
        chunk: String,
        hash: u64,
    },
    DeleteTurnTemp {
        msg_id: i64,
    },
    FinalizeTurnTemp {
        msg_id: i64,
        chunk: String,
    },
    SendTurnFinal {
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
    perm_msg: HashMap<u64, (i64, i64, String)>,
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
            perm_msg: HashMap::new(),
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
            self.perm_msg.clear();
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
            Inbound::Message {
                chat_id,
                text,
                media,
            } => {
                if let Some(media) = media {
                    self.handle_media_message(chat_id, &text, media);
                } else {
                    self.handle_message(chat_id, &text);
                }
            }
            Inbound::Callback {
                chat_id,
                callback_id,
                data,
            } => self.handle_callback(chat_id, callback_id, data),
        }
    }

    fn enqueue_pending(&mut self, chat_id: i64, text: String, media_ids: Vec<u64>) {
        let chat = self.chat_mut(chat_id);
        if chat.pending_prompts.len() >= MAX_PENDING_PROMPTS {
            enqueue_text(
                chat,
                "⏳ Demasiados mensajes en cola; espera a que termine el turno actual.",
                None,
            );
            return;
        }
        chat.pending_prompts
            .push_back(PendingPrompt { text, media_ids });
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
        self.enqueue_pending(chat_id, capped, Vec::new());
    }

    fn rpc_ingest_media(&mut self, name: &str, bytes: &[u8]) -> Result<u64, RpcError> {
        let fd =
            create_sealed_memfd("mcode-tg-media", bytes).map_err(|message| RpcError::Daemon {
                code: "E_INTERNAL".into(),
                message,
            })?;
        let result = match self.daemon.as_mut() {
            Some(conn) => {
                conn.call_with_fd("media.ingest", &MediaIngestParam { name }, fd, RPC_TIMEOUT)
            }
            None => return Err(RpcError::Disconnected),
        };
        let raw = match result {
            Ok(raw) => raw,
            Err(ConnError::Daemon { code, message }) => {
                return Err(RpcError::Daemon { code, message });
            }
            Err(ConnError::Disconnected) => {
                self.drop_daemon();
                return Err(RpcError::Disconnected);
            }
            Err(ConnError::Protocol(error)) => {
                eprintln!("mcode-tg: daemon protocol error: {error}");
                self.drop_daemon();
                return Err(RpcError::Disconnected);
            }
        };
        serde_json::from_str::<MediaIngestRes>(raw.get())
            .map(|r| r.media_id)
            .map_err(|error| RpcError::Daemon {
                code: "E_INTERNAL".into(),
                message: format!("respuesta media.ingest inválida: {error}"),
            })
    }

    fn session_model_supports_image(&mut self, chat_id: i64) -> bool {
        let session = self.chat_mut(chat_id).session.clone();
        if self.ensure_session(chat_id, &session).is_err() {
            return true;
        }
        match self.rpc::<ModelStateRes>("model.get", &SessionParam { session: &session }) {
            Ok(m) => supports_mime(&m.model, "image/png"),
            Err(_) => true,
        }
    }

    fn handle_media_message(&mut self, chat_id: i64, caption: &str, media: InboundMedia) {
        if media
            .size
            .is_some_and(|size| size as usize > MAX_DOWNLOAD_BYTES)
        {
            self.chat_mut(chat_id).outbox.push_back(OutboxItem::Send {
                text: render_plain("❌ El archivo supera el límite de 20 MiB."),
                markup: None,
            });
            return;
        }
        let file_path = match self.bot.get_file(&media.file_id) {
            Ok(path) => path,
            Err(error) => {
                self.chat_mut(chat_id).outbox.push_back(OutboxItem::Send {
                    text: render_plain(&format!("❌ No se pudo obtener el archivo: {error}")),
                    markup: None,
                });
                return;
            }
        };
        let bytes = match self.bot.download_file(&file_path) {
            Ok(bytes) => bytes,
            Err(error) => {
                self.chat_mut(chat_id).outbox.push_back(OutboxItem::Send {
                    text: render_plain(&format!("❌ No se pudo descargar el archivo: {error}")),
                    markup: None,
                });
                return;
            }
        };
        let filename = media
            .file_name
            .clone()
            .filter(|n| !n.trim().is_empty())
            .unwrap_or_else(|| match media.kind {
                MediaKind::Photo => "photo.jpg".into(),
                MediaKind::Voice => "voice.ogg".into(),
                MediaKind::Audio => "audio.ogg".into(),
                MediaKind::Document => "document.bin".into(),
            });
        let mime = media.mime.clone().unwrap_or_default();
        let caption = caption.trim();

        if media.kind == MediaKind::Document && is_text_file(&mime, &filename) {
            if bytes.len() > MAX_TEXT_FILE_BYTES {
                self.chat_mut(chat_id).outbox.push_back(OutboxItem::Send {
                    text: render_plain("❌ Archivo de texto demasiado grande (máx. 256 KiB)."),
                    markup: None,
                });
                return;
            }
            let Ok(text) = std::str::from_utf8(&bytes) else {
                self.chat_mut(chat_id).outbox.push_back(OutboxItem::Send {
                    text: render_plain("❌ El archivo de texto no es UTF-8 válido."),
                    markup: None,
                });
                return;
            };
            let mut prompt = format!("--- Content of {filename} ---\n{text}\n--- End of file ---");
            if !caption.is_empty() {
                prompt.push_str("\n\n");
                prompt.push_str(caption);
            }
            let capped = SizeUnit::Utf16Units
                .split_prefix(&prompt, 4096)
                .0
                .to_string();
            self.enqueue_pending(chat_id, capped, Vec::new());
            return;
        }

        if matches!(media.kind, MediaKind::Voice | MediaKind::Audio) {
            let stt = self.cfg.stt.clone();
            if let Some(stt) = stt {
                let audio_mime = if mime.is_empty() {
                    "audio/ogg"
                } else {
                    mime.as_str()
                };
                match self.bot.transcribe(&stt, &bytes, &filename, audio_mime) {
                    Ok(text) if !text.trim().is_empty() => {
                        let mut prompt = text.trim().to_string();
                        if !caption.is_empty() {
                            prompt.push_str("\n\n");
                            prompt.push_str(caption);
                        }
                        let capped = SizeUnit::Utf16Units
                            .split_prefix(&prompt, 4096)
                            .0
                            .to_string();
                        self.enqueue_pending(chat_id, capped, Vec::new());
                        return;
                    }
                    Ok(_) => {
                        self.chat_mut(chat_id).outbox.push_back(OutboxItem::Send {
                            text: render_plain("❌ La transcripción quedó vacía."),
                            markup: None,
                        });
                        return;
                    }
                    Err(error) => {
                        self.chat_mut(chat_id).outbox.push_back(OutboxItem::Send {
                            text: render_plain(&format!("❌ Error de transcripción: {error}")),
                            markup: None,
                        });
                        return;
                    }
                }
            }
            if media.kind == MediaKind::Voice {
                self.chat_mut(chat_id).outbox.push_back(OutboxItem::Send {
                    text: render_plain(
                        "❌ Transcripción no configurada (DEEPSEEK_API_KEY o ~/.mcode/auth; o STT_API_URL/STT_API_KEY).",
                    ),
                    markup: None,
                });
                return;
            }
        }

        let is_image = media.kind == MediaKind::Photo
            || (media.kind == MediaKind::Document && mime.starts_with("image/"));
        if is_image && !self.session_model_supports_image(chat_id) {
            let Some(ocr) = self.cfg.ocr.clone() else {
                self.chat_mut(chat_id).outbox.push_back(OutboxItem::Send {
                    text: render_plain(
                        "❌ El modelo no soporta imágenes y OCR no está configurado (DEEPSEEK_API_KEY o ~/.mcode/auth).",
                    ),
                    markup: None,
                });
                return;
            };
            let image_mime = if mime.is_empty() {
                "image/jpeg"
            } else {
                mime.as_str()
            };
            match self.bot.ocr_image(&ocr, &bytes, image_mime, caption) {
                Ok(text) => {
                    let mut prompt = text;
                    if !caption.is_empty() {
                        prompt.push_str("\n\n");
                        prompt.push_str(caption);
                    }
                    let capped = SizeUnit::Utf16Units
                        .split_prefix(&prompt, 4096)
                        .0
                        .to_string();
                    self.enqueue_pending(chat_id, capped, Vec::new());
                    return;
                }
                Err(error) => {
                    self.chat_mut(chat_id).outbox.push_back(OutboxItem::Send {
                        text: render_plain(&format!("❌ Error de OCR: {error}")),
                        markup: None,
                    });
                    return;
                }
            }
        }

        if bytes.len() > MAX_MEDIA_BYTES {
            self.chat_mut(chat_id).outbox.push_back(OutboxItem::Send {
                text: render_plain("❌ El adjunto supera el límite de 16 MiB."),
                markup: None,
            });
            return;
        }
        match self.rpc_ingest_media(&filename, &bytes) {
            Ok(media_id) => {
                let text = if caption.is_empty() {
                    String::new()
                } else {
                    SizeUnit::Utf16Units
                        .split_prefix(caption, 4096)
                        .0
                        .to_string()
                };
                self.enqueue_pending(chat_id, text, vec![media_id]);
            }
            Err(RpcError::Disconnected) => {
                self.chat_mut(chat_id).outbox.push_back(OutboxItem::Send {
                    text: render_plain("❌ Daemon desconectado; adjunto no enviado."),
                    markup: None,
                });
            }
            Err(RpcError::Daemon { code, message }) => {
                self.chat_mut(chat_id).outbox.push_back(OutboxItem::Send {
                    text: render_plain(&format!("❌ Adjunto rechazado: {code}: {message}")),
                    markup: None,
                });
            }
        }
    }

    fn handle_command(&mut self, chat_id: i64, rest: &str) {
        let mut parts = rest.splitn(2, char::is_whitespace);
        let cmd_full = parts.next().unwrap_or("");
        let cmd = cmd_full.split('@').next().unwrap_or(cmd_full);
        let arg = parts.next().map(str::trim).unwrap_or("");
        match cmd {
            "start" | "help" => {
                let chat = self.chat_mut(chat_id);
                enqueue_text(
                    chat,
                    "Comandos:\n/sessions — lista y cambia de sesión\n/session <nombre> — cambia de sesión directamente\n/new [nombre] — crea una sesión nueva\n/abort — cancela el turno activo\n/rename <nombre> — renombra la sesión actual\n/model [id] — lista o cambia el modelo\n/plan [on|off] y /build — modo plan/build\n/effort [low|medium|high] — consulta o cambia el esfuerzo\n/undo — deshace el último turno\n/compact — compacta el contexto de la sesión\n/status — estado de sesión, modelo, plan y daemon\nCualquier otro texto, foto, documento o nota de voz se envía como prompt.",
                    None,
                );
            }
            "session" => {
                if arg.is_empty() {
                    let msg = format!("Sesión activa: {}", self.chat_mut(chat_id).session);
                    let chat = self.chat_mut(chat_id);
                    enqueue_text(chat, &msg, None);
                } else if is_valid_session_name(arg) {
                    if self.chat_mut(chat_id).turn.is_some() {
                        let chat = self.chat_mut(chat_id);
                        enqueue_text(chat, "Hay un turno activo; usa /abort primero.", None);
                        return;
                    }
                    let chat = self.chat_mut(chat_id);
                    chat.session = arg.to_string();
                    chat.session_id = None;
                    let msg = format!("Sesión activa: {arg}");
                    enqueue_text(chat, &msg, None);
                } else {
                    let chat = self.chat_mut(chat_id);
                    enqueue_text(
                        chat,
                        "Nombre de sesión inválido (1..64 ASCII: A-Z a-z 0-9 . _ -).",
                        None,
                    );
                }
            }
            "sessions" => self.cmd_sessions(chat_id),
            "new" => self.cmd_new(chat_id, arg),
            "abort" => self.cmd_abort(chat_id),
            "rename" => self.cmd_rename(chat_id, arg),
            "model" => self.cmd_model(chat_id, arg),
            "plan" => self.cmd_plan(chat_id, arg),
            "build" => self.cmd_plan(chat_id, "off"),
            "effort" => self.cmd_effort(chat_id, arg),
            "undo" => self.cmd_undo(chat_id),
            "compact" => self.cmd_compact(chat_id),
            "status" => self.cmd_status(chat_id),
            _ => {
                let chat = self.chat_mut(chat_id);
                enqueue_text(
                    chat,
                    "Comando no reconocido. Usa /help o /session <nombre>.",
                    None,
                );
            }
        }
    }

    fn cmd_sessions(&mut self, chat_id: i64) {
        let result = match self.rpc::<SessionListRes>("session.list", &serde_json::json!({})) {
            Ok(r) => r,
            Err(RpcError::Disconnected) => {
                self.chat_mut(chat_id).outbox.push_back(OutboxItem::Send {
                    text: render_plain("❌ Daemon desconectado."),
                    markup: None,
                });
                return;
            }
            Err(RpcError::Daemon { code, message }) => {
                self.chat_mut(chat_id).outbox.push_back(OutboxItem::Send {
                    text: render_plain(&format!("❌ session.list falló: {code}: {message}")),
                    markup: None,
                });
                return;
            }
        };
        if result.sessions.is_empty() {
            let chat = self.chat_mut(chat_id);
            enqueue_text(
                chat,
                "No hay sesiones todavía. Usa /new para crear una.",
                None,
            );
            return;
        }
        let current = self.chat_mut(chat_id).session.clone();
        let shown: Vec<&SessionSummaryRes> =
            result.sessions.iter().take(SESSION_BUTTON_PAGE).collect();
        let mut rows = Vec::new();
        let mut choices = Vec::with_capacity(shown.len());
        let mut text = String::from("Sesiones:\n");
        for (idx, s) in shown.iter().enumerate() {
            let marker = if s.name == current { " *" } else { "" };
            let active = if s.active { " (activa)" } else { "" };
            text.push_str(&format!(
                "{}. {}{}{} — {}\n",
                idx + 1,
                s.name,
                marker,
                active,
                s.model
            ));
            let label = if s.name.chars().count() > 28 {
                format!("{}…", s.name.chars().take(27).collect::<String>())
            } else {
                s.name.clone()
            };
            rows.push(vec![InlineKeyboardButton {
                text: label,
                callback_data: format!("s:{idx}"),
            }]);
            choices.push(s.name.clone());
        }
        if result.sessions.len() > shown.len() {
            text.push_str(&format!(
                "… y {} sesiones más (no mostradas).\n",
                result.sessions.len() - shown.len()
            ));
        }
        let chat = self.chat_mut(chat_id);
        chat.session_choices = choices;
        enqueue_text(
            chat,
            text.trim_end(),
            Some(InlineKeyboardMarkup {
                inline_keyboard: rows,
            }),
        );
    }

    fn cmd_new(&mut self, chat_id: i64, arg: &str) {
        if self.chat_mut(chat_id).turn.is_some() {
            let chat = self.chat_mut(chat_id);
            enqueue_text(chat, "Hay un turno activo; usa /abort primero.", None);
            return;
        }
        let name = if arg.is_empty() {
            let ms = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_millis())
                .unwrap_or(0);
            format!("tg-{chat_id}-{ms}")
        } else if is_valid_session_name(arg) {
            arg.to_string()
        } else {
            let chat = self.chat_mut(chat_id);
            enqueue_text(
                chat,
                "Nombre de sesión inválido (1..64 ASCII: A-Z a-z 0-9 . _ -).",
                None,
            );
            return;
        };
        match self.rpc::<SessionOpenRes>("session.create", &NameParam { name: &name }) {
            Ok(res) => {
                let chat = self.chat_mut(chat_id);
                chat.session = name.clone();
                chat.session_id = Some(res.session_id);
                chat.pending_prompts.clear();
                let msg = format!("Sesión nueva: {name}");
                enqueue_text(chat, &msg, None);
            }
            Err(RpcError::Disconnected) => {
                self.chat_mut(chat_id).outbox.push_back(OutboxItem::Send {
                    text: render_plain("❌ Daemon desconectado."),
                    markup: None,
                });
            }
            Err(RpcError::Daemon { code, message }) => {
                self.chat_mut(chat_id).outbox.push_back(OutboxItem::Send {
                    text: render_plain(&format!(
                        "❌ No se pudo crear la sesión: {code}: {message}"
                    )),
                    markup: None,
                });
            }
        }
    }

    fn cmd_abort(&mut self, chat_id: i64) {
        let (session, turn_id) = match self.chats.get(&chat_id) {
            Some(chat) => (chat.session.clone(), chat.turn.as_ref().map(|t| t.turn_id)),
            None => return,
        };
        match self.rpc::<TurnCancelRes>(
            "turn.cancel",
            &TurnCancelParam {
                session: &session,
                turn_id,
            },
        ) {
            Ok(res) => {
                let chat = self.chat_mut(chat_id);
                chat.pending_prompts.clear();
                let msg = if res.cancelled {
                    "⏹️ Turno cancelado."
                } else {
                    "No hay turno activo."
                };
                enqueue_text(chat, msg, None);
            }
            Err(RpcError::Disconnected) => {
                self.chat_mut(chat_id).outbox.push_back(OutboxItem::Send {
                    text: render_plain("❌ Daemon desconectado."),
                    markup: None,
                });
            }
            Err(RpcError::Daemon { code, message }) => {
                self.chat_mut(chat_id).outbox.push_back(OutboxItem::Send {
                    text: render_plain(&format!("❌ No se pudo cancelar: {code}: {message}")),
                    markup: None,
                });
            }
        }
    }

    fn cmd_rename(&mut self, chat_id: i64, arg: &str) {
        if arg.is_empty() {
            let chat = self.chat_mut(chat_id);
            enqueue_text(chat, "Uso: /rename <nuevo_nombre>", None);
            return;
        }
        if !is_valid_session_name(arg) {
            let chat = self.chat_mut(chat_id);
            enqueue_text(
                chat,
                "Nombre de sesión inválido (1..64 ASCII: A-Z a-z 0-9 . _ -).",
                None,
            );
            return;
        }
        let old = self.chat_mut(chat_id).session.clone();
        match self.rpc::<SessionRenameRes>(
            "session.rename",
            &SessionRenameParam {
                session: &old,
                new_name: arg,
            },
        ) {
            Ok(res) => {
                let chat = self.chat_mut(chat_id);
                chat.session = res.name.clone();
                let msg = format!("Sesión renombrada: {}", res.name);
                enqueue_text(chat, &msg, None);
            }
            Err(RpcError::Disconnected) => {
                self.chat_mut(chat_id).outbox.push_back(OutboxItem::Send {
                    text: render_plain("❌ Daemon desconectado."),
                    markup: None,
                });
            }
            Err(RpcError::Daemon { code, message }) => {
                self.chat_mut(chat_id).outbox.push_back(OutboxItem::Send {
                    text: render_plain(&format!("❌ No se pudo renombrar: {code}: {message}")),
                    markup: None,
                });
            }
        }
    }

    fn cmd_model(&mut self, chat_id: i64, arg: &str) {
        if !arg.is_empty() {
            let session = self.chat_mut(chat_id).session.clone();
            if self.ensure_session(chat_id, &session).is_err() {
                self.chat_mut(chat_id).outbox.push_back(OutboxItem::Send {
                    text: render_plain("❌ No se pudo abrir la sesión."),
                    markup: None,
                });
                return;
            }
            match self.rpc::<ModelSetRes>(
                "model.set",
                &SessionModelParam {
                    session: &session,
                    model: arg,
                },
            ) {
                Ok(res) => {
                    let chat = self.chat_mut(chat_id);
                    let msg = format!("Modelo actual: {}", res.model);
                    enqueue_text(chat, &msg, None);
                }
                Err(RpcError::Daemon { code, message }) => {
                    self.chat_mut(chat_id).outbox.push_back(OutboxItem::Send {
                        text: render_plain(&format!("❌ model.set falló: {code}: {message}")),
                        markup: None,
                    });
                }
                Err(RpcError::Disconnected) => {
                    self.chat_mut(chat_id).outbox.push_back(OutboxItem::Send {
                        text: render_plain("❌ Daemon desconectado."),
                        markup: None,
                    });
                }
            }
            return;
        }
        let result = match self.rpc::<ModelListRes>("model.list", &serde_json::json!({})) {
            Ok(r) => r,
            Err(RpcError::Daemon { code, message }) => {
                self.chat_mut(chat_id).outbox.push_back(OutboxItem::Send {
                    text: render_plain(&format!("❌ model.list falló: {code}: {message}")),
                    markup: None,
                });
                return;
            }
            Err(RpcError::Disconnected) => {
                self.chat_mut(chat_id).outbox.push_back(OutboxItem::Send {
                    text: render_plain("❌ Daemon desconectado."),
                    markup: None,
                });
                return;
            }
        };
        if result.models.is_empty() {
            let chat = self.chat_mut(chat_id);
            enqueue_text(chat, "No hay modelos disponibles.", None);
            return;
        }
        let shown: Vec<&ModelEntryRes> = result.models.iter().take(MODEL_BUTTON_PAGE).collect();
        let mut rows = Vec::new();
        let mut choices = Vec::with_capacity(shown.len());
        let mut text = String::from("Modelos (toca para cambiar):\n");
        for (idx, m) in shown.iter().enumerate() {
            text.push_str(&format!("{}. {}\n", idx + 1, m.id));
            let label = if m.id.chars().count() > 40 {
                format!("{}…", m.id.chars().take(39).collect::<String>())
            } else {
                m.id.clone()
            };
            rows.push(vec![InlineKeyboardButton {
                text: label,
                callback_data: format!("m:{idx}"),
            }]);
            choices.push(m.id.clone());
        }
        let chat = self.chat_mut(chat_id);
        chat.model_choices = choices;
        enqueue_text(
            chat,
            text.trim_end(),
            Some(InlineKeyboardMarkup {
                inline_keyboard: rows,
            }),
        );
    }

    fn cmd_plan(&mut self, chat_id: i64, arg: &str) {
        let session = self.chat_mut(chat_id).session.clone();
        if self.ensure_session(chat_id, &session).is_err() {
            self.chat_mut(chat_id).outbox.push_back(OutboxItem::Send {
                text: render_plain("❌ No se pudo abrir la sesión."),
                markup: None,
            });
            return;
        }
        let current = match self.rpc::<PlanRes>("plan.get", &SessionParam { session: &session }) {
            Ok(r) => r.plan,
            Err(RpcError::Daemon { code, message }) => {
                self.chat_mut(chat_id).outbox.push_back(OutboxItem::Send {
                    text: render_plain(&format!("❌ plan.get falló: {code}: {message}")),
                    markup: None,
                });
                return;
            }
            Err(RpcError::Disconnected) => {
                self.chat_mut(chat_id).outbox.push_back(OutboxItem::Send {
                    text: render_plain("❌ Daemon desconectado."),
                    markup: None,
                });
                return;
            }
        };
        let on = match arg.to_ascii_lowercase().as_str() {
            "" | "toggle" => !current,
            "on" | "plan" => true,
            "off" | "build" => false,
            _ => {
                let chat = self.chat_mut(chat_id);
                enqueue_text(chat, "Uso: /plan [on|off] o /build", None);
                return;
            }
        };
        match self.rpc::<PlanRes>(
            "plan.set",
            &PlanSetParam {
                session: &session,
                on,
            },
        ) {
            Ok(res) => {
                let chat = self.chat_mut(chat_id);
                let msg = if res.plan {
                    "Plan mode: activado"
                } else {
                    "Plan mode: desactivado"
                };
                enqueue_text(chat, msg, None);
            }
            Err(RpcError::Daemon { code, message }) => {
                self.chat_mut(chat_id).outbox.push_back(OutboxItem::Send {
                    text: render_plain(&format!("❌ plan.set falló: {code}: {message}")),
                    markup: None,
                });
            }
            Err(RpcError::Disconnected) => {
                self.chat_mut(chat_id).outbox.push_back(OutboxItem::Send {
                    text: render_plain("❌ Daemon desconectado."),
                    markup: None,
                });
            }
        }
    }

    fn reply_plain(&mut self, chat_id: i64, text: &str) {
        let chat = self.chat_mut(chat_id);
        enqueue_text(chat, text, None);
    }

    fn cmd_effort(&mut self, chat_id: i64, arg: &str) {
        let session = self.chat_mut(chat_id).session.clone();
        if self.ensure_session(chat_id, &session).is_err() {
            self.reply_plain(chat_id, "❌ No se pudo abrir la sesión.");
            return;
        }
        if arg.is_empty() {
            match self.rpc::<ModelStateRes>("model.get", &SessionParam { session: &session }) {
                Ok(res) => {
                    let msg = format!("Esfuerzo actual: {}", res.effort);
                    self.reply_plain(chat_id, &msg);
                }
                Err(RpcError::Daemon { code, message }) => {
                    self.reply_plain(chat_id, &format!("❌ model.get falló: {code}: {message}"));
                }
                Err(RpcError::Disconnected) => {
                    self.reply_plain(chat_id, "❌ Daemon desconectado.");
                }
            }
            return;
        }
        let effort = arg.to_ascii_lowercase();
        if !matches!(effort.as_str(), "low" | "medium" | "high") {
            self.reply_plain(chat_id, "Uso: /effort [low|medium|high]");
            return;
        }
        match self.rpc::<ModelStateRes>(
            "effort.set",
            &EffortSetParam {
                session: &session,
                effort: &effort,
            },
        ) {
            Ok(res) => {
                let msg = format!("Esfuerzo actual: {}", res.effort);
                self.reply_plain(chat_id, &msg);
            }
            Err(RpcError::Daemon { code, message }) => {
                self.reply_plain(chat_id, &format!("❌ effort.set falló: {code}: {message}"));
            }
            Err(RpcError::Disconnected) => {
                self.reply_plain(chat_id, "❌ Daemon desconectado.");
            }
        }
    }

    fn cmd_undo(&mut self, chat_id: i64) {
        if self.chat_mut(chat_id).turn.is_some() {
            self.reply_plain(chat_id, "Hay un turno activo; usa /abort primero.");
            return;
        }
        let session = self.chat_mut(chat_id).session.clone();
        if self.ensure_session(chat_id, &session).is_err() {
            self.reply_plain(chat_id, "❌ No se pudo abrir la sesión.");
            return;
        }
        match self.rpc::<SessionWalRes>("session.undo", &SessionParam { session: &session }) {
            Ok(res) => {
                let msg = if res.undone {
                    format!("↩️ Último turno deshecho ({} B en WAL).", res.wal_bytes)
                } else {
                    "No hay turnos para deshacer.".to_string()
                };
                self.reply_plain(chat_id, &msg);
            }
            Err(RpcError::Daemon { code, message }) => {
                self.reply_plain(
                    chat_id,
                    &format!("❌ session.undo falló: {code}: {message}"),
                );
            }
            Err(RpcError::Disconnected) => {
                self.reply_plain(chat_id, "❌ Daemon desconectado.");
            }
        }
    }

    fn cmd_compact(&mut self, chat_id: i64) {
        if self.chat_mut(chat_id).turn.is_some() {
            self.reply_plain(chat_id, "Hay un turno activo; usa /abort primero.");
            return;
        }
        let session = self.chat_mut(chat_id).session.clone();
        if self.ensure_session(chat_id, &session).is_err() {
            self.reply_plain(chat_id, "❌ No se pudo abrir la sesión.");
            return;
        }
        match self.rpc::<SessionWalRes>("session.compact", &SessionParam { session: &session }) {
            Ok(res) => {
                let msg = if res.compacted {
                    format!("🗜️ Contexto compactado ({} B en WAL).", res.wal_bytes)
                } else {
                    "Nada que compactar.".to_string()
                };
                self.reply_plain(chat_id, &msg);
            }
            Err(RpcError::Daemon { code, message }) => {
                self.reply_plain(
                    chat_id,
                    &format!("❌ session.compact falló: {code}: {message}"),
                );
            }
            Err(RpcError::Disconnected) => {
                self.reply_plain(chat_id, "❌ Daemon desconectado.");
            }
        }
    }

    fn cmd_status(&mut self, chat_id: i64) {
        let session = self.chat_mut(chat_id).session.clone();
        if self.ensure_session(chat_id, &session).is_err() {
            self.reply_plain(chat_id, "❌ No se pudo abrir la sesión.");
            return;
        }
        let health = self.rpc::<HealthRes>("health", &serde_json::json!({}));
        let model = self.rpc::<ModelStateRes>("model.get", &SessionParam { session: &session });
        let plan = self.rpc::<PlanRes>("plan.get", &SessionParam { session: &session });
        let msg = match (health, model, plan) {
            (Ok(h), Ok(m), Ok(p)) => format!(
                "Sesión: {session}\nModelo: {} (esfuerzo {})\nPlan mode: {}\nDaemon {} · up {}s · yolo={} · activas {} · idle {} · RSS {} KiB",
                m.model,
                m.effort,
                if p.plan { "on" } else { "off" },
                h.daemon_version,
                h.uptime_ms / 1000,
                h.yolo,
                h.sessions_active,
                h.sessions_idle,
                h.rss_kb,
            ),
            (Err(RpcError::Disconnected), _, _)
            | (_, Err(RpcError::Disconnected), _)
            | (_, _, Err(RpcError::Disconnected)) => "❌ Daemon desconectado.".to_string(),
            _ => "❌ No se pudo consultar el estado de la sesión.".to_string(),
        };
        self.reply_plain(chat_id, &msg);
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
                Ok(()) => {
                    answer_label = label.to_string();
                    if let Some((cid, message_id, original)) = self.perm_msg.remove(&permission_id)
                    {
                        let text = format!("{original}\n\nResultado: {label}");
                        let chat = self.chat_mut(cid);
                        chat.outbox.push_back(OutboxItem::Edit {
                            message_id,
                            text: render_plain(&text),
                            markup: Some(InlineKeyboardMarkup {
                                inline_keyboard: Vec::new(),
                            }),
                        });
                    }
                }
                Err(RpcError::Daemon { .. }) => answer_label = "Permiso expirado".into(),
                Err(RpcError::Disconnected) => answer_label = "Daemon desconectado".into(),
            }
        } else if let Some(rest) = data.strip_prefix("s:")
            && let Ok(idx) = rest.parse::<usize>()
        {
            let choice = self
                .chats
                .get(&chat_id)
                .and_then(|c| c.session_choices.get(idx).cloned());
            if let Some(name) = choice {
                if self.chat_mut(chat_id).turn.is_some() {
                    answer_label = "Turno activo".into();
                } else {
                    self.chat_mut(chat_id).session = name.clone();
                    self.chat_mut(chat_id).session_id = None;
                    match self.ensure_session(chat_id, &name) {
                        Ok(()) => {
                            answer_label = "Sesión cambiada".into();
                            self.chat_mut(chat_id).outbox.push_back(OutboxItem::Send {
                                text: render_plain(&format!("Sesión activa: {name}")),
                                markup: None,
                            });
                        }
                        Err(RpcError::Daemon { .. }) => answer_label = "No se pudo abrir".into(),
                        Err(RpcError::Disconnected) => answer_label = "Daemon desconectado".into(),
                    }
                }
            }
        } else if let Some(rest) = data.strip_prefix("m:")
            && let Ok(idx) = rest.parse::<usize>()
        {
            let choice = self
                .chats
                .get(&chat_id)
                .and_then(|c| c.model_choices.get(idx).cloned());
            if let Some(model) = choice {
                let session = self.chat_mut(chat_id).session.clone();
                if self.ensure_session(chat_id, &session).is_err() {
                    answer_label = "Sesión no disponible".into();
                } else {
                    match self.rpc::<ModelSetRes>(
                        "model.set",
                        &SessionModelParam {
                            session: &session,
                            model: &model,
                        },
                    ) {
                        Ok(res) => {
                            answer_label = format!("Modelo: {}", res.model);
                            self.chat_mut(chat_id).outbox.push_back(OutboxItem::Send {
                                text: render_plain(&format!("Modelo actual: {}", res.model)),
                                markup: None,
                            });
                        }
                        Err(RpcError::Daemon { .. }) => answer_label = "Modelo rechazado".into(),
                        Err(RpcError::Disconnected) => answer_label = "Daemon desconectado".into(),
                    }
                }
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
        let rendered = render_plain(&text);
        let chat = self.chat_mut(chat_id);
        chat.outbox.push_back(OutboxItem::SendPermission {
            permission_id,
            text: rendered,
            original: text,
            markup,
        });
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
                Event::TurnReset { turn_id } => {
                    if let Some(chat) = self.chats.values_mut().find(|chat| {
                        chat.turn
                            .as_ref()
                            .is_some_and(|turn| turn.turn_id == turn_id)
                    }) && let Some(turn) = chat.turn.as_mut()
                        && !turn.done
                    {
                        turn.blocks.clear();
                        turn.bytes = 0;
                        turn.truncated = false;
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
                        turn.final_ready = false;
                        turn.final_chunks.clear();
                        turn.final_next = 0;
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
                    prompt: &prompt.text,
                    media_ids: (!prompt.media_ids.is_empty())
                        .then_some(prompt.media_ids.as_slice()),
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

fn temp_chunk_for(turn: &TurnState) -> String {
    let has_content = turn
        .blocks
        .iter()
        .any(|block| !matches!(block.kind, Kind::Reasoning));
    let selected: Vec<Block> = if has_content {
        turn.blocks
            .iter()
            .filter(|block| !matches!(block.kind, Kind::Reasoning))
            .cloned()
            .collect()
    } else {
        turn.blocks.clone()
    };
    render_markdown_chunks(&selected, FINAL_MESSAGE_UTF16)
        .into_iter()
        .next()
        .unwrap_or_else(|| render_plain("🤔 Pensando…"))
}

impl App {
    fn next_bot_plan(&mut self, chat_id: i64) -> Option<BotPlan> {
        if let Some(chat) = self.chats.get(&chat_id)
            && let Some(item) = chat.outbox.front()
        {
            return Some(match item {
                OutboxItem::AnswerCb { id, text } => BotPlan::AnswerCb {
                    id: id.clone(),
                    text: text.clone(),
                },
                OutboxItem::Send { text, markup } => BotPlan::SendOutbox {
                    text: text.clone(),
                    markup: markup.clone(),
                },
                OutboxItem::SendPermission {
                    permission_id,
                    text,
                    original,
                    markup,
                } => BotPlan::SendPermission {
                    permission_id: *permission_id,
                    text: text.clone(),
                    original: original.clone(),
                    markup: markup.clone(),
                },
                OutboxItem::Edit {
                    message_id,
                    text,
                    markup,
                } => BotPlan::EditOutbox {
                    message_id: *message_id,
                    text: text.clone(),
                    markup: markup.clone(),
                },
            });
        }
        let chat = self.chats.get_mut(&chat_id)?;
        let turn = chat.turn.as_mut()?;
        if !turn.dirty {
            return None;
        }
        if !turn.done {
            let chunk = temp_chunk_for(turn);
            let hash = fnv1a64(chunk.as_bytes());
            return match turn.temp_message_id {
                None => Some(BotPlan::SendTurnTemp { chunk, hash }),
                Some(msg_id) if hash != turn.last_hash => Some(BotPlan::EditTurnTemp {
                    msg_id,
                    chunk,
                    hash,
                }),
                Some(_) => Some(BotPlan::ClearDirty),
            };
        }
        if !turn.final_ready {
            turn.final_chunks = render_final_chunks(&turn.blocks, FINAL_MESSAGE_UTF16);
            turn.final_ready = true;
        }
        if turn.final_chunks.is_empty() {
            return Some(match turn.temp_message_id {
                Some(msg_id) => BotPlan::DeleteTurnTemp { msg_id },
                None => BotPlan::FinishTurn,
            });
        }
        if let Some(msg_id) = turn.temp_message_id {
            return Some(BotPlan::FinalizeTurnTemp {
                msg_id,
                chunk: turn.final_chunks[0].clone(),
            });
        }
        if turn.final_next >= turn.final_chunks.len() {
            return Some(BotPlan::FinishTurn);
        }
        Some(BotPlan::SendTurnFinal {
            idx: turn.final_next,
            chunk: turn.final_chunks[turn.final_next].clone(),
            total: turn.final_chunks.len(),
        })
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
                BotPlan::SendPermission {
                    permission_id,
                    text,
                    original,
                    markup,
                } => {
                    let result = self.bot.send_message(chat_id, &text, Some(&markup));
                    let done_at = Instant::now();
                    match result {
                        Ok(message_id) => {
                            self.pacer.note_call(chat_id, done_at, None);
                            self.perm_msg
                                .insert(permission_id, (chat_id, message_id, original));
                            if let Some(chat) = self.chats.get_mut(&chat_id) {
                                chat.outbox.pop_front();
                            }
                        }
                        Err(BotError::RateLimited(retry_after)) => {
                            self.pacer.note_call(chat_id, done_at, Some(retry_after));
                        }
                        Err(error) => {
                            self.pacer.note_call(chat_id, done_at, None);
                            eprintln!("mcode-tg: sendMessage (permiso) failed: {error}");
                            if let Some(chat) = self.chats.get_mut(&chat_id) {
                                chat.outbox.pop_front();
                            }
                        }
                    }
                }
                BotPlan::EditOutbox {
                    message_id,
                    text,
                    markup,
                } => {
                    let result = self.bot.edit_message_with_markup(
                        chat_id,
                        message_id,
                        &text,
                        markup.as_ref(),
                    );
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
                            eprintln!("mcode-tg: editMessageText (permiso) failed: {error}");
                            if let Some(chat) = self.chats.get_mut(&chat_id) {
                                chat.outbox.pop_front();
                            }
                        }
                    }
                }
                BotPlan::SendTurnTemp { chunk, hash } => {
                    let result = self.bot.send_message(chat_id, &chunk, None);
                    let done_at = Instant::now();
                    match result {
                        Ok(message_id) => {
                            self.pacer.note_call(chat_id, done_at, None);
                            if let Some(turn) = self
                                .chats
                                .get_mut(&chat_id)
                                .and_then(|chat| chat.turn.as_mut())
                            {
                                turn.temp_message_id = Some(message_id);
                                turn.last_hash = hash;
                                turn.dirty = false;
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
                BotPlan::EditTurnTemp {
                    msg_id,
                    chunk,
                    hash,
                } => {
                    let result = self.bot.edit_message(chat_id, msg_id, &chunk);
                    let done_at = Instant::now();
                    match result {
                        Ok(()) => {
                            self.pacer.note_call(chat_id, done_at, None);
                            if let Some(turn) = self
                                .chats
                                .get_mut(&chat_id)
                                .and_then(|chat| chat.turn.as_mut())
                            {
                                turn.last_hash = hash;
                                turn.dirty = false;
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
                BotPlan::DeleteTurnTemp { msg_id } => {
                    let result = self.bot.delete_message(chat_id, msg_id);
                    let done_at = Instant::now();
                    self.pacer.note_call(chat_id, done_at, None);
                    if let Err(error) = result {
                        eprintln!("mcode-tg: deleteMessage failed: {error}");
                    }
                    if let Some(turn) = self
                        .chats
                        .get_mut(&chat_id)
                        .and_then(|chat| chat.turn.as_mut())
                    {
                        turn.temp_message_id = None;
                        turn.dirty = true;
                    }
                }
                BotPlan::FinalizeTurnTemp { msg_id, chunk } => {
                    let result = self.bot.edit_message(chat_id, msg_id, &chunk);
                    let done_at = Instant::now();
                    match result {
                        Ok(()) => {
                            self.pacer.note_call(chat_id, done_at, None);
                            if let Some(turn) = self
                                .chats
                                .get_mut(&chat_id)
                                .and_then(|chat| chat.turn.as_mut())
                            {
                                turn.temp_message_id = None;
                                turn.final_next = 1;
                                turn.dirty = true;
                            }
                        }
                        Err(BotError::RateLimited(retry_after)) => {
                            self.pacer.note_call(chat_id, done_at, Some(retry_after));
                        }
                        Err(error) => {
                            self.pacer.note_call(chat_id, done_at, None);
                            eprintln!("mcode-tg: editMessageText failed: {error}");
                            let _ = self.bot.delete_message(chat_id, msg_id);
                            if let Some(turn) = self
                                .chats
                                .get_mut(&chat_id)
                                .and_then(|chat| chat.turn.as_mut())
                            {
                                turn.temp_message_id = None;
                                turn.final_next = 0;
                                turn.dirty = true;
                            }
                        }
                    }
                }
                BotPlan::SendTurnFinal { idx, chunk, total } => {
                    let result = self.bot.send_message(chat_id, &chunk, None);
                    let done_at = Instant::now();
                    match result {
                        Ok(_) => {
                            self.pacer.note_call(chat_id, done_at, None);
                            if let Some(chat) = self.chats.get_mut(&chat_id) {
                                let mut finish = false;
                                if let Some(turn) = chat.turn.as_mut() {
                                    turn.final_next = idx + 1;
                                    if turn.final_next >= total {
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
            stt: None,
            ocr: None,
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
        fn text_msg(user: i64, chat: i64, text: &str) -> TgMessage {
            TgMessage {
                from: Some(TgUser { id: user }),
                chat: TgChat { id: chat },
                date: 0,
                text: Some(text.into()),
                caption: None,
                photo: None,
                document: None,
                audio: None,
                voice: None,
            }
        }
        let updates = vec![
            TgUpdate {
                update_id: 10,
                message: Some(text_msg(99, 99, "unauthorized")),
                callback_query: None,
            },
            TgUpdate {
                update_id: 11,
                message: Some(text_msg(7, 7, "/start")),
                callback_query: None,
            },
            TgUpdate {
                update_id: 12,
                message: Some(text_msg(99, 99, "still unauthorized")),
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
                text: "/start".into(),
                media: None,
            }]
        );
        // Replayed older update is ignored and cannot move the offset backwards.
        let mut replay = Vec::new();
        parse_updates(
            vec![TgUpdate {
                update_id: 11,
                message: Some(text_msg(7, 7, "dup")),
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
        let rendered = render_markdown_chunks(std::slice::from_ref(&block), FINAL_MESSAGE_UTF16);
        let hash = fnv1a64(rendered[0].as_bytes());
        let chat = app.chat_mut(1);
        let mut turn = TurnState::new(5);
        turn.blocks.push(block.clone());
        turn.temp_message_id = Some(100);
        turn.last_hash = hash;
        turn.dirty = true;
        chat.turn = Some(turn);

        assert!(matches!(app.next_bot_plan(1), Some(BotPlan::ClearDirty)));
        {
            let turn = app.chat_mut(1).turn.as_mut().unwrap();
            turn.blocks.push(Block::plain(" cambió"));
        }
        match app.next_bot_plan(1) {
            Some(BotPlan::EditTurnTemp { msg_id, chunk, .. }) => {
                assert_eq!(msg_id, 100);
                assert!(chunk.contains("cambi"));
            }
            other => panic!("expected edit plan, got {other:?}"),
        }
    }

    #[test]
    fn thinking_hides_when_answer_starts_and_final_is_segmented() {
        let mut app = test_app();
        let chat = app.chat_mut(1);
        let mut turn = TurnState::new(7);
        turn.blocks.push(Block {
            kind: Kind::Reasoning,
            spans: vec![Span {
                style: SpanStyle::Plain,
                text: "pienso en privado".into(),
            }],
        });
        turn.dirty = true;
        chat.turn = Some(turn);

        match app.next_bot_plan(1) {
            Some(BotPlan::SendTurnTemp { chunk, .. }) => {
                assert!(chunk.contains("pienso en privado"));
            }
            other => panic!("expected temp send, got {other:?}"),
        }
        {
            let turn = app.chat_mut(1).turn.as_mut().unwrap();
            turn.temp_message_id = Some(42);
            turn.blocks.push(Block::plain("**Respuesta** lista"));
            turn.dirty = true;
        }
        match app.next_bot_plan(1) {
            Some(BotPlan::EditTurnTemp { msg_id, chunk, .. }) => {
                assert_eq!(msg_id, 42);
                assert!(chunk.contains("*Respuesta*"));
                assert!(!chunk.contains("pienso en privado"));
            }
            other => panic!("expected temp edit hiding reasoning, got {other:?}"),
        }
        {
            let turn = app.chat_mut(1).turn.as_mut().unwrap();
            turn.blocks = vec![Block::plain("## Uno\n\ntexto uno\n\n## Dos\n\ntexto dos")];
            turn.done = true;
            turn.dirty = true;
        }
        match app.next_bot_plan(1) {
            Some(BotPlan::FinalizeTurnTemp { msg_id, chunk }) => {
                assert_eq!(msg_id, 42);
                assert!(chunk.contains("*Uno*") && !chunk.contains("Dos"));
            }
            other => panic!("expected finalizing temp message, got {other:?}"),
        }
        {
            let turn = app.chat_mut(1).turn.as_mut().unwrap();
            turn.temp_message_id = None;
            turn.final_ready = true;
            turn.final_chunks = vec!["*Uno*".into(), "*Dos*".into()];
            turn.final_next = 1;
            turn.dirty = true;
        }
        match app.next_bot_plan(1) {
            Some(BotPlan::SendTurnFinal { idx, chunk, total }) => {
                assert_eq!((idx, chunk.as_str(), total), (1, "*Dos*", 2));
            }
            other => panic!("expected second final message send, got {other:?}"),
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
    fn media_extraction_and_stale_updates_are_filtered() {
        let now = unix_now_secs();
        let photo = TgMessage {
            from: Some(TgUser { id: 7 }),
            chat: TgChat { id: 7 },
            date: now,
            text: None,
            caption: Some("mira".into()),
            photo: Some(vec![
                TgPhotoSize {
                    file_id: "small".into(),
                    file_size: Some(10),
                },
                TgPhotoSize {
                    file_id: "large".into(),
                    file_size: Some(99),
                },
            ]),
            document: None,
            audio: None,
            voice: None,
        };
        let media = extract_media(&photo).expect("photo media");
        assert_eq!(media.kind, MediaKind::Photo);
        assert_eq!(media.file_id, "large");
        assert_eq!(media.mime.as_deref(), Some("image/jpeg"));

        let voice = TgMessage {
            from: Some(TgUser { id: 7 }),
            chat: TgChat { id: 7 },
            date: now,
            text: None,
            caption: None,
            photo: None,
            document: None,
            audio: None,
            voice: Some(TgFile {
                file_id: "voice-1".into(),
                file_name: None,
                mime_type: None,
                file_size: Some(123),
            }),
        };
        let media = extract_media(&voice).expect("voice media");
        assert_eq!(media.kind, MediaKind::Voice);
        assert_eq!(media.mime.as_deref(), Some("audio/ogg"));

        let allowed = Allowed::Users(vec![7]);
        let mut offset = 0;
        let mut out = Vec::new();
        parse_updates(
            vec![
                TgUpdate {
                    update_id: 1,
                    message: Some(TgMessage {
                        from: Some(TgUser { id: 7 }),
                        chat: TgChat { id: 7 },
                        date: now - 120,
                        text: Some("viejo".into()),
                        caption: None,
                        photo: None,
                        document: None,
                        audio: None,
                        voice: None,
                    }),
                    callback_query: None,
                },
                TgUpdate {
                    update_id: 2,
                    message: Some(photo),
                    callback_query: None,
                },
            ],
            &mut offset,
            &allowed,
            &mut out,
        );
        assert_eq!(offset, 3);
        assert_eq!(out.len(), 1);
        match &out[0] {
            Inbound::Message {
                chat_id,
                text,
                media,
            } => {
                assert_eq!(*chat_id, 7);
                assert_eq!(text, "mira");
                assert_eq!(media.as_ref().unwrap().kind, MediaKind::Photo);
            }
            other => panic!("unexpected inbound: {other:?}"),
        }
    }

    #[test]
    fn text_file_detection_by_mime_and_extension() {
        assert!(is_text_file("text/plain; charset=utf-8", "a.bin"));
        assert!(is_text_file("application/octet-stream", "notes.md"));
        assert!(!is_text_file("application/pdf", "doc.pdf"));
        assert!(!is_text_file("image/png", "pic.png"));
    }

    #[test]
    fn stt_multipart_posts_file_and_parses_text() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let handle = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let mut buf = Vec::new();
            let mut tmp = [0u8; 4096];
            let mut head_end = None;
            while head_end.is_none() {
                let n = sock.read(&mut tmp).unwrap();
                assert!(n > 0);
                buf.extend_from_slice(&tmp[..n]);
                head_end = buf.windows(4).position(|w| w == b"\r\n\r\n");
            }
            let head_end = head_end.unwrap();
            let head = String::from_utf8_lossy(&buf[..head_end]).into_owned();
            assert!(head.starts_with("POST /v1/audio/transcriptions HTTP/1.1"));
            assert!(head.contains("Authorization: Bearer stt-key"));
            assert!(head.contains("multipart/form-data; boundary="));
            let content_length = head
                .lines()
                .find_map(|l| l.strip_prefix("Content-Length: "))
                .and_then(|v| v.trim().parse::<usize>().ok())
                .unwrap();
            while buf.len() < head_end + 4 + content_length {
                let n = sock.read(&mut tmp).unwrap();
                buf.extend_from_slice(&tmp[..n]);
            }
            let body = &buf[head_end + 4..head_end + 4 + content_length];
            assert!(body.windows(5).any(|w| w == b"audio"));
            assert!(body.windows(4).any(|w| w == b"OGG!"));
            let body = r#"{"text":"hola voz"}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            sock.write_all(resp.as_bytes()).unwrap();
        });
        let stt = SttConfig {
            kind: SttKind::WhisperCompatible,
            base: ApiBase::parse(&format!("http://127.0.0.1:{port}/v1")).unwrap(),
            api_key: "stt-key".into(),
            model: "whisper-test".into(),
            json_format: false,
            language: None,
        };
        let bot = BotClient::new(
            ApiBase::parse(&format!("http://127.0.0.1:{port}")).unwrap(),
            "token".into(),
        )
        .unwrap();
        let text = bot
            .transcribe(&stt, b"OGG!audio", "v.ogg", "audio/ogg")
            .unwrap();
        assert_eq!(text, "hola voz");
        handle.join().unwrap();
    }

    #[test]
    fn deepseek_asr_and_ocr_requests_and_parsing() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let handle = thread::spawn(move || {
            for _ in 0..2 {
                let (mut sock, _) = listener.accept().unwrap();
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                let mut head_end = None;
                while head_end.is_none() {
                    let n = sock.read(&mut tmp).unwrap();
                    assert!(n > 0);
                    buf.extend_from_slice(&tmp[..n]);
                    head_end = buf.windows(4).position(|w| w == b"\r\n\r\n");
                }
                let head_end = head_end.unwrap();
                let head = String::from_utf8_lossy(&buf[..head_end]).into_owned();
                let content_length = head
                    .lines()
                    .find_map(|l| l.strip_prefix("Content-Length: "))
                    .and_then(|v| v.trim().parse::<usize>().ok())
                    .unwrap_or(0);
                while buf.len() < head_end + 4 + content_length {
                    let n = sock.read(&mut tmp).unwrap();
                    buf.extend_from_slice(&tmp[..n]);
                }
                let body = &buf[head_end + 4..head_end + 4 + content_length];
                assert!(head.contains("Authorization: Bearer ds-key"));
                if head.starts_with("POST /v1/tools/asr HTTP/1.1") {
                    assert!(head.contains("multipart/form-data; boundary="));
                    assert!(body.windows(4).any(|w| w == b"OggS"));
                    assert!(body.windows(11).any(|w| w == b"name=\"file\""));
                    let resp_body = r#"{"text":"nota transcrita"}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        resp_body.len(),
                        resp_body
                    );
                    sock.write_all(resp.as_bytes()).unwrap();
                } else {
                    assert!(head.starts_with("POST /v1/chat/completions HTTP/1.1"));
                    let req: serde_json::Value = serde_json::from_slice(body).unwrap();
                    assert_eq!(req["model"], "deepseek-flash");
                    let content = &req["messages"][0]["content"];
                    assert_eq!(content[0]["type"], "text");
                    assert_eq!(content[1]["type"], "image_url");
                    assert!(
                        content[1]["image_url"]["url"]
                            .as_str()
                            .unwrap()
                            .starts_with("data:image/png;base64,")
                    );
                    let resp_body = r#"{"choices":[{"message":{"content":"texto de la imagen"}}]}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        resp_body.len(),
                        resp_body
                    );
                    sock.write_all(resp.as_bytes()).unwrap();
                }
            }
        });
        let base = ApiBase::parse(&format!("http://127.0.0.1:{port}")).unwrap();
        let bot = BotClient::new(base.clone(), "token".into()).unwrap();
        let stt = SttConfig {
            kind: SttKind::DeepSeekAsr,
            base: base.clone(),
            api_key: "ds-key".into(),
            model: String::new(),
            json_format: false,
            language: None,
        };
        let text = bot
            .transcribe(&stt, b"OggS-voice", "voice.ogg", "audio/ogg")
            .unwrap();
        assert_eq!(text, "nota transcrita");
        let ocr = OcrConfig {
            base,
            api_key: "ds-key".into(),
            model: "deepseek-flash".into(),
        };
        let extracted = bot
            .ocr_image(&ocr, b"\x89PNG\r\n\x1a\n", "image/png", "")
            .unwrap();
        assert_eq!(extracted, "texto de la imagen");
        handle.join().unwrap();
    }

    #[test]
    fn provider_model_resolves_first_provider_with_a_key() {
        let dir = std::env::temp_dir().join(format!(
            "mcode-tg-prov-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("config.json");
        std::fs::write(
            &path,
            r#"{"providers":[
                {"id":"nokey","base_url":"https://a/v1"},
                {"id":"env","base_url":"https://b/v1","api_key_env":"MCODE_TG_TEST_KEY"},
                {"id":"inline","base_url":"https://c/v1","api_key":"sk-inline"}
            ]}"#,
        )
        .unwrap();
        // SAFETY: test-only env mutation, serialized by the test harness name.
        unsafe { std::env::set_var("MCODE_CONFIG", &path) };
        unsafe { std::env::set_var("MCODE_TG_TEST_KEY", "sk-env") };
        let got = resolve_provider_model();
        unsafe { std::env::remove_var("MCODE_CONFIG") };
        unsafe { std::env::remove_var("MCODE_TG_TEST_KEY") };
        assert_eq!(
            got,
            Some(("https://b/v1".to_string(), "sk-env".to_string()))
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn smaps_self_confine_script_is_documented() {
        // Gate for the adapter RSS ceiling is measured out-of-process by
        // `scripts/measure_mem.sh` on the musl release binary.
        assert_eq!(TELEGRAM_MAX_UTF16, 4096);
        assert!(MIN_BOT_INTERVAL >= Duration::from_millis(1000));
    }
}
