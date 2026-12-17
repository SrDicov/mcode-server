//! `mcode-wa-cloud`: WhatsApp Cloud API official webhook adapter for `mcd/1`.
//!
//! Listens on a local HTTP port (put Tailscale Funnel / Cloudflare Tunnel or a
//! reverse proxy with TLS in front), validates `X-Hub-Signature-256` (HMAC-SHA256
//! with `META_APP_SECRET`) and translates WhatsApp messages to `mcd/1` turns.
//! Replies go out through the Graph API `/{phone_number_id}/messages` endpoint.

use std::collections::{HashMap, HashSet, VecDeque};
use std::ffi::CString;
use std::io::{self, Read, Write};
use std::net::{IpAddr, SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::mpsc as std_mpsc;
use std::thread;
use std::time::{Duration, Instant};

use mcode_core::model_caps::supports_mime;
use serde::Deserialize;
use serde_json::value::RawValue;
use serde_json::{Value, json};

const RPC_TIMEOUT: Duration = Duration::from_secs(20);
const HTTP_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const HTTP_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_HTTP_HEAD: usize = 16 * 1024;
const MAX_HTTP_BODY: usize = 1024 * 1024;
const MAX_MEDIA_BYTES: usize = 16 * 1024 * 1024;
const MAX_TEXT_FILE_BYTES: usize = 256 * 1024;
const MAX_MESSAGE_CHARS: usize = 4000;
const MAX_SEEN_IDS: usize = 1024;
const READ_POLL_MS: u64 = 50;
const MAX_MCD_LINE: usize = 64 * 1024;
const DEFAULT_API_VERSION: &str = "v20.0";

#[derive(Clone, Debug, PartialEq, Eq)]
enum AllowedNumbers {
    Anyone,
    List(Vec<String>),
}

impl AllowedNumbers {
    fn parse(raw: Option<&str>) -> Result<Self, String> {
        let s = raw.map(str::trim).unwrap_or("");
        if s.is_empty() {
            return Err(
                "WA_CLOUD_ALLOWED_NUMBERS is required (comma-separated phone numbers, or explicit *)"
                    .into(),
            );
        }
        if s == "*" {
            return Ok(Self::Anyone);
        }
        let mut list = Vec::new();
        for part in s.split(',') {
            let clean: String = part.chars().filter(|c| c.is_ascii_digit()).collect();
            if clean.is_empty() {
                return Err("WA_CLOUD_ALLOWED_NUMBERS contains an invalid entry".into());
            }
            list.push(clean);
        }
        Ok(Self::List(list))
    }

    fn permits(&self, number: &str) -> bool {
        let digits: String = number.chars().filter(|c| c.is_ascii_digit()).collect();
        match self {
            Self::Anyone => true,
            Self::List(list) => list.iter().any(|n| n == &digits),
        }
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
    // SAFETY: getuid has no preconditions.
    let uid = unsafe { libc::getuid() };
    PathBuf::from(format!("/tmp/mcode-{uid}/control.sock"))
}

#[derive(Clone)]
struct DeepSeekConfig {
    base: String,
    api_key: String,
    ocr_model: String,
}

#[derive(Clone)]
struct Config {
    sock: PathBuf,
    bind: SocketAddr,
    verify_token: String,
    app_secret: String,
    access_token: String,
    phone_number_id: String,
    graph_base: String,
    api_version: String,
    allowed: AllowedNumbers,
    tls: Arc<rustls::ClientConfig>,
    deepseek: Option<DeepSeekConfig>,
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

fn read_auth_key(path: &Path) -> Result<Option<String>, String> {
    let Ok(meta) = std::fs::metadata(path) else {
        return Ok(None);
    };
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = meta.permissions().mode();
        if mode & 0o077 != 0 {
            return Err(format!(
                "{} has group/other permissions ({mode:#o}); chmod 600 required",
                path.display()
            ));
        }
    }
    let raw = std::fs::read_to_string(path).map_err(|e| format!("read {}: {e}", path.display()))?;
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let key = trimmed
            .split_once('=')
            .map_or(trimmed, |(_, value)| value.trim());
        if !key.is_empty() {
            return Ok(Some(key.to_string()));
        }
    }
    Ok(None)
}

fn load_deepseek_config() -> Result<Option<DeepSeekConfig>, String> {
    let mut key = None;
    for var in ["MCODE_OFFICIAL_API_KEY", "DEEPSEEK_API_KEY"] {
        if let Ok(v) = std::env::var(var) {
            let trimmed = v.trim();
            if !trimmed.is_empty() {
                key = Some(trimmed.to_string());
                break;
            }
        }
    }
    if key.is_none() {
        let state = default_state_dir();
        if let Some(k) = read_auth_key(&state.join("auth.deepseek"))? {
            key = Some(k);
        } else if let Some(k) = read_auth_key(&state.join("auth"))? {
            key = Some(k);
        }
    }
    let Some(api_key) = key else {
        return Ok(None);
    };
    let base = std::env::var("MCODE_OFFICIAL_BASE_URL")
        .ok()
        .filter(|v| !v.trim().is_empty())
        .or_else(|| {
            std::env::var("DEEPSEEK_BASE_URL")
                .ok()
                .filter(|v| !v.trim().is_empty())
        })
        .unwrap_or_else(|| "https://api.deepseek.com".to_string());
    let base = base.trim().trim_end_matches('/').to_string();
    if !base.starts_with("http://") && !base.starts_with("https://") {
        return Err("DEEPSEEK_BASE_URL must start with http:// or https://".into());
    }
    let ocr_model = std::env::var("DEEPSEEK_OCR_MODEL")
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| "deepseek-flash".to_string());
    Ok(Some(DeepSeekConfig {
        base,
        api_key,
        ocr_model,
    }))
}

fn join_v1_path(base: &str, tail: &str) -> String {
    let prefix = base.trim_end_matches('/');
    let tail = tail.trim_start_matches('/');
    if prefix.ends_with("/v1") {
        format!("{prefix}/{tail}")
    } else {
        format!("{prefix}/v1/{tail}")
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

fn combine_prompt(primary: &str, caption: &str) -> String {
    let mut out = primary.trim().to_string();
    let extra = caption.trim();
    if !extra.is_empty() {
        if !out.is_empty() {
            out.push_str("\n\n");
        }
        out.push_str(extra);
    }
    out
}

fn deepseek_asr(
    tls: &rustls::ClientConfig,
    ds: &DeepSeekConfig,
    audio: &[u8],
    mime: &str,
    filename: &str,
) -> Result<String, String> {
    let boundary = "----mcodeWaCloudBoundary7MA4YWxkTrZu0gW";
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
    let auth = format!("Bearer {}", ds.api_key);
    let url = join_v1_path(&ds.base, "tools/asr");
    let (status, raw) = http_request(
        tls,
        &url,
        "POST",
        &[("Authorization", &auth), ("Content-Type", &content_type)],
        &body,
        MAX_HTTP_BODY,
    )?;
    if !(200..300).contains(&status) {
        let detail = String::from_utf8_lossy(&raw);
        let short: String = detail.chars().take(200).collect();
        return Err(format!("ASR DeepSeek HTTP {status}: {short}"));
    }
    #[derive(Deserialize)]
    struct AsrResp {
        text: Option<String>,
    }
    let parsed: AsrResp =
        serde_json::from_slice(&raw).map_err(|_| "respuesta ASR DeepSeek inválida".to_string())?;
    parsed
        .text
        .ok_or_else(|| "respuesta ASR DeepSeek sin text".to_string())
}

fn deepseek_ocr(
    tls: &rustls::ClientConfig,
    ds: &DeepSeekConfig,
    image: &[u8],
    mime: &str,
    caption: &str,
) -> Result<String, String> {
    let data_url = format!("data:{mime};base64,{}", base64_encode(image));
    let prompt = if caption.trim().is_empty() {
        "Extrae literalmente todo el texto visible en esta imagen. Si no contiene texto, describe brevemente la imagen. Responde solo con el resultado.".to_string()
    } else {
        format!(
            "Extrae literalmente todo el texto visible en esta imagen y responde a la pregunta del usuario. Responde en el idioma de la pregunta.\n\nPregunta: {}",
            caption.trim()
        )
    };
    let payload = json!({
        "model": ds.ocr_model,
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
    let auth = format!("Bearer {}", ds.api_key);
    let url = join_v1_path(&ds.base, "chat/completions");
    let (status, raw) = http_request(
        tls,
        &url,
        "POST",
        &[
            ("Authorization", &auth),
            ("Content-Type", "application/json"),
        ],
        &body,
        MAX_HTTP_BODY,
    )?;
    if !(200..300).contains(&status) {
        let detail = String::from_utf8_lossy(&raw);
        let short: String = detail.chars().take(200).collect();
        return Err(format!("OCR DeepSeek HTTP {status}: {short}"));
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
        serde_json::from_slice(&raw).map_err(|_| "respuesta OCR inválida".to_string())?;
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

fn load_config() -> Result<Config, String> {
    let required = |name: &str| -> Result<String, String> {
        let v = std::env::var(name).map_err(|_| format!("{name} is required"))?;
        let v = v.trim().to_string();
        if v.is_empty() {
            return Err(format!("{name} is empty"));
        }
        Ok(v)
    };
    let verify_token = required("META_VERIFY_TOKEN")?;
    let app_secret = required("META_APP_SECRET")?;
    let access_token = required("META_ACCESS_TOKEN")?;
    let phone_number_id = required("META_PHONE_NUMBER_ID")?;
    let graphic = std::env::var("META_GRAPH_BASE")
        .ok()
        .map(|v| v.trim().trim_end_matches('/').to_string())
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| "https://graph.facebook.com".to_string());
    if !graphic.starts_with("http://") && !graphic.starts_with("https://") {
        return Err("META_GRAPH_BASE must start with http:// or https://".into());
    }
    let api_version = std::env::var("META_API_VERSION")
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| DEFAULT_API_VERSION.to_string());
    if !api_version
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '.')
    {
        return Err("META_API_VERSION has invalid characters".into());
    }
    let bind: SocketAddr = std::env::var("MCODE_WA_CLOUD_BIND")
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| "127.0.0.1:4097".to_string())
        .parse()
        .map_err(|_| "MCODE_WA_CLOUD_BIND must be host:port".to_string())?;
    let allowed = AllowedNumbers::parse(std::env::var("WA_CLOUD_ALLOWED_NUMBERS").ok().as_deref())?;
    let tls = Arc::new(build_tls()?);
    let deepseek = load_deepseek_config()?;
    Ok(Config {
        sock: default_sock_path(),
        bind,
        verify_token,
        app_secret,
        access_token,
        phone_number_id,
        graph_base: graphic,
        api_version,
        allowed,
        tls,
        deepseek,
    })
}

fn build_tls() -> Result<rustls::ClientConfig, String> {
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
    Ok(cfg)
}

// --- HMAC-SHA256 (X-Hub-Signature-256) via ring ---

fn hmac_sha256(key: &[u8], msg: &[u8]) -> [u8; 32] {
    let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, key);
    let tag = ring::hmac::sign(&key, msg);
    let mut out = [0u8; 32];
    out.copy_from_slice(tag.as_ref());
    out
}

fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn hex_decode(s: &str) -> Option<Vec<u8>> {
    let bytes = s.as_bytes();
    if !bytes.len().is_multiple_of(2) {
        return None;
    }
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for pair in bytes.as_chunks::<2>().0 {
        let hi = (pair[0] as char).to_digit(16)?;
        let lo = (pair[1] as char).to_digit(16)?;
        out.push(((hi << 4) | lo) as u8);
    }
    Some(out)
}

fn verify_signature(secret: &str, body: &[u8], header: Option<&str>) -> bool {
    let Some(header) = header else {
        return false;
    };
    let Some(hex) = header.trim().strip_prefix("sha256=") else {
        return false;
    };
    let Some(provided) = hex_decode(hex) else {
        return false;
    };
    let expected = hmac_sha256(secret.as_bytes(), body);
    ct_eq(&provided, &expected)
}

// --- generic outbound HTTPS client ---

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

struct ParsedUrl {
    https: bool,
    host: String,
    port: u16,
    path: String,
}

fn parse_url(raw: &str) -> Result<ParsedUrl, String> {
    let trimmed = raw.trim();
    let (https, rest) = if let Some(r) = trimmed.strip_prefix("https://") {
        (true, r)
    } else if let Some(r) = trimmed.strip_prefix("http://") {
        (false, r)
    } else {
        return Err("URL must start with http:// or https://".into());
    };
    let (authority, path) = match rest.find('/') {
        Some(i) => (&rest[..i], rest[i..].to_string()),
        None => (rest, "/".to_string()),
    };
    if authority.is_empty() {
        return Err("URL is missing host".into());
    }
    let default_port = if https { 443 } else { 80 };
    let (host, port) = if let Some((h, p)) = authority.rsplit_once(':')
        && !h.is_empty()
        && p.chars().all(|c| c.is_ascii_digit())
    {
        (
            h.to_string(),
            p.parse::<u16>()
                .map_err(|_| "invalid URL port".to_string())?,
        )
    } else {
        (authority.to_string(), default_port)
    };
    Ok(ParsedUrl {
        https,
        host,
        port,
        path,
    })
}

fn http_request(
    tls: &rustls::ClientConfig,
    url: &str,
    method: &str,
    headers: &[(&str, &str)],
    body: &[u8],
    max_body: usize,
) -> Result<(u16, Vec<u8>), String> {
    let parsed = parse_url(url)?;
    let mut tcp = connect_any(&parsed.host, parsed.port)?;
    tcp.set_read_timeout(Some(HTTP_TIMEOUT))
        .map_err(|e| format!("read timeout setup failed: {e}"))?;
    tcp.set_write_timeout(Some(HTTP_TIMEOUT))
        .map_err(|e| format!("write timeout setup failed: {e}"))?;
    let host_header = if parsed.port == 80 || parsed.port == 443 {
        parsed.host.clone()
    } else {
        format!("{}:{}", parsed.host, parsed.port)
    };
    let mut head = format!(
        "{method} {} HTTP/1.1\r\nHost: {host_header}\r\nConnection: close\r\n",
        parsed.path
    );
    for (k, v) in headers {
        head.push_str(&format!("{k}: {v}\r\n"));
    }
    head.push_str(&format!("Content-Length: {}\r\n\r\n", body.len()));
    let mut req = head.into_bytes();
    req.extend_from_slice(body);
    if parsed.https {
        let server_name = rustls::pki_types::ServerName::try_from(parsed.host.clone())
            .map_err(|e| format!("invalid TLS server name: {e}"))?;
        let conn = rustls::ClientConnection::new(Arc::new(tls.clone()), server_name)
            .map_err(|e| format!("TLS init failed: {e}"))?;
        let mut stream = rustls::StreamOwned::new(conn, tcp);
        send_recv_bytes(&mut stream, &req, max_body)
    } else {
        send_recv_bytes(&mut tcp, &req, max_body)
    }
}

fn send_recv_bytes<S: Read + Write>(
    stream: &mut S,
    req: &[u8],
    max_body: usize,
) -> Result<(u16, Vec<u8>), String> {
    stream
        .write_all(req)
        .map_err(|e| format!("write failed: {}", e.kind()))?;
    stream
        .flush()
        .map_err(|e| format!("flush failed: {}", e.kind()))?;
    let mut buf = Vec::with_capacity(4096);
    let mut tmp = [0u8; 8192];
    loop {
        if let Some(resp) = parse_response(&buf, false, max_body)? {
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
                if parse_response(&buf, true, max_body)?.is_some() {
                    break;
                }
                if !buf.is_empty() && e.kind() == io::ErrorKind::UnexpectedEof {
                    break;
                }
                return Err(format!("read failed: {}", e.kind()));
            }
        }
    }
    parse_response(&buf, true, max_body)?.ok_or_else(|| "empty HTTP response".to_string())
}

fn parse_response(
    buf: &[u8],
    eof: bool,
    max_body: usize,
) -> Result<Option<(u16, Vec<u8>)>, String> {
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
            Some(decoded) => Ok(Some((status, decoded))),
            None if eof => Err("incomplete chunked HTTP body".into()),
            None => Ok(None),
        };
    }
    if let Some(len) = content_length {
        if len > max_body {
            return Err("HTTP Content-Length too large".into());
        }
        if body.len() >= len {
            return Ok(Some((status, body[..len].to_vec())));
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
        Ok(Some((status, body.to_vec())))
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

// --- Graph API ---

fn graph_url(cfg: &Config, suffix: &str) -> String {
    format!(
        "{}/{}/{}",
        cfg.graph_base,
        cfg.api_version.trim_matches('/'),
        suffix.trim_start_matches('/')
    )
}

fn send_cloud_text(cfg: &Config, to: &str, body: &str) {
    let url = graph_url(cfg, &format!("{}/messages", cfg.phone_number_id));
    let payload = json!({
        "messaging_product": "whatsapp",
        "recipient_type": "individual",
        "to": to,
        "type": "text",
        "text": {"body": body}
    });
    let body = payload.to_string();
    let auth = format!("Bearer {}", cfg.access_token);
    match http_request(
        &cfg.tls,
        &url,
        "POST",
        &[
            ("Authorization", &auth),
            ("Content-Type", "application/json"),
        ],
        body.as_bytes(),
        MAX_HTTP_BODY,
    ) {
        Ok((status, _)) if (200..300).contains(&status) => {}
        Ok((status, resp)) => {
            eprintln!(
                "[mcode-wa-cloud] Graph send HTTP {status}: {}",
                String::from_utf8_lossy(&resp[..resp.len().min(200)])
            );
        }
        Err(e) => eprintln!("[mcode-wa-cloud] Graph send error: {e}"),
    }
}

fn cap_prompt_for_mcd(prompt: String) -> String {
    const BUDGET: usize = MAX_MCD_LINE - 2048;
    if serde_json::to_string(&prompt).is_ok_and(|s| s.len() <= BUDGET) {
        return prompt;
    }
    let marker = "\n… [prompt truncado por límite mcd/1]";
    let budget = BUDGET.saturating_sub(marker.len() + 16);
    let chars: Vec<char> = prompt.chars().collect();
    let mut lo = 0usize;
    let mut hi = chars.len();
    while lo < hi {
        let mid = (lo + hi).div_ceil(2);
        let candidate: String = chars[..mid].iter().collect();
        if serde_json::to_string(&candidate).is_ok_and(|s| s.len() <= budget) {
            lo = mid;
        } else {
            hi = mid - 1;
        }
    }
    let mut out: String = chars[..lo].iter().collect();
    out.push_str(marker);
    out
}

fn split_text(text: &str, max_chars: usize) -> Vec<String> {
    if text.is_empty() {
        return Vec::new();
    }
    let mut out = Vec::new();
    let mut current = String::new();
    for ch in text.chars() {
        if current.chars().count() >= max_chars {
            out.push(std::mem::take(&mut current));
        }
        current.push(ch);
    }
    if !current.is_empty() {
        out.push(current);
    }
    out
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
            | "rs"
            | "py"
            | "js"
            | "ts"
            | "sh"
            | "c"
            | "h"
            | "go"
            | "java"
            | "xml"
            | "html"
            | "css"
            | "sql"
            | "ini"
            | "cfg"
            | "conf"
    )
}

#[derive(Clone, Debug)]
struct CloudMedia {
    id: String,
    mime: String,
    filename: String,
}

#[derive(Clone, Debug)]
struct CloudMessage {
    id: String,
    from: String,
    text: String,
    media: Option<CloudMedia>,
}

fn parse_webhook(body: &[u8], allowed: &AllowedNumbers) -> Vec<CloudMessage> {
    let Ok(root) = serde_json::from_slice::<Value>(body) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    let Some(entries) = root.get("entry").and_then(Value::as_array) else {
        return out;
    };
    for entry in entries {
        let Some(changes) = entry.get("changes").and_then(Value::as_array) else {
            continue;
        };
        for change in changes {
            let value = change.get("value");
            let Some(messages) = value
                .and_then(|v| v.get("messages"))
                .and_then(Value::as_array)
            else {
                continue;
            };
            for msg in messages {
                let Some(id) = msg.get("id").and_then(Value::as_str) else {
                    continue;
                };
                let Some(from) = msg.get("from").and_then(Value::as_str) else {
                    continue;
                };
                if !allowed.permits(from) {
                    continue;
                }
                let kind = msg.get("type").and_then(Value::as_str).unwrap_or("text");
                let mut text = String::new();
                let mut media = None;
                match kind {
                    "text" => {
                        text = msg
                            .pointer("/text/body")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string();
                    }
                    "image" => {
                        if let Some(img) = msg.get("image") {
                            text = img
                                .get("caption")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_string();
                            if let Some(mid) = img.get("id").and_then(Value::as_str) {
                                media = Some(CloudMedia {
                                    id: mid.to_string(),
                                    mime: img
                                        .get("mime_type")
                                        .and_then(Value::as_str)
                                        .unwrap_or("image/jpeg")
                                        .to_string(),
                                    filename: "image.jpg".to_string(),
                                });
                            }
                        }
                    }
                    "document" => {
                        if let Some(doc) = msg.get("document") {
                            text = doc
                                .get("caption")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_string();
                            if let Some(mid) = doc.get("id").and_then(Value::as_str) {
                                media = Some(CloudMedia {
                                    id: mid.to_string(),
                                    mime: doc
                                        .get("mime_type")
                                        .and_then(Value::as_str)
                                        .unwrap_or("application/octet-stream")
                                        .to_string(),
                                    filename: doc
                                        .get("filename")
                                        .and_then(Value::as_str)
                                        .unwrap_or("document.bin")
                                        .to_string(),
                                });
                            }
                        }
                    }
                    "audio" | "voice" => {
                        if let Some(audio) = msg.get(kind)
                            && let Some(mid) = audio.get("id").and_then(Value::as_str)
                        {
                            media = Some(CloudMedia {
                                id: mid.to_string(),
                                mime: audio
                                    .get("mime_type")
                                    .and_then(Value::as_str)
                                    .unwrap_or("audio/ogg")
                                    .to_string(),
                                filename: "audio.ogg".to_string(),
                            });
                        }
                    }
                    _ => {
                        text = msg
                            .get("text")
                            .and_then(|t| t.get("body"))
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string();
                    }
                }
                if text.trim().is_empty() && media.is_none() {
                    continue;
                }
                out.push(CloudMessage {
                    id: id.to_string(),
                    from: from.to_string(),
                    text,
                    media,
                });
            }
        }
    }
    out
}

// --- daemon client ---

fn create_sealed_memfd(label: &str, payload: &[u8]) -> Result<OwnedFd, String> {
    let cname = CString::new(label).map_err(|_| "invalid memfd label".to_string())?;
    // SAFETY: cname is NUL-terminated.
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
    // SAFETY: data written via write(2), no writable shared mapping exists.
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

#[derive(Debug, Deserialize)]
struct ErrObj {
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
    error: Option<ErrObj>,
    #[serde(default)]
    method: Option<String>,
    #[serde(default)]
    params: Option<Box<RawValue>>,
}

struct RespLine {
    id: u64,
    result: Result<Box<RawValue>, ErrObj>,
}

#[derive(Debug)]
enum ConnError {
    Disconnected,
    Daemon { code: String, message: String },
    Protocol(String),
    Timeout,
}

fn rpc_err_text(err: &ConnError) -> String {
    match err {
        ConnError::Disconnected => "daemon desconectado".into(),
        ConnError::Daemon { code, message } => format!("{code}: {message}"),
        ConnError::Protocol(e) => format!("protocolo: {e}"),
        ConnError::Timeout => "timeout del daemon".into(),
    }
}

#[derive(Debug, Clone)]
enum DaemonEvent {
    TurnDelta {
        turn_id: u64,
        text: String,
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

struct Daemon {
    stream: UnixStream,
    buf: Vec<u8>,
    next_id: u64,
    responses: VecDeque<RespLine>,
    events: VecDeque<DaemonEvent>,
}

impl Daemon {
    fn connect(sock: &Path) -> Result<Self, String> {
        let stream = UnixStream::connect(sock).map_err(|e| format!("connect: {e}"))?;
        stream
            .set_read_timeout(Some(Duration::from_millis(READ_POLL_MS)))
            .map_err(|e| format!("set_read_timeout: {e}"))?;
        let mut d = Self {
            stream,
            buf: Vec::with_capacity(4096),
            next_id: 1,
            responses: VecDeque::new(),
            events: VecDeque::new(),
        };
        let hello = json!({
            "proto": "mcd/1",
            "adapter": "whatsapp-cloud",
            "prompt_timeout_s": 300,
            "caps": {
                "supports_edit": false,
                "edit_rate_hz": 1,
                "max_message_size": 4096,
                "size_unit": "utf8_chars",
                "media_in": ["image", "pdf", "audio", "file"],
                "media_out": ["text"],
                "supports_interactive_prompt": true,
            }
        });
        d.call("hello", &hello, RPC_TIMEOUT)
            .map_err(|e| format!("hello: {}", rpc_err_text(&e)))?;
        Ok(d)
    }

    fn write_request(
        &mut self,
        id: u64,
        method: &str,
        params: &Value,
    ) -> Result<Vec<u8>, ConnError> {
        let mut line = serde_json::to_string(&json!({
            "id": id,
            "method": method,
            "params": params,
        }))
        .map_err(|e| ConnError::Protocol(format!("encode request: {e}")))?;
        if line.len() + 1 > MAX_MCD_LINE {
            return Err(ConnError::Protocol(
                "mcd/1 request exceeds line limit".into(),
            ));
        }
        line.push('\n');
        let bytes = line.into_bytes();
        self.stream
            .write_all(&bytes)
            .map_err(|_| ConnError::Disconnected)?;
        self.stream.flush().map_err(|_| ConnError::Disconnected)?;
        Ok(bytes)
    }

    fn feed(&mut self) -> Result<(), ConnError> {
        let mut tmp = [0u8; 8192];
        loop {
            match self.stream.read(&mut tmp) {
                Ok(0) => return Err(ConnError::Disconnected),
                Ok(n) => self.buf.extend_from_slice(&tmp[..n]),
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                    ) =>
                {
                    break;
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(_) => return Err(ConnError::Disconnected),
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
                    && let Some(ev) = parse_daemon_event(&method, &params)
                {
                    self.events.push_back(ev);
                }
                continue;
            }
            if let Some(id) = head.id {
                let result = match head.error {
                    Some(err) => Err(err),
                    None => match head.result {
                        Some(raw) => Ok(raw),
                        None => Err(ErrObj {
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
        Ok(())
    }

    fn take_response(&mut self, id: u64) -> Option<Result<Box<RawValue>, ConnError>> {
        let pos = self.responses.iter().position(|r| r.id == id)?;
        let response = self.responses.remove(pos)?;
        Some(match response.result {
            Ok(raw) => Ok(raw),
            Err(err) => Err(ConnError::Daemon {
                code: err.code,
                message: err.message,
            }),
        })
    }

    fn wait_response(&mut self, id: u64, timeout: Duration) -> Result<Box<RawValue>, ConnError> {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(response) = self.take_response(id) {
                return response;
            }
            self.feed()?;
            if let Some(response) = self.take_response(id) {
                return response;
            }
            if Instant::now() >= deadline {
                return Err(ConnError::Timeout);
            }
        }
    }

    fn call(
        &mut self,
        method: &str,
        params: &Value,
        timeout: Duration,
    ) -> Result<Box<RawValue>, ConnError> {
        let id = self.next_id;
        self.next_id = self.next_id.saturating_add(1);
        self.write_request(id, method, params)?;
        self.wait_response(id, timeout)
    }
}

fn parse_daemon_event(method: &str, params: &RawValue) -> Option<DaemonEvent> {
    match method {
        "turn.delta" => {
            #[derive(Deserialize)]
            struct Delta {
                turn_id: u64,
                block: Block,
            }
            #[derive(Deserialize)]
            struct Block {
                kind: String,
                #[serde(default)]
                lang: Option<String>,
                #[serde(default)]
                spans: Vec<Span>,
            }
            #[derive(Deserialize)]
            struct Span {
                #[serde(default)]
                text: String,
            }
            let parsed: Delta = serde_json::from_str(params.get()).ok()?;
            if parsed.block.kind == "reasoning" {
                return None;
            }
            let joined = parsed
                .block
                .spans
                .into_iter()
                .map(|s| s.text)
                .collect::<String>();
            if joined.is_empty() {
                return None;
            }
            let text = if parsed.block.kind == "code" {
                format!(
                    "\n```{}\n{}\n```\n",
                    parsed.block.lang.unwrap_or_default(),
                    joined
                )
            } else {
                joined
            };
            Some(DaemonEvent::TurnDelta {
                turn_id: parsed.turn_id,
                text,
            })
        }
        "turn.done" => {
            #[derive(Deserialize)]
            struct Done {
                turn_id: u64,
                status: String,
                #[serde(default)]
                error_code: Option<String>,
                #[serde(default)]
                message: Option<String>,
            }
            let parsed: Done = serde_json::from_str(params.get()).ok()?;
            Some(DaemonEvent::TurnDone {
                turn_id: parsed.turn_id,
                status: parsed.status,
                error_code: parsed.error_code,
                message: parsed.message,
            })
        }
        "permissions.prompt" => {
            #[derive(Deserialize)]
            struct Perm {
                permission_id: u64,
                session_id: u64,
                tool: String,
                subject: String,
            }
            let parsed: Perm = serde_json::from_str(params.get()).ok()?;
            Some(DaemonEvent::PermissionsPrompt {
                permission_id: parsed.permission_id,
                session_id: parsed.session_id,
                tool: parsed.tool,
                subject: parsed.subject,
            })
        }
        _ => None,
    }
}

fn session_name_for_number(number: &str) -> String {
    let digits: String = number.chars().filter(|c| c.is_ascii_digit()).collect();
    let slug = if digits.is_empty() {
        "chat".to_string()
    } else {
        digits.chars().take(40).collect()
    };
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for b in number.bytes() {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("wac-{slug}-{hash:08x}")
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
struct MediaIngestRes {
    media_id: u64,
}

#[derive(Deserialize)]
struct TurnCancelRes {
    cancelled: bool,
}

#[derive(Deserialize)]
struct ModelGetRes {
    model: String,
}

fn parse_result<T: serde::de::DeserializeOwned>(raw: &RawValue) -> Result<T, ConnError> {
    serde_json::from_str(raw.get()).map_err(|e| ConnError::Protocol(format!("invalid result: {e}")))
}

fn model_supports_mime(conn: &mut Daemon, session: &str, mime: &str) -> Result<bool, ConnError> {
    match conn.call("model.get", &json!({"session": session}), RPC_TIMEOUT) {
        Ok(raw) => Ok(parse_result::<ModelGetRes>(&raw)
            .map(|m| supports_mime(&m.model, mime))
            .unwrap_or(true)),
        Err(ConnError::Disconnected) => Err(ConnError::Disconnected),
        Err(_) => Ok(true),
    }
}

fn ensure_session(conn: &mut Daemon, number: &str) -> Result<(String, u64), ConnError> {
    let name = session_name_for_number(number);
    let opened = match conn.call("session.open", &json!({"name": name}), RPC_TIMEOUT) {
        Err(ConnError::Daemon { code, .. }) if code == "E_NOT_FOUND" => {
            conn.call("session.create", &json!({"name": name}), RPC_TIMEOUT)
        }
        other => other,
    }?;
    let res: SessionOpenRes = parse_result(&opened)?;
    Ok((name, res.session_id))
}

fn download_cloud_media(
    cfg: &Config,
    media: &CloudMedia,
) -> Result<(String, String, Vec<u8>), String> {
    let auth = format!("Bearer {}", cfg.access_token);
    let meta_url = graph_url(cfg, &media.id);
    let (status, body) = http_request(
        &cfg.tls,
        &meta_url,
        "GET",
        &[("Authorization", &auth)],
        &[],
        MAX_HTTP_BODY,
    )?;
    if !(200..300).contains(&status) {
        return Err(format!("Graph media metadata HTTP {status}"));
    }
    let meta: Value = serde_json::from_slice(&body)
        .map_err(|_| "invalid Graph media metadata JSON".to_string())?;
    let url = meta
        .get("url")
        .and_then(Value::as_str)
        .ok_or_else(|| "Graph media metadata has no url".to_string())?;
    let mime = meta
        .get("mime_type")
        .and_then(Value::as_str)
        .unwrap_or(&media.mime)
        .to_string();
    let (status, bytes) = http_request(
        &cfg.tls,
        url,
        "GET",
        &[("Authorization", &auth)],
        &[],
        MAX_MEDIA_BYTES,
    )?;
    if !(200..300).contains(&status) {
        return Err(format!("Graph media download HTTP {status}"));
    }
    if bytes.len() > MAX_MEDIA_BYTES {
        return Err("media too large".into());
    }
    Ok((mime, media.filename.clone(), bytes))
}

fn handle_inbound(
    cfg: &Config,
    conn: &mut Daemon,
    msg: CloudMessage,
    turn_owner: &mut HashMap<u64, String>,
    session_owner: &mut HashMap<u64, String>,
    permission_owner: &mut HashMap<u64, String>,
    active_turn: &mut HashMap<String, u64>,
) -> Result<(), ConnError> {
    let from = msg.from;
    let trimmed = msg.text.trim();
    if msg.media.is_none() && trimmed.starts_with('/') {
        let mut parts = trimmed.splitn(2, char::is_whitespace);
        let cmd = parts.next().unwrap_or("");
        let arg = parts.next().unwrap_or("").trim();
        match cmd {
            "/help" | "/start" => {
                send_cloud_text(
                    cfg,
                    &from,
                    "Comandos:\n/allow <id> — permitir una vez\n/always <id> — permitir sesión\n/deny <id> — denegar\n/cancel — cancelar turno activo\nCualquier otro mensaje se envía como prompt.",
                );
                return Ok(());
            }
            "/allow" | "/always" | "/deny" => {
                let Ok(permission_id) = arg.parse::<u64>() else {
                    send_cloud_text(cfg, &from, "Uso: /allow <id>, /always <id> o /deny <id>");
                    return Ok(());
                };
                if permission_owner.get(&permission_id) != Some(&from) {
                    send_cloud_text(cfg, &from, "Permiso desconocido o de otro chat.");
                    return Ok(());
                }
                let decision = match cmd {
                    "/allow" => "allow_once",
                    "/always" => "allow_session",
                    _ => "deny",
                };
                match conn.call(
                    "permissions.reply",
                    &json!({"permission_id": permission_id, "decision": decision}),
                    RPC_TIMEOUT,
                ) {
                    Ok(_) => {
                        permission_owner.remove(&permission_id);
                        send_cloud_text(
                            cfg,
                            &from,
                            &format!("Permiso {permission_id}: {decision}"),
                        );
                    }
                    Err(ConnError::Daemon { code, message }) => {
                        send_cloud_text(cfg, &from, &format!("Permiso falló: {code}: {message}"));
                    }
                    Err(e) => return Err(e),
                }
                return Ok(());
            }
            "/cancel" | "/abort" => {
                let name = session_name_for_number(&from);
                let turn_id = active_turn.get(&from).copied();
                match conn.call(
                    "turn.cancel",
                    &json!({"session": name, "turn_id": turn_id}),
                    RPC_TIMEOUT,
                ) {
                    Ok(raw) => {
                        let res: TurnCancelRes = parse_result(&raw)?;
                        send_cloud_text(
                            cfg,
                            &from,
                            if res.cancelled {
                                "⏹️ Turno cancelado."
                            } else {
                                "No hay turno activo."
                            },
                        );
                    }
                    Err(ConnError::Daemon { code, message }) => {
                        send_cloud_text(
                            cfg,
                            &from,
                            &format!("No se pudo cancelar: {code}: {message}"),
                        );
                    }
                    Err(e) => return Err(e),
                }
                return Ok(());
            }
            _ => {
                send_cloud_text(cfg, &from, "Comando no reconocido. Usa /help.");
                return Ok(());
            }
        }
    }

    let (session_name, session_id) = ensure_session(conn, &from)?;
    session_owner.insert(session_id, from.clone());

    let mut text = msg.text;
    let mut media_ids: Vec<u64> = Vec::new();
    if let Some(media) = msg.media {
        match download_cloud_media(cfg, &media) {
            Ok((mime, filename, bytes)) => {
                if is_text_file(&mime, &filename) && bytes.len() <= MAX_TEXT_FILE_BYTES {
                    if let Ok(content) = std::str::from_utf8(&bytes) {
                        let mut prompt = format!(
                            "--- Content of {filename} ---\n{content}\n--- End of file ---"
                        );
                        if !text.trim().is_empty() {
                            prompt.push_str("\n\n");
                            prompt.push_str(text.trim());
                        }
                        text = prompt;
                    } else {
                        send_cloud_text(cfg, &from, "❌ El archivo de texto no es UTF-8 válido.");
                        return Ok(());
                    }
                } else if bytes.len() > MAX_MEDIA_BYTES {
                    send_cloud_text(cfg, &from, "❌ El adjunto supera el límite de 16 MiB.");
                    return Ok(());
                } else if mime.to_ascii_lowercase().starts_with("audio/")
                    && let Some(ds) = cfg.deepseek.as_ref()
                {
                    match deepseek_asr(&cfg.tls, ds, &bytes, &mime, &filename) {
                        Ok(transcript) if !transcript.trim().is_empty() => {
                            text = combine_prompt(&transcript, &text);
                        }
                        Ok(_) => {
                            send_cloud_text(cfg, &from, "❌ La transcripción quedó vacía.");
                            return Ok(());
                        }
                        Err(error) => {
                            send_cloud_text(
                                cfg,
                                &from,
                                &format!("❌ Error de transcripción: {error}"),
                            );
                            return Ok(());
                        }
                    }
                } else if mime.to_ascii_lowercase().starts_with("image/")
                    && let Some(ds) = cfg.deepseek.as_ref()
                    && !model_supports_mime(conn, &session_name, &mime)?
                {
                    match deepseek_ocr(&cfg.tls, ds, &bytes, &mime, &text) {
                        Ok(extracted) => text = combine_prompt(&extracted, &text),
                        Err(error) => {
                            send_cloud_text(cfg, &from, &format!("❌ Error de OCR: {error}"));
                            return Ok(());
                        }
                    }
                } else {
                    let fd = match create_sealed_memfd("mcode-wa-cloud-media", &bytes) {
                        Ok(fd) => fd,
                        Err(e) => {
                            send_cloud_text(
                                cfg,
                                &from,
                                &format!("❌ No se pudo preparar adjunto: {e}"),
                            );
                            return Ok(());
                        }
                    };
                    let id = conn.next_id;
                    conn.next_id = conn.next_id.saturating_add(1);
                    let mut line = match serde_json::to_string(&json!({
                        "id": id,
                        "method": "media.ingest",
                        "params": {"name": filename},
                    })) {
                        Ok(line) => line,
                        Err(e) => {
                            return Err(ConnError::Protocol(format!("encode media.ingest: {e}")));
                        }
                    };
                    if line.len() + 1 > MAX_MCD_LINE {
                        return Err(ConnError::Protocol(
                            "media.ingest request exceeds line limit".into(),
                        ));
                    }
                    line.push('\n');
                    let sent = send_fd_with_bytes(
                        conn.stream.as_raw_fd(),
                        line.as_bytes(),
                        fd.as_raw_fd(),
                    );
                    if sent <= 0 {
                        return Err(ConnError::Disconnected);
                    }
                    if (sent as usize) < line.len() {
                        conn.stream
                            .write_all(&line.as_bytes()[sent as usize..])
                            .map_err(|_| ConnError::Disconnected)?;
                    }
                    match conn.wait_response(id, RPC_TIMEOUT) {
                        Ok(raw) => match parse_result::<MediaIngestRes>(&raw) {
                            Ok(res) => media_ids.push(res.media_id),
                            Err(e) => {
                                send_cloud_text(
                                    cfg,
                                    &from,
                                    &format!("❌ media.ingest inválido: {e:?}"),
                                );
                                return Ok(());
                            }
                        },
                        Err(ConnError::Disconnected) => return Err(ConnError::Disconnected),
                        Err(ConnError::Daemon { code, message }) => {
                            send_cloud_text(
                                cfg,
                                &from,
                                &format!("❌ Adjunto rechazado: {code}: {message}"),
                            );
                            return Ok(());
                        }
                        Err(e) => {
                            send_cloud_text(
                                cfg,
                                &from,
                                &format!("❌ media.ingest: {}", rpc_err_text(&e)),
                            );
                            return Ok(());
                        }
                    }
                }
            }
            Err(e) => {
                send_cloud_text(
                    cfg,
                    &from,
                    &format!("❌ No se pudo descargar el adjunto: {e}"),
                );
                return Ok(());
            }
        }
    }
    if text.trim().is_empty() && media_ids.is_empty() {
        return Ok(());
    }
    let text = cap_prompt_for_mcd(text);
    let params = if media_ids.is_empty() {
        json!({"name": session_name, "prompt": text})
    } else {
        json!({"name": session_name, "prompt": text, "media_ids": media_ids})
    };
    match conn.call("turn.send", &params, RPC_TIMEOUT) {
        Ok(raw) => {
            let acc: TurnAcceptedRes = parse_result(&raw)?;
            turn_owner.insert(acc.turn_id, from.clone());
            active_turn.insert(from, acc.turn_id);
            Ok(())
        }
        Err(ConnError::Daemon { code, message }) => {
            send_cloud_text(
                cfg,
                &from,
                &format!("❌ turn.send falló: {code}: {message}"),
            );
            Ok(())
        }
        Err(e) => Err(e),
    }
}

fn drain_events(
    cfg: &Config,
    conn: &mut Daemon,
    turn_owner: &mut HashMap<u64, String>,
    turn_buf: &mut HashMap<u64, String>,
    session_owner: &HashMap<u64, String>,
    permission_owner: &mut HashMap<u64, String>,
    active_turn: &mut HashMap<String, u64>,
) {
    while let Some(ev) = conn.events.pop_front() {
        match ev {
            DaemonEvent::TurnDelta { turn_id, text } => {
                turn_buf.entry(turn_id).or_default().push_str(&text);
            }
            DaemonEvent::TurnDone {
                turn_id,
                status,
                error_code,
                message,
            } => {
                let partial = turn_buf.remove(&turn_id).unwrap_or_default();
                let Some(to) = turn_owner.remove(&turn_id) else {
                    continue;
                };
                if active_turn.get(&to) == Some(&turn_id) {
                    active_turn.remove(&to);
                }
                let body = match status.as_str() {
                    "ok" => {
                        if partial.trim().is_empty() {
                            "(sin respuesta de texto)".to_string()
                        } else {
                            partial
                        }
                    }
                    "cancelled" => {
                        if partial.trim().is_empty() {
                            "⏹️ Turno cancelado.".to_string()
                        } else {
                            format!("{partial}\n\n⏹️ Turno cancelado.")
                        }
                    }
                    _ => {
                        let mut s = format!("⚠️ turno {status}");
                        if let Some(code) = error_code {
                            s.push_str(&format!(" ({code})"));
                        }
                        if let Some(msg) = message {
                            s.push_str(&format!(": {msg}"));
                        }
                        s
                    }
                };
                for chunk in split_text(&body, MAX_MESSAGE_CHARS) {
                    send_cloud_text(cfg, &to, &chunk);
                }
            }
            DaemonEvent::PermissionsPrompt {
                permission_id,
                session_id,
                tool,
                subject,
            } => {
                let Some(to) = session_owner.get(&session_id).cloned() else {
                    continue;
                };
                permission_owner.insert(permission_id, to.clone());
                let body = format!(
                    "⚠️ Permiso requerido\nID: {permission_id}\nHerramienta: {tool}\nObjeto: {subject}\n\nResponde:\n/allow {permission_id} (una vez)\n/always {permission_id} (sesión)\n/deny {permission_id}"
                );
                send_cloud_text(cfg, &to, &body);
            }
        }
    }
}

fn worker_loop(cfg: Config, rx: std_mpsc::Receiver<CloudMessage>) {
    let mut daemon: Option<Daemon> = None;
    let mut turn_owner: HashMap<u64, String> = HashMap::new();
    let mut turn_buf: HashMap<u64, String> = HashMap::new();
    let mut session_owner: HashMap<u64, String> = HashMap::new();
    let mut permission_owner: HashMap<u64, String> = HashMap::new();
    let mut active_turn: HashMap<String, u64> = HashMap::new();
    let mut seen: HashSet<String> = HashSet::new();
    let mut seen_order: VecDeque<String> = VecDeque::new();
    loop {
        if daemon.is_none() {
            match Daemon::connect(&cfg.sock) {
                Ok(d) => {
                    eprintln!("[mcode-wa-cloud] daemon conectado");
                    daemon = Some(d);
                }
                Err(e) => {
                    eprintln!("[mcode-wa-cloud] daemon connect falló: {e}");
                    thread::sleep(Duration::from_millis(500));
                    continue;
                }
            }
        }
        let mut drop_conn = false;
        {
            let conn = daemon.as_mut().unwrap();
            if conn.feed().is_err() {
                drop_conn = true;
            } else {
                drain_events(
                    &cfg,
                    conn,
                    &mut turn_owner,
                    &mut turn_buf,
                    &session_owner,
                    &mut permission_owner,
                    &mut active_turn,
                );
            }
        }
        if drop_conn {
            eprintln!("[mcode-wa-cloud] daemon desconectado; reintentando");
            daemon = None;
            turn_owner.clear();
            turn_buf.clear();
            session_owner.clear();
            permission_owner.clear();
            active_turn.clear();
            thread::sleep(Duration::from_millis(500));
            continue;
        }
        while let Ok(msg) = rx.try_recv() {
            if !seen.insert(msg.id.clone()) {
                continue;
            }
            seen_order.push_back(msg.id.clone());
            if seen_order.len() > MAX_SEEN_IDS
                && let Some(old) = seen_order.pop_front()
            {
                seen.remove(&old);
            }
            let from = msg.from.clone();
            let outcome = {
                let conn = daemon.as_mut().unwrap();
                handle_inbound(
                    &cfg,
                    conn,
                    msg,
                    &mut turn_owner,
                    &mut session_owner,
                    &mut permission_owner,
                    &mut active_turn,
                )
            };
            match outcome {
                Ok(()) => {}
                Err(ConnError::Disconnected) => {
                    send_cloud_text(&cfg, &from, "❌ Daemon desconectado.");
                    drop_conn = true;
                    break;
                }
                Err(e) => {
                    send_cloud_text(&cfg, &from, &format!("❌ {}", rpc_err_text(&e)));
                }
            }
        }
        if drop_conn {
            daemon = None;
            turn_owner.clear();
            turn_buf.clear();
            session_owner.clear();
            permission_owner.clear();
            active_turn.clear();
            thread::sleep(Duration::from_millis(500));
            continue;
        }
        let conn = daemon.as_mut().unwrap();
        drain_events(
            &cfg,
            conn,
            &mut turn_owner,
            &mut turn_buf,
            &session_owner,
            &mut permission_owner,
            &mut active_turn,
        );
    }
}

fn url_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            let hi = (bytes[i + 1] as char).to_digit(16);
            let lo = (bytes[i + 2] as char).to_digit(16);
            if let (Some(hi), Some(lo)) = (hi, lo) {
                out.push(((hi << 4) | lo) as u8);
                i += 3;
                continue;
            }
        }
        out.push(if bytes[i] == b'+' { b' ' } else { bytes[i] });
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn query_params(query: &str) -> HashMap<String, String> {
    let mut map = HashMap::new();
    for pair in query.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        map.insert(url_decode(k), url_decode(v));
    }
    map
}

fn send_http(stream: &mut TcpStream, status: u16, reason: &str, content_type: &str, body: &str) {
    let resp = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(resp.as_bytes());
    let _ = stream.flush();
}

fn handle_http(mut stream: TcpStream, cfg: &Config, tx: &std_mpsc::Sender<CloudMessage>) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    let head_end = loop {
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
        if buf.len() > MAX_HTTP_HEAD {
            send_http(
                &mut stream,
                431,
                "Request Header Fields Too Large",
                "text/plain",
                "header too large",
            );
            return;
        }
        match stream.read(&mut tmp) {
            Ok(0) => return,
            Ok(n) => buf.extend_from_slice(&tmp[..n]),
            Err(_) => return,
        }
    };
    let head = String::from_utf8_lossy(&buf[..head_end]).into_owned();
    let mut lines = head.lines();
    let Some(request_line) = lines.next() else {
        return;
    };
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let target = parts.next().unwrap_or("");
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    let mut content_length = 0usize;
    let mut signature: Option<String> = None;
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            let n = name.trim().to_ascii_lowercase();
            let v = value.trim();
            if n == "content-length" {
                content_length = v.parse::<usize>().unwrap_or(0);
            } else if n == "x-hub-signature-256" {
                signature = Some(v.to_string());
            }
        }
    }
    if content_length > MAX_HTTP_BODY {
        send_http(
            &mut stream,
            413,
            "Payload Too Large",
            "text/plain",
            "body too large",
        );
        return;
    }
    let body_start = head_end + 4;
    while buf.len() < body_start + content_length {
        match stream.read(&mut tmp) {
            Ok(0) => break,
            Ok(n) => buf.extend_from_slice(&tmp[..n]),
            Err(_) => break,
        }
    }
    let body = &buf[body_start..buf.len().min(body_start + content_length)];

    if path != "/webhook" {
        send_http(&mut stream, 404, "Not Found", "text/plain", "not found");
        return;
    }
    match method {
        "GET" => {
            let params = query_params(query);
            let mode = params.get("hub.mode").map(String::as_str).unwrap_or("");
            let token = params
                .get("hub.verify_token")
                .map(String::as_str)
                .unwrap_or("");
            let challenge = params
                .get("hub.challenge")
                .map(String::as_str)
                .unwrap_or("");
            if mode == "subscribe"
                && ct_eq(token.as_bytes(), cfg.verify_token.as_bytes())
                && !challenge.is_empty()
            {
                send_http(&mut stream, 200, "OK", "text/plain", challenge);
            } else {
                send_http(&mut stream, 403, "Forbidden", "text/plain", "forbidden");
            }
        }
        "POST" => {
            if !verify_signature(&cfg.app_secret, body, signature.as_deref()) {
                send_http(
                    &mut stream,
                    403,
                    "Forbidden",
                    "text/plain",
                    "invalid signature",
                );
                return;
            }
            let messages = parse_webhook(body, &cfg.allowed);
            send_http(&mut stream, 200, "OK", "text/plain", "EVENT_RECEIVED");
            for msg in messages {
                let _ = tx.send(msg);
            }
        }
        _ => send_http(
            &mut stream,
            405,
            "Method Not Allowed",
            "text/plain",
            "method not allowed",
        ),
    }
}

fn run_server(cfg: Config) -> Result<(), String> {
    let listener = TcpListener::bind(cfg.bind).map_err(|e| format!("bind {}: {e}", cfg.bind))?;
    let (tx, rx) = std_mpsc::channel::<CloudMessage>();
    let worker_cfg = cfg.clone();
    thread::spawn(move || worker_loop(worker_cfg, rx));
    eprintln!("[mcode-wa-cloud] webhook escuchando en {}", cfg.bind);
    for stream in listener.incoming() {
        match stream {
            Ok(stream) => handle_http(stream, &cfg, &tx),
            Err(e) => eprintln!("[mcode-wa-cloud] accept: {e}"),
        }
    }
    Ok(())
}

fn main() {
    let cfg = match load_config() {
        Ok(cfg) => cfg,
        Err(e) => {
            eprintln!("mcode-wa-cloud: {e}");
            std::process::exit(1);
        }
    };
    if let Err(e) = run_server(cfg) {
        eprintln!("mcode-wa-cloud: {e}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hmac_matches_reference_vector() {
        let hexout = |b: &[u8]| b.iter().map(|x| format!("{x:02x}")).collect::<String>();
        // RFC 4231 test case 2: key "Jefe", data "what do ya want for nothing?"
        assert_eq!(
            hexout(&hmac_sha256(b"Jefe", b"what do ya want for nothing?")),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
    }

    #[test]
    fn signature_requires_prefix_and_matches() {
        let body = br#"{"a":1}"#;
        let mac = hmac_sha256(b"secret", body);
        let hex: String = mac.iter().map(|b| format!("{b:02x}")).collect();
        assert!(verify_signature(
            "secret",
            body,
            Some(&format!("sha256={hex}"))
        ));
        assert!(!verify_signature(
            "secret",
            body,
            Some(&format!("sha1={hex}"))
        ));
        assert!(!verify_signature(
            "wrong",
            body,
            Some(&format!("sha256={hex}"))
        ));
        assert!(!verify_signature("secret", body, None));
    }

    #[test]
    fn allowed_numbers_are_normalized_and_required() {
        assert!(AllowedNumbers::parse(None).is_err());
        let list = AllowedNumbers::parse(Some("+54 9 1112-3456")).unwrap();
        assert!(list.permits("54911123456"));
        assert!(!list.permits("54999999999"));
        assert!(AllowedNumbers::parse(Some("*")).unwrap().permits("1"));
    }

    #[test]
    fn webhook_parser_extracts_text_and_media_and_filters_allowed() {
        let body = br#"{
            "object":"whatsapp_business_account",
            "entry":[{"changes":[{"value":{"messages":[
                {"id":"m1","from":"54911123456","type":"text","text":{"body":"hola"}},
                {"id":"m2","from":"54911123456","type":"image","image":{"id":"media-1","mime_type":"image/png","caption":"foto"}},
                {"id":"m3","from":"99999999999","type":"text","text":{"body":"otro"}}
            ]}}]}]
        }"#;
        let allowed = AllowedNumbers::parse(Some("54911123456")).unwrap();
        let msgs = parse_webhook(body, &allowed);
        assert_eq!(msgs.len(), 2);
        assert_eq!(msgs[0].text, "hola");
        assert!(msgs[0].media.is_none());
        assert_eq!(msgs[1].text, "foto");
        let media = msgs[1].media.as_ref().unwrap();
        assert_eq!(media.id, "media-1");
        assert_eq!(media.mime, "image/png");
    }

    #[test]
    fn query_params_decode_percent_and_plus() {
        let p = query_params("hub.mode=subscribe&hub.verify_token=a%20b&hub.challenge=123+4");
        assert_eq!(p.get("hub.mode").map(String::as_str), Some("subscribe"));
        assert_eq!(p.get("hub.verify_token").map(String::as_str), Some("a b"));
        assert_eq!(p.get("hub.challenge").map(String::as_str), Some("123 4"));
    }

    #[test]
    fn prompt_cap_fits_mcd_line_budget() {
        let huge = "a\n\"".repeat(100_000);
        let capped = cap_prompt_for_mcd(huge);
        let encoded = serde_json::to_string(&capped).unwrap();
        assert!(encoded.len() <= MAX_MCD_LINE);
        assert!(capped.contains("truncado"));
    }

    #[test]
    fn session_names_and_text_splitting_are_safe() {
        let name = session_name_for_number("+54911123456");
        assert!(name.starts_with("wac-"));
        assert!(name.len() <= 64);
        assert!(
            name.chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
        );
        let text = "x".repeat(MAX_MESSAGE_CHARS + 3);
        let chunks = split_text(&text, MAX_MESSAGE_CHARS);
        assert_eq!(chunks.concat(), text);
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
                    let resp_body = r#"{"text":"nota transcrita"}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        resp_body.len(),
                        resp_body
                    );
                    sock.write_all(resp.as_bytes()).unwrap();
                } else {
                    assert!(head.starts_with("POST /v1/chat/completions HTTP/1.1"));
                    let req: Value = serde_json::from_slice(body).unwrap();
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
        let tls = build_tls().unwrap();
        let ds = DeepSeekConfig {
            base: format!("http://127.0.0.1:{port}"),
            api_key: "ds-key".into(),
            ocr_model: "deepseek-flash".into(),
        };
        let text = deepseek_asr(&tls, &ds, b"OggS-voice", "audio/ogg", "voice.ogg").unwrap();
        assert_eq!(text, "nota transcrita");
        let extracted = deepseek_ocr(&tls, &ds, b"\x89PNG\r\n\x1a\n", "image/png", "").unwrap();
        assert_eq!(extracted, "texto de la imagen");
        handle.join().unwrap();
    }
}
