//! `mcode-wa`: out-of-process WhatsApp Web adapter (`wa-rs`) speaking `mcd/1`.
//!
//! `wa-rs`/`tokio`/SQLite live only in this binary; `mcode-daemon` and
//! `mcode-core` stay dependency-clean. Inbound messages are downloaded and
//! bridged via `media.ingest` (`SCM_RIGHTS`) + `turn.send`; replies are sent
//! back as plain WhatsApp text messages.

use std::collections::{HashMap, HashSet, VecDeque};
use std::ffi::CString;
use std::io::{self, BufRead, Read, Seek, SeekFrom, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::mpsc as std_mpsc;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use mcode_core::model_caps::supports_mime;
use serde::Deserialize;
use serde_json::value::RawValue;
use serde_json::{Value, json};
use tokio::sync::{RwLock, mpsc};
use wa_rs::bot::Bot;
use wa_rs::store::SqliteStore;
use wa_rs::wa_rs_proto::whatsapp as wa;
use wa_rs::{Client, Jid};
use wa_rs_core::types::events::Event;
use wa_rs_tokio_transport::TokioWebSocketTransportFactory;
use wa_rs_ureq_http::UreqHttpClient;

const RPC_TIMEOUT: Duration = Duration::from_secs(20);
const MAX_MEDIA_BYTES: usize = 16 * 1024 * 1024;
const MAX_TEXT_FILE_BYTES: usize = 256 * 1024;
const MAX_MESSAGE_CHARS: usize = 4000;
const MAX_BACKLOG_AGE_S: i64 = 300;
const MAX_SEEN_IDS: usize = 1024;
const READ_POLL_MS: u64 = 50;
const MAX_MCD_LINE: usize = 64 * 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
enum AllowedJids {
    Anyone,
    List(Vec<String>),
}

impl AllowedJids {
    fn parse(raw: Option<&str>) -> Result<Self, String> {
        let s = raw.map(str::trim).unwrap_or("");
        if s.is_empty() {
            return Err(
                "WA_ALLOWED_JIDS is required (comma-separated numbers/JIDs, or explicit *)".into(),
            );
        }
        if s == "*" {
            return Ok(Self::Anyone);
        }
        let mut list = Vec::new();
        for part in s.split(',') {
            let part = normalize_jid_entry(part);
            if part.is_empty() {
                return Err("WA_ALLOWED_JIDS contains an empty entry".into());
            }
            list.push(part);
        }
        if list.is_empty() {
            return Err("WA_ALLOWED_JIDS has no valid entries".into());
        }
        Ok(Self::List(list))
    }

    fn permits(&self, candidates: &[String]) -> bool {
        match self {
            Self::Anyone => true,
            Self::List(entries) => entries.iter().any(|entry| {
                candidates.iter().any(|cand| {
                    let raw = cand.trim();
                    let raw = raw.strip_prefix('+').unwrap_or(raw);
                    let local = raw
                        .split('@')
                        .next()
                        .unwrap_or(raw)
                        .split(':')
                        .next()
                        .unwrap_or(raw);
                    entry == raw || entry == local
                })
            }),
        }
    }
}

fn normalize_jid_entry(raw: &str) -> String {
    let s = raw.trim();
    let s = s.strip_prefix('+').unwrap_or(s);
    if let Some((local, server)) = s.split_once('@') {
        let local = local.split(':').next().unwrap_or(local);
        format!("{local}@{server}")
    } else {
        s.split(':').next().unwrap_or(s).to_string()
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

#[derive(Clone)]
struct DeepSeekConfig {
    base: String,
    api_key: String,
    ocr_model: String,
}

struct Config {
    sock: PathBuf,
    db_path: PathBuf,
    allowed: AllowedJids,
    deepseek: Option<DeepSeekConfig>,
}

fn load_deepseek_config() -> Result<Option<DeepSeekConfig>, String> {
    let Some((base, api_key)) = resolve_provider_model() else {
        return Ok(None);
    };
    let base = base.trim().trim_end_matches('/').to_string();
    if !base.starts_with("http://") && !base.starts_with("https://") {
        return Err("provider base_url must start with http:// or https://".into());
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

fn load_config() -> Result<Config, String> {
    let allowed = AllowedJids::parse(std::env::var("WA_ALLOWED_JIDS").ok().as_deref())?;
    let db_path = match std::env::var("MCODE_WA_DB") {
        Ok(v) if !v.trim().is_empty() => PathBuf::from(v.trim()),
        _ => default_state_dir().join("wa").join("session.db"),
    };
    let deepseek = load_deepseek_config()?;
    Ok(Config {
        sock: default_sock_path(),
        db_path,
        allowed,
        deepseek,
    })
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

impl DeepSeekConfig {
    fn join_v1(&self, tail: &str) -> String {
        let prefix = self.base.trim_end_matches('/');
        let tail = tail.trim_start_matches('/');
        if prefix.ends_with("/v1") {
            format!("{prefix}/{tail}")
        } else {
            format!("{prefix}/v1/{tail}")
        }
    }

    fn post(&self, path: &str, content_type: &str, body: &[u8]) -> Result<(u16, Vec<u8>), String> {
        let auth = format!("Bearer {}", self.api_key);
        let resp = ureq::post(&self.join_v1(path))
            .header("Authorization", &auth)
            .header("Content-Type", content_type)
            .config()
            .http_status_as_error(false)
            .timeout_global(Some(Duration::from_secs(60)))
            .build()
            .send(body)
            .map_err(|e| format!("DeepSeek HTTP: {e}"))?;
        let status = resp.status().as_u16();
        let mut resp = resp;
        let raw = resp
            .body_mut()
            .read_to_vec()
            .map_err(|e| format!("DeepSeek body: {e}"))?;
        Ok((status, raw))
    }

    fn asr(&self, audio: &[u8], mime: &str, filename: &str) -> Result<String, String> {
        let boundary = "----mcodeWaBoundary7MA4YWxkTrZu0gW";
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
        let (status, raw) = self.post("tools/asr", &content_type, &body)?;
        if !(200..300).contains(&status) {
            let detail = String::from_utf8_lossy(&raw);
            let short: String = detail.chars().take(200).collect();
            return Err(format!("ASR DeepSeek HTTP {status}: {short}"));
        }
        #[derive(Deserialize)]
        struct AsrResp {
            text: Option<String>,
        }
        let parsed: AsrResp = serde_json::from_slice(&raw)
            .map_err(|_| "respuesta ASR DeepSeek inválida".to_string())?;
        parsed
            .text
            .ok_or_else(|| "respuesta ASR DeepSeek sin text".to_string())
    }

    fn ocr(&self, image: &[u8], mime: &str, caption: &str) -> Result<String, String> {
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
            "model": self.ocr_model,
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
        let (status, raw) = self.post("chat/completions", "application/json", &body)?;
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
}

fn ensure_private_parent(path: &Path) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| format!("mkdir {}: {e}", parent.display()))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700));
        }
    }
    Ok(())
}

#[derive(Debug, Clone)]
struct WaMedia {
    name: String,
    mime: String,
    bytes: Vec<u8>,
}

enum WaInbound {
    Message {
        from: String,
        text: String,
        media: Option<WaMedia>,
    },
}

struct Outbound {
    to: String,
    body: String,
}

enum DaemonCmd {
    Inbound {
        from: String,
        text: String,
        media: Option<WaMedia>,
    },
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
            "adapter": "whatsapp",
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

fn session_name_for_jid(jid: &str) -> String {
    let raw = jid.split('@').next().unwrap_or(jid);
    let mut slug = String::new();
    for ch in raw.chars() {
        if slug.len() >= 40 {
            break;
        }
        if ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | '-') {
            slug.push(ch);
        } else {
            slug.push('_');
        }
    }
    if slug.is_empty() {
        slug.push_str("chat");
    }
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for b in jid.bytes() {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    let name = format!("wa-{slug}-{hash:08x}");
    if name.len() > 64 {
        name.chars().take(64).collect()
    } else {
        name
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

fn parse_daemon_result<T: serde::de::DeserializeOwned>(raw: &RawValue) -> Result<T, ConnError> {
    serde_json::from_str(raw.get()).map_err(|e| ConnError::Protocol(format!("invalid result: {e}")))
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

fn model_supports_mime(conn: &mut Daemon, session: &str, mime: &str) -> Result<bool, ConnError> {
    match conn.call("model.get", &json!({"session": session}), RPC_TIMEOUT) {
        Ok(raw) => Ok(parse_daemon_result::<ModelGetRes>(&raw)
            .map(|m| supports_mime(&m.model, mime))
            .unwrap_or(true)),
        Err(ConnError::Disconnected) => Err(ConnError::Disconnected),
        Err(_) => Ok(true),
    }
}

fn ensure_session(conn: &mut Daemon, jid: &str) -> Result<(String, u64), ConnError> {
    let name = session_name_for_jid(jid);
    let opened = match conn.call("session.open", &json!({"name": name}), RPC_TIMEOUT) {
        Err(ConnError::Daemon { code, .. }) if code == "E_NOT_FOUND" => {
            conn.call("session.create", &json!({"name": name}), RPC_TIMEOUT)
        }
        other => other,
    }?;
    let res: SessionOpenRes = parse_daemon_result(&opened)?;
    Ok((name, res.session_id))
}

fn send_out(out_tx: &mpsc::UnboundedSender<Outbound>, to: &str, body: impl Into<String>) {
    let _ = out_tx.send(Outbound {
        to: to.to_string(),
        body: body.into(),
    });
}

struct InboundCtx<'a> {
    out_tx: &'a mpsc::UnboundedSender<Outbound>,
    deepseek: Option<&'a DeepSeekConfig>,
}

fn handle_daemon_cmd(
    conn: &mut Daemon,
    cmd: DaemonCmd,
    ctx: &InboundCtx<'_>,
    turn_owner: &mut HashMap<u64, String>,
    session_owner: &mut HashMap<u64, String>,
    permission_owner: &mut HashMap<u64, String>,
    active_turn: &mut HashMap<String, u64>,
) -> Result<(), ConnError> {
    let out_tx = ctx.out_tx;
    let deepseek = ctx.deepseek;
    let DaemonCmd::Inbound { from, text, media } = cmd;
    let mut text = text;
    let trimmed = text.trim();
    if media.is_none() && trimmed.starts_with('/') {
        let mut parts = trimmed.splitn(2, char::is_whitespace);
        let cmd = parts.next().unwrap_or("");
        let arg = parts.next().unwrap_or("").trim();
        match cmd {
            "/help" | "/start" => {
                send_out(
                    out_tx,
                    &from,
                    "Comandos:\n/allow <id> — permitir una vez\n/always <id> — permitir sesión\n/deny <id> — denegar\n/cancel — cancelar turno activo\nCualquier otro mensaje se envía como prompt.",
                );
                return Ok(());
            }
            "/allow" | "/always" | "/deny" => {
                let Ok(permission_id) = arg.parse::<u64>() else {
                    send_out(out_tx, &from, "Uso: /allow <id>, /always <id> o /deny <id>");
                    return Ok(());
                };
                if permission_owner.get(&permission_id) != Some(&from) {
                    send_out(out_tx, &from, "Permiso desconocido o de otro chat.");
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
                        send_out(
                            out_tx,
                            &from,
                            format!("Permiso {permission_id}: {decision}"),
                        );
                    }
                    Err(ConnError::Daemon { code, message }) => {
                        send_out(out_tx, &from, format!("Permiso falló: {code}: {message}"));
                    }
                    Err(e) => return Err(e),
                }
                return Ok(());
            }
            "/cancel" | "/abort" => {
                let name = session_name_for_jid(&from);
                let turn_id = active_turn.get(&from).copied();
                match conn.call(
                    "turn.cancel",
                    &json!({"session": name, "turn_id": turn_id}),
                    RPC_TIMEOUT,
                ) {
                    Ok(raw) => {
                        let res: TurnCancelRes = parse_daemon_result(&raw)?;
                        send_out(
                            out_tx,
                            &from,
                            if res.cancelled {
                                "⏹️ Turno cancelado."
                            } else {
                                "No hay turno activo."
                            },
                        );
                    }
                    Err(ConnError::Daemon { code, message }) => {
                        send_out(
                            out_tx,
                            &from,
                            format!("No se pudo cancelar: {code}: {message}"),
                        );
                    }
                    Err(e) => return Err(e),
                }
                return Ok(());
            }
            _ => {
                send_out(out_tx, &from, "Comando no reconocido. Usa /help.");
                return Ok(());
            }
        }
    }

    let (session_name, session_id) = ensure_session(conn, &from)?;
    session_owner.insert(session_id, from.clone());

    let mut media = media;
    if let Some(ds) = deepseek {
        if media
            .as_ref()
            .is_some_and(|m| m.mime.to_ascii_lowercase().starts_with("audio/"))
        {
            let m = media.take().expect("checked audio media");
            match ds.asr(&m.bytes, &m.mime, &m.name) {
                Ok(transcript) if !transcript.trim().is_empty() => {
                    text = combine_prompt(&transcript, &text);
                }
                Ok(_) => {
                    send_out(out_tx, &from, "❌ La transcripción quedó vacía.");
                    return Ok(());
                }
                Err(error) => {
                    send_out(out_tx, &from, format!("❌ Error de transcripción: {error}"));
                    return Ok(());
                }
            }
        }
        let is_image = media
            .as_ref()
            .is_some_and(|m| m.mime.to_ascii_lowercase().starts_with("image/"));
        if is_image {
            let mime = media.as_ref().map(|m| m.mime.clone()).unwrap_or_default();
            if !model_supports_mime(conn, &session_name, &mime)? {
                let m = media.take().expect("checked image media");
                match ds.ocr(&m.bytes, &m.mime, &text) {
                    Ok(extracted) => text = combine_prompt(&extracted, &text),
                    Err(error) => {
                        send_out(out_tx, &from, format!("❌ Error de OCR: {error}"));
                        return Ok(());
                    }
                }
            }
        }
    }
    let trimmed = text.trim();
    let mut media_ids: Vec<u64> = Vec::new();
    if let Some(media) = media {
        if media.bytes.len() > MAX_MEDIA_BYTES {
            send_out(out_tx, &from, "❌ El adjunto supera el límite de 16 MiB.");
            return Ok(());
        }
        let fd = match create_sealed_memfd("mcode-wa-media", &media.bytes) {
            Ok(fd) => fd,
            Err(e) => {
                send_out(
                    out_tx,
                    &from,
                    format!("❌ No se pudo preparar adjunto: {e}"),
                );
                return Ok(());
            }
        };
        let id = conn.next_id;
        conn.next_id = conn.next_id.saturating_add(1);
        let mut line = match serde_json::to_string(&json!({
            "id": id,
            "method": "media.ingest",
            "params": {"name": media.name},
        })) {
            Ok(line) => line,
            Err(e) => return Err(ConnError::Protocol(format!("encode media.ingest: {e}"))),
        };
        if line.len() + 1 > MAX_MCD_LINE {
            return Err(ConnError::Protocol(
                "media.ingest request exceeds line limit".into(),
            ));
        }
        line.push('\n');
        let sent = send_fd_with_bytes(conn.stream.as_raw_fd(), line.as_bytes(), fd.as_raw_fd());
        if sent <= 0 {
            return Err(ConnError::Disconnected);
        }
        if (sent as usize) < line.len() {
            conn.stream
                .write_all(&line.as_bytes()[sent as usize..])
                .map_err(|_| ConnError::Disconnected)?;
        }
        match conn.wait_response(id, RPC_TIMEOUT) {
            Ok(raw) => match parse_daemon_result::<MediaIngestRes>(&raw) {
                Ok(res) => media_ids.push(res.media_id),
                Err(e) => {
                    send_out(out_tx, &from, format!("❌ media.ingest inválido: {e:?}"));
                    return Ok(());
                }
            },
            Err(ConnError::Disconnected) => return Err(ConnError::Disconnected),
            Err(ConnError::Daemon { code, message }) => {
                send_out(
                    out_tx,
                    &from,
                    format!("❌ Adjunto rechazado: {code}: {message}"),
                );
                return Ok(());
            }
            Err(ConnError::Protocol(e)) => {
                send_out(out_tx, &from, format!("❌ media.ingest error: {e}"));
                return Ok(());
            }
            Err(ConnError::Timeout) => {
                send_out(out_tx, &from, "❌ media.ingest timeout.");
                return Ok(());
            }
        }
    }

    if trimmed.is_empty() && media_ids.is_empty() {
        return Ok(());
    }
    let text = cap_prompt_for_mcd(text);
    let params = if media_ids.is_empty() {
        json!({
            "name": session_name,
            "prompt": text,
        })
    } else {
        json!({
            "name": session_name,
            "prompt": text,
            "media_ids": media_ids,
        })
    };
    match conn.call("turn.send", &params, RPC_TIMEOUT) {
        Ok(raw) => {
            let acc: TurnAcceptedRes = parse_daemon_result(&raw)?;
            turn_owner.insert(acc.turn_id, from.clone());
            active_turn.insert(from, acc.turn_id);
            Ok(())
        }
        Err(ConnError::Daemon { code, message }) => {
            send_out(
                out_tx,
                &from,
                format!("❌ turn.send falló: {code}: {message}"),
            );
            Ok(())
        }
        Err(e) => Err(e),
    }
}

fn handle_daemon_event(
    ev: DaemonEvent,
    out_tx: &mpsc::UnboundedSender<Outbound>,
    turn_owner: &mut HashMap<u64, String>,
    turn_buf: &mut HashMap<u64, String>,
    session_owner: &HashMap<u64, String>,
    permission_owner: &mut HashMap<u64, String>,
    active_turn: &mut HashMap<String, u64>,
) {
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
                return;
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
                send_out(out_tx, &to, chunk);
            }
        }
        DaemonEvent::PermissionsPrompt {
            permission_id,
            session_id,
            tool,
            subject,
        } => {
            let Some(to) = session_owner.get(&session_id).cloned() else {
                return;
            };
            permission_owner.insert(permission_id, to.clone());
            let body = format!(
                "⚠️ Permiso requerido\nID: {permission_id}\nHerramienta: {tool}\nObjeto: {subject}\n\nResponde:\n/allow {permission_id} (una vez)\n/always {permission_id} (sesión)\n/deny {permission_id}"
            );
            send_out(out_tx, &to, body);
        }
    }
}

fn spawn_daemon_thread(
    sock: PathBuf,
    cmd_rx: std_mpsc::Receiver<DaemonCmd>,
    out_tx: mpsc::UnboundedSender<Outbound>,
    deepseek: Option<DeepSeekConfig>,
) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        let mut daemon: Option<Daemon> = None;
        let mut turn_owner: HashMap<u64, String> = HashMap::new();
        let mut turn_buf: HashMap<u64, String> = HashMap::new();
        let mut session_owner: HashMap<u64, String> = HashMap::new();
        let mut permission_owner: HashMap<u64, String> = HashMap::new();
        let mut active_turn: HashMap<String, u64> = HashMap::new();
        loop {
            if daemon.is_none() {
                while let Ok(DaemonCmd::Inbound { from, .. }) = cmd_rx.try_recv() {
                    send_out(&out_tx, &from, "❌ Daemon desconectado.");
                }
                match Daemon::connect(&sock) {
                    Ok(d) => {
                        eprintln!("[mcode-wa] daemon conectado");
                        daemon = Some(d);
                    }
                    Err(e) => {
                        eprintln!("[mcode-wa] daemon connect falló: {e}");
                        thread::sleep(Duration::from_millis(500));
                        continue;
                    }
                }
            }
            let mut drop_conn = false;
            while let Ok(cmd) = cmd_rx.try_recv() {
                let from = match &cmd {
                    DaemonCmd::Inbound { from, .. } => from.clone(),
                };
                let conn = daemon.as_mut().unwrap();
                let ctx = InboundCtx {
                    out_tx: &out_tx,
                    deepseek: deepseek.as_ref(),
                };
                match handle_daemon_cmd(
                    conn,
                    cmd,
                    &ctx,
                    &mut turn_owner,
                    &mut session_owner,
                    &mut permission_owner,
                    &mut active_turn,
                ) {
                    Ok(()) => {}
                    Err(ConnError::Disconnected) => {
                        send_out(&out_tx, &from, "❌ Daemon desconectado.");
                        drop_conn = true;
                        break;
                    }
                    Err(e) => {
                        send_out(&out_tx, &from, format!("❌ {}", rpc_err_text(&e)));
                    }
                }
            }
            if !drop_conn {
                let conn = daemon.as_mut().unwrap();
                if conn.feed().is_err() {
                    drop_conn = true;
                }
                if !drop_conn {
                    while let Some(ev) = conn.events.pop_front() {
                        handle_daemon_event(
                            ev,
                            &out_tx,
                            &mut turn_owner,
                            &mut turn_buf,
                            &session_owner,
                            &mut permission_owner,
                            &mut active_turn,
                        );
                    }
                }
            }
            if drop_conn {
                eprintln!("[mcode-wa] daemon desconectado; reintentando");
                daemon = None;
                turn_owner.clear();
                turn_buf.clear();
                session_owner.clear();
                permission_owner.clear();
                active_turn.clear();
                thread::sleep(Duration::from_millis(500));
            }
        }
    })
}

fn render_qr(code: &str, timeout_secs: u64) {
    eprintln!("[mcode-wa] QR de emparejamiento ({timeout_secs}s):");
    match qrcode::QrCode::new(code.as_bytes()) {
        Ok(qr) => {
            let rendered = qr
                .render::<qrcode::render::unicode::Dense1x2>()
                .quiet_zone(true)
                .build();
            eprintln!("{rendered}");
        }
        Err(e) => eprintln!("[mcode-wa] QR raw (error render {e}): {code}"),
    }
}

struct CappedSink {
    buf: Vec<u8>,
    pos: usize,
    max: usize,
}

impl CappedSink {
    fn new(max: usize) -> Self {
        Self {
            buf: Vec::new(),
            pos: 0,
            max,
        }
    }
}

impl Write for CappedSink {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let end = self.pos.saturating_add(data.len());
        if end > self.max {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "media exceeds size cap",
            ));
        }
        if end > self.buf.len() {
            self.buf.resize(end, 0);
        }
        self.buf[self.pos..end].copy_from_slice(data);
        self.pos = end;
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Seek for CappedSink {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        let next = match pos {
            SeekFrom::Start(n) => n as i128,
            SeekFrom::Current(n) => self.pos as i128 + n as i128,
            SeekFrom::End(n) => self.buf.len() as i128 + n as i128,
        };
        if next < 0 || next > self.max as i128 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "seek out of bounds",
            ));
        }
        self.pos = next as usize;
        Ok(self.pos as u64)
    }
}

async fn download_capped(
    client: &Client,
    downloadable: &dyn wa_rs::download::Downloadable,
) -> Option<Vec<u8>> {
    match client
        .download_to_writer(downloadable, CappedSink::new(MAX_MEDIA_BYTES))
        .await
    {
        Ok(sink) if sink.buf.len() <= MAX_MEDIA_BYTES => Some(sink.buf),
        _ => None,
    }
}

async fn download_media(
    client: &Arc<Client>,
    msg: &wa::Message,
) -> Option<(Option<String>, WaMedia)> {
    const MAX: u64 = MAX_MEDIA_BYTES as u64;
    if let Some(m) = &msg.image_message
        && m.file_length.unwrap_or(0) <= MAX
        && let Some(bytes) = download_capped(client, &**m).await
    {
        let mime = "image/jpeg".to_string();
        return Some((
            Some(mime.clone()),
            WaMedia {
                name: "image.jpg".into(),
                mime,
                bytes,
            },
        ));
    }
    if let Some(m) = &msg.audio_message
        && m.file_length.unwrap_or(0) <= MAX
        && let Some(bytes) = download_capped(client, &**m).await
    {
        let mime = m.mimetype.clone().unwrap_or_else(|| "audio/ogg".into());
        let ptt = m.ptt.unwrap_or(false);
        return Some((
            Some(mime.clone()),
            WaMedia {
                name: if ptt {
                    "voice.ogg".into()
                } else {
                    "audio.ogg".into()
                },
                mime,
                bytes,
            },
        ));
    }
    if let Some(m) = &msg.document_message
        && m.file_length.unwrap_or(0) <= MAX
        && let Some(bytes) = download_capped(client, &**m).await
    {
        let mime = m
            .mimetype
            .clone()
            .unwrap_or_else(|| "application/octet-stream".into());
        let name = m.file_name.clone().unwrap_or_else(|| "document.bin".into());
        return Some((Some(mime.clone()), WaMedia { name, mime, bytes }));
    }
    None
}

async fn send_whatsapp(client_slot: &Arc<RwLock<Option<Arc<Client>>>>, out: Outbound) {
    let client = client_slot.read().await.clone();
    let Some(client) = client else {
        eprintln!("[mcode-wa] sin conexión WhatsApp; respuesta descartada");
        return;
    };
    let jid: Jid = out
        .to
        .parse()
        .unwrap_or_else(|_| Jid::new(&out.to, "s.whatsapp.net"));
    for chunk in split_text(&out.body, MAX_MESSAGE_CHARS) {
        let msg = wa::Message {
            conversation: Some(chunk),
            ..Default::default()
        };
        match client.send_message(jid.clone(), msg).await {
            Ok(_) => {}
            Err(e) => {
                eprintln!("[mcode-wa] error enviando respuesta: {e}");
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

async fn run_wa(cfg: Config) -> Result<(), String> {
    ensure_private_parent(&cfg.db_path)?;
    let db_url = cfg
        .db_path
        .to_str()
        .ok_or_else(|| "MCODE_WA_DB is not valid UTF-8".to_string())?;
    let backend = Arc::new(
        SqliteStore::new(db_url)
            .await
            .map_err(|e| format!("abriendo SqliteStore: {e}"))?,
    );
    let client_slot: Arc<RwLock<Option<Arc<Client>>>> = Arc::new(RwLock::new(None));
    let (wa_tx, mut wa_rx) = mpsc::unbounded_channel::<WaInbound>();
    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<Outbound>();
    let (cmd_tx, cmd_rx) = std_mpsc::channel::<DaemonCmd>();
    let _daemon_thread = spawn_daemon_thread(
        cfg.sock.clone(),
        cmd_rx,
        out_tx.clone(),
        cfg.deepseek.clone(),
    );
    drop(out_tx);
    let allowed = cfg.allowed.clone();
    let handler_slot = Arc::clone(&client_slot);
    let handler_tx = wa_tx.clone();
    let seen: Arc<Mutex<HashSet<String>>> = Arc::new(Mutex::new(HashSet::new()));
    let mut bot = Bot::builder()
        .with_backend(backend)
        .with_transport_factory(TokioWebSocketTransportFactory::new())
        .with_http_client(UreqHttpClient::new())
        .on_event(move |event, client| {
            let slot = Arc::clone(&handler_slot);
            let tx = handler_tx.clone();
            let allowed = allowed.clone();
            let seen = Arc::clone(&seen);
            async move {
                *slot.write().await = Some(client.clone());
                match event {
                    Event::PairingQrCode { code, timeout } => {
                        render_qr(&code, timeout.as_secs());
                    }
                    Event::Connected(_) => eprintln!("[mcode-wa] WhatsApp conectado"),
                    Event::Message(msg, info) => {
                        if info.source.is_from_me || info.source.is_group {
                            return;
                        }
                        let sender = info.source.sender.to_non_ad().to_string();
                        let sender_alt = info
                            .source
                            .sender_alt
                            .as_ref()
                            .map(|j| j.to_non_ad().to_string());
                        let chat = info.source.chat.to_non_ad().to_string();
                        let chat_pn = if chat.ends_with("@lid") {
                            client
                                .get_phone_number_from_lid(&chat)
                                .await
                                .map(|pn| format!("{pn}@s.whatsapp.net"))
                        } else {
                            None
                        };
                        let mut candidates = vec![sender.clone(), chat.clone()];
                        if let Some(alt) = sender_alt {
                            candidates.push(alt);
                        }
                        if let Some(pn) = &chat_pn {
                            candidates.push(pn.clone());
                        }
                        if !allowed.permits(&candidates) {
                            return;
                        }
                        // Prefer the cached PN JID for replies when WhatsApp addressed
                        // the chat by its hidden LID; fall back to the original LID.
                        let reply_to = chat_pn.unwrap_or(chat);
                        let age = chrono::Utc::now()
                            .signed_duration_since(info.timestamp)
                            .num_seconds();
                        if age > MAX_BACKLOG_AGE_S {
                            eprintln!("[mcode-wa] mensaje antiguo ignorado ({age}s)");
                            return;
                        }
                        let msg_id = info.id.to_string();
                        {
                            let mut guard = seen.lock().unwrap_or_else(|e| e.into_inner());
                            if guard.contains(&msg_id) {
                                return;
                            }
                            if guard.len() >= MAX_SEEN_IDS {
                                let first = guard.iter().next().cloned();
                                if let Some(id) = first {
                                    guard.remove(&id);
                                }
                            }
                            guard.insert(msg_id);
                        }
                        let raw_text = msg
                            .conversation
                            .clone()
                            .or_else(|| {
                                msg.extended_text_message
                                    .as_ref()
                                    .and_then(|e| e.text.clone())
                            })
                            .or_else(|| msg.image_message.as_ref().and_then(|m| m.caption.clone()))
                            .or_else(|| msg.video_message.as_ref().and_then(|m| m.caption.clone()))
                            .or_else(|| {
                                msg.document_message
                                    .as_ref()
                                    .and_then(|m| m.caption.clone())
                            })
                            .unwrap_or_default();
                        let mut text = raw_text;
                        let (mime, media) = match download_media(&client, &msg).await {
                            Some((mime, media)) => (mime, Some(media)),
                            None => (None, None),
                        };
                        let media = if let Some(media) = media {
                            if is_text_file(mime.as_deref().unwrap_or(""), &media.name) {
                                if media.bytes.len() <= MAX_TEXT_FILE_BYTES
                                    && let Ok(content) = std::str::from_utf8(&media.bytes)
                                {
                                    let mut prompt = format!(
                                        "--- Content of {} ---\n{}\n--- End of file ---",
                                        media.name, content
                                    );
                                    if !text.trim().is_empty() {
                                        prompt.push_str("\n\n");
                                        prompt.push_str(text.trim());
                                    }
                                    text = prompt;
                                    None
                                } else {
                                    Some(media)
                                }
                            } else {
                                Some(media)
                            }
                        } else {
                            None
                        };
                        if text.trim().is_empty() && media.is_none() {
                            return;
                        }
                        let _ = tx.send(WaInbound::Message {
                            from: reply_to,
                            text,
                            media,
                        });
                    }
                    _ => {}
                }
            }
        })
        .build()
        .await
        .map_err(|e| format!("build bot: {e}"))?;
    let _handle = bot.run().await.map_err(|e| format!("run bot: {e}"))?;
    drop(wa_tx);
    loop {
        tokio::select! {
            Some(item) = wa_rx.recv() => {
                match item {
                    WaInbound::Message { from, text, media } => {
                        let _ = cmd_tx.send(DaemonCmd::Inbound { from, text, media });
                    }
                }
            }
            Some(out) = out_rx.recv() => {
                send_whatsapp(&client_slot, out).await;
            }
            else => break,
        }
    }
    Ok(())
}

async fn run_mock_stdio(cfg: Config) -> Result<(), String> {
    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<Outbound>();
    let (cmd_tx, cmd_rx) = std_mpsc::channel::<DaemonCmd>();
    let _daemon_thread = spawn_daemon_thread(cfg.sock, cmd_rx, out_tx, cfg.deepseek);
    let (in_tx, mut in_rx) = mpsc::unbounded_channel::<DaemonCmd>();
    std::thread::spawn(move || {
        let stdin = io::stdin();
        for line in stdin.lock().lines() {
            let Ok(line) = line else { break };
            let Ok(v) = serde_json::from_str::<Value>(&line) else {
                continue;
            };
            let Some(from) = v["from"].as_str() else {
                continue;
            };
            let text = v["text"].as_str().unwrap_or("").to_string();
            let media = v["media_path"].as_str().and_then(|p| {
                let bytes = std::fs::read(p).ok()?;
                let name = Path::new(p)
                    .file_name()
                    .and_then(|n| n.to_str())
                    .unwrap_or("attachment.bin")
                    .to_string();
                let mime = match Path::new(p)
                    .extension()
                    .and_then(|e| e.to_str())
                    .unwrap_or("")
                    .to_ascii_lowercase()
                    .as_str()
                {
                    "png" => "image/png",
                    "jpg" | "jpeg" => "image/jpeg",
                    "webp" => "image/webp",
                    "gif" => "image/gif",
                    "ogg" | "oga" | "opus" => "audio/ogg",
                    "wav" => "audio/wav",
                    "mp3" => "audio/mpeg",
                    "m4a" => "audio/mp4",
                    "flac" => "audio/flac",
                    "pdf" => "application/pdf",
                    "txt" | "md" => "text/plain",
                    _ => "application/octet-stream",
                };
                Some(WaMedia {
                    name,
                    mime: mime.to_string(),
                    bytes,
                })
            });
            if in_tx
                .send(DaemonCmd::Inbound {
                    from: from.to_string(),
                    text,
                    media,
                })
                .is_err()
            {
                break;
            }
        }
    });
    loop {
        tokio::select! {
            Some(cmd) = in_rx.recv() => {
                if cmd_tx.send(cmd).is_err() { break; }
            }
            Some(out) = out_rx.recv() => {
                println!("{}", json!({"to": out.to, "body": out.body}));
                let _ = io::stdout().flush();
            }
            else => break,
        }
    }
    Ok(())
}

fn main() {
    let cfg = match load_config() {
        Ok(cfg) => cfg,
        Err(e) => {
            eprintln!("mcode-wa: {e}");
            std::process::exit(1);
        }
    };
    let mock = std::env::args().any(|a| a == "--mock-stdio");
    let rt = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("mcode-wa: runtime: {e}");
            std::process::exit(1);
        }
    };
    let result = if mock {
        rt.block_on(run_mock_stdio(cfg))
    } else {
        rt.block_on(run_wa(cfg))
    };
    if let Err(e) = result {
        eprintln!("mcode-wa: {e}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allowed_jids_requires_explicit_allowlist_and_matches_normalized() {
        assert!(AllowedJids::parse(None).is_err());
        assert!(AllowedJids::parse(Some("")).is_err());
        let list = AllowedJids::parse(Some("+5491112345678, 123@lid")).unwrap();
        assert!(list.permits(&["5491112345678@s.whatsapp.net".into()]));
        assert!(list.permits(&["123@lid".into()]));
        assert!(!list.permits(&["999@s.whatsapp.net".into()]));
        assert!(
            AllowedJids::parse(Some("*"))
                .unwrap()
                .permits(&["x".into()])
        );
    }

    #[test]
    fn session_names_are_valid_and_deterministic() {
        let a = session_name_for_jid("5491112345678@s.whatsapp.net");
        let b = session_name_for_jid("5491112345678@s.whatsapp.net");
        assert_eq!(a, b);
        assert!(a.starts_with("wa-"));
        assert!(a.len() <= 64);
        assert!(
            a.chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
        );
        assert_ne!(a, session_name_for_jid("123@lid"));
    }

    #[test]
    fn split_text_preserves_all_characters_and_limits_chunks() {
        let text = "a".repeat(MAX_MESSAGE_CHARS) + "ñ😀fin";
        let chunks = split_text(&text, MAX_MESSAGE_CHARS);
        assert_eq!(chunks.concat(), text);
        assert!(
            chunks
                .iter()
                .all(|c| c.chars().count() <= MAX_MESSAGE_CHARS)
        );
        assert!(split_text("", MAX_MESSAGE_CHARS).is_empty());
    }

    #[test]
    fn sealed_memfd_holds_payload_and_rejects_writes() {
        let payload = b"\x89PNG\r\n\x1a\npayload";
        let fd = create_sealed_memfd("mcode-wa-test", payload).unwrap();
        // SAFETY: fd is an open memfd; F_GET_SEALS has no preconditions.
        let seals = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_GET_SEALS) };
        let expected =
            libc::F_SEAL_WRITE | libc::F_SEAL_SHRINK | libc::F_SEAL_GROW | libc::F_SEAL_SEAL;
        assert_eq!(seals & expected, expected);
        let mut f = std::fs::File::from(fd);
        let mut got = Vec::new();
        f.read_to_end(&mut got).unwrap();
        assert_eq!(got, payload);
        let err = f.write_all(b"x").unwrap_err();
        assert_eq!(err.raw_os_error(), Some(libc::EPERM));
    }

    #[test]
    fn capped_sink_enforces_limit_and_rewind_keeps_data() {
        let mut sink = CappedSink::new(4);
        assert!(sink.write_all(b"abcd").is_ok());
        assert!(sink.write_all(b"e").is_err());
        assert_eq!(sink.seek(SeekFrom::Start(0)).unwrap(), 0);
        assert_eq!(sink.buf, b"abcd");
        assert_eq!(sink.seek(SeekFrom::End(0)).unwrap(), 4);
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
    fn text_file_detection_by_mime_and_extension() {
        assert!(is_text_file("text/plain", "a.bin"));
        assert!(is_text_file("application/octet-stream", "notes.md"));
        assert!(!is_text_file("application/pdf", "doc.pdf"));
        assert!(!is_text_file("image/png", "pic.png"));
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
                    .find_map(|l| {
                        let (name, value) = l.split_once(':')?;
                        if name.trim().eq_ignore_ascii_case("content-length") {
                            value.trim().parse::<usize>().ok()
                        } else {
                            None
                        }
                    })
                    .unwrap_or(0);
                while buf.len() < head_end + 4 + content_length {
                    let n = sock.read(&mut tmp).unwrap();
                    buf.extend_from_slice(&tmp[..n]);
                }
                let body = &buf[head_end + 4..head_end + 4 + content_length];
                assert!(
                    head.to_ascii_lowercase()
                        .contains("authorization: bearer ds-key"),
                    "{head}"
                );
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
        let ds = DeepSeekConfig {
            base: format!("http://127.0.0.1:{port}"),
            api_key: "ds-key".into(),
            ocr_model: "deepseek-flash".into(),
        };
        let text = ds.asr(b"OggS-voice", "audio/ogg", "voice.ogg").unwrap();
        assert_eq!(text, "nota transcrita");
        let extracted = ds.ocr(b"\x89PNG\r\n\x1a\n", "image/png", "").unwrap();
        assert_eq!(extracted, "texto de la imagen");
        handle.join().unwrap();
    }
}
