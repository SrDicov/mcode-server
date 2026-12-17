//! `mcode-tg-user`: Telegram userbot (MTProto) adapter for `mcd/1` using grammers.
//!
//! Text-only baseline. Runs as a separate process so `grammers`/tokio/libsql never
//! enter `mcode-daemon` or `mcode-core`. Login is interactive on first run (phone code
//! and optional 2FA password) and persists in a SQLite session file; afterwards runit
//! can supervise it like any other adapter.

use std::collections::{HashMap, VecDeque};
use std::io::{self, BufRead, Write};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::mpsc as std_mpsc;
use std::thread;
use std::time::{Duration, Instant};

use grammers_client::update::Update;
use grammers_client::{Client, SignInError};
use grammers_mtsender::{SenderPool, UpdatesConfiguration};
use grammers_session::storages::SqliteSession;
use grammers_session::types::{PeerId, PeerKind, PeerRef};
use serde::Deserialize;
use serde_json::value::RawValue;
use serde_json::{Value, json};
use tokio::sync::mpsc;

const RPC_TIMEOUT: Duration = Duration::from_secs(20);
const MAX_MESSAGE_CHARS: usize = 4000;
const READ_POLL_MS: u64 = 50;
const MAX_MCD_LINE: usize = 64 * 1024;

// libsql's bundled SQLite calls this compiler builtin; musl static links here
// omit libgcc, so provide the two-instruction equivalent directly.
#[cfg(target_env = "musl")]
#[unsafe(no_mangle)]
extern "C" fn __popcountdi2(x: u64) -> i32 {
    x.count_ones() as i32
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum AllowedPeers {
    Anyone,
    List(Vec<i64>),
}

impl AllowedPeers {
    fn parse(raw: Option<&str>) -> Result<Self, String> {
        let s = raw.map(str::trim).unwrap_or("");
        if s.is_empty() {
            return Err(
                "TG_USER_ALLOWED_PEERS is required (comma-separated Telegram user ids, or explicit *)"
                    .into(),
            );
        }
        if s == "*" {
            return Ok(Self::Anyone);
        }
        let mut list = Vec::new();
        for part in s.split(',') {
            let clean = part.trim().trim_start_matches('+');
            let id = clean
                .parse::<i64>()
                .map_err(|_| format!("TG_USER_ALLOWED_PEERS entry {part:?} is not an integer"))?;
            list.push(id);
        }
        if list.is_empty() {
            return Err("TG_USER_ALLOWED_PEERS has no valid entries".into());
        }
        Ok(Self::List(list))
    }

    fn permits(&self, peer_id: i64) -> bool {
        match self {
            Self::Anyone => true,
            Self::List(list) => list.contains(&peer_id),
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

fn default_session_path() -> PathBuf {
    if let Ok(v) = std::env::var("TG_USER_SESSION")
        && !v.trim().is_empty()
    {
        return PathBuf::from(v.trim());
    }
    let state = std::env::var("MCODE_STATE_DIR")
        .ok()
        .filter(|v| !v.trim().is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            let home = std::env::var("HOME").unwrap_or_else(|_| ".".into());
            PathBuf::from(home).join(".mcode")
        });
    state.join("tg-user").join("session.db")
}

struct Config {
    sock: PathBuf,
    allowed: AllowedPeers,
    session_path: PathBuf,
}

fn load_config() -> Result<Config, String> {
    let allowed = AllowedPeers::parse(std::env::var("TG_USER_ALLOWED_PEERS").ok().as_deref())?;
    Ok(Config {
        sock: default_sock_path(),
        allowed,
        session_path: default_session_path(),
    })
}

enum DaemonCmd {
    Inbound { from: String, text: String },
}

struct Outbound {
    to: String,
    body: String,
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
    stream: std::os::unix::net::UnixStream,
    buf: Vec<u8>,
    next_id: u64,
    responses: VecDeque<RespLine>,
    events: VecDeque<DaemonEvent>,
}

impl Daemon {
    fn connect(sock: &std::path::Path) -> Result<Self, String> {
        let stream =
            std::os::unix::net::UnixStream::connect(sock).map_err(|e| format!("connect: {e}"))?;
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
            "adapter": "telegram-user",
            "prompt_timeout_s": 300,
            "caps": {
                "supports_edit": false,
                "edit_rate_hz": 1,
                "max_message_size": 4096,
                "size_unit": "utf16",
                "media_in": ["text"],
                "media_out": ["text"],
                "supports_interactive_prompt": true,
            }
        });
        d.call("hello", &hello, RPC_TIMEOUT)
            .map_err(|e| format!("hello: {}", rpc_err_text(&e)))?;
        Ok(d)
    }

    fn write_request(&mut self, id: u64, method: &str, params: &Value) -> Result<(), ConnError> {
        use std::io::Write;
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
        self.stream
            .write_all(line.as_bytes())
            .map_err(|_| ConnError::Disconnected)?;
        self.stream.flush().map_err(|_| ConnError::Disconnected)
    }

    fn feed(&mut self) -> Result<(), ConnError> {
        use std::io::Read;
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

    fn call(
        &mut self,
        method: &str,
        params: &Value,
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
            self.feed()?;
            if let Some(response) = self.take_response(id) {
                return response;
            }
            if Instant::now() >= deadline {
                return Err(ConnError::Timeout);
            }
        }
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

fn session_name_for_peer(peer: &str) -> String {
    let raw = peer.trim_start_matches('-');
    let sanitized: String = raw
        .chars()
        .take(40)
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
        .collect();
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for b in peer.bytes() {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("tgu-{sanitized}-{hash:08x}")
}

fn split_text(text: &str, max_utf16: usize) -> Vec<String> {
    if text.is_empty() {
        return Vec::new();
    }
    let mut out = Vec::new();
    let mut current = String::new();
    let mut units = 0usize;
    for ch in text.chars() {
        let width = ch.len_utf16();
        if units + width > max_utf16 && !current.is_empty() {
            out.push(std::mem::take(&mut current));
            units = 0;
        }
        current.push(ch);
        units += width;
    }
    if !current.is_empty() {
        out.push(current);
    }
    out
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
struct TurnCancelRes {
    cancelled: bool,
}

fn parse_result<T: serde::de::DeserializeOwned>(raw: &RawValue) -> Result<T, ConnError> {
    serde_json::from_str(raw.get()).map_err(|e| ConnError::Protocol(format!("invalid result: {e}")))
}

fn ensure_session(conn: &mut Daemon, peer: &str) -> Result<(String, u64), ConnError> {
    let name = session_name_for_peer(peer);
    let opened = match conn.call("session.open", &json!({"name": name}), RPC_TIMEOUT) {
        Err(ConnError::Daemon { code, .. }) if code == "E_NOT_FOUND" => {
            conn.call("session.create", &json!({"name": name}), RPC_TIMEOUT)
        }
        other => other,
    }?;
    let res: SessionOpenRes = parse_result(&opened)?;
    Ok((name, res.session_id))
}

fn send_out(out_tx: &mpsc::UnboundedSender<Outbound>, to: &str, body: impl Into<String>) {
    let _ = out_tx.send(Outbound {
        to: to.to_string(),
        body: body.into(),
    });
}

#[allow(clippy::too_many_arguments)]
fn handle_inbound(
    conn: &mut Daemon,
    from: String,
    text: String,
    out_tx: &mpsc::UnboundedSender<Outbound>,
    turn_owner: &mut HashMap<u64, String>,
    session_owner: &mut HashMap<u64, String>,
    permission_owner: &mut HashMap<u64, String>,
    active_turn: &mut HashMap<String, u64>,
) -> Result<(), ConnError> {
    let trimmed = text.trim();
    if trimmed.starts_with('/') {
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
                let name = session_name_for_peer(&from);
                let turn_id = active_turn.get(&from).copied();
                match conn.call(
                    "turn.cancel",
                    &json!({"session": name, "turn_id": turn_id}),
                    RPC_TIMEOUT,
                ) {
                    Ok(raw) => {
                        let res: TurnCancelRes = parse_result(&raw)?;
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
    if trimmed.is_empty() {
        return Ok(());
    }
    let (session_name, session_id) = ensure_session(conn, &from)?;
    session_owner.insert(session_id, from.clone());
    match conn.call(
        "turn.send",
        &json!({"name": session_name, "prompt": text}),
        RPC_TIMEOUT,
    ) {
        Ok(raw) => {
            let acc: TurnAcceptedRes = parse_result(&raw)?;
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

fn drain_events(
    conn: &mut Daemon,
    out_tx: &mpsc::UnboundedSender<Outbound>,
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
                    continue;
                };
                permission_owner.insert(permission_id, to.clone());
                let body = format!(
                    "⚠️ Permiso requerido\nID: {permission_id}\nHerramienta: {tool}\nObjeto: {subject}\n\nResponde:\n/allow {permission_id} (una vez)\n/always {permission_id} (sesión)\n/deny {permission_id}"
                );
                send_out(out_tx, &to, body);
            }
        }
    }
}

fn spawn_daemon_thread(
    sock: PathBuf,
    cmd_rx: std_mpsc::Receiver<DaemonCmd>,
    out_tx: mpsc::UnboundedSender<Outbound>,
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
                        eprintln!("[mcode-tg-user] daemon conectado");
                        daemon = Some(d);
                    }
                    Err(e) => {
                        eprintln!("[mcode-tg-user] daemon connect falló: {e}");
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
                        conn,
                        &out_tx,
                        &mut turn_owner,
                        &mut turn_buf,
                        &session_owner,
                        &mut permission_owner,
                        &mut active_turn,
                    );
                }
            }
            if drop_conn {
                eprintln!("[mcode-tg-user] daemon desconectado; reintentando");
                daemon = None;
                turn_owner.clear();
                turn_buf.clear();
                session_owner.clear();
                permission_owner.clear();
                active_turn.clear();
                thread::sleep(Duration::from_millis(500));
                continue;
            }
            let cmd = match cmd_rx.recv_timeout(Duration::from_millis(READ_POLL_MS)) {
                Ok(cmd) => Some(cmd),
                Err(std_mpsc::RecvTimeoutError::Timeout) => None,
                Err(std_mpsc::RecvTimeoutError::Disconnected) => break,
            };
            if let Some(DaemonCmd::Inbound { from, text }) = cmd {
                let outcome = {
                    let conn = daemon.as_mut().unwrap();
                    handle_inbound(
                        conn,
                        from.clone(),
                        text,
                        &out_tx,
                        &mut turn_owner,
                        &mut session_owner,
                        &mut permission_owner,
                        &mut active_turn,
                    )
                };
                match outcome {
                    Ok(()) => {}
                    Err(ConnError::Disconnected) => {
                        send_out(&out_tx, &from, "❌ Daemon desconectado.");
                        daemon = None;
                        turn_owner.clear();
                        turn_buf.clear();
                        session_owner.clear();
                        permission_owner.clear();
                        active_turn.clear();
                    }
                    Err(e) => {
                        send_out(&out_tx, &from, format!("❌ {}", rpc_err_text(&e)));
                    }
                }
            }
        }
    })
}

fn read_line_blocking(prompt: &str) -> Result<String, String> {
    eprint!("{prompt}");
    let _ = io::stderr().flush();
    let mut line = String::new();
    io::stdin()
        .lock()
        .read_line(&mut line)
        .map_err(|e| format!("stdin: {e}"))?;
    Ok(line.trim().to_string())
}

async fn login(client: &Client, api_hash: &str) -> Result<(), String> {
    if client
        .is_authorized()
        .await
        .map_err(|e| format!("is_authorized: {e}"))?
    {
        return Ok(());
    }
    let phone = std::env::var("TG_USER_PHONE")
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| {
            read_line_blocking("Teléfono (formato internacional): ").unwrap_or_default()
        });
    if phone.is_empty() {
        return Err("TG_USER_PHONE is required for first login".into());
    }
    let token = client
        .request_login_code(&phone, api_hash)
        .await
        .map_err(|e| format!("request_login_code: {e}"))?;
    let code = std::env::var("TG_USER_LOGIN_CODE")
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| read_line_blocking("Código de login: ").unwrap_or_default());
    if code.is_empty() {
        return Err("login code is empty".into());
    }
    match client.sign_in(&token, &code).await {
        Ok(_) => Ok(()),
        Err(SignInError::PasswordRequired(password_token)) => {
            let password = std::env::var("TG_USER_PASSWORD")
                .ok()
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
                .ok_or_else(|| "2FA password required (set TG_USER_PASSWORD)".to_string())?;
            client
                .check_password(password_token, password)
                .await
                .map_err(|e| format!("check_password: {e}"))?;
            Ok(())
        }
        Err(e) => Err(format!("sign_in: {e}")),
    }
}

async fn run_mock(cfg: Config) -> Result<(), String> {
    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<Outbound>();
    let (cmd_tx, cmd_rx) = std_mpsc::channel::<DaemonCmd>();
    let _worker = spawn_daemon_thread(cfg.sock, cmd_rx, out_tx);
    let (in_tx, mut in_rx) = mpsc::unbounded_channel::<DaemonCmd>();
    thread::spawn(move || {
        for line in io::stdin().lock().lines() {
            let Ok(line) = line else { break };
            let Ok(v) = serde_json::from_str::<Value>(&line) else {
                continue;
            };
            let Some(from) = v["from"].as_str() else {
                continue;
            };
            let text = v["text"].as_str().unwrap_or("").to_string();
            if in_tx
                .send(DaemonCmd::Inbound {
                    from: from.to_string(),
                    text,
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

async fn run_real(cfg: Config) -> Result<(), String> {
    let api_id: i32 = std::env::var("TG_USER_API_ID")
        .map_err(|_| "TG_USER_API_ID is required".to_string())?
        .trim()
        .parse()
        .map_err(|_| "TG_USER_API_ID must be an integer".to_string())?;
    let api_hash = std::env::var("TG_USER_API_HASH")
        .map_err(|_| "TG_USER_API_HASH is required".to_string())?
        .trim()
        .to_string();
    if api_hash.is_empty() {
        return Err("TG_USER_API_HASH is empty".into());
    }
    if let Some(parent) = cfg.session_path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| format!("mkdir session: {e}"))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700));
        }
    }
    let session = Arc::new(
        SqliteSession::open(&cfg.session_path)
            .await
            .map_err(|e| format!("open session: {e}"))?,
    );
    let SenderPool {
        runner,
        updates,
        handle,
    } = SenderPool::new(Arc::clone(&session), api_id);
    let client = Client::new(handle.clone());
    let _pool_task = tokio::spawn(runner.run());
    login(&client, &api_hash).await?;
    eprintln!("[mcode-tg-user] autorizado; esperando mensajes");

    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<Outbound>();
    let (cmd_tx, cmd_rx) = std_mpsc::channel::<DaemonCmd>();
    let _worker = spawn_daemon_thread(cfg.sock, cmd_rx, out_tx);
    let mut updates = client
        .stream_updates(updates, UpdatesConfiguration { catch_up: false })
        .await
        .map_err(|e| format!("stream_updates: {e}"))?;
    let allowed = cfg.allowed;
    let mut peers: HashMap<String, PeerRef> = HashMap::new();
    loop {
        tokio::select! {
            res = updates.next() => {
                let update = res.map_err(|e| format!("updates.next: {e}"))?;
                if let Update::NewMessage(message) = update
                    && !message.outgoing()
                {
                    let peer_id = message.peer_id();
                    if !matches!(peer_id.kind(), PeerKind::User) {
                        continue;
                    }
                    let raw_id = peer_id.bare_id().unwrap_or(0);
                    if raw_id <= 0 {
                        continue;
                    }
                    if !allowed.permits(raw_id) {
                        continue;
                    }
                    let text = message.text().trim().to_string();
                    if text.is_empty() {
                        continue;
                    }
                    let from = peer_id.to_string();
                    if let Ok(Some(peer_ref)) = message.peer_ref().await {
                        peers.insert(from.clone(), peer_ref);
                    }
                    let _ = cmd_tx.send(DaemonCmd::Inbound { from, text });
                }
            }
            Some(out) = out_rx.recv() => {
                let peer = peers.get(&out.to).copied().or_else(|| {
                    out.to.parse::<i64>().ok()
                        .and_then(PeerId::from_bot_api_dialog_id)
                        .map(PeerId::to_ambient_ref)
                });
                let Some(peer) = peer else {
                    eprintln!("[mcode-tg-user] peer desconocido {}", out.to);
                    continue;
                };
                for chunk in split_text(&out.body, MAX_MESSAGE_CHARS) {
                    if let Err(e) = client.send_message(peer, chunk.as_str()).await {
                        eprintln!("[mcode-tg-user] send_message: {e}");
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(300)).await;
                }
            }
        }
    }
}

async fn run(cfg: Config) -> Result<(), String> {
    if std::env::args().any(|a| a == "--mock-stdio") {
        run_mock(cfg).await
    } else {
        run_real(cfg).await
    }
}

fn main() {
    let cfg = match load_config() {
        Ok(cfg) => cfg,
        Err(e) => {
            eprintln!("mcode-tg-user: {e}");
            std::process::exit(1);
        }
    };
    let rt = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("mcode-tg-user: runtime: {e}");
            std::process::exit(1);
        }
    };
    if let Err(e) = rt.block_on(run(cfg)) {
        eprintln!("mcode-tg-user: {e}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allowed_peers_requires_explicit_list() {
        assert!(AllowedPeers::parse(None).is_err());
        assert!(AllowedPeers::parse(Some("")).is_err());
        assert!(AllowedPeers::parse(Some("123,abc")).is_err());
        let list = AllowedPeers::parse(Some("123, 456")).unwrap();
        assert!(list.permits(123));
        assert!(list.permits(456));
        assert!(!list.permits(789));
        assert!(AllowedPeers::parse(Some("*")).unwrap().permits(1));
    }

    #[test]
    fn session_name_and_split_text_are_safe() {
        let name = session_name_for_peer("123456789");
        assert!(name.starts_with("tgu-"));
        assert!(name.len() <= 64);
        assert!(
            name.chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
        );
        let text = format!("{}😀fin", "a".repeat(MAX_MESSAGE_CHARS + 5));
        let chunks = split_text(&text, MAX_MESSAGE_CHARS);
        assert_eq!(chunks.concat(), text);
        assert!(
            chunks
                .iter()
                .all(|c| c.encode_utf16().count() <= MAX_MESSAGE_CHARS)
        );
    }
}
