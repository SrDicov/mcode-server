//! `mcode-acp`: ACP (Agent Client Protocol) stdio JSON-RPC server over `mcd/1`.
//!
//! One ACP process bridges ACP NDJSON on stdin/stdout to a local `mcode-daemon`
//! Unix socket. Each ACP session keeps one persistent `mcd/1` connection for
//! `turn.send`, `turn.cancel`, `permissions.reply` and the session's event
//! stream; one-off RPCs (`session.list`, `model.list`, `session.messages`,
//! `session.close`, `plan.*`, `model.set`, `effort.set`) use short-lived
//! connections so no second reactor is needed.

use std::collections::HashMap;
use std::io::{self, BufRead, BufReader, Write};
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

use mcode_core::MAX_MCD_LINE;
use serde::Deserialize;
use serde_json::{Value, json};

const PROTOCOL_VERSION: u32 = 1;
const RPC_TIMEOUT: Duration = Duration::from_secs(2);
const MAX_ACP_LINE: usize = 1 << 20;
const MAX_REPLAY_MESSAGES: usize = 10_000;
const MAX_RX_BUFFER: usize = MAX_MCD_LINE * 4;

type AcpErr = (i64, String);

enum Reply {
    Value(Value),
    Deferred,
}

struct RpcErr {
    code: String,
    message: String,
}

impl RpcErr {
    fn to_acp(&self) -> AcpErr {
        daemon_error_parts(&self.code, &self.message)
    }
}

fn daemon_error_parts(code: &str, message: &str) -> AcpErr {
    let acp_code = match code {
        "E_NOT_FOUND" => -32004,
        "E_BUSY" => -32002,
        "E_BAD_REQUEST" => -32602,
        _ => -32000,
    };
    (acp_code, format!("daemon {code}: {message}"))
}

fn daemon_error_to_acp(err: &Value) -> AcpErr {
    daemon_error_parts(
        err.get("code")
            .and_then(Value::as_str)
            .unwrap_or("E_INTERNAL"),
        err.get("message").and_then(Value::as_str).unwrap_or(""),
    )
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

fn hello_params() -> Value {
    json!({
        "proto": "mcd/1",
        "adapter": "mcode-acp",
        "caps": {
            "supports_edit": false,
            "edit_rate_hz": 1,
            "max_message_size": 65536,
            "size_unit": "bytes",
            "media_in": ["text"],
            "media_out": ["text"],
            "supports_interactive_prompt": true
        }
    })
}

fn read_capped_line<R: BufRead>(reader: &mut R) -> io::Result<Option<Vec<u8>>> {
    let mut out = Vec::new();
    loop {
        let buf = reader.fill_buf()?;
        if buf.is_empty() {
            if out.is_empty() {
                return Ok(None);
            }
            return Ok(Some(out));
        }
        if let Some(pos) = buf.iter().position(|&b| b == b'\n') {
            if out.len() + pos + 1 > MAX_RX_BUFFER {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "line too long"));
            }
            out.extend_from_slice(&buf[..=pos]);
            reader.consume(pos + 1);
            return Ok(Some(out));
        }
        let len = buf.len();
        if out.len() + len > MAX_RX_BUFFER {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "line too long"));
        }
        out.extend_from_slice(buf);
        reader.consume(len);
    }
}

fn send_blocking_line(stream: &mut UnixStream, v: &Value) -> Result<(), String> {
    let mut line = serde_json::to_vec(v).map_err(|e| format!("encode: {e}"))?;
    line.push(b'\n');
    stream
        .write_all(&line)
        .and_then(|()| stream.flush())
        .map_err(|e| format!("write: {e}"))
}

fn read_response_id<R: BufRead>(reader: &mut R, id: u64) -> Result<Value, RpcErr> {
    loop {
        let Some(line) = read_capped_line(reader).map_err(|e| RpcErr {
            code: "E_INTERNAL".into(),
            message: format!("read daemon: {e}"),
        })?
        else {
            return Err(RpcErr {
                code: "E_INTERNAL".into(),
                message: "daemon closed socket".into(),
            });
        };
        let v: Value = serde_json::from_slice(&line).map_err(|e| RpcErr {
            code: "E_INTERNAL".into(),
            message: format!("invalid daemon JSON: {e}"),
        })?;
        if v.get("id").and_then(Value::as_u64) == Some(id) {
            if let Some(err) = v.get("error") {
                return Err(RpcErr {
                    code: err
                        .get("code")
                        .and_then(Value::as_str)
                        .unwrap_or("E_INTERNAL")
                        .to_string(),
                    message: err
                        .get("message")
                        .and_then(Value::as_str)
                        .unwrap_or("daemon error")
                        .to_string(),
                });
            }
            return Ok(v.get("result").cloned().unwrap_or(Value::Null));
        }
    }
}

fn connect_blocking(sock: &Path) -> Result<(UnixStream, BufReader<UnixStream>), RpcErr> {
    let stream = UnixStream::connect(sock).map_err(|e| RpcErr {
        code: "E_INTERNAL".into(),
        message: format!("connect {}: {e}", sock.display()),
    })?;
    let _ = stream.set_read_timeout(Some(RPC_TIMEOUT));
    let _ = stream.set_write_timeout(Some(RPC_TIMEOUT));
    let reader_stream = stream.try_clone().map_err(|e| RpcErr {
        code: "E_INTERNAL".into(),
        message: format!("clone socket: {e}"),
    })?;
    Ok((stream, BufReader::new(reader_stream)))
}

fn daemon_session_exists(sock: &Path, name: &str) -> Result<bool, RpcErr> {
    let res = daemon_rpc(sock, "session.list", json!({}))?;
    Ok(res
        .get("sessions")
        .and_then(Value::as_array)
        .is_some_and(|arr| {
            arr.iter()
                .any(|s| s.get("name").and_then(Value::as_str) == Some(name))
        }))
}

fn daemon_rpc(sock: &Path, method: &str, params: Value) -> Result<Value, RpcErr> {
    let (mut stream, mut reader) = connect_blocking(sock)?;
    send_blocking_line(
        &mut stream,
        &json!({"id": 1u64, "method": "hello", "params": hello_params()}),
    )
    .map_err(|message| RpcErr {
        code: "E_INTERNAL".into(),
        message,
    })?;
    read_response_id(&mut reader, 1)?;
    send_blocking_line(
        &mut stream,
        &json!({"id": 2u64, "method": method, "params": params}),
    )
    .map_err(|message| RpcErr {
        code: "E_INTERNAL".into(),
        message,
    })?;
    read_response_id(&mut reader, 2)
}

struct SessionInfo {
    session_id: u64,
    model: String,
    effort: String,
}

impl SessionInfo {
    fn parse(v: &Value) -> Result<Self, RpcErr> {
        let session_id = v
            .get("session_id")
            .and_then(Value::as_u64)
            .ok_or_else(|| RpcErr {
                code: "E_INTERNAL".into(),
                message: "session result missing session_id".into(),
            })?;
        let model = v
            .get("model")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let effort = v
            .get("effort")
            .and_then(Value::as_str)
            .unwrap_or("high")
            .to_string();
        Ok(Self {
            session_id,
            model,
            effort,
        })
    }
}

struct SessionConn {
    stream: UnixStream,
    rx_buf: Vec<u8>,
    tx_buf: Vec<u8>,
    tx_off: usize,
    next_id: u64,
    closed: bool,
    daemon_sid: u64,
    model: String,
    effort: String,
    cwd: String,
    mode: String,
    active: Option<ActivePrompt>,
    closing: Option<Closing>,
}

struct ActivePrompt {
    acp_id: Value,
    send_req_id: u64,
    turn_id: Option<u64>,
}

struct Closing {
    acp_id: Value,
    close_req_id: Option<u64>,
}

fn connect_session(sock: &Path, name: &str, create: bool) -> Result<SessionConn, RpcErr> {
    let (mut stream, mut reader) = connect_blocking(sock)?;
    send_blocking_line(
        &mut stream,
        &json!({"id": 1u64, "method": "hello", "params": hello_params()}),
    )
    .map_err(|message| RpcErr {
        code: "E_INTERNAL".into(),
        message,
    })?;
    read_response_id(&mut reader, 1)?;
    let (method, params) = if create {
        ("session.create", json!({"name": name}))
    } else {
        ("session.open", json!({"name": name}))
    };
    send_blocking_line(
        &mut stream,
        &json!({"id": 2u64, "method": method, "params": params}),
    )
    .map_err(|message| RpcErr {
        code: "E_INTERNAL".into(),
        message,
    })?;
    let res = read_response_id(&mut reader, 2)?;
    let info = SessionInfo::parse(&res)?;
    stream.set_nonblocking(true).map_err(|e| RpcErr {
        code: "E_INTERNAL".into(),
        message: format!("set_nonblocking: {e}"),
    })?;
    Ok(SessionConn {
        stream,
        rx_buf: Vec::with_capacity(4096),
        tx_buf: Vec::new(),
        tx_off: 0,
        next_id: 10,
        closed: false,
        daemon_sid: info.session_id,
        model: info.model,
        effort: info.effort,
        cwd: String::new(),
        mode: "default".into(),
        active: None,
        closing: None,
    })
}

impl SessionConn {
    fn send_request(&mut self, method: &str, params: Value) -> u64 {
        let id = self.next_id;
        self.next_id += 1;
        let line = json!({"id": id, "method": method, "params": params});
        if let Ok(mut bytes) = serde_json::to_vec(&line) {
            bytes.push(b'\n');
            self.tx_buf.extend_from_slice(&bytes);
        }
        self.flush_tx();
        id
    }

    fn flush_tx(&mut self) {
        while self.tx_off < self.tx_buf.len() {
            let len = self.tx_buf.len() - self.tx_off;
            // SAFETY: valid non-blocking UnixStream fd and in-bounds slice.
            let n = unsafe {
                libc::send(
                    self.stream.as_raw_fd(),
                    self.tx_buf[self.tx_off..].as_ptr().cast(),
                    len,
                    libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL,
                )
            };
            if n > 0 {
                self.tx_off += n as usize;
                continue;
            }
            if n == 0 {
                self.closed = true;
                break;
            }
            let e = io::Error::last_os_error();
            match e.kind() {
                io::ErrorKind::Interrupted => continue,
                io::ErrorKind::WouldBlock => break,
                _ => {
                    self.closed = true;
                    break;
                }
            }
        }
        if self.tx_off == self.tx_buf.len() && self.tx_off > 0 {
            self.tx_buf.clear();
            self.tx_off = 0;
        }
    }

    fn pending_tx(&self) -> bool {
        self.tx_off < self.tx_buf.len()
    }
}

#[derive(Deserialize)]
struct ModelListRes {
    models: Vec<ModelInfo>,
}

#[derive(Deserialize, Clone)]
struct ModelInfo {
    id: String,
}

#[derive(Deserialize)]
struct MessagesRes {
    messages: Vec<MessageRow>,
}

#[derive(Deserialize)]
struct MessageRow {
    seq: u32,
    role: String,
    content: String,
}

struct PendingPerm {
    session: String,
    permission_id: u64,
}

struct App {
    sock: PathBuf,
    fallback_cwd: String,
    sessions: HashMap<String, SessionConn>,
    models: Option<Vec<ModelInfo>>,
    in_buf: Vec<u8>,
    out_buf: Vec<u8>,
    out_off: usize,
    next_server_id: u64,
    perm_pending: HashMap<u64, PendingPerm>,
    next_session_n: u64,
    stdin_eof: bool,
}

impl App {
    fn new(sock: PathBuf, fallback_cwd: String) -> Self {
        Self {
            sock,
            fallback_cwd,
            sessions: HashMap::new(),
            models: None,
            in_buf: Vec::new(),
            out_buf: Vec::new(),
            out_off: 0,
            next_server_id: 1,
            perm_pending: HashMap::new(),
            next_session_n: 1,
            stdin_eof: false,
        }
    }

    fn out_pending(&self) -> bool {
        self.out_off < self.out_buf.len()
    }

    fn send_json(&mut self, v: &Value) {
        if let Ok(mut bytes) = serde_json::to_vec(v) {
            bytes.push(b'\n');
            self.out_buf.extend_from_slice(&bytes);
        }
    }

    fn send_result(&mut self, id: &Value, result: Value) {
        self.send_json(&json!({"jsonrpc": "2.0", "id": id, "result": result}));
    }

    fn send_error(&mut self, id: &Value, code: i64, message: &str) {
        self.send_json(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": {"code": code, "message": message}
        }));
    }

    fn send_update(&mut self, session: &str, update: Value) {
        self.send_json(&json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {"sessionId": session, "update": update}
        }));
    }

    fn flush_stdout(&mut self) -> io::Result<()> {
        while self.out_off < self.out_buf.len() {
            let len = self.out_buf.len() - self.out_off;
            // SAFETY: valid fd 1 and in-bounds slice.
            let n = unsafe {
                libc::write(
                    libc::STDOUT_FILENO,
                    self.out_buf[self.out_off..].as_ptr().cast(),
                    len,
                )
            };
            if n > 0 {
                self.out_off += n as usize;
                continue;
            }
            if n == 0 {
                return Err(io::Error::new(io::ErrorKind::WriteZero, "stdout closed"));
            }
            let e = io::Error::last_os_error();
            match e.kind() {
                io::ErrorKind::Interrupted => continue,
                io::ErrorKind::WouldBlock => break,
                _ => return Err(e),
            }
        }
        if self.out_off == self.out_buf.len() && self.out_off > 0 {
            self.out_buf.clear();
            self.out_off = 0;
        }
        Ok(())
    }

    fn read_stdin(&mut self) -> io::Result<()> {
        let mut buf = [0u8; 8192];
        // SAFETY: valid fd 0 and in-bounds buffer.
        let n = unsafe { libc::read(libc::STDIN_FILENO, buf.as_mut_ptr().cast(), buf.len()) };
        if n == 0 {
            self.stdin_eof = true;
            return Ok(());
        }
        if n < 0 {
            let e = io::Error::last_os_error();
            if e.kind() == io::ErrorKind::Interrupted {
                return Ok(());
            }
            if e.kind() == io::ErrorKind::WouldBlock {
                return Ok(());
            }
            return Err(e);
        }
        self.in_buf.extend_from_slice(&buf[..n as usize]);
        if self.in_buf.len() > MAX_ACP_LINE && !self.in_buf.contains(&b'\n') {
            self.send_error(&Value::Null, -32600, "ACP line exceeds 1 MiB");
            self.in_buf.clear();
            return Ok(());
        }
        let mut lines = Vec::new();
        while let Some(pos) = self.in_buf.iter().position(|&b| b == b'\n') {
            let line: Vec<u8> = self.in_buf.drain(..=pos).collect();
            lines.push(line);
        }
        for line in lines {
            self.handle_incoming_line(&line);
        }
        Ok(())
    }

    fn handle_incoming_line(&mut self, line: &[u8]) {
        let text = match std::str::from_utf8(line) {
            Ok(t) => t.trim(),
            Err(_) => {
                self.send_error(&Value::Null, -32700, "invalid UTF-8");
                return;
            }
        };
        if text.is_empty() {
            return;
        }
        let v: Value = match serde_json::from_str(text) {
            Ok(v) => v,
            Err(_) => {
                self.send_error(&Value::Null, -32700, "parse error");
                return;
            }
        };
        if !v.is_object() {
            self.send_error(&Value::Null, -32600, "invalid request");
            return;
        }
        if let Some(method) = v.get("method").and_then(Value::as_str) {
            let params = v.get("params").cloned().unwrap_or(Value::Null);
            if let Some(id) = v.get("id").cloned().filter(|id| !id.is_null()) {
                match self.handle_request(&id, method, &params) {
                    Ok(Reply::Value(result)) => self.send_result(&id, result),
                    Ok(Reply::Deferred) => {}
                    Err((code, message)) => self.send_error(&id, code, &message),
                }
            } else {
                self.handle_notification(method, &params);
            }
            return;
        }
        if v.get("id").is_some() {
            self.handle_client_response(&v);
        }
    }

    fn handle_request(
        &mut self,
        id: &Value,
        method: &str,
        params: &Value,
    ) -> Result<Reply, AcpErr> {
        match method {
            "initialize" => Ok(Reply::Value(json!({
                "protocolVersion": PROTOCOL_VERSION,
                "agentCapabilities": {
                    "loadSession": true,
                    "promptCapabilities": {
                        "image": false,
                        "audio": false,
                        "embeddedContext": false
                    },
                    "sessionCapabilities": {
                        "list": {},
                        "resume": {},
                        "close": {}
                    }
                },
                "authMethods": [],
                "agentInfo": {
                    "name": "mcode-acp",
                    "version": env!("CARGO_PKG_VERSION")
                }
            }))),
            "session/new" => self.handle_new(params),
            "session/list" => self.handle_list(params),
            "session/load" => self.handle_load(params),
            "session/resume" => self.handle_resume(params),
            "session/close" => self.handle_close(id, params),
            "session/prompt" => self.handle_prompt(id, params),
            "session/set_mode" => self.handle_set_mode(params),
            "session/set_config_option" => self.handle_set_config_option(params),
            "session/cancel" => {
                if let Some(name) = params.get("sessionId").and_then(Value::as_str) {
                    self.cancel_session(name);
                }
                Ok(Reply::Value(json!({})))
            }
            other => Err((-32601, format!("method not found: {other}"))),
        }
    }

    fn handle_notification(&mut self, method: &str, params: &Value) {
        if method == "session/cancel"
            && let Some(name) = params.get("sessionId").and_then(Value::as_str)
        {
            self.cancel_session(name);
        }
    }

    fn handle_client_response(&mut self, v: &Value) {
        let Some(id) = v.get("id").and_then(Value::as_u64) else {
            return;
        };
        let Some(pending) = self.perm_pending.remove(&id) else {
            return;
        };
        let decision = if v.get("error").is_some() {
            "deny"
        } else {
            let outcome = &v["result"]["outcome"];
            if outcome.get("outcome").and_then(Value::as_str) == Some("selected") {
                match outcome.get("optionId").and_then(Value::as_str) {
                    Some("allow_once") => "allow_once",
                    Some("allow_session") => "allow_session",
                    _ => "deny",
                }
            } else {
                "deny"
            }
        };
        if let Some(conn) = self.sessions.get_mut(&pending.session) {
            conn.send_request(
                "permissions.reply",
                json!({"permission_id": pending.permission_id, "decision": decision}),
            );
        }
    }

    fn handle_new(&mut self, params: &Value) -> Result<Reply, AcpErr> {
        let cwd = validate_open_params(params)?;
        let mut attempt = 0;
        let (name, mut conn) = loop {
            let name = self.new_session_name();
            match connect_session(&self.sock, &name, true) {
                Ok(c) => break (name, c),
                Err(e) if e.code == "E_BUSY" && attempt < 4 => {
                    attempt += 1;
                    continue;
                }
                Err(e) => return Err(e.to_acp()),
            }
        };
        conn.cwd = cwd;
        let (model, effort) = (conn.model.clone(), conn.effort.clone());
        let config_options = self.build_config_options(&model, &effort);
        let modes = modes_json(false);
        self.sessions.insert(name.clone(), conn);
        Ok(Reply::Value(json!({
            "sessionId": name,
            "modes": modes,
            "configOptions": config_options
        })))
    }

    fn handle_resume(&mut self, params: &Value) -> Result<Reply, AcpErr> {
        let name = req_session_id(params)?;
        let cwd = validate_open_params(params)?;
        if self.sessions.get(&name).is_some_and(|c| c.active.is_some()) {
            return Err((-32002, "session has an active prompt".into()));
        }
        if !daemon_session_exists(&self.sock, &name).map_err(|e| e.to_acp())? {
            return Err((-32004, format!("unknown session {name}")));
        }
        self.sessions.remove(&name);
        let mut conn = connect_session(&self.sock, &name, false).map_err(|e| e.to_acp())?;
        conn.cwd = cwd;
        let plan_on = daemon_rpc(&self.sock, "plan.get", json!({"name": name}))
            .ok()
            .and_then(|r| r.get("plan").and_then(Value::as_bool))
            .unwrap_or(false);
        conn.mode = if plan_on { "plan" } else { "default" }.into();
        let (model, effort) = (conn.model.clone(), conn.effort.clone());
        let config_options = self.build_config_options(&model, &effort);
        let modes = modes_json(plan_on);
        self.sessions.insert(name.clone(), conn);
        Ok(Reply::Value(json!({
            "modes": modes,
            "configOptions": config_options
        })))
    }

    fn handle_load(&mut self, params: &Value) -> Result<Reply, AcpErr> {
        let name = req_session_id(params)?;
        let cwd = validate_open_params(params)?;
        if self.sessions.get(&name).is_some_and(|c| c.active.is_some()) {
            return Err((-32002, "session has an active prompt".into()));
        }
        if !daemon_session_exists(&self.sock, &name).map_err(|e| e.to_acp())? {
            return Err((-32004, format!("unknown session {name}")));
        }
        self.sessions.remove(&name);
        let mut conn = connect_session(&self.sock, &name, false).map_err(|e| e.to_acp())?;
        conn.cwd = cwd;
        let mut all: Vec<MessageRow> = Vec::new();
        let mut since = 0u32;
        let mut limit = 100u32;
        loop {
            let res = match daemon_rpc(
                &self.sock,
                "session.messages",
                json!({"name": name, "since_seq": since, "limit": limit}),
            ) {
                Ok(res) => res,
                // A 100-message page can exceed the 64 KiB inline frame when
                // tool calls are dense; halve the page until it fits.
                Err(e) if e.code == "E_INTERNAL" && limit > 1 => {
                    limit /= 2;
                    continue;
                }
                Err(e) => return Err(e.to_acp()),
            };
            let parsed: MessagesRes = serde_json::from_value(res)
                .map_err(|e| (-32000, format!("invalid session.messages result: {e}")))?;
            if parsed.messages.is_empty() {
                break;
            }
            let count = parsed.messages.len();
            let next_since = parsed
                .messages
                .last()
                .map(|m| m.seq.saturating_add(1))
                .unwrap_or(since);
            all.extend(parsed.messages);
            if all.len() > MAX_REPLAY_MESSAGES {
                return Err((-32000, "session too large to replay".into()));
            }
            if count < limit as usize || next_since <= since {
                break;
            }
            since = next_since;
        }
        let plan_on = daemon_rpc(&self.sock, "plan.get", json!({"name": name}))
            .ok()
            .and_then(|r| r.get("plan").and_then(Value::as_bool))
            .unwrap_or(false);
        conn.mode = if plan_on { "plan" } else { "default" }.into();
        let (model, effort) = (conn.model.clone(), conn.effort.clone());
        let config_options = self.build_config_options(&model, &effort);
        let modes = modes_json(plan_on);
        self.sessions.insert(name.clone(), conn);
        for m in &all {
            let update_kind = match m.role.as_str() {
                "user" => "user_message_chunk",
                "assistant" => "agent_message_chunk",
                _ => continue,
            };
            if m.content.is_empty() {
                continue;
            }
            self.send_update(
                &name,
                json!({
                    "sessionUpdate": update_kind,
                    "content": {"type": "text", "text": m.content}
                }),
            );
        }
        Ok(Reply::Value(json!({
            "modes": modes,
            "configOptions": config_options
        })))
    }

    fn handle_close(&mut self, id: &Value, params: &Value) -> Result<Reply, AcpErr> {
        let name = req_session_id(params)?;
        let has_active = self.sessions.get(&name).is_some_and(|c| c.active.is_some());
        if has_active {
            let conn = self
                .sessions
                .get_mut(&name)
                .ok_or_else(|| (-32004, format!("unknown session {name}")))?;
            if conn.closing.is_some() {
                return Err((-32002, "session close already pending".into()));
            }
            conn.closing = Some(Closing {
                acp_id: id.clone(),
                close_req_id: None,
            });
            let mut cancel_params = json!({"name": name});
            if let Some(tid) = conn.active.as_ref().and_then(|a| a.turn_id) {
                cancel_params["turn_id"] = json!(tid);
            }
            conn.send_request("turn.cancel", cancel_params);
            return Ok(Reply::Deferred);
        }
        let res = daemon_rpc(&self.sock, "session.close", json!({"name": name}))
            .map_err(|e| e.to_acp())?;
        let closed = res.get("closed").and_then(Value::as_bool).unwrap_or(false);
        self.sessions.remove(&name);
        self.perm_pending.retain(|_, p| p.session != name);
        if !closed {
            return Err((-32004, format!("unknown session {name}")));
        }
        Ok(Reply::Value(json!({})))
    }

    fn handle_list(&mut self, params: &Value) -> Result<Reply, AcpErr> {
        let filter_cwd = match params.get("cwd") {
            Some(Value::String(s)) if !s.is_empty() => Some(s.clone()),
            Some(Value::Null) | None => None,
            _ => return Err((-32602, "cwd must be a string".into())),
        };
        let res = daemon_rpc(&self.sock, "session.list", json!({})).map_err(|e| e.to_acp())?;
        let mut sessions = Vec::new();
        if let Some(arr) = res.get("sessions").and_then(Value::as_array) {
            for item in arr {
                let Some(name) = item.get("name").and_then(Value::as_str) else {
                    continue;
                };
                let cwd = self
                    .sessions
                    .get(name)
                    .map(|c| c.cwd.clone())
                    .unwrap_or_else(|| self.fallback_cwd.clone());
                if let Some(want) = &filter_cwd
                    && want != &cwd
                {
                    continue;
                }
                sessions.push(json!({
                    "sessionId": name,
                    "cwd": cwd,
                    "title": name
                }));
            }
        }
        Ok(Reply::Value(json!({"sessions": sessions})))
    }

    fn handle_prompt(&mut self, id: &Value, params: &Value) -> Result<Reply, AcpErr> {
        let name = req_session_id(params)?;
        let blocks = params
            .get("prompt")
            .and_then(Value::as_array)
            .ok_or_else(|| (-32602, "missing prompt array".into()))?;
        if blocks.is_empty() {
            return Err((-32602, "prompt must not be empty".into()));
        }
        let mut parts = Vec::with_capacity(blocks.len());
        for block in blocks {
            let kind = block
                .get("type")
                .and_then(Value::as_str)
                .ok_or_else(|| (-32602, "prompt block missing type".into()))?;
            if kind != "text" {
                return Err((-32602, format!("unsupported prompt content type: {kind}")));
            }
            let text = block
                .get("text")
                .and_then(Value::as_str)
                .ok_or_else(|| (-32602, "text prompt block missing text".into()))?;
            parts.push(text);
        }
        let text = parts.join("\n");
        let send_params = json!({"name": name, "prompt": text});
        let probe = json!({"id": 0u64, "method": "turn.send", "params": send_params});
        let line_len = serde_json::to_vec(&probe)
            .map(|v| v.len())
            .unwrap_or(usize::MAX);
        if line_len > MAX_MCD_LINE {
            return Err((-32602, "prompt too large for mcd/1 inline limit".into()));
        }
        let conn = self
            .sessions
            .get_mut(&name)
            .ok_or_else(|| (-32004, format!("unknown session {name}")))?;
        if conn.active.is_some() {
            return Err((-32002, "session already has an active prompt".into()));
        }
        if conn.closing.is_some() {
            return Err((-32002, "session is closing".into()));
        }
        let req_id = conn.send_request("turn.send", send_params);
        conn.active = Some(ActivePrompt {
            acp_id: id.clone(),
            send_req_id: req_id,
            turn_id: None,
        });
        Ok(Reply::Deferred)
    }

    fn handle_set_mode(&mut self, params: &Value) -> Result<Reply, AcpErr> {
        let name = req_session_id(params)?;
        let mode_id = params
            .get("modeId")
            .and_then(Value::as_str)
            .ok_or_else(|| (-32602, "missing modeId".into()))?;
        let on = match mode_id {
            "default" => false,
            "plan" => true,
            _ => return Err((-32602, format!("unknown mode: {mode_id}"))),
        };
        if !self.sessions.contains_key(&name) {
            return Err((-32004, format!("unknown session {name}")));
        }
        daemon_rpc(&self.sock, "plan.set", json!({"name": name, "on": on}))
            .map_err(|e| e.to_acp())?;
        if let Some(conn) = self.sessions.get_mut(&name) {
            conn.mode = mode_id.to_string();
        }
        self.send_update(
            &name,
            json!({"sessionUpdate": "current_mode_update", "currentModeId": mode_id}),
        );
        Ok(Reply::Value(json!({})))
    }

    fn handle_set_config_option(&mut self, params: &Value) -> Result<Reply, AcpErr> {
        let name = req_session_id(params)?;
        let config_id = params
            .get("configId")
            .and_then(Value::as_str)
            .ok_or_else(|| (-32602, "missing configId".into()))?;
        let value = params
            .get("value")
            .and_then(Value::as_str)
            .ok_or_else(|| (-32602, "config value must be a string".into()))?;
        if !self.sessions.contains_key(&name) {
            return Err((-32004, format!("unknown session {name}")));
        }
        let res = match config_id {
            "model" => daemon_rpc(
                &self.sock,
                "model.set",
                json!({"name": name, "model": value}),
            ),
            "effort" => daemon_rpc(
                &self.sock,
                "effort.set",
                json!({"name": name, "effort": value}),
            ),
            other => return Err((-32602, format!("unknown config option: {other}"))),
        }
        .map_err(|e| e.to_acp())?;
        let new_model = res
            .get("model")
            .and_then(Value::as_str)
            .map(str::to_string)
            .unwrap_or_default();
        let new_effort = res
            .get("effort")
            .and_then(Value::as_str)
            .map(str::to_string)
            .unwrap_or_default();
        if let Some(conn) = self.sessions.get_mut(&name) {
            if !new_model.is_empty() {
                conn.model = new_model.clone();
            }
            if !new_effort.is_empty() {
                conn.effort = new_effort.clone();
            }
        }
        let model = self
            .sessions
            .get(&name)
            .map(|c| c.model.clone())
            .unwrap_or_default();
        let effort = self
            .sessions
            .get(&name)
            .map(|c| c.effort.clone())
            .unwrap_or_default();
        let config_options = self.build_config_options(&model, &effort);
        self.send_update(
            &name,
            json!({
                "sessionUpdate": "config_option_update",
                "configOptions": config_options
            }),
        );
        Ok(Reply::Value(json!({"configOptions": config_options})))
    }

    fn cancel_session(&mut self, name: &str) {
        let Some(conn) = self.sessions.get_mut(name) else {
            return;
        };
        let Some(active) = conn.active.as_ref() else {
            return;
        };
        let mut params = json!({"name": name});
        if let Some(tid) = active.turn_id {
            params["turn_id"] = json!(tid);
        }
        conn.send_request("turn.cancel", params);
    }

    fn new_session_name(&mut self) -> String {
        // SAFETY: `getpid` has no preconditions.
        let pid = unsafe { libc::getpid() };
        loop {
            let n = self.next_session_n;
            self.next_session_n += 1;
            let name = format!("acp-{pid}-{n}");
            if !self.sessions.contains_key(&name) {
                return name;
            }
        }
    }

    fn ensure_models(&mut self) -> Vec<ModelInfo> {
        if let Some(models) = &self.models {
            return models.clone();
        }
        match daemon_rpc(&self.sock, "model.list", json!({})) {
            Ok(res) => {
                let models = serde_json::from_value::<ModelListRes>(res)
                    .map(|r| r.models)
                    .unwrap_or_default();
                self.models = Some(models.clone());
                models
            }
            Err(_) => Vec::new(),
        }
    }

    fn build_config_options(&mut self, model: &str, effort: &str) -> Value {
        let models = self.ensure_models();
        let mut model_options: Vec<Value> = models
            .iter()
            .map(|m| json!({"value": m.id, "name": m.id}))
            .collect();
        if !model_options
            .iter()
            .any(|o| o.get("value").and_then(Value::as_str) == Some(model))
        {
            model_options.insert(0, json!({"value": model, "name": model}));
        }
        let mut effort_options: Vec<Value> = ["low", "medium", "high"]
            .iter()
            .map(|e| json!({"value": e, "name": e}))
            .collect();
        if !effort_options
            .iter()
            .any(|o| o.get("value").and_then(Value::as_str) == Some(effort))
        {
            effort_options.push(json!({"value": effort, "name": effort}));
        }
        json!([
            {
                "id": "model",
                "name": "Model",
                "type": "select",
                "currentValue": model,
                "options": model_options
            },
            {
                "id": "effort",
                "name": "Reasoning effort",
                "type": "select",
                "currentValue": effort,
                "options": effort_options
            }
        ])
    }

    fn read_session(&mut self, name: &str) {
        let lines = {
            let Some(conn) = self.sessions.get_mut(name) else {
                return;
            };
            let mut tmp = [0u8; 8192];
            loop {
                // SAFETY: valid non-blocking UnixStream fd and in-bounds buffer.
                let n = unsafe {
                    libc::read(conn.stream.as_raw_fd(), tmp.as_mut_ptr().cast(), tmp.len())
                };
                if n > 0 {
                    conn.rx_buf.extend_from_slice(&tmp[..n as usize]);
                    if conn.rx_buf.len() > MAX_RX_BUFFER + MAX_MCD_LINE {
                        conn.closed = true;
                        break;
                    }
                    continue;
                }
                if n == 0 {
                    conn.closed = true;
                    break;
                }
                let e = io::Error::last_os_error();
                match e.kind() {
                    io::ErrorKind::Interrupted => continue,
                    io::ErrorKind::WouldBlock => break,
                    _ => {
                        conn.closed = true;
                        break;
                    }
                }
            }
            let mut lines = Vec::new();
            while let Some(pos) = conn.rx_buf.iter().position(|&b| b == b'\n') {
                let line: Vec<u8> = conn.rx_buf.drain(..=pos).collect();
                lines.push(line);
            }
            (lines, conn.closed)
        };
        let (lines, closed) = lines;
        for line in lines {
            self.handle_daemon_line(name, &line);
        }
        if closed {
            self.drop_session(name, "daemon connection closed");
        }
    }

    fn handle_daemon_line(&mut self, name: &str, line: &[u8]) {
        if !self.sessions.contains_key(name) {
            return;
        }
        let v: Value = match serde_json::from_slice(line) {
            Ok(v) => v,
            Err(_) => return,
        };
        if let Some(id) = v.get("id").and_then(Value::as_u64) {
            self.handle_daemon_response(name, id, &v);
            return;
        }
        let Some(method) = v.get("method").and_then(Value::as_str) else {
            return;
        };
        let params = v.get("params").cloned().unwrap_or(Value::Null);
        match method {
            "turn.delta" => self.handle_turn_delta(name, &params),
            "turn.reset" => {}
            "turn.done" => self.handle_turn_done(name, &params),
            "permissions.prompt" => self.handle_perm_prompt(name, &params),
            _ => {}
        }
    }

    fn handle_daemon_response(&mut self, name: &str, id: u64, v: &Value) {
        let close_match = self.sessions.get(name).is_some_and(|c| {
            c.closing
                .as_ref()
                .is_some_and(|cl| cl.close_req_id == Some(id))
        });
        if close_match {
            let acp_id = self
                .sessions
                .get_mut(name)
                .and_then(|c| c.closing.take())
                .map(|cl| cl.acp_id);
            let err = v.get("error").cloned();
            let closed = v
                .get("result")
                .and_then(|r| r.get("closed"))
                .and_then(Value::as_bool)
                .unwrap_or(false);
            self.sessions.remove(name);
            self.perm_pending.retain(|_, p| p.session != name);
            if let Some(acp_id) = acp_id {
                if let Some(err) = err {
                    let (code, message) = daemon_error_to_acp(&err);
                    self.send_error(&acp_id, code, &message);
                } else if closed {
                    self.send_result(&acp_id, json!({}));
                } else {
                    self.send_error(&acp_id, -32004, "unknown session");
                }
            }
            return;
        }
        let send_matches = self
            .sessions
            .get(name)
            .is_some_and(|c| c.active.as_ref().is_some_and(|a| a.send_req_id == id));
        if send_matches {
            let err = v.get("error");
            let tid = v
                .get("result")
                .and_then(|r| r.get("turn_id"))
                .and_then(Value::as_u64);
            let failure = match self.sessions.get_mut(name) {
                Some(conn) => {
                    if err.is_some() || tid.is_none() {
                        conn.active.take().map(|a| {
                            let pair = err
                                .map(daemon_error_to_acp)
                                .unwrap_or_else(|| (-32000, "invalid turn.send response".into()));
                            (a.acp_id, pair)
                        })
                    } else {
                        if let Some(active) = conn.active.as_mut() {
                            active.turn_id = tid;
                        }
                        None
                    }
                }
                None => None,
            };
            if let Some((acp_id, (code, message))) = failure {
                self.send_error(&acp_id, code, &message);
            }
            return;
        }
        if let Some(err) = v.get("error") {
            let (code, message) = daemon_error_to_acp(err);
            eprintln!("mcode-acp: daemon response error on session {name}: {code} {message}");
        }
    }

    fn handle_turn_delta(&mut self, name: &str, params: &Value) {
        let block = &params["block"];
        let kind = block.get("kind").and_then(Value::as_str).unwrap_or("text");
        if kind == "tool_status" {
            let ok = block.get("ok").and_then(Value::as_bool).unwrap_or(false);
            let turn_id = params.get("turn_id").and_then(Value::as_u64).unwrap_or(0);
            let status = if ok { "completed" } else { "failed" };
            self.send_update(
                name,
                json!({
                    "sessionUpdate": "tool_call_update",
                    "toolCallId": format!("turn-{turn_id}-tool"),
                    "status": status
                }),
            );
            return;
        }
        let text: String = block
            .get("spans")
            .and_then(Value::as_array)
            .map(|spans| {
                spans
                    .iter()
                    .filter_map(|s| s.get("text").and_then(Value::as_str))
                    .collect::<Vec<_>>()
                    .join("")
            })
            .unwrap_or_default();
        if text.is_empty() {
            return;
        }
        let update_kind = if kind == "reasoning" {
            "agent_thought_chunk"
        } else {
            "agent_message_chunk"
        };
        self.send_update(
            name,
            json!({
                "sessionUpdate": update_kind,
                "content": {"type": "text", "text": text}
            }),
        );
    }

    fn handle_turn_done(&mut self, name: &str, params: &Value) {
        let status = params
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or("error");
        let turn_id = params.get("turn_id").and_then(Value::as_u64);
        let sid = params.get("session_id").and_then(Value::as_u64);
        let active = self.sessions.get_mut(name).and_then(|conn| {
            let matches = conn.active.as_ref().is_some_and(|a| {
                (a.turn_id.is_none() || a.turn_id == turn_id)
                    && sid.is_none_or(|s| s == conn.daemon_sid)
            });
            if matches { conn.active.take() } else { None }
        });
        if let Some(active) = active {
            match status {
                "cancelled" => self.send_result(&active.acp_id, json!({"stopReason": "cancelled"})),
                "ok" => {
                    let stop_reason = match params.get("finish_reason").and_then(Value::as_str) {
                        Some("length") => "max_tokens",
                        Some("content_filter") => "refusal",
                        _ => "end_turn",
                    };
                    self.send_result(&active.acp_id, json!({"stopReason": stop_reason}));
                }
                _ => {
                    let code = params
                        .get("error_code")
                        .and_then(Value::as_str)
                        .unwrap_or("E_INTERNAL");
                    let message = params
                        .get("message")
                        .and_then(Value::as_str)
                        .unwrap_or("turn failed");
                    let (acp_code, acp_message) = daemon_error_parts(code, message);
                    self.send_error(&active.acp_id, acp_code, &acp_message);
                }
            }
        }
        self.advance_closing(name);
    }

    fn advance_closing(&mut self, name: &str) {
        let should_send = self.sessions.get(name).is_some_and(|c| {
            c.closing
                .as_ref()
                .is_some_and(|cl| cl.close_req_id.is_none())
        });
        if !should_send {
            return;
        }
        let Some(conn) = self.sessions.get_mut(name) else {
            return;
        };
        let id = conn.send_request("session.close", json!({"name": name}));
        if let Some(closing) = conn.closing.as_mut() {
            closing.close_req_id = Some(id);
        }
    }

    fn handle_perm_prompt(&mut self, name: &str, params: &Value) {
        let permission_id = params
            .get("permission_id")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let tool = params.get("tool").and_then(Value::as_str).unwrap_or("tool");
        let subject = params.get("subject").and_then(Value::as_str).unwrap_or("");
        let server_id = self.next_server_id;
        self.next_server_id += 1;
        self.perm_pending.insert(
            server_id,
            PendingPerm {
                session: name.to_string(),
                permission_id,
            },
        );
        let tool_kind = map_tool_kind(tool);
        let request = json!({
            "jsonrpc": "2.0",
            "id": server_id,
            "method": "session/request_permission",
            "params": {
                "sessionId": name,
                "toolCall": {
                    "toolCallId": format!("perm-{permission_id}"),
                    "title": format!("{tool}: {subject}"),
                    "kind": tool_kind,
                    "status": "pending"
                },
                "options": [
                    {"optionId": "allow_once", "name": "Allow once", "kind": "allow_once"},
                    {"optionId": "allow_session", "name": "Allow for session", "kind": "allow_always"},
                    {"optionId": "deny", "name": "Deny", "kind": "reject_once"}
                ]
            }
        });
        self.send_json(&request);
    }

    fn drop_session(&mut self, name: &str, reason: &str) {
        let Some(mut conn) = self.sessions.remove(name) else {
            return;
        };
        self.perm_pending.retain(|_, p| p.session != name);
        if let Some(active) = conn.active.take() {
            self.send_error(&active.acp_id, -32000, reason);
        }
        if let Some(closing) = conn.closing.take() {
            self.send_error(&closing.acp_id, -32000, reason);
        }
    }

    fn shutdown_sessions(&mut self) {
        let names: Vec<String> = self.sessions.keys().cloned().collect();
        for name in names {
            let _ = daemon_rpc(&self.sock, "session.close", json!({"name": name}));
        }
        self.sessions.clear();
        self.perm_pending.clear();
    }

    fn run(&mut self) -> io::Result<()> {
        loop {
            let mut fds = Vec::with_capacity(2 + self.sessions.len());
            fds.push(libc::pollfd {
                fd: libc::STDIN_FILENO,
                events: libc::POLLIN,
                revents: 0,
            });
            let had_out = self.out_pending();
            if had_out {
                fds.push(libc::pollfd {
                    fd: libc::STDOUT_FILENO,
                    events: libc::POLLOUT,
                    revents: 0,
                });
            }
            let mut session_names = Vec::with_capacity(self.sessions.len());
            for (name, conn) in &self.sessions {
                let mut events = libc::POLLIN;
                if conn.pending_tx() {
                    events |= libc::POLLOUT;
                }
                fds.push(libc::pollfd {
                    fd: conn.stream.as_raw_fd(),
                    events,
                    revents: 0,
                });
                session_names.push((name.clone(), conn.closed));
            }
            // SAFETY: valid pollfd array; poll has no other preconditions.
            let n = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, -1) };
            if n < 0 {
                let e = io::Error::last_os_error();
                if e.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(e);
            }
            if fds[0].revents & (libc::POLLIN | libc::POLLHUP | libc::POLLERR) != 0 {
                self.read_stdin()?;
            }
            let mut idx = 1usize;
            if had_out {
                let rev = fds[idx].revents;
                if rev & (libc::POLLOUT | libc::POLLERR | libc::POLLHUP) != 0 {
                    self.flush_stdout()?;
                }
                idx += 1;
            }
            for (i, (name, was_closed)) in session_names.iter().enumerate() {
                let rev = fds[idx + i].revents;
                if rev & (libc::POLLIN | libc::POLLHUP | libc::POLLERR) != 0 {
                    self.read_session(name);
                }
                if rev & libc::POLLOUT != 0
                    && let Some(conn) = self.sessions.get_mut(name)
                {
                    conn.flush_tx();
                }
                if !*was_closed && self.sessions.get(name).is_some_and(|c| c.closed) {
                    self.drop_session(name, "daemon connection closed");
                }
            }
            if self.stdin_eof {
                self.shutdown_sessions();
                let _ = self.flush_stdout();
                return Ok(());
            }
        }
    }
}

fn req_session_id(params: &Value) -> Result<String, AcpErr> {
    let id = params
        .get("sessionId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| (-32602, "missing sessionId".into()))?;
    if !is_valid_session_id(id) {
        return Err((-32602, "invalid sessionId".into()));
    }
    Ok(id.to_string())
}

fn is_valid_session_id(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 64
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

fn validate_open_params(params: &Value) -> Result<String, AcpErr> {
    let cwd = match params.get("cwd") {
        Some(Value::String(s)) if !s.is_empty() => {
            if !Path::new(s).is_absolute() {
                return Err((-32602, "cwd must be an absolute path".into()));
            }
            s.clone()
        }
        _ => return Err((-32602, "missing or invalid cwd".into())),
    };
    if let Some(servers) = params.get("mcpServers").and_then(Value::as_array)
        && !servers.is_empty()
    {
        return Err((-32602, "mcpServers are not supported".into()));
    }
    if let Some(roots) = params
        .get("additionalDirectories")
        .and_then(Value::as_array)
        && !roots.is_empty()
    {
        return Err((-32602, "additionalDirectories are not supported".into()));
    }
    Ok(cwd)
}

fn modes_json(plan_on: bool) -> Value {
    let current = if plan_on { "plan" } else { "default" };
    json!({
        "currentModeId": current,
        "availableModes": [
            {"id": "default", "name": "Default"},
            {"id": "plan", "name": "Plan"}
        ]
    })
}

fn map_tool_kind(tool: &str) -> &'static str {
    let t = tool.to_ascii_lowercase();
    if t.contains("read") || t.contains("list") || t.contains("grep") {
        "read"
    } else if t.contains("edit") || t.contains("write") || t.contains("patch") {
        "edit"
    } else if t.contains("delete") || t.contains("remove") {
        "delete"
    } else if t.contains("search") || t.contains("glob") {
        "search"
    } else if t.contains("exec") || t.contains("shell") || t.contains("bash") || t.contains("run") {
        "execute"
    } else if t.contains("fetch") || t.contains("http") {
        "fetch"
    } else {
        "other"
    }
}

fn fallback_cwd() -> String {
    if let Ok(w) = std::env::var("MCODE_WORKDIR")
        && Path::new(&w).is_absolute()
    {
        return w;
    }
    std::env::current_dir()
        .map(|p| p.to_string_lossy().into_owned())
        .unwrap_or_else(|_| "/".into())
}

fn main() -> ExitCode {
    let mut app = App::new(default_sock_path(), fallback_cwd());
    match app.run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("mcode-acp: {e}");
            ExitCode::FAILURE
        }
    }
}
