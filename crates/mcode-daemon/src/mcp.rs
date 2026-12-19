//! Sandboxed MCP stdio JSON-RPC 2.0 client (zero `serde_json::Value` on runtime paths).

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Read, Write};
use std::os::unix::io::AsRawFd;
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::time::{Duration, Instant};

use mcode_core::json_scan::{JsonCursor, JsonError, JsonStr};
use mcode_core::mcd::ErrorCode;
use serde::Serialize;

use crate::config::McpServerSpec;
use crate::error::{Error, Result};
use crate::sandbox::{SandboxPlan, wait_with_timeout};
use crate::tools::scrub_env;

pub const MAX_SERVERS: usize = 8;
pub const MAX_TOOLS_PER_SERVER: usize = 16;
pub const MAX_LINE: usize = 1024 * 1024;
pub const PROTOCOL_VERSION: &str = "2025-06-18";
const CALL_TIMEOUT: Duration = Duration::from_secs(30);
const DISCOVERY_TIMEOUT: Duration = Duration::from_secs(10);

/// Metadata for a single discovered MCP server tool.
#[derive(Clone, Debug)]
pub struct McpToolMeta {
    pub exposed: String,
    pub server_idx: usize,
    pub raw_name: String,
    pub description: String,
    pub input_schema_json: String,
}

#[derive(Serialize)]
struct InitializeReq<'a> {
    jsonrpc: &'a str,
    id: u64,
    method: &'a str,
    params: InitParams<'a>,
}

#[derive(Serialize)]
struct InitParams<'a> {
    #[serde(rename = "protocolVersion")]
    protocol_version: &'a str,
    capabilities: EmptyObj,
    #[serde(rename = "clientInfo")]
    client_info: ClientInfo<'a>,
}

#[derive(Serialize)]
struct EmptyObj {}

#[derive(Serialize)]
struct ClientInfo<'a> {
    name: &'a str,
    version: &'a str,
}

#[derive(Serialize)]
struct SimpleReq<'a> {
    jsonrpc: &'a str,
    id: u64,
    method: &'a str,
    params: EmptyObj,
}

/// Live confined MCP server subprocess connected over stdio NDJSON.
pub struct McpClient {
    pub server_name: String,
    child: Child,
    stdin: Option<ChildStdin>,
    stdout: ChildStdout,
    read_buf: Vec<u8>,
    next_id: u64,
    pub dead: bool,
    reaped: bool,
}

impl McpClient {
    fn spawn(
        name: &str,
        spec: &McpServerSpec,
        workdir: &Path,
        sandbox: &SandboxPlan,
    ) -> Result<Self> {
        let mut cmd = Command::new(&spec.command);
        cmd.args(&spec.args)
            .current_dir(workdir)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        scrub_env(&mut cmd);
        for (k, v) in &spec.env {
            cmd.env(k, v);
        }
        let sb = sandbox.clone();
        // SAFETY: `SandboxPlan::confine_child_in_pre_exec` performs zero heap allocations.
        unsafe {
            cmd.pre_exec(move || sb.confine_child_in_pre_exec());
        }
        let mut child = cmd
            .spawn()
            .map_err(|e| Error::Protocol(format!("mcp server {name:?} failed to spawn: {e}")))?;
        let stdin = child.stdin.take();
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| Error::Protocol(format!("mcp server {name:?} missing stdout pipe")))?;
        set_nonblocking(stdout.as_raw_fd())?;

        Ok(Self {
            server_name: name.to_string(),
            child,
            stdin,
            stdout,
            read_buf: Vec::new(),
            next_id: 1,
            dead: false,
            reaped: false,
        })
    }

    /// Peeks whether the leader exited without reaping it (`WNOWAIT`), so its
    /// pid/pgid stays reserved while we sweep the process group.
    fn leader_exited_nowait(&self) -> io::Result<bool> {
        let pid = self.child.id() as libc::pid_t;
        let mut info = std::mem::MaybeUninit::<libc::siginfo_t>::zeroed();
        loop {
            // SAFETY: `info` is writable storage for `siginfo_t`; `WNOWAIT` leaves the
            // child waitable for `try_wait`; `pid` belongs to `self.child`.
            let rc = unsafe {
                libc::waitid(
                    libc::P_PID,
                    pid as libc::id_t,
                    info.as_mut_ptr(),
                    libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
                )
            };
            if rc == 0 {
                break;
            }
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(err);
        }
        // SAFETY: `waitid` returned 0; zero-initialized storage is a valid
        // `siginfo_t`, and `si_pid()` reads the pid field (0 if nothing exited).
        let exited_pid = unsafe { info.assume_init().si_pid() };
        Ok(exited_pid == pid)
    }

    fn poll_alive(&mut self) -> std::result::Result<(), String> {
        if !self.reaped {
            match self.leader_exited_nowait() {
                Ok(true) => {
                    let pid = self.child.id() as libc::pid_t;
                    if pid > 0 {
                        // SAFETY: the leader is a zombie (not reaped), so its pid/pgid
                        // cannot be recycled; SIGKILL sweeps remaining process-group members.
                        unsafe { libc::kill(-pid, libc::SIGKILL) };
                    }
                    match self.child.try_wait() {
                        Ok(Some(status)) => {
                            self.dead = true;
                            self.reaped = true;
                            return Err(format!("MCP server exited ({status})"));
                        }
                        Ok(None) => {
                            self.dead = true;
                            return Err("MCP server exited".into());
                        }
                        Err(e) => {
                            self.dead = true;
                            return Err(format!("MCP server status check failed: {e}"));
                        }
                    }
                }
                Ok(false) => {}
                Err(e) => {
                    self.dead = true;
                    return Err(format!("MCP server status check failed: {e}"));
                }
            }
        }
        if self.dead {
            return Err("MCP server connection closed".into());
        }
        Ok(())
    }

    fn send_line(&mut self, json_line: &[u8]) -> Result<()> {
        let Some(stdin) = self.stdin.as_mut() else {
            self.dead = true;
            return Err(Error::Protocol(format!(
                "mcp server {:?} stdin closed",
                self.server_name
            )));
        };
        let write_res = stdin
            .write_all(json_line)
            .and_then(|()| stdin.write_all(b"\n"))
            .and_then(|()| stdin.flush());
        if let Err(e) = write_res {
            self.dead = true;
            return Err(Error::Protocol(format!(
                "mcp server {:?} write error: {e}",
                self.server_name
            )));
        }
        Ok(())
    }

    fn read_response_line(&mut self, expect_id: u64, timeout: Duration) -> Result<String> {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(pos) = self.read_buf.iter().position(|&b| b == b'\n') {
                let line_bytes: Vec<u8> = self.read_buf.drain(..=pos).collect();
                let line = std::str::from_utf8(&line_bytes)
                    .map_err(|_| Error::Protocol("mcp invalid UTF-8 line".into()))?
                    .trim();
                if line.is_empty() {
                    continue;
                }
                if let Some(id) = extract_jsonrpc_id(line)
                    && id == expect_id
                {
                    return Ok(line.to_string());
                }
                // Ignore asynchronous server notifications cleanly while waiting for `expect_id`.
                continue;
            }
            if self.read_buf.len() >= MAX_LINE {
                self.dead = true;
                return Err(Error::Cap {
                    what: "mcp response line",
                    limit: MAX_LINE,
                });
            }

            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                return Err(Error::Mcd(
                    ErrorCode::Timeout,
                    format!("mcp server {:?} timed out", self.server_name),
                ));
            }
            let ms = rem.as_millis().clamp(1, i32::MAX as u128) as i32;
            let mut pfd = libc::pollfd {
                fd: self.stdout.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            // SAFETY: valid stack `pollfd` on live child stdout pipe.
            let pr = unsafe { libc::poll(&raw mut pfd, 1, ms) };
            if pr < 0 {
                let e = io::Error::last_os_error();
                if e.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                self.dead = true;
                return Err(e.into());
            }
            if pr == 0 {
                continue;
            }
            let mut chunk = [0u8; 8192];
            match self.stdout.read(&mut chunk) {
                Ok(0) => {
                    self.dead = true;
                    return Err(Error::Protocol(format!(
                        "mcp server {:?} exited unexpectedly",
                        self.server_name
                    )));
                }
                Ok(n) => self.read_buf.extend_from_slice(&chunk[..n]),
                Err(e)
                    if e.kind() == io::ErrorKind::WouldBlock
                        || e.kind() == io::ErrorKind::Interrupted =>
                {
                    continue;
                }
                Err(e) => {
                    self.dead = true;
                    return Err(e.into());
                }
            }
        }
    }

    fn handshake_and_list(&mut self) -> Result<Vec<(String, String, String)>> {
        let init_id = self.next_id;
        self.next_id += 1;
        let init = InitializeReq {
            jsonrpc: "2.0",
            id: init_id,
            method: "initialize",
            params: InitParams {
                protocol_version: PROTOCOL_VERSION,
                capabilities: EmptyObj {},
                client_info: ClientInfo {
                    name: "mcode",
                    version: env!("CARGO_PKG_VERSION"),
                },
            },
        };
        let init_bytes = serde_json::to_vec(&init)?;
        self.send_line(&init_bytes)?;
        let init_resp = self.read_response_line(init_id, DISCOVERY_TIMEOUT)?;
        if let Some(err_msg) = extract_jsonrpc_error(&init_resp) {
            return Err(Error::Protocol(format!("mcp initialize failed: {err_msg}")));
        }

        self.send_line(br#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#)?;

        let list_id = self.next_id;
        self.next_id += 1;
        let list = SimpleReq {
            jsonrpc: "2.0",
            id: list_id,
            method: "tools/list",
            params: EmptyObj {},
        };
        let list_bytes = serde_json::to_vec(&list)?;
        self.send_line(&list_bytes)?;
        let list_resp = self.read_response_line(list_id, DISCOVERY_TIMEOUT)?;
        if let Some(err_msg) = extract_jsonrpc_error(&list_resp) {
            return Err(Error::Protocol(format!("mcp tools/list failed: {err_msg}")));
        }
        parse_tools_list(&list_resp)
    }

    /// Calls `tools/call` forwarding `args_json` directly without intermediate `Value` tree.
    pub fn call(&mut self, raw_tool_name: &str, args_json: &str) -> Result<String> {
        self.poll_alive().map_err(Error::Protocol)?;
        let call_id = self.next_id;
        self.next_id += 1;
        let normalized_args = validate_args_object_or_empty(args_json)?;

        let mut req = String::with_capacity(96 + raw_tool_name.len() + normalized_args.len());
        req.push_str(r#"{"jsonrpc":"2.0","id":"#);
        req.push_str(&call_id.to_string());
        req.push_str(r#","method":"tools/call","params":{"name":"#);
        push_json_escaped(&mut req, raw_tool_name);
        req.push_str(r#","arguments":"#);
        req.push_str(normalized_args);
        req.push_str("}}");

        self.send_line(req.as_bytes())?;
        let resp = self.read_response_line(call_id, CALL_TIMEOUT)?;
        if let Some(err_msg) = extract_jsonrpc_error(&resp) {
            return Err(Error::Protocol(err_msg));
        }
        extract_tool_call_text(&resp)
    }
}

impl Drop for McpClient {
    fn drop(&mut self) {
        self.stdin.take();
        if self.reaped {
            return;
        }
        let pid = self.child.id() as libc::pid_t;
        if pid > 0 {
            // SAFETY: child created its own pgid via `confine_child_in_pre_exec` and
            // has not been reaped, so the pid/pgid cannot have been recycled.
            unsafe { libc::kill(-pid, libc::SIGKILL) };
        }
        let _ = wait_with_timeout(&mut self.child, Duration::from_millis(50), || true);
    }
}

/// Aggregates configured server names across session tool contexts into
/// `(name, status, error)` rows: connected wins over failed over pending.
#[must_use]
pub fn mcp_status_rows(
    names: &[String],
    managers: &mut [&mut McpManager],
) -> Vec<(String, &'static str, Option<String>)> {
    let mut rows = Vec::with_capacity(names.len());
    for (idx, name) in names.iter().enumerate() {
        if idx >= MAX_SERVERS {
            rows.push((
                name.clone(),
                "failed",
                Some(format!(
                    "not started: configured beyond MAX_SERVERS ({MAX_SERVERS})"
                )),
            ));
            continue;
        }
        let mut connected = false;
        let mut failed: Option<String> = None;
        for mgr in managers.iter_mut() {
            match mgr.server_state(name) {
                ServerState::Connected => {
                    connected = true;
                    break;
                }
                ServerState::Failed(e) => {
                    if failed.is_none() {
                        failed = Some(e);
                    }
                }
                ServerState::Pending => {}
            }
        }
        let (status, err) = if connected {
            ("connected", None)
        } else if let Some(e) = failed {
            ("failed", Some(e))
        } else {
            ("pending", None)
        };
        rows.push((name.clone(), status, err));
    }
    rows
}

/// Per-context lifecycle state of a configured MCP server.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ServerState {
    Connected,
    Failed(String),
    Pending,
}

/// Collection of active confined MCP servers and deduplicated exposed tool definitions.
#[derive(Default)]
pub struct McpManager {
    clients: Vec<McpClient>,
    pub tools: Vec<McpToolMeta>,
    pub startup_errors: BTreeMap<String, String>,
}

impl McpManager {
    /// Starts all global-configured MCP servers cleanly; broken servers record errors without crashing.
    #[must_use]
    pub fn start_all(
        specs: &BTreeMap<String, McpServerSpec>,
        workdir: &Path,
        sandbox: &SandboxPlan,
    ) -> Self {
        let mut mgr = Self::default();
        let mut seen = BTreeSet::new();

        for (server_name, spec) in specs.iter().take(MAX_SERVERS) {
            match McpClient::spawn(server_name, spec, workdir, sandbox) {
                Ok(mut client) => match client.handshake_and_list() {
                    Ok(discovered) => {
                        let server_idx = mgr.clients.len();
                        for (raw_name, description, schema) in discovered {
                            let exposed = exposed_name(server_name, &raw_name, &mut seen);
                            mgr.tools.push(McpToolMeta {
                                exposed,
                                server_idx,
                                raw_name,
                                description,
                                input_schema_json: schema,
                            });
                        }
                        mgr.clients.push(client);
                    }
                    Err(e) => {
                        mgr.startup_errors
                            .insert(server_name.clone(), e.to_string());
                    }
                },
                Err(e) => {
                    mgr.startup_errors
                        .insert(server_name.clone(), e.to_string());
                }
            }
        }
        mgr
    }

    /// Runtime status of one configured server name in this tool context.
    #[must_use]
    pub fn server_state(&mut self, server_name: &str) -> ServerState {
        let mut failure: Option<String> = None;
        let mut seen = false;
        for client in self.clients.iter_mut() {
            if client.server_name != server_name {
                continue;
            }
            seen = true;
            match client.poll_alive() {
                Ok(()) => return ServerState::Connected,
                Err(e) => {
                    if failure.is_none() {
                        failure = Some(e);
                    }
                }
            }
        }
        if seen {
            return ServerState::Failed(
                failure.unwrap_or_else(|| "MCP server connection closed".into()),
            );
        }
        self.startup_errors
            .get(server_name)
            .map_or(ServerState::Pending, |e| ServerState::Failed(e.clone()))
    }

    #[must_use]
    pub fn find_tool(&self, exposed: &str) -> Option<&McpToolMeta> {
        self.tools.iter().find(|t| t.exposed == exposed)
    }

    /// Executes an MCP tool returning an actionable error string instead of tearing down the daemon if a server died.
    pub fn call_tool(
        &mut self,
        exposed: &str,
        args_json: &str,
    ) -> std::result::Result<String, String> {
        let Some((server_idx, raw_name)) = self
            .tools
            .iter()
            .find(|t| t.exposed == exposed)
            .map(|t| (t.server_idx, t.raw_name.clone()))
        else {
            return Err(format!("unknown MCP tool {exposed}"));
        };
        let Some(client) = self.clients.get_mut(server_idx) else {
            return Err(format!("MCP client slot missing for {exposed}"));
        };
        client
            .call(&raw_name, args_json)
            .map_err(|e| format!("MCP error: {e}"))
    }
}

/// Builds deterministic OpenAI-safe tool names (`<= 64` bytes), truncating BEFORE numbering suffixes
/// so duplicate collisions never loop infinitely.
#[must_use]
pub fn exposed_name(server: &str, raw: &str, seen: &mut BTreeSet<String>) -> String {
    let mut base = String::from("mcp__");
    for ch in server.chars() {
        base.push(if ch.is_ascii_alphanumeric() || ch == '_' || ch == '-' {
            ch
        } else {
            '_'
        });
    }
    base.push_str("__");
    for ch in raw.chars() {
        base.push(if ch.is_ascii_alphanumeric() || ch == '_' || ch == '-' {
            ch
        } else {
            '_'
        });
    }
    if base.len() > 54 {
        base.truncate(54);
    }
    if seen.insert(base.clone()) {
        return base;
    }
    for n in 2..=1024usize {
        let cand = format!("{base}_{n}");
        if seen.insert(cand.clone()) {
            return cand;
        }
    }
    base
}

pub(crate) fn push_json_escaped(out: &mut String, s: &str) {
    out.push_str(&serde_json::to_string(s).unwrap_or_else(|_| "\"\"".into()));
}

fn json_str_owned(s: JsonStr<'_>) -> String {
    if let Some(v) = s.as_unescaped_str() {
        return v.to_string();
    }
    let mut buf = vec![0u8; s.raw.len() + 16];
    match s.unescape_into(&mut buf) {
        Ok(v) => v.to_string(),
        Err(JsonError::BufferFull) => {
            let mut big = vec![0u8; s.raw.len() * 2 + 64];
            s.unescape_into(&mut big).unwrap_or("").to_string()
        }
        Err(_) => String::new(),
    }
}

fn validate_args_object_or_empty(args_json: &str) -> Result<&str> {
    let trimmed = args_json.trim();
    if trimmed.is_empty() {
        return Ok("{}");
    }
    let mut c = JsonCursor::new(trimmed.as_bytes());
    let raw = c.capture_raw_value().map_err(|e| {
        Error::Mcd(
            ErrorCode::BadRequest,
            format!("invalid tool args JSON: {e:?}"),
        )
    })?;
    c.expect_eof().map_err(|_| {
        Error::Mcd(
            ErrorCode::BadRequest,
            "trailing bytes after tool args JSON".into(),
        )
    })?;
    if raw.first() != Some(&b'{') {
        return Err(Error::Mcd(
            ErrorCode::BadRequest,
            "tool arguments must be a JSON object".into(),
        ));
    }
    std::str::from_utf8(raw)
        .map_err(|_| Error::Mcd(ErrorCode::BadRequest, "tool args not UTF-8".into()))
}

fn set_nonblocking(fd: libc::c_int) -> Result<()> {
    // SAFETY: standard `fcntl(F_GETFL/F_SETFL)` on owned stdout pipe.
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    if flags < 0 {
        return Err(io::Error::last_os_error().into());
    }
    // SAFETY: same owned fd, flags obtained from `F_GETFL` above.
    if unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0 {
        return Err(io::Error::last_os_error().into());
    }
    Ok(())
}

fn extract_jsonrpc_id(line: &str) -> Option<u64> {
    let mut c = JsonCursor::new(line.as_bytes());
    let mut out = None;
    let _ = c.for_each_object_field(|key, cur| {
        if key == "id" {
            if cur.try_null() {
                return Ok(());
            }
            if let Ok(v) = cur.next_u64() {
                out = Some(v);
            } else {
                cur.skip_value()?;
            }
        } else {
            cur.skip_value()?;
        }
        Ok(())
    });
    out
}

fn extract_jsonrpc_error(line: &str) -> Option<String> {
    let mut c = JsonCursor::new(line.as_bytes());
    let mut out = None;
    let _ = c.for_each_object_field(|key, cur| {
        if key == "error" {
            if cur.try_null() {
                return Ok(());
            }
            let mut msg: Option<String> = None;
            if cur
                .for_each_object_field(|ek, ecur| {
                    if ek == "message" {
                        if let Some(s) = ecur.next_opt_str()? {
                            msg = Some(json_str_owned(s));
                        }
                    } else {
                        ecur.skip_value()?;
                    }
                    Ok(())
                })
                .is_ok()
            {
                out = Some(msg.unwrap_or_else(|| "mcp JSON-RPC error".into()));
            } else {
                out = Some("mcp JSON-RPC error".into());
            }
        } else {
            cur.skip_value()?;
        }
        Ok(())
    });
    out
}

fn parse_tools_list(line: &str) -> Result<Vec<(String, String, String)>> {
    let mut c = JsonCursor::new(line.as_bytes());
    let mut tools = Vec::new();
    c.for_each_object_field(|key, cur| {
        if key == "result" {
            cur.for_each_object_field(|rk, rcur| {
                if rk == "tools" {
                    rcur.for_each_array_elem(|_, icur| {
                        if tools.len() >= MAX_TOOLS_PER_SERVER {
                            return icur.skip_value();
                        }
                        let mut name = String::new();
                        let mut desc = String::new();
                        let mut schema = String::from(r#"{"type":"object","properties":{}}"#);
                        icur.for_each_object_field(|tk, tcur| {
                            match tk {
                                "name" => {
                                    if let Some(s) = tcur.next_opt_str()? {
                                        name = json_str_owned(s);
                                    }
                                }
                                "description" => {
                                    if let Some(s) = tcur.next_opt_str()? {
                                        desc = json_str_owned(s);
                                    }
                                }
                                "inputSchema" => {
                                    let raw = tcur.capture_raw_value()?;
                                    if raw.first() == Some(&b'{')
                                        && let Ok(sub) = std::str::from_utf8(raw)
                                    {
                                        schema = sub.to_string();
                                    }
                                }
                                _ => tcur.skip_value()?,
                            }
                            Ok(())
                        })?;
                        if !name.is_empty() {
                            tools.push((name, desc, schema));
                        }
                        Ok(())
                    })
                } else {
                    rcur.skip_value()
                }
            })
        } else {
            cur.skip_value()
        }
    })
    .map_err(|e| Error::Protocol(format!("malformed MCP tools/list: {e:?}")))?;
    Ok(tools)
}

fn extract_tool_call_text(line: &str) -> Result<String> {
    let mut c = JsonCursor::new(line.as_bytes());
    let mut is_error = false;
    let mut parts: Vec<String> = Vec::new();
    c.for_each_object_field(|key, cur| {
        if key == "result" {
            cur.for_each_object_field(|rk, rcur| {
                match rk {
                    "isError" => {
                        is_error = rcur.next_bool()?;
                    }
                    "content" => {
                        rcur.for_each_array_elem(|_, icur| {
                            let mut text: Option<String> = None;
                            icur.for_each_object_field(|ck, ccur| {
                                if ck == "text" {
                                    if let Some(s) = ccur.next_opt_str()? {
                                        text = Some(json_str_owned(s));
                                    }
                                } else {
                                    ccur.skip_value()?;
                                }
                                Ok(())
                            })?;
                            if let Some(t) = text {
                                parts.push(t);
                            }
                            Ok(())
                        })?;
                    }
                    _ => rcur.skip_value()?,
                }
                Ok(())
            })
        } else {
            cur.skip_value()
        }
    })
    .map_err(|e| Error::Protocol(format!("malformed MCP tools/call response: {e:?}")))?;

    let joined = parts.join("\n");
    if is_error {
        Err(Error::Protocol(if joined.is_empty() {
            "MCP tool returned isError=true".into()
        } else {
            joined
        }))
    } else {
        Ok(joined)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn exposed_name_handles_collisions_and_truncation_without_looping() {
        let mut seen = BTreeSet::new();
        let long_a = exposed_name(&"s".repeat(40), &"t".repeat(40), &mut seen);
        let long_b = exposed_name(&"s".repeat(40), &"t".repeat(40), &mut seen);
        assert!(long_a.len() <= 64);
        assert!(long_b.len() <= 64);
        assert_ne!(long_a, long_b);
        assert!(long_b.ends_with("_2"));
    }

    #[test]
    fn mcp_stdio_roundtrip_under_sandbox_and_crash_keeps_caller_alive() {
        let base = std::env::temp_dir().join(format!("mcode_mcp_test_{}", std::process::id()));
        let _ = fs::remove_dir_all(&base);
        fs::create_dir_all(&base).unwrap();
        let script = base.join("mock_mcp.sh");
        fs::write(
            &script,
            r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"initialize"'*)
      printf '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2025-06-18","capabilities":{},"serverInfo":{"name":"mock","version":"1"}}}\n'
      ;;
    *'"tools/list"'*)
      printf '{"jsonrpc":"2.0","id":2,"result":{"tools":[{"name":"echo","description":"Echo tool","inputSchema":{"type":"object","properties":{"msg":{"type":"string"}}}}]}}\n'
      ;;
    *'"tools/call"'*)
      if printf '%s' "$line" | grep -q '"crash"'; then
        exit 1
      fi
      printf '{"jsonrpc":"2.0","id":3,"result":{"content":[{"type":"text","text":"pong-mcp"}]}}\n'
      ;;
  esac
done
"#,
        )
        .unwrap();
        let mut perm = fs::metadata(&script).unwrap().permissions();
        perm.set_mode(0o755);
        fs::set_permissions(&script, perm).unwrap();

        let mut servers = BTreeMap::new();
        servers.insert(
            "demo".into(),
            McpServerSpec {
                command: script.to_string_lossy().into_owned(),
                args: Vec::new(),
                env: BTreeMap::new(),
            },
        );
        let sb = SandboxPlan::prepare(&base, false).unwrap();
        let mut mgr = McpManager::start_all(&servers, &base, &sb);
        assert!(
            mgr.startup_errors.is_empty(),
            "errors={:?}",
            mgr.startup_errors
        );
        assert_eq!(mgr.tools.len(), 1);
        assert_eq!(mgr.tools[0].exposed, "mcp__demo__echo");

        assert_eq!(mgr.server_state("demo"), ServerState::Connected);

        // Aggregation: a live context wins over a failed one; extra configs cap at MAX_SERVERS.
        let mut broken = McpManager::default();
        broken.startup_errors.insert("demo".into(), "boom".into());
        broken.startup_errors.insert("solo".into(), "down".into());
        let mut names: Vec<String> = vec!["demo".into(), "solo".into(), "idle".into()];
        names.extend((0..MAX_SERVERS + 1).map(|i| format!("extra{i}")));
        let rows = {
            let mut managers = [&mut mgr, &mut broken];
            mcp_status_rows(&names, &mut managers)
        };
        assert_eq!(rows[0].1, "connected");
        assert!(rows[0].2.is_none());
        assert_eq!(rows[1].1, "failed");
        assert_eq!(rows[1].2.as_deref(), Some("down"));
        assert_eq!(rows[2].1, "pending");
        assert_eq!(rows[MAX_SERVERS - 1].1, "pending");
        assert_eq!(rows[MAX_SERVERS].1, "failed");
        assert!(
            rows[MAX_SERVERS]
                .2
                .as_deref()
                .is_some_and(|e| e.contains("MAX_SERVERS"))
        );
        drop(broken);

        let ok = mgr.call_tool("mcp__demo__echo", r#"{"msg":"hi"}"#).unwrap();
        assert_eq!(ok, "pong-mcp");

        // Crashing the MCP child returns an error string and does not crash the daemon.
        let crashed = mgr.call_tool("mcp__demo__echo", r#"{"msg":"crash"}"#);
        assert!(crashed.is_err());
        assert!(matches!(mgr.server_state("demo"), ServerState::Failed(_)));

        drop(mgr);
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn server_state_reports_pending_and_startup_failures() {
        let mut mgr = McpManager::default();
        assert_eq!(mgr.server_state("docs"), ServerState::Pending);
        mgr.startup_errors
            .insert("docs".into(), "spawn failed".into());
        assert_eq!(
            mgr.server_state("docs"),
            ServerState::Failed("spawn failed".into())
        );
        assert_eq!(mgr.server_state("other"), ServerState::Pending);
    }

    #[test]
    fn server_state_detects_idle_dead_child_via_try_wait() {
        let base = std::env::temp_dir().join(format!("mcode_mcp_idle_test_{}", std::process::id()));
        let _ = fs::remove_dir_all(&base);
        fs::create_dir_all(&base).unwrap();
        let script = base.join("idle_mcp.sh");
        let grandchild_pid = base.join("grandchild.pid");
        fs::write(
            &script,
            r#"#!/bin/sh
(while :; do :; done) &
echo $! > "$PID_FILE"
while IFS= read -r line; do
  case "$line" in
    *'"initialize"'*)
      printf '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2025-06-18","capabilities":{},"serverInfo":{"name":"idle","version":"1"}}}\n'
      ;;
    *'"tools/list"'*)
      printf '{"jsonrpc":"2.0","id":2,"result":{"tools":[]}}\n'
      ;;
  esac
done
"#,
        )
        .unwrap();
        let mut perm = fs::metadata(&script).unwrap().permissions();
        perm.set_mode(0o755);
        fs::set_permissions(&script, perm).unwrap();

        let mut servers = BTreeMap::new();
        let mut env = BTreeMap::new();
        env.insert(
            "PID_FILE".into(),
            grandchild_pid.to_string_lossy().into_owned(),
        );
        servers.insert(
            "idle".into(),
            McpServerSpec {
                command: script.to_string_lossy().into_owned(),
                args: Vec::new(),
                env,
            },
        );
        let sb = SandboxPlan::prepare(&base, false).unwrap();
        let mut mgr = McpManager::start_all(&servers, &base, &sb);
        assert!(
            mgr.startup_errors.is_empty(),
            "errors={:?}",
            mgr.startup_errors
        );
        assert_eq!(mgr.server_state("idle"), ServerState::Connected);

        let pid = mgr.clients[0].child.id() as libc::pid_t;
        let mut grandpid: libc::pid_t = 0;
        for _ in 0..100 {
            if let Ok(s) = fs::read_to_string(&grandchild_pid)
                && let Ok(p) = s.trim().parse::<libc::pid_t>()
            {
                grandpid = p;
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(grandpid > 0 && grandpid != pid, "grandchild={grandpid}");
        // SAFETY: `pid` is the live confined child owned by the manager in this test.
        unsafe { libc::kill(pid, libc::SIGKILL) };

        let mut state = ServerState::Connected;
        for _ in 0..100 {
            state = mgr.server_state("idle");
            if !matches!(state, ServerState::Connected) {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        match &state {
            ServerState::Failed(e) if e.contains("MCP server exited") => {}
            other => panic!("expected exited failure, got {other:?}"),
        }
        assert!(matches!(mgr.server_state("idle"), ServerState::Failed(_)));

        // The leader was reaped by try_wait; the process-group sweep must have
        // killed its grandchild as well.
        let mut grand_alive = true;
        for _ in 0..100 {
            // SAFETY: signal 0 probes liveness of the pid the script spawned.
            if unsafe { libc::kill(grandpid, 0) } < 0 {
                grand_alive = false;
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        if grand_alive {
            // SAFETY: test cleanup for a stray grandchild pid.
            unsafe { libc::kill(grandpid, libc::SIGKILL) };
        }
        assert!(
            !grand_alive,
            "grandchild {grandpid} survived dead MCP leader"
        );

        drop(mgr);
        let _ = fs::remove_dir_all(&base);
    }
}
