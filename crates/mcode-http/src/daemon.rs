//! `mcd/1` Unix-socket client pool (`control` + bounded per-session streams).
//!
//! Because `turn.delta` omits `session_id` on `mcd/1`, watching a session opens a
//! dedicated `UnixStream` for that session (LRU-capped at `MAX_SESSION_STREAMS = 8`,
//! well below daemon `MAX_SESSIONS = 32`) so incoming deltas always resolve to an
//! exact `session_name`.

use std::collections::VecDeque;
use std::ffi::CString;
use std::io::{self, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use mcode_core::MAX_MCD_LINE;
use serde::Serialize;

use crate::types::{
    McdDeltaParams, McdErrorObj, McdLineHead, McdPermissionPromptParams, McdTurnDoneParams,
};

const MAX_SESSION_STREAMS: usize = 8;
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(2);
const RECONNECT_BASE: Duration = Duration::from_millis(200);
const RECONNECT_MAX: Duration = Duration::from_secs(5);

#[derive(Debug)]
pub enum DaemonEvent {
    TurnDelta {
        session_name: String,
        params: McdDeltaParams,
    },
    TurnDone {
        session_name: String,
        params: McdTurnDoneParams,
    },
    PermissionsPrompt {
        session_name: String,
        params: McdPermissionPromptParams,
    },
}

pub struct DaemonResponse {
    pub conn_id: u64,
    pub req_id: u64,
    pub result: Result<String, McdErrorObj>,
}

pub struct DaemonConn {
    pub conn_id: u64,
    pub session_name: Option<String>,
    pub daemon_sid: Option<u64>,
    pub last_used: Instant,
    stream: UnixStream,
    rx_buf: Vec<u8>,
    tx_buf: Vec<u8>,
    tx_off: usize,
    tx_fds: VecDeque<(usize, OwnedFd)>,
    next_id: u64,
    pub closed: bool,
}

impl DaemonConn {
    fn connect_and_hello(
        conn_id: u64,
        sock_path: &Path,
        session_name: Option<String>,
    ) -> Result<Self, String> {
        let stream = UnixStream::connect(sock_path)
            .map_err(|e| format!("connect {}: {e}", sock_path.display()))?;
        let _ = stream.set_read_timeout(Some(HANDSHAKE_TIMEOUT));
        let _ = stream.set_write_timeout(Some(HANDSHAKE_TIMEOUT));

        let mut conn = Self {
            conn_id,
            session_name,
            daemon_sid: None,
            last_used: Instant::now(),
            stream,
            rx_buf: Vec::with_capacity(4096),
            tx_buf: Vec::new(),
            tx_off: 0,
            tx_fds: VecDeque::new(),
            next_id: 1,
            closed: false,
        };

        #[derive(Serialize)]
        struct Caps {
            supports_edit: bool,
            edit_rate_hz: u16,
            max_message_size: u32,
            size_unit: &'static str,
            media_in: [&'static str; 4],
            media_out: [&'static str; 3],
            supports_interactive_prompt: bool,
        }
        #[derive(Serialize)]
        struct HelloParams {
            proto: &'static str,
            adapter: &'static str,
            caps: Caps,
        }

        let hello_id = conn.send_sync_request(
            "hello",
            &HelloParams {
                proto: "mcd/1",
                adapter: "mcode-http",
                caps: Caps {
                    supports_edit: true,
                    edit_rate_hz: 10,
                    max_message_size: 65536,
                    size_unit: "bytes",
                    media_in: ["text", "image", "pdf", "audio"],
                    media_out: ["text", "image", "file"],
                    supports_interactive_prompt: true,
                },
            },
        )?;
        conn.wait_sync_response(hello_id)?;

        if let Some(name) = conn.session_name.clone() {
            #[derive(Serialize)]
            struct OpenParams<'a> {
                name: &'a str,
            }
            let open_id = conn.send_sync_request("session.open", &OpenParams { name: &name })?;
            let raw = conn.wait_sync_response(open_id)?;
            #[derive(serde::Deserialize)]
            struct OpenRes {
                session_id: u64,
            }
            if let Ok(parsed) = serde_json::from_str::<OpenRes>(&raw) {
                conn.daemon_sid = Some(parsed.session_id);
            }
        }

        conn.stream
            .set_nonblocking(true)
            .map_err(|e| format!("set_nonblocking: {e}"))?;
        Ok(conn)
    }

    pub fn raw_fd(&self) -> RawFd {
        self.stream.as_raw_fd()
    }

    pub fn has_pending_tx(&self) -> bool {
        self.tx_off < self.tx_buf.len()
    }

    pub fn queue_request<P: Serialize>(&mut self, method: &str, params: &P) -> Result<u64, String> {
        let id = self.next_id;
        self.next_id += 1;
        let line = encode_request(id, method, params)?;
        self.tx_buf.extend_from_slice(line.as_bytes());
        Ok(id)
    }

    /// Queues a request line carrying one fd via `SCM_RIGHTS` at the line start.
    pub fn queue_request_with_fd<P: Serialize>(
        &mut self,
        method: &str,
        params: &P,
        attached: OwnedFd,
    ) -> Result<u64, String> {
        let id = self.next_id;
        self.next_id += 1;
        let line = encode_request(id, method, params)?;
        let off = self.tx_buf.len();
        self.tx_buf.extend_from_slice(line.as_bytes());
        self.tx_fds.push_back((off, attached));
        Ok(id)
    }

    fn send_sync_request<P: Serialize>(&mut self, method: &str, params: &P) -> Result<u64, String> {
        let id = self.next_id;
        self.next_id += 1;
        let line = encode_request(id, method, params)?;
        self.stream
            .write_all(line.as_bytes())
            .map_err(|e| format!("write {method}: {e}"))?;
        let _ = self.stream.flush();
        Ok(id)
    }

    fn wait_sync_response(&mut self, expected_id: u64) -> Result<String, String> {
        let mut tmp = [0u8; 4096];
        let deadline = Instant::now() + HANDSHAKE_TIMEOUT;
        loop {
            while let Some(pos) = self.rx_buf.iter().position(|&b| b == b'\n') {
                let line: Vec<u8> = self.rx_buf.drain(..=pos).collect();
                let text = std::str::from_utf8(&line[..line.len() - 1])
                    .map_err(|_| "non-UTF-8 mcd/1 line".to_string())?;
                if text.trim().is_empty() {
                    continue;
                }
                let head: McdLineHead = serde_json::from_str(text)
                    .map_err(|e| format!("invalid mcd/1 JSON during handshake: {e}"))?;
                if head.id == Some(expected_id) {
                    if let Some(err) = head.error {
                        return Err(format!("{}: {}", err.code, err.message));
                    }
                    return Ok(head
                        .result
                        .map(|r| r.get().to_string())
                        .unwrap_or_else(|| "{}".to_string()));
                }
            }
            if Instant::now() >= deadline {
                return Err("handshake timeout".into());
            }
            match io::Read::read(&mut self.stream, &mut tmp) {
                Ok(0) => return Err("daemon closed socket during handshake".into()),
                Ok(n) => self.rx_buf.extend_from_slice(&tmp[..n]),
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(format!("read handshake: {e}")),
            }
            if self.rx_buf.len() > MAX_MCD_LINE * 4 {
                return Err("handshake buffer overflow".into());
            }
        }
    }

    pub fn flush_tx(&mut self) {
        while self.tx_off < self.tx_buf.len() {
            let sock = self.stream.as_raw_fd();
            let front_fd = self.tx_fds.front();
            if let Some(&(fd_off, _)) = front_fd
                && fd_off > self.tx_off
            {
                let upto = fd_off.min(self.tx_buf.len());
                // SAFETY: non-blocking write to our valid connected `UnixStream` fd.
                let n = unsafe {
                    libc::send(
                        sock,
                        self.tx_buf[self.tx_off..upto].as_ptr().cast(),
                        upto - self.tx_off,
                        libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL,
                    )
                };
                if n > 0 {
                    self.tx_off += n as usize;
                    continue;
                }
                if n < 0 {
                    let err = io::Error::last_os_error();
                    match err.kind() {
                        io::ErrorKind::WouldBlock => break,
                        io::ErrorKind::Interrupted => continue,
                        _ => {
                            self.closed = true;
                            break;
                        }
                    }
                }
                self.closed = true;
                break;
            }
            let n = if let Some((fd_off, fd)) = front_fd {
                debug_assert_eq!(*fd_off, self.tx_off);
                let end = self
                    .tx_fds
                    .get(1)
                    .map_or(self.tx_buf.len(), |(off, _)| (*off).min(self.tx_buf.len()));
                send_fd_with_bytes(
                    sock,
                    &self.tx_buf[self.tx_off..end],
                    fd.as_raw_fd(),
                    libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL,
                )
            } else {
                // SAFETY: non-blocking write to our valid connected `UnixStream` fd.
                unsafe {
                    libc::send(
                        sock,
                        self.tx_buf[self.tx_off..].as_ptr().cast(),
                        self.tx_buf.len() - self.tx_off,
                        libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL,
                    )
                }
            };
            if n > 0 {
                if self
                    .tx_fds
                    .front()
                    .is_some_and(|(off, _)| *off == self.tx_off)
                {
                    self.tx_fds.pop_front();
                }
                self.tx_off += n as usize;
            } else if n < 0 {
                let err = io::Error::last_os_error();
                match err.kind() {
                    io::ErrorKind::WouldBlock => break,
                    io::ErrorKind::Interrupted => continue,
                    _ => {
                        self.closed = true;
                        break;
                    }
                }
            } else {
                self.closed = true;
                break;
            }
        }
        if self.tx_off == self.tx_buf.len() {
            self.tx_buf.clear();
            self.tx_off = 0;
        }
    }

    pub fn pump_rx(
        &mut self,
        responses: &mut Vec<DaemonResponse>,
        events: &mut VecDeque<DaemonEvent>,
    ) {
        let mut tmp = [0u8; 8192];
        loop {
            // SAFETY: non-blocking read on our valid connected `UnixStream` fd.
            let n = unsafe {
                libc::recv(
                    self.stream.as_raw_fd(),
                    tmp.as_mut_ptr().cast(),
                    tmp.len(),
                    libc::MSG_DONTWAIT,
                )
            };
            if n > 0 {
                self.rx_buf.extend_from_slice(&tmp[..n as usize]);
            } else if n == 0 {
                self.closed = true;
                break;
            } else {
                let err = io::Error::last_os_error();
                match err.kind() {
                    io::ErrorKind::WouldBlock => break,
                    io::ErrorKind::Interrupted => continue,
                    _ => {
                        self.closed = true;
                        break;
                    }
                }
            }
        }

        let sname = self.session_name.as_deref().unwrap_or("");
        while let Some(pos) = self.rx_buf.iter().position(|&b| b == b'\n') {
            let line: Vec<u8> = self.rx_buf.drain(..=pos).collect();
            let Ok(text) = std::str::from_utf8(&line[..line.len() - 1]) else {
                continue;
            };
            if text.trim().is_empty() {
                continue;
            }
            let Ok(head) = serde_json::from_str::<McdLineHead>(text) else {
                continue;
            };
            if let Some(method) = head.method {
                if let Some(params) = head.params {
                    match method.as_str() {
                        "turn.delta" => {
                            if let Ok(p) = serde_json::from_str::<McdDeltaParams>(params.get()) {
                                events.push_back(DaemonEvent::TurnDelta {
                                    session_name: sname.to_string(),
                                    params: p,
                                });
                            }
                        }
                        "turn.done" => {
                            if let Ok(p) = serde_json::from_str::<McdTurnDoneParams>(params.get()) {
                                events.push_back(DaemonEvent::TurnDone {
                                    session_name: sname.to_string(),
                                    params: p,
                                });
                            }
                        }
                        "permissions.prompt" => {
                            if let Ok(p) =
                                serde_json::from_str::<McdPermissionPromptParams>(params.get())
                            {
                                events.push_back(DaemonEvent::PermissionsPrompt {
                                    session_name: sname.to_string(),
                                    params: p,
                                });
                            }
                        }
                        _ => {}
                    }
                }
            } else if let Some(req_id) = head.id {
                let res = match head.error {
                    Some(e) => Err(e),
                    None => Ok(head
                        .result
                        .map(|r| r.get().to_string())
                        .unwrap_or_else(|| "{}".to_string())),
                };
                responses.push(DaemonResponse {
                    conn_id: self.conn_id,
                    req_id,
                    result: res,
                });
            }
        }
        if self.rx_buf.len() > MAX_MCD_LINE * 8 {
            self.closed = true;
        }
    }
}

pub struct DaemonPool {
    sock_path: PathBuf,
    next_conn_id: u64,
    pub control: Option<DaemonConn>,
    pub sessions: Vec<DaemonConn>,
    next_reconnect: Instant,
    backoff: Duration,
}

impl DaemonPool {
    pub fn new(sock_path: PathBuf) -> Self {
        Self {
            sock_path,
            next_conn_id: 1,
            control: None,
            sessions: Vec::new(),
            next_reconnect: Instant::now(),
            backoff: RECONNECT_BASE,
        }
    }

    pub fn try_connect_control(&mut self) -> Result<&mut DaemonConn, String> {
        if self.control.as_ref().is_some_and(|c| !c.closed) {
            return Ok(self.control.as_mut().unwrap());
        }
        let cid = self.next_conn_id;
        self.next_conn_id += 1;
        match DaemonConn::connect_and_hello(cid, &self.sock_path, None) {
            Ok(conn) => {
                self.backoff = RECONNECT_BASE;
                self.control = Some(conn);
                Ok(self.control.as_mut().unwrap())
            }
            Err(e) => {
                self.next_reconnect = Instant::now() + self.backoff;
                self.backoff = (self.backoff * 2).min(RECONNECT_MAX);
                Err(e)
            }
        }
    }

    pub fn ensure_control_if_due(&mut self) {
        if self.control.as_ref().is_none_or(|c| c.closed) && Instant::now() >= self.next_reconnect {
            let _ = self.try_connect_control();
        }
    }

    pub fn ensure_session_stream(&mut self, session_name: &str) -> Result<&mut DaemonConn, String> {
        if let Some(pos) = self
            .sessions
            .iter()
            .position(|s| !s.closed && s.session_name.as_deref() == Some(session_name))
        {
            self.sessions[pos].last_used = Instant::now();
            return Ok(&mut self.sessions[pos]);
        }
        self.sessions.retain(|s| !s.closed);
        if self.sessions.len() >= MAX_SESSION_STREAMS
            && let Some((evict_idx, _)) = self
                .sessions
                .iter()
                .enumerate()
                .min_by_key(|(_, s)| s.last_used)
        {
            self.sessions.remove(evict_idx);
        }
        let cid = self.next_conn_id;
        self.next_conn_id += 1;
        let conn =
            DaemonConn::connect_and_hello(cid, &self.sock_path, Some(session_name.to_string()))?;
        self.sessions.push(conn);
        Ok(self.sessions.last_mut().unwrap())
    }

    pub fn drop_session_stream(&mut self, session_name: &str) {
        self.sessions
            .retain(|s| s.session_name.as_deref() != Some(session_name));
    }

    pub fn has_session_stream(&self, daemon_sid: u64) -> bool {
        daemon_sid > 0
            && self
                .sessions
                .iter()
                .any(|s| !s.closed && s.daemon_sid == Some(daemon_sid))
    }

    pub fn resolve_session_name(&self, daemon_sid: u64, fallback: &str) -> String {
        if !fallback.is_empty() {
            return fallback.to_string();
        }
        self.sessions
            .iter()
            .find(|s| s.daemon_sid == Some(daemon_sid))
            .and_then(|s| s.session_name.clone())
            .unwrap_or_default()
    }

    pub fn all_conns_mut(&mut self) -> impl Iterator<Item = &mut DaemonConn> {
        // Pump per-session streams before `control` so session-scoped notifications settle first.
        self.sessions
            .iter_mut()
            .chain(self.control.iter_mut())
            .filter(|c| !c.closed)
    }

    pub fn prune_closed(&mut self) -> Vec<u64> {
        let mut dead = Vec::new();
        if self.control.as_ref().is_some_and(|c| c.closed) {
            if let Some(c) = self.control.take() {
                dead.push(c.conn_id);
            }
            self.next_reconnect = Instant::now() + self.backoff;
        }
        let mut i = 0;
        while i < self.sessions.len() {
            if self.sessions[i].closed {
                dead.push(self.sessions.remove(i).conn_id);
            } else {
                i += 1;
            }
        }
        dead
    }
}

/// Creates a sealed `memfd` populated with `payload` for `SCM_RIGHTS` transport.
pub fn create_sealed_memfd(label: &str, payload: &[u8]) -> Result<OwnedFd, String> {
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
    // SAFETY: data was written via `write(2)`, no writable shared mapping exists.
    if unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_ADD_SEALS, seals) } != 0 {
        return Err(format!("memfd seals: {}", io::Error::last_os_error()));
    }
    Ok(fd)
}

fn send_fd_with_bytes(sock_fd: RawFd, payload: &[u8], attached_fd: RawFd, flags: i32) -> isize {
    let mut iov = libc::iovec {
        iov_base: payload.as_ptr().cast_mut().cast::<libc::c_void>(),
        iov_len: payload.len(),
    };
    // SAFETY: `CMSG_SPACE` sizing matches one `RawFd` control header cleanly.
    let cmsg_len = unsafe { libc::CMSG_SPACE(std::mem::size_of::<RawFd>() as u32) as usize };
    let mut cbuf = [0u8; 64];
    if cmsg_len > cbuf.len() {
        return -1;
    }
    // SAFETY: zeroed `msghdr` with valid iovec and control buffer.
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
    // SAFETY: valid connected socket and initialized `msghdr`.
    unsafe { libc::sendmsg(sock_fd, &raw const msg, flags) }
}

fn encode_request<P: Serialize>(id: u64, method: &str, params: &P) -> Result<String, String> {
    #[derive(Serialize)]
    struct Req<'a, P: Serialize> {
        id: u64,
        method: &'a str,
        params: &'a P,
    }
    let mut line = serde_json::to_string(&Req { id, method, params })
        .map_err(|e| format!("serialize {method}: {e}"))?;
    if line.len() + 1 > MAX_MCD_LINE {
        return Err("mcd/1 request exceeds 64 KiB line limit".into());
    }
    line.push('\n');
    Ok(line)
}
