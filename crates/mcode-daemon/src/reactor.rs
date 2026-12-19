//! Single-threaded `epoll` event loop, `FdEntry` table, `mcd/1` NDJSON client mux with
//! `sent_offset` delta coalescing, `TURN_BUF_TTL_MS` retention, and `SIGTERM` drain.

use std::cell::RefCell;
use std::collections::{HashSet, VecDeque};
use std::fs;
use std::io::{self, Write};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::io::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI32, Ordering};
use std::time::{Duration, Instant};

use mcode_core::caps::CapMatrix;
use mcode_core::ir::{BlockKind, MessageBlock, Span, SpanKind, SpanRange};
use mcode_core::json_scan::{FixedBuf, JsonCursor};
use mcode_core::mcd::{
    ErrorCode, HealthSnapshot, LogEntryView, McpServerStatus, MessageView, Method, ModelEntry,
    PermissionDecision, SessionSummary, ToolCallView, TurnStatus, parse_audit_tail,
    parse_effort_set, parse_hello_params, parse_logs_tail, parse_media_fetch, parse_media_ingest,
    parse_model_set, parse_permissions_reply, parse_request_line, parse_session_fork,
    parse_session_messages, parse_session_rename, parse_session_selector, parse_session_undo_to,
    parse_turn_cancel, parse_turn_send, write_audit_tail_result, write_error, write_health_result,
    write_hello_result, write_logs_tail_result, write_mcp_list_result, write_media_fetch_result,
    write_media_ingest_result_text, write_metrics_snapshot_result, write_model_list_result,
    write_model_state_result, write_permissions_prompt, write_session_closed_result,
    write_session_fork_result, write_session_list_result, write_session_messages_result,
    write_session_open_result, write_session_queue_list_result, write_session_removed_result,
    write_session_renamed_result, write_session_undo_to_result, write_session_wal_action_result,
    write_turn_accepted_result, write_turn_cancel_result, write_turn_delta, write_turn_done,
    write_turn_reset,
};
use mcode_core::model_caps::supports_mime;
use mcode_core::slot::{FdEntry, FdKind, SessionState};
use mcode_core::{MAX_MCD_LINE, MAX_QUEUE, Role, SHUTDOWN_DRAIN_MS, TURN_BUF_TTL_MS, Usage};

use crate::config::{Decision, RuntimeConfig, load_config};
use crate::error::{Error, Result};
use crate::fs_safe::WorkdirHandle;
use crate::ipc::{
    PendingPermission, PermissionBroker, ReplyOutcome, create_sealed_memfd, recv_bytes_with_fds,
    send_fd_with_bytes,
};
use crate::mcp::{McpManager, mcp_status_rows};
use crate::media::{MAX_MEDIA_BYTES, MediaStore, read_regular_fd_capped};
use crate::memory::{DiagLog, IoSlot, IoSlotPool, read_smaps_rollup};
use crate::provider::{
    TurnDriver, TurnStep, UpstreamPhase, build_chat_http_request_with_media, clip_utf8_slice,
};
use crate::sandbox::SandboxPlan;
use crate::session::{
    MediaRef, QueuedTurn, SessionManager, ToolCallMsg, TranscriptMsg, is_valid_effort,
    is_valid_model_id,
};
use crate::tls::{BaseUrl, LazyTlsConfig};
use crate::tools::{
    Ext, McpTool, PluginSpec, ToolEnv, discover_plugins, discover_skills_in,
    dispatch as dispatch_tool, pre_tool_blocked, skill_roots, subject as tool_subject,
    tools_json_for,
};

const TAG_LISTENER: u64 = 1;
const TAG_SIGPIPE: u64 = 2;
const TAG_CLIENT: u64 = 1 << 32;
const TAG_HTTP: u64 = 2 << 32;

const CLIENT_TX_HIGH_WATER: usize = 16 * 1024;
const DELTA_CHUNK_MAX: usize = 8 * 1024;

static SIG_WRITE_FD: AtomicI32 = AtomicI32::new(-1);

extern "C" fn term_signal_handler(_sig: libc::c_int) {
    let fd = SIG_WRITE_FD.load(Ordering::Relaxed);
    if fd >= 0 {
        let byte = b'T';
        // SAFETY: `write` is async-signal-safe and writes 1 byte to non-blocking pipe `fd`.
        let _ = unsafe { libc::write(fd, (&raw const byte).cast::<libc::c_void>(), 1) };
    }
}

/// Non-blocking self-pipe pair used for `SIGTERM`/`SIGINT` and test-controlled graceful shutdown.
pub fn create_shutdown_pipe() -> io::Result<(OwnedFd, OwnedFd)> {
    let mut fds = [-1i32; 2];
    // SAFETY: valid 2-element fd array.
    if unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_NONBLOCK | libc::O_CLOEXEC) } != 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: both descriptors were freshly returned by `pipe2`.
    Ok(unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) })
}

/// Registers `SIGINT` and `SIGTERM` to wake `epoll_wait` via `sig_write_fd`.
pub fn install_term_handlers(sig_write_fd: RawFd) -> io::Result<()> {
    SIG_WRITE_FD.store(sig_write_fd, Ordering::Relaxed);
    // SAFETY: installing a simple C signal handler with zeroed mask.
    unsafe {
        let mut sa: libc::sigaction = std::mem::zeroed();
        sa.sa_sigaction = term_signal_handler as *const () as usize;
        sa.sa_flags = libc::SA_RESTART;
        libc::sigemptyset(&raw mut sa.sa_mask);
        if libc::sigaction(libc::SIGTERM, &sa, std::ptr::null_mut()) != 0 {
            return Err(io::Error::last_os_error());
        }
        if libc::sigaction(libc::SIGINT, &sa, std::ptr::null_mut()) != 0 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
}

/// Probes kernel Landlock ABI version (returns `0` if unsupported).
#[must_use]
pub fn detect_landlock_abi() -> u8 {
    // LANDLOCK_CREATE_RULESET_VERSION = 1 << 0
    // SAFETY: standard query-only Landlock syscall with null ruleset attribute pointer.
    let rc = unsafe {
        libc::syscall(
            libc::SYS_landlock_create_ruleset,
            std::ptr::null::<libc::c_void>(),
            0usize,
            1u32,
        )
    };
    if rc > 0 { rc.min(255) as u8 } else { 0 }
}

/// Detects whether current process's cgroup v2 directory exposes writable `cgroup.kill`.
#[must_use]
pub fn detect_cgroup_kill() -> bool {
    let Ok(txt) = fs::read_to_string("/proc/self/cgroup") else {
        return false;
    };
    let Some(rel) = txt
        .lines()
        .find_map(|l| l.strip_prefix("0::"))
        .map(str::trim)
    else {
        return false;
    };
    let rel_clean = rel.trim_start_matches('/');
    let path = if rel_clean.is_empty() {
        PathBuf::from("/sys/fs/cgroup/cgroup.kill")
    } else {
        PathBuf::from("/sys/fs/cgroup")
            .join(rel_clean)
            .join("cgroup.kill")
    };
    let Ok(cstr) = std::ffi::CString::new(path.to_string_lossy().as_bytes()) else {
        return false;
    };
    // SAFETY: NUL-terminated path passed to `access(W_OK)`.
    unsafe { libc::access(cstr.as_ptr(), libc::W_OK) == 0 }
}

/// Resolves Unix control socket path (`--standalone` > explicit `--sock` > `MCODE_SOCK` >
/// `/run/mcode/control.sock` if writable > `$XDG_RUNTIME_DIR/mcode/control.sock` > `/tmp/mcode-<uid>/control.sock`).
#[must_use]
pub fn resolve_sock_path(explicit: Option<&Path>, standalone: bool) -> PathBuf {
    if standalone {
        return PathBuf::from(format!("/tmp/mcode-test-{}.sock", std::process::id()));
    }
    if let Some(p) = explicit {
        return p.to_path_buf();
    }
    if let Ok(v) = std::env::var("MCODE_SOCK")
        && !v.trim().is_empty()
    {
        return PathBuf::from(v.trim());
    }
    if run_dir_writable() {
        return PathBuf::from("/run/mcode/control.sock");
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

fn run_dir_writable() -> bool {
    let dir = Path::new("/run/mcode");
    let probe = if dir.exists() { dir } else { Path::new("/run") };
    let Ok(cstr) = std::ffi::CString::new(probe.to_string_lossy().as_bytes()) else {
        return false;
    };
    // SAFETY: valid NUL-terminated path passed to `access(W_OK)`.
    unsafe { libc::access(cstr.as_ptr(), libc::W_OK) == 0 }
}

fn bind_unix_listener(path: &Path) -> Result<UnixListener> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
        let _ = fs::set_permissions(parent, fs::Permissions::from_mode(0o700));
    }
    if path.exists() {
        match UnixStream::connect(path) {
            Ok(_) => {
                return Err(Error::Session(format!(
                    "control socket {} already has a live daemon",
                    path.display()
                )));
            }
            Err(_) => {
                let _ = fs::remove_file(path);
            }
        }
    }
    let listener = UnixListener::bind(path)?;
    listener.set_nonblocking(true)?;
    let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o600));
    Ok(listener)
}

/// Runtime options used to boot `DaemonReactor`.
#[derive(Clone, Debug)]
pub struct DaemonConfig {
    pub sock_path: PathBuf,
    pub state_dir: PathBuf,
    pub standalone: bool,
    pub yolo: bool,
    pub default_model: String,
    pub default_effort: String,
    /// Declared upstreams from `config.json`; empty means no provider is configured.
    pub providers: Vec<crate::config::ProviderEntry>,
    pub default_provider: Option<String>,
    pub version: &'static str,
    pub workdir: PathBuf,
}

impl DaemonConfig {
    /// Resolves `(base_url, api_key)` for `model`: the provider that lists it,
    /// else the default provider, else the first provider. `None` when no
    /// provider is configured.
    fn upstream_for_model(&self, model: &str) -> Option<(&str, Option<&str>)> {
        let p = self
            .providers
            .iter()
            .find(|p| p.models.iter().any(|m| m.id == model))
            .or_else(|| {
                self.default_provider
                    .as_deref()
                    .and_then(|id| self.providers.iter().find(|p| p.id == id))
            })
            .or_else(|| self.providers.first())?;
        Some((&p.base_url, p.api_key.as_deref()))
    }
}

#[derive(Debug)]
struct TurnCursor {
    turn_id: u64,
    sent_reasoning: usize,
    sent_content: usize,
    last_seq: u64,
    sent_done: bool,
}

struct ClientConn {
    stream: UnixStream,
    fd: RawFd,
    rx_buf: Vec<u8>,
    rx_fds: VecDeque<(usize, OwnedFd)>,
    tx_buf: Vec<u8>,
    tx_fds: VecDeque<(usize, OwnedFd)>,
    tx_off: usize,
    caps: CapMatrix,
    subscribed_sessions: HashSet<u64>,
    cursors: Vec<TurnCursor>,
    closed: bool,
}

impl ClientConn {
    fn new(stream: UnixStream) -> io::Result<Self> {
        stream.set_nonblocking(true)?;
        let fd = stream.as_raw_fd();
        Ok(Self {
            stream,
            fd,
            rx_buf: Vec::new(),
            rx_fds: VecDeque::new(),
            tx_buf: Vec::new(),
            tx_fds: VecDeque::new(),
            tx_off: 0,
            caps: CapMatrix::daemon_default(),
            subscribed_sessions: HashSet::new(),
            cursors: Vec::new(),
            closed: false,
        })
    }

    fn pending_tx_len(&self) -> usize {
        self.tx_buf.len().saturating_sub(self.tx_off)
    }

    fn queue_bytes(&mut self, data: &[u8]) {
        self.tx_buf.extend_from_slice(data);
    }

    fn queue_bytes_with_fd(&mut self, data: &[u8], attached_fd: OwnedFd) {
        let offset = self.tx_buf.len();
        self.tx_buf.extend_from_slice(data);
        self.tx_fds.push_back((offset, attached_fd));
    }

    fn ensure_turn_cursor(&mut self, turn_id: u64) {
        if !self.cursors.iter().any(|c| c.turn_id == turn_id) {
            self.cursors.push(TurnCursor {
                turn_id,
                sent_reasoning: 0,
                sent_content: 0,
                last_seq: 0,
                sent_done: false,
            });
        }
    }

    fn flush_tx(&mut self) -> io::Result<()> {
        while self.tx_off < self.tx_buf.len() {
            let next_fd = self.tx_fds.front().map(|(off, _)| *off);
            if next_fd == Some(self.tx_off) {
                let mut limit = self
                    .tx_fds
                    .get(1)
                    .map_or(self.tx_buf.len(), |(off, _)| (*off).min(self.tx_buf.len()));
                if limit <= self.tx_off {
                    limit = self.tx_buf.len();
                }
                let (_, fd) = self.tx_fds.front().expect("checked front");
                match send_fd_with_bytes(self.fd, &self.tx_buf[self.tx_off..limit], fd.as_raw_fd())
                {
                    Ok(0) => {
                        self.closed = true;
                        break;
                    }
                    Ok(n) => {
                        self.tx_fds.pop_front();
                        self.tx_off += n;
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(e) => {
                        self.closed = true;
                        return Err(e);
                    }
                }
                continue;
            }
            let limit = next_fd.map_or(self.tx_buf.len(), |off| off.min(self.tx_buf.len()));
            if self.tx_off >= limit {
                self.tx_fds.pop_front();
                continue;
            }
            match self.stream.write(&self.tx_buf[self.tx_off..limit]) {
                Ok(0) => {
                    self.closed = true;
                    break;
                }
                Ok(n) => self.tx_off += n,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => {
                    self.closed = true;
                    return Err(e);
                }
            }
        }
        if self.tx_off == self.tx_buf.len() && !self.tx_buf.is_empty() {
            let consumed = self.tx_buf.len();
            self.tx_buf.clear();
            self.tx_off = 0;
            for (off, _) in self.tx_fds.iter_mut() {
                *off = off.saturating_sub(consumed);
            }
        }
        Ok(())
    }
}

struct RetainedTurn {
    turn_id: u64,
    session_id: u64,
    reasoning_buf: Vec<u8>,
    content_buf: Vec<u8>,
    seq: u64,
    status: TurnStatus,
    error_code: Option<ErrorCode>,
    message: Option<String>,
    finish_reason: Option<String>,
    usage: Usage,
    expires_at: Instant,
}

struct SessionToolCtx {
    session_id: u64,
    workdir_path: PathBuf,
    workdir: WorkdirHandle,
    sandbox: SandboxPlan,
    ext: Ext,
    mcp: RefCell<McpManager>,
}

enum ToolGate {
    Allow,
    Ask,
    Deny(String),
}

struct ParkedTurn {
    session_id: u64,
    turn_id: u64,
    reasoning_buf: Vec<u8>,
    content_buf: Vec<u8>,
    seq: u64,
    usage: Usage,
    calls: VecDeque<ToolCallMsg>,
    current: Option<ToolCallMsg>,
    awaiting_permission: Option<u64>,
}

/// Core event loop owning the Unix listener, client sockets, sessions, lazy TLS, and active HTTP turns.
pub struct DaemonReactor {
    pub cfg: DaemonConfig,
    epoll_fd: OwnedFd,
    listener: UnixListener,
    sig_read: OwnedFd,
    sessions: Box<SessionManager>,
    pool: IoSlotPool,
    tls: LazyTlsConfig,
    log: DiagLog,
    fd_table: Vec<FdEntry>,
    clients: Vec<ClientConn>,
    active_turns: Vec<TurnDriver>,
    retained_turns: Vec<RetainedTurn>,
    scratch: Option<IoSlot>,
    started_at: Instant,
    discovered: bool,
    landlock_abi: u8,
    cgroup_kill: bool,
    draining: bool,
    drain_deadline: Option<Instant>,
    runtime_cfg: RuntimeConfig,
    config_loaded: bool,
    permissions: PermissionBroker,
    tool_ctxs: Vec<SessionToolCtx>,
    parked_turns: Vec<ParkedTurn>,
    plan_modes: Vec<(u64, bool)>,
    session_allows: Vec<(u64, String)>,
    media: MediaStore,
    pub clean_sock_on_drop: bool,
}

impl Drop for DaemonReactor {
    fn drop(&mut self) {
        if self.clean_sock_on_drop {
            let _ = fs::remove_file(&self.cfg.sock_path);
            if self.cfg.standalone {
                let _ = fs::remove_dir_all(&self.cfg.state_dir);
            }
        }
    }
}

impl DaemonReactor {
    /// Binds socket, creates `epoll`, initializes session manager, and stops short of entering the loop.
    /// Cold boot keeps `IoSlotPool` empty (`0 B`) and `LazyTlsConfig` uninitialized (`None`).
    pub fn bind(cfg: DaemonConfig, sig_read: OwnedFd) -> Result<Self> {
        let media = MediaStore::new(cfg.state_dir.join("media"))?;
        let listener = bind_unix_listener(&cfg.sock_path)?;
        // SAFETY: `epoll_create1(EPOLL_CLOEXEC)` takes flags only.
        let ep_raw = unsafe { libc::epoll_create1(libc::EPOLL_CLOEXEC) };
        if ep_raw < 0 {
            return Err(io::Error::last_os_error().into());
        }
        // SAFETY: freshly created epoll fd.
        let epoll_fd = unsafe { OwnedFd::from_raw_fd(ep_raw) };

        let sessions = Box::new(SessionManager::new(
            cfg.state_dir.clone(),
            cfg.default_model.clone(),
            cfg.default_effort.clone(),
        ));

        let mut reactor = Self {
            cfg,
            epoll_fd,
            listener,
            sig_read,
            sessions,
            pool: IoSlotPool::new(),
            tls: LazyTlsConfig::new(),
            log: DiagLog::new(),
            fd_table: Vec::new(),
            clients: Vec::new(),
            active_turns: Vec::new(),
            retained_turns: Vec::new(),
            scratch: None,
            started_at: Instant::now(),
            discovered: false,
            landlock_abi: detect_landlock_abi(),
            cgroup_kill: detect_cgroup_kill(),
            draining: false,
            drain_deadline: None,
            runtime_cfg: RuntimeConfig::default(),
            config_loaded: false,
            permissions: PermissionBroker::new(),
            tool_ctxs: Vec::new(),
            parked_turns: Vec::new(),
            plan_modes: Vec::new(),
            session_allows: Vec::new(),
            media,
            clean_sock_on_drop: true,
        };
        let list_fd = reactor.listener.as_raw_fd();
        let sig_fd = reactor.sig_read.as_raw_fd();
        reactor.epoll_add(
            list_fd,
            TAG_LISTENER,
            libc::EPOLLIN as u32,
            FdKind::ControlSock,
            0,
            0,
        )?;
        reactor.epoll_add(
            sig_fd,
            TAG_SIGPIPE,
            libc::EPOLLIN as u32,
            FdKind::NotifyEventFd,
            0,
            0,
        )?;
        Ok(reactor)
    }

    fn set_fd_entry(&mut self, fd: RawFd, kind: FdKind, session_idx: u16, generation: u32) {
        if fd < 0 {
            return;
        }
        let idx = fd as usize;
        if self.fd_table.len() <= idx {
            self.fd_table.resize(idx + 1, FdEntry::unused());
        }
        self.fd_table[idx] = FdEntry {
            session_idx,
            kind,
            _pad: 0,
            generation,
        };
    }

    fn epoll_add(
        &mut self,
        fd: RawFd,
        token: u64,
        events: u32,
        kind: FdKind,
        session_idx: u16,
        generation: u32,
    ) -> Result<()> {
        let mut ev = libc::epoll_event { events, u64: token };
        // SAFETY: `epoll_fd` and `fd` are open valid descriptors.
        if unsafe {
            libc::epoll_ctl(
                self.epoll_fd.as_raw_fd(),
                libc::EPOLL_CTL_ADD,
                fd,
                &raw mut ev,
            )
        } != 0
        {
            return Err(io::Error::last_os_error().into());
        }
        self.set_fd_entry(fd, kind, session_idx, generation);
        Ok(())
    }

    fn epoll_mod(&self, fd: RawFd, token: u64, events: u32) {
        let mut ev = libc::epoll_event { events, u64: token };
        // SAFETY: `epoll_fd` and `fd` remain open while registered.
        let _ = unsafe {
            libc::epoll_ctl(
                self.epoll_fd.as_raw_fd(),
                libc::EPOLL_CTL_MOD,
                fd,
                &raw mut ev,
            )
        };
    }

    fn epoll_del(&mut self, fd: RawFd) {
        if fd < 0 {
            return;
        }
        // SAFETY: called strictly before `close(fd)` / dropping the owning socket.
        let _ = unsafe {
            libc::epoll_ctl(
                self.epoll_fd.as_raw_fd(),
                libc::EPOLL_CTL_DEL,
                fd,
                std::ptr::null_mut(),
            )
        };
        if let Some(slot) = self.fd_table.get_mut(fd as usize) {
            *slot = FdEntry::unused();
        }
    }

    fn next_epoll_timeout_ms(&self, now: Instant) -> libc::c_int {
        let mut min_dur: Option<Duration> = None;
        let mut track = |deadline: Instant| {
            let d = deadline.saturating_duration_since(now);
            min_dur = Some(match min_dur {
                Some(cur) => cur.min(d),
                None => d,
            });
        };
        for t in &self.active_turns {
            if let Some(d) = t.retry_deadline() {
                track(d);
            }
        }
        for r in &self.retained_turns {
            track(r.expires_at);
        }
        if let Some(d) = self.drain_deadline {
            track(d);
        }
        if let Some(d) = self.permissions.next_deadline() {
            track(d);
        }
        match min_dur {
            None => -1,
            Some(d) => (d.as_millis().min(1000) as libc::c_int).max(1),
        }
    }

    /// Runs the `epoll` loop until graceful shutdown (`sig_read` triggers and active work drains).
    pub fn run(&mut self) -> Result<()> {
        let mut events = [libc::epoll_event { events: 0, u64: 0 }; 64];
        loop {
            let now = Instant::now();
            self.poll_timers(now);
            self.flush_all_clients();
            self.prune_closed_clients();
            self.prune_retained_turns(now);

            if self.draining {
                let pending_io = !self.active_turns.is_empty()
                    || self.clients.iter().any(|c| c.pending_tx_len() > 0);
                if !pending_io {
                    break;
                }
                if let Some(dl) = self.drain_deadline
                    && now >= dl
                {
                    self.force_cancel_on_shutdown();
                    self.flush_all_clients();
                    break;
                }
            }

            let timeout_ms = self.next_epoll_timeout_ms(Instant::now());
            // SAFETY: valid `epoll_fd` and non-empty `events` buffer.
            let n = unsafe {
                libc::epoll_wait(
                    self.epoll_fd.as_raw_fd(),
                    events.as_mut_ptr(),
                    events.len() as libc::c_int,
                    timeout_ms,
                )
            };
            if n < 0 {
                let e = io::Error::last_os_error();
                if e.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(e.into());
            }
            for ev in &events[..n as usize] {
                self.dispatch_event(ev.u64, ev.events);
            }
        }
        self.sessions.sync_all();
        Ok(())
    }

    fn dispatch_event(&mut self, token: u64, mask: u32) {
        if token == TAG_LISTENER {
            self.accept_clients();
            return;
        }
        if token == TAG_SIGPIPE {
            self.drain_sig_pipe();
            return;
        }
        let fd = (token & 0xffff_ffff) as RawFd;
        if (token & TAG_HTTP) == TAG_HTTP {
            self.handle_http_event(fd, mask);
        } else if (token & TAG_CLIENT) == TAG_CLIENT {
            self.handle_client_event(fd, mask);
        }
    }

    fn accept_clients(&mut self) {
        loop {
            match self.listener.accept() {
                Ok((stream, _)) => {
                    if self.draining {
                        drop(stream);
                        continue;
                    }
                    match ClientConn::new(stream) {
                        Ok(c) => {
                            let fd = c.fd;
                            if self
                                .epoll_add(
                                    fd,
                                    TAG_CLIENT | (fd as u64),
                                    (libc::EPOLLIN | libc::EPOLLRDHUP) as u32,
                                    FdKind::ClientSock,
                                    0,
                                    0,
                                )
                                .is_ok()
                            {
                                self.clients.push(c);
                            }
                        }
                        Err(e) => self.log.log("ERROR", 0, &format!("accept setup: {e}")),
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => {
                    self.log.log("ERROR", 0, &format!("listener accept: {e}"));
                    break;
                }
            }
        }
    }

    fn drain_sig_pipe(&mut self) {
        let mut buf = [0u8; 64];
        loop {
            // SAFETY: non-blocking read from open self-pipe descriptor.
            let n = unsafe {
                libc::read(
                    self.sig_read.as_raw_fd(),
                    buf.as_mut_ptr().cast::<libc::c_void>(),
                    buf.len(),
                )
            };
            if n <= 0 {
                break;
            }
        }
        if !self.draining {
            self.draining = true;
            self.drain_deadline = Some(Instant::now() + Duration::from_millis(SHUTDOWN_DRAIN_MS));
            self.log
                .log("INFO", 0, "SIGTERM/SIGINT graceful drain started");
        }
    }

    fn handle_client_event(&mut self, fd: RawFd, mask: u32) {
        let Some(pos) = self.clients.iter().position(|c| c.fd == fd) else {
            return;
        };
        if (mask & libc::EPOLLIN as u32) != 0 {
            self.read_client_lines(pos);
        }
        if let Some(c) = self.clients.get_mut(pos)
            && ((mask & libc::EPOLLOUT as u32) != 0 || c.pending_tx_len() > 0)
            && !c.closed
        {
            let _ = c.flush_tx();
        }
        if let Some(c) = self.clients.get(pos)
            && (mask & (libc::EPOLLERR | libc::EPOLLHUP | libc::EPOLLRDHUP) as u32) != 0
            && c.rx_buf.is_empty()
            && c.pending_tx_len() == 0
        {
            self.clients[pos].closed = true;
        }
    }

    fn read_client_lines(&mut self, pos: usize) {
        let mut tmp = [0u8; 8192];
        loop {
            let read_res = {
                let c = &mut self.clients[pos];
                if c.closed {
                    return;
                }
                recv_bytes_with_fds(c.fd, &mut tmp)
            };
            match read_res {
                Ok((0, _fds)) => {
                    self.clients[pos].closed = true;
                    break;
                }
                Ok((n, fds)) => {
                    const MAX_PENDING_RX_FDS: usize = 8;
                    if self.clients[pos].rx_fds.len() + fds.len() > MAX_PENDING_RX_FDS {
                        self.clients[pos].rx_fds.clear();
                        self.clients[pos].rx_buf.clear();
                        self.clients[pos].closed = true;
                        return;
                    }
                    let base = self.clients[pos].rx_buf.len();
                    self.clients[pos].rx_buf.extend_from_slice(&tmp[..n]);
                    for fd in fds {
                        self.clients[pos].rx_fds.push_back((base, fd));
                    }
                    loop {
                        let line_opt = {
                            let c = &mut self.clients[pos];
                            let rx = &mut c.rx_buf;
                            rx.iter().position(|&b| b == b'\n').map(|nl| {
                                let end = nl + 1;
                                let line: Vec<u8> = rx.drain(..end).collect();
                                let mut attached = None;
                                if let Some(&(off, _)) = c.rx_fds.front()
                                    && off < end
                                {
                                    attached = c.rx_fds.pop_front().map(|(_, fd)| fd);
                                }
                                for (off, _) in c.rx_fds.iter_mut() {
                                    *off = off.saturating_sub(end);
                                }
                                (line, attached)
                            })
                        };
                        match line_opt {
                            Some((line, fd)) => self.process_client_line(pos, &line, fd),
                            None => {
                                if self.clients[pos].rx_buf.len() > MAX_MCD_LINE {
                                    self.send_error_to_client(
                                        pos,
                                        None,
                                        ErrorCode::BadRequest,
                                        "request line exceeds MAX_MCD_LINE",
                                    );
                                    self.clients[pos].rx_buf.clear();
                                    self.clients[pos].rx_fds.clear();
                                    self.clients[pos].closed = true;
                                }
                                break;
                            }
                        }
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(_) => {
                    self.clients[pos].closed = true;
                    break;
                }
            }
        }
    }

    fn take_scratch(&mut self) -> IoSlot {
        match self.scratch.take() {
            Some(s) => s,
            None => IoSlot::alloc().expect("allocate scratch IoSlot"),
        }
    }

    fn send_error_to_client(
        &mut self,
        client_idx: usize,
        id: Option<u64>,
        code: ErrorCode,
        msg: &str,
    ) {
        let mut slot = self.take_scratch();
        let out = &mut slot.as_mut_slice()[..MAX_MCD_LINE];
        if let Ok(n) = write_error(out, id, code, msg) {
            self.clients[client_idx].queue_bytes(&out[..n]);
        }
        self.scratch = Some(slot);
    }

    #[inline(never)]
    fn process_client_line(&mut self, cidx: usize, line: &[u8], attached_fd: Option<OwnedFd>) {
        let env = match parse_request_line(line) {
            Ok(e) => e,
            Err(code) => {
                self.send_error_to_client(cidx, None, code, "invalid mcd/1 request");
                return;
            }
        };
        let req_id = env.id.unwrap_or(0);
        let mut slot = self.take_scratch();
        let out = &mut slot.as_mut_slice()[..MAX_MCD_LINE];

        let res: Result<usize> = match env.method {
            Method::Hello => parse_hello_params(env.params_raw)
                .map_err(|c| Error::Mcd(c, "invalid hello params".into()))
                .and_then(|hp| {
                    let negotiated = CapMatrix::negotiate(hp.caps, CapMatrix::daemon_default());
                    self.clients[cidx].caps = negotiated;
                    write_hello_result(
                        out,
                        req_id,
                        self.cfg.version,
                        self.landlock_abi,
                        self.cgroup_kill,
                        self.cfg.yolo,
                        &negotiated,
                    )
                    .map_err(|c| Error::Mcd(c, "hello response overflow".into()))
                }),
            Method::Health => {
                let mem = read_smaps_rollup();
                let (active, idle) = self.sessions.counts();
                let snap = HealthSnapshot {
                    daemon_version: self.cfg.version,
                    uptime_ms: self.started_at.elapsed().as_millis() as u64,
                    landlock_abi: self.landlock_abi,
                    cgroup_kill: self.cgroup_kill,
                    yolo: self.cfg.yolo,
                    wal_bytes: self.sessions.total_wal_bytes(),
                    sessions_active: active,
                    sessions_idle: idle,
                    rss_kb: mem.rss_kb,
                    pss_kb: mem.pss_kb,
                    uss_kb: mem.uss_kb,
                };
                write_health_result(out, req_id, &snap)
                    .map_err(|c| Error::Mcd(c, "health response overflow".into()))
            }
            Method::LogsTail => parse_logs_tail(env.params_raw)
                .map_err(|c| Error::Mcd(c, "invalid logs.tail params".into()))
                .and_then(|p| {
                    let entries = self.log.tail(p.since_seq, p.limit as usize);
                    let views: Vec<LogEntryView<'_>> = entries
                        .iter()
                        .map(|e| LogEntryView {
                            seq: e.seq,
                            ts_ms: e.ts_ms,
                            level: e.level,
                            session_id: e.session_id,
                            msg: &e.msg,
                        })
                        .collect();
                    write_logs_tail_result(out, req_id, &views)
                        .map_err(|c| Error::Mcd(c, "logs.tail overflow".into()))
                }),
            Method::AuditTail => parse_audit_tail(env.params_raw)
                .map_err(|c| Error::Mcd(c, "invalid audit.tail params".into()))
                .and_then(|p| {
                    let sidx = self.sessions.resolve_idx(Some(p.session_id), None)?;
                    let rows =
                        self.sessions.sessions[sidx].audit_tail(p.since_lsn, p.limit as usize)?;
                    let views = SessionManager::collect_audit_views(&rows);
                    write_audit_tail_result(out, req_id, p.session_id, &views)
                        .map_err(|c| Error::Mcd(c, "audit.tail overflow".into()))
                }),
            Method::SessionOpen | Method::SessionCreate => {
                if self.draining {
                    Err(Error::Mcd(ErrorCode::Busy, "daemon shutting down".into()))
                } else {
                    self.handle_session_open(
                        cidx,
                        req_id,
                        env.method == Method::SessionCreate,
                        env.params_raw,
                        out,
                    )
                }
            }
            Method::SessionList => self.handle_session_list(req_id, out),
            Method::McpList => self.handle_mcp_list(req_id, out),
            Method::SessionRemove => self.handle_session_remove(req_id, env.params_raw, out),
            Method::SessionClose => self.handle_session_close(req_id, env.params_raw, out),
            Method::SessionRename => self.handle_session_rename(req_id, env.params_raw, out),
            Method::SessionCompact | Method::SessionUndo | Method::SessionClear => {
                self.handle_session_wal_op(req_id, env.method, env.params_raw, out)
            }
            Method::SessionUndoTo => self.handle_session_undo_to(req_id, env.params_raw, out),
            Method::SessionMessages => self.handle_session_messages(req_id, env.params_raw, out),
            Method::SessionFork => self.handle_session_fork(req_id, env.params_raw, out),
            Method::SessionQueueList => self.handle_session_queue_list(req_id, env.params_raw, out),
            Method::TurnSend => {
                if self.draining {
                    Err(Error::Mcd(ErrorCode::Busy, "daemon shutting down".into()))
                } else {
                    self.handle_turn_send(cidx, req_id, env.params_raw, out)
                }
            }
            Method::TurnCancel => self.handle_turn_cancel(req_id, env.params_raw, out),
            Method::ModelList => {
                // Discover real metadata from the providers' catalogs once,
                // lazily, so cold boot stays TLS-free. Best effort.
                if !self.discovered {
                    self.discovered = true;
                    if std::env::var("MCODE_DISCOVER").ok().as_deref() != Some("0")
                        && let Err(e) =
                            crate::discover::refresh(&mut self.cfg.providers, &mut self.tls)
                    {
                        eprintln!("mcode-daemon: provider discovery skipped: {e}");
                    }
                }
                let mut entries: Vec<ModelEntry<'_>> = Vec::new();
                let effort_owned: Vec<Vec<&str>> = self
                    .cfg
                    .providers
                    .iter()
                    .flat_map(|p| p.models.iter())
                    .map(|m| m.efforts.iter().map(String::as_str).collect())
                    .collect();
                let mut ei = 0;
                for p in &self.cfg.providers {
                    for m in &p.models {
                        if entries.iter().any(|e| e.id == m.id) {
                            ei += 1;
                            continue;
                        }
                        entries.push(ModelEntry {
                            id: &m.id,
                            context_window: m.context_window,
                            input_limit: m.input_limit,
                            max_output: m.max_output,
                            supports_reasoning: m.supports_reasoning,
                            supports_tools: m.supports_tools,
                            input: m.input,
                            output: m.output,
                            temperature: m.temperature,
                            efforts: &effort_owned[ei],
                        });
                        ei += 1;
                    }
                }
                if let Some(pos) = entries.iter().position(|e| e.id == self.cfg.default_model) {
                    entries.rotate_left(pos);
                }
                write_model_list_result(out, req_id, &entries)
                    .map_err(|c| Error::Mcd(c, "model.list overflow".into()))
            }
            Method::ModelGet => parse_session_selector(env.params_raw)
                .map_err(|c| Error::Mcd(c, "invalid selector".into()))
                .and_then(|sel| {
                    let mut buf = [0u8; 256];
                    let name = resolve_opt_name(sel.name, &mut buf)?;
                    let sidx = self.sessions.resolve_idx(sel.session_id, name)?;
                    let s = &self.sessions.sessions[sidx];
                    write_model_state_result(out, req_id, s.session_id, &s.model, &s.effort)
                        .map_err(|c| Error::Mcd(c, "model.get overflow".into()))
                }),
            Method::ModelSet => self.handle_model_set(req_id, env.params_raw, out),
            Method::EffortSet => self.handle_effort_set(req_id, env.params_raw, out),
            Method::MetricsSnapshot => parse_session_selector(env.params_raw)
                .map_err(|c| Error::Mcd(c, "invalid selector".into()))
                .and_then(|sel| {
                    let mut buf = [0u8; 256];
                    let name = resolve_opt_name(sel.name, &mut buf)?;
                    let sidx = self.sessions.resolve_idx(sel.session_id, name)?;
                    let s = &self.sessions.sessions[sidx];
                    write_metrics_snapshot_result(
                        out,
                        req_id,
                        s.session_id,
                        &s.metrics,
                        s.writer.committed_len(),
                    )
                    .map_err(|c| Error::Mcd(c, "metrics.snapshot overflow".into()))
                }),
            Method::PermissionsReply => self.handle_permissions_reply(req_id, env.params_raw, out),
            Method::PermissionsGet => self.handle_permissions_get(req_id, out),
            Method::PlanGet => self.handle_plan_get(req_id, env.params_raw, out),
            Method::PlanSet => self.handle_plan_set(req_id, env.params_raw, out),
            Method::MediaIngest => (|| -> Result<usize> {
                let p = parse_media_ingest(env.params_raw)
                    .map_err(|c| Error::Mcd(c, "invalid media.ingest params".into()))?;
                let fd = attached_fd.ok_or_else(|| {
                    Error::Mcd(
                        ErrorCode::BadRequest,
                        "media.ingest requires a payload fd attached via SCM_RIGHTS".into(),
                    )
                })?;
                let bytes = read_regular_fd_capped(fd, MAX_MEDIA_BYTES)?;
                let mut name_buf = [0u8; 256];
                let name = match p.name {
                    Some(n) => Some(n.unescape_into(&mut name_buf).map_err(|_| {
                        Error::Mcd(
                            ErrorCode::BadRequest,
                            "media name is invalid or too long".into(),
                        )
                    })?),
                    None => None,
                };
                let meta = self.media.insert_named(&bytes, name)?;
                let text = if p.extract_text {
                    Some(crate::media::extract_text(
                        meta.kind,
                        &bytes,
                        &self.cfg.workdir,
                    )?)
                } else {
                    None
                };
                write_media_ingest_result_text(
                    out,
                    req_id,
                    meta.id,
                    meta.mime,
                    meta.size as u64,
                    text.as_deref(),
                )
                .map_err(|c| Error::Mcd(c, "media.ingest overflow".into()))
            })(),
            Method::MediaFetch => parse_media_fetch(env.params_raw)
                .map_err(|c| Error::Mcd(c, "invalid media.fetch params".into()))
                .and_then(|p| {
                    let (bytes, meta) = self.media.fetch(p.media_id)?;
                    let fd = create_sealed_memfd("mcode-media", &bytes)?;
                    let n =
                        write_media_fetch_result(out, req_id, meta.id, meta.mime, meta.size as u64)
                            .map_err(|c| Error::Mcd(c, "media.fetch overflow".into()))?;
                    self.clients[cidx].queue_bytes_with_fd(&out[..n], fd);
                    Ok(0)
                }),
        };

        match res {
            Ok(n) => {
                self.clients[cidx].queue_bytes(&out[..n]);
                self.scratch = Some(slot);
            }
            Err(e) => {
                self.scratch = Some(slot);
                let code = e.code();
                let msg = e.to_string();
                if code == ErrorCode::Internal {
                    self.log.log("ERROR", 0, &msg);
                }
                self.send_error_to_client(cidx, env.id, code, &msg);
            }
        }
    }

    fn ensure_runtime_cfg(&mut self) -> Result<()> {
        if !self.config_loaded {
            self.runtime_cfg = load_config(&self.cfg.workdir)?;
            self.config_loaded = true;
        }
        Ok(())
    }

    fn is_plan_on(&self, session_id: u64) -> bool {
        self.plan_modes
            .iter()
            .find(|(s, _)| *s == session_id)
            .is_some_and(|(_, v)| *v)
    }

    fn set_plan_on(&mut self, session_id: u64, on: bool) {
        if let Some(e) = self.plan_modes.iter_mut().find(|(s, _)| *s == session_id) {
            e.1 = on;
        } else {
            self.plan_modes.push((session_id, on));
        }
    }

    fn ensure_tool_ctx(&mut self, session_id: u64) -> Result<usize> {
        if let Some(i) = self
            .tool_ctxs
            .iter()
            .position(|c| c.session_id == session_id)
        {
            return Ok(i);
        }
        self.ensure_runtime_cfg()?;
        let wd = self.cfg.workdir.clone();
        std::fs::create_dir_all(&wd)?;
        let sandbox = SandboxPlan::prepare(&wd, false)?;
        let workdir = WorkdirHandle::open(
            &wd,
            self.runtime_cfg.allow_outside_reads,
            &self.cfg.state_dir.join("locks"),
        )?;
        let mut ext = Ext {
            skills: discover_skills_in(&skill_roots(&wd)),
            ..Ext::default()
        };
        let plugin_specs: Vec<PluginSpec> = self
            .runtime_cfg
            .plugins
            .iter()
            .filter_map(|raw| {
                let mut it = raw.split_whitespace();
                let command = it.next()?.to_string();
                Some(PluginSpec {
                    command,
                    args: it.map(str::to_string).collect(),
                })
            })
            .collect();
        if !plugin_specs.is_empty() {
            let (pt, skipped) = discover_plugins(&wd, &plugin_specs);
            ext.plugin_tools = pt;
            ext.skipped_plugins = skipped;
        }
        let mcp = if self.runtime_cfg.mcp_servers.is_empty() {
            McpManager::default()
        } else {
            McpManager::start_all(&self.runtime_cfg.mcp_servers, &wd, &sandbox)
        };
        ext.mcp_skipped = mcp.startup_errors.len();
        ext.mcp_tools = mcp
            .tools
            .iter()
            .map(|t| McpTool {
                exposed_name: t.exposed.clone(),
                description: t.description.clone(),
                parameters: t.input_schema_json.clone(),
            })
            .collect();
        self.tool_ctxs.push(SessionToolCtx {
            session_id,
            workdir_path: wd,
            workdir,
            sandbox,
            ext,
            mcp: RefCell::new(mcp),
        });
        Ok(self.tool_ctxs.len() - 1)
    }

    fn tools_json_for_session(&mut self, session_id: u64) -> Vec<u8> {
        match self.ensure_tool_ctx(session_id) {
            Ok(i) => tools_json_for(&self.tool_ctxs[i].ext),
            Err(e) => {
                self.log
                    .log("ERROR", session_id, &format!("tool ctx init failed: {e}"));
                crate::tools::TOOLS_JSON.to_vec()
            }
        }
    }

    fn send_permissions_prompt(
        &mut self,
        session_id: u64,
        permission_id: u64,
        tool: &str,
        subject: &str,
        expires_at_ms: u64,
    ) {
        let mut slot = self.take_scratch();
        let out = &mut slot.as_mut_slice()[..MAX_MCD_LINE];
        if let Ok(n) =
            write_permissions_prompt(out, permission_id, session_id, tool, subject, expires_at_ms)
        {
            for c in &mut self.clients {
                if !c.closed && c.subscribed_sessions.contains(&session_id) {
                    c.queue_bytes(&out[..n]);
                }
            }
        }
        self.scratch = Some(slot);
    }

    fn handle_permissions_get(&mut self, req_id: u64, out: &mut [u8]) -> Result<usize> {
        let mut w = FixedBuf::new(out);
        let pending = self.permissions.pending();
        (|| -> std::result::Result<(), mcode_core::json_scan::JsonError> {
            w.write_bytes(b"{\"id\":")?;
            w.write_u64(req_id)?;
            w.write_bytes(b",\"result\":{\"pending\":[")?;
            for (i, p) in pending.iter().enumerate() {
                if i > 0 {
                    w.push(b',')?;
                }
                w.write_bytes(b"{\"permission_id\":")?;
                w.write_u64(p.permission_id)?;
                w.write_bytes(b",\"session_id\":")?;
                w.write_u64(p.session_id)?;
                w.write_bytes(b",\"turn_id\":")?;
                w.write_u64(p.turn_id)?;
                w.write_bytes(b",\"tool\":")?;
                w.write_json_str(&p.tool)?;
                w.write_bytes(b",\"subject\":")?;
                w.write_json_str(&p.subject)?;
                w.write_bytes(b",\"expires_in_ms\":")?;
                let rem = p
                    .expires_at
                    .saturating_duration_since(Instant::now())
                    .as_millis() as u64;
                w.write_u64(rem)?;
                w.push(b'}')?;
            }
            w.write_bytes(b"]}}\n")
        })()
        .map_err(|_| Error::Mcd(ErrorCode::Internal, "permissions.get overflow".into()))?;
        Ok(w.len())
    }

    fn handle_permissions_reply(
        &mut self,
        req_id: u64,
        params_raw: &[u8],
        out: &mut [u8],
    ) -> Result<usize> {
        let p = parse_permissions_reply(params_raw)
            .map_err(|c| Error::Mcd(c, "invalid permissions.reply".into()))?;
        let (status, dec_str) = match self.permissions.reply(p.permission_id, p.decision) {
            ReplyOutcome::Resolved(pending, decision) => {
                self.apply_permission_decision(&pending, decision);
                ("resolved", decision.as_str())
            }
            ReplyOutcome::AlreadyHandled => ("already_handled", p.decision.as_str()),
            ReplyOutcome::NotFound => {
                return Err(Error::Mcd(
                    ErrorCode::NotFound,
                    format!("unknown permission_id {}", p.permission_id),
                ));
            }
        };
        let mut w = FixedBuf::new(out);
        (|| -> std::result::Result<(), mcode_core::json_scan::JsonError> {
            w.write_bytes(b"{\"id\":")?;
            w.write_u64(req_id)?;
            w.write_bytes(b",\"result\":{\"permission_id\":")?;
            w.write_u64(p.permission_id)?;
            w.write_bytes(b",\"decision\":")?;
            w.write_json_str(dec_str)?;
            w.write_bytes(b",\"status\":")?;
            w.write_json_str(status)?;
            w.write_bytes(b"}}\n")
        })()
        .map_err(|_| Error::Mcd(ErrorCode::Internal, "permissions.reply overflow".into()))?;
        Ok(w.len())
    }

    fn apply_permission_decision(
        &mut self,
        pending: &PendingPermission,
        decision: PermissionDecision,
    ) {
        let Some(idx) = self
            .parked_turns
            .iter()
            .position(|pt| pt.awaiting_permission == Some(pending.permission_id))
        else {
            return;
        };
        let mut pt = self.parked_turns.remove(idx);
        pt.awaiting_permission = None;
        if decision == PermissionDecision::Deny {
            pt.current = None;
            self.commit_tool_result_for(
                pt.session_id,
                pending.call_id.clone(),
                "error: permission denied by user".into(),
            );
        } else if decision == PermissionDecision::AllowSession {
            self.session_allows
                .push((pending.session_id, pending.tool.clone()));
        }
        self.parked_turns.push(pt);
        let idx = self.parked_turns.len() - 1;
        self.drive_parked_turn(idx);
    }

    fn commit_tool_result_for(&mut self, session_id: u64, call_id: String, text: String) {
        if let Some(sidx) = self
            .sessions
            .sessions
            .iter()
            .position(|s| s.session_id == session_id)
        {
            let wal_max = self.sessions.wal_max_bytes;
            let _ = self.sessions.sessions[sidx].commit_tool_result(call_id, text, wal_max);
        }
    }

    fn execute_tool_call(&mut self, session_id: u64, call: &ToolCallMsg) -> String {
        let ctx_idx = match self.ensure_tool_ctx(session_id) {
            Ok(i) => i,
            Err(e) => return format!("error: tool sandbox unavailable: {e}"),
        };
        let Some(sidx) = self
            .sessions
            .sessions
            .iter()
            .position(|s| s.session_id == session_id)
        else {
            return "error: session closed".into();
        };
        let session_dir = self.sessions.sessions[sidx].dir.clone();
        let hooks = self.runtime_cfg.hooks.pre_tool.clone();
        let ctx = &self.tool_ctxs[ctx_idx];
        let env = ToolEnv {
            session_dir: &session_dir,
            workdir_path: &ctx.workdir_path,
            workdir: &ctx.workdir,
            sandbox: &ctx.sandbox,
            ext: &ctx.ext,
            mcp: &ctx.mcp,
            depth: 0,
        };
        if let Some(blocked) = pre_tool_blocked(&env, &hooks, &call.name, call.arguments.as_bytes())
        {
            return blocked.text;
        }
        dispatch_tool(&env, &call.name, call.arguments.as_bytes()).text
    }

    fn tool_permission_decision(&mut self, session_id: u64, call: &ToolCallMsg) -> ToolGate {
        if self.is_plan_on(session_id) {
            if crate::tools::plan_denied(&call.name) {
                return ToolGate::Deny(format!(
                    "error: plan mode is read-only: {} is disabled; use read_file, list_dir or grep, or plan.set off",
                    call.name
                ));
            }
            if let Ok(idx) = self.ensure_tool_ctx(session_id)
                && crate::tools::plan_denied_ext(&call.name, &self.tool_ctxs[idx].ext)
            {
                return ToolGate::Deny(format!(
                    "error: plan mode is read-only: {} is disabled; use read_file, list_dir or grep, or plan.set off",
                    call.name
                ));
            }
        }
        let subject = tool_subject(&call.name, call.arguments.as_bytes());
        match self.runtime_cfg.permissions.decision(&call.name, &subject) {
            Decision::Allow => ToolGate::Allow,
            Decision::Deny => ToolGate::Deny("error: permission denied by policy".into()),
            Decision::Ask => {
                if self
                    .session_allows
                    .iter()
                    .any(|(s, t)| *s == session_id && t == &call.name)
                {
                    return ToolGate::Allow;
                }
                if self.cfg.yolo {
                    if let Some(sidx) = self
                        .sessions
                        .sessions
                        .iter()
                        .position(|s| s.session_id == session_id)
                    {
                        let detail = format!("yolo auto-approved {}: {}", call.name, subject);
                        let _ = self.sessions.sessions[sidx].record_audit("yolo_allow", &detail);
                    }
                    return ToolGate::Allow;
                }
                ToolGate::Ask
            }
        }
    }

    fn drive_parked_turn(&mut self, idx: usize) {
        let mut pt = self.parked_turns.remove(idx);
        loop {
            if pt.awaiting_permission.is_some() {
                self.parked_turns.push(pt);
                return;
            }
            if let Some(call) = pt.current.take() {
                let text = self.execute_tool_call(pt.session_id, &call);
                self.commit_tool_result_for(pt.session_id, call.id, text);
                continue;
            }
            let Some(call) = pt.calls.pop_front() else {
                self.resume_parked_turn(pt);
                return;
            };
            match self.tool_permission_decision(pt.session_id, &call) {
                ToolGate::Allow => pt.current = Some(call),
                ToolGate::Deny(msg) => {
                    self.commit_tool_result_for(pt.session_id, call.id, msg);
                }
                ToolGate::Ask => {
                    let sid = pt.session_id;
                    let tid = pt.turn_id;
                    let subject = tool_subject(&call.name, call.arguments.as_bytes());
                    let timeout_s = self.runtime_cfg.prompt_timeout_s;
                    let (pid, expires_ms) = self.permissions.insert(
                        sid,
                        tid,
                        call.id.clone(),
                        call.name.clone(),
                        subject.clone(),
                        timeout_s,
                    );
                    pt.current = Some(call.clone());
                    pt.awaiting_permission = Some(pid);
                    self.send_permissions_prompt(sid, pid, &call.name, &subject, expires_ms);
                    self.parked_turns.push(pt);
                    return;
                }
            }
        }
    }

    fn resume_parked_turn(&mut self, mut pt: ParkedTurn) {
        let Some(sidx) = self
            .sessions
            .sessions
            .iter()
            .position(|s| s.session_id == pt.session_id)
        else {
            return;
        };
        let tools = self.tools_json_for_session(pt.session_id);
        let model = self.sessions.sessions[sidx].model.clone();
        let Some((base_url, api_key)) = self.cfg.upstream_for_model(&model) else {
            self.finish_parked_error(
                pt,
                ErrorCode::Internal,
                "no provider configured for model".to_string(),
            );
            return;
        };
        let Ok(base_url) = BaseUrl::parse(base_url) else {
            self.finish_parked_error(
                pt,
                ErrorCode::Internal,
                "invalid provider base url".to_string(),
            );
            return;
        };
        let req_bytes = match build_chat_http_request_with_media(
            &base_url,
            api_key,
            &model,
            &self.sessions.sessions[sidx].messages,
            None,
            Some(&tools),
            Some(&mut self.media),
            &self.cfg.workdir,
            Some(&self.sessions.sessions[sidx].effort),
        ) {
            Ok(b) => b,
            Err(e) => {
                self.finish_parked_error(pt, e.code(), e.to_string());
                return;
            }
        };
        let io_slot = match self.pool.acquire() {
            Ok(s) => s,
            Err(e) => {
                self.finish_parked_error(pt, ErrorCode::Internal, e.to_string());
                return;
            }
        };
        let slot_idx = self.sessions.sessions[sidx].slot_idx;
        let generation = self.sessions.sessions[sidx].generation;
        if let Some(slot) = self.sessions.slab.slots.get_mut(slot_idx as usize) {
            slot.state = SessionState::Connect;
        }
        separate_iteration(&mut pt.reasoning_buf);
        separate_iteration(&mut pt.content_buf);
        let content_start = pt.content_buf.len();
        self.push_turn_reset_to_subscribers(pt.session_id, pt.turn_id);
        let mut drv = TurnDriver::new(pt.turn_id, pt.session_id, base_url, req_bytes, io_slot);
        drv.reasoning_buf = pt.reasoning_buf;
        drv.content_buf = pt.content_buf;
        drv.content_start = content_start;
        drv.seq = pt.seq;
        drv.usage = pt.usage;
        let step = drv.start_connect(&mut self.tls);
        self.active_turns.push(drv);
        let tidx = self.active_turns.len() - 1;
        self.apply_turn_step(tidx, step, slot_idx, generation);
    }

    fn finish_parked_error(&mut self, pt: ParkedTurn, code: ErrorCode, msg: String) {
        if let Some(sidx) = self
            .sessions
            .sessions
            .iter()
            .position(|s| s.session_id == pt.session_id)
        {
            self.sessions.sessions[sidx].active_turn_id = None;
            let _ = self.sessions.sessions[sidx].record_audit("turn_fail", &msg);
            let slot_idx = self.sessions.sessions[sidx].slot_idx;
            if let Some(slot) = self.sessions.slab.slots.get_mut(slot_idx as usize) {
                slot.http_fd = -1;
                slot.state = SessionState::Idle;
            }
            self.retained_turns.push(RetainedTurn {
                turn_id: pt.turn_id,
                session_id: pt.session_id,
                reasoning_buf: pt.reasoning_buf,
                content_buf: pt.content_buf,
                seq: pt.seq,
                status: TurnStatus::Error,
                error_code: Some(code),
                message: Some(msg),
                finish_reason: None,
                usage: pt.usage,
                expires_at: Instant::now() + Duration::from_millis(TURN_BUF_TTL_MS),
            });
            self.maybe_start_queued(sidx);
        }
    }

    fn process_permission_timeouts(&mut self, now: Instant) {
        let expired = self.permissions.take_expired(now);
        for p in expired {
            if let Some(sidx) = self
                .sessions
                .sessions
                .iter()
                .position(|s| s.session_id == p.session_id)
            {
                let detail = format!("auto-deny timeout {}: {}", p.tool, p.subject);
                let _ = self.sessions.sessions[sidx].record_audit("permission_timeout", &detail);
            }
            if let Some(idx) = self
                .parked_turns
                .iter()
                .position(|pt| pt.awaiting_permission == Some(p.permission_id))
            {
                let mut pt = self.parked_turns.remove(idx);
                pt.awaiting_permission = None;
                pt.current = None;
                self.commit_tool_result_for(
                    pt.session_id,
                    p.call_id.clone(),
                    "error: permission denied (prompt timeout)".into(),
                );
                self.parked_turns.push(pt);
                let idx = self.parked_turns.len() - 1;
                self.drive_parked_turn(idx);
            }
        }
    }

    fn handle_plan_get(&mut self, req_id: u64, params_raw: &[u8], out: &mut [u8]) -> Result<usize> {
        let sel = parse_session_selector(params_raw)
            .map_err(|c| Error::Mcd(c, "invalid plan.get params".into()))?;
        let mut name_buf = [0u8; 256];
        let name = resolve_opt_name(sel.name, &mut name_buf)?;
        let sidx = self.sessions.resolve_idx(sel.session_id, name)?;
        let sid = self.sessions.sessions[sidx].session_id;
        let on = self.is_plan_on(sid);
        let mut w = FixedBuf::new(out);
        (|| -> std::result::Result<(), mcode_core::json_scan::JsonError> {
            w.write_bytes(b"{\"id\":")?;
            w.write_u64(req_id)?;
            w.write_bytes(b",\"result\":{\"session_id\":")?;
            w.write_u64(sid)?;
            w.write_bytes(b",\"plan\":")?;
            w.write_bool(on)?;
            w.write_bytes(b"}}\n")
        })()
        .map_err(|_| Error::Mcd(ErrorCode::Internal, "plan.get overflow".into()))?;
        Ok(w.len())
    }

    fn handle_plan_set(&mut self, req_id: u64, params_raw: &[u8], out: &mut [u8]) -> Result<usize> {
        let mut cur = JsonCursor::new(params_raw);
        let mut sid_param = None;
        let mut name: Option<String> = None;
        let mut on: Option<bool> = None;
        cur.for_each_object_field(|key, c| match key {
            "session_id" => {
                if c.try_null() {
                    sid_param = None;
                } else {
                    sid_param = Some(c.next_u64()?);
                }
                Ok(())
            }
            "name" => {
                if let Some(js) = c.next_opt_str()? {
                    let mut buf = [0u8; 256];
                    name = Some(js.unescape_into(&mut buf)?.to_string());
                }
                Ok(())
            }
            "on" | "plan" => {
                on = Some(c.next_bool()?);
                Ok(())
            }
            "mode" => {
                if let Some(js) = c.next_opt_str()? {
                    let mut buf = [0u8; 16];
                    match js.unescape_into(&mut buf)? {
                        "on" => on = Some(true),
                        "off" => on = Some(false),
                        _ => return Err(mcode_core::json_scan::JsonError::Syntax),
                    }
                }
                Ok(())
            }
            _ => c.skip_value(),
        })
        .map_err(|_| Error::Mcd(ErrorCode::BadRequest, "invalid plan.set params".into()))?;
        cur.expect_eof()
            .map_err(|_| Error::Mcd(ErrorCode::BadRequest, "trailing plan.set bytes".into()))?;
        let on = on.ok_or_else(|| Error::Mcd(ErrorCode::BadRequest, "missing on/mode".into()))?;
        let sidx = self.sessions.resolve_idx(sid_param, name.as_deref())?;
        let sid = self.sessions.sessions[sidx].session_id;
        self.set_plan_on(sid, on);
        let _ =
            self.sessions.sessions[sidx].record_audit("plan_mode", if on { "on" } else { "off" });
        let mut w = FixedBuf::new(out);
        (|| -> std::result::Result<(), mcode_core::json_scan::JsonError> {
            w.write_bytes(b"{\"id\":")?;
            w.write_u64(req_id)?;
            w.write_bytes(b",\"result\":{\"session_id\":")?;
            w.write_u64(sid)?;
            w.write_bytes(b",\"plan\":")?;
            w.write_bool(on)?;
            w.write_bytes(b"}}\n")
        })()
        .map_err(|_| Error::Mcd(ErrorCode::Internal, "plan.set overflow".into()))?;
        Ok(w.len())
    }

    fn handle_session_open(
        &mut self,
        cidx: usize,
        req_id: u64,
        create_only: bool,
        params_raw: &[u8],
        out: &mut [u8],
    ) -> Result<usize> {
        self.ensure_runtime_cfg()?;
        let sel = parse_session_selector(params_raw)
            .map_err(|c| Error::Mcd(c, "invalid session selector".into()))?;
        let mut name_buf = [0u8; 256];
        let name = resolve_opt_name(sel.name, &mut name_buf)?;
        if create_only && name.is_none() {
            return Err(Error::Mcd(
                ErrorCode::BadRequest,
                "missing session name".into(),
            ));
        }
        let sidx = if create_only {
            self.sessions
                .open_or_create(name.unwrap_or("default"), true)?
        } else {
            self.sessions.resolve_idx(sel.session_id, name)?
        };
        let sid = self.sessions.sessions[sidx].session_id;
        self.clients[cidx].subscribed_sessions.insert(sid);
        if let Some(drv) = self.active_turns.iter().find(|t| t.session_id == sid) {
            self.clients[cidx].ensure_turn_cursor(drv.turn_id);
        }
        let summary = self.sessions.sessions[sidx].summary();
        write_session_open_result(out, req_id, &summary)
            .map_err(|c| Error::Mcd(c, "session open overflow".into()))
    }

    fn handle_session_list(&self, req_id: u64, out: &mut [u8]) -> Result<usize> {
        let disk_names = self.sessions.list_names_on_disk()?;
        let mut owned_closed: Vec<(String, u64)> = Vec::new();
        for name in &disk_names {
            if !self.sessions.sessions.iter().any(|s| &s.name == name) {
                let wal_bytes = fs::metadata(
                    self.sessions
                        .sessions_root()
                        .join(name)
                        .join(mcode_core::wal::WAL_FILE),
                )
                .map_or(0, |m| m.len());
                owned_closed.push((name.clone(), wal_bytes));
            }
        }
        let mut summaries: Vec<SessionSummary<'_>> =
            self.sessions.sessions.iter().map(|s| s.summary()).collect();
        for (name, wal_bytes) in &owned_closed {
            summaries.push(SessionSummary {
                session_id: 0,
                name: name.as_str(),
                model: &self.sessions.default_model,
                effort: &self.sessions.default_effort,
                wal_bytes: *wal_bytes,
                active: false,
                queue_len: 0,
            });
        }
        write_session_list_result(out, req_id, &summaries)
            .map_err(|c| Error::Mcd(c, "session.list overflow".into()))
    }

    fn handle_mcp_list(&mut self, req_id: u64, out: &mut [u8]) -> Result<usize> {
        self.ensure_runtime_cfg()?;
        let names: Vec<String> = self.runtime_cfg.mcp_servers.keys().cloned().collect();
        let mut guards: Vec<_> = self
            .tool_ctxs
            .iter()
            .map(|ctx| ctx.mcp.borrow_mut())
            .collect();
        let mut managers: Vec<&mut McpManager> = guards.iter_mut().map(|m| &mut **m).collect();
        let rows = mcp_status_rows(&names, &mut managers);
        let views: Vec<McpServerStatus<'_>> = rows
            .iter()
            .map(|(name, status, err)| McpServerStatus {
                name: name.as_str(),
                status,
                error: err.as_deref(),
            })
            .collect();
        write_mcp_list_result(out, req_id, &views)
            .map_err(|c| Error::Mcd(c, "mcp.list overflow".into()))
    }

    fn handle_session_remove(
        &mut self,
        req_id: u64,
        params_raw: &[u8],
        out: &mut [u8],
    ) -> Result<usize> {
        let sel = parse_session_selector(params_raw)
            .map_err(|c| Error::Mcd(c, "invalid session selector".into()))?;
        let mut name_buf = [0u8; 256];
        let name = resolve_opt_name(sel.name, &mut name_buf)?;
        let (removed, target_name) = self.sessions.remove(sel.session_id, name)?;
        write_session_removed_result(out, req_id, removed, &target_name)
            .map_err(|c| Error::Mcd(c, "session.remove overflow".into()))
    }

    fn handle_session_close(
        &mut self,
        req_id: u64,
        params_raw: &[u8],
        out: &mut [u8],
    ) -> Result<usize> {
        let sel = parse_session_selector(params_raw)
            .map_err(|c| Error::Mcd(c, "invalid session.close params".into()))?;
        let mut name_buf = [0u8; 256];
        let name = resolve_opt_name(sel.name, &mut name_buf)?;
        let (closed, target_name) = self.sessions.close(sel.session_id, name)?;
        write_session_closed_result(out, req_id, closed, &target_name)
            .map_err(|c| Error::Mcd(c, "session.close overflow".into()))
    }

    fn handle_session_rename(
        &mut self,
        req_id: u64,
        params_raw: &[u8],
        out: &mut [u8],
    ) -> Result<usize> {
        let p = parse_session_rename(params_raw)
            .map_err(|c| Error::Mcd(c, "invalid session.rename params".into()))?;
        let mut old_buf = [0u8; 256];
        let mut new_buf = [0u8; 256];
        let old_name = resolve_opt_name(p.selector.name, &mut old_buf)?;
        let new_name = p
            .new_name
            .unescape_into(&mut new_buf)
            .map_err(|_| Error::Mcd(ErrorCode::BadRequest, "invalid new_name".into()))?;
        let sidx = self
            .sessions
            .rename(p.selector.session_id, old_name, new_name)?;
        let s = &self.sessions.sessions[sidx];
        write_session_renamed_result(out, req_id, s.session_id, &s.name)
            .map_err(|c| Error::Mcd(c, "session.rename overflow".into()))
    }

    fn handle_session_wal_op(
        &mut self,
        req_id: u64,
        method: Method,
        params_raw: &[u8],
        out: &mut [u8],
    ) -> Result<usize> {
        let sel = parse_session_selector(params_raw)
            .map_err(|c| Error::Mcd(c, "invalid session selector".into()))?;
        let mut name_buf = [0u8; 256];
        let name = resolve_opt_name(sel.name, &mut name_buf)?;
        let sidx = self.sessions.resolve_idx(sel.session_id, name)?;
        let s = &mut self.sessions.sessions[sidx];
        let (flag_key, flag_val) = match method {
            Method::SessionCompact => ("compacted", s.compact(true)?),
            Method::SessionUndo => ("undone", s.undo_last_turn()?),
            Method::SessionClear => {
                s.clear()?;
                ("cleared", true)
            }
            _ => unreachable!(),
        };
        let wal_bytes = s.writer.committed_len();
        let sid = s.session_id;
        if let Some(slot) = self.sessions.slab.slots.get_mut(s.slot_idx as usize) {
            slot.wal_lsn = s.writer.next_lsn().saturating_sub(1);
        }
        write_session_wal_action_result(out, req_id, sid, wal_bytes, flag_key, flag_val)
            .map_err(|c| Error::Mcd(c, "session wal result overflow".into()))
    }

    fn handle_session_undo_to(
        &mut self,
        req_id: u64,
        params_raw: &[u8],
        out: &mut [u8],
    ) -> Result<usize> {
        let p = parse_session_undo_to(params_raw)
            .map_err(|c| Error::Mcd(c, "invalid session.undo_to params".into()))?;
        let mut name_buf = [0u8; 256];
        let name = resolve_opt_name(p.selector.name, &mut name_buf)?;
        let sidx = self.sessions.resolve_idx(p.selector.session_id, name)?;
        let (undone, removed) = self
            .sessions
            .undo_to(p.selector.session_id, name, p.target_seq)?;
        let s = &mut self.sessions.sessions[sidx];
        let wal_bytes = s.writer.committed_len();
        let sid = s.session_id;
        if let Some(slot) = self.sessions.slab.slots.get_mut(s.slot_idx as usize) {
            slot.wal_lsn = s.writer.next_lsn().saturating_sub(1);
        }
        write_session_undo_to_result(out, req_id, sid, wal_bytes, undone, removed)
            .map_err(|c| Error::Mcd(c, "session.undo_to result overflow".into()))
    }

    fn handle_session_messages(
        &mut self,
        req_id: u64,
        params_raw: &[u8],
        out: &mut [u8],
    ) -> Result<usize> {
        let p = parse_session_messages(params_raw)
            .map_err(|c| Error::Mcd(c, "invalid session.messages params".into()))?;
        let mut name_buf = [0u8; 256];
        let name = resolve_opt_name(p.selector.name, &mut name_buf)?;
        let sidx = self.sessions.resolve_idx(p.selector.session_id, name)?;
        let s = &self.sessions.sessions[sidx];
        let limit = p.limit.unwrap_or(1000).min(1000) as usize;
        let selected: Vec<&crate::session::TranscriptMsg> = s
            .messages
            .iter()
            .filter(|m| p.since_seq.is_none_or(|since| m.seq >= since))
            .take(limit)
            .collect();
        let tool_calls: Vec<Vec<ToolCallView<'_>>> = selected
            .iter()
            .map(|m| {
                m.tool_calls
                    .iter()
                    .map(|tc| ToolCallView {
                        id: &tc.id,
                        name: &tc.name,
                        arguments: &tc.arguments,
                    })
                    .collect()
            })
            .collect();
        let views: Vec<MessageView<'_>> = selected
            .iter()
            .zip(tool_calls.iter())
            .map(|(m, tcs)| MessageView {
                seq: m.seq,
                role: m.role.as_str(),
                content: &m.content,
                tool_calls: tcs.as_slice(),
                tool_call_id: m.tool_call_id.as_deref(),
            })
            .collect();
        write_session_messages_result(out, req_id, s.session_id, &views)
            .map_err(|c| Error::Mcd(c, "session.messages overflow".into()))
    }

    fn handle_session_fork(
        &mut self,
        req_id: u64,
        params_raw: &[u8],
        out: &mut [u8],
    ) -> Result<usize> {
        let p = parse_session_fork(params_raw)
            .map_err(|c| Error::Mcd(c, "invalid session.fork params".into()))?;
        let mut name_buf = [0u8; 256];
        let name = resolve_opt_name(p.selector.name, &mut name_buf)?;
        let source_name = if let Some(sid) = p.selector.session_id {
            let idx = self.sessions.resolve_idx(Some(sid), None)?;
            self.sessions.sessions[idx].name.clone()
        } else {
            name.unwrap_or("default").to_string()
        };
        let mut new_buf = [0u8; 256];
        let new_name = p
            .new_name
            .unescape_into(&mut new_buf)
            .map_err(|_| Error::Mcd(ErrorCode::BadRequest, "invalid new_name".into()))?;
        let (new_idx, count) =
            self.sessions
                .fork_session(None, Some(&source_name), new_name, p.before_seq)?;
        let s = &self.sessions.sessions[new_idx];
        write_session_fork_result(out, req_id, s.session_id, &s.name, &source_name, count)
            .map_err(|c| Error::Mcd(c, "session.fork result overflow".into()))
    }

    fn handle_session_queue_list(
        &mut self,
        req_id: u64,
        params_raw: &[u8],
        out: &mut [u8],
    ) -> Result<usize> {
        let sel = parse_session_selector(params_raw)
            .map_err(|c| Error::Mcd(c, "invalid session.queue.list params".into()))?;
        let mut name_buf = [0u8; 256];
        let name = resolve_opt_name(sel.name, &mut name_buf)?;
        let sidx = self.sessions.resolve_idx(sel.session_id, name)?;
        let s = &self.sessions.sessions[sidx];
        let items: Vec<(u64, &str)> = s
            .queue
            .iter()
            .map(|q| (q.turn_id, q.prompt.as_str()))
            .collect();
        write_session_queue_list_result(out, req_id, s.session_id, &items)
            .map_err(|c| Error::Mcd(c, "session.queue.list overflow".into()))
    }

    fn handle_model_set(
        &mut self,
        req_id: u64,
        params_raw: &[u8],
        out: &mut [u8],
    ) -> Result<usize> {
        let p = parse_model_set(params_raw)
            .map_err(|c| Error::Mcd(c, "invalid model.set params".into()))?;
        let mut name_buf = [0u8; 256];
        let mut model_buf = [0u8; 256];
        let name = resolve_opt_name(p.selector.name, &mut name_buf)?;
        let model = p
            .model
            .unescape_into(&mut model_buf)
            .map_err(|_| Error::Mcd(ErrorCode::BadRequest, "invalid model".into()))?;
        if !is_valid_model_id(model) {
            return Err(Error::Mcd(ErrorCode::BadRequest, "invalid model id".into()));
        }
        let sidx = self.sessions.resolve_idx(p.selector.session_id, name)?;
        let wal_max = self.sessions.wal_max_bytes;
        let s = &mut self.sessions.sessions[sidx];
        s.set_model(model, wal_max)?;
        write_model_state_result(out, req_id, s.session_id, &s.model, &s.effort)
            .map_err(|c| Error::Mcd(c, "model.set overflow".into()))
    }

    fn handle_effort_set(
        &mut self,
        req_id: u64,
        params_raw: &[u8],
        out: &mut [u8],
    ) -> Result<usize> {
        let p = parse_effort_set(params_raw)
            .map_err(|c| Error::Mcd(c, "invalid effort.set params".into()))?;
        let mut name_buf = [0u8; 256];
        let mut eff_buf = [0u8; 64];
        let name = resolve_opt_name(p.selector.name, &mut name_buf)?;
        let effort = p
            .effort
            .unescape_into(&mut eff_buf)
            .map_err(|_| Error::Mcd(ErrorCode::BadRequest, "invalid effort".into()))?;
        if !is_valid_effort(effort) {
            return Err(Error::Mcd(
                ErrorCode::BadRequest,
                "effort must be low|medium|high".into(),
            ));
        }
        let sidx = self.sessions.resolve_idx(p.selector.session_id, name)?;
        let wal_max = self.sessions.wal_max_bytes;
        let s = &mut self.sessions.sessions[sidx];
        s.set_effort(effort, wal_max)?;
        write_model_state_result(out, req_id, s.session_id, &s.model, &s.effort)
            .map_err(|c| Error::Mcd(c, "effort.set overflow".into()))
    }

    fn handle_turn_send(
        &mut self,
        cidx: usize,
        req_id: u64,
        params_raw: &[u8],
        out: &mut [u8],
    ) -> Result<usize> {
        let p = parse_turn_send(params_raw)
            .map_err(|c| Error::Mcd(c, "invalid turn.send params".into()))?;
        let mut name_buf = [0u8; 256];
        let mut prompt_buf = vec![0u8; MAX_MCD_LINE];
        let name = resolve_opt_name(p.selector.name, &mut name_buf)?;
        let prompt = p
            .prompt
            .unescape_into(&mut prompt_buf)
            .map_err(|_| Error::Mcd(ErrorCode::BadRequest, "invalid prompt encoding".into()))?
            .to_string();
        let sidx = self.sessions.resolve_idx(p.selector.session_id, name)?;
        let sid = self.sessions.sessions[sidx].session_id;
        self.clients[cidx].subscribed_sessions.insert(sid);
        let model = self.sessions.sessions[sidx].model.clone();
        let mut media = Vec::with_capacity(p.media_slice().len());
        for &mid in p.media_slice() {
            let (_, meta) = self.media.fetch(mid)?;
            if !supports_mime(&model, meta.mime) {
                return Err(Error::Mcd(
                    ErrorCode::Unsupported,
                    format!("model {model} does not support {} attachments", meta.mime),
                ));
            }
            media.push(MediaRef {
                id: meta.id,
                mime: meta.mime.to_string(),
                name: self.media.name_of(mid),
                size: meta.size as u64,
            });
        }
        if prompt.trim().is_empty() && media.is_empty() {
            return Err(Error::Mcd(
                ErrorCode::BadRequest,
                "prompt cannot be empty".into(),
            ));
        }

        let turn_id = self.sessions.next_turn_id();
        let active = self.sessions.sessions[sidx].active_turn_id.is_some();
        if active {
            if self.sessions.sessions[sidx].queue.len() >= MAX_QUEUE {
                return Err(Error::Mcd(
                    ErrorCode::Busy,
                    format!("session queue full (MAX_QUEUE = {MAX_QUEUE})"),
                ));
            }
            self.sessions.sessions[sidx].queue.push_back(QueuedTurn {
                turn_id,
                prompt,
                media,
            });
            let pos = self.sessions.sessions[sidx].queue.len() as u32;
            self.clients[cidx].ensure_turn_cursor(turn_id);
            return write_turn_accepted_result(out, req_id, sid, turn_id, true, pos)
                .map_err(|c| Error::Mcd(c, "turn.send response overflow".into()));
        }

        self.start_turn_now(sidx, turn_id, &prompt, &media)?;
        self.clients[cidx].ensure_turn_cursor(turn_id);
        write_turn_accepted_result(out, req_id, sid, turn_id, false, 0)
            .map_err(|c| Error::Mcd(c, "turn.send response overflow".into()))
    }

    fn start_turn_now(
        &mut self,
        sidx: usize,
        turn_id: u64,
        prompt: &str,
        media: &[MediaRef],
    ) -> Result<()> {
        let wal_max = self.sessions.wal_max_bytes;
        let slot_idx = self.sessions.sessions[sidx].slot_idx;
        let generation = self.sessions.sessions[sidx].generation;
        let sid = self.sessions.sessions[sidx].session_id;
        let tools_json = self.tools_json_for_session(sid);
        let model = self.sessions.sessions[sidx].model.clone();
        let Some((base_url, api_key)) = self.cfg.upstream_for_model(&model) else {
            return Err(Error::Mcd(
                ErrorCode::Internal,
                "no provider configured for model".into(),
            ));
        };
        let base_url =
            BaseUrl::parse(base_url).map_err(|e| Error::Mcd(ErrorCode::Internal, e.to_string()))?;
        let extra = TranscriptMsg {
            seq: self.sessions.sessions[sidx].next_seq,
            role: Role::User,
            content: prompt.to_string(),
            media: media.to_vec(),
            tool_calls: Vec::new(),
            tool_call_id: None,
        };
        let req_bytes = build_chat_http_request_with_media(
            &base_url,
            api_key,
            &model,
            &self.sessions.sessions[sidx].messages,
            Some(&extra),
            Some(&tools_json),
            Some(&mut self.media),
            &self.cfg.workdir,
            Some(&self.sessions.sessions[sidx].effort),
        )?;
        let seq = self.sessions.sessions[sidx].begin_user_turn(turn_id, prompt, media, wal_max)?;
        let io_slot = self.pool.acquire()?;
        if let Some(slot) = self.sessions.slab.slots.get_mut(slot_idx as usize) {
            slot.turn_seq = u64::from(seq);
            slot.state = SessionState::Connect;
        }
        let mut drv = TurnDriver::new(turn_id, sid, base_url, req_bytes, io_slot);
        let step = drv.start_connect(&mut self.tls);
        for c in &mut self.clients {
            if c.subscribed_sessions.contains(&sid) {
                c.ensure_turn_cursor(turn_id);
            }
        }
        self.active_turns.push(drv);
        let tidx = self.active_turns.len() - 1;
        self.apply_turn_step(tidx, step, slot_idx, generation);
        Ok(())
    }

    fn handle_turn_cancel(
        &mut self,
        req_id: u64,
        params_raw: &[u8],
        out: &mut [u8],
    ) -> Result<usize> {
        let p = parse_turn_cancel(params_raw)
            .map_err(|c| Error::Mcd(c, "invalid turn.cancel params".into()))?;
        let mut name_buf = [0u8; 256];
        let name = resolve_opt_name(p.selector.name, &mut name_buf)?;
        let sidx = self.sessions.resolve_idx(p.selector.session_id, name)?;
        let sid = self.sessions.sessions[sidx].session_id;

        if let Some(tid) = p.turn_id
            && let Some(qpos) = self.sessions.sessions[sidx]
                .queue
                .iter()
                .position(|q| q.turn_id == tid)
        {
            self.sessions.sessions[sidx].queue.remove(qpos);
            self.push_cancelled_to_subscribers(sid, tid);
            return write_turn_cancel_result(out, req_id, sid, true)
                .map_err(|c| Error::Mcd(c, "turn.cancel overflow".into()));
        }

        if let Some(pidx) = self
            .parked_turns
            .iter()
            .position(|pt| pt.session_id == sid && p.turn_id.is_none_or(|want| want == pt.turn_id))
        {
            let pt = self.parked_turns.remove(pidx);
            let _ = self.permissions.cancel_for_turn(sid, Some(pt.turn_id));
            self.sessions.sessions[sidx].active_turn_id = None;
            let slot_idx = self.sessions.sessions[sidx].slot_idx;
            if let Some(slot) = self.sessions.slab.slots.get_mut(slot_idx as usize) {
                slot.http_fd = -1;
                slot.state = SessionState::Idle;
            }
            self.retained_turns.push(RetainedTurn {
                turn_id: pt.turn_id,
                session_id: pt.session_id,
                reasoning_buf: pt.reasoning_buf,
                content_buf: pt.content_buf,
                seq: pt.seq,
                status: TurnStatus::Cancelled,
                error_code: Some(ErrorCode::Timeout),
                message: Some("cancelled by client".into()),
                finish_reason: Some("cancelled".into()),
                usage: pt.usage,
                expires_at: Instant::now() + Duration::from_millis(TURN_BUF_TTL_MS),
            });
            self.maybe_start_queued(sidx);
            return write_turn_cancel_result(out, req_id, sid, true)
                .map_err(|c| Error::Mcd(c, "turn.cancel overflow".into()));
        }

        if let Some(tidx) = self
            .active_turns
            .iter()
            .position(|t| t.session_id == sid && p.turn_id.is_none_or(|want| want == t.turn_id))
        {
            let tid = self.active_turns[tidx].turn_id;
            let usage = self.active_turns[tidx].usage;
            let _ = self.permissions.cancel_for_turn(sid, Some(tid));
            let slot_idx = self.sessions.sessions[sidx].slot_idx;
            let generation = self.sessions.sessions[sidx].generation;
            self.apply_turn_step(
                tidx,
                TurnStep::Failed {
                    code: ErrorCode::Timeout,
                    message: "cancelled by client".into(),
                    finish_reason: Some("cancelled".into()),
                    usage,
                },
                slot_idx,
                generation,
            );
            let _ = tid;
            return write_turn_cancel_result(out, req_id, sid, true)
                .map_err(|c| Error::Mcd(c, "turn.cancel overflow".into()));
        }

        write_turn_cancel_result(out, req_id, sid, false)
            .map_err(|c| Error::Mcd(c, "turn.cancel overflow".into()))
    }

    fn handle_http_event(&mut self, fd: RawFd, mask: u32) {
        let Some(tidx) = self
            .active_turns
            .iter()
            .position(|t| t.transport.as_ref().is_some_and(|tr| tr.fd() == fd))
        else {
            return;
        };
        let sid = self.active_turns[tidx].session_id;
        let (slot_idx, generation) = self
            .sessions
            .sessions
            .iter()
            .find(|s| s.session_id == sid)
            .map_or((0, 0), |s| (s.slot_idx, s.generation));

        let readable = (mask & (libc::EPOLLIN | libc::EPOLLHUP | libc::EPOLLERR) as u32) != 0;
        let writable = (mask & libc::EPOLLOUT as u32) != 0;
        let step = self.active_turns[tidx].on_socket_event(readable, writable);
        self.apply_turn_step(tidx, step, slot_idx, generation);
    }

    fn poll_timers(&mut self, now: Instant) {
        let mut idx = 0usize;
        while idx < self.active_turns.len() {
            let sid = self.active_turns[idx].session_id;
            let (slot_idx, generation) = self
                .sessions
                .sessions
                .iter()
                .find(|s| s.session_id == sid)
                .map_or((0, 0), |s| (s.slot_idx, s.generation));
            if let Some(step) = self.active_turns[idx].poll_timer(now, &mut self.tls) {
                self.apply_turn_step(idx, step, slot_idx, generation);
            } else {
                idx += 1;
            }
        }
        self.process_permission_timeouts(now);
    }

    fn apply_turn_step(&mut self, tidx: usize, step: TurnStep, slot_idx: u32, generation: u32) {
        match step {
            TurnStep::Pending {
                re_register_fd,
                close_old_fd,
            } => {
                if close_old_fd && let Some(old_tr) = self.active_turns[tidx].take_stale_transport()
                {
                    self.epoll_del(old_tr.fd());
                    drop(old_tr);
                }
                if let Some(tr) = &self.active_turns[tidx].transport {
                    let fd = tr.fd();
                    let ev = if tr.wants_write()
                        || matches!(self.active_turns[tidx].phase, UpstreamPhase::Connecting)
                    {
                        (libc::EPOLLIN | libc::EPOLLOUT) as u32
                    } else {
                        libc::EPOLLIN as u32
                    };
                    if re_register_fd {
                        let _ = self.epoll_add(
                            fd,
                            TAG_HTTP | (fd as u64),
                            ev,
                            FdKind::HttpSock,
                            slot_idx as u16,
                            generation,
                        );
                    } else {
                        self.epoll_mod(fd, TAG_HTTP | (fd as u64), ev);
                    }
                }
                if let Some(slot) = self.sessions.slab.slots.get_mut(slot_idx as usize) {
                    slot.http_fd = self.active_turns[tidx]
                        .transport
                        .as_ref()
                        .map_or(-1, |t| t.fd());
                    slot.state = match self.active_turns[tidx].phase {
                        UpstreamPhase::Connecting => SessionState::Connect,
                        UpstreamPhase::StreamingHead | UpstreamPhase::RetryWait(_) => {
                            SessionState::SendReq
                        }
                        UpstreamPhase::StreamingBody => SessionState::StreamSse,
                    };
                }
            }
            TurnStep::RetryScheduled { close_old_fd } => {
                if close_old_fd && let Some(old_tr) = self.active_turns[tidx].take_stale_transport()
                {
                    self.epoll_del(old_tr.fd());
                    drop(old_tr);
                }
                if let Some(slot) = self.sessions.slab.slots.get_mut(slot_idx as usize) {
                    slot.http_fd = -1;
                    slot.state = SessionState::SendReq;
                }
            }
            TurnStep::ToolCalls {
                calls,
                content,
                finish_reason: _,
                usage,
            } => {
                let mut drv = self.active_turns.remove(tidx);
                if let Some(old_tr) = drv.take_stale_transport() {
                    self.epoll_del(old_tr.fd());
                    drop(old_tr);
                }
                if let Some(tr) = drv.transport.take() {
                    self.epoll_del(tr.fd());
                    drop(tr);
                }
                if let Some(io_slot) = drv.take_slot() {
                    self.pool.release(io_slot);
                }
                if let Some(sidx) = self
                    .sessions
                    .sessions
                    .iter()
                    .position(|s| s.session_id == drv.session_id)
                {
                    let wal_max = self.sessions.wal_max_bytes;
                    let _ = self.sessions.sessions[sidx].commit_assistant_tool_calls(
                        content,
                        calls.clone(),
                        wal_max,
                    );
                    let pt = ParkedTurn {
                        session_id: drv.session_id,
                        turn_id: drv.turn_id,
                        reasoning_buf: drv.reasoning_buf,
                        content_buf: drv.content_buf,
                        seq: drv.seq,
                        usage,
                        calls: calls.into_iter().collect(),
                        current: None,
                        awaiting_permission: None,
                    };
                    self.parked_turns.push(pt);
                    let idx = self.parked_turns.len() - 1;
                    self.drive_parked_turn(idx);
                }
            }
            TurnStep::Done {
                finish_reason,
                usage,
                elapsed_ms,
            } => {
                let mut drv = self.active_turns.remove(tidx);
                let _ = self
                    .permissions
                    .cancel_for_turn(drv.session_id, Some(drv.turn_id));
                if let Some(old_tr) = drv.take_stale_transport() {
                    self.epoll_del(old_tr.fd());
                    drop(old_tr);
                }
                if let Some(tr) = drv.transport.take() {
                    self.epoll_del(tr.fd());
                    drop(tr);
                }
                if let Some(io_slot) = drv.take_slot() {
                    self.pool.release(io_slot);
                }
                if let Some(sidx) = self
                    .sessions
                    .sessions
                    .iter()
                    .position(|s| s.session_id == drv.session_id)
                {
                    let wal_max = self.sessions.wal_max_bytes;
                    let start = drv.content_start.min(drv.content_buf.len());
                    let content_str =
                        String::from_utf8_lossy(&drv.content_buf[start..]).into_owned();
                    let _ = self.sessions.sessions[sidx].commit_assistant_turn(
                        content_str,
                        &usage,
                        elapsed_ms,
                        wal_max,
                    );
                    if let Some(slot) = self.sessions.slab.slots.get_mut(slot_idx as usize) {
                        slot.http_fd = -1;
                        slot.state = SessionState::Idle;
                        slot.wal_lsn = self.sessions.sessions[sidx]
                            .writer
                            .next_lsn()
                            .saturating_sub(1);
                    }
                    self.finish_or_retain_turn(
                        drv,
                        TurnStatus::Ok,
                        None,
                        None,
                        finish_reason,
                        usage,
                    );
                    self.maybe_start_queued(sidx);
                }
            }
            TurnStep::Failed {
                code,
                message,
                finish_reason,
                usage,
            } => {
                let mut drv = self.active_turns.remove(tidx);
                let _ = self
                    .permissions
                    .cancel_for_turn(drv.session_id, Some(drv.turn_id));
                if let Some(old_tr) = drv.take_stale_transport() {
                    self.epoll_del(old_tr.fd());
                    drop(old_tr);
                }
                if let Some(tr) = drv.transport.take() {
                    self.epoll_del(tr.fd());
                    drop(tr);
                }
                if let Some(io_slot) = drv.take_slot() {
                    self.pool.release(io_slot);
                }
                self.log.log("ERROR", drv.session_id, &message);
                let is_cancelled = finish_reason.as_deref() == Some("cancelled");
                if let Some(sidx) = self
                    .sessions
                    .sessions
                    .iter()
                    .position(|s| s.session_id == drv.session_id)
                {
                    let s = &mut self.sessions.sessions[sidx];
                    s.active_turn_id = None;
                    let _ = s.record_audit("turn_fail", &message);
                    if let Some(slot) = self.sessions.slab.slots.get_mut(slot_idx as usize) {
                        slot.http_fd = -1;
                        slot.state = SessionState::Idle;
                    }
                    let status = if is_cancelled {
                        TurnStatus::Cancelled
                    } else {
                        TurnStatus::Error
                    };
                    self.finish_or_retain_turn(
                        drv,
                        status,
                        Some(code),
                        Some(message),
                        finish_reason,
                        usage,
                    );
                    self.maybe_start_queued(sidx);
                }
            }
        }
    }

    fn maybe_start_queued(&mut self, sidx: usize) {
        if self.draining {
            return;
        }
        let next = self.sessions.sessions[sidx].queue.pop_front();
        if let Some(q) = next
            && let Err(e) = self.start_turn_now(sidx, q.turn_id, &q.prompt, &q.media)
        {
            let sid = self.sessions.sessions[sidx].session_id;
            self.sessions.sessions[sidx].active_turn_id = None;
            self.log.log("ERROR", sid, &e.to_string());
            self.push_error_done_to_subscribers(sid, q.turn_id, e.code(), &e.to_string());
        }
    }

    fn finish_or_retain_turn(
        &mut self,
        drv: TurnDriver,
        status: TurnStatus,
        error_code: Option<ErrorCode>,
        message: Option<String>,
        finish_reason: Option<String>,
        usage: Usage,
    ) {
        let retained = RetainedTurn {
            turn_id: drv.turn_id,
            session_id: drv.session_id,
            reasoning_buf: drv.reasoning_buf,
            content_buf: drv.content_buf,
            seq: drv.seq,
            status,
            error_code,
            message,
            finish_reason,
            usage,
            expires_at: Instant::now() + Duration::from_millis(TURN_BUF_TTL_MS),
        };
        self.retained_turns.push(retained);
    }

    fn push_cancelled_to_subscribers(&mut self, session_id: u64, turn_id: u64) {
        self.push_done_frame(session_id, turn_id, TurnStatus::Cancelled, None, None);
    }

    fn push_error_done_to_subscribers(
        &mut self,
        session_id: u64,
        turn_id: u64,
        code: ErrorCode,
        message: &str,
    ) {
        self.push_done_frame(
            session_id,
            turn_id,
            TurnStatus::Error,
            Some(code),
            Some(message),
        );
    }

    fn push_turn_reset_to_subscribers(&mut self, session_id: u64, turn_id: u64) {
        let mut slot = self.take_scratch();
        let out = &mut slot.as_mut_slice()[..MAX_MCD_LINE];
        if let Ok(n) = write_turn_reset(out, turn_id) {
            for c in &mut self.clients {
                if !c.closed && c.subscribed_sessions.contains(&session_id) {
                    c.queue_bytes(&out[..n]);
                }
            }
        }
        self.scratch = Some(slot);
    }

    fn push_done_frame(
        &mut self,
        session_id: u64,
        turn_id: u64,
        status: TurnStatus,
        error_code: Option<ErrorCode>,
        message: Option<&str>,
    ) {
        let mut slot = self.take_scratch();
        let out = &mut slot.as_mut_slice()[..MAX_MCD_LINE];
        let res = write_turn_done(
            out,
            session_id,
            turn_id,
            status,
            error_code,
            message,
            None,
            &Usage::default(),
        );
        if let Ok(n) = res {
            for c in &mut self.clients {
                if !c.closed && c.subscribed_sessions.contains(&session_id) {
                    c.queue_bytes(&out[..n]);
                    c.cursors.retain(|cur| cur.turn_id != turn_id);
                }
            }
        }
        self.scratch = Some(slot);
    }

    #[inline(never)]
    fn flush_all_clients(&mut self) {
        if self.clients.is_empty() {
            return;
        }
        let has_cursors = self
            .clients
            .iter()
            .any(|c| !c.closed && !c.cursors.is_empty());
        if has_cursors {
            let mut slot = self.take_scratch();
            let out = &mut slot.as_mut_slice()[..MAX_MCD_LINE];
            // Emit coalesced turn.delta slices from active & retained turns while client tx < high water.
            for c in &mut self.clients {
                if c.closed {
                    continue;
                }
                for cur in &mut c.cursors {
                    if c.tx_buf.len().saturating_sub(c.tx_off) >= CLIENT_TX_HIGH_WATER {
                        break;
                    }
                    if let Some(drv) = self.active_turns.iter().find(|t| t.turn_id == cur.turn_id) {
                        emit_slices_into_client(
                            &mut c.tx_buf,
                            &c.tx_off,
                            cur,
                            &drv.reasoning_buf,
                            &drv.content_buf,
                            drv.seq,
                            out,
                        );
                    } else if let Some(ret) = self
                        .retained_turns
                        .iter()
                        .find(|r| r.turn_id == cur.turn_id)
                    {
                        emit_slices_into_client(
                            &mut c.tx_buf,
                            &c.tx_off,
                            cur,
                            &ret.reasoning_buf,
                            &ret.content_buf,
                            ret.seq,
                            out,
                        );
                        if !cur.sent_done
                            && cur.sent_reasoning >= ret.reasoning_buf.len()
                            && cur.sent_content >= ret.content_buf.len()
                            && c.tx_buf.len().saturating_sub(c.tx_off) < CLIENT_TX_HIGH_WATER
                            && let Ok(n) = write_turn_done(
                                out,
                                ret.session_id,
                                ret.turn_id,
                                ret.status,
                                ret.error_code,
                                ret.message.as_deref(),
                                ret.finish_reason.as_deref(),
                                &ret.usage,
                            )
                        {
                            c.tx_buf.extend_from_slice(&out[..n]);
                            cur.sent_done = true;
                        }
                    }
                }
            }
            self.scratch = Some(slot);
        }

        for i in 0..self.clients.len() {
            let had_pending = self.clients[i].pending_tx_len() > 0;
            if had_pending {
                let _ = self.clients[i].flush_tx();
            }
            let c = &self.clients[i];
            if !c.closed {
                let want_out = c.pending_tx_len() > 0;
                let ev = if want_out {
                    (libc::EPOLLIN | libc::EPOLLRDHUP | libc::EPOLLOUT) as u32
                } else {
                    (libc::EPOLLIN | libc::EPOLLRDHUP) as u32
                };
                self.epoll_mod(c.fd, TAG_CLIENT | (c.fd as u64), ev);
            }
        }
    }

    fn prune_closed_clients(&mut self) {
        let mut idx = 0usize;
        while idx < self.clients.len() {
            if self.clients[idx].closed {
                let c = self.clients.swap_remove(idx);
                self.epoll_del(c.fd);
                drop(c);
            } else {
                idx += 1;
            }
        }
    }

    fn prune_retained_turns(&mut self, now: Instant) {
        let mut idx = 0usize;
        while idx < self.retained_turns.len() {
            let tid = self.retained_turns[idx].turn_id;
            let sid = self.retained_turns[idx].session_id;
            let still_unread = self.clients.iter().any(|c| {
                !c.closed
                    && c.subscribed_sessions.contains(&sid)
                    && c.cursors
                        .iter()
                        .any(|cur| cur.turn_id == tid && !cur.sent_done)
            });
            if !still_unread {
                for c in &mut self.clients {
                    c.cursors.retain(|cur| cur.turn_id != tid);
                }
                self.retained_turns.swap_remove(idx);
                continue;
            }
            if now >= self.retained_turns[idx].expires_at {
                let mut slot = self.take_scratch();
                let out = &mut slot.as_mut_slice()[..MAX_MCD_LINE];
                for c in &mut self.clients {
                    if !c.closed
                        && c.cursors
                            .iter()
                            .any(|cur| cur.turn_id == tid && !cur.sent_done)
                    {
                        if let Ok(n) = write_error(
                            out,
                            None,
                            ErrorCode::Timeout,
                            "slow subscriber missed TURN_BUF_TTL_MS",
                        ) {
                            c.queue_bytes(&out[..n]);
                        }
                        c.cursors.retain(|cur| cur.turn_id != tid);
                    }
                }
                self.scratch = Some(slot);
                self.retained_turns.swap_remove(idx);
                continue;
            }
            idx += 1;
        }
    }

    fn force_cancel_on_shutdown(&mut self) {
        while !self.active_turns.is_empty() {
            let usage = self.active_turns[0].usage;
            let sid = self.active_turns[0].session_id;
            let (slot_idx, generation) = self
                .sessions
                .sessions
                .iter()
                .find(|s| s.session_id == sid)
                .map_or((0, 0), |s| (s.slot_idx, s.generation));
            self.apply_turn_step(
                0,
                TurnStep::Failed {
                    code: ErrorCode::Timeout,
                    message: "daemon shutdown drain timeout".into(),
                    finish_reason: Some("cancelled".into()),
                    usage,
                },
                slot_idx,
                generation,
            );
        }
    }
}

/// Ensures a blank line separates streamed content across tool-call iterations.
fn separate_iteration(buf: &mut Vec<u8>) {
    if buf.is_empty() {
        return;
    }
    if !buf.ends_with(b"\n") {
        buf.extend_from_slice(b"\n\n");
    } else if !buf.ends_with(b"\n\n") {
        buf.push(b'\n');
    }
}

fn resolve_opt_name<'a>(
    opt: Option<mcode_core::json_scan::JsonStr<'a>>,
    buf: &'a mut [u8],
) -> Result<Option<&'a str>> {
    match opt {
        None => Ok(None),
        Some(js) => {
            let s = js
                .unescape_into(buf)
                .map_err(|_| Error::Mcd(ErrorCode::BadRequest, "invalid session string".into()))?;
            if s.is_empty() { Ok(None) } else { Ok(Some(s)) }
        }
    }
}

fn emit_slices_into_client(
    tx_buf: &mut Vec<u8>,
    tx_off: &usize,
    cur: &mut TurnCursor,
    reasoning_buf: &[u8],
    content_buf: &[u8],
    turn_seq: u64,
    out: &mut [u8],
) {
    while cur.sent_reasoning < reasoning_buf.len()
        && tx_buf.len().saturating_sub(*tx_off) < CLIENT_TX_HIGH_WATER
    {
        let rem = &reasoning_buf[cur.sent_reasoning..];
        let take = clip_utf8_slice(rem, DELTA_CHUNK_MAX);
        if take == 0 {
            break;
        }
        let slice = &rem[..take];
        let Some(range) = SpanRange::try_new(slice, 0, slice.len()) else {
            break;
        };
        let spans = [Span {
            kind: SpanKind::Plain,
            text: range,
        }];
        let block = MessageBlock {
            kind: BlockKind::Reasoning,
            spans: &spans,
        };
        let emit_seq = (cur.last_seq + 1).max(turn_seq);
        if let Ok(n) = write_turn_delta(out, cur.turn_id, emit_seq, &block, slice) {
            tx_buf.extend_from_slice(&out[..n]);
            cur.last_seq = emit_seq;
            cur.sent_reasoning += take;
        } else {
            break;
        }
    }

    while cur.sent_content < content_buf.len()
        && tx_buf.len().saturating_sub(*tx_off) < CLIENT_TX_HIGH_WATER
    {
        let rem = &content_buf[cur.sent_content..];
        let take = clip_utf8_slice(rem, DELTA_CHUNK_MAX);
        if take == 0 {
            break;
        }
        let slice = &rem[..take];
        let Some(range) = SpanRange::try_new(slice, 0, slice.len()) else {
            break;
        };
        let spans = [Span {
            kind: SpanKind::Plain,
            text: range,
        }];
        let block = MessageBlock {
            kind: BlockKind::Text,
            spans: &spans,
        };
        let emit_seq = (cur.last_seq + 1).max(turn_seq);
        if let Ok(n) = write_turn_delta(out, cur.turn_id, emit_seq, &block, slice) {
            tx_buf.extend_from_slice(&out[..n]);
            cur.last_seq = emit_seq;
            cur.sent_content += take;
        } else {
            break;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session::{DEFAULT_EFFORT, DEFAULT_MODEL, now_ms};
    use std::fs::File;
    use std::io::{BufRead, Read};
    use std::net::TcpListener;
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;

    fn test_paths(tag: &str) -> (PathBuf, PathBuf) {
        let base = std::env::temp_dir().join(format!(
            "mcode_reactor_{tag}_{}_{}",
            std::process::id(),
            now_ms()
        ));
        let _ = fs::remove_dir_all(&base);
        (base.join("ctl.sock"), base.join("state"))
    }

    fn spawn_daemon_with_mock(
        tag: &str,
        base_url: &str,
    ) -> (PathBuf, OwnedFd, std::thread::JoinHandle<()>) {
        let (sock_path, state_dir) = test_paths(tag);
        let (sig_r, sig_w) = create_shutdown_pipe().unwrap();
        let cfg = DaemonConfig {
            sock_path: sock_path.clone(),
            state_dir,
            standalone: true,
            yolo: false,
            default_model: DEFAULT_MODEL.to_string(),
            default_effort: DEFAULT_EFFORT.to_string(),
            providers: vec![crate::config::ProviderEntry {
                id: "test".into(),
                name: "Test".into(),
                base_url: base_url.to_string(),
                api_key: Some("test-key".into()),
                models: vec![crate::config::ModelEntry {
                    id: DEFAULT_MODEL.to_string(),
                    context_window: 128_000,
                    input_limit: None,
                    max_output: 8_192,
                    supports_reasoning: false,
                    supports_tools: true,
                    input: &["text"],
                    output: &["text"],
                    temperature: None,
                    efforts: Vec::new(),
                    wallet_only: false,
                    source: "config",
                }],
            }],
            default_provider: Some("test".into()),
            version: "0.1.0",
            workdir: std::env::current_dir().unwrap(),
        };
        let mut reactor = DaemonReactor::bind(cfg, sig_r).unwrap();
        let handle = std::thread::spawn(move || {
            reactor.run().unwrap();
        });
        (sock_path, sig_w, handle)
    }

    fn shutdown_daemon(sig_w: OwnedFd, handle: std::thread::JoinHandle<()>) {
        let byte = b'X';
        // SAFETY: `sig_w` is an open pipe write end.
        let _ = unsafe { libc::write(sig_w.as_raw_fd(), (&raw const byte).cast(), 1) };
        drop(sig_w);
        handle.join().unwrap();
    }

    #[test]
    fn e2e_session_close_unloads_without_deleting_wal() {
        fn rpc(
            writer: &mut UnixStream,
            reader: &mut io::BufReader<UnixStream>,
            id: u64,
            method: &str,
            params: &str,
        ) -> serde_json::Value {
            writeln!(
                writer,
                "{{\"id\":{id},\"method\":\"{method}\",\"params\":{params}}}"
            )
            .unwrap();
            loop {
                let mut line = String::new();
                assert!(
                    reader.read_line(&mut line).unwrap() > 0,
                    "EOF before id {id}"
                );
                let v: serde_json::Value = serde_json::from_str(&line).unwrap();
                if v.get("id").and_then(|i| i.as_u64()) == Some(id) {
                    return v;
                }
            }
        }

        // No provider is contacted: open/close only touch disk and memory.
        let (sock_path, sig_w, daemon) = spawn_daemon_with_mock("close", "http://127.0.0.1:1");
        let client = UnixStream::connect(&sock_path).unwrap();
        let mut reader = io::BufReader::new(client.try_clone().unwrap());
        let mut writer = client;

        let open = rpc(
            &mut writer,
            &mut reader,
            1,
            "session.open",
            r#"{"name":"closer"}"#,
        );
        assert_eq!(open["result"]["name"], "closer");

        let closed = rpc(
            &mut writer,
            &mut reader,
            2,
            "session.close",
            r#"{"name":"closer"}"#,
        );
        assert_eq!(closed["result"]["closed"], true);
        assert_eq!(closed["result"]["name"], "closer");

        // Unloaded from memory but its WAL stays on disk: session.list still
        // reports it as inactive with session_id 0.
        let list = rpc(&mut writer, &mut reader, 3, "session.list", "{}");
        let row = list["result"]["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["name"] == "closer")
            .expect("closed session must remain on disk");
        assert_eq!(row["active"], false);
        assert_eq!(row["session_id"], 0);

        // Unknown name is idempotent; unknown session_id fails E_NOT_FOUND.
        let again = rpc(
            &mut writer,
            &mut reader,
            4,
            "session.close",
            r#"{"name":"closer"}"#,
        );
        assert_eq!(again["result"]["closed"], false);
        let missing = rpc(
            &mut writer,
            &mut reader,
            5,
            "session.close",
            r#"{"session_id":9999}"#,
        );
        assert_eq!(missing["error"]["code"], "E_NOT_FOUND");

        // The unloaded session reopens from its preserved WAL.
        let mut reopen_id = 6u64;
        let mut reopen = rpc(
            &mut writer,
            &mut reader,
            reopen_id,
            "session.open",
            r#"{"name":"closer"}"#,
        );
        while reopen["error"]["code"] == "E_BUSY" && reopen_id < 26 {
            // ponytail: parallel test forks retain O_CLOEXEC `.lock` fds until
            // exec (ms window); retry transient E_BUSY, upgrade by closing
            // inherited fds in pre_exec.
            std::thread::sleep(std::time::Duration::from_millis(5));
            reopen_id += 1;
            reopen = rpc(
                &mut writer,
                &mut reader,
                reopen_id,
                "session.open",
                r#"{"name":"closer"}"#,
            );
        }
        assert_eq!(reopen["result"]["name"], "closer", "reopen={reopen}");

        drop(writer);
        shutdown_daemon(sig_w, daemon);
    }

    #[test]
    fn e2e_sse_loopback_100_turns_no_panic() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let req_count = Arc::new(AtomicUsize::new(0));
        let req_count_srv = Arc::clone(&req_count);

        let srv = std::thread::spawn(move || {
            for idx in 0..100 {
                let (mut sock, _) = listener.accept().unwrap();
                let mut buf = [0u8; 4096];
                let mut acc = Vec::new();
                loop {
                    let n = sock.read(&mut buf).unwrap();
                    acc.extend_from_slice(&buf[..n]);
                    if acc.windows(4).any(|w| w == b"\r\n\r\n") {
                        break;
                    }
                }
                req_count_srv.fetch_add(1, Ordering::Relaxed);
                let sse_body = format!(
                    "data: {{\"choices\":[{{\"delta\":{{\"content\":\"ans-{idx}\"}}}}]}}\n\ndata: {{\"choices\":[],\"usage\":{{\"prompt_tokens\":5,\"completion_tokens\":2}}}}\n\ndata: [DONE]\n\n"
                );
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\n\r\n{}",
                    sse_body.len(),
                    sse_body
                );
                sock.write_all(resp.as_bytes()).unwrap();
            }
        });

        let (sock_path, sig_w, daemon) =
            spawn_daemon_with_mock("sse100", &format!("http://127.0.0.1:{port}"));
        let client = UnixStream::connect(&sock_path).unwrap();
        let mut reader = io::BufReader::new(client.try_clone().unwrap());
        let mut writer = client;

        writeln!(
            writer,
            "{{\"id\":1,\"method\":\"session.open\",\"params\":{{\"name\":\"bench\"}}}}"
        )
        .unwrap();
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        assert!(line.contains("\"session_id\":1"));

        for i in 0..100 {
            writeln!(
                writer,
                "{{\"id\":{},\"method\":\"turn.send\",\"params\":{{\"session_id\":1,\"prompt\":\"q-{i}\"}}}}",
                i + 2
            )
            .unwrap();
            let mut got_text = String::new();
            let mut got_done = false;
            while !got_done {
                line.clear();
                let n = reader.read_line(&mut line).unwrap();
                assert!(n > 0, "unexpected EOF on turn {i}");
                let v: serde_json::Value = serde_json::from_str(&line).unwrap();
                if v.get("method").and_then(|m| m.as_str()) == Some("turn.delta") {
                    got_text.push_str(v["params"]["block"]["spans"][0]["text"].as_str().unwrap());
                } else if v.get("method").and_then(|m| m.as_str()) == Some("turn.done") {
                    assert_eq!(v["params"]["status"], "ok");
                    got_done = true;
                }
            }
            assert_eq!(got_text, format!("ans-{i}"));
        }

        drop(writer);
        shutdown_daemon(sig_w, daemon);
        srv.join().unwrap();
        assert_eq!(req_count.load(Ordering::Relaxed), 100);
        assert!(!sock_path.exists());
    }

    #[test]
    fn e2e_retry_after_429_and_sigterm_drain_clean_sock() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let srv = std::thread::spawn(move || {
            for attempt in 0..2 {
                let (mut sock, _) = listener.accept().unwrap();
                let mut buf = [0u8; 4096];
                let _ = sock.read(&mut buf);
                if attempt == 0 {
                    sock.write_all(
                        b"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 0\r\nContent-Length: 0\r\n\r\n",
                    )
                    .unwrap();
                } else {
                    let body = "data: {\"choices\":[{\"delta\":{\"content\":\"recovered\"}}]}\n\ndata: [DONE]\n\n";
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    sock.write_all(resp.as_bytes()).unwrap();
                }
            }
        });

        let (sock_path, sig_w, daemon) =
            spawn_daemon_with_mock("retry429", &format!("http://127.0.0.1:{port}"));
        let client = UnixStream::connect(&sock_path).unwrap();
        let mut reader = io::BufReader::new(client.try_clone().unwrap());
        let mut writer = client;
        writeln!(
            writer,
            "{{\"id\":1,\"method\":\"turn.send\",\"params\":{{\"name\":\"r\",\"prompt\":\"go\"}}}}"
        )
        .unwrap();

        let mut line = String::new();
        let mut got = String::new();
        loop {
            line.clear();
            reader.read_line(&mut line).unwrap();
            let v: serde_json::Value = serde_json::from_str(&line).unwrap();
            if v.get("method").and_then(|m| m.as_str()) == Some("turn.delta") {
                got.push_str(v["params"]["block"]["spans"][0]["text"].as_str().unwrap());
            } else if v.get("method").and_then(|m| m.as_str()) == Some("turn.done") {
                assert_eq!(v["params"]["status"], "ok");
                break;
            }
        }
        assert_eq!(got, "recovered");
        drop(writer);
        shutdown_daemon(sig_w, daemon);
        srv.join().unwrap();
        assert!(!sock_path.exists());
    }

    #[test]
    fn e2e_sigterm_drains_inflight_turn_and_persists_wal() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let (tx_first, rx_first) = std::sync::mpsc::channel();
        let (tx_release, rx_release) = std::sync::mpsc::channel();

        let srv = std::thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let mut buf = [0u8; 4096];
            let _ = sock.read(&mut buf);
            let part1 = "data: {\"choices\":[{\"delta\":{\"content\":\"hello \"}}]}\n\n";
            let part2 =
                "data: {\"choices\":[{\"delta\":{\"content\":\"world\"}}]}\n\ndata: [DONE]\n\n";
            let head = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\n\r\n{}",
                part1.len() + part2.len(),
                part1
            );
            sock.write_all(head.as_bytes()).unwrap();
            sock.flush().unwrap();
            tx_first.send(()).unwrap();
            rx_release.recv().unwrap();
            sock.write_all(part2.as_bytes()).unwrap();
            sock.flush().unwrap();
        });

        let (sock_path, state_dir) = test_paths("sigdrain");
        let (sig_r, sig_w) = create_shutdown_pipe().unwrap();
        let cfg = DaemonConfig {
            sock_path: sock_path.clone(),
            state_dir: state_dir.clone(),
            standalone: false,
            yolo: false,
            default_model: DEFAULT_MODEL.to_string(),
            default_effort: DEFAULT_EFFORT.to_string(),
            providers: vec![crate::config::ProviderEntry {
                id: "test".into(),
                name: "Test".into(),
                base_url: format!("http://127.0.0.1:{port}"),
                api_key: Some("test-key".into()),
                models: vec![crate::config::ModelEntry {
                    id: DEFAULT_MODEL.to_string(),
                    context_window: 128_000,
                    input_limit: None,
                    max_output: 8_192,
                    supports_reasoning: false,
                    supports_tools: true,
                    input: &["text"],
                    output: &["text"],
                    temperature: None,
                    efforts: Vec::new(),
                    wallet_only: false,
                    source: "config",
                }],
            }],
            default_provider: Some("test".into()),
            version: "0.1.0",
            workdir: std::env::current_dir().unwrap(),
        };
        let mut reactor = DaemonReactor::bind(cfg, sig_r).unwrap();
        let daemon = std::thread::spawn(move || {
            reactor.run().unwrap();
        });
        let client = UnixStream::connect(&sock_path).unwrap();
        let mut reader = io::BufReader::new(client.try_clone().unwrap());
        let mut writer = client;
        writeln!(
            writer,
            "{{\"id\":1,\"method\":\"turn.send\",\"params\":{{\"name\":\"drain\",\"prompt\":\"hi\"}}}}"
        )
        .unwrap();

        // Wait until first delta arrives, then trigger shutdown pipe while turn is mid-flight.
        rx_first.recv().unwrap();
        let mut line = String::new();
        let mut got = String::new();
        loop {
            line.clear();
            reader.read_line(&mut line).unwrap();
            let v: serde_json::Value = serde_json::from_str(&line).unwrap();
            if v.get("method").and_then(|m| m.as_str()) == Some("turn.delta") {
                got.push_str(v["params"]["block"]["spans"][0]["text"].as_str().unwrap());
                break;
            }
        }
        assert_eq!(got, "hello ");

        // Trigger SIGTERM drain pipe while second SSE chunk is still pending.
        let byte = b'T';
        // SAFETY: `sig_w` is open.
        let _ = unsafe { libc::write(sig_w.as_raw_fd(), (&raw const byte).cast(), 1) };

        // New turn submissions must fail closed with E_BUSY while draining.
        writeln!(
            writer,
            "{{\"id\":2,\"method\":\"turn.send\",\"params\":{{\"name\":\"drain\",\"prompt\":\"rejected\"}}}}"
        )
        .unwrap();
        // Release chunk 2 from upstream and confirm both E_BUSY and full turn.done complete before exit.
        tx_release.send(()).unwrap();
        let mut saw_busy = false;
        let mut saw_done = false;
        while !saw_busy || !saw_done {
            line.clear();
            let n = reader.read_line(&mut line).unwrap();
            assert!(n > 0, "daemon exited before draining inflight turn");
            let v: serde_json::Value = serde_json::from_str(&line).unwrap();
            if v.get("id").and_then(|x| x.as_u64()) == Some(2) {
                assert_eq!(v["error"]["code"], "E_BUSY");
                saw_busy = true;
            } else if v.get("method").and_then(|m| m.as_str()) == Some("turn.delta") {
                got.push_str(v["params"]["block"]["spans"][0]["text"].as_str().unwrap());
            } else if v.get("method").and_then(|m| m.as_str()) == Some("turn.done") {
                assert_eq!(v["params"]["status"], "ok");
                saw_done = true;
            }
        }
        assert_eq!(got, "hello world");

        drop(writer);
        drop(sig_w);
        daemon.join().unwrap();
        srv.join().unwrap();
        assert!(!sock_path.exists());

        // Reopen persisted WAL and verify the drained turn committed durably.
        let mut verify_mgr = SessionManager::new(
            state_dir.clone(),
            DEFAULT_MODEL.to_string(),
            DEFAULT_EFFORT.to_string(),
        );
        let sidx = verify_mgr.open_or_create("drain", false).unwrap();
        assert_eq!(verify_mgr.sessions[sidx].messages.len(), 2);
        assert_eq!(verify_mgr.sessions[sidx].messages[0].content, "hi");
        assert_eq!(verify_mgr.sessions[sidx].messages[1].content, "hello world");
        drop(verify_mgr);
        if let Some(root) = state_dir.parent() {
            let _ = fs::remove_dir_all(root);
        }
    }

    fn spawn_daemon_in(
        tag: &str,
        base_url: &str,
        workdir: PathBuf,
        yolo: bool,
    ) -> (PathBuf, OwnedFd, std::thread::JoinHandle<()>) {
        let (sock_path, state_dir) = test_paths(tag);
        let (sig_r, sig_w) = create_shutdown_pipe().unwrap();
        let cfg = DaemonConfig {
            sock_path: sock_path.clone(),
            state_dir,
            standalone: true,
            yolo,
            default_model: DEFAULT_MODEL.to_string(),
            default_effort: DEFAULT_EFFORT.to_string(),
            providers: vec![crate::config::ProviderEntry {
                id: "test".into(),
                name: "Test".into(),
                base_url: base_url.to_string(),
                api_key: Some("test-key".into()),
                models: vec![crate::config::ModelEntry {
                    id: DEFAULT_MODEL.to_string(),
                    context_window: 128_000,
                    input_limit: None,
                    max_output: 8_192,
                    supports_reasoning: false,
                    supports_tools: true,
                    input: &["text"],
                    output: &["text"],
                    temperature: None,
                    efforts: Vec::new(),
                    wallet_only: false,
                    source: "config",
                }],
            }],
            default_provider: Some("test".into()),
            version: "0.1.0",
            workdir,
        };
        let mut reactor = DaemonReactor::bind(cfg, sig_r).unwrap();
        let handle = std::thread::spawn(move || {
            reactor.run().unwrap();
        });
        (sock_path, sig_w, handle)
    }

    fn read_full_http_request(sock: &mut std::net::TcpStream) -> Vec<u8> {
        let mut acc = Vec::new();
        let mut buf = [0u8; 4096];
        loop {
            let n = sock.read(&mut buf).unwrap();
            if n == 0 {
                break;
            }
            acc.extend_from_slice(&buf[..n]);
            if let Some(pos) = acc.windows(4).position(|w| w == b"\r\n\r\n") {
                let head = String::from_utf8_lossy(&acc[..pos]).into_owned();
                let cl = head
                    .lines()
                    .find_map(|l| l.strip_prefix("Content-Length:"))
                    .and_then(|v| v.trim().parse::<usize>().ok())
                    .unwrap_or(0);
                while acc.len() < pos + 4 + cl {
                    let n = sock.read(&mut buf).unwrap();
                    if n == 0 {
                        break;
                    }
                    acc.extend_from_slice(&buf[..n]);
                }
                break;
            }
        }
        acc
    }

    fn sse_response(sock: &mut std::net::TcpStream, body: &str) {
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\n\r\n{}",
            body.len(),
            body
        );
        sock.write_all(resp.as_bytes()).unwrap();
    }

    fn tool_call_sse(name: &str, args_json: &str) -> String {
        let args_escaped = serde_json::to_string(args_json).unwrap();
        let name_escaped = serde_json::to_string(name).unwrap();
        format!(
            "data: {{\"choices\":[{{\"delta\":{{\"tool_calls\":[{{\"index\":0,\"id\":\"call_1\",\"function\":{{\"name\":{name_escaped},\"arguments\":{args_escaped}}}}}]}},\"finish_reason\":\"tool_calls\"}}]}}\n\ndata: [DONE]\n\n"
        )
    }

    fn read_until_done(reader: &mut io::BufReader<UnixStream>) -> (String, Vec<String>) {
        let mut got = String::new();
        let mut lines = Vec::new();
        loop {
            let mut line = String::new();
            let n = reader.read_line(&mut line).unwrap();
            assert!(n > 0, "unexpected EOF waiting for turn.done");
            let v: serde_json::Value = serde_json::from_str(&line).unwrap();
            if v.get("method").and_then(|m| m.as_str()) == Some("turn.delta") {
                if let Some(t) = v["params"]["block"]["spans"]
                    .as_array()
                    .and_then(|a| a.first())
                    .and_then(|s| s["text"].as_str())
                {
                    got.push_str(t);
                }
            } else if v.get("method").and_then(|m| m.as_str()) == Some("turn.done") {
                lines.push(line);
                break;
            } else {
                lines.push(line);
            }
        }
        (got, lines)
    }

    fn temp_workdir(tag: &str) -> PathBuf {
        let p = std::env::temp_dir().join(format!(
            "mcode_workdir_{tag}_{}_{}",
            std::process::id(),
            now_ms()
        ));
        let _ = fs::remove_dir_all(&p);
        fs::create_dir_all(p.join(".mcode")).unwrap();
        p
    }

    #[test]
    fn separate_iteration_adds_blank_line_once() {
        let mut empty = Vec::new();
        separate_iteration(&mut empty);
        assert!(empty.is_empty());

        let mut plain = b"hola".to_vec();
        separate_iteration(&mut plain);
        assert_eq!(plain, b"hola\n\n");
        let once = plain.clone();
        separate_iteration(&mut plain);
        assert_eq!(plain, once);

        let mut single = b"linea\n".to_vec();
        separate_iteration(&mut single);
        assert_eq!(single, b"linea\n\n");
    }

    #[test]
    fn tool_call_executes_under_sandbox_and_returns_real_seccomp_status() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let (tx_body, rx_body) = std::sync::mpsc::channel::<String>();
        let tool_sse = tool_call_sse(
            "bash",
            r#"{"command":"grep -E '^Seccomp:' /proc/$$/status"}"#,
        );
        let srv = std::thread::spawn(move || {
            let (mut s1, _) = listener.accept().unwrap();
            let req1 = read_full_http_request(&mut s1);
            assert!(String::from_utf8_lossy(&req1).contains("\"tools\""));
            sse_response(&mut s1, &tool_sse);
            let (mut s2, _) = listener.accept().unwrap();
            let req2 = read_full_http_request(&mut s2);
            tx_body
                .send(String::from_utf8_lossy(&req2).into_owned())
                .unwrap();
            sse_response(
                &mut s2,
                "data: {\"choices\":[{\"delta\":{\"content\":\"sandbox-ok\"}}]}\n\ndata: [DONE]\n\n",
            );
        });

        let work = temp_workdir("toolcall");
        fs::write(
            work.join(".mcode/config.json"),
            br#"{"permissions":{"allow":["bash:*"]}}"#,
        )
        .unwrap();
        let (sock_path, sig_w, daemon) = spawn_daemon_in(
            "toolcall",
            &format!("http://127.0.0.1:{port}"),
            work.clone(),
            false,
        );
        let client = UnixStream::connect(&sock_path).unwrap();
        let mut reader = io::BufReader::new(client.try_clone().unwrap());
        let mut writer = client;
        writeln!(
            writer,
            "{{\"id\":1,\"method\":\"session.open\",\"params\":{{\"name\":\"tools\"}}}}"
        )
        .unwrap();
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        writeln!(
            writer,
            "{{\"id\":2,\"method\":\"turn.send\",\"params\":{{\"session_id\":1,\"prompt\":\"check seccomp\"}}}}"
        )
        .unwrap();
        let (got, lines) = read_until_done(&mut reader);
        assert_eq!(got, "sandbox-ok");
        assert!(
            lines.iter().any(|l| l.contains("\"turn.reset\"")),
            "expected turn.reset boundary before resumed iteration: {lines:?}"
        );
        let req2 = rx_body.recv().unwrap();
        assert!(
            req2.contains("Seccomp:\\t2"),
            "missing seccomp in follow-up request: {req2}"
        );
        assert!(
            req2.contains("\"role\":\"tool\""),
            "missing tool role in follow-up: {req2}"
        );

        drop(writer);
        shutdown_daemon(sig_w, daemon);
        srv.join().unwrap();
        let _ = fs::remove_dir_all(&work);
    }

    #[test]
    fn permissions_prompt_timeout_auto_denies_and_writes_audit() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let tool_sse = tool_call_sse("bash", r#"{"command":"echo hi"}"#);
        let (tx_body, rx_body) = std::sync::mpsc::channel::<String>();
        let srv = std::thread::spawn(move || {
            let (mut s1, _) = listener.accept().unwrap();
            let _ = read_full_http_request(&mut s1);
            sse_response(&mut s1, &tool_sse);
            let (mut s2, _) = listener.accept().unwrap();
            let req2 = read_full_http_request(&mut s2);
            tx_body
                .send(String::from_utf8_lossy(&req2).into_owned())
                .unwrap();
            sse_response(
                &mut s2,
                "data: {\"choices\":[{\"delta\":{\"content\":\"after-timeout\"}}]}\n\ndata: [DONE]\n\n",
            );
        });

        let work = temp_workdir("permtimeout");
        fs::write(
            work.join(".mcode/config.json"),
            br#"{"permissions":{"ask":["bash:*"]},"prompt_timeout_s":1}"#,
        )
        .unwrap();
        let (sock_path, sig_w, daemon) = spawn_daemon_in(
            "permtimeout",
            &format!("http://127.0.0.1:{port}"),
            work.clone(),
            false,
        );
        let client = UnixStream::connect(&sock_path).unwrap();
        let mut reader = io::BufReader::new(client.try_clone().unwrap());
        let mut writer = client;
        writeln!(
            writer,
            "{{\"id\":1,\"method\":\"session.open\",\"params\":{{\"name\":\"perm\"}}}}"
        )
        .unwrap();
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        writeln!(
            writer,
            "{{\"id\":2,\"method\":\"turn.send\",\"params\":{{\"session_id\":1,\"prompt\":\"go\"}}}}"
        )
        .unwrap();
        let mut saw_prompt = false;
        let mut got = String::new();
        loop {
            line.clear();
            let n = reader.read_line(&mut line).unwrap();
            assert!(n > 0);
            let v: serde_json::Value = serde_json::from_str(&line).unwrap();
            if v.get("method").and_then(|m| m.as_str()) == Some("permissions.prompt") {
                assert!(v["params"]["permission_id"].as_u64().is_some());
                sail_prompt();
                saw_prompt = true;
            } else if v.get("method").and_then(|m| m.as_str()) == Some("turn.delta") {
                got.push_str(v["params"]["block"]["spans"][0]["text"].as_str().unwrap());
            } else if v.get("method").and_then(|m| m.as_str()) == Some("turn.done") {
                break;
            }
        }
        assert!(saw_prompt, "expected permissions.prompt");
        assert_eq!(got, "after-timeout");
        let req2 = rx_body.recv().unwrap();
        assert!(
            req2.contains("permission denied (prompt timeout)"),
            "follow-up must receive fail-closed denial: {req2}"
        );

        writeln!(
            writer,
            "{{\"id\":3,\"method\":\"audit.tail\",\"params\":{{\"session_id\":1,\"since_lsn\":0,\"limit\":100}}}}"
        )
        .unwrap();
        let mut audit_ok = false;
        let mut audit_lines = String::new();
        loop {
            line.clear();
            reader.read_line(&mut line).unwrap();
            if line.contains("\"id\":3") {
                audit_lines.push_str(&line);
                break;
            }
            audit_lines.push_str(&line);
        }
        let audit: serde_json::Value = serde_json::from_str(audit_lines.trim()).unwrap();
        for e in audit["result"]["entries"].as_array().unwrap() {
            if e["kind"].as_u64() == Some(5)
                && e["detail"]
                    .as_str()
                    .is_some_and(|d| d.contains("permission_timeout"))
            {
                audit_ok = true;
            }
        }
        assert!(
            audit_ok,
            "expected KIND_AUDIT permission_timeout: {audit_lines}"
        );

        drop(writer);
        shutdown_daemon(sig_w, daemon);
        srv.join().unwrap();
        let _ = fs::remove_dir_all(&work);
        fn sail_prompt() {}
    }

    #[test]
    fn yolo_auto_approves_ask_and_records_audit() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let tool_sse = tool_call_sse("bash", r#"{"command":"echo yolo"}"#);
        let srv = std::thread::spawn(move || {
            let (mut s1, _) = listener.accept().unwrap();
            let _ = read_full_http_request(&mut s1);
            sse_response(&mut s1, &tool_sse);
            let (mut s2, _) = listener.accept().unwrap();
            let _ = read_full_http_request(&mut s2);
            sse_response(
                &mut s2,
                "data: {\"choices\":[{\"delta\":{\"content\":\"yolo-ok\"}}]}\n\ndata: [DONE]\n\n",
            );
        });
        let work = temp_workdir("yolo");
        fs::write(
            work.join(".mcode/config.json"),
            br#"{"permissions":{"ask":["bash:*"]}}"#,
        )
        .unwrap();
        let (sock_path, sig_w, daemon) = spawn_daemon_in(
            "yolo",
            &format!("http://127.0.0.1:{port}"),
            work.clone(),
            true,
        );
        let client = UnixStream::connect(&sock_path).unwrap();
        let mut reader = io::BufReader::new(client.try_clone().unwrap());
        let mut writer = client;
        writeln!(
            writer,
            "{{\"id\":1,\"method\":\"session.open\",\"params\":{{\"name\":\"yolo\"}}}}"
        )
        .unwrap();
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        writeln!(
            writer,
            "{{\"id\":2,\"method\":\"turn.send\",\"params\":{{\"session_id\":1,\"prompt\":\"go\"}}}}"
        )
        .unwrap();
        let (got, lines) = read_until_done(&mut reader);
        assert_eq!(got, "yolo-ok");
        for l in &lines {
            assert!(
                !l.contains("permissions.prompt"),
                "yolo must not prompt: {l}"
            );
        }
        writeln!(
            writer,
            "{{\"id\":3,\"method\":\"audit.tail\",\"params\":{{\"session_id\":1,\"since_lsn\":0,\"limit\":100}}}}"
        )
        .unwrap();
        let mut audit_lines = String::new();
        loop {
            line.clear();
            reader.read_line(&mut line).unwrap();
            audit_lines.push_str(&line);
            if line.contains("\"id\":3") {
                break;
            }
        }
        let audit: serde_json::Value = serde_json::from_str(audit_lines.trim()).unwrap();
        let has_yolo = audit["result"]["entries"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| {
                e["kind"].as_u64() == Some(5)
                    && e["detail"]
                        .as_str()
                        .is_some_and(|d| d.contains("yolo_allow"))
            });
        assert!(has_yolo, "expected KIND_AUDIT yolo_allow: {audit_lines}");

        drop(writer);
        shutdown_daemon(sig_w, daemon);
        srv.join().unwrap();
        let _ = fs::remove_dir_all(&work);
    }

    #[test]
    fn h1_plan_mode_blocks_bash_before_yolo_and_permissions() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let (tx_body, rx_body) = std::sync::mpsc::channel::<String>();
        let tool_sse = tool_call_sse("bash", r#"{"command":"touch pwned"}"#);
        let srv = std::thread::spawn(move || {
            let (mut s1, _) = listener.accept().unwrap();
            let _ = read_full_http_request(&mut s1);
            sse_response(&mut s1, &tool_sse);
            let (mut s2, _) = listener.accept().unwrap();
            let req2 = read_full_http_request(&mut s2);
            tx_body
                .send(String::from_utf8_lossy(&req2).into_owned())
                .unwrap();
            sse_response(
                &mut s2,
                "data: {\"choices\":[{\"delta\":{\"content\":\"plan-blocked\"}}]}\n\ndata: [DONE]\n\n",
            );
        });
        let work = temp_workdir("planh1");
        fs::write(
            work.join(".mcode/config.json"),
            br#"{"permissions":{"ask":["bash:*"]}}"#,
        )
        .unwrap();
        let (sock_path, sig_w, daemon) = spawn_daemon_in(
            "planh1",
            &format!("http://127.0.0.1:{port}"),
            work.clone(),
            true,
        );
        let client = UnixStream::connect(&sock_path).unwrap();
        let mut reader = io::BufReader::new(client.try_clone().unwrap());
        let mut writer = client;
        writeln!(
            writer,
            "{{\"id\":1,\"method\":\"session.open\",\"params\":{{\"name\":\"plan\"}}}}"
        )
        .unwrap();
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        writeln!(
            writer,
            "{{\"id\":2,\"method\":\"plan.set\",\"params\":{{\"session_id\":1,\"on\":true}}}}"
        )
        .unwrap();
        line.clear();
        reader.read_line(&mut line).unwrap();
        let plan_resp: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(plan_resp["result"]["plan"], true, "plan.set failed: {line}");
        writeln!(
            writer,
            "{{\"id\":3,\"method\":\"turn.send\",\"params\":{{\"session_id\":1,\"prompt\":\"go\"}}}}"
        )
        .unwrap();
        let (got, lines) = read_until_done(&mut reader);
        assert_eq!(got, "plan-blocked");
        for l in &lines {
            assert!(
                !l.contains("permissions.prompt"),
                "plan must block before prompts: {l}"
            );
        }
        let req2 = rx_body.recv().unwrap();
        assert!(
            req2.contains("plan mode is read-only"),
            "follow-up must carry plan denial: {req2}"
        );
        assert!(
            !work.join("pwned").exists(),
            "plan mode executed bash under --yolo"
        );

        drop(writer);
        shutdown_daemon(sig_w, daemon);
        srv.join().unwrap();
        let _ = fs::remove_dir_all(&work);
    }

    #[test]
    fn media_ingest_and_fetch_roundtrip_over_scm_rights() {
        let (sock_path, sig_w, daemon) = spawn_daemon_with_mock("media", "http://127.0.0.1:1");
        let mut stream = UnixStream::connect(&sock_path).unwrap();
        let png = b"\x89PNG\r\n\x1a\nmedia-payload-0123456789abcdef";
        let in_fd = crate::ipc::create_sealed_memfd("test-media", png).unwrap();
        let ingest = "{\"id\":1,\"method\":\"media.ingest\",\"params\":{}}\n";
        let sent = crate::ipc::send_fd_with_bytes(
            stream.as_raw_fd(),
            ingest.as_bytes(),
            in_fd.as_raw_fd(),
        )
        .unwrap();
        assert_eq!(sent, ingest.len());

        let fd_raw = stream.as_raw_fd();
        let mut resp_buf = [0u8; 4096];
        let mut acc = Vec::new();
        loop {
            let (n, fds) = crate::ipc::recv_bytes_with_fds(fd_raw, &mut resp_buf).unwrap();
            assert!(fds.is_empty());
            acc.extend_from_slice(&resp_buf[..n]);
            if acc.contains(&b'\n') {
                break;
            }
        }
        let text = String::from_utf8(acc).unwrap();
        assert!(text.contains("\"media_id\":1"), "{text}");
        assert!(text.contains("\"mime\":\"image/png\""), "{text}");

        let fetch = "{\"id\":2,\"method\":\"media.fetch\",\"params\":{\"media_id\":1}}\n";
        stream.write_all(fetch.as_bytes()).unwrap();
        let mut got_fd: Option<OwnedFd> = None;
        let mut fb = Vec::new();
        for _ in 0..8 {
            let (n, fds) = crate::ipc::recv_bytes_with_fds(fd_raw, &mut resp_buf).unwrap();
            fb.extend_from_slice(&resp_buf[..n]);
            if let Some(fd) = fds.into_iter().next() {
                got_fd = Some(fd);
            }
            if fb.contains(&b'\n') && got_fd.is_some() {
                break;
            }
        }
        assert!(String::from_utf8_lossy(&fb).contains("\"media_id\":1"));
        let fd = got_fd.expect("media.fetch must return sealed memfd via SCM_RIGHTS");
        // SAFETY: `fd` is an open memfd descriptor.
        let seals = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_GET_SEALS) };
        assert_eq!(
            seals & (libc::F_SEAL_WRITE | libc::F_SEAL_SEAL),
            libc::F_SEAL_WRITE | libc::F_SEAL_SEAL
        );
        let mut f = File::from(fd);
        let mut data = Vec::new();
        f.read_to_end(&mut data).unwrap();
        assert_eq!(data, png);
        drop(stream);
        shutdown_daemon(sig_w, daemon);
    }

    #[test]
    fn turn_send_rejects_attachment_for_text_only_model() {
        let (sock_path, sig_w, daemon) =
            spawn_daemon_with_mock("media_unsupported", "http://127.0.0.1:1");
        let mut stream = UnixStream::connect(&sock_path).unwrap();
        let mut reader = io::BufReader::new(stream.try_clone().unwrap());

        writeln!(
            stream,
            "{{\"id\":1,\"method\":\"session.open\",\"params\":{{\"name\":\"media\"}}}}"
        )
        .unwrap();
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        assert!(line.contains("\"session_id\":1"), "{line}");

        let png = b"\x89PNG\r\n\x1a\nunsupported-model-payload";
        let in_fd = crate::ipc::create_sealed_memfd("test-media-unsupported", png).unwrap();
        let ingest = "{\"id\":2,\"method\":\"media.ingest\",\"params\":{\"name\":\"pic.png\"}}\n";
        crate::ipc::send_fd_with_bytes(stream.as_raw_fd(), ingest.as_bytes(), in_fd.as_raw_fd())
            .unwrap();
        line.clear();
        reader.read_line(&mut line).unwrap();
        assert!(line.contains("\"media_id\":1"), "{line}");

        writeln!(
            stream,
            "{{\"id\":3,\"method\":\"turn.send\",\"params\":{{\"session\":\"media\",\"prompt\":\"\",\"media_ids\":[1]}}}}"
        )
        .unwrap();
        line.clear();
        reader.read_line(&mut line).unwrap();
        assert!(line.contains("E_UNSUPPORTED"), "{line}");
        assert!(line.contains("does not support"), "{line}");

        drop(reader);
        drop(stream);
        shutdown_daemon(sig_w, daemon);
    }

    #[test]
    fn two_pipelined_media_fetches_return_both_memfds() {
        let (sock_path, sig_w, daemon) = spawn_daemon_with_mock("media2", "http://127.0.0.1:1");
        let mut stream = UnixStream::connect(&sock_path).unwrap();
        let png = b"\x89PNG\r\n\x1a\npipelined-two-fetch";
        let in_fd = crate::ipc::create_sealed_memfd("test-media2", png).unwrap();
        let ingest = "{\"id\":1,\"method\":\"media.ingest\",\"params\":{}}\n";
        crate::ipc::send_fd_with_bytes(stream.as_raw_fd(), ingest.as_bytes(), in_fd.as_raw_fd())
            .unwrap();
        let fd_raw = stream.as_raw_fd();
        let mut rb = [0u8; 4096];
        let mut acc = Vec::new();
        loop {
            let (n, fds) = crate::ipc::recv_bytes_with_fds(fd_raw, &mut rb).unwrap();
            assert!(fds.is_empty());
            acc.extend_from_slice(&rb[..n]);
            if acc.contains(&b'\n') {
                break;
            }
        }
        assert!(String::from_utf8_lossy(&acc).contains("\"media_id\":1"));

        let two = "{\"id\":2,\"method\":\"media.fetch\",\"params\":{\"media_id\":1}}\n{\"id\":3,\"method\":\"media.fetch\",\"params\":{\"media_id\":1}}\n";
        stream.write_all(two.as_bytes()).unwrap();
        let mut lines = 0usize;
        let mut fds_got = Vec::new();
        let mut buf = Vec::new();
        for _ in 0..32 {
            let (n, fds) = crate::ipc::recv_bytes_with_fds(fd_raw, &mut rb).unwrap();
            buf.extend_from_slice(&rb[..n]);
            fds_got.extend(fds);
            lines = buf.iter().filter(|&&b| b == b'\n').count();
            if lines >= 2 && fds_got.len() >= 2 {
                break;
            }
        }
        assert_eq!(
            lines,
            2,
            "both fetch responses must arrive: {:?}",
            String::from_utf8_lossy(&buf)
        );
        let text = String::from_utf8_lossy(&buf).to_string();
        assert!(
            text.contains("\"id\":2") && text.contains("\"id\":3"),
            "{text}"
        );
        assert_eq!(
            fds_got.len(),
            2,
            "both responses must carry an SCM_RIGHTS memfd"
        );
        for fd in fds_got {
            let mut f = File::from(fd);
            let mut data = Vec::new();
            f.read_to_end(&mut data).unwrap();
            assert_eq!(data, png);
        }
        drop(stream);
        shutdown_daemon(sig_w, daemon);
    }

    #[test]
    fn models_route_to_the_provider_that_lists_them_with_fallback() {
        let cfg = DaemonConfig {
            sock_path: PathBuf::new(),
            state_dir: PathBuf::new(),
            standalone: true,
            yolo: false,
            default_model: DEFAULT_MODEL.to_string(),
            default_effort: DEFAULT_EFFORT.to_string(),
            providers: vec![
                crate::config::ProviderEntry {
                    id: "relay".into(),
                    name: "Relay".into(),
                    base_url: "http://127.0.0.1:8090/v1".into(),
                    api_key: Some("relay-key".into()),
                    models: vec![crate::config::ModelEntry {
                        id: "deepseek-v4.1-flash-free".into(),
                        context_window: 1_048_576,
                        input_limit: None,
                        max_output: 393_216,
                        supports_reasoning: true,
                        supports_tools: true,
                        input: &["text"],
                        output: &["text"],
                        temperature: Some(true),
                        efforts: Vec::new(),
                        wallet_only: false,
                        source: "config",
                    }],
                },
                crate::config::ProviderEntry {
                    id: "openkodo".into(),
                    name: "OpenKodo".into(),
                    base_url: "https://api.openkodo.ai/v1".into(),
                    api_key: Some("official-key".into()),
                    models: vec![
                        crate::config::ModelEntry {
                            id: "deepseek-flash".into(),
                            context_window: 1_000_000,
                            input_limit: None,
                            max_output: 65_536,
                            supports_reasoning: true,
                            supports_tools: true,
                            input: &["text", "image"],
                            output: &["text"],
                            temperature: Some(true),
                            efforts: Vec::new(),
                            wallet_only: false,
                            source: "config",
                        },
                        crate::config::ModelEntry {
                            id: "deepseek-v4-pro".into(),
                            context_window: 1_000_000,
                            input_limit: None,
                            max_output: 131_072,
                            supports_reasoning: true,
                            supports_tools: true,
                            input: &["text"],
                            output: &["text"],
                            temperature: Some(true),
                            efforts: Vec::new(),
                            wallet_only: false,
                            source: "config",
                        },
                    ],
                },
            ],
            default_provider: Some("relay".into()),
            version: "0.1.0",
            workdir: PathBuf::new(),
        };
        let (url, key) = cfg.upstream_for_model("deepseek-flash").unwrap();
        assert!(url.contains("openkodo"));
        assert_eq!(key, Some("official-key"));
        let (url, key) = cfg.upstream_for_model("deepseek-v4-pro").unwrap();
        assert!(url.contains("openkodo"));
        assert_eq!(key, Some("official-key"));
        let (url, key) = cfg.upstream_for_model("deepseek-v4.1-flash-free").unwrap();
        assert!(url.contains("127.0.0.1"));
        assert_eq!(key, Some("relay-key"));
        // Unknown model falls back to the default provider.
        let (url, key) = cfg.upstream_for_model("mystery").unwrap();
        assert!(url.contains("127.0.0.1"));
        assert_eq!(key, Some("relay-key"));
    }
}
