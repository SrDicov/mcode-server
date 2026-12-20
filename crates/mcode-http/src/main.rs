//! `mcode-http`: out-of-process HTTP/SSE adapter exposing the OpenCode API (`v1` + `v2`)
//! over `mcd/1` Unix sockets and read-only WAL inspection.

mod attach;
mod auth;
mod daemon;
mod sse;
mod types;
mod wal_read;

use std::collections::{HashMap, HashSet, VecDeque};
use std::ffi::CString;
use std::fs;
use std::io::{self, Read, Write};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, TcpStream};
use std::os::fd::{AsRawFd, RawFd};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use attach::{MAX_FILES_PER_PROMPT, UploadFile, encode_base64, parse_file_input};
use auth::{AuthConfig, base64_url_encode, sha256, should_send_www_authenticate};
use daemon::{DaemonEvent, DaemonPool, DaemonResponse, create_sealed_memfd};
use sse::{EncodedEvent, SseFormat, SseTranslator, now_ms};
use types::{
    CreateSessionReq, DEFAULT_AGENT_ID, DEFAULT_PROVIDER_ID, LocationProjectRef, LocationPublicRef,
    McdHealthResult, McdMcpListResult, McdMediaIngestResult, McdModelEntry, McdModelListResult,
    McdPermissionsGetResult, McdSessionListResult, McdSessionRemovedResult, McdSessionSummary,
    McdTurnAcceptedResult, ModelRefInput, ModelRefOut, MsgTimeCreated, PROJECT_ID, PatchSessionReq,
    TokenUsageOut, V1HealthResp, V1PathResp, V1PermissionReplyReq, V1ProjectInfo, V1PromptReq,
    V1ProviderInfo, V1ProvidersResp, V1SessionInfo, V1SessionTime, V2ConfigEntry, V2ConfigInfo,
    V2ConfigModel, V2Cursor, V2DataResp, V2ListResp, V2LocationInfo, V2ModelCapabilities,
    V2ModelCost, V2ModelCostCache, V2ModelInfo, V2ModelLimit, V2ModelTime, V2ModelVariant,
    V2ModelVariantSettings, V2PermissionReplyReq, V2PermissionReqView, V2ProjectInfo,
    V2ProjectTime, V2PromptReq, V2ProviderInfo, V2ServerCaps, V2ServerInfoResp, V2ServerPaths,
    V2SessionInfo, V2SessionTime, V2UserFile, build_v1_messages, build_v2_messages,
    live_user_msg_id, map_reply_decision, parse_perm_id, perm_request_id, session_id_to_name,
    session_name_to_id, slugify_title, split_model_ref,
};
use wal_read::{WalCache, WalMessage, WalRole};

const DEFAULT_BIND: &str = "127.0.0.1:4096";
const OPENCODE_COMPAT_VERSION: &str = "2.6.6";
const MAX_HTTP_HEAD: usize = 16 * 1024;
const MAX_HTTP_BODY: usize = 16 * 1024 * 1024;
const MAX_TCP_CLIENTS: usize = 64;
const MAX_SSE_TX_BYTES: usize = 2 * 1024 * 1024;
const SSE_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(15);
const RPC_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_RATE_LIMIT_PER_MIN: u32 = 60;
const RATE_LIMIT_WINDOW: Duration = Duration::from_secs(60);
const MAX_TITLE_BYTES: usize = 4096;
const ETAG_MAX_BYTES: usize = 2 * 1024 * 1024;
const ETAG_VARY: &str = "Accept-Encoding, Authorization, X-OpenCode-Directory";

static STOP_REQUESTED: AtomicBool = AtomicBool::new(false);

extern "C" fn handle_term_signal(_sig: libc::c_int) {
    STOP_REQUESTED.store(true, Ordering::Relaxed);
}

fn install_signal_handlers() {
    // SAFETY: `SIG_IGN` on `SIGPIPE` prevents socket write disconnects from terminating the process.
    unsafe {
        libc::signal(libc::SIGPIPE, libc::SIG_IGN);
        libc::signal(
            libc::SIGTERM,
            handle_term_signal as *const () as libc::sighandler_t,
        );
        libc::signal(
            libc::SIGINT,
            handle_term_signal as *const () as libc::sighandler_t,
        );
    }
}

struct Config {
    bind: SocketAddr,
    sock: PathBuf,
    sessions_dir: PathBuf,
    media_dir: PathBuf,
    titles_dir: PathBuf,
    workdir: String,
    auth: AuthConfig,
    rate_limit_per_min: u32,
    pair_only: bool,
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

fn default_state_dir() -> PathBuf {
    if let Ok(v) = std::env::var("MCODE_STATE_DIR")
        && !v.trim().is_empty()
    {
        return PathBuf::from(v.trim());
    }
    let home = std::env::var("HOME").unwrap_or_else(|_| "/tmp".into());
    PathBuf::from(home).join(".mcode")
}

fn load_config() -> Result<Config, String> {
    let mut bind_raw =
        std::env::var("MCODE_HTTP_BIND").unwrap_or_else(|_| DEFAULT_BIND.to_string());
    let mut sock_override: Option<PathBuf> = None;
    let mut state_override: Option<PathBuf> = None;
    let mut workdir_override: Option<PathBuf> = None;
    let mut pair_only = false;

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--pair" => pair_only = true,
            "--bind" => {
                bind_raw = args
                    .next()
                    .ok_or_else(|| "--bind requires host:port".to_string())?;
            }
            "--sock" => {
                sock_override = Some(PathBuf::from(
                    args.next()
                        .ok_or_else(|| "--sock requires a path".to_string())?,
                ));
            }
            "--state-dir" => {
                state_override = Some(PathBuf::from(
                    args.next()
                        .ok_or_else(|| "--state-dir requires a path".to_string())?,
                ));
            }
            "--workdir" => {
                workdir_override = Some(PathBuf::from(
                    args.next()
                        .ok_or_else(|| "--workdir requires a path".to_string())?,
                ));
            }
            "--version" | "-V" => {
                println!("mcode-http {}", env!("CARGO_PKG_VERSION"));
                std::process::exit(0);
            }
            "--help" | "-h" => {
                println!(
                    "mcode-http {}\nFlags: --bind HOST:PORT --sock PATH --state-dir PATH --workdir PATH --pair",
                    env!("CARGO_PKG_VERSION")
                );
                std::process::exit(0);
            }
            other => return Err(format!("unknown argument: {other}")),
        }
    }

    let bind: SocketAddr = bind_raw
        .trim()
        .parse()
        .map_err(|e| format!("invalid bind address {bind_raw:?}: {e}"))?;
    let auth = AuthConfig::load(bind)?;
    let sock = sock_override.unwrap_or_else(default_sock_path);
    let state_dir = state_override.unwrap_or_else(default_state_dir);
    let sessions_dir = state_dir.join("sessions");
    let media_dir = state_dir.join("media");
    let titles_dir = state_dir.join("titles");

    let workdir_path = workdir_override
        .or_else(|| {
            std::env::var("MCODE_WORKDIR")
                .ok()
                .filter(|s| !s.trim().is_empty())
                .map(PathBuf::from)
        })
        .unwrap_or_else(|| std::env::current_dir().unwrap_or_else(|_| PathBuf::from("/")));
    let workdir = fs::canonicalize(&workdir_path)
        .unwrap_or(workdir_path)
        .to_string_lossy()
        .into_owned();
    let rate_limit_per_min = std::env::var("MCODE_HTTP_RATE_LIMIT")
        .ok()
        .and_then(|v| v.trim().parse::<u32>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_RATE_LIMIT_PER_MIN);

    Ok(Config {
        bind,
        sock,
        sessions_dir,
        media_dir,
        titles_dir,
        workdir,
        auth,
        rate_limit_per_min,
        pair_only,
    })
}

fn ensure_private_dir(dir: &Path) {
    if !dir.exists() {
        let _ = fs::create_dir_all(dir);
        let _ = fs::set_permissions(dir, fs::Permissions::from_mode(0o700));
    }
}

fn ensure_sessions_dir(sessions_dir: &Path) {
    if let Some(parent) = sessions_dir.parent()
        && !parent.exists()
    {
        let _ = fs::create_dir_all(parent);
        let _ = fs::set_permissions(parent, fs::Permissions::from_mode(0o700));
    }
    ensure_private_dir(sessions_dir);
}

fn title_path(dir: &Path, name: &str) -> PathBuf {
    dir.join(format!("{name}.title"))
}

fn load_titles(dir: &Path) -> HashMap<String, String> {
    let mut out = HashMap::new();
    let Ok(rd) = fs::read_dir(dir) else {
        return out;
    };
    for ent in rd.flatten() {
        let path = ent.path();
        let Some(file_name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        let Some(name) = file_name.strip_suffix(".title") else {
            continue;
        };
        if name.is_empty() || name.len() > 64 || name.starts_with('.') {
            continue;
        }
        if !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
        {
            continue;
        }
        let Ok(bytes) = fs::read(&path) else {
            continue;
        };
        if bytes.len() > MAX_TITLE_BYTES {
            continue;
        }
        if let Ok(title) = String::from_utf8(bytes)
            && !title.trim().is_empty()
        {
            out.insert(name.to_string(), title);
        }
    }
    out
}

fn store_title(dir: &Path, name: &str, title: &str) -> io::Result<()> {
    let dst = title_path(dir, name);
    let tmp = dir.join(format!(".{name}.title.tmp"));
    let res = (|| {
        let mut f = fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&tmp)?;
        f.write_all(title.as_bytes())?;
        f.sync_all()?;
        fs::rename(&tmp, &dst)
    })();
    if res.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    res
}

fn remove_title(dir: &Path, name: &str) {
    let _ = fs::remove_file(title_path(dir, name));
}

// ---------------------------------------------------------------------------
// Landlock + Seccomp self-confinement (read-only sessions/ only, never auth)
// ---------------------------------------------------------------------------

const SYS_LANDLOCK_CREATE_RULESET: libc::c_long = 444;
const SYS_LANDLOCK_ADD_RULE: libc::c_long = 445;
const SYS_LANDLOCK_RESTRICT_SELF: libc::c_long = 446;
const LANDLOCK_CREATE_RULESET_VERSION: u32 = 1;
const LANDLOCK_RULE_PATH_BENEATH: u32 = 1;

const LL_EXECUTE: u64 = 1 << 0;
const LL_READ_DIR: u64 = 1 << 3;
const LL_WRITE_FILE: u64 = 1 << 1;
const LL_READ_FILE: u64 = 1 << 2;
const LL_REMOVE_FILE: u64 = 1 << 5;
const LL_MAKE_REG: u64 = 1 << 8;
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
    // SAFETY: documented ABI query with null attr pointer.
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

fn add_landlock_path(rs_fd: RawFd, path: &Path, access: u64) -> Result<(), String> {
    let raw = path.to_str().ok_or_else(|| "non-UTF-8 path".to_string())?;
    let c_path = CString::new(raw).map_err(|_| format!("invalid Landlock path {raw}"))?;
    // SAFETY: NUL-terminated path passed to `open(O_PATH | O_CLOEXEC)`.
    let pfd = unsafe { libc::open(c_path.as_ptr(), libc::O_PATH | libc::O_CLOEXEC) };
    if pfd < 0 {
        let err = io::Error::last_os_error();
        if matches!(err.raw_os_error(), Some(libc::ENOENT) | Some(libc::ENOTDIR)) {
            return Ok(());
        }
        return Err(format!("open {raw}: {err}"));
    }
    // SAFETY: zeroed stat struct populated by `fstat`.
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: `pfd` is open.
    if unsafe { libc::fstat(pfd, &raw mut st) } != 0 {
        let err = io::Error::last_os_error();
        // SAFETY: close once.
        unsafe { libc::close(pfd) };
        return Err(format!("fstat {raw}: {err}"));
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
    // SAFETY: valid ruleset fd and `PathBeneathAttr`.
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
            "landlock add_rule {raw}: {}",
            io::Error::last_os_error()
        ));
    }
    Ok(())
}

fn apply_self_landlock(
    sessions_dir: &Path,
    media_dir: &Path,
    titles_dir: &Path,
    workdir: &Path,
) -> Result<(), String> {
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
    // SAFETY: valid `RulesetAttr` pointer.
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
        if let Err(e) = add_landlock_path(
            rs_fd,
            Path::new(path),
            LL_EXECUTE | LL_READ_FILE | LL_READ_DIR,
        ) {
            failure = Some(e);
            break;
        }
    }
    if failure.is_none() {
        for path in RO_PATHS {
            if let Err(e) = add_landlock_path(rs_fd, Path::new(path), LL_READ_FILE | LL_READ_DIR) {
                failure = Some(e);
                break;
            }
        }
    }
    // Read-only `sessions/` and `media/`; one private RW dir (`titles/`) for OpenCode
    // session titles; never parent `state_dir` or `auth`.
    if failure.is_none()
        && let Err(e) = add_landlock_path(rs_fd, sessions_dir, LL_READ_FILE | LL_READ_DIR)
    {
        failure = Some(e);
    }
    if failure.is_none() {
        let mut titles_access =
            LL_READ_FILE | LL_READ_DIR | LL_WRITE_FILE | LL_REMOVE_FILE | LL_MAKE_REG;
        if abi >= 2 {
            titles_access |= LL_REFER;
        }
        if abi >= 3 {
            titles_access |= LL_TRUNCATE;
        }
        if let Err(e) = add_landlock_path(rs_fd, titles_dir, titles_access) {
            failure = Some(e);
        }
    }
    if failure.is_none()
        && let Err(e) = add_landlock_path(rs_fd, media_dir, LL_READ_FILE | LL_READ_DIR)
    {
        failure = Some(e);
    }
    if failure.is_none()
        && let Err(e) = add_landlock_path(rs_fd, workdir, LL_READ_FILE | LL_READ_DIR)
    {
        failure = Some(e);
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
    // SAFETY: close ruleset fd once.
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
    // SAFETY: `fprog` points at a fixed BPF filter verified by the kernel.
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

fn self_confine(
    sessions_dir: &Path,
    media_dir: &Path,
    titles_dir: &Path,
    workdir: &Path,
) -> Result<(), String> {
    // SAFETY: `PR_SET_NO_NEW_PRIVS` has no preconditions.
    if unsafe { libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) } != 0 {
        return Err(format!(
            "PR_SET_NO_NEW_PRIVS: {}",
            io::Error::last_os_error()
        ));
    }
    apply_self_landlock(sessions_dir, media_dir, titles_dir, workdir)?;
    apply_self_seccomp()?;
    Ok(())
}

// ---------------------------------------------------------------------------
// HTTP Request Parsing & Reactor
// ---------------------------------------------------------------------------

struct ParsedHttpReq {
    method: String,
    path: String,
    query: Vec<(String, String)>,
    headers: HashMap<String, String>,
    body: Vec<u8>,
    keep_alive: bool,
    consumed_len: usize,
}

enum ParseState {
    Incomplete,
    Complete(ParsedHttpReq),
    Error(u16, &'static str),
}

fn find_header_end(buf: &[u8]) -> Option<(usize, usize)> {
    let limit = buf.len().min(MAX_HTTP_HEAD);
    let win = &buf[..limit];
    for i in 0..limit {
        if i + 4 <= limit && &win[i..i + 4] == b"\r\n\r\n" {
            return Some((i, i + 4));
        }
        if i + 2 <= limit && &win[i..i + 2] == b"\n\n" {
            return Some((i, i + 2));
        }
    }
    None
}

fn try_parse_http(buf: &[u8]) -> ParseState {
    let Some((head_end, body_start)) = find_header_end(buf) else {
        if buf.len() >= MAX_HTTP_HEAD {
            return ParseState::Error(431, "request headers too large");
        }
        return ParseState::Incomplete;
    };
    let Ok(head_str) = std::str::from_utf8(&buf[..head_end]) else {
        return ParseState::Error(400, "non-UTF-8 HTTP headers");
    };
    let mut lines = head_str.split('\n');
    let Some(req_line) = lines.next().map(|l| l.trim_end_matches('\r')) else {
        return ParseState::Error(400, "empty request line");
    };
    let mut parts = req_line.split_whitespace();
    let (Some(method), Some(target), Some(proto)) = (parts.next(), parts.next(), parts.next())
    else {
        return ParseState::Error(400, "malformed HTTP request line");
    };
    if parts.next().is_some() || (!proto.eq("HTTP/1.1") && !proto.eq("HTTP/1.0")) {
        return ParseState::Error(400, "unsupported HTTP version");
    }

    let mut headers = HashMap::new();
    let mut content_length: Option<usize> = None;
    for raw_line in lines {
        let line = raw_line.trim_end_matches('\r');
        if line.is_empty() {
            continue;
        }
        let Some((k, v)) = line.split_once(':') else {
            return ParseState::Error(400, "malformed header");
        };
        let key = k.trim().to_ascii_lowercase();
        let val = v.trim().to_string();
        if key == "transfer-encoding" && val.to_ascii_lowercase().contains("chunked") {
            return ParseState::Error(501, "chunked request body not supported");
        }
        if key == "content-length" {
            let Ok(len) = val.parse::<usize>() else {
                return ParseState::Error(400, "invalid Content-Length");
            };
            if let Some(prev) = content_length
                && prev != len
            {
                return ParseState::Error(400, "conflicting Content-Length headers");
            }
            if len > MAX_HTTP_BODY {
                return ParseState::Error(413, "request body too large");
            }
            content_length = Some(len);
        }
        headers.insert(key, val);
    }

    let body_len = content_length.unwrap_or(0);
    if buf.len() < body_start + body_len {
        return ParseState::Incomplete;
    }

    let (raw_path, raw_query) = match target.split_once('?') {
        Some((p, q)) => (p, q),
        None => (target, ""),
    };
    let path = normalize_path(raw_path);
    let query = parse_query(raw_query);

    let conn_hdr = headers
        .get("connection")
        .map(|s| s.to_ascii_lowercase())
        .unwrap_or_default();
    let keep_alive = if proto == "HTTP/1.1" {
        !conn_hdr.contains("close")
    } else {
        conn_hdr.contains("keep-alive")
    };

    ParseState::Complete(ParsedHttpReq {
        method: method.to_ascii_uppercase(),
        path,
        query,
        headers,
        body: buf[body_start..body_start + body_len].to_vec(),
        keep_alive,
        consumed_len: body_start + body_len,
    })
}

fn normalize_path(raw: &str) -> String {
    let p = raw.trim();
    if p.len() > 1 {
        p.trim_end_matches('/').to_string()
    } else if p.is_empty() {
        "/".to_string()
    } else {
        p.to_string()
    }
}

fn parse_query(raw: &str) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for pair in raw.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        out.push((percent_decode(k), percent_decode(v)));
    }
    out
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2]))
        {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

struct SseSub {
    format: SseFormat,
    types_filter: Option<HashSet<String>>,
    last_heartbeat: Instant,
}

struct TcpClient {
    id: u64,
    peer_ip: IpAddr,
    stream: TcpStream,
    rx_buf: Vec<u8>,
    tx_buf: Vec<u8>,
    tx_off: usize,
    sse: Option<SseSub>,
    waiting_response: bool,
    keep_alive: bool,
    close_after_tx: bool,
    peer_eof: bool,
    closed: bool,
}

impl TcpClient {
    fn new(id: u64, stream: TcpStream, peer_ip: IpAddr) -> Self {
        Self {
            id,
            peer_ip,
            stream,
            rx_buf: Vec::new(),
            tx_buf: Vec::new(),
            tx_off: 0,
            sse: None,
            waiting_response: false,
            keep_alive: true,
            close_after_tx: false,
            peer_eof: false,
            closed: false,
        }
    }

    fn queue_http(&mut self, bytes: &[u8], keep_alive: bool) {
        self.tx_buf.extend_from_slice(bytes);
        self.waiting_response = false;
        self.keep_alive = keep_alive;
        if !keep_alive {
            self.close_after_tx = true;
        }
    }

    fn queue_sse(&mut self, frame: &str) {
        if self.closed {
            return;
        }
        if self.tx_buf.len().saturating_sub(self.tx_off) + frame.len() > MAX_SSE_TX_BYTES {
            // Volatile SSE contract: drop overflowing slow consumers cleanly.
            self.closed = true;
            return;
        }
        self.tx_buf.extend_from_slice(frame.as_bytes());
    }

    fn has_pending_tx(&self) -> bool {
        self.tx_off < self.tx_buf.len()
    }

    fn flush_tx(&mut self) {
        while self.tx_off < self.tx_buf.len() {
            // SAFETY: non-blocking write to our own connected `TcpStream`.
            let n = unsafe {
                libc::send(
                    self.stream.as_raw_fd(),
                    self.tx_buf[self.tx_off..].as_ptr().cast(),
                    self.tx_buf.len() - self.tx_off,
                    libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL,
                )
            };
            if n > 0 {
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
            if self.close_after_tx {
                self.closed = true;
            }
        }
    }

    fn pump_rx(&mut self) {
        let mut tmp = [0u8; 8192];
        loop {
            // SAFETY: non-blocking read from our own connected `TcpStream`.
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
                if self.rx_buf.len() > MAX_HTTP_HEAD + MAX_HTTP_BODY + 4096 {
                    self.closed = true;
                    break;
                }
            } else if n == 0 {
                self.peer_eof = true;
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
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum ApiVer {
    V1,
    V2,
}

#[derive(Deserialize)]
struct CompactReq {
    #[serde(default)]
    id: Option<String>,
}

#[derive(Deserialize)]
struct RevertStageReq {
    #[serde(rename = "messageID")]
    message_id: String,
}

#[derive(Deserialize)]
struct CommandReq {
    name: String,
    #[serde(default)]
    text: Option<String>,
}

fn parse_msg_seq(name: &str, msg_id: &str) -> Option<u32> {
    let hex = msg_id
        .strip_prefix("msg_")?
        .strip_prefix(name)?
        .strip_prefix('_')?;
    u32::from_str_radix(hex, 16).ok()
}

fn parse_inbox_turn_id(id: &str) -> Option<u64> {
    let hex = id
        .strip_prefix("msg_user_")
        .or_else(|| id.strip_prefix("inbox_"))?;
    u64::from_str_radix(hex, 16).ok()
}

fn unique_session_name(dir: &Path, base: &str, seed: u64) -> String {
    let slug = slugify_title(&format!("{base}-fork"), seed);
    if !dir.join(&slug).exists() {
        return slug;
    }
    for i in 1..=1000u64 {
        let candidate = format!(
            "{}-{}",
            &slug[..slug.len().min(48)],
            seed.wrapping_add(i) % 1_000_000
        );
        if !dir.join(&candidate).exists() {
            return candidate;
        }
    }
    format!("fork-{seed:x}")
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum SessionWalOpKind {
    Compact,
    Undo,
    Clear,
}

enum PendingOpKind {
    Health,
    ServerInfo,
    Providers {
        ver: ApiVer,
        filter_id: Option<String>,
        models_only: bool,
        model_default: bool,
    },
    SessionList {
        ver: ApiVer,
    },
    SessionCreate {
        ver: ApiVer,
        name: String,
        title_override: Option<String>,
        requested_model: Option<String>,
        requested_effort: Option<&'static str>,
        requested_variant: Option<String>,
    },
    SessionSetModelAfterCreate {
        ver: ApiVer,
        summary: McdSessionSummary,
        effort: Option<&'static str>,
    },
    SessionSetEffortAfterCreate {
        ver: ApiVer,
        summary: McdSessionSummary,
    },
    SessionSwitchModel {
        name: String,
        effort: Option<&'static str>,
        variant: Option<String>,
    },
    SessionSwitchEffort {
        name: String,
    },
    SessionGet {
        ver: ApiVer,
        name: String,
    },
    SessionDelete {
        ver: ApiVer,
        name: String,
    },
    SessionMessages {
        ver: ApiVer,
        name: String,
        target_msg_id: Option<String>,
        context_only: bool,
    },
    SessionFork {
        ver: ApiVer,
        name: String,
        new_name: String,
    },
    SessionUndoTo {
        ver: ApiVer,
        name: String,
        message_id: String,
    },
    SessionWalOp {
        ver: ApiVer,
        name: String,
        op: SessionWalOpKind,
    },
    SessionQueueList {
        ver: ApiVer,
        name: String,
    },
    SessionInboxCancel {
        ver: ApiVer,
        name: String,
    },
    McpList,
    MediaIngest {
        job: Box<PromptJob>,
    },
    TurnSendAsync {
        ver: ApiVer,
        name: String,
        prompt: String,
        model: String,
        req_msg_id: Option<String>,
        files: Vec<V2UserFile>,
    },
    TurnSendSync {
        name: String,
        prompt: String,
        model: String,
    },
    TurnCancel {
        ver: ApiVer,
    },
    PermissionsGet {
        ver: ApiVer,
        name: String,
    },
    PermissionReply {
        ver: ApiVer,
        name: String,
        req_id: String,
        reply_verb: String,
    },
}

struct PendingRpc {
    conn_id: u64,
    req_id: u64,
    client_id: u64,
    keep_alive: bool,
    deadline: Instant,
    kind: PendingOpKind,
}

struct PromptJob {
    ver: ApiVer,
    sync: bool,
    name: String,
    prompt: String,
    model: String,
    req_msg_id: Option<String>,
    uploads: VecDeque<UploadFile>,
    current: Option<UploadFile>,
    media_ids: Vec<u64>,
    files: Vec<V2UserFile>,
}

struct SyncMessageWaiter {
    conn_id: u64,
    client_id: u64,
    keep_alive: bool,
    session_name: String,
    turn_id: u64,
}

struct RateLimiter {
    limit: u32,
    window: Duration,
    hits: HashMap<IpAddr, VecDeque<Instant>>,
    last_prune: Instant,
}

impl RateLimiter {
    fn new(limit: u32, window: Duration) -> Self {
        Self {
            limit,
            window,
            hits: HashMap::new(),
            last_prune: Instant::now(),
        }
    }

    /// Sliding-window check per peer IP; `Err(retry_after_s)` on overflow.
    fn check(&mut self, ip: IpAddr, now: Instant) -> Result<(), u64> {
        if self.limit == 0 {
            return Ok(());
        }
        if now.saturating_duration_since(self.last_prune) >= self.window {
            for q in self.hits.values_mut() {
                while q
                    .front()
                    .is_some_and(|t| now.saturating_duration_since(*t) >= self.window)
                {
                    q.pop_front();
                }
            }
            self.hits.retain(|_, q| !q.is_empty());
            self.last_prune = now;
        }
        let q = self.hits.entry(ip).or_default();
        while q
            .front()
            .is_some_and(|t| now.saturating_duration_since(*t) >= self.window)
        {
            q.pop_front();
        }
        if q.len() >= self.limit as usize {
            let oldest = *q.front().unwrap_or(&now);
            let remaining = self
                .window
                .saturating_sub(now.saturating_duration_since(oldest));
            let secs = remaining.as_millis().div_ceil(1000).max(1) as u64;
            return Err(secs);
        }
        q.push_back(now);
        Ok(())
    }
}

struct HttpServer {
    cfg: Config,
    listener: TcpListener,
    pool: DaemonPool,
    wal: WalCache,
    sse: SseTranslator,
    clients: Vec<TcpClient>,
    next_client_id: u64,
    pending_rpcs: Vec<PendingRpc>,
    sync_waiters: Vec<SyncMessageWaiter>,
    titles: HashMap<String, String>,
    session_models: HashMap<String, String>,
    session_efforts: HashMap<String, String>,
    model_efforts: HashMap<String, Vec<String>>,
    sid_to_name: HashMap<u64, String>,
    cached_default_model: String,
    start_instant: Instant,
    start_wall_ms: u64,
    rate_limiter: RateLimiter,
    pairing_codes: HashMap<String, Instant>,
    wait_requests: Vec<WaitRequest>,
    revert_stage: HashMap<String, String>,
    etag_ctx: HashMap<u64, EtagCtx>,
}

struct EtagCtx {
    path: String,
    if_none_match: Option<String>,
}

struct WaitRequest {
    client_id: u64,
    keep_alive: bool,
    session_name: String,
}

impl HttpServer {
    fn new(cfg: Config, listener: TcpListener) -> Self {
        let pool = DaemonPool::new(cfg.sock.clone());
        let sse = SseTranslator::new(cfg.workdir.clone());
        let rate_limiter = RateLimiter::new(cfg.rate_limit_per_min, RATE_LIMIT_WINDOW);
        let titles = load_titles(&cfg.titles_dir);
        Self {
            cfg,
            listener,
            pool,
            wal: WalCache::default(),
            sse,
            clients: Vec::new(),
            next_client_id: 1,
            pending_rpcs: Vec::new(),
            sync_waiters: Vec::new(),
            titles,
            session_models: HashMap::new(),
            session_efforts: HashMap::new(),
            model_efforts: HashMap::new(),
            sid_to_name: HashMap::new(),
            cached_default_model: "deepseek-chat".into(),
            start_instant: Instant::now(),
            start_wall_ms: now_ms(),
            rate_limiter,
            pairing_codes: HashMap::new(),
            wait_requests: Vec::new(),
            revert_stage: HashMap::new(),
            etag_ctx: HashMap::new(),
        }
    }

    fn run(&mut self) {
        self.pool.ensure_control_if_due();
        while !STOP_REQUESTED.load(Ordering::Relaxed) {
            self.pool.ensure_control_if_due();
            self.accept_clients();
            self.poll_step();
        }
    }

    fn accept_clients(&mut self) {
        loop {
            match self.listener.accept() {
                Ok((stream, peer)) => {
                    if self.clients.len() >= MAX_TCP_CLIENTS {
                        drop(stream);
                        continue;
                    }
                    let _ = stream.set_nonblocking(true);
                    let id = self.next_client_id;
                    self.next_client_id += 1;
                    self.clients.push(TcpClient::new(id, stream, peer.ip()));
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(_) => break,
            }
        }
    }

    fn poll_step(&mut self) {
        let mut fds: Vec<libc::pollfd> = Vec::with_capacity(1 + 9 + self.clients.len());
        fds.push(libc::pollfd {
            fd: self.listener.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        });

        let mut daemon_conns_idx: Vec<(usize, u64)> = Vec::new();
        for conn in self.pool.all_conns_mut() {
            let mut events = libc::POLLIN;
            if conn.has_pending_tx() {
                events |= libc::POLLOUT;
            }
            let pos = fds.len();
            fds.push(libc::pollfd {
                fd: conn.raw_fd(),
                events,
                revents: 0,
            });
            daemon_conns_idx.push((pos, conn.conn_id));
        }

        let mut client_idx_map: Vec<(usize, u64)> = Vec::new();
        for c in &self.clients {
            if c.closed {
                continue;
            }
            let mut events = if c.peer_eof { 0 } else { libc::POLLIN };
            if c.has_pending_tx() {
                events |= libc::POLLOUT;
            }
            let pos = fds.len();
            fds.push(libc::pollfd {
                fd: c.stream.as_raw_fd(),
                events,
                revents: 0,
            });
            client_idx_map.push((pos, c.id));
        }

        let timeout_ms = self.next_poll_timeout_ms();
        // SAFETY: `fds` holds valid open descriptors matching `fds.len()`.
        let rc = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, timeout_ms) };
        if rc < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                return;
            }
            return;
        }

        if (fds[0].revents & libc::POLLIN) != 0 {
            self.accept_clients();
        }

        // 1. Pump daemon sockets (mark HUP/ERR closed only after events settle)
        let mut daemon_resps = Vec::new();
        let mut daemon_events = VecDeque::new();
        let mut hup_conns = Vec::new();
        for (pos, cid) in daemon_conns_idx {
            let rev = fds[pos].revents;
            if rev == 0 {
                continue;
            }
            if let Some(conn) = self.pool.all_conns_mut().find(|c| c.conn_id == cid) {
                if (rev & (libc::POLLHUP | libc::POLLERR)) != 0 {
                    conn.pump_rx(&mut daemon_resps, &mut daemon_events);
                    hup_conns.push(cid);
                } else {
                    if (rev & libc::POLLOUT) != 0 {
                        conn.flush_tx();
                    }
                    if (rev & libc::POLLIN) != 0 {
                        conn.pump_rx(&mut daemon_resps, &mut daemon_events);
                    }
                }
            }
        }

        for resp in daemon_resps {
            self.handle_daemon_response(resp);
        }
        while let Some(ev) = daemon_events.pop_front() {
            self.handle_daemon_event(ev);
        }
        for cid in hup_conns {
            if let Some(conn) = self.pool.all_conns_mut().find(|c| c.conn_id == cid) {
                conn.closed = true;
            }
        }

        let dead_conns = self.pool.prune_closed();
        if !dead_conns.is_empty() {
            self.fail_dead_conn_rpcs(&dead_conns);
        }

        // 2. Pump TCP clients
        for (pos, cid) in client_idx_map {
            let rev = fds[pos].revents;
            if rev == 0 {
                continue;
            }
            if let Some(c) = self.clients.iter_mut().find(|c| c.id == cid) {
                if (rev & libc::POLLOUT) != 0 {
                    c.flush_tx();
                }
                if (rev & libc::POLLIN) != 0 {
                    c.pump_rx();
                }
                if (rev & libc::POLLERR) != 0 {
                    c.closed = true;
                } else if (rev & libc::POLLHUP) != 0 {
                    c.peer_eof = true;
                }
            }
        }

        // 3. Process completed HTTP requests from client rx_buf
        self.process_client_requests();

        // 4. Expire RPC timeouts & emit SSE heartbeats
        self.process_timeouts_and_heartbeats();

        // 5. Flush daemon & client writes immediately
        for conn in self.pool.all_conns_mut() {
            if conn.has_pending_tx() {
                conn.flush_tx();
            }
        }
        for c in &mut self.clients {
            if !c.closed && c.has_pending_tx() {
                c.flush_tx();
            }
            if !c.closed
                && c.peer_eof
                && c.sse.is_none()
                && !c.waiting_response
                && !c.has_pending_tx()
                && (c.rx_buf.is_empty()
                    || matches!(try_parse_http(&c.rx_buf), ParseState::Incomplete))
            {
                c.closed = true;
            }
        }

        // 6. Clean up closed TCP clients and orphaned waiters
        let mut closed_ids = Vec::new();
        self.clients.retain(|c| {
            if c.closed {
                closed_ids.push(c.id);
                false
            } else {
                true
            }
        });
        if !closed_ids.is_empty() {
            self.pending_rpcs
                .retain(|r| !closed_ids.contains(&r.client_id));
            self.sync_waiters
                .retain(|w| !closed_ids.contains(&w.client_id));
            self.wait_requests
                .retain(|w| !closed_ids.contains(&w.client_id));
        }
    }

    fn next_poll_timeout_ms(&self) -> i32 {
        let now = Instant::now();
        let mut ms = 500i64;
        for r in &self.pending_rpcs {
            let rem = r.deadline.saturating_duration_since(now).as_millis() as i64;
            ms = ms.min(rem);
        }
        for c in &self.clients {
            if let Some(sub) = &c.sse {
                let due = sub.last_heartbeat + SSE_HEARTBEAT_INTERVAL;
                let rem = due.saturating_duration_since(now).as_millis() as i64;
                ms = ms.min(rem);
            }
        }
        ms.clamp(10, 1000) as i32
    }

    fn process_timeouts_and_heartbeats(&mut self) {
        let now = Instant::now();
        let mut expired = Vec::new();
        let mut i = 0;
        while i < self.pending_rpcs.len() {
            if self.pending_rpcs[i].deadline <= now {
                expired.push(self.pending_rpcs.remove(i));
            } else {
                i += 1;
            }
        }
        for r in expired {
            self.send_client_error(r.client_id, r.keep_alive, 504, "Daemon RPC timeout");
        }
        for c in &mut self.clients {
            if c.closed {
                continue;
            }
            if let Some(sub) = c.sse.as_mut()
                && now.duration_since(sub.last_heartbeat) >= SSE_HEARTBEAT_INTERVAL
            {
                sub.last_heartbeat = now;
                c.queue_sse(": heartbeat\n\n");
            }
        }
    }

    fn fail_dead_conn_rpcs(&mut self, dead: &[u64]) {
        let mut failed = Vec::new();
        let mut i = 0;
        while i < self.pending_rpcs.len() {
            if dead.contains(&self.pending_rpcs[i].conn_id) {
                failed.push(self.pending_rpcs.remove(i));
            } else {
                i += 1;
            }
        }
        for r in failed {
            self.send_client_error(
                r.client_id,
                r.keep_alive,
                503,
                "Disconnected from mcode-daemon",
            );
        }
        let mut failed_sync = Vec::new();
        let mut j = 0;
        while j < self.sync_waiters.len() {
            if dead.contains(&self.sync_waiters[j].conn_id) {
                failed_sync.push(self.sync_waiters.remove(j));
            } else {
                j += 1;
            }
        }
        for w in failed_sync {
            self.send_client_error(
                w.client_id,
                w.keep_alive,
                503,
                "Disconnected from mcode-daemon",
            );
        }
    }

    fn process_client_requests(&mut self) {
        let ids: Vec<u64> = self
            .clients
            .iter()
            .filter(|c| !c.closed && c.sse.is_none() && !c.waiting_response && !c.rx_buf.is_empty())
            .map(|c| c.id)
            .collect();
        for cid in ids {
            while let Some(idx) = self.clients.iter().position(|c| c.id == cid) {
                if self.clients[idx].closed
                    || self.clients[idx].sse.is_some()
                    || self.clients[idx].waiting_response
                    || self.clients[idx].rx_buf.is_empty()
                {
                    break;
                }
                match try_parse_http(&self.clients[idx].rx_buf) {
                    ParseState::Incomplete => break,
                    ParseState::Error(code, msg) => {
                        self.send_client_error(cid, false, code, msg);
                        if let Some(c) = self.clients.iter_mut().find(|c| c.id == cid) {
                            c.rx_buf.clear();
                        }
                        break;
                    }
                    ParseState::Complete(req) => {
                        let consumed = req.consumed_len;
                        if let Some(c) = self.clients.iter_mut().find(|c| c.id == cid) {
                            c.rx_buf.drain(..consumed);
                        }
                        self.dispatch_http(cid, req);
                    }
                }
            }
        }
    }

    fn dispatch_http(&mut self, client_id: u64, req: ParsedHttpReq) {
        let m = req.method.as_str();
        let p = req.path.as_str();
        let ka = req.keep_alive;
        let is_pair_connect = m == "GET" && p.starts_with("/auth/connect/");
        let query_token = req
            .query
            .iter()
            .find(|(k, _)| k == "auth_token")
            .map(|(_, v)| v.as_str());
        let auth_hdr = req.headers.get("authorization").map(String::as_str);
        let auth_ok = is_pair_connect || self.cfg.auth.authorize(auth_hdr, query_token);
        let peer_ip = self
            .clients
            .iter()
            .find(|c| c.id == client_id)
            .map_or(IpAddr::V4(Ipv4Addr::LOCALHOST), |c| c.peer_ip);
        if std::env::var_os("MCODE_HTTP_ACCESS_LOG").is_some() {
            let state = if is_pair_connect {
                "pair"
            } else if auth_ok {
                "ok"
            } else {
                "fail"
            };
            eprintln!("[mcode-http] {m} {p} peer={peer_ip} auth={state}");
        }
        if !auth_ok {
            let sfm = req.headers.get("sec-fetch-mode").map(String::as_str);
            let resp = http_unauthorized(should_send_www_authenticate(sfm), ka);
            self.send_raw_http(client_id, &resp, ka);
            return;
        }

        let is_sse = m == "GET" && matches!(p, "/event" | "/global/event" | "/api/event");
        if !is_sse && let Err(retry_after) = self.rate_limiter.check(peer_ip, Instant::now()) {
            let resp = http_too_many_requests(retry_after, ka);
            self.send_raw_http(client_id, &resp, ka);
            return;
        }
        if is_pair_connect {
            let code = p.strip_prefix("/auth/connect/").unwrap_or("");
            let accept_html = req
                .headers
                .get("accept")
                .is_some_and(|v| v.contains("text/html"));
            self.handle_pair_connect(client_id, ka, code, accept_html);
            return;
        }

        self.etag_ctx.remove(&client_id);
        if m == "GET" && is_etag_path(p) {
            self.etag_ctx.insert(
                client_id,
                EtagCtx {
                    path: p.to_string(),
                    if_none_match: req.headers.get("if-none-match").cloned(),
                },
            );
        }

        // Route matching: v1 & v2
        match (m, p) {
            ("POST", "/api/pair") => self.handle_pair_issue(client_id, ka),
            ("GET", "/") | ("HEAD", "/") => {
                let body = b"<!doctype html><html><head><title>M-Code Server</title></head><body><h1>M-Code Server</h1><p>OpenCode-compatible API server.</p></body></html>";
                let conn = if ka { "keep-alive" } else { "close" };
                let head = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: {}\r\nCache-Control: no-store\r\nConnection: {conn}\r\n\r\n",
                    body.len()
                );
                let mut out = head.into_bytes();
                if m == "GET" {
                    out.extend_from_slice(body);
                }
                self.send_raw_http(client_id, &out, ka);
            }
            ("GET", "/openapi.json") => {
                #[derive(Serialize)]
                struct OpenApiInfo<'a> {
                    title: &'a str,
                    version: &'a str,
                }
                #[derive(Serialize)]
                struct OpenApiDoc<'a> {
                    openapi: &'a str,
                    info: OpenApiInfo<'a>,
                    paths: HashMap<&'a str, HashMap<&'a str, ()>>,
                }
                let mut paths = HashMap::new();
                for path in [
                    "/api/info",
                    "/api/event",
                    "/api/session",
                    "/api/project",
                    "/api/location",
                    "/api/model",
                    "/api/provider",
                ] {
                    paths.insert(path, HashMap::new());
                }
                let doc = OpenApiDoc {
                    openapi: "3.1.0",
                    info: OpenApiInfo {
                        title: "OpenCode",
                        version: OPENCODE_COMPAT_VERSION,
                    },
                    paths,
                };
                self.send_json(client_id, 200, &doc, ka);
            }
            ("GET", "/global/health") | ("GET", "/api/health") => {
                self.start_control_rpc(
                    client_id,
                    ka,
                    "health",
                    &EmptyJson {},
                    PendingOpKind::Health,
                );
            }
            ("GET", "/api/info") => {
                self.start_control_rpc(
                    client_id,
                    ka,
                    "health",
                    &EmptyJson {},
                    PendingOpKind::ServerInfo,
                );
            }
            ("GET", "/event") => self.upgrade_sse(client_id, SseFormat::V1, None),
            ("GET", "/global/event") => self.upgrade_sse(client_id, SseFormat::V1Global, None),
            ("GET", "/api/event") => {
                let mut filter: Option<HashSet<String>> = None;
                for (k, v) in &req.query {
                    if k == "types" && !v.trim().is_empty() {
                        let set = filter.get_or_insert_with(HashSet::new);
                        for part in v.split(',') {
                            let t = part.trim();
                            if !t.is_empty() {
                                set.insert(t.to_string());
                            }
                        }
                    }
                }
                self.upgrade_sse(client_id, SseFormat::V2, filter);
            }
            ("GET", "/project") => {
                let list = [v1_project(&self.cfg.workdir)];
                let raw = encode_json_http(200, &list, ka);
                self.send_raw_http(client_id, &raw, ka);
            }
            ("GET", "/project/current") => {
                let proj = v1_project(&self.cfg.workdir);
                let raw = encode_json_http(200, &proj, ka);
                self.send_raw_http(client_id, &raw, ka);
            }
            ("GET", "/api/project") => {
                let now = self.start_wall_ms;
                let list = [V2ProjectInfo {
                    id: PROJECT_ID,
                    canonical: &self.cfg.workdir,
                    name: project_display_name(&self.cfg.workdir),
                    time: V2ProjectTime {
                        created: now,
                        updated: now,
                        active: now,
                    },
                    sandboxes: &[],
                }];
                let raw = json_bytes(&list);
                self.send_json_bytes(client_id, 200, &raw, ka);
            }
            ("GET", "/path") => {
                let sdir = self.cfg.sessions_dir.to_string_lossy().into_owned();
                let resp = V1PathResp {
                    state: &sdir,
                    config: &sdir,
                    worktree: &self.cfg.workdir,
                    directory: &self.cfg.workdir,
                };
                let raw = encode_json_http(200, &resp, ka);
                self.send_raw_http(client_id, &raw, ka);
            }
            ("GET", "/api/location") => {
                let loc = V2LocationInfo {
                    directory: &self.cfg.workdir,
                    project: LocationProjectRef {
                        id: PROJECT_ID,
                        directory: &self.cfg.workdir,
                        canonical: &self.cfg.workdir,
                    },
                };
                let raw = json_bytes(&loc);
                self.send_json_bytes(client_id, 200, &raw, ka);
            }
            ("POST", "/api/location/reload") => self.send_no_content(client_id, ka),
            ("GET", "/api/config") => {
                let default_model = self.cached_default_model.clone();
                let model = (!default_model.is_empty()).then_some(V2ConfigModel {
                    provider_id: DEFAULT_PROVIDER_ID,
                    model: default_model.as_str(),
                });
                let entries = [V2ConfigEntry {
                    kind: "document",
                    info: V2ConfigInfo {
                        model,
                        default_agent: DEFAULT_AGENT_ID,
                    },
                }];
                self.send_json(client_id, 200, &entries, ka);
            }
            ("GET", "/config") => {
                self.send_json(client_id, 200, &EmptyJson {}, ka);
            }
            ("GET", "/provider") | ("GET", "/config/providers") => {
                self.start_control_rpc(
                    client_id,
                    ka,
                    "model.list",
                    &EmptyJson {},
                    PendingOpKind::Providers {
                        ver: ApiVer::V1,
                        filter_id: None,
                        models_only: false,
                        model_default: false,
                    },
                );
            }
            ("GET", "/api/provider") => {
                self.start_control_rpc(
                    client_id,
                    ka,
                    "model.list",
                    &EmptyJson {},
                    PendingOpKind::Providers {
                        ver: ApiVer::V2,
                        filter_id: None,
                        models_only: false,
                        model_default: false,
                    },
                );
            }
            ("GET", "/api/integration") => {
                #[derive(Serialize)]
                struct IntegrationMethod<'a> {
                    #[serde(rename = "type")]
                    kind: &'a str,
                    label: &'a str,
                }
                #[derive(Serialize)]
                struct IntegrationInfo<'a> {
                    id: &'a str,
                    name: &'a str,
                    methods: &'a [IntegrationMethod<'a>],
                    connections: &'a [()],
                }
                #[derive(Serialize)]
                struct IntegrationsResp<'a> {
                    location: LocationPublicRef<'a>,
                    data: [IntegrationInfo<'a>; 1],
                }
                let methods = [IntegrationMethod {
                    kind: "key",
                    label: "API key",
                }];
                let resp = IntegrationsResp {
                    location: LocationPublicRef {
                        directory: &self.cfg.workdir,
                    },
                    data: [IntegrationInfo {
                        id: DEFAULT_PROVIDER_ID,
                        name: "M-Code",
                        methods: &methods,
                        connections: &[],
                    }],
                };
                let raw = encode_json_http(200, &resp, ka);
                self.send_raw_http(client_id, &raw, ka);
            }
            ("GET", "/api/agent") => self.send_agent_info(client_id, ka, false),
            (_, path) if m == "GET" && path.starts_with("/api/agent/") => {
                let id = percent_decode(path.strip_prefix("/api/agent/").unwrap_or(""));
                if id == DEFAULT_AGENT_ID {
                    self.send_agent_info(client_id, ka, true);
                } else {
                    self.send_client_error(client_id, ka, 404, "Agent not found");
                }
            }
            ("GET", "/api/fs/list") => {
                let rel = req
                    .query
                    .iter()
                    .find(|(k, _)| k == "path")
                    .map(|(_, v)| v.as_str())
                    .unwrap_or("");
                match fs_location_root(&self.cfg.workdir, &req) {
                    Ok((root, display)) => match list_dir_entries(&root, rel) {
                        Ok(entries) => {
                            let resp = FsListOut {
                                location: LocationPublicRef {
                                    directory: &display,
                                },
                                data: entries,
                            };
                            let raw = encode_json_http(200, &resp, ka);
                            self.send_raw_http(client_id, &raw, ka);
                        }
                        Err(e) => self.send_client_error(client_id, ka, 404, &e),
                    },
                    Err(e) => self.send_client_error(client_id, ka, 404, &e),
                }
            }
            ("GET", "/api/fs/find") => {
                let query = req
                    .query
                    .iter()
                    .find(|(k, _)| k == "query")
                    .map(|(_, v)| v.as_str())
                    .unwrap_or("");
                match fs_location_root(&self.cfg.workdir, &req) {
                    Ok((root, display)) => match find_entries(&root, query) {
                        Ok(entries) => {
                            let resp = FsListOut {
                                location: LocationPublicRef {
                                    directory: &display,
                                },
                                data: entries,
                            };
                            let raw = encode_json_http(200, &resp, ka);
                            self.send_raw_http(client_id, &raw, ka);
                        }
                        Err(e) => self.send_client_error(client_id, ka, 404, &e),
                    },
                    Err(e) => self.send_client_error(client_id, ka, 404, &e),
                }
            }
            (_, path) if m == "GET" && path.starts_with("/api/fs/read/") => {
                let rel = percent_decode(path.strip_prefix("/api/fs/read/").unwrap_or(""));
                match fs_location_root(&self.cfg.workdir, &req) {
                    Ok((root, _)) => match read_workdir_file(&root, &rel) {
                        Ok(bytes) => {
                            let resp =
                                build_http_response(200, "application/octet-stream", &bytes, ka);
                            self.send_raw_http(client_id, &resp, ka);
                        }
                        Err(e) => self.send_client_error(client_id, ka, 404, &e),
                    },
                    Err(e) => self.send_client_error(client_id, ka, 404, &e),
                }
            }
            ("GET", "/api/command") => {
                let data = [
                    types::V2CommandInfo {
                        name: "compact",
                        description: Some("Compact the session transcript"),
                    },
                    types::V2CommandInfo {
                        name: "undo",
                        description: Some("Remove the last turn"),
                    },
                    types::V2CommandInfo {
                        name: "clear",
                        description: Some("Clear the session transcript"),
                    },
                    types::V2CommandInfo {
                        name: "rename",
                        description: Some("Rename the session"),
                    },
                ];
                #[derive(Serialize)]
                struct CommandListResp<'a> {
                    location: LocationPublicRef<'a>,
                    data: [types::V2CommandInfo<'a>; 4],
                }
                let resp = CommandListResp {
                    location: LocationPublicRef {
                        directory: &self.cfg.workdir,
                    },
                    data,
                };
                let raw = encode_json_http(200, &resp, ka);
                self.send_raw_http(client_id, &raw, ka);
            }
            ("GET", "/api/mcp") => {
                self.start_control_rpc(
                    client_id,
                    ka,
                    "mcp.list",
                    &EmptyJson {},
                    PendingOpKind::McpList,
                );
            }
            ("GET", "/api/mcp/resource") => {
                #[derive(Serialize)]
                struct ResourceCatalog {
                    resources: [(); 0],
                    templates: [(); 0],
                }
                #[derive(Serialize)]
                struct ResourceCatalogResp<'a> {
                    location: LocationPublicRef<'a>,
                    data: ResourceCatalog,
                }
                // mcode's daemon exposes MCP server status/tools, not resources.
                let resp = ResourceCatalogResp {
                    location: LocationPublicRef {
                        directory: &self.cfg.workdir,
                    },
                    data: ResourceCatalog {
                        resources: [],
                        templates: [],
                    },
                };
                let raw = json_bytes(&resp);
                self.send_json_bytes(client_id, 200, &raw, ka);
            }
            ("GET", "/api/experimental/migration/v1") => {
                #[derive(Serialize)]
                struct MigrationStatus {
                    status: &'static str,
                }
                // mcode has no OpenCode V1 (SQLite) history; sessions live in
                // the daemon WAL. OpenCode's no-op V1Migration layer answers the same.
                self.send_json(
                    client_id,
                    200,
                    &MigrationStatus {
                        status: "completed",
                    },
                    ka,
                );
            }
            ("GET", "/api/vcs") => {
                let wd = Path::new(&self.cfg.workdir);
                let data = match git_dir_of(wd) {
                    Some(git) => VcsInfoOut {
                        provider: Some("git"),
                        branch: read_git_branch(&git),
                    },
                    None => VcsInfoOut::default(),
                };
                let resp = VcsResp {
                    location: LocationPublicRef {
                        directory: &self.cfg.workdir,
                    },
                    data,
                };
                let raw = json_bytes(&resp);
                self.send_json_bytes(client_id, 200, &raw, ka);
            }
            ("GET", "/api/skill") => {
                let resp = SkillListResp {
                    location: LocationPublicRef {
                        directory: &self.cfg.workdir,
                    },
                    data: list_skills(Path::new(&self.cfg.workdir)),
                };
                let raw = json_bytes(&resp);
                self.send_json_bytes(client_id, 200, &raw, ka);
            }
            ("GET", "/api/reference")
            | ("GET", "/api/plugin")
            | ("GET", "/api/form")
            | ("GET", "/api/pty")
            | ("GET", "/api/shell") => {
                // mcode-http loads no OpenCode server plugins, references, forms,
                // PTYs, or shells: every list for those surfaces is truthfully empty.
                let resp = EmptyListResp {
                    location: LocationPublicRef {
                        directory: &self.cfg.workdir,
                    },
                    data: [],
                };
                let raw = json_bytes(&resp);
                self.send_json_bytes(client_id, 200, &raw, ka);
            }
            ("GET", "/api/permission/saved") => {
                #[derive(Serialize)]
                struct SavedPermissionsResp {
                    data: [(); 0],
                }
                // mcode stores permission rules in config.json, not saved approvals.
                self.send_json(client_id, 200, &SavedPermissionsResp { data: [] }, ka);
            }
            ("GET", "/api/experimental/job") => {
                #[derive(Serialize)]
                struct JobListResp {
                    data: [(); 0],
                }
                // mcode turns run inline; there is no background job registry.
                self.send_json(client_id, 200, &JobListResp { data: [] }, ka);
            }
            ("GET", "/api/worktree") => {
                let Some(project_id) = req
                    .query
                    .iter()
                    .find(|(k, _)| k == "projectID")
                    .map(|(_, v)| v.trim())
                else {
                    self.send_client_error(client_id, ka, 400, "Missing projectID");
                    return;
                };
                if project_id != PROJECT_ID {
                    self.send_client_error(client_id, ka, 404, "Project not found");
                    return;
                }
                self.send_json(
                    client_id,
                    200,
                    &worktree_list(Path::new(&self.cfg.workdir)),
                    ka,
                );
            }
            ("GET", "/api/experimental/voice/models") => {
                #[derive(Serialize)]
                struct VoiceModelsResp {
                    data: VoiceModelsData,
                }
                #[derive(Serialize)]
                struct VoiceModelsData {
                    models: [(); 0],
                    default: Option<String>,
                }
                self.send_json(
                    client_id,
                    200,
                    &VoiceModelsResp {
                        data: VoiceModelsData {
                            models: [],
                            default: None,
                        },
                    },
                    ka,
                );
            }
            ("GET", "/api/experimental/flag") => {
                #[derive(Serialize)]
                struct FlagsResp<'a> {
                    location: LocationPublicRef<'a>,
                    data: HashMap<&'static str, bool>,
                }
                let resp = FlagsResp {
                    location: LocationPublicRef {
                        directory: &self.cfg.workdir,
                    },
                    data: HashMap::new(),
                };
                let raw = encode_json_http(200, &resp, ka);
                self.send_raw_http(client_id, &raw, ka);
            }
            ("GET", "/api/config/shell") => {
                self.send_unsupported(
                    client_id,
                    ka,
                    "shell configuration is not supported by mcode-http: it exposes no shell runtime and reads no shell config",
                    "Use the daemon's bash tool through POST /api/session/:id/prompt.",
                );
            }
            ("GET", "/api/experimental/push") => {
                #[derive(Serialize)]
                struct PushInfoResp {
                    data: PushInfo,
                }
                #[derive(Serialize)]
                struct PushInfo {
                    settings: HashMap<&'static str, bool>,
                    devices: [(); 0],
                    sessions: HashMap<&'static str, bool>,
                }
                self.send_json(
                    client_id,
                    200,
                    &PushInfoResp {
                        data: PushInfo {
                            settings: HashMap::new(),
                            devices: [],
                            sessions: HashMap::new(),
                        },
                    },
                    ka,
                );
            }
            ("GET", "/api/model") => {
                self.start_control_rpc(
                    client_id,
                    ka,
                    "model.list",
                    &EmptyJson {},
                    PendingOpKind::Providers {
                        ver: ApiVer::V2,
                        filter_id: None,
                        models_only: true,
                        model_default: false,
                    },
                );
            }
            ("GET", "/api/model/default") => {
                self.start_control_rpc(
                    client_id,
                    ka,
                    "model.list",
                    &EmptyJson {},
                    PendingOpKind::Providers {
                        ver: ApiVer::V2,
                        filter_id: None,
                        models_only: false,
                        model_default: true,
                    },
                );
            }
            ("POST", path)
                if path.starts_with("/api/experimental/session/") && path.ends_with("/wait") =>
            {
                let raw = &path["/api/experimental/session/".len()..path.len() - "/wait".len()];
                let Some(name) = session_id_to_name(raw).filter(|n| !n.contains('/')) else {
                    self.send_client_error(client_id, ka, 404, "Session not found");
                    return;
                };
                if !self.cfg.sessions_dir.join(name).is_dir() {
                    self.send_client_error(client_id, ka, 404, "Session not found");
                    return;
                }
                if !self.sse.is_session_busy(name) {
                    self.send_no_content(client_id, ka);
                    return;
                }
                if let Some(c) = self.clients.iter_mut().find(|c| c.id == client_id) {
                    c.waiting_response = true;
                }
                self.wait_requests.push(WaitRequest {
                    client_id,
                    keep_alive: ka,
                    session_name: name.to_string(),
                });
            }
            ("GET", "/session") => {
                self.start_control_rpc(
                    client_id,
                    ka,
                    "session.list",
                    &EmptyJson {},
                    PendingOpKind::SessionList { ver: ApiVer::V1 },
                );
            }
            ("GET", "/api/session") => {
                self.start_control_rpc(
                    client_id,
                    ka,
                    "session.list",
                    &EmptyJson {},
                    PendingOpKind::SessionList { ver: ApiVer::V2 },
                );
            }
            ("GET", "/api/session/active") => {
                #[derive(Serialize)]
                struct Running {
                    #[serde(rename = "type")]
                    kind: &'static str,
                }
                let mut active_map: HashMap<String, Running> = HashMap::new();
                if let Ok(rd) = fs::read_dir(&self.cfg.sessions_dir) {
                    for ent in rd.flatten() {
                        if let Some(name) = ent.file_name().to_str()
                            && self.sse.is_session_busy(name)
                        {
                            active_map
                                .insert(session_name_to_id(name), Running { kind: "running" });
                        }
                    }
                }
                self.send_json(client_id, 200, &V2DataResp { data: active_map }, ka);
            }
            ("GET", "/session/status") => {
                #[derive(Serialize)]
                struct Status {
                    #[serde(rename = "type")]
                    kind: &'static str,
                }
                let mut map: HashMap<String, Status> = HashMap::new();
                for name in self.titles.keys() {
                    let kind = if self.sse.is_session_busy(name) {
                        "busy"
                    } else {
                        "idle"
                    };
                    map.insert(session_name_to_id(name), Status { kind });
                }
                self.send_json(client_id, 200, &map, ka);
            }
            ("POST", "/session") => {
                self.handle_create_session(client_id, ka, ApiVer::V1, &req.body)
            }
            ("POST", "/api/session") => {
                self.handle_create_session(client_id, ka, ApiVer::V2, &req.body)
            }
            ("GET", "/permission") => {
                self.start_control_rpc(
                    client_id,
                    ka,
                    "permissions.get",
                    &EmptyJson {},
                    PendingOpKind::PermissionsGet {
                        ver: ApiVer::V1,
                        name: String::new(),
                    },
                );
            }
            ("GET", "/api/permission/request") => {
                self.start_control_rpc(
                    client_id,
                    ka,
                    "permissions.get",
                    &EmptyJson {},
                    PendingOpKind::PermissionsGet {
                        ver: ApiVer::V2,
                        name: String::new(),
                    },
                );
            }
            _ => {
                if let Some(pid) = p.strip_prefix("/api/provider/") {
                    if m == "GET" && !pid.is_empty() && !pid.contains('/') {
                        self.start_control_rpc(
                            client_id,
                            ka,
                            "model.list",
                            &EmptyJson {},
                            PendingOpKind::Providers {
                                ver: ApiVer::V2,
                                filter_id: Some(pid.to_string()),
                                models_only: false,
                                model_default: false,
                            },
                        );
                        return;
                    }
                } else if let Some(rest) = p.strip_prefix("/api/session/") {
                    self.dispatch_session_subpath(client_id, ka, ApiVer::V2, m, rest, &req.body);
                    return;
                } else if let Some(rest) = p.strip_prefix("/session/") {
                    self.dispatch_session_subpath(client_id, ka, ApiVer::V1, m, rest, &req.body);
                    return;
                }
                if let Some((message, hint)) = unsupported_surface(p) {
                    self.send_unsupported(client_id, ka, message, hint);
                    return;
                }
                self.send_client_error(client_id, ka, 404, "Not found");
            }
        }
    }

    fn dispatch_session_subpath(
        &mut self,
        client_id: u64,
        ka: bool,
        ver: ApiVer,
        method: &str,
        rest: &str,
        body: &[u8],
    ) {
        let segs: Vec<&str> = rest.split('/').filter(|s| !s.is_empty()).collect();
        if segs.is_empty() {
            self.send_client_error(client_id, ka, 404, "Missing session id");
            return;
        }
        let Some(name) = session_id_to_name(segs[0]).map(str::to_string) else {
            self.send_client_error(client_id, ka, 400, "Invalid session id");
            return;
        };

        #[derive(Serialize)]
        struct NameParam<'a> {
            name: &'a str,
        }

        match (method, segs.as_slice()) {
            ("GET", [_]) => {
                // Never resurrect a deleted session: if it is not on disk, 404
                // instead of letting session.open recreate it.
                if !self.cfg.sessions_dir.join(&name).is_dir() {
                    self.send_client_error(client_id, ka, 404, "Session not found");
                    return;
                }
                let name_param = name.clone();
                self.start_control_rpc(
                    client_id,
                    ka,
                    "session.open",
                    &NameParam { name: &name_param },
                    PendingOpKind::SessionGet { ver, name },
                );
            }
            ("PATCH", [_]) => {
                let parsed: PatchSessionReq = if body.is_empty() {
                    PatchSessionReq::default()
                } else if let Ok(v) = serde_json::from_slice(body) {
                    v
                } else {
                    self.send_client_error(client_id, ka, 400, "Invalid PATCH body");
                    return;
                };
                if let Some(title) = parsed.title.filter(|t| !t.trim().is_empty()) {
                    if title.len() > MAX_TITLE_BYTES {
                        self.send_client_error(client_id, ka, 400, "Title too long");
                        return;
                    }
                    if let Err(e) = store_title(&self.cfg.titles_dir, &name, &title) {
                        eprintln!("mcode-http: persist title {name}: {e}");
                        self.send_client_error(client_id, ka, 500, "Failed to persist title");
                        return;
                    }
                    self.titles.insert(name.clone(), title.clone());
                    let ev = self.sse.session_renamed(&name, &title);
                    self.broadcast_sse(&ev);
                }
                match ver {
                    ApiVer::V2 => self.send_no_content(client_id, ka),
                    ApiVer::V1 => {
                        let name_param = name.clone();
                        self.start_control_rpc(
                            client_id,
                            ka,
                            "session.open",
                            &NameParam { name: &name_param },
                            PendingOpKind::SessionGet { ver, name },
                        );
                    }
                }
            }
            ("DELETE", [_]) => {
                let name_param = name.clone();
                self.start_control_rpc(
                    client_id,
                    ka,
                    "session.remove",
                    &NameParam { name: &name_param },
                    PendingOpKind::SessionDelete { ver, name },
                );
            }
            ("GET", [_, "message"]) => {
                self.start_control_rpc(
                    client_id,
                    ka,
                    "session.list",
                    &EmptyJson {},
                    PendingOpKind::SessionMessages {
                        ver,
                        name,
                        target_msg_id: None,
                        context_only: false,
                    },
                );
            }
            ("GET", [_, "message", msg_id_str]) => {
                self.start_control_rpc(
                    client_id,
                    ka,
                    "session.list",
                    &EmptyJson {},
                    PendingOpKind::SessionMessages {
                        ver,
                        name,
                        target_msg_id: Some((*msg_id_str).to_string()),
                        context_only: false,
                    },
                );
            }
            ("POST", [_, "fork"]) if ver == ApiVer::V2 => {
                #[derive(serde::Deserialize)]
                struct ForkReq {
                    before: Option<String>,
                }
                let req: ForkReq = if body.is_empty() {
                    ForkReq { before: None }
                } else if let Ok(v) = serde_json::from_slice(body) {
                    v
                } else {
                    self.send_client_error(client_id, ka, 400, "Invalid fork JSON");
                    return;
                };
                let before_seq = match req.before.as_deref() {
                    Some(mid) => match parse_msg_seq(&name, mid) {
                        Some(seq) => Some(seq),
                        None => {
                            self.send_client_error(client_id, ka, 404, "Message not found");
                            return;
                        }
                    },
                    None => None,
                };
                let new_name = unique_session_name(&self.cfg.sessions_dir, &name, now_ms());
                #[derive(Serialize)]
                struct ForkParams<'a> {
                    name: &'a str,
                    new_name: &'a str,
                    #[serde(skip_serializing_if = "Option::is_none")]
                    before_seq: Option<u32>,
                }
                self.start_control_rpc(
                    client_id,
                    ka,
                    "session.fork",
                    &ForkParams {
                        name: &name,
                        new_name: &new_name,
                        before_seq,
                    },
                    PendingOpKind::SessionFork {
                        ver,
                        name: name.clone(),
                        new_name: new_name.clone(),
                    },
                );
            }
            ("POST", [_, "compact"]) if ver == ApiVer::V2 => {
                let input_id = serde_json::from_slice::<CompactReq>(body)
                    .ok()
                    .and_then(|r| r.id);
                let started = self.sse.compaction_started(&name, input_id.as_deref());
                self.broadcast_sse(&started);
                let name_param = name.clone();
                self.start_control_rpc(
                    client_id,
                    ka,
                    "session.compact",
                    &NameParam { name: &name_param },
                    PendingOpKind::SessionWalOp {
                        ver,
                        name,
                        op: SessionWalOpKind::Compact,
                    },
                );
            }
            ("POST", [_, "revert", "stage"]) if ver == ApiVer::V2 => {
                let Ok(req) = serde_json::from_slice::<RevertStageReq>(body) else {
                    self.send_client_error(client_id, ka, 400, "Invalid revert JSON");
                    return;
                };
                let Some(seq) = parse_msg_seq(&name, &req.message_id) else {
                    self.send_client_error(client_id, ka, 404, "Message not found");
                    return;
                };
                let model = self.session_model(&name);
                let loaded = self
                    .wal
                    .load(&self.cfg.sessions_dir, &name, &model, "medium");
                if !loaded.messages.iter().any(|m| m.seq == seq) {
                    self.send_client_error(client_id, ka, 404, "Message not found");
                    return;
                }
                self.revert_stage
                    .insert(name.clone(), req.message_id.clone());
                let ev = self.sse.session_revert_staged(&name, &req.message_id);
                self.broadcast_sse(&ev);
                self.send_json(
                    client_id,
                    200,
                    &V2DataResp {
                        data: types::V2Revert {
                            message_id: req.message_id,
                            part_id: None,
                            files: Some(Vec::new()),
                        },
                    },
                    ka,
                );
            }
            ("DELETE", [_, "revert"]) if ver == ApiVer::V2 => {
                self.revert_stage.remove(&name);
                let ev = self.sse.session_revert_cleared(&name);
                self.broadcast_sse(&ev);
                self.send_no_content(client_id, ka);
            }
            ("POST", [_, "revert", "commit"]) if ver == ApiVer::V2 => {
                let Some(message_id) = self.revert_stage.get(&name).cloned() else {
                    self.send_client_error(client_id, ka, 400, "No revert staged");
                    return;
                };
                let Some(seq) = parse_msg_seq(&name, &message_id) else {
                    self.send_client_error(client_id, ka, 400, "Staged message invalid");
                    return;
                };
                #[derive(Serialize)]
                struct UndoParams<'a> {
                    name: &'a str,
                    seq: u32,
                }
                self.start_control_rpc(
                    client_id,
                    ka,
                    "session.undo_to",
                    &UndoParams { name: &name, seq },
                    PendingOpKind::SessionUndoTo {
                        ver,
                        name: name.clone(),
                        message_id,
                    },
                );
            }
            ("POST", [_, "command"]) if ver == ApiVer::V2 => {
                let Ok(req) = serde_json::from_slice::<CommandReq>(body) else {
                    self.send_client_error(client_id, ka, 400, "Invalid command JSON");
                    return;
                };
                match req.name.as_str() {
                    "compact" => {
                        let started = self.sse.compaction_started(&name, None);
                        self.broadcast_sse(&started);
                        let name_param = name.clone();
                        self.start_control_rpc(
                            client_id,
                            ka,
                            "session.compact",
                            &NameParam { name: &name_param },
                            PendingOpKind::SessionWalOp {
                                ver,
                                name,
                                op: SessionWalOpKind::Compact,
                            },
                        );
                    }
                    "undo" => {
                        let name_param = name.clone();
                        self.start_control_rpc(
                            client_id,
                            ka,
                            "session.undo",
                            &NameParam { name: &name_param },
                            PendingOpKind::SessionWalOp {
                                ver,
                                name,
                                op: SessionWalOpKind::Undo,
                            },
                        );
                    }
                    "clear" => {
                        let name_param = name.clone();
                        self.start_control_rpc(
                            client_id,
                            ka,
                            "session.clear",
                            &NameParam { name: &name_param },
                            PendingOpKind::SessionWalOp {
                                ver,
                                name,
                                op: SessionWalOpKind::Clear,
                            },
                        );
                    }
                    "rename" => {
                        let title = req.text.unwrap_or_default();
                        let title = title.trim();
                        if title.is_empty() {
                            self.send_client_error(client_id, ka, 400, "Title is empty");
                            return;
                        }
                        if title.len() > MAX_TITLE_BYTES {
                            self.send_client_error(client_id, ka, 400, "Title too long");
                            return;
                        }
                        if let Err(e) = store_title(&self.cfg.titles_dir, &name, title) {
                            eprintln!("mcode-http: persist title {name}: {e}");
                            self.send_client_error(client_id, ka, 500, "Failed to persist title");
                            return;
                        }
                        self.titles.insert(name.clone(), title.to_string());
                        let ev = self.sse.session_renamed(&name, title);
                        self.broadcast_sse(&ev);
                        self.send_no_content(client_id, ka);
                    }
                    _ => self.send_client_error(client_id, ka, 404, "Command not found"),
                }
            }
            ("POST", [_, "move"]) | ("POST", [_, "synthetic"]) if ver == ApiVer::V2 => {
                self.send_unsupported(
                    client_id,
                    ka,
                    "moving or synthesizing sessions is not supported by mcode-http: sessions are directories in the daemon state",
                    "Use POST /api/session/:id/fork to branch a session or PATCH /api/session/:id to rename it.",
                );
            }
            ("POST", [_, "shell"]) => {
                self.send_unsupported(
                    client_id,
                    ka,
                    "session shell is not supported by mcode-http: use the bash tool through POST /api/session/:id/prompt instead",
                    "Send a prompt that invokes the bash tool; the daemon runs it confined to its --workdir.",
                );
            }
            ("GET", [_, "context"]) if ver == ApiVer::V2 => {
                // mcode compacts the WAL in place, so the stored transcript is
                // exactly the active context (all messages after the last compaction).
                self.start_control_rpc(
                    client_id,
                    ka,
                    "session.list",
                    &EmptyJson {},
                    PendingOpKind::SessionMessages {
                        ver,
                        name,
                        target_msg_id: None,
                        context_only: true,
                    },
                );
            }
            ("GET", [_, "form"]) if ver == ApiVer::V2 => {
                if !self.cfg.sessions_dir.join(&name).is_dir() {
                    self.send_client_error(client_id, ka, 404, "Session not found");
                    return;
                }
                #[derive(Serialize)]
                struct V2FormListResp {
                    data: [(); 0],
                }
                self.send_json(client_id, 200, &V2FormListResp { data: [] }, ka);
            }
            ("POST", [_, "view"]) if ver == ApiVer::V2 => {
                if !self.cfg.sessions_dir.join(&name).is_dir() {
                    self.send_client_error(client_id, ka, 404, "Session not found");
                    return;
                }
                #[derive(serde::Deserialize)]
                struct ViewReq {
                    idle: f64,
                }
                let Ok(req) = serde_json::from_slice::<ViewReq>(body) else {
                    self.send_client_error(client_id, ka, 400, "Invalid view JSON");
                    return;
                };
                let _ = req.idle;
                self.send_no_content(client_id, ka);
            }
            (_, [_, "form", ..]) => {
                self.send_unsupported(
                    client_id,
                    ka,
                    "creating, replying to, or cancelling forms is not supported by mcode-http: mcode never emits forms",
                    "Answer permission prompts with POST /api/session/:id/permission/:requestID/reply; GET /api/session/:id/form is an empty list.",
                );
            }
            (_, [_, "context", ..]) | ("GET", [_, "log"]) => {
                self.send_unsupported(
                    client_id,
                    ka,
                    "experimental session context subroutes and the session log are not supported by mcode-http",
                    "Use GET /api/session/:id/message for the transcript and GET /api/session/:id/context for the active context.",
                );
            }
            ("PUT", [_, "environment"]) => {
                self.send_unsupported(
                    client_id,
                    ka,
                    "per-session environment overrides are not supported by mcode-http",
                    "The daemon process environment is fixed; configure providers and keys in config.json.",
                );
            }
            ("POST", [_, "background"]) => {
                self.send_unsupported(
                    client_id,
                    ka,
                    "background jobs are not supported by mcode-http: turns run inline inside their session",
                    "Cancel a running turn with POST /api/session/:id/abort; GET /api/experimental/job is always empty.",
                );
            }
            ("POST", [_, "view"]) => {
                self.send_unsupported(
                    client_id,
                    ka,
                    "session view on the v1 API is not supported by mcode-http",
                    "Use POST /api/session/:id/view on /api with {\"idle\": <number>}.",
                );
            }
            ("POST", [_, "generate"]) => {
                self.send_unsupported(
                    client_id,
                    ka,
                    "per-session generation endpoints are not supported by mcode-http",
                    "Use POST /api/session/:id/prompt with the desired model and attachments.",
                );
            }
            ("POST", [_, "message"]) if ver == ApiVer::V1 => {
                let Ok(req) = serde_json::from_slice::<V1PromptReq>(body) else {
                    self.send_client_error(client_id, ka, 400, "Invalid message JSON");
                    return;
                };
                let prompt = req.extract_text();
                let files = match self.parse_uploads(req.extract_files()) {
                    Ok(f) => f,
                    Err(e) => {
                        self.send_client_error(client_id, ka, 400, &e);
                        return;
                    }
                };
                if prompt.trim().is_empty() && files.is_empty() {
                    self.send_client_error(client_id, ka, 400, "Prompt text is empty");
                    return;
                }
                let model = req
                    .model
                    .as_ref()
                    .map(|m| m.model_id().to_string())
                    .unwrap_or_else(|| self.session_model(&name));
                self.start_prompt(
                    client_id,
                    ka,
                    ApiVer::V1,
                    true,
                    name,
                    prompt,
                    model,
                    None,
                    files,
                );
            }
            ("POST", [_, "prompt_async"]) if ver == ApiVer::V1 => {
                let Ok(req) = serde_json::from_slice::<V1PromptReq>(body) else {
                    self.send_client_error(client_id, ka, 400, "Invalid prompt_async JSON");
                    return;
                };
                let prompt = req.extract_text();
                let files = match self.parse_uploads(req.extract_files()) {
                    Ok(f) => f,
                    Err(e) => {
                        self.send_client_error(client_id, ka, 400, &e);
                        return;
                    }
                };
                if prompt.trim().is_empty() && files.is_empty() {
                    self.send_client_error(client_id, ka, 400, "Prompt text is empty");
                    return;
                }
                let model = req
                    .model
                    .as_ref()
                    .map(|m| m.model_id().to_string())
                    .unwrap_or_else(|| self.session_model(&name));
                self.start_prompt(
                    client_id,
                    ka,
                    ApiVer::V1,
                    false,
                    name,
                    prompt,
                    model,
                    None,
                    files,
                );
            }
            ("POST", [_, "prompt"]) if ver == ApiVer::V2 => {
                let Ok(req) = serde_json::from_slice::<V2PromptReq>(body) else {
                    self.send_client_error(client_id, ka, 400, "Invalid prompt JSON");
                    return;
                };
                let files = match self.parse_uploads(req.files) {
                    Ok(f) => f,
                    Err(e) => {
                        self.send_client_error(client_id, ka, 400, &e);
                        return;
                    }
                };
                if req.text.trim().is_empty() && files.is_empty() {
                    self.send_client_error(client_id, ka, 400, "Prompt text is empty");
                    return;
                }
                let model = self.session_model(&name);
                self.start_prompt(
                    client_id,
                    ka,
                    ApiVer::V2,
                    false,
                    name,
                    req.text,
                    model,
                    req.id,
                    files,
                );
            }
            ("POST", [_, "agent"]) if ver == ApiVer::V2 => {
                #[derive(serde::Deserialize)]
                struct SwitchAgentReq {
                    agent: Option<String>,
                }
                let Ok(req) = serde_json::from_slice::<SwitchAgentReq>(body) else {
                    self.send_client_error(client_id, ka, 400, "Invalid agent JSON");
                    return;
                };
                if req.agent.as_deref().is_none_or(|a| a.trim().is_empty()) {
                    self.send_client_error(client_id, ka, 400, "Agent is empty");
                    return;
                }
                if req.agent.as_deref() != Some(crate::types::DEFAULT_AGENT_ID) {
                    self.send_client_error(client_id, ka, 404, "Agent not found");
                    return;
                }
                self.send_no_content(client_id, ka);
            }
            ("POST", [_, "model"]) if ver == ApiVer::V2 => {
                #[derive(serde::Deserialize)]
                struct SwitchModelReq {
                    model: Option<ModelRefInput>,
                }
                let Ok(req) = serde_json::from_slice::<SwitchModelReq>(body) else {
                    self.send_client_error(client_id, ka, 400, "Invalid model JSON");
                    return;
                };
                let Some(model) = req
                    .model
                    .as_ref()
                    .map(|m| m.model_id().trim())
                    .filter(|m| !m.is_empty())
                    .map(str::to_string)
                else {
                    self.send_client_error(client_id, ka, 400, "Model is empty");
                    return;
                };
                let effort = req
                    .model
                    .as_ref()
                    .and_then(|m| m.variant())
                    .and_then(map_variant_to_effort);
                let variant = req
                    .model
                    .as_ref()
                    .and_then(|m| m.variant())
                    .map(str::to_string);
                if let Err(e) = self.pool.ensure_session_stream(&name) {
                    let status = if e.contains("E_NOT_FOUND") { 404 } else { 503 };
                    self.send_client_error(client_id, ka, status, &e);
                    return;
                }
                #[derive(Serialize)]
                struct SetModel<'a> {
                    session: &'a str,
                    model: &'a str,
                }
                self.start_control_rpc(
                    client_id,
                    ka,
                    "model.set",
                    &SetModel {
                        session: &name,
                        model: &model,
                    },
                    PendingOpKind::SessionSwitchModel {
                        name: name.clone(),
                        effort,
                        variant,
                    },
                );
            }
            ("GET", [_, "inbox"]) if ver == ApiVer::V2 => {
                let name_param = name.clone();
                self.start_control_rpc(
                    client_id,
                    ka,
                    "session.queue.list",
                    &NameParam { name: &name_param },
                    PendingOpKind::SessionQueueList { ver, name },
                );
            }
            ("PATCH", [_, "inbox", inbox_id]) if ver == ApiVer::V2 => {
                #[derive(serde::Deserialize)]
                struct DeliveryReq {
                    delivery: Option<String>,
                }
                let Ok(req) = serde_json::from_slice::<DeliveryReq>(body) else {
                    self.send_client_error(client_id, ka, 400, "Invalid inbox JSON");
                    return;
                };
                if parse_inbox_turn_id(inbox_id).is_none() {
                    self.send_client_error(client_id, ka, 404, "Inbox item not found");
                    return;
                }
                match req.delivery.as_deref() {
                    Some("queue") => self.send_no_content(client_id, ka),
                    Some("steer") => self.send_unsupported(
                        client_id,
                        ka,
                        "inbox steering delivery is not supported by mcode-http: queued turns run in order",
                        "Keep delivery \"queue\" or cancel the queued turn with DELETE /api/session/:id/inbox/:turn.",
                    ),
                    _ => self.send_client_error(client_id, ka, 400, "Invalid delivery"),
                }
            }
            ("DELETE", [_, "inbox", inbox_id]) if ver == ApiVer::V2 => {
                let Some(turn_id) = parse_inbox_turn_id(inbox_id) else {
                    self.send_client_error(client_id, ka, 404, "Inbox item not found");
                    return;
                };
                #[derive(Serialize)]
                struct CancelParams<'a> {
                    name: &'a str,
                    turn_id: u64,
                }
                self.start_control_rpc(
                    client_id,
                    ka,
                    "turn.cancel",
                    &CancelParams {
                        name: &name,
                        turn_id,
                    },
                    PendingOpKind::SessionInboxCancel {
                        ver,
                        name: name.clone(),
                    },
                );
            }
            ("GET", [_, "diff"]) if ver == ApiVer::V2 => {
                self.send_unsupported(
                    client_id,
                    ka,
                    "session diffs are not supported by mcode-http: it cannot run git (execve is blocked by its seccomp filter)",
                    "Read files over GET /api/fs/read/* and inspect Git outside mcode.",
                );
            }
            ("POST", [_, "abort"]) | ("POST", [_, "interrupt"]) => {
                self.start_control_rpc(
                    client_id,
                    ka,
                    "turn.cancel",
                    &NameParam { name: &name },
                    PendingOpKind::TurnCancel { ver },
                );
            }
            ("GET", [_, "permission"]) => {
                // OpenCode 2.6.6: pending permissions live in memory, so a
                // session without live capabilities has none; don't boot it.
                if !self.cfg.sessions_dir.join(&name).is_dir() {
                    let empty: Vec<V2PermissionReqView> = Vec::new();
                    match ver {
                        ApiVer::V1 => self.send_json(client_id, 200, &empty, ka),
                        ApiVer::V2 => {
                            self.send_json(client_id, 200, &V2DataResp { data: empty }, ka)
                        }
                    }
                    return;
                }
                if let Ok(conn) = self.pool.ensure_session_stream(&name)
                    && let Some(sid) = conn.daemon_sid
                {
                    self.sid_to_name.insert(sid, name.clone());
                }
                self.start_control_rpc(
                    client_id,
                    ka,
                    "permissions.get",
                    &EmptyJson {},
                    PendingOpKind::PermissionsGet { ver, name },
                );
            }
            ("GET", [_, "permission", _]) => {
                self.send_unsupported(
                    client_id,
                    ka,
                    "fetching a single permission by request id is not supported by mcode-http",
                    "List pending prompts with GET /api/session/:id/permission and answer with POST /api/session/:id/permission/:requestID/reply.",
                );
            }
            ("POST", [_, "permissions", pid_str]) => {
                self.handle_permission_reply_req(client_id, ka, ApiVer::V1, name, pid_str, body);
            }
            ("POST", [_, "permission", pid_str, "reply"]) => {
                self.handle_permission_reply_req(client_id, ka, ApiVer::V2, name, pid_str, body);
            }
            ("POST", [_, "permission"]) => {
                self.send_unsupported(
                    client_id,
                    ka,
                    "creating ad-hoc permission requests is not supported by mcode-http: prompts are emitted by the daemon when a tool needs approval",
                    "Approve real prompts with POST /api/session/:id/permission/:requestID/reply.",
                );
            }
            _ => self.send_client_error(client_id, ka, 404, "Not found"),
        }
    }

    fn handle_create_session(&mut self, client_id: u64, ka: bool, ver: ApiVer, body: &[u8]) {
        let req: CreateSessionReq = if body.is_empty() {
            CreateSessionReq::default()
        } else if let Ok(v) = serde_json::from_slice(body) {
            v
        } else {
            self.send_client_error(client_id, ka, 400, "Invalid create session JSON");
            return;
        };

        let name = if let Some(explicit_id) = req.id.as_deref() {
            let Some(n) = session_id_to_name(explicit_id) else {
                self.send_client_error(client_id, ka, 400, "Invalid session id");
                return;
            };
            n.to_string()
        } else if let Some(title) = req.title.as_deref().filter(|t| !t.trim().is_empty()) {
            let base = slugify_title(title, now_ms());
            if self.cfg.sessions_dir.join(&base).exists() {
                format!("{}-{}", &base[..base.len().min(48)], (now_ms() % 1_000_000))
            } else {
                base
            }
        } else {
            format!("ses-{}", now_ms())
        };

        let requested_model = req.model.as_ref().map(|m| m.model_id().to_string());
        let requested_variant = req
            .model
            .as_ref()
            .and_then(|m| m.variant())
            .map(str::to_string);
        let requested_effort = req
            .model
            .as_ref()
            .and_then(|m| m.variant())
            .and_then(map_variant_to_effort);
        let title_override = req.title.filter(|t| !t.trim().is_empty() && t != &name);
        #[derive(Serialize)]
        struct CreateParams<'a> {
            name: &'a str,
        }
        let name_param = name.clone();
        self.start_control_rpc(
            client_id,
            ka,
            "session.create",
            &CreateParams { name: &name_param },
            PendingOpKind::SessionCreate {
                ver,
                name,
                title_override,
                requested_model,
                requested_effort,
                requested_variant,
            },
        );
    }

    fn handle_permission_reply_req(
        &mut self,
        client_id: u64,
        ka: bool,
        ver: ApiVer,
        name: String,
        pid_str: &str,
        body: &[u8],
    ) {
        let Some(perm_id) = parse_perm_id(pid_str) else {
            self.send_client_error(client_id, ka, 400, "Invalid permission id");
            return;
        };
        let decision_raw = if ver == ApiVer::V2 {
            match serde_json::from_slice::<V2PermissionReplyReq>(body) {
                Ok(p) => p.decision,
                Err(_) => {
                    self.send_client_error(client_id, ka, 400, "Invalid permission reply JSON");
                    return;
                }
            }
        } else {
            match serde_json::from_slice::<V1PermissionReplyReq>(body) {
                Ok(p) => p.response,
                Err(_) => {
                    self.send_client_error(client_id, ka, 400, "Invalid permission reply JSON");
                    return;
                }
            }
        };
        let Some(mcd_decision) = map_reply_decision(&decision_raw) else {
            self.send_client_error(client_id, ka, 400, "Invalid permission decision");
            return;
        };

        #[derive(Serialize)]
        struct ReplyParams<'a> {
            permission_id: u64,
            decision: &'a str,
        }
        self.start_control_rpc(
            client_id,
            ka,
            "permissions.reply",
            &ReplyParams {
                permission_id: perm_id,
                decision: mcd_decision,
            },
            PendingOpKind::PermissionReply {
                ver,
                name,
                req_id: perm_request_id(perm_id),
                reply_verb: decision_raw,
            },
        );
    }

    fn session_model(&self, name: &str) -> String {
        self.session_models
            .get(name)
            .cloned()
            .unwrap_or_else(|| self.cached_default_model.clone())
    }

    fn start_control_rpc<P: Serialize>(
        &mut self,
        client_id: u64,
        keep_alive: bool,
        method: &str,
        params: &P,
        kind: PendingOpKind,
    ) {
        let conn = match self.pool.try_connect_control() {
            Ok(c) => c,
            Err(e) => {
                self.send_client_error(client_id, keep_alive, 503, &e);
                return;
            }
        };
        let conn_id = conn.conn_id;
        let req_id = match conn.queue_request(method, params) {
            Ok(id) => id,
            Err(e) => {
                self.send_client_error(client_id, keep_alive, 500, &e);
                return;
            }
        };
        if let Some(c) = self.clients.iter_mut().find(|c| c.id == client_id) {
            c.waiting_response = true;
        }
        self.pending_rpcs.push(PendingRpc {
            conn_id,
            req_id,
            client_id,
            keep_alive,
            deadline: Instant::now() + RPC_TIMEOUT,
            kind,
        });
    }

    fn parse_uploads(&self, files: Vec<types::V2FileInput>) -> Result<Vec<UploadFile>, String> {
        let attachments: Vec<&types::V2FileInput> =
            files.iter().filter(|f| !f.is_context_mention()).collect();
        if attachments.len() > MAX_FILES_PER_PROMPT {
            return Err(format!("too many attachments (max {MAX_FILES_PER_PROMPT})"));
        }
        attachments.into_iter().map(parse_file_input).collect()
    }

    #[allow(clippy::too_many_arguments)]
    fn start_prompt(
        &mut self,
        client_id: u64,
        keep_alive: bool,
        ver: ApiVer,
        sync: bool,
        name: String,
        prompt: String,
        model: String,
        req_msg_id: Option<String>,
        files: Vec<UploadFile>,
    ) {
        if files.is_empty() {
            if sync {
                self.start_turn_send_sync(client_id, keep_alive, name, prompt, model, &[]);
            } else {
                self.start_turn_send_async(
                    client_id,
                    keep_alive,
                    ver,
                    name,
                    prompt,
                    model,
                    req_msg_id,
                    &[],
                    Vec::new(),
                );
            }
            return;
        }
        let job = Box::new(PromptJob {
            ver,
            sync,
            name,
            prompt,
            model,
            req_msg_id,
            uploads: VecDeque::from(files),
            current: None,
            media_ids: Vec::new(),
            files: Vec::new(),
        });
        self.queue_next_ingest(client_id, keep_alive, job);
    }

    fn queue_next_ingest(&mut self, client_id: u64, keep_alive: bool, mut job: Box<PromptJob>) {
        let Some(upload) = job.uploads.pop_front() else {
            if job.sync {
                self.start_turn_send_sync(
                    client_id,
                    keep_alive,
                    job.name,
                    job.prompt,
                    job.model,
                    &job.media_ids,
                );
            } else {
                self.start_turn_send_async(
                    client_id,
                    keep_alive,
                    job.ver,
                    job.name,
                    job.prompt,
                    job.model,
                    job.req_msg_id,
                    &job.media_ids,
                    job.files,
                );
            }
            return;
        };
        let fd = match create_sealed_memfd("mcode-upload", &upload.bytes) {
            Ok(fd) => fd,
            Err(e) => {
                self.send_client_error(client_id, keep_alive, 500, &e);
                return;
            }
        };
        let conn = match self.pool.ensure_session_stream(&job.name) {
            Ok(c) => c,
            Err(e) => {
                let status = if e.contains("E_NOT_FOUND") { 404 } else { 503 };
                self.send_client_error(client_id, keep_alive, status, &e);
                return;
            }
        };
        let conn_id = conn.conn_id;
        if let Some(sid) = conn.daemon_sid {
            self.sid_to_name.insert(sid, job.name.clone());
        }
        #[derive(Serialize)]
        struct IngestParams<'a> {
            name: &'a str,
        }
        let req_id = match conn.queue_request_with_fd(
            "media.ingest",
            &IngestParams { name: &upload.name },
            fd,
        ) {
            Ok(id) => id,
            Err(e) => {
                self.send_client_error(client_id, keep_alive, 500, &e);
                return;
            }
        };
        job.current = Some(upload);
        if let Some(c) = self.clients.iter_mut().find(|c| c.id == client_id) {
            c.waiting_response = true;
        }
        self.pending_rpcs.push(PendingRpc {
            conn_id,
            req_id,
            client_id,
            keep_alive,
            deadline: Instant::now() + RPC_TIMEOUT,
            kind: PendingOpKind::MediaIngest { job },
        });
    }

    #[allow(clippy::too_many_arguments)]
    fn start_turn_send_async(
        &mut self,
        client_id: u64,
        keep_alive: bool,
        ver: ApiVer,
        name: String,
        prompt: String,
        model: String,
        req_msg_id: Option<String>,
        media_ids: &[u64],
        files: Vec<V2UserFile>,
    ) {
        let conn = match self.pool.ensure_session_stream(&name) {
            Ok(c) => c,
            Err(e) => {
                let status = if e.contains("E_NOT_FOUND") { 404 } else { 503 };
                self.send_client_error(client_id, keep_alive, status, &e);
                return;
            }
        };
        let conn_id = conn.conn_id;
        if let Some(sid) = conn.daemon_sid {
            self.sid_to_name.insert(sid, name.clone());
        }
        #[derive(Serialize)]
        struct SendParams<'a> {
            session: &'a str,
            prompt: &'a str,
            #[serde(skip_serializing_if = "Option::is_none")]
            media_ids: Option<&'a [u64]>,
        }
        let media_ids = (!media_ids.is_empty()).then_some(media_ids);
        let req_id = match conn.queue_request(
            "turn.send",
            &SendParams {
                session: &name,
                prompt: &prompt,
                media_ids,
            },
        ) {
            Ok(id) => id,
            Err(e) => {
                self.send_client_error(client_id, keep_alive, 500, &e);
                return;
            }
        };
        if let Some(c) = self.clients.iter_mut().find(|c| c.id == client_id) {
            c.waiting_response = true;
        }
        self.pending_rpcs.push(PendingRpc {
            conn_id,
            req_id,
            client_id,
            keep_alive,
            deadline: Instant::now() + RPC_TIMEOUT,
            kind: PendingOpKind::TurnSendAsync {
                ver,
                name,
                prompt,
                model,
                req_msg_id,
                files,
            },
        });
    }

    fn start_turn_send_sync(
        &mut self,
        client_id: u64,
        keep_alive: bool,
        name: String,
        prompt: String,
        model: String,
        media_ids: &[u64],
    ) {
        let conn = match self.pool.ensure_session_stream(&name) {
            Ok(c) => c,
            Err(e) => {
                let status = if e.contains("E_NOT_FOUND") { 404 } else { 503 };
                self.send_client_error(client_id, keep_alive, status, &e);
                return;
            }
        };
        let conn_id = conn.conn_id;
        if let Some(sid) = conn.daemon_sid {
            self.sid_to_name.insert(sid, name.clone());
        }
        #[derive(Serialize)]
        struct SendParams<'a> {
            session: &'a str,
            prompt: &'a str,
            #[serde(skip_serializing_if = "Option::is_none")]
            media_ids: Option<&'a [u64]>,
        }
        let media_ids = (!media_ids.is_empty()).then_some(media_ids);
        let req_id = match conn.queue_request(
            "turn.send",
            &SendParams {
                session: &name,
                prompt: &prompt,
                media_ids,
            },
        ) {
            Ok(id) => id,
            Err(e) => {
                self.send_client_error(client_id, keep_alive, 500, &e);
                return;
            }
        };
        if let Some(c) = self.clients.iter_mut().find(|c| c.id == client_id) {
            c.waiting_response = true;
        }
        self.pending_rpcs.push(PendingRpc {
            conn_id,
            req_id,
            client_id,
            keep_alive,
            deadline: Instant::now() + RPC_TIMEOUT,
            kind: PendingOpKind::TurnSendSync {
                name,
                prompt,
                model,
            },
        });
    }

    fn handle_daemon_response(&mut self, resp: DaemonResponse) {
        let Some(pos) = self
            .pending_rpcs
            .iter()
            .position(|r| r.conn_id == resp.conn_id && r.req_id == resp.req_id)
        else {
            return;
        };
        let op = self.pending_rpcs.remove(pos);
        let op_conn_id = op.conn_id;
        let cid = op.client_id;
        let ka = op.keep_alive;

        let raw = match resp.result {
            Ok(r) => r,
            Err(err) => {
                let status = map_mcd_error_status(&err.code);
                self.send_client_error(cid, ka, status, &err.message);
                return;
            }
        };

        match op.kind {
            PendingOpKind::Health => {
                let Ok(h) = serde_json::from_str::<McdHealthResult>(&raw) else {
                    self.send_client_error(cid, ka, 502, "Bad health result");
                    return;
                };
                let _ = h.daemon_version;
                self.send_json(
                    cid,
                    200,
                    &V1HealthResp {
                        healthy: true,
                        version: OPENCODE_COMPAT_VERSION,
                    },
                    ka,
                );
            }
            PendingOpKind::ServerInfo => {
                let Ok(h) = serde_json::from_str::<McdHealthResult>(&raw) else {
                    self.send_client_error(cid, ka, 502, "Bad health result");
                    return;
                };
                let _ = h.daemon_version;
                let url = format!("http://{}", self.cfg.bind);
                let urls = [url.as_str()];
                self.send_json(
                    cid,
                    200,
                    &V2ServerInfoResp {
                        version: OPENCODE_COMPAT_VERSION,
                        pid: std::process::id(),
                        urls: &urls,
                        paths: V2ServerPaths { tmp: "/tmp" },
                        capabilities: V2ServerCaps {
                            persistent_pty: false,
                        },
                    },
                    ka,
                );
            }
            PendingOpKind::McpList => {
                let Ok(mcp) = serde_json::from_str::<McdMcpListResult>(&raw) else {
                    self.send_client_error(cid, ka, 502, "Bad mcp.list result");
                    return;
                };
                #[derive(Serialize)]
                struct McpStatusOut<'a> {
                    status: &'a str,
                    #[serde(skip_serializing_if = "Option::is_none")]
                    error: Option<&'a str>,
                }
                #[derive(Serialize)]
                struct McpServerOut<'a> {
                    name: &'a str,
                    status: McpStatusOut<'a>,
                }
                #[derive(Serialize)]
                struct McpListResp<'a> {
                    location: LocationPublicRef<'a>,
                    data: Vec<McpServerOut<'a>>,
                }
                let data: Vec<McpServerOut<'_>> = mcp
                    .servers
                    .iter()
                    .map(|s| {
                        let status = match s.status.as_str() {
                            "connected" | "pending" | "failed" => s.status.as_str(),
                            _ => "failed",
                        };
                        let error = if status == "failed" {
                            Some(s.error.as_deref().unwrap_or("unknown MCP error"))
                        } else {
                            None
                        };
                        McpServerOut {
                            name: s.name.as_str(),
                            status: McpStatusOut { status, error },
                        }
                    })
                    .collect();
                let resp = McpListResp {
                    location: LocationPublicRef {
                        directory: &self.cfg.workdir,
                    },
                    data,
                };
                let raw = encode_json_http(200, &resp, ka);
                self.send_raw_http(cid, &raw, ka);
            }
            PendingOpKind::Providers {
                ver,
                filter_id,
                models_only,
                model_default,
            } => {
                let Ok(ml) = serde_json::from_str::<McdModelListResult>(&raw) else {
                    self.send_client_error(cid, ka, 502, "Bad model.list result");
                    return;
                };
                for m in &ml.models {
                    self.model_efforts.insert(m.id.clone(), m.efforts.clone());
                }
                if let Some(first) = ml.models.first() {
                    self.cached_default_model = first.id.clone();
                }
                if model_default {
                    let info = ml.models.first().map(v2_model_info);
                    #[derive(Serialize)]
                    struct DefResp<'a> {
                        location: LocationPublicRef<'a>,
                        #[serde(skip_serializing_if = "Option::is_none")]
                        data: Option<V2ModelInfo<'a>>,
                    }
                    let bytes = json_bytes(&DefResp {
                        location: LocationPublicRef {
                            directory: &self.cfg.workdir,
                        },
                        data: info,
                    });
                    self.send_json_bytes(cid, 200, &bytes, ka);
                    return;
                }
                if models_only {
                    let models: Vec<V2ModelInfo<'_>> =
                        ml.models.iter().map(v2_model_info).collect();
                    #[derive(Serialize)]
                    struct ModsResp<'a> {
                        location: LocationPublicRef<'a>,
                        data: Vec<V2ModelInfo<'a>>,
                    }
                    let bytes = json_bytes(&ModsResp {
                        location: LocationPublicRef {
                            directory: &self.cfg.workdir,
                        },
                        data: models,
                    });
                    self.send_json_bytes(cid, 200, &bytes, ka);
                    return;
                }
                let mut model_map: HashMap<&str, V2ModelInfo<'_>> = HashMap::new();
                for m in &ml.models {
                    model_map.insert(m.id.as_str(), v2_model_info(m));
                }
                let prov = V2ProviderInfo {
                    id: DEFAULT_PROVIDER_ID,
                    name: "M-Code",
                    integration_id: DEFAULT_PROVIDER_ID,
                    activation: "enabled",
                    package: "",
                };
                match ver {
                    ApiVer::V1 => {
                        let mut def = HashMap::new();
                        def.insert(DEFAULT_PROVIDER_ID, self.cached_default_model.as_str());
                        let v1_prov = V1ProviderInfo {
                            id: prov.id,
                            name: prov.name,
                            integration_id: prov.integration_id,
                            activation: prov.activation,
                            models: model_map,
                        };
                        let bytes = json_bytes(&V1ProvidersResp {
                            all: vec![v1_prov],
                            default: def,
                            connected: [DEFAULT_PROVIDER_ID],
                        });
                        self.send_json_bytes(cid, 200, &bytes, ka);
                    }
                    ApiVer::V2 => {
                        if let Some(pid) = filter_id {
                            if pid != DEFAULT_PROVIDER_ID {
                                self.send_client_error(cid, ka, 404, "Provider not found");
                                return;
                            }
                            #[derive(Serialize)]
                            struct OneProv<'a> {
                                location: LocationPublicRef<'a>,
                                data: V2ProviderInfo<'a>,
                            }
                            let bytes = json_bytes(&OneProv {
                                location: LocationPublicRef {
                                    directory: &self.cfg.workdir,
                                },
                                data: prov,
                            });
                            self.send_json_bytes(cid, 200, &bytes, ka);
                        } else {
                            #[derive(Serialize)]
                            struct ListProv<'a> {
                                location: LocationPublicRef<'a>,
                                data: Vec<V2ProviderInfo<'a>>,
                            }
                            let bytes = json_bytes(&ListProv {
                                location: LocationPublicRef {
                                    directory: &self.cfg.workdir,
                                },
                                data: vec![prov],
                            });
                            self.send_json_bytes(cid, 200, &bytes, ka);
                        }
                    }
                }
            }
            PendingOpKind::SessionList { ver } => {
                let Ok(sl) = serde_json::from_str::<McdSessionListResult>(&raw) else {
                    self.send_client_error(cid, ka, 502, "Bad session.list result");
                    return;
                };
                for s in &sl.sessions {
                    if s.session_id > 0 {
                        self.sid_to_name.insert(s.session_id, s.name.clone());
                    }
                }
                let bytes = match ver {
                    ApiVer::V1 => {
                        let items: Vec<V1SessionInfo<'_>> = sl
                            .sessions
                            .iter()
                            .map(|s| {
                                build_v1_session_info(
                                    &mut self.wal,
                                    &self.cfg.sessions_dir,
                                    &self.cfg.workdir,
                                    &self.titles,
                                    s,
                                )
                            })
                            .collect();
                        encode_json_http(200, &items, ka)
                    }
                    ApiVer::V2 => {
                        let items: Vec<V2SessionInfo<'_>> = sl
                            .sessions
                            .iter()
                            .map(|s| {
                                let variant = self.session_efforts.get(&s.name).map(String::as_str);
                                build_v2_session_info(
                                    &mut self.wal,
                                    &self.cfg.sessions_dir,
                                    &self.cfg.workdir,
                                    &self.titles,
                                    &self.sse,
                                    variant,
                                    s,
                                )
                            })
                            .collect();
                        encode_json_http(
                            200,
                            &V2ListResp {
                                data: items,
                                cursor: V2Cursor {},
                            },
                            ka,
                        )
                    }
                };
                self.send_raw_http(cid, &bytes, ka);
            }
            PendingOpKind::SessionCreate {
                ver,
                name,
                title_override,
                requested_model,
                requested_effort,
                requested_variant,
            } => {
                let Ok(summary) = serde_json::from_str::<McdSessionSummary>(&raw) else {
                    self.send_client_error(cid, ka, 502, "Bad session.create result");
                    return;
                };
                if summary.session_id > 0 {
                    self.sid_to_name
                        .insert(summary.session_id, summary.name.clone());
                }
                if let Some(title) = title_override {
                    if let Err(e) = store_title(&self.cfg.titles_dir, &name, &title) {
                        eprintln!("mcode-http: persist title {name}: {e}");
                    }
                    self.titles.insert(name.clone(), title);
                }
                self.session_models
                    .insert(name.clone(), summary.model.clone());
                match requested_variant {
                    Some(v) => {
                        self.session_efforts.insert(name.clone(), v);
                    }
                    None => {
                        self.session_efforts.remove(&name);
                    }
                }
                let _ = self.pool.ensure_session_stream(&name);
                let effort = requested_effort.filter(|e| *e != summary.effort);
                if let Some(model) = requested_model.filter(|m| m != &summary.model) {
                    #[derive(Serialize)]
                    struct SetModel<'a> {
                        session: &'a str,
                        model: &'a str,
                    }
                    self.start_control_rpc(
                        cid,
                        ka,
                        "model.set",
                        &SetModel {
                            session: &name,
                            model: &model,
                        },
                        PendingOpKind::SessionSetModelAfterCreate {
                            ver,
                            summary,
                            effort,
                        },
                    );
                    return;
                }
                if let Some(effort) = effort {
                    #[derive(Serialize)]
                    struct SetEffort<'a> {
                        session: &'a str,
                        effort: &'a str,
                    }
                    let session = summary.name.clone();
                    self.start_control_rpc(
                        cid,
                        ka,
                        "effort.set",
                        &SetEffort {
                            session: &session,
                            effort,
                        },
                        PendingOpKind::SessionSetEffortAfterCreate { ver, summary },
                    );
                    return;
                }
                let ev = self
                    .sse
                    .session_created(&summary.name, &summary.model, now_ms());
                self.broadcast_sse(&ev);
                self.reply_session_info(cid, ka, ver, &summary);
            }
            PendingOpKind::SessionSetModelAfterCreate {
                ver,
                mut summary,
                effort,
            } => {
                #[derive(serde::Deserialize)]
                struct ModelState {
                    model: String,
                    effort: String,
                }
                if let Ok(ms) = serde_json::from_str::<ModelState>(&raw) {
                    summary.model = ms.model;
                    summary.effort = ms.effort;
                }
                self.session_models
                    .insert(summary.name.clone(), summary.model.clone());
                if let Some(effort) = effort.filter(|e| *e != summary.effort) {
                    #[derive(Serialize)]
                    struct SetEffort<'a> {
                        session: &'a str,
                        effort: &'a str,
                    }
                    let session = summary.name.clone();
                    self.start_control_rpc(
                        cid,
                        ka,
                        "effort.set",
                        &SetEffort {
                            session: &session,
                            effort,
                        },
                        PendingOpKind::SessionSetEffortAfterCreate { ver, summary },
                    );
                    return;
                }
                let ev = self
                    .sse
                    .session_created(&summary.name, &summary.model, now_ms());
                self.broadcast_sse(&ev);
                self.reply_session_info(cid, ka, ver, &summary);
            }
            PendingOpKind::SessionSetEffortAfterCreate { ver, mut summary } => {
                #[derive(serde::Deserialize)]
                struct ModelState {
                    effort: String,
                }
                if let Ok(ms) = serde_json::from_str::<ModelState>(&raw) {
                    summary.effort = ms.effort;
                }
                let ev = self
                    .sse
                    .session_created(&summary.name, &summary.model, now_ms());
                self.broadcast_sse(&ev);
                self.reply_session_info(cid, ka, ver, &summary);
            }
            PendingOpKind::SessionSwitchModel {
                name,
                effort,
                variant,
            } => {
                #[derive(serde::Deserialize)]
                struct ModelState {
                    model: String,
                }
                if let Ok(ms) = serde_json::from_str::<ModelState>(&raw) {
                    self.session_models.insert(name.clone(), ms.model);
                }
                match variant {
                    Some(v) => {
                        self.session_efforts.insert(name.clone(), v);
                    }
                    None => {
                        self.session_efforts.remove(&name);
                    }
                }
                if let Some(effort) = effort {
                    #[derive(Serialize)]
                    struct SetEffort<'a> {
                        session: &'a str,
                        effort: &'a str,
                    }
                    self.start_control_rpc(
                        cid,
                        ka,
                        "effort.set",
                        &SetEffort {
                            session: &name,
                            effort,
                        },
                        PendingOpKind::SessionSwitchEffort { name: name.clone() },
                    );
                    return;
                }
                self.send_no_content(cid, ka);
            }
            PendingOpKind::SessionSwitchEffort { name: _name } => {
                self.send_no_content(cid, ka);
            }
            PendingOpKind::SessionGet { ver, name } => {
                let Ok(summary) = serde_json::from_str::<McdSessionSummary>(&raw) else {
                    self.send_client_error(cid, ka, 502, "Bad session.open result");
                    return;
                };
                if summary.session_id > 0 {
                    self.sid_to_name
                        .insert(summary.session_id, summary.name.clone());
                }
                self.cached_default_model = summary.model.clone();
                self.session_models
                    .insert(name.clone(), summary.model.clone());
                match variant_for_effort(&self.model_efforts, &summary.model, &summary.effort) {
                    Some(v) => {
                        self.session_efforts.insert(name.clone(), v);
                    }
                    None => {
                        self.session_efforts.remove(&name);
                    }
                }
                let _ = name;
                self.reply_session_info(cid, ka, ver, &summary);
            }
            PendingOpKind::SessionDelete { ver, name } => {
                let Ok(rem) = serde_json::from_str::<McdSessionRemovedResult>(&raw) else {
                    self.send_client_error(cid, ka, 502, "Bad session.remove result");
                    return;
                };
                if !rem.removed {
                    self.send_client_error(cid, ka, 404, "Session not found");
                    return;
                }
                self.pool.drop_session_stream(&name);
                self.wal.invalidate(&name);
                self.titles.remove(&name);
                remove_title(&self.cfg.titles_dir, &name);
                self.session_models.remove(&name);
                self.session_efforts.remove(&name);
                let ev = self.sse.session_deleted(&name);
                self.broadcast_sse(&ev);
                match ver {
                    ApiVer::V1 => self.send_json(cid, 200, &true, ka),
                    ApiVer::V2 => self.send_no_content(cid, ka),
                }
            }
            PendingOpKind::SessionMessages {
                ver,
                name,
                target_msg_id,
                context_only,
            } => {
                let Ok(sl) = serde_json::from_str::<McdSessionListResult>(&raw) else {
                    self.send_client_error(cid, ka, 502, "Bad session.list result");
                    return;
                };
                let Some(summary) = sl.sessions.iter().find(|s| s.name == name) else {
                    self.send_client_error(cid, ka, 404, "Session not found");
                    return;
                };
                let mut loaded = self.wal.load(
                    &self.cfg.sessions_dir,
                    &name,
                    &summary.model,
                    &summary.effort,
                );
                if let Some(active) = self.sse.active_turn_for_session(&name) {
                    let next_seq = loaded.messages.last().map_or(1, |m| m.seq + 1);
                    let need_user = loaded
                        .messages
                        .last()
                        .is_none_or(|m| !(m.role == WalRole::User && m.content == active.prompt));
                    let mut seq = next_seq;
                    if need_user && !active.prompt.is_empty() {
                        loaded.messages.push(WalMessage {
                            seq,
                            role: WalRole::User,
                            ts_ms: active.started_ms,
                            content: active.prompt.clone(),
                            reasoning: String::new(),
                            tool_calls: Vec::new(),
                            media: Vec::new(),
                            model: active.model.clone(),
                        });
                        seq += 1;
                    }
                    if !active.content_text.is_empty() || !active.reasoning_text.is_empty() {
                        loaded.messages.push(WalMessage {
                            seq,
                            role: WalRole::Assistant,
                            ts_ms: active.started_ms,
                            content: active.content_text.clone(),
                            reasoning: active.reasoning_text.clone(),
                            tool_calls: Vec::new(),
                            media: Vec::new(),
                            model: active.model.clone(),
                        });
                    }
                }

                match ver {
                    ApiVer::V1 => {
                        let msgs = build_v1_messages(
                            &name,
                            &self.cfg.workdir,
                            &loaded.messages,
                            &self.cfg.media_dir,
                        );
                        if let Some(tid) = target_msg_id {
                            if let Some(one) = msgs.into_iter().find(|m| match &m.info {
                                types::V1MessageInfo::User { id, .. }
                                | types::V1MessageInfo::Assistant { id, .. } => id == &tid,
                            }) {
                                self.send_json(cid, 200, &one, ka);
                            } else {
                                self.send_client_error(cid, ka, 404, "Message not found");
                            }
                        } else {
                            self.send_json(cid, 200, &msgs, ka);
                        }
                    }
                    ApiVer::V2 => {
                        let msgs = build_v2_messages(&name, &loaded.messages, &self.cfg.media_dir);
                        if let Some(tid) = target_msg_id {
                            if let Some(one) = msgs.into_iter().find(|m| match m {
                                types::V2Message::User { id, .. }
                                | types::V2Message::Assistant { id, .. } => id == &tid,
                            }) {
                                self.send_json(cid, 200, &V2DataResp { data: one }, ka);
                            } else {
                                self.send_client_error(cid, ka, 404, "Message not found");
                            }
                        } else if context_only {
                            self.send_json(cid, 200, &V2DataResp { data: msgs }, ka);
                        } else {
                            self.send_json(
                                cid,
                                200,
                                &V2ListResp {
                                    data: msgs,
                                    cursor: V2Cursor {},
                                },
                                ka,
                            );
                        }
                    }
                }
            }
            PendingOpKind::SessionFork {
                ver,
                name,
                new_name,
            } => {
                let Ok(forked) = serde_json::from_str::<types::McdSessionForkResult>(&raw) else {
                    self.send_client_error(cid, ka, 502, "Bad session.fork result");
                    return;
                };
                self.sid_to_name
                    .insert(forked.session_id, forked.name.clone());
                let model = self.session_model(&name);
                self.session_models
                    .insert(forked.name.clone(), model.clone());
                if let Some(variant) = self.session_efforts.get(&name).cloned() {
                    self.session_efforts.insert(forked.name.clone(), variant);
                }
                let _ = self.pool.ensure_session_stream(&forked.name);
                let summary = McdSessionSummary {
                    session_id: forked.session_id,
                    name: forked.name.clone(),
                    model: model.clone(),
                    effort: "medium".to_string(),
                    active: false,
                };
                let ev = self.sse.session_created(&forked.name, &model, now_ms());
                self.broadcast_sse(&ev);
                let _ = new_name;
                self.reply_session_info(cid, ka, ver, &summary);
            }
            PendingOpKind::SessionUndoTo {
                ver,
                name,
                message_id,
            } => {
                let Ok(action) = serde_json::from_str::<types::McdSessionActionResult>(&raw) else {
                    self.send_client_error(cid, ka, 502, "Bad session.undo_to result");
                    return;
                };
                let _ = action;
                self.wal.invalidate(&name);
                self.revert_stage.remove(&name);
                let ev = self.sse.session_revert_committed(&name, &message_id);
                self.broadcast_sse(&ev);
                match ver {
                    ApiVer::V1 => self.send_json(cid, 200, &true, ka),
                    ApiVer::V2 => self.send_no_content(cid, ka),
                }
            }
            PendingOpKind::SessionWalOp { ver, name, op } => {
                let Ok(action) = serde_json::from_str::<types::McdSessionActionResult>(&raw) else {
                    self.send_client_error(cid, ka, 502, "Bad session WAL result");
                    return;
                };
                self.wal.invalidate(&name);
                match op {
                    SessionWalOpKind::Compact => {
                        let ended = self.sse.compaction_ended(&name, "");
                        self.broadcast_sse(&ended);
                        let inbox = types::V2InboxCompaction {
                            id: format!("msg_compaction_{:x}", now_ms()),
                            session_id: session_name_to_id(&name),
                            time: MsgTimeCreated {
                                created: now_ms(),
                                completed: None,
                            },
                            kind: "compaction",
                            payload: types::V2EmptyPayload {},
                            delivery: "queue",
                        };
                        let _ = action.wal_bytes;
                        self.send_json(cid, 200, &V2DataResp { data: inbox }, ka);
                    }
                    SessionWalOpKind::Undo | SessionWalOpKind::Clear => match ver {
                        ApiVer::V1 => self.send_json(cid, 200, &true, ka),
                        ApiVer::V2 => self.send_no_content(cid, ka),
                    },
                }
            }
            PendingOpKind::SessionQueueList { ver, name } => {
                let Ok(queue) = serde_json::from_str::<types::McdQueueListResult>(&raw) else {
                    self.send_client_error(cid, ka, 502, "Bad session.queue.list result");
                    return;
                };
                let items: Vec<types::V2InboxUser> = queue
                    .items
                    .iter()
                    .map(|item| types::V2InboxUser {
                        id: live_user_msg_id(item.turn_id),
                        session_id: session_name_to_id(&name),
                        time: MsgTimeCreated {
                            created: now_ms(),
                            completed: None,
                        },
                        kind: "user",
                        payload: types::V2InboxPayload {
                            text: item.prompt.clone(),
                            files: Vec::new(),
                        },
                        delivery: "queue",
                    })
                    .collect();
                match ver {
                    ApiVer::V1 => self.send_json(cid, 200, &items, ka),
                    ApiVer::V2 => self.send_json(cid, 200, &V2DataResp { data: items }, ka),
                }
            }
            PendingOpKind::SessionInboxCancel { ver, name } => {
                let _ = name;
                match ver {
                    ApiVer::V1 => self.send_json(cid, 200, &true, ka),
                    ApiVer::V2 => self.send_no_content(cid, ka),
                }
            }
            PendingOpKind::MediaIngest { mut job } => {
                let Ok(res) = serde_json::from_str::<McdMediaIngestResult>(&raw) else {
                    self.send_client_error(cid, ka, 502, "Bad media.ingest result");
                    return;
                };
                let Some(upload) = job.current.take() else {
                    self.send_client_error(cid, ka, 500, "Internal upload state error");
                    return;
                };
                job.media_ids.push(res.media_id);
                job.files.push(V2UserFile {
                    mime: res.mime,
                    name: upload.name,
                    data: Some(encode_base64(&upload.bytes)),
                    bytes: Some(res.size),
                });
                self.queue_next_ingest(cid, ka, job);
            }
            PendingOpKind::TurnSendAsync {
                ver,
                name,
                prompt,
                model,
                req_msg_id,
                files,
            } => {
                let Ok(acc) = serde_json::from_str::<McdTurnAcceptedResult>(&raw) else {
                    self.send_client_error(cid, ka, 502, "Bad turn.send result");
                    return;
                };
                self.sid_to_name.insert(acc.session_id, name.clone());
                let variant = self.session_efforts.get(&name).map(String::as_str);
                let evs = self
                    .sse
                    .turn_started(&name, acc.turn_id, &prompt, &model, variant);
                for ev in evs {
                    self.broadcast_sse(&ev);
                }
                match ver {
                    ApiVer::V1 => self.send_no_content(cid, ka),
                    ApiVer::V2 => {
                        let inbox = types::V2InboxUser {
                            id: req_msg_id.unwrap_or_else(|| live_user_msg_id(acc.turn_id)),
                            session_id: session_name_to_id(&name),
                            time: MsgTimeCreated {
                                created: now_ms(),
                                completed: None,
                            },
                            kind: "user",
                            payload: types::V2InboxPayload {
                                text: prompt,
                                files,
                            },
                            delivery: "queue",
                        };
                        self.send_json(cid, 200, &V2DataResp { data: inbox }, ka);
                    }
                }
            }
            PendingOpKind::TurnSendSync {
                name,
                prompt,
                model,
            } => {
                let Ok(acc) = serde_json::from_str::<McdTurnAcceptedResult>(&raw) else {
                    self.send_client_error(cid, ka, 502, "Bad turn.send result");
                    return;
                };
                self.sid_to_name.insert(acc.session_id, name.clone());
                let variant = self.session_efforts.get(&name).map(String::as_str);
                let evs = self
                    .sse
                    .turn_started(&name, acc.turn_id, &prompt, &model, variant);
                for ev in evs {
                    self.broadcast_sse(&ev);
                }
                // Keep client `waiting_response = true` until `turn.done` arrives.
                self.sync_waiters.push(SyncMessageWaiter {
                    conn_id: op_conn_id,
                    client_id: cid,
                    keep_alive: ka,
                    session_name: name,
                    turn_id: acc.turn_id,
                });
            }
            PendingOpKind::TurnCancel { ver } => match ver {
                ApiVer::V1 => self.send_json(cid, 200, &true, ka),
                ApiVer::V2 => self.send_no_content(cid, ka),
            },
            PendingOpKind::PermissionsGet { ver, name } => {
                let Ok(pg) = serde_json::from_str::<McdPermissionsGetResult>(&raw) else {
                    self.send_client_error(cid, ka, 502, "Bad permissions.get result");
                    return;
                };
                let mut views = Vec::new();
                for entry in pg.pending {
                    let sname = self
                        .sid_to_name
                        .get(&entry.session_id)
                        .cloned()
                        .unwrap_or_default();
                    if !name.is_empty() && !sname.is_empty() && sname != name {
                        continue;
                    }
                    let sid_str = if sname.is_empty() {
                        format!("ses_s{}", entry.session_id)
                    } else {
                        session_name_to_id(&sname)
                    };
                    views.push(V2PermissionReqView {
                        id: perm_request_id(entry.permission_id),
                        session_id: sid_str,
                        action: entry.tool.clone(),
                        resources: vec![entry.subject.clone()],
                        message: Some(format!("{}: {}", entry.tool, entry.subject)),
                    });
                }
                match ver {
                    ApiVer::V1 => self.send_json(cid, 200, &views, ka),
                    ApiVer::V2 => self.send_json(cid, 200, &V2DataResp { data: views }, ka),
                }
            }
            PendingOpKind::PermissionReply {
                ver,
                name,
                req_id,
                reply_verb,
            } => {
                let ev = self.sse.permissions_replied(&name, &req_id, &reply_verb);
                self.broadcast_sse(&ev);
                match ver {
                    ApiVer::V1 => self.send_json(cid, 200, &true, ka),
                    ApiVer::V2 => self.send_no_content(cid, ka),
                }
            }
        }
    }

    fn handle_daemon_event(&mut self, ev: DaemonEvent) {
        match ev {
            DaemonEvent::TurnDelta {
                session_name,
                params,
            } => {
                if session_name.is_empty() {
                    return;
                }
                let encoded = self
                    .sse
                    .turn_delta(&session_name, params.turn_id, &params.block);
                for item in encoded {
                    self.broadcast_sse(&item);
                }
            }
            DaemonEvent::TurnDone {
                session_name,
                params,
            } => {
                // `control` gets subscribed by `session.create` and can receive
                // `turn.done` ahead of the dedicated session stream that owns `turn.delta`.
                if session_name.is_empty() && self.pool.has_session_stream(params.session_id) {
                    return;
                }
                let sname = if session_name.is_empty() {
                    self.sid_to_name
                        .get(&params.session_id)
                        .cloned()
                        .unwrap_or_else(|| self.pool.resolve_session_name(params.session_id, ""))
                } else {
                    session_name
                };
                if sname.is_empty() {
                    return;
                }
                self.wal.invalidate(&sname);
                let (evs, msg_with_parts) = self.sse.turn_done(&sname, &params);
                for item in evs {
                    self.broadcast_sse(&item);
                }
                let mut completed_waiters = Vec::new();
                let mut i = 0;
                while i < self.sync_waiters.len() {
                    if self.sync_waiters[i].session_name == sname
                        && self.sync_waiters[i].turn_id == params.turn_id
                    {
                        completed_waiters.push(self.sync_waiters.remove(i));
                    } else {
                        i += 1;
                    }
                }
                for w in completed_waiters {
                    if params.status == "error"
                        && msg_with_parts.parts.is_empty()
                        && let Some(msg) = &params.message
                    {
                        self.send_client_error(w.client_id, w.keep_alive, 502, msg);
                    } else {
                        self.send_json(w.client_id, 200, &msg_with_parts, w.keep_alive);
                    }
                }
                let mut done_waits = Vec::new();
                let mut i = 0;
                while i < self.wait_requests.len() {
                    if self.wait_requests[i].session_name == sname {
                        done_waits.push(self.wait_requests.remove(i));
                    } else {
                        i += 1;
                    }
                }
                for w in done_waits {
                    self.send_no_content(w.client_id, w.keep_alive);
                }
            }
            DaemonEvent::PermissionsPrompt {
                session_name,
                params,
            } => {
                if session_name.is_empty() && self.pool.has_session_stream(params.session_id) {
                    return;
                }
                let sname = self
                    .sid_to_name
                    .get(&params.session_id)
                    .cloned()
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(|| {
                        self.pool
                            .resolve_session_name(params.session_id, &session_name)
                    });
                if sname.is_empty() {
                    return;
                }
                self.sid_to_name.insert(params.session_id, sname.clone());
                let ev = self.sse.permissions_prompt(&sname, &params);
                self.broadcast_sse(&ev);
            }
        }
    }

    fn send_agent_info(&mut self, client_id: u64, ka: bool, one: bool) {
        #[derive(Serialize)]
        struct PermissionRule<'a> {
            action: &'a str,
            resource: &'a str,
            effect: &'a str,
        }
        #[derive(Serialize)]
        struct RequestOverlay<'a> {
            settings: HashMap<&'a str, &'a str>,
            headers: HashMap<&'a str, &'a str>,
            body: HashMap<&'a str, &'a str>,
        }
        #[derive(Serialize)]
        struct AgentInfo<'a> {
            id: &'a str,
            name: &'a str,
            request: RequestOverlay<'a>,
            description: &'a str,
            mode: &'a str,
            hidden: bool,
            permissions: Vec<PermissionRule<'a>>,
        }
        #[derive(Serialize)]
        struct AgentListResp<'a> {
            location: LocationPublicRef<'a>,
            data: [AgentInfo<'a>; 1],
        }
        #[derive(Serialize)]
        struct AgentOneResp<'a> {
            location: LocationPublicRef<'a>,
            data: AgentInfo<'a>,
        }
        let agent = AgentInfo {
            id: DEFAULT_AGENT_ID,
            name: DEFAULT_AGENT_ID,
            request: RequestOverlay {
                settings: HashMap::new(),
                headers: HashMap::new(),
                body: HashMap::new(),
            },
            description: "M-Code default agent",
            mode: "primary",
            hidden: false,
            permissions: vec![
                PermissionRule {
                    action: "*",
                    resource: "*",
                    effect: "allow",
                },
                PermissionRule {
                    action: "read",
                    resource: "*.env",
                    effect: "ask",
                },
                PermissionRule {
                    action: "read",
                    resource: "*.env.*",
                    effect: "ask",
                },
                PermissionRule {
                    action: "read",
                    resource: "*.env.example",
                    effect: "allow",
                },
            ],
        };
        let location = LocationPublicRef {
            directory: &self.cfg.workdir,
        };
        let raw = if one {
            json_bytes(&AgentOneResp {
                location,
                data: agent,
            })
        } else {
            json_bytes(&AgentListResp {
                location,
                data: [agent],
            })
        };
        self.send_json_bytes(client_id, 200, &raw, ka);
    }

    fn reply_session_info(
        &mut self,
        client_id: u64,
        ka: bool,
        ver: ApiVer,
        summary: &McdSessionSummary,
    ) {
        let bytes = match ver {
            ApiVer::V1 => {
                let info = build_v1_session_info(
                    &mut self.wal,
                    &self.cfg.sessions_dir,
                    &self.cfg.workdir,
                    &self.titles,
                    summary,
                );
                encode_json_http(200, &info, ka)
            }
            ApiVer::V2 => {
                let variant = self.session_efforts.get(&summary.name).map(String::as_str);
                let info = build_v2_session_info(
                    &mut self.wal,
                    &self.cfg.sessions_dir,
                    &self.cfg.workdir,
                    &self.titles,
                    &self.sse,
                    variant,
                    summary,
                );
                encode_json_http(200, &V2DataResp { data: info }, ka)
            }
        };
        self.send_raw_http(client_id, &bytes, ka);
    }

    fn upgrade_sse(
        &mut self,
        client_id: u64,
        format: SseFormat,
        types_filter: Option<HashSet<String>>,
    ) {
        let stream_id = format!("s_{client_id}_{}", self.start_instant.elapsed().as_millis());
        let first_frame = self.sse.connect_frame(format, &stream_id);
        let hdr = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream; charset=utf-8\r\nCache-Control: no-cache, no-transform\r\nX-Accel-Buffering: no\r\nX-Content-Type-Options: nosniff\r\nConnection: keep-alive\r\n\r\n";
        if let Some(c) = self.clients.iter_mut().find(|c| c.id == client_id) {
            c.sse = Some(SseSub {
                format,
                types_filter,
                last_heartbeat: Instant::now(),
            });
            c.tx_buf.extend_from_slice(hdr.as_bytes());
            c.queue_sse(&first_frame);
            c.flush_tx();
        }
    }

    fn broadcast_sse(&mut self, ev: &EncodedEvent) {
        let ev_type = extract_event_type(&ev.v2);
        for c in &mut self.clients {
            if c.closed {
                continue;
            }
            if let Some(sub) = &c.sse {
                if let Some(filter) = &sub.types_filter
                    && !ev_type.is_empty()
                    && !filter.contains(ev_type)
                {
                    continue;
                }
                c.queue_sse(ev.frame_for(sub.format));
            }
        }
    }

    fn send_json_bytes(&mut self, client_id: u64, status: u16, json: &[u8], keep_alive: bool) {
        let ctx = self.etag_ctx.remove(&client_id);
        if status == 200
            && json.len() <= ETAG_MAX_BYTES
            && let Some(ctx) = ctx.filter(|c| is_etag_path(&c.path))
        {
            let etag = format!("W/\"{}\"", base64_url_encode(&sha256(json)));
            if ctx
                .if_none_match
                .as_deref()
                .is_some_and(|h| if_none_match_matches(h, &etag))
            {
                let conn = if keep_alive { "keep-alive" } else { "close" };
                let resp = format!(
                    "HTTP/1.1 304 Not Modified\r\nETag: {etag}\r\nCache-Control: no-cache\r\nVary: {ETAG_VARY}\r\nX-Content-Type-Options: nosniff\r\nConnection: {conn}\r\n\r\n"
                );
                self.send_raw_http(client_id, resp.as_bytes(), keep_alive);
                return;
            }
            let resp = build_http_response_with_etag(
                status,
                "application/json",
                json,
                Some(&etag),
                keep_alive,
            );
            self.send_raw_http(client_id, &resp, keep_alive);
            return;
        }
        let resp = build_http_response(status, "application/json", json, keep_alive);
        self.send_raw_http(client_id, &resp, keep_alive);
    }

    fn send_json<T: Serialize>(&mut self, client_id: u64, status: u16, body: &T, keep_alive: bool) {
        let json = json_bytes(body);
        self.send_json_bytes(client_id, status, &json, keep_alive);
    }

    fn send_no_content(&mut self, client_id: u64, keep_alive: bool) {
        self.etag_ctx.remove(&client_id);
        let conn = if keep_alive { "keep-alive" } else { "close" };
        let resp = format!("HTTP/1.1 204 No Content\r\nConnection: {conn}\r\n\r\n");
        self.send_raw_http(client_id, resp.as_bytes(), keep_alive);
    }

    /// Typed `E_UNSUPPORTED` (HTTP 501) for known OpenCode surfaces this adapter
    /// cannot serve; never a false success.
    fn send_unsupported(&mut self, client_id: u64, keep_alive: bool, message: &str, hint: &str) {
        self.etag_ctx.remove(&client_id);
        #[derive(Serialize)]
        struct ErrBody<'a> {
            error: &'a str,
            message: &'a str,
            hint: &'a str,
        }
        let json = serde_json::to_vec(&ErrBody {
            error: "E_UNSUPPORTED",
            message,
            hint,
        })
        .unwrap_or_else(|_| b"{}".to_vec());
        let resp = build_http_response(501, "application/json", &json, keep_alive);
        self.send_raw_http(client_id, &resp, keep_alive);
    }

    fn send_client_error(&mut self, client_id: u64, keep_alive: bool, status: u16, msg: &str) {
        self.etag_ctx.remove(&client_id);
        #[derive(Serialize)]
        struct ErrBody<'a> {
            error: &'a str,
            message: &'a str,
        }
        let json = serde_json::to_vec(&ErrBody {
            error: reason_phrase(status),
            message: msg,
        })
        .unwrap_or_else(|_| b"{}".to_vec());
        let resp = build_http_response(status, "application/json", &json, keep_alive);
        self.send_raw_http(client_id, &resp, keep_alive);
    }

    fn send_raw_http(&mut self, client_id: u64, bytes: &[u8], keep_alive: bool) {
        if let Some(c) = self.clients.iter_mut().find(|c| c.id == client_id) {
            c.queue_http(bytes, keep_alive);
            c.flush_tx();
        }
    }

    fn handle_pair_issue(&mut self, client_id: u64, keep_alive: bool) {
        if self.cfg.auth.issue_session().is_none() {
            self.send_client_error(
                client_id,
                keep_alive,
                400,
                "pairing requires a configured server password",
            );
            return;
        }
        let now = Instant::now();
        self.pairing_codes.retain(|_, exp| *exp > now);
        if self.pairing_codes.len() >= 64 {
            self.send_client_error(client_id, keep_alive, 503, "too many pending pairing codes");
            return;
        }
        let Some(code) = random_pair_code() else {
            self.send_client_error(
                client_id,
                keep_alive,
                500,
                "failed to generate pairing code",
            );
            return;
        };
        self.pairing_codes
            .insert(code.clone(), now + Duration::from_secs(PAIRING_TTL_SECS));
        #[derive(Serialize)]
        struct PairResp {
            code: String,
            expires_in: u64,
        }
        self.send_json(
            client_id,
            200,
            &PairResp {
                code,
                expires_in: PAIRING_TTL_SECS,
            },
            keep_alive,
        );
    }

    fn handle_pair_connect(
        &mut self,
        client_id: u64,
        keep_alive: bool,
        code: &str,
        accept_html: bool,
    ) {
        #[derive(Serialize)]
        struct PairError<'a> {
            #[serde(rename = "_tag")]
            tag: &'static str,
            message: &'a str,
        }
        let now = Instant::now();
        self.pairing_codes.retain(|_, exp| *exp > now);
        let code_ok = !code.is_empty()
            && code.len() <= 128
            && code
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'));
        if !code_ok || !self.pairing_codes.contains_key(code) {
            self.send_json(
                client_id,
                401,
                &PairError {
                    tag: "UnauthorizedError",
                    message: "Pairing link expired or already used",
                },
                keep_alive,
            );
            return;
        }
        if accept_html {
            let conn = if keep_alive { "keep-alive" } else { "close" };
            let resp = format!(
                "HTTP/1.1 302 Found\r\nLocation: /#pair={code}\r\nContent-Length: 0\r\nCache-Control: no-store\r\nConnection: {conn}\r\n\r\n"
            );
            self.send_raw_http(client_id, resp.as_bytes(), keep_alive);
            return;
        }
        let Some(token) = self.cfg.auth.issue_session() else {
            self.send_json(
                client_id,
                401,
                &PairError {
                    tag: "UnauthorizedError",
                    message: "Pairing is disabled",
                },
                keep_alive,
            );
            return;
        };
        self.pairing_codes.remove(code);
        #[derive(Serialize)]
        struct TokenResp {
            token: String,
        }
        self.send_json(client_id, 200, &TokenResp { token }, keep_alive);
    }
}

#[derive(Serialize)]
struct EmptyJson {}

#[derive(Serialize)]
struct FsEntryOut {
    path: String,
    #[serde(rename = "type")]
    kind: &'static str,
}

#[derive(Serialize)]
struct FsListOut<'a> {
    location: LocationPublicRef<'a>,
    data: Vec<FsEntryOut>,
}

fn fs_location_root(workdir: &str, req: &ParsedHttpReq) -> Result<(PathBuf, String), String> {
    let root = fs::canonicalize(workdir).map_err(|e| format!("workdir unavailable: {e}"))?;
    let Some(loc) = req
        .query
        .iter()
        .find(|(k, _)| k == "location[directory]")
        .map(|(_, v)| v.trim())
        .filter(|s| !s.is_empty())
    else {
        return Ok((root, workdir.to_string()));
    };
    let requested = Path::new(loc);
    if !requested.is_absolute() {
        return Err("location directory must be absolute".into());
    }
    let canon = fs::canonicalize(requested).map_err(|_| "location not found".to_string())?;
    if !canon.starts_with(&root) {
        return Err("location directory escapes workdir".into());
    }
    Ok((canon, loc.to_string()))
}

fn resolve_workdir_path(workdir: &Path, rel: &str) -> Result<PathBuf, String> {
    let root = fs::canonicalize(workdir).map_err(|e| format!("workdir unavailable: {e}"))?;
    let trimmed = rel.trim();
    if trimmed.is_empty() {
        return Ok(root);
    }
    let candidate = if Path::new(trimmed).is_absolute() {
        PathBuf::from(trimmed)
    } else {
        root.join(trimmed)
    };
    let canon = fs::canonicalize(&candidate).map_err(|_| "path not found".to_string())?;
    if !canon.starts_with(&root) {
        return Err("path escapes workdir".into());
    }
    Ok(canon)
}

fn list_dir_entries(workdir: &Path, rel: &str) -> Result<Vec<FsEntryOut>, String> {
    let root = fs::canonicalize(workdir).map_err(|e| format!("workdir unavailable: {e}"))?;
    let dir = resolve_workdir_path(workdir, rel)?;
    let meta = fs::metadata(&dir).map_err(|_| "path not found".to_string())?;
    if !meta.is_dir() {
        return Err("path is not a directory".into());
    }
    let base = dir
        .strip_prefix(&root)
        .map_err(|_| "path escapes workdir".to_string())?
        .to_string_lossy()
        .into_owned();
    let mut entries: Vec<FsEntryOut> = Vec::new();
    let rd = fs::read_dir(&dir).map_err(|e| format!("read dir: {e}"))?;
    for ent in rd.flatten().take(2000) {
        let name = ent.file_name().to_string_lossy().into_owned();
        let Ok(ft) = ent.file_type() else {
            continue;
        };
        let kind = if ft.is_dir() {
            "directory"
        } else if ft.is_file() {
            "file"
        } else {
            continue;
        };
        let path = if base.is_empty() {
            name
        } else {
            format!("{base}/{name}")
        };
        entries.push(FsEntryOut { path, kind });
    }
    entries.sort_by(|a, b| (a.kind != "directory", &a.path).cmp(&(b.kind != "directory", &b.path)));
    Ok(entries)
}

fn find_entries(workdir: &Path, query: &str) -> Result<Vec<FsEntryOut>, String> {
    let root = fs::canonicalize(workdir).map_err(|e| format!("workdir unavailable: {e}"))?;
    let needle = query.trim().to_lowercase();
    let mut out: Vec<FsEntryOut> = Vec::new();
    let mut stack: VecDeque<(PathBuf, String, u8)> = VecDeque::new();
    stack.push_back((root, String::new(), 0));
    let mut visited = 0usize;
    while let Some((dir, rel, depth)) = stack.pop_front() {
        let Ok(rd) = fs::read_dir(&dir) else {
            continue;
        };
        for ent in rd.flatten() {
            visited += 1;
            if visited > 2000 || out.len() >= 500 {
                return Ok(out);
            }
            let name = ent.file_name().to_string_lossy().into_owned();
            let Ok(ft) = ent.file_type() else {
                continue;
            };
            let kind = if ft.is_dir() {
                "directory"
            } else if ft.is_file() {
                "file"
            } else {
                continue;
            };
            let path = if rel.is_empty() {
                name.clone()
            } else {
                format!("{rel}/{name}")
            };
            if needle.is_empty() || path.to_lowercase().contains(&needle) {
                out.push(FsEntryOut {
                    path: path.clone(),
                    kind,
                });
            }
            if kind == "directory" && depth < 4 {
                stack.push_back((ent.path(), path, depth + 1));
            }
        }
    }
    out.sort_by(|a, b| (a.kind != "directory", &a.path).cmp(&(b.kind != "directory", &b.path)));
    Ok(out)
}

fn read_workdir_file(workdir: &Path, rel: &str) -> Result<Vec<u8>, String> {
    let path = resolve_workdir_path(workdir, rel)?;
    let meta = fs::metadata(&path).map_err(|_| "path not found".to_string())?;
    if !meta.is_file() {
        return Err("path is not a file".into());
    }
    if meta.len() > MAX_HTTP_BODY as u64 {
        return Err("file too large".into());
    }
    fs::read(&path).map_err(|e| format!("read file: {e}"))
}

fn encode_json_http<T: Serialize>(status: u16, body: &T, keep_alive: bool) -> Vec<u8> {
    let json = serde_json::to_vec(body).unwrap_or_else(|_| b"{}".to_vec());
    build_http_response(status, "application/json", &json, keep_alive)
}

fn v1_project<'a>(workdir: &'a str) -> V1ProjectInfo<'a> {
    V1ProjectInfo {
        id: PROJECT_ID,
        worktree: workdir,
        directory: workdir,
        name: project_display_name(workdir),
        sandboxes: &[],
    }
}

fn build_v1_session_info<'a>(
    wal: &mut WalCache,
    sessions_dir: &Path,
    workdir: &'a str,
    titles: &HashMap<String, String>,
    s: &McdSessionSummary,
) -> V1SessionInfo<'a> {
    let loaded = wal.load(sessions_dir, &s.name, &s.model, &s.effort);
    let now = now_ms();
    let created = if loaded.created_ms > 0 {
        loaded.created_ms
    } else {
        now
    };
    let updated = if loaded.updated_ms > 0 {
        loaded.updated_ms
    } else {
        created
    };
    let title = titles
        .get(&s.name)
        .cloned()
        .unwrap_or_else(|| s.name.clone());
    V1SessionInfo {
        id: session_name_to_id(&s.name),
        slug: s.name.clone(),
        project_id: PROJECT_ID,
        directory: workdir,
        title,
        version: OPENCODE_COMPAT_VERSION,
        time: V1SessionTime { created, updated },
    }
}

/// Finds the real variant id a model advertises for an internal effort level.
/// The catalog cached from `model.list` wins; the static spec covers models not
/// seen since startup.
fn variant_for_effort(
    model_efforts: &HashMap<String, Vec<String>>,
    model: &str,
    effort: &str,
) -> Option<String> {
    if let Some(efforts) = model_efforts.get(model) {
        return efforts
            .iter()
            .find(|v| v.eq_ignore_ascii_case(effort))
            .or_else(|| {
                efforts
                    .iter()
                    .find(|v| map_variant_to_effort(v) == Some(effort))
            })
            .cloned();
    }
    let spec = mcode_core::model_caps::model_spec(model)?;
    spec.variants
        .iter()
        .find(|v| v.eq_ignore_ascii_case(effort))
        .or_else(|| {
            spec.variants
                .iter()
                .find(|v| map_variant_to_effort(v) == Some(effort))
        })
        .map(|v| (*v).to_string())
}

fn map_variant_to_effort(variant: &str) -> Option<&'static str> {
    match variant.trim().to_ascii_lowercase().as_str() {
        "none" | "minimal" | "low" => Some("low"),
        "medium" => Some("medium"),
        "high" | "xhigh" | "max" => Some("high"),
        _ => None,
    }
}

/// Maps catalog modality names back to the shared static slices.
fn static_modalities(tokens: Option<&[String]>) -> Option<&'static [&'static str]> {
    let mut mimes: Vec<&str> = Vec::new();
    for t in tokens? {
        if t.eq_ignore_ascii_case("text") {
            mimes.push("text/plain");
        } else if t.eq_ignore_ascii_case("image") {
            mimes.push("image/png");
        } else if t.eq_ignore_ascii_case("audio") {
            mimes.push("audio/wav");
        } else if t.eq_ignore_ascii_case("video") {
            mimes.push("video/mp4");
        } else if t.eq_ignore_ascii_case("pdf") {
            mimes.push("application/pdf");
        }
    }
    if mimes.is_empty() {
        None
    } else {
        Some(mcode_core::model_caps::modalities_from_mimes(&mimes))
    }
}

fn v2_model_info<'a>(m: &'a McdModelEntry) -> V2ModelInfo<'a> {
    let id = m.id.as_str();
    let spec = mcode_core::model_caps::model_spec(id);
    let caps = mcode_core::model_caps::model_caps(id);
    // The daemon catalog is authoritative; the static spec fills fields an
    // older daemon did not send.
    let supports_reasoning = m.supports_reasoning;
    let effort_ids: Vec<&str> = if !m.efforts.is_empty() {
        m.efforts.iter().map(String::as_str).collect()
    } else if supports_reasoning {
        spec.map(|s| s.variants.to_vec()).unwrap_or_default()
    } else {
        Vec::new()
    };
    let variants: Vec<V2ModelVariant<'_>> = effort_ids
        .iter()
        .map(|v| V2ModelVariant {
            id: v,
            settings: V2ModelVariantSettings {
                reasoning_effort: v,
            },
        })
        .collect();
    let cost = if spec.is_some_and(|s| s.free) {
        vec![V2ModelCost {
            input: 0.0,
            output: 0.0,
            cache: V2ModelCostCache {
                read: 0.0,
                write: 0.0,
            },
        }]
    } else {
        Vec::new()
    };
    V2ModelInfo {
        id,
        model_id: id,
        provider_id: DEFAULT_PROVIDER_ID,
        name: spec.map_or(id, |s| s.name),
        capabilities: V2ModelCapabilities {
            tools: m
                .supports_tools
                .unwrap_or_else(|| spec.is_none_or(|s| s.supports_tools)),
            input: static_modalities(m.input.as_deref()).unwrap_or(caps.input),
            output: static_modalities(m.output.as_deref()).unwrap_or(caps.output),
            temperature: m.temperature.or_else(|| spec.and_then(|s| s.temperature)),
        },
        variants,
        time: V2ModelTime { released: 0 },
        cost,
        status: "active",
        enabled: true,
        limit: V2ModelLimit {
            context: m.context_window,
            input: m.input_limit.or_else(|| spec.and_then(|s| s.input_limit)),
            output: m.max_output,
        },
    }
}

fn build_v2_session_info<'a>(
    wal: &mut WalCache,
    sessions_dir: &Path,
    workdir: &'a str,
    titles: &HashMap<String, String>,
    sse: &SseTranslator,
    variant: Option<&str>,
    s: &'a McdSessionSummary,
) -> V2SessionInfo<'a> {
    let loaded = wal.load(sessions_dir, &s.name, &s.model, &s.effort);
    let now = now_ms();
    let created = if loaded.created_ms > 0 {
        loaded.created_ms
    } else {
        now
    };
    let updated = if loaded.updated_ms > 0 {
        loaded.updated_ms
    } else {
        created
    };
    let (provider_id, model_id) = split_model_ref(&s.model);
    let title = titles
        .get(&s.name)
        .cloned()
        .unwrap_or_else(|| s.name.clone());
    let busy = sse.is_session_busy(&s.name) || s.active;
    V2SessionInfo {
        id: session_name_to_id(&s.name),
        project_id: PROJECT_ID,
        agent: DEFAULT_AGENT_ID,
        model: ModelRefOut {
            id: model_id,
            provider_id,
            variant: variant.map(str::to_string),
        },
        cost: 0.0,
        tokens: TokenUsageOut::default(),
        time: V2SessionTime {
            created,
            updated,
            busy: busy.then_some(now),
            idle: (!busy).then_some(updated),
        },
        title,
        location: LocationPublicRef { directory: workdir },
    }
}

fn extract_event_type(sse_line: &str) -> &str {
    let key = "\"type\":\"";
    if let Some(pos) = sse_line.find(key) {
        let rest = &sse_line[pos + key.len()..];
        if let Some(end) = rest.find('"') {
            return &rest[..end];
        }
    }
    ""
}

fn project_display_name(workdir: &str) -> &str {
    Path::new(workdir)
        .file_name()
        .and_then(|s| s.to_str())
        .filter(|s| !s.is_empty())
        .unwrap_or("mcode")
}

const SKILL_ROOTS: &[&str] = &[
    ".opencode/skill",
    ".opencode/skills",
    ".claude/skills",
    ".agents/skills",
    ".mcode/skills",
];

#[derive(Default, Serialize)]
struct VcsBranchOut {
    #[serde(skip_serializing_if = "Option::is_none")]
    current: Option<String>,
    #[serde(rename = "default", skip_serializing_if = "Option::is_none")]
    default: Option<String>,
}

#[derive(Default, Serialize)]
struct VcsInfoOut {
    #[serde(skip_serializing_if = "Option::is_none")]
    provider: Option<&'static str>,
    branch: VcsBranchOut,
}

#[derive(Serialize)]
struct VcsResp<'a> {
    location: LocationPublicRef<'a>,
    data: VcsInfoOut,
}

#[derive(Serialize)]
struct SkillInfoOut {
    id: String,
    name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    description: Option<String>,
    path: String,
    content: String,
}

#[derive(Serialize)]
struct SkillListResp<'a> {
    location: LocationPublicRef<'a>,
    data: Vec<SkillInfoOut>,
}

#[derive(Serialize)]
struct EmptyListResp<'a> {
    location: LocationPublicRef<'a>,
    data: [(); 0],
}

#[derive(Serialize)]
struct WorktreeOut {
    directory: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    strategy: Option<&'static str>,
}

/// Resolve `.git` without spawning git (mcode-http cannot execve): a directory
/// or the `gitdir:` pointer file used by linked worktrees.
fn git_dir_of(workdir: &Path) -> Option<PathBuf> {
    let dot_git = workdir.join(".git");
    let meta = fs::symlink_metadata(&dot_git).ok()?;
    if meta.is_dir() {
        return Some(dot_git);
    }
    if !meta.is_file() {
        return None;
    }
    let text = fs::read_to_string(&dot_git).ok()?;
    let rest = text.trim().strip_prefix("gitdir:")?.trim();
    if rest.is_empty() {
        return None;
    }
    let p = PathBuf::from(rest);
    Some(if p.is_absolute() { p } else { workdir.join(p) })
}

fn read_git_branch(git_dir: &Path) -> VcsBranchOut {
    let head = fs::read_to_string(git_dir.join("HEAD")).unwrap_or_default();
    let current = head
        .trim()
        .strip_prefix("ref: refs/heads/")
        .map(str::to_string);
    let heads = git_head_names(git_dir);
    let default = read_remote_head(git_dir)
        .or_else(|| {
            read_git_config_default_branch(git_dir).filter(|b| heads.iter().any(|h| h == b))
        })
        .or_else(|| {
            ["main", "master"]
                .into_iter()
                .find(|b| heads.iter().any(|h| h == b))
                .map(str::to_string)
        });
    VcsBranchOut { current, default }
}

fn read_git_config(git_dir: &Path) -> String {
    fs::read_to_string(git_dir.join("config")).unwrap_or_default()
}

fn git_remote_names(git_dir: &Path) -> Vec<String> {
    let cfg = read_git_config(git_dir);
    let mut names = Vec::new();
    for line in cfg.lines() {
        let t = line.trim();
        let Some(rest) = t.strip_prefix("[remote ") else {
            continue;
        };
        let Some(name) = rest
            .strip_suffix(']')
            .map(str::trim)
            .and_then(|q| q.strip_prefix('"'))
            .and_then(|q| q.strip_suffix('"'))
        else {
            continue;
        };
        if !name.is_empty()
            && name != "."
            && name != ".."
            && !name.contains('/')
            && !name.contains('\\')
            && !names.iter().any(|n| n == name)
        {
            names.push(name.to_string());
        }
    }
    names
}

fn read_remote_head(git_dir: &Path) -> Option<String> {
    let names = git_remote_names(git_dir);
    let remote = if names.iter().any(|n| n == "origin") {
        "origin"
    } else if names.len() == 1 {
        names[0].as_str()
    } else if names.iter().any(|n| n == "upstream") {
        "upstream"
    } else {
        names.first()?.as_str()
    };
    let head = fs::read_to_string(git_dir.join("refs/remotes").join(remote).join("HEAD")).ok()?;
    let prefix = format!("ref: refs/remotes/{remote}/");
    head.trim()
        .strip_prefix(&prefix)
        .map(str::to_string)
        .filter(|s| !s.is_empty())
}

fn read_git_config_default_branch(git_dir: &Path) -> Option<String> {
    let cfg = read_git_config(git_dir);
    let mut in_init = false;
    for line in cfg.lines() {
        let t = line.trim();
        if t.starts_with('[') {
            in_init = t.eq_ignore_ascii_case("[init]");
        } else if in_init
            && let Some((k, v)) = t.split_once('=')
            && k.trim().eq_ignore_ascii_case("defaultBranch")
        {
            let v = v.trim().trim_matches('"');
            if !v.is_empty() {
                return Some(v.to_string());
            }
        }
    }
    None
}

fn git_head_names(git_dir: &Path) -> Vec<String> {
    let mut names = Vec::new();
    let mut stack = vec![(git_dir.join("refs/heads"), String::new())];
    let mut seen = 0usize;
    while let Some((dir, prefix)) = stack.pop() {
        let Ok(rd) = fs::read_dir(&dir) else {
            continue;
        };
        for ent in rd.flatten() {
            seen += 1;
            if seen > 4096 {
                break;
            }
            let Ok(ft) = ent.file_type() else {
                continue;
            };
            let Ok(name) = ent.file_name().into_string() else {
                continue;
            };
            let full = if prefix.is_empty() {
                name
            } else {
                format!("{prefix}/{name}")
            };
            if ft.is_dir() {
                stack.push((ent.path(), full));
            } else if ft.is_file() {
                names.push(full);
            }
        }
    }
    if let Ok(packed) = fs::read_to_string(git_dir.join("packed-refs")) {
        for line in packed.lines() {
            let line = line.trim();
            if line.starts_with('#') || line.starts_with('^') {
                continue;
            }
            if let Some((_, refname)) = line.split_once(' ')
                && let Some(name) = refname.trim().strip_prefix("refs/heads/")
            {
                names.push(name.to_string());
            }
        }
    }
    names.sort();
    names.dedup();
    names
}

/// Root checkout plus linked worktrees discovered from `.git/worktrees/*/gitdir`.
fn worktree_list(workdir: &Path) -> Vec<WorktreeOut> {
    let Some(git_dir) = git_dir_of(workdir) else {
        return Vec::new();
    };
    let root = fs::canonicalize(workdir).unwrap_or_else(|_| workdir.to_path_buf());
    let root_s = root.to_string_lossy().into_owned();
    let mut linked: Vec<String> = Vec::new();
    if let Ok(rd) = fs::read_dir(git_dir.join("worktrees")) {
        for ent in rd.flatten() {
            if !ent.file_type().is_ok_and(|ft| ft.is_dir()) {
                continue;
            }
            let gitdir_file = ent.path().join("gitdir");
            let meta = fs::symlink_metadata(&gitdir_file).ok();
            if !meta.is_some_and(|m| m.is_file()) {
                continue;
            }
            if let Ok(text) = fs::read_to_string(&gitdir_file)
                && let Some(dir) = Path::new(text.trim()).parent()
            {
                let dir = fs::canonicalize(dir).unwrap_or_else(|_| dir.to_path_buf());
                let s = dir.to_string_lossy().into_owned();
                if s != root_s && !linked.contains(&s) {
                    linked.push(s);
                }
            }
        }
    }
    linked.sort();
    let mut out = vec![WorktreeOut {
        directory: root_s,
        strategy: None,
    }];
    out.extend(linked.into_iter().map(|directory| WorktreeOut {
        directory,
        strategy: Some("git"),
    }));
    out
}

/// Parse optional YAML frontmatter (OpenCode `SkillFile.parse` subset): fields
/// `name` and `description`; body is the markdown after the closing delimiter.
fn parse_skill(text: &str, id: &str) -> (String, Option<String>, String) {
    let mut name = id.to_string();
    let mut description = None;
    let mut lines = text.split_inclusive('\n');
    let Some(first) = lines.next() else {
        return (name, description, String::new());
    };
    if first.trim_end_matches(['\r', '\n']) != "---" {
        return (name, description, text.to_string());
    }
    let mut rest = String::new();
    let mut closed = false;
    for line in lines {
        if !closed && line.trim_end_matches(['\r', '\n']) == "---" {
            closed = true;
            continue;
        }
        if !closed {
            let Some((k, v)) = line.split_once(':') else {
                continue;
            };
            let v = v.trim().trim_matches('"').trim_matches('\'');
            match k.trim() {
                "name" if !v.is_empty() => name = v.to_string(),
                "description" if description.is_none() => description = Some(v.to_string()),
                _ => {}
            }
        } else {
            rest.push_str(line);
        }
    }
    if !closed {
        return (name, description, text.to_string());
    }
    (name, description, rest)
}

/// Skills under the workdir (landlocked roots); global skill dirs are outside
/// mcode-http's Landlock ruleset and stay in the daemon. Symlinks are skipped.
fn list_skills(workdir: &Path) -> Vec<SkillInfoOut> {
    const MAX_SKILL_BYTES: u64 = 256 << 10;
    let mut out: Vec<SkillInfoOut> = Vec::new();
    for root in SKILL_ROOTS {
        let root_path = workdir.join(root);
        let Ok(rmeta) = fs::symlink_metadata(&root_path) else {
            continue;
        };
        if !rmeta.is_dir() {
            continue;
        }
        let Ok(rd) = fs::read_dir(&root_path) else {
            continue;
        };
        let mut dirs: Vec<PathBuf> = rd
            .flatten()
            .filter(|e| e.file_type().is_ok_and(|ft| ft.is_dir()))
            .map(|e| e.path())
            .collect();
        dirs.sort();
        for dir in dirs {
            if out.len() >= 32 {
                return out;
            }
            let file = dir.join("SKILL.md");
            let Ok(meta) = fs::symlink_metadata(&file) else {
                continue;
            };
            if !meta.is_file() || meta.len() > MAX_SKILL_BYTES {
                continue;
            }
            let Ok(text) = fs::read_to_string(&file) else {
                continue;
            };
            if text.is_empty() {
                continue;
            }
            let Some(id) = dir
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .filter(|n| !n.is_empty())
            else {
                continue;
            };
            if out.iter().any(|s| s.id == id) {
                continue;
            }
            let (name, description, content) = parse_skill(&text, &id);
            let path = fs::canonicalize(&file).unwrap_or_else(|_| file.clone());
            out.push(SkillInfoOut {
                id,
                name,
                description,
                path: path.to_string_lossy().into_owned(),
                content,
            });
        }
    }
    out
}

/// Known OpenCode 2.6.6 surfaces that `mcode-http` cannot serve over `mcd/1`:
/// answer `501 E_UNSUPPORTED` with a specific reason and an actionable hint.
fn unsupported_surface(path: &str) -> Option<(&'static str, &'static str)> {
    const RULES: &[(&str, &str, &str)] = &[
        (
            "/api/worktree",
            "creating, removing, or refreshing Git worktrees is not supported by mcode-http: its seccomp filter blocks execve, so it cannot run git",
            "GET /api/worktree lists existing worktrees; create or remove them outside mcode with git worktree.",
        ),
        (
            "/api/shell",
            "running shell commands is not supported by mcode-http: it has no shell runtime and cannot execve",
            "Use the daemon's bash tool via POST /api/session/:id/prompt; GET /api/shell lists no shells.",
        ),
        (
            "/api/pty",
            "PTY sessions are not supported by mcode-http: the daemon exposes no terminal service",
            "Run interactive terminals outside mcode; the bash tool is non-interactive.",
        ),
        (
            "/api/experimental/persistent-pty",
            "persistent PTY sessions are not supported by mcode-http: the daemon exposes no terminal service",
            "Run interactive terminals outside mcode; the bash tool is non-interactive.",
        ),
        (
            "/api/experimental/mcp/",
            "runtime MCP server management is not supported by mcode-http: MCP servers are configured statically in config.json and started per session",
            "Edit mcpServers in config.json and restart the daemon; GET /api/mcp reports live client status.",
        ),
        (
            "/api/mcp",
            "MCP resource catalogs are not supported by mcode-http: MCP tools stay inside the daemon",
            "Use GET /api/mcp for configured server status.",
        ),
        (
            "/api/experimental/client-mcp",
            "the client MCP socket endpoint is not supported by mcode-http: it has no MCP client transport",
            "MCP servers are consumed by the daemon, not by mcode-http; see GET /api/mcp.",
        ),
        (
            "/api/experimental/job",
            "cancelling background jobs is not supported by mcode-http: turns run inline inside their session",
            "Cancel a running turn with POST /api/session/:id/abort; GET /api/experimental/job is always empty.",
        ),
        (
            "/api/experimental/automation",
            "automation scheduling is not supported by mcode-http: mcode has no scheduler",
            "Run recurring work externally; sessions can be driven through POST /api/session/:id/prompt.",
        ),
        (
            "/api/credential",
            "credential storage and activation are not supported by mcode-http",
            "Provider API keys live in config.json providers[].api_key or api_key_env.",
        ),
        (
            "/api/integration/",
            "integration OAuth flows are not supported by mcode-http: there is no OAuth connection store",
            "Configure API keys in config.json; GET /api/integration reports the static provider entry.",
        ),
        (
            "/api/project/",
            "updating project metadata (name, icon, commands) is not supported by mcode-http",
            "GET /api/project reports the project derived from --workdir; edit files outside mcode.",
        ),
        (
            "/api/form",
            "creating or answering forms is not supported by mcode-http: mcode never emits forms",
            "Answer permission prompts with POST /api/session/:id/permission/:requestID/reply; GET /api/form is an empty list.",
        ),
        (
            "/api/experimental/migration",
            "session import/migration is not supported by mcode-http",
            "Sessions live in the daemon WAL; use mcode-cli migrate for Clarkode WAL migration.",
        ),
        (
            "/api/experimental/usage",
            "usage limit reporting is not supported by mcode-http",
            "Use GET /api/session/:id/message for per-turn token usage.",
        ),
        (
            "/api/experimental/session/",
            "experimental session features (asset, export, import, stats, skill) are not supported by mcode-http",
            "Use GET /api/session/:id/message or /api/session/:id/context for transcript data.",
        ),
        (
            "/api/experimental/integration",
            "experimental integration endpoints are not supported by mcode-http",
            "Configure providers in config.json; GET /api/integration reports the static provider entry.",
        ),
        (
            "/api/rpc/",
            "OpenCode plugin RPC endpoints are not supported by mcode-http: it serves no plugin runtime",
            "See docs/opencode-compat.md for the supported matrix.",
        ),
        (
            "/api/plugin",
            "server plugin management (GUI, check, update) is not supported by mcode-http: it loads no OpenCode server plugins",
            "Daemon tool plugins are configured in config.json; GET /api/plugin is an empty list.",
        ),
        (
            "/api/debug",
            "debug heap dumps are not supported by mcode-http",
            "Diagnose with GET /api/info, GET /api/mcp, and mcode-cli doctor.",
        ),
        (
            "/api/vcs",
            "vcs status, diff, branch, and init are not supported by mcode-http: its seccomp filter blocks execve, so it cannot run git",
            "GET /api/vcs reports the current and default branch; inspect diffs outside mcode.",
        ),
        (
            "/api/websearch",
            "web search is not supported by mcode-http: the daemon has no search provider",
            "Enable a search or fetch MCP server in config.json if needed.",
        ),
        (
            "/api/skill",
            "loading individual skill files is not supported by mcode-http",
            "GET /api/skill lists discovered workdir skills with their full content.",
        ),
        (
            "/api/reference",
            "reference management is not supported by mcode-http: mcode has no project reference config",
            "GET /api/reference is an empty list.",
        ),
        (
            "/api/permission/saved",
            "managing saved permissions is not supported by mcode-http",
            "Permission rules come from config.json permissions; answer prompts via POST /api/session/:id/permission/:requestID/reply.",
        ),
        (
            "/api/config/shell",
            "shell configuration is not supported by mcode-http: it exposes no shell runtime and reads no shell config",
            "Use the daemon's bash tool through POST /api/session/:id/prompt.",
        ),
        (
            "/api/experimental/artifacts",
            "artifact storage is not supported by mcode-http",
            "Session outputs live in the daemon WAL and media store.",
        ),
        (
            "/api/experimental/blob",
            "blob storage is not supported by mcode-http",
            "Attachments flow through POST /api/session/:id/prompt.",
        ),
        (
            "/api/experimental/browser",
            "browser automation is not supported by mcode-http",
            "No headless browser is available in mcode.",
        ),
        (
            "/api/experimental/config",
            "experimental config APIs are not supported by mcode-http",
            "Use GET /api/config and GET /api/location.",
        ),
        (
            "/api/experimental/fs",
            "experimental filesystem APIs are not supported by mcode-http",
            "Use GET /api/fs/list, GET /api/fs/find, and GET /api/fs/read/*.",
        ),
        (
            "/api/experimental/generate",
            "image, video, speech, and text generation are not supported by mcode-http",
            "mcode-daemon only serves chat completions.",
        ),
        (
            "/api/experimental/location",
            "scratch locations are not supported by mcode-http",
            "mcode runs in a single workdir (--workdir); GET /api/location reports it.",
        ),
        (
            "/api/experimental/machine",
            "machine-level APIs are not supported by mcode-http",
            "mcode-http is confined to its workdir and state directory.",
        ),
        (
            "/api/experimental/media",
            "experimental media endpoints are not supported by mcode-http",
            "Attachments are ingested through POST /api/session/:id/prompt.",
        ),
        (
            "/api/experimental/push",
            "push notification registration is not supported by mcode-http: there is no push service",
            "GET /api/experimental/push is a static empty view; no device can be registered.",
        ),
        (
            "/api/experimental/secret",
            "secret storage is not supported by mcode-http",
            "Provider keys live in config.json providers[].api_key or api_key_env.",
        ),
        (
            "/api/experimental/skill",
            "experimental skill endpoints are not supported by mcode-http",
            "GET /api/skill lists discovered workdir skills.",
        ),
        (
            "/api/experimental/space",
            "workspace spaces are not supported by mcode-http",
            "mcode serves a single workdir.",
        ),
        (
            "/api/experimental/voice",
            "voice and transcription endpoints are not supported by mcode-http: there is no STT/TTS backend",
            "GET /api/experimental/voice/models reports no models.",
        ),
    ];
    RULES
        .iter()
        .find(|(prefix, _, _)| path.starts_with(prefix))
        .map(|&(_, message, hint)| (message, hint))
}

fn map_mcd_error_status(code: &str) -> u16 {
    match code {
        "E_NOT_FOUND" => 404,
        "E_BAD_REQUEST" => 400,
        "E_PERMISSION_DENIED" => 403,
        "E_BUSY" => 409,
        "E_TIMEOUT" => 504,
        "E_UNSUPPORTED" => 501,
        _ => 500,
    }
}

fn reason_phrase(status: u16) -> &'static str {
    match status {
        200 => "OK",
        204 => "No Content",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        409 => "Conflict",
        413 => "Payload Too Large",
        429 => "Too Many Requests",
        431 => "Request Header Fields Too Large",
        500 => "Internal Server Error",
        501 => "Not Implemented",
        502 => "Bad Gateway",
        503 => "Service Unavailable",
        504 => "Gateway Timeout",
        _ => "Error",
    }
}

fn build_http_response(status: u16, content_type: &str, body: &[u8], keep_alive: bool) -> Vec<u8> {
    build_http_response_with_etag(status, content_type, body, None, keep_alive)
}

fn build_http_response_with_etag(
    status: u16,
    content_type: &str,
    body: &[u8],
    etag: Option<&str>,
    keep_alive: bool,
) -> Vec<u8> {
    let reason = reason_phrase(status);
    let conn = if keep_alive { "keep-alive" } else { "close" };
    let cache = match etag {
        Some(tag) => format!("ETag: {tag}\r\nCache-Control: no-cache\r\nVary: {ETAG_VARY}\r\n"),
        None => "Cache-Control: no-store\r\n".to_string(),
    };
    let head = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\n{cache}X-Content-Type-Options: nosniff\r\nConnection: {conn}\r\n\r\n",
        body.len()
    );
    let mut out = Vec::with_capacity(head.len() + body.len());
    out.extend_from_slice(head.as_bytes());
    out.extend_from_slice(body);
    out
}

fn json_bytes<T: Serialize>(body: &T) -> Vec<u8> {
    serde_json::to_vec(body).unwrap_or_else(|_| b"{}".to_vec())
}

/// OpenCode 2.6.6 catalog GETs that carry weak `ETag`/`304` (mirrors `middleware/etag.ts`).
fn is_etag_path(path: &str) -> bool {
    matches!(
        path,
        "/api/config"
            | "/api/config/shell"
            | "/api/model"
            | "/api/provider"
            | "/api/agent"
            | "/api/skill"
            | "/api/project"
            | "/api/location"
    )
}

fn strip_weak_etag(tag: &str) -> &str {
    let trimmed = tag.trim();
    if trimmed.len() >= 2 && (trimmed.starts_with("W/") || trimmed.starts_with("w/")) {
        &trimmed[2..]
    } else {
        trimmed
    }
}

/// RFC 9110 weak comparison for `If-None-Match` (list, `W/` prefixes, `*`).
fn if_none_match_matches(header: &str, etag: &str) -> bool {
    let trimmed = header.trim();
    if trimmed == "*" {
        return true;
    }
    let target = strip_weak_etag(etag);
    let mut matched = false;
    let bytes = trimmed.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        while i < bytes.len() && matches!(bytes[i], b' ' | b'\t' | b',') {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }
        if (bytes[i] == b'W' || bytes[i] == b'w') && i + 1 < bytes.len() && bytes[i + 1] == b'/' {
            i += 2;
        }
        if i >= bytes.len() || bytes[i] != b'"' {
            return false;
        }
        let Some(close_rel) = trimmed[i + 1..].find('"') else {
            return false;
        };
        let close = i + 1 + close_rel;
        if &trimmed[i..=close] == target {
            matched = true;
        }
        i = close + 1;
        while i < bytes.len() && matches!(bytes[i], b' ' | b'\t') {
            i += 1;
        }
        if i < bytes.len() {
            if bytes[i] != b',' {
                return false;
            }
            i += 1;
        }
    }
    matched
}

fn http_too_many_requests(retry_after_s: u64, keep_alive: bool) -> Vec<u8> {
    let body = br#"{"error":"Too Many Requests","message":"rate limit exceeded"}"#;
    let conn = if keep_alive { "keep-alive" } else { "close" };
    let head = format!(
        "HTTP/1.1 429 Too Many Requests\r\nContent-Type: application/json\r\nContent-Length: {}\r\nRetry-After: {retry_after_s}\r\nCache-Control: no-store\r\nX-Content-Type-Options: nosniff\r\nConnection: {conn}\r\n\r\n",
        body.len()
    );
    let mut out = Vec::with_capacity(head.len() + body.len());
    out.extend_from_slice(head.as_bytes());
    out.extend_from_slice(body);
    out
}

const PAIRING_TTL_SECS: u64 = 300;

fn random_pair_code() -> Option<String> {
    let mut buf = [0u8; 16];
    let mut off = 0usize;
    while off < buf.len() {
        // SAFETY: valid writable buffer slice passed to getrandom(2).
        let n = unsafe {
            libc::getrandom(
                buf[off..].as_mut_ptr().cast::<libc::c_void>(),
                buf.len() - off,
                0,
            )
        };
        if n < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return None;
        }
        if n == 0 {
            return None;
        }
        off += n as usize;
    }
    Some(base64_url_encode(&buf))
}

fn http_unauthorized(send_challenge: bool, keep_alive: bool) -> Vec<u8> {
    let body = br#"{"_tag":"UnauthorizedError","message":"Authentication required"}"#;
    let conn = if keep_alive { "keep-alive" } else { "close" };
    let www = if send_challenge {
        "WWW-Authenticate: Basic realm=\"Secure Area\"\r\n"
    } else {
        ""
    };
    let head = format!(
        "HTTP/1.1 401 Unauthorized\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{www}Cache-Control: no-store\r\nX-Content-Type-Options: nosniff\r\nConnection: {conn}\r\n\r\n",
        body.len()
    );
    let mut out = Vec::with_capacity(head.len() + body.len());
    out.extend_from_slice(head.as_bytes());
    out.extend_from_slice(body);
    out
}

#[derive(Deserialize)]
struct PairIssueResp {
    code: String,
    expires_in: u64,
}

fn run_pair(cfg: &Config) -> Result<(), String> {
    let Some(auth) = cfg.auth.basic_header() else {
        return Err("pairing requires MCODE_HTTP_PASSWORD or MCODE_HTTP_PASSWORD_FILE".into());
    };
    let base = match std::env::var("MCODE_HTTP_URL")
        .ok()
        .map(|v| v.trim().trim_end_matches('/').to_string())
        .filter(|v| !v.is_empty())
    {
        Some(url) => url,
        None if cfg.bind.ip().is_unspecified() => {
            return Err(
                "MCODE_HTTP_URL is required with --pair when binding an unspecified address".into(),
            );
        }
        None => format!("http://{}", cfg.bind),
    };
    let connect = if cfg.bind.ip().is_unspecified() {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), cfg.bind.port())
    } else {
        cfg.bind
    };
    let mut stream = TcpStream::connect_timeout(&connect, Duration::from_secs(5))
        .map_err(|e| format!("connect {}: {e}", cfg.bind))?;
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .map_err(|e| format!("read timeout: {e}"))?;
    let host = cfg.bind.to_string();
    let req = format!(
        "POST /api/pair HTTP/1.1\r\nHost: {host}\r\nAuthorization: {auth}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    );
    stream
        .write_all(req.as_bytes())
        .map_err(|e| format!("write POST /api/pair: {e}"))?;
    stream.flush().map_err(|e| format!("flush: {e}"))?;
    let mut raw = Vec::new();
    stream
        .read_to_end(&mut raw)
        .map_err(|e| format!("read /api/pair: {e}"))?;
    let text = String::from_utf8_lossy(&raw);
    let (head, body) = text
        .split_once("\r\n\r\n")
        .ok_or_else(|| "invalid HTTP response from /api/pair".to_string())?;
    let status = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(0);
    if status != 200 {
        return Err(format!(
            "POST /api/pair failed: HTTP {status}: {}",
            body.trim()
        ));
    }
    let parsed: PairIssueResp =
        serde_json::from_str(body).map_err(|e| format!("invalid /api/pair JSON: {e}"))?;
    let link = format!("{base}/auth/connect/{}", parsed.code);
    println!(
        "Link de emparejamiento (un solo uso, caduca en {} s):",
        parsed.expires_in
    );
    println!("{link}");
    match qrcode::QrCode::new(link.as_bytes()) {
        Ok(qr) => {
            let rendered = qr
                .render::<qrcode::render::unicode::Dense1x2>()
                .quiet_zone(true)
                .build();
            println!("{rendered}");
        }
        Err(e) => eprintln!("No se pudo renderizar el QR: {e}"),
    }
    Ok(())
}

fn run_main() -> Result<(), String> {
    install_signal_handlers();
    let mut cfg = load_config()?;
    if cfg.pair_only {
        return run_pair(&cfg);
    }
    ensure_sessions_dir(&cfg.sessions_dir);
    ensure_private_dir(&cfg.media_dir);
    ensure_private_dir(&cfg.titles_dir);
    let listener = TcpListener::bind(cfg.bind).map_err(|e| format!("bind {}: {e}", cfg.bind))?;
    if let Ok(actual) = listener.local_addr() {
        cfg.bind = actual;
    }
    listener
        .set_nonblocking(true)
        .map_err(|e| format!("set_nonblocking listener: {e}"))?;
    self_confine(
        &cfg.sessions_dir,
        &cfg.media_dir,
        &cfg.titles_dir,
        Path::new(&cfg.workdir),
    )?;
    let mut server = HttpServer::new(cfg, listener);
    server.run();
    Ok(())
}

fn main() -> ExitCode {
    match run_main() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("mcode-http: {e}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn titles_persist_roundtrip_and_remove() {
        let dir = std::env::temp_dir().join(format!(
            "mcode-http-titles-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&dir).unwrap();
        store_title(&dir, "alpha", "Título 1").unwrap();
        store_title(&dir, "beta", "Título 2").unwrap();
        store_title(&dir, "alpha", "Título 1b").unwrap();
        let loaded = load_titles(&dir);
        assert_eq!(loaded.get("alpha").map(String::as_str), Some("Título 1b"));
        assert_eq!(loaded.get("beta").map(String::as_str), Some("Título 2"));
        remove_title(&dir, "alpha");
        let loaded = load_titles(&dir);
        assert!(!loaded.contains_key("alpha"));
        assert_eq!(loaded.get("beta").map(String::as_str), Some("Título 2"));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn http_parser_handles_query_headers_and_body() {
        let raw = b"POST /api/session/ses_demo/prompt?auth_token=abc%3D%3D HTTP/1.1\r\nHost: 127.0.0.1:4096\r\nContent-Length: 14\r\n\r\n{\"text\":\"hi!\"}";
        match try_parse_http(raw) {
            ParseState::Complete(req) => {
                assert_eq!(req.method, "POST");
                assert_eq!(req.path, "/api/session/ses_demo/prompt");
                assert_eq!(req.query, vec![("auth_token".into(), "abc==".into())]);
                assert_eq!(req.body, br#"{"text":"hi!"}"#);
                assert!(req.keep_alive);
            }
            _ => panic!("expected complete request"),
        }
    }

    #[test]
    fn if_none_match_handles_weak_lists_and_wildcard() {
        let etag = "W/\"abc123\"";
        assert!(if_none_match_matches("*", etag));
        assert!(if_none_match_matches("W/\"abc123\"", etag));
        assert!(if_none_match_matches("\"abc123\"", etag));
        assert!(if_none_match_matches("\"zzz\", w/\"abc123\"", etag));
        assert!(!if_none_match_matches("\"zzz\"", etag));
        assert!(!if_none_match_matches("", etag));
        assert!(!if_none_match_matches("abc123", etag));
        assert!(!if_none_match_matches("\"abc123\" garbage", etag));
        assert!(is_etag_path("/api/location"));
        assert!(!is_etag_path("/api/info"));
    }

    #[test]
    fn rate_limiter_slides_per_ip_and_reports_retry_after() {
        let t0 = Instant::now();
        let mut rl = RateLimiter::new(2, Duration::from_secs(60));
        let a = IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1));
        let b = IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2));
        assert!(rl.check(a, t0).is_ok());
        assert!(rl.check(a, t0 + Duration::from_secs(10)).is_ok());
        let retry = rl.check(a, t0 + Duration::from_secs(20)).unwrap_err();
        assert_eq!(retry, 40);
        assert!(rl.check(b, t0 + Duration::from_secs(20)).is_ok());
        assert!(rl.check(a, t0 + Duration::from_secs(60)).is_ok());
        assert!(rl.check(a, t0 + Duration::from_secs(61)).is_err());
        assert!(rl.check(a, t0 + Duration::from_secs(71)).is_ok());
    }

    #[test]
    fn self_confine_allows_sessions_wal_and_blocks_auth_file() {
        use std::os::unix::net::UnixListener;
        use std::time::{SystemTime, UNIX_EPOCH};

        let now_ns = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let state_dir = std::env::temp_dir().join(format!("mcode-http-confine-{now_ns}"));
        let sessions_dir = state_dir.join("sessions");
        let media_dir = state_dir.join("media");
        let titles_dir = state_dir.join("titles");
        let sdir = sessions_dir.join("demo");
        fs::create_dir_all(&sdir).unwrap();
        fs::create_dir_all(&media_dir).unwrap();
        fs::create_dir_all(&titles_dir).unwrap();
        let auth_file = state_dir.join("auth");
        let wal_file = sdir.join("events.wal");
        let media_file = media_dir.join("7.bin");
        fs::write(&auth_file, b"secret-key").unwrap();
        fs::write(&wal_file, b"wal-bytes").unwrap();
        fs::write(&media_file, b"png-bytes").unwrap();

        let sock_path = state_dir.join("ctl.sock");
        let _listener = UnixListener::bind(&sock_path).unwrap();

        // Run confinement in a forked child so parent test runner threads remain unconfined.
        // SAFETY: `fork` in single-process test child verifying kernel confinement before exiting.
        let pid = unsafe { libc::fork() };
        assert!(pid >= 0, "fork failed");
        if pid == 0 {
            fn exit_child(code: i32) -> ! {
                // SAFETY: only reachable in the fork child; `_exit` is async-signal-safe and never returns.
                unsafe { libc::_exit(code) }
            }
            let workdir = state_dir.join("work");
            if self_confine(&sessions_dir, &media_dir, &titles_dir, &workdir).is_err() {
                exit_child(2);
            }
            if store_title(&titles_dir, "demo", "Persisted").is_err() {
                exit_child(8);
            }
            if fs::write(sessions_dir.join("escape"), b"x").is_ok() {
                exit_child(9);
            }
            if fs::read(&wal_file).ok().as_deref() != Some(b"wal-bytes".as_slice()) {
                exit_child(3);
            }
            if fs::read(&media_file).ok().as_deref() != Some(b"png-bytes".as_slice()) {
                exit_child(7);
            }
            if fs::read(&auth_file).is_ok() {
                exit_child(4);
            }
            if std::os::unix::net::UnixStream::connect(&sock_path).is_err() {
                exit_child(5);
            }
            let exec_res = std::process::Command::new("/bin/true").status();
            if exec_res.is_ok() {
                exit_child(6);
            }
            exit_child(0);
        }
        let mut status = 0i32;
        // SAFETY: wait on child pid created above.
        unsafe { libc::waitpid(pid, &mut status, 0) };
        let _ = fs::remove_dir_all(&state_dir);
        assert!(libc::WIFEXITED(status), "child terminated abnormally");
        assert_eq!(libc::WEXITSTATUS(status), 0, "confinement assertion failed");
    }
}
