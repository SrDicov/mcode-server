//! `mcode-shot`: ephemeral screenshot helper for Wayland (`grim`) and X11 (`scrot`).
//!
//! Checks `WAYLAND_DISPLAY` / `DISPLAY` before spawning anything, confines the
//! capture child with a minimal Landlock ruleset (read/execute root, write only
//! the temp dir for `scrot`), optionally joins a cgroup v2 sub-tree capped at
//! 50 MiB, validates the PNG magic, then delivers the image either to stdout or
//! as a sealed `memfd` over `SCM_RIGHTS` (`--send-fd N`).

use std::ffi::{CString, OsStr, OsString};
use std::fs;
use std::io::{self, Read, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::io::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitCode, ExitStatus, Stdio};
use std::time::{Duration, Instant};

const EXIT_USAGE: u8 = 2;
const EXIT_UNSUPPORTED: u8 = 3;
const EXIT_FAILURE: u8 = 4;
const MAX_SHOT_BYTES: usize = 16 * 1024 * 1024;
const CGROUP_MEMORY_MAX: u64 = 50 * 1024 * 1024;
const CAPTURE_TIMEOUT: Duration = Duration::from_secs(30);
const POLL_INTERVAL: Duration = Duration::from_millis(10);
const PNG_MAGIC: &[u8] = b"\x89PNG\r\n\x1a\n";

const SYS_LANDLOCK_CREATE_RULESET: libc::c_long = 444;
const SYS_LANDLOCK_ADD_RULE: libc::c_long = 445;
const SYS_LANDLOCK_RESTRICT_SELF: libc::c_long = 446;
const LANDLOCK_CREATE_RULESET_VERSION: u32 = 1;
const LANDLOCK_RULE_PATH_BENEATH: u32 = 1;

const LL_EXECUTE: u64 = 1 << 0;
const LL_WRITE_FILE: u64 = 1 << 1;
const LL_READ_FILE: u64 = 1 << 2;
const LL_READ_DIR: u64 = 1 << 3;
const LL_REMOVE_DIR: u64 = 1 << 4;
const LL_REMOVE_FILE: u64 = 1 << 5;
const LL_MAKE_CHAR: u64 = 1 << 6;
const LL_MAKE_DIR: u64 = 1 << 7;
const LL_MAKE_REG: u64 = 1 << 8;
const LL_MAKE_SOCK: u64 = 1 << 9;
const LL_MAKE_FIFO: u64 = 1 << 10;
const LL_MAKE_BLOCK: u64 = 1 << 11;
const LL_MAKE_SYM: u64 = 1 << 12;
const LL_REFER: u64 = 1 << 13;
const LL_TRUNCATE: u64 = 1 << 14;

const LL_V1_ALL: u64 = LL_EXECUTE
    | LL_WRITE_FILE
    | LL_READ_FILE
    | LL_READ_DIR
    | LL_REMOVE_DIR
    | LL_REMOVE_FILE
    | LL_MAKE_CHAR
    | LL_MAKE_DIR
    | LL_MAKE_REG
    | LL_MAKE_SOCK
    | LL_MAKE_FIFO
    | LL_MAKE_BLOCK
    | LL_MAKE_SYM;

const LL_RO: u64 = LL_EXECUTE | LL_READ_FILE | LL_READ_DIR;
const LL_TMP_WRITE: u64 = LL_WRITE_FILE | LL_READ_FILE | LL_REMOVE_FILE | LL_MAKE_REG | LL_TRUNCATE;

#[repr(C)]
struct RulesetAttr {
    handled_access_fs: u64,
}

#[repr(C, packed)]
struct PathBeneathAttr {
    allowed_access: u64,
    parent_fd: i32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Backend {
    Grim,
    Scrot,
}

impl Backend {
    fn tool(self) -> &'static str {
        match self {
            Backend::Grim => "grim",
            Backend::Scrot => "scrot",
        }
    }

    fn install_hint(self) -> &'static str {
        match self {
            Backend::Grim => "grim (Wayland screenshot tool)",
            Backend::Scrot => "scrot (X11 screenshot tool)",
        }
    }
}

struct ShotError {
    code: &'static str,
    msg: String,
    exit: u8,
}

impl ShotError {
    fn unsupported(msg: impl Into<String>) -> Self {
        Self {
            code: "E_UNSUPPORTED",
            msg: msg.into(),
            exit: EXIT_UNSUPPORTED,
        }
    }

    fn usage(msg: impl Into<String>) -> Self {
        Self {
            code: "E_USAGE",
            msg: msg.into(),
            exit: EXIT_USAGE,
        }
    }

    fn failure(msg: impl Into<String>) -> Self {
        Self {
            code: "E_FAILED",
            msg: msg.into(),
            exit: EXIT_FAILURE,
        }
    }
}

fn non_empty_env(name: &str) -> Option<OsString> {
    std::env::var_os(name).filter(|v| !v.is_empty())
}

fn pick_backend(wayland: Option<&OsStr>, x11: Option<&OsStr>) -> Result<Backend, ShotError> {
    if wayland.is_some_and(|v| !v.is_empty()) {
        Ok(Backend::Grim)
    } else if x11.is_some_and(|v| !v.is_empty()) {
        Ok(Backend::Scrot)
    } else {
        Err(ShotError::unsupported(
            "no display server available (set WAYLAND_DISPLAY or DISPLAY)",
        ))
    }
}

fn resolve_tool(tool: &str, path_var: Option<&OsStr>) -> Option<PathBuf> {
    let raw = path_var?;
    for dir in std::env::split_paths(raw) {
        if dir.as_os_str().is_empty() {
            continue;
        }
        let candidate = dir.join(tool);
        if let Ok(md) = fs::metadata(&candidate)
            && md.is_file()
            && (md.permissions().mode() & 0o111) != 0
        {
            return Some(candidate);
        }
    }
    None
}

fn landlock_abi() -> u8 {
    // SAFETY: query-only Landlock ruleset version syscall.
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

fn add_landlock_rule(
    rs_fd: RawFd,
    path: &Path,
    mut access: u64,
    handled_fs: u64,
) -> Result<(), String> {
    let cpath = CString::new(path.as_os_str().as_bytes())
        .map_err(|_| format!("path contains NUL: {}", path.display()))?;
    // SAFETY: `cpath` is NUL-terminated; `O_PATH | O_CLOEXEC` only opens a handle.
    let pfd = unsafe { libc::open(cpath.as_ptr(), libc::O_PATH | libc::O_CLOEXEC) };
    if pfd < 0 {
        return Err(format!(
            "open({}) failed: {}",
            path.display(),
            io::Error::last_os_error()
        ));
    }
    // SAFETY: zeroed stat struct filled by `fstat` on an open descriptor.
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: valid open descriptor and stat pointer.
    if unsafe { libc::fstat(pfd, &raw mut st) } != 0 {
        // SAFETY: close once.
        unsafe { libc::close(pfd) };
        return Err(format!("fstat({}) failed", path.display()));
    }
    let is_dir = (st.st_mode & libc::S_IFMT) == libc::S_IFDIR;
    if !is_dir {
        access &= LL_EXECUTE | LL_WRITE_FILE | LL_READ_FILE | LL_TRUNCATE;
    }
    access &= handled_fs;
    let res = if access == 0 {
        Ok(())
    } else {
        let rule = PathBeneathAttr {
            allowed_access: access,
            parent_fd: pfd,
        };
        // SAFETY: valid ruleset fd, rule type and packed `PathBeneathAttr`, flags=0.
        if unsafe {
            libc::syscall(
                SYS_LANDLOCK_ADD_RULE,
                rs_fd,
                LANDLOCK_RULE_PATH_BENEATH,
                &raw const rule,
                0usize,
            )
        } != 0
        {
            Err(format!(
                "landlock_add_rule({}) failed: {}",
                path.display(),
                io::Error::last_os_error()
            ))
        } else {
            Ok(())
        }
    };
    // SAFETY: close the O_PATH descriptor once.
    unsafe { libc::close(pfd) };
    res
}

/// Builds a Landlock ruleset fd before `fork()`: whole fs read/execute, optional
/// writable temp directory for `scrot`, and `/dev/null` writable.
fn prepare_landlock(writable_dir: Option<&Path>) -> Result<OwnedFd, ShotError> {
    let abi = landlock_abi();
    if abi < 1 {
        return Err(ShotError::unsupported(
            "kernel Landlock unavailable; refusing to spawn unconfined capture child",
        ));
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
    // SAFETY: `attr` matches the ABI v1 ruleset struct (`size_of::<u64>()`).
    let rs = unsafe {
        libc::syscall(
            SYS_LANDLOCK_CREATE_RULESET,
            &raw const attr,
            std::mem::size_of::<u64>(),
            0u32,
        )
    };
    if rs < 0 {
        return Err(ShotError::failure(format!(
            "landlock_create_ruleset failed: {}",
            io::Error::last_os_error()
        )));
    }
    // SAFETY: freshly created ruleset descriptor.
    let rs_fd = unsafe { OwnedFd::from_raw_fd(rs as RawFd) };
    add_landlock_rule(rs_fd.as_raw_fd(), Path::new("/"), LL_RO, handled)
        .map_err(ShotError::failure)?;
    add_landlock_rule(
        rs_fd.as_raw_fd(),
        Path::new("/dev/null"),
        LL_WRITE_FILE,
        handled,
    )
    .map_err(ShotError::failure)?;
    if let Some(dir) = writable_dir {
        add_landlock_rule(rs_fd.as_raw_fd(), dir, LL_TMP_WRITE, handled)
            .map_err(ShotError::failure)?;
    }
    // Keep the fd out of the exec'd image.
    // SAFETY: valid descriptor; `F_SETFD` with `FD_CLOEXEC`.
    unsafe {
        libc::fcntl(rs_fd.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC);
    }
    Ok(rs_fd)
}

struct CgroupGuard {
    dir: PathBuf,
}

impl CgroupGuard {
    fn try_create() -> Option<Self> {
        let txt = fs::read_to_string("/proc/self/cgroup").ok()?;
        let rel = txt.lines().find_map(|l| l.strip_prefix("0::"))?.trim();
        let rel_clean = rel.trim_start_matches('/');
        let base = if rel_clean.is_empty() {
            PathBuf::from("/sys/fs/cgroup")
        } else {
            PathBuf::from("/sys/fs/cgroup").join(rel_clean)
        };
        // Only attempt when the current cgroup directory is writable (delegated).
        if fs::metadata(&base).is_err() {
            return None;
        }
        let dir = base.join(format!("mcode-shot-{}", std::process::id()));
        fs::create_dir(&dir).ok()?;
        if fs::write(dir.join("memory.max"), CGROUP_MEMORY_MAX.to_string()).is_err() {
            let _ = fs::remove_dir(&dir);
            return None;
        }
        // Best-effort relative memory cap; absent file is harmless on older kernels.
        let _ = fs::write(dir.join("memory.swap.max"), "0");
        Some(Self { dir })
    }

    fn attach(&self, pid: u32) -> bool {
        fs::write(self.dir.join("cgroup.procs"), pid.to_string()).is_ok()
    }

    fn peak_bytes(&self) -> Option<u64> {
        fs::read_to_string(self.dir.join("memory.peak"))
            .ok()
            .and_then(|s| s.trim().parse::<u64>().ok())
    }

    fn current_bytes(&self) -> Option<u64> {
        fs::read_to_string(self.dir.join("memory.current"))
            .ok()
            .and_then(|s| s.trim().parse::<u64>().ok())
    }

    fn procs_empty(&self) -> bool {
        fs::read_to_string(self.dir.join("cgroup.procs")).is_ok_and(|s| s.trim().is_empty())
    }

    fn cleanup_verified(&self) -> bool {
        fs::remove_dir(&self.dir).is_ok() || !self.dir.exists()
    }
}

impl Drop for CgroupGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir(&self.dir);
    }
}

struct TempDirGuard(PathBuf);

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn make_private_dir() -> Result<PathBuf, ShotError> {
    let mut tmpl = std::env::temp_dir().as_os_str().as_bytes().to_vec();
    tmpl.extend_from_slice(b"/mcode-shot-XXXXXX\0");
    // SAFETY: `tmpl` is a mutable NUL-terminated template for `mkdtemp` (mode 0700).
    let ptr = unsafe { libc::mkdtemp(tmpl.as_mut_ptr().cast::<libc::c_char>()) };
    if ptr.is_null() {
        return Err(ShotError::failure(format!(
            "mkdtemp failed: {}",
            io::Error::last_os_error()
        )));
    }
    tmpl.pop();
    Ok(PathBuf::from(OsStr::from_bytes(&tmpl)))
}

fn read_capped(mut reader: impl Read, limit: usize) -> io::Result<Vec<u8>> {
    let mut out = Vec::new();
    reader
        .by_ref()
        .take(limit as u64 + 1)
        .read_to_end(&mut out)?;
    if out.len() > limit {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("capture output exceeds {limit} bytes"),
        ));
    }
    Ok(out)
}

fn kill_group(child: &mut Child) {
    let pgid = child.id() as i32;
    // SAFETY: child was spawned with `process_group(0)`, so `-pgid` is its group.
    unsafe {
        libc::kill(-pgid, libc::SIGKILL);
    }
    let _ = child.kill();
}

fn wait_child(child: &mut Child) -> Result<ExitStatus, ShotError> {
    let deadline = Instant::now() + CAPTURE_TIMEOUT;
    loop {
        match child.try_wait() {
            Ok(Some(st)) => return Ok(st),
            Ok(None) => {
                if Instant::now() >= deadline {
                    kill_group(child);
                    let _ = child.wait();
                    return Err(ShotError::failure(format!(
                        "capture tool timed out after {}s",
                        CAPTURE_TIMEOUT.as_secs()
                    )));
                }
                std::thread::sleep(POLL_INTERVAL);
            }
            Err(e) => {
                kill_group(child);
                let _ = child.wait();
                return Err(ShotError::failure(format!("wait failed: {e}")));
            }
        }
    }
}

fn capture() -> Result<(Vec<u8>, Option<u64>, bool), ShotError> {
    let wayland = non_empty_env("WAYLAND_DISPLAY");
    let x11 = non_empty_env("DISPLAY");
    let backend = pick_backend(wayland.as_deref(), x11.as_deref())?;

    let path_var = std::env::var_os("PATH");
    let tool_path = resolve_tool(backend.tool(), path_var.as_deref()).ok_or_else(|| {
        ShotError::unsupported(format!(
            "missing screenshot tool `{}` in PATH; install {}",
            backend.tool(),
            backend.install_hint()
        ))
    })?;

    let mut temp_dir: Option<TempDirGuard> = None;
    let (args, writable_dir): (Vec<OsString>, Option<PathBuf>) = match backend {
        Backend::Grim => (vec![OsString::from("-")], None),
        Backend::Scrot => {
            let dir = make_private_dir()?;
            let path = dir.join("shot.png");
            temp_dir = Some(TempDirGuard(dir.clone()));
            (vec![path.into_os_string()], Some(dir))
        }
    };

    let ruleset = prepare_landlock(writable_dir.as_deref())?;
    let cgroup = CgroupGuard::try_create();
    let ruleset_raw = ruleset.as_raw_fd();

    let mut cmd = Command::new(&tool_path);
    cmd.args(&args)
        .env_clear()
        .stdin(Stdio::null())
        .process_group(0);
    if let Some(p) = &path_var {
        cmd.env("PATH", p);
    }
    for var in [
        "WAYLAND_DISPLAY",
        "DISPLAY",
        "XDG_RUNTIME_DIR",
        "XAUTHORITY",
        "HOME",
        "TMPDIR",
    ] {
        if let Some(v) = non_empty_env(var) {
            cmd.env(var, v);
        }
    }
    if backend == Backend::Grim {
        cmd.stdout(Stdio::piped());
    } else {
        cmd.stdout(Stdio::null());
    }
    // SAFETY: the pre-exec closure only calls async-signal-safe syscalls on a
    // pre-built Landlock ruleset fd.
    unsafe {
        cmd.pre_exec(move || {
            if libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) != 0 {
                return Err(io::Error::last_os_error());
            }
            if libc::syscall(SYS_LANDLOCK_RESTRICT_SELF, ruleset_raw, 0u32) != 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }

    let mut child = cmd
        .spawn()
        .map_err(|e| ShotError::failure(format!("failed to spawn `{}`: {e}", backend.tool())))?;
    drop(ruleset);
    let cgroup_used = cgroup.as_ref().is_some_and(|cg| cg.attach(child.id()));

    // Drain stdout concurrently so a full pipe cannot deadlock the capture tool.
    let stdout_reader = child
        .stdout
        .take()
        .map(|out| std::thread::spawn(move || read_capped(out, MAX_SHOT_BYTES)));

    let status = wait_child(&mut child)?;
    let stdout_bytes = match stdout_reader {
        Some(handle) => Some(
            handle
                .join()
                .map_err(|_| ShotError::failure("capture stdout reader panicked"))?
                .map_err(|e| ShotError::failure(format!("read capture output failed: {e}")))?,
        ),
        None => None,
    };
    if !status.success() {
        return Err(ShotError::failure(format!(
            "`{}` failed (status {})",
            backend.tool(),
            status
                .code()
                .map_or_else(|| "signal".to_string(), |c| c.to_string())
        )));
    }

    let bytes = match backend {
        Backend::Grim => stdout_bytes.unwrap_or_default(),
        Backend::Scrot => {
            let guard = temp_dir
                .as_ref()
                .ok_or_else(|| ShotError::failure("missing scrot temp dir"))?;
            let path = guard.0.join("shot.png");
            let file = fs::File::open(&path).map_err(|e| {
                ShotError::failure(format!(
                    "`scrot` produced no output file {}: {e}",
                    path.display()
                ))
            })?;
            read_capped(file, MAX_SHOT_BYTES)
                .map_err(|e| ShotError::failure(format!("read scrot output failed: {e}")))?
        }
    };
    drop(temp_dir);

    if bytes.is_empty() {
        return Err(ShotError::failure(format!(
            "`{}` produced an empty image",
            backend.tool()
        )));
    }
    if !bytes.starts_with(PNG_MAGIC) {
        return Err(ShotError::failure(format!(
            "`{}` output is not a PNG (bad magic bytes)",
            backend.tool()
        )));
    }

    let cgroup_peak = cgroup.as_ref().and_then(CgroupGuard::peak_bytes);
    let used = cgroup.is_some() && cgroup_used;
    let cgroup_current = if used {
        cgroup.as_ref().and_then(CgroupGuard::current_bytes)
    } else {
        None
    };
    let cgroup_procs_empty = if used {
        cgroup.as_ref().is_some_and(CgroupGuard::procs_empty)
    } else {
        false
    };
    let cgroup_cleaned = cgroup.as_ref().is_none_or(CgroupGuard::cleanup_verified);
    drop(cgroup);
    if std::env::var_os("MCODE_SHOT_METRICS").is_some() {
        let vmhwm_kb = fs::read_to_string("/proc/self/status")
            .ok()
            .and_then(|s| {
                s.lines()
                    .find(|l| l.starts_with("VmHWM:"))
                    .and_then(|l| l.split_whitespace().nth(1))
                    .and_then(|v| v.parse::<u64>().ok())
            })
            .unwrap_or(0);
        eprintln!(
            "mcode-shot-metrics vmhwm_kb={vmhwm_kb} cgroup_peak_bytes={} cgroup_current_bytes={} cgroup_used={used} cgroup_procs_empty={cgroup_procs_empty} cgroup_cleaned={cgroup_cleaned}",
            cgroup_peak.unwrap_or(0),
            cgroup_current.unwrap_or(0)
        );
    }
    Ok((bytes, cgroup_peak, used))
}

fn create_sealed_memfd(label: &str, payload: &[u8]) -> io::Result<OwnedFd> {
    let cname =
        CString::new(label).map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "NUL"))?;
    // SAFETY: `cname` is NUL-terminated; flags request sealing + CLOEXEC.
    let raw =
        unsafe { libc::memfd_create(cname.as_ptr(), libc::MFD_CLOEXEC | libc::MFD_ALLOW_SEALING) };
    if raw < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: freshly created owning memfd.
    let fd = unsafe { OwnedFd::from_raw_fd(raw) };
    let mut written = 0usize;
    while written < payload.len() {
        // SAFETY: valid writable memfd and live slice.
        let n = unsafe {
            libc::write(
                fd.as_raw_fd(),
                payload[written..].as_ptr().cast::<libc::c_void>(),
                payload.len() - written,
            )
        };
        if n < 0 {
            let e = io::Error::last_os_error();
            if e.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(e);
        }
        if n == 0 {
            return Err(io::Error::new(io::ErrorKind::WriteZero, "memfd write zero"));
        }
        written += n as usize;
    }
    // SAFETY: seek on owned memfd before sealing.
    if unsafe { libc::lseek(fd.as_raw_fd(), 0, libc::SEEK_SET) } < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: data was written via write(2), so no writable MAP_SHARED exists.
    let seals = libc::F_SEAL_WRITE | libc::F_SEAL_SHRINK | libc::F_SEAL_GROW | libc::F_SEAL_SEAL;
    if unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_ADD_SEALS, seals) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(fd)
}

fn send_fd_with_bytes(sock_fd: RawFd, payload: &[u8], attached_fd: RawFd) -> io::Result<usize> {
    if payload.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "SCM_RIGHTS requires >= 1 payload byte",
        ));
    }
    let mut iov = libc::iovec {
        iov_base: payload.as_ptr().cast_mut().cast::<libc::c_void>(),
        iov_len: payload.len(),
    };
    // SAFETY: `CMSG_SPACE` sizing for one `RawFd`.
    let cmsg_len = unsafe { libc::CMSG_SPACE(std::mem::size_of::<RawFd>() as u32) as usize };
    let mut cbuf = vec![0u8; cmsg_len];
    // SAFETY: zero-initialized `msghdr` filled with valid iovec/control pointers.
    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = &raw mut iov;
    msg.msg_iovlen = 1;
    msg.msg_control = cbuf.as_mut_ptr().cast::<libc::c_void>();
    msg.msg_controllen = cbuf.len() as _;
    // SAFETY: aligned control buffer for `CMSG_FIRSTHDR`/`CMSG_DATA`.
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
    let first = loop {
        // SAFETY: open connected Unix stream socket, `MSG_NOSIGNAL` avoids SIGPIPE.
        let n = unsafe { libc::sendmsg(sock_fd, &raw const msg, libc::MSG_NOSIGNAL) };
        if n > 0 {
            break n as usize;
        }
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "SCM_RIGHTS short send",
            ));
        }
        let e = io::Error::last_os_error();
        if e.kind() != io::ErrorKind::Interrupted {
            return Err(e);
        }
    };
    let mut sent = first;
    while sent < payload.len() {
        // SAFETY: remaining payload is a live slice; `send` writes bytes only.
        let n = unsafe {
            libc::send(
                sock_fd,
                payload[sent..].as_ptr().cast::<libc::c_void>(),
                payload.len() - sent,
                libc::MSG_NOSIGNAL,
            )
        };
        if n > 0 {
            sent += n as usize;
        } else if n == 0 {
            return Err(io::Error::new(io::ErrorKind::WriteZero, "short send"));
        } else {
            let e = io::Error::last_os_error();
            if e.kind() != io::ErrorKind::Interrupted {
                return Err(e);
            }
        }
    }
    Ok(sent)
}

fn deliver(bytes: &[u8], send_fd: Option<RawFd>) -> Result<(), ShotError> {
    match send_fd {
        Some(sock) => {
            let memfd = create_sealed_memfd("mcode-shot", bytes)
                .map_err(|e| ShotError::failure(format!("memfd_create failed: {e}")))?;
            send_fd_with_bytes(sock, b"mcode-shot\n", memfd.as_raw_fd())
                .map_err(|e| ShotError::failure(format!("SCM_RIGHTS send failed: {e}")))?;
            Ok(())
        }
        None => {
            let mut out = io::stdout().lock();
            out.write_all(bytes)
                .and_then(|_| out.flush())
                .map_err(|e| ShotError::failure(format!("stdout write failed: {e}")))
        }
    }
}

struct Args {
    send_fd: Option<RawFd>,
}

fn parse_args(raw: impl Iterator<Item = OsString>) -> Result<Args, ShotError> {
    let mut send_fd = None;
    let mut it = raw;
    while let Some(arg) = it.next() {
        let s = arg.to_string_lossy();
        match s.as_ref() {
            "--help" | "-h" => {
                return Err(ShotError {
                    code: "USAGE",
                    msg: "usage: mcode-shot [--send-fd FD]  (capture PNG to stdout or sealed memfd over FD)"
                        .into(),
                    exit: 0,
                });
            }
            "--send-fd" => {
                let val = it
                    .next()
                    .ok_or_else(|| ShotError::usage("--send-fd requires a descriptor number"))?;
                let fd = val
                    .to_string_lossy()
                    .parse::<i32>()
                    .map_err(|_| ShotError::usage("--send-fd expects a non-negative integer"))?;
                if fd < 0 {
                    return Err(ShotError::usage("--send-fd expects a non-negative integer"));
                }
                send_fd = Some(fd);
            }
            other => {
                return Err(ShotError::usage(format!("unknown argument: {other}")));
            }
        }
    }
    Ok(Args { send_fd })
}

fn main() -> ExitCode {
    let args = match parse_args(std::env::args_os().skip(1)) {
        Ok(a) => a,
        Err(e) => {
            if e.exit == 0 {
                println!("{}", e.msg);
                return ExitCode::SUCCESS;
            }
            eprintln!("{}: {}", e.code, e.msg);
            return ExitCode::from(e.exit);
        }
    };
    match capture().and_then(|(bytes, _, _)| deliver(&bytes, args.send_fd)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("{}: {}", e.code, e.msg);
            ExitCode::from(e.exit)
        }
    }
}
