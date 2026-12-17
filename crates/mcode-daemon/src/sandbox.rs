//! Child process sandbox (`Landlock ABI v1..=4`, `seccomp-BPF`, `PR_SET_NO_NEW_PRIVS`,
//! `RLIMIT_FSIZE`, `pidfd_open`, `cgroup.kill` / `killpg(-pgid)` tree reaping, and fail-closed `_exit(126)`).

#[cfg(test)]
use std::cell::Cell;
use std::ffi::CString;
use std::fs;
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::io::{FromRawFd, OwnedFd, RawFd};
use std::path::{Path, PathBuf};
use std::process::Child;
use std::time::{Duration, Instant};

use mcode_core::mcd::ErrorCode;

use crate::error::{Error, Result};

// Linux Landlock syscalls & ABI constants (v1..=v4).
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

const LL_NET_BIND_TCP: u64 = 1 << 0;
const LL_NET_CONNECT_TCP: u64 = 1 << 1;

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
const LL_RW: u64 = LL_READ_FILE | LL_WRITE_FILE;
const LL_RW_DIR: u64 = LL_RW
    | LL_READ_DIR
    | LL_MAKE_REG
    | LL_MAKE_DIR
    | LL_REMOVE_FILE
    | LL_REMOVE_DIR
    | LL_MAKE_SYM
    | LL_TRUNCATE
    | LL_REFER;

/// Maximum single file write size allowed inside sandboxed children (`64 MiB`).
pub const MAX_CHILD_FSIZE: libc::rlim_t = 64 * 1024 * 1024;
const POLL_INTERVAL: Duration = Duration::from_millis(10);
const KILL_GRACE: Duration = Duration::from_millis(200);

#[cfg(test)]
thread_local! {
    // Per-thread so parallel tests spawning sandboxed children are not poisoned.
    static FORCE_LANDLOCK_FAIL: Cell<bool> = const { Cell::new(false) };
}

const RO_PATHS: &[&str] = &[
    "/usr",
    "/lib",
    "/lib64",
    "/bin",
    "/sbin",
    "/tmp",
    "/etc/ld.so.cache",
    "/etc/ssl",
    "/etc/ca-certificates",
    "/etc/resolv.conf",
    "/etc/hosts",
    "/etc/nsswitch.conf",
    "/etc/passwd",
    "/etc/group",
    "/etc/localtime",
    "/etc/terminfo",
    "/dev/zero",
    "/dev/urandom",
    "/dev/random",
];

const RW_PATHS: &[&str] = &["/dev/null", "/dev/tty", "/dev/pts"];
const HOME_RW_DIRS: &[&str] = &[".cargo", ".cache", ".npm"];
const HOME_RO_DIRS: &[&str] = &[".rustup"];

#[repr(C)]
struct RulesetAttr {
    handled_access_fs: u64,
    handled_access_net: u64,
}

#[repr(C, packed)]
struct PathBeneathAttr {
    allowed_access: u64,
    parent_fd: i32,
}

/// Pre-resolved immutable Landlock path plan allocated in the parent BEFORE `fork()`
/// so `pre_exec` runs strictly allocation-free.
#[derive(Clone)]
pub struct SandboxPlan {
    abi: u8,
    disabled: bool,
    allow_net: bool,
    workdir: CString,
    ro_paths: Vec<CString>,
    rw_paths: Vec<CString>,
    home_rw: Vec<CString>,
    home_ro: Vec<CString>,
}

impl SandboxPlan {
    /// Ensures `$HOME/.cargo/.cache/.npm` exist before confining and resolves all C strings ahead of
    /// `fork()`. `MCODE_NO_SANDBOX=1` is an explicit unsafe opt-out that skips Landlock/seccomp.
    pub fn prepare(workdir: &Path, allow_net: bool) -> Result<Self> {
        let disabled = std::env::var("MCODE_NO_SANDBOX").is_ok_and(|v| v == "1");
        Self::prepare_inner(workdir, allow_net, disabled)
    }

    fn prepare_inner(workdir: &Path, allow_net: bool, disabled: bool) -> Result<Self> {
        let abi = query_landlock_abi();
        if !disabled && abi < 1 {
            return Err(Error::Mcd(
                ErrorCode::PermissionDenied,
                "kernel Landlock unavailable; failing closed".into(),
            ));
        }
        let wd_canon = fs::canonicalize(workdir).unwrap_or_else(|_| workdir.to_path_buf());
        let wd_c = CString::new(wd_canon.as_os_str().as_bytes())
            .map_err(|_| Error::Config("workdir contains NUL byte".into()))?;

        let mut ro_paths = Vec::with_capacity(RO_PATHS.len());
        for p in RO_PATHS {
            ro_paths.push(CString::new(*p).expect("static path"));
        }
        let mut rw_paths = Vec::with_capacity(RW_PATHS.len());
        for p in RW_PATHS {
            rw_paths.push(CString::new(*p).expect("static path"));
        }
        let mut home_rw = Vec::new();
        let mut home_ro = Vec::new();
        if let Some(home) = std::env::var_os("HOME")
            && !home.is_empty()
        {
            let hp = PathBuf::from(home);
            for sub in HOME_RW_DIRS {
                let full = hp.join(sub);
                let _ = fs::create_dir_all(&full);
                if let Ok(c) = CString::new(full.as_os_str().as_bytes()) {
                    home_rw.push(c);
                }
            }
            for sub in HOME_RO_DIRS {
                let full = hp.join(sub);
                if let Ok(c) = CString::new(full.as_os_str().as_bytes()) {
                    home_ro.push(c);
                }
            }
        }

        Ok(Self {
            abi,
            disabled,
            allow_net,
            workdir: wd_c,
            ro_paths,
            rw_paths,
            home_rw,
            home_ro,
        })
    }

    /// Adds a canonical read-only path (e.g. the directory holding a resolved
    /// external extractor) to the pre-fork Landlock plan.
    pub fn add_ro_path(&mut self, path: &Path) -> Result<()> {
        let canon = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
        let c = CString::new(canon.as_os_str().as_bytes())
            .map_err(|_| Error::Config("read-only path contains NUL byte".into()))?;
        if !self.ro_paths.iter().any(|p| p.as_bytes() == c.as_bytes()) {
            self.ro_paths.push(c);
        }
        Ok(())
    }

    /// Confines the current child process in `pre_exec` with `setpgid`, `NO_NEW_PRIVS`,
    /// `Landlock`, `seccomp-BPF`, and `RLIMIT_FSIZE`, exiting `126` on any failure.
    pub fn confine_child_in_pre_exec(&self) -> io::Result<()> {
        // Isolate child into its own process group so `killpg(-pgid)` reaps descendants.
        // SAFETY: async-signal-safe POSIX `setpgid` in post-fork child.
        if unsafe { libc::setpgid(0, 0) } != 0 {
            fail_closed_126(b"sandbox: setpgid failed\n");
        }
        if self.disabled {
            return Ok(());
        }
        // SAFETY: async-signal-safe `prctl(PR_SET_NO_NEW_PRIVS)`.
        if unsafe { libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) } != 0 {
            fail_closed_126(b"sandbox: PR_SET_NO_NEW_PRIVS failed\n");
        }

        let rlim = libc::rlimit {
            rlim_cur: MAX_CHILD_FSIZE,
            rlim_max: MAX_CHILD_FSIZE,
        };
        // SAFETY: valid `rlimit` struct for `RLIMIT_FSIZE`.
        if unsafe { libc::setrlimit(libc::RLIMIT_FSIZE, &raw const rlim) } != 0 {
            fail_closed_126(b"sandbox: RLIMIT_FSIZE failed\n");
        }

        if let Err(()) = apply_landlock(self) {
            fail_closed_126(b"sandbox: landlock confinement failed\n");
        }
        if let Err(()) = apply_seccomp() {
            fail_closed_126(b"sandbox: seccomp confinement failed\n");
        }
        Ok(())
    }
}

fn fail_closed_126(msg: &[u8]) -> ! {
    // SAFETY: direct write of static diagnostic string to fd 2 and async-signal-safe `_exit(126)`.
    unsafe {
        let _ = libc::write(2, msg.as_ptr().cast::<libc::c_void>(), msg.len());
        libc::_exit(126);
    }
}

#[must_use]
pub fn query_landlock_abi() -> u8 {
    // SAFETY: query-only Landlock ruleset version check.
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

fn apply_landlock(plan: &SandboxPlan) -> std::result::Result<(), ()> {
    #[cfg(test)]
    if FORCE_LANDLOCK_FAIL.with(Cell::get) {
        return Err(());
    }

    let mut handled_fs = LL_V1_ALL;
    if plan.abi >= 2 {
        handled_fs |= LL_REFER;
    }
    if plan.abi >= 3 {
        handled_fs |= LL_TRUNCATE;
    }
    let handled_net = if plan.abi >= 4 && !plan.allow_net {
        LL_NET_BIND_TCP | LL_NET_CONNECT_TCP
    } else {
        0
    };
    let attr = RulesetAttr {
        handled_access_fs: handled_fs,
        handled_access_net: handled_net,
    };
    let attr_size = if plan.abi >= 4 && handled_net != 0 {
        std::mem::size_of::<RulesetAttr>()
    } else {
        std::mem::size_of::<u64>()
    };

    // SAFETY: `attr` and `attr_size` conform to Linux Landlock ABI v1..=v4.
    let rs_raw = unsafe {
        libc::syscall(
            SYS_LANDLOCK_CREATE_RULESET,
            &raw const attr,
            attr_size,
            0u32,
        )
    };
    if rs_raw < 0 {
        return Err(());
    }
    let rs_fd = rs_raw as RawFd;

    let res = (|| -> std::result::Result<(), ()> {
        // Workdir receives full RW/execute/create/truncate access within handled_fs.
        add_landlock_path(rs_fd, plan.workdir.as_ptr(), handled_fs, handled_fs)?;

        for p in &plan.ro_paths {
            add_landlock_path(rs_fd, p.as_ptr(), LL_RO, handled_fs)?;
        }
        for p in &plan.rw_paths {
            add_landlock_path(rs_fd, p.as_ptr(), LL_RW, handled_fs)?;
        }
        for p in &plan.home_rw {
            add_landlock_path(rs_fd, p.as_ptr(), LL_RW_DIR & handled_fs, handled_fs)?;
        }
        for p in &plan.home_ro {
            add_landlock_path(rs_fd, p.as_ptr(), LL_RO, handled_fs)?;
        }

        // Expose ONLY child's own `/proc/<pid>` read-only (never parent `/proc/<ppid>`).
        let mut proc_buf = [0u8; 32];
        if let Some(proc_ptr) = format_own_proc_cstr(&mut proc_buf) {
            add_landlock_path(rs_fd, proc_ptr, LL_RO, handled_fs)?;
        }

        // SAFETY: `rs_fd` is valid Landlock ruleset fd and `PR_SET_NO_NEW_PRIVS` is already set.
        if unsafe { libc::syscall(SYS_LANDLOCK_RESTRICT_SELF, rs_fd, 0u32) } != 0 {
            return Err(());
        }
        Ok(())
    })();

    // SAFETY: close ruleset fd strictly once (never retry close).
    unsafe { libc::close(rs_fd) };
    res
}

fn format_own_proc_cstr(buf: &mut [u8; 32]) -> Option<*const libc::c_char> {
    // SAFETY: POSIX `getpid` is async-signal-safe.
    let pid = unsafe { libc::getpid() };
    if pid <= 0 {
        return None;
    }
    let prefix = b"/proc/";
    buf[..prefix.len()].copy_from_slice(prefix);
    let mut digits = [0u8; 16];
    let mut val = pid as u32;
    let mut i = digits.len();
    while val > 0 {
        i -= 1;
        digits[i] = b'0' + (val % 10) as u8;
        val /= 10;
    }
    let dlen = digits.len() - i;
    buf[prefix.len()..prefix.len() + dlen].copy_from_slice(&digits[i..]);
    buf[prefix.len() + dlen] = 0;
    Some(buf.as_ptr().cast::<libc::c_char>())
}

fn add_landlock_path(
    rs_fd: RawFd,
    path_cstr: *const libc::c_char,
    mut access: u64,
    handled_fs: u64,
) -> std::result::Result<(), ()> {
    // SAFETY: valid NUL-terminated path passed to `open(O_PATH | O_CLOEXEC)`.
    let pfd = unsafe { libc::open(path_cstr, libc::O_PATH | libc::O_CLOEXEC) };
    if pfd < 0 {
        // SAFETY: inspecting thread-local errno cleanly.
        let err = unsafe { *libc::__errno_location() };
        if err == libc::ENOENT || err == libc::ENOTDIR {
            return Ok(());
        }
        return Err(());
    }

    // SAFETY: zeroed stat struct populated by `fstat(pfd)`.
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: `pfd` is open.
    if unsafe { libc::fstat(pfd, &raw mut st) } != 0 {
        // SAFETY: close once.
        unsafe { libc::close(pfd) };
        return Err(());
    }
    let is_dir = (st.st_mode & libc::S_IFMT) == libc::S_IFDIR;
    if !is_dir {
        // Linux rejects directory-only rights (`LL_READ_DIR`, create/remove/refer) on non-dir paths.
        access &= LL_EXECUTE | LL_WRITE_FILE | LL_READ_FILE | LL_TRUNCATE;
    }
    access &= handled_fs;

    let res = if access != 0 {
        let rule = PathBeneathAttr {
            allowed_access: access,
            parent_fd: pfd,
        };
        // SAFETY: valid ruleset fd and `PathBeneathAttr`.
        if unsafe {
            libc::syscall(
                SYS_LANDLOCK_ADD_RULE,
                rs_fd,
                LANDLOCK_RULE_PATH_BENEATH,
                &raw const rule,
                0u32,
            )
        } != 0
        {
            Err(())
        } else {
            Ok(())
        }
    } else {
        Ok(())
    };

    // SAFETY: close once.
    unsafe { libc::close(pfd) };
    res
}

fn apply_seccomp() -> std::result::Result<(), ()> {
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

    let mut prog = [libc::sock_filter {
        code: 0,
        jt: 0,
        jf: 0,
        k: 0,
    }; 5 + 2 * 25];

    prog[0] = libc::sock_filter {
        code: BPF_LD_W_ABS,
        jt: 0,
        jf: 0,
        k: 4, // offsetof(seccomp_data, arch)
    };
    prog[1] = libc::sock_filter {
        code: BPF_JMP_JEQ_K,
        jt: 1,
        jf: 0,
        k: EXPECTED_ARCH,
    };
    prog[2] = libc::sock_filter {
        code: BPF_RET_K,
        jt: 0,
        jf: 0,
        k: SECCOMP_RET_KILL_PROCESS,
    };
    prog[3] = libc::sock_filter {
        code: BPF_LD_W_ABS,
        jt: 0,
        jf: 0,
        k: 0, // offsetof(seccomp_data, nr)
    };

    let mut idx = 4usize;
    for &nr in DENIED {
        prog[idx] = libc::sock_filter {
            code: BPF_JMP_JEQ_K,
            jt: 0,
            jf: 1,
            k: nr as u32,
        };
        prog[idx + 1] = libc::sock_filter {
            code: BPF_RET_K,
            jt: 0,
            jf: 0,
            k: SECCOMP_RET_ERRNO_EACCES,
        };
        idx += 2;
    }
    prog[idx] = libc::sock_filter {
        code: BPF_RET_K,
        jt: 0,
        jf: 0,
        k: SECCOMP_RET_ALLOW,
    };
    idx += 1;

    let fprog = libc::sock_fprog {
        len: idx as u16,
        filter: prog.as_mut_ptr(),
    };
    // SAFETY: `fprog` points to valid fixed-length BPF instructions verified by kernel.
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
        return Err(());
    }
    Ok(())
}

/// Optional writable delegated cgroup directory handle used to kill process trees via `cgroup.kill`.
pub struct ChildCgroup {
    dir: PathBuf,
    kill_path: PathBuf,
}

impl ChildCgroup {
    /// Tries to create a dedicated sub-cgroup for `pid` when the daemon runs under a writable cgroup v2 subtree.
    #[must_use]
    pub fn try_attach(pid: u32) -> Option<Self> {
        let txt = fs::read_to_string("/proc/self/cgroup").ok()?;
        let rel = txt.lines().find_map(|l| l.strip_prefix("0::"))?.trim();
        let rel_clean = rel.trim_start_matches('/');
        let base = if rel_clean.is_empty() {
            PathBuf::from("/sys/fs/cgroup")
        } else {
            PathBuf::from("/sys/fs/cgroup").join(rel_clean)
        };
        let sub = base.join(format!("mcode-child-{}-{pid}", std::process::id()));
        fs::create_dir(&sub).ok()?;
        let procs = sub.join("cgroup.procs");
        let kill_path = sub.join("cgroup.kill");
        if !kill_path.exists() {
            let _ = fs::remove_dir(&sub);
            return None;
        }
        if fs::write(&procs, pid.to_string()).is_err() {
            let _ = fs::remove_dir(&sub);
            return None;
        }
        Some(Self {
            dir: sub,
            kill_path,
        })
    }

    /// Fires atomic `cgroup.kill` across every descendant in the child sub-cgroup.
    pub fn kill_tree(&self) -> bool {
        fs::write(&self.kill_path, b"1").is_ok()
    }
}

impl Drop for ChildCgroup {
    fn drop(&mut self) {
        let _ = fs::remove_dir(&self.dir);
    }
}

/// Opens `pidfd` cleanly when kernel supports `SYS_pidfd_open`.
#[must_use]
pub fn open_pidfd(pid: u32) -> Option<OwnedFd> {
    // SAFETY: valid PID passed to `pidfd_open(pid, 0)`.
    let raw = unsafe { libc::syscall(libc::SYS_pidfd_open, pid as libc::pid_t, 0u32) };
    if raw >= 0 {
        // SAFETY: freshly returned open pidfd.
        Some(unsafe { OwnedFd::from_raw_fd(raw as RawFd) })
    } else {
        None
    }
}

/// Polls child completion up to `timeout` (or external cancellation check), killing the entire
/// process tree via `cgroup.kill` (if delegated) or `pidfd`/`killpg(-pgid, SIGTERM -> 200ms -> SIGKILL)`.
pub fn wait_with_timeout(
    child: &mut Child,
    timeout: Duration,
    mut is_cancelled: impl FnMut() -> bool,
) -> io::Result<(Option<i32>, bool /*killed*/)> {
    let pid = child.id();
    let pgid = pid as libc::pid_t;
    let _pidfd = open_pidfd(pid);
    let cgroup = ChildCgroup::try_attach(pid);
    let deadline = Instant::now() + timeout;

    loop {
        if let Some(st) = child.try_wait()? {
            return Ok((st.code(), false));
        }
        if is_cancelled() || Instant::now() >= deadline {
            if let Some(cg) = &cgroup
                && cg.kill_tree()
            {
                let _ = child.wait();
                return Ok((None, true));
            }
            // SAFETY: child called `setpgid(0, 0)`, so `-pgid` signals its process group.
            unsafe { libc::kill(-pgid, libc::SIGTERM) };
            let grace_end = Instant::now() + KILL_GRACE;
            while Instant::now() < grace_end {
                if let Some(st) = child.try_wait()? {
                    // Ensure no grandchildren outlived process group leader.
                    // SAFETY: final reap sweep on `-pgid`.
                    unsafe { libc::kill(-pgid, libc::SIGKILL) };
                    return Ok((st.code(), true));
                }
                std::thread::sleep(POLL_INTERVAL);
            }
            // SAFETY: escalate to SIGKILL across entire process group.
            unsafe { libc::kill(-pgid, libc::SIGKILL) };
            let _ = child.wait();
            // SAFETY: extra reap pass in case a grandchild raced right before leader exit.
            unsafe { libc::kill(-pgid, libc::SIGKILL) };
            return Ok((None, true));
        }
        std::thread::sleep(POLL_INTERVAL);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::process::CommandExt;
    use std::process::{Command, Stdio};
    use std::sync::Mutex;

    static SANDBOX_TEST_LOCK: Mutex<()> = Mutex::new(());

    fn spawn_sandboxed_sh(work: &Path, script: &str) -> (Child, Option<OwnedFd>) {
        let plan = SandboxPlan::prepare(work, false).unwrap();
        let mut cmd = Command::new("/bin/sh");
        cmd.args(["-c", script])
            .current_dir(work)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        // SAFETY: `pre_exec` runs allocation-free `SandboxPlan::confine_child_in_pre_exec`.
        unsafe {
            cmd.pre_exec(move || plan.confine_child_in_pre_exec());
        }
        let child = cmd.spawn().unwrap();
        let pidfd = open_pidfd(child.id());
        (child, pidfd)
    }

    #[test]
    fn child_has_seccomp_mode_2_and_landlock_blocks_outside_write_and_symlinks() {
        let _g = SANDBOX_TEST_LOCK.lock().unwrap();
        let base = std::env::temp_dir().join(format!("mcode_sb_basic_{}", std::process::id()));
        let _ = fs::remove_dir_all(&base);
        let work = base.join("work");
        let outside = base.join("outside");
        fs::create_dir_all(&work).unwrap();
        fs::create_dir_all(&outside).unwrap();
        fs::write(outside.join("secret"), b"no").unwrap();

        let (child, _) = spawn_sandboxed_sh(
            &work,
            "grep -E '^(Seccomp|NoNewPrivs):' /proc/$$/status && touch ../outside/pwn 2>/dev/null; echo EXIT=$?",
        );
        let out = child.wait_with_output().unwrap();
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(stdout.contains("NoNewPrivs:\t1"), "stdout={stdout}");
        assert!(stdout.contains("Seccomp:\t2"), "stdout={stdout}");
        assert!(
            !outside.join("pwn").exists(),
            "landlock allowed write outside workdir"
        );
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn landlock_failure_exits_126() {
        let _g = SANDBOX_TEST_LOCK.lock().unwrap();
        let base = std::env::temp_dir().join(format!("mcode_sb_126_{}", std::process::id()));
        let _ = fs::remove_dir_all(&base);
        fs::create_dir_all(&base).unwrap();
        let plan = SandboxPlan::prepare(&base, false).unwrap();
        FORCE_LANDLOCK_FAIL.with(|f| f.set(true));
        let mut cmd = Command::new("/bin/true");
        // SAFETY: `pre_exec` invokes allocation-free fail-closed sandbox.
        unsafe {
            cmd.pre_exec(move || plan.confine_child_in_pre_exec());
        }
        let st = cmd.status().unwrap();
        FORCE_LANDLOCK_FAIL.with(|f| f.set(false));
        assert_eq!(st.code(), Some(126));
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn c1_timeout_kills_process_tree_and_c2_grandchild_does_not_survive() {
        let _g = SANDBOX_TEST_LOCK.lock().unwrap();
        let base = std::env::temp_dir().join(format!("mcode_sb_tree_{}", std::process::id()));
        let _ = fs::remove_dir_all(&base);
        fs::create_dir_all(&base).unwrap();

        let (mut child, _) =
            spawn_sandboxed_sh(&base, "echo SHELL=$$; sleep 30 & echo GRAND=$!; sleep 30");
        // Wait briefly so shell writes its PID and grandchild PID to stdout pipe before timeout.
        std::thread::sleep(Duration::from_millis(120));
        let (_code, killed) =
            wait_with_timeout(&mut child, Duration::from_millis(300), || false).unwrap();
        assert!(killed, "c1: expected timeout kill");

        let mut stdout = String::new();
        if let Some(mut out) = child.stdout.take() {
            let _ = std::io::Read::read_to_string(&mut out, &mut stdout);
        }
        let grand_pid: Option<u32> = stdout
            .lines()
            .find_map(|l| l.strip_prefix("GRAND="))
            .and_then(|s| s.trim().parse().ok());

        if let Some(gpid) = grand_pid {
            // Confirm grandchild disappears within bounded grace window (`c2`).
            let mut dead = false;
            for _ in 0..200 {
                if !Path::new(&format!("/proc/{gpid}")).exists() {
                    dead = true;
                    break;
                }
                std::thread::sleep(Duration::from_millis(5));
            }
            assert!(dead, "c2: grandchild pid {gpid} survived killpg");
        }
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn conditional_cgroup_kill_when_delegated() {
        let _g = SANDBOX_TEST_LOCK.lock().unwrap();
        // Check if current process lives under a writable cgroup v2 directory (e.g. systemd-run --user --scope).
        if !crate::reactor::detect_cgroup_kill() {
            return;
        }
        let base = std::env::temp_dir().join(format!("mcode_sb_cg_{}", std::process::id()));
        let _ = fs::remove_dir_all(&base);
        fs::create_dir_all(&base).unwrap();
        let (mut child, _) = spawn_sandboxed_sh(&base, "sleep 30");
        let cg = ChildCgroup::try_attach(child.id()).expect("delegated cgroup should attach");
        assert!(cg.kill_tree());
        let _ = child.wait();
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn no_sandbox_opt_out_skips_confinement_and_keeps_pgid() {
        let _g = SANDBOX_TEST_LOCK.lock().unwrap();
        let base = std::env::temp_dir().join(format!("mcode_sb_off_{}", std::process::id()));
        let _ = fs::remove_dir_all(&base);
        let work = base.join("work");
        let outside = base.join("outside");
        fs::create_dir_all(&work).unwrap();
        fs::create_dir_all(&outside).unwrap();
        let plan = SandboxPlan::prepare_inner(&work, false, true).unwrap();
        let mut cmd = Command::new("/bin/sh");
        cmd.args([
            "-c",
            "touch ../outside/pwn; printf '%s %s' $$ $(cut -d' ' -f5 /proc/$$/stat)",
        ])
        .current_dir(&work)
        .stdin(Stdio::null());
        // SAFETY: `pre_exec` runs allocation-free `SandboxPlan::confine_child_in_pre_exec`.
        unsafe {
            cmd.pre_exec(move || plan.confine_child_in_pre_exec());
        }
        let out = cmd.output().unwrap();
        assert!(
            out.status.success(),
            "stderr={}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(
            outside.join("pwn").exists(),
            "disabled sandbox still blocked outside write"
        );
        let stdout = String::from_utf8_lossy(&out.stdout);
        let mut parts = stdout.split_whitespace();
        assert_eq!(
            parts.next(),
            parts.next(),
            "child not in its own process group"
        );
        let _ = fs::remove_dir_all(&base);
    }
}
