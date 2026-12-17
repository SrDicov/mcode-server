//! Confined filesystem operations built on `openat2(RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS)`
//! anchored at a per-session `O_PATH | O_DIRECTORY | O_CLOEXEC` descriptor.

use std::ffi::CString;
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::os::unix::io::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use mcode_core::mcd::ErrorCode;

use crate::error::{Error, Result};

/// Maximum file payload read/written by built-in file tools (`8 MiB`).
pub const MAX_FILE_BYTES: usize = 8 * 1024 * 1024;
const FILE_LOCK_TIMEOUT: Duration = Duration::from_secs(5);

// Linux `openat2(2)` ABI (`<linux/openat2.h>`).
const RESOLVE_NO_SYMLINKS: u64 = 0x04;
const RESOLVE_BENEATH: u64 = 0x08;
const RESOLVE_STRICT: u64 = RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS;

static TMP_SEQ: AtomicU64 = AtomicU64::new(1);

#[repr(C)]
struct OpenHow {
    flags: u64,
    mode: u64,
    resolve: u64,
}

/// Anchored working directory handle (`O_PATH | O_DIRECTORY | O_CLOEXEC`).
pub struct WorkdirHandle {
    dir_fd: OwnedFd,
    #[cfg_attr(not(test), allow(dead_code))]
    root_path: PathBuf,
    locks_dir: PathBuf,
    pub allow_outside_reads: bool,
}

struct FileLockGuard {
    _file: File,
}

impl WorkdirHandle {
    /// Opens `root` cleanly as `O_PATH | O_DIRECTORY | O_CLOEXEC`.
    pub fn open(root: &Path, allow_outside_reads: bool, locks_dir: &Path) -> Result<Self> {
        let canonical = fs::canonicalize(root).unwrap_or_else(|_| root.to_path_buf());
        let cstr = path_to_cstring(&canonical)?;
        // SAFETY: valid NUL-terminated path and POSIX `O_PATH | O_DIRECTORY | O_CLOEXEC` flags.
        let fd = unsafe {
            libc::open(
                cstr.as_ptr(),
                libc::O_PATH | libc::O_DIRECTORY | libc::O_CLOEXEC,
            )
        };
        if fd < 0 {
            return Err(map_open_err(io::Error::last_os_error(), root));
        }
        // SAFETY: `fd` was freshly opened and checked `>= 0`.
        let dir_fd = unsafe { OwnedFd::from_raw_fd(fd) };
        Ok(Self {
            dir_fd,
            root_path: canonical,
            locks_dir: locks_dir.to_path_buf(),
            allow_outside_reads,
        })
    }

    #[must_use]
    pub fn raw_fd(&self) -> RawFd {
        self.dir_fd.as_raw_fd()
    }

    #[cfg_attr(not(test), allow(dead_code))]
    #[must_use]
    pub fn root_path(&self) -> &Path {
        &self.root_path
    }
}

fn path_to_cstring(p: &Path) -> Result<CString> {
    CString::new(p.as_os_str().as_bytes())
        .map_err(|_| Error::Mcd(ErrorCode::BadRequest, "path contains NUL byte".into()))
}

fn map_open_err(err: io::Error, rel: &Path) -> Error {
    match err.raw_os_error() {
        Some(libc::EXDEV | libc::ELOOP | libc::EACCES | libc::EPERM) => Error::Mcd(
            ErrorCode::PermissionDenied,
            format!(
                "path escapes workdir or hits blocked symlink: {}",
                rel.display()
            ),
        ),
        Some(libc::ENOENT) => Error::Mcd(
            ErrorCode::NotFound,
            format!("no such file or directory: {}", rel.display()),
        ),
        Some(libc::ENOTDIR) => Error::Mcd(
            ErrorCode::BadRequest,
            format!("not a directory: {}", rel.display()),
        ),
        Some(libc::EISDIR) => Error::Mcd(
            ErrorCode::BadRequest,
            format!("is a directory: {}", rel.display()),
        ),
        _ => err.into(),
    }
}

fn openat2_raw(
    dirfd: RawFd,
    rel: &Path,
    flags: libc::c_int,
    mode: libc::mode_t,
    resolve: u64,
) -> io::Result<OwnedFd> {
    let cstr = CString::new(rel.as_os_str().as_bytes())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "NUL byte in path"))?;
    let how = OpenHow {
        flags: flags as u64,
        mode: if (flags & (libc::O_CREAT | libc::O_TMPFILE)) != 0 {
            u64::from(mode)
        } else {
            0
        },
        resolve,
    };
    loop {
        // SAFETY: `dirfd`, NUL-terminated `cstr`, and `OpenHow` match Linux `openat2(2)`.
        let fd = unsafe {
            libc::syscall(
                libc::SYS_openat2,
                dirfd,
                cstr.as_ptr(),
                &raw const how,
                std::mem::size_of::<OpenHow>(),
            )
        };
        if fd >= 0 {
            // SAFETY: freshly returned open descriptor.
            return Ok(unsafe { OwnedFd::from_raw_fd(fd as RawFd) });
        }
        let e = io::Error::last_os_error();
        if e.kind() != io::ErrorKind::Interrupted {
            return Err(e);
        }
    }
}

fn normalize_rel_arg<'a>(wd: &WorkdirHandle, path: &'a Path) -> Result<&'a Path> {
    if path.as_os_str().is_empty() {
        return Ok(Path::new("."));
    }
    if path.is_absolute() {
        // Let `openat2(RESOLVE_BENEATH)` reject external absolute paths cleanly if not stripping,
        // or reject explicit external absolute paths before passing to `openat2`.
        return Err(Error::Mcd(
            ErrorCode::PermissionDenied,
            format!("absolute path rejected outside workdir: {}", path.display()),
        ));
    }
    let _ = wd;
    Ok(path)
}

fn ensure_regular_file(f: &File, path: &Path) -> Result<()> {
    let meta = f.metadata()?;
    let ft = meta.file_type();
    if !ft.is_file() {
        return Err(Error::Mcd(
            ErrorCode::BadRequest,
            format!("target is not a regular file: {}", path.display()),
        ));
    }
    if meta.size() as usize > MAX_FILE_BYTES {
        return Err(Error::Cap {
            what: "file size",
            limit: MAX_FILE_BYTES,
        });
    }
    Ok(())
}

/// Reads a regular file safely confined to `wd` via `openat2(RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS)`.
pub fn read_file_safe(wd: &WorkdirHandle, rel: &Path) -> Result<Vec<u8>> {
    let rel = if wd.allow_outside_reads && rel.is_absolute() {
        let mut f = File::open(rel).map_err(|e| map_open_err(e, rel))?;
        ensure_regular_file(&f, rel)?;
        let mut buf = Vec::new();
        (&mut f)
            .take((MAX_FILE_BYTES + 1) as u64)
            .read_to_end(&mut buf)?;
        if buf.len() > MAX_FILE_BYTES {
            return Err(Error::Cap {
                what: "file size",
                limit: MAX_FILE_BYTES,
            });
        }
        return Ok(buf);
    } else {
        normalize_rel_arg(wd, rel)?
    };

    let fd = openat2_raw(
        wd.raw_fd(),
        rel,
        libc::O_RDONLY | libc::O_CLOEXEC | libc::O_NONBLOCK,
        0,
        RESOLVE_STRICT,
    )
    .map_err(|e| map_open_err(e, rel))?;
    let mut f = File::from(fd);
    ensure_regular_file(&f, rel)?;

    let mut buf = Vec::new();
    (&mut f)
        .take((MAX_FILE_BYTES + 1) as u64)
        .read_to_end(&mut buf)?;
    if buf.len() > MAX_FILE_BYTES {
        return Err(Error::Cap {
            what: "file size",
            limit: MAX_FILE_BYTES,
        });
    }
    Ok(buf)
}

/// Splits `rel` into validated relative directory components + leaf filename.
fn split_rel_parent_leaf(rel: &Path) -> Result<(Vec<&std::ffi::OsStr>, &std::ffi::OsStr)> {
    let mut dirs = Vec::new();
    let mut leaf: Option<&std::ffi::OsStr> = None;
    let mut saw_any = false;
    for comp in rel.components() {
        saw_any = true;
        match comp {
            Component::CurDir => {}
            Component::Normal(part) => {
                if let Some(prev) = leaf.replace(part) {
                    dirs.push(prev);
                }
            }
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(Error::Mcd(
                    ErrorCode::PermissionDenied,
                    format!("unsafe path component in {}", rel.display()),
                ));
            }
        }
    }
    if !saw_any {
        return Err(Error::Mcd(ErrorCode::BadRequest, "empty path".into()));
    }
    let name = leaf.ok_or_else(|| Error::Mcd(ErrorCode::BadRequest, "missing filename".into()))?;
    if name == "." || name == ".." {
        return Err(Error::Mcd(
            ErrorCode::PermissionDenied,
            format!("invalid leaf filename in {}", rel.display()),
        ));
    }
    Ok((dirs, name))
}

fn open_or_create_parent_dir(
    wd: &WorkdirHandle,
    dirs: &[&std::ffi::OsStr],
    rel: &Path,
) -> Result<OwnedFd> {
    let mut cur = openat2_raw(
        wd.raw_fd(),
        Path::new("."),
        libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC,
        0,
        RESOLVE_STRICT,
    )
    .map_err(|e| map_open_err(e, rel))?;

    for part in dirs {
        let step = Path::new(part);
        match openat2_raw(
            cur.as_raw_fd(),
            step,
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC,
            0,
            RESOLVE_STRICT,
        ) {
            Ok(next) => cur = next,
            Err(e) if e.raw_os_error() == Some(libc::ENOENT) => {
                let cstr = CString::new(part.as_bytes())
                    .map_err(|_| Error::Mcd(ErrorCode::BadRequest, "NUL in dir name".into()))?;
                // SAFETY: `cur` is open directory inside `wd`; `cstr` is a single component.
                let rc = unsafe { libc::mkdirat(cur.as_raw_fd(), cstr.as_ptr(), 0o755) };
                if rc != 0 {
                    let me = io::Error::last_os_error();
                    if me.raw_os_error() != Some(libc::EEXIST) {
                        return Err(map_open_err(me, rel));
                    }
                }
                cur = openat2_raw(
                    cur.as_raw_fd(),
                    step,
                    libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC,
                    0,
                    RESOLVE_STRICT,
                )
                .map_err(|e2| map_open_err(e2, rel))?;
            }
            Err(e) => return Err(map_open_err(e, rel)),
        }
    }
    Ok(cur)
}

fn check_existing_target_not_symlink_or_dir(
    dir_fd: RawFd,
    leaf: &std::ffi::OsStr,
    rel: &Path,
) -> Result<()> {
    let cstr = CString::new(leaf.as_bytes())
        .map_err(|_| Error::Mcd(ErrorCode::BadRequest, "NUL in filename".into()))?;
    // SAFETY: zeroed `libc::stat` initialized completely by `fstatat`.
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: `dir_fd` is open directory; `AT_SYMLINK_NOFOLLOW` inspects link itself.
    let rc = unsafe {
        libc::fstatat(
            dir_fd,
            cstr.as_ptr(),
            &raw mut st,
            libc::AT_SYMLINK_NOFOLLOW,
        )
    };
    if rc == 0 {
        let fmt = st.st_mode & libc::S_IFMT;
        if fmt == libc::S_IFLNK {
            return Err(Error::Mcd(
                ErrorCode::PermissionDenied,
                format!("refusing to overwrite symlink: {}", rel.display()),
            ));
        }
        if fmt != libc::S_IFREG {
            return Err(Error::Mcd(
                ErrorCode::BadRequest,
                format!("target is not a regular file: {}", rel.display()),
            ));
        }
    } else {
        let e = io::Error::last_os_error();
        if e.raw_os_error() != Some(libc::ENOENT) {
            return Err(map_open_err(e, rel));
        }
    }
    Ok(())
}

fn fsync_fd(fd: RawFd) -> io::Result<()> {
    loop {
        // SAFETY: caller owns open `fd`.
        if unsafe { libc::fsync(fd) } == 0 {
            return Ok(());
        }
        let e = io::Error::last_os_error();
        if e.kind() != io::ErrorKind::Interrupted {
            return Err(e);
        }
    }
}

fn fdatasync_fd(fd: RawFd) -> io::Result<()> {
    loop {
        // SAFETY: caller owns open `fd`.
        if unsafe { libc::fdatasync(fd) } == 0 {
            return Ok(());
        }
        let e = io::Error::last_os_error();
        if e.kind() != io::ErrorKind::Interrupted {
            return Err(e);
        }
    }
}

fn file_lock_path(wd: &WorkdirHandle, rel: &Path) -> Result<PathBuf> {
    let (dirs, leaf) = split_rel_parent_leaf(rel)?;
    let mut key = wd.root_path.as_os_str().as_bytes().to_vec();
    key.push(0);
    for d in dirs {
        key.extend_from_slice(d.as_bytes());
        key.push(b'/');
    }
    key.extend_from_slice(leaf.as_bytes());
    let digest = ring::digest::digest(&ring::digest::SHA256, &key);
    let mut name = String::with_capacity(64 + 5);
    for b in digest.as_ref() {
        use std::fmt::Write as _;
        let _ = write!(name, "{b:02x}");
    }
    name.push_str(".lock");
    Ok(wd.locks_dir.join(name))
}

fn acquire_file_lock(wd: &WorkdirHandle, rel: &Path) -> Result<FileLockGuard> {
    acquire_file_lock_with_timeout(wd, rel, FILE_LOCK_TIMEOUT)
}

fn acquire_file_lock_with_timeout(
    wd: &WorkdirHandle,
    rel: &Path,
    timeout: Duration,
) -> Result<FileLockGuard> {
    fs::create_dir_all(&wd.locks_dir)?;
    fs::set_permissions(&wd.locks_dir, fs::Permissions::from_mode(0o700))?;
    let path = file_lock_path(wd, rel)?;
    let file = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(&path)?;
    let deadline = Instant::now() + timeout;
    loop {
        // SAFETY: `file` is an open descriptor valid for `flock`.
        let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        if rc == 0 {
            return Ok(FileLockGuard { _file: file });
        }
        let e = io::Error::last_os_error();
        if e.kind() != io::ErrorKind::Interrupted && e.raw_os_error() != Some(libc::EWOULDBLOCK) {
            return Err(e.into());
        }
        if Instant::now() >= deadline {
            return Err(Error::Mcd(
                ErrorCode::Timeout,
                format!("file lock busy: {}", rel.display()),
            ));
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Atomically writes `data` inside `wd` (`openat2(RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS)` tmp +
/// `fdatasync` + `renameat` + `fsync(dir)`), rejecting paths escaping `wd`, symlinks, and `> 8 MiB`.
/// Serialized per target path across sessions via `flock` on a keyed lock file.
pub fn write_file_atomic_safe(wd: &WorkdirHandle, rel: &Path, data: &[u8]) -> Result<()> {
    let rel = normalize_rel_arg(wd, rel)?;
    let _lock = acquire_file_lock(wd, rel)?;
    write_file_atomic_locked(wd, rel, data)
}

fn write_file_atomic_locked(wd: &WorkdirHandle, rel: &Path, data: &[u8]) -> Result<()> {
    if data.len() > MAX_FILE_BYTES {
        return Err(Error::Cap {
            what: "file size",
            limit: MAX_FILE_BYTES,
        });
    }
    let rel = normalize_rel_arg(wd, rel)?;
    // Probe with openat2 first on full relative path if parent exists? Instead split components and
    // verify/create every directory strictly via `openat2(RESOLVE_STRICT)` to block symlink hops.
    let (dirs, leaf) = split_rel_parent_leaf(rel)?;
    let parent_fd = open_or_create_parent_dir(wd, &dirs, rel)?;
    check_existing_target_not_symlink_or_dir(parent_fd.as_raw_fd(), leaf, rel)?;

    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_name = format!(".mcode.tmp.{}.{seq}", std::process::id());
    let tmp_path = Path::new(&tmp_name);
    let tmp_fd = openat2_raw(
        parent_fd.as_raw_fd(),
        tmp_path,
        libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL | libc::O_CLOEXEC,
        0o600,
        RESOLVE_STRICT,
    )
    .map_err(|e| map_open_err(e, rel))?;

    let tmp_cstr = CString::new(tmp_name.as_bytes()).expect("ascii tmp name");
    let res = (|| -> Result<()> {
        let mut f = File::from(tmp_fd);
        f.write_all(data)?;
        fdatasync_fd(f.as_raw_fd())?;
        drop(f);

        let leaf_cstr = CString::new(leaf.as_bytes())
            .map_err(|_| Error::Mcd(ErrorCode::BadRequest, "NUL in leaf name".into()))?;
        // SAFETY: `parent_fd` is open directory; both C strings are single filenames inside it.
        if unsafe {
            libc::renameat(
                parent_fd.as_raw_fd(),
                tmp_cstr.as_ptr(),
                parent_fd.as_raw_fd(),
                leaf_cstr.as_ptr(),
            )
        } != 0
        {
            return Err(map_open_err(io::Error::last_os_error(), rel));
        }
        fsync_fd(parent_fd.as_raw_fd())?;
        Ok(())
    })();

    if res.is_err() {
        // SAFETY: clean up orphaned temporary file inside owned `parent_fd`.
        unsafe {
            libc::unlinkat(parent_fd.as_raw_fd(), tmp_cstr.as_ptr(), 0);
        }
    }
    res
}

/// Replaces `old` with `new` safely inside `wd` using atomic temp-write + rename.
pub fn edit_file_safe(
    wd: &WorkdirHandle,
    rel: &Path,
    old: &str,
    new_str: &str,
    replace_all: bool,
) -> Result<usize> {
    if old.is_empty() {
        return Err(Error::Mcd(
            ErrorCode::BadRequest,
            "edit_file old string cannot be empty".into(),
        ));
    }
    let rel = normalize_rel_arg(wd, rel)?;
    let _lock = acquire_file_lock(wd, rel)?;
    let raw = read_file_safe(wd, rel)?;
    let txt = std::str::from_utf8(&raw).map_err(|_| {
        Error::Mcd(
            ErrorCode::BadRequest,
            format!("cannot edit non-UTF8 file {}", rel.display()),
        )
    })?;
    let count = txt.matches(old).count();
    if count == 0 {
        return Err(Error::Mcd(
            ErrorCode::NotFound,
            format!("pattern not found in {}", rel.display()),
        ));
    }
    let updated = if replace_all {
        txt.replace(old, new_str)
    } else {
        if count > 1 {
            return Err(Error::Mcd(
                ErrorCode::BadRequest,
                format!("ambiguous edit ({count} matches); pass replace_all=true"),
            ));
        }
        txt.replacen(old, new_str, 1)
    };
    write_file_atomic_locked(wd, rel, updated.as_bytes())?;
    Ok(if replace_all { count } else { 1 })
}

/// Lists up to `max_entries` sorted directory entries inside `wd` via `openat2(RESOLVE_STRICT)`.
pub fn list_dir_safe(
    wd: &WorkdirHandle,
    rel: &Path,
    max_entries: usize,
) -> Result<Vec<(String, bool)>> {
    let rel = normalize_rel_arg(wd, rel)?;
    let fd = openat2_raw(
        wd.raw_fd(),
        rel,
        libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC,
        0,
        RESOLVE_STRICT,
    )
    .map_err(|e| map_open_err(e, rel))?;

    let raw_fd = fd.as_raw_fd();
    // SAFETY: `fdopendir` takes ownership of `raw_fd`; forget `fd` on success so `closedir` closes it once.
    let dirp = unsafe { libc::fdopendir(raw_fd) };
    if dirp.is_null() {
        return Err(io::Error::last_os_error().into());
    }
    std::mem::forget(fd);

    let mut entries = Vec::new();
    loop {
        // SAFETY: reset errno cleanly before `readdir` per POSIX.
        unsafe { *libc::__errno_location() = 0 };
        // SAFETY: `dirp` is a valid open `DIR*`.
        let ent = unsafe { libc::readdir(dirp) };
        if ent.is_null() {
            let err = io::Error::last_os_error();
            // SAFETY: close open `DIR*` cleanly.
            unsafe { libc::closedir(dirp) };
            if err.raw_os_error().unwrap_or(0) != 0 {
                return Err(err.into());
            }
            break;
        }
        // SAFETY: `d_name` inside returned `dirent` is NUL-terminated.
        let cname = unsafe { std::ffi::CStr::from_ptr((*ent).d_name.as_ptr()) };
        let name = cname.to_string_lossy();
        if name == "." || name == ".." {
            continue;
        }
        // SAFETY: reading `d_type` from valid `dirent`.
        let is_dir = unsafe { (*ent).d_type } == libc::DT_DIR;
        entries.push((name.into_owned(), is_dir));
        if entries.len() >= max_entries {
            // SAFETY: close open `DIR*` cleanly.
            unsafe { libc::closedir(dirp) };
            break;
        }
    }
    entries.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(entries)
}

/// Bounded recursive grep inside `wd` strictly confined by `openat2(RESOLVE_STRICT)`.
pub fn grep_safe(
    wd: &WorkdirHandle,
    rel: &Path,
    pattern: &str,
    max_matches: usize,
) -> Result<Vec<String>> {
    if pattern.is_empty() {
        return Err(Error::Mcd(
            ErrorCode::BadRequest,
            "grep pattern cannot be empty".into(),
        ));
    }
    let rel = normalize_rel_arg(wd, rel)?;
    let mut matches = Vec::new();

    // Check if `rel` itself is a single regular file first.
    if let Ok(bytes) = read_file_safe(wd, rel) {
        scan_bytes_matches(rel, &bytes, pattern, max_matches, &mut matches);
        return Ok(matches);
    }

    let mut stack: Vec<PathBuf> = vec![if rel == Path::new(".") {
        PathBuf::new()
    } else {
        rel.to_path_buf()
    }];
    while let Some(dir) = stack.pop() {
        if matches.len() >= max_matches {
            break;
        }
        let target = if dir.as_os_str().is_empty() {
            Path::new(".")
        } else {
            dir.as_path()
        };
        let Ok(list) = list_dir_safe(wd, target, 1024) else {
            continue;
        };
        for (name, is_dir) in list {
            if matches.len() >= max_matches {
                break;
            }
            if name == ".git" || name == "target" || name == "node_modules" {
                continue;
            }
            let child = if dir.as_os_str().is_empty() {
                PathBuf::from(&name)
            } else {
                dir.join(&name)
            };
            if is_dir {
                stack.push(child);
            } else if let Ok(bytes) = read_file_safe(wd, &child) {
                scan_bytes_matches(&child, &bytes, pattern, max_matches, &mut matches);
            }
        }
    }
    Ok(matches)
}

fn scan_bytes_matches(
    path: &Path,
    bytes: &[u8],
    pattern: &str,
    max_matches: usize,
    out: &mut Vec<String>,
) {
    let Ok(txt) = std::str::from_utf8(bytes) else {
        return;
    };
    for (idx, line) in txt.lines().enumerate() {
        if line.contains(pattern) {
            out.push(format!("{}:{}:{}", path.display(), idx + 1, line));
            if out.len() >= max_matches {
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    fn mk_workdir(tag: &str) -> (PathBuf, PathBuf, WorkdirHandle) {
        let base = std::env::temp_dir().join(format!("mcode_fs_safe_{tag}_{}", std::process::id()));
        let _ = fs::remove_dir_all(&base);
        let outside = base.join("outside");
        let work = base.join("work");
        fs::create_dir_all(&outside).unwrap();
        fs::create_dir_all(work.join("sub")).unwrap();
        fs::write(outside.join("secret.txt"), b"top-secret").unwrap();
        fs::write(work.join("ok.txt"), b"hello safe\nline two\n").unwrap();
        let wd = WorkdirHandle::open(&work, false, &base.join("locks")).unwrap();
        (base, outside, wd)
    }

    #[test]
    fn openat2_blocks_parent_traversal_symlink_escape_and_absolute_paths() {
        let (base, outside, wd) = mk_workdir("escape");
        symlink(
            outside.join("secret.txt"),
            wd.root_path().join("sub/link_out"),
        )
        .unwrap();
        symlink(&outside, wd.root_path().join("dir_out")).unwrap();
        symlink(
            "/proc/self/root/etc/passwd",
            wd.root_path().join("proc_root"),
        )
        .unwrap();

        // 1. Traversal via `../`
        let err1 = read_file_safe(&wd, Path::new("../outside/secret.txt")).unwrap_err();
        assert_eq!(err1.code(), ErrorCode::PermissionDenied);

        let err1w = write_file_atomic_safe(&wd, Path::new("../outside/pwn"), b"x").unwrap_err();
        assert_eq!(err1w.code(), ErrorCode::PermissionDenied);

        // 2. Symlink escape (file symlink & directory symlink & `/proc/self/root`)
        let err2 = read_file_safe(&wd, Path::new("sub/link_out")).unwrap_err();
        assert_eq!(err2.code(), ErrorCode::PermissionDenied);

        let err2d = list_dir_safe(&wd, Path::new("dir_out"), 32).unwrap_err();
        assert_eq!(err2d.code(), ErrorCode::PermissionDenied);

        let err2p = read_file_safe(&wd, Path::new("proc_root")).unwrap_err();
        assert_eq!(err2p.code(), ErrorCode::PermissionDenied);

        // 3. Absolute path outside workdir
        let abs = outside.join("secret.txt");
        let err3 = read_file_safe(&wd, &abs).unwrap_err();
        assert_eq!(err3.code(), ErrorCode::PermissionDenied);
        let err3e = edit_file_safe(&wd, &abs, "top", "bad", false).unwrap_err();
        assert_eq!(err3e.code(), ErrorCode::PermissionDenied);

        // Legitimate confined accesses still work cleanly.
        assert_eq!(
            read_file_safe(&wd, Path::new("ok.txt")).unwrap(),
            b"hello safe\nline two\n"
        );
        write_file_atomic_safe(&wd, Path::new("sub/new.txt"), b"atomic").unwrap();
        assert_eq!(
            read_file_safe(&wd, Path::new("sub/new.txt")).unwrap(),
            b"atomic"
        );
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn per_file_lock_serializes_writers_across_handles() {
        let (base, _outside, wd) = mk_workdir("lock");
        let work = wd.root_path().to_path_buf();
        let locks = base.join("locks");
        let guard = acquire_file_lock(&wd, Path::new("ok.txt")).unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let work2 = work.clone();
        let locks2 = locks.clone();
        let t = std::thread::spawn(move || {
            let wd2 = WorkdirHandle::open(&work2, false, &locks2).unwrap();
            tx.send(()).unwrap();
            write_file_atomic_safe(&wd2, Path::new("ok.txt"), b"changed").unwrap();
        });
        rx.recv().unwrap();
        let busy =
            acquire_file_lock_with_timeout(&wd, Path::new("ok.txt"), Duration::from_millis(50))
                .err()
                .unwrap();
        assert_eq!(busy.code(), ErrorCode::Timeout);
        assert_eq!(
            read_file_safe(&wd, Path::new("ok.txt")).unwrap(),
            b"hello safe\nline two\n"
        );
        drop(guard);
        t.join().unwrap();
        assert_eq!(
            read_file_safe(&wd, Path::new("ok.txt")).unwrap(),
            b"changed"
        );
        let _ = fs::remove_dir_all(&base);
    }
}
