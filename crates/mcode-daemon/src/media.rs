//! Phase 4 media validation and optional external extractors.
//!
//! Blobs are validated by magic bytes and size, stored under the daemon state dir,
//! and handed to `mcd/1` clients as sealed `memfd`s over `SCM_RIGHTS`.

use std::collections::HashMap;
use std::ffi::OsStr;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::os::unix::io::{AsRawFd, OwnedFd};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mcode_core::mcd::ErrorCode;

use crate::error::{Error, Result};
use crate::sandbox::SandboxPlan;

pub const MAX_MEDIA_BYTES: usize = 16 * 1024 * 1024;
const MAX_MEDIA_TOTAL_BYTES: u64 = 256 * 1024 * 1024;
const MEDIA_TTL_MS: u64 = 24 * 60 * 60 * 1000;
const EXTRACT_TIMEOUT: Duration = Duration::from_secs(20);
static TMP_SEQ: AtomicU64 = AtomicU64::new(1);

struct TempDirGuard(PathBuf);

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn random_hex() -> Result<String> {
    let mut b = [0u8; 8];
    let mut off = 0;
    while off < b.len() {
        // SAFETY: valid buffer pointer/len for the `getrandom` syscall.
        let n = unsafe {
            libc::getrandom(
                b[off..].as_mut_ptr().cast::<libc::c_void>(),
                b.len() - off,
                0,
            )
        };
        if n > 0 {
            off += n as usize;
        } else if n < 0 && std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted
        {
            continue;
        } else {
            return Err(Error::Mcd(
                ErrorCode::Internal,
                "getrandom failed for extractor temp dir".into(),
            ));
        }
    }
    Ok(b.iter().map(|x| format!("{x:02x}")).collect())
}

fn read_capped_file(mut f: File) -> Result<Vec<u8>> {
    use std::io::{Seek, SeekFrom};
    f.seek(SeekFrom::Start(0))?;
    let mut out = Vec::new();
    f.take(MAX_MEDIA_BYTES as u64 + 1).read_to_end(&mut out)?;
    if out.len() > MAX_MEDIA_BYTES {
        return Err(Error::Mcd(
            ErrorCode::BadRequest,
            "extractor output too large".into(),
        ));
    }
    Ok(out)
}

fn read_capped(path: &Path) -> Result<Vec<u8>> {
    read_capped_file(File::open(path)?)
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

fn mtime_ms(md: &fs::Metadata) -> u64 {
    md.modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map_or(0, |d| d.as_millis() as u64)
}

fn sha256(bytes: &[u8]) -> [u8; 32] {
    let d = ring::digest::digest(&ring::digest::SHA256, bytes);
    let mut out = [0u8; 32];
    out.copy_from_slice(d.as_ref());
    out
}

fn create_private_file(path: &Path) -> Result<File> {
    Ok(OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)?)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MediaKind {
    Image,
    Pdf,
    Audio,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MediaInfo {
    pub kind: MediaKind,
    pub mime: &'static str,
    pub size: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MediaMeta {
    pub id: u64,
    pub kind: MediaKind,
    pub mime: &'static str,
    pub size: usize,
    pub sha256: [u8; 32],
}

fn is_expired(stored_ms: u64, now: u64, ttl_ms: u64) -> bool {
    ttl_ms > 0 && now.saturating_sub(stored_ms) > ttl_ms
}

/// Validates media magic bytes and the size ceiling (`16 MiB`).
pub fn validate_media(bytes: &[u8]) -> Result<MediaInfo> {
    if bytes.is_empty() {
        return Err(Error::Mcd(
            ErrorCode::BadRequest,
            "empty media payload".into(),
        ));
    }
    if bytes.len() > MAX_MEDIA_BYTES {
        return Err(Error::Mcd(
            ErrorCode::BadRequest,
            format!("media size {} exceeds {MAX_MEDIA_BYTES} bytes", bytes.len()),
        ));
    }
    let (kind, mime) = if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        (MediaKind::Image, "image/png")
    } else if bytes.starts_with(&[0xFF, 0xD8, 0xFF]) {
        (MediaKind::Image, "image/jpeg")
    } else if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        (MediaKind::Image, "image/gif")
    } else if bytes.len() >= 12 && &bytes[..4] == b"RIFF" && &bytes[8..12] == b"WEBP" {
        (MediaKind::Image, "image/webp")
    } else if bytes.starts_with(b"%PDF-") {
        (MediaKind::Pdf, "application/pdf")
    } else if bytes.starts_with(b"OggS") {
        (MediaKind::Audio, "audio/ogg")
    } else if bytes.starts_with(b"ID3")
        || (bytes.len() >= 3 && bytes[0] == 0xFF && (bytes[1] & 0xE0) == 0xE0)
    {
        (MediaKind::Audio, "audio/mpeg")
    } else if bytes.starts_with(b"fLaC") {
        (MediaKind::Audio, "audio/flac")
    } else if bytes.len() >= 12 && &bytes[..4] == b"RIFF" && &bytes[8..12] == b"WAVE" {
        (MediaKind::Audio, "audio/wav")
    } else {
        return Err(Error::Mcd(
            ErrorCode::Unsupported,
            "unrecognized media magic bytes (supported: PNG, JPEG, GIF, WEBP, PDF, Ogg, MP3, FLAC, WAV)"
                .into(),
        ));
    };
    Ok(MediaInfo {
        kind,
        mime,
        size: bytes.len(),
    })
}

/// Validates that `fd` is a regular file and reads at most `limit` bytes.
pub fn read_regular_fd_capped(fd: OwnedFd, limit: usize) -> Result<Vec<u8>> {
    // SAFETY: `fd` is open; `fstat` only writes into `st`.
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: valid open descriptor and valid `stat` output pointer.
    if unsafe { libc::fstat(fd.as_raw_fd(), &raw mut st) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    if (st.st_mode & libc::S_IFMT) != libc::S_IFREG {
        return Err(Error::Mcd(
            ErrorCode::BadRequest,
            "media descriptor must be a regular file (memfd or file)".into(),
        ));
    }
    if st.st_size > limit as libc::off_t {
        return Err(Error::Mcd(
            ErrorCode::BadRequest,
            format!("media size {} exceeds {limit} bytes", st.st_size),
        ));
    }
    let mut file = File::from(fd);
    let mut bytes = Vec::with_capacity((st.st_size as usize).min(limit));
    let mut take = std::io::Read::by_ref(&mut file).take(limit as u64 + 1);
    take.read_to_end(&mut bytes)?;
    if bytes.len() > limit {
        return Err(Error::Mcd(
            ErrorCode::BadRequest,
            format!("media size exceeds {limit} bytes"),
        ));
    }
    Ok(bytes)
}

/// Daemon-side media blob store (`<state_dir>/media/<id>.bin` + `<id>.sha256`).
pub struct MediaStore {
    dir: PathBuf,
    next_id: u64,
    entries: Vec<MediaMeta>,
    /// Client-provided display names for freshly ingested blobs (persisted into WAL on turn.send).
    names: HashMap<u64, String>,
    max_total_bytes: u64,
    ttl_ms: u64,
}

impl MediaStore {
    pub fn new(dir: PathBuf) -> Result<Self> {
        Self::with_limits(dir, MAX_MEDIA_TOTAL_BYTES, MEDIA_TTL_MS)
    }

    fn with_limits(dir: PathBuf, max_total_bytes: u64, ttl_ms: u64) -> Result<Self> {
        let now = now_ms();
        let mut next_id = 1u64;
        match fs::read_dir(&dir) {
            Ok(rd) => {
                for entry in rd {
                    let entry = entry?;
                    let name = entry.file_name();
                    let Some(name) = name.to_str() else {
                        continue;
                    };
                    if let Some(stem) = name.strip_suffix(".bin") {
                        if let Ok(id) = stem.parse::<u64>() {
                            next_id = next_id.max(id.saturating_add(1));
                        }
                        let path = entry.path();
                        let md = match fs::symlink_metadata(&path) {
                            Ok(m) => m,
                            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                            Err(e) => return Err(e.into()),
                        };
                        if md.is_file() && is_expired(mtime_ms(&md), now, ttl_ms) {
                            let _ = fs::remove_file(&path);
                            let _ = fs::remove_file(dir.join(format!("{stem}.sha256")));
                        }
                    } else if name.ends_with(".tmp") {
                        let path = entry.path();
                        if fs::symlink_metadata(&path).is_ok_and(|m| m.is_file()) {
                            let _ = fs::remove_file(path);
                        }
                    }
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        Ok(Self {
            dir,
            next_id,
            entries: Vec::new(),
            names: HashMap::new(),
            max_total_bytes,
            ttl_ms,
        })
    }

    fn ensure_dir(&self) -> Result<()> {
        fs::create_dir_all(&self.dir)?;
        fs::set_permissions(&self.dir, fs::Permissions::from_mode(0o700))?;
        Ok(())
    }

    /// Deletes expired blobs on disk and returns live accounted bytes (blob + 32 B sidecar).
    fn sweep_expired(&mut self, now: u64) -> Result<u64> {
        let mut used = 0u64;
        match fs::read_dir(&self.dir) {
            Ok(rd) => {
                for entry in rd {
                    let entry = entry?;
                    let name = entry.file_name();
                    let Some(name) = name.to_str() else {
                        continue;
                    };
                    let Some(stem) = name.strip_suffix(".bin") else {
                        continue;
                    };
                    let path = entry.path();
                    let md = match fs::symlink_metadata(&path) {
                        Ok(m) => m,
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                        Err(e) => return Err(e.into()),
                    };
                    if !md.is_file() {
                        continue;
                    }
                    if is_expired(mtime_ms(&md), now, self.ttl_ms)
                        && match fs::remove_file(&path) {
                            Ok(()) => true,
                            Err(e) => e.kind() == std::io::ErrorKind::NotFound,
                        }
                    {
                        let _ = fs::remove_file(self.dir.join(format!("{stem}.sha256")));
                        if let Ok(id) = stem.parse::<u64>() {
                            self.entries.retain(|m| m.id != id);
                            self.names.remove(&id);
                        }
                        continue;
                    }
                    used = used.saturating_add(md.len()).saturating_add(32);
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        Ok(used)
    }

    fn read_checksum(dir: &Path, id: u64) -> Result<Option<[u8; 32]>> {
        let path = dir.join(format!("{id}.sha256"));
        let mut f = match OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(&path)
        {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        if !f.metadata()?.is_file() {
            return Err(Error::Mcd(
                ErrorCode::Internal,
                "stored media checksum is not a regular file".into(),
            ));
        }
        let mut raw = Vec::with_capacity(33);
        std::io::Read::by_ref(&mut f)
            .take(33)
            .read_to_end(&mut raw)?;
        if raw.len() != 32 {
            return Err(Error::Mcd(
                ErrorCode::Internal,
                "stored media checksum is malformed".into(),
            ));
        }
        let mut h = [0u8; 32];
        h.copy_from_slice(&raw);
        Ok(Some(h))
    }

    /// Validates and persists a media blob; returns metadata only.
    #[cfg(test)]
    pub fn insert(&mut self, bytes: &[u8]) -> Result<MediaMeta> {
        self.insert_named(bytes, None)
    }

    /// Same as `insert`, optionally recording a bounded display name for `turn.send`.
    pub fn insert_named(&mut self, bytes: &[u8], name: Option<&str>) -> Result<MediaMeta> {
        let info = validate_media(bytes)?;
        self.ensure_dir()?;
        let used = self.sweep_expired(now_ms())?;
        if used.saturating_add(bytes.len() as u64).saturating_add(32) > self.max_total_bytes {
            return Err(Error::Mcd(
                ErrorCode::BadRequest,
                format!(
                    "media storage quota exceeded ({} bytes)",
                    self.max_total_bytes
                ),
            ));
        }
        let id = self.next_id;
        let path = self.dir.join(format!("{id}.bin"));
        let tmp = self.dir.join(format!("{id}.tmp"));
        let hash = sha256(bytes);
        let write_res = (|| -> Result<()> {
            let mut f = OpenOptions::new()
                .create_new(true)
                .write(true)
                .mode(0o600)
                .custom_flags(libc::O_NOFOLLOW)
                .open(&tmp)?;
            f.write_all(bytes)?;
            f.sync_all()?;
            Ok(())
        })();
        if let Err(e) = write_res {
            let _ = fs::remove_file(&tmp);
            return Err(e);
        }
        if let Err(e) = fs::rename(&tmp, &path) {
            let _ = fs::remove_file(&tmp);
            return Err(e.into());
        }
        let side = self.dir.join(format!("{id}.sha256"));
        let side_tmp = self.dir.join(format!("{id}.sha256.tmp"));
        let side_res = (|| -> std::io::Result<()> {
            let mut f = OpenOptions::new()
                .create_new(true)
                .write(true)
                .mode(0o600)
                .custom_flags(libc::O_NOFOLLOW)
                .open(&side_tmp)?;
            f.write_all(&hash)?;
            f.sync_all()?;
            fs::rename(&side_tmp, &side)?;
            File::open(&self.dir)?.sync_all()
        })();
        if let Err(e) = side_res {
            let _ = fs::remove_file(&side_tmp);
            let _ = fs::remove_file(&side);
            let _ = fs::remove_file(&path);
            return Err(e.into());
        }
        let meta = MediaMeta {
            id,
            kind: info.kind,
            mime: info.mime,
            size: info.size,
            sha256: hash,
        };
        self.next_id = self.next_id.saturating_add(1);
        self.entries.push(meta);
        if let Some(n) = name.map(str::trim).filter(|n| !n.is_empty())
            && n.len() <= 255
        {
            self.names.insert(id, n.to_string());
        }
        Ok(meta)
    }

    /// Returns the display name recorded for `media_id`, if any.
    #[must_use]
    pub fn name_of(&self, media_id: u64) -> Option<String> {
        self.names.get(&media_id).cloned()
    }

    /// Returns a previously ingested blob and its metadata.
    pub fn fetch(&mut self, media_id: u64) -> Result<(Vec<u8>, MediaMeta)> {
        let known = self.entries.iter().find(|m| m.id == media_id).copied();
        let path = self.dir.join(format!("{media_id}.bin"));
        let mut f = match OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(&path)
        {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && known.is_none() => {
                return Err(Error::Mcd(
                    ErrorCode::NotFound,
                    format!("no such media_id {media_id}"),
                ));
            }
            Err(e) => return Err(e.into()),
        };
        let md = f.metadata()?;
        if !md.is_file() {
            return Err(Error::Mcd(
                ErrorCode::BadRequest,
                "stored media is not a regular file".into(),
            ));
        }
        if is_expired(mtime_ms(&md), now_ms(), self.ttl_ms) {
            drop(f);
            let _ = fs::remove_file(&path);
            let _ = fs::remove_file(self.dir.join(format!("{media_id}.sha256")));
            self.entries.retain(|m| m.id != media_id);
            self.names.remove(&media_id);
            return Err(Error::Mcd(
                ErrorCode::NotFound,
                format!("no such media_id {media_id}"),
            ));
        }
        let mut bytes = Vec::with_capacity(known.map_or(0, |m| m.size));
        std::io::Read::by_ref(&mut f)
            .take(MAX_MEDIA_BYTES as u64 + 1)
            .read_to_end(&mut bytes)?;
        if bytes.len() > MAX_MEDIA_BYTES {
            return Err(Error::Mcd(
                ErrorCode::BadRequest,
                "stored media too large".into(),
            ));
        }
        let info = validate_media(&bytes)?;
        let hash = sha256(&bytes);
        let Some(expected) = Self::read_checksum(&self.dir, media_id)? else {
            return Err(Error::Mcd(
                ErrorCode::Internal,
                "stored media checksum missing".into(),
            ));
        };
        if expected != hash {
            return Err(Error::Mcd(
                ErrorCode::Internal,
                "stored media changed".into(),
            ));
        }
        if let Some(m) = known {
            if info.mime != m.mime || info.size != m.size || hash != m.sha256 {
                return Err(Error::Mcd(
                    ErrorCode::Internal,
                    "stored media changed".into(),
                ));
            }
            return Ok((bytes, m));
        }
        let meta = MediaMeta {
            id: media_id,
            kind: info.kind,
            mime: info.mime,
            size: info.size,
            sha256: hash,
        };
        Ok((bytes, meta))
    }
}

/// Resolves an executable by scanning `path_var` (no shell, no PATH injection).
#[must_use]
pub fn resolve_tool_in(tool: &str, path_var: Option<&OsStr>) -> Option<PathBuf> {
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

fn missing_tool_error(tool: &str, hint: &str) -> Error {
    Error::Mcd(
        ErrorCode::Unsupported,
        format!("missing extractor `{tool}` in PATH; install {hint}"),
    )
}

fn run_extractor(
    tool: &str,
    args: &[&str],
    input: &[u8],
    workdir: &Path,
    path_var: Option<&OsStr>,
) -> Result<Vec<u8>> {
    let tool_path =
        resolve_tool_in(tool, path_var).ok_or_else(|| missing_tool_error(tool, hint_for(tool)))?;
    let mut plan = SandboxPlan::prepare(workdir, false)?;
    if let Some(parent) = tool_path.parent() {
        plan.add_ro_path(parent)?;
    }
    // Unpredictable owner-only dir in the system temp base plus O_EXCL|O_NOFOLLOW
    // files: an untrusted workdir cannot pre-create symlinks for the extractor's
    // stdout/stderr (the child inherits them as open fds; Landlock need not see the path).
    let tmp_base = std::env::temp_dir();
    let mut tmpdir = None;
    for attempt in 0..8u8 {
        let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let cand = tmp_base.join(format!(
            "mcode-media-{}-{}-{seq}-{attempt}",
            std::process::id(),
            random_hex()?
        ));
        match fs::DirBuilder::new().mode(0o700).create(&cand) {
            Ok(()) => {
                tmpdir = Some(cand);
                break;
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e.into()),
        }
    }
    let guard = TempDirGuard(tmpdir.ok_or(Error::Mcd(
        ErrorCode::Internal,
        "could not create private extractor temp dir".into(),
    ))?);
    let out_path = guard.0.join("stdout");
    let err_path = guard.0.join("stderr");
    let out_file = create_private_file(&out_path)?;
    let err_file = create_private_file(&err_path)?;

    let mut cmd = Command::new(&tool_path);
    cmd.args(args)
        .current_dir(workdir)
        .env_clear()
        .env("PATH", path_var.unwrap_or_default())
        .stdin(Stdio::piped())
        .stdout(Stdio::from(out_file))
        .stderr(Stdio::from(err_file));
    let plan_for_child = plan.clone();
    // SAFETY: `confine_child_in_pre_exec` is allocation-free and async-signal-safe.
    unsafe {
        cmd.pre_exec(move || plan_for_child.confine_child_in_pre_exec());
    }
    let mut child = cmd.spawn()?;
    let writer = child.stdin.take().map(|mut stdin| {
        let input = input.to_vec();
        std::thread::spawn(move || {
            let _ = stdin.write_all(&input);
        })
    });
    let pgid = child.id() as i32;
    let waited = crate::sandbox::wait_with_timeout(&mut child, EXTRACT_TIMEOUT, || false);
    if waited.is_err() {
        let _ = child.kill();
        let _ = child.wait();
    }
    // Reap any forked descendants still holding the stdin pipe so `join` cannot block.
    // SAFETY: child was spawned with `setpgid(0, 0)` in the sandbox pre-exec.
    unsafe {
        libc::kill(-pgid, libc::SIGKILL);
    }
    if let Some(handle) = writer {
        let _ = handle.join();
    }
    let (code, killed) = waited?;
    if killed {
        return Err(Error::Mcd(
            ErrorCode::Timeout,
            format!(
                "extractor `{tool}` timed out after {}s",
                EXTRACT_TIMEOUT.as_secs()
            ),
        ));
    }
    if code != Some(0) {
        let err = read_capped(&err_path).unwrap_or_default();
        let stderr = String::from_utf8_lossy(&err);
        return Err(Error::Mcd(
            ErrorCode::BadRequest,
            format!(
                "extractor `{tool}` failed (status {:?}): {}",
                code,
                stderr.chars().take(200).collect::<String>()
            ),
        ));
    }
    read_capped(&out_path)
}

fn hint_for(tool: &str) -> &'static str {
    match tool {
        "pdftotext" => "poppler-utils (provides pdftotext)",
        "ffmpeg" => "ffmpeg",
        "grim" => "grim (Wayland screenshot tool)",
        "scrot" => "scrot (X11 screenshot tool)",
        _ => "the required package",
    }
}

/// Optional local text extraction for PDF/audio (`pdftotext`, `ffmpeg`).
pub fn extract_text_in(
    kind: MediaKind,
    bytes: &[u8],
    workdir: &Path,
    path_var: Option<&OsStr>,
) -> Result<String> {
    let (tool, args): (&str, &[&str]) = match kind {
        MediaKind::Pdf => ("pdftotext", &["-layout", "-", "-"]),
        MediaKind::Audio => (
            "ffmpeg",
            &[
                "-nostdin",
                "-hide_banner",
                "-loglevel",
                "error",
                "-i",
                "pipe:0",
                "-f",
                "ffmetadata",
                "-",
            ],
        ),
        MediaKind::Image => {
            return Err(Error::Mcd(
                ErrorCode::Unsupported,
                "image extraction is not text; pass through as image media".into(),
            ));
        }
    };
    let out = run_extractor(tool, args, bytes, workdir, path_var)?;
    Ok(String::from_utf8_lossy(&out).into_owned())
}

/// Extracts text using the process `PATH`.
pub fn extract_text(kind: MediaKind, bytes: &[u8], workdir: &Path) -> Result<String> {
    let path = std::env::var_os("PATH");
    extract_text_in(kind, bytes, workdir, path.as_deref())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::OnceLock;

    fn tmp_workdir() -> PathBuf {
        static BASE: OnceLock<PathBuf> = OnceLock::new();
        let base = BASE.get_or_init(|| {
            let p = std::env::temp_dir().join(format!("mcode-media-test-{}", std::process::id()));
            fs::create_dir_all(&p).unwrap();
            p
        });
        let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let d = base.join(format!("w{seq}"));
        fs::create_dir_all(&d).unwrap();
        d
    }

    #[test]
    fn magic_bytes_accept_known_formats_and_reject_unknown() {
        assert_eq!(
            validate_media(b"\x89PNG\r\n\x1a\nrest").unwrap().mime,
            "image/png"
        );
        assert_eq!(
            validate_media(&[0xFF, 0xD8, 0xFF, 0xE0]).unwrap().mime,
            "image/jpeg"
        );
        assert_eq!(validate_media(b"GIF89a").unwrap().mime, "image/gif");
        assert_eq!(
            validate_media(b"RIFF\0\0\0\0WEBP").unwrap().mime,
            "image/webp"
        );
        assert_eq!(
            validate_media(b"%PDF-1.7\n").unwrap().mime,
            "application/pdf"
        );
        assert_eq!(validate_media(b"OggS\0").unwrap().mime, "audio/ogg");
        assert_eq!(validate_media(b"ID3\x04").unwrap().mime, "audio/mpeg");
        assert_eq!(validate_media(b"fLaC\0").unwrap().mime, "audio/flac");
        assert_eq!(
            validate_media(b"RIFF\0\0\0\0WAVE").unwrap().mime,
            "audio/wav"
        );
        let err = validate_media(b"not media").unwrap_err();
        assert_eq!(err.code(), ErrorCode::Unsupported);
    }

    #[test]
    fn size_cap_is_enforced() {
        let mut big = vec![0u8; MAX_MEDIA_BYTES + 1];
        big[..8].copy_from_slice(b"\x89PNG\r\n\x1a\n");
        let err = validate_media(&big).unwrap_err();
        assert_eq!(err.code(), ErrorCode::BadRequest);
    }

    #[test]
    fn non_regular_fd_is_rejected() {
        let (tx, _rx) = std::os::unix::net::UnixStream::pair().unwrap();
        let dup = tx.try_clone().unwrap();
        let fd: OwnedFd = dup.into();
        let err = read_regular_fd_capped(fd, 1024).unwrap_err();
        assert_eq!(err.code(), ErrorCode::BadRequest);
    }

    #[test]
    fn missing_extractor_returns_actionable_unsupported() {
        let wd = tmp_workdir();
        let err = extract_text_in(
            MediaKind::Pdf,
            b"%PDF-1.7\n",
            &wd,
            Some(OsStr::new("/nonexistent-bin-dir")),
        )
        .unwrap_err();
        assert_eq!(err.code(), ErrorCode::Unsupported);
        let msg = err.to_string();
        assert!(
            msg.contains("pdftotext") && msg.contains("poppler-utils"),
            "{msg}"
        );
        let audio_err = extract_text_in(
            MediaKind::Audio,
            b"OggS\0",
            &wd,
            Some(OsStr::new("/nonexistent-bin-dir")),
        )
        .unwrap_err();
        assert_eq!(audio_err.code(), ErrorCode::Unsupported);
        assert!(audio_err.to_string().contains("ffmpeg"), "{audio_err}");
    }

    static EXTRACTOR_TMP_SCAN_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    #[test]
    fn extractor_runs_confined_and_returns_stdout() {
        use std::os::unix::fs::PermissionsExt;
        let _tmp_scan_guard = EXTRACTOR_TMP_SCAN_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let wd = tmp_workdir();
        let _wd_guard = TempDirGuard(wd.clone());
        let bin = wd.join("bin");
        fs::create_dir_all(&bin).unwrap();
        let tool = bin.join("pdftotext");
        fs::write(&tool, "#!/bin/sh\ncat\n").unwrap();
        fs::set_permissions(&tool, fs::Permissions::from_mode(0o755)).unwrap();
        let path = format!("{}:/usr/bin:/bin", bin.display());
        let out = extract_text_in(
            MediaKind::Pdf,
            b"%PDF-1.7\nhello-extract",
            &wd,
            Some(OsStr::new(&path)),
        )
        .unwrap();
        assert_eq!(out, "%PDF-1.7\nhello-extract");
        let pid_prefix = format!("mcode-media-{}-", std::process::id());
        let sys_leftovers: Vec<_> = fs::read_dir(std::env::temp_dir())
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().starts_with(&pid_prefix))
            .collect();
        assert!(
            sys_leftovers.is_empty(),
            "extractor temp dirs in temp_dir must be cleaned: {sys_leftovers:?}"
        );
        let wd_leftovers: Vec<_> = fs::read_dir(&wd)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| {
                let name = e.file_name();
                let s = name.to_string_lossy();
                s.starts_with(".mcode-media-") || s.starts_with("mcode-media-")
            })
            .collect();
        assert!(
            wd_leftovers.is_empty(),
            "workdir must never contain extractor temp dirs: {wd_leftovers:?}"
        );
    }

    #[test]
    fn extractor_output_over_cap_is_rejected() {
        use std::os::unix::fs::PermissionsExt;
        let _tmp_scan_guard = EXTRACTOR_TMP_SCAN_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let wd = tmp_workdir();
        let _guard = TempDirGuard(wd.clone());
        let bin = wd.join("bin");
        fs::create_dir_all(&bin).unwrap();
        let big = wd.join("big.bin");
        fs::write(&big, vec![b'x'; MAX_MEDIA_BYTES + 1]).unwrap();
        let tool = bin.join("pdftotext");
        fs::write(&tool, format!("#!/bin/sh\ncat '{}'\n", big.display())).unwrap();
        fs::set_permissions(&tool, fs::Permissions::from_mode(0o755)).unwrap();
        let path = format!("{}:/usr/bin:/bin", bin.display());
        let err = extract_text_in(MediaKind::Pdf, b"%PDF-1.7\n", &wd, Some(OsStr::new(&path)))
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::BadRequest);
        assert!(err.to_string().contains("too large"), "{err}");
    }

    #[test]
    fn media_store_rehydrates_persisted_blobs_and_continues_ids() {
        let wd = tmp_workdir();
        let dir = wd.join("media");
        let mut first = MediaStore::new(dir.clone()).unwrap();
        let meta = first.insert(b"\x89PNG\r\n\x1a\npayload").unwrap();
        drop(first);

        let mut second = MediaStore::new(dir).unwrap();
        let (bytes, got) = second.fetch(meta.id).unwrap();
        assert_eq!(bytes, b"\x89PNG\r\n\x1a\npayload");
        assert_eq!(got, meta);

        let next = second.insert(&[0xFF, 0xD8, 0xFF, 0xE0]).unwrap();
        assert_eq!(next.id, meta.id + 1);
        assert_eq!(
            second.fetch(meta.id).unwrap().0,
            b"\x89PNG\r\n\x1a\npayload"
        );
        assert_eq!(second.fetch(999).unwrap_err().code(), ErrorCode::NotFound);
    }

    #[test]
    fn media_store_records_bounded_display_names() {
        let wd = tmp_workdir();
        let mut store = MediaStore::new(wd.join("media")).unwrap();
        let a = store
            .insert_named(b"\x89PNG\r\n\x1a\npayload", Some("  photo.png  "))
            .unwrap();
        assert_eq!(store.name_of(a.id).as_deref(), Some("photo.png"));

        let b = store
            .insert_named(b"\x89PNG\r\n\x1a\npayload", Some("   "))
            .unwrap();
        assert_eq!(store.name_of(b.id), None);

        let long = "x".repeat(256);
        let c = store
            .insert_named(b"\x89PNG\r\n\x1a\npayload", Some(&long))
            .unwrap();
        assert_eq!(store.name_of(c.id), None);
    }

    #[test]
    fn media_store_fetch_rejects_symlink_blob() {
        let wd = tmp_workdir();
        let dir = wd.join("media");
        fs::create_dir_all(&dir).unwrap();
        let real = wd.join("real.png");
        fs::write(&real, b"\x89PNG\r\n\x1a\npayload").unwrap();
        std::os::unix::fs::symlink(&real, dir.join("1.bin")).unwrap();
        let mut store = MediaStore::new(dir).unwrap();
        assert!(store.fetch(1).is_err());
    }

    #[test]
    fn media_store_roundtrips_and_rejects_unknown_id() {
        let wd = tmp_workdir();
        let mut store = MediaStore::new(wd.join("media")).unwrap();
        let meta = store.insert(b"\x89PNG\r\n\x1a\npayload").unwrap();
        assert_eq!(meta.mime, "image/png");
        let (bytes, got) = store.fetch(meta.id).unwrap();
        assert_eq!(bytes, b"\x89PNG\r\n\x1a\npayload");
        assert_eq!(got, meta);
        assert_eq!(store.fetch(999).unwrap_err().code(), ErrorCode::NotFound);
    }

    #[test]
    fn media_store_enforces_total_quota() {
        let wd = tmp_workdir();
        let dir = wd.join("media");
        let mut store = MediaStore::with_limits(dir, 60, MEDIA_TTL_MS).unwrap();
        let blob = b"\x89PNG\r\n\x1a\n1234";
        store.insert(blob).unwrap();
        let err = store.insert(blob).unwrap_err();
        assert_eq!(err.code(), ErrorCode::BadRequest);
        assert!(err.to_string().contains("quota"), "{err}");
        assert_eq!(store.fetch(1).unwrap().0, blob);
        assert_eq!(store.fetch(2).unwrap_err().code(), ErrorCode::NotFound);
    }

    #[test]
    fn media_store_expires_blobs_after_ttl() {
        let wd = tmp_workdir();
        let dir = wd.join("media");
        let mut store = MediaStore::with_limits(dir.clone(), 1024, 1).unwrap();
        let meta = store.insert(b"\x89PNG\r\n\x1a\nold").unwrap();
        std::thread::sleep(Duration::from_millis(10));
        let err = store.fetch(meta.id).unwrap_err();
        assert_eq!(err.code(), ErrorCode::NotFound);
        assert!(!dir.join(format!("{}.bin", meta.id)).exists());
        assert!(!dir.join(format!("{}.sha256", meta.id)).exists());
    }

    #[test]
    fn media_store_detects_content_tamper_same_magic_and_size() {
        let wd = tmp_workdir();
        let dir = wd.join("media");
        let mut store = MediaStore::new(dir.clone()).unwrap();
        let meta = store.insert(b"\x89PNG\r\n\x1a\nAAAA").unwrap();
        let path = dir.join(format!("{}.bin", meta.id));
        fs::write(&path, b"\x89PNG\r\n\x1a\nBBBB").unwrap();
        let err = store.fetch(meta.id).unwrap_err();
        assert_eq!(err.code(), ErrorCode::Internal);
        assert!(err.to_string().contains("stored media changed"), "{err}");
        let mut rehydrated = MediaStore::new(dir.clone()).unwrap();
        let err = rehydrated.fetch(meta.id).unwrap_err();
        assert_eq!(err.code(), ErrorCode::Internal);
        fs::remove_file(dir.join(format!("{}.sha256", meta.id))).unwrap();
        let err = store.fetch(meta.id).unwrap_err();
        assert_eq!(err.code(), ErrorCode::Internal);
        assert!(err.to_string().contains("checksum missing"), "{err}");
        let mut rehydrated2 = MediaStore::new(dir).unwrap();
        let err = rehydrated2.fetch(meta.id).unwrap_err();
        assert_eq!(err.code(), ErrorCode::Internal);
        assert!(err.to_string().contains("checksum missing"), "{err}");
    }
}
