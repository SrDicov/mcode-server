//! Phase 2 IPC primitives: sealed `memfd_create` (`write(2)` before `F_SEAL_WRITE` — never
//! `MAP_SHARED` while writable), `SCM_RIGHTS` fd passing (`sendmsg`/`recvmsg`), and
//! `permissions.prompt` / `permissions.reply` state machine with timeout & idempotency.

use std::collections::VecDeque;
use std::ffi::CString;
use std::io;
use std::os::unix::io::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::time::{Duration, Instant};

use mcode_core::mcd::PermissionDecision;

use crate::error::{Error, Result};

const MAX_SEEN_PERMISSION_IDS: usize = 512;

/// Creates an immutable anonymous `memfd` populated via `write(2)` BEFORE adding
/// `F_SEAL_WRITE | F_SEAL_SHRINK | F_SEAL_GROW | F_SEAL_SEAL` so the kernel never returns `EBUSY`.
pub fn create_sealed_memfd(label: &str, payload: &[u8]) -> Result<OwnedFd> {
    let cname = CString::new(label)
        .unwrap_or_else(|_| CString::new("mcode-blob").expect("static ascii label"));
    // SAFETY: `cname` is NUL-terminated; `MFD_CLOEXEC | MFD_ALLOW_SEALING` allows subsequent sealing.
    let raw =
        unsafe { libc::memfd_create(cname.as_ptr(), libc::MFD_CLOEXEC | libc::MFD_ALLOW_SEALING) };
    if raw < 0 {
        return Err(io::Error::last_os_error().into());
    }
    // SAFETY: freshly created owning `memfd`.
    let fd = unsafe { OwnedFd::from_raw_fd(raw) };

    let mut written = 0usize;
    while written < payload.len() {
        let rem = &payload[written..];
        // SAFETY: valid open writable `fd` and live slice `rem`.
        let n = unsafe {
            libc::write(
                fd.as_raw_fd(),
                rem.as_ptr().cast::<libc::c_void>(),
                rem.len(),
            )
        };
        if n < 0 {
            let e = io::Error::last_os_error();
            if e.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(e.into());
        }
        if n == 0 {
            return Err(io::Error::new(io::ErrorKind::WriteZero, "memfd write zero").into());
        }
        written += n as usize;
    }

    // Rewind so any recipient starts reading at offset 0.
    // SAFETY: seek on owned memfd descriptor.
    if unsafe { libc::lseek(fd.as_raw_fd(), 0, libc::SEEK_SET) } < 0 {
        return Err(io::Error::last_os_error().into());
    }

    let seals = libc::F_SEAL_WRITE | libc::F_SEAL_SHRINK | libc::F_SEAL_GROW | libc::F_SEAL_SEAL;
    // SAFETY: no writable `MAP_SHARED` mapping exists because data was written via `write(2)`.
    if unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_ADD_SEALS, seals) } != 0 {
        return Err(Error::Protocol(format!(
            "memfd F_ADD_SEALS failed: {}",
            io::Error::last_os_error()
        )));
    }
    Ok(fd)
}

/// Sends `payload` alongside one file descriptor via `SCM_RIGHTS`.
pub fn send_fd_with_bytes(sock_fd: RawFd, payload: &[u8], attached_fd: RawFd) -> io::Result<usize> {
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
    // SAFETY: `CMSG_SPACE` sizing matches one `RawFd` control header cleanly.
    let cmsg_len = unsafe { libc::CMSG_SPACE(std::mem::size_of::<RawFd>() as u32) as usize };
    let mut cbuf = vec![0u8; cmsg_len];

    // SAFETY: zero-initialized `msghdr` populated cleanly with valid `iov` and control buffer.
    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = &raw mut iov;
    msg.msg_iovlen = 1;
    msg.msg_control = cbuf.as_mut_ptr().cast::<libc::c_void>();
    msg.msg_controllen = cbuf.len() as _;

    // SAFETY: `msg` has aligned control buffer for `CMSG_FIRSTHDR` / `CMSG_DATA`.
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

    loop {
        // SAFETY: `sock_fd` is an open connected Unix stream socket.
        let n = unsafe { libc::sendmsg(sock_fd, &raw const msg, libc::MSG_NOSIGNAL) };
        if n >= 0 {
            return Ok(n as usize);
        }
        let e = io::Error::last_os_error();
        if e.kind() != io::ErrorKind::Interrupted {
            return Err(e);
        }
    }
}

/// Receives payload bytes and any attached `SCM_RIGHTS` file descriptors cleanly.
pub fn recv_bytes_with_fds(sock_fd: RawFd, buf: &mut [u8]) -> io::Result<(usize, Vec<OwnedFd>)> {
    let mut iov = libc::iovec {
        iov_base: buf.as_mut_ptr().cast::<libc::c_void>(),
        iov_len: buf.len(),
    };
    // SAFETY: `CMSG_SPACE` for up to 4 descriptors.
    let cmsg_len = unsafe { libc::CMSG_SPACE((std::mem::size_of::<RawFd>() * 4) as u32) as usize };
    let mut cbuf = vec![0u8; cmsg_len];

    // SAFETY: zero-initialized `msghdr` with mutable `iov` and control space.
    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = &raw mut iov;
    msg.msg_iovlen = 1;
    msg.msg_control = cbuf.as_mut_ptr().cast::<libc::c_void>();
    msg.msg_controllen = cbuf.len() as _;

    let n = loop {
        // SAFETY: valid open Unix socket descriptor.
        let r = unsafe { libc::recvmsg(sock_fd, &raw mut msg, libc::MSG_CMSG_CLOEXEC) };
        if r >= 0 {
            break r as usize;
        }
        let e = io::Error::last_os_error();
        if e.kind() != io::ErrorKind::Interrupted {
            return Err(e);
        }
    };

    let truncated = msg.msg_flags & libc::MSG_CTRUNC != 0;
    let mut fds = Vec::new();
    // SAFETY: iterating control headers populated by kernel inside `msg`.
    unsafe {
        let mut hdr = libc::CMSG_FIRSTHDR(&raw mut msg);
        while !hdr.is_null() {
            if (*hdr).cmsg_level == libc::SOL_SOCKET && (*hdr).cmsg_type == libc::SCM_RIGHTS {
                let hdr_len = (*hdr).cmsg_len as usize;
                let base_len = libc::CMSG_LEN(0) as usize;
                let data_bytes = hdr_len.saturating_sub(base_len);
                let count = data_bytes / std::mem::size_of::<RawFd>();
                let ptr = libc::CMSG_DATA(hdr);
                for idx in 0..count {
                    let mut raw_fd: RawFd = -1;
                    std::ptr::copy_nonoverlapping(
                        ptr.add(idx * std::mem::size_of::<RawFd>()),
                        (&raw mut raw_fd).cast::<u8>(),
                        std::mem::size_of::<RawFd>(),
                    );
                    if raw_fd >= 0 {
                        fds.push(OwnedFd::from_raw_fd(raw_fd));
                    }
                }
            }
            hdr = libc::CMSG_NXTHDR(&raw mut msg, hdr);
        }
    }
    if truncated {
        drop(fds);
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "SCM_RIGHTS control data truncated",
        ));
    }
    Ok((n, fds))
}

/// Pending interactive `ask` tool waiting for `permissions.reply`.
#[derive(Clone, Debug)]
pub struct PendingPermission {
    pub permission_id: u64,
    pub session_id: u64,
    pub turn_id: u64,
    pub call_id: String,
    pub tool: String,
    pub subject: String,
    pub expires_at: Instant,
}

/// Outcome of submitting a `permissions.reply`.
#[derive(Debug)]
pub enum ReplyOutcome {
    Resolved(PendingPermission, PermissionDecision),
    AlreadyHandled,
    NotFound,
}

/// Tracks interactive `permissions.prompt` requests with bounded timeouts and idempotency.
#[derive(Default)]
pub struct PermissionBroker {
    next_id: u64,
    pending: Vec<PendingPermission>,
    resolved_ids: VecDeque<u64>,
}

impl PermissionBroker {
    #[must_use]
    pub const fn new() -> Self {
        Self {
            next_id: 1,
            pending: Vec::new(),
            resolved_ids: VecDeque::new(),
        }
    }

    /// Registers a new interactive permission prompt with bounded TTL `timeout_s`.
    pub fn insert(
        &mut self,
        session_id: u64,
        turn_id: u64,
        call_id: String,
        tool: String,
        subject: String,
        timeout_s: u32,
    ) -> (u64, u64) {
        let id = self.next_id;
        self.next_id = self.next_id.saturating_add(1);
        let ttl = Duration::from_secs(u64::from(timeout_s.max(1)));
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let expires_at_ms = now_ms.saturating_add(ttl.as_millis() as u64);
        self.pending.push(PendingPermission {
            permission_id: id,
            session_id,
            turn_id,
            call_id,
            tool,
            subject,
            expires_at: Instant::now() + ttl,
        });
        (id, expires_at_ms)
    }

    /// Lists active pending prompts (`permissions.get`).
    #[must_use]
    pub fn pending(&self) -> &[PendingPermission] {
        &self.pending
    }

    /// Nearest prompt expiration deadline for `epoll_wait` calculation.
    #[must_use]
    pub fn next_deadline(&self) -> Option<Instant> {
        self.pending.iter().map(|p| p.expires_at).min()
    }

    fn record_handled(&mut self, id: u64) {
        if self.resolved_ids.len() >= MAX_SEEN_PERMISSION_IDS {
            self.resolved_ids.pop_front();
        }
        self.resolved_ids.push_back(id);
    }

    /// Applies `permissions.reply` once; duplicates return `AlreadyHandled` (idempotent).
    pub fn reply(&mut self, permission_id: u64, decision: PermissionDecision) -> ReplyOutcome {
        if let Some(pos) = self
            .pending
            .iter()
            .position(|p| p.permission_id == permission_id)
        {
            let entry = self.pending.swap_remove(pos);
            self.record_handled(permission_id);
            return ReplyOutcome::Resolved(entry, decision);
        }
        if self.resolved_ids.contains(&permission_id) {
            return ReplyOutcome::AlreadyHandled;
        }
        ReplyOutcome::NotFound
    }

    /// Removes and returns expired prompts (auto-deny fail-closed).
    pub fn take_expired(&mut self, now: Instant) -> Vec<PendingPermission> {
        let mut out = Vec::new();
        let mut idx = 0usize;
        while idx < self.pending.len() {
            if now >= self.pending[idx].expires_at {
                let item = self.pending.swap_remove(idx);
                self.record_handled(item.permission_id);
                out.push(item);
            } else {
                idx += 1;
            }
        }
        out
    }

    /// Removes all pending prompts tied to a cancelled/draining turn.
    pub fn cancel_for_turn(
        &mut self,
        session_id: u64,
        turn_id: Option<u64>,
    ) -> Vec<PendingPermission> {
        let mut out = Vec::new();
        let mut idx = 0usize;
        while idx < self.pending.len() {
            let matches = self.pending[idx].session_id == session_id
                && turn_id.is_none_or(|t| self.pending[idx].turn_id == t);
            if matches {
                let item = self.pending.swap_remove(idx);
                self.record_handled(item.permission_id);
                out.push(item);
            } else {
                idx += 1;
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;
    use std::os::unix::net::UnixStream;

    #[test]
    fn sealed_memfd_and_scm_rights_enforce_eperm_on_sender_and_receiver() {
        let payload = vec![b'A'; 20 * 1024];
        // 1. Write via write(2) before sealing -> F_ADD_SEALS(F_SEAL_WRITE) must NOT return EBUSY.
        let memfd = create_sealed_memfd("gate3", &payload).expect("seal memfd without EBUSY");

        // 2. Sender attempting write(2) after sealing must fail with EPERM.
        // SAFETY: valid open memfd; writing must fail with EPERM.
        let rc_sender =
            unsafe { libc::write(memfd.as_raw_fd(), b"x".as_ptr().cast::<libc::c_void>(), 1) };
        assert_eq!(rc_sender, -1);
        assert_eq!(io::Error::last_os_error().raw_os_error(), Some(libc::EPERM));

        // Pass fd over SCM_RIGHTS Unix socketpair.
        let (tx, rx) = UnixStream::pair().unwrap();
        let sent = send_fd_with_bytes(tx.as_raw_fd(), b"{\"blob\":true}\n", memfd.as_raw_fd())
            .expect("sendmsg SCM_RIGHTS");
        assert!(sent > 0);

        let mut hdr = [0u8; 64];
        let (n, fds) = recv_bytes_with_fds(rx.as_raw_fd(), &mut hdr).expect("recvmsg SCM_RIGHTS");
        assert_eq!(&hdr[..n], b"{\"blob\":true}\n");
        assert_eq!(fds.len(), 1);
        let recv_fd = &fds[0];

        // 3. Receiver attempting write(2) on received sealed memfd must fail with EPERM.
        // SAFETY: `recv_fd` is valid open sealed memfd.
        let rc_recv =
            unsafe { libc::write(recv_fd.as_raw_fd(), b"y".as_ptr().cast::<libc::c_void>(), 1) };
        assert_eq!(rc_recv, -1);
        assert_eq!(io::Error::last_os_error().raw_os_error(), Some(libc::EPERM));

        // 4. Receiver attempting writable MAP_SHARED mmap must fail with EPERM.
        // SAFETY: standard mmap call with `MAP_SHARED | PROT_WRITE`; must be rejected with EPERM.
        let mapped = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                payload.len(),
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                recv_fd.as_raw_fd(),
                0,
            )
        };
        assert_eq!(mapped, libc::MAP_FAILED);
        assert_eq!(io::Error::last_os_error().raw_os_error(), Some(libc::EPERM));

        // Receiver CAN read exact payload cleanly.
        let mut f = std::fs::File::from(recv_fd.try_clone().unwrap());
        let mut back = Vec::new();
        f.read_to_end(&mut back).unwrap();
        assert_eq!(back, payload);
    }

    #[test]
    fn permission_broker_is_idempotent_and_rejects_unknown_ids() {
        let mut broker = PermissionBroker::new();
        let (pid, _) = broker.insert(1, 2, "c1".into(), "bash".into(), "ls".into(), 1);
        assert!(matches!(
            broker.reply(pid, PermissionDecision::AllowOnce),
            ReplyOutcome::Resolved(_, PermissionDecision::AllowOnce)
        ));
        assert!(matches!(
            broker.reply(pid, PermissionDecision::Deny),
            ReplyOutcome::AlreadyHandled
        ));
        assert!(matches!(
            broker.reply(9999, PermissionDecision::Deny),
            ReplyOutcome::NotFound
        ));
    }
}
