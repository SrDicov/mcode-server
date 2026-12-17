use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::io::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

const BIN: &str = env!("CARGO_BIN_EXE_mcode-shot");
const PNG_PREFIX: &[u8] = b"\x89PNG\r\n\x1a\n";

fn tmpdir(tag: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let p = std::env::temp_dir().join(format!(
        "mcode-shot-test-{tag}-{}-{nanos}",
        std::process::id()
    ));
    fs::create_dir_all(&p).unwrap();
    p
}

fn write_script(dir: &Path, name: &str, body: &str) -> PathBuf {
    fs::create_dir_all(dir).unwrap();
    let p = dir.join(name);
    fs::write(&p, body).unwrap();
    fs::set_permissions(&p, fs::Permissions::from_mode(0o755)).unwrap();
    p
}

fn clear_cloexec(fd: RawFd) {
    // SAFETY: valid open fd; `F_GETFD`/`F_SETFD` only touch descriptor flags.
    unsafe {
        let flags = libc::fcntl(fd, libc::F_GETFD);
        assert!(flags >= 0);
        assert_eq!(libc::fcntl(fd, libc::F_SETFD, flags & !libc::FD_CLOEXEC), 0);
    }
}

fn recv_bytes_and_fds(sock: RawFd) -> (Vec<u8>, Vec<OwnedFd>) {
    let mut buf = [0u8; 256];
    let mut iov = libc::iovec {
        iov_base: buf.as_mut_ptr().cast::<libc::c_void>(),
        iov_len: buf.len(),
    };
    // SAFETY: CMSG_SPACE sizing for up to 4 descriptors.
    let cmsg_len = unsafe { libc::CMSG_SPACE((std::mem::size_of::<RawFd>() * 4) as u32) as usize };
    let mut cbuf = vec![0u8; cmsg_len];
    // SAFETY: zeroed msghdr with valid iovec/control pointers.
    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = &raw mut iov;
    msg.msg_iovlen = 1;
    msg.msg_control = cbuf.as_mut_ptr().cast::<libc::c_void>();
    msg.msg_controllen = cbuf.len() as _;
    // SAFETY: valid open Unix socket descriptor.
    let n = unsafe { libc::recvmsg(sock, &raw mut msg, libc::MSG_CMSG_CLOEXEC) };
    assert!(
        n >= 0,
        "recvmsg failed: {}",
        std::io::Error::last_os_error()
    );
    let mut fds = Vec::new();
    // SAFETY: iterate kernel-populated control headers.
    unsafe {
        let mut hdr = libc::CMSG_FIRSTHDR(&raw mut msg);
        while !hdr.is_null() {
            if (*hdr).cmsg_level == libc::SOL_SOCKET && (*hdr).cmsg_type == libc::SCM_RIGHTS {
                let hdr_len = (*hdr).cmsg_len as usize;
                let base_len = libc::CMSG_LEN(0) as usize;
                let count = hdr_len.saturating_sub(base_len) / std::mem::size_of::<RawFd>();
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
    (buf[..n as usize].to_vec(), fds)
}

#[test]
fn no_display_returns_unsupported_without_spawning_tools() {
    let tmp = tmpdir("nodisplay");
    let bin_dir = tmp.join("bin");
    let marker = tmp.join("spawned");
    write_script(
        &bin_dir,
        "grim",
        &format!(
            "#!/bin/sh\necho spawned > '{}'\necho nope\n",
            marker.display()
        ),
    );
    write_script(
        &bin_dir,
        "scrot",
        &format!(
            "#!/bin/sh\necho spawned > '{}'\necho nope\n",
            marker.display()
        ),
    );
    let out = Command::new(BIN)
        .env_clear()
        .env("PATH", &bin_dir)
        .env("TMPDIR", &tmp)
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(3), "stderr={:?}", out.stderr);
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("E_UNSUPPORTED"), "{err}");
    assert!(err.contains("no display server available"), "{err}");
    assert!(
        !marker.exists(),
        "no capture tool may be spawned without display"
    );
    let _ = fs::remove_dir_all(&tmp);
}

#[test]
fn missing_tool_returns_actionable_unsupported() {
    let tmp = tmpdir("missingtool");
    let empty = tmp.join("empty-bin");
    fs::create_dir_all(&empty).unwrap();
    let out = Command::new(BIN)
        .env_clear()
        .env("PATH", &empty)
        .env("TMPDIR", &tmp)
        .env("WAYLAND_DISPLAY", "wayland-0")
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(3), "stderr={:?}", out.stderr);
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("E_UNSUPPORTED"), "{err}");
    assert!(err.contains("grim"), "{err}");
    assert!(err.contains("install"), "{err}");
    let _ = fs::remove_dir_all(&tmp);
}

#[test]
fn grim_capture_delivers_sealed_memfd_over_scm_rights_and_confines_child() {
    let tmp = tmpdir("grimfd");
    let bin_dir = tmp.join("bin");
    let escape = tmp.join("escape-attempt");
    let payload: &[u8] = b"\x89PNG\r\n\x1a\ngrim-capture-bytes";
    write_script(
        &bin_dir,
        "grim",
        &format!(
            "#!/bin/sh\n(echo pwned > '{}') 2>/dev/null || true\nprintf '\\211PNG\\r\\n\\032\\ngrim-capture-bytes'\n",
            escape.display()
        ),
    );
    let (child_sock, parent_sock) = UnixStream::pair().unwrap();
    clear_cloexec(child_sock.as_raw_fd());
    let mut cmd = Command::new(BIN);
    cmd.env_clear()
        .env("PATH", &bin_dir)
        .env("TMPDIR", &tmp)
        .env("XDG_RUNTIME_DIR", &tmp)
        .env("WAYLAND_DISPLAY", "wayland-test")
        .arg("--send-fd")
        .arg(child_sock.as_raw_fd().to_string());
    let mut child = cmd.spawn().unwrap();
    drop(child_sock);
    let (msg, fds) = recv_bytes_and_fds(parent_sock.as_raw_fd());
    let status = child.wait().unwrap();
    assert!(status.success(), "mcode-shot failed with {status}");
    assert_eq!(msg, b"mcode-shot\n");
    assert_eq!(fds.len(), 1, "expected exactly one memfd");
    assert!(
        !escape.exists(),
        "Landlock must deny writes outside the allowed temp directory"
    );

    let fd = &fds[0];
    // SAFETY: valid open memfd descriptor.
    let seals = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_GET_SEALS) };
    assert!(seals >= 0);
    assert_eq!(
        seals & (libc::F_SEAL_WRITE | libc::F_SEAL_SEAL),
        libc::F_SEAL_WRITE | libc::F_SEAL_SEAL
    );
    let mut buf = Vec::new();
    use std::io::Read;
    let mut file = fs::File::from(fds.into_iter().next().unwrap());
    file.read_to_end(&mut buf).unwrap();
    assert_eq!(buf, payload);
    let _ = fs::remove_dir_all(&tmp);
}

#[test]
fn non_png_output_is_rejected() {
    let tmp = tmpdir("badpng");
    let bin_dir = tmp.join("bin");
    write_script(&bin_dir, "grim", "#!/bin/sh\nprintf 'not-a-png'\n");
    let out = Command::new(BIN)
        .env_clear()
        .env("PATH", &bin_dir)
        .env("TMPDIR", &tmp)
        .env("WAYLAND_DISPLAY", "wayland-test")
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(4), "stderr={:?}", out.stderr);
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("not a PNG"), "{err}");
    let _ = fs::remove_dir_all(&tmp);
}

#[test]
fn scrot_capture_writes_stdout_and_cleans_temp_file() {
    let tmp = tmpdir("scrot");
    let bin_dir = tmp.join("bin");
    write_script(
        &bin_dir,
        "scrot",
        "#!/bin/sh\nfor a in \"$@\"; do out=\"$a\"; done\nprintf '\\211PNG\\r\\n\\032\\nscrot-capture-bytes' > \"$out\"\n",
    );
    let out = Command::new(BIN)
        .env_clear()
        .env("PATH", &bin_dir)
        .env("TMPDIR", &tmp)
        .env("DISPLAY", ":99")
        .output()
        .unwrap();
    assert!(out.status.success(), "stderr={:?}", out.stderr);
    let mut expected = PNG_PREFIX.to_vec();
    expected.extend_from_slice(b"scrot-capture-bytes");
    assert_eq!(out.stdout, expected);
    let leftovers: Vec<_> = fs::read_dir(&tmp)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_string_lossy().starts_with("mcode-shot-"))
        .collect();
    assert!(
        leftovers.is_empty(),
        "temp capture file must be removed: {leftovers:?}"
    );
    let _ = fs::remove_dir_all(&tmp);
}
