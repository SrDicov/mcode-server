use std::fs::File;
use std::io::{BufRead, BufReader, Write};
use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::Value;

fn temp_sock(tag: &str) -> PathBuf {
    std::env::temp_dir().join(format!(
        "mcode-cli-ask-{tag}-{}-{}.sock",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ))
}

fn spawn_fake_daemon(sock: PathBuf, replies: Arc<Mutex<Vec<String>>>) -> thread::JoinHandle<()> {
    let listener = UnixListener::bind(&sock).unwrap();
    thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let mut writer = stream.try_clone().unwrap();
        let mut reader = BufReader::new(stream);
        let mut line = String::new();
        loop {
            line.clear();
            if reader.read_line(&mut line).unwrap_or(0) == 0 {
                break;
            }
            let v: Value = serde_json::from_str(line.trim()).unwrap();
            let id = v["id"].as_u64().unwrap();
            match v["method"].as_str().unwrap() {
                "hello" => writeln!(writer, "{{\"id\":{id},\"result\":{{}}}}").unwrap(),
                "session.open" => {
                    writeln!(writer, "{{\"id\":{id},\"result\":{{\"session_id\":1}}}}").unwrap()
                }
                "model.set" | "effort.set" => {
                    writeln!(writer, "{{\"id\":{id},\"result\":{{}}}}").unwrap()
                }
                "turn.send" => {
                    writeln!(writer, "{{\"id\":{id},\"result\":{{\"turn_id\":7}}}}").unwrap();
                    writeln!(
                        writer,
                        "{{\"method\":\"permissions.prompt\",\"params\":{{\"permission_id\":42,\"session_id\":1,\"tool\":\"bash\",\"subject\":\"ls -la\",\"expires_at_ms\":9999999999}}}}"
                    )
                    .unwrap();
                }
                "permissions.reply" => {
                    assert_eq!(v["params"]["permission_id"].as_u64(), Some(42));
                    replies
                        .lock()
                        .unwrap()
                        .push(v["params"]["decision"].as_str().unwrap().to_string());
                    writeln!(
                        writer,
                        "{{\"method\":\"turn.delta\",\"params\":{{\"turn_id\":7,\"block\":{{\"kind\":\"text\",\"spans\":[{{\"text\":\"done-ok\"}}]}}}}}}"
                    )
                    .unwrap();
                    writeln!(
                        writer,
                        "{{\"method\":\"turn.done\",\"params\":{{\"turn_id\":7,\"status\":\"ok\"}}}}"
                    )
                    .unwrap();
                }
                other => panic!("unexpected method {other}"),
            }
            writer.flush().unwrap();
        }
    })
}

fn read_some(f: &mut File, timeout_ms: i32, out: &mut Vec<u8>) -> bool {
    let mut pfd = libc::pollfd {
        fd: f.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    let rc = unsafe { libc::poll(&mut pfd, 1, timeout_ms) };
    if rc <= 0 || (pfd.revents & (libc::POLLIN | libc::POLLHUP | libc::POLLERR)) == 0 {
        return false;
    }
    let mut tmp = [0u8; 1024];
    let n = unsafe { libc::read(f.as_raw_fd(), tmp.as_mut_ptr().cast(), tmp.len()) };
    if n <= 0 {
        return false;
    }
    out.extend_from_slice(&tmp[..n as usize]);
    true
}

fn read_until(f: &mut File, needle: &str, timeout: Duration) -> Vec<u8> {
    let deadline = Instant::now() + timeout;
    let mut buf = Vec::new();
    while Instant::now() < deadline {
        if String::from_utf8_lossy(&buf).contains(needle) {
            return buf;
        }
        let ms = deadline
            .saturating_duration_since(Instant::now())
            .as_millis()
            .min(50) as i32;
        read_some(f, ms.max(1), &mut buf);
    }
    assert!(
        String::from_utf8_lossy(&buf).contains(needle),
        "timed out waiting for {needle:?}; got: {}",
        String::from_utf8_lossy(&buf)
    );
    buf
}

fn spawn_interactive(sock: &Path, prompt: &str) -> (Child, File) {
    let (mut master, mut slave) = (0, 0);
    // SAFETY: standard openpty call with valid out-pointers.
    let rc = unsafe {
        libc::openpty(
            &mut master,
            &mut slave,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
        )
    };
    assert_eq!(rc, 0, "openpty failed");
    // SAFETY: `slave` is an open pty fd; dup twice for stdout/stderr before ownership transfer.
    let out_fd = unsafe { libc::dup(slave) };
    let err_fd = unsafe { libc::dup(slave) };
    assert!(out_fd >= 0 && err_fd >= 0);
    // SAFETY: each fd is uniquely owned by the converted File.
    let master_file = unsafe { File::from_raw_fd(master) };
    let stdin = unsafe { File::from_raw_fd(slave) };
    let stdout = unsafe { File::from_raw_fd(out_fd) };
    let stderr = unsafe { File::from_raw_fd(err_fd) };
    let child = Command::new(env!("CARGO_BIN_EXE_mcode-cli"))
        .args(["--sock", sock.to_str().unwrap(), "ask", prompt])
        .stdin(Stdio::from(stdin))
        .stdout(Stdio::from(stdout))
        .stderr(Stdio::from(stderr))
        .spawn()
        .unwrap();
    (child, master_file)
}

fn wait_child(child: &mut Child, timeout: Duration) -> std::process::ExitStatus {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        thread::sleep(Duration::from_millis(20));
    }
    let _ = child.kill();
    panic!("mcode-cli did not exit in time");
}

fn run_interactive(answer: &str) -> (Vec<u8>, Vec<String>) {
    let sock = temp_sock("int");
    let replies = Arc::new(Mutex::new(Vec::new()));
    let daemon = spawn_fake_daemon(sock.clone(), Arc::clone(&replies));
    let (mut child, mut master) = spawn_interactive(&sock, "run");
    let mut out = read_until(&mut master, "[y/N/s=session]: ", Duration::from_secs(5));
    master.write_all(answer.as_bytes()).unwrap();
    master.flush().unwrap();
    let status = wait_child(&mut child, Duration::from_secs(5));
    while read_some(&mut master, 20, &mut out) {}
    assert!(status.success(), "cli failed: {status:?}");
    daemon.join().unwrap();
    let got = replies.lock().unwrap().clone();
    let _ = std::fs::remove_file(&sock);
    (out, got)
}

#[test]
fn interactive_prompt_maps_allow_once_allow_session_and_deny() {
    for (answer, expected) in [
        ("y\n", "allow_once"),
        ("s\n", "allow_session"),
        ("n\n", "deny"),
    ] {
        let (out, replies) = run_interactive(answer);
        let text = String::from_utf8_lossy(&out);
        assert!(
            text.contains("allow tool bash (ls -la)? [y/N/s=session]: "),
            "prompt not shown for {answer:?}: {text}"
        );
        assert!(text.contains("done-ok"), "missing output: {text}");
        assert_eq!(replies, vec![expected.to_string()], "answer {answer:?}");
    }
}

#[test]
fn yolo_auto_approves_without_prompt_or_tty() {
    let sock = temp_sock("yolo");
    let replies = Arc::new(Mutex::new(Vec::new()));
    let daemon = spawn_fake_daemon(sock.clone(), Arc::clone(&replies));
    let out = Command::new(env!("CARGO_BIN_EXE_mcode-cli"))
        .args(["--sock", sock.to_str().unwrap(), "ask", "--yolo", "run"])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(out.status.success(), "cli failed: {out:?}");
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stdout.contains("done-ok"), "missing output: {stdout}");
    assert!(!stderr.contains("allow tool"), "yolo prompted: {stderr}");
    daemon.join().unwrap();
    assert_eq!(*replies.lock().unwrap(), vec!["allow_once".to_string()]);
    let _ = std::fs::remove_file(&sock);
}
