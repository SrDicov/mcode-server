//! Model-based test runner over compiled `mcode-daemon` and `mcode-cli` binaries.
//!
//! Exercises:
//! 1. Partial-`fdatasync` / truncated WAL recovery on daemon restart (`CRC32C` replay prefix).
//! 2. `SIGKILL` daemon crash with an open locked session -> `.lock` + stale socket recovery.
//! 3. `--standalone` ephemeral socket/state isolation and cleanup on `SIGTERM`.

use std::collections::VecDeque;
use std::fs::{self, OpenOptions};
use std::io::{Read, Write};
use std::net::TcpListener;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

struct DaemonChild {
    child: Child,
}

impl DaemonChild {
    fn spawn(bin: &Path, args: &[&str]) -> Self {
        let child = Command::new(bin)
            .args(args)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap_or_else(|e| panic!("spawn {}: {e}", bin.display()));
        Self { child }
    }

    fn spawn_with_env(bin: &Path, args: &[&str], envs: &[(&str, &str)]) -> Self {
        let mut cmd = Command::new(bin);
        cmd.args(args).stdout(Stdio::null()).stderr(Stdio::piped());
        for (k, v) in envs {
            cmd.env(k, v);
        }
        let child = cmd
            .spawn()
            .unwrap_or_else(|e| panic!("spawn {}: {e}", bin.display()));
        Self { child }
    }

    fn pid(&self) -> u32 {
        self.child.id()
    }

    fn sigterm(&mut self) {
        // SAFETY: sending `SIGTERM` to live owned child pid.
        unsafe { libc::kill(self.child.id() as libc::pid_t, libc::SIGTERM) };
        let status = self.child.wait().expect("wait child after SIGTERM");
        assert!(status.success(), "daemon SIGTERM status={status}");
    }

    fn sigkill(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for DaemonChild {
    fn drop(&mut self) {
        if let Ok(None) = self.child.try_wait() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

fn wait_for_sock(sock: &Path, timeout: Duration) {
    let start = Instant::now();
    while start.elapsed() < timeout {
        if sock.exists() && UnixStream::connect(sock).is_ok() {
            return;
        }
        thread::sleep(Duration::from_millis(20));
    }
    panic!("timed out waiting for daemon socket {}", sock.display());
}

fn start_mock_openai_server(reply_prefix: &'static str) -> (u16, Arc<AtomicBool>, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    listener.set_nonblocking(true).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let stop_flag = Arc::clone(&stop);

    let handle = thread::spawn(move || {
        let mut seq = 0usize;
        while !stop_flag.load(Ordering::Relaxed) {
            match listener.accept() {
                Ok((mut sock, _)) => {
                    let mut buf = [0u8; 4096];
                    let _ = sock.read(&mut buf);
                    let body = format!(
                        "data: {{\"choices\":[{{\"delta\":{{\"content\":\"{reply_prefix}-{seq}\"}}}}]}}\n\ndata: [DONE]\n\n"
                    );
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = sock.write_all(resp.as_bytes());
                    seq += 1;
                }
                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(10));
                }
                Err(_) => break,
            }
        }
    });

    (port, stop, handle)
}

fn run_cli(cli: &Path, sock: &Path, args: &[&str]) -> String {
    let out = Command::new(cli)
        .arg("--sock")
        .arg(sock)
        .args(args)
        .output()
        .unwrap_or_else(|e| panic!("exec {}: {e}", cli.display()));
    assert!(
        out.status.success(),
        "cli {args:?} failed ({}): stdout={} stderr={}",
        out.status,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).into_owned()
}


#[derive(Default)]
struct TelegramFixture {
    updates: VecDeque<serde_json::Value>,
    requests: Vec<(String, serde_json::Value)>,
    next_message_id: i64,
}

fn handle_telegram_conn(
    sock: &mut std::net::TcpStream,
    fixture: &Arc<Mutex<TelegramFixture>>,
) {
    sock.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
    sock.set_write_timeout(Some(Duration::from_secs(3))).unwrap();
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    let head_end = loop {
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
        match sock.read(&mut tmp) {
            Ok(0) => return,
            Ok(n) => buf.extend_from_slice(&tmp[..n]),
            Err(_) => return,
        }
    };
    let head = String::from_utf8_lossy(&buf[..head_end]).into_owned();
    let content_length = head
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.trim()
                .eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>().ok())?
        })
        .unwrap_or(0);
    let body_start = head_end + 4;
    while buf.len() < body_start + content_length {
        match sock.read(&mut tmp) {
            Ok(0) => break,
            Ok(n) => buf.extend_from_slice(&tmp[..n]),
            Err(_) => return,
        }
    }
    let body_bytes = &buf[body_start..buf.len().min(body_start + content_length)];
    let body: serde_json::Value = serde_json::from_slice(body_bytes).unwrap_or(serde_json::Value::Null);
    let path = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .unwrap_or("");
    let method = path.rsplit('/').next().unwrap_or("").to_string();
    let response = {
        let mut guard = fixture.lock().unwrap();
        guard.requests.push((method.clone(), body));
        match method.as_str() {
            "getUpdates" => {
                let updates: Vec<serde_json::Value> = guard.updates.drain(..).collect();
                serde_json::json!({"ok": true, "result": updates})
            }
            "sendMessage" => {
                guard.next_message_id += 1;
                serde_json::json!({"ok": true, "result": {"message_id": guard.next_message_id}})
            }
            _ => serde_json::json!({"ok": true, "result": true}),
        }
    };
    let body = response.to_string();
    let resp = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        body.len(),
        body
    );
    let _ = sock.write_all(resp.as_bytes());
}

fn start_mock_telegram_server() -> (
    u16,
    Arc<Mutex<TelegramFixture>>,
    Arc<AtomicBool>,
    thread::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    listener.set_nonblocking(true).unwrap();
    let fixture = Arc::new(Mutex::new(TelegramFixture::default()));
    let stop = Arc::new(AtomicBool::new(false));
    let stop_flag = Arc::clone(&stop);
    let fix_flag = Arc::clone(&fixture);
    let handle = thread::spawn(move || {
        while !stop_flag.load(Ordering::Relaxed) {
            match listener.accept() {
                Ok((mut sock, _)) => handle_telegram_conn(&mut sock, &fix_flag),
                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(5));
                }
                Err(_) => break,
            }
        }
    });
    (port, fixture, stop, handle)
}

fn main() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).parent().unwrap().to_path_buf();
    let target_dir = std::env::var("MCODE_MBT_TARGET_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|_| root.join("target/debug"));
    let daemon_bin = target_dir.join("mcode-daemon");
    let cli_bin = target_dir.join("mcode-cli");
    let tg_bin = target_dir.join("mcode-tg");
    assert!(daemon_bin.is_file(), "missing {}", daemon_bin.display());
    assert!(cli_bin.is_file(), "missing {}", cli_bin.display());
    assert!(tg_bin.is_file(), "missing {}", tg_bin.display());

    let tmp = std::env::temp_dir().join(format!("mcode_mbt_{}", std::process::id()));
    let _ = fs::remove_dir_all(&tmp);
    fs::create_dir_all(&tmp).unwrap();

    let (port, stop_srv, srv_handle) = start_mock_openai_server("mbt-ok");
    let base_url = format!("http://127.0.0.1:{port}");

    // 1. Live session turns + SIGKILL + stale .lock / socket recovery + partial WAL truncation.
    let sock = tmp.join("ctl.sock");
    let state = tmp.join("state");
    let sock_s = sock.to_str().unwrap();
    let state_s = state.to_str().unwrap();

    let mut d1 = DaemonChild::spawn(
        &daemon_bin,
        &["--sock", sock_s, "--state-dir", state_s, "--base-url", &base_url, "--yolo"],
    );
    wait_for_sock(&sock, Duration::from_secs(3));

    let out1 = run_cli(&cli_bin, &sock, &["ask", "--session", "alpha", "--yolo", "first"]);
    assert!(out1.trim() == "mbt-ok-0", "unexpected cli answer: {out1:?}");

    let doc = run_cli(&cli_bin, &sock, &["doctor"]);
    for req_field in [
        "proto: mcd/1",
        "daemon_version:",
        "landlock_abi:",
        "cgroup_kill:",
        "sessions_active:",
        "wal_bytes:",
        "rss_kb:",
        "pss_kb:",
        "uss_kb:",
    ] {
        assert!(doc.contains(req_field), "doctor missing {req_field}:\n{doc}");
    }

    // Hard crash daemon while session `.lock` and socket are held.
    d1.sigkill();
    drop(d1);

    // Append torn partial bytes at the tail of events.wal to simulate mid-write crash.
    let wal_path = state.join("sessions/alpha/events.wal");
    let valid_before = fs::metadata(&wal_path).unwrap().len();
    assert!(valid_before > 64);
    {
        let mut wf = OpenOptions::new().append(true).open(&wal_path).unwrap();
        wf.write_all(b"IFDW_PARTIAL_TORN_TAIL_BYTES").unwrap();
    }

    // Relaunch daemon on the same sock + state-dir: must recover lock, socket, and WAL prefix.
    let mut d2 = DaemonChild::spawn(
        &daemon_bin,
        &["--sock", sock_s, "--state-dir", state_s, "--base-url", &base_url, "--yolo"],
    );
    wait_for_sock(&sock, Duration::from_secs(3));

    let out2 = run_cli(&cli_bin, &sock, &["ask", "--session", "alpha", "--yolo", "second"]);
    assert!(out2.trim() == "mbt-ok-1", "unexpected answer after crash recovery: {out2:?}");

    let sessions_txt = run_cli(&cli_bin, &sock, &["sessions"]);
    assert!(sessions_txt.contains("alpha"), "sessions output missing alpha: {sessions_txt}");

    // Ensure fail-closed behavior in `ask` without TTY and without --yolo.
    let fail_out = Command::new(&cli_bin)
        .args(["--sock", sock_s, "ask", "no-tty-must-fail"])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(!fail_out.status.success(), "ask without TTY or --yolo should fail closed");

    d2.sigterm();
    assert!(!sock.exists(), "socket should be unlinked cleanly after SIGTERM");

    // 2. Verify `--standalone` uses `/tmp/mcode-test-<pid>.sock` and leaves ~/.mcode untouched.
    let fake_home = tmp.join("fake_home");
    let fake_xdg = tmp.join("fake_xdg");
    fs::create_dir_all(&fake_home).unwrap();
    fs::create_dir_all(&fake_xdg).unwrap();

    let d_standalone = Command::new(&daemon_bin)
        .args(["--standalone", "--base-url", &base_url, "--yolo"])
        .env("HOME", &fake_home)
        .env("XDG_RUNTIME_DIR", &fake_xdg)
        .env_remove("MCODE_STATE_DIR")
        .env_remove("MCODE_SOCK")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut d3 = DaemonChild { child: d_standalone };
    let sa_sock = PathBuf::from(format!("/tmp/mcode-test-{}.sock", d3.pid()));
    wait_for_sock(&sa_sock, Duration::from_secs(3));
    let sa_state = PathBuf::from(format!("/tmp/mcode-test-{}-state", d3.pid()));
    let sa_out = run_cli(&cli_bin, &sa_sock, &["ask", "--session", "sa", "--yolo", "ping"]);
    assert!(sa_out.trim().starts_with("mbt-ok-"), "unexpected standalone reply: {sa_out:?}");
    assert!(sa_state.exists(), "--standalone should create /tmp state dir on session write");
    assert!(!fake_home.join(".mcode").exists(), "--standalone must not touch ~/.mcode");
    assert!(!fake_xdg.join("mcode").exists(), "--standalone must not touch XDG_RUNTIME_DIR");

    let sa_health = run_cli(&cli_bin, &sa_sock, &["health"]);
    let hv: serde_json::Value = serde_json::from_str(&sa_health).expect("valid health json");
    assert_eq!(hv["proto"], "mcd/1");

    d3.sigterm();
    assert!(!sa_sock.exists(), "--standalone socket must clean up on SIGTERM");
    assert!(!sa_state.exists(), "--standalone state dir must clean up on SIGTERM");

    // 3. MCODE_WAL_MAX_BYTES=4096 triggers atomic auto-compaction.
    let cap_sock = tmp.join("cap.sock");
    let cap_state = tmp.join("cap-state");
    let cap_sock_s = cap_sock.to_str().unwrap();
    let cap_state_s = cap_state.to_str().unwrap();
    let mut dcap = DaemonChild::spawn_with_env(
        &daemon_bin,
        &["--sock", cap_sock_s, "--state-dir", cap_state_s, "--base-url", &base_url, "--yolo"],
        &[("MCODE_WAL_MAX_BYTES", "4096")],
    );
    wait_for_sock(&cap_sock, Duration::from_secs(3));
    for i in 0..8 {
        let prompt = format!("cap-{i}-{}", "x".repeat(900));
        let out = run_cli(&cli_bin, &cap_sock, &["ask", "--session", "cap", "--yolo", &prompt]);
        assert!(out.trim().starts_with("mbt-ok-"), "unexpected capped reply: {out:?}");
    }
    let cap_dir = cap_state.join("sessions/cap");
    let wal_len = fs::metadata(cap_dir.join("events.wal")).unwrap().len();
    assert!(wal_len <= 4096, "MCODE_WAL_MAX_BYTES=4096 not enforced: {wal_len} B");
    assert!(
        !cap_dir.join("events.wal.tmp").exists(),
        "atomic compaction left a tmp WAL behind"
    );
    let after_cap = run_cli(&cli_bin, &cap_sock, &["sessions"]);
    assert!(after_cap.contains("cap"), "session lost after compaction: {after_cap}");
    dcap.sigterm();

    // 4. mcode-tg reconnects after daemon SIGKILL and keeps serving Telegram turns.
    let (tg_port, tg_fixture, tg_stop, tg_handle) = start_mock_telegram_server();
    let tg_sock = tmp.join("tg.sock");
    let tg_state = tmp.join("tg-state");
    let tg_sock_s = tg_sock.to_str().unwrap();
    let tg_state_s = tg_state.to_str().unwrap();
    let mut d_tg = DaemonChild::spawn(
        &daemon_bin,
        &["--sock", tg_sock_s, "--state-dir", tg_state_s, "--base-url", &base_url, "--yolo"],
    );
    wait_for_sock(&tg_sock, Duration::from_secs(3));
    let tg_api = format!("http://127.0.0.1:{tg_port}");
    let tg = DaemonChild::spawn_with_env(
        &tg_bin,
        &[],
        &[
            ("MCODE_SOCK", tg_sock_s),
            ("TELEGRAM_BOT_TOKEN", "MBT_TOKEN"),
            ("TELEGRAM_ALLOWED_USERS", "7"),
            ("TELEGRAM_API_BASE", &tg_api),
            ("TELEGRAM_POLL_TIMEOUT_S", "1"),
        ],
    );
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(5) {
        let got = tg_fixture
            .lock()
            .unwrap()
            .requests
            .iter()
            .any(|(m, _)| m == "getUpdates");
        if got {
            break;
        }
        thread::sleep(Duration::from_millis(20));
    }
    tg_fixture.lock().unwrap().updates.push_back(serde_json::json!({
        "update_id": 1,
        "message": {"from": {"id": 7}, "chat": {"id": 7}, "text": "ping-before-kill"}
    }));
    let wait_reply = |min: usize| {
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(8) {
            let guard = tg_fixture.lock().unwrap();
            let replies: Vec<String> = guard
                .requests
                .iter()
                .filter(|(m, b)| {
                    m == "sendMessage"
                        && b["text"]
                            .as_str()
                            .is_some_and(|t| t.starts_with("mbt"))
                })
                .map(|(_, b)| b["text"].as_str().unwrap_or("").to_string())
                .collect();
            if replies.len() >= min {
                return replies;
            }
            drop(guard);
            thread::sleep(Duration::from_millis(20));
        }
        panic!("timed out waiting for {min} Telegram replies");
    };
    let replies = wait_reply(1);
    let first_reply = replies[0].clone();

    d_tg.sigkill();
    drop(d_tg);
    let mut d_tg2 = DaemonChild::spawn(
        &daemon_bin,
        &["--sock", tg_sock_s, "--state-dir", tg_state_s, "--base-url", &base_url, "--yolo"],
    );
    wait_for_sock(&tg_sock, Duration::from_secs(3));
    tg_fixture.lock().unwrap().updates.push_back(serde_json::json!({
        "update_id": 2,
        "message": {"from": {"id": 7}, "chat": {"id": 7}, "text": "ping-after-kill"}
    }));
    let replies = wait_reply(2);
    assert_ne!(
        replies[1], first_reply,
        "mcode-tg did not produce a fresh turn after daemon SIGKILL"
    );
    d_tg2.sigterm();
    drop(tg);
    tg_stop.store(true, Ordering::Relaxed);
    let _ = tg_handle.join();

    stop_srv.store(true, Ordering::Relaxed);
    let _ = srv_handle.join();
    let _ = fs::remove_dir_all(&tmp);
    println!("TEAR_MBT_PASS: Phase 1 + Phase 2 + Phase 3 invariants verified");
}
