//! Out-of-process integration tests for the real `mcode-http` binary against a
//! scripted `mcd/1` Unix-socket daemon and real `events.wal` binary files.

use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use mcode_core::wal::{HEADER_LEN, RecordKind, WAL_FILE, WalRecordHeader};
use serde_json::{Value, json};

#[derive(Default)]
struct MockDaemonState {
    sessions_dir: PathBuf,
    sessions: Vec<(u64, String, String)>,
    next_sid: u64,
    next_turn: u64,
    prompts: Vec<(String, String)>,
    replies: Vec<(u64, String)>,
    aborts: Vec<String>,
}

fn append_wal(dir: &Path, name: &str, lsn: u64, kind: RecordKind, payload: &[u8]) {
    let wal_path = dir.join(name).join(WAL_FILE);
    fs::create_dir_all(dir.join(name)).unwrap();
    let header = WalRecordHeader::signed(kind, 0, lsn, 1, payload);
    let mut head = [0u8; HEADER_LEN];
    header.encode_into(&mut head);
    let mut f = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(wal_path)
        .unwrap();
    f.write_all(&head).unwrap();
    f.write_all(payload).unwrap();
    f.sync_all().unwrap();
}

fn start_mock_daemon(
    sock_path: &Path,
    sessions_dir: PathBuf,
) -> (
    Arc<Mutex<MockDaemonState>>,
    Arc<AtomicBool>,
    thread::JoinHandle<()>,
) {
    let _ = fs::remove_file(sock_path);
    let listener = UnixListener::bind(sock_path).unwrap();
    listener.set_nonblocking(true).unwrap();

    let state = Arc::new(Mutex::new(MockDaemonState {
        sessions_dir,
        next_sid: 1,
        next_turn: 100,
        ..Default::default()
    }));
    let stop = Arc::new(AtomicBool::new(false));
    let stop_bg = Arc::clone(&stop);
    let st_bg = Arc::clone(&state);

    let handle = thread::spawn(move || {
        while !stop_bg.load(Ordering::Relaxed) {
            match listener.accept() {
                Ok((stream, _)) => {
                    let st = Arc::clone(&st_bg);
                    let stop_conn = Arc::clone(&stop_bg);
                    thread::spawn(move || handle_daemon_client(stream, st, stop_conn));
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(5));
                }
                Err(_) => break,
            }
        }
    });
    (state, stop, handle)
}

fn handle_daemon_client(
    stream: std::os::unix::net::UnixStream,
    state: Arc<Mutex<MockDaemonState>>,
    stop: Arc<AtomicBool>,
) {
    let _ = stream.set_read_timeout(Some(Duration::from_millis(50)));
    let mut wr = stream.try_clone().unwrap();
    let mut rd = BufReader::new(stream);
    let mut subscribed: Vec<String> = Vec::new();
    let mut line = String::new();

    while !stop.load(Ordering::Relaxed) {
        line.clear();
        match rd.read_line(&mut line) {
            Ok(0) => break,
            Ok(_) => {}
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                continue;
            }
            Err(_) => break,
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let req: Value = serde_json::from_str(trimmed).unwrap();
        let id = req["id"].as_u64().unwrap();
        let method = req["method"].as_str().unwrap();
        let params = &req["params"];

        let resp = match method {
            "hello" => json!({
                "id": id,
                "result": {
                    "proto": "mcd/1",
                    "daemon_version": "0.1.0-test",
                    "landlock_abi": 4,
                    "cgroup_kill": false,
                    "yolo": false,
                    "caps_negotiated": {}
                }
            }),
            "health" => json!({
                "id": id,
                "result": {
                    "proto": "mcd/1",
                    "daemon_version": "0.1.0-test",
                    "uptime_ms": 42,
                    "landlock_abi": 4,
                    "cgroup_kill": false,
                    "yolo": false,
                    "wal_bytes": 0,
                    "sessions_active": 0,
                    "sessions_idle": 1,
                    "rss_kb": 1000,
                    "pss_kb": 1000,
                    "uss_kb": 1000
                }
            }),
            "model.list" => json!({
                "id": id,
                "result": {
                    "models": [
                        {"id": "deepseek-chat", "context_window": 128000, "max_output": 8192, "supports_reasoning": false},
                        {"id": "deepseek-reasoner", "context_window": 128000, "max_output": 32768, "supports_reasoning": true}
                    ]
                }
            }),
            "session.list" => {
                let st = state.lock().unwrap();
                let list: Vec<Value> = st
                    .sessions
                    .iter()
                    .map(|(sid, name, model)| {
                        json!({
                            "session_id": sid,
                            "name": name,
                            "model": model,
                            "effort": "medium",
                            "wal_bytes": 128,
                            "active": false,
                            "queue_len": 0
                        })
                    })
                    .collect();
                json!({"id": id, "result": {"sessions": list}})
            }
            "session.create" | "session.open" => {
                let name = params["name"].as_str().unwrap().to_string();
                let mut st = state.lock().unwrap();
                let existing = st.sessions.iter().find(|s| s.1 == name).cloned();
                let (sid, model) = if let Some((s, _, m)) = existing {
                    (s, m)
                } else if method == "session.create" {
                    let s = st.next_sid;
                    st.next_sid += 1;
                    let m = "deepseek-chat".to_string();
                    st.sessions.push((s, name.clone(), m.clone()));
                    let ts = json!({"model": m, "effort": "medium", "ts_ms": 1000}).to_string();
                    append_wal(
                        &st.sessions_dir,
                        &name,
                        1,
                        RecordKind::ModelSet,
                        ts.as_bytes(),
                    );
                    (s, m)
                } else {
                    let err =
                        json!({"id": id, "error": {"code": "E_NOT_FOUND", "message": "not found"}});
                    writeln!(wr, "{err}").unwrap();
                    continue;
                };
                if !subscribed.contains(&name) {
                    subscribed.push(name.clone());
                }
                json!({
                    "id": id,
                    "result": {
                        "session_id": sid,
                        "name": name,
                        "model": model,
                        "effort": "medium",
                        "wal_bytes": 64,
                        "queue_len": 0,
                        "max_queue": 4
                    }
                })
            }
            "session.remove" => {
                let name = params["name"].as_str().unwrap();
                let mut st = state.lock().unwrap();
                let before = st.sessions.len();
                st.sessions.retain(|s| s.1 != name);
                let _ = fs::remove_dir_all(st.sessions_dir.join(name));
                json!({"id": id, "result": {"removed": st.sessions.len() < before, "name": name}})
            }
            "turn.send" => {
                let name = params["session"].as_str().unwrap().to_string();
                let prompt = params["prompt"].as_str().unwrap().to_string();
                let (sid, tid, sdir) = {
                    let mut st = state.lock().unwrap();
                    let sid = st
                        .sessions
                        .iter()
                        .find(|s| s.1 == name)
                        .map(|s| s.0)
                        .unwrap_or(1);
                    let tid = st.next_turn;
                    st.next_turn += 1;
                    st.prompts.push((name.clone(), prompt.clone()));
                    (sid, tid, st.sessions_dir.clone())
                };
                let ack = json!({
                    "id": id,
                    "result": {"session_id": sid, "turn_id": tid, "queued": false, "queue_pos": 0}
                });
                writeln!(wr, "{ack}").unwrap();
                wr.flush().unwrap();

                let umsg =
                    json!({"seq": tid as u32 * 2, "role": "user", "content": prompt}).to_string();
                append_wal(&sdir, &name, tid * 2, RecordKind::Msg, umsg.as_bytes());

                if prompt.contains("ask_perm") {
                    let perm = json!({
                        "method": "permissions.prompt",
                        "params": {
                            "permission_id": 77,
                            "session_id": sid,
                            "tool": "bash",
                            "subject": "echo ok",
                            "expires_at_ms": 9999999999u64
                        }
                    });
                    writeln!(wr, "{perm}").unwrap();
                    wr.flush().unwrap();
                    // Wait until reply arrives
                    let deadline = Instant::now() + Duration::from_secs(5);
                    while Instant::now() < deadline {
                        if !state.lock().unwrap().replies.is_empty() {
                            break;
                        }
                        thread::sleep(Duration::from_millis(10));
                    }
                }

                let d1 = json!({
                    "method": "turn.delta",
                    "params": {
                        "turn_id": tid,
                        "seq": 1,
                        "block": {"kind": "text", "spans": [{"kind": "plain", "text": "hi "}]}
                    }
                });
                let d2 = json!({
                    "method": "turn.delta",
                    "params": {
                        "turn_id": tid,
                        "seq": 2,
                        "block": {"kind": "text", "spans": [{"kind": "plain", "text": "there"}]}
                    }
                });
                writeln!(wr, "{d1}").unwrap();
                writeln!(wr, "{d2}").unwrap();

                let amsg =
                    json!({"seq": tid as u32 * 2 + 1, "role": "assistant", "content": "hi there"})
                        .to_string();
                append_wal(&sdir, &name, tid * 2 + 1, RecordKind::Msg, amsg.as_bytes());

                let done = json!({
                    "method": "turn.done",
                    "params": {
                        "session_id": sid,
                        "turn_id": tid,
                        "status": "ok",
                        "finish_reason": "stop",
                        "usage": {"prompt_tokens": 5, "completion_tokens": 2, "reasoning_tokens": 0, "cache_hit": 1, "cache_miss": 4}
                    }
                });
                writeln!(wr, "{done}").unwrap();
                wr.flush().unwrap();
                continue;
            }
            "turn.cancel" => {
                let name = params["name"].as_str().unwrap_or("").to_string();
                state.lock().unwrap().aborts.push(name);
                json!({"id": id, "result": {"session_id": 1, "cancelled": true}})
            }
            "permissions.get" => json!({
                "id": id,
                "result": {
                    "pending": [{"permission_id": 77, "session_id": 1, "tool": "bash", "subject": "echo ok", "expires_at_ms": 9999999999u64}]
                }
            }),
            "permissions.reply" => {
                let pid = params["permission_id"].as_u64().unwrap();
                let dec = params["decision"].as_str().unwrap().to_string();
                state.lock().unwrap().replies.push((pid, dec));
                json!({"id": id, "result": {"applied": true, "permission_id": pid}})
            }
            other => {
                json!({"id": id, "error": {"code": "E_UNSUPPORTED", "message": format!("unsupported {other}")}})
            }
        };
        if writeln!(wr, "{resp}").is_err() {
            break;
        }
        let _ = wr.flush();
    }
}

struct ChildGuard(Child);
impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn http_call(
    port: u16,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: &str,
) -> (u16, String, String) {
    let mut sock = TcpStream::connect(("127.0.0.1", port)).unwrap();
    sock.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let mut req = format!(
        "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\nContent-Length: {}\r\n",
        body.len()
    );
    for (k, v) in headers {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    if !body.is_empty() {
        req.push_str("Content-Type: application/json\r\n");
    }
    req.push_str("\r\n");
    req.push_str(body);
    sock.write_all(req.as_bytes()).unwrap();
    sock.flush().unwrap();

    let mut raw = Vec::new();
    let _ = sock.read_to_end(&mut raw);
    let text = String::from_utf8_lossy(&raw).into_owned();
    let (head, resp_body) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
    let status = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(0);
    (status, head.to_string(), resp_body.to_string())
}

fn wait_for_http_ready(port: u16, auth_hdr: &str) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if let Ok(mut sock) = TcpStream::connect(("127.0.0.1", port)) {
            let _ = sock.set_read_timeout(Some(Duration::from_secs(1)));
            let req = format!(
                "GET /global/health HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nAuthorization: {auth_hdr}\r\nConnection: close\r\n\r\n"
            );
            if sock.write_all(req.as_bytes()).is_ok() {
                let mut buf = String::new();
                if sock.read_to_string(&mut buf).is_ok() && buf.starts_with("HTTP/1.1 200") {
                    return;
                }
            }
        }
        thread::sleep(Duration::from_millis(20));
    }
    panic!("mcode-http did not become ready on port {port}");
}

fn read_sse_until(rd: &mut BufReader<TcpStream>, needle: &str) -> String {
    let mut collected = String::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut line = String::new();
    while Instant::now() < deadline {
        line.clear();
        match rd.read_line(&mut line) {
            Ok(0) => break,
            Ok(_) => {
                collected.push_str(&line);
                if collected.contains(needle) {
                    return collected;
                }
            }
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                thread::sleep(Duration::from_millis(10));
            }
            Err(_) => break,
        }
    }
    panic!("SSE timed out waiting for {needle:?}; collected:\n{collected}");
}

#[test]
fn non_loopback_bind_without_password_fails_closed() {
    let bin = env!("CARGO_BIN_EXE_mcode-http");
    let out = Command::new(bin)
        .args(["--bind", "0.0.0.0:4096"])
        .env_remove("MCODE_HTTP_PASSWORD")
        .env_remove("MCODE_HTTP_PASSWORD_FILE")
        .output()
        .unwrap();
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("MCODE_HTTP_PASSWORD"), "stderr: {stderr}");
}

#[test]
fn opencode_v1_v2_http_sse_auth_wal_and_permissions_e2e() {
    let bin = env!("CARGO_BIN_EXE_mcode-http");
    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let root = std::env::temp_dir().join(format!("mcode-http-e2e-{ts}"));
    let state_dir = root.join("state");
    let sessions_dir = state_dir.join("sessions");
    let workdir = root.join("repo");
    fs::create_dir_all(&sessions_dir).unwrap();
    fs::create_dir_all(&workdir).unwrap();
    fs::write(state_dir.join("auth"), b"provider-secret").unwrap();
    let sock_path = root.join("ctl.sock");

    let (daemon_state, stop, daemon_thread) = start_mock_daemon(&sock_path, sessions_dir);

    let port = free_port();
    let auth_b64 = "b3BlbmNvZGU6dGVzdHBhc3M="; // base64("opencode:testpass")
    let basic_hdr = format!("Basic {auth_b64}");

    let http_child = Command::new(bin)
        .args([
            "--bind",
            &format!("127.0.0.1:{port}"),
            "--sock",
            sock_path.to_str().unwrap(),
            "--state-dir",
            state_dir.to_str().unwrap(),
            "--workdir",
            workdir.to_str().unwrap(),
        ])
        .env("MCODE_HTTP_PASSWORD", "testpass")
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let http_pid = http_child.id();
    let mut guard = Some(ChildGuard(http_child));
    wait_for_http_ready(port, &basic_hdr);

    // 1. Verify confinement via /proc/<pid>/status
    let proc_status = fs::read_to_string(format!("/proc/{http_pid}/status")).unwrap();
    assert!(proc_status.contains("NoNewPrivs:\t1"));
    assert!(proc_status.contains("Seccomp:\t2"));

    // 2. Auth checks (401 + conditional WWW-Authenticate, Basic, ?auth_token)
    let (s, h, _) = http_call(port, "GET", "/global/health", &[], "");
    assert_eq!(s, 401);
    assert!(h.contains("WWW-Authenticate: Basic"));

    let (s, h, _) = http_call(
        port,
        "GET",
        "/global/health",
        &[("Sec-Fetch-Mode", "cors")],
        "",
    );
    assert_eq!(s, 401);
    assert!(!h.contains("WWW-Authenticate"));

    let (s, _, b) = http_call(
        port,
        "GET",
        &format!("/api/info?auth_token={auth_b64}"),
        &[],
        "",
    );
    assert_eq!(s, 200);
    let info: Value = serde_json::from_str(&b).unwrap();
    assert_eq!(info["version"], "0.1.0-test");

    // 3. Static location / project / providers
    let (s, _, b) = http_call(
        port,
        "GET",
        "/api/location",
        &[("Authorization", &basic_hdr)],
        "",
    );
    assert_eq!(s, 200);
    assert!(b.contains(workdir.to_str().unwrap()));

    let (s, _, b) = http_call(
        port,
        "GET",
        "/provider",
        &[("Authorization", &basic_hdr)],
        "",
    );
    assert_eq!(s, 200);
    let prov: Value = serde_json::from_str(&b).unwrap();
    assert_eq!(prov["connected"][0], "mcode");

    let (s, _, b) = http_call(
        port,
        "GET",
        "/api/integration",
        &[("Authorization", &basic_hdr)],
        "",
    );
    assert_eq!(s, 200);
    let integrations: Value = serde_json::from_str(&b).unwrap();
    assert_eq!(integrations["data"][0]["id"], "mcode");
    assert_eq!(integrations["data"][0]["methods"][0]["type"], "key");

    let (s, _, b) = http_call(
        port,
        "GET",
        "/api/model",
        &[("Authorization", &basic_hdr)],
        "",
    );
    assert_eq!(s, 200);
    let models: Value = serde_json::from_str(&b).unwrap();
    assert_eq!(models["data"][0]["id"], "deepseek-chat");
    assert_eq!(models["data"][0]["modelID"], "deepseek-chat");
    assert_eq!(models["data"][0]["enabled"], true);
    assert_eq!(models["data"][0]["capabilities"]["input"][0], "text");
    assert_eq!(models["data"][0]["capabilities"]["tools"], true);

    let (s, _, b) = http_call(
        port,
        "GET",
        "/api/agent",
        &[("Authorization", &basic_hdr)],
        "",
    );
    assert_eq!(s, 200);
    let agents: Value = serde_json::from_str(&b).unwrap();
    assert_eq!(agents["data"][0]["id"], "build");
    assert_eq!(agents["data"][0]["mode"], "primary");

    for path in [
        "/api/skill",
        "/api/reference",
        "/api/command",
        "/api/plugin",
        "/api/mcp",
        "/api/form",
        "/api/pty",
    ] {
        let (s, _, b) = http_call(port, "GET", path, &[("Authorization", &basic_hdr)], "");
        assert_eq!(s, 200, "{path}");
        let body: Value = serde_json::from_str(&b).unwrap();
        assert!(body["data"].as_array().unwrap().is_empty(), "{path}");
    }

    // 4. Open SSE streams (v2 /api/event and v1 /event)
    let sse_v2 = TcpStream::connect(("127.0.0.1", port)).unwrap();
    sse_v2
        .set_read_timeout(Some(Duration::from_millis(200)))
        .unwrap();
    {
        let mut s = &sse_v2;
        write!(
            s,
            "GET /api/event HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nAuthorization: {basic_hdr}\r\n\r\n"
        )
        .unwrap();
    }
    let mut rd_v2 = BufReader::new(sse_v2);
    let init_v2 = read_sse_until(&mut rd_v2, "server.connected");
    assert!(init_v2.contains("\"type\":\"server.connected\""));

    let sse_v1 = TcpStream::connect(("127.0.0.1", port)).unwrap();
    sse_v1
        .set_read_timeout(Some(Duration::from_millis(200)))
        .unwrap();
    {
        let mut s = &sse_v1;
        write!(
            s,
            "GET /event HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nAuthorization: {basic_hdr}\r\n\r\n"
        )
        .unwrap();
    }
    let mut rd_v1 = BufReader::new(sse_v1);
    let init_v1 = read_sse_until(&mut rd_v1, "server.connected");
    assert!(init_v1.contains("\"type\":\"server.connected\""));

    // 5. Create session v2 + send async prompt
    let (s, _, b) = http_call(
        port,
        "POST",
        "/api/session",
        &[("Authorization", &basic_hdr)],
        r#"{"title":"Mobile Session"}"#,
    );
    assert_eq!(s, 200);
    let created: Value = serde_json::from_str(&b).unwrap();
    let ses_id = created["data"]["id"].as_str().unwrap().to_string();
    assert_eq!(ses_id, "ses_Mobile-Session");
    assert_eq!(created["data"]["model"]["providerID"], "mcode");

    let (s, _, b) = http_call(
        port,
        "POST",
        &format!("/api/session/{ses_id}/prompt"),
        &[("Authorization", &basic_hdr)],
        r#"{"text":"hello mobile"}"#,
    );
    assert_eq!(s, 200);
    let prompt_ack: Value = serde_json::from_str(&b).unwrap();
    assert_eq!(prompt_ack["data"]["type"], "user");

    let sse_v2_ev = read_sse_until(&mut rd_v2, "session.idle");
    assert!(sse_v2_ev.contains("\"session.text.delta\""));
    assert!(sse_v2_ev.contains("\"delta\":\"hi \""));
    assert!(sse_v2_ev.contains("\"session.text.ended\""));

    let sse_v1_ev = read_sse_until(&mut rd_v1, "session.idle");
    assert!(sse_v1_ev.contains("\"message.part.delta\""));
    assert!(sse_v1_ev.contains("\"message.updated\""));

    // 6. Restart mcode-http and confirm WAL read-only history survives!
    drop(rd_v2);
    drop(rd_v1);
    drop(guard.take());

    let port2 = free_port();
    let http_child2 = Command::new(bin)
        .args([
            "--bind",
            &format!("127.0.0.1:{port2}"),
            "--sock",
            sock_path.to_str().unwrap(),
            "--state-dir",
            state_dir.to_str().unwrap(),
            "--workdir",
            workdir.to_str().unwrap(),
        ])
        .env("MCODE_HTTP_PASSWORD", "testpass")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let _guard2 = ChildGuard(http_child2);
    wait_for_http_ready(port2, &basic_hdr);

    let (s, _, b) = http_call(
        port2,
        "GET",
        &format!("/api/session/{ses_id}/message"),
        &[("Authorization", &basic_hdr)],
        "",
    );
    assert_eq!(s, 200);
    let hist_v2: Value = serde_json::from_str(&b).unwrap();
    let arr = hist_v2["data"].as_array().unwrap();
    assert_eq!(arr.len(), 2);
    assert_eq!(arr[0]["type"], "user");
    assert_eq!(arr[0]["text"], "hello mobile");
    assert_eq!(arr[1]["type"], "assistant");
    assert_eq!(arr[1]["content"][0]["type"], "text");
    assert_eq!(arr[1]["content"][0]["text"], "hi there");

    // 7. Test v1 sync POST /session/:id/message + permission prompt & reply
    let sse2 = TcpStream::connect(("127.0.0.1", port2)).unwrap();
    sse2.set_read_timeout(Some(Duration::from_millis(200)))
        .unwrap();
    {
        let mut s = &sse2;
        write!(
            s,
            "GET /api/event HTTP/1.1\r\nHost: 127.0.0.1:{port2}\r\nAuthorization: {basic_hdr}\r\n\r\n"
        )
        .unwrap();
    }
    let mut rd2 = BufReader::new(sse2);
    let _ = read_sse_until(&mut rd2, "server.connected");

    let ses_for_sync = ses_id.clone();
    let hdr_for_sync = basic_hdr.clone();
    let sync_handle = thread::spawn(move || {
        http_call(
            port2,
            "POST",
            &format!("/session/{ses_for_sync}/message"),
            &[("Authorization", &hdr_for_sync)],
            r#"{"parts":[{"type":"text","text":"ask_perm"}]}"#,
        )
    });

    let perm_ev = read_sse_until(&mut rd2, "permission.asked");
    assert!(perm_ev.contains("\"id\":\"per_77\""));

    let (s, _, b) = http_call(
        port2,
        "GET",
        &format!("/api/session/{ses_id}/permission"),
        &[("Authorization", &basic_hdr)],
        "",
    );
    assert_eq!(s, 200);
    assert!(b.contains("per_77"));

    let (s, _, _) = http_call(
        port2,
        "POST",
        &format!("/api/session/{ses_id}/permission/per_77/reply"),
        &[("Authorization", &basic_hdr)],
        r#"{"decision":"once"}"#,
    );
    assert_eq!(s, 204);

    let (sync_status, _, sync_body) = sync_handle.join().unwrap();
    assert_eq!(sync_status, 200);
    let sync_json: Value = serde_json::from_str(&sync_body).unwrap();
    assert_eq!(sync_json["info"]["role"], "assistant");
    assert_eq!(sync_json["parts"][0]["text"], "hi there");
    assert_eq!(
        daemon_state.lock().unwrap().replies,
        vec![(77, "allow_once".into())]
    );

    // 8. Delete session
    let (s, _, _) = http_call(
        port2,
        "DELETE",
        &format!("/api/session/{ses_id}"),
        &[("Authorization", &basic_hdr)],
        "",
    );
    assert_eq!(s, 204);

    stop.store(true, Ordering::Relaxed);
    let _ = daemon_thread.join();
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn rate_limit_returns_429_retry_after_and_exempts_sse() {
    let bin = env!("CARGO_BIN_EXE_mcode-http");
    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let root = std::env::temp_dir().join(format!("mcode-http-ratelimit-{ts}"));
    let state_dir = root.join("state");
    let sessions_dir = state_dir.join("sessions");
    let workdir = root.join("repo");
    fs::create_dir_all(&sessions_dir).unwrap();
    fs::create_dir_all(&workdir).unwrap();
    let sock_path = root.join("ctl.sock");

    let (_daemon_state, stop, daemon_thread) = start_mock_daemon(&sock_path, sessions_dir);

    let port = free_port();
    let auth_b64 = "b3BlbmNvZGU6dGVzdHBhc3M=";
    let basic_hdr = format!("Basic {auth_b64}");
    let http_child = Command::new(bin)
        .args([
            "--bind",
            &format!("127.0.0.1:{port}"),
            "--sock",
            sock_path.to_str().unwrap(),
            "--state-dir",
            state_dir.to_str().unwrap(),
            "--workdir",
            workdir.to_str().unwrap(),
        ])
        .env("MCODE_HTTP_PASSWORD", "testpass")
        .env("MCODE_HTTP_RATE_LIMIT", "4")
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let _guard = ChildGuard(http_child);
    wait_for_http_ready(port, &basic_hdr);

    let mut saw_ok = false;
    let mut retry_ok = false;
    for _ in 0..8 {
        let (s, h, b) = http_call(
            port,
            "GET",
            "/global/health",
            &[("Authorization", &basic_hdr)],
            "",
        );
        if s == 200 {
            saw_ok = true;
        } else if s == 429 {
            assert!(b.contains("Too Many Requests"), "body: {b}");
            let ra = h
                .lines()
                .find_map(|l| l.strip_prefix("Retry-After: "))
                .and_then(|v| v.trim().parse::<u64>().ok())
                .unwrap_or(0);
            assert!(ra >= 1, "bad Retry-After in headers: {h}");
            retry_ok = true;
            break;
        } else {
            panic!("unexpected status {s}: {b}");
        }
    }
    assert!(saw_ok, "never saw a 200 within limit");
    assert!(retry_ok, "never saw 429 after exceeding limit");

    // SSE must bypass the rate limiter even while the IP is already limited.
    let sse = TcpStream::connect(("127.0.0.1", port)).unwrap();
    sse.set_read_timeout(Some(Duration::from_millis(200)))
        .unwrap();
    {
        let mut s = &sse;
        write!(
            s,
            "GET /api/event HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nAuthorization: {basic_hdr}\r\n\r\n"
        )
        .unwrap();
    }
    let mut rd = BufReader::new(sse);
    let init = read_sse_until(&mut rd, "server.connected");
    assert!(init.contains("\"type\":\"server.connected\""));

    let (s, h, _) = http_call(
        port,
        "GET",
        "/global/health",
        &[("Authorization", &basic_hdr)],
        "",
    );
    assert_eq!(s, 429);
    assert!(h.contains("Retry-After:"));

    stop.store(true, Ordering::Relaxed);
    let _ = daemon_thread.join();
    let _ = fs::remove_dir_all(&root);
}
