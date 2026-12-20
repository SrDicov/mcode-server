//! Out-of-process integration tests for the real `mcode-http` binary against a
//! scripted `mcd/1` Unix-socket daemon and real `events.wal` binary files.

use std::collections::VecDeque;
use std::fs;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use mcode_core::wal::{HEADER_LEN, RecordKind, WAL_FILE, WalRecordHeader};
use serde_json::{Value, json};

struct MockMedia {
    id: u64,
    name: String,
    mime: String,
    bytes: Vec<u8>,
}

#[derive(Default)]
struct MockDaemonState {
    sessions_dir: PathBuf,
    sessions: Vec<(u64, String, String)>,
    efforts: Vec<(String, String)>,
    media: Vec<MockMedia>,
    next_sid: u64,
    next_media: u64,
    next_turn: u64,
    prompts: Vec<(String, String, Vec<u64>)>,
    replies: Vec<(u64, String)>,
    aborts: Vec<String>,
}

struct DaemonReader {
    sock: RawFd,
    pending: Vec<u8>,
    fds: VecDeque<OwnedFd>,
}

impl DaemonReader {
    fn read_line(&mut self) -> io::Result<Option<String>> {
        loop {
            if let Some(pos) = self.pending.iter().position(|&b| b == b'\n') {
                let line: Vec<u8> = self.pending.drain(..=pos).collect();
                return Ok(Some(String::from_utf8_lossy(&line).trim().to_string()));
            }
            let mut buf = [0u8; 8192];
            let mut iov = libc::iovec {
                iov_base: buf.as_mut_ptr().cast(),
                iov_len: buf.len(),
            };
            let mut cbuf = [0u64; 8];
            // SAFETY: zeroed msghdr with valid buffers.
            let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
            msg.msg_iov = &raw mut iov;
            msg.msg_iovlen = 1;
            msg.msg_control = cbuf.as_mut_ptr().cast();
            msg.msg_controllen = std::mem::size_of_val(&cbuf) as _;
            // SAFETY: valid socket fd and initialized msghdr.
            let n = unsafe { libc::recvmsg(self.sock, &raw mut msg, 0) };
            if n < 0 {
                let e = io::Error::last_os_error();
                if e.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(e);
            }
            if n == 0 {
                return Ok(None);
            }
            // SAFETY: kernel-filled control buffer; CMSG macros walk within bounds.
            unsafe {
                let mut cmsg = libc::CMSG_FIRSTHDR(&raw const msg);
                while !cmsg.is_null() {
                    if (*cmsg).cmsg_level == libc::SOL_SOCKET
                        && (*cmsg).cmsg_type == libc::SCM_RIGHTS
                    {
                        let payload_len =
                            ((*cmsg).cmsg_len as usize).saturating_sub(libc::CMSG_LEN(0) as usize);
                        let count = payload_len / std::mem::size_of::<RawFd>();
                        let data = libc::CMSG_DATA(cmsg);
                        for i in 0..count {
                            let fd = std::ptr::read_unaligned(
                                data.add(i * std::mem::size_of::<RawFd>()).cast::<RawFd>(),
                            );
                            if fd >= 0 {
                                self.fds.push_back(OwnedFd::from_raw_fd(fd));
                            }
                        }
                    }
                    cmsg = libc::CMSG_NXTHDR(&raw const msg, cmsg);
                }
            }
            self.pending.extend_from_slice(&buf[..n as usize]);
        }
    }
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
        next_media: 1,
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
    let mut reader = DaemonReader {
        sock: stream.as_raw_fd(),
        pending: Vec::new(),
        fds: VecDeque::new(),
    };
    let mut subscribed: Vec<String> = Vec::new();

    while !stop.load(Ordering::Relaxed) {
        let trimmed = match reader.read_line() {
            Ok(Some(line)) => line,
            Ok(None) => break,
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                ) =>
            {
                continue;
            }
            Err(_) => break,
        };
        if trimmed.is_empty() {
            continue;
        }
        let req: Value = serde_json::from_str(&trimmed).unwrap();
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
                        {"id": "deepseek-chat", "context_window": 128000, "input_limit": 64000, "max_output": 8192, "supports_reasoning": false, "supports_tools": false, "input": ["text"], "output": ["text"], "temperature": false},
                        {"id": "deepseek-reasoner", "context_window": 128000, "max_output": 32768, "supports_reasoning": true, "supports_tools": true, "input": ["text"], "output": ["text"], "temperature": true, "efforts": ["minimal", "low", "high", "max"]},
                        {"id": "deepseek-flash", "context_window": 1048576, "input_limit": 983040, "max_output": 393216, "supports_reasoning": true, "supports_tools": true, "input": ["text", "image", "audio"], "output": ["text"], "temperature": true, "efforts": ["low", "high", "max"]}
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
                let effort = st
                    .efforts
                    .iter()
                    .find(|(n, _)| n == &name)
                    .map_or_else(|| "medium".to_string(), |(_, e)| e.clone());
                json!({
                    "id": id,
                    "result": {
                        "session_id": sid,
                        "name": name,
                        "model": model,
                        "effort": effort,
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
            "model.set" => {
                let name = params["session"].as_str().unwrap_or("").to_string();
                let model = params["model"].as_str().unwrap_or("").to_string();
                let mut st = state.lock().unwrap();
                if let Some(s) = st.sessions.iter_mut().find(|s| s.1 == name) {
                    s.2 = model.clone();
                    json!({"id": id, "result": {"session_id": s.0, "model": model, "effort": "medium"}})
                } else {
                    json!({"id": id, "error": {"code": "E_NOT_FOUND", "message": "not found"}})
                }
            }
            "effort.set" => {
                let name = params["session"].as_str().unwrap_or("").to_string();
                let effort = params["effort"].as_str().unwrap_or("").to_string();
                let mut st = state.lock().unwrap();
                let found = st
                    .sessions
                    .iter()
                    .find(|s| s.1 == name)
                    .map(|s| (s.0, s.2.clone()));
                if let Some((sid, model)) = found {
                    if let Some(slot) = st.efforts.iter_mut().find(|(n, _)| n == &name) {
                        slot.1 = effort.clone();
                    } else {
                        st.efforts.push((name, effort.clone()));
                    }
                    json!({"id": id, "result": {"session_id": sid, "model": model, "effort": effort}})
                } else {
                    json!({"id": id, "error": {"code": "E_NOT_FOUND", "message": "not found"}})
                }
            }
            "media.ingest" => {
                let name = params["name"].as_str().unwrap_or("").to_string();
                let bytes = match reader.fds.pop_front() {
                    Some(fd) => {
                        let mut f = fs::File::from(fd);
                        let mut v = Vec::new();
                        f.read_to_end(&mut v).unwrap();
                        v
                    }
                    None => Vec::new(),
                };
                let mime = if bytes.starts_with(b"%PDF") {
                    "application/pdf"
                } else {
                    "image/png"
                };
                let mut st = state.lock().unwrap();
                let mid = st.next_media;
                st.next_media += 1;
                let media_dir = st.sessions_dir.parent().unwrap().join("media");
                fs::create_dir_all(&media_dir).unwrap();
                fs::write(media_dir.join(format!("{mid}.bin")), &bytes).unwrap();
                let size = bytes.len() as u64;
                st.media.push(MockMedia {
                    id: mid,
                    name,
                    mime: mime.to_string(),
                    bytes,
                });
                json!({"id": id, "result": {"media_id": mid, "mime": mime, "size": size}})
            }
            "turn.send" => {
                let name = params["session"].as_str().unwrap().to_string();
                let prompt = params["prompt"].as_str().unwrap().to_string();
                let media_ids: Vec<u64> = params["media_ids"]
                    .as_array()
                    .map(|a| a.iter().filter_map(Value::as_u64).collect())
                    .unwrap_or_default();
                let (sid, tid, sdir, model, media_refs) = {
                    let mut st = state.lock().unwrap();
                    let session = st
                        .sessions
                        .iter()
                        .find(|s| s.1 == name)
                        .cloned()
                        .unwrap_or((1, name.clone(), "deepseek-chat".to_string()));
                    let (sid, _, model) = session;
                    if !media_ids.is_empty() && model != "deepseek-flash" {
                        let err = json!({
                            "id": id,
                            "error": {"code": "E_UNSUPPORTED", "message": format!("model {model} does not support attachments")}
                        });
                        let _ = writeln!(wr, "{err}");
                        let _ = wr.flush();
                        continue;
                    }
                    let tid = st.next_turn;
                    st.next_turn += 1;
                    st.prompts
                        .push((name.clone(), prompt.clone(), media_ids.clone()));
                    let refs: Vec<Value> = media_ids
                        .iter()
                        .filter_map(|mid| st.media.iter().find(|m| m.id == *mid))
                        .map(|m| {
                            json!({"id": m.id, "mime": m.mime, "name": m.name, "size": m.bytes.len()})
                        })
                        .collect();
                    (sid, tid, st.sessions_dir.clone(), model, refs)
                };
                let _ = model;
                let ack = json!({
                    "id": id,
                    "result": {"session_id": sid, "turn_id": tid, "queued": false, "queue_pos": 0}
                });
                writeln!(wr, "{ack}").unwrap();
                wr.flush().unwrap();

                let umsg = if media_refs.is_empty() {
                    json!({"seq": tid as u32 * 2, "role": "user", "content": prompt}).to_string()
                } else {
                    json!({"seq": tid as u32 * 2, "role": "user", "content": prompt, "media": media_refs})
                        .to_string()
                };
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
            "session.queue.list" => json!({
                "id": id,
                "result": {"session_id": 1, "items": []}
            }),
            "mcp.list" => json!({
                "id": id,
                "result": {"servers": [
                    {"name": "docs", "status": "connected"},
                    {"name": "broken", "status": "failed", "error": "spawn failed"},
                    {"name": "later", "status": "pending"}
                ]}
            }),
            "session.fork" => {
                let src = params["name"].as_str().unwrap_or("").to_string();
                let new_name = params["new_name"].as_str().unwrap_or("fork").to_string();
                let mut st = state.lock().unwrap();
                let sid = st.next_sid;
                st.next_sid += 1;
                let model = st
                    .sessions
                    .iter()
                    .find(|s| s.1 == src)
                    .map(|s| s.2.clone())
                    .unwrap_or_else(|| "deepseek-chat".to_string());
                st.sessions.push((sid, new_name.clone(), model));
                let _ = fs::create_dir_all(st.sessions_dir.join(&new_name));
                json!({
                    "id": id,
                    "result": {
                        "session_id": sid,
                        "name": new_name,
                        "forked_from": src,
                        "forked_messages": 2
                    }
                })
            }
            "session.undo_to" => json!({
                "id": id,
                "result": {"session_id": 1, "wal_bytes": 64, "undone": true, "removed": 2}
            }),
            "session.compact" | "session.undo" | "session.clear" => {
                let key = match method {
                    "session.compact" => "compacted",
                    "session.undo" => "undone",
                    _ => "cleared",
                };
                let mut res = serde_json::Map::new();
                res.insert("session_id".into(), json!(1));
                res.insert("wal_bytes".into(), json!(64));
                res.insert(key.into(), json!(true));
                json!({"id": id, "result": Value::Object(res)})
            }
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

fn base64_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in input.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = chunk.get(1).copied().map_or(0, u32::from);
        let b2 = chunk.get(2).copied().map_or(0, u32::from);
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 63) as usize] as char);
        out.push(TABLE[((n >> 12) & 63) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[((n >> 6) & 63) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(n & 63) as usize] as char
        } else {
            '='
        });
    }
    out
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

fn response_header<'a>(head: &'a str, name: &str) -> Option<&'a str> {
    head.lines().skip(1).find_map(|line| {
        let (k, v) = line.split_once(':')?;
        k.eq_ignore_ascii_case(name).then(|| v.trim())
    })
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
    fs::write(workdir.join("hello.txt"), b"hi").unwrap();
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
    assert_eq!(info["version"], "2.6.6");

    // Official app pairing: POST /api/pair -> one-time link -> token accepted as Basic password.
    let (s, _, b) = http_call(
        port,
        "POST",
        "/api/pair",
        &[("Authorization", &basic_hdr)],
        "",
    );
    assert_eq!(s, 200, "pair failed: {b}");
    let pair: Value = serde_json::from_str(&b).unwrap();
    let code = pair["code"].as_str().unwrap().to_string();
    assert!(!code.is_empty());
    assert_eq!(pair["expires_in"], 300);
    let (s, _, b) = http_call(
        port,
        "GET",
        &format!("/auth/connect/{code}"),
        &[("Accept", "application/json")],
        "",
    );
    assert_eq!(s, 200, "connect failed: {b}");
    let paired: Value = serde_json::from_str(&b).unwrap();
    let token = paired["token"].as_str().unwrap().to_string();
    let token_b64 = base64_encode(format!("opencode:{token}").as_bytes());
    let token_hdr = format!("Basic {token_b64}");
    let (s, _, _) = http_call(
        port,
        "GET",
        "/global/health",
        &[("Authorization", &token_hdr)],
        "",
    );
    assert_eq!(s, 200, "paired session token must authenticate");
    let (s, _, _) = http_call(
        port,
        "GET",
        &format!("/auth/connect/{code}"),
        &[("Accept", "application/json")],
        "",
    );
    assert_eq!(s, 401, "pairing code must be single-use");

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
    assert_eq!(models["data"][0]["capabilities"]["output"], json!(["text"]));
    assert_eq!(models["data"][0]["capabilities"]["tools"], false);
    assert_eq!(models["data"][0]["capabilities"]["temperature"], false);
    assert_eq!(models["data"][0]["limit"]["input"], 64000);
    let reasoner = models["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["id"] == "deepseek-reasoner")
        .unwrap();
    assert_eq!(reasoner["limit"]["context"], 128000);
    assert_eq!(reasoner["limit"]["output"], 32768);
    assert_eq!(reasoner["variants"].as_array().unwrap().len(), 4);
    assert_eq!(reasoner["variants"][0]["id"], "minimal");
    assert_eq!(
        reasoner["variants"][0]["settings"]["reasoningEffort"],
        "minimal"
    );
    let flash = models["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["id"] == "deepseek-flash")
        .unwrap();
    assert_eq!(
        flash["capabilities"]["input"],
        json!(["text", "image", "audio"])
    );
    assert_eq!(flash["limit"]["context"], 1048576);
    assert_eq!(flash["limit"]["input"], 983040);
    assert_eq!(flash["limit"]["output"], 393216);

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
    assert_eq!(
        agents["data"][0]["request"]["settings"],
        serde_json::json!({})
    );
    assert_eq!(
        agents["data"][0]["permissions"][0],
        serde_json::json!({"action": "*", "resource": "*", "effect": "allow"})
    );

    let wd = workdir.to_str().unwrap();
    let (s, _, b) = http_call(
        port,
        "GET",
        &format!("/api/fs/list?location%5Bdirectory%5D={wd}"),
        &[("Authorization", &basic_hdr)],
        "",
    );
    assert_eq!(s, 200, "fs list location failed: {b}");
    let list: Value = serde_json::from_str(&b).unwrap();
    assert_eq!(list["location"]["directory"], wd);
    assert_eq!(list["data"][0]["path"], "hello.txt");

    let (s, _, _) = http_call(
        port,
        "GET",
        "/api/fs/list?location%5Bdirectory%5D=/etc",
        &[("Authorization", &basic_hdr)],
        "",
    );
    assert_eq!(s, 404, "location outside workdir must fail closed");

    let (s, _, b) = http_call(
        port,
        "GET",
        &format!("/api/fs/read/hello.txt?location%5Bdirectory%5D={wd}"),
        &[("Authorization", &basic_hdr)],
        "",
    );
    assert_eq!(s, 200);
    assert_eq!(b, "hi");

    for path in [
        "/api/skill",
        "/api/reference",
        "/api/plugin",
        "/api/form",
        "/api/pty",
        "/api/shell",
    ] {
        let (s, _, b) = http_call(port, "GET", path, &[("Authorization", &basic_hdr)], "");
        assert_eq!(s, 200, "{path}: {b}");
        let v: Value = serde_json::from_str(&b).unwrap();
        assert_eq!(v["location"]["directory"], wd, "{path}: {b}");
        assert_eq!(v["data"], json!([]), "{path}: {b}");
    }
    let (s, _, b) = http_call(
        port,
        "GET",
        "/api/command",
        &[("Authorization", &basic_hdr)],
        "",
    );
    assert_eq!(s, 200);
    let cmds: Value = serde_json::from_str(&b).unwrap();
    assert_eq!(cmds["data"][0]["name"], "compact");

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

    let (s, _, _) = http_call(
        port,
        "POST",
        &format!("/api/session/{ses_id}/model"),
        &[("Authorization", &basic_hdr)],
        r#"{"model":{"id":"","providerID":"mcode"}}"#,
    );
    assert_eq!(s, 400);

    let (s, _, _) = http_call(
        port,
        "POST",
        "/api/session/ses_Missing/model",
        &[("Authorization", &basic_hdr)],
        r#"{"model":{"id":"deepseek-reasoner","providerID":"mcode"}}"#,
    );
    assert_eq!(s, 404);

    let (s, _, _) = http_call(
        port,
        "POST",
        &format!("/api/session/{ses_id}/agent"),
        &[("Authorization", &basic_hdr)],
        r#"{"agent":""}"#,
    );
    assert_eq!(s, 400);

    let (s, _, _) = http_call(
        port,
        "POST",
        &format!("/api/session/{ses_id}/agent"),
        &[("Authorization", &basic_hdr)],
        r#"{"agent":"build"}"#,
    );
    assert_eq!(s, 204);

    let (s, _, _) = http_call(
        port,
        "POST",
        &format!("/api/session/{ses_id}/agent"),
        &[("Authorization", &basic_hdr)],
        r#"{"agent":"plan"}"#,
    );
    assert_eq!(s, 404);

    let (s, _, _) = http_call(
        port,
        "POST",
        &format!("/api/session/{ses_id}/model"),
        &[("Authorization", &basic_hdr)],
        r#"{"model":{"id":"deepseek-reasoner","providerID":"mcode","variant":"high"}}"#,
    );
    assert_eq!(s, 204);

    let (s, _, b) = http_call(
        port,
        "GET",
        &format!("/api/session/{ses_id}"),
        &[("Authorization", &basic_hdr)],
        "",
    );
    assert_eq!(s, 200);
    let reopened: Value = serde_json::from_str(&b).unwrap();
    assert_eq!(reopened["data"]["model"]["id"], "deepseek-reasoner");
    assert_eq!(reopened["data"]["model"]["variant"], "high");
    assert_eq!(reopened["data"]["agent"], "build");

    let (s, _, b) = http_call(
        port,
        "GET",
        &format!("/api/session/{ses_id}/inbox"),
        &[("Authorization", &basic_hdr)],
        "",
    );
    assert_eq!(s, 200);
    let inbox: Value = serde_json::from_str(&b).unwrap();
    assert!(inbox["data"].as_array().unwrap().is_empty());

    let (s, _, _) = http_call(
        port,
        "GET",
        &format!("/api/session/{ses_id}/diff?from=msg_1"),
        &[("Authorization", &basic_hdr)],
        "",
    );
    assert_eq!(s, 501);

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

    // 5b. TUI parity routes: compact, revert, inbox, fork, command, rename.
    let ses_name = ses_id.strip_prefix("ses_").unwrap();
    let user_mid = format!("msg_{ses_name}_000000c8");

    let (s, _, b) = http_call(
        port,
        "POST",
        &format!("/api/session/{ses_id}/compact"),
        &[("Authorization", &basic_hdr)],
        "{}",
    );
    assert_eq!(s, 200);
    let compact: Value = serde_json::from_str(&b).unwrap();
    assert_eq!(compact["data"]["type"], "compaction");

    let (s, _, b) = http_call(
        port,
        "POST",
        &format!("/api/session/{ses_id}/revert/stage"),
        &[("Authorization", &basic_hdr)],
        &format!(r#"{{"messageID":"{user_mid}"}}"#),
    );
    assert_eq!(s, 200);
    let staged: Value = serde_json::from_str(&b).unwrap();
    assert_eq!(staged["data"]["messageID"], user_mid);

    let (s, _, _) = http_call(
        port,
        "DELETE",
        &format!("/api/session/{ses_id}/revert"),
        &[("Authorization", &basic_hdr)],
        "",
    );
    assert_eq!(s, 204);

    let (s, _, _) = http_call(
        port,
        "POST",
        &format!("/api/session/{ses_id}/revert/stage"),
        &[("Authorization", &basic_hdr)],
        &format!(r#"{{"messageID":"{user_mid}"}}"#),
    );
    assert_eq!(s, 200);

    let (s, _, _) = http_call(
        port,
        "POST",
        &format!("/api/session/{ses_id}/revert/commit"),
        &[("Authorization", &basic_hdr)],
        "",
    );
    assert_eq!(s, 204);

    let (s, _, _) = http_call(
        port,
        "PATCH",
        &format!("/api/session/{ses_id}/inbox/msg_user_00000064"),
        &[("Authorization", &basic_hdr)],
        r#"{"delivery":"steer"}"#,
    );
    assert_eq!(s, 501);

    let (s, _, _) = http_call(
        port,
        "PATCH",
        &format!("/api/session/{ses_id}/inbox/msg_user_00000064"),
        &[("Authorization", &basic_hdr)],
        r#"{"delivery":"queue"}"#,
    );
    assert_eq!(s, 204);

    let (s, _, _) = http_call(
        port,
        "DELETE",
        &format!("/api/session/{ses_id}/inbox/msg_user_00000064"),
        &[("Authorization", &basic_hdr)],
        "",
    );
    assert_eq!(s, 204);

    let (s, _, b) = http_call(
        port,
        "POST",
        &format!("/api/session/{ses_id}/fork"),
        &[("Authorization", &basic_hdr)],
        "{}",
    );
    assert_eq!(s, 200);
    let forked: Value = serde_json::from_str(&b).unwrap();
    assert!(forked["data"]["id"].as_str().unwrap().starts_with("ses_"));

    let (s, _, _) = http_call(
        port,
        "POST",
        &format!("/api/session/{ses_id}/command"),
        &[("Authorization", &basic_hdr)],
        r#"{"name":"nope"}"#,
    );
    assert_eq!(s, 404);

    let (s, _, _) = http_call(
        port,
        "POST",
        &format!("/api/session/{ses_id}/command"),
        &[("Authorization", &basic_hdr)],
        r#"{"name":"rename","text":"Renamed Session"}"#,
    );
    assert_eq!(s, 204);

    let (s, _, b) = http_call(
        port,
        "GET",
        &format!("/api/session/{ses_id}"),
        &[("Authorization", &basic_hdr)],
        "",
    );
    assert_eq!(s, 200);
    let renamed: Value = serde_json::from_str(&b).unwrap();
    assert_eq!(renamed["data"]["title"], "Renamed Session");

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

    // Title persisted on disk across restart (sidecar under state_dir/titles).
    assert_eq!(
        fs::read_to_string(state_dir.join("titles").join("Mobile-Session.title")).unwrap(),
        "Renamed Session"
    );
    let (s, _, b) = http_call(
        port2,
        "GET",
        &format!("/api/session/{ses_id}"),
        &[("Authorization", &basic_hdr)],
        "",
    );
    assert_eq!(s, 200);
    let renamed_after: Value = serde_json::from_str(&b).unwrap();
    assert_eq!(renamed_after["data"]["title"], "Renamed Session");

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

    // A GET after DELETE must not resurrect the session (session.get is 404).
    let (s, _, _) = http_call(
        port2,
        "GET",
        &format!("/api/session/{ses_id}"),
        &[("Authorization", &basic_hdr)],
        "",
    );
    assert_eq!(s, 404);
    assert!(!state_dir.join("sessions").join("Mobile-Session").is_dir());

    stop.store(true, Ordering::Relaxed);
    let _ = daemon_thread.join();
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn p2a_surfaces_are_typed_unsupported_and_context_reads_wal() {
    let bin = env!("CARGO_BIN_EXE_mcode-http");
    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let root = std::env::temp_dir().join(format!("mcode-http-p2a-{ts}"));
    let state_dir = root.join("state");
    let sessions_dir = state_dir.join("sessions");
    let workdir = root.join("repo");
    fs::create_dir_all(&sessions_dir).unwrap();
    fs::create_dir_all(&workdir).unwrap();
    let sock_path = root.join("ctl.sock");

    let (_daemon_state, stop, daemon_thread) = start_mock_daemon(&sock_path, sessions_dir);
    let port = free_port();
    let basic_hdr = "Basic b3BlbmNvZGU6dGVzdHBhc3M=".to_string();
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
        .env("MCODE_HTTP_RATE_LIMIT", "1000")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let _guard = ChildGuard(http_child);
    wait_for_http_ready(port, &basic_hdr);

    let (s, _, b) = http_call(
        port,
        "POST",
        "/api/session",
        &[("Authorization", &basic_hdr)],
        r#"{"title":"P2A"}"#,
    );
    assert_eq!(s, 200, "create session: {b}");
    let created: Value = serde_json::from_str(&b).unwrap();
    let ses_id = created["data"]["id"].as_str().unwrap().to_string();

    // /context reuses the WAL transcript (mcode compacts the WAL in place).
    let (s, _, b) = http_call(
        port,
        "GET",
        &format!("/api/session/{ses_id}/context"),
        &[("Authorization", &basic_hdr)],
        "",
    );
    assert_eq!(s, 200, "context: {b}");
    let ctx: Value = serde_json::from_str(&b).unwrap();
    assert!(ctx["data"].as_array().is_some_and(|a| a.is_empty()));
    assert!(
        ctx.get("cursor").is_none(),
        "/context returns only {{data}}, not the list cursor: {b}"
    );

    // Unknown session context must 404 and never create a session on disk.
    let (s, _, _) = http_call(
        port,
        "GET",
        "/api/session/ses_Missing/context",
        &[("Authorization", &basic_hdr)],
        "",
    );
    assert_eq!(s, 404);
    assert!(!state_dir.join("sessions").join("Missing").is_dir());

    let form_path = format!("/api/session/{ses_id}/form");
    let form_item_path = format!("/api/session/{ses_id}/form/form_1");
    let asset_path = format!("/api/experimental/session/{ses_id}/asset");
    let permission_item_path = format!("/api/session/{ses_id}/permission/per_1");
    let context_usage = format!("/api/session/{ses_id}/context/usage");
    let log_path = format!("/api/session/{ses_id}/log");
    let background = format!("/api/session/{ses_id}/background");
    let view = format!("/api/session/{ses_id}/view");
    let environment = format!("/api/session/{ses_id}/environment");
    let move_path = format!("/api/session/{ses_id}/move");
    let shell_path = format!("/api/session/{ses_id}/shell");
    let synthetic_path = format!("/api/session/{ses_id}/synthetic");
    let export_path = format!("/api/experimental/session/{ses_id}/export");
    let context_raw = format!("/api/session/{ses_id}/context/raw");
    let generate = format!("/api/session/{ses_id}/generate");
    let diff = format!("/api/session/{ses_id}/diff");
    let session_skill = format!("/api/experimental/session/{ses_id}/skill");
    let session_stats = format!("/api/experimental/session/{ses_id}/stats");
    let session_import = format!("/api/experimental/session/{ses_id}/import");
    // MCP panel list is real (GET /api/mcp); runtime connect/disconnect stay 501.
    let (s, _, b) = http_call(
        port,
        "GET",
        "/api/mcp",
        &[("Authorization", &basic_hdr)],
        "",
    );
    assert_eq!(s, 200, "mcp list: {b}");
    let mcp: Value = serde_json::from_str(&b).unwrap();
    assert_eq!(mcp["location"]["directory"], workdir.to_str().unwrap());
    assert_eq!(mcp["data"][0]["name"], "docs");
    assert_eq!(mcp["data"][0]["status"]["status"], "connected");
    assert!(mcp["data"][0]["status"].get("error").is_none());
    assert_eq!(mcp["data"][1]["status"]["status"], "failed");
    assert_eq!(mcp["data"][1]["status"]["error"], "spawn failed");
    assert_eq!(mcp["data"][2]["status"]["status"], "pending");
    let (s, _, b) = http_call(
        port,
        "GET",
        "/api/mcp/resource",
        &[("Authorization", &basic_hdr)],
        "",
    );
    assert_eq!(s, 200, "mcp resource catalog: {b}");
    let v: Value = serde_json::from_str(&b).unwrap();
    assert_eq!(
        v["data"],
        json!({"resources": [], "templates": []}),
        "mcp resource catalog: {b}"
    );
    let (s, _, b) = http_call(
        port,
        "GET",
        "/api/experimental/migration/v1",
        &[("Authorization", &basic_hdr)],
        "",
    );
    assert_eq!(s, 200, "v1 migration status: {b}");
    assert_eq!(
        serde_json::from_str::<Value>(&b).unwrap()["status"],
        "completed",
        "v1 migration status: {b}"
    );

    let routes: Vec<(&str, &str)> = vec![
        ("POST", "/api/worktree"),
        ("POST", "/api/shell"),
        ("POST", "/api/pty"),
        ("POST", "/api/experimental/mcp/srv/connect"),
        ("POST", "/api/experimental/mcp/srv/disconnect"),
        ("POST", "/api/experimental/job/1/cancel"),
        ("GET", "/api/experimental/automation"),
        ("POST", "/api/experimental/automation"),
        ("GET", "/api/credential"),
        ("GET", "/api/integration/default/connect/oauth/x"),
        ("GET", "/api/experimental/usage/limits"),
        ("GET", &export_path),
        ("GET", "/api/config/shell"),
        ("POST", &form_path),
        ("GET", &form_item_path),
        ("GET", &asset_path),
        ("PATCH", "/api/experimental/automation/aut_1"),
        ("POST", "/api/experimental/generate/speech"),
        ("POST", "/api/experimental/generate/transcription"),
        ("POST", "/api/experimental/location/scratch"),
        ("POST", "/api/rpc/opencode.goal/get"),
        ("GET", "/api/plugin/gui"),
        ("POST", "/api/plugin/check"),
        ("GET", &permission_item_path),
        ("POST", "/api/experimental/voice/session"),
        ("POST", "/api/experimental/fs/write"),
        ("PATCH", "/api/experimental/push/settings"),
        ("GET", &context_usage),
        ("GET", &context_raw),
        ("GET", &log_path),
        ("GET", &diff),
        ("POST", &background),
        ("PUT", &environment),
        ("POST", &generate),
        ("POST", &move_path),
        ("POST", &shell_path),
        ("POST", &synthetic_path),
        ("POST", "/api/experimental/persistent-pty/shutdown"),
        ("POST", "/api/experimental/integration/wellknown"),
        ("GET", "/api/experimental/client-mcp"),
        ("POST", &session_skill),
        ("GET", &session_stats),
        ("POST", &session_import),
    ];
    for (method, path) in routes {
        let (s, _, b) = http_call(port, method, path, &[("Authorization", &basic_hdr)], "");
        assert_eq!(s, 501, "{method} {path} -> {s} {b}");
        let v: Value = serde_json::from_str(&b).unwrap();
        assert_eq!(v["error"], "E_UNSUPPORTED", "{method} {path} body: {b}");
        assert!(
            v["message"]
                .as_str()
                .is_some_and(|m| m.len() > 30 && m.contains("not supported")),
            "{method} {path} needs a specific message: {b}"
        );
        assert!(
            v["hint"].as_str().is_some_and(|h| h.len() > 15),
            "{method} {path} needs an actionable hint: {b}"
        );
    }

    // Steering delivery is a typed 501 too, not a silent 204.
    let (s, _, b) = http_call(
        port,
        "PATCH",
        &format!("/api/session/{ses_id}/inbox/inbox_1"),
        &[("Authorization", &basic_hdr)],
        r#"{"delivery":"steer"}"#,
    );
    assert_eq!(s, 501, "steer: {b}");
    let v: Value = serde_json::from_str(&b).unwrap();
    assert_eq!(v["error"], "E_UNSUPPORTED");

    // Session shell is a typed 501 that points at the supported bash path.
    let (s, _, b) = http_call(
        port,
        "POST",
        &shell_path,
        &[("Authorization", &basic_hdr)],
        r#"{"command":"echo hi"}"#,
    );
    assert_eq!(s, 501, "session shell: {b}");
    let v: Value = serde_json::from_str(&b).unwrap();
    assert_eq!(v["error"], "E_UNSUPPORTED");
    assert!(
        v["message"]
            .as_str()
            .is_some_and(|m| m.contains("bash tool")),
        "shell rationale must point to the bash tool: {b}"
    );

    // OpenCode 2.6.6: form.list is a real empty list (mcode never creates forms);
    // session.view is a 204 no-op (mcode has no unread state). Mutations stay 501.
    let (s, _, b) = http_call(
        port,
        "GET",
        &form_path,
        &[("Authorization", &basic_hdr)],
        "",
    );
    assert_eq!(s, 200, "form list: {b}");
    let v: Value = serde_json::from_str(&b).unwrap();
    assert_eq!(v["data"], json!([]));
    let (s, _, _) = http_call(
        port,
        "GET",
        "/api/session/ses_Missing/form",
        &[("Authorization", &basic_hdr)],
        "",
    );
    assert_eq!(s, 404);
    // OpenCode 2.6.6: a session without live capabilities lists no pending
    // permissions (200 empty), and listing must not create or boot it.
    let (s, _, b) = http_call(
        port,
        "GET",
        "/api/session/ses_Missing/permission",
        &[("Authorization", &basic_hdr)],
        "",
    );
    assert_eq!(s, 200, "missing session permission: {b}");
    assert_eq!(
        serde_json::from_str::<Value>(&b).unwrap()["data"],
        json!([]),
        "missing session permission: {b}"
    );
    let (s, _, b) = http_call(
        port,
        "GET",
        "/session/ses_Missing/permission",
        &[("Authorization", &basic_hdr)],
        "",
    );
    assert_eq!(s, 200, "v1 missing session permission: {b}");
    assert_eq!(b.trim(), "[]", "v1 missing session permission: {b}");
    assert!(!state_dir.join("sessions").join("Missing").is_dir());
    let (s, _, _) = http_call(
        port,
        "POST",
        &view,
        &[("Authorization", &basic_hdr)],
        r#"{"idle":1797698993000}"#,
    );
    assert_eq!(s, 204);
    let (s, _, _) = http_call(port, "POST", &view, &[("Authorization", &basic_hdr)], "{}");
    assert_eq!(s, 400);
    let (s, _, _) = http_call(
        port,
        "POST",
        "/api/session/ses_Missing/view",
        &[("Authorization", &basic_hdr)],
        r#"{"idle":1}"#,
    );
    assert_eq!(s, 404);

    stop.store(true, Ordering::Relaxed);
    let _ = daemon_thread.join();
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn opencode_v264_tier1_readonly_surfaces() {
    let bin = env!("CARGO_BIN_EXE_mcode-http");
    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let root = std::env::temp_dir().join(format!("mcode-http-tier1-{ts}"));
    let state_dir = root.join("state");
    let sessions_dir = state_dir.join("sessions");
    let workdir = root.join("repo");
    let linked = root.join("linked");
    fs::create_dir_all(&sessions_dir).unwrap();
    fs::create_dir_all(workdir.join(".git/refs/heads")).unwrap();
    fs::create_dir_all(workdir.join(".git/refs/remotes/origin")).unwrap();
    fs::create_dir_all(workdir.join(".git/worktrees/wt1")).unwrap();
    fs::create_dir_all(workdir.join(".mcode/skills/alpha")).unwrap();
    fs::create_dir_all(workdir.join(".claude/skills/beta")).unwrap();
    fs::create_dir_all(&linked).unwrap();

    // .git fixture: branch feature/x, origin default branch main, one linked worktree.
    fs::write(workdir.join(".git/HEAD"), "ref: refs/heads/feature/x\n").unwrap();
    fs::write(
        workdir.join(".git/refs/heads/main"),
        "0000000000000000000000000000000000000000\n",
    )
    .unwrap();
    fs::write(
        workdir.join(".git/refs/remotes/origin/HEAD"),
        "ref: refs/remotes/origin/main\n",
    )
    .unwrap();
    fs::write(
        workdir.join(".git/refs/remotes/origin/main"),
        "0000000000000000000000000000000000000000\n",
    )
    .unwrap();
    fs::write(
        workdir.join(".git/worktrees/wt1/gitdir"),
        format!("{}/.git\n", linked.display()),
    )
    .unwrap();

    fs::write(
        workdir.join(".mcode/skills/alpha/SKILL.md"),
        "---\nname: alpha-skill\ndescription: Alpha does things\n---\n# Alpha\nbody line\n",
    )
    .unwrap();
    fs::write(
        workdir.join(".claude/skills/beta/SKILL.md"),
        "# Beta\n\nBeta first paragraph.\n",
    )
    .unwrap();

    let sock_path = root.join("ctl.sock");
    let (_daemon_state, stop, daemon_thread) = start_mock_daemon(&sock_path, sessions_dir);
    let port = free_port();
    let basic_hdr = "Basic b3BlbmNvZGU6dGVzdHBhc3M=".to_string();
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
        .env("MCODE_HTTP_RATE_LIMIT", "1000")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let _guard = ChildGuard(http_child);
    wait_for_http_ready(port, &basic_hdr);
    let auth = [("Authorization", basic_hdr.as_str())];
    let wd = workdir.to_str().unwrap();

    // GET /api/vcs reads .git without spawning git.
    let (s, _, b) = http_call(port, "GET", "/api/vcs", &auth, "");
    assert_eq!(s, 200, "vcs: {b}");
    let vcs: Value = serde_json::from_str(&b).unwrap();
    assert_eq!(vcs["location"]["directory"], wd);
    assert_eq!(vcs["data"]["provider"], "git");
    assert_eq!(vcs["data"]["branch"]["current"], "feature/x");
    assert_eq!(vcs["data"]["branch"]["default"], "main");

    // GET /api/worktree lists the root checkout plus the linked worktree.
    let (s, _, b) = http_call(port, "GET", "/api/worktree", &auth, "");
    assert_eq!(s, 400, "worktree without projectID: {b}");
    let (s, _, b) = http_call(port, "GET", "/api/worktree?projectID=prj_other", &auth, "");
    assert_eq!(s, 404, "worktree unknown project: {b}");
    let (s, _, b) = http_call(port, "GET", "/api/worktree?projectID=prj_mcode", &auth, "");
    assert_eq!(s, 200, "worktree: {b}");
    let wts: Value = serde_json::from_str(&b).unwrap();
    assert_eq!(wts.as_array().unwrap().len(), 2, "worktrees: {b}");
    assert!(
        wts[0]["directory"]
            .as_str()
            .is_some_and(|d| d.ends_with("/repo")),
        "root worktree: {b}"
    );
    assert!(
        wts[0].get("strategy").is_none(),
        "root has no strategy: {b}"
    );
    assert_eq!(wts[1]["strategy"], "git");
    assert!(
        wts[1]["directory"]
            .as_str()
            .is_some_and(|d| d.ends_with("/linked")),
        "linked worktree: {b}"
    );

    // GET /api/skill scans workdir skill roots (and carries weak ETag/304).
    let (s, h, b) = http_call(port, "GET", "/api/skill", &auth, "");
    assert_eq!(s, 200, "skills: {b}");
    let skills: Value = serde_json::from_str(&b).unwrap();
    assert_eq!(skills["location"]["directory"], wd);
    let list = skills["data"].as_array().unwrap();
    assert_eq!(list.len(), 2, "skills: {b}");
    let alpha = list.iter().find(|x| x["name"] == "alpha-skill").unwrap();
    assert_eq!(alpha["id"], "alpha");
    assert_eq!(alpha["description"], "Alpha does things");
    assert_eq!(alpha["content"], "# Alpha\nbody line\n");
    assert!(alpha["path"].as_str().unwrap().ends_with("/alpha/SKILL.md"));
    let beta = list.iter().find(|x| x["id"] == "beta").unwrap();
    assert_eq!(beta["name"], "beta");
    assert!(beta.get("description").is_none(), "beta: {b}");
    assert!(
        beta["content"]
            .as_str()
            .unwrap()
            .contains("Beta first paragraph.")
    );
    let etag = response_header(&h, "etag").unwrap().to_string();
    assert!(etag.starts_with("W/\""), "skill etag: {etag}");
    let (s, _, b) = http_call(
        port,
        "GET",
        "/api/skill",
        &[("Authorization", &basic_hdr), ("If-None-Match", &etag)],
        "",
    );
    assert_eq!(s, 304, "skill revalidate: {b}");

    // Surface lists that are truthfully empty (no plugins, references, forms,
    // PTYs, shells, saved approvals, or background jobs in mcode-http).
    for path in [
        "/api/reference",
        "/api/plugin",
        "/api/form",
        "/api/pty",
        "/api/shell",
    ] {
        let (s, _, b) = http_call(port, "GET", path, &auth, "");
        assert_eq!(s, 200, "{path}: {b}");
        let v: Value = serde_json::from_str(&b).unwrap();
        assert_eq!(v["location"]["directory"], wd, "{path}: {b}");
        assert_eq!(v["data"], json!([]), "{path}: {b}");
    }
    for path in ["/api/permission/saved", "/api/experimental/job"] {
        let (s, _, b) = http_call(port, "GET", path, &auth, "");
        assert_eq!(s, 200, "{path}: {b}");
        let v: Value = serde_json::from_str(&b).unwrap();
        assert_eq!(v["data"], json!([]), "{path}: {b}");
    }

    // Remaining 501s carry a specific message and an actionable hint; push
    // device registration no longer fakes success.
    for (method, path, needle) in [
        ("GET", "/api/vcs/status", "git"),
        ("POST", "/api/worktree/refresh", "worktree"),
        ("GET", "/api/experimental/automation", "scheduler"),
        ("PUT", "/api/experimental/push/device/dev1", "push"),
        ("GET", "/api/experimental/client-mcp", "MCP"),
        ("PATCH", "/api/project/prj_mcode", "project metadata"),
        (
            "POST",
            "/api/session/ses_missing/permission",
            "ad-hoc permission",
        ),
        ("POST", "/api/rpc/opencode.goal/get", "plugin"),
    ] {
        let (s, _, b) = http_call(port, method, path, &auth, "");
        assert_eq!(s, 501, "{method} {path}: {b}");
        let v: Value = serde_json::from_str(&b).unwrap();
        assert_eq!(v["error"], "E_UNSUPPORTED", "{method} {path}: {b}");
        assert!(
            v["message"].as_str().is_some_and(|m| m.contains(needle)),
            "{method} {path} message should mention {needle}: {b}"
        );
        assert!(
            v["hint"].as_str().is_some_and(|h| h.len() > 15),
            "{method} {path} missing hint: {b}"
        );
    }

    // Without .git: /api/vcs reports an empty branch and /api/worktree is empty.
    fs::remove_dir_all(workdir.join(".git")).unwrap();
    let (s, _, b) = http_call(port, "GET", "/api/vcs", &auth, "");
    assert_eq!(s, 200, "no-git vcs: {b}");
    let vcs: Value = serde_json::from_str(&b).unwrap();
    assert_eq!(vcs["data"], json!({"branch": {}}), "no-git vcs: {b}");
    let (s, _, b) = http_call(port, "GET", "/api/worktree?projectID=prj_mcode", &auth, "");
    assert_eq!(s, 200, "no-git worktree: {b}");
    assert_eq!(b.trim(), "[]", "no-git worktree: {b}");

    stop.store(true, Ordering::Relaxed);
    let _ = daemon_thread.join();
    let _ = fs::remove_dir_all(&root);
}

fn wait_for_media_history(port: u16, ses_id: &str, auth_hdr: &str) -> Value {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let (s, _, b) = http_call(
            port,
            "GET",
            &format!("/api/session/{ses_id}/message"),
            &[("Authorization", auth_hdr)],
            "",
        );
        if s == 200
            && let Ok(v) = serde_json::from_str::<Value>(&b)
            && v["data"].as_array().is_some_and(|a| a.len() >= 2)
        {
            return v;
        }
        if Instant::now() > deadline {
            panic!("media history did not appear; last body: {b}");
        }
        thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn attachments_flow_over_scm_rights_and_history_files() {
    let bin = env!("CARGO_BIN_EXE_mcode-http");
    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let root = std::env::temp_dir().join(format!("mcode-http-attach-{ts}"));
    let state_dir = root.join("state");
    let sessions_dir = state_dir.join("sessions");
    let workdir = root.join("repo");
    fs::create_dir_all(&sessions_dir).unwrap();
    fs::create_dir_all(&workdir).unwrap();
    let sock_path = root.join("ctl.sock");

    let (daemon_state, stop, daemon_thread) = start_mock_daemon(&sock_path, sessions_dir);

    let port = free_port();
    let auth_b64 = "b3BlbmNvZGU6dGVzdHBhc3M=";
    let basic_hdr = format!("Basic {auth_b64}");
    let spawn_http = |port: u16| {
        Command::new(bin)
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
            .stderr(Stdio::null())
            .spawn()
            .unwrap()
    };
    let guard = ChildGuard(spawn_http(port));
    wait_for_http_ready(port, &basic_hdr);

    // Model metadata advertises multimodal capabilities from the shared table.
    let (s, _, b) = http_call(
        port,
        "GET",
        "/api/model",
        &[("Authorization", &basic_hdr)],
        "",
    );
    assert_eq!(s, 200);
    let models: Value = serde_json::from_str(&b).unwrap();
    let flash = models["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["id"] == "deepseek-flash")
        .unwrap();
    assert!(
        flash["capabilities"]["input"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m == "image")
    );
    let chat = models["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["id"] == "deepseek-chat")
        .unwrap();
    assert_eq!(chat["capabilities"]["input"], json!(["text"]));

    // Create a multimodal session and select an image-capable model.
    let (s, _, b) = http_call(
        port,
        "POST",
        "/api/session",
        &[("Authorization", &basic_hdr)],
        r#"{"title":"Media Session"}"#,
    );
    assert_eq!(s, 200);
    let created: Value = serde_json::from_str(&b).unwrap();
    let ses_id = created["data"]["id"].as_str().unwrap().to_string();
    let (s, _, _) = http_call(
        port,
        "POST",
        &format!("/api/session/{ses_id}/model"),
        &[("Authorization", &basic_hdr)],
        r#"{"model":{"id":"deepseek-flash","providerID":"mcode"}}"#,
    );
    assert_eq!(s, 204);

    // Prompt with an inline data URL attachment.
    let png_b64 = "iVBORw0KGgo="; // 8-byte PNG signature
    let body = json!({
        "text": "look at this",
        "files": [{"uri": format!("data:image/png;base64,{png_b64}"), "name": "photo.png"}]
    })
    .to_string();
    let (s, _, b) = http_call(
        port,
        "POST",
        &format!("/api/session/{ses_id}/prompt"),
        &[("Authorization", &basic_hdr)],
        &body,
    );
    assert_eq!(s, 200, "prompt failed: {b}");
    let ack: Value = serde_json::from_str(&b).unwrap();
    assert_eq!(ack["data"]["type"], "user");
    assert_eq!(ack["data"]["payload"]["text"], "look at this");
    let files = ack["data"]["payload"]["files"].as_array().unwrap();
    assert_eq!(files.len(), 1);
    assert_eq!(files[0]["name"], "photo.png");
    assert_eq!(files[0]["mime"], "image/png");
    assert_eq!(files[0]["data"], png_b64);
    assert_eq!(files[0]["bytes"], 8);

    {
        let st = daemon_state.lock().unwrap();
        assert_eq!(st.media.len(), 1);
        assert_eq!(st.media[0].name, "photo.png");
        assert_eq!(st.media[0].bytes, b"\x89PNG\r\n\x1a\n");
        assert_eq!(st.prompts[0].2, vec![1]);
    }

    // History served through Landlock-confined media reads.
    let hist = wait_for_media_history(port, &ses_id, &basic_hdr);
    assert_eq!(hist["data"][0]["text"], "look at this");
    assert_eq!(hist["data"][0]["files"][0]["name"], "photo.png");
    assert_eq!(hist["data"][0]["files"][0]["data"], png_b64);

    // Restart mcode-http and verify persisted WAL media refs + blob still render.
    drop(guard);
    let port2 = free_port();
    let _guard2 = ChildGuard(spawn_http(port2));
    wait_for_http_ready(port2, &basic_hdr);
    let hist2 = wait_for_media_history(port2, &ses_id, &basic_hdr);
    assert_eq!(hist2["data"][0]["files"][0]["name"], "photo.png");
    assert_eq!(hist2["data"][0]["files"][0]["mime"], "image/png");
    assert_eq!(hist2["data"][0]["files"][0]["data"], png_b64);
    assert_eq!(hist2["data"][0]["files"][0]["bytes"], 8);

    // Mobile `@file` context mentions ride in `files` with a `mention` object and
    // must be skipped rather than rejected as attachments.
    let body = json!({
        "text": "@src/main.rs explain",
        "files": [
            {"uri": "file:///repo/src/main.rs", "name": "src/main.rs", "mention": {"start": 0, "end": 12, "text": "@src/main.rs"}},
            {"uri": format!("data:image/png;base64,{png_b64}"), "name": "photo.png"}
        ]
    })
    .to_string();
    let (s, _, b) = http_call(
        port2,
        "POST",
        &format!("/api/session/{ses_id}/prompt"),
        &[("Authorization", &basic_hdr)],
        &body,
    );
    assert_eq!(s, 200, "mention prompt failed: {b}");
    let ack: Value = serde_json::from_str(&b).unwrap();
    let files = ack["data"]["payload"]["files"].as_array().unwrap();
    assert_eq!(files.len(), 1);
    assert_eq!(files[0]["name"], "photo.png");
    {
        let st = daemon_state.lock().unwrap();
        assert_eq!(st.media.len(), 2);
        assert_eq!(st.prompts[1].2, vec![2]);
    }

    let body = json!({
        "text": "@src/main.rs explain",
        "files": [{"uri": "file:///repo/src/main.rs", "name": "src/main.rs", "mention": {"start": 0, "end": 12, "text": "@src/main.rs"}}]
    })
    .to_string();
    let (s, _, b) = http_call(
        port2,
        "POST",
        &format!("/api/session/{ses_id}/prompt"),
        &[("Authorization", &basic_hdr)],
        &body,
    );
    assert_eq!(s, 200, "mention-only prompt failed: {b}");
    let ack: Value = serde_json::from_str(&b).unwrap();
    assert!(ack["data"]["payload"].get("files").is_none(), "ack: {ack}");
    assert_eq!(daemon_state.lock().unwrap().prompts[2].2, Vec::<u64>::new());

    // Text-only model rejects the attachment with E_UNSUPPORTED -> 501.
    let (s, _, b) = http_call(
        port2,
        "POST",
        "/api/session",
        &[("Authorization", &basic_hdr)],
        r#"{"title":"Text Session"}"#,
    );
    assert_eq!(s, 200);
    let created: Value = serde_json::from_str(&b).unwrap();
    let text_ses = created["data"]["id"].as_str().unwrap().to_string();
    let body = json!({
        "text": "x",
        "files": [{"uri": format!("data:image/png;base64,{png_b64}"), "name": "photo.png"}]
    })
    .to_string();
    let (s, _, b) = http_call(
        port2,
        "POST",
        &format!("/api/session/{text_ses}/prompt"),
        &[("Authorization", &basic_hdr)],
        &body,
    );
    assert_eq!(s, 501, "body: {b}");
    assert!(b.contains("does not support"), "body: {b}");

    // Non-data URLs and empty prompts without files are rejected with 400.
    let (s, _, _) = http_call(
        port2,
        "POST",
        &format!("/api/session/{text_ses}/prompt"),
        &[("Authorization", &basic_hdr)],
        r#"{"text":"x","files":[{"uri":"https://example.com/a.png","name":"a.png"}]}"#,
    );
    assert_eq!(s, 400);
    let (s, _, _) = http_call(
        port2,
        "POST",
        &format!("/api/session/{text_ses}/prompt"),
        &[("Authorization", &basic_hdr)],
        r#"{"text":"   "}"#,
    );
    assert_eq!(s, 400);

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

#[test]
fn opencode_v264_catalog_etag_and_304() {
    let bin = env!("CARGO_BIN_EXE_mcode-http");
    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let root = std::env::temp_dir().join(format!("mcode-http-etag-{ts}"));
    let state_dir = root.join("state");
    let sessions_dir = state_dir.join("sessions");
    let workdir = root.join("repo");
    fs::create_dir_all(&sessions_dir).unwrap();
    fs::create_dir_all(&workdir).unwrap();
    let sock_path = root.join("ctl.sock");

    let (_daemon_state, stop, daemon_thread) = start_mock_daemon(&sock_path, sessions_dir);
    let port = free_port();
    let basic_hdr = "Basic b3BlbmNvZGU6dGVzdHBhc3M=".to_string();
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
        .env("MCODE_HTTP_RATE_LIMIT", "1000")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let _guard = ChildGuard(http_child);
    wait_for_http_ready(port, &basic_hdr);

    let auth = [("Authorization", basic_hdr.as_str())];
    for path in [
        "/api/location",
        "/api/project",
        "/api/config",
        "/api/agent",
        "/api/model",
        "/api/provider",
    ] {
        let (s, h, b) = http_call(port, "GET", path, &auth, "");
        assert_eq!(s, 200, "{path}: {b}");
        let hl = h.to_lowercase();
        assert!(hl.contains("cache-control: no-cache"), "{path} head: {h}");
        assert!(!hl.contains("cache-control: no-store"), "{path} head: {h}");
        assert!(
            hl.contains("vary: accept-encoding, authorization, x-opencode-directory"),
            "{path} head: {h}"
        );
        let etag = response_header(&h, "etag")
            .unwrap_or_else(|| panic!("{path} missing etag: {h}"))
            .to_string();
        assert!(etag.starts_with("W/\""), "{path} etag: {etag}");
        assert!(etag.ends_with('"'), "{path} etag: {etag}");

        let (s, h2, b2) = http_call(
            port,
            "GET",
            path,
            &[("Authorization", &basic_hdr), ("If-None-Match", &etag)],
            "",
        );
        assert_eq!(s, 304, "{path} revalidate: {b2}");
        assert_eq!(b2, "", "{path} 304 body must be empty");
        assert_eq!(response_header(&h2, "etag"), Some(etag.as_str()));
        assert!(h2.to_lowercase().contains("cache-control: no-cache"));

        let (s, _, _) = http_call(
            port,
            "GET",
            path,
            &[
                ("Authorization", &basic_hdr),
                ("If-None-Match", "W/\"stale\""),
            ],
            "",
        );
        assert_eq!(s, 200, "{path} stale etag must return 200");

        // GET again without If-None-Match returns the same strong validator.
        let (s, h3, _) = http_call(port, "GET", path, &auth, "");
        assert_eq!(s, 200);
        assert_eq!(response_header(&h3, "etag"), Some(etag.as_str()));
    }

    // Weak list and wildcard matching.
    let (_, h, _) = http_call(port, "GET", "/api/location", &auth, "");
    let etag = response_header(&h, "etag").unwrap().to_string();
    for inm in [
        "*".to_string(),
        format!("\"other\", {etag}"),
        etag.trim_start_matches("W/").to_string(),
    ] {
        let (s, _, b) = http_call(
            port,
            "GET",
            "/api/location",
            &[("Authorization", &basic_hdr), ("If-None-Match", &inm)],
            "",
        );
        assert_eq!(s, 304, "If-None-Match {inm}: {b}");
    }
    let (s, _, _) = http_call(
        port,
        "GET",
        "/api/location",
        &[("Authorization", &basic_hdr), ("If-None-Match", "garbage")],
        "",
    );
    assert_eq!(s, 200);

    // Non-catalog GETs keep no-store and no ETag.
    let (s, h, _) = http_call(port, "GET", "/api/info", &auth, "");
    assert_eq!(s, 200);
    assert!(response_header(&h, "etag").is_none());
    assert!(h.to_lowercase().contains("cache-control: no-store"));

    stop.store(true, Ordering::Relaxed);
    let _ = daemon_thread.join();
    let _ = fs::remove_dir_all(&root);
}
