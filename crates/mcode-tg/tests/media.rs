//! Loopback for `mcode-tg` media/voice paths: real binary + scripted Telegram
//! Bot API (getFile/download/STT) + scripted mcd/1 daemon with SCM_RIGHTS.

use std::collections::VecDeque;
use std::fs;
use std::io::{self, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixListener;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

#[derive(Default)]
struct TgState {
    updates: VecDeque<Value>,
    requests: Vec<Value>,
}

#[derive(Default)]
struct DaemonState {
    media: Vec<Vec<u8>>,
    turns: Vec<(String, Vec<u64>)>,
    efforts: Vec<String>,
}

const PNG: &[u8] = b"\x89PNG\r\n\x1a\nmedia-test-png";

fn start_tg_server() -> (
    u16,
    Arc<Mutex<TgState>>,
    Arc<AtomicBool>,
    thread::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let port = listener.local_addr().unwrap().port();
    let state = Arc::new(Mutex::new(TgState::default()));
    let stop = Arc::new(AtomicBool::new(false));
    let st = Arc::clone(&state);
    let sp = Arc::clone(&stop);
    let handle = thread::spawn(move || {
        while !sp.load(Ordering::Relaxed) {
            match listener.accept() {
                Ok((mut sock, _)) => handle_tg_conn(&mut sock, &st),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(5));
                }
                Err(_) => break,
            }
        }
    });
    (port, state, stop, handle)
}

fn handle_tg_conn(sock: &mut TcpStream, state: &Arc<Mutex<TgState>>) {
    sock.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    let head_end = loop {
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
        match sock.read(&mut tmp) {
            Ok(0) | Err(_) => return,
            Ok(n) => buf.extend_from_slice(&tmp[..n]),
        }
    };
    let head = String::from_utf8_lossy(&buf[..head_end]).into_owned();
    let content_length = head
        .lines()
        .find_map(|l| {
            let (k, v) = l.split_once(':')?;
            k.trim()
                .eq_ignore_ascii_case("content-length")
                .then(|| v.trim().parse::<usize>().ok())?
        })
        .unwrap_or(0);
    let body_start = head_end + 4;
    while buf.len() < body_start + content_length {
        match sock.read(&mut tmp) {
            Ok(0) | Err(_) => break,
            Ok(n) => buf.extend_from_slice(&tmp[..n]),
        }
    }
    let body_bytes = &buf[body_start..buf.len().min(body_start + content_length)];
    let path = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .unwrap_or("");
    if path.starts_with("/file/") {
        let (payload, ctype): (&[u8], &str) = if path.ends_with("photo.png") {
            (PNG, "image/png")
        } else {
            (b"OggS-voice-test", "audio/ogg")
        };
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            payload.len()
        );
        let _ = sock.write_all(resp.as_bytes());
        let _ = sock.write_all(payload);
        return;
    }
    let body: Value = serde_json::from_slice(body_bytes).unwrap_or(Value::Null);
    state.lock().unwrap().requests.push(body.clone());
    let method = path.rsplit('/').next().unwrap_or("");
    let response = if method == "getUpdates" {
        let updates: Vec<Value> = state.lock().unwrap().updates.drain(..).collect();
        json!({"ok": true, "result": updates})
    } else if method == "getFile" {
        let file_id = body["file_id"].as_str().unwrap_or("");
        let file_path = if file_id == "photo-1" {
            "photo.png"
        } else {
            "voice.ogg"
        };
        json!({"ok": true, "result": {"file_id": file_id, "file_path": file_path}})
    } else if method == "sendMessage" {
        json!({"ok": true, "result": {"message_id": 1}})
    } else if method == "transcriptions" {
        json!({"text": "hola por voz"})
    } else {
        json!({"ok": true, "result": true})
    };
    let resp_body = response.to_string();
    let resp = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
        resp_body.len()
    );
    let _ = sock.write_all(resp.as_bytes());
}

fn push_update(state: &Arc<Mutex<TgState>>, update: Value) {
    state.lock().unwrap().updates.push_back(update);
}

struct Reader {
    sock: RawFd,
    buf: Vec<u8>,
    fds: VecDeque<OwnedFd>,
}

impl Reader {
    fn read_line(&mut self) -> io::Result<Option<String>> {
        loop {
            if let Some(pos) = self.buf.iter().position(|&b| b == b'\n') {
                let line: Vec<u8> = self.buf.drain(..=pos).collect();
                return Ok(Some(String::from_utf8_lossy(&line).trim().to_string()));
            }
            let mut tmp = [0u8; 4096];
            let mut iov = libc::iovec {
                iov_base: tmp.as_mut_ptr().cast(),
                iov_len: tmp.len(),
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
            self.buf.extend_from_slice(&tmp[..n as usize]);
        }
    }
}

fn write_line(writer: &mut std::os::unix::net::UnixStream, value: &Value) {
    let mut line = serde_json::to_string(value).unwrap();
    line.push('\n');
    writer.write_all(line.as_bytes()).unwrap();
    writer.flush().unwrap();
}

fn start_mock_daemon(sock: PathBuf) -> Arc<Mutex<DaemonState>> {
    let listener = UnixListener::bind(&sock).unwrap();
    let state = Arc::new(Mutex::new(DaemonState::default()));
    let st = Arc::clone(&state);
    thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        stream
            .set_read_timeout(Some(Duration::from_millis(50)))
            .unwrap();
        let mut reader = Reader {
            sock: stream.as_raw_fd(),
            buf: Vec::new(),
            fds: VecDeque::new(),
        };
        let mut writer = stream.try_clone().unwrap();
        loop {
            let line = match reader.read_line() {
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
            if line.is_empty() {
                continue;
            }
            let Ok(req) = serde_json::from_str::<Value>(&line) else {
                continue;
            };
            let id = req["id"].as_u64().unwrap_or(0);
            let method = req["method"].as_str().unwrap_or("");
            let params = &req["params"];
            match method {
                "hello" => write_line(
                    &mut writer,
                    &json!({"id": id, "result": {"proto": "mcd/1", "caps_negotiated": {}}}),
                ),
                "session.open" => write_line(
                    &mut writer,
                    &json!({"id": id, "error": {"code": "E_NOT_FOUND", "message": "missing"}}),
                ),
                "session.create" => {
                    write_line(&mut writer, &json!({"id": id, "result": {"session_id": 1}}))
                }
                "media.ingest" => {
                    let fd = reader.fds.pop_front().expect("media fd via SCM_RIGHTS");
                    let mut f = fs::File::from(fd);
                    let mut bytes = Vec::new();
                    f.read_to_end(&mut bytes).unwrap();
                    let mut st = st.lock().unwrap();
                    st.media.push(bytes);
                    let media_id = st.media.len() as u64;
                    let size = st.media.last().unwrap().len() as u64;
                    drop(st);
                    write_line(
                        &mut writer,
                        &json!({"id": id, "result": {"media_id": media_id, "mime": "image/png", "size": size}}),
                    );
                }
                "session.undo" => write_line(
                    &mut writer,
                    &json!({"id": id, "result": {"session_id": 1, "wal_bytes": 123, "undone": true}}),
                ),
                "session.compact" => write_line(
                    &mut writer,
                    &json!({"id": id, "result": {"session_id": 1, "wal_bytes": 45, "compacted": true}}),
                ),
                "health" => write_line(
                    &mut writer,
                    &json!({"id": id, "result": {
                        "proto": "mcd/1", "daemon_version": "0.1.0-test", "uptime_ms": 5000,
                        "landlock_abi": 4, "cgroup_kill": false, "yolo": false, "wal_bytes": 0,
                        "sessions_active": 0, "sessions_idle": 1, "rss_kb": 1000, "pss_kb": 1000, "uss_kb": 1000
                    }}),
                ),
                "model.get" => write_line(
                    &mut writer,
                    &json!({"id": id, "result": {"session_id": 1, "model": "deepseek-flash", "effort": "medium"}}),
                ),
                "effort.set" => {
                    let effort = params["effort"].as_str().unwrap_or("").to_string();
                    st.lock().unwrap().efforts.push(effort.clone());
                    write_line(
                        &mut writer,
                        &json!({"id": id, "result": {"session_id": 1, "model": "deepseek-chat", "effort": effort}}),
                    );
                }
                "plan.get" => write_line(
                    &mut writer,
                    &json!({"id": id, "result": {"session_id": 1, "plan": false}}),
                ),
                "turn.send" => {
                    let prompt = params["prompt"].as_str().unwrap_or("").to_string();
                    let media_ids: Vec<u64> = params["media_ids"]
                        .as_array()
                        .map(|a| a.iter().filter_map(Value::as_u64).collect())
                        .unwrap_or_default();
                    st.lock()
                        .unwrap()
                        .turns
                        .push((prompt.clone(), media_ids.clone()));
                    write_line(
                        &mut writer,
                        &json!({"id": id, "result": {"session_id": 1, "turn_id": 1, "queued": false, "queue_pos": 0}}),
                    );
                    let body = if media_ids.is_empty() {
                        format!("voz: {prompt}")
                    } else {
                        format!("media: {prompt}")
                    };
                    write_line(
                        &mut writer,
                        &json!({
                            "method": "turn.delta",
                            "params": {
                                "turn_id": 1, "seq": 1,
                                "block": {"kind": "text", "spans": [{"kind": "plain", "text": body}]}
                            }
                        }),
                    );
                    write_line(
                        &mut writer,
                        &json!({"method": "turn.done", "params": {"turn_id": 1, "status": "ok", "usage": {}}}),
                    );
                }
                _ => write_line(&mut writer, &json!({"id": id, "result": {}})),
            }
        }
    });
    state
}

struct KillOnDrop(Child);
impl Drop for KillOnDrop {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn wait_until<F: FnMut() -> bool>(what: &str, timeout: Duration, mut cond: F) {
    let start = Instant::now();
    while start.elapsed() < timeout {
        if cond() {
            return;
        }
        thread::sleep(Duration::from_millis(20));
    }
    panic!("timed out waiting for {what}");
}

#[test]
fn telegram_media_scm_rights_and_voice_stt_loopback() {
    let tmp = PathBuf::from(format!(
        "/tmp/opencode/mcode-tg-media-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&tmp);
    fs::create_dir_all(&tmp).unwrap();
    let sock = tmp.join("daemon.sock");
    let daemon_state = start_mock_daemon(sock.clone());
    let (tg_port, tg_state, stop, tg_handle) = start_tg_server();

    let child = Command::new(env!("CARGO_BIN_EXE_mcode-tg"))
        .env("MCODE_SOCK", &sock)
        .env("TELEGRAM_BOT_TOKEN", "TEST_TOKEN_123")
        .env("TELEGRAM_ALLOWED_USERS", "7")
        .env("TELEGRAM_API_BASE", format!("http://127.0.0.1:{tg_port}"))
        .env("TELEGRAM_POLL_TIMEOUT_S", "1")
        .env("STT_API_URL", format!("http://127.0.0.1:{tg_port}/v1"))
        .env("STT_API_KEY", "stt-test")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();
    let _guard = KillOnDrop(child);

    wait_until("initial getUpdates", Duration::from_secs(5), || {
        tg_state
            .lock()
            .unwrap()
            .requests
            .iter()
            .any(|b| b["offset"] == 0)
    });

    // Photo with caption -> getFile + download -> media.ingest fd -> turn.send media_ids [1].
    push_update(
        &tg_state,
        json!({
            "update_id": 1,
            "message": {
                "from": {"id": 7},
                "chat": {"id": 7},
                "caption": "mira esto",
                "photo": [
                    {"file_id": "small", "file_size": 10},
                    {"file_id": "photo-1", "file_size": PNG.len()}
                ]
            }
        }),
    );
    wait_until("media turn", Duration::from_secs(8), || {
        !daemon_state.lock().unwrap().turns.is_empty()
    });
    {
        let st = daemon_state.lock().unwrap();
        assert_eq!(st.media, vec![PNG.to_vec()]);
        assert_eq!(st.turns[0], ("mira esto".to_string(), vec![1]));
    }
    wait_until("media reply sent", Duration::from_secs(8), || {
        tg_state.lock().unwrap().requests.iter().any(|b| {
            b["text"]
                .as_str()
                .is_some_and(|t| t.contains("media: mira esto"))
        })
    });

    // Voice note -> getFile + download -> Whisper multipart STT -> turn.send text only.
    push_update(
        &tg_state,
        json!({
            "update_id": 2,
            "message": {
                "from": {"id": 7},
                "chat": {"id": 7},
                "voice": {
                    "file_id": "voice-1",
                    "mime_type": "audio/ogg",
                    "file_size": 14
                }
            }
        }),
    );
    wait_until("voice turn", Duration::from_secs(8), || {
        daemon_state.lock().unwrap().turns.len() >= 2
    });
    {
        let st = daemon_state.lock().unwrap();
        assert_eq!(st.turns[1], ("hola por voz".to_string(), Vec::<u64>::new()));
    }
    wait_until("voice reply sent", Duration::from_secs(8), || {
        tg_state.lock().unwrap().requests.iter().any(|b| {
            b["text"]
                .as_str()
                .is_some_and(|t| t.contains("voz: hola por voz"))
        })
    });

    // Control commands: /undo, /compact, /effort high, /status.
    push_update(
        &tg_state,
        json!({"update_id": 3, "message": {"from": {"id": 7}, "chat": {"id": 7}, "text": "/undo"}}),
    );
    wait_until("undo reply", Duration::from_secs(8), || {
        tg_state.lock().unwrap().requests.iter().any(|b| {
            b["text"]
                .as_str()
                .is_some_and(|t| t.contains("Último turno deshecho"))
        })
    });
    push_update(
        &tg_state,
        json!({"update_id": 4, "message": {"from": {"id": 7}, "chat": {"id": 7}, "text": "/compact"}}),
    );
    wait_until("compact reply", Duration::from_secs(8), || {
        tg_state.lock().unwrap().requests.iter().any(|b| {
            b["text"]
                .as_str()
                .is_some_and(|t| t.contains("Contexto compactado"))
        })
    });
    push_update(
        &tg_state,
        json!({"update_id": 5, "message": {"from": {"id": 7}, "chat": {"id": 7}, "text": "/effort high"}}),
    );
    wait_until("effort set", Duration::from_secs(8), || {
        daemon_state.lock().unwrap().efforts == vec!["high".to_string()]
    });
    push_update(
        &tg_state,
        json!({"update_id": 6, "message": {"from": {"id": 7}, "chat": {"id": 7}, "text": "/status"}}),
    );
    wait_until("status reply", Duration::from_secs(8), || {
        tg_state.lock().unwrap().requests.iter().any(|b| {
            b["text"].as_str().is_some_and(|t| {
                t.contains("Modelo")
                    && t.contains("deepseek\\-flash")
                    && t.contains("Plan mode")
                    && t.contains("RSS 1000 KiB")
            })
        })
    });

    stop.store(true, Ordering::Relaxed);
    let _ = tg_handle.join();
    let _ = fs::remove_dir_all(&tmp);
}
