//! Out-of-process loopback for `mcode-wa-cloud`: real binary + mock Graph API +
//! mock `mcd/1` daemon (media.ingest over SCM_RIGHTS).

use std::collections::VecDeque;
use std::fs;
use std::io::{self, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixListener;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

#[derive(Default)]
struct DaemonState {
    hello: Option<Value>,
    prompts: Vec<(String, Vec<u64>)>,
    media: Vec<Vec<u8>>,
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
                "hello" => {
                    st.lock().unwrap().hello = Some(params.clone());
                    write_line(
                        &mut writer,
                        &json!({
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
                    );
                }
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
                        &json!({
                            "id": id,
                            "result": {"media_id": media_id, "mime": "image/png", "size": size}
                        }),
                    );
                }
                "turn.send" => {
                    let prompt = params["prompt"].as_str().unwrap_or("").to_string();
                    let media_ids: Vec<u64> = params["media_ids"]
                        .as_array()
                        .map(|a| a.iter().filter_map(Value::as_u64).collect())
                        .unwrap_or_default();
                    st.lock()
                        .unwrap()
                        .prompts
                        .push((prompt.clone(), media_ids.clone()));
                    write_line(
                        &mut writer,
                        &json!({
                            "id": id,
                            "result": {"session_id": 1, "turn_id": 1, "queued": false, "queue_pos": 0}
                        }),
                    );
                    let body = if media_ids.is_empty() {
                        format!("echo: {prompt}")
                    } else {
                        format!("got media: {prompt}")
                    };
                    write_line(
                        &mut writer,
                        &json!({
                            "method": "turn.delta",
                            "params": {
                                "turn_id": 1,
                                "seq": 1,
                                "block": {
                                    "kind": "text",
                                    "spans": [{"kind": "plain", "text": body}]
                                }
                            }
                        }),
                    );
                    write_line(
                        &mut writer,
                        &json!({
                            "method": "turn.done",
                            "params": {"turn_id": 1, "status": "ok", "usage": {}}
                        }),
                    );
                }
                _ => write_line(&mut writer, &json!({"id": id, "result": {}})),
            }
        }
    });
    state
}

fn start_mock_graph() -> (u16, Arc<Mutex<Vec<Value>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let sent = Arc::new(Mutex::new(Vec::new()));
    let st = Arc::clone(&sent);
    thread::spawn(move || {
        for conn in listener.incoming() {
            let Ok(mut sock) = conn else { break };
            let _ = sock.set_read_timeout(Some(Duration::from_secs(3)));
            let mut buf = Vec::new();
            let mut tmp = [0u8; 4096];
            let head_end = loop {
                if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                    break pos;
                }
                match sock.read(&mut tmp) {
                    Ok(0) | Err(_) => break 0,
                    Ok(n) => buf.extend_from_slice(&tmp[..n]),
                }
            };
            if head_end == 0 {
                continue;
            }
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
            let body = &buf[body_start..buf.len().min(body_start + content_length)];
            let mut req_line = head.lines().next().unwrap_or("").split_whitespace();
            let method = req_line.next().unwrap_or("");
            let path = req_line.next().unwrap_or("");
            let (status, ctype, resp_body): (u16, &str, Vec<u8>) =
                if method == "POST" && path.ends_with("/messages") {
                    let payload: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
                    st.lock().unwrap().push(payload);
                    (
                        200,
                        "application/json",
                        br#"{"messages":[{"id":"wamid.out"}]}"#.to_vec(),
                    )
                } else if method == "GET" && path.contains("/v20.0/media-1") {
                    let payload = json!({
                        "url": format!("http://127.0.0.1:{port}/download/media-1"),
                        "mime_type": "image/png",
                        "id": "media-1"
                    });
                    (200, "application/json", payload.to_string().into_bytes())
                } else if method == "GET" && path.contains("/download/media-1") {
                    (200, "image/png", b"\x89PNG\r\n\x1a\ncloud-photo".to_vec())
                } else {
                    (404, "text/plain", b"not found".to_vec())
                };
            let reason = if status == 200 { "OK" } else { "Not Found" };
            let resp = format!(
                "HTTP/1.1 {status} {reason}\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                resp_body.len()
            );
            let _ = sock.write_all(resp.as_bytes());
            let _ = sock.write_all(&resp_body);
            let _ = sock.flush();
        }
    });
    (port, sent)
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

fn http_call(
    port: u16,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: &str,
) -> (u16, String) {
    let mut sock = TcpStream::connect(("127.0.0.1", port)).unwrap();
    sock.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let mut req = format!(
        "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\nContent-Length: {}\r\n",
        body.len()
    );
    for (k, v) in headers {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    req.push_str("\r\n");
    req.push_str(body);
    sock.write_all(req.as_bytes()).unwrap();
    sock.flush().unwrap();
    let mut raw = Vec::new();
    let _ = sock.read_to_end(&mut raw);
    let text = String::from_utf8_lossy(&raw).into_owned();
    let (head, body) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
    let status = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(0);
    (status, body.to_string())
}

#[test]
fn cloud_webhook_hmac_media_and_graph_reply_gates() {
    let tmp = PathBuf::from(format!("/tmp/opencode/mcode-wac-it-{}", std::process::id()));
    let _ = fs::remove_dir_all(&tmp);
    fs::create_dir_all(&tmp).unwrap();
    let sock = tmp.join("daemon.sock");
    let daemon_state = start_mock_daemon(sock.clone());
    let (graph_port, graph_sent) = start_mock_graph();

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);

    let child = Command::new(env!("CARGO_BIN_EXE_mcode-wa-cloud"))
        .env("MCODE_SOCK", &sock)
        .env("MCODE_WA_CLOUD_BIND", format!("127.0.0.1:{port}"))
        .env("META_VERIFY_TOKEN", "verify-me")
        .env("META_APP_SECRET", "test-secret")
        .env("META_ACCESS_TOKEN", "test-token")
        .env("META_PHONE_NUMBER_ID", "12345")
        .env("META_GRAPH_BASE", format!("http://127.0.0.1:{graph_port}"))
        .env("WA_CLOUD_ALLOWED_NUMBERS", "*")
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();
    let _guard = KillOnDrop(child);

    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        if TcpStream::connect(("127.0.0.1", port)).is_ok() {
            break;
        }
        assert!(Instant::now() < deadline, "mcode-wa-cloud did not listen");
        thread::sleep(Duration::from_millis(20));
    }

    wait_until("hello capability matrix", Duration::from_secs(5), || {
        daemon_state.lock().unwrap().hello.is_some()
    });
    {
        let st = daemon_state.lock().unwrap();
        let hello = st.hello.as_ref().unwrap();
        assert_eq!(hello["adapter"], "whatsapp-cloud");
        assert_eq!(hello["caps"]["supports_edit"], false);
        assert_eq!(hello["caps"]["size_unit"], "utf8_chars");
        assert_eq!(hello["caps"]["media_out"], json!(["text"]));
    }

    // GET verification challenge.
    let (status, body) = http_call(
        port,
        "GET",
        "/webhook?hub.mode=subscribe&hub.verify_token=verify-me&hub.challenge=hello123",
        &[],
        "",
    );
    assert_eq!(status, 200);
    assert_eq!(body, "hello123");
    let (status, _) = http_call(
        port,
        "GET",
        "/webhook?hub.mode=subscribe&hub.verify_token=wrong&hub.challenge=x",
        &[],
        "",
    );
    assert_eq!(status, 403);

    // Text message: valid HMAC -> daemon turn -> Graph send.
    let body1 = r#"{"object":"whatsapp_business_account","entry":[{"changes":[{"value":{"messages":[{"id":"m1","from":"54911123456","type":"text","text":{"body":"hola"}}]}}]}]}"#;
    let (status, _) = http_call(
        port,
        "POST",
        "/webhook",
        &[("X-Hub-Signature-256", "sha256=0000")],
        body1,
    );
    assert_eq!(status, 403);
    assert!(daemon_state.lock().unwrap().prompts.is_empty());
    let (status, _) = http_call(
        port,
        "POST",
        "/webhook",
        &[(
            "X-Hub-Signature-256",
            "sha256=ea6ac70414bfcd1047a7106a565daa751e91b1b7493a06453d2d0b8d21be83c8",
        )],
        body1,
    );
    assert_eq!(status, 200);
    wait_until("daemon text prompt", Duration::from_secs(8), || {
        daemon_state
            .lock()
            .unwrap()
            .prompts
            .iter()
            .any(|(p, _)| p == "hola")
    });
    wait_until("graph text reply", Duration::from_secs(8), || {
        graph_sent.lock().unwrap().iter().any(|v| {
            v["type"] == "text" && v["to"] == "54911123456" && v["text"]["body"] == "echo: hola"
        })
    });

    // Image message: Graph media metadata + download -> media.ingest fd -> turn.
    let body2 = r#"{"object":"whatsapp_business_account","entry":[{"changes":[{"value":{"messages":[{"id":"m2","from":"54911123456","type":"image","image":{"id":"media-1","mime_type":"image/png","caption":"foto"}}]}}]}]}"#;
    let (status, _) = http_call(
        port,
        "POST",
        "/webhook",
        &[(
            "X-Hub-Signature-256",
            "sha256=5ba0bf38f9439bf8cd237e220d38e24c156aa8fec8d67b84ac6a1897b8a5df2d",
        )],
        body2,
    );
    assert_eq!(status, 200);
    wait_until("daemon media turn", Duration::from_secs(8), || {
        daemon_state
            .lock()
            .unwrap()
            .prompts
            .iter()
            .any(|(p, ids)| p == "foto" && ids == &vec![1])
    });
    assert_eq!(
        daemon_state.lock().unwrap().media[0],
        b"\x89PNG\r\n\x1a\ncloud-photo"
    );
    wait_until("graph media reply", Duration::from_secs(8), || {
        graph_sent.lock().unwrap().iter().any(|v| {
            v["type"] == "text"
                && v["to"] == "54911123456"
                && v["text"]["body"] == "got media: foto"
        })
    });

    let _ = fs::remove_dir_all(&tmp);
}
