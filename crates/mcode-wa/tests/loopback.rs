//! Out-of-process loopback: real `mcode-wa --mock-stdio` against a scripted
//! `mcd/1` Unix socket (including `media.ingest` over `SCM_RIGHTS`).

use std::collections::VecDeque;
use std::fs;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::{UnixListener, UnixStream};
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
    media: Vec<(String, Vec<u8>)>,
    replies: Vec<(u64, String)>,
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

fn write_line(writer: &mut UnixStream, value: &Value) {
    let mut line = serde_json::to_string(value).unwrap();
    line.push('\n');
    writer.write_all(line.as_bytes()).unwrap();
    writer.flush().unwrap();
}

fn start_mock_daemon(sock_path: PathBuf) -> Arc<Mutex<DaemonState>> {
    let listener = UnixListener::bind(&sock_path).unwrap();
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
                    let name = params["name"].as_str().unwrap_or("").to_string();
                    let fd = reader.fds.pop_front().expect("media fd via SCM_RIGHTS");
                    let mut f = fs::File::from(fd);
                    let mut bytes = Vec::new();
                    f.read_to_end(&mut bytes).unwrap();
                    let mut st = st.lock().unwrap();
                    st.media.push((name, bytes));
                    let media_id = st.media.len() as u64;
                    let size = st.media.last().unwrap().1.len() as u64;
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
                    {
                        let mut st = st.lock().unwrap();
                        st.prompts.push((prompt.clone(), media_ids.clone()));
                    }
                    write_line(
                        &mut writer,
                        &json!({
                            "id": id,
                            "result": {"session_id": 1, "turn_id": 1, "queued": false, "queue_pos": 0}
                        }),
                    );
                    if prompt == "ask_perm" {
                        write_line(
                            &mut writer,
                            &json!({
                                "method": "permissions.prompt",
                                "params": {
                                    "permission_id": 77,
                                    "session_id": 1,
                                    "tool": "bash",
                                    "subject": "echo ok",
                                    "expires_at_ms": 9999999999999u64
                                }
                            }),
                        );
                        continue;
                    }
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
                "permissions.reply" => {
                    let pid = params["permission_id"].as_u64().unwrap_or(0);
                    let dec = params["decision"].as_str().unwrap_or("").to_string();
                    st.lock().unwrap().replies.push((pid, dec));
                    write_line(
                        &mut writer,
                        &json!({
                            "id": id,
                            "result": {"permission_id": pid, "decision": "allow_once", "status": "ok"}
                        }),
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

fn send_json(stdin: &mut impl Write, value: Value) {
    writeln!(stdin, "{value}").unwrap();
    stdin.flush().unwrap();
}

#[test]
fn whatsapp_mock_loopback_and_scm_rights_gates() {
    let tmp = PathBuf::from(format!("/tmp/opencode/mcode-wa-it-{}", std::process::id()));
    let _ = fs::remove_dir_all(&tmp);
    fs::create_dir_all(&tmp).unwrap();
    let sock = tmp.join("daemon.sock");
    let png_path = tmp.join("photo.png");
    let png = b"\x89PNG\r\n\x1a\nwa-payload";
    fs::write(&png_path, png).unwrap();

    let state = start_mock_daemon(sock.clone());
    let mut child = Command::new(env!("CARGO_BIN_EXE_mcode-wa"))
        .arg("--mock-stdio")
        .env("MCODE_SOCK", &sock)
        .env("MCODE_WA_DB", tmp.join("unused.db"))
        .env("WA_ALLOWED_JIDS", "*")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let stdout = child.stdout.take().unwrap();
    let _guard = KillOnDrop(child);
    let outputs = Arc::new(Mutex::new(Vec::<Value>::new()));
    let out_bg = Arc::clone(&outputs);
    thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            let Ok(line) = line else { break };
            if let Ok(v) = serde_json::from_str::<Value>(&line) {
                out_bg.lock().unwrap().push(v);
            }
        }
    });

    wait_until("hello capability matrix", Duration::from_secs(5), || {
        state.lock().unwrap().hello.is_some()
    });
    {
        let st = state.lock().unwrap();
        let hello = st.hello.as_ref().unwrap();
        assert_eq!(hello["adapter"], "whatsapp");
        assert_eq!(hello["caps"]["supports_edit"], false);
        assert_eq!(hello["caps"]["size_unit"], "utf8_chars");
        assert_eq!(
            hello["caps"]["media_in"],
            json!(["image", "pdf", "audio", "file"])
        );
        assert_eq!(hello["caps"]["media_out"], json!(["text"]));
    }

    // 1. Text prompt -> daemon turn.send -> outbound WhatsApp text.
    send_json(
        &mut stdin,
        json!({"from": "549@s.whatsapp.net", "text": "hola"}),
    );
    wait_until("echo reply", Duration::from_secs(8), || {
        outputs
            .lock()
            .unwrap()
            .iter()
            .any(|v| v["body"] == "echo: hola")
    });
    assert_eq!(
        state.lock().unwrap().prompts[0],
        ("hola".to_string(), Vec::<u64>::new())
    );

    // 2. Image attachment -> media.ingest fd -> turn.send media_ids.
    send_json(
        &mut stdin,
        json!({"from": "549@s.whatsapp.net", "text": "mira", "media_path": png_path}),
    );
    wait_until("media reply", Duration::from_secs(8), || {
        outputs
            .lock()
            .unwrap()
            .iter()
            .any(|v| v["body"] == "got media: mira")
    });
    {
        let st = state.lock().unwrap();
        assert_eq!(st.media.len(), 1);
        assert_eq!(st.media[0].0, "photo.png");
        assert_eq!(st.media[0].1, png);
        assert_eq!(st.prompts[1], ("mira".to_string(), vec![1]));
    }

    // 3. Permission prompt + /allow command.
    send_json(
        &mut stdin,
        json!({"from": "549@s.whatsapp.net", "text": "ask_perm"}),
    );
    wait_until("permission prompt", Duration::from_secs(8), || {
        outputs.lock().unwrap().iter().any(|v| {
            v["body"]
                .as_str()
                .is_some_and(|b| b.contains("Permiso requerido") && b.contains("77"))
        })
    });
    send_json(
        &mut stdin,
        json!({"from": "549@s.whatsapp.net", "text": "/allow 77"}),
    );
    wait_until("permission reply", Duration::from_secs(8), || {
        state
            .lock()
            .unwrap()
            .replies
            .contains(&(77, "allow_once".to_string()))
    });

    let _ = fs::remove_dir_all(&tmp);
}
