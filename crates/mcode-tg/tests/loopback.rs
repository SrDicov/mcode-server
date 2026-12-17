//! Out-of-process loopback fixture: real `mcode-tg` binary against a scripted Telegram
//! HTTP server and a scripted `mcd/1` Unix-socket daemon.

use std::collections::VecDeque;
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::unix::net::UnixListener;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

const ADVERSARIAL: &str = "_*[]()~`>#+-=|{}.!\\";
const EMOJI_COUNT: usize = 3000;

#[derive(Debug, Clone)]
struct TgRequest {
    method: String,
    body: Value,
    at: Instant,
}

#[derive(Default)]
struct TgState {
    updates: VecDeque<Value>,
    requests: Vec<TgRequest>,
    next_message_id: i64,
}

#[derive(Default)]
struct DaemonState {
    hello: Option<Value>,
    prompts: Vec<String>,
    permissions_replies: Vec<(u64, String)>,
}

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
    let stop_thread = Arc::clone(&stop);
    let state_thread = Arc::clone(&state);
    let handle = thread::spawn(move || {
        while !stop_thread.load(Ordering::Relaxed) {
            match listener.accept() {
                Ok((mut sock, _)) => handle_tg_conn(&mut sock, &state_thread),
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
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
    sock.set_write_timeout(Some(Duration::from_secs(3)))
        .unwrap();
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
    let body: Value = serde_json::from_slice(body_bytes).unwrap_or(Value::Null);
    let path = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .unwrap_or("");
    let method = path.rsplit('/').next().unwrap_or("").to_string();
    let at = Instant::now();

    let response = {
        let mut guard = state.lock().unwrap();
        guard.requests.push(TgRequest {
            method: method.clone(),
            body,
            at,
        });
        match method.as_str() {
            "getUpdates" => {
                let updates: Vec<Value> = guard.updates.drain(..).collect();
                json!({"ok": true, "result": updates})
            }
            "sendMessage" => {
                guard.next_message_id += 1;
                json!({"ok": true, "result": {"message_id": guard.next_message_id}})
            }
            "editMessageText" | "answerCallbackQuery" => json!({"ok": true, "result": true}),
            _ => json!({"ok": true, "result": {}}),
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

fn push_update(state: &Arc<Mutex<TgState>>, update: Value) {
    state.lock().unwrap().updates.push_back(update);
}

fn message_update(id: i64, user: i64, chat: i64, text: &str) -> Value {
    json!({
        "update_id": id,
        "message": {
            "from": {"id": user},
            "chat": {"id": chat},
            "text": text
        }
    })
}

fn callback_update(id: i64, user: i64, chat: i64, callback_id: &str, data: &str) -> Value {
    json!({
        "update_id": id,
        "callback_query": {
            "id": callback_id,
            "from": {"id": user},
            "message": {"chat": {"id": chat}},
            "data": data
        }
    })
}

fn write_line(writer: &mut std::os::unix::net::UnixStream, value: &Value) {
    let mut line = serde_json::to_string(value).unwrap();
    line.push('\n');
    writer.write_all(line.as_bytes()).unwrap();
    writer.flush().unwrap();
}

fn start_mock_daemon(sock_path: PathBuf) -> (Arc<Mutex<DaemonState>>, thread::JoinHandle<()>) {
    let listener = UnixListener::bind(&sock_path).unwrap();
    let state = Arc::new(Mutex::new(DaemonState::default()));
    let state_thread = Arc::clone(&state);
    let handle = thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let mut reader = BufReader::new(stream.try_clone().unwrap());
        let mut writer = stream;
        let mut line = String::new();
        loop {
            line.clear();
            match reader.read_line(&mut line) {
                Ok(0) | Err(_) => break,
                Ok(_) => {}
            }
            let Ok(req) = serde_json::from_str::<Value>(&line) else {
                continue;
            };
            let id = req["id"].as_u64().unwrap_or(0);
            let method = req["method"].as_str().unwrap_or("");
            let params = req["params"].clone();
            match method {
                "hello" => {
                    state_thread.lock().unwrap().hello = Some(params);
                    write_line(
                        &mut writer,
                        &json!({
                            "id": id,
                            "result": {
                                "proto": "mcd/1",
                                "caps_negotiated": {
                                    "supports_edit": true,
                                    "edit_rate_hz": 1,
                                    "max_message_size": 4096,
                                    "size_unit": "utf16",
                                    "media_in": ["image","pdf","audio"],
                                    "media_out": ["text","image","file"],
                                    "supports_interactive_prompt": true
                                }
                            }
                        }),
                    );
                }
                "session.open" => {
                    write_line(
                        &mut writer,
                        &json!({"id": id, "error": {"code": "E_NOT_FOUND", "message": "missing"}}),
                    );
                }
                "session.create" => {
                    write_line(&mut writer, &json!({"id": id, "result": {"session_id": 1}}));
                }
                "turn.send" => {
                    let prompt = params["prompt"].as_str().unwrap_or("").to_string();
                    state_thread.lock().unwrap().prompts.push(prompt.clone());
                    write_line(
                        &mut writer,
                        &json!({
                            "id": id,
                            "result": {"session_id": 1, "turn_id": 1, "queued": false, "queue_pos": 0}
                        }),
                    );
                    if prompt == "segmenttest" {
                        write_line(
                            &mut writer,
                            &json!({
                                "method": "turn.delta",
                                "params": {
                                    "turn_id": 1,
                                    "seq": 1,
                                    "block": {
                                        "kind": "reasoning",
                                        "spans": [{"kind": "plain", "text": "pensamiento secreto"}]
                                    }
                                }
                            }),
                        );
                        thread::sleep(Duration::from_millis(500));
                        write_line(
                            &mut writer,
                            &json!({
                                "method": "turn.delta",
                                "params": {
                                    "turn_id": 1,
                                    "seq": 2,
                                    "block": {
                                        "kind": "text",
                                        "spans": [{"kind": "plain", "text": "progreso intermedio"}]
                                    }
                                }
                            }),
                        );
                        thread::sleep(Duration::from_millis(500));
                        write_line(
                            &mut writer,
                            &json!({
                                "method": "turn.reset",
                                "params": {"turn_id": 1}
                            }),
                        );
                        write_line(
                            &mut writer,
                            &json!({
                                "method": "turn.delta",
                                "params": {
                                    "turn_id": 1,
                                    "seq": 3,
                                    "block": {
                                        "kind": "text",
                                        "spans": [{"kind": "plain", "text": "# Sección uno\n\ncontenido uno"}]
                                    }
                                }
                            }),
                        );
                        write_line(
                            &mut writer,
                            &json!({
                                "method": "turn.delta",
                                "params": {
                                    "turn_id": 1,
                                    "seq": 4,
                                    "block": {
                                        "kind": "text",
                                        "spans": [{"kind": "plain", "text": "\n\n# Sección dos\n\ncontenido dos"}]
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
                        continue;
                    }
                    let first = format!("inicio {ADVERSARIAL} ");
                    write_line(
                        &mut writer,
                        &json!({
                            "method": "turn.delta",
                            "params": {
                                "turn_id": 1,
                                "seq": 1,
                                "block": {
                                    "kind": "text",
                                    "spans": [{"kind": "plain", "text": first}]
                                }
                            }
                        }),
                    );
                    thread::sleep(Duration::from_millis(600));
                    let second = "😀".repeat(EMOJI_COUNT);
                    write_line(
                        &mut writer,
                        &json!({
                            "method": "turn.delta",
                            "params": {
                                "turn_id": 1,
                                "seq": 2,
                                "block": {
                                    "kind": "text",
                                    "spans": [{"kind": "plain", "text": second}]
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
                    write_line(
                        &mut writer,
                        &json!({
                            "method": "permissions.prompt",
                            "params": {
                                "permission_id": 77,
                                "session_id": 1,
                                "tool": "bash",
                                "subject": "rm -rf /tmp/x",
                                "expires_at_ms": 9999999999999u64
                            }
                        }),
                    );
                }
                "permissions.reply" => {
                    let permission_id = params["permission_id"].as_u64().unwrap_or(0);
                    let decision = params["decision"].as_str().unwrap_or("").to_string();
                    state_thread
                        .lock()
                        .unwrap()
                        .permissions_replies
                        .push((permission_id, decision));
                    write_line(
                        &mut writer,
                        &json!({
                            "id": id,
                            "result": {"permission_id": permission_id, "decision": "x", "status": "ok"}
                        }),
                    );
                }
                _ => {
                    write_line(&mut writer, &json!({"id": id, "result": {}}));
                }
            }
        }
    });
    (state, handle)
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

fn read_uss_kb(pid: u32) -> u64 {
    let text = fs::read_to_string(format!("/proc/{pid}/smaps_rollup")).unwrap();
    let mut private_clean = 0u64;
    let mut private_dirty = 0u64;
    for line in text.lines() {
        if let Some(v) = line.strip_prefix("Private_Clean:") {
            private_clean = v.split_whitespace().next().unwrap().parse().unwrap();
        } else if let Some(v) = line.strip_prefix("Private_Dirty:") {
            private_dirty = v.split_whitespace().next().unwrap().parse().unwrap();
        }
    }
    private_clean + private_dirty
}

fn expect_md_escape(s: &str) -> String {
    let mut out = String::new();
    for ch in s.chars() {
        if "_*[]()~`>#+-=|{}.!\\".contains(ch) {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}

fn assert_plain_markdownv2_escaped(text: &str) {
    let mut chars = text.chars();
    while let Some(c) = chars.next() {
        if c == '\\' {
            let next = chars.next().expect("dangling escape");
            assert!(
                "_*[]()~`>#+-=|{}.!\\".contains(next),
                "over-escaped char {next:?} in {text:?}"
            );
        } else {
            assert!(
                !"_*[]()~`>#+-=|{}.!".contains(c),
                "unescaped MarkdownV2 reserved char {c:?} in {text:?}"
            );
        }
    }
}

struct KillOnDrop(Child);

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn telegram_adapter_loopback_gates() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let _ = root;
    let tmp = PathBuf::from(format!("/tmp/opencode/mcode-tg-it-{}", std::process::id()));
    let _ = fs::remove_dir_all(&tmp);
    fs::create_dir_all(&tmp).unwrap();
    let daemon_sock = tmp.join("daemon.sock");

    let (port, tg_state, tg_stop, tg_handle) = start_tg_server();
    let (daemon_state, daemon_handle) = start_mock_daemon(daemon_sock.clone());

    let child = Command::new(env!("CARGO_BIN_EXE_mcode-tg"))
        .env("MCODE_SOCK", &daemon_sock)
        .env("TELEGRAM_BOT_TOKEN", "TEST_TOKEN_123")
        .env("TELEGRAM_ALLOWED_USERS", "7")
        .env("TELEGRAM_API_BASE", format!("http://127.0.0.1:{port}/"))
        .env("TELEGRAM_POLL_TIMEOUT_S", "1")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();
    let child = KillOnDrop(child);

    wait_until("hello from mcode-tg", Duration::from_secs(5), || {
        daemon_state.lock().unwrap().hello.is_some()
    });
    let hello = daemon_state.lock().unwrap().hello.clone().unwrap();
    assert_eq!(hello["proto"], "mcd/1");
    assert_eq!(hello["adapter"], "telegram");
    let caps = &hello["caps"];
    assert_eq!(caps["supports_edit"], true);
    assert_eq!(caps["edit_rate_hz"], 1);
    assert_eq!(caps["max_message_size"], 4096);
    assert_eq!(caps["size_unit"], "utf16");
    assert_eq!(caps["media_in"], json!(["image", "pdf", "audio"]));
    assert_eq!(caps["media_out"], json!(["text", "image", "file"]));
    assert_eq!(caps["supports_interactive_prompt"], true);

    wait_until(
        "initial getUpdates with offset 0",
        Duration::from_secs(5),
        || {
            tg_state
                .lock()
                .unwrap()
                .requests
                .iter()
                .any(|r| r.method == "getUpdates" && r.body["offset"] == 0)
        },
    );

    push_update(
        &tg_state,
        message_update(100, 99, 999, "unauthorized-must-be-dropped"),
    );
    push_update(&tg_state, message_update(101, 7, 777, "hola"));

    wait_until("turn.send for allowed chat", Duration::from_secs(8), || {
        !daemon_state.lock().unwrap().prompts.is_empty()
    });
    assert_eq!(
        daemon_state.lock().unwrap().prompts,
        vec!["hola".to_string()]
    );

    wait_until(
        "monotonic offset after rejected update",
        Duration::from_secs(5),
        || {
            let guard = tg_state.lock().unwrap();
            let offsets: Vec<i64> = guard
                .requests
                .iter()
                .filter(|r| r.method == "getUpdates")
                .map(|r| r.body["offset"].as_i64().unwrap_or(-1))
                .collect();
            offsets.windows(2).all(|w| w[0] <= w[1]) && offsets.iter().any(|&o| o >= 102)
        },
    );

    let permission_data = {
        wait_until(
            "permissions prompt with inline keyboard",
            Duration::from_secs(8),
            || {
                let guard = tg_state.lock().unwrap();
                guard.requests.iter().any(|r| {
                    r.method == "sendMessage"
                        && r.body
                            .pointer("/reply_markup/inline_keyboard/0/0/callback_data")
                            .is_some()
                })
            },
        );
        let guard = tg_state.lock().unwrap();
        let req = guard
            .requests
            .iter()
            .find(|r| {
                r.method == "sendMessage"
                    && r.body
                        .pointer("/reply_markup/inline_keyboard/0/0/callback_data")
                        .is_some()
            })
            .unwrap();
        let data = req.body["reply_markup"]["inline_keyboard"][0][0]["callback_data"]
            .as_str()
            .unwrap()
            .to_string();
        assert!(data.len() <= 64, "callback_data exceeds 64 bytes: {data}");
        assert_eq!(data, "p:77:a");
        data
    };

    push_update(
        &tg_state,
        callback_update(102, 7, 777, "cb-1", &permission_data),
    );

    wait_until(
        "permissions.reply allow_once",
        Duration::from_secs(8),
        || {
            daemon_state
                .lock()
                .unwrap()
                .permissions_replies
                .contains(&(77, "allow_once".to_string()))
        },
    );
    wait_until(
        "answerCallbackQuery for cb-1",
        Duration::from_secs(8),
        || {
            tg_state
                .lock()
                .unwrap()
                .requests
                .iter()
                .any(|r| r.method == "answerCallbackQuery" && r.body["callback_query_id"] == "cb-1")
        },
    );

    {
        let deadline = Instant::now() + Duration::from_secs(12);
        loop {
            let ready = {
                let guard = tg_state.lock().unwrap();
                let edited = guard.requests.iter().any(|r| r.method == "editMessageText");
                let chunked = guard.requests.iter().any(|r| {
                    r.method == "sendMessage"
                        && r.body["text"].as_str().is_some_and(|t| t.contains('😀'))
                });
                let tail = guard
                    .requests
                    .iter()
                    .filter(|r| r.method == "sendMessage")
                    .count()
                    >= 3;
                edited && chunked && tail
            };
            if ready {
                break;
            }
            if Instant::now() >= deadline {
                let guard = tg_state.lock().unwrap();
                let summary: Vec<String> = guard
                    .requests
                    .iter()
                    .filter(|r| r.method != "getUpdates")
                    .map(|r| {
                        let text = r.body["text"].as_str().unwrap_or("");
                        format!(
                            "{} len16={} start={:?}",
                            r.method,
                            text.encode_utf16().count(),
                            text.chars().take(30).collect::<String>()
                        )
                    })
                    .collect();
                let prompts = daemon_state.lock().unwrap().prompts.clone();
                panic!(
                    "timed out waiting for edit/chunks: requests={summary:?} prompts={prompts:?}"
                );
            }
            thread::sleep(Duration::from_millis(20));
        }
    }

    {
        let guard = tg_state.lock().unwrap();
        let mut initial_found = false;
        let mut bot_calls: Vec<&TgRequest> = Vec::new();
        for req in &guard.requests {
            match req.method.as_str() {
                "sendMessage" | "editMessageText" | "answerCallbackQuery" => {
                    bot_calls.push(req);
                    if req.method == "sendMessage"
                        && let Some(text) = req.body["text"].as_str()
                    {
                        let units = text.encode_utf16().count();
                        assert!(units <= 4096, "chunk exceeds 4096 UTF-16 units: {units}");
                        if text.starts_with("inicio ") {
                            initial_found = true;
                            let expected = format!("inicio {}", expect_md_escape(ADVERSARIAL));
                            assert!(
                                text.starts_with(&expected),
                                "adversarial MarkdownV2 not escaped: {text:?} vs {expected:?}"
                            );
                            assert_plain_markdownv2_escaped(text);
                        }
                    } else if let Some(text) = req.body["text"].as_str() {
                        let units = text.encode_utf16().count();
                        assert!(units <= 4096, "edit exceeds 4096 UTF-16 units: {units}");
                    }
                }
                _ => {}
            }
        }
        assert!(initial_found, "initial turn sendMessage not observed");
        assert!(
            bot_calls.iter().any(|r| r.method == "editMessageText"),
            "expected edit after streamed content change"
        );
        for pair in bot_calls.windows(2) {
            let gap = pair[1].at.saturating_duration_since(pair[0].at);
            assert!(
                gap >= Duration::from_millis(1000),
                "Bot API pacing violated for chat: {:?} before {:?} = {:?}",
                pair[0].method,
                pair[1].method,
                gap
            );
        }
        let send_count = guard
            .requests
            .iter()
            .filter(|r| r.method == "sendMessage")
            .count();
        assert!(send_count >= 3, "expected chunked sends, got {send_count}");
    }

    let uss_kb = read_uss_kb(child.0.id());
    eprintln!("mcode-tg debug idle USS = {uss_kb} KiB");
    assert!(
        uss_kb <= 8 * 1024,
        "mcode-tg USS {uss_kb} KiB exceeds 8 MiB gate"
    );

    drop(child);
    tg_stop.store(true, Ordering::Relaxed);
    let _ = tg_handle.join();
    let _ = daemon_handle.join();
    let _ = fs::remove_dir_all(&tmp);
}

#[test]
fn telegram_thinking_temp_reset_and_segmented_final() {
    let tmp = PathBuf::from(format!("/tmp/opencode/mcode-tg-seg-{}", std::process::id()));
    let _ = fs::remove_dir_all(&tmp);
    fs::create_dir_all(&tmp).unwrap();
    let daemon_sock = tmp.join("daemon.sock");
    let (port, tg_state, tg_stop, tg_handle) = start_tg_server();
    let (daemon_state, daemon_handle) = start_mock_daemon(daemon_sock.clone());

    let child = Command::new(env!("CARGO_BIN_EXE_mcode-tg"))
        .env("MCODE_SOCK", &daemon_sock)
        .env("TELEGRAM_BOT_TOKEN", "TEST_TOKEN_123")
        .env("TELEGRAM_ALLOWED_USERS", "7")
        .env("TELEGRAM_API_BASE", format!("http://127.0.0.1:{port}/"))
        .env("TELEGRAM_POLL_TIMEOUT_S", "1")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();
    let child = KillOnDrop(child);

    wait_until("hello from mcode-tg", Duration::from_secs(5), || {
        daemon_state.lock().unwrap().hello.is_some()
    });
    wait_until("initial getUpdates", Duration::from_secs(5), || {
        tg_state
            .lock()
            .unwrap()
            .requests
            .iter()
            .any(|r| r.method == "getUpdates" && r.body["offset"] == 0)
    });
    push_update(&tg_state, message_update(300, 7, 777, "segmenttest"));

    wait_until("segmented final messages", Duration::from_secs(12), || {
        let guard = tg_state.lock().unwrap();
        let has_one = guard.requests.iter().any(|r| {
            r.body["text"]
                .as_str()
                .is_some_and(|t| t.contains("Sección uno") && t.contains("contenido uno"))
        });
        let has_two = guard.requests.iter().any(|r| {
            r.body["text"]
                .as_str()
                .is_some_and(|t| t.contains("Sección dos") && t.contains("contenido dos"))
        });
        has_one && has_two
    });

    let guard = tg_state.lock().unwrap();
    let texts: Vec<&str> = guard
        .requests
        .iter()
        .filter_map(|r| r.body["text"].as_str())
        .collect();
    assert!(
        texts.iter().any(|t| t.contains("pensamiento secreto")),
        "temporary thinking should be visible while streaming: {texts:?}"
    );
    let final_one = texts
        .iter()
        .find(|t| t.contains("Sección uno"))
        .expect("first final message");
    let final_two = texts
        .iter()
        .find(|t| t.contains("Sección dos"))
        .expect("second final message");
    for t in [final_one, final_two] {
        assert!(!t.contains("pensamiento secreto"), "leaked reasoning: {t}");
        assert!(!t.contains("progreso intermedio"), "leaked progress: {t}");
    }
    assert_ne!(final_one, final_two);
    drop(guard);
    drop(child);
    tg_stop.store(true, Ordering::Relaxed);
    let _ = tg_handle.join();
    let _ = daemon_handle.join();
    let _ = fs::remove_dir_all(&tmp);
}
