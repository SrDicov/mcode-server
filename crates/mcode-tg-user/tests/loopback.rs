//! Out-of-process loopback for `mcode-tg-user --mock-stdio` against a scripted
//! `mcd/1` Unix socket (MTProto login is skipped in mock mode).

use std::fs;
use std::io::{BufRead, BufReader, Write};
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
    prompts: Vec<String>,
    replies: Vec<(u64, String)>,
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
                "turn.send" => {
                    let prompt = params["prompt"].as_str().unwrap_or("").to_string();
                    st.lock().unwrap().prompts.push(prompt.clone());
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
                                    "permission_id": 88,
                                    "session_id": 1,
                                    "tool": "bash",
                                    "subject": "echo ok",
                                    "expires_at_ms": 9999999999999u64
                                }
                            }),
                        );
                        continue;
                    }
                    write_line(
                        &mut writer,
                        &json!({
                            "method": "turn.delta",
                            "params": {
                                "turn_id": 1,
                                "seq": 1,
                                "block": {
                                    "kind": "text",
                                    "spans": [{"kind": "plain", "text": format!("echo: {prompt}")}]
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
                        &json!({"id": id, "result": {"permission_id": pid, "decision": "allow_once", "status": "ok"}}),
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
fn userbot_mock_loopback_text_and_permissions() {
    let tmp = PathBuf::from(format!("/tmp/opencode/mcode-tgu-it-{}", std::process::id()));
    let _ = fs::remove_dir_all(&tmp);
    fs::create_dir_all(&tmp).unwrap();
    let sock = tmp.join("daemon.sock");
    let state = start_mock_daemon(sock.clone());

    let mut child = Command::new(env!("CARGO_BIN_EXE_mcode-tg-user"))
        .arg("--mock-stdio")
        .env("MCODE_SOCK", &sock)
        .env("TG_USER_ALLOWED_PEERS", "*")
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
        assert_eq!(hello["adapter"], "telegram-user");
        assert_eq!(hello["caps"]["supports_edit"], false);
        assert_eq!(hello["caps"]["size_unit"], "utf16");
        assert_eq!(hello["caps"]["media_in"], json!(["text"]));
        assert_eq!(hello["caps"]["media_out"], json!(["text"]));
    }

    send_json(&mut stdin, json!({"from": "123456", "text": "hola"}));
    wait_until("echo output", Duration::from_secs(8), || {
        outputs
            .lock()
            .unwrap()
            .iter()
            .any(|v| v["to"] == "123456" && v["body"] == "echo: hola")
    });
    assert_eq!(state.lock().unwrap().prompts, vec!["hola".to_string()]);

    send_json(&mut stdin, json!({"from": "123456", "text": "ask_perm"}));
    wait_until("permission prompt", Duration::from_secs(8), || {
        outputs.lock().unwrap().iter().any(|v| {
            v["body"]
                .as_str()
                .is_some_and(|b| b.contains("Permiso requerido") && b.contains("88"))
        })
    });
    send_json(&mut stdin, json!({"from": "123456", "text": "/allow 88"}));
    wait_until("permission reply", Duration::from_secs(8), || {
        state
            .lock()
            .unwrap()
            .replies
            .contains(&(88, "allow_once".to_string()))
    });

    let _ = fs::remove_dir_all(&tmp);
}
