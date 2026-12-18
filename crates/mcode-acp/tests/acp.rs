//! End-to-end ACP golden-JSON-RPC tests for `mcode-acp` against a scripted
//! `mcd/1` Unix-socket daemon.

use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{Receiver, RecvTimeoutError};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use serde_json::{Value, json};

type Recorded = Arc<Mutex<Vec<(String, Value)>>>;

fn record(state: &Recorded, method: &str, params: &Value) {
    if method == "hello" {
        return;
    }
    state
        .lock()
        .unwrap()
        .push((method.to_string(), params.clone()));
}

fn recorded(state: &Recorded, method: &str) -> Vec<Value> {
    state
        .lock()
        .unwrap()
        .iter()
        .filter(|(m, _)| m == method)
        .map(|(_, p)| p.clone())
        .collect()
}

fn write_line(stream: &mut UnixStream, v: &Value) {
    let mut bytes = serde_json::to_vec(v).unwrap();
    bytes.push(b'\n');
    stream.write_all(&bytes).unwrap();
    stream.flush().unwrap();
}

fn respond(stream: &mut UnixStream, id: &Value, result: Value) {
    write_line(stream, &json!({"id": id, "result": result}));
}

fn respond_error(stream: &mut UnixStream, id: &Value, code: &str, message: &str) {
    write_line(
        stream,
        &json!({"id": id, "error": {"code": code, "message": message}}),
    );
}

fn send_delta(stream: &mut UnixStream, turn_id: u64, seq: u64, kind: &str, text: &str) {
    write_line(
        stream,
        &json!({
            "method": "turn.delta",
            "params": {
                "turn_id": turn_id,
                "seq": seq,
                "block": {
                    "kind": kind,
                    "spans": [{"kind": "plain", "text": text}]
                }
            }
        }),
    );
}

fn send_done(stream: &mut UnixStream, turn_id: u64, status: &str, finish_reason: Option<&str>) {
    let mut params = json!({
        "session_id": 1,
        "turn_id": turn_id,
        "status": status,
        "usage": {
            "prompt_tokens": 1,
            "completion_tokens": 1,
            "reasoning_tokens": 0,
            "cache_hit": 0,
            "cache_miss": 0
        }
    });
    if let Some(fr) = finish_reason {
        params["finish_reason"] = json!(fr);
    }
    write_line(stream, &json!({"method": "turn.done", "params": params}));
}

fn handle_daemon_conn(mut stream: UnixStream, state: Recorded) {
    let reader_stream = stream.try_clone().unwrap();
    let mut reader = BufReader::new(reader_stream);
    let mut line = String::new();
    let mut pending_permission = false;
    let mut waiting_cancel = false;
    loop {
        line.clear();
        match reader.read_line(&mut line) {
            Ok(0) | Err(_) => return,
            Ok(_) => {}
        }
        let v: Value = match serde_json::from_str(line.trim()) {
            Ok(v) => v,
            Err(_) => return,
        };
        let id = v.get("id").cloned().unwrap_or(Value::Null);
        let method = v.get("method").and_then(Value::as_str).unwrap_or("");
        let params = v.get("params").cloned().unwrap_or(Value::Null);
        record(&state, method, &params);
        match method {
            "hello" => respond(
                &mut stream,
                &id,
                json!({
                    "proto": "mcd/1",
                    "daemon_version": "mock",
                    "landlock_abi": 0,
                    "cgroup_kill": false,
                    "yolo": false,
                    "caps_negotiated": {}
                }),
            ),
            "session.create" => {
                let name = params["name"].as_str().unwrap_or("acp").to_string();
                respond(
                    &mut stream,
                    &id,
                    json!({
                        "session_id": 1,
                        "name": name,
                        "model": "mock-model",
                        "effort": "high",
                        "wal_bytes": 0,
                        "queue_len": 0,
                        "max_queue": 4
                    }),
                );
            }
            "session.open" => {
                let name = params["name"].as_str().unwrap_or("").to_string();
                if name == "missing" {
                    respond_error(&mut stream, &id, "E_NOT_FOUND", "unknown session");
                    continue;
                }
                respond(
                    &mut stream,
                    &id,
                    json!({
                        "session_id": 1,
                        "name": name,
                        "model": "mock-model",
                        "effort": "high",
                        "wal_bytes": 0,
                        "queue_len": 0,
                        "max_queue": 4
                    }),
                );
            }
            "model.list" => respond(
                &mut stream,
                &id,
                json!({"models": [{"id": "mock-model"}, {"id": "alt-model"}]}),
            ),
            "session.list" => respond(
                &mut stream,
                &id,
                json!({"sessions": [{
                    "session_id": 1,
                    "name": "listed-session",
                    "model": "mock-model",
                    "effort": "high",
                    "wal_bytes": 10,
                    "active": false,
                    "queue_len": 0
                }]}),
            ),
            "session.messages" => {
                let since = params["since_seq"].as_u64().unwrap_or(0);
                let messages = if since == 0 {
                    json!([
                        {"seq": 1, "role": "user", "content": "history user"},
                        {"seq": 2, "role": "assistant", "content": "history assistant"}
                    ])
                } else {
                    json!([])
                };
                respond(
                    &mut stream,
                    &id,
                    json!({"session_id": 1, "messages": messages}),
                );
            }
            "plan.get" => respond(&mut stream, &id, json!({"session_id": 1, "plan": false})),
            "plan.set" => {
                let on = params["on"].as_bool().unwrap_or(false);
                respond(&mut stream, &id, json!({"session_id": 1, "plan": on}));
            }
            "model.set" => {
                let model = params["model"].as_str().unwrap_or("mock-model");
                respond(
                    &mut stream,
                    &id,
                    json!({"session_id": 1, "model": model, "effort": "high"}),
                );
            }
            "effort.set" => {
                let effort = params["effort"].as_str().unwrap_or("high");
                respond(
                    &mut stream,
                    &id,
                    json!({"session_id": 1, "model": "mock-model", "effort": effort}),
                );
            }
            "session.close" => {
                let name = params["name"].as_str().unwrap_or("").to_string();
                respond(&mut stream, &id, json!({"closed": true, "name": name}));
            }
            "turn.send" => {
                let prompt = params["prompt"].as_str().unwrap_or("").to_string();
                respond(
                    &mut stream,
                    &id,
                    json!({
                        "session_id": 1,
                        "turn_id": 42,
                        "queued": false,
                        "queue_pos": 0
                    }),
                );
                if prompt.contains("permission") {
                    pending_permission = true;
                    write_line(
                        &mut stream,
                        &json!({
                            "method": "permissions.prompt",
                            "params": {
                                "permission_id": 7,
                                "session_id": 1,
                                "tool": "shell",
                                "subject": "ls -la",
                                "expires_at_ms": 0
                            }
                        }),
                    );
                } else if prompt.contains("cancel") {
                    waiting_cancel = true;
                    send_delta(&mut stream, 42, 1, "text", "partial");
                } else {
                    send_delta(&mut stream, 42, 1, "reasoning", "thinking");
                    send_delta(&mut stream, 42, 2, "text", "hello");
                    send_done(&mut stream, 42, "ok", Some("stop"));
                }
            }
            "permissions.reply" => {
                respond(
                    &mut stream,
                    &id,
                    json!({
                        "permission_id": params["permission_id"],
                        "decision": params["decision"],
                        "status": "resolved"
                    }),
                );
                if pending_permission {
                    pending_permission = false;
                    send_delta(&mut stream, 42, 3, "text", "after-permission");
                    send_done(&mut stream, 42, "ok", Some("stop"));
                }
            }
            "turn.cancel" => {
                respond(
                    &mut stream,
                    &id,
                    json!({"session_id": 1, "cancelled": true}),
                );
                if waiting_cancel {
                    waiting_cancel = false;
                    send_done(&mut stream, 42, "cancelled", Some("cancelled"));
                }
            }
            _ => respond_error(&mut stream, &id, "E_UNSUPPORTED", "unknown method"),
        }
    }
}

fn start_mock_daemon(name: &str) -> (PathBuf, Recorded) {
    let dir = PathBuf::from("/tmp/opencode");
    let _ = fs::create_dir_all(&dir);
    let sock = dir.join(format!("mcode-acp-{name}-{}.sock", std::process::id()));
    let _ = fs::remove_file(&sock);
    let listener = UnixListener::bind(&sock).unwrap();
    let state: Recorded = Arc::new(Mutex::new(Vec::new()));
    let state_clone = Arc::clone(&state);
    thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(stream) = stream else {
                break;
            };
            let st = Arc::clone(&state_clone);
            thread::spawn(move || handle_daemon_conn(stream, st));
        }
    });
    (sock, state)
}

struct AcpProc {
    child: Child,
    stdin: ChildStdin,
    rx: Receiver<Value>,
}

impl AcpProc {
    fn spawn(sock: &Path) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_mcode-acp"))
            .env("MCODE_SOCK", sock)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let stdin = child.stdin.take().unwrap();
        let stdout = child.stdout.take().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        thread::spawn(move || {
            let reader = BufReader::new(stdout);
            for line in reader.lines() {
                let Ok(line) = line else {
                    break;
                };
                if let Ok(v) = serde_json::from_str::<Value>(&line)
                    && tx.send(v).is_err()
                {
                    break;
                }
            }
        });
        Self { child, stdin, rx }
    }

    fn send(&mut self, v: &Value) {
        let mut bytes = serde_json::to_vec(v).unwrap();
        bytes.push(b'\n');
        self.stdin.write_all(&bytes).unwrap();
        self.stdin.flush().unwrap();
    }

    fn recv(&self) -> Value {
        match self.rx.recv_timeout(Duration::from_secs(10)) {
            Ok(v) => v,
            Err(RecvTimeoutError::Timeout) => panic!("timeout waiting for ACP message"),
            Err(RecvTimeoutError::Disconnected) => panic!("ACP stdout closed"),
        }
    }

    fn call(&mut self, id: u64, method: &str, params: Value) -> (Value, Vec<Value>) {
        self.send(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params
        }));
        let mut collected = Vec::new();
        loop {
            let msg = self.recv();
            if msg.get("method").is_none() && msg.get("id").and_then(Value::as_u64) == Some(id) {
                return (msg, collected);
            }
            collected.push(msg);
        }
    }
}

impl Drop for AcpProc {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn prompt_text(text: &str) -> Value {
    json!([{"type": "text", "text": text}])
}

#[test]
fn full_acp_flow_prompt_permission_cancel_mode_config_close() {
    let (sock, state) = start_mock_daemon("full");
    let mut acp = AcpProc::spawn(&sock);

    let (init, _) = acp.call(
        1,
        "initialize",
        json!({"protocolVersion": 1, "clientCapabilities": {}, "clientInfo": {"name": "test", "version": "0"}}),
    );
    assert_eq!(init["result"]["protocolVersion"], 1);
    assert_eq!(init["result"]["agentCapabilities"]["loadSession"], true);
    assert!(init["result"]["agentCapabilities"]["sessionCapabilities"]["list"].is_object());
    assert!(init["result"]["agentCapabilities"]["sessionCapabilities"]["resume"].is_object());
    assert!(init["result"]["agentCapabilities"]["sessionCapabilities"]["close"].is_object());
    assert_eq!(init["result"]["agentInfo"]["name"], "mcode-acp");

    let (new_resp, _) = acp.call(2, "session/new", json!({"cwd": "/tmp", "mcpServers": []}));
    let session_id = new_resp["result"]["sessionId"]
        .as_str()
        .expect("sessionId")
        .to_string();
    assert!(session_id.starts_with("acp-"));
    assert_eq!(new_resp["result"]["modes"]["currentModeId"], "default");
    assert_eq!(
        new_resp["result"]["modes"]["availableModes"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    let opts = new_resp["result"]["configOptions"].as_array().unwrap();
    assert!(opts.iter().any(|o| o["id"] == "model"));
    assert!(opts.iter().any(|o| o["id"] == "effort"));
    assert!(!recorded(&state, "session.create").is_empty());

    let (resp, collected) = acp.call(
        3,
        "session/prompt",
        json!({"sessionId": session_id, "prompt": prompt_text("hello")}),
    );
    assert_eq!(resp["result"]["stopReason"], "end_turn");
    let updates: Vec<&Value> = collected
        .iter()
        .filter(|m| m["method"] == "session/update")
        .map(|m| &m["params"]["update"])
        .collect();
    assert!(
        updates
            .iter()
            .any(|u| u["sessionUpdate"] == "agent_thought_chunk"
                && u["content"]["text"] == "thinking")
    );
    assert!(updates.iter().any(|u| u["sessionUpdate"] == "agent_message_chunk"
        && u["content"]["text"] == "hello"));

    acp.send(&json!({
        "jsonrpc": "2.0",
        "id": 4,
        "method": "session/prompt",
        "params": {"sessionId": session_id, "prompt": prompt_text("need permission")}
    }));
    let mut seen_permission = false;
    let mut permission_updates = Vec::new();
    let permission_resp = loop {
        let msg = acp.recv();
        if msg["method"] == "session/request_permission" {
            seen_permission = true;
            let req_id = msg["id"].clone();
            let options = msg["params"]["options"].as_array().unwrap();
            assert_eq!(options.len(), 3);
            assert_eq!(options[0]["kind"], "allow_once");
            assert_eq!(msg["params"]["toolCall"]["toolCallId"], "perm-7");
            acp.send(&json!({
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {"outcome": {"outcome": "selected", "optionId": "allow_once"}}
            }));
        } else if msg["method"] == "session/update" {
            permission_updates.push(msg["params"]["update"].clone());
        } else if msg.get("id").and_then(Value::as_u64) == Some(4) {
            break msg;
        }
    };
    assert!(seen_permission);
    assert_eq!(permission_resp["result"]["stopReason"], "end_turn");
    assert!(
        permission_updates
            .iter()
            .any(|u| u["content"]["text"] == "after-permission")
    );
    let replies = recorded(&state, "permissions.reply");
    assert!(
        replies
            .iter()
            .any(|p| p["permission_id"] == 7 && p["decision"] == "allow_once")
    );

    acp.send(&json!({
        "jsonrpc": "2.0",
        "id": 5,
        "method": "session/prompt",
        "params": {"sessionId": session_id, "prompt": prompt_text("cancel me")}
    }));
    let mut cancel_sent = false;
    let cancel_resp = loop {
        let msg = acp.recv();
        if msg["method"] == "session/update" && !cancel_sent {
            cancel_sent = true;
            acp.send(&json!({
                "jsonrpc": "2.0",
                "method": "session/cancel",
                "params": {"sessionId": session_id}
            }));
        }
        if msg.get("method").is_none() && msg.get("id").and_then(Value::as_u64) == Some(5) {
            break msg;
        }
    };
    assert!(cancel_sent);
    assert_eq!(cancel_resp["result"]["stopReason"], "cancelled");
    assert!(!recorded(&state, "turn.cancel").is_empty());

    let (mode_resp, mode_collected) = acp.call(
        6,
        "session/set_mode",
        json!({"sessionId": session_id, "modeId": "plan"}),
    );
    assert!(mode_resp["result"].is_object());
    assert!(
        mode_collected
            .iter()
            .any(|m| m["method"] == "session/update"
                && m["params"]["update"]["sessionUpdate"] == "current_mode_update"
                && m["params"]["update"]["currentModeId"] == "plan")
    );
    assert_eq!(recorded(&state, "plan.set")[0]["on"], true);

    let (cfg_resp, cfg_collected) = acp.call(
        7,
        "session/set_config_option",
        json!({"sessionId": session_id, "configId": "effort", "value": "low"}),
    );
    let cfg_opts = cfg_resp["result"]["configOptions"].as_array().unwrap();
    assert!(
        cfg_opts
            .iter()
            .any(|o| o["id"] == "effort" && o["currentValue"] == "low")
    );
    assert!(cfg_collected.iter().any(|m| m["method"] == "session/update"
        && m["params"]["update"]["sessionUpdate"] == "config_option_update"));
    assert_eq!(recorded(&state, "effort.set")[0]["effort"], "low");

    let (model_resp, _) = acp.call(
        8,
        "session/set_config_option",
        json!({"sessionId": session_id, "configId": "model", "value": "alt-model"}),
    );
    let model_opts = model_resp["result"]["configOptions"].as_array().unwrap();
    assert!(
        model_opts
            .iter()
            .any(|o| o["id"] == "model" && o["currentValue"] == "alt-model")
    );
    assert_eq!(recorded(&state, "model.set")[0]["model"], "alt-model");

    let (close_resp, _) = acp.call(9, "session/close", json!({"sessionId": session_id}));
    assert!(close_resp["result"].is_object());
    assert!(!recorded(&state, "session.close").is_empty());

    let (fork_resp, _) = acp.call(
        10,
        "session/fork",
        json!({"sessionId": session_id, "cwd": "/tmp", "mcpServers": []}),
    );
    assert_eq!(fork_resp["error"]["code"], -32601);
}

#[test]
fn close_with_active_prompt_cancels_turn_then_unloads() {
    let (sock, state) = start_mock_daemon("close_active");
    let mut acp = AcpProc::spawn(&sock);
    let _ = acp.call(1, "initialize", json!({"protocolVersion": 1}));
    let (new_resp, _) = acp.call(2, "session/new", json!({"cwd": "/tmp", "mcpServers": []}));
    let session_id = new_resp["result"]["sessionId"]
        .as_str()
        .expect("sessionId")
        .to_string();

    acp.send(&json!({
        "jsonrpc": "2.0",
        "id": 3,
        "method": "session/prompt",
        "params": {"sessionId": session_id, "prompt": prompt_text("cancel this")}
    }));
    loop {
        let msg = acp.recv();
        if msg["method"] == "session/update" {
            break;
        }
        assert_ne!(
            msg.get("id").and_then(Value::as_u64),
            Some(3),
            "prompt finished before close could cancel it"
        );
    }

    // Close during an active prompt cancels the turn, then unloads the session;
    // the prompt resolves as cancelled before the close reply.
    acp.send(&json!({
        "jsonrpc": "2.0",
        "id": 4,
        "method": "session/close",
        "params": {"sessionId": session_id}
    }));
    let mut prompt_cancelled = false;
    let close_resp = loop {
        let msg = acp.recv();
        match msg.get("id").and_then(Value::as_u64) {
            Some(3) => {
                assert_eq!(msg["result"]["stopReason"], "cancelled");
                prompt_cancelled = true;
            }
            Some(4) => break msg,
            _ => {}
        }
    };
    assert!(prompt_cancelled, "prompt must resolve before close");
    assert!(close_resp["result"].is_object());
    assert!(!recorded(&state, "turn.cancel").is_empty());
    assert!(!recorded(&state, "session.close").is_empty());
}

#[test]
fn load_list_resume_and_error_paths() {
    let (sock, state) = start_mock_daemon("load");
    let mut acp = AcpProc::spawn(&sock);
    let _ = acp.call(1, "initialize", json!({"protocolVersion": 1}));

    let (list_resp, _) = acp.call(2, "session/list", json!({}));
    let sessions = list_resp["result"]["sessions"].as_array().unwrap();
    assert_eq!(sessions.len(), 1);
    assert_eq!(sessions[0]["sessionId"], "listed-session");
    assert!(sessions[0]["cwd"].as_str().unwrap().starts_with('/'));

    let (list_filtered, _) = acp.call(3, "session/list", json!({"cwd": "/no/such/cwd"}));
    assert!(
        list_filtered["result"]["sessions"]
            .as_array()
            .unwrap()
            .is_empty()
    );

    let (load_resp, load_collected) = acp.call(
        4,
        "session/load",
        json!({"sessionId": "listed-session", "cwd": "/tmp", "mcpServers": []}),
    );
    assert!(load_resp["result"].is_object());
    let updates: Vec<&Value> = load_collected
        .iter()
        .filter(|m| m["method"] == "session/update")
        .map(|m| &m["params"]["update"])
        .collect();
    assert!(
        updates
            .iter()
            .any(|u| u["sessionUpdate"] == "user_message_chunk"
                && u["content"]["text"] == "history user")
    );
    assert!(
        updates
            .iter()
            .any(|u| u["sessionUpdate"] == "agent_message_chunk"
                && u["content"]["text"] == "history assistant")
    );
    assert!(!recorded(&state, "session.messages").is_empty());

    let (resume_resp, _) = acp.call(
        5,
        "session/resume",
        json!({"sessionId": "listed-session", "cwd": "/tmp"}),
    );
    assert!(resume_resp["result"].is_object());
    assert!(recorded(&state, "session.open").len() >= 2);
    assert!(recorded(&state, "plan.get").len() >= 2);

    // Two prompts written back-to-back: the second must fail fast with busy.
    let mut bytes = Vec::new();
    bytes.extend_from_slice(
        serde_json::to_string(&json!({
            "jsonrpc": "2.0", "id": 6, "method": "session/prompt",
            "params": {"sessionId": "listed-session", "prompt": prompt_text("hello")}
        }))
        .unwrap()
        .as_bytes(),
    );
    bytes.push(b'\n');
    bytes.extend_from_slice(
        serde_json::to_string(&json!({
            "jsonrpc": "2.0", "id": 7, "method": "session/prompt",
            "params": {"sessionId": "listed-session", "prompt": prompt_text("second")}
        }))
        .unwrap()
        .as_bytes(),
    );
    bytes.push(b'\n');
    acp.stdin.write_all(&bytes).unwrap();
    acp.stdin.flush().unwrap();
    let mut done6 = None;
    let mut busy7 = None;
    while done6.is_none() || busy7.is_none() {
        let msg = acp.recv();
        match msg.get("id").and_then(Value::as_u64) {
            Some(6) => done6 = Some(msg),
            Some(7) => busy7 = Some(msg),
            _ => {}
        }
    }
    assert_eq!(done6.unwrap()["result"]["stopReason"], "end_turn");
    assert_eq!(busy7.unwrap()["error"]["code"], -32002);
    let (unknown_method, _) = acp.call(8, "session/missing_method", json!({}));
    assert_eq!(unknown_method["error"]["code"], -32601);

    let (bad_prompt, _) = acp.call(
        9,
        "session/prompt",
        json!({"sessionId": "listed-session", "prompt": [{"type": "image"}]}),
    );
    assert_eq!(bad_prompt["error"]["code"], -32602);

    let (close_resp, _) = acp.call(10, "session/close", json!({"sessionId": "listed-session"}));
    assert!(close_resp["result"].is_object());

    let (missing_resp, _) = acp.call(
        11,
        "session/resume",
        json!({"sessionId": "missing", "cwd": "/tmp"}),
    );
    assert_eq!(missing_resp["error"]["code"], -32004);
    assert!(
        !recorded(&state, "session.open")
            .iter()
            .any(|p| p["name"] == "missing")
    );

    let (unknown_prompt, _) = acp.call(
        12,
        "session/prompt",
        json!({"sessionId": "does-not-exist", "prompt": prompt_text("hi")}),
    );
    assert_eq!(unknown_prompt["error"]["code"], -32004);

    let (relative_cwd, _) = acp.call(
        13,
        "session/new",
        json!({"cwd": "relative/path", "mcpServers": []}),
    );
    assert_eq!(relative_cwd["error"]["code"], -32602);

    let (mcp_rejected, _) = acp.call(
        14,
        "session/new",
        json!({"cwd": "/tmp", "mcpServers": [{"name": "x"}]}),
    );
    assert_eq!(mcp_rejected["error"]["code"], -32602);
}
