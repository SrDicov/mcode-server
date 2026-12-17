//! `mcode-cli`: thin stdio adapter speaking `mcd/1` over Unix socket, plus `doctor` and `migrate`.

use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::os::unix::io::AsRawFd;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use mcode_core::MAX_HISTORY_BYTES;
use mcode_core::json_scan::FixedBuf;
use mcode_core::wal::{HEADER_LEN, RecordKind, WAL_FILE, WalRecordHeader};
use serde::{Deserialize, Serialize};

const LEGACY_JSONL_FILE: &str = "events.jsonl";
const WAL_MIGRATING_TMP: &str = "events.wal.tmp";

fn default_sock_path() -> PathBuf {
    if let Ok(v) = std::env::var("MCODE_SOCK")
        && !v.trim().is_empty()
    {
        return PathBuf::from(v.trim());
    }
    let run_sock = PathBuf::from("/run/mcode/control.sock");
    if run_sock.exists() {
        return run_sock;
    }
    if let Ok(rt) = std::env::var("XDG_RUNTIME_DIR")
        && !rt.trim().is_empty()
    {
        return PathBuf::from(rt.trim()).join("mcode/control.sock");
    }
    // SAFETY: `getuid` has no preconditions.
    let uid = unsafe { libc::getuid() };
    PathBuf::from(format!("/tmp/mcode-{uid}/control.sock"))
}

fn mcode_state_root() -> PathBuf {
    if let Ok(v) = std::env::var("MCODE_STATE_DIR")
        && !v.trim().is_empty()
    {
        return PathBuf::from(v.trim());
    }
    let home = std::env::var("HOME").unwrap_or_else(|_| "/tmp".into());
    PathBuf::from(home).join(".mcode")
}

fn clarkode_state_root() -> PathBuf {
    if let Ok(v) = std::env::var("CLARKODE_STATE_DIR")
        && !v.trim().is_empty()
    {
        return PathBuf::from(v.trim());
    }
    let home = std::env::var("HOME").unwrap_or_else(|_| "/tmp".into());
    PathBuf::from(home).join(".clarkode")
}

fn has_interactive_tty() -> bool {
    // Require an interactive TTY on stdin unless `--yolo` is set (`stdout` may still be piped).
    // SAFETY: `isatty` checks valid fd `0`.
    unsafe { libc::isatty(libc::STDIN_FILENO) == 1 }
}

#[derive(Deserialize)]
struct RpcError {
    #[serde(default)]
    code: String,
    #[serde(default)]
    message: String,
}

#[derive(Deserialize)]
struct RpcEnvelope<R> {
    id: Option<u64>,
    result: Option<R>,
    error: Option<RpcError>,
}

#[derive(Deserialize)]
struct SessionOpenRes {
    session_id: u64,
}

#[derive(Deserialize)]
struct TurnAcceptedRes {
    turn_id: u64,
}

#[derive(Deserialize)]
struct TurnDeltaSpan {
    #[serde(default)]
    text: String,
}

#[derive(Deserialize)]
struct TurnDeltaBlock {
    #[serde(default)]
    kind: String,
    #[serde(default)]
    spans: Vec<TurnDeltaSpan>,
}

#[derive(Deserialize)]
struct TurnDeltaParams {
    turn_id: u64,
    block: TurnDeltaBlock,
}

#[derive(Deserialize)]
struct TurnDoneParams {
    turn_id: u64,
    #[serde(default)]
    status: String,
    #[serde(default)]
    error_code: Option<String>,
    #[serde(default)]
    message: Option<String>,
}

#[derive(Deserialize)]
struct PermissionsPromptParams {
    permission_id: u64,
    #[serde(default)]
    tool: String,
    #[serde(default)]
    subject: String,
}

#[derive(Deserialize)]
#[serde(tag = "method", content = "params")]
enum StreamEvent {
    #[serde(rename = "turn.delta")]
    TurnDelta(TurnDeltaParams),
    #[serde(rename = "turn.done")]
    TurnDone(TurnDoneParams),
    #[serde(rename = "permissions.prompt")]
    PermissionsPrompt(PermissionsPromptParams),
}

#[derive(Deserialize)]
struct ModelItem {
    id: String,
    context_window: u64,
    max_output: u64,
    supports_reasoning: bool,
}

#[derive(Deserialize)]
struct ModelListRes {
    models: Vec<ModelItem>,
}

#[derive(Deserialize)]
struct SessionSummaryItem {
    name: String,
    session_id: u64,
    model: String,
    effort: String,
    wal_bytes: u64,
    active: bool,
    queue_len: u64,
}

#[derive(Deserialize)]
struct SessionListRes {
    sessions: Vec<SessionSummaryItem>,
}

#[derive(Deserialize)]
struct SessionRemovedRes {
    removed: bool,
    name: String,
}

#[derive(Deserialize)]
struct SessionRenamedRes {
    session_id: u64,
    name: String,
}

#[derive(Deserialize)]
struct SessionWalRes {
    session_id: u64,
    wal_bytes: u64,
    #[serde(default)]
    compacted: Option<bool>,
    #[serde(default)]
    undone: Option<bool>,
    #[serde(default)]
    cleared: Option<bool>,
}

#[derive(Deserialize, Serialize)]
struct HealthRes {
    proto: String,
    daemon_version: String,
    uptime_ms: u64,
    landlock_abi: u8,
    cgroup_kill: bool,
    yolo: bool,
    wal_bytes: u64,
    sessions_active: u32,
    sessions_idle: u32,
    rss_kb: u64,
    pss_kb: u64,
    uss_kb: u64,
}

#[derive(Deserialize)]
struct OkEmpty {}

struct Client {
    writer: UnixStream,
    reader: BufReader<UnixStream>,
    next_id: u64,
}

impl Client {
    fn connect(sock: &Path) -> io::Result<Self> {
        let writer = UnixStream::connect(sock)?;
        let reader = BufReader::new(writer.try_clone()?);
        let mut c = Self {
            writer,
            reader,
            next_id: 1,
        };
        c.hello()?;
        Ok(c)
    }

    fn alloc_id(&mut self) -> u64 {
        let id = self.next_id;
        self.next_id += 1;
        id
    }

    fn send_raw_line(&mut self, line: &[u8]) -> io::Result<()> {
        self.writer.write_all(line)?;
        self.writer.flush()
    }

    fn call<R: for<'de> Deserialize<'de>>(
        &mut self,
        method: &str,
        params_json: &str,
    ) -> Result<R, String> {
        let id = self.alloc_id();
        let line = format!("{{\"id\":{id},\"method\":\"{method}\",\"params\":{params_json}}}\n");
        self.send_raw_line(line.as_bytes())
            .map_err(|e| e.to_string())?;
        loop {
            let raw = self.read_raw_line()?;
            let env: RpcEnvelope<R> =
                serde_json::from_str(&raw).map_err(|e| format!("bad mcd/1 json: {e}"))?;
            if env.id == Some(id) {
                if let Some(err) = env.error {
                    let code = if err.code.is_empty() {
                        "E_INTERNAL"
                    } else {
                        &err.code
                    };
                    let msg = if err.message.is_empty() {
                        "unknown error"
                    } else {
                        &err.message
                    };
                    return Err(format!("{code}: {msg}"));
                }
                return env
                    .result
                    .ok_or_else(|| "missing result in mcd/1 response".to_string());
            }
        }
    }

    fn read_raw_line(&mut self) -> Result<String, String> {
        let mut line = String::new();
        let n = self
            .reader
            .read_line(&mut line)
            .map_err(|e| e.to_string())?;
        if n == 0 {
            return Err("daemon closed connection".into());
        }
        Ok(line)
    }

    fn read_stream_event(&mut self) -> Result<Option<StreamEvent>, String> {
        let raw = self.read_raw_line()?;
        Ok(serde_json::from_str::<StreamEvent>(&raw).ok())
    }

    fn reply_permission(&mut self, permission_id: u64, decision: &str) -> Result<(), String> {
        let id = self.alloc_id();
        let line = format!(
            "{{\"id\":{id},\"method\":\"permissions.reply\",\"params\":{{\"permission_id\":{permission_id},\"decision\":\"{decision}\"}}}}\n"
        );
        self.send_raw_line(line.as_bytes())
            .map_err(|e| e.to_string())
    }

    fn hello(&mut self) -> io::Result<()> {
        let id = self.alloc_id();
        let req = format!(
            "{{\"id\":{id},\"method\":\"hello\",\"params\":{{\"proto\":\"mcd/1\",\"adapter\":\"cli\",\"caps\":{{\"supports_edit\":false,\"edit_rate_hz\":0,\"max_message_size\":4294967295,\"size_unit\":\"bytes\",\"media_in\":[\"text\"],\"media_out\":[\"text\"],\"supports_interactive_prompt\":true}}}}}}\n"
        );
        self.send_raw_line(req.as_bytes())?;
        let mut line = String::new();
        let n = self.reader.read_line(&mut line)?;
        if n == 0 {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "hello EOF"));
        }
        Ok(())
    }
}

fn json_quote(s: &str) -> String {
    let mut buf = vec![0u8; s.len() * 6 + 2];
    let mut fb = FixedBuf::new(&mut buf);
    fb.write_json_str(s).expect("sized json buffer");
    String::from_utf8_lossy(fb.as_bytes()).into_owned()
}

fn parse_permission_answer(answer: &str) -> &'static str {
    match answer.trim().to_ascii_lowercase().as_str() {
        "y" | "yes" | "allow" | "allow_once" => "allow_once",
        "s" | "session" | "allow_session" => "allow_session",
        _ => "deny",
    }
}

fn permission_decision(yolo: bool, tool: &str, subject: &str) -> &'static str {
    if yolo {
        return "allow_once";
    }
    eprint!("allow tool {tool} ({subject})? [y/N/s=session]: ");
    let _ = io::stderr().flush();
    let mut answer = String::new();
    match io::stdin().read_line(&mut answer) {
        Ok(_) => parse_permission_answer(&answer),
        Err(_) => "deny",
    }
}

fn cmd_ask(sock: &Path, args: &[String]) -> Result<(), String> {
    let mut session = String::from("default");
    let mut model: Option<String> = None;
    let mut effort: Option<String> = None;
    let mut yolo = false;
    let mut prompt_parts: Vec<String> = Vec::new();

    let mut i = 0usize;
    while i < args.len() {
        match args[i].as_str() {
            "--session" | "-s" => {
                i += 1;
                session = args
                    .get(i)
                    .ok_or_else(|| "--session requires a name".to_string())?
                    .clone();
            }
            "--model" | "-m" => {
                i += 1;
                model = Some(
                    args.get(i)
                        .ok_or_else(|| "--model requires a name".to_string())?
                        .clone(),
                );
            }
            "--effort" => {
                i += 1;
                effort = Some(
                    args.get(i)
                        .ok_or_else(|| "--effort requires low|medium|high".to_string())?
                        .clone(),
                );
            }
            "--yolo" => yolo = true,
            other => prompt_parts.push(other.to_string()),
        }
        i += 1;
    }

    if !yolo && !has_interactive_tty() {
        return Err("ask requires an interactive TTY or --yolo (fail-closed)".into());
    }

    let prompt = if !prompt_parts.is_empty() {
        prompt_parts.join(" ")
    } else {
        let mut stdin_buf = String::new();
        io::stdin()
            .read_to_string(&mut stdin_buf)
            .map_err(|e| e.to_string())?;
        stdin_buf.trim().to_string()
    };
    if prompt.is_empty() {
        return Err("empty prompt".into());
    }

    let mut client =
        Client::connect(sock).map_err(|e| format!("connect {}: {e}", sock.display()))?;
    let opened: SessionOpenRes = client.call(
        "session.open",
        &format!("{{\"name\":{}}}", json_quote(&session)),
    )?;
    let sid = opened.session_id;

    if let Some(m) = model {
        let _: OkEmpty = client.call(
            "model.set",
            &format!("{{\"session_id\":{sid},\"model\":{}}}", json_quote(&m)),
        )?;
    }
    if let Some(eff) = effort {
        let _: OkEmpty = client.call(
            "effort.set",
            &format!("{{\"session_id\":{sid},\"effort\":{}}}", json_quote(&eff)),
        )?;
    }

    let turn_res: TurnAcceptedRes = client.call(
        "turn.send",
        &format!(
            "{{\"session_id\":{sid},\"prompt\":{}}}",
            json_quote(&prompt)
        ),
    )?;
    let target_turn_id = turn_res.turn_id;

    let mut in_reasoning = false;
    loop {
        match client.read_stream_event()? {
            Some(StreamEvent::TurnDelta(ev)) if ev.turn_id == target_turn_id => {
                for sp in &ev.block.spans {
                    if ev.block.kind == "reasoning" {
                        if !in_reasoning {
                            eprint!("[reasoning] ");
                            in_reasoning = true;
                        }
                        eprint!("{}", sp.text);
                    } else {
                        if in_reasoning {
                            eprintln!();
                            in_reasoning = false;
                        }
                        print!("{}", sp.text);
                        let _ = io::stdout().flush();
                    }
                }
            }
            Some(StreamEvent::TurnDone(ev)) if ev.turn_id == target_turn_id => {
                if in_reasoning {
                    eprintln!();
                }
                println!();
                if ev.status != "ok" {
                    let code = ev.error_code.as_deref().unwrap_or("E_INTERNAL");
                    let msg = ev.message.as_deref().unwrap_or(&ev.status);
                    return Err(format!("{code}: {msg}"));
                }
                return Ok(());
            }
            Some(StreamEvent::PermissionsPrompt(p)) => {
                if in_reasoning {
                    eprintln!();
                    in_reasoning = false;
                }
                let decision = permission_decision(yolo, &p.tool, &p.subject);
                client.reply_permission(p.permission_id, decision)?;
            }
            _ => {}
        }
    }
}

fn cmd_models(sock: &Path) -> Result<(), String> {
    let mut client =
        Client::connect(sock).map_err(|e| format!("connect {}: {e}", sock.display()))?;
    let res: ModelListRes = client.call("model.list", "{}")?;
    for m in &res.models {
        println!(
            "{}\tctx={}\tmax_out={}\treasoning={}",
            m.id, m.context_window, m.max_output, m.supports_reasoning,
        );
    }
    Ok(())
}

fn cmd_sessions(sock: &Path, args: &[String]) -> Result<(), String> {
    let mut client =
        Client::connect(sock).map_err(|e| format!("connect {}: {e}", sock.display()))?;
    match args.first().map(String::as_str) {
        None | Some("list") => {
            let res: SessionListRes = client.call("session.list", "{}")?;
            for s in &res.sessions {
                println!(
                    "{}\tid={}\tmodel={}\teffort={}\twal={}B\tactive={}\tqueue={}",
                    s.name, s.session_id, s.model, s.effort, s.wal_bytes, s.active, s.queue_len,
                );
            }
        }
        Some("rm") => {
            let name = args
                .get(1)
                .ok_or_else(|| "usage: sessions rm <name>".to_string())?;
            let res: SessionRemovedRes = client.call(
                "session.remove",
                &format!("{{\"name\":{}}}", json_quote(name)),
            )?;
            println!("removed={} name={}", res.removed, res.name);
        }
        Some("rename") => {
            let old = args
                .get(1)
                .ok_or_else(|| "usage: sessions rename <old> <new>".to_string())?;
            let new = args
                .get(2)
                .ok_or_else(|| "usage: sessions rename <old> <new>".to_string())?;
            let res: SessionRenamedRes = client.call(
                "session.rename",
                &format!(
                    "{{\"name\":{},\"new_name\":{}}}",
                    json_quote(old),
                    json_quote(new)
                ),
            )?;
            println!("session_id={} name={}", res.session_id, res.name);
        }
        Some(op @ ("compact" | "undo" | "clear")) => {
            let name = args.get(1).map(String::as_str).unwrap_or("default");
            let method = format!("session.{op}");
            let res: SessionWalRes =
                client.call(&method, &format!("{{\"name\":{}}}", json_quote(name)))?;
            println!(
                "session_id={} wal_bytes={} ok={}",
                res.session_id,
                res.wal_bytes,
                res.compacted
                    .or(res.undone)
                    .or(res.cleared)
                    .unwrap_or(false)
            );
        }
        Some(other) => return Err(format!("unknown sessions subcommand {other:?}")),
    }
    Ok(())
}

fn cmd_health(sock: &Path) -> Result<(), String> {
    let mut client =
        Client::connect(sock).map_err(|e| format!("connect {}: {e}", sock.display()))?;
    let res: HealthRes = client.call("health", "{}")?;
    println!("{}", serde_json::to_string_pretty(&res).unwrap_or_default());
    Ok(())
}

fn binary_in_path(name: &str) -> bool {
    let Ok(path_var) = std::env::var("PATH") else {
        return false;
    };
    for dir in path_var.split(':') {
        if dir.is_empty() {
            continue;
        }
        let cand = Path::new(dir).join(name);
        if cand.is_file() {
            return true;
        }
    }
    false
}

fn cmd_doctor(sock: &Path) -> Result<(), String> {
    let mut client =
        Client::connect(sock).map_err(|e| format!("connect {}: {e}", sock.display()))?;
    let h: HealthRes = client.call("health", "{}")?;
    println!("socket: {}", sock.display());
    println!("proto: {}", h.proto);
    println!("daemon_version: {}", h.daemon_version);
    println!("uptime_ms: {}", h.uptime_ms);
    println!("landlock_abi: {}", h.landlock_abi);
    println!("cgroup_kill: {}", h.cgroup_kill);
    println!("yolo: {}", h.yolo);
    println!("sessions_active: {}", h.sessions_active);
    println!("sessions_idle: {}", h.sessions_idle);
    println!("wal_bytes: {}", h.wal_bytes);
    println!("rss_kb: {}", h.rss_kb);
    println!("pss_kb: {}", h.pss_kb);
    println!("uss_kb: {}", h.uss_kb);
    println!(
        "media_tools: pdftotext={} ffmpeg={} grim={}",
        binary_in_path("pdftotext"),
        binary_in_path("ffmpeg"),
        binary_in_path("grim"),
    );
    Ok(())
}

fn pwritev_all(f: &File, blob: &[u8], offset: u64) -> io::Result<()> {
    let mut written = 0usize;
    while written < blob.len() {
        let iov = libc::iovec {
            // SAFETY: `blob` stays valid across `pwritev`; `written < blob.len()`.
            iov_base: unsafe { blob.as_ptr().add(written) } as *mut libc::c_void,
            iov_len: blob.len() - written,
        };
        let off = libc::off_t::try_from(offset)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "offset overflow"))?
            + written as libc::off_t;
        // SAFETY: open writable file descriptor and valid iovec.
        let n = unsafe { libc::pwritev(f.as_raw_fd(), &iov, 1, off) };
        if n < 0 {
            let e = io::Error::last_os_error();
            if e.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(e);
        }
        if n == 0 {
            return Err(io::Error::new(io::ErrorKind::WriteZero, "pwritev zero"));
        }
        written += n as usize;
    }
    Ok(())
}

fn fdatasync_file(f: &File) -> io::Result<()> {
    loop {
        // SAFETY: valid open file descriptor.
        if unsafe { libc::fdatasync(f.as_raw_fd()) } == 0 {
            return Ok(());
        }
        let e = io::Error::last_os_error();
        if e.kind() != io::ErrorKind::Interrupted {
            return Err(e);
        }
    }
}

/// Atomically migrates one Clarkode `events.jsonl` into `dst_dir/events.wal` (`tmp -> fdatasync -> rename -> fsync(dir)`).
pub fn migrate_jsonl_to_wal(
    src_jsonl: &Path,
    dst_dir: &Path,
    session_id: u64,
) -> Result<usize, String> {
    fs::create_dir_all(dst_dir).map_err(|e| e.to_string())?;
    let f =
        File::open(src_jsonl).map_err(|e| format!("cannot open {}: {e}", src_jsonl.display()))?;
    let mut reader = BufReader::new(f);
    let tmp = dst_dir.join(WAL_MIGRATING_TMP);
    let dst = dst_dir.join(WAL_FILE);
    let _ = fs::remove_file(&tmp);

    let mut count = 0usize;
    {
        let out = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&tmp)
            .map_err(|e| e.to_string())?;
        let mut offset = 0u64;
        let mut lsn = 1u64;
        let mut line = Vec::new();
        loop {
            line.clear();
            let n = (&mut reader)
                .take(MAX_HISTORY_BYTES + 1)
                .read_until(b'\n', &mut line)
                .map_err(|e| e.to_string())?;
            if n == 0 {
                break;
            }
            if line.len() as u64 > MAX_HISTORY_BYTES {
                let _ = fs::remove_file(&tmp);
                return Err("jsonl line exceeds MAX_HISTORY_BYTES".into());
            }
            // Drop torn trailing line lacking `\n` cleanly.
            if line.last() != Some(&b'\n') {
                break;
            }
            line.pop();
            if line.last() == Some(&b'\r') {
                line.pop();
            }
            if line.is_empty() {
                continue;
            }
            let header = WalRecordHeader::signed(RecordKind::Msg, 0, lsn, session_id, &line);
            let mut head = [0u8; HEADER_LEN];
            header.encode_into(&mut head);
            let mut record = vec![0u8; HEADER_LEN + line.len()];
            record[..HEADER_LEN].copy_from_slice(&head);
            record[HEADER_LEN..].copy_from_slice(&line);
            if let Err(e) = pwritev_all(&out, &record, offset) {
                let _ = fs::remove_file(&tmp);
                return Err(e.to_string());
            }
            offset += record.len() as u64;
            lsn += 1;
            count += 1;
        }
        if let Err(e) = fdatasync_file(&out) {
            let _ = fs::remove_file(&tmp);
            return Err(e.to_string());
        }
    }
    fs::rename(&tmp, &dst).map_err(|e| e.to_string())?;
    if let Ok(d) = File::open(dst_dir) {
        let _ = d.sync_all();
    }
    Ok(count)
}

fn cmd_migrate(args: &[String]) -> Result<(), String> {
    let mut from_root = clarkode_state_root();
    let mut to_root = mcode_state_root();
    let mut i = 0usize;
    while i < args.len() {
        match args[i].as_str() {
            "--from" => {
                i += 1;
                from_root = PathBuf::from(args.get(i).ok_or("--from requires path")?);
            }
            "--to" => {
                i += 1;
                to_root = PathBuf::from(args.get(i).ok_or("--to requires path")?);
            }
            other => return Err(format!("unknown migrate flag {other:?}")),
        }
        i += 1;
    }

    let src_sessions = from_root.join("sessions");
    let rd = fs::read_dir(&src_sessions)
        .map_err(|e| format!("cannot read {}: {e}", src_sessions.display()))?;
    let mut migrated = 0usize;
    let mut sid = 1u64;
    for entry in rd.flatten() {
        if !entry.file_type().map(|t| t.is_dir()).unwrap_or(false) {
            continue;
        }
        let name = entry.file_name();
        let src_jsonl = entry.path().join(LEGACY_JSONL_FILE);
        if !src_jsonl.is_file() {
            continue;
        }
        let dst_dir = to_root.join("sessions").join(&name);
        let n = migrate_jsonl_to_wal(&src_jsonl, &dst_dir, sid)?;
        println!(
            "migrated {}: {n} records -> {}",
            name.to_string_lossy(),
            dst_dir.join(WAL_FILE).display()
        );
        migrated += 1;
        sid += 1;
    }
    println!("total_sessions_migrated={migrated}");
    Ok(())
}

fn run() -> Result<(), String> {
    let raw_args: Vec<String> = std::env::args().skip(1).collect();
    let mut sock = default_sock_path();
    let mut rest: Vec<String> = Vec::new();
    let mut i = 0usize;
    while i < raw_args.len() {
        if raw_args[i] == "--sock" {
            i += 1;
            sock = PathBuf::from(raw_args.get(i).ok_or("--sock requires path")?);
        } else {
            rest.extend_from_slice(&raw_args[i..]);
            break;
        }
        i += 1;
    }
    match rest.first().map(String::as_str) {
        Some("ask") => cmd_ask(&sock, &rest[1..]),
        Some("models") => cmd_models(&sock),
        Some("sessions") => cmd_sessions(&sock, &rest[1..]),
        Some("health") => cmd_health(&sock),
        Some("doctor") => cmd_doctor(&sock),
        Some("migrate") => cmd_migrate(&rest[1..]),
        Some("--help" | "-h") | None => {
            println!("Usage: mcode-cli [--sock PATH] <ask|models|sessions|health|doctor|migrate>");
            Ok(())
        }
        Some(other) => Err(format!("unknown subcommand {other:?}")),
    }
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("mcode-cli: {e}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn permission_prompt_parses_and_answer_maps_fail_closed() {
        let ev: StreamEvent = serde_json::from_str(
            r#"{"method":"permissions.prompt","params":{"permission_id":7,"session_id":1,"tool":"bash","subject":"ls","expires_at_ms":99}}"#,
        )
        .unwrap();
        match ev {
            StreamEvent::PermissionsPrompt(p) => {
                assert_eq!(p.permission_id, 7);
                assert_eq!(p.tool, "bash");
                assert_eq!(p.subject, "ls");
            }
            _ => panic!("expected permissions.prompt"),
        }
        assert_eq!(parse_permission_answer(" y\n"), "allow_once");
        assert_eq!(parse_permission_answer("s"), "allow_session");
        assert_eq!(parse_permission_answer(""), "deny");
        assert_eq!(parse_permission_answer("nope"), "deny");
    }

    #[test]
    fn migrate_jsonl_streams_atomically_and_drops_torn_tail() {
        let base = std::env::temp_dir().join(format!("mcode-cli-mig-{}", std::process::id()));
        let _ = fs::remove_dir_all(&base);
        let src_dir = base.join("src");
        let dst_dir = base.join("dst");
        fs::create_dir_all(&src_dir).unwrap();
        let src = src_dir.join(LEGACY_JSONL_FILE);
        let l1 = br#"{"seq":1,"role":"user","content":"uno"}"#;
        let l2 = br#"{"seq":2,"role":"assistant","content":"dos"}"#;
        let mut raw = Vec::new();
        raw.extend_from_slice(l1);
        raw.push(b'\n');
        raw.extend_from_slice(l2);
        raw.push(b'\n');
        raw.extend_from_slice(br#"{"seq":3,"role":"user","cont"#);
        fs::write(&src, &raw).unwrap();

        let count = migrate_jsonl_to_wal(&src, &dst_dir, 42).unwrap();
        assert_eq!(count, 2);
        assert!(!dst_dir.join(WAL_MIGRATING_TMP).exists());
        let wal_bytes = fs::read(dst_dir.join(WAL_FILE)).unwrap();
        let h1 = WalRecordHeader::decode(&wal_bytes[..HEADER_LEN]).unwrap();
        assert_eq!(h1.lsn, 1);
        assert_eq!(h1.session_id, 42);
        assert_eq!(&wal_bytes[HEADER_LEN..HEADER_LEN + l1.len()], l1);
        assert!(h1.valid(&wal_bytes[HEADER_LEN..HEADER_LEN + h1.payload_len as usize]));
        let off2 = HEADER_LEN + l1.len();
        let h2 = WalRecordHeader::decode(&wal_bytes[off2..off2 + HEADER_LEN]).unwrap();
        assert_eq!(h2.lsn, 2);
        assert_eq!(&wal_bytes[off2 + HEADER_LEN..], l2);

        let _ = fs::remove_dir_all(&base);
    }
}
