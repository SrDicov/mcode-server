//! Persistent session store backed by `SessionSlab<32>`, advisory `flock(.lock)`,
//! append-only WAL (`events.wal`), bounded turn queue (`MAX_QUEUE = 4`), and isolated `~/.mcode/` state.

use std::collections::VecDeque;
use std::fs::{self, File, OpenOptions};
use std::io;
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use mcode_core::mcd::{AuditEntryView, ErrorCode, SessionSummary, is_valid_session_name};
use mcode_core::slot::{SessionSlab, SessionState};
use mcode_core::wal::{RecordKind, WAL_FILE};
use mcode_core::{DEFAULT_WAL_MAX_BYTES, MAX_HISTORY_BYTES, Metrics, Role, Usage, turn_boundary};
use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};
use crate::wal_io::{WAL_MIGRATING_TMP, WalWriter, replay_wal};

pub const DEFAULT_BASE_URL: &str = "https://api.deepseek.com";
pub const DEFAULT_MODEL: &str = "deepseek-chat";
pub const REASONER_MODEL: &str = "deepseek-reasoner";
pub const DEFAULT_OFFICIAL_BASE_URL: &str = "https://api.deepseek.com";
pub const DEFAULT_OFFICIAL_MODELS: &str = "deepseek-flash,deepseek-v4-pro";
pub const DEFAULT_EFFORT: &str = "medium";
const MAX_SESSIONS: usize = 32;

/// Queued turn waiting on an active session (`0 B` `IoSlot` reserved while queued).
#[derive(Clone, Debug)]
pub struct QueuedTurn {
    pub turn_id: u64,
    pub prompt: String,
    pub media: Vec<MediaRef>,
}

/// Persisted attachment reference attached to a user transcript message.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct MediaRef {
    pub id: u64,
    pub mime: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub size: u64,
}

/// One assistant tool invocation persisted in the transcript.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ToolCallMsg {
    pub id: String,
    pub name: String,
    pub arguments: String,
}

/// Replayable transcript message. Reasoning traces are intentionally excluded so
/// subsequent turns preserve a byte-identical prefix.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TranscriptMsg {
    pub seq: u32,
    pub role: Role,
    pub content: String,
    pub media: Vec<MediaRef>,
    pub tool_calls: Vec<ToolCallMsg>,
    pub tool_call_id: Option<String>,
}

#[derive(Serialize, Deserialize)]
struct WalMsgPayload<'a> {
    seq: u32,
    role: &'a str,
    content: &'a str,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    media: Vec<MediaRef>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    tool_calls: Vec<ToolCallMsg>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tool_call_id: Option<&'a str>,
}

#[derive(Deserialize)]
struct WalMsgOwned {
    #[serde(default)]
    seq: u32,
    role: String,
    #[serde(default)]
    content: String,
    #[serde(default)]
    media: Vec<MediaRef>,
    #[serde(default)]
    tool_calls: Vec<ToolCallMsg>,
    #[serde(default)]
    tool_call_id: Option<String>,
}

#[derive(Serialize, Deserialize)]
struct WalModelPayload<'a> {
    model: &'a str,
    effort: &'a str,
    ts_ms: u64,
}

#[derive(Deserialize)]
struct WalModelOwned {
    model: String,
    #[serde(default)]
    effort: Option<String>,
}

#[derive(Serialize, Deserialize)]
struct WalTurnStartPayload {
    turn_id: u64,
    ts_ms: u64,
}

#[derive(Serialize, Deserialize)]
struct WalAuditPayload<'a> {
    ts_ms: u64,
    action: &'a str,
    detail: &'a str,
}

/// Static model capability descriptor.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct ModelSpec {
    pub id: &'static str,
    pub context_window: u32,
    pub max_output: u32,
    pub supports_reasoning: bool,
}

/// Built-in model catalog returned by `model.list`.
pub const BUILTIN_MODELS: [ModelSpec; 2] = [
    ModelSpec {
        id: DEFAULT_MODEL,
        context_window: 128_000,
        max_output: 8_192,
        supports_reasoning: false,
    },
    ModelSpec {
        id: REASONER_MODEL,
        context_window: 128_000,
        max_output: 65_536,
        supports_reasoning: true,
    },
];

#[must_use]
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Resolves the state root (`override_dir` > `MCODE_STATE_DIR` > `~/.mcode/`).
#[must_use]
pub fn state_root(override_dir: Option<&Path>) -> PathBuf {
    if let Some(p) = override_dir {
        return p.to_path_buf();
    }
    if let Ok(v) = std::env::var("MCODE_STATE_DIR")
        && !v.trim().is_empty()
    {
        return PathBuf::from(v.trim());
    }
    let home = std::env::var("HOME").unwrap_or_else(|_| "/tmp".to_string());
    PathBuf::from(home).join(".mcode")
}

/// Resolves configured WAL compaction ceiling (`MCODE_WAL_MAX_BYTES`, default `64 MiB`).
#[must_use]
pub fn configured_wal_max_bytes() -> u64 {
    std::env::var("MCODE_WAL_MAX_BYTES")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|&n| n >= 4096)
        .unwrap_or(DEFAULT_WAL_MAX_BYTES)
}

/// Resolves API key from env (`MCODE_API_KEY` > `DEEPSEEK_API_KEY` > `OPENAI_API_KEY`) or
/// `~/.mcode/auth` (`0600`).
pub fn resolve_api_key(state_dir: &Path) -> Result<Option<String>> {
    for var in ["MCODE_API_KEY", "DEEPSEEK_API_KEY", "OPENAI_API_KEY"] {
        if let Ok(v) = std::env::var(var) {
            let trimmed = v.trim();
            if !trimmed.is_empty() {
                return Ok(Some(trimmed.to_string()));
            }
        }
    }
    read_auth_file(&state_dir.join("auth"))
}

/// Resolves the optional official DeepSeek key from env (`MCODE_OFFICIAL_API_KEY`,
/// then `DEEPSEEK_API_KEY`), `~/.mcode/auth.deepseek`, or `~/.mcode/auth` when
/// its key differs from the relay key (`main_key`).
pub fn resolve_official_api_key(
    state_dir: &Path,
    main_key: Option<&str>,
) -> Result<Option<String>> {
    for var in ["MCODE_OFFICIAL_API_KEY", "DEEPSEEK_API_KEY"] {
        if let Ok(v) = std::env::var(var) {
            let trimmed = v.trim();
            if !trimmed.is_empty() {
                return Ok(Some(trimmed.to_string()));
            }
        }
    }
    if let Some(key) = read_auth_file(&state_dir.join("auth.deepseek"))? {
        return Ok(Some(key));
    }
    let auth_key = read_auth_file(&state_dir.join("auth"))?;
    Ok(auth_key.filter(|k| Some(k.as_str()) != main_key))
}

fn read_auth_file(auth_path: &Path) -> Result<Option<String>> {
    let Ok(meta) = fs::metadata(auth_path) else {
        return Ok(None);
    };
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = meta.permissions().mode();
        if mode & 0o077 != 0 {
            return Err(Error::Mcd(
                ErrorCode::PermissionDenied,
                format!(
                    "{} has group/other permissions ({mode:#o}); chmod 600 required",
                    auth_path.display()
                ),
            ));
        }
    }
    let raw = fs::read_to_string(auth_path)?;
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        if let Some((_, val)) = trimmed.split_once('=') {
            let k = val.trim();
            if !k.is_empty() {
                return Ok(Some(k.to_string()));
            }
        } else {
            return Ok(Some(trimmed.to_string()));
        }
    }
    Ok(None)
}

/// Resolves the advertised model catalog (`MCODE_MODELS` CSV overrides the built-in list).
#[must_use]
pub fn model_catalog(
    env_models: Option<&str>,
    default_model: &str,
) -> Vec<(String, u32, u32, bool)> {
    let mut out: Vec<(String, u32, u32, bool)> = match env_models.map(str::trim) {
        Some(list) if !list.is_empty() => list
            .split(',')
            .map(str::trim)
            .filter(|id| is_valid_model_id(id))
            .fold(Vec::new(), |mut acc, id| {
                if !acc.iter().any(|(known, ..)| known == id) {
                    let spec = mcode_core::model_caps::model_spec(id);
                    let (context_window, max_output, supports_reasoning) = spec
                        .map(|s| (s.context_window, s.max_output, s.supports_reasoning))
                        .unwrap_or((128_000, 8_192, false));
                    acc.push((
                        id.to_string(),
                        context_window,
                        max_output,
                        supports_reasoning,
                    ));
                }
                acc
            }),
        _ => Vec::new(),
    };
    if out.is_empty() {
        out = BUILTIN_MODELS
            .iter()
            .map(|m| {
                (
                    m.id.to_string(),
                    m.context_window,
                    m.max_output,
                    m.supports_reasoning,
                )
            })
            .collect();
    }
    if let Some(pos) = out.iter().position(|(id, ..)| id == default_model) {
        out.rotate_left(pos);
    }
    out
}

/// Validates a model identifier (`1..=128` printable non-space ASCII).
#[must_use]
pub fn is_valid_model_id(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 128
        && s.bytes()
            .all(|b| b.is_ascii_graphic() && !matches!(b, b'\\' | b'"'))
}

/// Validates effort level (`low` | `medium` | `high`).
#[must_use]
pub fn is_valid_effort(s: &str) -> bool {
    matches!(s, "low" | "medium" | "high")
}

fn lock_session_dir(dir: &Path) -> Result<File> {
    fs::create_dir_all(dir)?;
    let lock_path = dir.join(".lock");
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&lock_path)?;
    // SAFETY: `file` is an open lock file descriptor valid for the syscall.
    let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if rc != 0 {
        let err = io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::EWOULDBLOCK) {
            return Err(Error::Mcd(
                ErrorCode::Busy,
                format!(
                    "session directory {} is locked by another process",
                    dir.display()
                ),
            ));
        }
        return Err(err.into());
    }
    Ok(file)
}

pub fn fsync_dir(dir: &Path) -> io::Result<()> {
    let f = File::open(dir)?;
    loop {
        // SAFETY: `f` is an open directory descriptor valid across the call.
        if unsafe { libc::fsync(f.as_raw_fd()) } == 0 {
            return Ok(());
        }
        let e = io::Error::last_os_error();
        if e.kind() != io::ErrorKind::Interrupted {
            return Err(e);
        }
    }
}

/// One open session pinned by `.lock` and backed by `events.wal` + `SessionSlab` slot.
pub struct ActiveSession {
    pub session_id: u64,
    pub slot_idx: u32,
    pub generation: u32,
    pub name: String,
    pub dir: PathBuf,
    _lock: File,
    pub writer: WalWriter,
    pub model: String,
    pub effort: String,
    pub messages: Vec<TranscriptMsg>,
    pub next_seq: u32,
    pub metrics: Metrics,
    pub active_turn_id: Option<u64>,
    pub queue: VecDeque<QueuedTurn>,
}

impl ActiveSession {
    /// Summarizes current session metadata for `session.open` / `session.list`.
    #[must_use]
    pub fn summary(&self) -> SessionSummary<'_> {
        SessionSummary {
            session_id: self.session_id,
            name: &self.name,
            model: &self.model,
            effort: &self.effort,
            wal_bytes: self.writer.committed_len(),
            active: self.active_turn_id.is_some(),
            queue_len: self.queue.len() as u32,
        }
    }

    /// Replays persisted transcript + model metadata from `events.wal`.
    fn hydrate_from_wal(
        dir: &Path,
        default_model: &str,
        default_effort: &str,
    ) -> Result<(Vec<TranscriptMsg>, String, String, u32)> {
        let _ = fs::remove_file(dir.join(WAL_MIGRATING_TMP));
        let wal_path = dir.join(WAL_FILE);
        let replay = replay_wal(&wal_path)?;
        let mut msgs = Vec::new();
        let mut model = default_model.to_string();
        let mut effort = default_effort.to_string();
        let mut max_seq = 0u32;

        for rec in replay.records {
            match RecordKind::from_u8(rec.header.kind) {
                Some(RecordKind::Msg) => {
                    if let Ok(m) = serde_json::from_slice::<WalMsgOwned>(&rec.payload)
                        && let Some(role) = Role::parse(&m.role)
                    {
                        let seq = if m.seq == 0 { max_seq + 1 } else { m.seq };
                        max_seq = max_seq.max(seq);
                        msgs.push(TranscriptMsg {
                            seq,
                            role,
                            content: m.content,
                            media: m.media,
                            tool_calls: m.tool_calls,
                            tool_call_id: m.tool_call_id,
                        });
                    }
                }
                Some(RecordKind::ModelSet) => {
                    if let Ok(ms) = serde_json::from_slice::<WalModelOwned>(&rec.payload) {
                        if is_valid_model_id(&ms.model) {
                            model = ms.model;
                        }
                        if let Some(eff) = ms.effort
                            && is_valid_effort(&eff)
                        {
                            effort = eff;
                        }
                    }
                }
                Some(
                    RecordKind::TurnStart
                    | RecordKind::LlmDelta
                    | RecordKind::ToolIntent
                    | RecordKind::ToolResult
                    | RecordKind::Audit,
                )
                | None => {}
            }
        }
        Ok((msgs, model, effort, max_seq + 1))
    }

    /// Rewrites `events.wal` atomically with `messages` and current `model`/`effort`.
    fn rewrite_wal_atomic(&mut self, keep_msgs: Vec<TranscriptMsg>) -> Result<()> {
        let tmp = self.dir.join(WAL_MIGRATING_TMP);
        let dst = self.dir.join(WAL_FILE);
        let _ = fs::remove_file(&tmp);
        {
            let mut w = WalWriter::open(&tmp)?;
            let model_json = serde_json::to_vec(&WalModelPayload {
                model: &self.model,
                effort: &self.effort,
                ts_ms: now_ms(),
            })?;
            w.append(RecordKind::ModelSet, self.session_id, &model_json)?;
            let mut blobs = Vec::with_capacity(keep_msgs.len());
            for m in &keep_msgs {
                blobs.push(serde_json::to_vec(&WalMsgPayload {
                    seq: m.seq,
                    role: m.role.as_str(),
                    content: &m.content,
                    media: m.media.clone(),
                    tool_calls: m.tool_calls.clone(),
                    tool_call_id: m.tool_call_id.as_deref(),
                })?);
            }
            let refs: Vec<(RecordKind, u64, &[u8])> = blobs
                .iter()
                .map(|b| (RecordKind::Msg, self.session_id, b.as_slice()))
                .collect();
            w.append_batch(&refs)?;
            w.sync()?;
        }
        fs::rename(&tmp, &dst)?;
        fsync_dir(&self.dir)?;
        self.writer.restart(&dst)?;
        self.messages = keep_msgs;
        Ok(())
    }

    /// Records `TurnStart` and the user prompt atomically to WAL, compacting if over ceiling.
    pub fn begin_user_turn(
        &mut self,
        turn_id: u64,
        prompt: &str,
        media: &[MediaRef],
        wal_max_bytes: u64,
    ) -> Result<u32> {
        let seq = self.next_seq;
        let ts_ms = now_ms();
        let turn_json = serde_json::to_vec(&WalTurnStartPayload { turn_id, ts_ms })?;
        let msg_json = serde_json::to_vec(&WalMsgPayload {
            seq,
            role: Role::User.as_str(),
            content: prompt,
            media: media.to_vec(),
            tool_calls: Vec::new(),
            tool_call_id: None,
        })?;
        self.writer.append_batch(&[
            (RecordKind::TurnStart, self.session_id, &turn_json),
            (RecordKind::Msg, self.session_id, &msg_json),
        ])?;
        self.next_seq = seq.saturating_add(1);
        self.messages.push(TranscriptMsg {
            seq,
            role: Role::User,
            content: prompt.to_string(),
            media: media.to_vec(),
            tool_calls: Vec::new(),
            tool_call_id: None,
        });
        self.active_turn_id = Some(turn_id);
        self.maybe_auto_compact(wal_max_bytes)?;
        Ok(seq)
    }

    /// Commits final assistant text (`reasoning_content` dropped) and updates session metrics.
    pub fn commit_assistant_turn(
        &mut self,
        content: String,
        usage: &Usage,
        elapsed_ms: u64,
        wal_max_bytes: u64,
    ) -> Result<u32> {
        let seq = self.next_seq;
        let msg_json = serde_json::to_vec(&WalMsgPayload {
            seq,
            role: Role::Assistant.as_str(),
            content: &content,
            media: Vec::new(),
            tool_calls: Vec::new(),
            tool_call_id: None,
        })?;
        self.writer
            .append(RecordKind::Msg, self.session_id, &msg_json)?;
        self.next_seq = seq.saturating_add(1);
        self.messages.push(TranscriptMsg {
            seq,
            role: Role::Assistant,
            content,
            media: Vec::new(),
            tool_calls: Vec::new(),
            tool_call_id: None,
        });
        self.metrics.context_tokens = usage.prompt_tokens.saturating_add(usage.completion_tokens);
        self.metrics.in_tokens = self
            .metrics
            .in_tokens
            .saturating_add(u64::from(usage.prompt_tokens));
        self.metrics.out_tokens = self
            .metrics
            .out_tokens
            .saturating_add(u64::from(usage.completion_tokens));
        self.metrics.cache_hit = self
            .metrics
            .cache_hit
            .saturating_add(u64::from(usage.cache_hit));
        self.metrics.cache_miss = self
            .metrics
            .cache_miss
            .saturating_add(u64::from(usage.cache_miss));
        if elapsed_ms > 0 && usage.completion_tokens > 0 {
            self.metrics.speed_tps =
                (f64::from(usage.completion_tokens) * 1000.0) / (elapsed_ms as f64);
        }
        self.metrics.cost_usd += estimate_cost_usd(&self.model, usage);
        self.active_turn_id = None;
        self.maybe_auto_compact(wal_max_bytes)?;
        Ok(seq)
    }

    /// Persists an assistant message that requested tool calls.
    pub fn commit_assistant_tool_calls(
        &mut self,
        content: String,
        tool_calls: Vec<ToolCallMsg>,
        wal_max_bytes: u64,
    ) -> Result<u32> {
        let seq = self.next_seq;
        let msg_json = serde_json::to_vec(&WalMsgPayload {
            seq,
            role: Role::Assistant.as_str(),
            content: &content,
            media: Vec::new(),
            tool_calls: tool_calls.clone(),
            tool_call_id: None,
        })?;
        self.writer
            .append(RecordKind::Msg, self.session_id, &msg_json)?;
        self.next_seq = seq.saturating_add(1);
        self.messages.push(TranscriptMsg {
            seq,
            role: Role::Assistant,
            content,
            media: Vec::new(),
            tool_calls,
            tool_call_id: None,
        });
        self.maybe_auto_compact(wal_max_bytes)?;
        Ok(seq)
    }

    /// Persists a tool result message keyed by its `tool_call_id`.
    pub fn commit_tool_result(
        &mut self,
        tool_call_id: String,
        content: String,
        wal_max_bytes: u64,
    ) -> Result<u32> {
        let seq = self.next_seq;
        let msg_json = serde_json::to_vec(&WalMsgPayload {
            seq,
            role: Role::Tool.as_str(),
            content: &content,
            media: Vec::new(),
            tool_calls: Vec::new(),
            tool_call_id: Some(&tool_call_id),
        })?;
        self.writer
            .append(RecordKind::Msg, self.session_id, &msg_json)?;
        self.next_seq = seq.saturating_add(1);
        self.messages.push(TranscriptMsg {
            seq,
            role: Role::Tool,
            content,
            media: Vec::new(),
            tool_calls: Vec::new(),
            tool_call_id: Some(tool_call_id),
        });
        self.maybe_auto_compact(wal_max_bytes)?;
        Ok(seq)
    }

    /// Persists model selection via `RecordKind::ModelSet`.
    pub fn set_model(&mut self, model: &str, wal_max_bytes: u64) -> Result<()> {
        if !is_valid_model_id(model) {
            return Err(Error::Mcd(
                ErrorCode::BadRequest,
                "invalid model identifier".to_string(),
            ));
        }
        let payload = serde_json::to_vec(&WalModelPayload {
            model,
            effort: &self.effort,
            ts_ms: now_ms(),
        })?;
        self.writer
            .append(RecordKind::ModelSet, self.session_id, &payload)?;
        self.model = model.to_string();
        self.maybe_auto_compact(wal_max_bytes)
    }

    /// Persists reasoning effort via `RecordKind::ModelSet`.
    pub fn set_effort(&mut self, effort: &str, wal_max_bytes: u64) -> Result<()> {
        if !is_valid_effort(effort) {
            return Err(Error::Mcd(
                ErrorCode::BadRequest,
                "effort must be one of: low, medium, high".to_string(),
            ));
        }
        let payload = serde_json::to_vec(&WalModelPayload {
            model: &self.model,
            effort,
            ts_ms: now_ms(),
        })?;
        self.writer
            .append(RecordKind::ModelSet, self.session_id, &payload)?;
        self.effort = effort.to_string();
        self.maybe_auto_compact(wal_max_bytes)
    }

    /// Appends a fail-closed audit record to `events.wal`.
    pub fn record_audit(&mut self, action: &str, detail: &str) -> Result<u64> {
        let payload = serde_json::to_vec(&WalAuditPayload {
            ts_ms: now_ms(),
            action,
            detail,
        })?;
        self.writer
            .append(RecordKind::Audit, self.session_id, &payload)
    }

    /// Automatic WAL compaction trigger once `writer.committed_len() > wal_max_bytes`.
    pub fn maybe_auto_compact(&mut self, wal_max_bytes: u64) -> Result<()> {
        if self.writer.committed_len() <= wal_max_bytes {
            return Ok(());
        }
        let _ = self.compact(false)?;
        if self.writer.committed_len() > wal_max_bytes {
            let _ = self.compact(true)?;
        }
        Ok(())
    }

    /// Compacts WAL down to the active turn boundary (or all current messages on explicit call),
    /// pruning older turns until total payload fits under `MAX_HISTORY_BYTES`.
    pub fn compact(&mut self, drop_before_last_turn: bool) -> Result<bool> {
        let mut kept = if drop_before_last_turn {
            if let Some(boundary_seq) = turn_boundary(&self.messages, |m| m.role, |m| m.seq) {
                self.messages
                    .iter()
                    .filter(|m| m.seq >= boundary_seq)
                    .cloned()
                    .collect()
            } else {
                Vec::new()
            }
        } else {
            self.messages.clone()
        };

        let total_bytes: u64 = kept.iter().map(|m| m.content.len() as u64).sum();
        if total_bytes > MAX_HISTORY_BYTES / 2
            && let Some(boundary_seq) = turn_boundary(&kept, |m| m.role, |m| m.seq)
        {
            kept.retain(|m| m.seq >= boundary_seq);
        }

        let prev_len = self.writer.committed_len();
        self.rewrite_wal_atomic(kept)?;
        Ok(self.writer.committed_len() != prev_len || drop_before_last_turn)
    }

    /// Removes the last user turn and any subsequent assistant messages from WAL.
    pub fn undo_last_turn(&mut self) -> Result<bool> {
        let Some(boundary_seq) = turn_boundary(&self.messages, |m| m.role, |m| m.seq) else {
            return Ok(false);
        };
        let mut kept = self.messages.clone();
        kept.retain(|m| m.seq < boundary_seq);
        self.rewrite_wal_atomic(kept)?;
        Ok(true)
    }

    /// Clears all transcript messages while preserving model and effort settings.
    pub fn clear(&mut self) -> Result<()> {
        self.rewrite_wal_atomic(Vec::new())
    }

    /// Reads WAL records after `since_lsn` (`limit` capped upstream) for `audit.tail`.
    pub fn audit_tail(&self, since_lsn: u64, limit: usize) -> Result<Vec<(u64, u64, u8, String)>> {
        let replay = replay_wal(&self.dir.join(WAL_FILE))?;
        let mut out = Vec::new();
        for rec in replay.records {
            if rec.header.lsn <= since_lsn {
                continue;
            }
            let detail = String::from_utf8_lossy(&rec.payload).into_owned();
            out.push((rec.header.lsn, 0, rec.header.kind, detail));
            if out.len() >= limit {
                break;
            }
        }
        Ok(out)
    }
}

fn estimate_cost_usd(model: &str, u: &Usage) -> f64 {
    let (in_hit_per_m, in_miss_per_m, out_per_m) = match model {
        REASONER_MODEL => (0.07, 0.55, 2.19),
        DEFAULT_MODEL => (0.07, 0.27, 1.10),
        _ => return 0.0,
    };
    (f64::from(u.cache_hit) * in_hit_per_m
        + f64::from(u.cache_miss) * in_miss_per_m
        + f64::from(u.completion_tokens) * out_per_m)
        / 1_000_000.0
}

/// Manages open sessions (`SessionSlab<32>`) and persisted directories under `state_dir/sessions/`.
pub struct SessionManager {
    pub state_dir: PathBuf,
    pub slab: SessionSlab<MAX_SESSIONS>,
    pub sessions: Vec<ActiveSession>,
    pub wal_max_bytes: u64,
    pub default_model: String,
    pub default_effort: String,
    next_session_id: u64,
    next_turn_id: u64,
}

impl SessionManager {
    /// Creates a session manager rooted at `state_dir`. Does not touch `~/.clarkode/`.
    pub fn new(state_dir: PathBuf, default_model: String, default_effort: String) -> Self {
        Self {
            state_dir,
            slab: SessionSlab::new(),
            sessions: Vec::new(),
            wal_max_bytes: configured_wal_max_bytes(),
            default_model,
            default_effort,
            next_session_id: 1,
            next_turn_id: 1,
        }
    }

    #[must_use]
    pub fn sessions_root(&self) -> PathBuf {
        self.state_dir.join("sessions")
    }

    #[must_use]
    pub fn next_turn_id(&mut self) -> u64 {
        let id = self.next_turn_id;
        self.next_turn_id = self.next_turn_id.saturating_add(1);
        id
    }

    /// Total committed WAL bytes across currently opened sessions.
    #[must_use]
    pub fn total_wal_bytes(&self) -> u64 {
        self.sessions.iter().map(|s| s.writer.committed_len()).sum()
    }

    /// Counts `(active, idle)` open sessions.
    #[must_use]
    pub fn counts(&self) -> (u32, u32) {
        let active = self
            .sessions
            .iter()
            .filter(|s| s.active_turn_id.is_some())
            .count() as u32;
        let idle = (self.sessions.len() as u32).saturating_sub(active);
        (active, idle)
    }

    /// Opens an existing session or creates it (`create_only = true` fails with `E_BUSY` if dir exists).
    pub fn open_or_create(&mut self, name: &str, create_only: bool) -> Result<usize> {
        if !is_valid_session_name(name) {
            return Err(Error::Mcd(
                ErrorCode::BadRequest,
                format!("invalid session name {name:?}"),
            ));
        }
        if let Some(pos) = self.sessions.iter().position(|s| s.name == name) {
            if create_only {
                return Err(Error::Mcd(
                    ErrorCode::Busy,
                    format!("session {name:?} already exists"),
                ));
            }
            return Ok(pos);
        }
        let dir = self.sessions_root().join(name);
        if create_only && dir.exists() {
            return Err(Error::Mcd(
                ErrorCode::Busy,
                format!("session {name:?} already exists"),
            ));
        }
        let lock = lock_session_dir(&dir)?;
        let (messages, model, effort, next_seq) =
            ActiveSession::hydrate_from_wal(&dir, &self.default_model, &self.default_effort)?;
        let writer = WalWriter::open(&dir.join(WAL_FILE))?;
        let slot_idx = self.slab.alloc().ok_or_else(|| {
            Error::Mcd(
                ErrorCode::Busy,
                "maximum concurrent open sessions reached".to_string(),
            )
        })?;
        let generation = self.slab.generation(slot_idx).unwrap_or(0);
        let session_id = self.next_session_id;
        self.next_session_id = self.next_session_id.saturating_add(1);
        let slot = &mut self.slab.slots[slot_idx as usize];
        slot.session_id = session_id;
        slot.wal_lsn = writer.next_lsn().saturating_sub(1);
        slot.state = SessionState::Idle;

        self.sessions.push(ActiveSession {
            session_id,
            slot_idx,
            generation,
            name: name.to_string(),
            dir,
            _lock: lock,
            writer,
            model,
            effort,
            messages,
            next_seq,
            metrics: Metrics::default(),
            active_turn_id: None,
            queue: VecDeque::new(),
        });
        Ok(self.sessions.len() - 1)
    }

    /// Resolves an open session by `session_id` or `name` (auto-opening named session on disk if closed).
    pub fn resolve_idx(&mut self, session_id: Option<u64>, name: Option<&str>) -> Result<usize> {
        if let Some(id) = session_id {
            return self
                .sessions
                .iter()
                .position(|s| s.session_id == id)
                .ok_or_else(|| {
                    Error::Mcd(ErrorCode::NotFound, format!("unknown session_id {id}"))
                });
        }
        let target = name.unwrap_or("default");
        self.open_or_create(target, false)
    }

    /// Lists both open sessions and closed sessions on disk under `sessions/`.
    pub fn list_names_on_disk(&self) -> Result<Vec<String>> {
        let root = self.sessions_root();
        let Ok(rd) = fs::read_dir(&root) else {
            return Ok(Vec::new());
        };
        let mut names = Vec::new();
        for entry in rd.flatten() {
            if let Ok(ft) = entry.file_type()
                && ft.is_dir()
                && let Some(n) = entry.file_name().to_str()
                && is_valid_session_name(n)
            {
                names.push(n.to_string());
            }
        }
        names.sort();
        Ok(names)
    }

    /// Removes a session from memory and deletes its directory on disk.
    pub fn remove(
        &mut self,
        session_id: Option<u64>,
        name: Option<&str>,
    ) -> Result<(bool, String)> {
        if let Some(id) = session_id {
            let Some(pos) = self.sessions.iter().position(|s| s.session_id == id) else {
                return Err(Error::Mcd(
                    ErrorCode::NotFound,
                    format!("unknown session_id {id}"),
                ));
            };
            if self.sessions[pos].active_turn_id.is_some() {
                return Err(Error::Mcd(
                    ErrorCode::Busy,
                    "cannot remove session with an active turn".to_string(),
                ));
            }
            let s = self.sessions.remove(pos);
            self.slab.free(s.slot_idx);
            let dir = s.dir.clone();
            let removed_name = s.name.clone();
            drop(s);
            let _ = fs::remove_dir_all(&dir);
            return Ok((true, removed_name));
        }

        let target = name.ok_or_else(|| {
            Error::Mcd(
                ErrorCode::BadRequest,
                "missing session name or session_id".into(),
            )
        })?;
        if !is_valid_session_name(target) {
            return Err(Error::Mcd(
                ErrorCode::BadRequest,
                format!("invalid session name {target:?}"),
            ));
        }
        if let Some(pos) = self.sessions.iter().position(|s| s.name == target) {
            if self.sessions[pos].active_turn_id.is_some() {
                return Err(Error::Mcd(
                    ErrorCode::Busy,
                    "cannot remove session with an active turn".to_string(),
                ));
            }
            let s = self.sessions.remove(pos);
            self.slab.free(s.slot_idx);
            let dir = s.dir.clone();
            drop(s);
            let _ = fs::remove_dir_all(&dir);
            return Ok((true, target.to_string()));
        }
        let dir = self.sessions_root().join(target);
        if !dir.exists() {
            return Ok((false, target.to_string()));
        }
        let _lock = lock_session_dir(&dir)?;
        fs::remove_dir_all(&dir)?;
        Ok((true, target.to_string()))
    }

    /// Renames a session directory and updates in-memory state + `WalWriter` path.
    pub fn rename(
        &mut self,
        session_id: Option<u64>,
        old_name: Option<&str>,
        new_name: &str,
    ) -> Result<usize> {
        if !is_valid_session_name(new_name) {
            return Err(Error::Mcd(
                ErrorCode::BadRequest,
                format!("invalid new_name {new_name:?}"),
            ));
        }
        let dst = self.sessions_root().join(new_name);
        if dst.exists() || self.sessions.iter().any(|s| s.name == new_name) {
            return Err(Error::Mcd(
                ErrorCode::Busy,
                format!("target session {new_name:?} already exists"),
            ));
        }
        let idx = self.resolve_idx(session_id, old_name)?;
        let old_dir = self.sessions[idx].dir.clone();
        fs::rename(&old_dir, &dst)?;
        fsync_dir(&self.sessions_root())?;
        self.sessions[idx].name = new_name.to_string();
        self.sessions[idx].dir = dst.clone();
        self.sessions[idx].writer.restart(&dst.join(WAL_FILE))?;
        Ok(idx)
    }

    /// Syncs WAL descriptors on all open sessions during graceful shutdown.
    pub fn sync_all(&self) {
        for s in &self.sessions {
            let _ = s.writer.sync();
        }
    }

    /// Helper converting audit tail slice into `AuditEntryView` items for serialization.
    pub fn collect_audit_views<'a>(rows: &'a [(u64, u64, u8, String)]) -> Vec<AuditEntryView<'a>> {
        rows.iter()
            .map(|(lsn, ts_ms, kind, detail)| AuditEntryView {
                lsn: *lsn,
                ts_ms: *ts_ms,
                kind: *kind,
                detail: detail.as_str(),
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_state_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "mcode_session_test_{tag}_{}_{}",
            std::process::id(),
            now_ms()
        ));
        let _ = fs::remove_dir_all(&dir);
        dir
    }

    #[test]
    fn catalog_env_overrides_builtins_and_pins_default_first() {
        let builtin = model_catalog(None, DEFAULT_MODEL);
        assert_eq!(builtin[0].0, DEFAULT_MODEL);
        assert_eq!(builtin.len(), BUILTIN_MODELS.len());

        let custom = model_catalog(Some(" alpha , beta , alpha ,, "), "beta");
        let ids: Vec<&str> = custom.iter().map(|(id, ..)| id.as_str()).collect();
        assert_eq!(ids, ["beta", "alpha"]);
        assert_eq!(custom[0].1, 128_000);
        assert!(model_catalog(Some(" , "), DEFAULT_MODEL)[0].0 == DEFAULT_MODEL);
    }

    #[test]
    fn official_key_falls_back_to_auth_file_only_when_distinct_from_relay_key() {
        if std::env::var_os("MCODE_OFFICIAL_API_KEY").is_some()
            || std::env::var_os("DEEPSEEK_API_KEY").is_some()
        {
            return;
        }
        use std::os::unix::fs::PermissionsExt;
        let root = temp_state_dir("official_key");
        fs::create_dir_all(&root).unwrap();
        let auth = root.join("auth");
        fs::write(&auth, "MCODE_API_KEY=sk-official\n").unwrap();
        fs::set_permissions(&auth, fs::Permissions::from_mode(0o600)).unwrap();
        assert_eq!(
            resolve_official_api_key(&root, Some("relay-key"))
                .unwrap()
                .as_deref(),
            Some("sk-official")
        );
        assert_eq!(
            resolve_official_api_key(&root, Some("sk-official")).unwrap(),
            None
        );
        fs::write(root.join("auth.deepseek"), "sk-override\n").unwrap();
        fs::set_permissions(
            root.join("auth.deepseek"),
            fs::Permissions::from_mode(0o600),
        )
        .unwrap();
        assert_eq!(
            resolve_official_api_key(&root, Some("sk-override"))
                .unwrap()
                .as_deref(),
            Some("sk-override")
        );
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn flock_rejects_second_lock_and_wal_persists_model_set() {
        let root = temp_state_dir("flock_model");
        let mut mgr = SessionManager::new(
            root.clone(),
            DEFAULT_MODEL.to_string(),
            DEFAULT_EFFORT.to_string(),
        );
        let idx = mgr.open_or_create("alpha", false).unwrap();
        let ses_dir = mgr.sessions[idx].dir.clone();
        // Contending flock fails closed with E_BUSY.
        let err = lock_session_dir(&ses_dir).unwrap_err();
        assert_eq!(err.code(), ErrorCode::Busy);

        mgr.sessions[idx]
            .set_model(REASONER_MODEL, mgr.wal_max_bytes)
            .unwrap();
        mgr.sessions[idx]
            .set_effort("high", mgr.wal_max_bytes)
            .unwrap();
        let turn_id = mgr.next_turn_id();
        mgr.sessions[idx]
            .begin_user_turn(turn_id, "hello", &[], mgr.wal_max_bytes)
            .unwrap();
        mgr.sessions[idx]
            .commit_assistant_turn(
                "world".to_string(),
                &Usage {
                    prompt_tokens: 10,
                    completion_tokens: 2,
                    ..Usage::default()
                },
                100,
                mgr.wal_max_bytes,
            )
            .unwrap();
        drop(mgr);

        // Reopen in fresh manager restores model, effort, and transcript.
        let mut mgr2 = SessionManager::new(
            root.clone(),
            DEFAULT_MODEL.to_string(),
            DEFAULT_EFFORT.to_string(),
        );
        let idx2 = mgr2.open_or_create("alpha", false).unwrap();
        assert_eq!(mgr2.sessions[idx2].model, REASONER_MODEL);
        assert_eq!(mgr2.sessions[idx2].effort, "high");
        assert_eq!(mgr2.sessions[idx2].messages.len(), 2);
        assert_eq!(mgr2.sessions[idx2].messages[1].content, "world");

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn auto_compaction_triggers_above_wal_ceiling_and_undo_works() {
        let root = temp_state_dir("compact_undo");
        let mut mgr = SessionManager::new(
            root.clone(),
            DEFAULT_MODEL.to_string(),
            DEFAULT_EFFORT.to_string(),
        );
        mgr.wal_max_bytes = 256;
        let idx = mgr.open_or_create("beta", false).unwrap();
        for i in 0..5 {
            let tid = mgr.next_turn_id();
            let prompt = format!("question {i} {}", "x".repeat(80));
            mgr.sessions[idx]
                .begin_user_turn(tid, &prompt, &[], mgr.wal_max_bytes)
                .unwrap();
            mgr.sessions[idx]
                .commit_assistant_turn("ok".to_string(), &Usage::default(), 10, mgr.wal_max_bytes)
                .unwrap();
        }
        // Only the latest turn remains after exceeding 256-byte cap.
        assert_eq!(mgr.sessions[idx].messages.len(), 2);
        assert!(mgr.sessions[idx].undo_last_turn().unwrap());
        assert!(mgr.sessions[idx].messages.is_empty());
        let _ = fs::remove_dir_all(&root);
    }
}
