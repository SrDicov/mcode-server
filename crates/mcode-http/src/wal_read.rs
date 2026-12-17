//! Read-only WAL history reader (`<state_dir>/sessions/<name>/events.wal`).
//!
//! Reads under `sessions/` only (never `<state_dir>/auth`) and invalidates cache
//! entries by `(ino, mtime_sec, mtime_nsec, size)` so atomic compaction swaps are
//! picked up cleanly on demand.

use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::{self, Read};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::Path;

use mcode_core::MAX_HISTORY_BYTES;
use mcode_core::mcd::is_valid_session_name;
use mcode_core::wal::{HEADER_LEN, MAGIC, RecordKind, VERSION, WAL_FILE, WalRecordHeader};
use serde::Deserialize;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WalToolCall {
    pub id: String,
    pub name: String,
    pub arguments: String,
    pub output: Option<String>,
    pub is_error: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WalRole {
    User,
    Assistant,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WalMedia {
    pub id: u64,
    pub mime: String,
    pub name: Option<String>,
    pub size: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WalMessage {
    pub seq: u32,
    pub role: WalRole,
    pub ts_ms: u64,
    pub content: String,
    pub reasoning: String,
    pub media: Vec<WalMedia>,
    pub tool_calls: Vec<WalToolCall>,
    pub model: String,
}

#[derive(Clone, Debug)]
pub struct CachedSessionWal {
    ino: u64,
    mtime_sec: i64,
    mtime_nsec: i64,
    size: u64,
    pub created_ms: u64,
    pub updated_ms: u64,
    pub model: String,
    pub effort: String,
    pub messages: Vec<WalMessage>,
}

#[derive(Default)]
pub struct WalCache {
    entries: HashMap<String, CachedSessionWal>,
}

#[derive(Deserialize)]
struct WalMsgOwned {
    #[serde(default)]
    seq: u32,
    role: String,
    #[serde(default)]
    content: String,
    #[serde(default)]
    media: Vec<WalMediaOwned>,
    #[serde(default)]
    tool_calls: Vec<WalToolCallOwned>,
    #[serde(default)]
    tool_call_id: Option<String>,
}

#[derive(Deserialize)]
struct WalMediaOwned {
    id: u64,
    mime: String,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    size: u64,
}

#[derive(Deserialize)]
struct WalToolCallOwned {
    id: String,
    name: String,
    arguments: String,
}

#[derive(Deserialize)]
struct WalModelOwned {
    model: String,
    #[serde(default)]
    effort: Option<String>,
    #[serde(default)]
    ts_ms: Option<u64>,
}

#[derive(Deserialize)]
struct WalTurnStartOwned {
    #[serde(default)]
    ts_ms: u64,
}

impl WalCache {
    pub fn load(
        &mut self,
        sessions_dir: &Path,
        session_name: &str,
        default_model: &str,
        default_effort: &str,
    ) -> CachedSessionWal {
        if !is_valid_session_name(session_name) {
            return empty_wal(default_model, default_effort);
        }
        let wal_path = sessions_dir.join(session_name).join(WAL_FILE);
        let Ok(md) = fs::symlink_metadata(&wal_path) else {
            self.entries.remove(session_name);
            return empty_wal(default_model, default_effort);
        };
        if !md.is_file() {
            self.entries.remove(session_name);
            return empty_wal(default_model, default_effort);
        }
        let stamp = (md.ino(), md.mtime(), md.mtime_nsec(), md.size());
        if let Some(cached) = self.entries.get(session_name)
            && (cached.ino, cached.mtime_sec, cached.mtime_nsec, cached.size) == stamp
        {
            return cached.clone();
        }
        let fresh = read_wal_file(&wal_path, default_model, default_effort)
            .unwrap_or_else(|| empty_wal(default_model, default_effort));
        self.entries.insert(session_name.to_string(), fresh.clone());
        fresh
    }

    pub fn invalidate(&mut self, session_name: &str) {
        self.entries.remove(session_name);
    }
}

fn empty_wal(default_model: &str, default_effort: &str) -> CachedSessionWal {
    CachedSessionWal {
        ino: 0,
        mtime_sec: 0,
        mtime_nsec: 0,
        size: 0,
        created_ms: 0,
        updated_ms: 0,
        model: default_model.to_string(),
        effort: default_effort.to_string(),
        messages: Vec::new(),
    }
}

fn read_wal_file(
    path: &Path,
    default_model: &str,
    default_effort: &str,
) -> Option<CachedSessionWal> {
    let mut f = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .ok()?;
    let md = f.metadata().ok()?;
    if !md.is_file() {
        return None;
    }

    let mut out = CachedSessionWal {
        ino: md.ino(),
        mtime_sec: md.mtime(),
        mtime_nsec: md.mtime_nsec(),
        size: md.size(),
        created_ms: md.mtime().max(0) as u64 * 1000,
        updated_ms: md.mtime().max(0) as u64 * 1000,
        model: default_model.to_string(),
        effort: default_effort.to_string(),
        messages: Vec::new(),
    };

    let mut current_ts_ms = out.created_ms;
    let mut first_ts_ms: Option<u64> = None;
    let mut max_ts_ms: Option<u64> = None;
    let mut next_seq = 1u32;

    loop {
        let mut head = [0u8; HEADER_LEN];
        match f.read_exact(&mut head) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => break,
            Err(_) => break,
        }
        let Some(header) = WalRecordHeader::decode(&head) else {
            break;
        };
        if header.magic != MAGIC || header.version != VERSION {
            break;
        }
        if header.payload_len as u64 > MAX_HISTORY_BYTES {
            break;
        }
        let mut payload = vec![0u8; header.payload_len as usize];
        if f.read_exact(&mut payload).is_err() {
            break;
        }
        if !header.valid(&payload) {
            break;
        }

        match RecordKind::from_u8(header.kind) {
            Some(RecordKind::TurnStart) => {
                if let Ok(ts) = serde_json::from_slice::<WalTurnStartOwned>(&payload)
                    && ts.ts_ms > 0
                {
                    current_ts_ms = ts.ts_ms;
                    if first_ts_ms.is_none() {
                        first_ts_ms = Some(ts.ts_ms);
                    }
                    max_ts_ms = Some(max_ts_ms.map_or(ts.ts_ms, |m| m.max(ts.ts_ms)));
                }
            }
            Some(RecordKind::ModelSet) => {
                if let Ok(ms) = serde_json::from_slice::<WalModelOwned>(&payload) {
                    if !ms.model.is_empty() {
                        out.model = ms.model;
                    }
                    if let Some(eff) = ms.effort
                        && !eff.is_empty()
                    {
                        out.effort = eff;
                    }
                    if let Some(ts_ms) = ms.ts_ms
                        && ts_ms > 0
                    {
                        current_ts_ms = ts_ms;
                        if first_ts_ms.is_none() {
                            first_ts_ms = Some(ts_ms);
                        }
                        max_ts_ms = Some(max_ts_ms.map_or(ts_ms, |m| m.max(ts_ms)));
                    }
                }
            }
            Some(RecordKind::Msg) => {
                if let Ok(msg) = serde_json::from_slice::<WalMsgOwned>(&payload) {
                    let seq = if msg.seq == 0 { next_seq } else { msg.seq };
                    next_seq = next_seq.max(seq) + 1;
                    match msg.role.as_str() {
                        "user" => {
                            let media = msg
                                .media
                                .into_iter()
                                .map(|m| WalMedia {
                                    id: m.id,
                                    mime: m.mime,
                                    name: m.name,
                                    size: m.size,
                                })
                                .collect();
                            out.messages.push(WalMessage {
                                seq,
                                role: WalRole::User,
                                ts_ms: current_ts_ms,
                                content: msg.content,
                                reasoning: String::new(),
                                media,
                                tool_calls: Vec::new(),
                                model: out.model.clone(),
                            });
                        }
                        "assistant" => {
                            let tool_calls = msg
                                .tool_calls
                                .into_iter()
                                .map(|tc| WalToolCall {
                                    id: tc.id,
                                    name: tc.name,
                                    arguments: tc.arguments,
                                    output: None,
                                    is_error: false,
                                })
                                .collect();
                            out.messages.push(WalMessage {
                                seq,
                                role: WalRole::Assistant,
                                ts_ms: current_ts_ms,
                                content: msg.content,
                                reasoning: String::new(),
                                media: Vec::new(),
                                tool_calls,
                                model: out.model.clone(),
                            });
                        }
                        "tool" => {
                            if let Some(cid) = msg.tool_call_id.as_deref()
                                && let Some(tc) = out
                                    .messages
                                    .iter_mut()
                                    .rev()
                                    .flat_map(|m| m.tool_calls.iter_mut())
                                    .find(|tc| tc.id == cid)
                            {
                                tc.is_error = msg.content.starts_with("error:");
                                tc.output = Some(msg.content);
                            }
                        }
                        _ => {}
                    }
                }
            }
            _ => {}
        }
    }

    if let Some(first) = first_ts_ms {
        out.created_ms = first;
    }
    if let Some(latest) = max_ts_ms {
        out.updated_ms = latest;
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn encode_record(kind: RecordKind, lsn: u64, payload: &[u8]) -> Vec<u8> {
        let header = WalRecordHeader::signed(kind, 0, lsn, 1, payload);
        let mut head = [0u8; HEADER_LEN];
        header.encode_into(&mut head);
        let mut out = head.to_vec();
        out.extend_from_slice(payload);
        out
    }

    #[test]
    fn wal_reader_decodes_messages_handles_torn_tail_and_compaction_inode_swap() {
        let now_ns = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let base = std::env::temp_dir().join(format!("mcode-http-wal-{now_ns}"));
        let sdir = base.join("demo");
        fs::create_dir_all(&sdir).unwrap();
        let wal = sdir.join(WAL_FILE);

        let mut raw = Vec::new();
        raw.extend_from_slice(&encode_record(
            RecordKind::ModelSet,
            1,
            br#"{"model":"deepseek-reasoner","effort":"high","ts_ms":1000}"#,
        ));
        raw.extend_from_slice(&encode_record(
            RecordKind::TurnStart,
            2,
            br#"{"turn_id":1,"ts_ms":2000}"#,
        ));
        raw.extend_from_slice(&encode_record(
            RecordKind::Msg,
            3,
            br#"{"seq":1,"role":"user","content":"hi"}"#,
        ));
        raw.extend_from_slice(&encode_record(
            RecordKind::Msg,
            4,
            br#"{"seq":2,"role":"assistant","content":"","tool_calls":[{"id":"call_1","name":"read_file","arguments":"{\"path\":\"a\"}"}]}"#,
        ));
        raw.extend_from_slice(&encode_record(
            RecordKind::Msg,
            5,
            br#"{"seq":3,"role":"tool","content":"contents","tool_call_id":"call_1"}"#,
        ));
        raw.extend_from_slice(&encode_record(
            RecordKind::Msg,
            6,
            br#"{"seq":4,"role":"assistant","content":"done"}"#,
        ));
        // Simulate torn tail
        raw.extend_from_slice(b"IFDWgarbage");
        fs::write(&wal, &raw).unwrap();

        let mut cache = WalCache::default();
        let loaded = cache.load(&base, "demo", "deepseek-chat", "medium");
        assert_eq!(loaded.model, "deepseek-reasoner");
        assert_eq!(loaded.effort, "high");
        assert_eq!(loaded.created_ms, 1000);
        assert_eq!(loaded.updated_ms, 2000);
        assert_eq!(loaded.messages.len(), 3);
        assert_eq!(loaded.messages[0].role, WalRole::User);
        assert_eq!(loaded.messages[1].tool_calls.len(), 1);
        assert_eq!(
            loaded.messages[1].tool_calls[0].output.as_deref(),
            Some("contents")
        );
        assert_eq!(loaded.messages[2].content, "done");

        // Simulate atomic compaction replacing inode
        let tmp = sdir.join("events.wal.tmp");
        let mut compacted = Vec::new();
        compacted.extend_from_slice(&encode_record(
            RecordKind::Msg,
            1,
            br#"{"seq":4,"role":"assistant","content":"compacted"}"#,
        ));
        {
            let mut f = fs::File::create(&tmp).unwrap();
            f.write_all(&compacted).unwrap();
            f.sync_all().unwrap();
        }
        fs::rename(&tmp, &wal).unwrap();

        let reloaded = cache.load(&base, "demo", "deepseek-chat", "medium");
        assert_eq!(reloaded.messages.len(), 1);
        assert_eq!(reloaded.messages[0].content, "compacted");

        let _ = fs::remove_dir_all(&base);
    }
}
