//! Typed OpenCode v1 & v2 DTOs and deterministic mapping to `mcd/1` names/IDs.

use std::collections::HashMap;
use std::path::Path;

use mcode_core::mcd::is_valid_session_name;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use crate::wal_read::{WalMessage, WalRole};

pub const PROJECT_ID: &str = "prj_mcode";
pub const DEFAULT_PROVIDER_ID: &str = "mcode";
pub const DEFAULT_AGENT_ID: &str = "build";

pub fn session_name_to_id(name: &str) -> String {
    format!("ses_{name}")
}

pub fn session_id_to_name(raw: &str) -> Option<&str> {
    let trimmed = raw.trim();
    let name = trimmed.strip_prefix("ses_").unwrap_or(trimmed);
    is_valid_session_name(name).then_some(name)
}

pub fn split_model_ref(model: &str) -> (&str, &str) {
    if let Some((provider, id)) = model.split_once('/')
        && !provider.is_empty()
        && !id.is_empty()
    {
        return (provider, id);
    }
    (DEFAULT_PROVIDER_ID, model)
}

/// Converts a free-form title into a valid `mcd/1` session name (`[A-Za-z0-9._-]`, 1..=64).
pub fn slugify_title(title: &str, suffix_seed: u64) -> String {
    let mut slug = String::new();
    let mut last_dash = false;
    for b in title.bytes() {
        let valid = b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-');
        if valid {
            slug.push(b as char);
            last_dash = b == b'-';
        } else if !slug.is_empty() && !last_dash {
            slug.push('-');
            last_dash = true;
        }
        if slug.len() >= 48 {
            break;
        }
    }
    while slug.ends_with('-') {
        slug.pop();
    }
    if slug.is_empty() {
        format!("ses-{suffix_seed:x}")
    } else {
        slug
    }
}

pub fn msg_id(session_name: &str, seq: u32) -> String {
    format!("msg_{session_name}_{seq:08x}")
}

pub fn live_msg_id(turn_id: u64) -> String {
    format!("msg_turn_{turn_id:08x}")
}

pub fn live_user_msg_id(turn_id: u64) -> String {
    format!("msg_user_{turn_id:08x}")
}

pub fn live_part_id(prefix: &str, turn_id: u64) -> String {
    format!("prt_{prefix}_{turn_id:08x}")
}

pub fn perm_request_id(pid: u64) -> String {
    format!("per_{pid}")
}

pub fn parse_perm_id(raw: &str) -> Option<u64> {
    raw.trim()
        .strip_prefix("per_")
        .unwrap_or(raw.trim())
        .parse::<u64>()
        .ok()
        .filter(|&n| n > 0)
}

// ---------------------------------------------------------------------------
// mcd/1 deserialized envelopes & payloads
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
pub struct McdErrorObj {
    pub code: String,
    #[serde(default)]
    pub message: String,
}

#[derive(Deserialize)]
pub struct McdLineHead {
    #[serde(default)]
    pub id: Option<u64>,
    #[serde(default)]
    pub result: Option<Box<RawValue>>,
    #[serde(default)]
    pub error: Option<McdErrorObj>,
    #[serde(default)]
    pub method: Option<String>,
    #[serde(default)]
    pub params: Option<Box<RawValue>>,
}

#[derive(Deserialize)]
pub struct McdHealthResult {
    pub daemon_version: String,
}

#[derive(Clone, Deserialize)]
pub struct McdSessionSummary {
    pub session_id: u64,
    pub name: String,
    pub model: String,
    pub effort: String,
    #[serde(default)]
    pub active: bool,
}

#[derive(Deserialize)]
pub struct McdSessionListResult {
    pub sessions: Vec<McdSessionSummary>,
}

#[derive(Deserialize)]
// Wire shape: `queued`/`queue_pos` are deserialized only to validate payload types.
#[allow(dead_code)]
pub struct McdTurnAcceptedResult {
    pub session_id: u64,
    pub turn_id: u64,
    #[serde(default)]
    pub queued: bool,
    #[serde(default)]
    pub queue_pos: u32,
}

#[derive(Deserialize)]
// Wire shape: `forked_messages` is deserialized only to validate payload types.
#[allow(dead_code)]
pub struct McdSessionForkResult {
    pub session_id: u64,
    pub name: String,
    #[serde(default)]
    pub forked_messages: u32,
}

#[derive(Deserialize)]
pub struct McdQueueItem {
    pub turn_id: u64,
    pub prompt: String,
}

#[derive(Deserialize)]
// Wire shape: `session_id` is deserialized only to validate payload types.
#[allow(dead_code)]
pub struct McdQueueListResult {
    pub session_id: u64,
    pub items: Vec<McdQueueItem>,
}

#[derive(Deserialize)]
pub struct McdMcpServer {
    pub name: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub error: Option<String>,
}

#[derive(Deserialize)]
pub struct McdMcpListResult {
    pub servers: Vec<McdMcpServer>,
}

#[derive(Deserialize)]
// Wire shape: fields are deserialized only to validate the result object.
#[allow(dead_code)]
pub struct McdSessionActionResult {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub wal_bytes: u64,
    #[serde(default)]
    pub compacted: bool,
    #[serde(default)]
    pub undone: bool,
    #[serde(default)]
    pub cleared: bool,
    #[serde(default)]
    pub removed: u32,
}

#[derive(Deserialize)]
pub struct McdMediaIngestResult {
    pub media_id: u64,
    pub mime: String,
    pub size: u64,
}

#[derive(Deserialize)]
pub struct McdSessionRemovedResult {
    pub removed: bool,
}

#[derive(Clone, Deserialize)]
pub struct McdModelEntry {
    pub id: String,
    pub context_window: u32,
    #[serde(default)]
    pub input_limit: Option<u32>,
    pub max_output: u32,
    #[serde(default)]
    pub supports_reasoning: bool,
    #[serde(default)]
    pub supports_tools: Option<bool>,
    #[serde(default)]
    pub input: Option<Vec<String>>,
    #[serde(default)]
    pub output: Option<Vec<String>>,
    #[serde(default)]
    pub temperature: Option<bool>,
    #[serde(default)]
    pub efforts: Vec<String>,
}

#[derive(Deserialize)]
pub struct McdModelListResult {
    pub models: Vec<McdModelEntry>,
}

#[derive(Debug, Deserialize)]
pub struct McdDeltaParams {
    pub turn_id: u64,
    pub block: McdDeltaBlock,
}

#[derive(Debug, Deserialize)]
pub struct McdDeltaBlock {
    pub kind: String,
    #[serde(default)]
    pub ok: Option<bool>,
    #[serde(default)]
    pub spans: Vec<McdDeltaSpan>,
}

#[derive(Debug, Deserialize)]
pub struct McdDeltaSpan {
    #[serde(default)]
    pub text: String,
}

#[derive(Debug, Deserialize)]
pub struct McdTurnUsage {
    #[serde(default)]
    pub prompt_tokens: u32,
    #[serde(default)]
    pub completion_tokens: u32,
    #[serde(default)]
    pub reasoning_tokens: u32,
    #[serde(default)]
    pub cache_hit: u32,
}

#[derive(Debug, Deserialize)]
pub struct McdTurnDoneParams {
    pub session_id: u64,
    pub turn_id: u64,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub message: Option<String>,
    #[serde(default)]
    pub finish_reason: Option<String>,
    #[serde(default)]
    pub usage: Option<McdTurnUsage>,
}

#[derive(Debug, Deserialize)]
pub struct McdPermissionPromptParams {
    pub permission_id: u64,
    pub session_id: u64,
    pub tool: String,
    pub subject: String,
}

#[derive(Deserialize)]
pub struct McdPermissionsGetEntry {
    pub permission_id: u64,
    pub session_id: u64,
    pub tool: String,
    pub subject: String,
}

#[derive(Deserialize)]
pub struct McdPermissionsGetResult {
    pub pending: Vec<McdPermissionsGetEntry>,
}

// ---------------------------------------------------------------------------
// Incoming OpenCode v1 & v2 HTTP payloads
// ---------------------------------------------------------------------------

#[derive(Default, Deserialize)]
pub struct CreateSessionReq {
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub model: Option<ModelRefInput>,
}

#[derive(Default, Deserialize)]
// Wire shape: fields besides `title` are deserialized only to validate types.
#[allow(dead_code)]
pub struct PatchSessionReq {
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub metadata: Option<serde_json::Value>,
    #[serde(default)]
    pub permissions: Option<serde_json::Value>,
    #[serde(default)]
    pub archived: Option<bool>,
}

#[derive(Deserialize)]
#[serde(untagged)]
pub enum ModelRefInput {
    Ref {
        #[serde(rename = "providerID", default)]
        _provider_id: String,
        #[serde(alias = "modelID", alias = "id")]
        id: String,
        #[serde(default)]
        variant: Option<String>,
    },
    Str(String),
}

impl ModelRefInput {
    pub fn model_id(&self) -> &str {
        match self {
            Self::Ref { id, .. } => id.as_str(),
            Self::Str(s) => s.as_str(),
        }
    }

    pub fn variant(&self) -> Option<&str> {
        match self {
            Self::Ref { variant, .. } => variant.as_deref().map(str::trim),
            Self::Str(_) => None,
        }
    }
}

#[derive(Default, Deserialize)]
pub struct V2PromptReq {
    #[serde(default)]
    pub text: String,
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default)]
    pub files: Vec<V2FileInput>,
}

#[derive(Default, Deserialize)]
pub struct V2FileInput {
    #[serde(default)]
    pub uri: Option<String>,
    #[serde(default)]
    pub data: Option<String>,
    #[serde(default)]
    pub mime: Option<String>,
    #[serde(default)]
    pub name: Option<String>,
    /// Present on `@file` context mentions sent by mobile; those are not attachments.
    #[serde(default)]
    pub mention: Option<serde::de::IgnoredAny>,
}

impl V2FileInput {
    pub fn is_context_mention(&self) -> bool {
        self.mention.is_some()
            && !self.data.as_deref().is_some_and(|d| !d.trim().is_empty())
            && !self
                .uri
                .as_deref()
                .is_some_and(|u| u.trim().starts_with("data:"))
    }
}

#[derive(Default, Deserialize)]
pub struct V1PromptReq {
    #[serde(default)]
    pub parts: Vec<V1PromptPartInput>,
    #[serde(default)]
    pub text: Option<String>,
    #[serde(default)]
    pub content: Option<String>,
    #[serde(default)]
    pub model: Option<ModelRefInput>,
}

#[derive(Deserialize)]
pub struct V1PromptPartInput {
    #[serde(rename = "type", default)]
    pub kind: String,
    #[serde(default)]
    pub text: Option<String>,
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub mime: Option<String>,
    #[serde(default)]
    pub filename: Option<String>,
}

impl V1PromptReq {
    pub fn extract_text(&self) -> String {
        if let Some(t) = self.text.as_deref().filter(|s| !s.trim().is_empty()) {
            return t.to_string();
        }
        if let Some(c) = self.content.as_deref().filter(|s| !s.trim().is_empty()) {
            return c.to_string();
        }
        let mut out = String::new();
        for p in &self.parts {
            if (p.kind.is_empty() || p.kind == "text")
                && let Some(t) = &p.text
            {
                if !out.is_empty() {
                    out.push('\n');
                }
                out.push_str(t);
            }
        }
        out
    }

    pub fn extract_files(&self) -> Vec<V2FileInput> {
        self.parts
            .iter()
            .filter(|p| p.kind == "file")
            .map(|p| V2FileInput {
                uri: p.url.clone(),
                data: None,
                mime: p.mime.clone(),
                name: p.filename.clone(),
                mention: None,
            })
            .collect()
    }
}

#[derive(Deserialize)]
pub struct V2PermissionReplyReq {
    pub decision: String,
}

#[derive(Deserialize)]
pub struct V1PermissionReplyReq {
    #[serde(alias = "decision")]
    pub response: String,
}

pub fn map_reply_decision(input: &str) -> Option<&'static str> {
    match input.trim() {
        "once" | "allow_once" => Some("allow_once"),
        "always" | "allow_session" => Some("allow_session"),
        "reject" | "deny" => Some("deny"),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// Shared OpenCode v2 / v1 Serialized Responses
// ---------------------------------------------------------------------------

#[derive(Serialize)]
pub struct V1HealthResp<'a> {
    pub healthy: bool,
    pub version: &'a str,
}

#[derive(Serialize)]
pub struct V2ServerPaths<'a> {
    pub tmp: &'a str,
}

#[derive(Serialize)]
pub struct V2ServerCaps {
    #[serde(rename = "persistentPty")]
    pub persistent_pty: bool,
}

#[derive(Serialize)]
pub struct V2ServerInfoResp<'a> {
    pub version: &'a str,
    pub pid: u32,
    pub urls: &'a [&'a str],
    pub paths: V2ServerPaths<'a>,
    pub capabilities: V2ServerCaps,
}

#[derive(Serialize)]
pub struct LocationPublicRef<'a> {
    pub directory: &'a str,
}

#[derive(Serialize)]
pub struct LocationProjectRef<'a> {
    pub id: &'a str,
    pub directory: &'a str,
    pub canonical: &'a str,
}

#[derive(Serialize)]
pub struct V2LocationInfo<'a> {
    pub directory: &'a str,
    pub project: LocationProjectRef<'a>,
}

#[derive(Serialize)]
pub struct V1PathResp<'a> {
    pub state: &'a str,
    pub config: &'a str,
    pub worktree: &'a str,
    pub directory: &'a str,
}

#[derive(Serialize)]
pub struct V2ProjectTime {
    pub created: u64,
    pub updated: u64,
    pub active: u64,
}

#[derive(Serialize)]
pub struct V2ProjectInfo<'a> {
    pub id: &'a str,
    pub canonical: &'a str,
    pub name: &'a str,
    pub time: V2ProjectTime,
    pub sandboxes: &'a [&'a str],
}

#[derive(Serialize)]
pub struct V1ProjectInfo<'a> {
    pub id: &'a str,
    pub worktree: &'a str,
    pub directory: &'a str,
    pub name: &'a str,
    pub sandboxes: &'a [&'a str],
}

#[derive(Clone, Serialize)]
pub struct ModelRefOut<'a> {
    pub id: &'a str,
    #[serde(rename = "providerID")]
    pub provider_id: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub variant: Option<String>,
}

#[derive(Clone, Serialize)]
pub struct ModelRefOwned {
    pub id: String,
    #[serde(rename = "providerID")]
    pub provider_id: &'static str,
}

#[derive(Clone, Serialize)]
pub struct TokenCacheOut {
    pub read: u64,
    pub write: u64,
}

#[derive(Clone, Serialize)]
pub struct TokenUsageOut {
    pub input: u64,
    pub output: u64,
    pub reasoning: u64,
    pub cache: TokenCacheOut,
}

impl Default for TokenUsageOut {
    fn default() -> Self {
        Self {
            input: 0,
            output: 0,
            reasoning: 0,
            cache: TokenCacheOut { read: 0, write: 0 },
        }
    }
}

#[derive(Serialize)]
pub struct V2SessionTime {
    pub created: u64,
    pub updated: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub busy: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idle: Option<u64>,
}

#[derive(Serialize)]
pub struct V2SessionInfo<'a> {
    pub id: String,
    #[serde(rename = "projectID")]
    pub project_id: &'a str,
    pub agent: &'a str,
    pub model: ModelRefOut<'a>,
    pub cost: f64,
    pub tokens: TokenUsageOut,
    pub time: V2SessionTime,
    pub title: String,
    pub location: LocationPublicRef<'a>,
}

#[derive(Serialize)]
pub struct V2Cursor {}

#[derive(Serialize)]
pub struct V2DataResp<T: Serialize> {
    pub data: T,
}

#[derive(Serialize)]
pub struct V2ListResp<T: Serialize> {
    pub data: Vec<T>,
    pub cursor: V2Cursor,
}

#[derive(Serialize)]
pub struct V1SessionTime {
    pub created: u64,
    pub updated: u64,
}

#[derive(Serialize)]
pub struct V1SessionInfo<'a> {
    pub id: String,
    pub slug: String,
    #[serde(rename = "projectID")]
    pub project_id: &'a str,
    pub directory: &'a str,
    pub title: String,
    pub version: &'a str,
    pub time: V1SessionTime,
}

#[derive(Serialize)]
pub struct MsgTimeCreated {
    pub created: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub completed: Option<u64>,
}

#[derive(Serialize)]
#[serde(tag = "type")]
pub enum V2AssistantContent {
    #[serde(rename = "text")]
    Text { text: String },
    #[serde(rename = "reasoning")]
    Reasoning { text: String },
    #[serde(rename = "tool")]
    Tool {
        id: String,
        name: String,
        executed: bool,
        state: V2ToolState,
        time: MsgTimeCreated,
    },
}

#[derive(Serialize)]
#[serde(tag = "status")]
pub enum V2ToolState {
    #[serde(rename = "running")]
    Running {
        input: HashMap<String, String>,
        metadata: HashMap<String, String>,
    },
    #[serde(rename = "completed")]
    Completed {
        input: HashMap<String, String>,
        content: Vec<V2ToolTextBlock>,
    },
    #[serde(rename = "error")]
    Error {
        input: HashMap<String, String>,
        error: V2SessionError,
    },
}

#[derive(Serialize)]
pub struct V2ToolTextBlock {
    #[serde(rename = "type")]
    pub kind: &'static str,
    pub text: String,
}

#[derive(Serialize)]
pub struct V2SessionError {
    pub name: &'static str,
    pub message: String,
}

#[derive(Clone, Serialize)]
pub struct V2UserFile {
    pub mime: String,
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bytes: Option<u64>,
}

#[derive(Serialize)]
#[serde(tag = "type")]
pub enum V2Message {
    #[serde(rename = "user")]
    User {
        id: String,
        time: MsgTimeCreated,
        text: String,
        #[serde(skip_serializing_if = "Vec::is_empty")]
        files: Vec<V2UserFile>,
    },
    #[serde(rename = "assistant")]
    Assistant {
        id: String,
        time: MsgTimeCreated,
        agent: &'static str,
        model: ModelRefOwned,
        content: Vec<V2AssistantContent>,
        #[serde(skip_serializing_if = "Option::is_none")]
        finish: Option<&'static str>,
    },
}

#[derive(Serialize)]
pub struct V2InboxPayload {
    pub text: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub files: Vec<V2UserFile>,
}

#[derive(Serialize)]
pub struct V2InboxUser {
    pub id: String,
    #[serde(rename = "sessionID")]
    pub session_id: String,
    pub time: MsgTimeCreated,
    #[serde(rename = "type")]
    pub kind: &'static str,
    pub payload: V2InboxPayload,
    pub delivery: &'static str,
}

#[derive(Serialize)]
pub struct V2EmptyPayload {}

#[derive(Serialize)]
pub struct V2InboxCompaction {
    pub id: String,
    #[serde(rename = "sessionID")]
    pub session_id: String,
    pub time: MsgTimeCreated,
    #[serde(rename = "type")]
    pub kind: &'static str,
    pub payload: V2EmptyPayload,
    pub delivery: &'static str,
}

#[derive(Serialize)]
pub struct V2Revert {
    #[serde(rename = "messageID")]
    pub message_id: String,
    #[serde(rename = "partID", skip_serializing_if = "Option::is_none")]
    pub part_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub files: Option<Vec<String>>,
}

#[derive(Serialize)]
pub struct V2CommandInfo<'a> {
    pub name: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<&'a str>,
}

#[derive(Serialize)]
#[serde(tag = "role")]
pub enum V1MessageInfo {
    #[serde(rename = "user")]
    User {
        id: String,
        #[serde(rename = "sessionID")]
        session_id: String,
        time: MsgTimeCreated,
        agent: &'static str,
        model: V1UserModelRef,
    },
    #[serde(rename = "assistant")]
    Assistant {
        id: String,
        #[serde(rename = "sessionID")]
        session_id: String,
        time: MsgTimeCreated,
        #[serde(rename = "parentID")]
        parent_id: String,
        #[serde(rename = "modelID")]
        model_id: String,
        #[serde(rename = "providerID")]
        provider_id: &'static str,
        mode: &'static str,
        agent: &'static str,
        path: V1MsgPath,
        cost: f64,
        tokens: TokenUsageOut,
        #[serde(skip_serializing_if = "Option::is_none")]
        finish: Option<&'static str>,
    },
}

#[derive(Serialize)]
pub struct V1UserModelRef {
    #[serde(rename = "providerID")]
    pub provider_id: &'static str,
    #[serde(rename = "modelID")]
    pub model_id: String,
}

#[derive(Serialize)]
pub struct V1MsgPath {
    pub cwd: String,
    pub root: String,
}

#[derive(Serialize)]
#[serde(tag = "type")]
pub enum V1Part {
    #[serde(rename = "text")]
    Text {
        id: String,
        #[serde(rename = "sessionID")]
        session_id: String,
        #[serde(rename = "messageID")]
        message_id: String,
        text: String,
    },
    #[serde(rename = "reasoning")]
    Reasoning {
        id: String,
        #[serde(rename = "sessionID")]
        session_id: String,
        #[serde(rename = "messageID")]
        message_id: String,
        text: String,
        time: V1ReasoningTime,
    },
    #[serde(rename = "tool")]
    Tool {
        id: String,
        #[serde(rename = "sessionID")]
        session_id: String,
        #[serde(rename = "messageID")]
        message_id: String,
        #[serde(rename = "callID")]
        call_id: String,
        tool: String,
        state: V1ToolState,
    },
    #[serde(rename = "file")]
    File {
        id: String,
        #[serde(rename = "sessionID")]
        session_id: String,
        #[serde(rename = "messageID")]
        message_id: String,
        mime: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        filename: Option<String>,
        url: String,
    },
}

#[derive(Serialize)]
pub struct V1ReasoningTime {
    pub start: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub end: Option<u64>,
}

#[derive(Serialize)]
#[serde(tag = "status")]
pub enum V1ToolState {
    #[serde(rename = "running")]
    Running {
        input: HashMap<String, String>,
        title: String,
        time: V1ToolRunningTime,
    },
    #[serde(rename = "completed")]
    Completed {
        input: HashMap<String, String>,
        output: String,
        title: String,
        metadata: HashMap<String, String>,
        time: V1ToolDoneTime,
    },
    #[serde(rename = "error")]
    Error {
        input: HashMap<String, String>,
        error: String,
        time: V1ToolDoneTime,
    },
}

#[derive(Serialize)]
pub struct V1ToolRunningTime {
    pub start: u64,
}

#[derive(Serialize)]
pub struct V1ToolDoneTime {
    pub start: u64,
    pub end: u64,
}

#[derive(Serialize)]
pub struct V1MessageWithParts {
    pub info: V1MessageInfo,
    pub parts: Vec<V1Part>,
}

#[derive(Serialize)]
pub struct V2PermissionReqView {
    pub id: String,
    #[serde(rename = "sessionID")]
    pub session_id: String,
    pub action: String,
    pub resources: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

#[derive(Serialize)]
pub struct V2ModelCapabilities {
    pub tools: bool,
    pub input: &'static [&'static str],
    pub output: &'static [&'static str],
    #[serde(skip_serializing_if = "Option::is_none")]
    pub temperature: Option<bool>,
}

#[derive(Serialize)]
pub struct V2ModelVariantSettings<'a> {
    #[serde(rename = "reasoningEffort")]
    pub reasoning_effort: &'a str,
}

#[derive(Serialize)]
pub struct V2ModelVariant<'a> {
    pub id: &'a str,
    pub settings: V2ModelVariantSettings<'a>,
}

#[derive(Serialize)]
pub struct V2ModelCostCache {
    pub read: f64,
    pub write: f64,
}

#[derive(Serialize)]
pub struct V2ModelCost {
    pub input: f64,
    pub output: f64,
    pub cache: V2ModelCostCache,
}

#[derive(Serialize)]
pub struct V2ModelTime {
    pub released: u64,
}

#[derive(Serialize)]
pub struct V2ModelInfo<'a> {
    pub id: &'a str,
    #[serde(rename = "modelID")]
    pub model_id: &'a str,
    #[serde(rename = "providerID")]
    pub provider_id: &'a str,
    pub name: &'a str,
    pub capabilities: V2ModelCapabilities,
    pub variants: Vec<V2ModelVariant<'a>>,
    pub time: V2ModelTime,
    pub cost: Vec<V2ModelCost>,
    pub status: &'static str,
    pub enabled: bool,
    pub limit: V2ModelLimit,
}

#[derive(Serialize)]
pub struct V2ModelLimit {
    pub context: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input: Option<u32>,
    pub output: u32,
}

#[derive(Serialize)]
pub struct V2ProviderInfo<'a> {
    pub id: &'a str,
    pub name: &'a str,
    #[serde(rename = "integrationID")]
    pub integration_id: &'a str,
    pub activation: &'a str,
    pub package: &'a str,
}

#[derive(Serialize)]
pub struct V1ProviderInfo<'a> {
    pub id: &'a str,
    pub name: &'a str,
    #[serde(rename = "integrationID")]
    pub integration_id: &'a str,
    pub activation: &'a str,
    pub models: HashMap<&'a str, V2ModelInfo<'a>>,
}

#[derive(Serialize)]
pub struct V1ProvidersResp<'a> {
    pub all: Vec<V1ProviderInfo<'a>>,
    pub default: HashMap<&'a str, &'a str>,
    pub connected: [&'a str; 1],
}

#[derive(Serialize)]
pub struct V2ConfigModel<'a> {
    #[serde(rename = "providerID")]
    pub provider_id: &'a str,
    pub model: &'a str,
}

#[derive(Serialize)]
pub struct V2ConfigInfo<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<V2ConfigModel<'a>>,
    pub default_agent: &'a str,
}

#[derive(Serialize)]
pub struct V2ConfigEntry<'a> {
    #[serde(rename = "type")]
    pub kind: &'static str,
    pub info: V2ConfigInfo<'a>,
}

fn hydrate_v2_files(media_dir: &Path, m: &WalMessage) -> Vec<V2UserFile> {
    m.media
        .iter()
        .map(|media| V2UserFile {
            mime: media.mime.clone(),
            name: media
                .name
                .clone()
                .filter(|n| !n.trim().is_empty())
                .unwrap_or_else(|| "Attachment".into()),
            data: crate::attach::load_media_file(media_dir, media.id)
                .map(|bytes| crate::attach::encode_base64(&bytes)),
            bytes: Some(media.size),
        })
        .collect()
}

pub fn build_v2_messages(
    session_name: &str,
    wal: &[WalMessage],
    media_dir: &Path,
) -> Vec<V2Message> {
    let mut out = Vec::with_capacity(wal.len());
    for m in wal {
        let mid = msg_id(session_name, m.seq);
        match m.role {
            WalRole::User => out.push(V2Message::User {
                id: mid,
                time: MsgTimeCreated {
                    created: m.ts_ms,
                    completed: None,
                },
                text: m.content.clone(),
                files: hydrate_v2_files(media_dir, m),
            }),
            WalRole::Assistant => {
                let mut content = Vec::new();
                if !m.reasoning.is_empty() {
                    content.push(V2AssistantContent::Reasoning {
                        text: m.reasoning.clone(),
                    });
                }
                for tc in &m.tool_calls {
                    let mut input = HashMap::new();
                    input.insert("raw".to_string(), tc.arguments.clone());
                    let state = match (&tc.output, tc.is_error) {
                        (Some(err), true) => V2ToolState::Error {
                            input,
                            error: V2SessionError {
                                name: "ToolExecutionError",
                                message: err.clone(),
                            },
                        },
                        (Some(ok_text), false) => V2ToolState::Completed {
                            input,
                            content: vec![V2ToolTextBlock {
                                kind: "text",
                                text: ok_text.clone(),
                            }],
                        },
                        (None, _) => V2ToolState::Running {
                            input,
                            metadata: HashMap::new(),
                        },
                    };
                    content.push(V2AssistantContent::Tool {
                        id: tc.id.clone(),
                        name: tc.name.clone(),
                        executed: tc.output.is_some(),
                        state,
                        time: MsgTimeCreated {
                            created: m.ts_ms,
                            completed: tc.output.as_ref().map(|_| m.ts_ms),
                        },
                    });
                }
                if !m.content.is_empty() || content.is_empty() {
                    content.push(V2AssistantContent::Text {
                        text: m.content.clone(),
                    });
                }
                let (prov, mid_str) = split_model_ref(&m.model);
                let _ = prov;
                out.push(V2Message::Assistant {
                    id: mid,
                    time: MsgTimeCreated {
                        created: m.ts_ms,
                        completed: Some(m.ts_ms),
                    },
                    agent: DEFAULT_AGENT_ID,
                    model: ModelRefOwned {
                        id: mid_str.to_string(),
                        provider_id: DEFAULT_PROVIDER_ID,
                    },
                    content,
                    finish: Some("stop"),
                });
            }
        }
    }
    out
}

pub fn build_v1_messages(
    session_name: &str,
    workdir: &str,
    wal: &[WalMessage],
    media_dir: &Path,
) -> Vec<V1MessageWithParts> {
    let sid = session_name_to_id(session_name);
    let mut out = Vec::with_capacity(wal.len());
    let mut last_user_id = msg_id(session_name, 0);
    for m in wal {
        let mid = msg_id(session_name, m.seq);
        match m.role {
            WalRole::User => {
                last_user_id = mid.clone();
                let mut parts = Vec::new();
                parts.push(V1Part::Text {
                    id: format!("prt_{session_name}_{:08x}_0", m.seq),
                    session_id: sid.clone(),
                    message_id: mid.clone(),
                    text: m.content.clone(),
                });
                for (i, media) in m.media.iter().enumerate() {
                    let data = crate::attach::load_media_file(media_dir, media.id)
                        .map(|bytes| crate::attach::encode_base64(&bytes));
                    let url = data
                        .map(|d| format!("data:{};base64,{d}", media.mime))
                        .unwrap_or_default();
                    parts.push(V1Part::File {
                        id: format!("prt_{session_name}_{:08x}_f{i}", m.seq),
                        session_id: sid.clone(),
                        message_id: mid.clone(),
                        mime: media.mime.clone(),
                        filename: media.name.clone(),
                        url,
                    });
                }
                out.push(V1MessageWithParts {
                    info: V1MessageInfo::User {
                        id: mid,
                        session_id: sid.clone(),
                        time: MsgTimeCreated {
                            created: m.ts_ms,
                            completed: None,
                        },
                        agent: DEFAULT_AGENT_ID,
                        model: V1UserModelRef {
                            provider_id: DEFAULT_PROVIDER_ID,
                            model_id: m.model.clone(),
                        },
                    },
                    parts,
                });
            }
            WalRole::Assistant => {
                let mut parts = Vec::new();
                for (i, tc) in m.tool_calls.iter().enumerate() {
                    let mut input = HashMap::new();
                    input.insert("raw".to_string(), tc.arguments.clone());
                    let state = match (&tc.output, tc.is_error) {
                        (Some(err), true) => V1ToolState::Error {
                            input,
                            error: err.clone(),
                            time: V1ToolDoneTime {
                                start: m.ts_ms,
                                end: m.ts_ms,
                            },
                        },
                        (Some(ok_text), false) => V1ToolState::Completed {
                            input,
                            output: ok_text.clone(),
                            title: tc.name.clone(),
                            metadata: HashMap::new(),
                            time: V1ToolDoneTime {
                                start: m.ts_ms,
                                end: m.ts_ms,
                            },
                        },
                        (None, _) => V1ToolState::Running {
                            input,
                            title: tc.name.clone(),
                            time: V1ToolRunningTime { start: m.ts_ms },
                        },
                    };
                    parts.push(V1Part::Tool {
                        id: format!("prt_{session_name}_{:08x}_t{i}", m.seq),
                        session_id: sid.clone(),
                        message_id: mid.clone(),
                        call_id: tc.id.clone(),
                        tool: tc.name.clone(),
                        state,
                    });
                }
                if !m.reasoning.is_empty() {
                    parts.push(V1Part::Reasoning {
                        id: format!("prt_{session_name}_{:08x}_r", m.seq),
                        session_id: sid.clone(),
                        message_id: mid.clone(),
                        text: m.reasoning.clone(),
                        time: V1ReasoningTime {
                            start: m.ts_ms,
                            end: Some(m.ts_ms),
                        },
                    });
                }
                if !m.content.is_empty() || parts.is_empty() {
                    parts.push(V1Part::Text {
                        id: format!("prt_{session_name}_{:08x}_0", m.seq),
                        session_id: sid.clone(),
                        message_id: mid.clone(),
                        text: m.content.clone(),
                    });
                }
                out.push(V1MessageWithParts {
                    info: V1MessageInfo::Assistant {
                        id: mid,
                        session_id: sid.clone(),
                        time: MsgTimeCreated {
                            created: m.ts_ms,
                            completed: Some(m.ts_ms),
                        },
                        parent_id: last_user_id.clone(),
                        model_id: m.model.clone(),
                        provider_id: DEFAULT_PROVIDER_ID,
                        mode: DEFAULT_AGENT_ID,
                        agent: DEFAULT_AGENT_ID,
                        path: V1MsgPath {
                            cwd: workdir.to_string(),
                            root: workdir.to_string(),
                        },
                        cost: 0.0,
                        tokens: TokenUsageOut::default(),
                        finish: Some("stop"),
                    },
                    parts,
                });
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_id_mapping_roundtrips_and_slugifies() {
        assert_eq!(session_name_to_id("demo"), "ses_demo");
        assert_eq!(session_id_to_name("ses_demo"), Some("demo"));
        assert_eq!(session_id_to_name("demo"), Some("demo"));
        assert_eq!(session_id_to_name("ses_../bad"), None);
        assert_eq!(slugify_title("Fix Login Bug!", 42), "Fix-Login-Bug");
        assert_eq!(slugify_title("   ", 42), "ses-2a");
    }

    #[test]
    fn reply_decision_maps_v1_and_v2_verbs() {
        assert_eq!(map_reply_decision("once"), Some("allow_once"));
        assert_eq!(map_reply_decision("always"), Some("allow_session"));
        assert_eq!(map_reply_decision("reject"), Some("deny"));
        assert_eq!(map_reply_decision("bogus"), None);
    }
}
