//! Typed translation of `mcd/1` events to OpenCode v2 (`V2Event`) and v1 (`/event`, `/global/event`) SSE frames.

use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::Serialize;

use crate::types::{
    DEFAULT_AGENT_ID, DEFAULT_PROVIDER_ID, McdDeltaBlock, McdPermissionPromptParams,
    McdTurnDoneParams, ModelRefOut, MsgTimeCreated, TokenCacheOut, TokenUsageOut, V1MessageInfo,
    V1MessageWithParts, V1MsgPath, V1Part, V1ReasoningTime, V1SessionInfo, V1SessionTime,
    V1UserModelRef, live_msg_id, live_part_id, live_user_msg_id, perm_request_id,
    session_name_to_id, split_model_ref,
};

const MAX_ACCUM_BYTES: usize = 512 * 1024;

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum SseFormat {
    V2,
    V1,
    V1Global,
}

#[derive(Clone, Debug)]
pub struct EncodedEvent {
    pub v2: String,
    pub v1: String,
    pub v1_global: String,
}

impl EncodedEvent {
    pub fn frame_for(&self, fmt: SseFormat) -> &str {
        match fmt {
            SseFormat::V2 => &self.v2,
            SseFormat::V1 => &self.v1,
            SseFormat::V1Global => &self.v1_global,
        }
    }
}

pub struct ActiveTurn {
    pub session_name: String,
    pub turn_id: u64,
    pub model: String,
    pub started_ms: u64,
    pub prompt: String,
    pub started_reasoning: bool,
    pub started_text: bool,
    pub reasoning_text: String,
    pub content_text: String,
}

pub struct SseTranslator {
    workdir: String,
    next_evt: u64,
    turns: HashMap<(String, u64), ActiveTurn>,
}

impl SseTranslator {
    pub fn new(workdir: String) -> Self {
        Self {
            workdir,
            next_evt: 1,
            turns: HashMap::new(),
        }
    }

    pub fn active_turn_for_session(&self, session_name: &str) -> Option<&ActiveTurn> {
        self.turns
            .values()
            .filter(|t| t.session_name == session_name)
            .max_by_key(|t| t.turn_id)
    }

    pub fn is_session_busy(&self, session_name: &str) -> bool {
        self.turns.values().any(|t| t.session_name == session_name)
    }

    pub fn connect_frame(&mut self, fmt: SseFormat, stream_id: &str) -> String {
        let eid = self.next_event_id();
        match fmt {
            SseFormat::V2 => {
                #[derive(Serialize)]
                struct Data<'a> {
                    stream: &'a str,
                }
                #[derive(Serialize)]
                struct Ev<'a> {
                    id: &'a str,
                    #[serde(rename = "type")]
                    kind: &'static str,
                    data: Data<'a>,
                }
                sse_line(&Ev {
                    id: &eid,
                    kind: "server.connected",
                    data: Data { stream: stream_id },
                })
            }
            SseFormat::V1 => sse_line(&V1Event {
                kind: "server.connected",
                properties: &EmptyObj {},
            }),
            SseFormat::V1Global => sse_line(&V1GlobalEvent {
                directory: &self.workdir,
                payload: V1Event {
                    kind: "server.connected",
                    properties: &EmptyObj {},
                },
            }),
        }
    }

    pub fn session_created(
        &mut self,
        session_name: &str,
        model: &str,
        now_ms: u64,
    ) -> EncodedEvent {
        let sid = session_name_to_id(session_name);
        let (_, model_id) = split_model_ref(model);

        #[derive(Serialize)]
        struct V2CreatedData<'a> {
            #[serde(rename = "sessionID")]
            session_id: &'a str,
            #[serde(rename = "projectID")]
            project_id: &'static str,
            slug: &'a str,
            title: &'a str,
            version: &'static str,
        }
        let v2 = self.encode_v2(
            "session.created",
            &V2CreatedData {
                session_id: &sid,
                project_id: crate::types::PROJECT_ID,
                slug: session_name,
                title: session_name,
                version: crate::OPENCODE_COMPAT_VERSION,
            },
        );

        #[derive(Serialize)]
        struct V1CreatedProps<'a> {
            info: V1SessionInfo<'a>,
        }
        let v1_props = V1CreatedProps {
            info: V1SessionInfo {
                id: sid,
                slug: session_name.to_string(),
                project_id: crate::types::PROJECT_ID,
                directory: &self.workdir,
                title: session_name.to_string(),
                version: crate::OPENCODE_COMPAT_VERSION,
                time: V1SessionTime {
                    created: now_ms,
                    updated: now_ms,
                },
            },
        };
        let _ = model_id;
        self.pair(v2, "session.created", &v1_props)
    }

    pub fn session_deleted(&mut self, session_name: &str) -> EncodedEvent {
        let sid = session_name_to_id(session_name);
        #[derive(Serialize)]
        struct V2Del<'a> {
            #[serde(rename = "sessionID")]
            session_id: &'a str,
        }
        let v2 = self.encode_v2("session.deleted", &V2Del { session_id: &sid });
        #[derive(Serialize)]
        struct V1Del<'a> {
            info: V1SessionInfo<'a>,
        }
        self.pair(
            v2,
            "session.deleted",
            &V1Del {
                info: V1SessionInfo {
                    id: sid,
                    slug: session_name.to_string(),
                    project_id: crate::types::PROJECT_ID,
                    directory: &self.workdir,
                    title: session_name.to_string(),
                    version: crate::OPENCODE_COMPAT_VERSION,
                    time: V1SessionTime {
                        created: 0,
                        updated: 0,
                    },
                },
            },
        )
    }

    pub fn turn_started(
        &mut self,
        session_name: &str,
        turn_id: u64,
        prompt: &str,
        model: &str,
        variant: Option<&str>,
    ) -> Vec<EncodedEvent> {
        let now = now_ms();
        self.turns.insert(
            (session_name.to_string(), turn_id),
            ActiveTurn {
                session_name: session_name.to_string(),
                turn_id,
                model: model.to_string(),
                started_ms: now,
                prompt: prompt.to_string(),
                started_reasoning: false,
                started_text: false,
                reasoning_text: String::new(),
                content_text: String::new(),
            },
        );
        let sid = session_name_to_id(session_name);
        let (_, model_id) = split_model_ref(model);
        let uid = live_user_msg_id(turn_id);
        let aid = live_msg_id(turn_id);

        #[derive(Serialize)]
        struct ExecStarted<'a> {
            #[serde(rename = "sessionID")]
            session_id: &'a str,
        }
        #[derive(Serialize)]
        struct BusyStatus {
            #[serde(rename = "type")]
            kind: &'static str,
        }
        #[derive(Serialize)]
        struct StatusData<'a> {
            #[serde(rename = "sessionID")]
            session_id: &'a str,
            status: BusyStatus,
        }
        #[derive(Serialize)]
        struct StepStarted<'a> {
            #[serde(rename = "sessionID")]
            session_id: &'a str,
            #[serde(rename = "assistantMessageID")]
            assistant_message_id: &'a str,
            agent: &'static str,
            model: ModelRefOut<'a>,
            started: u64,
        }
        #[derive(Serialize)]
        struct V1MsgUpdated {
            info: V1MessageInfo,
        }

        let v2_exec = self.encode_v2(
            "session.execution.started",
            &ExecStarted { session_id: &sid },
        );
        let e_exec = self.pair(
            v2_exec,
            "session.status",
            &StatusData {
                session_id: &sid,
                status: BusyStatus { kind: "busy" },
            },
        );

        let v2_status = self.encode_v2(
            "session.status",
            &StatusData {
                session_id: &sid,
                status: BusyStatus { kind: "busy" },
            },
        );
        let e_status = self.pair(
            v2_status,
            "message.updated",
            &V1MsgUpdated {
                info: V1MessageInfo::User {
                    id: uid,
                    session_id: sid.clone(),
                    time: MsgTimeCreated {
                        created: now,
                        completed: None,
                    },
                    agent: DEFAULT_AGENT_ID,
                    model: V1UserModelRef {
                        provider_id: DEFAULT_PROVIDER_ID,
                        model_id: model_id.to_string(),
                    },
                },
            },
        );

        let v2_step = self.encode_v2(
            "session.step.started",
            &StepStarted {
                session_id: &sid,
                assistant_message_id: &aid,
                agent: DEFAULT_AGENT_ID,
                model: ModelRefOut {
                    id: model_id,
                    provider_id: DEFAULT_PROVIDER_ID,
                    variant: variant.map(str::to_string),
                },
                started: now,
            },
        );
        let e_step = self.pair(
            v2_step,
            "message.updated",
            &V1MsgUpdated {
                info: V1MessageInfo::Assistant {
                    id: aid,
                    session_id: sid,
                    time: MsgTimeCreated {
                        created: now,
                        completed: None,
                    },
                    parent_id: live_user_msg_id(turn_id),
                    model_id: model_id.to_string(),
                    provider_id: DEFAULT_PROVIDER_ID,
                    mode: DEFAULT_AGENT_ID,
                    agent: DEFAULT_AGENT_ID,
                    path: V1MsgPath {
                        cwd: self.workdir.clone(),
                        root: self.workdir.clone(),
                    },
                    cost: 0.0,
                    tokens: TokenUsageOut::default(),
                    finish: None,
                },
            },
        );

        vec![e_exec, e_status, e_step]
    }

    pub fn turn_delta(
        &mut self,
        session_name: &str,
        turn_id: u64,
        block: &McdDeltaBlock,
    ) -> Vec<EncodedEvent> {
        let mut piece = String::new();
        for s in &block.spans {
            piece.push_str(&s.text);
        }
        if piece.is_empty() && block.kind != "tool_status" {
            return Vec::new();
        }
        let key = (session_name.to_string(), turn_id);
        let now = now_ms();
        let entry = self.turns.entry(key).or_insert_with(|| ActiveTurn {
            session_name: session_name.to_string(),
            turn_id,
            model: "deepseek-chat".to_string(),
            started_ms: now,
            prompt: String::new(),
            started_reasoning: false,
            started_text: false,
            reasoning_text: String::new(),
            content_text: String::new(),
        });

        let sid = session_name_to_id(session_name);
        let aid = live_msg_id(turn_id);
        let mut out = Vec::new();

        match block.kind.as_str() {
            "reasoning" => {
                let first = !entry.started_reasoning;
                entry.started_reasoning = true;
                push_capped(&mut entry.reasoning_text, &piece);
                let pid = live_part_id("r", turn_id);

                if first {
                    #[derive(Serialize)]
                    struct RStart<'a> {
                        #[serde(rename = "sessionID")]
                        session_id: &'a str,
                        #[serde(rename = "assistantMessageID")]
                        assistant_message_id: &'a str,
                        ordinal: u32,
                    }
                    #[derive(Serialize)]
                    struct V1PartUpd {
                        part: V1Part,
                        time: u64,
                    }
                    let v2 = self.encode_v2(
                        "session.reasoning.started",
                        &RStart {
                            session_id: &sid,
                            assistant_message_id: &aid,
                            ordinal: 0,
                        },
                    );
                    out.push(self.pair(
                        v2,
                        "message.part.updated",
                        &V1PartUpd {
                            part: V1Part::Reasoning {
                                id: pid.clone(),
                                session_id: sid.clone(),
                                message_id: aid.clone(),
                                text: String::new(),
                                time: V1ReasoningTime {
                                    start: now,
                                    end: None,
                                },
                            },
                            time: now,
                        },
                    ));
                }

                #[derive(Serialize)]
                struct V2Delta<'a> {
                    #[serde(rename = "sessionID")]
                    session_id: &'a str,
                    #[serde(rename = "assistantMessageID")]
                    assistant_message_id: &'a str,
                    ordinal: u32,
                    delta: &'a str,
                }
                #[derive(Serialize)]
                struct V1Delta<'a> {
                    #[serde(rename = "sessionID")]
                    session_id: &'a str,
                    #[serde(rename = "messageID")]
                    message_id: &'a str,
                    #[serde(rename = "partID")]
                    part_id: &'a str,
                    field: &'static str,
                    delta: &'a str,
                }
                let v2 = self.encode_v2(
                    "session.reasoning.delta",
                    &V2Delta {
                        session_id: &sid,
                        assistant_message_id: &aid,
                        ordinal: 0,
                        delta: &piece,
                    },
                );
                out.push(self.pair(
                    v2,
                    "message.part.delta",
                    &V1Delta {
                        session_id: &sid,
                        message_id: &aid,
                        part_id: &pid,
                        field: "text",
                        delta: &piece,
                    },
                ));
            }
            "tool_status" => {
                let ok = block.ok.unwrap_or(true);
                let tid = format!("call_live_{turn_id}");
                #[derive(Serialize)]
                struct V2ToolStatus<'a> {
                    #[serde(rename = "sessionID")]
                    session_id: &'a str,
                    #[serde(rename = "assistantMessageID")]
                    assistant_message_id: &'a str,
                    id: &'a str,
                    executed: bool,
                }
                let ev_name = if ok {
                    "session.tool.success"
                } else {
                    "session.tool.failed"
                };
                let v2 = self.encode_v2(
                    ev_name,
                    &V2ToolStatus {
                        session_id: &sid,
                        assistant_message_id: &aid,
                        id: &tid,
                        executed: true,
                    },
                );
                #[derive(Serialize)]
                struct Empty {
                    #[serde(rename = "sessionID")]
                    session_id: String,
                }
                out.push(self.pair(v2, "session.tool", &Empty { session_id: sid }));
            }
            _ => {
                let first = !entry.started_text;
                entry.started_text = true;
                push_capped(&mut entry.content_text, &piece);
                let pid = live_part_id("t", turn_id);

                if first {
                    #[derive(Serialize)]
                    struct TStart<'a> {
                        #[serde(rename = "sessionID")]
                        session_id: &'a str,
                        #[serde(rename = "assistantMessageID")]
                        assistant_message_id: &'a str,
                        ordinal: u32,
                    }
                    #[derive(Serialize)]
                    struct V1PartUpd {
                        part: V1Part,
                        time: u64,
                    }
                    let v2 = self.encode_v2(
                        "session.text.started",
                        &TStart {
                            session_id: &sid,
                            assistant_message_id: &aid,
                            ordinal: 0,
                        },
                    );
                    out.push(self.pair(
                        v2,
                        "message.part.updated",
                        &V1PartUpd {
                            part: V1Part::Text {
                                id: pid.clone(),
                                session_id: sid.clone(),
                                message_id: aid.clone(),
                                text: String::new(),
                            },
                            time: now,
                        },
                    ));
                }

                #[derive(Serialize)]
                struct V2Delta<'a> {
                    #[serde(rename = "sessionID")]
                    session_id: &'a str,
                    #[serde(rename = "assistantMessageID")]
                    assistant_message_id: &'a str,
                    ordinal: u32,
                    delta: &'a str,
                }
                #[derive(Serialize)]
                struct V1Delta<'a> {
                    #[serde(rename = "sessionID")]
                    session_id: &'a str,
                    #[serde(rename = "messageID")]
                    message_id: &'a str,
                    #[serde(rename = "partID")]
                    part_id: &'a str,
                    field: &'static str,
                    delta: &'a str,
                }
                let v2 = self.encode_v2(
                    "session.text.delta",
                    &V2Delta {
                        session_id: &sid,
                        assistant_message_id: &aid,
                        ordinal: 0,
                        delta: &piece,
                    },
                );
                out.push(self.pair(
                    v2,
                    "message.part.delta",
                    &V1Delta {
                        session_id: &sid,
                        message_id: &aid,
                        part_id: &pid,
                        field: "text",
                        delta: &piece,
                    },
                ));
            }
        }
        out
    }

    pub fn permissions_prompt(
        &mut self,
        session_name: &str,
        p: &McdPermissionPromptParams,
    ) -> EncodedEvent {
        let sid = session_name_to_id(session_name);
        let req_id = perm_request_id(p.permission_id);
        #[derive(Serialize)]
        struct V2Perm<'a> {
            id: &'a str,
            #[serde(rename = "sessionID")]
            session_id: &'a str,
            action: &'a str,
            resources: [&'a str; 1],
            message: String,
        }
        #[derive(Serialize)]
        struct V1Perm<'a> {
            id: &'a str,
            #[serde(rename = "sessionID")]
            session_id: &'a str,
            permission: &'a str,
            patterns: [&'a str; 1],
            metadata: EmptyObj,
            always: [&'a str; 1],
        }
        let v2 = self.encode_v2(
            "permission.asked",
            &V2Perm {
                id: &req_id,
                session_id: &sid,
                action: &p.tool,
                resources: [&p.subject],
                message: format!("{}: {}", p.tool, p.subject),
            },
        );
        self.pair(
            v2,
            "permission.asked",
            &V1Perm {
                id: &req_id,
                session_id: &sid,
                permission: &p.tool,
                patterns: [&p.subject],
                metadata: EmptyObj {},
                always: [&p.subject],
            },
        )
    }

    pub fn permissions_replied(
        &mut self,
        session_name: &str,
        req_id: &str,
        reply: &str,
    ) -> EncodedEvent {
        let sid = session_name_to_id(session_name);
        #[derive(Serialize)]
        struct Replied<'a> {
            #[serde(rename = "sessionID")]
            session_id: &'a str,
            #[serde(rename = "requestID")]
            request_id: &'a str,
            reply: &'a str,
        }
        let payload = Replied {
            session_id: &sid,
            request_id: req_id,
            reply,
        };
        let v2 = self.encode_v2("permission.replied", &payload);
        self.pair(v2, "permission.replied", &payload)
    }

    pub fn turn_done(
        &mut self,
        session_name: &str,
        done: &McdTurnDoneParams,
    ) -> (Vec<EncodedEvent>, V1MessageWithParts) {
        let now = now_ms();
        let active = self.turns.remove(&(session_name.to_string(), done.turn_id));
        let sid = session_name_to_id(session_name);
        let aid = live_msg_id(done.turn_id);
        let started_ms = active.as_ref().map_or(now, |t| t.started_ms);
        let model = active
            .as_ref()
            .map_or_else(|| "deepseek-chat".to_string(), |t| t.model.clone());
        let (_, model_id) = split_model_ref(&model);
        let reasoning_text = active
            .as_ref()
            .map(|t| t.reasoning_text.clone())
            .unwrap_or_default();
        let mut content_text = active
            .as_ref()
            .map(|t| t.content_text.clone())
            .unwrap_or_default();
        if done.status == "error"
            && content_text.is_empty()
            && let Some(msg) = &done.message
        {
            content_text = format!("error: {msg}");
        }

        let mut events = Vec::new();
        let mut parts = Vec::new();

        if active.as_ref().is_some_and(|t| t.started_reasoning) {
            let pid = live_part_id("r", done.turn_id);
            let rpart = V1Part::Reasoning {
                id: pid,
                session_id: sid.clone(),
                message_id: aid.clone(),
                text: reasoning_text.clone(),
                time: V1ReasoningTime {
                    start: started_ms,
                    end: Some(now),
                },
            };
            #[derive(Serialize)]
            struct REnded<'a> {
                #[serde(rename = "sessionID")]
                session_id: &'a str,
                #[serde(rename = "assistantMessageID")]
                assistant_message_id: &'a str,
                ordinal: u32,
                text: &'a str,
            }
            #[derive(Serialize)]
            struct V1PartUpd<'a> {
                part: &'a V1Part,
                time: u64,
            }
            let v2 = self.encode_v2(
                "session.reasoning.ended",
                &REnded {
                    session_id: &sid,
                    assistant_message_id: &aid,
                    ordinal: 0,
                    text: &reasoning_text,
                },
            );
            events.push(self.pair(
                v2,
                "message.part.updated",
                &V1PartUpd {
                    part: &rpart,
                    time: now,
                },
            ));
            parts.push(rpart);
        }

        if active.as_ref().is_some_and(|t| t.started_text) || !content_text.is_empty() {
            let pid = live_part_id("t", done.turn_id);
            let tpart = V1Part::Text {
                id: pid,
                session_id: sid.clone(),
                message_id: aid.clone(),
                text: content_text.clone(),
            };
            #[derive(Serialize)]
            struct TEnded<'a> {
                #[serde(rename = "sessionID")]
                session_id: &'a str,
                #[serde(rename = "assistantMessageID")]
                assistant_message_id: &'a str,
                ordinal: u32,
                text: &'a str,
            }
            #[derive(Serialize)]
            struct V1PartUpd<'a> {
                part: &'a V1Part,
                time: u64,
            }
            let v2 = self.encode_v2(
                "session.text.ended",
                &TEnded {
                    session_id: &sid,
                    assistant_message_id: &aid,
                    ordinal: 0,
                    text: &content_text,
                },
            );
            events.push(self.pair(
                v2,
                "message.part.updated",
                &V1PartUpd {
                    part: &tpart,
                    time: now,
                },
            ));
            parts.push(tpart);
        }

        let tokens = done
            .usage
            .as_ref()
            .map(|u| TokenUsageOut {
                input: u64::from(u.prompt_tokens),
                output: u64::from(u.completion_tokens),
                reasoning: u64::from(u.reasoning_tokens),
                cache: TokenCacheOut {
                    read: u64::from(u.cache_hit),
                    write: 0,
                },
            })
            .unwrap_or_default();

        let finish_str: &'static str = match done.finish_reason.as_deref() {
            Some("length") => "length",
            Some("tool_calls") => "tool-calls",
            _ if done.status == "cancelled" => "other",
            _ => "stop",
        };

        let assistant_info = V1MessageInfo::Assistant {
            id: aid.clone(),
            session_id: sid.clone(),
            time: MsgTimeCreated {
                created: started_ms,
                completed: Some(now),
            },
            parent_id: live_user_msg_id(done.turn_id),
            model_id: model_id.to_string(),
            provider_id: DEFAULT_PROVIDER_ID,
            mode: DEFAULT_AGENT_ID,
            agent: DEFAULT_AGENT_ID,
            path: V1MsgPath {
                cwd: self.workdir.clone(),
                root: self.workdir.clone(),
            },
            cost: 0.0,
            tokens: tokens.clone(),
            finish: Some(finish_str),
        };

        #[derive(Serialize)]
        struct StepEnded<'a> {
            #[serde(rename = "sessionID")]
            session_id: &'a str,
            #[serde(rename = "assistantMessageID")]
            assistant_message_id: &'a str,
            finish: &'static str,
            cost: f64,
            tokens: TokenUsageOut,
        }
        #[derive(Serialize)]
        struct V1MsgUpd<'a> {
            info: &'a V1MessageInfo,
        }
        let v2_step = self.encode_v2(
            "session.step.ended",
            &StepEnded {
                session_id: &sid,
                assistant_message_id: &aid,
                finish: finish_str,
                cost: 0.0,
                tokens,
            },
        );
        events.push(self.pair(
            v2_step,
            "message.updated",
            &V1MsgUpd {
                info: &assistant_info,
            },
        ));

        #[derive(Serialize)]
        struct ExecDone<'a> {
            #[serde(rename = "sessionID")]
            session_id: &'a str,
            #[serde(skip_serializing_if = "Option::is_none")]
            reason: Option<&'static str>,
        }
        let (exec_type, reason) = match done.status.as_str() {
            "cancelled" => ("session.execution.interrupted", Some("user")),
            "error" => ("session.execution.failed", None),
            _ => ("session.execution.succeeded", None),
        };
        #[derive(Serialize)]
        struct IdleStatus {
            #[serde(rename = "type")]
            kind: &'static str,
        }
        #[derive(Serialize)]
        struct StatusData<'a> {
            #[serde(rename = "sessionID")]
            session_id: &'a str,
            status: IdleStatus,
        }
        let v2_exec = self.encode_v2(
            exec_type,
            &ExecDone {
                session_id: &sid,
                reason,
            },
        );
        events.push(self.pair(
            v2_exec,
            "session.status",
            &StatusData {
                session_id: &sid,
                status: IdleStatus { kind: "idle" },
            },
        ));

        #[derive(Serialize)]
        struct SessionIdle<'a> {
            #[serde(rename = "sessionID")]
            session_id: &'a str,
        }
        let v2_idle = self.encode_v2("session.idle", &SessionIdle { session_id: &sid });
        events.push(self.pair(v2_idle, "session.idle", &SessionIdle { session_id: &sid }));

        (
            events,
            V1MessageWithParts {
                info: assistant_info,
                parts,
            },
        )
    }

    pub fn session_renamed(&mut self, session_name: &str, title: &str) -> EncodedEvent {
        let sid = session_name_to_id(session_name);
        #[derive(Serialize)]
        struct V2Ren<'a> {
            #[serde(rename = "sessionID")]
            session_id: &'a str,
            title: &'a str,
        }
        let v2 = self.encode_v2(
            "session.renamed",
            &V2Ren {
                session_id: &sid,
                title,
            },
        );
        #[derive(Serialize)]
        struct V1Props<'a> {
            info: V1SessionInfo<'a>,
        }
        self.pair(
            v2,
            "session.updated",
            &V1Props {
                info: V1SessionInfo {
                    id: sid,
                    slug: session_name.to_string(),
                    project_id: crate::types::PROJECT_ID,
                    directory: &self.workdir,
                    title: title.to_string(),
                    version: crate::OPENCODE_COMPAT_VERSION,
                    time: V1SessionTime {
                        created: 0,
                        updated: 0,
                    },
                },
            },
        )
    }

    pub fn session_revert_staged(&mut self, session_name: &str, message_id: &str) -> EncodedEvent {
        let sid = session_name_to_id(session_name);
        #[derive(Serialize)]
        struct RevertData<'a> {
            #[serde(rename = "messageID")]
            message_id: &'a str,
        }
        #[derive(Serialize)]
        struct V2Rev<'a> {
            #[serde(rename = "sessionID")]
            session_id: &'a str,
            revert: RevertData<'a>,
        }
        let v2 = self.encode_v2(
            "session.revert.staged",
            &V2Rev {
                session_id: &sid,
                revert: RevertData { message_id },
            },
        );
        self.pair(v2, "session.updated", &EmptyObj {})
    }

    pub fn session_revert_cleared(&mut self, session_name: &str) -> EncodedEvent {
        let sid = session_name_to_id(session_name);
        #[derive(Serialize)]
        struct V2Rev<'a> {
            #[serde(rename = "sessionID")]
            session_id: &'a str,
        }
        let v2 = self.encode_v2("session.revert.cleared", &V2Rev { session_id: &sid });
        self.pair(v2, "session.updated", &EmptyObj {})
    }

    pub fn session_revert_committed(
        &mut self,
        session_name: &str,
        message_id: &str,
    ) -> EncodedEvent {
        let sid = session_name_to_id(session_name);
        #[derive(Serialize)]
        struct V2Rev<'a> {
            #[serde(rename = "sessionID")]
            session_id: &'a str,
            to: &'a str,
        }
        let v2 = self.encode_v2(
            "session.revert.committed",
            &V2Rev {
                session_id: &sid,
                to: message_id,
            },
        );
        self.pair(v2, "session.updated", &EmptyObj {})
    }

    pub fn compaction_started(
        &mut self,
        session_name: &str,
        input_id: Option<&str>,
    ) -> EncodedEvent {
        let sid = session_name_to_id(session_name);
        #[derive(Serialize)]
        struct V2Started<'a> {
            #[serde(rename = "sessionID")]
            session_id: &'a str,
            reason: &'static str,
            #[serde(rename = "inputID", skip_serializing_if = "Option::is_none")]
            input_id: Option<&'a str>,
        }
        let v2 = self.encode_v2(
            "session.compaction.started",
            &V2Started {
                session_id: &sid,
                reason: "manual",
                input_id,
            },
        );
        self.pair(v2, "session.updated", &EmptyObj {})
    }

    pub fn compaction_ended(&mut self, session_name: &str, text: &str) -> EncodedEvent {
        let sid = session_name_to_id(session_name);
        #[derive(Serialize)]
        struct V2Ended<'a> {
            #[serde(rename = "sessionID")]
            session_id: &'a str,
            reason: &'static str,
            text: &'a str,
        }
        let v2 = self.encode_v2(
            "session.compaction.ended",
            &V2Ended {
                session_id: &sid,
                reason: "manual",
                text,
            },
        );
        self.pair(v2, "session.updated", &EmptyObj {})
    }

    fn next_event_id(&mut self) -> String {
        let id = self.next_evt;
        self.next_evt += 1;
        format!("evt_{id:016x}")
    }

    fn encode_v2<D: Serialize>(&mut self, kind: &str, data: &D) -> String {
        let eid = self.next_event_id();
        #[derive(Serialize)]
        struct Loc<'a> {
            directory: &'a str,
        }
        #[derive(Serialize)]
        struct V2Ev<'a, D: Serialize> {
            id: &'a str,
            #[serde(rename = "type")]
            kind: &'a str,
            location: Loc<'a>,
            data: &'a D,
        }
        sse_line(&V2Ev {
            id: &eid,
            kind,
            location: Loc {
                directory: &self.workdir,
            },
            data,
        })
    }

    fn pair<P: Serialize>(&self, v2: String, v1_type: &str, v1_props: &P) -> EncodedEvent {
        let v1 = sse_line(&V1Event {
            kind: v1_type,
            properties: v1_props,
        });
        let v1_global = sse_line(&V1GlobalEvent {
            directory: &self.workdir,
            payload: V1Event {
                kind: v1_type,
                properties: v1_props,
            },
        });
        EncodedEvent { v2, v1, v1_global }
    }
}

#[derive(Serialize)]
struct EmptyObj {}

#[derive(Serialize)]
struct V1Event<'a, P: Serialize> {
    #[serde(rename = "type")]
    kind: &'a str,
    properties: &'a P,
}

#[derive(Serialize)]
struct V1GlobalEvent<'a, P: Serialize> {
    directory: &'a str,
    payload: V1Event<'a, P>,
}

fn sse_line<T: Serialize>(value: &T) -> String {
    let mut s = String::from("data: ");
    if let Ok(json) = serde_json::to_string(value) {
        s.push_str(&json);
    } else {
        s.push_str("{}");
    }
    s.push_str("\n\n");
    s
}

fn push_capped(dst: &mut String, piece: &str) {
    let rem = MAX_ACCUM_BYTES.saturating_sub(dst.len());
    if rem == 0 {
        return;
    }
    if piece.len() <= rem {
        dst.push_str(piece);
    } else {
        let mut end = rem;
        while end > 0 && !piece.is_char_boundary(end) {
            end -= 1;
        }
        dst.push_str(&piece[..end]);
    }
}

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{McdDeltaSpan, McdTurnUsage};

    #[test]
    fn translator_emits_v2_and_v1_frames_across_turn_lifecycle() {
        let mut tr = SseTranslator::new("/tmp/ws".into());
        let conn = tr.connect_frame(SseFormat::V2, "s1");
        assert!(conn.contains("\"type\":\"server.connected\""));

        let start = tr.turn_started("demo", 7, "hello", "deepseek-chat", None);
        assert_eq!(start.len(), 3);
        assert!(start[2].v2.contains("\"session.step.started\""));
        assert!(start[2].v1.contains("\"message.updated\""));

        let d = tr.turn_delta(
            "demo",
            7,
            &McdDeltaBlock {
                kind: "text".into(),
                ok: None,
                spans: vec![McdDeltaSpan {
                    text: "world".into(),
                }],
            },
        );
        assert_eq!(d.len(), 2);
        assert!(d[1].v2.contains("\"type\":\"session.text.delta\""));
        assert!(d[1].v2.contains("\"delta\":\"world\""));
        assert!(d[1].v1.contains("\"type\":\"message.part.delta\""));
        assert!(d[1].v1_global.contains("\"directory\":\"/tmp/ws\""));

        let (done_evs, msg_parts) = tr.turn_done(
            "demo",
            &McdTurnDoneParams {
                session_id: 1,
                turn_id: 7,
                status: "ok".into(),
                message: None,
                finish_reason: Some("stop".into()),
                usage: Some(McdTurnUsage {
                    prompt_tokens: 10,
                    completion_tokens: 5,
                    reasoning_tokens: 0,
                    cache_hit: 2,
                }),
            },
        );
        assert!(
            done_evs
                .iter()
                .any(|e| e.v2.contains("\"session.text.ended\""))
        );
        assert!(
            done_evs
                .iter()
                .any(|e| e.v2.contains("\"session.execution.succeeded\""))
        );
        assert_eq!(msg_parts.parts.len(), 1);
    }
}
