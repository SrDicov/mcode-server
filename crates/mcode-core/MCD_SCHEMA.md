# `mcd/1` Wire Schema (NDJSON `\n`, max line 64 KiB inline)

Envelope types:
- Request: `{"id":<u64|null>,"method":"<name>","params":{...}}\n`
- Success: `{"id":<u64>,"result":{...}}\n`
- Error: `{"id":<u64|null>,"error":{"code":"E_...","message":"..."}}\n`
- Event (no `id`): `{"method":"<name>","params":{...}}\n`

Stable error codes: `E_NOT_FOUND`, `E_PERMISSION_DENIED`, `E_TIMEOUT`, `E_BUSY`, `E_UNSUPPORTED`, `E_BAD_REQUEST`, `E_INTERNAL`.

## Active Phase 1 Methods

### Handshake & Diagnostics
- `hello` params: `{"proto":"mcd/1","adapter":str,"prompt_timeout_s"?:u32,"caps":{"supports_edit":bool,"edit_rate_hz":u16,"max_message_size":u32,"size_unit":"bytes"|"utf8_chars"|"utf16","media_in":["text"|"image"|"pdf"|"audio"|"file"],"media_out":[...],"supports_interactive_prompt":bool}}`
  result: `{"proto":"mcd/1","daemon_version":str,"landlock_abi":u8,"cgroup_kill":bool,"yolo":bool,"caps_negotiated":{...}}`
- `health` params: `{}`
  result: `{"proto":"mcd/1","daemon_version":str,"uptime_ms":u64,"landlock_abi":u8,"cgroup_kill":bool,"yolo":bool,"wal_bytes":u64,"sessions_active":u32,"sessions_idle":u32,"rss_kb":u64,"pss_kb":u64,"uss_kb":u64}`
- `logs.tail` params: `{"since_seq"?:u64,"limit"?:u32}` (`limit <= 512`)
  result: `{"entries":[{"seq":u64,"ts_ms":u64,"level":str,"session_id":u64,"msg":str}]}`
- `audit.tail` params: `{"session_id":u64,"since_lsn"?:u64,"limit"?:u32}` (`limit <= 1000`)
  result: `{"session_id":u64,"entries":[{"lsn":u64,"ts_ms":u64,"kind":u8,"detail":str}]}`
- `metrics.snapshot` params: `{"session_id"?:u64,"session"?:str}`
  result: `{"session_id":u64,"context_tokens":u32,"speed_tps":f64,"in_tokens":u64,"out_tokens":u64,"cache_hit":u64,"cache_miss":u64,"cost_usd":f64,"wal_bytes":u64}`

### Sessions (`[A-Za-z0-9._-]`, len 1..=64)
- `session.open` params: `{"session_id"?:u64,"session"?:str,"name"?:str}` -> result: `{"session_id":u64,"name":str,"model":str,"effort":str,"wal_bytes":u64,"queue_len":u32,"max_queue":4}`
- `session.create` params: `{"name":str}` -> result: same as `session.open`
- `session.list` params: `{}` -> result: `{"sessions":[{"session_id":u64,"name":str,"model":str,"effort":str,"wal_bytes":u64,"active":bool,"queue_len":u32}]}`
- `session.remove` params: `{"session_id"?:u64,"session"?:str,"name"?:str}` -> result: `{"removed":bool,"name":str}`
- `session.close` params: `{"session_id"?:u64,"session"?:str,"name"?:str}` -> result: `{"closed":bool,"name":str}` (unloads the session from daemon memory without deleting its WAL; active turn fails `E_BUSY`; unknown name returns `closed:false`)
- `session.rename` params: `{"session_id"?:u64,"session"?:str,"name"?:str,"new_name":str}` -> result: `{"session_id":u64,"name":str}`
- `session.compact` params: `{"session_id"?:u64,"session"?:str}` -> result: `{"session_id":u64,"wal_bytes":u64,"compacted":bool}`
- `session.undo` params: `{"session_id"?:u64,"session"?:str}` -> result: `{"session_id":u64,"wal_bytes":u64,"undone":bool}`
- `session.clear` params: `{"session_id"?:u64,"session"?:str}` -> result: `{"session_id":u64,"wal_bytes":u64,"cleared":bool}`
- `session.messages` params: `{"session_id"?:u64,"session"?:str,"since_seq"?:u32,"limit"?:u32}` (`limit <= 1000`) -> result: `{"session_id":u64,"messages":[{"seq":u32,"role":"user"|"assistant"|"tool","content":str,"tool_calls"?:[{"id":str,"name":str,"arguments":str}],"tool_call_id"?:str}]}`
- `session.fork` params: `{"session_id"?:u64,"session"?:str,"new_name":str,"before_seq"?:u32}` -> result: `{"session_id":u64,"name":str,"forked_from":str,"forked_messages":u32}` (copies messages with `seq < before_seq`, or all when omitted; source session must exist or `E_NOT_FOUND`, existing target `E_BUSY`)
- `session.undo_to` params: `{"session_id"?:u64,"session"?:str,"seq":u32}` -> result: `{"session_id":u64,"wal_bytes":u64,"undone":bool,"removed":u32}` (drops messages with `seq >= seq`; active turn `E_BUSY`, unknown seq `E_NOT_FOUND`)
- `session.queue.list` params: `{"session_id"?:u64,"session"?:str}` -> result: `{"session_id":u64,"items":[{"turn_id":u64,"prompt":str}]}` (FIFO order; queued items are cancelled via `turn.cancel` with `turn_id`)

### Turns & Streaming
- `turn.send` params: `{"session_id"?:u64,"session"?:str,"prompt":str,"media_ids"?:[u64]}` (`media_ids` from `media.ingest`, max 8; model must declare each attachment modality or `E_UNSUPPORTED`) (fails `E_BUSY` if queue length >= 4)
  result: `{"session_id":u64,"turn_id":u64,"queued":bool,"queue_pos":u32}`
- `turn.cancel` params: `{"session_id"?:u64,"session"?:str,"turn_id"?:u64}`
  result: `{"session_id":u64,"cancelled":bool}`
- `turn.delta` event: `{"turn_id":u64,"seq":u64,"block":{"kind":"text"|"reasoning"|"code"|"tool_status"|"notice","lang"?:str,"ok"?:bool,"spans":[{"kind":"plain"|"bold"|"italic"|"code_inline"|"link","url"?:str,"text":str}]}}` (`seq > last_seq`; gaps indicate `sent_offset` coalescing)
- `turn.reset` event: `{"turn_id":u64}` — optional boundary emitted before a new upstream iteration after tool results; clients may discard the iteration's temporary reasoning/progress. Older clients can ignore it.
- `turn.done` event: `{"session_id":u64,"turn_id":u64,"status":"ok"|"cancelled"|"error","error_code"?:str,"message"?:str,"finish_reason"?:str,"usage":{"prompt_tokens":u32,"completion_tokens":u32,"reasoning_tokens":u32,"cache_hit":u32,"cache_miss":u32}}`

### Models
- `model.list` params: `{}` -> result: `{"models":[{"id":str,"context_window":u32,"input_limit"?:u32,"max_output":u32,"supports_reasoning":bool,"supports_tools":bool,"input":[str],"output":[str],"temperature"?:bool,"efforts"?:[str]}]}` (`input`/`output` are canonical modality names `text|image|audio|video|pdf`; `input_limit`/`temperature` are omitted when undeclared; `efforts` holds the provider's real reasoning variant ids, e.g. `["low","high","max"]`, omitted when the model advertises no effort control; new fields are additive and ignored by older clients)
- `model.get` params: `{"session_id"?:u64,"session"?:str}` -> result: `{"session_id":u64,"model":str,"effort":str}`
- `model.set` params: `{"session_id"?:u64,"session"?:str,"model":str}` -> result: `{"session_id":u64,"model":str,"effort":str}` (writes `RecordKind::ModelSet` to WAL)
- `effort.set` params: `{"session_id"?:u64,"session"?:str,"effort":"low"|"medium"|"high"}` -> result: `{"session_id":u64,"model":str,"effort":str}`

### MCP
- `mcp.list` params: `{}` -> result: `{"servers":[{"name":str,"status":"connected"|"pending"|"failed","error"?:str}]}` (additive; global configured MCP servers only, never exposes command/env/args). `connected` when an active session tool context holds a live client, `failed` with the startup/connection error, `pending` until a session initializes its tool context; a server configured beyond `MAX_SERVERS` (8) reports `failed`. Runtime add/remove/connect/disconnect do not exist in `mcd/1`.

## Reserved Phase 2+ Methods (Fail-Closed `E_UNSUPPORTED` in Phase 1)
- `plan.get`, `plan.set`, `permissions.get`, `permissions.reply` (or `E_NOT_FOUND` for stale id). Any upstream LLM `tool_calls` chunk in Phase 1 fails closed with `turn.done { status:"error", error_code:"E_UNSUPPORTED" }` (superseded in Phase 2 by sandboxed tool execution).

### Media (Phase 4)
- `media.ingest` params: `{"extract_text"?:bool,"name"?:str}` plus one payload fd attached to the request line via `SCM_RIGHTS`. Validates magic bytes (PNG/JPEG/GIF/WEBP/PDF/Ogg/MP3/FLAC/WAV) and 16 MiB cap; rejects non-regular fds and unknown formats with `E_UNSUPPORTED`/`E_BAD_REQUEST`. Result: `{"media_id":u64,"mime":str,"size":u64,"text"?:str}` (`text` only when `extract_text` succeeds through a confined `pdftotext`/`ffmpeg`; missing tool or `extract_text` on an image → actionable `E_UNSUPPORTED`).
- `media.fetch` params: `{"media_id":u64}` -> result line `{"id":u64,"result":{"media_id":u64,"mime":str,"size":u64}}` with the bytes delivered as a sealed (`F_SEAL_WRITE|F_SEAL_SHRINK|F_SEAL_GROW|F_SEAL_SEAL`) `memfd` attached to the result via `SCM_RIGHTS`. Multiple pipelined fetches each carry their own fd in order.
