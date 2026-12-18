# M-Code-Server

Headless agent server for a single UID: an `epoll` daemon that talks to an
OpenAI-compatible provider over sans-IO TLS, exposes a typed NDJSON protocol
(`mcd/1`) on a Unix socket, and confines every tool subprocess (Landlock +
seccomp + no-new-privs + rlimits + cgroup/pidfd reaping).

No `tokio`, no `hyper`, no async runtime. Release builds are static musl,
size-first, `panic = "abort"`, stripped.

## Crates

| Crate | Role |
|---|---|
| `mcode-core` | `#![no_std]`, zero runtime deps: `mcd/1` codecs, POD slabs, WAL codec, SSE scanner |
| `mcode-daemon` | daemon: reactor, sessions, tools, sandbox, media, TLS provider client |
| `mcode-cli` | stdio `mcd/1` client (`ask`, `models`, `sessions`, `health`, `doctor`, `migrate`) |
| `mcode-tg` | out-of-process Telegram bot adapter (`mcd/1` client; commands, media, STT voice, inline permissions) |
| `mcode-wa` | out-of-process WhatsApp Web/userbot adapter (`wa-rs` 0.2, QR pairing, SQLite session) |
| `mcode-wa-cloud` | out-of-process WhatsApp Cloud API webhook adapter (HMAC-SHA256, Graph API) |
| `mcode-tg-user` | out-of-process Telegram userbot adapter (MTProto via `grammers`, text baseline) |
| `mcode-http` | out-of-process OpenCode (`v1` + `v2`) HTTP/SSE adapter |
| `mcode-acp` | out-of-process ACP (Agent Client Protocol v1) stdio JSON-RPC server over `mcd/1` |
| `mcode-shot` | screenshot helper (`grim`/`scrot`), memfd/`SCM_RIGHTS` delivery, cgroup cap |
| `tear-mbt` | out-of-process model-behavior test (own `[workspace]`, not a root member) |

## Build and verify

Stable toolchain, workspace gates:

```sh
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo test --release -p mcode-core -- --ignored   # 3 x 1M-iteration fuzzers
cargo check --lib -p mcode-core --target x86_64-unknown-none
cargo check --lib -p mcode-core --target aarch64-unknown-linux-musl
```

Release binaries are built by the measurement scripts (musl, nightly
`build-std`, `panic=immediate-abort`):

```sh
./scripts/measure_mem.sh      # daemon/cli/tg/http, runs MEMORY_GATES_PASS
./scripts/measure_shot.sh     # mcode-shot, runs MEMORY_SHOT_PASS
```

aarch64 needs zig 0.13.0 and extra env vars; see `AGENTS.md` ("Cross build").

## Run

```sh
cargo run -p mcode-daemon -- --sock /tmp/mcode.sock --workdir "$PWD"
```

- Socket resolution: `--sock` > `MCODE_SOCK` > `/run/mcode/control.sock` (if writable) >
  `$XDG_RUNTIME_DIR/mcode/control.sock` > `/tmp/mcode-<uid>/control.sock`.
- State: `~/.mcode/` (`MCODE_STATE_DIR`). `--standalone` isolates socket/state
  under `/tmp/mcode-test-<pid>*` and never touches `~/.mcode` or `XDG_RUNTIME_DIR`.
- Providers and models are declared in `config.json` (`providers[]`, see below);
  there are no `--base-url`/`--model` flags. Effort is `--effort` or
  `MCODE_EFFORT` (`low|medium|high`, default `medium`). The default model is the
  first model of `default_provider` (or of the first provider).
- Model metadata (context, max output, vision, reasoning efforts, wallet) is
  discovered from each provider's `GET /v1/models` and public catalog on the
  first `model.list`; `MCODE_DISCOVER=0` disables discovery and keeps the
  declared values.
- Config: `MCODE_CONFIG` (non-empty) disables the project overlay; otherwise
  `$XDG_CONFIG_HOME/mcode/config.json` or `~/.config/mcode/config.json`.
  `<workdir>/.mcode/config.json` is untrusted: only `permissions` and
  `prompt_timeout_s` are honored.

Example `config.json`:

```json
{
  "default_provider": "openkodo",
  "providers": [
    {
      "id": "openkodo",
      "name": "OpenKodo",
      "base_url": "https://api.openkodo.ai/v1",
      "api_key_env": "OPENKODO_API_KEY",
      "models": [{ "id": "deepseek-v4.1-flash-1214" }]
    }
  ]
}
```

Each provider takes `id`, `name`, `base_url`, `api_key` or `api_key_env`, and
`models[]` (`id` plus optional `context`, `output`, `vision` overrides).

Client:

```sh
mcode-cli --sock /tmp/mcode.sock doctor
mcode-cli --sock /tmp/mcode.sock ask "list the files here"
mcode-cli --sock /tmp/mcode.sock migrate --from ~/.clarkode --to ~/.mcode
```

`ask` fails closed without a TTY unless `--yolo`.
`MCODE_NO_SANDBOX=1` explicitly disables the tool-child Landlock/seccomp sandbox (unsafe; see `SECURITY.md`).

## Telegram adapter

```sh
export TELEGRAM_BOT_TOKEN=...
export TELEGRAM_ALLOWED_USERS=12345678,87654321   # mandatory; "*" is explicit allow-all
export MCODE_SOCK=/tmp/mcode.sock                 # default: MCODE_SOCK, /run/mcode/control.sock if present, XDG_RUNTIME_DIR, /tmp/mcode-<uid>
cargo run -p mcode-tg
```

Optional: `TELEGRAM_API_BASE`, `TELEGRAM_POLL_TIMEOUT_S`, `STT_API_URL`,
`STT_API_KEY`, `STT_MODEL`, `STT_REQUEST_FORMAT` (`multipart`|`json`),
`STT_LANGUAGE`. Voice notes/audio use the first configured provider's ASR when
`providers[]` in `config.json` has a key (`api_key`/`api_key_env`)
(`POST /v1/tools/asr`), with `STT_API_URL`/`STT_API_KEY` as
Whisper-compatible override. If the current model is text-only, images are
OCR/described via `deepseek-flash` (`DEEPSEEK_OCR_MODEL` override) and injected
as prompt text; image-capable models receive the media natively.
Commands: `/sessions`, `/session`, `/new`, `/abort`, `/rename`,
`/model`, `/plan`, `/build`, `/effort`, `/undo`, `/compact`, `/status`, `/help`;
photos/PDF/audio use `media.ingest` and voice/audio notes are transcribed with
DeepSeek ASR (or the Whisper-compatible override). Reasoning/progress streams
into a temporary message that is replaced when the answer completes; the final
answer is rendered as MarkdownV2 and split by heading sections into separate
messages (<= 2400 UTF-16 units each). The adapter reads its config (including
provider keys), then self-confines (Landlock read-only + seccomp no-exec) before
polling.

## WhatsApp Web adapter (`mcode-wa`)

```sh
export WA_ALLOWED_JIDS=5491112345678   # mandatory comma list or explicit *
export MCODE_WA_DB="$HOME/.mcode/wa/session.db"
cargo run -p mcode-wa
```

First run prints a terminal QR on stderr (`qrencode` not required); scan it with
WhatsApp > Linked devices. Session persists in `MCODE_WA_DB`; text, image, PDF,
audio/media attachments use `media.ingest` over `SCM_RIGHTS`. With a keyed
provider in `config.json` `providers[]` (`DEEPSEEK_OCR_MODEL` overridable),
voice/audio notes use ASR and images use vision OCR when the active model
is text-only. Incoming messages from groups or non-allowed senders are ignored.
Text commands `/allow <id>`, `/always <id>`, `/deny <id>`, `/cancel` handle
permissions/cancel.

## WhatsApp Cloud API adapter (`mcode-wa-cloud`)

Requires a public HTTPS webhook (Tailscale Funnel, Cloudflare Tunnel or reverse
proxy with TLS) forwarding to the local bind; the process itself only listens on
loopback by default:

```sh
export META_VERIFY_TOKEN=...
export META_APP_SECRET=...
export META_ACCESS_TOKEN=...
export META_PHONE_NUMBER_ID=...
export WA_CLOUD_ALLOWED_NUMBERS=5491112345678   # mandatory comma list or explicit *
export MCODE_WA_CLOUD_BIND=127.0.0.1:4097
cargo run -p mcode-wa-cloud
```

Webhook `GET /webhook` answers Meta verification; `POST /webhook` requires a
valid `X-Hub-Signature-256: sha256=...` HMAC-SHA256 over the raw body. Replies go
through Graph API `/{phone_number_id}/messages` (v20.0 by default,
`META_GRAPH_BASE`/`META_API_VERSION` overridable). Cloud text is split at 4000
chars (under the 4096 limit); attachments are downloaded via Graph media
endpoints and bridged with `media.ingest`, with prompts capped below the 64 KiB
`mcd/1` line limit. Voice/audio notes use DeepSeek ASR and text-only models get
DeepSeek vision OCR for images, using the same key resolution as `mcode-tg`.

## Telegram userbot (`mcode-tg-user`)

MTProto userbot via `grammers` 0.12 (text baseline), separate process so
`grammers`/libsql/tokio stay out of the daemon:

```sh
export TG_USER_API_ID=...        # my.telegram.org
export TG_USER_API_HASH=...
export TG_USER_ALLOWED_PEERS=123456789   # mandatory Telegram user ids or *
export TG_USER_SESSION="$HOME/.mcode/tg-user/session.db"
export TG_USER_PHONE=+...        # first login only (or interactive prompt)
export TG_USER_LOGIN_CODE=...    # first login only; 2FA: TG_USER_PASSWORD
cargo run -p mcode-tg-user
```

Only private chats from allowed user ids are forwarded; groups are ignored.
Inline bot keyboards are not part of userbot; permissions use the same text
commands (`/allow`, `/always`, `/deny`, `/cancel`). `--mock-stdio` runs the
mcd/1 bridge without MTProto for loopback tests.

## HTTP / OpenCode API adapter

Exposes both OpenCode API generations (`v1` root routes and `v2` `/api/*` routes)
over plain HTTP/SSE for `opencode-mobile`, the official OpenCode app, and
`opencode --server <url>`:

```sh
export MCODE_HTTP_PASSWORD=...   # optional on 127.0.0.1; mandatory on non-loopback binds
# optional: MCODE_HTTP_RATE_LIMIT (default 60 req/min per peer IP; SSE /api/event exempt)
cargo run -p mcode-http -- --bind 127.0.0.1:4096 --sock /tmp/mcode.sock --workdir "$PWD"
```

Pairing for the official app (QR / one-time link; 300 s single-use):

```sh
MCODE_HTTP_BIND=100.125.0.87:4096 MCODE_HTTP_PASSWORD_FILE=~/.config/mcode/http.pass \
  mcode-http --pair
```

It prints `http://<host>:<port>/auth/connect/<code>` plus a terminal QR; the
paired token is accepted as `opencode:<token>` Basic auth until the password
changes. Set `MCODE_HTTP_URL` to override the base URL in the link.

Reads `<state_dir>/sessions/*/events.wal` and `<state_dir>/media/*.bin` under Landlock
read-only (`sessions/` and `media/` only, never `<state_dir>/auth`) + seccomp no-exec;
prompt attachments (`files` data URLs, max 8 × 16 MiB) are forwarded to the daemon as
sealed memfds. TLS belongs on Tailscale, SSH tunnel, or reverse proxy. Full endpoint
table and caveats: `docs/opencode-compat.md`.

## ACP adapter (`mcode-acp`)

`mcode-acp` is an out-of-process Agent Client Protocol v1 server (NDJSON
JSON-RPC on stdin/stdout) bridging ACP clients (editors, `dsh-subagent-acp`, ...)
to a running `mcode-daemon` over `mcd/1`:

```sh
MCODE_SOCK=/run/mcode/control.sock mcode-acp
```

- Methods: `initialize`, `session/new|list|load|resume|close|prompt|set_mode|set_config_option`; notifications `session/update`, `session/cancel`; server→client request `session/request_permission`.
- An ACP `sessionId` is the `mcd/1` session name (`acp-<pid>-<n>` for `session/new`). Streaming maps `turn.delta` → `agent_message_chunk`/`agent_thought_chunk`, `turn.done` → the `session/prompt` result, and `permissions.prompt` → `session/request_permission` (`allow_once`/`allow_session`/`deny`).
- Limits: `cwd` is validated as an absolute path, but daemon tools stay confined to the daemon's global `--workdir`; non-empty `mcpServers`/`additionalDirectories` are rejected (`-32602`); prompt blocks are text-only; `session/load` replays WAL history (up to 10,000 messages); `session/close` unloads the session from daemon memory without deleting its WAL. Details and the ACP ↔ `mcd/1` matrix: `docs/agent-harness-compat.md`.
- Idle footprint: ELF 190,592 B, `acp_idle` USS 216 KiB (`BENCH.md`).

## Deploy

`deploy/systemd/` and `deploy/nftables/` are templates, not applied by tests:
daemon on `/run/mcode/control.sock`, `mcode-tg` with `MCODE_SOCK` set. Validate
with `systemd-analyze verify deploy/systemd/*.service` and
`nft -c -f deploy/nftables/mcode.nft`; details in `deploy/README.md`.

## Limits and evidence

- Memory ceilings (cold USS 1,228 KiB, warm loopback RSS 1,740 KiB, real-TLS
  1,689 KiB, daemon ELF 1,887,436 B) are enforced by `scripts/measure_mem.sh`
  and `scripts/measure_shot.sh`; history and `smaps` breakdown in `BENCH.md`.
  They are measured with nightly + `build-std` + `panic=immediate-abort`.
- Media: `<state_dir>/media/` has a `256 MiB` accounting cap (blob + `32 B` sidecar allowance; not
  filesystem blocks/inodes/RAM) and a `24 h` TTL; each blob has a `0600` SHA-256 sidecar verified on
  fetch. File writes/edits serialize across sessions via per-path `flock` under `<state_dir>/locks/`.
- Security model, trust boundaries, and accepted out-of-scope items:
  `SECURITY.md`.
- Phase-by-phase verification log with `file:line` evidence:
  `docs/walkthrough.md`.
- Agent-facing build/test quirks: `AGENTS.md`.
