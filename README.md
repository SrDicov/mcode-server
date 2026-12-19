<p align="center">
  <img src="docs/assets/banner.svg" alt="M-Code-Server — headless coding-agent server" width="100%">
</p>

<p align="center">
  <a href="https://github.com/SrDicov/mcode-server/actions/workflows/ci.yml"><img src="https://github.com/SrDicov/mcode-server/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <img src="https://img.shields.io/badge/license-MIT-3b82f6?style=flat-square" alt="License: MIT">
  <img src="https://img.shields.io/badge/Rust-2024%20edition-black?style=flat-square&logo=rust&logoColor=white" alt="Rust 2024">
  <img src="https://img.shields.io/badge/core-no__std-0ea5e9?style=flat-square" alt="no_std core">
  <img src="https://img.shields.io/badge/release-static%20musl-14b8a6?style=flat-square" alt="static musl">
  <img src="https://img.shields.io/badge/sandbox-Landlock%20%2B%20seccomp-6366f1?style=flat-square" alt="Landlock + seccomp">
  <img src="https://img.shields.io/badge/platform-Linux-64748b?style=flat-square&logo=linux&logoColor=white" alt="Linux">
</p>

<p align="center">
  <strong>Headless coding-agent server for a single Linux UID.</strong><br>
  A single-threaded <code>epoll</code> daemon speaking typed NDJSON (<code>mcd/1</code>) over a Unix socket,
  with fail-closed tool sandboxing and out-of-process adapters for OpenCode, ACP, Telegram and WhatsApp.
</p>

---

## Why M-Code-Server

- **Zero async runtime in the daemon.** Sans-IO TLS, `epoll` reactor, POD slabs, fixed-width wire layouts, deterministic errors. No `tokio`, no `hyper`, no GC, no runtime surprises.
- **Small by construction.** `mcode-core` is `#![no_std]` with **zero runtime dependencies**. Release artifacts are static PIE musl, size-first (`opt-level = "z"`, fat LTO, `panic = "abort"`, stripped) — the daemon ELF stays under the **1,887,436 B** gate.
- **Secure defaults.** Tool children run confined with Landlock, seccomp, `no_new_privs`, rlimits and cgroup/pidfd reaping. Writes are atomic; file edits hold per-path `flock`; media blobs are SHA-256 verified and TTL-bound.
- **Honest surfaces.** Every exposed endpoint is either real or fails closed with a typed `501 E_UNSUPPORTED` and a rationale. No fake empty lists, no fake `204`.
- **One daemon, many frontends.** Talk to it from `mcode-cli`, OpenCode Mobile/TUI (HTTP v1 + v2 + SSE), ACP editors, Telegram (bot and userbot), or WhatsApp (Web and Cloud API).

## Architecture

```mermaid
flowchart LR
    subgraph Clients["Clients"]
        PHONE["OpenCode Mobile / TUI"]
        ACP["ACP editors · Fx · DSH"]
        TG["Telegram"]
        WA["WhatsApp"]
        CLI["mcode-cli"]
    end

    subgraph Adapters["Out-of-process adapters"]
        HTTP["mcode-http<br/>v1 + v2 · SSE"]
        MCACP["mcode-acp<br/>JSON-RPC stdio"]
        TGAD["mcode-tg · mcode-tg-user"]
        WAAD["mcode-wa · mcode-wa-cloud"]
    end

    SOCK(["mcd/1<br/>Unix socket · NDJSON"])

    subgraph Daemon["mcode-daemon"]
        REACTOR["epoll reactor<br/>sessions · WAL · queue"]
        SANDBOX["tool sandbox<br/>Landlock · seccomp · rlimits"]
        MEDIA["media store<br/>SHA-256 · TTL · memfd"]
        MCP["stdio MCP client"]
    end

    PROVIDERS["OpenAI-compatible providers"]
    TOOLS["bash · git · file tools<br/>pdftotext · ffmpeg · grim"]

    PHONE --> HTTP
    ACP --> MCACP
    TG --> TGAD
    WA --> WAAD
    CLI --> SOCK
    HTTP --> SOCK
    MCACP --> SOCK
    TGAD --> SOCK
    WAAD --> SOCK
    SOCK --> REACTOR
    REACTOR --> SANDBOX --> TOOLS
    REACTOR --> MEDIA
    REACTOR -. MCP tools .-> MCP
    REACTOR -. sans-IO TLS .-> PROVIDERS
```

All adapters are separate processes that self-confine (Landlock read-only + seccomp) after reading their configuration. Only `mcode-daemon` talks to providers and executes confined tools.

## Crates

| Crate | Role |
|---|---|
| `mcode-core` | `#![no_std]`, zero runtime deps: `mcd/1` codecs, POD state slabs, WAL codec, SSE scanner, model capability logic |
| `mcode-daemon` | `epoll` reactor, sessions/WAL, provider client (sans-IO TLS), tools, sandbox, media store, stdio MCP client |
| `mcode-cli` | stdio `mcd/1` client (`ask`, `models`, `sessions`, `health`, `doctor`, `migrate`) |
| `mcode-shot` | screenshot helper (`grim`/`scrot`), memfd/`SCM_RIGHTS` delivery, cgroup cap |
| `mcode-http` | out-of-process OpenCode HTTP adapter (`v1` + `v2` + SSE, pairing, attachments, MCP panel) |
| `mcode-acp` | out-of-process ACP (Agent Client Protocol v1) stdio JSON-RPC server |
| `mcode-tg` | out-of-process Telegram bot adapter (commands, media, voice/ASR, inline permissions, MarkdownV2) |
| `mcode-wa` | out-of-process WhatsApp Web/userbot adapter (`wa-rs` 0.2, QR pairing, SQLite session) |
| `mcode-wa-cloud` | out-of-process WhatsApp Cloud API webhook adapter (HMAC-SHA256, Graph API) |
| `mcode-tg-user` | out-of-process Telegram userbot (MTProto via `grammers`, text baseline) |
| `tear-mbt` | out-of-process model-behavior test (own `[workspace]`, not a root member) |

## Quick start

Stable toolchain workspace gates:

```sh
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo test --release -p mcode-core -- --ignored   # 3 x 1M-iteration fuzzers
cargo check --lib -p mcode-core --target x86_64-unknown-none
cargo check --lib -p mcode-core --target aarch64-unknown-linux-musl
```

Run the daemon:

```sh
cargo run -p mcode-daemon -- --sock /tmp/mcode.sock --workdir "$PWD"
```

- Socket resolution: `--sock` > `MCODE_SOCK` > `/run/mcode/control.sock` (if writable) > `$XDG_RUNTIME_DIR/mcode/control.sock` > `/tmp/mcode-<uid>/control.sock`.
- State: `~/.mcode/` (`MCODE_STATE_DIR`). `--standalone` isolates socket/state under `/tmp/mcode-test-<pid>*` and never touches `~/.mcode` or `XDG_RUNTIME_DIR`.
- Providers and models live in `config.json` (`providers[]`, `default_provider`); there are no `--base-url`/`--model` flags.
- Effort: `--effort` or `MCODE_EFFORT` (`low|medium|high`, default `medium`).
- Model metadata is discovered from each provider's `GET /v1/models` and public catalog on the first `model.list` (`MCODE_DISCOVER=0` disables it).
- Config: `MCODE_CONFIG` (non-empty) disables the project overlay; otherwise `$XDG_CONFIG_HOME/mcode/config.json` or `~/.config/mcode/config.json`.
- Project `<workdir>/.mcode/config.json` is untrusted: only `permissions` and `prompt_timeout_s` are overlaid; project `hooks`/`plugins`/`mcpServers` are counted and ignored.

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
`MCODE_NO_SANDBOX=1` explicitly disables the tool-child Landlock/seccomp sandbox (unsafe; see [`SECURITY.md`](SECURITY.md)).

Static musl release builds use nightly `build-std` + `panic=immediate-abort`; the measurement and deployment commands are in [`docs/deploy-state.md`](docs/deploy-state.md), [`AGENTS.md`](AGENTS.md) and [`BENCH.md`](BENCH.md).

## Adapters

| Surface | Crate | Highlights | Docs |
|---|---|---|---|
| OpenCode HTTP `v1` + `v2` + SSE | `mcode-http` | OpenCode Mobile, TUI and `opencode --server`; pairing QR/link; attachments; persistent titles; `GET /api/mcp` real panel | [`docs/opencode-compat.md`](docs/opencode-compat.md) |
| ACP v1 (stdio JSON-RPC) | `mcode-acp` | `initialize`, `session/*`, `prompt`, permissions; streaming mapped to `agent_message_chunk` / `agent_thought_chunk` | [`docs/agent-harness-compat.md`](docs/agent-harness-compat.md) |
| Telegram bot | `mcode-tg` | commands, media, STT/ASR, inline permissions, MarkdownV2 pacing | [Telegram section](#telegram-bot-mcode-tg) |
| WhatsApp Web / userbot | `mcode-wa` | QR pairing, persistent session, text/media via `media.ingest` + `SCM_RIGHTS` | [WhatsApp Web](#whatsapp-web-mcode-wa) |
| WhatsApp Cloud API | `mcode-wa-cloud` | HMAC-SHA256 webhook, Graph API replies, media bridge | [WhatsApp Cloud](#whatsapp-cloud-api-mcode-wa-cloud) |
| Telegram userbot | `mcode-tg-user` | MTProto via `grammers`, private allowed peers, text baseline | [Telegram userbot](#telegram-userbot-mcode-tg-user) |

### Telegram bot (`mcode-tg`)

```sh
export TELEGRAM_BOT_TOKEN=...
export TELEGRAM_ALLOWED_USERS=12345678,87654321   # mandatory; "*" is explicit allow-all
export MCODE_SOCK=/tmp/mcode.sock
cargo run -p mcode-tg
```

Optional: `TELEGRAM_API_BASE`, `TELEGRAM_POLL_TIMEOUT_S`, `STT_API_URL`,
`STT_API_KEY`, `STT_MODEL`, `STT_REQUEST_FORMAT` (`multipart`|`json`),
`STT_LANGUAGE`. Voice/audio uses the first configured provider's ASR
(`POST /v1/tools/asr`) with the Whisper-compatible override; text-only models
receive images OCR/described via `deepseek-flash` (`DEEPSEEK_OCR_MODEL`
override), image-capable models receive media natively.

Commands: `/sessions`, `/session`, `/new`, `/abort`, `/rename`, `/model`,
`/plan`, `/build`, `/effort`, `/undo`, `/compact`, `/status`, `/help`.
Photos/PDF/audio use `media.ingest`; reasoning/progress streams into a temporary
message replaced on completion; final MarkdownV2 is split by heading sections
(`<= 2400` UTF-16 units each).

### WhatsApp Web (`mcode-wa`)

```sh
export WA_ALLOWED_JIDS=5491112345678   # mandatory comma list or explicit *
export MCODE_WA_DB="$HOME/.mcode/wa/session.db"
cargo run -p mcode-wa
```

First run prints a terminal QR on stderr (no `qrencode` required). Session
persists in `MCODE_WA_DB`; text, image, PDF and audio use `media.ingest` over
`SCM_RIGHTS`; text-only models use ASR/vision OCR; disallowed senders and
groups are ignored. Text commands: `/allow <id>`, `/always <id>`, `/deny <id>`,
`/cancel`.

### WhatsApp Cloud API (`mcode-wa-cloud`)

```sh
export META_VERIFY_TOKEN=...
export META_APP_SECRET=...
export META_ACCESS_TOKEN=...
export META_PHONE_NUMBER_ID=...
export WA_CLOUD_ALLOWED_NUMBERS=5491112345678   # mandatory comma list or explicit *
export MCODE_WA_CLOUD_BIND=127.0.0.1:4097
cargo run -p mcode-wa-cloud
```

Requires a public HTTPS webhook (Tailscale Funnel, Cloudflare Tunnel or reverse
proxy) forwarding to the local loopback bind. `GET /webhook` answers Meta
verification; `POST /webhook` validates `X-Hub-Signature-256` HMAC-SHA256 over
the raw body. Replies use Graph API v20.0 (`META_GRAPH_BASE` /
`META_API_VERSION` overridable). Cloud text splits at 4000 chars; attachments
bridge through `media.ingest`; prompts stay below the 64 KiB `mcd/1` line limit.

### Telegram userbot (`mcode-tg-user`)

```sh
export TG_USER_API_ID=...        # my.telegram.org
export TG_USER_API_HASH=...
export TG_USER_ALLOWED_PEERS=123456789   # mandatory allowed Telegram user ids or *
export TG_USER_SESSION="$HOME/.mcode/tg-user/session.db"
export TG_USER_PHONE=+...        # first login only (or interactive prompt)
export TG_USER_LOGIN_CODE=...    # first login only; 2FA: TG_USER_PASSWORD
cargo run -p mcode-tg-user
```

Private chats from allowed user ids only; groups ignored. Permissions use the
same text commands (`/allow`, `/always`, `/deny`, `/cancel`). `--mock-stdio`
runs the bridge without MTProto for loopback tests.

### OpenCode HTTP (`mcode-http`)

Exposes OpenCode API `v1` and `v2` over HTTP/SSE for `opencode-mobile`, the
official OpenCode app and `opencode --server <url>`:

```sh
export MCODE_HTTP_PASSWORD=...   # optional on 127.0.0.1; mandatory on non-loopback binds
# optional: MCODE_HTTP_RATE_LIMIT (default 60 req/min per peer IP; SSE /api/event exempt)
cargo run -p mcode-http -- --bind 127.0.0.1:4096 --sock /tmp/mcode.sock --workdir "$PWD"
```

Pairing for the official app (QR / one-time link, 300 s single-use):

```sh
MCODE_HTTP_BIND=100.125.0.87:4096 MCODE_HTTP_PASSWORD_FILE=~/.config/mcode/http.pass \
  mcode-http --pair
```

Reads `<state_dir>/sessions/*/events.wal` and `<state_dir>/media/*.bin` under
Landlock read-only (`sessions/` and `media/` only, never `<state_dir>/auth`) +
seccomp no-exec; attachments (`files` data URLs, max 8 × 16 MiB) are forwarded
to the daemon as sealed memfds. TLS belongs on Tailscale, SSH tunnel or a reverse
proxy. Full endpoint table, compatibility matrix and fail-closed `501` surface
list: [`docs/opencode-compat.md`](docs/opencode-compat.md).

### ACP adapter (`mcode-acp`)

Out-of-process Agent Client Protocol v1 server (NDJSON JSON-RPC on stdin/stdout)
bridging ACP clients (editors, `dsh-subagent-acp`, ...) to a running daemon:

```sh
MCODE_SOCK=/run/mcode/control.sock mcode-acp
```

Methods: `initialize`, `session/new|list|load|resume|close|prompt|set_mode|set_config_option`;
notifications `session/update`, `session/cancel`; server request
`session/request_permission`. Limits: daemon tools stay confined to the daemon's
global `--workdir`; non-empty `mcpServers`/`additionalDirectories` are rejected
(`-32602`); prompt blocks are text-only; `session/load` replays WAL history;
`session/close` unloads without deleting WAL. Details:
[`docs/agent-harness-compat.md`](docs/agent-harness-compat.md).

## Protocol and API surface

- **`mcd/1`** is typed NDJSON (`\n`), inline frame cap `64 KiB`, large tool
  results spill to `results/` and sealed `memfd` + `SCM_RIGHTS`. Active methods
  include `hello`, `health`, `logs.tail`, `audit.tail`, `metrics.snapshot`,
  session lifecycle (`open/create/list/remove/close/rename/compact/undo/undo_to/clear/messages/fork/queue.list`),
  `turn.send/cancel`, `model.list/get/set`, `effort.set`,
  `permissions.get/reply`, `media.ingest/fetch` and `mcp.list`. The wire contract
  is [`crates/mcode-core/MCD_SCHEMA.md`](crates/mcode-core/MCD_SCHEMA.md).
- **OpenCode HTTP** implements `v1` + `v2` core flows (chat, sessions, fork,
  revert, compact, inbox, titles, attachments, `GET /api/session/:id/context`,
  `GET /api/mcp`) and returns typed `501 E_UNSUPPORTED` for advanced surfaces
  that need new daemon primitives. MCP runtime add/remove/connect/disconnect
  likewise return `501`; MCP configuration is static and servers start per
  session tool context.
- **`POST /api/session/:id/shell`** returns typed `501 E_UNSUPPORTED` directing
  clients to `POST /api/session/:id/prompt` with the `bash` tool.

## Security model

- Single UID daemon; state in `~/.mcode/` (`0700`), control socket `0600`.
- Tool children: Landlock + seccomp + `no_new_privs` + rlimits + cgroup/pidfd
  reaping. `openat2` resolves file tools beneath `workdir` with
  `RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS`; non-regular files rejected; file
  writes capped at 8 MiB and atomic (`tmp + fdatasync + rename + fsync(dir)`).
- Per-target `flock` around read-modify-write prevents lost concurrent edits.
- Media: 16 MiB per blob, 256 MiB global accounting cap, 24 h TTL, `0600`
  SHA-256 sidecar verified on fetch; missing sidecar fails closed.
- HTTP auth: Basic `opencode:<password>` or paired token; non-loopback bind
  requires a password; per-IP rate limit; secrets never read by adapter tool
  children after self-confinement.
- Full threat model, trust boundaries and accepted out-of-scope items:
  [`SECURITY.md`](SECURITY.md).

## Performance and verification

| Gate | Ceiling |
|---|---:|
| Cold idle USS | `<= 1,228 KiB` |
| Warm idle loopback RSS | `<= 1,740 KiB` |
| Warm idle real-TLS RSS | `<= 1,689 KiB` |
| Active-session ΔUSS | `<= 240 KiB` |
| `mcode-daemon` ELF | `<= 1,887,436 B` |

`./scripts/measure_mem.sh` builds the static musl binaries, runs the daemon
under reproducible ASLR-off sampling and prints `MEMORY_GATES_PASS`.
`./scripts/measure_shot.sh` gates `mcode-shot`, and
`./scripts/smoke_aarch64.sh` validates the aarch64 musl binaries under qemu-user
(`AARCH64_QEMU_PASS`). History, `smaps` breakdown and methodology:
[`BENCH.md`](BENCH.md).

Out-of-process model test:

```sh
cargo build -p mcode-daemon -p mcode-cli -p mcode-tg -p mcode-http -p mcode-acp
cargo run --manifest-path tear-mbt/Cargo.toml   # TEAR_MBT_PASS
```

CI (`.github/workflows/ci.yml`) runs fmt, clippy `-D warnings`, workspace tests,
3 × 1M-iteration fuzzers, `no_std` cross-checks, `tear-mbt`, x86_64 + aarch64
musl release builds, ELF size gates and the aarch64 qemu smoke.

## Documentation

| Document | Contents |
|---|---|
| [`docs/walkthrough.md`](docs/walkthrough.md) | Phase log with `file:line` evidence and verification history |
| [`docs/opencode-compat.md`](docs/opencode-compat.md) | OpenCode HTTP v1/v2 endpoint mapping, pairing and 501 matrix |
| [`docs/agent-harness-compat.md`](docs/agent-harness-compat.md) | Compatibility matrix across OpenCode, Pi, Fx, Claude Code, Antigravity, DSH |
| [`docs/deploy-state.md`](docs/deploy-state.md) | Real deployment state on Void+runit, Tailscale HTTP, verification and redeploy |
| [`deploy/README.md`](deploy/README.md) | systemd / nftables / runit templates |
| [`crates/mcode-core/MCD_SCHEMA.md`](crates/mcode-core/MCD_SCHEMA.md) | Frozen `mcd/1` wire contract |
| [`BENCH.md`](BENCH.md) | Memory footprint, reproducible measurements and history |
| [`SECURITY.md`](SECURITY.md) | Threat model, trust boundaries and fail-closed guarantees |
| [`AGENTS.md`](AGENTS.md) | Agent-facing build gates, quirks and invariants |
| [`CONTRIBUTING.md`](CONTRIBUTING.md) | Contribution rules, gates and review expectations |

## License

MIT — see [`LICENSE`](LICENSE).
