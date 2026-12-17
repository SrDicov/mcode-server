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
| `mcode-tg` | out-of-process Telegram adapter (`mcd/1` client) |
| `mcode-http` | out-of-process OpenCode (`v1` + `v2`) HTTP/SSE adapter |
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
export MCODE_API_KEY=...          # or DEEPSEEK_API_KEY / OPENAI_API_KEY, or ~/.mcode/auth (0600)
cargo run -p mcode-daemon -- --sock /tmp/mcode.sock --workdir "$PWD"
```

- Socket resolution: `--sock` > `MCODE_SOCK` > `/run/mcode/control.sock` (if writable) >
  `$XDG_RUNTIME_DIR/mcode/control.sock` > `/tmp/mcode-<uid>/control.sock`.
- State: `~/.mcode/` (`MCODE_STATE_DIR`). `--standalone` isolates socket/state
  under `/tmp/mcode-test-<pid>*` and never touches `~/.mcode` or `XDG_RUNTIME_DIR`.
- Provider defaults: `https://api.deepseek.com`, model `deepseek-chat`, effort
  `medium` (`--base-url`, `--model`, `--effort`, or `MCODE_BASE_URL`,
  `MCODE_MODEL`, `MCODE_EFFORT`).
- Config: `MCODE_CONFIG` (non-empty) disables the project overlay; otherwise
  `$XDG_CONFIG_HOME/mcode/config.json` or `~/.config/mcode/config.json`.
  `<workdir>/.mcode/config.json` is untrusted: only `permissions` and
  `prompt_timeout_s` are honored.

Client:

```sh
mcode-cli --sock /tmp/mcode.sock doctor
mcode-cli --sock /tmp/mcode.sock ask "list the files here"
mcode-cli --sock /tmp/mcode.sock migrate --from ~/.clarkode --to ~/.mcode
```

`ask` fails closed without a TTY unless `--yolo`.

## Telegram adapter

```sh
export TELEGRAM_BOT_TOKEN=...
export TELEGRAM_ALLOWED_USERS=12345678,87654321   # mandatory; "*" is explicit allow-all
export MCODE_SOCK=/tmp/mcode.sock                 # default: MCODE_SOCK, /run/mcode/control.sock if present, XDG_RUNTIME_DIR, /tmp/mcode-<uid>
cargo run -p mcode-tg
```

Optional: `TELEGRAM_API_BASE`, `TELEGRAM_POLL_TIMEOUT_S`. The adapter reads its
config, then self-confines (Landlock read-only + seccomp no-exec) before
polling. It never sees the provider API key.

## HTTP / OpenCode API adapter

Exposes both OpenCode API generations (`v1` root routes and `v2` `/api/*` routes)
over plain HTTP/SSE for `opencode-mobile` and `opencode --server <url>`:

```sh
export MCODE_HTTP_PASSWORD=...   # optional on 127.0.0.1; mandatory on non-loopback binds
# optional: MCODE_HTTP_RATE_LIMIT (default 60 req/min per peer IP; SSE /api/event exempt)
cargo run -p mcode-http -- --bind 127.0.0.1:4096 --sock /tmp/mcode.sock --workdir "$PWD"
```

Reads `<state_dir>/sessions/*/events.wal` under Landlock read-only (`sessions/` only,
never `<state_dir>/auth`) + seccomp no-exec; TLS belongs on Tailscale, SSH tunnel, or
reverse proxy. Full endpoint table and caveats: `docs/opencode-compat.md`.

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
