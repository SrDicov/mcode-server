# M-Code-Server

Rust 2024 workspace: headless agent server built from `/mnt/disk-c/Proyectos/clarkode`
(keep `clarkode` unmodified; `opencode` is conceptual reference only). No git
remote is configured; GitHub Actions runs only after pushing to a remote.

Start with `README.md` (build/run/deploy). Deep docs: `docs/walkthrough.md`
(phase log with `file:line` evidence), `BENCH.md` (memory history),
`SECURITY.md` (threat model + accepted out-of-scope limits),
`deploy/README.md` (systemd/nft), `crates/mcode-core/MCD_SCHEMA.md` (frozen
`mcd/1` wire contract), `docs/opencode-compat.md` (`mcode-http` OpenCode API mapping).

## Workspace layout

- `crates/mcode-core` — `#![no_std]` contracts, POD slabs, WAL codec, SSE scanner, `mcd/1` framing.
- `crates/mcode-daemon` — epoll + sans-IO TLS daemon (`main` entrypoint, `reactor` loop).
- `crates/mcode-cli` — stdio `mcd/1` client plus Clarkode WAL migrator.
- `crates/mcode-tg` — out-of-process Telegram adapter (`mcd/1` client, MarkdownV2, pacing, callbacks).
- `crates/mcode-http` — out-of-process OpenCode (`v1` + `v2`) HTTP/SSE adapter (`poll(2)` reactor, read-only WAL; persistent OpenCode titles in `<state_dir>/titles/`).
- `crates/mcode-acp` — out-of-process ACP (Agent Client Protocol v1) stdio JSON-RPC server over `mcd/1`.
- `tear-mbt` — separate crate with its own `[workspace]`, **not** a root member.

## Gates (run before calling work done)

```sh
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo test --release -p mcode-core -- --ignored   # 3 x 1M-iteration fuzzers
cargo check --lib -p mcode-core
cargo check --lib -p mcode-core --target x86_64-unknown-none
cargo check --lib -p mcode-core --target aarch64-unknown-linux-musl
```

The two cross-target checks are the real `no_std` gate; both targets are
installed. `cargo test --workspace` does **not** run `tear-mbt`.

Single test: `cargo test -p mcode-daemon <filter>` (also `-p mcode-core`,
`-p mcode-tg`, `-p mcode-http`, `-p mcode-acp`). `mcode-daemon`, `mcode-shot`,
`mcode-tg`, and `mcode-http` are binaries with tests inside `src/main.rs`
(`mcode-http` also has `tests/http.rs`); `mcode-acp` has `tests/acp.rs`; `--lib`
does not exist for them.

Scripts are POSIX `sh`/`bash`: `shellcheck scripts/*.sh` and `bash -n` before
changing them. CI runs these gates plus `tear-mbt`, the musl build, and the
aarch64 qemu smoke; Actions are pinned by commit SHA, so do not bump them
casually.

## Out-of-process model test (`tear-mbt`)

Drives real binaries against a loopback mock OpenAI server; no network, no TTY.

```sh
cargo build -p mcode-daemon -p mcode-cli -p mcode-tg -p mcode-http -p mcode-acp
cargo run --manifest-path tear-mbt/Cargo.toml   # prints TEAR_MBT_PASS
```

It asserts on `target/debug/{mcode-daemon,mcode-cli,mcode-tg,mcode-http}`; override with
`MCODE_MBT_TARGET_DIR`. Rebuild the binaries after daemon/CLI/adapter changes.

## Cross build (aarch64 musl)

Release cross-build needs **zig 0.13.0** (CI pin; sha256
`d45312e61ebcc48032b77bc4cf7fd6915c11fa16e4aad116b66c9468211230ea`) on `PATH`
and nightly `build-std`. `scripts/zigcc-aarch64.py` rewrites rustc's flags for
zig (`-static-pie` → `-static -pie`, drops `-mfix-cortex-a53-843419`).

```sh
CC_aarch64_unknown_linux_musl=$PWD/scripts/zigcc-aarch64.sh \
CARGO_TARGET_AARCH64_UNKNOWN_LINUX_MUSL_LINKER=$PWD/scripts/zigcc-aarch64.sh \
AR_aarch64_unknown_linux_musl="zig ar" \
RUSTFLAGS="-Zunstable-options -Cpanic=immediate-abort" \
cargo +nightly -Zunstable-options -Z build-std=std,panic_abort \
  build --release --target aarch64-unknown-linux-musl \
  -p mcode-daemon -p mcode-cli -p mcode-tg -p mcode-shot -p mcode-http -p mcode-acp
./scripts/smoke_aarch64.sh   # qemu-user; prints AARCH64_QEMU_PASS
```

The `cargo check --lib ... --target aarch64-unknown-linux-musl` gate uses the
stable target and does not need zig; only the release build does.

## Test quirks

- `cargo test --release --workspace` works; use it when stress-checking flakes.
- Media tests write 16 MiB fixtures under `/tmp`; if tests fail with `ENOSPC`,
  `rm -rf /tmp/mcode-media-test-*`. `/tmp` here is a small tmpfs.
- `panic = "immediate-abort"` plus a closed/broken stdout (e.g. `grep -q` in a
  pipe) raises SIGTRAP under qemu: capture output in a variable before
  asserting in scripts.

## Memory measurement

```sh
./scripts/measure_mem.sh                 # builds musl release, ASLR off
MCODE_SKIP_BUILD=1 ./scripts/measure_mem.sh
```

Requires `python3`, `setarch`, and the `x86_64-unknown-linux-musl` target.
Gate defaults (env-overridable): cold USS `1228 KiB` (1.2 MiB), warm loopback RSS
`1740 KiB`, warm real-TLS RSS (`api.deepseek.com` POST without key → 401)
`1689 KiB` (1.65 MiB), active-session ΔUSS `240 KiB`, `tg_idle` USS `8192 KiB`,
`http_idle` USS `8192 KiB`, `acp_idle` USS `8192 KiB`, ELF `1887436 B`. ASLR is disabled by
default for determinism (`MCODE_ASLR=1` samples ASLR on). Never run a second
`mcode-daemon` concurrently during measurement — shared clean ELF pages depress
USS. Ceilings are met with nightly `build-std` + `panic=immediate-abort`; a
stable-toolchain build may exceed them. Full history, `smaps` breakdown, and
per-phase budgets: `BENCH.md`. Remaining accepted limitations: `SECURITY.md`.

```sh
./scripts/measure_shot.sh                 # musl mcode-shot: VmHWM/no-display gates
MCODE_SKIP_BUILD=1 ./scripts/measure_shot_cgroup.sh  # delegated cgroup v2 runtime gate
./scripts/smoke_aarch64.sh                # aarch64 musl binaries under qemu-user (after aarch64 build)
```

`measure_mem.sh` builds daemon/cli/tg/http and `measure_shot.sh` builds shot unless
`MCODE_SKIP_BUILD=1`. The cgroup gate needs a real delegated cgroup v2 subtree:
run it under `docker run --privileged --cgroupns private` (plain `--memory` is
ignored on this host). It asserts a 60 MiB fake capture dies under
`memory.max=50 MiB` (`oom_shot_rc=4`, `shot_cgroup_oom_kill_enforced=1`) and
prints `CGROUP_DELEGATED_PASS`.

## Architecture invariants

- `mcode-core` stays `#![no_std]` + `#![deny(unsafe_code)]` with zero runtime
  deps. Never add `extern crate alloc` or import `alloc::*`; test-only `std` and
  `tear-pbt` live behind `#[cfg(test)]`.
- Media (`mcode-daemon/src/media.rs`): `MAX_MEDIA_BYTES = 16 MiB` per blob, global
  `<state_dir>/media/` accounting cap `256 MiB` (blob + `32 B` sidecar allowance,
  not blocks/inodes/RAM), `24 h` TTL by mtime, SHA-256 in a `0600` `<id>.sha256`
  sidecar verified on fetch (missing sidecar fails closed), extractor temp dir
  `0700` under system temp (not workdir). File tools take per-path `flock` on
  `<state_dir>/locks/<sha256(root+rel)>.lock` (5 s retry timeout) across edit
  read-modify-write; lock scope is per `state_dir`.
- POD layouts are fixed-width (`u8`/`u16`/`u32`/`u64`/`i32`, never `usize`):
  `SessionSlot` 128 B `align(64)`, `FdEntry` 8 B, `WalRecordHeader` 32 B. Size
  asserts in `slot.rs`/`wal.rs` must keep passing.
- `mcode-core::wal` `RecordKind` discriminants are append-only for `VERSION = 1`
  and never recycled; breaking layout bumps `VERSION` with explicit migration.
- `mcd/1` is NDJSON (`\n`) with typed codecs (`crates/mcode-core/MCD_SCHEMA.md`,
  no `serde_json::Value` on hot paths). Inline `mcd/1` JSON-line frames cap at
  `MAX_MCD_LINE = 64 KiB`; tool results up to `INLINE_LIMIT = 16 KiB` stay
  inline, larger ones spill to `results/` and `memfd_create` + `SCM_RIGHTS`
  (`write(2)`/`munmap` before `F_SEAL_WRITE`). Changing a frame or result shape
  means updating `MCD_SCHEMA.md` in the same change; it is the wire contract.
- Release profile is size-first (`opt-level = "z"`, fat LTO, `panic = "abort"`,
  stripped): daemon code cannot rely on unwinding.
- `MAX_SESSIONS = 32` in `mcode-daemon::session`; over 32 concurrent open sessions
  fails closed with `E_BUSY`. On-disk closed sessions stay unlimited.
- MCP status (`mcode-daemon::mcp`): `startup_errors` is a `BTreeMap<server, err>`;
  `mcp_status_rows`/`server_state` call `try_wait()` on each live client so an
  idle dead child reports `failed`; on leader exit `poll_alive` peeks with
  `waitid(WNOWAIT)` and sweeps the process group (`kill(-pid, SIGKILL)`) before
  `try_wait`; `McpClient::Drop` skips `kill(-pid)` once the child was reaped.
  Production `mcode-daemon` uses no `serde_json::Value` (parse catalogs/
  `--describe`/args with `mcode_core::json_scan::JsonCursor`, which validates
  RFC 8259 escapes/numbers strictly).

## Runtime / config contract

- Daemon flags: `--sock`, `--state-dir`, `--standalone`, `--yolo`, `--workdir`,
  `--effort low|medium|high`. Env: `MCODE_EFFORT`, `MCODE_STATE_DIR`,
  `MCODE_SOCK`, `MCODE_WORKDIR`, `MCODE_DISCOVER` (`0` disables catalog discovery).
- CLI: `mcode-cli [--sock PATH] <ask|models|sessions|health|doctor|migrate>`.
  `ask` without a TTY fails closed unless `--yolo`; `migrate --from <clarkode> --to <mcode>`.
- `--standalone` isolates socket/state under `/tmp/mcode-test-<pid>` and must not
  touch `~/.mcode` or `XDG_RUNTIME_DIR`.
- State dir is `~/.mcode/` (`MCODE_STATE_DIR`), isolated from `~/.clarkode/`
  (`CLARKODE_STATE_DIR` is only the migrator source).
- ACP adapter: `mcode-acp` (stdio JSON-RPC NDJSON, `protocolVersion = 1`). Socket
  from `MCODE_SOCK`, else `/run/mcode/control.sock`, `XDG_RUNTIME_DIR/mcode/control.sock`,
  `/tmp/mcode-<uid>/control.sock`. ACP `sessionId` is the `mcd/1` session name
  (`[A-Za-z0-9._-]`, `acp-<pid>-<n>` on `session/new`). `cwd` is validated as an
  absolute path but tools stay confined to the daemon's global `--workdir`;
  non-empty `mcpServers`/`additionalDirectories` are rejected (`-32602`).
- Providers are declared in `config.json` `providers[]` (`id`, `name`,
  `base_url`, `api_key`/`api_key_env`, `models[]` with optional
  `context`/`output`/`vision`); `default_provider` picks the default model. There
  are no `--base-url`/`--model` flags and no `MCODE_BASE_URL/MODEL/MODELS/API_KEY/
  OFFICIAL_*` env. The daemon discovers model metadata from each provider's
  `GET /v1/models` + public catalog on the first `model.list` (best effort).
- Config: `MCODE_CONFIG` (non-empty) wins and **disables** project overlay;
  otherwise `$XDG_CONFIG_HOME/mcode/config.json` / `~/.config/mcode/config.json`.
  Project `<workdir>/.mcode/config.json` is untrusted: only `permissions` and
  `prompt_timeout_s` are overlaid; project `hooks`/`plugins`/`mcpServers` are
  counted and ignored (global-only).
- Frozen contract decisions: monotonic `seq` with `sent_offset` coalescing
  (`seq > last_seq`) in `mcode-core/src/mcd.rs`; `turn_buf` retention
  `TURN_BUF_TTL_MS = 60_000` and `MAX_QUEUE = 4` (no `IoSlot` reserved while
  queued) in `mcode-core/src/lib.rs`.

## Deploy templates

`deploy/systemd/` and `deploy/nftables/` are templates, not applied by tests:
daemon listens on `/run/mcode/control.sock` (`mcode-tg` and `mcode-http` use
`MCODE_SOCK=/run/mcode/control.sock`). Validate edits with
`systemd-analyze verify deploy/systemd/*.service` and
`nft -c -f deploy/nftables/mcode.nft`; see `deploy/README.md`.
