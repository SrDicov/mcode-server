# Security Model — M-Code-Server

This document states the trust boundaries and fail-closed guarantees of `mcode-daemon`
(Phase 2 baseline). It is a threat model, not a claim of formal verification.

## Assets

- Provider API key (`MCODE_API_KEY` / `DEEPSEEK_API_KEY` / `OPENAI_API_KEY` / `~/.mcode/auth`, mode `0600`).
- Session state and WAL under `~/.mcode/` (`MCODE_STATE_DIR`), isolated from `~/.clarkode/`.
- Workspace files reachable only through the session `workdir`.
- Local control socket (`MCODE_SOCK` > `/run/mcode/control.sock` > `$XDG_RUNTIME_DIR/mcode/control.sock`, or `--standalone` in `/tmp`), mode `0600`.
- Host kernel/filesystem and future Telegram token (`TELEGRAM_BOT_TOKEN`, never loaded by `mcode-daemon`).

## Trust boundaries

1. **Untrusted repository / project config.** The repository being edited is untrusted.
   - Project `<workdir>/.mcode/config.json` overlays only `permissions` and `prompt_timeout_s`.
   - Project `hooks`, `plugins`, and `mcpServers` are ignored (counted only); executables are **global-only**.
   - File tools resolve paths through `openat2(workdir_fd, rel, RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS)`:
     `../` traversal, symlinks (including `/proc/self/root`), and absolute paths outside the workdir fail closed.
     Non-regular files are rejected; regular file reads/writes are capped at `8 MiB` (`H-5`).
   - `write_file` and `edit_file` write atomically (`tmp + fdatasync + rename + fsync(dir)`).
   - `write_file`/`edit_file` take an exclusive advisory `flock` on a per-target lock file
     (`<state_dir>/locks/<sha256(canonical workdir + rel path)>.lock`, dir `0700`); `edit_file` holds it
     across the entire read-modify-write, so concurrent sessions cannot lose each other's updates. A
     separate per-session `.lock` still pins session slots.

2. **Untrusted model output.** Provider SSE output is untrusted input.
   - Tool calls are parsed as typed JSON and executed only after permission/plan checks.
   - Plan mode (`plan.set on`) hard-denies `bash`, `write_file`, `edit_file`, `subagent`, and the **entire**
     MCP/plugin extension surface before permission evaluation or `--yolo` (`H-1`).
   - Unknown tool names return an error; recursion depth for `subagent` is capped at `1`.

3. **Untrusted subprocesses.** Every tool child (bash, MCP, plugins) is confined and scrubbed:
   - Environment is cleared then rebuilt excluding secret-name families (`KEY`, `TOKEN`, `SECRET`, `PASSWD`,
     `CRED`, `AUTH`, `DSN`, `DATABASE_URL`, etc.) (`H-3`).
   - Sandbox: `Landlock` (ABI up to v4, minimum v1 fail-closed), `seccomp-BPF` (`Seccomp: 2`),
     `PR_SET_NO_NEW_PRIVS`, `RLIMIT_FSIZE`, `RLIMIT_NPROC`/`RLIMIT_NOFILE`. Confinement failure exits `126`.
     `MCODE_NO_SANDBOX=1` is an explicit unsafe opt-out that skips Landlock/seccomp/no-new-privs/`RLIMIT_FSIZE`
     while keeping process-group creation and tree reaping; never enable it on untrusted tool input.
   - Process tree reaping: writable `cgroup.kill` when delegated (systemd), otherwise `pidfd_open` +
     `killpg(-pgid, SIGTERM -> 200ms -> SIGKILL)`; grandchildren do not survive (`c1`/`c2`).
   - Permissions are evaluated on `tool:subject` globs: `deny` always wins, `ask` prompts with bounded timeout.
     On timeout the default is **deny** (fail-closed), a `KIND_AUDIT` record is appended to the WAL, and the
     model receives a denied tool result.
   - `--yolo` auto-approves `ask` rules only; it never overrides `deny` or plan mode, and logs `KIND_AUDIT`.

4. **Untrusted adapters (mcd/1 clients).** Any local client able to connect to the Unix socket is treated as
   an untrusted adapter. The socket is `0600`; the daemon validates NDJSON frames (`64 KiB` inline cap),
   request ids, and typed parameters. Adapters never receive the provider API key or host environment.
   Telegram adapter access control is `TELEGRAM_ALLOWED_USERS` (no allow-all default; Phase 3).

   **4b. HTTP adapter (`mcode-http`).** Out-of-process OpenCode (`v1` + `v2`) HTTP/SSE adapter. Fails closed on
   non-loopback binds unless `MCODE_HTTP_PASSWORD` or `MCODE_HTTP_PASSWORD_FILE` (`0600`) is set; checks
   HTTP Basic / `?auth_token` credentials via constant-time SHA-256 comparison, emitting `WWW-Authenticate`
   only on missing or `navigate` `Sec-Fetch-Mode`. Self-confines after binding with seccomp (no exec) and
   Landlock read-only strictly on `<state_dir>/sessions/`, `<state_dir>/media/` and the configured `--workdir`,
   read-write only on a private `<state_dir>/titles/` directory (atomic `0600` OpenCode session-title sidecars,
   max 4096 B; never `sessions/`, `media/`, `--workdir`, or `<state_dir>/auth`)
   + Unix socket connect. `/api/fs/*` reads only under the canonical `--workdir`;
   `location[directory]` and `path` (absolute or relative) are canonicalized and must stay inside it
   (symlinks/`..` escaping → 404). Attachment uploads are capped at 8 files × 16 MiB per prompt, decoded
   only from `data:` URLs, and passed to the daemon as sealed `memfd`s via `media.ingest` (`SCM_RIGHTS`).

   **4c. Additional adapters.** `mcode-wa` (WhatsApp Web via `wa-rs`), `mcode-wa-cloud` (WhatsApp
   Cloud API webhook) and `mcode-tg-user` (Telegram MTProto via `grammers`) are separate processes
   speaking only `mcd/1`; `tokio`/`wa-rs`/`grammers`/libsql never enter `mcode-daemon` or
   `mcode-core`. All require an explicit allowlist (`WA_ALLOWED_JIDS`, `WA_CLOUD_ALLOWED_NUMBERS`,
   `TG_USER_ALLOWED_PEERS`; `*` is explicit allow-all). `mcode-wa`, `mcode-wa-cloud` and
   `mcode-tg-user` ignore groups and outgoing messages; `mcode-tg` is restricted by
   `TELEGRAM_ALLOWED_USERS` user ids (callbacks are owner-checked).
   `mcode-wa-cloud` binds loopback by default, requires `X-Hub-Signature-256` HMAC-SHA256 (via `ring`)
   over the raw body with `META_APP_SECRET` on POST, and constant-time compares the verification
   token; public TLS exposure is delegated to Tailscale Funnel/Cloudflare Tunnel/reverse proxy. Its
   HTTPS requests go only to the configured Graph base and media URLs returned by Graph metadata,
   carrying the configured Bearer token. Permission prompts in non-inline adapters use text
   commands (`/allow`, `/always`, `/deny`) bound to the requesting conversation; no auto-approval.

5. **Artifact IPC (`memfd_create` + `SCM_RIGHTS`).** Large artifacts (`> 16 KiB`) spill to `results/` and are
   passed as sealed memfds. Payloads are written with `write(2)` (never a live writable shared mapping) before
   sealing `F_SEAL_WRITE | F_SEAL_SHRINK | F_SEAL_GROW | F_SEAL_SEAL`. Both sender and receiver receive `EPERM`
   on subsequent `write(2)`, and on `mmap(PROT_WRITE | MAP_SHARED)`. Sizing rules use no `EBUSY` path.

6. **WAL and credentials.** `events.wal` records are CRC32C-verified; torn tails are ignored on replay.
   Auto-compaction at `MCODE_WAL_MAX_BYTES` (minimum accepted `4096`) is atomic: write to
   `events.wal.tmp` + `fdatasync` + `rename` + `fsync(dir)`. API keys are resolved from env or a `0600`
   auth file and are never placed in child environments, WAL records, or tool output.

## Out of scope (current phase)

- Remote network exposure: the daemon exposes only a local Unix socket and makes outbound HTTPS requests.
- Multi-user isolation: the daemon is single-UID; any process of the same UID with socket access is trusted
  at the transport boundary. Accepted limitations below assume that boundary.
- **Media quota/TTL limits:** `MediaStore` enforces a **global** `256 MiB` accounting cap on
  `<state_dir>/media/` (blob length + fixed `32 B` sidecar allowance per blob) and a `24 h` TTL by mtime
  (swept on init, insert, and fetch). Accounting ignores filesystem block rounding, inodes, temporary
  residue, and the in-memory `entries` index/RAM; `insert` rescans the media directory (`O(n)` per
  insert). Limits are not per-session; TTL is checked lazily on fetch and swept on init/insert, so an
  expired blob can remain on disk until the next operation. All assume the same-UID boundary.
- **Media integrity scope:** content is SHA-256 hashed into a `0600` `<id>.sha256` sidecar next to the
  `0600` blob; every fetch checks magic/size/mime, the in-memory entry, and the sidecar (missing or
  mismatched sidecar fails closed with `Internal`). Blob/sidecar opens use `O_NOFOLLOW` and the sidecar
  read is capped at 32 B; temp writes are `O_EXCL`. The media dir is `fsync`ed after sidecar rename. The
  WAL still persists `{id, mime, size}` without the checksum; same-UID deletion of both blob and sidecar
  is outside the boundary. Blobs persisted before checksum hardening (no sidecar) fail closed with
  `Internal "stored media checksum missing"` until re-ingested or expired.
- **Extractor temp dir:** created `0700` with a 64-bit random name under the system temp base
  (`TMPDIR`/`/tmp`; daemon env is trusted) outside the untrusted workdir; stdout/stderr files are
  `O_EXCL|O_NOFOLLOW` and inherited as open fds. Other UIDs cannot enter; same-UID processes are inside
  the trust boundary.
- **File-lock scope:** advisory `flock` only, with a `5 s` acquisition timeout (busy lock fails closed
  with `Timeout` instead of hanging the reactor). Scope is one `state_dir`: two daemons with different
  `--state-dir` values over the same workdir do not share locks, and a same-UID process that bypasses
  `fs_safe` and writes the file directly does not take the lock. Zero-byte lock files live under
  `<state_dir>/locks/` (`0700`) and accumulate per distinct edited path (not garbage-collected).
- **Scratch `IoSlot` allocation:** the reactor's scratch `IoSlot` (`80 KiB` anonymous `mmap`,
  `crates/mcode-daemon/src/memory.rs`) is allocated on demand when none is pooled; if `mmap` fails
  (address-space/VM exhaustion) the daemon aborts rather than replying with a typed error. Under
  memory exhaustion other allocations fail too; accepted as a process-level failure, not a trust
  boundary.
- **Remote HTTP TLS:** `mcode-http` speaks plain HTTP only; remote exposure requires Tailscale, an SSH
  tunnel, or a local TLS-terminating reverse proxy in front of `127.0.0.1:4096`. See `docs/opencode-compat.md`.
- **Unauthorized Telegram callbacks:** `callback_query` from a user outside `TELEGRAM_ALLOWED_USERS` is
  dropped without `answerCallbackQuery`. Telegram clients may show a spinner, but the bot makes no
  unauthenticated outbound API call that could be amplified.
- **RUSTSEC-2026-0620 (`curve25519-dalek 4.1.3` via `wa-rs-libsignal`):** the advisory affects the
  AVX-512 backend (for 4.1.3: nightly Rust plus a CPU exposing `avx512ifma`/`avx512vl`); no upstream fix
  is available yet (`cargo update -p curve25519-dalek --dry-run` → 0 packages). Several dependency
  paths pull it only through `mcode-wa`/`wa-rs-*` (WhatsApp Web adapter): the deployed binaries
  (`mcode-daemon`, `mcode-http`, `mcode-tg`, `mcode-acp`, `mcode-cli`, `mcode-shot`) have 0 occurrences
  in their dependency trees, the local host exposes neither AVX-512 flag, and default/CI builds use
  stable Rust. `mcode-wa` is not part of the currently deployed services (`docs/deploy-state.md`).
  Accepted risk until an upstream release.
- **Unmaintained transitive crates (`chrono 0.4.46`, `bincode 2.0.1`):** `cargo audit` reports
  warnings RUSTSEC-2026-0543 and RUSTSEC-2025-0141 (no safe upgrade available). Both are pulled
  transitively by `wa-rs`/`mcode-wa` (WhatsApp Web adapter); the deployed binaries listed above do not
  depend on them. Accepted upstream debt until `wa-rs` replaces them.
