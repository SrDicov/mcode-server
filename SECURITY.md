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
   - `flock(.lock)` is **per session**, not per file. Atomic writes prevent corruption, but two concurrent
     sessions editing the same file can still lose each other's updates (no file-level lock in the MVP).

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
   Landlock read-only strictly on `<state_dir>/sessions/` + Unix socket connect (never `<state_dir>/auth`).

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
- **Media disk quota/TTL:** `MediaStore` keeps every ingested blob under `<state_dir>/media/` (state dir is
  `0700`) with no per-ingest quota or expiry; a buggy or malicious client with socket access can fill disk.
- **Media integrity:** blobs are re-validated on fetch by magic, size, and mime/byte-length against the
  in-memory entry, but content is not checksummed. A same-magic/same-size on-disk tamper is not detected;
  WAL persists `{id, mime, size}`, not a SHA-256 (deviation from the original Phase 4 sketch).
- **Extractor temp-dir TOCTOU:** the temp dir is `0700`, 64-bit random, and files are created exclusively;
  a same-UID process racing the window between creating the dir and creating its files is out of the
  single-UID trust boundary.
- **File-level edit locks:** `flock(.lock)` is per session, not per file. Concurrent writes are atomic and
  never corrupt a file, but two sessions editing the same file can lose updates.
- **Remote HTTP TLS:** `mcode-http` speaks plain HTTP only; remote exposure requires Tailscale, an SSH
  tunnel, or a local TLS-terminating reverse proxy in front of `127.0.0.1:4096`. See `docs/opencode-compat.md`.
- **Unauthorized Telegram callbacks:** `callback_query` from a user outside `TELEGRAM_ALLOWED_USERS` is
  dropped without `answerCallbackQuery`. Telegram clients may show a spinner, but the bot makes no
  unauthenticated outbound API call that could be amplified.
