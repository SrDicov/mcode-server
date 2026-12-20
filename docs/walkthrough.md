# M-Code-Server Phase 0 & Phase 1 Walkthrough (Reconciled Benchmarks)

Phase 1 of M-Code-Server is complete in `/home/dicov/Proyectos/mcode-server` (no Phase 2 code added; `tools.rs`, `fs_safe.rs`, `sandbox.rs`, `memfd` remain deferred and fail closed). During pre-Phase-2 memory reconciliation, no production Rust files were edited—only [scripts/measure_mem.sh](file:///home/dicov/Proyectos/mcode-server/scripts/measure_mem.sh), [BENCH.md](file:///home/dicov/Proyectos/mcode-server/BENCH.md), and this walkthrough were updated.

## 1. Memory Variance Root Cause & Corrected 5-Run Reconciliation

### Why initial measurements differed (`996 / 1,412 KiB` vs `1,136 / 1,508 KiB`)
1. **Static-PIE ASLR + Linux `fault_around_bytes` (`64 KiB`)**: Running 5 consecutive times with ASLR enabled (`NO_BUILD`, no overlapping daemon) produced **220 KiB spread** in `cold_idle` (`916–1,136 KiB USS` / `924–1,144 KiB RSS`, mean `1,058.4 / 1,066.4`) and **160 KiB spread** in loopback `warm_idle` (`1,400–1,560 KiB USS` / `1,408–1,568 KiB RSS`, mean `1,488.8 / 1,496.8`). `/proc/<pid>/smaps` inspection showed `Private_Dirty` stayed flat (`~96 KiB` cold), while clean read-only ELF `.text`/`.rodata` (`Private_Clean`) varied across ASLR fault-around alignments.
2. **Concurrent daemon overlap**: Running two `mcode-daemon` instances concurrently splits file-backed pages into `Shared_Clean` (~900+ KiB), artificially lowering reported `USS`.
3. **Script timing**: [scripts/measure_mem.sh](file:///home/dicov/Proyectos/mcode-server/scripts/measure_mem.sh) lacked readiness confirmation (`mock.port`) from the background loopback server and a post-disconnect settle (`sleep 0.1`) after `session.open`.

### Corrected 5-Run Measurements (`scripts/measure_mem.sh` with `setarch x86_64 -R`, `MCODE_SKIP_BUILD=1`)
All 5 runs produced **identical** numbers (**0 KiB dispersion**):
- **`cold_idle`**: min/max/mean = **`1,072 KiB USS` / `1,080 KiB RSS`** (`dirty_kb=96`, `shared_clean_kb=8`) — **PASS** (`<= 1.2 MiB USS` & `< 1.5 MiB RSS`).
- **`with_session_no_tls`**: min/max/mean = **`1,280 KiB USS` / `1,288 KiB RSS`** (`dirty_kb=112`, `+16 KiB` dirty; `ΔUSS = +208 KiB` with deterministic `.text` fault-around).
- **`warm_idle` (loopback)**: min/max/mean = **`1,480 KiB USS` / `1,488 KiB RSS`** (`dirty_kb=160`, `shared_clean_kb=8`) — **PASS** on loopback (`< 1,536 KiB` RSS).

## 2. Live External `https://api.deepseek.com` TLS Check

- Note: In Phase 1 `model.list` is static (`BUILTIN_MODELS`), and production code could not be modified in this goal, so live TLS was tested via `mcode-cli ask --yolo "ping"` (`POST /chat/completions` without API key). It completed full DNS, TCP, TLS 1.3 handshake + `webpki-roots` X.509 certificate verification, and received live `HTTP/1.1 401 authentication_error`.
- **Reproducible (`setarch x86_64 -R`) `api.deepseek.com` vs loopback**:
  - `cold`: `1,072 KiB USS` / `1,080 KiB RSS` (`dirty=96`)
  - `warm`: **`1,576 KiB USS` / `1,584 KiB RSS`** (`dirty=192`, `shared_clean=8`) — **+96 KiB** over loopback (`1,480 -> 1,576 KiB`), putting real-TLS `warm_idle` **`+48 KiB` above `1,536 KiB` (`1.50 MiB`)**.
  - `smaps` VMA breakdown at `1,584 KiB`: read-only ELF (`r--p` 52 + `r-xp` 992 + `.rodata` 340) = **`1,384 KiB` (`1.35 MiB`)**, `.data` = `48 KiB`, `[heap]+[anon]` = `88 KiB`, `[stack]` = `56 KiB`, `[vvar]+[vdso]` = `8 KiB`.

## 3. Architectural Decision Proposal Before Phase 2

Because `1,384 KiB` of real-TLS `warm_idle` is immutable ELF `.text`/`.rodata` from `rustls + ring + webpki-roots` (only `88 KiB` is heap/anon), dropping `ClientConfig` in idle (`Arc::strong_count == 1`) cannot recover enough pages to keep real-TLS `warm_idle` reliably under `1,536 KiB`. Before adding `tools.rs` in Phase 2, choose between:
1. **Recalibrating the `warm_idle` RSS ceiling to `<= 1.65 MiB` (Recommended for MVP)** while keeping `cold_idle <= 1.2 MiB USS` and `mcode-daemon` ELF `<= 1.8 MiB`, OR
2. **Splitting outbound TLS into an ephemeral/reaped helper process** if `< 1.5 MiB RSS` post-TLS idle is a hard deployment limit.

## 4. Prior Phase 1 Verification Summary (Unchanged Production Code)
- `mcode-daemon` ELF: `1,606,384 B` (1.532 MiB <= 1.8 MiB); `mcode-cli` ELF: `557,816 B`.
- `cargo fmt --check`, `cargo check` (host, `x86_64-unknown-none`, `aarch64-unknown-linux-musl`), `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace` (**41 passed, 0 failed**), and `tear-mbt` (`TEAR_MBT_PASS`) all passed cleanly after the final Phase 1 edit; only `scripts/measure_mem.sh`, [BENCH.md](file:///home/dicov/Proyectos/mcode-server/BENCH.md), and this walkthrough changed during this reconciliation goal.

---

# Phase 2–4 Work Checkpoint (2026-12-17)

## Phase 2 → real `tool_calls` execution (replaces Phase 1 fail-closed)
- Phase 1's fail-closed `tool_calls` path is gone. Upstream tool-call chunks are assembled in `crates/mcode-daemon/src/provider.rs:2` (`TurnStep::ToolCalls` built at `provider.rs:645`) and executed in `crates/mcode-daemon/src/reactor.rs:2066` → `execute_tool_call` (`reactor.rs:1285`).
- Every tool child runs under `SandboxPlan` (`crates/mcode-daemon/src/sandbox.rs:186` Landlock + seccomp + NO_NEW_PRIVS + `pidfd`/cgroup kill) via `pre_exec` in `crates/mcode-daemon/src/tools.rs:329`; `plan_mode` read-only denial is enforced in `tools.rs:33` before `--yolo`/prompts. Reviewer-signed in Phase 2.

## Phase 3 — Telegram adapter (`crates/mcode-tg`) — **APROBADO** (reviewer `ses_d7dacd060ffeek6LUbEEB05JHx`; mem-auditor re-audit `ses_d7dacd05fffeleVEFLa7p4r5C2` APROBADO)
| Gate | Status | Evidence (file:line) |
|---|---|---|
| `TELEGRAM_ALLOWED_USERS` mandatory, reject others | ✅ | `main.rs:50-74`, `main.rs:204`, `Allowed::parse`; test `offset_is_monotonic_and_confirms_unauthorized_updates` |
| Offset monotonic, confirms rejected updates | ✅ | `main.rs:655-667`, `main.rs:1019-1028` |
| MarkdownV2 adversarial escape | ✅ | `markdown_v2.rs:243` `escaped_units`, tests `markdown_v2.rs` (`markdown_v2_escapes_adversarial_payloads_strictly`, `renders_core_message_block_ir`) |
| Chunk ≤4096 UTF-16 with emojis across spans | ✅ | `markdown_v2.rs:566` `utf16_boundary_across_adjacent_spans_with_emoji` (+ `utf16_chunks_boundaries_emoji_and_exact_limit`) |
| Pacing ≥1.0s/chat (pacer 1.1s), unified Bot API calls | ✅ | `debounce.rs` (`Pacer`), tests `pacer_enforces_per_chat_interval_and_retry_after` |
| `callback_query` + `answerCallbackQuery` | ✅ | `main.rs:546-551`, `main.rs:678`, `main.rs:2191-2205` |
| Identical-render hash suppresses edits (FNV-1a) | ✅ | `debounce.rs:12`, test `identical_rendered_hash_suppresses_edit_but_changed_text_edits` |
| `429 Retry-After` clamped `[1,300]` (overflow-safe) | ✅ | `main.rs:40`, `main.rs:506`, `main.rs:1039`; tests `retry_after_is_clamped_to_upper_bound`, `chunked_huge_size_is_rejected_without_overflow` |
| HTTP response cap 1 MiB, chunked `checked_add` | ✅ | `main.rs:39`, `main.rs:381-405`, `main.rs:2637` |
| Turn buffer cap 512 KiB + notice | ✅ | `main.rs:41`, `main.rs:1493`, test `turn_blocks_are_capped_with_notice` |
| Loopback Telegram integration (`offset`, pacing, callbacks) | ✅ | `crates/mcode-tg/tests/loopback.rs` (1/1 passed, 4.49 s) |
| `SIGKILL` daemon → `mcode-tg` reconnects | ✅ | `tear-mbt/src/main.rs:290/453`; `TEAR_MBT_PASS` |
| Self-confinement Landlock+seccomp, `smaps_rollup` ≤8 MiB USS | ✅ | `setup_self_confine`; measured `tg_idle` USS `776 KiB`; 17 unit + 1 loopback pass |
| systemd `Restart=always`, `MemoryMax=8M`, no Documentation file leak | ✅ | `deploy/systemd/mcode-tg.service:12,19-20` (F5 fixed) |

F3 command exits (post-fixes): `cargo fmt --check` 0; `cargo clippy --workspace --all-targets -- -D warnings` 0; cross-target `mcode-core` (`x86_64-unknown-none`, `aarch64-unknown-linux-musl`) 0; `cargo test --workspace` 0; `cargo test --release -- --ignored` 0; `tear-mbt` 0; `./scripts/measure_mem.sh` 0 (`MEMORY_GATES_PASS`).

Open non-blocking reservations (F3): DNS resolution (`resolve_addr`) is synchronous on the poller thread; no network egress allowlist (deployment-level, F6 nftables); self-confinement is not asserted end-to-end by a test beyond constants/loopback; unauthorized `callback_query` is dropped without cosmetic `answerCallbackQuery`; `MAX_TURN_BYTES` is per-chat, not global.

## Phase 4 — Media pipeline + `mcode-shot` — **APROBADO CON RESERVAS** (re-review `ses_d7d99be38ffemRXCdp06EvOzvc`: HIGH #1/#2/#3 cerrados; reservas nuevas menores corregidas: `read_capped` error >16 MiB, `MSG_CTRUNC` drops extracted fds, extractor pgroup kill before writer join)
| Gate | Status | Evidence (file:line) |
|---|---|---|
| Magic bytes (PNG/JPEG/GIF/WEBP/PDF/Ogg/MP3/FLAC/WAV) + unknown → `E_UNSUPPORTED` | ✅ | `crates/mcode-daemon/src/media.rs:49`; test `media.rs:396` |
| Size cap 16 MiB + reject > cap | ✅ | `media.rs:24,54-60`; test `media.rs:426` |
| Reject non-regular payload fd | ✅ | `media.rs:97`, `media.rs:434` |
| Live `memfd` + `SCM_RIGHTS` ingest/fetch | ✅ | `reactor.rs:752-805` (`recv_bytes_with_fds`, offset-bound `rx_fds`), `reactor.rs:277`/`295` (`queue_bytes_with_fd`, `flush_tx`), handlers `reactor.rs:988`/`1018`, test `reactor.rs:3335`; sealed memfd `ipc.rs:19` |
| Core codecs typed (no `serde_json::Value`) | ✅ | `mcd.rs:830/851/868/907` (`parse_media_ingest`, `parse_media_fetch`, `write_media_ingest_result_text`, `write_media_fetch_result`) |
| Optional `pdftotext`/`ffmpeg` extractors confined, actionable `E_UNSUPPORTED` | ✅ | `media.rs:237` (`run_extractor`), `media.rs:338` (`extract_text_in`), `media.rs:372` (`extract_text` wired from `media.ingest` `extract_text` flag); test `media.rs:443` (`pdftotext`/`poppler-utils`, `ffmpeg`) |
| `mcode-shot`: `E_UNSUPPORTED` without DISPLAY/WAYLAND_DISPLAY, no spawn | ✅ | `crates/mcode-shot/src/main.rs:137-145`; tests `crates/mcode-shot/tests/cli.rs:92,130` |
| `mcode-shot`: grim (Wayland) / scrot (X11), missing tool actionable | ✅ | `main.rs:157-168,396-...`; tests `cli.rs:130,150,202` |
| Landlock minimal + cgroup v2 `memory.max` 50 MiB best-effort | ✅ | Landlock `main.rs:243` applied in `pre_exec` (`main.rs:479`); `CgroupGuard` `main.rs:298` (`memory.max` `main.rs:318`); test `cli.rs:150` proves write outside temp dir denied |
| PNG magic validated; output stdout or sealed `memfd` via `SCM_RIGHTS` | ✅ | `main.rs:517`, `create_sealed_memfd` `main.rs:545`, `deliver` `main.rs:635`; test `cli.rs:150` checks `F_SEAL_WRITE|F_SEAL_SEAL` |
| `memory.peak <= 50 MiB` and `0 B` at exit | ✅ | `scripts/measure_shot.sh` → `MEMORY_SHOT_PASS`: `shot_elf_bytes=145624`, `shot_peak_vmhwm_kb=708`, `shot_proc_present_after_exit=0`, `shot_residual_processes=0`, `shot_no_display_exit=3`; delegated cgroup runtime gate `scripts/measure_shot_cgroup.sh` → `CGROUP_DELEGATED_PASS`: `cgroup_used=true`, `cgroup_peak_bytes=1036288` (1 MiB run; earlier run 774144 B; both ≤50 MiB), `cgroup_procs_empty=true`, `cgroup_cleaned=true`, `shot_cgroup_residual_dirs=0`, `shot_process_after_exit=absent` |

Phase 4 gates re-run (all EXIT=0): `cargo fmt --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace` (mcode-daemon 40 passed, mcode-shot 4 integration passed, mcode-tg 17+1, mcode-core), cross-target `mcode-core` both targets, `tear-mbt` (`TEAR_MBT_PASS`), `./scripts/measure_mem.sh` (`MEMORY_GATES_PASS`: `daemon_elf_bytes=1448248` ≤ 1,887,436; `cold_idle` USS 896 KiB; `with_session` USS 972 KiB; `warm_idle` loopback RSS 1344 KiB; `tg_idle` USS 776 KiB), `./scripts/measure_shot.sh` (`MEMORY_SHOT_PASS`).

Phase 4 memory numbers for gate table: (1) `mcode-shot` VmHWM/RSS peak `700 KiB` (≤ 50 MiB) with 512 KiB capture; (2) after exit `0 B` (`/proc/<pid>` absent; temp capture file removed by `TempFileGuard`; cgroup dir removed when delegated); (3) daemon ELF `1,448,248 B` (headroom 439,188 B) / warm loopback RSS `1,344 KiB` (no regression vs F3 headroom).

Phase 4 reviewer round 1 (ses_d7d99be38ffemRXCdp06EvOzvc, APROBADO CON RESERVAS): HIGH fixed — (1) `flush_tx` truncates SCM_RIGHTS send at next fd offset and re-bases pending fd offsets (test `two_pipelined_media_fetches_return_both_memfds`); (2) `run_extractor` writer thread + timeout kill before join (test `extractor_runs_confined_and_returns_stdout`); (3) random 0700 extractor temp dir + `create_new|O_NOFOLLOW` files + `SandboxPlan::add_ro_path`. MEDIUM/LOW fixed: `MSG_CTRUNC` error, `MAX_PENDING_RX_FDS=8`, rx fd offset `base`, capped stdout/stderr read, `write_media_fetch_result` used, private `mkdtemp` scrot dir, `process_group(0)`+killpg, partial `sendmsg` loop, cgroup `current_bytes` metric, test `non_png_output_is_rejected`, `MCD_SCHEMA.md` Media section. Re-run evidence after fixes: fmt/clippy 0; `cargo test -p mcode-daemon` 42 passed; `cargo test -p mcode-shot` 5 passed; `./scripts/measure_shot.sh` `MEMORY_SHOT_PASS` (ELF 145,624 B; VmHWM/RSS 704 KiB; cgroup_used=false; shot_after_kb=0; shot_residual_processes=0; no-display exit 3); `./scripts/measure_mem.sh` `MEMORY_GATES_PASS` (warm RSS 1,348 KiB, cold USS from prior run); `tear-mbt` `TEAR_MBT_PASS`. Fixes saved in Engram topic `review/fase-4-media-shot` (id 3).

Phase 4 reservations / notes: `cgroup_used=false` in the plain host run because uid-1000's cgroup dir is read-only; the delegated cgroup path is now exercised at runtime via `scripts/measure_shot_cgroup.sh` (Docker `--privileged --cgroupns private`): real cgroup v2 child created by `CgroupGuard`, `memory.max=52428800` written, `grim` attached, `memory.peak=1036288 B` read from kernel (run range 774144–1036288 B across runs), cgroup removed after exit (`cgroup_cleaned` now derived from actual `remove_dir` result rather than hardcoded; `cgroup_procs_empty=true`, `shot_cgroup_residual_dirs=0`). Kernel keeps `memory.current` nonzero (~884,736 B here; earlier 360,448 B; standalone probe 139,264 B stable >15 s, `anon=0`/`file=0`, only kernel/slab) while the cgroup directory exists; charges are released on rmdir, so "0 B at exit" is verified as zero residual process + empty procs + removed cgroup, not literal `memory.current==0`. `media.ingest` `extract_text` on images returns `E_UNSUPPORTED` (by design). `scripts/measure_shot.sh` uses a fake `grim` (no real Wayland/X11 compositor in this environment).

Engram: Phase 4 architecture/fixes saved as observation `obs-4594dbbbd8f758fe`; Phase 3 fixes recorded in mem-auditor/ reviewer sessions.


---

# Phase 6 — CI, deploy templates, final memory gates (2026-12-17) — **APROBADO FINAL** (reviewer follow-up `ses_d7d8a3ff9ffe1hKQbVHjd1dWy4` id=9; initial review id=7; mem-auditor `ses_d7d8a3ff8ffevxuMeg78eTwqD5` id=6)

## Files added/changed
- `.github/workflows/ci.yml`: job `test` (fmt, clippy `-D warnings`, `cargo test --workspace`, `cargo test --release -p mcode-core -- --ignored`, cross-targets `x86_64-unknown-none` + `aarch64-unknown-linux-musl`, `tear-mbt`); job `musl` matrix `x86_64`/`aarch64` with nightly `-Zbuild-std=std,panic_abort` + `-Cpanic=immediate-abort`, `musl-gcc` for x86_64, zig 0.13.0 + `scripts/zigcc-aarch64.sh` for aarch64, and ELF gate `stat -c%s <= 1887436`.
- `scripts/zigcc-aarch64.sh` + `scripts/zigcc-aarch64.py`: rebuilt wrapper; fixed detection of `rcrt1.o` (was matching only `crt1.o` and left zig's own crt → duplicate `_start`).
- `deploy/systemd/mcode-daemon.service`: `MemoryMax=16M`, `Restart=always`, `RuntimeDirectory=/run/mcode`, `StateDirectory=/var/lib/mcode`, hardening (NoNewPrivileges, ProtectSystem=strict, ProtectHome, RestrictAddressFamilies, CapabilityBoundingSet empty).
- `deploy/nftables/mcode.nft`: table `inet mcode`, input drop except lo/established/ICMP echo, output drop except lo/established/TCP 443 + DNS 53 for `meta skuid "mcode"`, forward drop.
- `deploy/README.md`: musl build commands, mcode user/dirs, env files (0600), unit install, nftables load + persistence, Tailscale/SSH note, verification commands.
- `scripts/measure_mem.sh`: cold gate default `1228 KiB` (1.2 MiB USS); new section 4 launches a clean daemon (`env -i`, empty HOME, no API key) against `https://api.deepseek.com`, asserts the CLI sees HTTP `401`, measures `warm_idle_real_tls` RSS and gates it at `1689 KiB` (1.65 MiB).

## Phase 6 gates (local evidence)
| Gate | Status | Evidence |
|---|---|---|
| CI fmt/clippy/tests/ignored/tear-mbt | ✅ (workflow) | `.github/workflows/ci.yml` jobs `test` (YAML validated locally); same commands green locally: fmt 0, clippy 0, 99 passed 0 failed 3 ignored (1 cli + 26 core + 49 daemon + 0 shot unit + 5 shot cli + 17 tg + 1 tg loopback), ignored fuzzers 3 passed (`fuzz_wal_1m`, `fuzz_sse_split_1m`, `fuzz_json_cursor_1m`), `TEAR_MBT_PASS` |
| CI musl x86_64 + aarch64 | ✅ (local builds) | x86_64 nightly build-std: daemon `1,456,440 B`; aarch64 zig 0.13.0 static PIE build: daemon `1,213,888 B`, tg `990,096 B`, cli `189,712 B`, shot `142,584 B`; qemu smoke `AARCH64_QEMU_PASS` (see post-review fix below) |
| ELF gate daemon ≤ 1,887,436 B | ✅ | x86_64 `1,456,440 B` (headroom 430,996 B); aarch64 `1,213,888 B` |
| `measure_mem.sh` setarch x86_64 -R | ✅ | script runs under `setarch $(uname -m) -R` (x86_64 host, `MCODE_ASLR=1` disables); cold `uss=904 KiB` ≤ 1228, loopback warm `rss=1348 KiB` ≤ 1740, active delta `76 KiB` ≤ 240, tg `uss=640 KiB` ≤ 8192 |
| cold_idle ≤ 1.2 MiB USS | ✅ | `cold_idle: rss_kb=912 pss_kb=904 uss_kb=904` |
| warm_idle real TLS `api.deepseek.com` POST sin key → 401 ≤ 1.65 MiB RSS | ✅ | `warm_idle_real_tls: rss_kb=1432 pss_kb=1424 uss_kb=1424`; CLI output `E_BAD_REQUEST: upstream HTTP 401 ... authentication_error`; `MEMORY_GATES_PASS` |
| systemd unit | ✅ | `deploy/systemd/mcode-daemon.service` |
| nftables template | ✅ | `deploy/nftables/mcode.nft` |
| deploy README | ✅ | `deploy/README.md` |

Not verified: GitHub Actions run itself (no remote repo here); systemd/nftables not applied on a live host. aarch64 runtime was later executed under qemu (see post-review fix below).

Engram: Phase 4 fixes topic `review/fase-4-media-shot`; Phase 6 details saved below.


## Phase 6 review follow-up fixes
Reviewer HIGH (operativo): `deploy/systemd/mcode-daemon.service` `MemoryMax=16M` would OOM-kill the daemon when tools share the cgroup hierarchy → raised to `MemoryMax=512M` (README updated). MEDIUM: `deploy/nftables/mcode.nft` now allows Tailscale (`tailscale0`) and SSH/22 input and DNS 53 from local resolvers to `dns_servers` (systemd-resolved forwards as its own uid); README updated; `scripts/zigcc-aarch64.sh` usage doc uses absolute paths; `deploy/README.md` musl build includes `RUSTFLAGS` and verification lists ignored/cross/tear-mbt; `AGENTS.md` gate defaults updated (cold 1228, warm real TLS 1689); CI zig 0.13.0 download checks pinned sha256 `d45312e6...230ea`.

Remaining non-blocking: GitHub Actions not executed remotely (no git remote here); `systemd-analyze verify`/`nft -c` unavailable on this host; `MemoryMax` behavior with live tools inferred (not exercised); real-TLS gate needs outbound network. The F4 cgroup v2 runtime gate is now exercised (`scripts/measure_shot_cgroup.sh`): see Phase 4 cgroup runtime note below; waiting on reviewer F4 re-confirmation of the gate wording (`memory.current` kernel residual vs cgroup removal).


## Phase 4 cgroup runtime gate — **APROBADO** (reviewer F4 re-check `ses_d7d99be38ffemRXCdp06EvOzvc`, mem id=12)
- Reviewer re-executed `scripts/measure_shot_cgroup.sh` (EXIT 0, `CGROUP_DELEGATED_PASS`: `cgroup_used=true`, `cgroup_peak_bytes=524288`, `cgroup_procs_empty=true`, `cgroup_cleaned=true`, `shot_cgroup_residual_dirs=0`), `scripts/measure_shot.sh` (`MEMORY_SHOT_PASS`) and `cargo test -p mcode-shot` (5 passed). Verdict: `memory.peak <=50 MiB` and "0 B at exit" (process absent + `cgroup.procs` empty + cgroup removed) validated with revised wording. Non-blocking: derived `shot_process_after_exit` print now backed by a real `/proc`/`cmdline` scan; no OOM-limit-exceeded test; `walkthrough.md` also copied into repo `docs/walkthrough.md` (brain copy kept).
- Remaining F4 non-blocking reservations unchanged: `MediaStore` quota/rehydration, synchronous extraction up to 20 s, tmpdir TOCTOU, extra `rx_fds`/`MSG_CTRUNC` edge, host systemd/nft not exercised.

## Post-review fix: aarch64 musl binaries crashed at startup (found via qemu)
- Symptom: every aarch64 binary built with the zig wrapper SIGSEGV'd under `qemu-aarch64` (`si_addr=NULL`) before any syscall.
- Root cause: rustc links `rcrt1.o` with `-static-pie`; zig cc lowered `-static-pie` to `-static -no-pie`, so `_DYNAMIC` resolved to 0 and `rcrt1.o`'s `_start_c` parsed NULL as auxv. Also zig 0.13.0 (CI pin) rejected rustc's `-mfix-cortex-a53-843419` (`Unknown Clang option`), breaking the aarch64 link in CI.
- Fix: `scripts/zigcc-aarch64.py` translates `-static-pie` → `-static -pie` and drops both `-mfix-cortex-a53-843419` and `-Wl,--fix-cortex-a53-843419`.
- New gate: `scripts/smoke_aarch64.sh` (qemu-user: cli `--help`, daemon `--version`, shot `--help`, tg missing-token error, aarch64 daemon + aarch64 cli `health`/`models` end-to-end over Unix socket); CI runs it in the aarch64 musl job (`qemu-user-static`). `AGENTS.md`/`deploy/README.md` updated.
- Evidence (zig 0.13.0 CI pin, sha256 verified): all four static PIE (`file`: ELF 64-bit LSB pie executable, ARM aarch64, static, stripped), daemon `1,213,376 B` (rebuilt after F4 fixes: `1,213,888 B`), cli `189,712 B`, tg `990,096 B`, shot `142,584 B`; `AARCH64_QEMU_PASS` (EXIT 0). Pre-fix binaries: EXEC, qemu SIGSEGV rc=139.
- F4 OOM-limit check added to `scripts/measure_shot_cgroup.sh`: fake grim allocating 60 MiB in one process (`busybox awk sprintf`) is OOM-killed inside `memory.max=50 MiB` → `oom_shot_rc=4`, `E_FAILED: grim failed (status signal)`, `shot_cgroup_oom_kill_enforced=1`, `CGROUP_DELEGATED_PASS`; host shot run `MEMORY_SHOT_PASS`. Reviewer F6 re-confirmation requested.
- Reviewer F6 re-check (new session `ses_d7d651bedffec1H4ke2EYzyoXo`, Engram obs #14): **APROBADO CON RESERVAS**. Re-executed `smoke_aarch64.sh` (`AARCH64_QEMU_PASS`), `measure_shot_cgroup.sh` (`CGROUP_DELEGATED_PASS` + OOM), `measure_shot.sh` (`MEMORY_SHOT_PASS`), `cargo test -p mcode-shot` (5 passed); confirmed DYN/`_DYNAMIC` non-null for all four binaries. Non-blocking reservations: cortex-a53 erratum 843419 workaround dropped with zig 0.13 pin (documented in wrapper), OOM test depends on busybox `awk` allocating 60 MiB, qemu smoke does not cover TLS/real aarch64 hardware.
- Deploy template verification: `nft -c -f deploy/nftables/mcode.nft` → `NFT_SYNTAX_OK` (`alpine:3.20 --privileged` with `adduser -S mcode`, as the file header documents); `systemd-analyze verify` on both units → `VERIFY_RC=0` (`ubuntu:24.04`, stub binaries + `mcode` user + env file). Fixed unit socket mismatch: daemon unit used `/run/mcode/ctl.sock` while daemon/cli/tg default to `/run/mcode/control.sock` (tg would fall back to `/run/mcode/mcode/control.sock` before socket creation). Now unit uses `--sock /run/mcode/control.sock`, tg unit sets `Environment=MCODE_SOCK=/run/mcode/control.sock`, README paths updated. Follow-up reviewer verdict: **APROBADO CON RESERVAS** (`ses_d7d651bedffec1H4ke2EYzyoXo`, Engram obs #16); re-ran `systemd-analyze verify` (`VERIFY_OK`) and confirmed the socket contract at file:line. Non-blocking: no live systemd boot/socket test; aarch64 hardware lacks the cortex-a53 843419 workaround with zig 0.13 pin; reviewer follow-up did not rerun nft/full suite (relies on prior evidence).

## Final closure (F3+F4+F6)
- Reviewer F6 follow-up: **APROBADO** (all 6 fixes confirmed). Remaining README wording notes fixed (`deploy/README.md` DNS/SSH text).
- Phase status: F3 APROBADO (reviewer `ses_d7dacd060ffeek6LUbEEB05JHx`, mem-auditor `ses_d7dacd05fffeleVEFLa7p4r5C2`), F4 APROBADO CON RESERVAS (HIGH closed, reviewer `ses_d7d99be38ffemRXCdp06EvOzvc` id=4), F6 APROBADO (reviewer id=9, mem-auditor id=6). Phase 5 not touched.
- Actions pinned by full SHA: `actions/checkout@11d5960a326750d5838078e36cf38b85af677262` (v4.4.0), `dtolnay/rust-toolchain@e3de266d830a87de7ef0d2a8fd0427848d6e58f1` (stable branch), `dtolnay/rust-toolchain@433b34784f5b975f1a98afdfcd8723899f9db394` (nightly branch); chain verified reachable (HTTP 200) and CI YAML parses (`jobs.test`/`jobs.musl`). Native x86_64 `mcode-tg` smoke with fake token: process stays alive retrying daemon connect (`NoNewPrivs: 1`, `Seccomp: 2`, Landlock self-confinement active on this host).
- F4 `run_extractor` error-handling fix: previously `read_capped(&out_path).unwrap_or_default()` swallowed the >16 MiB cap error and returned empty extractor output as success. Now `crates/mcode-daemon/src/media.rs:338-443` (propagation at `:435`) checks timeout/nonzero exit first and propagates `read_capped(&out_path)`; added test `extractor_output_over_cap_is_rejected` (fake `pdftotext` writes `MAX_MEDIA_BYTES + 1`, expects `ErrorCode::BadRequest` "too large"). Workspace tests now `93 passed/0 failed/3 ignored`; fmt 0, clippy 0. Reviewer F4 re-check (`ses_d7d99be38ffemRXCdp06EvOzvc`, Engram obs #20): **APROBADO**; re-ran targeted test (1 passed), `cargo test -p mcode-daemon` (43 passed), `cargo test --workspace` (93 passed/0 failed/3 ignored), confirmed timeout/nonzero error contracts unchanged; non-blocking notes: 16 MiB test fixture left in `/tmp`, stderr best-effort on >16 MiB, reviewer did not rerun fmt/clippy/fuzzers/tear-mbt/measure_mem.
- F4 `MediaStore` rehydration fix: `crates/mcode-daemon/src/media.rs:194-216` scans `<state_dir>/media/*.bin` on `new` so `next_id` continues past persisted ids (previously reset to 1 and overwrote old blobs); `fetch` (`:262-309`) falls back to disk for ids not in memory, reading capped bytes, validating magic, and reconstructing `MediaMeta`, while still detecting mime tampering for in-memory entries and returning `NotFound` for missing ids. Test `media_store_rehydrates_persisted_blobs_and_continues_ids`; workspace at that point `94 passed/0 failed/3 ignored` (now `95`); fmt 0, clippy 0.
- F4 `MediaStore` reviewer follow-up hardening (closing non-blocking notes #1-#3): `MediaStore::new` now returns `Result` and fails closed on unreadable `media/` dir (reactor bind propagates error) instead of resetting `next_id=1`; `fetch` opens `<id>.bin` with `O_NOFOLLOW|O_NONBLOCK` and requires a regular file (symlink/FIFO rejected), and checks both mime and size against `known` (`Internal "stored media changed"`). Test `media_store_fetch_rejects_symlink_blob`; workspace `95 passed/0 failed/3 ignored`; fmt 0, clippy 0.
- F4 `bind` ordering: `crates/mcode-daemon/src/reactor.rs:445` initializes `MediaStore` before `bind_unix_listener`, so a media-store startup error no longer leaves a bound socket path behind; gates re-run fmt 0, clippy 0, workspace `95 passed/0 failed/3 ignored`. Reviewer F4 micro-follow-up (Engram #26): **APROBADO**; confirmed order/state_dir handling and no new reservations.
- Test-suite flakes fixed (found while stress-running `cargo test --release --workspace`): (1) `crates/mcode-daemon/src/sandbox.rs:12-13,76-80,251-254,695,702`: `FORCE_LANDLOCK_FAIL` test hook changed from global `AtomicBool` to per-thread `thread_local! Cell<bool>`, so `landlock_failure_exits_126` no longer poisons parallel tests spawning sandboxed children (previously `bash_child_runs_under_seccomp_and_landlock` failed rc=126 intermittently). (2) `crates/mcode-daemon/src/media.rs` `extractor_output_over_cap_is_rejected` now drops a `TempDirGuard` so the 16 MiB+1 fixture is removed (previously each test run leaked 17 MiB in `/tmp`, filling tmpfs to 100% and causing later `ENOSPC` failures). Evidence: `cargo test --release -p mcode-daemon` 15 consecutive passes; `cargo test --release --workspace` 95 passed/0 failed/3 ignored; debug workspace 95 passed/0 failed/3 ignored; fmt 0, clippy 0. Reviewer F4 (Engram #30): **APROBADO**; confirmed `#[cfg(test)]` only, TLS const inherited across fork in `pre_exec`, `landlock_failure_exits_126` child sees true; re-ran both targeted tests (1 passed each). Non-blocking: no RAII reset of TLS if test panics before reset (per-thread, harmless), empty `mcode-media-test-<pid>` base dir remains (~20K).
- F4 extractor temp-dir randomness hardened: `crates/mcode-daemon/src/media.rs:34-58` `random_hex` now returns `Result` and fails closed if `getrandom` fails (retries only `EINTR`, loops until 8 bytes) instead of falling back to predictable wall-clock nanos; call site (`:365-369`) propagates `?`. Production behavior otherwise unchanged; `cargo test -p mcode-daemon media::` 9 passed, workspace 95 passed/0 failed/3 ignored, fmt 0, clippy 0. Reviewer F4 (Engram #32): **APROBADO**; confirmed loop/partial-read/`EINTR`/fail-closed, no predictable fallback, `?` propagation, retry intact; re-ran `media::` 9 passed and workspace 95 passed/0 failed/3 ignored. Non-blocking: no unit test forcing getrandom partial/EINTR/error (verified by reading); `getrandom` flags 0 may block at very early boot and then fails closed `Internal`.
- Gates scripts hygiene: `shellcheck scripts/*.sh` 0 (fixed `scripts/measure_mem.sh:162` SC2337 pipefail+grep race via here-string; re-ran `MEMORY_GATES_PASS`), `bash -n` all scripts 0, `python3 -m py_compile scripts/zigcc-aarch64.py` 0. Also re-ran on latest source: cross-targets `x86_64-unknown-none` + `aarch64-unknown-linux-musl` 0, ignored fuzzers 3 passed, `tear-mbt` `TEAR_MBT_PASS`.
- `MCD_SCHEMA.md` media accuracy: `media.fetch` seal list corrected to `F_SEAL_WRITE|F_SEAL_SHRINK|F_SEAL_GROW|F_SEAL_SEAL` (matches `ipc.rs:19-70`), and `media.ingest` `extract_text` on an image now documented as `E_UNSUPPORTED` (`media.rs:449-483`); result shapes re-verified against `mcode-core/src/mcd.rs:868-915`. Docs-only, no Rust change; prior gates remain valid.
- Post-`random_hex` gate sweep (latest source): debug binaries rebuilt → `TEAR_MBT_PASS`; cross `x86_64-unknown-none` + `aarch64-unknown-linux-musl` 0; ignored fuzzers 3 passed; `MCODE_SKIP_BUILD=1 ./scripts/measure_shot_cgroup.sh` `CGROUP_DELEGATED_PASS` (`shot_cgroup_peak_bytes=524,288` ≤50 MiB, residual dirs 0, OOM `oom_shot_rc=4`, `shot_cgroup_oom_kill_enforced=1`); `shellcheck scripts/*.sh` 0.
- Final green evidence (rebuilt musl x86_64 + aarch64 from latest source): fmt 0; clippy `-D warnings` 0; `cargo test --workspace` 95 passed/0 failed/3 ignored; ignored fuzzers 3 passed; cross `x86_64-unknown-none` + `aarch64-unknown-linux-musl` 0; `tear-mbt` `TEAR_MBT_PASS`; `measure_mem.sh` `MEMORY_GATES_PASS` (daemon ELF 1,456,440 B ≤1,887,436; cold USS 1000 ≤1228; loopback warm RSS 1,380 ≤1740; real-TLS 401 warm RSS 1,428 ≤1689; tg USS 640 ≤8192; ΔUSS 80 ≤240); `measure_shot.sh` `MEMORY_SHOT_PASS` (ELF 145,624; VmHWM 704 ≤51200; after 0; residual 0; no-display exit 3); aarch64 musl ELF 1,213,888 B static PIE stripped (`AARCH64_QEMU_PASS`); `measure_shot_cgroup.sh` `CGROUP_DELEGATED_PASS` + `shot_cgroup_oom_kill_enforced=1`.


## Post-review actions (readiness)

- Test count reconciled: `cargo test --workspace` = **95 passed / 0 failed / 3 ignored** (1 cli + 26 core + 45 daemon + 0 shot unit + 5 shot cli + 17 tg + 1 tg loopback). The `92` in the CI row was stale; fixed.
- Added root `README.md` (what it is, build, run, Telegram, deploy pointers, memory ceilings, doc index) and `.gitignore` (`/target/`, `**/__pycache__/`, `*.pyc`, `/.freebuff/`).
- Copied `walkthrough.md` into `docs/walkthrough.md` so the verification log lives with the code (brain copy kept).
- Decided the serious reservations explicitly in `SECURITY.md` (single-UID boundary): media disk quota/TTL, media content checksum (WAL stores `{id,mime,size}`, not SHA-256), extractor temp-dir TOCTOU, per-session (not per-file) flock, unauthorized Telegram `callback_query` dropped without `answerCallbackQuery` (no unauthenticated outbound amplification; UX spinner accepted).
- Done: `git init -b main` with `.gitignore` (`target/`, `**/__pycache__/`, `*.pyc`, `/.freebuff/`), initial commit on `main` (58 files, 23,989 insertions, no build artifacts).
- Still pending (needs a remote / real host): pushing to a remote and running GitHub Actions, applying `deploy/` on a staging VPS, real aarch64 hardware test. Unauthorized Telegram `callback_query` handled as accepted drop (no `answerCallbackQuery`) per user decision.

## Reservations implemented (post-readiness hardening)

User chose to implement all four serious reservations instead of only documenting them. Work was isolated on branch `hardening/media-locks` in worktree `/mnt/disk-c/Proyectos/mcode-server-hardening` (base `fd55545`) before merging to `main`.

- **Media checksum:** `crates/mcode-daemon/src/media.rs:94-98` SHA-256 via `ring` (direct dep at `crates/mcode-daemon/Cargo.toml:12`, already in `Cargo.lock` as a `rustls` dependency, zero new crates); `insert` writes `0600 <id>.sha256` (`:360-428`); `fetch` (`:429-505`) verifies content against the sidecar and the in-memory hash, failing closed `Internal "stored media changed"` / `"stored media checksum missing"` (`:476-486`). WAL shape unchanged (`{id,mime,size}`).
- **Media quota + TTL:** global `256 MiB` accounting cap and `24 h` mtime TTL at `media.rs:23-24`; `sweep_expired` (`:284-325`) deletes expired `.bin` + `.sha256` on init/insert/fetch and keeps counting blobs whose delete fails; `insert` rejects over-quota with `BadRequest` (`:360-372`).
- **Extractor temp dir:** moved out of the untrusted workdir to the system temp base (`media.rs:549-562`), still `0700` random `O_EXCL|O_NOFOLLOW`; extractor only inherits already-open fds.
- **Per-file locks:** `crates/mcode-daemon/src/fs_safe.rs:386-447` keyed `flock` files under `<state_dir>/locks/` (`0700`), non-blocking retry with a `5 s` deadline (`:409-447`); `write_file_atomic_safe` (`:449-453`) and `edit_file_safe` (`:516-561`) lock; `edit_file_safe` holds the lock across read-modify-write and calls the unlocked writer (`:556`). Reactor passes `<state_dir>/locks` at `crates/mcode-daemon/src/reactor.rs:1104`.
- Tests added: `media_store_enforces_total_quota` (`media.rs:872`), `media_store_expires_blobs_after_ttl` (`:886`), `media_store_detects_content_tamper_same_magic_and_size` (`:899`), `per_file_lock_serializes_writers_across_handles` (`fs_safe.rs:770`).
- Docs synced: `SECURITY.md` (locks + remaining accepted scope), `README.md` (media/lock limits), `AGENTS.md` (media invariants + pointer). Unauthorized Telegram `callback_query` remains an accepted drop without `answerCallbackQuery` per user decision.

### Independent review + follow-up hardening

- Reviewer independiente read-only (`ses_d7c415d83ffegaOmXARxvx1HrD`): **APROBADO CON RESERVAS**; re-ran `media_store` (6 passed), `per_file_lock` (1 passed), `extractor` (3 passed), workspace 99 passed/3 ignored, fmt 0, clippy 0; confirmed lock keying, edit read-modify-write lock scope, rehydration/sidecar tamper detection, TTL, tmpdir confinement, `no_std`/contract invariants and `ring` already transitively in lock. Engram save failed (session-authority mismatch), so verdict lives in this log.
- Follow-up applied for non-blocking findings: same-store `fetch` now also verifies `<id>.sha256` (missing/mismatched fails closed) at `crates/mcode-daemon/src/media.rs:476-486`; sidecar read hardened (`O_NOFOLLOW|O_NONBLOCK`, `is_file`, capped 33 B read) at `:327-357`; blob/sidecar `.tmp` written `O_EXCL|O_NOFOLLOW` and `media/` directory `fsync`ed at `:375-409`; quota accounting adds `32 B` sidecar allowance (`media.rs:23,314,360`); lock acquisition switched to non-blocking retry with `5 s` timeout (`Timeout`, `crates/mcode-daemon/src/fs_safe.rs:20,409-447`) and tested via `acquire_file_lock_with_timeout(..., 50ms)` in `per_file_lock_serializes_writers_across_handles` (`:788-792`, `:770-805`); test now deletes the sidecar with the same store live (`media.rs:912-920`).
- Reviewer follow-up (`ses_d7c415d83ffegaOmXARxvx1HrD`): **APROBADO CON RESERVAS** (no bloqueantes); re-ran `media_store` 6, `per_file_lock` 1, `extractor` 3, fmt 0, clippy 0; Engram save failed again (session authority). Final micro-fixes applied: EINTR retry shares the 5 s deadline (`fs_safe.rs:432-447`), expired-blob delete failure keeps counting the blob toward quota (`media.rs:307-320`), sidecar cleanup also removes the renamed sidecar if dir `fsync` fails (`media.rs:410-415`), and docs note the accounting cap + legacy blobs without sidecar failing closed.
- Remaining accepted limits documented in `SECURITY.md`: quota accounting ignores blocks/inodes/RAM and rescans the media dir on insert; lazy TTL; lock scope is per `state_dir`; zero-byte lock files accumulate; same-UID trust boundary; tmpdir uses trusted `TMPDIR` and `0700` only blocks other UIDs; lock wait can block the single-thread reactor up to 5 s under external contention.
- Re-verified on the isolated branch: fmt 0, clippy 0, `cargo test --workspace` 99 passed/0 failed/3 ignored (daemon 49), release fuzzers 3 passed, cross `x86_64-unknown-none` + `aarch64-unknown-linux-musl` 0, `TEAR_MBT_PASS`, `MEMORY_GATES_PASS` (daemon ELF 1,460,536 B ≤1,887,436; cold USS 912 ≤1,228; warm loopback RSS 1,348 ≤1,740; real-TLS 1,432 ≤1,689; tg USS 784/776 ≤8,192; ΔUSS 76 ≤240).
- Final independent re-check on the isolated branch (`ses_d7c415d83ffegaOmXARxvx1HrD`): **APROBADO**, sin bugs bloqueantes ni regresiones; re-ran `media_store` 6, `per_file_lock` 1, `extractor` 3, fmt 0, clippy 0; confirmed `fs_safe.rs:425-443` EINTR/EWOULDBLOCK deadline, `media.rs:306-318` expired-blob quota accounting, `media.rs:410-414` sidecar cleanup, docs aligned; Engram saved (`topic_key review/media-locks-hardening-followup`, id 38).
- Additional gates re-run on the isolated branch: `measure_shot.sh` → `MEMORY_SHOT_PASS` (ELF 145,624 B; VmHWM 704 KiB ≤ 51,200; no-display exit 3; residual 0); aarch64 musl release built with zig 0.13.0 (nightly `build-std`, `panic=immediate-abort`) + `smoke_aarch64.sh` → `AARCH64_QEMU_PASS`; `measure_shot_cgroup.sh` under docker `--privileged --cgroupns private` → `CGROUP_DELEGATED_PASS` (`oom_shot_rc=4`, `shot_cgroup_oom_kill_enforced=1`, residual dirs 0). `git diff --check` clean.
- Fix #9 (`crates/mcode-daemon/src/media.rs`): updated `extractor_runs_confined_and_returns_stdout` to scan `std::env::temp_dir()` for `mcode-media-<pid>-*` (serialized against `extractor_output_over_cap_is_rejected` via a test `Mutex`) and assert no temp dir was placed in `wd`; re-ran `cargo fmt --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test -p mcode-daemon extractor_runs_confined_and_returns_stdout`, and `cargo test --workspace` (`99 passed / 0 failed / 3 ignored`).

## mcode-http: Fase A (`crates/mcode-http`, rama `feat/mcode-http`)

- Scope & design decisions (`docs/opencode-compat.md`): dual-generation OpenCode API (`v2` `/api/*` + `v1` root routes) over plain HTTP/SSE (`poll(2)` reactor, zero `tokio`/`hyper`), fail-closed outside loopback unless `MCODE_HTTP_PASSWORD`/`MCODE_HTTP_PASSWORD_FILE` (`0600` regular file via `symlink_metadata`) is set, constant-time SHA-256 Basic/`?auth_token` auth (`split_at_checked(6)` against UTF-8 DoS, `WWW-Authenticate` gated on missing/`navigate` `Sec-Fetch-Mode`, `+` preserved in query tokens), Landlock RO confined strictly to `<state_dir>/sessions/` + Unix socket connect (denies `<state_dir>/auth`) + seccomp no-exec. History reads `events.wal` via `mcode_core::wal::WalRecordHeader::decode` (`MAGIC` checked before allocation) with `(ino, mtime, mtime_nsec, size)` compaction invalidation + live active-turn merge (`ToolStatus` intermediate gap documented).
- Concurrency & shutdown fixes verified by `tear-mbt`: `DaemonPool::has_session_stream` (`crates/mcode-http/src/daemon.rs`), prioritizing per-session streams before `control` in `all_conns_mut`, deferring `POLLHUP` closure (`hup_conns`) until after `handle_daemon_event`, `sync_waiters` dead-conn 503 cleanup, `peer_eof` half-close handling, and canonical `perm_request_id` on `PermissionReply` (`crates/mcode-http/src/main.rs`).
- Workspace & MBT gates: `cargo fmt --check` (workspace + `tear-mbt`) 0; `cargo clippy --workspace --all-targets -- -D warnings` + `tear-mbt` clippy 0; `cargo test --workspace` **108 passed / 0 failed / 3 ignored** (11 unit + 2 E2E integration tests in `mcode-http`); `cargo test --release -p mcode-core -- --ignored` 3 passed; `mcode-core` cross-checks (`host`, `x86_64-unknown-none`, `aarch64-unknown-linux-musl`) 0; `cargo run --manifest-path tear-mbt/Cargo.toml` → `TEAR_MBT_PASS: Phase 1 + Phase 2 + Phase 3 + HTTP invariants verified`; `shellcheck scripts/*.sh && bash -n scripts/*.sh` 0.
- Memory & deploy verification: `docker run ... alpine:3.20 nft -c -f deploy/nftables/mcode.nft` → `NFT_SYNTAX_OK`; `docker run ... ubuntu:24.04 systemd-analyze verify` (`mcode-daemon.service`, `mcode-tg.service`, `mcode-http.service`) → `SYSTEMD_VERIFY_OK`; `./scripts/measure_mem.sh` → `MEMORY_GATES_PASS`.
- Veredictos independientes Fase A:
  - `mcode-http-verifier` (re-review tras fix `auth.rs` + seguimientos): **APROBADO** (`108 passed / 0 failed / 3 ignored`, 3 fuzzers, `TEAR_MBT_PASS`, 0 bloqueantes).
  - `mcode-http-mem-auditor` (`MCODE_SKIP_BUILD=1 ./scripts/measure_mem.sh`, 2 corridas deterministas `0 KiB` dispersión): **APROBADO** (`MEMORY_GATES_PASS`; `http_elf_bytes=415,880 B`, `http_idle: uss_kb=416 rss_kb=424 pss_kb=416 dirty_kb=32 shared_clean_kb=8` vs límite `8,192 KiB`; `daemon_elf_bytes=1,456,440 B`, `cold_idle uss_kb=940`, `warm_idle_real_tls rss_kb=1,368`, `active_delta_uss_kb=80`). Discrepancia investigada: la corrida inmediata tras `cargo build` dio `cold_idle=816 KiB` / `http_idle dirty_kb=416` por writeback reciente de página en caché, convergiendo en estado estacionario (`MCODE_SKIP_BUILD=1`) a `940` / `32 KiB` dirty con dispersión `0 KiB`.

## Merge a `main` (`Fase C`)

- `1873fae Merge branch 'feat/mcode-http'` + `b36ddf3 Merge branch 'hardening/media-locks'` sobre `main` (`SECURITY.md` y `docs/walkthrough.md` unificados conservando las 4 reservas + `Remote HTTP TLS`, `Cargo.lock` regenerado vía `cargo check --workspace`).
- Gates completos ejecutados en `main` (`b36ddf3`):
  - `cargo fmt --check` + `tear-mbt` fmt → exit `0`
  - `cargo clippy --workspace --all-targets -- -D warnings` + `tear-mbt` clippy → exit `0`
  - `cargo test --workspace` → **112 passed, 0 failed, 3 ignored** (`1` cli, `26` core + 3 ignored, `49` daemon, `11+2` http, `0+5` shot, `17+1` tg)
  - `cargo test --release -p mcode-core -- --ignored` → **3 passed, 0 failed** (`0.69s`)
  - `cargo check --lib -p mcode-core` (`host`, `x86_64-unknown-none`, `aarch64-unknown-linux-musl`) → exit `0`
  - `cargo run --manifest-path tear-mbt/Cargo.toml` → `TEAR_MBT_PASS: Phase 1 + Phase 2 + Phase 3 + HTTP invariants verified`
  - `shellcheck scripts/*.sh && bash -n scripts/*.sh` → exit `0`
  - `./scripts/measure_mem.sh` → `MEMORY_GATES_PASS` (`daemon_elf_bytes=1460536`, `http_elf_bytes=415880`, `cold_idle uss_kb=912`, `http_idle uss_kb=416`, `warm_idle rss_kb=1348`, `warm_idle_real_tls rss_kb=1432`, `active_delta_uss_kb=80`)
  - `./scripts/measure_shot.sh` → `MEMORY_SHOT_PASS` (`shot_elf_bytes=145624`, `shot_peak_vmhwm_kb=708`, `shot_no_display_exit=3`)
  - `smoke_aarch64.sh` en `main`: **no ejecutado en el host** (CI exige `zig 0.13.0` con sha256 pin; el host tiene `zig 0.17.1`).

## OpenCode Mobile compat (`Fase D`) y Deploy (`Fase E`)

- Probado `mcode-daemon --standalone --base-url http://127.0.0.1:<mock> --yolo` + `MCODE_HTTP_PASSWORD=testpass mcode-http` con `curl` y `opencode 2.6.0`:
  - Negativa: `GET /api/info` sin credenciales → `HTTP/1.1 401 Unauthorized` + `WWW-Authenticate: Basic realm="Secure Area"`.
  - Positiva (`-u opencode:testpass`): `GET /api/info`, `GET /api/health`, `GET /global/health` (v1), `GET /api/session` (`[]`), `POST /api/session` (`ses_mobile-test`), `GET /api/session/ses_mobile-test`, `POST /api/session/ses_mobile-test/prompt`, `GET /api/session/ses_mobile-test/message` (`content:[{"type":"text","text":"pong-from-mcode"}]`), `GET /session/ses_mobile-test/message` (`info` + `parts`), `GET /api/provider`, `GET /api/location` → todos `HTTP 200`.
  - SSE `GET /api/event`: capturados `server.connected`, `session.execution.started`, `session.status`, `session.step.started`, `session.text.started`, `session.text.delta` (`"pong-from-mcode"`), `session.text.ended`, `session.step.ended` (`tokens: {input:10, output:3}`), `session.execution.succeeded`, `session.idle` en formato `data: {"id":...,"type":...,"location":...,"data":...}\n\n`.
  - OpenCode CLI `2.6.0`: `OPENCODE_SERVER_PASSWORD=testpass opencode --server http://127.0.0.1:<port> models` y `http://opencode:testpass@...` listaron `mcode/deepseek-chat` y `mcode/deepseek-reasoner`; `opencode --server http://127.0.0.1:<port> .` abrió la TUI en PTY contra `mcode-http` (`BYTES_READ=11551` + prompt renderizado). Nota: `opencode 2.6.0` no tiene flag `--password`; autentica vía `OPENCODE_SERVER_PASSWORD` o userinfo en URL.
- Limitaciones conocidas / faltantes documentadas en `docs/opencode-compat.md` y `deploy/README.md`: sin assets Rune Web UI, sin QR `opencode pair` / OpenTunnel, sin progreso intermedio de tools auto-aprobadas (`BlockKind::ToolStatus` no emitido aún por `mcode-daemon`), prueba con teléfono físico `alvarolorentedev/opencode-mobile` pendiente fuera del sandbox local.
- Deploy actualizado: `deploy/systemd/mcode-http.service` con `MemoryMax=64M` y hardening completo, `deploy/nftables/mcode.nft` documenta acceso únicamente local / `tailscale0`, `deploy/README.md` añade sección `## OpenCode Mobile`.

## Cierre final (`Fase F`)

- Veredictos independientes finales sobre `main` (`ab8c5bf`):
  - `mcode-http-verifier` (read-only): **APROBADO** (`0` bloqueantes; `112 passed / 0 failed / 3 ignored`, `3` fuzzers `--ignored`, `3` cross-checks `mcode-core`, `TEAR_MBT_PASS`, `MEMORY_SHOT_PASS`, `shellcheck`/`bash -n` `0`, `/mnt/disk-c/Proyectos/clarkode` intacto, `0` dependencias prohibidas, `0` `serde_json::Value` en rutas calientes).
  - `mcode-http-mem-auditor` (`MCODE_SKIP_BUILD=1 ./scripts/measure_mem.sh`, 2 corridas sin procesos concurrentes, `0` divergencias `>5%` vs `BENCH.md` §6 y `AGENTS.md`): **APROBADO** (`MEMORY_GATES_PASS`; `http_elf_bytes=415,880 B`, `http_idle: uss_kb=416 rss_kb=424 pss_kb=416 dirty_kb=32 shared_clean_kb=8` vs `8,192 KiB`; `daemon_elf_bytes=1,460,536 B`, `cold_idle uss_kb=912`, `warm_idle loopback rss_kb=1,348`, `warm_idle_real_tls rss_kb=1,432–1,436`, `active_delta_uss_kb=80`, `tg_idle uss_kb=736`).
- Limpieza aplicada tras aprobar ambos subagentes:
  - `git worktree remove /mnt/disk-c/Proyectos/mcode-server-hardening`
  - `git branch -d hardening/media-locks feat/mcode-http`
  - `git worktree list` → solo `/mnt/disk-c/Proyectos/mcode-server ... [main]`; `git branch -a` → solo `* main`.
- Pendiente fuera de host local: prueba manual desde teléfono físico (`alvarolorentedev/opencode-mobile` en `http://<tailscale-ip>:4096` o túnel SSH con usuario `opencode` y `MCODE_HTTP_PASSWORD`), ejecución real de unidades systemd/nftables en VPS, y rebuild `aarch64` con CI pin `zig 0.13.0` (host tiene `0.17.1`).

## Opción 3: CLI `permissions.prompt` + rate limiting HTTP

- CLI (`crates/mcode-cli/src/main.rs`, test `crates/mcode-cli/tests/ask_permissions.rs`): `StreamEvent::PermissionsPrompt` + `permissions.reply` (`y`=allow_once, `s`=allow_session, resto/EOF=deny fail-closed); `--yolo` auto-aprueba sin TTY y el daemon registra `KIND_AUDIT` `yolo_allow` (test `yolo_auto_approves_ask_and_records_audit`); sin `--yolo` exige TTY. Cobertura daemon: `permission_broker_is_idempotent_and_rejects_unknown_ids`, `permissions_prompt_timeout_auto_denies_and_writes_audit`.
- HTTP (`crates/mcode-http/src/main.rs`): `RateLimiter` ventana deslizante por IP de peer, `MCODE_HTTP_RATE_LIMIT` (default `60` req/min), `429 Too Many Requests` + `Retry-After` (segundos), `GET /event|/global/event|/api/event` exentos. Test unitario `rate_limiter_slides_per_ip_and_reports_retry_after` + e2e `rate_limit_returns_429_retry_after_and_exempts_sse`.
- Evidencia curl (instancia efímera `MCODE_HTTP_RATE_LIMIT=2` contra daemon real): req1 `200 OK`, req2 `200 OK`, req3 `429 Too Many Requests` + `Retry-After: 60` + `{"error":"Too Many Requests","message":"rate limit exceeded"}`.
- Gates verdes: `cargo fmt --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace`, `cargo test --release -p mcode-core -- --ignored` (3 fuzzers), cross-checks `mcode-core` (`host`, `x86_64-unknown-none`, `aarch64-unknown-linux-musl`), `tear-mbt` → `TEAR_MBT_PASS`.

## Checkpoint 2026-12-17 — Adaptadores Telegram + WhatsApp (Paso 0/1/2)

- **Paso 0/1**: `docs/telegram-bot-analysis.md` y `docs/whatsapp-rchat-analysis.md`; diseño
  confirmado por usuario: paridad núcleo + adjuntos/voz en `mcode-tg`, WhatsApp Cloud API con
  túnel, evaluar/implementar MTProto userbot, aceptar `wa-rs` (techo 32 MiB).
- **mcode-tg extendido**: `/sessions`, `/new`, `/abort`, `/rename`, `/model`, `/plan`/`/build`,
  stale-update >60 s, permisos con cierre visual, fotos/documentos/audio vía `media.ingest`
  (`SCM_RIGHTS`), voz vía STT Whisper-compatible, archivos de texto inyectados al prompt.
- **mcode-wa**: proceso separado con `wa-rs` 0.2 vendorizado/parcheado (copiado del vendor de
  R-Chat en solo lectura), QR en terminal, SQLite de sesión, `WA_ALLOWED_JIDS`, texto/adjuntos,
  comandos de permisos/cancel, `--mock-stdio` para loopback.
- **mcode-wa-cloud**: webhook `GET/POST /webhook`, HMAC-SHA256 obligatorio, verificación Meta,
  descarga Graph media → `media.ingest`, respuestas Graph API, allowlist, comandos de permisos.
- **mcode-tg-user**: userbot MTProto con `grammers` 0.12, sesión SQLite, login interactivo/env,
  texto + permisos/cancel por comandos, allowlist de peers, `--mock-stdio` para loopback.
- **Evidencia**: tests unitarios + loopback en las 4 adaptaciones (`mcode-tg`, `mcode-wa`,
  `mcode-wa-cloud`, `mcode-tg-user`); `cargo fmt --check`, `clippy -D warnings`,
  `cargo test --workspace`, `tear-mbt`; mediciones en `BENCH.md` §7 y gates nuevos en
  `scripts/measure_mem.sh`. Deploy runit en `deploy/runit/` + systemd templates y README.
- **Pendiente**: prueba física con credenciales reales de Telegram userbot/Cloud API; MBT de
  WhatsApp real con QR emparejado (requiere teléfono); revisión de reviewer/mem-auditor al cierre.

### Correcciones post-reviewer (bloque adaptadores)

- `mcode-wa`: descarga de media con `download_to_writer` + `CappedSink` de 16 MiB
  (segundo chequeo de longitud) para evitar buffer ilimitado si `file_length` falta/forja.
- `mcode-tg-user`: filtra `PeerKind::User` antes de allowlist/turno; allowlist evaluada
  solo en chats privados; `split_text` mide unidades UTF-16 (no chars) para Telegram.
- `mcode-wa-cloud`: HMAC-SHA256 con `ring::hmac` (sin SHA-256/HMAC propio).
- Prompts de `mcode-wa`/`mcode-wa-cloud` recortados con `cap_prompt_for_mcd` por debajo
  de `MAX_MCD_LINE` (text files de 64–256 KiB ya no fallan `turn.send`); tests añadidos.
- Docs: `SECURITY.md`, `README.md`, `docs/telegram-bot-analysis.md` y
  `vendor/wa-rs/LOCAL_PATCHES.md` actualizados; loopbacks ahora afirman capability
  matrix de `hello` en los 3 adaptadores nuevos.
- Cobertura: nuevo `crates/mcode-tg/tests/media.rs` ejercita de punta a punta
  `getFile`/descarga Telegram → `media.ingest` (`SCM_RIGHTS`) → `turn.send` con
  `media_ids`, y nota de voz → STT Whisper multipart → `turn.send` texto.
- `mcode-wa`: fallback `@lid` → JID PN con `get_phone_number_from_lid`; licencias
  MIT añadidas a `vendor/wa-rs-core` y `vendor/wa-rs-proto`.
- `mcode-tg`: añadidos `/effort`, `/undo`, `/compact`, `/status` (`effort.set`,
  `session.undo`, `session.compact`, `health`/`model.get`/`plan.get`), con loopback
  en `tests/media.rs`.
- `mcode-tg`: ASR/OCR DeepSeek automáticos cuando hay `DEEPSEEK_API_KEY` /
  `~/.mcode/auth` (`POST /v1/tools/asr` para voz/audio; fallback OCR visión
  `deepseek-flash` para modelos solo texto); validado en vivo contra
  `api.deepseek.com` (WAV flite transcrito y `red.png` descrito) y con tests
  unitarios de request/parseo.
- `mcode-tg` MarkdownV2: razonamiento streamed fusiona sus spans en una sola
  entidad `_..._` (antes `_a__b_` hacía que Telegram interpretara `__`/entidad
  italic inválida y rechazara `sendMessage`/`editMessageText` en producción);
  test `adjacent_reasoning_spans_render_one_italic_entity`.
- `mcode-wa` y `mcode-wa-cloud`: ASR/OCR DeepSeek equivalentes (voz/audio →
  `POST /v1/tools/asr`; imágenes con modelo solo texto → visión
  `deepseek-flash` vía `model.get` + `model_caps`), key desde env/`~/.mcode/auth`
  (`0600`), tests unitarios de request/parseo. `http_request` de `mcode-tg` y
  `mcode-wa-cloud` ahora prueba todas las direcciones DNS resueltas (evita
  timeouts de Telegram cuando IPv6 no tiene salida).
- `mcode-tg` presentación: parser Markdown propio (`render_markdown_chunks`)
  convierte encabezados, negrita/cursiva, código, enlaces, listas, citas y
  tablas a MarkdownV2 (antes se veían `##`, `**`, `|...|` en crudo); probado
  contra la Bot API real y con tests unitarios.
- `mcode-daemon`: al reanudar un turno tras tool-calls separa iteraciones con
  línea en blanco en el stream y persiste en WAL solo el contenido de la
  iteración actual (`TurnDriver::content_start`); antes el mensaje final
  duplicaba todo el texto de progreso concatenado sin separador.
- `mcode-tg`/`mcode-wa-cloud`: `connect_any` itera todas las IPs DNS con
  timeout de 5 s; el log real de Telegram mostró timeout al conectar con la IP
  IPv6 sin ruta.
- `mcode-tg` UX final: el razonamiento/progreso se muestra en un mensaje
  temporal (se oculta en cuanto empieza la respuesta o llega `turn.reset`) y la
  respuesta final se envía solo con contenido final, dividida por secciones
  (`render_final_chunks`, máximo 2400 UTF-16 por mensaje; encabezados, tablas y
  párrafos como mensajes separados). Añadido evento opcional `turn.reset` en
  `mcd/1` (documentado en `MCD_SCHEMA.md`, ignorado por clientes antiguos) y
  loopback `telegram_thinking_temp_reset_and_segmented_final`.
- `mcode-http` pairing oficial: `POST /api/pair` (código aleatorio 16 B, TTL
  300 s, un solo uso) + `GET /auth/connect/:code` (token de sesión HMAC-SHA256
  con formato OpenCode, aceptado como password Basic), `--pair` imprime link +
  QR de terminal con `qrcode`; verificado en vivo con el servicio runit y test
  e2e de pairing.

## Checkpoint 2026-12-17 (ronda 1) — inventario OpenCode 2.5.1 en `mcode-http`

Baseline: `git log` en `0bb8095`; `git status` mostraba 7 archivos modificados sin
commitear (`model_caps.rs`, `provider.rs`, `reactor.rs`, `session.rs`,
`mcode-http/{main,sse,types}.rs`) con `mcode-http` sin compilar (9 errores). Se
completó y reparó ese trabajo a medias.

Hecho en esta ronda:
- Compila todo el workspace (`cargo check -p mcode-http --all-targets` sin errores).
- `send_agent_info` implementado (`crates/mcode-http/src/main.rs:3519`) con forma
  `Agent.Info` 2.5.1 (`id,name,request{headers,body},description,mode,hidden,permissions`)
  para `GET /api/agent` (array) y `/api/agent/:id` (objeto); 404 si no es `build`.
- `V1ProviderInfo` (con `models`) separado de `V2ProviderInfo` (sin `models`);
  `/api/provider` y `/api/provider/:id` devuelven `Provider.Info` 2.5.1.
- `v2_model_info` (`main.rs:3955`) usa el `ModelSpec` estático como fuente única
  para modelos conocidos (contexto, salida, variantes, coste, temperatura,
  capabilities) y el catálogo del daemon solo como fallback; corrige la
  incoherencia `limit.input > limit.context` y `variants: []` en modelos que razonan.
- `V2ModelVariant { id, settings: { reasoningEffort } }` (schema `Model.Variant`).
- Ruta `/api/experimental/session/:id/wait`: las peticiones pendientes se
  responden (204) al terminar el turno de la sesión (`main.rs`, `DaemonEvent::TurnDone`),
  en vez de quedar colgadas (campos `WaitRequest` muertos).
- Test del `effort.set`: el mock del daemon en `crates/mcode-http/tests/http.rs`
  no implementaba `effort.set` (daba `E_UNSUPPORTED` → 501); añadido el handler
  con la forma real (`session_id, model, effort`). Variant↔effort verificado:
  `POST /api/session/:id/model {"variant":"high"}` → 204 y `GET` devuelve
  `model.variant = "high"`.

Bug de borrado (raíz): `GET /api/session/:id` llamaba a `session.open` sin
`create_only`, y `SessionManager::resolve_idx` → `open_or_create(name,false)`
**recrea** la sesión si no existe (`crates/mcode-daemon/src/session.rs`), así que
un `GET` tras `DELETE` resucitaba la sesión y el directorio. Fix mínimo en el
adapter: el `GET` comprueba `sessions_dir/<name>` (acceso RO ya permitido por
Landlock) y responde 404 si no existe (`crates/mcode-http/src/main.rs`). Test e2e
extendido: tras `DELETE` (204), `GET` es 404 y el directorio no reaparece.

Evidencia curl (daemon real del usuario en `/run/user/1000/mcode/control.sock`,
`mcode-http` en `127.0.0.1:4517`):
- `/api/model`: `hy4-flash-free ctx=1048576 in=983040 out=65536 variants=[low,medium,high]`.
- `/api/provider`: `[{"id":"mcode","name":"M-Code","integrationID":"mcode","activation":"enabled","package":""}]`.
- `/api/location`: `{"directory":...,"project":{"id":"prj_mcode",...}}`.
- `/api/fs/list`, `/api/fs/find?query=main`, `/api/fs/read/README.md`: 200 con datos reales.
- Ciclo sesión: `POST /api/session` → `GET` 200 → `DELETE` 204 → `GET` 404 (dos veces).

Gates: `cargo fmt --check` 0; `cargo clippy --workspace --all-targets -D warnings` 0;
`cargo test --workspace` 164 passed / 0 failed; `tear-mbt` `TEAR_MBT_PASS`.

Pendiente / siguiente paso: `measure_mem.sh` (mcode-http ≤ 8 MiB USS) en curso;
revisar `/api/agent` id (`build`), coste real de modelos de pago y prueba con la TUI.

### Ronda 1b — re-verificación tras el último cambio (`/api/model/default` → `Model.Info`)

Los gates de la ronda 1 eran previos al cambio de `/api/model/default`; se
reconstruyó y re-verificó todo el estado final:
- `cargo build -p mcode-http` OK; `mcode-http` reiniciado en `127.0.0.1:4517`
  contra el daemon real (`/run/user/1000/mcode/control.sock`).
- `GET /api/model/default` → `data` es un `Model.Info` completo
  (`id, modelID, providerID, name, capabilities{tools,input,output,temperature},
  variants[{id,settings{reasoningEffort}}], time, cost, status, enabled, limit`),
  no un `Model.Ref`.
- `GET /api/project` → `[{ id:"prj_mcode", canonical, name:"mcode-server",
  time{created,updated,active}, sandboxes:[] }]`.
- Gates re-ejecutados: `cargo fmt --check` 0; `cargo clippy --workspace --all-targets
  -D warnings` 0; `cargo test --workspace` 164 passed / 0 failed; `tear-mbt`
  `TEAR_MBT_PASS`; `measure_mem.sh` `MEMORY_GATES_PASS`.

## Checkpoint 2026-12-17 (ronda 2) — proveedores declarativos en config.json

Decisión del usuario: lista plana `providers` en `config.json`, migrando a solo
`config.json` (sin `MCODE_BASE_URL`/`MCODE_API_KEY`/`MCODE_MODELS`/`MCODE_OFFICIAL_*`
ni `--base-url`/`--model` para proveedores), y "todo, adapters incluidos".

Hecho (daemon + core):
- `mcode-core/src/providers.rs` (`#![no_std]`): `ProviderConfig<'a>` + `provider_for_model`
  / `provider_by_id` (contrato compartido). Test `routes_models_to_their_provider_and_reports_unknown`.
- `mcode-daemon/src/config.rs`: `providers[]` y `default_provider` en `RawConfigFile`;
  `ProviderEntry`/`ModelEntry`; `resolve_providers` valida ids, deduplica modelos y
  rellena límites desde `model_caps` salvo `context`/`output`/`vision` declarados.
- `DaemonConfig` ya no tiene `base_url/api_key/official_*`: `providers` + `default_provider`.
  `upstream_for_model` enruta por modelo (fallback al proveedor por defecto/primero).
- `parse_args` deriva el modelo por defecto del primer modelo del proveedor por defecto;
  `--base-url/--model` y las env de proveedor eliminadas (`--effort` se mantiene).
- `model.list` sirve el catálogo de `providers` (rotando el modelo por defecto primero).
- Código muerto eliminado (`DEFAULT_BASE_URL`, `DEFAULT_OFFICIAL_*`, `resolve_api_key`,
  `resolve_official_api_key`, `model_catalog`, `BUILTIN_MODELS`, `ModelSpec`) y sus tests.
- `cargo check -p mcode-daemon --all-targets` sin warnings; `cargo test -p mcode-daemon`
  56 passed / 0 failed.

Pendiente: adapters (tg/wa/wa-cloud/tg-user leen `providers` para ASR/OCR en vez de
`MCODE_OFFICIAL_*`); `mcode-http` usa el provider de `providers`; scripts de gates
(`measure_mem.sh`, `smoke_aarch64.sh`) y `tear-mbt` que arrancan el daemon con env;
docs (`README.md`, `AGENTS.md`, `deploy/README.md`); OpenKodo en `config.json`.

## Checkpoint 2026-12-17 (ronda 3) — descubrimiento automático de modelos

Problema: los modelos de OpenKodo se listaban mal (reasoning=false, sin efforts,
contexto repetido) porque los metí a mano en config.json. Debe detectarse solo.

Hecho:
- `mcode-core::model_caps::ModelSpec` gana `wallet_only` y helpers `context()` /
  `supports_effort()`; los efforts reales de OpenKodo viven ahí
  (`none|low|high|max` → `low|high`; `low|medium|high`; muse `minimal..max`).
- `mcode-daemon/src/discover.rs`: consulta `GET {base}/v1/models` (auth) y
  `GET {base root}/api/public/models` (catálogo) con la misma pila TLS del reactor
  (`UpstreamTransport`, poll con deadline), y fusiona contexto, salida máxima,
  vision, efforts mapeados y wallet_only sobre lo declarado. Best effort: si no hay
  red, se conserva lo de config. Tests unitarios del parseo/merge y de las URLs.
- Es **perezoso**: se ejecuta una sola vez al primer `model.list` (campo
  `discovered` en `DaemonReactor`), no en `bind`, para no cargar TLS en frío
  (la ronda anterior subió `cold_idle` a 1328 KiB > 1228 y falló el gate).
  `MCODE_DISCOVER=0` lo desactiva; tear-mbt lo fija a 0 (su mock cuenta peticiones).
- `model.list` (mcd/1) añade `efforts[]` opcional por modelo; `mcode-http` los usa
  en `variants` en vez de solo el spec estático.
- config.json del usuario: OpenKodo queda con solo `id` por modelo; el resto se
  descubre.

Pendiente: confirmar `MEMORY_GATES_PASS` con el descubrimiento perezoso; commit.

## Checkpoint 2026-12-18 — P1-B `mcode-acp` + fix de título

P1-B (servidor ACP stdio sobre `mcd/1`):
- Nuevo crate/binario `crates/mcode-acp` (`tokio`-free, reactor `poll(2)`):
  `initialize`, `session/new|list|load|resume|close|prompt|cancel|set_mode|set_config_option`;
  eventos `session/update` y request servidor→cliente `session/request_permission`.
  Conexión `mcd/1` persistente por sesión (eventos + turnos + permissions) y
  conexiones temporales para RPCs cortos. Mapeo completo en
  `docs/agent-harness-compat.md` (P1-B + matriz ACP ↔ `mcd/1`).
- `mcd/1` aditivo: `session.close` en `mcode-core/src/mcd.rs`,
  `mcode-daemon/src/{session,reactor}.rs` y `MCD_SCHEMA.md`; test de codec en
  `mcd.rs`.
- Tests: `crates/mcode-acp/tests/acp.rs` (mock daemon Unix multi-conexión,
  cliente ACP hijo, golden JSON-RPC de initialize/new/prompt/streaming/permiso/
  cancel/mode/config/list/load/resume/close/errores).
- `scripts/measure_mem.sh` añade `mcode-acp` a build, `acp_elf_bytes` y
  `acp_idle` (gate 8192 KiB USS); medido 190,592 B ELF / 216 KiB USS en
  `BENCH.md` §8.
- `AGENTS.md`, `README.md`, `docs/agent-harness-compat.md` y CI actualizados.

Fix de título OpenCode (sin cambiar `ses_<name>`):
- `mcode-http` persiste títulos en `<state_dir>/titles/<name>.title` (0600,
  atómico `tmp + fsync + rename`, máx. 4096 B) para `PATCH /api/session/:id`,
  `command rename`, creación con título y fork; carga al arrancar; `DELETE`
  borra el sidecar.
- Landlock: RW solo en `<state_dir>/titles/` (además de RO en `sessions/`,
  `media/`, `workdir`); test de confinamiento actualizado y test unitario
  `titles_persist_roundtrip_and_remove`; test e2e verifica el título tras
  reiniciar `mcode-http`.
- Docs: `docs/opencode-compat.md` y `SECURITY.md`.

Verificación (Gates): `cargo fmt --check`, `cargo clippy --workspace
--all-targets -- -D warnings`, `cargo test --workspace`, `cargo test
--release -p mcode-core -- --ignored`, `tear-mbt`, `measure_mem.sh`,
cross-check `no_std` y `shellcheck`. Reviewer independiente: **APROBADO**;
sus 3 gaps se cerraron antes del commit: test de daemon `session.close`
(`session.rs` unitario + `reactor.rs` e2e de wire con WAL preservado y
`E_NOT_FOUND` por id), test ACP de cierre con prompt activo
(`turn.cancel → turn.done(cancelled) → session.close`), y reintento de página
en `session/load` si una página de 100 mensajes excede el frame de 64 KiB.
Pendiente: autorización de commit; P2-A/P3 no autorizados aún.

## Checkpoint 2026-12-18 — P2-A superficies avanzadas OpenCode

- P1-B + fix de título commiteado (`180918d`) con autorización del usuario; P2-A autorizado.
- `mcode-http`: `GET /api/session/:id/context` real (reutiliza WAL, que ya está compactado en sitio).
- Resto de superficies P2-A conocidas: `501` con `{"error":"E_UNSUPPORTED"}` tipado
  vía `send_unsupported` + `is_unsupported_surface` (worktree, shell/pty/persistent-pty,
  mcp, job/automation, credential/integration subpaths, form, migration, usage,
  export/import/stats/log/context-usage/context-raw, environment/background/view/generate/move/synthetic,
  diff, steer). Sin listas vacías ni 204 falsos.
- Test e2e `p2a_surfaces_are_typed_unsupported_and_context_reads_wal` (crea sesión,
  `/context` 200, 37 rutas P2-A + `PATCH inbox` steer (38 asserts) → 501 + `E_UNSUPPORTED`).
- Docs: matriz `docs/agent-harness-compat.md` y `docs/opencode-compat.md` §5b.
- Motivo de no implementar worktree/shell/PTY/MCP/forms: requieren escritura git en
  `--workdir`, gestor PTY o métodos `mcd/1` nuevos. Queda como trabajo real futuro.

## Checkpoint 2026-12-18 — Bloque A (producción) + Bloque B (MCP panel y shell)

### Bloque A
- Remoto `origin https://github.com/SrDicov/mcode-server` (público) y rama
  `feat/adapters-telegram-whatsapp` subida (`bc5c3e8`, `180918d`, `aa2b953`).
- `docs/deploy-state.md`: sistema Void+runit, servicios verificados (daemon,
  http Tailscale `100.125.0.87:4096`, tg), socket/estado, arranque tras reboot
  (login + Linger, límite conocido sin systemd), verificación, redespliegue.
- aarch64: zig 0.13.0 pin con sha256 verificado, cross-build `build-std`,
  `smoke_aarch64.sh` → `AARCH64_QEMU_PASS`.
- CI run 50407817268: job `test` y musl x86_64 verdes; falló el smoke qemu
  porque Ubuntu 26.04 ya no instala `qemu-user-static` (paquete virtual).
  Workflow corregido con fallback `qemu-user-binfmt`/`qemu-user` y
  comprobación del binario `qemu-aarch64(-static)`. Pendiente re-push.

### Bloque B
- B.1 MCP panel: método aditivo `mcd/1` `mcp.list` (`mcode-core/src/mcd.rs`,
  documentado en `MCD_SCHEMA.md`) devuelve `{servers:[{name,status,error?}]}`
  solo de la config global (nunca command/env); `mcode-daemon` deriva
  `connected` (cliente vivo en algún tool ctx), `failed` (startup error o
  cierre) o `pending` (aún sin ctx), con `MAX_SERVERS=8` como límite.
  `GET /api/mcp` en `mcode-http` responde `{location:{directory},data:[...]}`;
  add/remove/connect/disconnect runtime siguen `501 E_UNSUPPORTED` (config
  estática, servidores se arrancan per-session).
- B.2 Shell: `POST /api/session/:id/shell` → `501 E_UNSUPPORTED` con mensaje
  que remite a `POST /api/session/:id/prompt` + tool `bash` (no hay ejecución
  directa de shell en `mcd/1`).
- Tests: `mcp_list_method_and_result_roundtrip` (core),
  `server_state_reports_pending_and_startup_failures` (daemon),
  `p2a_surfaces_are_typed_unsupported_and_context_reads_wal` (http: `GET
  /api/mcp` 200 con 3 estados y mensaje de shell verificado).
- Docs: `docs/agent-harness-compat.md`, `docs/opencode-compat.md`.

### Gates (2026-12-18)
- `cargo fmt --check`, `cargo clippy --workspace --all-targets -- -D warnings`,
  `cargo test --workspace`, fuzzers release `--ignored` (3 x 1M),
  `tear-mbt` → `TEAR_MBT_PASS`, cross-checks `no_std` (lib, x86_64-none,
  aarch64-musl), `shellcheck` + `bash -n`, `measure_mem.sh` →
  `MEMORY_GATES_PASS` (cold 1196, warm 1416, real-TLS 1440 KiB USS).
- Reviewer independiente: **APROBADO con reservas, sin bloqueantes**. Cerrados:
  `docs/deploy-state.md` aclara que los binarios desplegados son previos a
  P1-B/P2-A y que falta instalar `mcode-acp`; test de agregación MCP
  (`mcp_status_rows`: connected gana a failed, `MAX_SERVERS`, pending) +
  `Connected`/`Failed` tras crash en el mock real; `POST /session/:id/shell`
  responde 501 también en v1. No aplicados (fuera de alcance): estado
  `startup_errors` como mapa estructurado y refresco `try_wait()` de hijo
  muerto en reposo (el estado se corrige en la siguiente llamada).
- Commits autorizados: `3a965e1` (Bloque A: CI fix + deploy-state) y
  `f8da8f8` (Bloque B: mcp.list + shell 501) pusheados a
  `origin/feat/adapters-telegram-whatsapp`.
- CI run **50409923510 verde**: `test`, musl x86_64, musl aarch64, gate ELF y
  aarch64 qemu smoke OK.
- Despliegue local 2026-12-18: revisión de secretos del repo público (sin
  `.env`/`config.json` trackeados; únicos matches: lectura de env en
  `auth.rs`/`mcode-tg-user`, token dummy de `scripts/measure_mem.sh` con
  cuerpo repetido, docs y fixtures protobuf). Binarios musl
  `mcode-{daemon,cli,tg,http,acp}` reconstruidos e instalados atómicamente;
  `sv restart mcode-{daemon,http,tg}` OK; verificado en vivo `mcode-cli
  doctor`, `GET /api/info` 200/401, `GET /api/mcp` 200 (0 servidores
  configurados), `POST /api/session/x/shell` 501 `E_UNSUPPORTED` con
  `bash` en el mensaje.
- Siguiente paso manual del usuario: probar OpenCode Mobile en el teléfono con
  `http://100.125.0.87:4096`, usuario `opencode` y password de
  `~/.config/mcode/http.pass`.

## Checkpoint 2026-12-18 — Publicación en `main` y presentación GitHub

- `main` avanzada por fast-forward `e03db4d..444c8f8` (23 commits de la rama
  `feat/adapters-telegram-whatsapp`, conservada como archivo merged) y publicada
  en `origin/main`.
- Presentación del repo: `README.md` reescrito (banner SVG
  `docs/assets/banner.svg`, badges de CI/licencia/Rust/no_std/musl/sandbox,
  diagrama Mermaid de arquitectura, tabla de crates y adaptadores, quickstart,
  superficies reales vs 501 tipados, modelo de seguridad, gates de memoria,
  índice de documentación); añadidos `LICENSE` (MIT, coherente con
  `Cargo.toml`), `CONTRIBUTING.md`, plantillas de issues y
  `.github/PULL_REQUEST_TEMPLATE.md`. SVG validado como XML, enlaces locales
  del README verificados (22, 0 roto) y YAML de plantillas/CI parseado.
- Metadatos GitHub configurados con `gh repo edit`: rama por defecto `main`,
  descripción y topics del proyecto, secret scanning + push protection,
  borrar rama al mergear, squash/merge/rebase disponibles. Estado verificado con
  `gh repo view`/`gh api`.
- CI de `main` ejecutado tras el push: run
  `https://github.com/SrDicov/mcode-server/actions/runs/50415518270` **verde**
  en `ed1f14a` (test, musl x86_64 + aarch64, gate ELF, smoke qemu aarch64);
  badge del README operativo (`badge.svg?branch=main` 200) y secret scanning
  + push protection activos en el repo público. La subida manual de la social
  preview (Settings > Social preview) queda como único paso opcional no
  expuesto por la API de GitHub.

## Checkpoint 2026-12-18 — Auditoría ponytail y cierre de gaps (main)

- **Gaps cerrados**: (1) `McpManager::startup_errors` ahora es
  `BTreeMap<String, String>` (`crates/mcode-daemon/src/mcp.rs`) en vez de
  `Vec<String>` con formato `"<server>: <err>"`; `server_state` consulta el
  mapa directamente y `reactor.rs` (`handle_mcp_list`) pasa `&mut` managers a
  `mcp_status_rows`. (2) `McpClient::poll_alive` llama `child.try_wait()` y
  `server_state`/`mcp_status_rows` refrescan el estado en cada `mcp.list`, de
  modo que un hijo MCP muerto en reposo pasa a `failed` sin esperar a una
  llamada de herramienta; se marca `reaped` para que `Drop` no haga `kill(-pid)`
  sobre un pid ya recolectado. Tests nuevos: `server_state_detects_idle_dead_child_via_try_wait`
  y ajuste de `server_state_reports_pending_and_startup_failures`/agregación.
- **`serde_json::Value` eliminado de rutas de producción de `mcode-daemon`**:
  `discover.rs` (catálogos de modelos) y `tools.rs` (`--describe` de plugins y
  validación de args) ahora usan `mcode_core::json_scan::JsonCursor`. Se
  conservó la semántica de los parsers anteriores (prioridad `key`/`data`/`models`,
  tolerancia a campos mal tipados, fallback de modalidades) con tests nuevos
  `parse_models_accepts_wrappers_and_ignores_mistyped_fields` y
  `parse_plugin_describe_reads_tools_unescapes_and_caps`. `Value` solo queda en
  `#[cfg(test)]`.
- **Deuda de lint/SAFETY**: eliminado el tipo muerto `McdTurnCancelResult`
  (`mcode-http/src/types.rs`); justificados los `allow(dead_code)` de structs
  wire (campos deserializados solo para validar tipos); `ToolRun.ok` pasa a
  `cfg_attr(not(test), allow(dead_code))`; añadidos comentarios `// SAFETY:`
  que faltaban en `mcp.rs` (segundo `fcntl`), `auth.rs` (restauración de env en
  test) y `main.rs` (`_exit` en hijo de test tras `fork`).
- **Dimensiones revisadas**: memoria/unsafe (sin `unsafe` no justificado en
  producción; el único límite conocido es `IoSlot::alloc().expect(...)` en
  `reactor.rs`, documentado en `SECURITY.md`: fallo de `mmap` de 80 KiB aborta),
  concurrencia (sin cambios; `try_wait` bajo `&mut` por contexto),
  límites de confianza (sin cambios), errores (grep de
  `unwrap/expect/panic/todo/unimplemented` en producción: todos con invariante
  local o buffer pre-dimensionado), recursos (`Drop` de MCP corregido),
  cripto/secretos (sin secretos nuevos; `git diff` sin credenciales),
  supply chain (sin deps nuevas; crates con `tokio` son adaptadores separados
  `mcode-tg-user`/`mcode-wa`, no `mcode-daemon`), shell/POSIX
  (`shellcheck scripts/*.sh` + `bash -n` OK), rendimiento/cache (sin regresiones
  de memoria), observabilidad (sin cambios).
- **Gates (HEAD de trabajo)**: `cargo fmt --check`, `cargo clippy --workspace
  --all-targets -- -D warnings`, `cargo test --workspace` (64 daemon + resto),
  `cargo test --release -p mcode-core -- --ignored` (3 x 1M fuzzers),
  cross-checks `no_std` (lib, `x86_64-unknown-none`, `aarch64-unknown-linux-musl`),
  `tear-mbt` → `TEAR_MBT_PASS`, `measure_mem.sh` → `MEMORY_GATES_PASS`
  (`active_delta_uss_kb=20`, warm real-TLS USS `1436 KiB`), `measure_shot.sh`
  → `MEMORY_SHOT_PASS` (`shot_elf_bytes=145624`, `shot_peak_vmhwm_kb=704`).
- **Despliegue local**: binarios musl `mcode-{daemon,cli,tg,http,acp}`
  reconstruidos e instalados; `sv restart` OK (daemon PID 2352, http 2348,
  tg 2347); `mcode-cli doctor` OK; `GET /api/info` 200 con auth / 401 sin auth;
  `GET /api/session` 200; `GET /api/mcp` 200 `{"location":...,"data":[]}`.
- **Commit/push a `main` y CI**: pendiente de ejecutar en este bloque.

### Ronda reviewer (read-only) — 7 hallazgos corregidos

Sin blockers, pero el reviewer rechazó el primer cierre (2 medios, 5 bajos);
todo corregido con regresión antes de commitear:

1. **[Media] `mcode-core/src/json_scan.rs`** — `next_str`/`skip_value` no
   validaban escapes ni números estrictos (`"\q"`, `"\u12"`, surrogates
   sueltos, `01`, `1e`) que antes rechazaba `serde_json::from_str::<Value>`.
   `next_str` ahora valida escapes RFC 8259 (incluidos pares sustitutos),
   UTF-8 y rechaza ceros a la izquierda; test nuevo
   `skip_value_rejects_invalid_escapes_and_leading_zero_numbers`.
2. **[Media] `mcode-daemon/src/mcp.rs`** — `poll_alive` reapeaba al líder sin
   barrer el process group (nietos vivos tipo `npx`→`node`). Ahora hace un
   peek `waitid(WNOWAIT)` (`leader_exited_nowait`) y si el líder murió,
   `kill(-pid, SIGKILL)` al pgid antes de `try_wait()` (pid/pgid aún reservado
   por ser zombie); test `server_state_detects_idle_dead_child_via_try_wait`
   lanza un background loop en el script y verifica que el nieto desaparece.
3. **[Baja] `mcp.rs`** — `poll_alive` ahora reapea aunque `dead` ya estuviera
   marcado por EOF/error de escritura, y `Drop` salta `kill(-pid)` si `reaped`.
4. **[Baja] `discover.rs`** — `json_str_owned` propaga `JsonError` en vez de
   convertir escapes inválidos en `String::new()`; catálogo con `"\q"` ahora
   devuelve `None` en vez de crear un modelo con id vacío (test en
   `parse_models_accepts_wrappers_and_ignores_mistyped_fields`).
5. **[Baja] `discover.rs`** — overflow de `context_window`/`max_output` sobre
   `u32` conserva la precedencia antigua: marca `*_overflow` y no cae a
   `context`/`maxOutput`; test incluido.
6. **[Baja] `tools.rs`** — `parse_plugin_describe` exige `name` string por
   entrada y valida todas las entradas (no trunca antes de validar); test
   cubre falta de `name` y `01` en `parameters`.
7. **[Baja] `mcode-http/src/auth.rs`** — comentarios `SAFETY` del test de
   password corregidos para no afirmar serialización inexistente (es el único
   test que muta/lee esas variables y restaura antes de terminar).

**Gates finales (re-ejecutados tras los fixes)**: `cargo fmt --check`;
`cargo clippy --workspace --all-targets -- -D warnings`;
`cargo test --workspace` (65 daemon, 34 core, resto OK);
`cargo test --release -p mcode-core -- --ignored` (3 fuzzers 1M);
cross-checks `no_std` lib/`x86_64-unknown-none`/`aarch64-unknown-linux-musl`;
`tear-mbt` → `TEAR_MBT_PASS`; `shellcheck` + `bash -n` → `SHELL_OK`;
`measure_mem.sh` → `MEMORY_GATES_PASS` (warm real-TLS USS `1436 KiB`,
`active_delta_uss_kb=20`); `measure_shot.sh` → `MEMORY_SHOT_PASS`
(`shot_peak_rss_kb=704`). Binarios musl reconstruidos e instalados; servicios
reiniciados (daemon 20460, http 20462, tg 20459); `mcode-cli doctor` OK;
`GET /api/info` 200 auth / 401 sin auth, `/api/session` 200, `/api/mcp` 200.

### Segunda ronda reviewer — 2 bajos restantes corregidos

- **`discover.rs`**: helper `pickup_u32(primary, overflow, fallback)` centraliza la
  precedencia original de `u32_field`: la primera clave numérica gana aunque
  desborde `u32` (no se prueba la siguiente), `max_output` ya no comparte flag
  con `maxOutput` y duplicados usan la última aparición (semántica de mapa
  `serde_json::Value`). Tests nuevos: `max_output=100` + `maxOutput=5e9` → `100`;
  duplicado overflow→válido → válido; `max_output` no numérico cae a `maxOutput`.
- **`mcode-http/src/auth.rs`**: `AuthConfig::load` lee las variables y delega en
  `load_with(bind, username, pw, file)`; `resolve_password` recibe `Option<&str>`
  y el test `non_loopback_bind_without_password_fails_closed` ya no muta el
  entorno del proceso (sin `unsafe` ni carreras con `env::temp_dir()` en paralelo).

**Gates tras ronda 2**: fmt/clippy/workspace tests/ignored 1M fuzzers/cross-checks
`no_std`/tear-mbt/SHELL_OK OK; `measure_mem.sh` → `MEMORY_GATES_PASS`
(warm real-TLS USS `1432 KiB`, `active_delta_uss_kb=20`); `measure_shot.sh` →
`MEMORY_SHOT_PASS`. Binarios musl reinstalados y servicios reiniciados
(daemon 24079, http 24081, tg 24080); `doctor` OK; `/api/info` 200 auth / 401 sin
auth, `/api/session` 200, `/api/mcp` 200.

- **Reviewer read-only final**: APROBADO (sin bugs nuevos en el diff; equivalencia de `pickup_u32`/`load_with` verificada).

- **Commit/push**: `155ea68` en `main`; CI run `50421640326` verde (gates, musl x86_64, ELF gate).

### Ronda debug 2026-12-19 — bug real en MarkdownV2 y flakes de suite

- **`mcode-tg/src/markdown_v2.rs:366` (Media)**: `split_oversized` hacía
  `max_units - cur_units` tras el fallback de un carácter sin comprobar que
  `cur_units > max_units`; con `max_units = 1`,
  `render_markdown_chunks(Block::plain("**#**x"))` paniqueaba por underflow
  (`attempt to subtract with overflow`, exit 101) y en release envolvía el
  presupuesto. Con `max_units = 0`, bloques `ToolStatus` (`prefix = 1`) o
  `max_units <= prefix + overhead`, el `continue` de la rama superior no consumía
  `rest` (bucle infinito; observado colgado >2:50). Producción usa
  `TELEGRAM_MAX_UTF16 = 4096`, pero `render_chunks` es API pública. Fix: guarda
  `cur_units >= max_units || max_units <= prefix_units + overhead` que solo hace
  flush si hay contenido y, si no, cae al fallback de un carácter con
  `saturating_sub` de presupuesto. Tests permanentes:
  `markdown_chunks_degenerate_limit_does_not_underflow` (falla antes, exit 101) y
  `render_chunks_never_panics_or_hangs_for_random_inputs` (500 inputs × 5 kinds ×
  7 límites). Fuzz dirigido post-fix: 5,000 inputs × 9 límites × bloques variados
  sin panics ni hangs (9.99 s).
- **Flakes de suite (Baja) `session.rs` y `reactor.rs`**: la suite del daemon
  fallaba ~2-5 % de corridas con `E_BUSY` al reabrir una sesión justo tras
  `close`/`drop`. Causa raíz: forks concurrentes de otros tests retienen el fd
  `O_CLOEXEC` del `.lock` hasta el `exec` (ventana de ms) y el `flock` falla; el
  producto es fail-closed. Solo tests: `open_or_create_retry` (100 × 2 ms) en los
  2 reopens de `session.rs` y reintento acotado de `session.open` (20 × 5 ms) en
  `e2e_session_close_unloads_without_deleting_wal`. Evidencia: 3 fallos pre-fix
  (1/25 flock, 2/80 close, 1/25 reactor) → 0/100 corridas completas post-fix.
- **SAFETY (Info) `mcode-http/src/main.rs`**: 9 bloques `unsafe { libc::_exit(N) }`
  del test de confinamiento sin `// SAFETY:`; ahora un único helper local
  `exit_child` en el hijo del fork con `// SAFETY:` (mismo comportamiento). Scan:
  HEAD 245 líneas `unsafe` / 8 líneas sin justificar → 237 líneas / 0 sin justificar.
- **Audit residual**: `cargo audit` → RUSTSEC-2026-0620 (`curve25519-dalek 4.1.3`,
  AVX-512; solo `mcode-wa`/`wa-rs-libsignal`; 0 apariciones en bins desplegados;
  CPU sin `avx512ifma`/`avx512vl`; sin upgrade upstream) y warnings unmaintained
  `bincode`/`chrono`. `cargo deny` sin `deny.toml` (no es gate). Evidencia
  completa en `debug_baseline.txt`.

**Gates ronda debug**: `cargo fmt --check`; clippy workspace `-D warnings`;
`cargo test --workspace` y `cargo test --release --workspace` 183 passed / 0 failed / 3 ignored; fuzzers 1M ignored 3
passed; cross-checks `no_std`; `tear-mbt` `TEAR_MBT_PASS`; `shellcheck`/`bash -n`
`SHELL_OK`; ASan/TSan (core 34, daemon 65, tg 29, http 14) 0 reportes; Miri 34
passed sin UB (`PBT_MAX_RUNS=8`); `measure_mem.sh` `MEMORY_GATES_PASS`
(warm real-TLS USS 1432 KiB); `measure_shot.sh` `MEMORY_SHOT_PASS`; cobertura
46.61 % → 46.91 % líneas (markdown_v2 85.60 % → 91.37 %).

**Resumen**: auditoría "delusional" (audit + debug): encontrado bug real en
`markdown_v2.rs:366` (underflow + hang con `max_units` degenerados), detectado
por fuzzing dirigido (20k inputs). Fix + property test permanente. 183 tests
passing (debug y release), ASan/TSan/Miri limpios, cobertura 46.61 % → 46.91 %.
RUSTSEC-2026-0620 documentado en `SECURITY.md` (no explotable en este host, no
afecta binarios desplegados).

## Checkpoint 2026-12-19 — contrato OpenCode 2.6.4

- `crates/mcode-http/src/main.rs`: `OPENCODE_COMPAT_VERSION = "2.6.4"`
  (`/api/info`, `/global/health`, `/api/health`, `/openapi.json`); delta
  `git diff v2.5.1..v2.6.4` revisado contra el tag `v2.6.4` de `anomalyco/opencode`
  y el binario local `opencode v2.6.4`.
- Nuevos: `session.view` (`POST /api/session/:id/view` con `{"idle": <número>}`
  → 204 no-op si la sesión existe; 400 inválido; 404 inexistente) y
  `session.form.list` (`GET /api/session/:id/form` → 200 `{"data":[]}` si la
  sesión existe; mutaciones de forms siguen 501). Superficies 2.6.4 no
  soportadas pasan de 404 a 501 `E_UNSUPPORTED`: `/api/rpc/*`
  (`opencode.goal/get`, `experimental.browser/attach`), `/api/vcs*`,
  `/api/plugin/*` (gui/check/update), `/api/debug*`, `/api/websearch*`,
  `/api/permission/saved*`, `/api/skill*`, `/api/reference*`, sesión
  `GET /permission/:requestID`, y grupos experimentales `artifacts`, `blob`,
  `browser`, `config`, `fs`, `generate`, `location`, `machine`, `media`,
  `push/*`, `secret`, `skill`, `space`, `voice` (salvo
  `GET /api/experimental/voice/models`, que sigue 200); `session.asset` cae en
  el prefijo `/api/experimental/session/` (501).
- **ETag débil + 304**: `send_json_bytes` emite `ETag: W/"<sha256-base64url>"`,
  `Cache-Control: no-cache` y `Vary: Accept-Encoding, Authorization,
  X-OpenCode-Directory` para GET 200 JSON ≤ 2 MiB en `/api/config`,
  `/api/config/shell`, `/api/model`, `/api/provider`, `/api/agent`, `/api/skill`,
  `/api/project` y `/api/location`; `If-None-Match` (comparación débil RFC 9110,
  listas y `*`) → 304 sin cuerpo. `GET /api/project` usa `start_wall_ms` estable
  para que el validador sea útil. El resto mantiene `Cache-Control: no-store`.
- Tests: `mcode-http` 15 unit + 6 integración; nuevo
  `opencode_v264_catalog_etag_and_304`; `opencode_v1_v2...` exige
  `info["version"] == "2.6.4"`; `p2a_surfaces_are_typed_unsupported...` cubre
  `session.form.list`/`session.view` y las rutas nuevas 501.
  `scripts/check_opencode_compat.sh` compara la constante con
  `opencode --version` (drift → exit 1; sin `opencode` → exit 0).
- **Gates**: `cargo fmt --check`; clippy workspace `-D warnings`;
  `cargo test --workspace` **185 passed / 0 failed / 3 ignored**; fuzzers 1M
  `3 passed`; cross-checks `no_std`; `tear-mbt` `TEAR_MBT_PASS`; `shellcheck` +
  `bash -n` (incluye el nuevo script) `SHELL_OK`; musl release de los 5
  binarios (`mcode-daemon` ELF `1,521,976 B` ≤ gate `1,887,436 B`).
- **Despliegue/prueba**: servicios reiniciados (`mcode-daemon` 9326,
  `mcode-http` 9538, `mcode-tg` 9321); `/api/info` → `version=2.6.4`;
  `/api/location` → `ETag: W/"…"` + revalidación `304`; `/api/info` sin `ETag`
  (`Cache-Control: no-store`); `GET /api/session/ses_Energy0/form` → 200
  `{"data":[]}`; `POST .../view` → 204 (inválido → 400); `/api/rpc/...` y
  `/api/vcs` → 501 `E_UNSUPPORTED`; `mcode-cli doctor` OK. TUI `opencode
  v2.6.4` probada en tmux (stderr vacío, sin warning de versión, sesión
  `Energy0` listada) y abierta en ventana `foot` (`OpenCode TUI (mcode)`, PID
  10009 / `opencode --server` 10013) con `auth=ok` en `http.log`.
  `MCODE_HTTP_RATE_LIMIT=300` añadido a `~/.config/mcode/http.env` (default
  60/min agotado por el abanico de ~30 GET al abrir la TUI).
- Docs: `docs/opencode-compat.md` §0, `docs/agent-harness-compat.md` (nota de
  actualización), `docs/deploy-state.md`.

## Checkpoint 2026-12-20 — contrato OpenCode 2.6.6 + TIER 1 P2-A

- `crates/mcode-http/src/main.rs`: `OPENCODE_COMPAT_VERSION = "2.6.6"`
  (`/api/info`, `/global/health`, `/api/health`, `/openapi.json`). Delta
  `v2.6.4` → `v2.6.6` revisado en copia aparte de `anomalyco/opencode`
  (`/tmp/opencode/opencode-266`): 217 operaciones OpenAPI idénticas; solo
  `plugin.gui` gana `include=files` (`Plugin.GuiBundle.files?/filesError?`,
  sigue 501) y `session.permission.list` de una sesión sin directorio devuelve
  200 vacío sin arrancarla. `GET /api/session/:id/permission` (v2 y alias v1)
  comprueba `<state_dir>/sessions/<name>` antes de `permissions.get`.
- TIER 1 (sin métodos `mcd/1` nuevos): GET reales de solo lectura bajo
  `--workdir` (Landlock, sin `execve`) — `GET /api/vcs` (`.git` parseado:
  HEAD, remoto primario, `init.defaultBranch`, refs/heads recursivas y
  `packed-refs`), `GET /api/worktree?projectID=` (raíz + `.git/worktrees/*/gitdir`;
  400 sin projectID, 404 desconocido), `GET /api/skill` (`<root>/<dir>/SKILL.md`
  en `.opencode/skill|skills`, `.claude/skills`, `.agents/skills`, `.mcode/skills`;
  límites 32 skills / 256 KiB, symlinks ignorados, ETag/304), y GET de estado
  honesto `GET /api/mcp/resource` (`{location,data:{resources:[],templates:[]}}`),
  `GET /api/experimental/migration/v1` (`{"status":"completed"}`, mismo
  resultado que el layer no-op de OpenCode y evita que la TUI 2.6.6 reintente
  501 durante 30 s y muestre toast de error). Listados vacíos honestos:
  `GET /api/shell|pty|form|reference|plugin|permission/saved|experimental/job`.
- 501 con `message` específico + `hint` accionable (`send_unsupported` +
  `unsupported_surface`); `PUT/DELETE /api/experimental/push/device/*` dejaron
  de ser 200/204 falsos; `POST /api/session/:id/permission` y
  `PATCH /api/project/:id` pasaron de 404 a 501.
- Probe de las 217 operaciones OpenAPI (`/tmp/opencode/probe_ops.py`, daemon
  ausente): `200:26, 400:8, 401:1, 404:8, 501:154, 503:17, 204:3`; 0 respuestas
  501 sin `message`+`hint`.
- Tests: `mcode-http` 15 unit + 7 integración; nueva
  `opencode_v264_tier1_readonly_surfaces` (fixture `.git` con `feature/x`,
  `origin/HEAD`, worktree enlazado, skills, ETag/304, 400/404 de worktree,
  vacíos honestos, 501 con hint, sin `.git`); `p2a_surfaces_...` actualizada
  (`/api/mcp/resource` y `migration/v1` 200; todos los 501 con hint);
  `opencode_v1_v2...` exige `info["version"] == "2.6.6"` y
  `GET /session/ses_Missing/permission` → `[]`.
- **Gates**: `cargo fmt --check`; clippy workspace `-D warnings`;
  `cargo test --workspace` **186 passed / 0 failed / 3 ignored**; fuzzers 1M
  `3 passed`; cross-checks `no_std` (`x86_64-unknown-none`,
  `aarch64-unknown-linux-musl`); `tear-mbt` `TEAR_MBT_PASS`; `shellcheck` +
  `bash -n` `SHELL_OK`; `check_opencode_compat.sh` `opencode compat OK: 2.6.6`;
  `measure_mem.sh` `MEMORY_GATES_PASS` (`mcode-daemon` ELF `1,521,976 B`,
  `mcode-http` ELF `694,408 B`, `http_idle` USS `648 KiB`); `measure_shot.sh`
  `MEMORY_SHOT_PASS` (`shot_elf_bytes=145624`).
- **Despliegue/prueba**: musl release de los 5 binarios instalado
  atómicamente en `~/.local/bin`; `sv restart` de daemon/http/tg (pids
  31914/4938/31999 tras el rebuild de `mcode-http`); `/api/info` →
  `version=2.6.6`, 401 sin auth; `/api/vcs` → `{branch:{}}`; `/api/worktree`
  sin projectID → 400, con `prj_mcode` → `[]`; `/api/skill` → `[]`;
  `/api/mcp/resource` → `{resources:[],templates:[]}`;
  `/api/experimental/migration/v1` → `{"status":"completed"}`;
  `/api/shell|form|plugin` → 200 `data:[]`; `/api/experimental/job` →
  200 `{data:[]}`; `/api/rpc/...` y `POST /api/session/.../shell` → 501 con
  `message`+`hint`; `GET /api/session/ses_Energy0/permission` y sesión
  inexistente → 200 vacío (sin crear sesión); `mcode-cli doctor` OK.
  TUI `opencode v2.6.6` probada en tmux con `--server` +
  `OPENCODE_PASSWORD` (UI `M-Code`/`2.6.6`, sin warning de versión ni toast de
  migración; `migration/v1` y `mcp/resource` una sola petición cada uno,
  `auth=ok` en `http.log`).
- Docs: `docs/opencode-compat.md` §0/§0.1 y §5b, `docs/agent-harness-compat.md`,
  `docs/deploy-state.md`.
