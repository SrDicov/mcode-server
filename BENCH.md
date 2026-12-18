# Phase 1 Benchmarks & Reconciled Memory Footprint

Measured on Linux x86_64 (`x86_64-unknown-linux-musl` static release, `opt-level = "z"`, `lto = "fat"`, `panic = "abort"`, `strip = "symbols"`).

## 1. `IoSlot` Strategy Spike (500 turns, `80 KiB` slot)

| Strategy | Elapsed (500 turns) | Latency / turn | `minflt` | Post-idle USS / RSS | Decision |
|---|---:|---:|---:|---:|---|
| Option A: `mmap`/`munmap` per turn | 22.35 ms | 44.70 us | 10,002 | 408 / 416 KiB | Rejected (`minflt` storm) |
| Option B: Lazy hybrid pool (`0 B` cold, `MAX_WARM_IOSLOTS = 2`) | **87.14 us** | **0.17 us** | **21** | 492 / 500 KiB | **Selected** |
| Option C: `madvise(MADV_DONTNEED)` pool | 20.51 ms | 41.02 us | 9,980 | 412 / 420 KiB | Rejected (still re-faults) |

## 2. Static musl Binary Footprint

- `mcode-daemon`: **`1,606,384 B`** (`1.532 MiB`, `.text=1,553,213 B`, `.data=45,772 B`, `.bss=4,144 B`) — within the `1,887,436 B` (`1.8 MiB`) Phase 6 ceiling (`-281,052 B` headroom).
- `mcode-cli`: **`557,816 B`** (`544.7 KiB`, typed `serde`/`mcode-core`, zero `rustls`/`tui`, zero `serde_json::Value`).

## 3. Reproducibility Investigation & 5x Sequential Runs (`scripts/measure_mem.sh`)

### Baseline variance before fixing `scripts/measure_mem.sh` (ASLR ON, 5 sequential runs, no recompile)

| Metric | Run 1 | Run 2 | Run 3 | Run 4 | Run 5 | Min / Max / Mean | Spread |
|---|---:|---:|---:|---:|---:|---|---:|
| `cold_idle_uss_kb` | 916 | 1,036 | 1,136 | 1,116 | 1,088 | 916 / 1,136 / 1,058.4 | **220 KiB** |
| `cold_idle_rss_kb` | 924 | 1,044 | 1,144 | 1,124 | 1,096 | 924 / 1,144 / 1,066.4 | **220 KiB** |
| `with_session_no_tls` USS | 1,060 | 1,180 | 1,268 | 1,260 | 1,232 | 1,060 / 1,268 / 1,200.0 | **208 KiB** |
| `warm_idle_uss_kb` (loopback) | 1,400 | 1,504 | 1,508 | 1,560 | 1,472 | 1,400 / 1,560 / 1,488.8 | **160 KiB** |
| `warm_idle_rss_kb` (loopback) | 1,408 | 1,512 | 1,516 | 1,568 | 1,480 | 1,408 / 1,568 / 1,496.8 | **160 KiB** |

**Root cause of >20 KiB variance**:
1. Kernel ASLR on the static-PIE binary randomizes VMA base addresses across `64 KiB` Linux `fault_around_bytes` read-ahead windows, shifting clean read-only ELF `.text` (`r-xp`) and `.rodata` (`r--p`) page mappings (`Private_Clean`) while `Private_Dirty` stays stable (`~96 KiB` cold, `~160–192 KiB` warm).
2. Concurrently running a second `mcode-daemon` on disk shares clean file-backed pages (`Shared_Clean` rises to ~900+ KiB, artificially depressing `USS`).
3. Earlier `measure_mem.sh` lacked mock-server bind synchronization (`mock.port`) and post-disconnect settle (`sleep 0.1`), and always invoked `cargo build` before sampling.

### Reproducible runs after fixing `scripts/measure_mem.sh` (`setarch x86_64 -R`, `MCODE_SKIP_BUILD=1`, 5 runs)

| Metric | Runs 1..5 (Min / Max / Mean) | `dirty_kb` | `shared_clean_kb` | Spread | Gate / Reference |
|---|---:|---:|---:|---:|---|
| **`cold_idle` USS / RSS** | **1,072 / 1,080 KiB** (1.047 / 1.055 MiB) | 96 | 8 | **0 KiB** | **PASS** (`<= 1.2 MiB USS`, `< 1.5 MiB RSS`) |
| **`with_session_no_tls` USS / RSS** | **1,280 / 1,288 KiB** (`ΔUSS = +208 KiB` deterministic) | 112 (`+16` dirty) | 8 | **0 KiB** | **PASS total** (Δ includes deterministic ELF `.text` fault-around; `+16 KiB` `Private_Dirty`) |
| **`warm_idle` (loopback) USS / RSS** | **1,480 / 1,488 KiB** (1.445 / 1.453 MiB) | 160 | 8 | **0 KiB** | **PASS** loopback (`< 1,536 KiB` RSS) |

*(Run `MCODE_ASLR=1 ./scripts/measure_mem.sh` to sample ASLR ON behavior.)*

## 4. Live External HTTPS (`api.deepseek.com`) vs Loopback Comparison

`model.list` uses the built-in static catalog in Phase 1 (no HTTP `GET /v1/models`), so live TLS was exercised via `mcode-cli ask --yolo "ping"` against `--base-url https://api.deepseek.com` with no API key. That executed DNS lookup, TCP connect, full TLS 1.3 handshake + `webpki-roots` X.509 certificate verification, and HTTP POST, receiving `HTTP/1.1 401 authentication_error` (`request_id` verified).

| Run | Cold USS / RSS | Warm USS / RSS | `Private_Dirty` | Notes |
|---|---:|---:|---:|---|
| Loopback mock (`setarch x86_64 -R`) | 1,072 / 1,080 KiB | **1,480 / 1,488 KiB** | 160 KiB | Fails at TLS header mismatch (`HTTP/1.1 400`); skips full X.509 chain & TLS cipher exchange |
| Live `api.deepseek.com` (`setarch x86_64 -R`) | 1,072 / 1,080 KiB | **1,576 / 1,584 KiB** | 192 KiB | **+96 KiB USS / RSS** (`+32 KiB` dirty + `+64 KiB` ELF `.text`/`.rodata` from real X.509 chain + TLS crypto) |
| Live `api.deepseek.com` (ASLR ON, isolated) | 1,088 / 1,096 KiB | 1,500 / 1,508 KiB | 188 KiB | `+1` run without `setarch -R` |

### Exact `/proc/<pid>/smaps` Breakdown After Live `api.deepseek.com` (`1,584 KiB RSS`)

| Mapping | RSS (KiB) | USS (KiB) | Dirty (KiB) | Notes |
|---|---:|---:|---:|---|
| `mcode-daemon` `r--p` (RELRO) | 52 | 52 | 0 | Static relocations |
| `mcode-daemon` `r-xp` (`.text`) | **992** | 992 | 0 | Core reactor + `rustls` + `ring` + `webpki` code |
| `mcode-daemon` `r--p` (`.rodata`) | **340** | 340 | 0 | `webpki-roots` CA table + TLS/JSON constants |
| `mcode-daemon` `rw-p` (`.data`) | 48 | 48 | 48 | Static writable data |
| `[heap]` + `[anon]` `rw-p` | 88 | 88 | 88 | `SessionManager`, `ClientConfig` (`RootCertStore`), `IoSlot`, `DiagLog` |
| `[stack]` `rw-p` | 56 | 56 | 56 | Thread stack |
| `[vvar]` + `[vdso]` | 8 | 0 | 0 | Shared kernel mappings |
| **Total** | **1,584** | **1,576** | **192** | **`1,384 KiB` (`1.35 MiB`) is read-only ELF `.text`/`.rodata` alone** |

## 5. Memory Methodology, Reconciled Budgets & Architectural Decision

### Measurement methodology (`ASLR` and `fault_around_bytes = 64 KiB`)
Linux maps file-backed `.text`/`r-xp` and `.rodata`/`r--p` ELF pages speculatively inside `64 KiB` `fault_around_bytes` chunks. Because `x86_64-unknown-linux-musl` produces a static-PIE binary, ASLR shifts base addresses relative to `fault_around` boundaries and swings `Private_Clean` by up to `220 KiB` across identical runs. Therefore `scripts/measure_mem.sh` defaults to `setarch x86_64 -R` (`0 KiB` spread) so CI regression checks are strictly comparable (`MCODE_ASLR=1` samples ASLR ON). Contributors must avoid running a second `mcode-daemon` concurrently during measurement (shared clean ELF pages depress `USS` into `Shared_Clean`).

### Decided: Option A (Per-Phase Warm-Idle Ceilings)

**Decidido: Option A.** Razón: `1,384 KiB` read-only ELF es piso físico del binario, Option B (TLS helper process) añade ~500 líneas de IPC/supervisión para 48–500 KiB de savings sin impacto real en VPS de 128–512 MB. `ClientConfig` drop alone only accesses the `88 KiB` `[heap]+[anon]` slice while forcing `RootCertStore` rebuilds.

- Warm-idle gates use live external TLS against `https://api.deepseek.com` (`POST` without key → `HTTP 401`) rather than loopback because loopback under-measures by `96 KiB` (`1,488` vs `1,584 KiB RSS`).
- If Phase 6 needs to tighten `warm_idle` back under `1.65 MiB RSS` after tools/sandbox `.text` growth, evaluate slimming `webpki-roots` (system CA store or host whitelist) in Phase 6 rather than adding a TLS worker.
- Note: `-Z build-std` + `panic_immediate_abort` (nightly) could trim `.text` by `~100 KiB`, deferred cleanly.

| Phase | `cold_idle` USS | `warm_idle` RSS (loopback) | `warm_idle` RSS (live TLS `api.deepseek.com`) | Active session `ΔUSS` (`ASLR OFF`) | `mcode-daemon` ELF |
|---|---:|---:|---:|---:|---:|
| **Phase 1 (measured)** | **1,072 KiB** (<= 1.2 MiB) | **1,484–1,488 KiB** (<= 1.6 MiB) | **1,584 KiB** (<= 1.65 MiB) | **+208 KiB** (`<= 220 KiB`) | **1.532 MiB** (<= 1.8 MiB) |
| **Phase 2 (target)** | **<= 1.3 MiB** | <= 1.7 MiB | **<= 1.8 MiB** | <= 250 KiB | **<= 1.8 MiB** |
| **Phase 6 (final target)** | **<= 1.2 MiB** | <= 1.6 MiB | **<= 1.65 MiB** | <= 220 KiB | **<= 1.8 MiB** |

- **`MAX_SESSIONS = 32` concurrency limit**: `mcode-core::SessionSlab` stays generic (`1024`), while `SessionManager` in `mcode-daemon` sizes its slab to `MAX_SESSIONS = 32` (`32 × 128 B = 4 KiB`) to keep cold USS low. Exceeding 32 concurrent open sessions fails closed with `E_BUSY` (`maximum concurrent open sessions reached`); closed sessions on disk remain unlimited, and expanding RAM concurrency later is a compile-time constant bump (multi-tenant deferred post-MVP).

## 6. `mcode-http` Out-of-Process OpenCode Adapter & Merged `main`

Measured on `x86_64-unknown-linux-musl` (`nightly`, `-Z build-std=std,panic_abort`, `-Cpanic=immediate-abort`, `setarch x86_64 -R`, `MCODE_HTTP_PASSWORD=testmem`, self-confined with Landlock RO on `sessions/` + seccomp no-exec) via `./scripts/measure_mem.sh` after merging `feat/mcode-http` and `hardening/media-locks` onto `main`:

| Metric | Measured | Gate | Notes |
|---|---:|---:|---|
| **`mcode-http` ELF size** | **415,880 B** (~406 KiB) | — | Static musl PIE stripped binary (`poll(2)` reactor, zero `tokio`/`hyper`) |
| **`http_idle` USS / PSS / RSS** | **416 / 416 / 424 KiB** | **<= 8,192 KiB USS** (`MCODE_GATE_HTTP_USS_KB`) | `Private_Clean = 384 KiB`, `Private_Dirty = 32 KiB`, `Shared_Clean = 8 KiB` (20x under 8 MiB ceiling) |
| **`mcode-daemon` cold / warm real-TLS** | **912 KiB USS** / **1,432 KiB RSS** | `1,228` / `1,689 KiB` | Merged `main` (`1,460,536 B` ELF including `ring` SHA-256/quota/locks); steady-state `0 KiB` spread (`active_delta_uss_kb = 80`); `MEMORY_GATES_PASS` |

## 7. Adapters Telegram/WhatsApp (`mcode-wa`, `mcode-wa-cloud`, `mcode-tg-user`)

Measured 2026-12-17 on `x86_64-unknown-linux-musl` static release
(`nightly`, `-Z build-std=std,panic_abort`, `-Cpanic=immediate-abort`, ASLR off)
with `smaps_rollup`; idle/mock values are enforced by `scripts/measure_mem.sh`.

| Binary | ELF bytes | Idle measurement (mock/loopback) | Gate (USS) |
|---|---:|---|---:|
| `mcode-wa` (`wa-rs` 0.2 + tokio + diesel/libsqlite) | 7,625,576 B | `wa_idle` mock = 2,344 KiB (final script); real `--stdio` QR bootstrap = 6,436 KiB RSS/VmHWM, QR emitted | `<= 32,768 KiB` |
| `mcode-wa-cloud` (webhook + HMAC-SHA256 via `ring` + rustls Graph) | 1,218,840 B | `wa_cloud_idle` = 1,032 KiB | `<= 8,192 KiB` |
| `mcode-tg-user` (`grammers` 0.12 + libsql) | 2,821,000 B | `tg_user_idle` mock = 1,092 KiB | `<= 16,384 KiB` |

- `mcode-wa` paired-session expectation remains 15–30 MiB RSS (R-Chat
  WhatsCom reference 20–23 MiB with 3 platforms; R-Chat sidecar idle QR
  bootstrap measured 7,412 KiB in this same investigation), so its ceiling is
  set to 32 MiB USS. It is a separate process; `mcode-daemon` ELF/USS and
  `mcode-tg <= 8 MiB` are unchanged.
- `mcode-wa-cloud` listens only on loopback by default (`127.0.0.1:4097`);
  TLS/public exposure belongs to Tailscale Funnel/Cloudflare Tunnel/reverse proxy.
  HMAC verification (`X-Hub-Signature-256`) is mandatory on POST.
- `mcode-tg-user` is the MTProto text baseline (`grammers` 0.12, libsql session);
  it is not the bot adapter and is disabled unless its env/allowlist is configured.
  musl link needs a local `__popcountdi2` shim because libsql's bundled SQLite
  references that compiler builtin and `-nodefaultlibs` omits libgcc.

> Los valores ELF exactos se imprimen en cada ejecución de
> `scripts/measure_mem.sh` (`wa_elf_bytes`, `wa_cloud_elf_bytes`,
> `tg_user_elf_bytes`).

## 8. `mcode-acp` ACP stdio adapter

Medido 2026-12-18 con `./scripts/measure_mem.sh` (musl release, nightly
`-Z build-std`, `panic=immediate-abort`, ASLR off, `smaps_rollup`):

| Binary | ELF bytes | Idle measurement | Gate (USS) |
|---|---:|---|---:|
| `mcode-acp` (`serde`/`serde_json`, `poll(2)`, stdio FIFO + unreachable daemon socket) | 190,592 B | `acp_idle` = 216 KiB (PSS 216, RSS 216, `Private_Dirty` 32 KiB) | <= 8,192 KiB (`MCODE_GATE_ACP_USS_KB`) |

- Gate default `MCODE_GATE_ACP_USS_KB=8192` (`scripts/measure_mem.sh`).
- `mcode-acp` is a separate static binary and never links daemon/TLS code;
  `mcode-daemon` ceilings are unchanged.
- Same run: `http_elf_bytes=649352`, `http_idle` USS 616 KiB; all gates
  `MEMORY_GATES_PASS`.
- Active ACP session connects lazily to the daemon when `session/new` or
  `session/open` runs; idle stdio process stays at the measured 216 KiB.
