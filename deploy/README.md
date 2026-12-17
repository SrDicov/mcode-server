# Deploying M-Code-Server

## Binaries

Build static musl binaries (x86_64 host shown):

```sh
RUSTFLAGS="-Zunstable-options -Cpanic=immediate-abort" \
  cargo +nightly -Zunstable-options -Z build-std=std,panic_abort \
  build --release --target x86_64-unknown-linux-musl \
  -p mcode-daemon -p mcode-cli -p mcode-tg -p mcode-shot -p mcode-http \
  -p mcode-wa -p mcode-wa-cloud -p mcode-tg-user
```

For aarch64 use the bundled `scripts/zigcc-aarch64.sh` linker wrapper (see
`.github/workflows/ci.yml`); the wrapper keeps rustc's `-static-pie` link (zig
would otherwise emit a non-PIE executable with `rcrt1.o` and crash at startup).
Install the resulting binaries under `/usr/local/bin/`.

## User and directories

```sh
sudo useradd --system --home-dir /var/lib/mcode --shell /usr/sbin/nologin mcode
sudo install -d -o mcode -g mcode -m 0700 /var/lib/mcode /etc/mcode
```

Store secrets (Telegram bot token, API key) in `/etc/mcode/mcode-*.env`
owned by `root:mcode`, mode `0600`, never on the command line:

```sh
# /etc/mcode/mcode-daemon.env
MCODE_API_KEY=...
# /etc/mcode/mcode-tg.env
TELEGRAM_BOT_TOKEN=...
TELEGRAM_ALLOWED_USERS=123456789
# /etc/mcode/mcode-http.env (optional on loopback; required if binding non-loopback)
MCODE_HTTP_PASSWORD=...
# /etc/mcode/mcode-wa.env
WA_ALLOWED_JIDS=5491112345678
MCODE_WA_DB=/var/lib/mcode/wa/session.db
# /etc/mcode/mcode-wa-cloud.env (behind Tailscale Funnel/Cloudflare Tunnel or TLS proxy)
META_VERIFY_TOKEN=...
META_APP_SECRET=...
META_ACCESS_TOKEN=...
META_PHONE_NUMBER_ID=...
WA_CLOUD_ALLOWED_NUMBERS=5491112345678
MCODE_WA_CLOUD_BIND=127.0.0.1:4097
# /etc/mcode/mcode-tg-user.env (first run also TG_USER_PHONE/TG_USER_LOGIN_CODE/TG_USER_PASSWORD)
TG_USER_API_ID=...
TG_USER_API_HASH=...
TG_USER_ALLOWED_PEERS=123456789
TG_USER_SESSION=/var/lib/mcode/tg-user/session.db
```

## systemd units

```sh
sudo install -m 0644 deploy/systemd/mcode-daemon.service /etc/systemd/system/
sudo install -m 0644 deploy/systemd/mcode-tg.service /etc/systemd/system/
sudo install -m 0644 deploy/systemd/mcode-http.service /etc/systemd/system/
sudo install -m 0644 deploy/systemd/mcode-wa.service /etc/systemd/system/
sudo install -m 0644 deploy/systemd/mcode-wa-cloud.service /etc/systemd/system/
sudo install -m 0644 deploy/systemd/mcode-tg-user.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now mcode-daemon mcode-tg mcode-http mcode-wa mcode-wa-cloud mcode-tg-user
```

### Void Linux + per-user runit (host used here)

Templates under `deploy/runit/` follow `~/.local/share/mcode/service/<svc>/run`
and read `~/.config/mcode/{tg,wa,wa-cloud,tg-user}.env`; install a service only
after creating its env file (`0600`):

```sh
install -d -m 0700 ~/.local/share/mcode/service
for svc in mcode-tg mcode-wa mcode-wa-cloud mcode-tg-user; do
  install -d -m 0755 ~/.local/share/mcode/service/$svc
  install -m 0755 deploy/runit/${svc#mcode-}.run ~/.local/share/mcode/service/$svc/run
done
# start/restart the supervision tree (mcode-up starts daemon/http; add new svcs):
sv up ~/.local/share/mcode/service/mcode-tg ~/.local/share/mcode/service/mcode-wa \
  ~/.local/share/mcode/service/mcode-wa-cloud ~/.local/share/mcode/service/mcode-tg-user
```

`mcode-tg` reads `~/.mcode/auth`/`~/.mcode/auth.deepseek` (`0600`) before its
Landlock confinement to use DeepSeek ASR for voice notes and DeepSeek vision as
OCR fallback for text-only models; `STT_API_URL`/`STT_API_KEY` overrides ASR
with a Whisper-compatible endpoint. `mcode-wa` and `mcode-wa-cloud` use the
same key files/env (`DEEPSEEK_API_KEY`/`MCODE_OFFICIAL_API_KEY`,
`DEEPSEEK_BASE_URL`/`DEEPSEEK_OCR_MODEL` optional) for audio ASR and image OCR.

First WhatsApp run: `tail -f ~/.local/state/mcode/wa.log` and scan the QR with
WhatsApp Linked Devices. First Telegram userbot run: run once interactively with
`TG_USER_PHONE`/`TG_USER_LOGIN_CODE` (and optional `TG_USER_PASSWORD`) so the
MTProto session file is created; after that runit can supervise it. WhatsApp
Cloud API requires a public HTTPS webhook in front of `127.0.0.1:4097` (for
example `tailscale funnel 4097`); the process never exposes the port itself.
`mcode-wa`, `mcode-wa-cloud` and `mcode-tg-user` are optional and independent;
never run two adapters against the same Telegram/WhatsApp account.

`mcode-daemon.service` uses `MemoryMax=512M` (the daemon cgroup includes its tool
children), `mcode-tg.service` uses `MemoryMax=8M`, and `mcode-http.service` uses
`MemoryMax=64M` for active WAL/SSE burst headroom (`http_idle` stays `<= 8 MiB` in
`measure_mem.sh`). `mcode-wa.service` uses `MemoryMax=32M` (its measured QR
bootstrap is ~6.4 MiB and paired session is expected 15–30 MiB; see `BENCH.md`),
`mcode-wa-cloud.service` uses `MemoryMax=8M`, and `mcode-tg-user.service` uses
`MemoryMax=16M`. All use `Restart=always`, `NoNewPrivileges=yes`, strict
filesystem protection and an `AF_UNIX/AF_INET/AF_INET6`-only socket family filter.
`mcode-http` binds `127.0.0.1:4096` by default; runtime state lives in
`/var/lib/mcode` and the control socket is `/run/mcode/control.sock` (`mcd/1` NDJSON).

## OpenCode Mobile

Use manual server connection in `alvarolorentedev/opencode-mobile` or the OpenCode TUI:

- **Mobile app (`alvarolorentedev/opencode-mobile`):**
  - **URL:** `http://<tailscale-ip>:4096` (if bound to the Tailscale IP / proxied over `tailscale0`) or `http://127.0.0.1:4096` over an SSH local forward (`ssh -N -L 4096:127.0.0.1:4096 <user>@<vps>`).
  - **Username:** `opencode` (or `MCODE_HTTP_USERNAME`).
  - **Password:** the `MCODE_HTTP_PASSWORD` value stored in `/etc/mcode/mcode-http.env` (mode `0600`).
- **OpenCode TUI / CLI (`opencode 2.6.0` verified):**
  - With password auth: `OPENCODE_SERVER_PASSWORD=<pass> opencode --server http://127.0.0.1:4096` or `opencode --server http://opencode:<pass>@127.0.0.1:4096` (OpenCode `2.6.0` reads `OPENCODE_SERVER_PASSWORD` or URL userinfo rather than a `--password` CLI flag).
  - Loopback without password: `opencode --server http://127.0.0.1:4096`.
- **Security & compatibility limits:**
  - Plain HTTP is only acceptable on loopback, Tailscale (`tailscale0`), or inside an SSH tunnel; `mcode-http` refuses non-loopback binds without `MCODE_HTTP_PASSWORD`/`MCODE_HTTP_PASSWORD_FILE`. For public internet access, keep `127.0.0.1:4096` and terminate TLS in a local reverse proxy (`caddy`/`nginx`).
  - **Rune Web UI (WASM bundle)** is **not supported**: `mcode-http` does not serve static WASM/JS frontend assets in order to keep the adapter minimal and well under its idle memory budget.
  - **Official QR pairing / one-time links are supported**: run `mcode-http --pair`
  with the server env loaded (`MCODE_HTTP_BIND`, password file); it calls
  `POST /api/pair` on the running server and prints the `/auth/connect/<code>`
  link plus a terminal QR (valid 300 s, single-use). Scan it with the official
  OpenCode app or paste it into the app's server address field; the paired
  session token is accepted as the `opencode` Basic-auth password and stays
  valid until the server password changes. Manual URL + password still works
  for third-party clients (`alvarolorentedev/opencode-mobile`). Set
  `MCODE_HTTP_URL=https://...` if pairing links should use a public tunnel URL.
  - **Intermediate `ToolStatus` progress:** `mcode-daemon` currently streams `Reasoning` and `Text` blocks on `turn.delta` (not intermediate `ToolStatus`); tool calls surface live during `permissions.prompt` (`ask`) and in persisted WAL message history (`GET */session/:id/message`).

## Firewall (nftables)

```sh
sudo nft -f deploy/nftables/mcode.nft
```

The table drops inbound except loopback, Tailscale (`tailscale0`), SSH (tcp/22),
established and ICMP echo, and allows
outbound loopback, established, TCP 443 only for the `mcode` user (effectively
`api.deepseek.com` and `api.telegram.org`) plus DNS 53 to the `dns_servers` set
for local resolvers. Edit the `dns_servers` set to match the host resolver and
restrict `tcp dport 22` / `tailscale0` to your management policy, then run
`sudo nft -f ...`; persist by copying the file to `/etc/nftables.d/mcode.nft` or
including it from `nftables.conf`.

## Remotes

Use Tailscale (or SSH) for operator access; `mcode-daemon` opens no listening
TCP port (only `/run/mcode/control.sock`), and `mcode-http` binds
`127.0.0.1:4096` unless configured otherwise. The sample nftables table allows
SSH/22 and `tailscale0` input for management (or proxied HTTP); scope them to
your policy. `mcode-cli --sock /run/mcode/control.sock ...` is a local client.

## Verification

```sh
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo test --release -p mcode-core -- --ignored
cargo check --lib -p mcode-core --target x86_64-unknown-none
cargo check --lib -p mcode-core --target aarch64-unknown-linux-musl
cargo build -p mcode-daemon -p mcode-cli -p mcode-tg -p mcode-http
cargo run --manifest-path tear-mbt/Cargo.toml
./scripts/measure_mem.sh
./scripts/measure_shot.sh
MCODE_SKIP_BUILD=1 ./scripts/measure_shot_cgroup.sh
./scripts/smoke_aarch64.sh
```
