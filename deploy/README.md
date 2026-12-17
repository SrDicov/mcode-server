# Deploying M-Code-Server

## Binaries

Build static musl binaries (x86_64 host shown):

```sh
RUSTFLAGS="-Zunstable-options -Cpanic=immediate-abort" \
  cargo +nightly -Zunstable-options -Z build-std=std,panic_abort \
  build --release --target x86_64-unknown-linux-musl \
  -p mcode-daemon -p mcode-cli -p mcode-tg -p mcode-shot -p mcode-http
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
```

## systemd units

```sh
sudo install -m 0644 deploy/systemd/mcode-daemon.service /etc/systemd/system/
sudo install -m 0644 deploy/systemd/mcode-tg.service /etc/systemd/system/
sudo install -m 0644 deploy/systemd/mcode-http.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now mcode-daemon mcode-tg mcode-http
```

`mcode-daemon.service` uses `MemoryMax=512M` (the daemon cgroup includes its tool
children), `mcode-tg.service` and `mcode-http.service` use `MemoryMax=8M`,
all use `Restart=always`, `NoNewPrivileges=yes`, strict filesystem protection and
an `AF_UNIX/AF_INET/AF_INET6`-only socket family filter. `mcode-http` binds
`127.0.0.1:4096` by default; expose remotely via Tailscale / SSH tunnel or a TLS
reverse proxy (`caddy`/`nginx`) in front of `127.0.0.1:4096` (`mcode-http` refuses
non-loopback binds without `MCODE_HTTP_PASSWORD`). Connect `opencode-mobile`
manually with URL + `opencode` + `MCODE_HTTP_PASSWORD`, or `opencode --server http://...`. Runtime state lives in
`/var/lib/mcode`; the control socket is `/run/mcode/control.sock` (`mcd/1` NDJSON).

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
