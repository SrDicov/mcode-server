#!/bin/sh
# Runtime smoke for the aarch64 musl release binaries under qemu-user.
set -eu

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
T="${MCODE_AARCH64_DIR:-target/aarch64-unknown-linux-musl/release}"
QEMU="$(command -v qemu-aarch64-static || command -v qemu-aarch64 || true)"
[ -n "$QEMU" ] || { echo "smoke_aarch64: qemu-aarch64(-static) not found" >&2; exit 1; }
for b in mcode-daemon mcode-cli mcode-tg mcode-shot mcode-http; do
  test -x "$T/$b" || { echo "smoke_aarch64: missing $T/$b (build aarch64 first)" >&2; exit 1; }
done

out=$("$QEMU" "$T/mcode-cli" --help)
printf '%s\n' "$out" | grep -q '^Usage: mcode-cli'
out=$("$QEMU" "$T/mcode-daemon" --version)
printf '%s\n' "$out" | grep -q '^mcode-daemon '
out=$("$QEMU" "$T/mcode-http" --version)
printf '%s\n' "$out" | grep -q '^mcode-http '
out=$("$QEMU" "$T/mcode-shot" --help)
printf '%s\n' "$out" | grep -q '^usage: mcode-shot'
tg_err=$("$QEMU" "$T/mcode-tg" 2>&1 || true)
printf '%s\n' "$tg_err" | grep -q 'TELEGRAM_BOT_TOKEN'

tmp=$(mktemp -d "${TMPDIR:-/tmp}/smoke-aarch64-XXXXXX")
dp=""
cleanup() {
  [ -n "$dp" ] && kill "$dp" 2>/dev/null || true
  rm -rf "$tmp"
}
trap cleanup EXIT

cfg="$tmp/config.json"
printf '%s\n' '{"default_provider":"smoke","providers":[{"id":"smoke","name":"Smoke","base_url":"http://127.0.0.1:9","models":[{"id":"deepseek-chat"}]}]}' >"$cfg"

MCODE_CONFIG="$cfg" "$QEMU" "$T/mcode-daemon" --sock "$tmp/sock" --state-dir "$tmp/state" \
  >"$tmp/out" 2>"$tmp/err" &
dp=$!
i=0
while [ ! -S "$tmp/sock" ] && [ "$i" -lt 50 ]; do i=$((i + 1)); sleep 0.1; done
test -S "$tmp/sock"
out=$("$QEMU" "$T/mcode-cli" --sock "$tmp/sock" health)
printf '%s\n' "$out" | grep -q '"proto": "mcd/1"'
out=$("$QEMU" "$T/mcode-cli" --sock "$tmp/sock" models)
printf '%s\n' "$out" | grep -q '^deepseek-chat'
echo "AARCH64_QEMU_PASS"
