#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

DAEMON="target/x86_64-unknown-linux-musl/release/mcode-daemon"
CLI="target/x86_64-unknown-linux-musl/release/mcode-cli"
TG="target/x86_64-unknown-linux-musl/release/mcode-tg"
HTTP="target/x86_64-unknown-linux-musl/release/mcode-http"
ACP="target/x86_64-unknown-linux-musl/release/mcode-acp"
WA="target/x86_64-unknown-linux-musl/release/mcode-wa"
WAC="target/x86_64-unknown-linux-musl/release/mcode-wa-cloud"
TGU="target/x86_64-unknown-linux-musl/release/mcode-tg-user"

if [ "${MCODE_SKIP_BUILD:-0}" != "1" ]; then
  echo "=== Building release musl binaries (nightly build-std, immediate abort) ==="
  # ponytail: nightly build-std with panic=immediate-abort drops std backtrace/gimli (~450 KiB
  # ELF / ~360 KiB USS); switch back to stable once stable exposes panic=immediate-abort.
  RUSTFLAGS="-Zunstable-options -Cpanic=immediate-abort" \
    cargo +nightly -Zunstable-options -Z build-std=std,panic_abort \
    build --release --target x86_64-unknown-linux-musl -p mcode-daemon -p mcode-cli -p mcode-tg -p mcode-http -p mcode-acp -p mcode-wa -p mcode-wa-cloud -p mcode-tg-user
fi

DAEMON_BYTES=$(stat -c%s "$DAEMON")
CLI_BYTES=$(stat -c%s "$CLI")
TG_BYTES=$(stat -c%s "$TG")
HTTP_BYTES=$(stat -c%s "$HTTP")
ACP_BYTES=$(stat -c%s "$ACP")
WA_BYTES=$(stat -c%s "$WA")
WAC_BYTES=$(stat -c%s "$WAC")
TGU_BYTES=$(stat -c%s "$TGU")
echo "daemon_elf_bytes=$DAEMON_BYTES"
echo "cli_elf_bytes=$CLI_BYTES"
echo "tg_elf_bytes=$TG_BYTES"
echo "http_elf_bytes=$HTTP_BYTES"
echo "acp_elf_bytes=$ACP_BYTES"
echo "wa_elf_bytes=$WA_BYTES"
echo "wa_cloud_elf_bytes=$WAC_BYTES"
echo "tg_user_elf_bytes=$TGU_BYTES"

read_smaps() {
  local pid=$1
  awk '/^(Rss|Pss|Private_Clean|Private_Dirty|Shared_Clean):/ {
    gsub(/:/, "", $1); vals[$1] = $2
  } END {
    uss = vals["Private_Clean"] + vals["Private_Dirty"];
    printf "rss_kb=%d pss_kb=%d uss_kb=%d dirty_kb=%d shared_clean_kb=%d\n", vals["Rss"], vals["Pss"], uss, vals["Private_Dirty"], vals["Shared_Clean"]
  }' "/proc/$pid/smaps_rollup"
}

TMP=$(mktemp -d /tmp/mcode-mem-XXXXXX)
MOCK_PID=""
DPID=""
TGPID=""
HTTPPID=""
ACPPID=""
WAPID=""
WACPID=""
TGUPID=""
cleanup() {
  for pid in "$WAPID" "$WACPID" "$TGUPID"; do
    if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
      kill -TERM "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
    fi
  done
  if [ -n "$HTTPPID" ] && kill -0 "$HTTPPID" 2>/dev/null; then
    kill -TERM "$HTTPPID" 2>/dev/null || true
    wait "$HTTPPID" 2>/dev/null || true
  fi
  if [ -n "$ACPPID" ] && kill -0 "$ACPPID" 2>/dev/null; then
    kill -TERM "$ACPPID" 2>/dev/null || true
    wait "$ACPPID" 2>/dev/null || true
  fi
  if [ -n "$TGPID" ] && kill -0 "$TGPID" 2>/dev/null; then
    kill -TERM "$TGPID" 2>/dev/null || true
    wait "$TGPID" 2>/dev/null || true
  fi
  if [ -n "$DPID" ] && kill -0 "$DPID" 2>/dev/null; then
    kill -TERM "$DPID" 2>/dev/null || true
    wait "$DPID" 2>/dev/null || true
  fi
  if [ -n "$MOCK_PID" ] && kill -0 "$MOCK_PID" 2>/dev/null; then
    kill "$MOCK_PID" 2>/dev/null || true
    wait "$MOCK_PID" 2>/dev/null || true
  fi
  rm -rf "$TMP"
}
trap cleanup EXIT
fail_gate() { echo "MEMORY_GATE_FAIL: $1" >&2; exit 1; }

PORT_FILE="$TMP/mock.port"
python3 - "$PORT_FILE" <<'PY' &
import os, socket, sys
srv = socket.socket()
srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
srv.bind(("127.0.0.1", 0))
srv.listen(4)
port = srv.getsockname()[1]
tmp = sys.argv[1] + ".tmp"
with open(tmp, "w") as f:
    f.write(str(port))
os.replace(tmp, sys.argv[1])
srv.settimeout(15.0)
try:
    c, _ = srv.accept()
    c.recv(4096)
    c.sendall(b"HTTP/1.1 400 Bad Request\r\n\r\n")
    c.close()
except Exception:
    pass
PY
MOCK_PID=$!

for _ in $(seq 1 100); do
  [ -f "$PORT_FILE" ] && break
  sleep 0.02
done
PORT=$(cat "$PORT_FILE")

SOCK="$TMP/ctl.sock"
STATE="$TMP/state"
CFG="$TMP/config.json"
cat >"$CFG" <<EOF
{"default_provider":"loop","providers":[{"id":"loop","name":"Loop","base_url":"https://127.0.0.1:$PORT","api_key":"test-key","models":[{"id":"deepseek-chat"}]}]}
EOF

RUNNER=()
if [ "${MCODE_ASLR:-0}" != "1" ] && command -v setarch >/dev/null 2>&1; then
  # Disable ASLR for deterministic fault_around alignment across repeated benchmark runs.
  RUNNER=(setarch "$(uname -m)" -R)
fi

MCODE_CONFIG="$CFG" "${RUNNER[@]}" "$DAEMON" --sock "$SOCK" --state-dir "$STATE" --yolo >/dev/null 2>"$TMP/daemon.log" &
DPID=$!

for _ in $(seq 1 100); do
  [ -S "$SOCK" ] && break
  sleep 0.02
done

echo "=== 1. Cold idle (2s after boot, no sessions, no TLS) ==="
sleep 2
COLD=$(read_smaps "$DPID")
echo "cold_idle: $COLD"

echo "=== 2. Active session without TLS (session.open) ==="
python3 - "$SOCK" <<'PY'
import socket, sys
s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
s.connect(sys.argv[1])
s.sendall(b'{"id":1,"method":"session.open","params":{"name":"memcheck"}}\n')
print(s.makefile().readline().strip())
s.close()
PY
sleep 0.1
SES_MEM=$(read_smaps "$DPID")
echo "with_session_no_tls: $SES_MEM"

echo "=== 2b. mcode-tg idle (self-confined, unreachable API base) ==="
env MCODE_SOCK="$TMP/no-daemon.sock" \
  TELEGRAM_BOT_TOKEN="000000000:BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB" \
  TELEGRAM_ALLOWED_USERS="1" \
  TELEGRAM_API_BASE="http://127.0.0.1:1" \
  TELEGRAM_POLL_TIMEOUT_S="1" \
  "${RUNNER[@]}" "$TG" >/dev/null 2>"$TMP/tg.log" &
TGPID=$!
sleep 2
TG_MEM=$(read_smaps "$TGPID")
echo "tg_idle: $TG_MEM"
kill -TERM "$TGPID" 2>/dev/null || true
wait "$TGPID" 2>/dev/null || true
TGPID=""

echo "=== 2c. mcode-http idle (self-confined, unreachable daemon socket) ==="
env MCODE_SOCK="$TMP/no-daemon.sock" \
  MCODE_STATE_DIR="$TMP/http-state" \
  MCODE_WORKDIR="$TMP" \
  MCODE_HTTP_PASSWORD="testmem" \
  "${RUNNER[@]}" "$HTTP" --bind "127.0.0.1:0" >/dev/null 2>"$TMP/http.log" &
HTTPPID=$!
sleep 0.3
HTTP_MEM=$(read_smaps "$HTTPPID")
echo "http_idle: $HTTP_MEM"
kill -TERM "$HTTPPID" 2>/dev/null || true
wait "$HTTPPID" 2>/dev/null || true
HTTPPID=""

echo "=== 2c2. mcode-acp idle (open stdio fifo, unreachable daemon socket) ==="
mkfifo "$TMP/acp.in"
exec 7<>"$TMP/acp.in"
env MCODE_SOCK="$TMP/no-daemon.sock" \
  MCODE_WORKDIR="$TMP" \
  "${RUNNER[@]}" "$ACP" <"$TMP/acp.in" >/dev/null 2>"$TMP/acp.log" &
ACPPID=$!
sleep 0.3
ACP_MEM=$(read_smaps "$ACPPID")
echo "acp_idle: $ACP_MEM"
kill -TERM "$ACPPID" 2>/dev/null || true
wait "$ACPPID" 2>/dev/null || true
ACPPID=""
exec 7>&-

echo "=== 2d. mcode-wa idle (mock-stdio, no QR network) ==="
mkfifo "$TMP/wa.in"
exec 9<>"$TMP/wa.in"
env MCODE_SOCK="$TMP/no-daemon.sock" \
  WA_ALLOWED_JIDS="*" \
  MCODE_WA_DB="$TMP/wa.db" \
  "${RUNNER[@]}" "$WA" --mock-stdio <"$TMP/wa.in" >/dev/null 2>"$TMP/wa.log" &
WAPID=$!
sleep 0.5
WA_MEM=$(read_smaps "$WAPID")
echo "wa_idle: $WA_MEM"
kill -TERM "$WAPID" 2>/dev/null || true
wait "$WAPID" 2>/dev/null || true
WAPID=""
exec 9>&-

echo "=== 2e. mcode-wa-cloud idle (webhook bound, unreachable daemon) ==="
env MCODE_SOCK="$TMP/no-daemon.sock" \
  MCODE_WA_CLOUD_BIND="127.0.0.1:0" \
  META_VERIFY_TOKEN="test" \
  META_APP_SECRET="test-secret" \
  META_ACCESS_TOKEN="test-token" \
  META_PHONE_NUMBER_ID="1" \
  META_GRAPH_BASE="http://127.0.0.1:1" \
  WA_CLOUD_ALLOWED_NUMBERS="*" \
  "${RUNNER[@]}" "$WAC" >/dev/null 2>"$TMP/wac.log" &
WACPID=$!
sleep 0.5
WAC_MEM=$(read_smaps "$WACPID")
echo "wa_cloud_idle: $WAC_MEM"
kill -TERM "$WACPID" 2>/dev/null || true
wait "$WACPID" 2>/dev/null || true
WACPID=""

echo "=== 2f. mcode-tg-user idle (mock-stdio, no MTProto network) ==="
mkfifo "$TMP/tgu.in"
exec 8<>"$TMP/tgu.in"
env MCODE_SOCK="$TMP/no-daemon.sock" \
  TG_USER_ALLOWED_PEERS="*" \
  "${RUNNER[@]}" "$TGU" --mock-stdio <"$TMP/tgu.in" >/dev/null 2>"$TMP/tgu.log" &
TGUPID=$!
sleep 0.5
TGU_MEM=$(read_smaps "$TGUPID")
echo "tg_user_idle: $TGU_MEM"
kill -TERM "$TGUPID" 2>/dev/null || true
wait "$TGUPID" 2>/dev/null || true
TGUPID=""
exec 8>&-

echo "=== 3. Warm idle (after HTTPS turn triggers lazy rustls + webpki-roots + IoSlot) ==="
"$CLI" --sock "$SOCK" ask --session memcheck --yolo "hello" >/dev/null 2>&1 || true
sleep 0.5
WARM=$(read_smaps "$DPID")
echo "warm_idle: $WARM"

"$CLI" --sock "$SOCK" doctor

echo "=== 4. Warm idle real TLS (POST api.deepseek.com without key -> 401) ==="
kill -TERM "$DPID" 2>/dev/null || true
wait "$DPID" 2>/dev/null || true
DPID=""
SOCK2="$TMP/ctl2.sock"
STATE2="$TMP/state2"
CFG2="$TMP/config-real.json"
cat >"$CFG2" <<'EOF'
{"default_provider":"ds","providers":[{"id":"ds","name":"DeepSeek","base_url":"https://api.deepseek.com","models":[{"id":"deepseek-chat"}]}]}
EOF
MCODE_CONFIG="$CFG2" "${RUNNER[@]}" env -i PATH="$PATH" HOME="$TMP/nohome" MCODE_CONFIG="$CFG2" \
  "$DAEMON" --sock "$SOCK2" --state-dir "$STATE2" --yolo \
  >/dev/null 2>"$TMP/daemon-real.log" &
DPID=$!
for _ in $(seq 1 100); do
  [ -S "$SOCK2" ] && break
  sleep 0.02
done
REAL_OUT=$("${RUNNER[@]}" env -i PATH="$PATH" HOME="$TMP/nohome" \
  "$CLI" --sock "$SOCK2" ask --session real --yolo "hello" 2>&1 || true)
grep -q "401" <<<"$REAL_OUT" || fail_gate "real TLS warm did not reach api.deepseek.com 401: $REAL_OUT"
sleep 0.5
REAL_MEM=$(read_smaps "$DPID")
echo "warm_idle_real_tls: $REAL_MEM"
kill -TERM "$DPID" 2>/dev/null || true
wait "$DPID" 2>/dev/null || true
DPID=""

extract_kv() {
  echo "$1" | sed -n "s/.*$2=\\([0-9]*\\).*/\\1/p"
}
COLD_USS=$(extract_kv "$COLD" uss_kb)
SES_USS=$(extract_kv "$SES_MEM" uss_kb)
WARM_RSS=$(extract_kv "$WARM" rss_kb)
REAL_RSS=$(extract_kv "$REAL_MEM" rss_kb)
TG_USS=$(extract_kv "$TG_MEM" uss_kb)
HTTP_USS=$(extract_kv "$HTTP_MEM" uss_kb)
ACP_USS=$(extract_kv "$ACP_MEM" uss_kb)
WA_USS=$(extract_kv "$WA_MEM" uss_kb)
WAC_USS=$(extract_kv "$WAC_MEM" uss_kb)
TGU_USS=$(extract_kv "$TGU_MEM" uss_kb)
DELTA_USS=$((SES_USS - COLD_USS))
echo "active_delta_uss_kb=$DELTA_USS"

GATE_COLD_USS="${MCODE_GATE_COLD_USS_KB:-1228}"
GATE_WARM_RSS="${MCODE_GATE_WARM_LOOPBACK_RSS_KB:-1740}"
GATE_DELTA_USS="${MCODE_GATE_ACTIVE_DELTA_USS_KB:-240}"
GATE_ELF_BYTES="${MCODE_GATE_ELF_BYTES:-1887436}"
GATE_TG_USS="${MCODE_GATE_TG_USS_KB:-8192}"
GATE_HTTP_USS="${MCODE_GATE_HTTP_USS_KB:-8192}"
GATE_ACP_USS="${MCODE_GATE_ACP_USS_KB:-8192}"
GATE_WA_USS="${MCODE_GATE_WA_USS_KB:-32768}"
GATE_WAC_USS="${MCODE_GATE_WAC_USS_KB:-8192}"
GATE_TGU_USS="${MCODE_GATE_TGU_USS_KB:-16384}"
GATE_WARM_REAL_RSS="${MCODE_GATE_WARM_REAL_TLS_RSS_KB:-1689}"

[ "$DAEMON_BYTES" -le "$GATE_ELF_BYTES" ] || fail_gate "daemon ELF $DAEMON_BYTES > $GATE_ELF_BYTES"
[ "$COLD_USS" -le "$GATE_COLD_USS" ] || fail_gate "cold_idle uss_kb $COLD_USS > $GATE_COLD_USS"
[ "$WARM_RSS" -le "$GATE_WARM_RSS" ] || fail_gate "warm_idle loopback rss_kb $WARM_RSS > $GATE_WARM_RSS"
[ "$REAL_RSS" -le "$GATE_WARM_REAL_RSS" ] || fail_gate "warm_idle real TLS rss_kb $REAL_RSS > $GATE_WARM_REAL_RSS"
[ "$DELTA_USS" -le "$GATE_DELTA_USS" ] || fail_gate "active_delta_uss_kb $DELTA_USS > $GATE_DELTA_USS"
[ "$TG_USS" -le "$GATE_TG_USS" ] || fail_gate "tg_idle uss_kb $TG_USS > $GATE_TG_USS"
[ "$HTTP_USS" -le "$GATE_HTTP_USS" ] || fail_gate "http_idle uss_kb $HTTP_USS > $GATE_HTTP_USS"
[ "$ACP_USS" -le "$GATE_ACP_USS" ] || fail_gate "acp_idle uss_kb $ACP_USS > $GATE_ACP_USS"
[ "$WA_USS" -le "$GATE_WA_USS" ] || fail_gate "wa_idle uss_kb $WA_USS > $GATE_WA_USS"
[ "$WAC_USS" -le "$GATE_WAC_USS" ] || fail_gate "wa_cloud_idle uss_kb $WAC_USS > $GATE_WAC_USS"
[ "$TGU_USS" -le "$GATE_TGU_USS" ] || fail_gate "tg_user_idle uss_kb $TGU_USS > $GATE_TGU_USS"
echo "MEMORY_GATES_PASS"
