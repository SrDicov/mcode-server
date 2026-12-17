#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

SHOT="target/x86_64-unknown-linux-musl/release/mcode-shot"

if [ "${MCODE_SKIP_BUILD:-0}" != "1" ]; then
  echo "=== Building release musl mcode-shot (nightly build-std, immediate abort) ==="
  RUSTFLAGS="-Zunstable-options -Cpanic=immediate-abort" \
    cargo +nightly -Zunstable-options -Z build-std=std,panic_abort \
    build --release --target x86_64-unknown-linux-musl -p mcode-shot
fi

TMP=$(mktemp -d /tmp/mcode-shot-cgroup-XXXXXX)
trap 'rm -rf "$TMP"' EXIT

mkdir -p "$TMP/bin"
cp "$SHOT" "$TMP/mcode-shot"
cat > "$TMP/bin/grim" <<'SH'
#!/bin/sh
sleep 0.1
printf '\211PNG\r\n\032\n'
dd if=/dev/zero bs=1024 count=64 2>/dev/null
SH
chmod 755 "$TMP/bin/grim" "$TMP/mcode-shot"

DOCKER="${DOCKER:-docker}"
if ! command -v "$DOCKER" >/dev/null 2>&1; then
  echo "cgroup_delegated_run: unavailable (docker not found; run mcode-shot under a writable delegated cgroup v2 subtree)" >&2
  exit 1
fi

"$DOCKER" run --rm -i --privileged --cgroupns private -v "$TMP:/work:ro" \
  alpine:3.20 sh -eu <<'SH'
mount -o remount,rw /sys/fs/cgroup
mount --make-rprivate /sys/fs/cgroup 2>/dev/null || true
mkdir /sys/fs/cgroup/leaf0
echo $$ > /sys/fs/cgroup/leaf0/cgroup.procs
echo +memory > /sys/fs/cgroup/cgroup.subtree_control
mkdir /sys/fs/cgroup/deleg
echo +memory > /sys/fs/cgroup/deleg/cgroup.subtree_control
mkdir /sys/fs/cgroup/deleg/leaf
echo $$ > /sys/fs/cgroup/deleg/leaf/cgroup.procs
# Show the delegated parent at /sys/fs/cgroup/deleg/leaf so mcode-shot's
# /proc/self/cgroup (0::/deleg/leaf) resolves its writable base to an empty
# subtree with the memory controller enabled, as a real delegated parent would.
mount --bind /sys/fs/cgroup/deleg /sys/fs/cgroup/deleg/leaf

set +e
env PATH=/work/bin:/usr/bin:/bin WAYLAND_DISPLAY=wayland-test \
  MCODE_SHOT_METRICS=1 TMPDIR=/tmp /work/mcode-shot >/tmp/out.png 2>/tmp/err
rc=$?
set -e
echo "shot_rc=$rc"
cat /tmp/err
test "$rc" -eq 0
test -s /tmp/out.png

err=$(cat /tmp/err)
echo "$err" | grep -q "cgroup_used=true"
peak=$(echo "$err" | sed -n 's/.*cgroup_peak_bytes=\([0-9]*\).*/\1/p' | tail -n1)
test -n "$peak"
test "$peak" -gt 0
test "$peak" -le 52428800
echo "$err" | grep -q "cgroup_procs_empty=true"
echo "$err" | grep -q "cgroup_cleaned=true"
if ls -d /sys/fs/cgroup/deleg/mcode-shot-* /sys/fs/cgroup/deleg/leaf/mcode-shot-* >/dev/null 2>&1; then
  echo "residual mcode-shot cgroup directory found" >&2
  exit 1
fi
residual=0
for p in /proc/[0-9]*; do
  [ -r "$p/cmdline" ] || continue
  if tr '\0' ' ' < "$p/cmdline" 2>/dev/null | grep -q '/work/mcode-shot'; then
    residual=1
  fi
done
test "$residual" -eq 0
cur=$(echo "$err" | sed -n 's/.*cgroup_current_bytes=\([0-9]*\).*/\1/p' | tail -n1)
echo "shot_cgroup_peak_bytes=$peak"
echo "shot_cgroup_current_after_exit_bytes=$cur"
echo "shot_cgroup_residual_dirs=0"
echo "shot_process_after_exit=absent"
# Enforce memory.max: a grim that allocates 60 MiB in one process must be OOM-killed.
mkdir -p /tmp/oom-bin
cat > /tmp/oom-bin/grim <<'OO'
#!/bin/sh
exec /bin/busybox awk 'BEGIN{s=sprintf("%060000000d",1); print length(s)}'
OO
chmod 755 /tmp/oom-bin/grim
set +e
env PATH=/tmp/oom-bin:/usr/bin:/bin WAYLAND_DISPLAY=wayland-test \
  TMPDIR=/tmp /work/mcode-shot >/tmp/oom.png 2>/tmp/oom.err
oom_rc=$?
set -e
echo "oom_shot_rc=$oom_rc"
cat /tmp/oom.err
test "$oom_rc" -ne 0
grep -q 'failed (status signal)' /tmp/oom.err
if ls -d /sys/fs/cgroup/deleg/mcode-shot-* /sys/fs/cgroup/deleg/leaf/mcode-shot-* >/dev/null 2>&1; then
  echo "residual cgroup directory after OOM run" >&2
  exit 1
fi
echo "shot_cgroup_oom_kill_enforced=1"
echo "CGROUP_DELEGATED_PASS"
SH
