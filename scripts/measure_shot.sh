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

SHOT_BYTES=$(stat -c%s "$SHOT")
echo "shot_elf_bytes=$SHOT_BYTES"

TMP=$(mktemp -d /tmp/mcode-shot-mem-XXXXXX)
trap 'rm -rf "$TMP"' EXIT

mkdir -p "$TMP/bin"
cat > "$TMP/bin/grim" <<'SH'
#!/bin/sh
sleep 0.2
printf '\211PNG\r\n\032\n'
dd if=/dev/zero bs=1024 count=512 2>/dev/null
SH
chmod 755 "$TMP/bin/grim"

python3 - "$SHOT" "$TMP" <<'PY'
import os, subprocess, sys, time

shot, tmp = sys.argv[1], sys.argv[2]
env = {
    "PATH": os.path.join(tmp, "bin") + ":/usr/bin:/bin",
    "TMPDIR": tmp,
    "XDG_RUNTIME_DIR": tmp,
    "WAYLAND_DISPLAY": "wayland-test",
    "MCODE_SHOT_METRICS": "1",
}
out_path = os.path.join(tmp, "shot.out")
err_path = os.path.join(tmp, "shot.err")
with open(out_path, "wb") as out_f, open(err_path, "wb") as err_f:
    p = subprocess.Popen([shot], env=env, stdout=out_f, stderr=err_f)
    peak_hwm = 0
    peak_rss = 0
    pid = p.pid
    while p.poll() is None:
        try:
            with open(f"/proc/{pid}/status") as f:
                for line in f:
                    if line.startswith("VmHWM:"):
                        peak_hwm = max(peak_hwm, int(line.split()[1]))
                        break
            with open(f"/proc/{pid}/smaps_rollup") as f:
                for line in f:
                    if line.startswith("Rss:"):
                        peak_rss = max(peak_rss, int(line.split()[1]))
                        break
        except Exception:
            break
        time.sleep(0.002)
    p.wait()
with open(out_path, "rb") as f:
    out = f.read()
with open(err_path, "rb") as f:
    err = f.read()
assert p.returncode == 0, f"mcode-shot failed rc={p.returncode} stderr={err!r}"
assert out.startswith(b"\x89PNG\r\n\x1a\n"), "missing PNG magic"
assert len(out) == 8 + 512 * 1024, f"unexpected payload size {len(out)}"
err_text = err.decode("utf-8", "replace").strip()
print(f"shot_peak_vmhwm_kb={peak_hwm}")
print(f"shot_peak_rss_kb={peak_rss}")
print(f"shot_metrics: {err_text}")
assert not os.path.exists(f"/proc/{pid}"), "process still present after exit"
print(f"shot_proc_present_after_exit={int(os.path.exists(f'/proc/{pid}'))}")

cgroup_peak = 0
cgroup_current = 0
cgroup_used = False
cgroup_procs_empty = False
cgroup_cleaned = False
for tok in err_text.split():
    if tok.startswith("cgroup_peak_bytes="):
        cgroup_peak = int(tok.split("=", 1)[1])
    elif tok.startswith("cgroup_current_bytes="):
        cgroup_current = int(tok.split("=", 1)[1])
    elif tok.startswith("cgroup_used="):
        cgroup_used = tok.endswith("true")
    elif tok.startswith("cgroup_procs_empty="):
        cgroup_procs_empty = tok.endswith("true")
    elif tok.startswith("cgroup_cleaned="):
        cgroup_cleaned = tok.endswith("true")
if cgroup_used:
    print(f"shot_cgroup_peak_bytes={cgroup_peak}")
    print(f"shot_cgroup_current_after_exit_bytes={cgroup_current}")
    print(f"shot_cgroup_procs_empty={int(cgroup_procs_empty)}")
    print(f"shot_cgroup_cleaned={int(cgroup_cleaned)}")
    # memory.current retains kernel/slab attribution while the cgroup directory
    # exists (stable ~140 KiB after exit, released when the cgroup is removed).
    # Zero residual is verified by an empty cgroup.procs and successful rmdir.
    assert cgroup_peak > 0, "cgroup memory.peak was not reported"
    assert cgroup_peak <= 50 * 1024 * 1024, f"cgroup memory.peak {cgroup_peak} > 50 MiB"
    assert cgroup_procs_empty, "cgroup still has processes after child exit"
    assert cgroup_cleaned, "cgroup directory was not removed"
assert peak_hwm <= 50 * 1024, f"VmHWM {peak_hwm} KiB > 50 MiB"

# No residual capture/mcode-shot processes referencing our temp dir.
residual = []
for name in os.listdir("/proc"):
    if not name.isdigit():
        continue
    try:
        cmdline = open(f"/proc/{name}/cmdline", "rb").read().decode("utf-8", "replace")
    except OSError:
        continue
    if tmp in cmdline and "/bin/grim" in cmdline or tmp.encode().decode() in cmdline and "mcode-shot" in cmdline:
        if int(name) != os.getpid():
            residual.append(name)
print(f"shot_residual_processes={len(residual)}")
assert not residual, f"residual processes: {residual}"

# No DISPLAY / WAYLAND_DISPLAY must fail closed with E_UNSUPPORTED and spawn nothing.
nd = subprocess.run(
    [shot],
    env={"PATH": os.path.join(tmp, "bin") + ":/usr/bin:/bin", "TMPDIR": tmp},
    capture_output=True,
    text=True,
)
assert nd.returncode == 3, f"no-display exit {nd.returncode} != 3"
assert "E_UNSUPPORTED" in nd.stderr and "no display server available" in nd.stderr, nd.stderr
print(f"shot_no_display_exit={nd.returncode}")
PY

echo "MEMORY_SHOT_PASS"
