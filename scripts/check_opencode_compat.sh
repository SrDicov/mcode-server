#!/bin/sh
# Compare mcode-http's declared OpenCode compatibility with the installed CLI.
set -eu
root=$(CDPATH='' cd "$(dirname "$0")/.." && pwd)
compat=$(sed -n 's/^const OPENCODE_COMPAT_VERSION: &str = "\([^"]*\)";$/\1/p' \
  "$root/crates/mcode-http/src/main.rs" | head -n 1)
if [ -z "$compat" ]; then
  echo "check_opencode_compat: OPENCODE_COMPAT_VERSION not found" >&2
  exit 1
fi
if ! command -v opencode >/dev/null 2>&1; then
  echo "check_opencode_compat: opencode not installed (declared compat: $compat)" >&2
  exit 0
fi
installed=$(opencode --version 2>/dev/null | sed 's/^opencode //; s/^v//' | head -n 1)
case "$installed" in
  '' | *[!0-9.]*)
    echo "check_opencode_compat: cannot parse opencode --version" >&2
    exit 1
    ;;
esac
if [ "$compat" != "$installed" ]; then
  echo "check_opencode_compat: drift: mcode-http declares $compat, opencode is $installed" >&2
  exit 1
fi
echo "opencode compat OK: $compat"
