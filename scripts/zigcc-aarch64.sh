#!/bin/sh
# Linker/CC wrapper for aarch64-unknown-linux-musl via zig cc (no cross-gcc needed).
# Usage (always absolute paths; cc-rs runs from crate dirs):
#        CC_aarch64_unknown_linux_musl=/abs/path/scripts/zigcc-aarch64.sh AR_aarch64_unknown_linux_musl="zig ar" \
#        CARGO_TARGET_AARCH64_UNKNOWN_LINUX_MUSL_LINKER=/abs/path/scripts/zigcc-aarch64.sh \
#        cargo build --release --target aarch64-unknown-linux-musl
exec python3 "$(dirname "$0")/zigcc-aarch64.py" "$@"
