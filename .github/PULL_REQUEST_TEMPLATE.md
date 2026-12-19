## Summary

Describe the behavior change and why it is needed. Keep secrets out of screenshots and logs.

## Verification

- [ ] `cargo fmt --check`
- [ ] `cargo clippy --workspace --all-targets -- -D warnings`
- [ ] `cargo test --workspace`
- [ ] `cargo test --release -p mcode-core -- --ignored`
- [ ] `tear-mbt` (when daemon/adapters change)
- [ ] `./scripts/measure_mem.sh` (when binaries/hot paths change)
- [ ] `shellcheck scripts/*.sh && bash -n scripts/*.sh` (when scripts change)

## Checklist

- [ ] `MCD_SCHEMA.md` updated for any additive/breaking `mcd/1` change
- [ ] README/docs/walkthrough updated when behavior or compatibility changes
- [ ] No secrets, tokens, real `config.json` or `.env` files committed
- [ ] No regressions in documented behavior; unsupported paths return typed errors
