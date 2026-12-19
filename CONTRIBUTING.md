# Contributing to M-Code-Server

Thanks for taking the time to improve M-Code-Server. This project values small,
honest changes over broad rewrites: every exposed surface must be either real or
fail closed with a typed error, and every behavioral change needs evidence.

## Ground rules

- Keep `mcode-core` `#![no_std]` with zero runtime dependencies.
- Do not add `tokio`, `hyper`, `async-trait`, `reqwest`, `wasmtime`, OCR/embedding
  stacks or `serde_json::Value` on hot paths in `mcode-daemon` without prior
  written justification.
- Never commit secrets, real `config.json`, tokens, passwords or `.env` files.
  Report vulnerabilities privately as described in [`SECURITY.md`](SECURITY.md).
- `mcd/1` is a frozen wire contract: additive methods/fields must update
  [`crates/mcode-core/MCD_SCHEMA.md`](crates/mcode-core/MCD_SCHEMA.md) in the
  same change; breaking layout changes require a version bump and migration.
- Do not regress documented behavior, exit codes or adapter compatibility. Use
  typed `E_UNSUPPORTED` instead of fake success.
- Keep the phase/decision log in [`docs/walkthrough.md`](docs/walkthrough.md)
  and the relevant compatibility docs up to date.

## Before opening a pull request

Run the workspace gates:

```sh
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo test --release -p mcode-core -- --ignored   # 3 x 1M-iteration fuzzers
cargo check --lib -p mcode-core
cargo check --lib -p mcode-core --target x86_64-unknown-none
cargo check --lib -p mcode-core --target aarch64-unknown-linux-musl
```

When binaries or out-of-process behavior change:

```sh
cargo build -p mcode-daemon -p mcode-cli -p mcode-tg -p mcode-http -p mcode-acp
cargo run --manifest-path tear-mbt/Cargo.toml
./scripts/measure_mem.sh
```

Shell/POSIX scripts: `shellcheck scripts/*.sh && bash -n scripts/*.sh`.
See [`AGENTS.md`](AGENTS.md) for test quirks, cross-build instructions,
memory gates and architecture invariants.

## Pull requests

- Keep changes focused and explain the motivation, behavior change and tests in
  the PR description.
- Include the commands you ran and their results.
- Update README/docs/`MCD_SCHEMA.md` when user-visible behavior or compatibility
  changes.
- Avoid new dependencies unless the PR states what they buy, their cost in
  binary size and attack surface, and why the standard library or an existing
  dependency was rejected.
