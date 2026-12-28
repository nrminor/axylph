#!/usr/bin/env bash
#MISE description="Check all Rust crates with all features and without defaults"
set -euo pipefail

cargo metadata --locked --no-deps --format-version 1 >/dev/null
cargo fmt --all -- --check
cargo run --locked --example conventions
for features in --all-features --no-default-features; do
  cargo clippy --locked --workspace --all-targets "$features" -- -D warnings
  deslop-please --lang rust "$features"
  cargo nextest run --locked --workspace --no-tests=fail "$features"
  cargo test --locked --workspace --doc "$features"
  cargo doc --locked --workspace --no-deps "$features"
done
cargo build --locked --workspace
mise run schema-check
