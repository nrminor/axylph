#!/usr/bin/env bash
#MISE description="Review changes with Clef (sends source); use --dry-run for an offline preview"
set -euo pipefail

tool=tools/traits-rs-experimental
binary="$tool/target/debug/traits-rs-experimental"
case "${1:-}" in
--help | --dry-run)
  exec cargo run --frozen --quiet --manifest-path "$tool/Cargo.toml" -- "$@"
  ;;
esac

if [[ -z ${TRAITS_PROXY_SESSION:-} || $TRAITS_PROXY_SESSION =~ [[:space:]] ]]; then
  echo 'Run mise run traits:proxy and set TRAITS_PROXY_SESSION to its session ID.' >&2
  exit 2
fi

# Only the reviewer, never Cargo or a build script, needs access to the session.
cargo build --locked --quiet --manifest-path "$tool/Cargo.toml" --target-dir "$tool/target"
exec varlock proxy run --session "$TRAITS_PROXY_SESSION" --inject vars -- "$binary" "$@"
