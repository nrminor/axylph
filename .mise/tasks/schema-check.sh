#!/usr/bin/env bash
#MISE description="Check that the configuration schema is up to date"
set -euo pipefail

tmp=$(mktemp)
trap 'rm -f "$tmp"' EXIT
cargo run --locked -- schema >"$tmp"
cmp "$tmp" axylph.schema.json
