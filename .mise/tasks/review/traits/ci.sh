#!/usr/bin/env bash
#MISE description="Review pinned source with an ephemeral decision-model proxy"
set -euo pipefail

if [[ ! $BASE_SHA =~ ^[0-9a-f]{40}$ || ! $HEAD_SHA =~ ^[0-9a-f]{40}$ ]]; then
  echo 'Expected two pinned revisions' >&2
  exit 2
fi

# Only a completed reviewer can report findings; proxy startup failures are errors.
exec varlock proxy run --new --path tools/traits-rs-experimental/ci/.env.schema --inject vars -- \
  bash -seu <<'REVIEW'
export TRAITS_PROXY_SESSION="${__VARLOCK_PROXY_SESSION_UUID:?Missing CI proxy session}"
result=0
tools/traits-rs-experimental/target/debug/traits-rs-experimental --base "$BASE_SHA" --commit "$HEAD_SHA" || result=$?
if [[ -n ${GITHUB_OUTPUT:-} ]]; then
  echo "review_exit=$result" >> "$GITHUB_OUTPUT"
fi
exit "$result"
REVIEW
