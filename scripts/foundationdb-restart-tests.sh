#!/bin/sh
# The first client installs this as the Cargo runner for exactly two tests.
# The second client runs those same binaries after the database restart.
set -eu

case "$1" in
  publish|reopen)
    name=$1
    shift
    cp "$1" "/restart-tests/$name"
    exec "$@"
    ;;
  run) ;;
  *) echo "Unexpected FoundationDB restart test action" >&2; exit 2 ;;
esac

run_exact() {
  # libtest also exits successfully for an empty filter result. Confirm the
  # exact test is present before trusting a successful process exit.
  tests=$("$1" --list --exact "$2")
  if ! printf '%s\n' "$tests" | grep -Fxq "$2: test"; then
    echo "Missing FoundationDB restart test: $2" >&2
    exit 1
  fi
  "$1" "$2" --exact --nocapture
}

# Match Cargo's package working directories. The fresh container receives
# the copied descriptor and client library, but no live driver or test state.
cd /workspace/providers/mount-rs-foundationdb
run_exact /restart-tests/publish publish_foundationdb_authority_for_consumers
cd /workspace/tests/foundationdb
run_exact /restart-tests/reopen foundationdb_rustfs_chunked_restart_reopen
