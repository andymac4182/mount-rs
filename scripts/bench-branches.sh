#!/bin/sh
# Capture the branch acceptance workloads without sharing mutable fixtures.
set -eu
if [ "$#" -gt 1 ]; then
    echo 'usage: scripts/bench-branches.sh [new-results-directory]' >&2
    exit 2
fi
if [ "$#" -eq 0 ]; then
    out=$(mktemp -d "${TMPDIR:-/tmp}/mount-rs-branches.XXXXXXXX")
else
    out=$1
    mkdir -- "$out"
fi
out=$(CDPATH= cd -- "$out" && pwd -P)
repo=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd -P)
cd "$repo"
echo "Results in $out"
{
    date -u
    uname -smr
    git rev-parse HEAD
    git status --short
    ./scripts/cargo-shared --version
} > "$out/environment.txt"

run_workload() {
    file=$1
    shift
    printf 'Running %s\n' "$file"
    if ! ./scripts/cargo-shared run --release --locked "$@" > "$out/$file" 2> "$out/$file.log"; then
        tail -n 20 "$out/$file.log" >&2
        exit 1
    fi
}

run_workload lazy.csv -p mount-rs-branches --example lazy_overwrite -- 20 20
run_workload scale1.csv -p mount-rs-branches --example branch_scaling -- 1 64 20 100
run_workload scale2.csv -p mount-rs-branches --example branch_scaling -- 1 8192 20 100
run_workload scale3.csv -p mount-rs-branches --example branch_scaling -- 128 64 20 100
run_workload scale4.csv -p mount-rs-branches --example branch_scaling -- 128 8192 20 100
run_workload edits.csv -p mount-rs-branches --example packed_edits
run_workload pack.csv -p mount-rs-packed-blocks --example pack_workload
run_workload diskpack.csv -p mount-rs-packed-blocks --example pack_workload -- --local
run_workload delayed.csv -p mount-rs-packed-blocks --example pack_workload -- --delay-ms 1
run_workload cache.txt -p mount-rs-branches --example branch_cache
run_workload shifted.csv -p mount-rs-chunked --example shifted_chunks
echo "Running cache fanout check"
if ! ./scripts/cargo-shared test --locked -p mount-rs-block-cache --features blob --lib \
    blob::repository::tests::branch_fanout_request_profile -- --exact --nocapture \
    > "$out/fanout.txt" 2> "$out/fanout.log"; then
    tail -n 20 "$out/fanout.log" >&2
    tail -n 20 "$out/fanout.txt" >&2
    exit 1
fi
grep -q 'shared=false ' "$out/fanout.txt"
grep -q 'shared=true ' "$out/fanout.txt"
echo "Finished branch workloads in $out"
