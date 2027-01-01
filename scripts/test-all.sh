#!/usr/bin/env bash
set -euo pipefail

source "$(dirname "$0")/ozzy_tools.sh"
cd "$ozzy_repo_root"
if [[ "${OZZY_TEST_ALL_REEXEC:-}" != 1 ]]; then
    ln -sfn "$(command -v bash)" "$ozzy_tool_dir/ozzy_test_all"
    export OZZY_TEST_ALL_REEXEC=1
    exec "$ozzy_tool_dir/ozzy_test_all" "$ozzy_repo_root/scripts/test-all.sh" "$@"
fi

phase=${1:-all}
# CI splits the tests over several machines, each with one part, such as 2/3.
part=${2:-1/1}
if [[ $# -gt 2 || ! "$phase" =~ ^(all|lint|tests|docs)$ || ! "$part" =~ ^[0-9]+/[0-9]+$ ]] \
    || [[ $# -eq 2 && "$phase" != tests ]]; then
    printf 'Usage: %s [all|lint|tests [PART/PARTS]|docs]\n' "$0" >&2
    exit 2
fi

check_phase() {
    local phase=$1
    shift
    local TIMEFORMAT="check=$phase elapsed=%3Rs user=%3Us system=%3Ss"
    time "$@"
}

if [[ "$phase" =~ ^(all|lint)$ ]]; then
    check_phase format cargo fmt --all -- --check
    check_phase shape scripts/check-shape.sh
    check_phase lint cargo clippy --workspace --all-targets -- -D warnings
    # Without a terminal, as in a browser.
    check_phase lint-console cargo clippy -p ozzy-ui --lib --no-default-features -- -D warnings
fi

if [[ "$phase" =~ ^(all|tests)$ ]]; then
    # Flush the build output before the run. Left dirty, the kernel writes it
    # out during the tests, and an fsync of a real-disk test on the same device
    # can stall past the test's progress limit.
    check_phase build cargo nextest run --workspace --no-run
    check_phase sync sync
    # No more tests at once than there are cores. More finish no sooner, and each
    # takes longer, some longer than they may.
    cores=$(nproc)
    check_phase tests cargo nextest run --workspace --partition "hash:$part" \
        --test-threads $((cores < 8 ? cores : 8)) \
        --status-level fail --final-status-level "${NEXTEST_FINAL_STATUS_LEVEL:-fail}"
fi

if [[ "$phase" =~ ^(all|docs)$ ]]; then
    check_phase doctests cargo test --workspace --doc
    RUSTDOCFLAGS='-D warnings' check_phase docs cargo doc \
        -p ozzy \
        -p ozzy-runtime \
        -p ozzy-proto \
        --no-deps
fi
