#!/usr/bin/env bash
# Upgrades three brokers from the release before to this tree: one at a time if
# both speak the same protocol version. Installs the latest release from crates.io,
# or takes the `ozzy` program named in OZZY_TEST_PREVIOUS.
set -euo pipefail
source "$(dirname "$0")/ozzy_tools.sh"
cd "$ozzy_repo_root"

if [[ -z "${OZZY_TEST_PREVIOUS:-}" ]]; then
    root="$CARGO_TARGET_DIR/previous"
    CARGO_TARGET_DIR="$root/target" cargo install ozzy-broker --locked --root "$root"
    export OZZY_TEST_PREVIOUS="$root/bin/ozzy"
fi
./scripts/ozzy_cargo nextest run -p ozzy-broker --profile extended \
    --run-ignored only -E 'test(=process::upgrades_from_the_release_before)'
