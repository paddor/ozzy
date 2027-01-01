#!/usr/bin/env bash
# Succeeds if the changes since BASE are all in Markdown that no crate includes.
# Any failure counts as no, so that CI then tests everything.
set -euo pipefail

if [[ $# -ne 1 ]]; then
    printf 'Usage: %s BASE\n' "$0" >&2
    exit 2
fi
cd "$(dirname "$0")/.."

changed=$(git diff --name-only --no-renames "$1" HEAD)
[[ -n "$changed" ]]
while IFS= read -r file; do
    [[ "$file" == *.md ]] || exit 1
    # Every crate has a README. Only its own sources can mean that one.
    sources='*.rs'
    [[ "${file##*/}" != README.md ]] || sources="$(dirname "$file")/src"
    if git grep -qE "include_(str|bytes)!\(\"[^\"]*${file##*/}\"" -- "$sources"; then
        exit 1
    fi
done <<< "$changed"
