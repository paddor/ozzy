#!/usr/bin/env bash
# Fails on Rust files over the line limits: 600 for product code, 1000 for
# tests and simulation support. Files in check-shape.allow are exempt until
# they fit; a listed file that fits fails too, so the list only shrinks.
#
# Also fails on product types over the type limits: 60 inherent methods,
# inherent impls in 6 files, or 15 struct fields. Types in check-types.allow
# keep their recorded counts: a count that grows fails, and so does one that
# shrinks until the entry records it, so the list only tightens.
set -euo pipefail

cd "$(dirname "$0")/.."
allow=scripts/check-shape.allow
types_allow=scripts/check-types.allow

files=()
while IFS= read -r -d '' path; do
    [[ -f "$path" ]] && files+=("$path")
done < <(git ls-files -z --cached --others --exclude-standard -- '*.rs')

status=0

awk -v allow="$allow" '
    function limit(path) {
        if (path ~ /^ozzy-sim\// || path ~ /\/tests\// ||
            path ~ /(\/|_)tests\.rs$/ || path ~ /\/test_[^\/]*\.rs$/ ||
            path ~ /\/simulation(\.rs|\/)/)
            return 1000
        return 600
    }
    FILENAME == allow {
        if ($0 !~ /^(#|[ \t]*$)/)
            allowed[$1] = 1
        next
    }
    { lines[FILENAME] = FNR }
    END {
        for (path in lines) {
            if (lines[path] > limit(path) && !(path in allowed)) {
                printf "%s: %d lines, limit %d\n", path, lines[path], limit(path)
                failed = 1
            }
        }
        for (path in allowed) {
            if (lines[path] <= limit(path)) {
                printf "%s: fits %d lines; remove it from %s\n", path,
                    limit(path), allow
                failed = 1
            }
        }
        exit failed
    }
' "$allow" "${files[@]}" | sort || status=1

# A type is keyed by its defining file and name. An inherent impl belongs to
# the same-named struct or enum of its crate whose module path shares the
# longest prefix with the impl's file. Items in #[cfg(test)] modules are
# skipped.
awk -v allow="$types_allow" '
    BEGIN { max_methods = 60; max_files = 6; max_fields = 15 }
    function product(path) {
        return !(path ~ /^ozzy-sim\// || path ~ /\/tests\// ||
            path ~ /(\/|_)tests\.rs$/ || path ~ /\/test_[^\/]*\.rs$/ ||
            path ~ /\/simulation(\.rs|\/)/)
    }
    function crate(path) {
        if (path ~ /\/src\//)
            return substr(path, 1, index(path, "/src/") - 1)
        return substr(path, 1, index(path, "/") - 1)
    }
    function indent(line) {
        match(line, /^[ \t]*/)
        return substr(line, 1, RLENGTH)
    }
    function item_name(line) {
        sub(/^[ \t]*(pub(\([^)]*\))? )?(struct|enum) /, "", line)
        match(line, /^[A-Za-z_][A-Za-z0-9_]*/)
        return substr(line, 1, RLENGTH)
    }
    # Module path of a file: mod.rs and lib.rs name their directory.
    function module(path) {
        sub(/(\/mod|\/lib|\/main)?\.rs$/, "", path)
        return path
    }
    function shared(a, b,    n) {
        n = 0
        while (n < length(a) && n < length(b) && substr(a, n + 1, 1) == substr(b, n + 1, 1))
            n++
        return n
    }
    # Type named by an inherent impl header; empty for a trait impl.
    function impl_type(header,    rest, depth, i, c, name) {
        if (header ~ /[ \t]for[ \t]/)
            return ""
        rest = header
        sub(/^[ \t]*impl[ \t]*/, "", rest)
        if (substr(rest, 1, 1) == "<") {
            depth = 0
            for (i = 1; i <= length(rest); i++) {
                c = substr(rest, i, 1)
                if (c == "<") depth++
                if (c == ">" && --depth == 0) break
            }
            rest = substr(rest, i + 1)
        }
        sub(/^[ \t]+/, "", rest)
        match(rest, /^[A-Za-z_][A-Za-z0-9_:]*/)
        name = substr(rest, 1, RLENGTH)
        sub(/.*::/, "", name)
        return name
    }
    function define(name, count,    id) {
        id = FILENAME "::" name
        if (!(id in defined)) {
            defined[id] = 1
            defs[crate(FILENAME), name] = defs[crate(FILENAME), name] " " FILENAME
        }
        if (count > fields[id]) fields[id] = count
    }
    function start_impl(    name) {
        mode = ""
        name = impl_type(header)
        if (name == "") return
        impls++
        impl_name[impls] = name; impl_file[impls] = FILENAME
        impl_methods[impls] = 0
        mode = "impl"
    }
    FILENAME == allow {
        if ($0 !~ /^(#|[ \t]*$)/) {
            allowed[$1] = 1
            want_methods[$1] = $2; want_files[$1] = $3; want_fields[$1] = $4
        }
        next
    }
    FNR == 1 {
        mode = ""; header = ""; test_next = 0
        keep = product(FILENAME)
    }
    !keep { next }
    mode == "test" {
        if ($0 ~ ("^" end_indent "}")) mode = ""
        next
    }
    mode == "impl" {
        if ($0 ~ ("^" end_indent "}")) { mode = ""; next }
        if ($0 ~ ("^" end_indent "    (pub(\\([^)]*\\))? )?(const )?(async )?(unsafe )?(extern \"[^\"]*\" )?fn "))
            impl_methods[impls]++
        next
    }
    mode == "struct" {
        if ($0 ~ ("^" end_indent "}")) { define(name, count); mode = ""; next }
        if ($0 ~ ("^" end_indent "    (pub(\\([^)]*\\))? )?[a-z_][A-Za-z0-9_]*:"))
            count++
        next
    }
    mode == "header" {
        header = header " " $0
        if ($0 ~ /\{[ \t]*$/) start_impl()
        else if ($0 ~ /[;}][ \t]*$/) mode = ""
        next
    }
    /^[ \t]*#\[cfg\(test\)\][ \t]*$/ { test_next = 1; next }
    test_next && /^[ \t]*(pub(\([^)]*\))? )?mod [a-z_][a-z0-9_]*[ \t]*\{[ \t]*$/ {
        test_next = 0; mode = "test"; end_indent = indent($0)
        next
    }
    { test_next = 0 }
    /^[ \t]*impl[ \t<]/ {
        header = $0; end_indent = indent($0)
        if ($0 ~ /\{[ \t]*$/) start_impl()
        else if ($0 !~ /[;}][ \t]*$/) mode = "header"
        next
    }
    /^[ \t]*(pub(\([^)]*\))? )?struct [A-Za-z_][A-Za-z0-9_]*[^;(]*\{[ \t]*$/ {
        name = item_name($0); end_indent = indent($0); count = 0; mode = "struct"
        next
    }
    /^[ \t]*(pub(\([^)]*\))? )?(struct|enum) [A-Za-z_]/ {
        define(item_name($0), 0)
        next
    }
    END {
        for (i = 1; i <= impls; i++) {
            n = split(defs[crate(impl_file[i]), impl_name[i]], candidates, " ")
            if (n == 0) continue
            best = candidates[1]; best_len = -1
            for (j = 1; j <= n; j++) {
                len = shared(module(candidates[j]), impl_file[i])
                if (len > best_len) { best = candidates[j]; best_len = len }
            }
            id = best "::" impl_name[i]
            methods[id] += impl_methods[i]
            if (!((id, impl_file[i]) in impl_in)) {
                impl_in[id, impl_file[i]] = 1
                impl_files[id]++
            }
        }
        for (id in defined) {
            m = methods[id] + 0; f = impl_files[id] + 0; n = fields[id] + 0
            over = m > max_methods || f > max_files || n > max_fields
            if (!(id in allowed)) {
                if (over) {
                    printf "%s: %d methods in %d files, %d fields; limits %d, %d, %d\n",
                        id, m, f, n, max_methods, max_files, max_fields
                    failed = 1
                }
                continue
            }
            if (!over) {
                printf "%s: fits the type limits; remove it from %s\n", id, allow
                failed = 1
            } else if (m > want_methods[id] || f > want_files[id] || n > want_fields[id]) {
                printf "%s: %d methods in %d files, %d fields; %s allows %d, %d, %d\n",
                    id, m, f, n, allow, want_methods[id], want_files[id], want_fields[id]
                failed = 1
            } else if (m < want_methods[id] || f < want_files[id] || n < want_fields[id]) {
                printf "%s: now %d %d %d; record that in %s\n", id, m, f, n, allow
                failed = 1
            }
        }
        for (id in allowed) {
            if (!(id in defined)) {
                printf "%s: no such type; remove it from %s\n", id, allow
                failed = 1
            }
        }
        exit failed
    }
' "$types_allow" "${files[@]}" | sort || status=1

exit "$status"
