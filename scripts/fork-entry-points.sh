#!/usr/bin/env bash
# Lists the public items contextdb-redb adds over the published redb it is built on, and fails
# for each one that nothing in the library's store module calls:
#
#     ./scripts/fork-entry-points.sh
#
# Cargo fetches redb as published, in the version that Cargo.lock says the fork is based on, and the
# contextdb-redb this workspace names, from GitHub or from crates.io. It needs jq. An item counts as public when it is a `pub` method or associated constant, or a top-level `pub`
# item that the crate root re-exports by name. Items named in fork-entry-points.allow beside this
# script, one per line with the reason after the name, are skipped; the check fails when that file
# names an item the fork no longer adds.
set -euo pipefail
script_dir="$(cd "$(dirname "$0")" && pwd)"
cd "$script_dir/.." || exit 1
scratch=$(mktemp -d) || exit 1
trap 'rm -rf -- "$scratch"' EXIT
store=crates/contextdb/src/store

upstream=$(sed -n 's/^version = ".*+redb\.\(.*\)"/\1/p' Cargo.lock)

mkdir -p "$scratch/upstream/src"
: > "$scratch/upstream/src/lib.rs"
printf '[package]\nname = "upstream"\nversion = "0.0.0"\nedition = "2021"\n\n[dependencies]\nredb = "=%s"\n\n[workspace]\n' "$upstream" > "$scratch/upstream/Cargo.toml"
base=$(cargo metadata --format-version 1 --manifest-path "$scratch/upstream/Cargo.toml" |
    grep -o "\"manifest_path\":\"[^\"]*/redb-$upstream/Cargo.toml\"" | head -n 1 | cut -d '"' -f 4)
fork=$(cargo metadata --format-version 1 --locked | jq -r '.packages[] | select(.name == "contextdb-redb") | .manifest_path')
[ -n "$base" ] && [ -n "$fork" ] || { echo "cargo did not fetch redb $upstream and contextdb-redb"; exit 1; }
base=$(dirname "$base") fork=$(dirname "$fork")

items() {
    grep -rE '^[[:space:]]*pub (const |unsafe |async )*(fn|struct|enum|trait|type|const|static) [A-Za-z_]' "$1/src" |
        sed -E "s#^$1/##; s/:([[:space:]]*)pub (const |unsafe |async )*(fn|struct|enum|trait|type|const|static) ([A-Za-z_][A-Za-z0-9_]*).*/ \4 \1/; s/ [[:space:]]+\$/ indented/" | sort -u
}
exports=$(sed -n '/^pub use/,/;/p' "$fork/src/lib.rs")
added=$({ items "$base" | sed 's/^/base /'; items "$fork" | sed 's/^/head /'; } |
    awk '$1 == "base" { seen[substr($0, 6)] = 1; next } !(substr($0, 6) in seen) { print substr($0, 6) }' | while read -r file name where; do
    if [ "$where" = indented ] || grep -qw "$name" <<< "$exports"; then echo "$name $file"; fi
done | sort -u -k1,1)
allowed=$(cut -d' ' -f1 "$script_dir/fork-entry-points.allow") || exit 1
stale=$(for name in $allowed; do grep -q "^$name " <<< "$added" || printf '%s ' "$name"; done)
[ -z "$stale" ] || { echo "fork-entry-points.allow names items the fork no longer adds: $stale"; exit 1; }
checked=$(printf '%s\n' "$added" | awk -v allowed=" ${allowed//$'\n'/ } " 'index(allowed, " " $1 " ") == 0')
unused=$(printf '%s\n' "$checked" | while read -r name file; do
    if [ -n "$name" ] && ! grep -rqw "$name" "$store"; then echo "  $name ($file)"; fi
done)
echo "public items contextdb-redb adds over redb $upstream: $(printf '%s\n' "$checked" | grep -c .) checked, $(printf '%s\n' "$allowed" | grep -c .) allowed; without a caller in $store: $(printf '%s\n' "$unused" | grep -c .)"
[ -z "$unused" ] || { printf '%s\n' "$unused"; exit 1; }
