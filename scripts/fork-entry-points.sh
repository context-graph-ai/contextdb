#!/usr/bin/env bash
# Lists the public items contextdb-redb adds over the published redb it is built on, and fails
# for each one that nothing in the library's store module calls:
#
#     ./scripts/fork-entry-points.sh
#
# Cargo fetches redb 5.0.0 as published and the contextdb-redb commit this workspace names. An
# item counts as public when it is a `pub` method or associated constant, or a top-level `pub`
# item that the crate root re-exports by name. Items named in fork-entry-points.allow beside this
# script, one per line with the reason after the name, are skipped; the check fails when that file
# names an item the fork no longer adds.
set -u
script_dir="$(cd "$(dirname "$0")" && pwd)"
cd "$script_dir/.." || exit 1
scratch=$(mktemp -d) || exit 1
trap 'rm -rf -- "$scratch"' EXIT
store=crates/contextdb/src/store

mkdir -p "$scratch/upstream/src"
: > "$scratch/upstream/src/lib.rs"
printf '[package]\nname = "upstream"\nversion = "0.0.0"\nedition = "2021"\n\n[dependencies]\nredb = "=5.0.0"\n' > "$scratch/upstream/Cargo.toml"
base=$(cargo metadata --format-version 1 --manifest-path "$scratch/upstream/Cargo.toml" |
    grep -o '"manifest_path":"[^"]*/redb-5\.0\.0/Cargo\.toml"' | head -n 1 | cut -d '"' -f 4)
fork=$(cargo metadata --format-version 1 --locked |
    grep -o '"manifest_path":"[^"]*/checkouts/redb-[^"]*/Cargo\.toml"' | head -n 1 | cut -d '"' -f 4)
[ -n "$base" ] && [ -n "$fork" ] || { echo "cargo did not fetch redb 5.0.0 and contextdb-redb"; exit 1; }
base=$(dirname "$base") fork=$(dirname "$fork")

items() {
    grep -rE '^[[:space:]]*pub (const |unsafe |async )*(fn|struct|enum|trait|type|const|static) [A-Za-z_]' "$1/src" |
        sed -E "s#^$1/##; s/:([[:space:]]*)pub (const |unsafe |async )*(fn|struct|enum|trait|type|const|static) ([A-Za-z_][A-Za-z0-9_]*).*/ \4 \1/; s/ [[:space:]]+\$/ indented/" | sort -u
}
exports=$(sed -n '/^pub use/,/;/p' "$fork/src/lib.rs")
added=$({ items "$base" | sed 's/^/base /'; items "$fork" | sed 's/^/head /'; } |
    awk '$1 == "base" { seen[substr($0, 6)] = 1; next } !(substr($0, 6) in seen) { print substr($0, 6) }' | while read -r file name where; do
    if [ "$where" = indented ] || printf '%s\n' "$exports" | grep -qw "$name"; then echo "$name $file"; fi
done | sort -u -k1,1)
allowed=$(cut -d' ' -f1 "$script_dir/fork-entry-points.allow") || exit 1
stale=$(for name in $allowed; do printf '%s\n' "$added" | grep -q "^$name " || printf '%s ' "$name"; done)
[ -z "$stale" ] || { echo "fork-entry-points.allow names items the fork no longer adds: $stale"; exit 1; }
checked=$(printf '%s\n' "$added" | awk -v allowed=" ${allowed//$'\n'/ } " 'index(allowed, " " $1 " ") == 0')
unused=$(printf '%s\n' "$checked" | while read -r name file; do
    [ -n "$name" ] && ! grep -rqw "$name" "$store" && echo "  $name ($file)"
done)
echo "public items contextdb-redb adds over redb 5.0.0: $(printf '%s\n' "$checked" | grep -c .) checked, $(printf '%s\n' "$allowed" | grep -c .) allowed; without a caller in $store: $(printf '%s\n' "$unused" | grep -c .)"
[ -z "$unused" ] || { printf '%s\n' "$unused"; exit 1; }
