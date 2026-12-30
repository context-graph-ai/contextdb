#!/usr/bin/env bash
# Builds the shell as people download it, tries it, and packs it.
#
#   ./scripts/package-shell.sh x86_64-unknown-linux-gnu     makes dist/contextdb-<target>.tar.gz
#
# The `shell` job of .github/workflows/ci.yml runs it for each system.
set -eo pipefail
cd "$(dirname "$0")/.."
target=${1:?name a target, such as x86_64-unknown-linux-gnu}
rustup target add "$target"
cargo build --release --locked -p contextdb-cli --target "$target"
program="${CARGO_TARGET_DIR:-target}/$target/release/contextdb"

# A build that cannot open a store on its own system is no download.
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
"$program" "$scratch/store" --write <<< "CREATE TABLE t (id INTEGER PRIMARY KEY); INSERT INTO t (id) VALUES (4711);"
answer=$("$program" "$scratch/store" <<< "SELECT id FROM t;")
grep -q 4711 <<< "$answer" || { printf 'error: the built shell does not give back the row it wrote:\n%s\n' "$answer"; exit 1; }

mkdir -p dist
tar czf "dist/contextdb-$target.tar.gz" -C "$(dirname "$program")" contextdb -C "$PWD" LICENSE
ls -l "dist/contextdb-$target.tar.gz"
