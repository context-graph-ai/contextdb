#!/usr/bin/env bash
# Does the code, with its tests and benches, compile for macOS? Answers on Linux, without a Mac,
# and runs nothing.
#
#   ./scripts/check-macos.sh
#
# The lint job of .github/workflows/ci.yml runs it.
set -eo pipefail
cd "$(dirname "$0")/.."
target=aarch64-apple-darwin
rustup target add "$target"

# One dependency assembles a small file with the C compiler of the target. A check never links, so
# an empty object and an empty archive stand in for what a Mac would make.
stub=$(mktemp -d)
trap 'rm -rf -- "$stub"' EXIT
cat > "$stub/cc" <<'STUB'
#!/bin/sh
while [ $# -gt 0 ]; do
  if [ "$1" = -o ]; then : > "$2"; fi
  shift
done
STUB
cat > "$stub/ar" <<'STUB'
#!/bin/sh
for word in "$@"; do
  case "$word" in *.a) : > "$word" ;; esac
done
STUB
chmod +x "$stub/cc" "$stub/ar"
CC_aarch64_apple_darwin="$stub/cc" AR_aarch64_apple_darwin="$stub/ar" \
  cargo clippy --workspace --all-targets --locked --target "$target" -- -D warnings
