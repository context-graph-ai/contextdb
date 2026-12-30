#!/usr/bin/env bash
# Checks that the library and the shell build on the oldest Rust that contextdb supports. That version
# is written once, as `rust-version` in the Cargo.toml of the workspace.
#
#   ./scripts/minimum-rust.sh
#
# The `minimum-rust` job of .github/workflows/ci.yml runs it. It needs rustup.
set -eo pipefail
cd "$(dirname "$0")/.."
version=$(sed -n 's/^rust-version = "\(.*\)"/\1/p' Cargo.toml)
test -n "$version" || { printf 'error: Cargo.toml names no rust-version\nhelp: write it under [workspace.package]\n'; exit 1; }
echo "the oldest Rust that contextdb supports: $version"
rustup toolchain install "$version" --profile minimal
cargo "+$version" check --workspace --locked
