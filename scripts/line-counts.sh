#!/usr/bin/env bash
# Prints the lines of shipped code and of tests, without blank lines and comments. It is
# information for whoever reads a change, and refuses nothing.
set -eo pipefail
cd "$(dirname "$0")/.."

# A file under src/ is a test when it is named tests.rs or stands in a folder named tests.
shipped=$(find crates/*/src -type f \( -name '*.rs' -o -name '*.pest' \) ! -name tests.rs ! -path '*/tests/*' -exec cat {} + | grep -cvE '^[[:space:]]*(//|$)')
tests=$( (
  find crates/*/tests crates/*/src -type f -name '*.rs' \( -path '*/tests/*' -o -name tests.rs \) -exec cat {} + | grep -vE '^[[:space:]]*(//|$)'
  find crates/*/tests -type f -name '*.sql' -exec cat {} + | grep -vE '^[[:space:]]*(#|--|$)'
) | wc -l)
echo "shipped_lines $shipped lines"
echo "test_lines $((tests)) lines"
